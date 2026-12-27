/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.service;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.netty.util.Timeout;
import io.netty.util.TimerTask;
import io.netty.util.internal.ThreadExecutorMap;
import org.apache.cassandra.concurrent.DebuggableTask.RunnableDebuggableTask;
import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.net.ResourceLimits;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.utils.Closeable;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.apache.cassandra.utils.concurrent.Timer;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * A read or write that completes from the responses of replicas instead of waiting for them on the request thread. It
 * waits for its parts, the partitions that it reads or the mutations that it sends, one after the other as a waiting
 * thread does, so it fails with the first part that fails once those before it have succeeded.
 * <p>
 * The thread that decides the last part makes the result, with the thread-local state of the thread that created the
 * request. If that thread must not do such work, or the result isn't {@link #isReady}, the request executor does.
 * <p>
 * Nothing completes the request before {@link #start}. Until then each caller up to the native protocol message can
 * add what it does with the result of the one below (see {@link #map}), so that one promise is enough.
 */
public abstract class AsyncRequest<T> extends AsyncPromise<T> implements Runnable, TimerTask
{
    private static final Logger logger = LoggerFactory.getLogger(AsyncRequest.class);

    private static final int TIMER_TICK_MILLIS = 5;
    private static final Timer timer = new Timer("RequestTimer", TIMER_TICK_MILLIS);

    /**
     * The speculation time of a read that doesn't speculate.
     */
    public static final long NO_SPECULATION = Long.MAX_VALUE;

    /**
     * What a request waits for.
     */
    public interface Part
    {
        /**
         * Runs the task once this is decided, on the thread that decides it. Returns false if it is already, and then
         * doesn't run the task.
         */
        boolean whenDecided(Runnable task);

        /**
         * Whether this has failed, once it is decided.
         */
        boolean hasFailed();

        /**
         * Times this out if it isn't decided yet.
         */
        void expire();
    }

    private final List<? extends Part> parts;
    protected final long deadlineNanos;
    private final ResourceLimits.Limit inFlight;
    private final ExecutorLocals locals = ExecutorLocals.current();
    private Map<ReadCommand, WarningsSnapshot> warnings = CoordinatorWarnings.capture();
    private Function<Object, Object> steps = Function.identity();
    private Function<Throwable, ?> onFailure;
    // when to call speculate(), set before start
    protected long speculateAtNanos = NO_SPECULATION;

    // the part that is waited for
    private int current;
    private volatile boolean decided;
    private volatile Timeout timeout;
    private volatile boolean onTimer;

    /**
     * @param inFlight has a permit for each part, which the request releases once it has completed
     */
    protected AsyncRequest(List<? extends Part> parts, long deadlineNanos, ResourceLimits.Limit inFlight)
    {
        this.parts = parts;
        this.deadlineNanos = deadlineNanos;
        this.inFlight = inFlight;
        // it holds the permits until it has completed
        setUncancellable();
    }

    /**
     * Returns the result, or throws the failure, once the parts are decided. This may block unless {@link #isReady}
     * returned true.
     */
    protected abstract Object resolve() throws Throwable;

    /**
     * Whether {@link #resolve()} takes little time and doesn't wait for replicas again. Called at most once, before it.
     */
    protected boolean isReady()
    {
        return true;
    }

    protected void speculate()
    {
    }

    /**
     * Applies the function to the result of a request that waited on its thread, or adds it to those that an
     * {@link AsyncRequest} that hasn't started applies to its result.
     */
    @SuppressWarnings("unchecked")
    public static <V, R> Future<R> map(Future<V> future, Function<? super V, ? extends R> function)
    {
        if (!(future instanceof AsyncRequest))
            return ImmediateFuture.success(function.apply(future.getNow()));

        AsyncRequest<R> request = (AsyncRequest<R>) future;
        request.steps = request.steps.andThen((Function<Object, Object>) (Function<?, ?>) function);
        return request;
    }

    /**
     * Lets the request complete, at once if its parts are decided. If it fails, {@code onFailure} makes its result.
     */
    public void start(Function<Throwable, ? extends T> onFailure)
    {
        this.onFailure = onFailure;
        if (advance())
        {
            complete(true);
            return;
        }

        awaitNextTimeout();
    }

    /**
     * Returns whether all parts are decided, or enough to fail the request. If not, {@link #run()} goes on once the
     * next one is; the parts after it don't refer to this request yet.
     */
    private boolean advance()
    {
        while (current < parts.size())
        {
            Part part = parts.get(current);
            if (part.whenDecided(this))
                return false;
            if (part.hasFailed())
                break;
            current++;
        }

        decided = true;
        Timeout armed = timeout;
        if (armed != null)
            armed.cancel();
        return true;
    }

    /**
     * Goes on once the part that this waits for is decided.
     */
    @Override
    public final void run()
    {
        if (!advance())
            return;

        // the timer and the event loops serve all requests
        if (onTimer || ThreadExecutorMap.currentExecutor() != null || !complete(false))
            Stage.NATIVE_TRANSPORT_REQUESTS.executor().execute(new Completion());
    }

    /**
     * Completes the request with the thread-local state of the thread that created it, and returns true, unless that
     * may block and must not.
     */
    @SuppressWarnings("unchecked")
    private boolean complete(boolean mayBlock)
    {
        boolean completes = false;
        Map<ReadCommand, WarningsSnapshot> previous = CoordinatorWarnings.install(warnings);
        try (Closeable ignored = locals.get())
        {
            if (!mayBlock && !isReady())
            {
                warnings = CoordinatorWarnings.capture();
                return false;
            }

            completes = true;
            T result = null;
            Throwable failure = null;
            try
            {
                result = (T) steps.apply(resolve());
            }
            catch (Throwable t)
            {
                try
                {
                    result = (T) onFailure.apply(t);
                }
                catch (Throwable unhandled)
                {
                    failure = unhandled;
                }
            }

            if (warnings != null)
                CoordinatorWarnings.doneQuietly();
            if (failure != null)
                tryFailure(failure);
            else if (!trySuccess(result) && result instanceof Message.Response)
                ((Message.Response) result).release();
            return true;
        }
        finally
        {
            CoordinatorWarnings.install(previous);
            // after the listeners of the result, which send the response
            if (completes)
                inFlight.release(parts.size());
        }
    }

    /**
     * Times out the request if its deadline has passed. Otherwise speculates if it is time to, and arms the timeout for
     * what comes next.
     */
    private void awaitNextTimeout()
    {
        try
        {
            long now = preciseTime.now();
            if (now >= deadlineNanos)
            {
                expire();
                return;
            }

            if (speculateAtNanos <= now)
                speculateNow();
            if (!decided)
                arm();
        }
        catch (Throwable t)
        {
            logger.error("Failed to schedule the timeout of a request", t);
            expire();
        }
    }

    private void arm()
    {
        long at = Math.min(speculateAtNanos, deadlineNanos);
        timeout = timer.schedule(this, Math.max(0, at - preciseTime.now()), NANOSECONDS);
        if (decided)
            timeout.cancel();
    }

    /**
     * Runs on the timer once the timeout that was armed last is reached.
     */
    @Override
    public final void run(Timeout reached)
    {
        onTimer = true;
        try
        {
            awaitNextTimeout();
        }
        finally
        {
            onTimer = false;
        }
    }

    private void speculateNow()
    {
        speculateAtNanos = NO_SPECULATION;
        if (decided)
            return;

        try (Closeable ignored = locals.get())
        {
            speculate();
        }
        catch (Throwable t)
        {
            logger.error("Failed to speculate for a request", t);
        }
    }

    private void expire()
    {
        for (int i = 0; i < parts.size() && !decided; i++)
            parts.get(i).expire();
    }

    /**
     * Stops the timer once the native transport is closed.
     */
    public static void shutdownTimer()
    {
        timer.shutdown();
    }

    /**
     * Completes the request on the request executor, whose queue knows the age of such a task as it does of a request.
     */
    private final class Completion implements RunnableDebuggableTask
    {
        private final long creationTimeNanos = preciseTime.now();
        private volatile long startTimeNanos;

        @Override
        public void run()
        {
            startTimeNanos = preciseTime.now();
            complete(true);
        }

        @Override
        public long creationTimeNanos()
        {
            return creationTimeNanos;
        }

        @Override
        public long startTimeNanos()
        {
            return startTimeNanos;
        }

        @Override
        public String description()
        {
            return "Completion of a request whose replicas have responded";
        }
    }
}
