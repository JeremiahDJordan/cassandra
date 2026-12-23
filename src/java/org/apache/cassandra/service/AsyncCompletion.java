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

import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.Function;
import java.util.function.LongConsumer;

import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.netty.util.internal.ThreadExecutorMap;
import org.apache.cassandra.concurrent.DebuggableTask.RunnableDebuggableTask;
import org.apache.cassandra.concurrent.NamedThreadFactory;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * The timer and the completion of requests that complete from replica responses instead of waiting for them on the
 * request thread.
 */
public final class AsyncCompletion
{
    // the value of a timeout field once its request has completed (see arm and cancel)
    private static final Object CANCELLED = new Object();

    // created on first use
    private static volatile HashedWheelTimer timer;
    private static volatile Thread timerThread;

    private AsyncCompletion() {}

    /**
     * Runs the completion of a request on this thread, or on {@code executor} if this is the timer thread or a netty
     * event loop, which only signal requests; then {@code waited} gets the nanoseconds it waited for the executor.
     */
    public static void complete(Runnable completion, ExecutorService executor, RequestContext context, AsyncPromise<?> done, LongConsumer waited)
    {
        if (onlySignalsRequests())
            execute(executor, completion, context, done, waited);
        else
            completion.run();
    }

    /**
     * Whether this is the timer thread or a netty event loop, which leave the work of a completion to an executor.
     */
    public static boolean onlySignalsRequests()
    {
        return Thread.currentThread() == timerThread || ThreadExecutorMap.currentExecutor() != null;
    }

    /**
     * Runs the task on the executor, after giving {@code waited} the nanoseconds it waited for it, or fails the request
     * if the executor doesn't take it or is shut down, as a SEP executor that is shut down still accepts tasks, but may
     * not run them.
     */
    public static void execute(ExecutorService executor, Runnable task, RequestContext context, AsyncPromise<?> done, LongConsumer waited)
    {
        QueuedCompletion completion = new QueuedCompletion(task, waited);
        try
        {
            // submitted, as only the tasks that are tell the executor how long they have been queued
            executor.submit(completion);
        }
        catch (Throwable t)
        {
            if (completion.claim())
                context.run(() -> done.tryFailure(new OverloadedException("Unable to complete the request: " + t.getMessage())));
            return;
        }

        if (executor.isShutdown() && completion.claim())
            context.run(() -> done.tryFailure(new OverloadedException("Server is shutting down")));
    }

    /**
     * Returns the result of the call, or what it throws, as a completed future.
     */
    public static <V> Future<V> completed(Callable<? extends V> call)
    {
        try
        {
            return ImmediateFuture.success(call.call());
        }
        catch (Throwable t)
        {
            return ImmediateFuture.failure(t);
        }
    }

    /**
     * As {@link Future#map(Function)}, but an exception of the mapper only fails the returned future, and the result of
     * a future that is already done, as that of a request that waited on its own thread, needs no promise.
     */
    public static <V, T> Future<T> map(Future<V> future, Function<? super V, ? extends T> mapper)
    {
        if (future.isDone())
        {
            if (!future.isSuccess())
                return ImmediateFuture.failure(future.cause());

            try
            {
                return ImmediateFuture.success(mapper.apply(future.getNow()));
            }
            catch (Throwable t)
            {
                return ImmediateFuture.failure(t);
            }
        }

        AsyncPromise<T> result = new AsyncPromise<>();
        future.addCallback((value, failure) -> {
            if (failure != null)
            {
                result.tryFailure(failure);
                return;
            }

            T mapped;
            try
            {
                mapped = mapper.apply(value);
            }
            catch (Throwable t)
            {
                result.tryFailure(t);
                return;
            }
            result.trySuccess(mapped);
        });
        return result;
    }

    /**
     * Arms a timeout that runs the task at the given time, and keeps it in the owner's field, unless the field is
     * already set. Then the request has completed, or the field is in use, and the timeout is cancelled.
     */
    public static <O> void arm(AtomicReferenceFieldUpdater<O, Object> field, O owner, long at, Runnable task)
    {
        Timeout armed = timer().newTimeout(ignored -> task.run(), Math.max(0, at - preciseTime.now()), NANOSECONDS);
        if (!field.compareAndSet(owner, null, armed))
            armed.cancel();
    }

    /**
     * Cancels the timeout kept in the owner's field, and any armed after this.
     */
    public static <O> void cancel(AtomicReferenceFieldUpdater<O, Object> field, O owner)
    {
        Object armed = field.getAndSet(owner, CANCELLED);
        if (armed instanceof Timeout)
            ((Timeout) armed).cancel();
    }

    private static HashedWheelTimer timer()
    {
        HashedWheelTimer current = timer;
        if (current != null)
            return current;

        synchronized (AsyncCompletion.class)
        {
            if (timer == null)
            {
                NamedThreadFactory threadFactory = new NamedThreadFactory("RequestTimer");
                timer = new HashedWheelTimer(task -> {
                    Thread thread = threadFactory.newThread(task);
                    timerThread = thread;
                    return thread;
                }, 1, MILLISECONDS);
            }
            return timer;
        }
    }

    /**
     * Stops the timer; requests still waiting for it don't time out or speculate. The next request that needs it
     * starts a new one.
     */
    public static void shutdownTimer()
    {
        synchronized (AsyncCompletion.class)
        {
            if (timer != null)
                timer.stop();
            timer = null;
        }
    }

    /**
     * A task that the request executor knows the age of, as it does of a request, so that requests are refused while it
     * waits too long at the head of the queue (see {@link org.apache.cassandra.transport.Dispatcher#hasQueueCapacity()}).
     */
    private static final class QueuedCompletion extends AtomicBoolean implements RunnableDebuggableTask
    {
        private final Runnable task;
        private final LongConsumer waited;
        private final long creationTimeNanos = preciseTime.now();
        private volatile long startTimeNanos;

        private QueuedCompletion(Runnable task, LongConsumer waited)
        {
            this.task = task;
            this.waited = waited;
        }

        /**
         * Whether the caller, and no other thread, completes the request.
         */
        private boolean claim()
        {
            return compareAndSet(false, true);
        }

        @Override
        public void run()
        {
            if (!claim())
                return;

            startTimeNanos = preciseTime.now();
            waited.accept(startTimeNanos - creationTimeNanos);
            task.run();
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
            return "Completion of an asynchronous request";
        }
    }
}
