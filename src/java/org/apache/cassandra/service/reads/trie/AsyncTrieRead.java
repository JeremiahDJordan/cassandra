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

package org.apache.cassandra.service.reads.trie;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.service.AsyncCompletion;
import org.apache.cassandra.service.RequestContext;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/// A trie read of one or more partitions that completes without a thread waiting for its replicas. Once the responses, or
/// the deadline, decide its requests, `resolver` makes its result from them, in the thread-local state of the thread that
/// started the read. It runs on the thread of the last response, or on `executor` if the deadline decided the last request.
///
/// Resolving responses that can't be used as they are, for example because they differ, may read from the replicas again and
/// wait for them. As soon as a request has such responses, or fails while others are undecided, `resolver` runs on
/// `executor`, and waits there for the requests it reaches that are undecided. It does so too if a request is decided on a
/// thread that must not compare digests, as the timer. Speculation and the deadline run on the timer of [AsyncCompletion],
/// also while `resolver` waits.
///
/// The requests own the responses until `resolver` takes them, and release them if it can't.
public final class AsyncTrieRead<T>
{
    private static final Logger logger = LoggerFactory.getLogger(AsyncTrieRead.class);

    private static final AtomicReferenceFieldUpdater<AsyncTrieRead, Object> deadlineTimerUpdater =
        AtomicReferenceFieldUpdater.newUpdater(AsyncTrieRead.class, Object.class, "deadlineTimer");
    private static final AtomicReferenceFieldUpdater<AsyncTrieRead, Object> speculationTimerUpdater =
        AtomicReferenceFieldUpdater.newUpdater(AsyncTrieRead.class, Object.class, "speculationTimer");

    private final TrieReadRequest[] requests;
    private final Callable<T> resolver;
    private final ExecutorService executor;
    private final RequestContext context = RequestContext.capture();
    private final AtomicInteger undecided;
    // set by the thread that runs the resolver or hands it to the executor
    private final AtomicBoolean claimed = new AtomicBoolean();
    private final AsyncPromise<T> result = new AsyncPromise<>();
    private volatile Object deadlineTimer;
    private volatile Object speculationTimer;
    private volatile long completionWaitNanos;

    private AsyncTrieRead(TrieReadRequest[] requests, Callable<T> resolver, ExecutorService executor)
    {
        this.requests = requests;
        this.resolver = resolver;
        this.executor = executor;
        this.undecided = new AtomicInteger(requests.length);
    }

    /// Whether to start an asynchronous read of the given partitions; it then counts as in flight until
    /// [StorageProxy#finishAsyncRead()]. The calling thread waits instead for a read above the limit of such reads, and for
    /// one that contacts only this node, which has no other node to wait for.
    public static boolean tryStart(List<TrieReadPlan.SinglePartitionPlan> plans)
    {
        return !contactsOnlySelf(plans) && StorageProxy.startAsyncRead();
    }

    private static boolean contactsOnlySelf(List<TrieReadPlan.SinglePartitionPlan> plans)
    {
        for (int i = 0; i < plans.size(); i++)
        {
            EndpointsForToken contacts = plans.get(i).replicaPlan.contacts();
            if (contacts.size() != 1 || !contacts.get(0).isSelf())
                return false;
        }
        return true;
    }

    /// Completes a read from the given requests, which have been started and have the same deadline.
    static <T> AsyncTrieRead<T> of(TrieReadRequest[] requests, long deadlineNanos, Callable<T> resolver, ExecutorService executor)
    {
        AsyncTrieRead<T> read = new AsyncTrieRead<>(requests, resolver, executor);
        read.start(deadlineNanos);
        return read;
    }

    public Future<T> result()
    {
        return result;
    }

    /// The time the read waited for the executor once it was to be resolved. A read that waits on its own thread doesn't
    /// wait for that, so its latency doesn't include it.
    public long completionWaitNanos()
    {
        return completionWaitNanos;
    }

    private void start(long deadlineNanos)
    {
        result.addCallback((ignored, failure) -> {
            AsyncCompletion.cancel(deadlineTimerUpdater, this);
            AsyncCompletion.cancel(speculationTimerUpdater, this);
            // if the executor didn't take the resolver
            if (failure != null)
                releaseResponses();
        });

        long speculateAt = TrieReadRequest.NO_SPECULATION;
        for (TrieReadRequest request : requests)
            speculateAt = Math.min(speculateAt, request.speculationTime());
        boolean speculates = speculateAt < deadlineNanos;

        // for all requests before any can be decided, as the resolver may then wait for the others
        for (TrieReadRequest request : requests)
            request.leaveSpeculationToCaller(speculates);
        for (TrieReadRequest request : requests)
            request.whenDecided(() -> onDecided(request));

        try
        {
            AsyncCompletion.arm(deadlineTimerUpdater, this, deadlineNanos, this::expire);
            if (speculates && speculateAt > preciseTime.now())
                AsyncCompletion.arm(speculationTimerUpdater, this, speculateAt, this::speculate);
            else if (speculates)
                speculate();
        }
        catch (Throwable t)
        {
            logger.error("Failed to schedule the timeout of a read", t);
            expire();
        }
        // after the timeouts, which the other requests need also if one decided already takes long to complete
        checkDecided();
    }

    private void checkDecided()
    {
        for (TrieReadRequest request : requests)
            request.checkDecided();
    }

    private void expire()
    {
        for (TrieReadRequest request : requests)
            request.expire();
    }

    private void speculate()
    {
        context.run(() -> {
            for (TrieReadRequest request : requests)
            {
                try
                {
                    request.speculate();
                }
                catch (Throwable t)
                {
                    logger.error("Failed to speculate for a read", t);
                }
            }
            checkDecided();
        });
    }

    private void onDecided(TrieReadRequest request)
    {
        // claimed before the count, so that the thread that decides the last request doesn't wait for another read
        if (needsRequestThread(request))
            resolveOnExecutor();

        if (undecided.decrementAndGet() > 0)
        {
            if (!request.isSatisfied())
                resolveOnExecutor();
        }
        else if (claimed.compareAndSet(false, true))
        {
            AsyncCompletion.complete(() -> context.run(this::resolve), executor, context, result, this::addCompletionWait);
        }
    }

    private boolean needsRequestThread(TrieReadRequest request)
    {
        // once the read is claimed, the resolver compares the digests
        if (claimed.get())
            return false;
        if (AsyncCompletion.onlySignalsRequests() && request.comparesDigests())
            return true;

        try
        {
            return request.needsFurtherRead();
        }
        catch (Throwable t)
        {
            // the resolver fails with it
            return true;
        }
    }

    private void resolveOnExecutor()
    {
        if (claimed.compareAndSet(false, true))
            AsyncCompletion.execute(executor, () -> context.run(this::resolve), context, result, this::addCompletionWait);
    }

    private void resolve()
    {
        T resolved;
        try
        {
            resolved = resolver.call();
        }
        catch (Throwable t)
        {
            // before the result is seen as done, which it is before its listeners run
            releaseResponses();
            result.tryFailure(t);
            return;
        }
        result.trySuccess(resolved);
    }

    private void addCompletionWait(long nanos)
    {
        completionWaitNanos += nanos;
    }

    private void releaseResponses()
    {
        for (TrieReadRequest request : requests)
            request.cancelAndRelease();
    }
}
