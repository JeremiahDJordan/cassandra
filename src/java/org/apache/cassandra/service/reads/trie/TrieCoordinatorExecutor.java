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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.ExecutorService;
import java.util.function.UnaryOperator;
import javax.annotation.Nullable;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaCollection;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.metrics.ReadCoordinationMetrics;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Coordinator entry point for the trie read path (single-partition, concurrent `IN` groups, and range sub-queries).
///
/// Uses [TrieReadPlan] for upfront eligibility and replica planning, and [TrieReadRequest] for parallel dispatch,
/// speculative read retries, and coordinator warning aggregation.
public final class TrieCoordinatorExecutor
{
    private TrieCoordinatorExecutor()
    {
    }

    /// In-flight single-partition trie read handle supporting concurrent dispatch across `IN` groups.
    public static final class AsyncSinglePartitionRead
    {
        private final TrieReadPlan.SinglePartitionPlan plan;
        private final Dispatcher.RequestTime requestTime;
        private final long deadlineNanos;
        private final TrieReadRequest initialRequest;
        private boolean consumed;

        private AsyncSinglePartitionRead(TrieReadPlan.SinglePartitionPlan plan,
                                         Dispatcher.RequestTime requestTime,
                                         long deadlineNanos,
                                         TrieReadRequest initialRequest)
        {
            this.plan = plan;
            this.requestTime = requestTime;
            this.deadlineNanos = deadlineNanos;
            this.initialRequest = initialRequest;
        }

        /// Awaits completion, runs digest/data reconciliation, and retries once on transient write contention.
        /// Returns `null` only if persistent contention or peer eligibility change requires legacy fallback.
        @Nullable
        public TrieDataResolver.ResolvedRead awaitResolved(boolean deferRepair)
        {
            consumed = true;
            for (int attempt = 0; attempt < 2; attempt++)
            {
                if (attempt > 0 && !TrieReadEligibility.allReplicasEligible(plan.replicaPlan.readCandidates()))
                    return null;
                try
                {
                    TrieReadRequest req = attempt == 0 ? initialRequest : startSinglePartitionRequest(plan, requestTime, deadlineNanos, true);
                    return resolveSinglePartitionRequest(plan, req, requestTime, deadlineNanos, deferRepair);
                }
                catch (TrieDataResolver.TrieReadRetryException retry)
                {
                    if (Clock.Global.nanoTime() >= deadlineNanos)
                        throw new ReadTimeoutException(plan.consistencyLevel, 0, plan.replicaPlan.readQuorum(), false);
                }
            }
            return null;
        }

        @Nullable
        private TrieReadResult awaitResult()
        {
            TrieDataResolver.ResolvedRead resolved = awaitResolved(false);
            return resolved == null ? null : TrieReadResult.single(plan.command, plan.command.metadata(), resolved.response);
        }

        /// Evaluates dynamic speculation before blocking on quorum completion.
        public void maybeSpeculate()
        {
            if (!consumed)
                initialRequest.maybeSpeculateBeforeAwait();
        }

        /// Cancels this in-flight read and releases any responses already buffered.
        public void cancel()
        {
            if (!consumed)
            {
                consumed = true;
                initialRequest.cancelAndRelease();
            }
        }
    }

    /// In-flight sub-range trie read handle supporting concurrent dispatch across vnode ranges.
    public static final class AsyncRangeRead
    {
        private final TrieReadPlan.RangeSubQueryPlan plan;
        private final Dispatcher.RequestTime requestTime;
        private final long deadlineNanos;
        private final TrieReadRequest initialRequest;
        private boolean consumed;

        private AsyncRangeRead(TrieReadPlan.RangeSubQueryPlan plan,
                               Dispatcher.RequestTime requestTime,
                               long deadlineNanos,
                               TrieReadRequest initialRequest)
        {
            this.plan = plan;
            this.requestTime = requestTime;
            this.deadlineNanos = deadlineNanos;
            this.initialRequest = initialRequest;
        }

        /// Awaits completion, runs multi-replica reconciliation, and retries once on transient write contention.
        /// Returns `null` only if persistent contention or peer eligibility change requires legacy fallback.
        @Nullable
        public TrieReadResult awaitResult()
        {
            consumed = true;
            ConsistencyLevel cl = plan.replicaPlan.consistencyLevel();
            for (int attempt = 0; attempt < 2; attempt++)
            {
                if (attempt > 0 && !TrieReadEligibility.allReplicasEligible(plan.replicaPlan.readCandidates()))
                    return null;
                try
                {
                    TrieReadRequest req = attempt == 0 ? initialRequest : startRangeRequest(plan, requestTime, deadlineNanos, true);
                    TrieReadResponse.TrieDataResponse resolved = resolveRangeRequest(plan, req, requestTime, deadlineNanos);
                    return TrieReadResult.single(plan.command, plan.command.metadata(), resolved);
                }
                catch (TrieDataResolver.TrieReadRetryException retry)
                {
                    if (Clock.Global.nanoTime() >= deadlineNanos)
                        throw new ReadTimeoutException(cl, 0, plan.replicaPlan.readQuorum(), false);
                }
            }
            return null;
        }

        /// Cancels this in-flight sub-range read and releases any responses already buffered.
        public void cancel()
        {
            if (!consumed)
            {
                consumed = true;
                initialRequest.cancelAndRelease();
            }
        }
    }

    /// Starts a single-partition read asynchronously without blocking. Callers must either call
    /// [AsyncSinglePartitionRead#awaitResolved(boolean)] or [AsyncSinglePartitionRead#cancel()].
    public static AsyncSinglePartitionRead startSinglePartition(TrieReadPlan.SinglePartitionPlan plan,
                                                                Dispatcher.RequestTime requestTime,
                                                                QueryInfoTracker.ReadTracker readTracker,
                                                                boolean allowInlineLocal)
    {
        recordSinglePartitionMetrics(plan.command, plan.replicaPlan, readTracker);
        long deadlineNanos = requestTime.computeDeadline(plan.command.getTimeout(NANOSECONDS));
        TrieReadRequest req = startSinglePartitionRequest(plan, requestTime, deadlineNanos, allowInlineLocal);
        return new AsyncSinglePartitionRead(plan, requestTime, deadlineNanos, req);
    }

    /// Executes a pre-planned single-partition read synchronously.
    @Nullable
    public static TrieReadResult executeSinglePartition(TrieReadPlan.SinglePartitionPlan plan,
                                                        Dispatcher.RequestTime requestTime,
                                                        QueryInfoTracker.ReadTracker readTracker)
    {
        recordSinglePartitionMetrics(plan.command, plan.replicaPlan, readTracker);
        long deadlineNanos = requestTime.computeDeadline(plan.command.getTimeout(NANOSECONDS));
        if (plan.command.isTopK())
        {
            return executeTopK(plan.command, Collections.nCopies(plan.replicaPlan.contacts().size(), plan.command),
                               Verb.TRIE_READ_REQ, toList(plan.replicaPlan.contacts()),
                               plan.replicaPlan.readQuorum(), plan.consistencyLevel, requestTime, deadlineNanos);
        }
        TrieReadRequest req = startSinglePartitionRequest(plan, requestTime, deadlineNanos, true);
        return new AsyncSinglePartitionRead(plan, requestTime, deadlineNanos, req).awaitResult();
    }

    /// Executes pre-planned reads of partitions, other than top-k reads, without waiting for the replicas. Its result has
    /// the response of each partition, or is `null` if the trie read path can't serve one after all; it is `null` only on
    /// `executor`.
    public static AsyncTrieRead<List<TrieReadResponse.TrieDataResponse>> executeSinglePartitionsAsync(List<TrieReadPlan.SinglePartitionPlan> plans,
                                                                                                      Dispatcher.RequestTime requestTime,
                                                                                                      QueryInfoTracker.ReadTracker readTracker,
                                                                                                      ExecutorService executor)
    {
        AsyncSinglePartitionRead[] reads = startSinglePartitions(plans, requestTime, readTracker);
        return AsyncTrieRead.of(requests(reads), reads[0].deadlineNanos, () -> resolveSinglePartitions(reads), executor);
    }

    @Nullable
    private static List<TrieReadResponse.TrieDataResponse> resolveSinglePartitions(AsyncSinglePartitionRead[] reads)
    {
        List<TrieReadResponse.TrieDataResponse> responses = new ArrayList<>(reads.length);
        boolean complete = false;
        try
        {
            for (AsyncSinglePartitionRead read : reads)
            {
                TrieDataResolver.ResolvedRead resolved = read.awaitResolved(false);
                if (resolved == null)
                    return null;
                responses.add(resolved.response);
            }
            complete = true;
            return responses;
        }
        finally
        {
            if (!complete)
            {
                cancelRemaining(reads, 0);
                for (int i = 0; i < responses.size(); i++)
                    responses.get(i).release();
            }
        }
    }

    /// Starts reads of partitions concurrently; only the last may run a local read on the calling thread.
    private static AsyncSinglePartitionRead[] startSinglePartitions(List<TrieReadPlan.SinglePartitionPlan> plans,
                                                                    Dispatcher.RequestTime requestTime,
                                                                    QueryInfoTracker.ReadTracker readTracker)
    {
        AsyncSinglePartitionRead[] reads = new AsyncSinglePartitionRead[plans.size()];
        try
        {
            for (int i = 0; i < reads.length; i++)
                reads[i] = startSinglePartition(plans.get(i), requestTime, readTracker, i == reads.length - 1);
            return reads;
        }
        catch (Throwable t)
        {
            cancelRemaining(reads, 0);
            throw t;
        }
    }

    private static TrieReadRequest[] requests(AsyncSinglePartitionRead[] reads)
    {
        TrieReadRequest[] requests = new TrieReadRequest[reads.length];
        for (int i = 0; i < reads.length; i++)
            requests[i] = reads[i].initialRequest;
        return requests;
    }

    /// Convenience entrypoint that plans and executes a single-partition read if eligible.
    @Nullable
    public static TrieReadResult tryExecuteSinglePartition(SinglePartitionReadCommand command,
                                                           ConsistencyLevel consistencyLevel,
                                                           Dispatcher.RequestTime requestTime)
    {
        return tryExecuteSinglePartition(command, consistencyLevel, requestTime, QueryInfoTracker.ReadTracker.NOOP);
    }

    @Nullable
    public static TrieReadResult tryExecuteSinglePartition(SinglePartitionReadCommand command,
                                                           ConsistencyLevel consistencyLevel,
                                                           Dispatcher.RequestTime requestTime,
                                                           QueryInfoTracker.ReadTracker readTracker)
    {
        TrieReadPlan.SinglePartitionPlan plan = TrieReadPlan.planSinglePartition(command, consistencyLevel);
        return plan == null ? null : executeSinglePartition(plan, requestTime, readTracker);
    }

    /// Executes a pre-planned single-partition or multi-partition `IN` group, dispatching all partitions concurrently
    /// before awaiting and reconciling them in partition order.
    @Nullable
    public static PartitionIterator executeSinglePartitionGroup(TrieReadPlan.SinglePartitionGroupPlan groupPlan,
                                                                Dispatcher.RequestTime requestTime,
                                                                QueryInfoTracker.ReadTracker readTracker)
    {
        List<TrieReadPlan.SinglePartitionPlan> plans = groupPlan.plans;
        int cmdCount = plans.size();
        if (cmdCount == 0)
            return null;
        if (cmdCount == 1)
        {
            TrieReadResult single = executeSinglePartition(plans.get(0), requestTime, readTracker);
            return single == null ? null : single.toPartitionIterator(readTracker);
        }

        AsyncSinglePartitionRead[] inFlight = startSinglePartitions(plans, requestTime, readTracker);
        try
        {
            for (int i = 0; i < cmdCount; i++)
                inFlight[i].maybeSpeculate();
        }
        catch (Throwable t)
        {
            cancelRemaining(inFlight, 0);
            throw t;
        }
        return resolveGroup(plans, inFlight, readTracker);
    }

    /// Awaits and reconciles the reads of a group in partition order. The returned iterator sends the repairs of a
    /// partition, and waits for them, when it reaches the partition.
    @Nullable
    private static PartitionIterator resolveGroup(List<TrieReadPlan.SinglePartitionPlan> plans,
                                                  AsyncSinglePartitionRead[] inFlight,
                                                  QueryInfoTracker.ReadTracker readTracker)
    {
        int cmdCount = inFlight.length;
        TrieReadResult[] resolvedResults = new TrieReadResult[cmdCount];
        TrieBlockingReadRepair[] deferredRepairs = new TrieBlockingReadRepair[cmdCount];
        try
        {
            for (int i = 0; i < cmdCount; i++)
            {
                TrieDataResolver.ResolvedRead resolved = inFlight[i].awaitResolved(true);
                if (resolved == null)
                {
                    cancelRemaining(inFlight, i + 1);
                    releaseResults(resolvedResults, i);
                    return null;
                }
                SinglePartitionReadCommand cmd = plans.get(i).command;
                resolvedResults[i] = TrieReadResult.single(cmd, cmd.metadata(), resolved.response);
                deferredRepairs[i] = resolved.pendingRepair;
            }
        }
        catch (Throwable t)
        {
            cancelRemaining(inFlight, 0);
            releaseResults(resolvedResults, cmdCount);
            throw t;
        }

        return new PartitionIterator()
        {
            private int nextIndex = 0;
            private PartitionIterator current;

            @Override
            public boolean hasNext()
            {
                while (true)
                {
                    if (current != null && current.hasNext())
                        return true;
                    if (current != null)
                    {
                        current.close();
                        current = null;
                    }
                    if (nextIndex >= cmdCount)
                        return false;
                    int idx = nextIndex++;
                    if (deferredRepairs[idx] != null)
                    {
                        deferredRepairs[idx].sendAndAwaitWrites(ReplicaPlan.shared(plans.get(idx).replicaPlan));
                        deferredRepairs[idx] = null;
                    }
                    current = resolvedResults[idx].toPartitionIterator(readTracker);
                }
            }

            @Override
            public RowIterator next()
            {
                if (!hasNext())
                    throw new NoSuchElementException();
                return current.next();
            }

            @Override
            public void close()
            {
                if (current != null)
                {
                    current.close();
                    current = null;
                }
                releaseResults(resolvedResults, cmdCount);
                nextIndex = cmdCount;
            }
        };
    }

    /// As [#executeSinglePartitionGroup], but without waiting for the replicas. `afterRead` makes the result of the read
    /// from what that method returns; if that is `null`, it runs on `executor` and may block.
    public static AsyncTrieRead<PartitionIterator> executeSinglePartitionGroupAsync(TrieReadPlan.SinglePartitionGroupPlan groupPlan,
                                                                                    Dispatcher.RequestTime requestTime,
                                                                                    QueryInfoTracker.ReadTracker readTracker,
                                                                                    UnaryOperator<PartitionIterator> afterRead,
                                                                                    ExecutorService executor)
    {
        AsyncSinglePartitionRead[] reads = startSinglePartitions(groupPlan.plans, requestTime, readTracker);
        return AsyncTrieRead.of(requests(reads), reads[0].deadlineNanos, () -> {
            if (reads.length > 1)
                return afterRead.apply(resolveGroup(groupPlan.plans, reads, readTracker));
            TrieReadResult single = reads[0].awaitResult();
            return afterRead.apply(single == null ? null : single.toPartitionIterator(readTracker));
        }, executor);
    }

    /// Starts a pre-planned sub-range read asynchronously so callers can execute multiple sub-ranges concurrently.
    public static AsyncRangeRead startRangeSubQuery(TrieReadPlan.RangeSubQueryPlan plan,
                                                    Dispatcher.RequestTime requestTime,
                                                    boolean allowInlineLocal)
    {
        long deadlineNanos = requestTime.computeDeadline(plan.command.getTimeout(NANOSECONDS));
        TrieReadRequest req = startRangeRequest(plan, requestTime, deadlineNanos, allowInlineLocal);
        return new AsyncRangeRead(plan, requestTime, deadlineNanos, req);
    }

    /// Executes a pre-planned sub-range read synchronously.
    @Nullable
    public static TrieReadResult executeRangeSubQuery(TrieReadPlan.RangeSubQueryPlan plan,
                                                      Dispatcher.RequestTime requestTime)
    {
        return startRangeSubQuery(plan, requestTime, true).awaitResult();
    }

    /// Executes a pre-planned top-k range read over all sub-ranges' replica union.
    @Nullable
    public static TrieReadResult executeTopKRange(TrieReadPlan.TopKRangePlan plan,
                                                  Dispatcher.RequestTime requestTime,
                                                  QueryInfoTracker.ReadTracker readTracker)
    {
        recordReadCoordinationMetrics(plan.replicaPlan);
        readTracker.onReplicaPlan(plan.replicaPlan);
        ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(plan.command.metadata().keyspace);
        if (plan.replicaPlan.lookup(FBUtilities.getBroadcastAddressAndPort()) != null)
            metrics.rangeMetrics.localRequests.mark();
        else
            metrics.rangeMetrics.remoteRequests.mark();
        long deadlineNanos = requestTime.computeDeadline(plan.command.getTimeout(NANOSECONDS));
        return executeTopK(plan.command, plan.commands, Verb.TRIE_RANGE_REQ, toList(plan.replicaPlan.contacts()),
                           plan.replicaPlan.readQuorum(), plan.consistencyLevel, requestTime, deadlineNanos);
    }

    @Nullable
    public static TrieReadResult tryExecuteTopKRange(PartitionRangeReadCommand command,
                                                     ConsistencyLevel consistencyLevel,
                                                     Dispatcher.RequestTime requestTime)
    {
        return tryExecuteTopKRange(command, consistencyLevel, requestTime, QueryInfoTracker.ReadTracker.NOOP);
    }

    @Nullable
    public static TrieReadResult tryExecuteTopKRange(PartitionRangeReadCommand command,
                                                     ConsistencyLevel consistencyLevel,
                                                     Dispatcher.RequestTime requestTime,
                                                     QueryInfoTracker.ReadTracker readTracker)
    {
        TrieReadPlan.TopKRangePlan plan = TrieReadPlan.planTopKRange(command, consistencyLevel);
        return plan == null ? null : executeTopKRange(plan, requestTime, readTracker);
    }

    private static TrieReadRequest startSinglePartitionRequest(TrieReadPlan.SinglePartitionPlan plan,
                                                               Dispatcher.RequestTime requestTime,
                                                               long deadlineNanos,
                                                               boolean allowInlineLocal)
    {
        EndpointsForToken contacts = plan.replicaPlan.contacts();
        int blockFor = plan.replicaPlan.readQuorum();
        TrieReadRequest.SpeculationMode specMode = TrieReadRequest.SpeculationMode.of(plan.retryPolicy, plan.replicaPlan, plan.consistencyLevel);

        TrieReadRequest.ResponseUse singleUse = plan.countsRows ? TrieReadRequest.ResponseUse.COUNT : TrieReadRequest.ResponseUse.SINGLE;

        // Filtered reads never merge responses of several replicas (see TrieReadEligibility#isEligible).
        if (blockFor == 1 && (plan.command.indexQueryPlan() != null || specMode == TrieReadRequest.SpeculationMode.NONE))
        {
            TrieReadRequest req = TrieReadRequest.simple(Collections.singletonList(contacts.get(0)),
                                                         Collections.singletonList(plan.command),
                                                         Verb.TRIE_READ_REQ,
                                                         plan.consistencyLevel,
                                                         1,
                                                         singleUse,
                                                         plan.command,
                                                         requestTime,
                                                         deadlineNanos);
            req.start(allowInlineLocal);
            return req;
        }

        boolean alwaysSpeculate = specMode == TrieReadRequest.SpeculationMode.ALWAYS;
        int initialCount = alwaysSpeculate ? contacts.size() : Math.min(blockFor, contacts.size());
        int initialDataCount = alwaysSpeculate && initialCount > 1 ? 2 : 1;

        List<Replica> queriedReplicas = new ArrayList<>(initialCount);
        List<ReadCommand> commands = new ArrayList<>(initialCount);
        for (int i = 0; i < initialCount; i++)
        {
            Replica r = contacts.get(i);
            queriedReplicas.add(r);
            commands.add(i < initialDataCount ? plan.command : plan.command.copyAsDigestQuery(r));
        }

        if (alwaysSpeculate)
            plan.cfs.metric.speculativeRetries.inc();

        TrieReadRequest req = new TrieReadRequest(queriedReplicas,
                                                  commands,
                                                  Verb.TRIE_READ_REQ,
                                                  plan.consistencyLevel,
                                                  blockFor,
                                                  true,
                                                  blockFor == 1 ? singleUse : useOfSeveral(plan.command),
                                                  plan.cfs,
                                                  plan.replicaPlan,
                                                  plan.command,
                                                  specMode,
                                                  requestTime,
                                                  deadlineNanos);
        req.start(allowInlineLocal);
        return req;
    }

    /// Projected responses are read first if that saves something, and the full ones only if those differ.
    private static TrieReadRequest.ResponseUse useOfSeveral(ReadCommand command)
    {
        return TrieReadEligibility.isProjected(command) ? TrieReadRequest.ResponseUse.COMPARED : TrieReadRequest.ResponseUse.MERGED;
    }

    private static TrieDataResolver.ResolvedRead resolveSinglePartitionRequest(TrieReadPlan.SinglePartitionPlan plan,
                                                                               TrieReadRequest initialRequest,
                                                                               Dispatcher.RequestTime requestTime,
                                                                               long deadlineNanos,
                                                                               boolean deferRepair)
    {
        TrieReadRequest.ParallelReadResult initialResult = initialRequest.await();

        TrieReadResponse.TrieDataResponse dataRsp = null;
        Replica dataReplica = null;
        List<Replica> respondingReplicas = new ArrayList<>(initialResult.replicas.size());
        List<TrieReadResponse> respondingPayloads = new ArrayList<>(initialResult.replicas.size());
        for (int i = 0; i < initialResult.responses.length; i++)
        {
            TrieReadResponse rsp = initialResult.responses[i];
            if (rsp == null)
                continue;
            respondingReplicas.add(initialResult.replicas.get(i));
            respondingPayloads.add(rsp);
            if (dataRsp == null && !rsp.isDigestResponse())
            {
                dataRsp = (TrieReadResponse.TrieDataResponse) rsp;
                dataReplica = initialResult.replicas.get(i);
            }
        }

        assert dataRsp != null : "Parallel single-partition read completed without a data response";
        if (respondingPayloads.size() == 1 || plan.replicaPlan.readQuorum() == 1)
        {
            boolean isUsable = hasSchemaOf(plan.command, dataRsp);
            releaseAllBut(isUsable ? dataRsp : null, respondingPayloads);
            if (!isUsable)
                dataRsp = sendSingleRequest(dataReplica, plan.command, Verb.TRIE_READ_REQ, plan.consistencyLevel, 1, requestTime, deadlineNanos);
            return new TrieDataResolver.ResolvedRead(dataRsp, null);
        }

        if (areEqual(initialRequest, dataRsp, respondingPayloads, plan.command))
        {
            releaseAllBut(dataRsp, respondingPayloads);
            return new TrieDataResolver.ResolvedRead(dataRsp, null);
        }

        // The data cannot be used as it is. Fetch full data from every responding replica that did not send it and run
        // TrieDataResolver.
        if (initialRequest.isProjected())
            releaseAllBut(null, respondingPayloads);
        List<TrieDataResolver.ReplicaResponse> allData = new ArrayList<>(respondingReplicas.size());
        List<Replica> needDataReplicas = new ArrayList<>(respondingReplicas.size());
        List<ReadCommand> dataCommands = new ArrayList<>(respondingReplicas.size());
        for (int i = 0; i < respondingReplicas.size(); i++)
        {
            Replica r = respondingReplicas.get(i);
            TrieReadResponse rsp = respondingPayloads.get(i);
            if (!rsp.isDigestResponse() && !initialRequest.isProjected())
            {
                allData.add(new TrieDataResolver.ReplicaResponse(r, (TrieReadResponse.TrieDataResponse) rsp));
            }
            else
            {
                needDataReplicas.add(r);
                dataCommands.add(plan.command);
            }
        }

        try
        {
            if (!needDataReplicas.isEmpty())
            {
                TrieReadRequest fullReq = TrieReadRequest.simple(needDataReplicas,
                                                                 dataCommands,
                                                                 Verb.TRIE_READ_REQ,
                                                                 plan.consistencyLevel,
                                                                 needDataReplicas.size(),
                                                                 TrieReadRequest.ResponseUse.MERGED,
                                                                 plan.command,
                                                                 requestTime,
                                                                 deadlineNanos);
                fullReq.start(true);
                TrieReadRequest.ParallelReadResult fullResult = fullReq.await();
                for (int i = 0; i < fullResult.responses.length; i++)
                {
                    if (fullResult.responses[i] != null)
                        allData.add(new TrieDataResolver.ReplicaResponse(needDataReplicas.get(i),
                                                                         (TrieReadResponse.TrieDataResponse) fullResult.responses[i]));
                }
            }

            TrieDataResolver.ResolvedRead resolved = TrieDataResolver.resolveWithDeferredRepair(
                plan.command,
                plan.command.metadata(),
                plan.consistencyLevel,
                requestTime,
                allData,
                (replica, followUp, remNanos) -> sendSingleRequest(replica, followUp, Verb.TRIE_READ_REQ, plan.consistencyLevel, 1,
                                                                   requestTime, Clock.Global.nanoTime() + remNanos));
            if (!deferRepair && resolved.pendingRepair != null)
            {
                try
                {
                    resolved.pendingRepair.sendAndAwaitWrites(ReplicaPlan.shared(plan.replicaPlan));
                }
                catch (Throwable t)
                {
                    resolved.response.release();
                    throw t;
                }
                return new TrieDataResolver.ResolvedRead(resolved.response, null);
            }
            return resolved;
        }
        finally
        {
            for (int i = 0; i < allData.size(); i++)
                allData.get(i).response.release();
        }
    }

    /// Whether the replica knows the same columns as this node. If not, its response can have cells of a column that is not known
    /// here, which a digest needs the type of. One that leaves out what is not queried does not tell which rows exist then, as
    /// the cell that it has for a row can be of a column that was dropped.
    private static boolean hasSchemaOf(ReadCommand command, TrieReadResponse.TrieDataResponse data)
    {
        return data.tableSchemaVersion.equals(TrieReadMergeResolver.tableSchemaVersion(command.metadata()));
    }

    /// Whether all responses have the digest of `data`, which is one of them, so that it can be used. Projected ones cannot if
    /// they only have a summary of the deletions, as that is not in the digest. Releases them if it fails.
    private static boolean areEqual(TrieReadRequest request, TrieReadResponse.TrieDataResponse data, List<TrieReadResponse> responses, ReadCommand command)
    {
        try
        {
            return haveDigestOf(data, responses, request.isProjected(), command);
        }
        catch (Throwable t)
        {
            releaseAllBut(null, responses);
            throw t;
        }
    }

    private static boolean haveDigestOf(TrieReadResponse.TrieDataResponse data, List<TrieReadResponse> responses, boolean areProjected, ReadCommand command)
    {
        if (areProjected && data.summaryMode() == TrieSummaryMode.SUMMARIZED)
            return false;
        for (int i = 0; i < responses.size(); i++)
        {
            if (!responses.get(i).isDigestResponse() && !hasSchemaOf(command, (TrieReadResponse.TrieDataResponse) responses.get(i)))
                return false;
        }
        ByteBuffer expectedDigest = data.withMetadata(command.metadata()).digest();
        for (int i = 0; i < responses.size(); i++)
        {
            TrieReadResponse response = responses.get(i);
            if (!response.isDigestResponse())
                ((TrieReadResponse.TrieDataResponse) response).withMetadata(command.metadata());
            if (!expectedDigest.equals(response.digest()))
                return false;
        }
        return true;
    }

    /// Whether [#resolveSinglePartitionRequest] can use the responses that satisfy a read of one partition as they are.
    /// Otherwise it may read from the replicas again and wait for them.
    static boolean areUsable(List<TrieReadResponse> responses, boolean areProjected, int blockFor, ReadCommand command)
    {
        TrieReadResponse.TrieDataResponse data = null;
        for (int i = 0; i < responses.size() && data == null; i++)
        {
            if (!responses.get(i).isDigestResponse())
                data = (TrieReadResponse.TrieDataResponse) responses.get(i);
        }
        assert data != null : "A read of one partition was satisfied without a data response";
        return responses.size() == 1 || blockFor == 1
               ? hasSchemaOf(command, data)
               : haveDigestOf(data, responses, areProjected, command);
    }

    private static void releaseAllBut(@Nullable TrieReadResponse used, List<TrieReadResponse> responses)
    {
        for (int i = 0; i < responses.size(); i++)
        {
            if (responses.get(i) != used)
                responses.get(i).release();
        }
    }

    private static TrieReadRequest startRangeRequest(TrieReadPlan.RangeSubQueryPlan plan,
                                                     Dispatcher.RequestTime requestTime,
                                                     long deadlineNanos,
                                                     boolean allowInlineLocal)
    {
        EndpointsForRange contacts = plan.replicaPlan.contacts();
        ConsistencyLevel cl = plan.replicaPlan.consistencyLevel();
        int blockFor = plan.replicaPlan.readQuorum();

        TrieReadRequest.ResponseUse use = contacts.size() == 1 ? TrieReadRequest.ResponseUse.SINGLE : useOfSeveral(plan.command);
        List<Replica> queried = new ArrayList<>(contacts.size());
        List<ReadCommand> cmds = new ArrayList<>(contacts.size());
        for (int i = 0; i < contacts.size(); i++)
        {
            queried.add(contacts.get(i));
            cmds.add(i > 0 && use == TrieReadRequest.ResponseUse.COMPARED ? plan.command.copyAsDigestQuery(contacts.get(i)) : plan.command);
        }

        TrieReadRequest req = TrieReadRequest.simple(queried, cmds, Verb.TRIE_RANGE_REQ, cl,
                                                     contacts.size() == 1 ? 1 : blockFor,
                                                     use,
                                                     plan.command, requestTime, deadlineNanos);
        req.start(allowInlineLocal);
        return req;
    }

    private static TrieReadResponse.TrieDataResponse resolveRangeRequest(TrieReadPlan.RangeSubQueryPlan plan,
                                                                         TrieReadRequest req,
                                                                         Dispatcher.RequestTime requestTime,
                                                                         long deadlineNanos)
    {
        TrieReadRequest.ParallelReadResult result = req.await();
        if (plan.replicaPlan.contacts().size() == 1)
        {
            TrieReadResponse.TrieDataResponse only = (TrieReadResponse.TrieDataResponse) result.responses[0];
            if (hasSchemaOf(plan.command, only))
                return only;
            only.release();
            return sendSingleRequest(result.replicas.get(0), plan.command, Verb.TRIE_RANGE_REQ, plan.replicaPlan.consistencyLevel(), 1,
                                     requestTime, deadlineNanos);
        }

        if (req.isProjected())
        {
            List<Replica> replicas = new ArrayList<>(result.responses.length);
            List<ReadCommand> commands = new ArrayList<>(result.responses.length);
            List<TrieReadResponse> projected = new ArrayList<>(result.responses.length);
            for (int i = 0; i < result.responses.length; i++)
            {
                if (result.responses[i] == null)
                    continue;
                replicas.add(result.replicas.get(i));
                commands.add(plan.command);
                projected.add(result.responses[i]);
            }
            // Only the first replica was asked for data.
            TrieReadResponse.TrieDataResponse data = (TrieReadResponse.TrieDataResponse) projected.get(0);
            if (areEqual(req, data, projected, plan.command))
            {
                releaseAllBut(data, projected);
                return data;
            }
            releaseAllBut(null, projected);

            TrieReadRequest fullReq = TrieReadRequest.simple(replicas, commands, Verb.TRIE_RANGE_REQ, plan.replicaPlan.consistencyLevel(),
                                                             replicas.size(), TrieReadRequest.ResponseUse.MERGED,
                                                             plan.command, requestTime, deadlineNanos);
            fullReq.start(true);
            result = fullReq.await();
        }

        List<TrieDataResolver.ReplicaResponse> dataList = new ArrayList<>(result.responses.length);
        for (int i = 0; i < result.responses.length; i++)
        {
            if (result.responses[i] != null)
                dataList.add(new TrieDataResolver.ReplicaResponse(result.replicas.get(i),
                                                                  (TrieReadResponse.TrieDataResponse) result.responses[i]));
        }

        ConsistencyLevel cl = plan.replicaPlan.consistencyLevel();
        try
        {
            TrieDataResolver.ResolvedRead resolved = TrieDataResolver.resolveWithDeferredRepair(
                plan.command,
                plan.command.metadata(),
                cl,
                requestTime,
                dataList,
                (replica, followUp, remNanos) -> sendSingleRequest(
                    replica,
                    followUp,
                    followUp.isSinglePartitionRead() ? Verb.TRIE_READ_REQ : Verb.TRIE_RANGE_REQ,
                    cl,
                    1,
                    requestTime,
                    Clock.Global.nanoTime() + remNanos));
            if (resolved.pendingRepair != null)
            {
                try
                {
                    resolved.pendingRepair.sendAndAwaitWrites(ReplicaPlan.shared(plan.replicaPlan));
                }
                catch (Throwable t)
                {
                    resolved.response.release();
                    throw t;
                }
            }
            return resolved.response;
        }
        finally
        {
            for (int i = 0; i < dataList.size(); i++)
                dataList.get(i).response.release();
        }
    }

    @Nullable
    private static TrieReadResult executeTopK(ReadCommand command,
                                              List<ReadCommand> commands,
                                              Verb verb,
                                              List<Replica> contacts,
                                              int blockFor,
                                              ConsistencyLevel cl,
                                              Dispatcher.RequestTime requestTime,
                                              long deadlineNanos)
    {
        TrieReadRequest req = TrieReadRequest.simple(contacts, commands, verb, cl, blockFor, TrieReadRequest.ResponseUse.MERGED, command, requestTime, deadlineNanos);
        req.start(true);
        TrieReadRequest.ParallelReadResult result = req.await();
        List<TrieDataResolver.ReplicaResponse> responses = new ArrayList<>(result.responses.length);
        for (int i = 0; i < result.responses.length; i++)
        {
            if (result.responses[i] != null)
                responses.add(new TrieDataResolver.ReplicaResponse(result.replicas.get(i),
                                                                   (TrieReadResponse.TrieDataResponse) result.responses[i]));
        }
        return TrieTopKResolver.resolve(command, cl, requestTime, responses);
    }

    private static TrieReadResponse.TrieDataResponse sendSingleRequest(Replica target,
                                                                       ReadCommand command,
                                                                       Verb verb,
                                                                       ConsistencyLevel cl,
                                                                       int blockFor,
                                                                       Dispatcher.RequestTime requestTime,
                                                                       long deadlineNanos)
    {
        TrieReadRequest req = TrieReadRequest.simple(Collections.singletonList(target),
                                                     Collections.singletonList(command),
                                                     verb, cl, blockFor, TrieReadRequest.ResponseUse.MERGED, command, requestTime, deadlineNanos);
        req.start(true);
        return (TrieReadResponse.TrieDataResponse) req.await().responses[0];
    }

    private static void recordSinglePartitionMetrics(SinglePartitionReadCommand command,
                                                     ReplicaPlan.ForTokenRead replicaPlan,
                                                     QueryInfoTracker.ReadTracker readTracker)
    {
        recordReadCoordinationMetrics(replicaPlan);
        readTracker.onReplicaPlan(replicaPlan);
        ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(command.metadata().keyspace);
        if (replicaPlan.lookup(FBUtilities.getBroadcastAddressAndPort()) != null)
            metrics.readMetrics.localRequests.mark();
        else
            metrics.readMetrics.remoteRequests.mark();
    }

    private static void recordReadCoordinationMetrics(ReplicaPlan.ForRead<?, ?> replicaPlan)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        boolean selfInCandidates = false;
        for (Replica replica : replicaPlan.readCandidates())
        {
            if (replica.endpoint().equals(self))
            {
                selfInCandidates = true;
                break;
            }
        }
        if (!selfInCandidates)
        {
            ReadCoordinationMetrics.nonreplicaRequests.inc();
            return;
        }
        for (Replica replica : replicaPlan.contacts())
        {
            if (replica.endpoint().equals(self))
                return;
        }
        ReadCoordinationMetrics.preferredOtherReplicas.inc();
    }

    private static List<Replica> toList(ReplicaCollection<?> replicas)
    {
        List<Replica> list = new ArrayList<>(replicas.size());
        for (Replica replica : replicas)
            list.add(replica);
        return list;
    }

    private static void cancelRemaining(AsyncSinglePartitionRead[] reads, int fromIdx)
    {
        for (int i = fromIdx; i < reads.length; i++)
        {
            if (reads[i] != null)
                reads[i].cancel();
        }
    }

    private static void releaseResults(TrieReadResult[] results, int count)
    {
        for (int i = 0; i < count; i++)
        {
            if (results[i] != null)
            {
                results[i].release();
                results[i] = null;
            }
        }
    }
}
