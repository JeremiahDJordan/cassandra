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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaCollection;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.metrics.ReadCoordinationMetrics;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.reads.AlwaysSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.NeverSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.SpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningContext;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MonotonicClock;

import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Coordinator entry point for the trie read path (single-partition and range sub-queries).
///
/// Implements the digest fast path (`CL > ONE`: 1 data + `blockFor - 1` digests, returning the winning
/// `TrieDataResponse` cursor-free when all digests match), speculative read retry, coordinator warning tracking,
/// multi-replica reconciliation via [TrieDataResolver] on digest mismatch or range reads, and retry-once + clean
/// legacy fallback (`null` return) if deletion-check rounds hit persistent concurrent write or schema contention.
public final class TrieCoordinatorExecutor
{
    private static final Logger logger = LoggerFactory.getLogger(TrieCoordinatorExecutor.class);

    private static final List<MessageFlag> READ_FLAGS_BASE =
        Collections.singletonList(MessageFlag.CALL_BACK_ON_FAILURE);
    private static final List<MessageFlag> READ_FLAGS_WITH_WARNINGS =
        Collections.unmodifiableList(Arrays.asList(MessageFlag.CALL_BACK_ON_FAILURE, MessageFlag.TRACK_WARNINGS));

    private TrieCoordinatorExecutor()
    {
    }

    /// Executes a single-partition read via the trie read path if eligible, returning `null` to signal the caller
    /// to execute the standard legacy read path (ineligible table/command/peers or persistent contention).
    @Nullable
    public static TrieReadResult tryExecuteSinglePartition(SinglePartitionReadCommand command,
                                                           ConsistencyLevel consistencyLevel,
                                                           Dispatcher.RequestTime requestTime)
    {
        return tryExecuteSinglePartition(command, consistencyLevel, requestTime, QueryInfoTracker.ReadTracker.NOOP);
    }

    /// Executes a single-partition read via the trie read path if eligible, recording replica-plan and client-request
    /// metrics identically to the legacy coordinator path.
    @Nullable
    public static TrieReadResult tryExecuteSinglePartition(SinglePartitionReadCommand command,
                                                           ConsistencyLevel consistencyLevel,
                                                           Dispatcher.RequestTime requestTime,
                                                           QueryInfoTracker.ReadTracker readTracker)
    {
        Keyspace keyspace = Keyspace.open(command.metadata().keyspace);
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(command.metadata().id);
        SpeculativeRetryPolicy retryPolicy = cfs.metadata().params.speculativeRetry;

        ReplicaPlan.ForTokenRead replicaPlan = ReplicaPlans.forRead(keyspace,
                                                                    command.partitionKey().getToken(),
                                                                    command.indexQueryPlan(),
                                                                    consistencyLevel,
                                                                    retryPolicy);

        boolean trackRepaired = DatabaseDescriptor.getRepairedDataTrackingForPartitionReadsEnabled();
        if (!TrieReadEligibility.isEligible(command, replicaPlan, trackRepaired))
            return null;

        recordReadCoordinationMetrics(replicaPlan);
        readTracker.onReplicaPlan(replicaPlan);
        ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(command.metadata().keyspace);
        if (replicaPlan.lookup(FBUtilities.getBroadcastAddressAndPort()) != null)
            metrics.readMetrics.localRequests.mark();
        else
            metrics.readMetrics.remoteRequests.mark();

        long deadlineNanos = requestTime.computeDeadline(command.getTimeout(NANOSECONDS));
        if (command.isTopK())
            return executeTopK(command, Collections.nCopies(replicaPlan.contacts().size(), command), Verb.TRIE_READ_REQ, toList(replicaPlan.contacts()), replicaPlan.readQuorum(), consistencyLevel, requestTime, deadlineNanos);

        for (int attempt = 0; attempt < 2; attempt++)
        {
            if (attempt > 0 && !TrieReadEligibility.allReplicasEligible(replicaPlan.readCandidates()))
                return null;

            try
            {
                TrieDataResolver.ResolvedRead resolved =
                    executeSinglePartitionOnce(cfs, retryPolicy, command, replicaPlan, consistencyLevel, requestTime, deadlineNanos, false);
                return TrieReadResult.single(command, command.metadata(), resolved.response);
            }
            catch (TrieDataResolver.TrieReadRetryException retry)
            {
                if (Clock.Global.nanoTime() >= deadlineNanos)
                    throw new ReadTimeoutException(consistencyLevel, 0, replicaPlan.readQuorum(), false);
                // Retry once from Step 1; if contention persists on attempt 1, fall back cleanly to legacy read path.
            }
        }
        return null;
    }

    /// Executes a multi-partition `IN` group via the trie read path when every command in the group is eligible,
    /// returning `null` to let the caller fall through to parallel legacy batching without partial side effects.
    /// Reads and reconciliation run synchronously inside this call so `StorageProxy.readRegular` accounts for full
    /// latency and exceptions; read repairs are dispatched lazily only when each partition is actually iterated.
    @Nullable
    public static PartitionIterator tryExecuteSinglePartitionGroup(List<SinglePartitionReadCommand> commands,
                                                                   ConsistencyLevel consistencyLevel,
                                                                   Dispatcher.RequestTime requestTime,
                                                                   QueryInfoTracker.ReadTracker readTracker)
    {
        int cmdCount = commands.size();
        if (cmdCount == 0 || !TrieReadEligibility.isGroupEligible(commands))
            return null;

        boolean trackRepaired = DatabaseDescriptor.getRepairedDataTrackingForPartitionReadsEnabled();
        ReplicaPlan.ForTokenRead[] plans = new ReplicaPlan.ForTokenRead[cmdCount];
        ColumnFamilyStore[] stores = new ColumnFamilyStore[cmdCount];
        SpeculativeRetryPolicy[] policies = new SpeculativeRetryPolicy[cmdCount];

        for (int i = 0; i < cmdCount; i++)
        {
            SinglePartitionReadCommand cmd = commands.get(i);
            Keyspace keyspace = Keyspace.open(cmd.metadata().keyspace);
            ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(cmd.metadata().id);
            SpeculativeRetryPolicy retryPolicy = cfs.metadata().params.speculativeRetry;
            ReplicaPlan.ForTokenRead plan = ReplicaPlans.forRead(keyspace,
                                                                 cmd.partitionKey().getToken(),
                                                                 cmd.indexQueryPlan(),
                                                                 consistencyLevel,
                                                                 retryPolicy);
            if (!TrieReadEligibility.isEligible(cmd, plan, trackRepaired))
                return null;
            plans[i] = plan;
            stores[i] = cfs;
            policies[i] = retryPolicy;
        }

        TrieReadResult[] resolvedResults = new TrieReadResult[cmdCount];
        TrieBlockingReadRepair[] deferredRepairs = new TrieBlockingReadRepair[cmdCount];

        try
        {
            for (int i = 0; i < cmdCount; i++)
            {
                SinglePartitionReadCommand cmd = commands.get(i);
                ReplicaPlan.ForTokenRead plan = plans[i];
                recordReadCoordinationMetrics(plan);
                readTracker.onReplicaPlan(plan);
                ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(cmd.metadata().keyspace);
                if (plan.lookup(FBUtilities.getBroadcastAddressAndPort()) != null)
                    metrics.readMetrics.localRequests.mark();
                else
                    metrics.readMetrics.remoteRequests.mark();

                long deadlineNanos = requestTime.computeDeadline(cmd.getTimeout(NANOSECONDS));
                TrieDataResolver.ResolvedRead resolved = null;
                for (int attempt = 0; attempt < 2; attempt++)
                {
                    if (attempt > 0 && !TrieReadEligibility.allReplicasEligible(plan.readCandidates()))
                        break;
                    try
                    {
                        resolved = executeSinglePartitionOnce(stores[i], policies[i], cmd, plan, consistencyLevel, requestTime, deadlineNanos, true);
                        break;
                    }
                    catch (TrieDataResolver.TrieReadRetryException retry)
                    {
                        if (Clock.Global.nanoTime() >= deadlineNanos)
                            throw new ReadTimeoutException(consistencyLevel, 0, plan.readQuorum(), false);
                    }
                }
                if (resolved == null)
                {
                    releaseResults(resolvedResults, i);
                    return null;
                }
                resolvedResults[i] = TrieReadResult.single(cmd, cmd.metadata(), resolved.response);
                deferredRepairs[i] = resolved.pendingRepair;
            }
        }
        catch (Throwable t)
        {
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
                        deferredRepairs[idx].sendAndAwaitWrites(ReplicaPlan.shared(plans[idx]));
                        deferredRepairs[idx] = null;
                    }
                    current = resolvedResults[idx].toPartitionIterator();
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

    /// Executes a single sub-range of a [PartitionRangeReadCommand] via the trie read path if eligible, returning
    /// `null` to signal the caller to fall back cleanly to the standard legacy range query.
    @Nullable
    public static TrieReadResult tryExecuteRangeSubQuery(PartitionRangeReadCommand rangeCommand,
                                                         ReplicaPlan.ForRangeRead replicaPlan,
                                                         boolean trackRepairedStatus,
                                                         Dispatcher.RequestTime requestTime)
    {
        if (!TrieReadEligibility.isEligible(rangeCommand, replicaPlan, trackRepairedStatus))
            return null;

        long deadlineNanos = requestTime.computeDeadline(rangeCommand.getTimeout(NANOSECONDS));
        ConsistencyLevel cl = replicaPlan.consistencyLevel();

        for (int attempt = 0; attempt < 2; attempt++)
        {
            if (attempt > 0 && !TrieReadEligibility.allReplicasEligible(replicaPlan.readCandidates()))
                return null;

            try
            {
                TrieReadResponse.TrieDataResponse resolved = executeRangeOnce(rangeCommand, replicaPlan, cl, requestTime, deadlineNanos);
                return TrieReadResult.single(rangeCommand, rangeCommand.metadata(), resolved);
            }
            catch (TrieDataResolver.TrieReadRetryException retry)
            {
                if (Clock.Global.nanoTime() >= deadlineNanos)
                    throw new ReadTimeoutException(cl, 0, replicaPlan.readQuorum(), false);
            }
        }
        return null;
    }

    /// Executes a top-k [PartitionRangeReadCommand] over its whole range on the trie read path, querying the union of
    /// the replicas of its sub-ranges at once as `ScanAllRangesCommandIterator` does, without read repair or short
    /// read protection. Returns `null` to signal the caller to run the legacy read instead.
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
        if (!command.isTopK())
            return null;
        RangeCommands.ScanAllRangesPlan scanPlan = RangeCommands.scanAllRangesPlan(command, consistencyLevel);
        if (scanPlan == null || !TrieReadEligibility.isEligible(command, scanPlan.replicaPlan, false))
            return null;
        ReplicaPlan.ForRangeRead plan = scanPlan.replicaPlan;
        recordReadCoordinationMetrics(plan);
        readTracker.onReplicaPlan(plan);
        ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(command.metadata().keyspace);
        if (plan.lookup(FBUtilities.getBroadcastAddressAndPort()) != null)
            metrics.rangeMetrics.localRequests.mark();
        else
            metrics.rangeMetrics.remoteRequests.mark();
        long deadlineNanos = requestTime.computeDeadline(command.getTimeout(NANOSECONDS));
        return executeTopK(command, scanPlan.commands, Verb.TRIE_RANGE_REQ, toList(plan.contacts()), plan.readQuorum(), consistencyLevel, requestTime, deadlineNanos);
    }

    private static List<Replica> toList(ReplicaCollection<?> replicas)
    {
        List<Replica> list = new ArrayList<>(replicas.size());
        for (Replica replica : replicas)
            list.add(replica);
        return list;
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
        ParallelReadResult result = sendParallel(contacts, commands, verb, cl, blockFor, true, null, null, command,
                                                 false, false, false, requestTime, deadlineNanos);
        List<TrieDataResolver.ReplicaResponse> responses = new ArrayList<>(result.responses.length);
        for (int i = 0; i < result.responses.length; i++)
        {
            if (result.responses[i] != null)
                responses.add(new TrieDataResolver.ReplicaResponse(result.replicas.get(i), (TrieReadResponse.TrieDataResponse) result.responses[i]));
        }
        return TrieTopKResolver.resolve(command, cl, requestTime, responses);
    }

    private static TrieDataResolver.ResolvedRead executeSinglePartitionOnce(ColumnFamilyStore cfs,
                                                                            SpeculativeRetryPolicy retryPolicy,
                                                                            SinglePartitionReadCommand command,
                                                                            ReplicaPlan.ForTokenRead replicaPlan,
                                                                            ConsistencyLevel cl,
                                                                            Dispatcher.RequestTime requestTime,
                                                                            long deadlineNanos,
                                                                            boolean deferRepair)
    {
        EndpointsForToken contacts = replicaPlan.contacts();
        int blockFor = replicaPlan.readQuorum();

        boolean speculationAllowed = !retryPolicy.equals(NeverSpeculativeRetryPolicy.INSTANCE)
                                     && cl != ConsistencyLevel.EACH_QUORUM;
        boolean hasUncontactedCandidate = contacts.size() < replicaPlan.readCandidates().size();
        boolean alwaysSpeculate = speculationAllowed
                                  && retryPolicy.equals(AlwaysSpeculativeRetryPolicy.INSTANCE)
                                  && contacts.size() > blockFor;
        boolean dynamicSpeculate = speculationAllowed
                                   && !alwaysSpeculate
                                   && hasUncontactedCandidate;
        boolean logInsufficientReplicas = speculationAllowed
                                          && !alwaysSpeculate
                                          && !hasUncontactedCandidate
                                          && cl != ConsistencyLevel.ALL;

        // Filtered reads never merge responses of several replicas (see TrieReadEligibility#isEligible).
        if (blockFor == 1 && (command.indexQueryPlan() != null || (!alwaysSpeculate && !dynamicSpeculate && !logInsufficientReplicas)))
        {
            Replica target = contacts.get(0);
            return new TrieDataResolver.ResolvedRead(sendSingleRequest(target, command, Verb.TRIE_READ_REQ, cl, 1, requestTime, deadlineNanos), null);
        }

        // Initial contact set: 1 data request (or 2 for ALWAYS speculation when >1 contact) + digests for the rest.
        int initialCount = alwaysSpeculate ? contacts.size() : Math.min(blockFor, contacts.size());
        int initialDataCount = alwaysSpeculate && initialCount > 1 ? 2 : 1;

        List<Replica> queriedReplicas = new ArrayList<>(initialCount + (dynamicSpeculate ? 1 : 0));
        List<ReadCommand> commands = new ArrayList<>(initialCount + (dynamicSpeculate ? 1 : 0));
        for (int i = 0; i < initialCount; i++)
        {
            Replica r = contacts.get(i);
            queriedReplicas.add(r);
            commands.add(i < initialDataCount ? command : command.copyAsDigestQuery(r));
        }

        if (alwaysSpeculate)
            cfs.metric.speculativeRetries.inc();

        ParallelReadResult initialResult = sendParallel(queriedReplicas,
                                                        commands,
                                                        Verb.TRIE_READ_REQ,
                                                        cl,
                                                        blockFor,
                                                        true,
                                                        cfs,
                                                        replicaPlan,
                                                        command,
                                                        alwaysSpeculate,
                                                        dynamicSpeculate,
                                                        logInsufficientReplicas,
                                                        requestTime,
                                                        deadlineNanos);

        TrieReadResponse.TrieDataResponse dataRsp = null;
        List<Replica> respondingReplicas = new ArrayList<>(initialResult.replicas.size());
        List<TrieReadResponse> respondingPayloads = new ArrayList<>(initialResult.replicas.size());
        for (int i = 0; i < initialResult.responses.length; i++)
        {
            TrieReadResponse rsp = initialResult.responses[i];
            if (rsp == null)
                continue;
            Replica r = initialResult.replicas.get(i);
            respondingReplicas.add(r);
            respondingPayloads.add(rsp);
            if (dataRsp == null && !rsp.isDigestResponse())
                dataRsp = (TrieReadResponse.TrieDataResponse) rsp;
        }

        assert dataRsp != null : "Parallel single-partition read completed without a data response";
        if (respondingPayloads.size() == 1)
            return new TrieDataResolver.ResolvedRead(dataRsp, null);

        boolean allMatch = true;
        try
        {
            ByteBuffer expectedDigest = dataRsp.digest();
            for (int i = 0; i < respondingPayloads.size(); i++)
            {
                if (!expectedDigest.equals(respondingPayloads.get(i).digest()))
                {
                    allMatch = false;
                    break;
                }
            }
        }
        catch (Throwable t)
        {
            for (int i = 0; i < respondingPayloads.size(); i++)
                releaseResponse(respondingPayloads.get(i));
            throw t;
        }

        if (allMatch)
        {
            for (int i = 0; i < respondingPayloads.size(); i++)
            {
                TrieReadResponse rsp = respondingPayloads.get(i);
                if (rsp != dataRsp)
                    releaseResponse(rsp);
            }
            return new TrieDataResolver.ResolvedRead(dataRsp, null);
        }

        // Digest mismatch: fetch full data from every responding digest-only replica and run TrieDataResolver.
        List<TrieDataResolver.ReplicaResponse> allData = new ArrayList<>(respondingReplicas.size());
        List<Replica> needDataReplicas = new ArrayList<>(respondingReplicas.size());
        List<ReadCommand> dataCommands = new ArrayList<>(respondingReplicas.size());
        for (int i = 0; i < respondingReplicas.size(); i++)
        {
            Replica r = respondingReplicas.get(i);
            TrieReadResponse rsp = respondingPayloads.get(i);
            if (!rsp.isDigestResponse())
            {
                allData.add(new TrieDataResolver.ReplicaResponse(r, (TrieReadResponse.TrieDataResponse) rsp));
            }
            else
            {
                needDataReplicas.add(r);
                dataCommands.add(command);
            }
        }

        try
        {
            if (!needDataReplicas.isEmpty())
            {
                ParallelReadResult fullResult = sendParallel(needDataReplicas,
                                                             dataCommands,
                                                             Verb.TRIE_READ_REQ,
                                                             cl,
                                                             needDataReplicas.size(),
                                                             true,
                                                             null,
                                                             null,
                                                             command,
                                                             false,
                                                             false,
                                                             false,
                                                             requestTime,
                                                             deadlineNanos);
                for (int i = 0; i < fullResult.responses.length; i++)
                {
                    if (fullResult.responses[i] != null)
                        allData.add(new TrieDataResolver.ReplicaResponse(needDataReplicas.get(i),
                                                                         (TrieReadResponse.TrieDataResponse) fullResult.responses[i]));
                }
            }

            TrieDataResolver.ResolvedRead resolved = TrieDataResolver.resolveWithDeferredRepair(
                command,
                command.metadata(),
                cl,
                requestTime,
                allData,
                (replica, followUp, remNanos) -> sendSingleRequest(replica, followUp, Verb.TRIE_READ_REQ, cl, 1, requestTime, Clock.Global.nanoTime() + remNanos));
            if (!deferRepair && resolved.pendingRepair != null)
            {
                try
                {
                    resolved.pendingRepair.sendAndAwaitWrites(ReplicaPlan.shared(replicaPlan));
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

    private static TrieReadResponse.TrieDataResponse executeRangeOnce(PartitionRangeReadCommand command,
                                                                      ReplicaPlan.ForRangeRead replicaPlan,
                                                                      ConsistencyLevel cl,
                                                                      Dispatcher.RequestTime requestTime,
                                                                      long deadlineNanos)
    {
        EndpointsForRange contacts = replicaPlan.contacts();
        int blockFor = replicaPlan.readQuorum();

        if (contacts.size() == 1)
            return sendSingleRequest(contacts.get(0), command, Verb.TRIE_RANGE_REQ, cl, 1, requestTime, deadlineNanos);

        List<Replica> queried = new ArrayList<>(contacts.size());
        List<ReadCommand> cmds = new ArrayList<>(contacts.size());
        for (int i = 0; i < contacts.size(); i++)
        {
            queried.add(contacts.get(i));
            cmds.add(command);
        }

        ParallelReadResult result = sendParallel(queried,
                                                 cmds,
                                                 Verb.TRIE_RANGE_REQ,
                                                 cl,
                                                 blockFor,
                                                 true,
                                                 null,
                                                 null,
                                                 command,
                                                 false,
                                                 false,
                                                 false,
                                                 requestTime,
                                                 deadlineNanos);
        List<TrieDataResolver.ReplicaResponse> dataList = new ArrayList<>(result.responses.length);
        for (int i = 0; i < result.responses.length; i++)
        {
            if (result.responses[i] != null)
                dataList.add(new TrieDataResolver.ReplicaResponse(queried.get(i), (TrieReadResponse.TrieDataResponse) result.responses[i]));
        }

        try
        {
            TrieDataResolver.ResolvedRead resolved = TrieDataResolver.resolveWithDeferredRepair(
                command,
                command.metadata(),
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
                    resolved.pendingRepair.sendAndAwaitWrites(ReplicaPlan.shared(replicaPlan));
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

    private static TrieReadResponse.TrieDataResponse sendSingleRequest(Replica target,
                                                                       ReadCommand command,
                                                                       Verb verb,
                                                                       ConsistencyLevel cl,
                                                                       int blockFor,
                                                                       Dispatcher.RequestTime requestTime,
                                                                       long deadlineNanos)
    {
        ParallelReadResult res = sendParallel(Collections.singletonList(target),
                                              Collections.singletonList(command),
                                              verb,
                                              cl,
                                              blockFor,
                                              true,
                                              null,
                                              null,
                                              command,
                                              false,
                                              false,
                                              false,
                                              requestTime,
                                              deadlineNanos);
        return (TrieReadResponse.TrieDataResponse) res.responses[0];
    }

    private static final class ParallelReadResult
    {
        final List<Replica> replicas;
        final TrieReadResponse[] responses;

        ParallelReadResult(List<Replica> replicas, TrieReadResponse[] responses)
        {
            this.replicas = replicas;
            this.responses = responses;
        }
    }

    private static ParallelReadResult sendParallel(List<Replica> initialReplicas,
                                                   List<ReadCommand> initialCommands,
                                                   Verb verb,
                                                   ConsistencyLevel cl,
                                                   int blockFor,
                                                   boolean requireData,
                                                   @Nullable ColumnFamilyStore cfs,
                                                   @Nullable ReplicaPlan.ForTokenRead tokenPlan,
                                                   ReadCommand baseCommand,
                                                   boolean alwaysSpeculate,
                                                   boolean dynamicSpeculate,
                                                   boolean logInsufficientReplicas,
                                                   Dispatcher.RequestTime requestTime,
                                                   long deadlineNanos)
    {
        final int initialCount = initialReplicas.size();
        final int maxSlots = initialCount + (dynamicSpeculate ? 1 : 0);
        final int required = Math.min(maxSlots, Math.max(1, blockFor));

        final List<Replica> replicas = new ArrayList<>(maxSlots);
        replicas.addAll(initialReplicas);

        final Object monitor = new Object();
        final boolean[] finished = new boolean[1];
        final TrieReadResponse[] results = new TrieReadResponse[maxSlots];
        final Map<InetAddressAndPort, RequestFailureReason> failures = new HashMap<>();
        final int[] counters = new int[4]; // [0]=received, [1]=failed, [2]=dataReceived, [3]=dispatched
        final Throwable[] localError = new Throwable[1];
        final WarningContext[] warningContextHolder = new WarningContext[1];
        final Verb internalRespVerb = verb == Verb.TRIE_RANGE_REQ ? Verb.TRIE_RANGE_RSP : Verb.TRIE_READ_RSP;
        final boolean allowInlineLocal = !(dynamicSpeculate || logInsufficientReplicas);

        boolean speculated = alwaysSpeculate;
        try
        {
            // Dispatch remote replicas first so a local inline read (Stage.READ.maybeExecuteImmediately) does not
            // delay network I/O, matching AbstractReadExecutor#makeRequests. When dynamic speculation is active,
            // dispatch the local replica asynchronously so a slow local read cannot block speculative retry.
            for (int i = 0; i < initialCount; i++)
            {
                Replica replica = initialReplicas.get(i);
                if (!replica.isSelf())
                {
                    dispatchSlot(i,
                                 replica,
                                 initialCommands.get(i),
                                 verb,
                                 internalRespVerb,
                                 requestTime,
                                 deadlineNanos,
                                 allowInlineLocal,
                                 monitor,
                                 finished,
                                 results,
                                 failures,
                                 counters,
                                 localError,
                                 warningContextHolder);
                }
            }
            for (int i = 0; i < initialCount; i++)
            {
                Replica replica = initialReplicas.get(i);
                if (replica.isSelf())
                {
                    dispatchSlot(i,
                                 replica,
                                 initialCommands.get(i),
                                 verb,
                                 internalRespVerb,
                                 requestTime,
                                 deadlineNanos,
                                 allowInlineLocal,
                                 monitor,
                                 finished,
                                 results,
                                 failures,
                                 counters,
                                 localError,
                                 warningContextHolder);
                }
            }

            boolean alreadySatisfied;
            synchronized (monitor)
            {
                alreadySatisfied = counters[0] >= required && (!requireData || counters[2] > 0);
            }

            boolean canSpeculateNow = !alreadySatisfied && (dynamicSpeculate || logInsufficientReplicas) && cfs != null;
            if (canSpeculateNow)
            {
                long sampleLatencyNanos = MICROSECONDS.toNanos(cfs.sampleReadLatencyMicros);
                long nowPrecise = MonotonicClock.Global.preciseTime.now();
                if (sampleLatencyNanos <= baseCommand.getTimeout(NANOSECONDS)
                    && nowPrecise + sampleLatencyNanos <= requestTime.clientDeadline())
                {
                    long specDeadline = requestTime.startedAtNanos() + sampleLatencyNanos;
                    awaitUntil(monitor, counters, required, requireData, Math.min(specDeadline, deadlineNanos), dynamicSpeculate);

                    boolean needMore;
                    boolean haveData;
                    boolean stillPossibleWithExtra;
                    synchronized (monitor)
                    {
                        needMore = counters[0] < required || (requireData && counters[2] == 0);
                        haveData = counters[2] > 0;
                        stillPossibleWithExtra = (counters[3] + (dynamicSpeculate ? 1 : 0) - counters[1]) >= required;
                    }

                    if (needMore && stillPossibleWithExtra && Clock.Global.nanoTime() < deadlineNanos)
                    {
                        if (logInsufficientReplicas)
                        {
                            cfs.metric.speculativeInsufficientReplicas.inc();
                        }
                        else if (dynamicSpeculate && tokenPlan != null)
                        {
                            Replica extra = haveData
                                            ? tokenPlan.firstUncontactedCandidate(r -> true)
                                            : tokenPlan.firstUncontactedCandidate(Replica::isFull);
                            if (extra != null)
                            {
                                cfs.metric.speculativeRetries.inc();
                                speculated = true;
                                ReadCommand retryCmd = haveData
                                                       ? (extra.isTransient() ? baseCommand.copyAsTransientQuery(extra) : baseCommand.copyAsDigestQuery(extra))
                                                       : baseCommand;
                                int extraSlot = replicas.size();
                                replicas.add(extra);
                                dispatchSlot(extraSlot,
                                             extra,
                                             retryCmd,
                                             verb,
                                             internalRespVerb,
                                             requestTime,
                                             deadlineNanos,
                                             false,
                                             monitor,
                                             finished,
                                             results,
                                             failures,
                                             counters,
                                             localError,
                                             warningContextHolder);
                            }
                            else
                            {
                                cfs.metric.speculativeInsufficientReplicas.inc();
                            }
                        }
                    }
                }
            }

            if (!alreadySatisfied)
                awaitUntil(monitor, counters, required, requireData, deadlineNanos, false);
        }
        catch (Throwable t)
        {
            TrieReadResponse[] leaked;
            synchronized (monitor)
            {
                finished[0] = true;
                leaked = Arrays.copyOf(results, results.length);
            }
            releaseResponses(leaked);
            throw t;
        }

        int received;
        boolean hasData;
        Map<InetAddressAndPort, RequestFailureReason> failureSnapshot;
        Throwable unexpectedLocalErr;
        WarningContext warnings;
        TrieReadResponse[] snapshot;
        synchronized (monitor)
        {
            finished[0] = true;
            received = counters[0];
            hasData = counters[2] > 0;
            failureSnapshot = new HashMap<>(failures);
            unexpectedLocalErr = localError[0];
            warnings = warningContextHolder[0];
            snapshot = Arrays.copyOf(results, replicas.size());
        }

        WarningsSnapshot warningsSnapshot = null;
        if (warnings != null)
        {
            warningsSnapshot = warnings.snapshot();
            if (!warningsSnapshot.isEmpty())
                CoordinatorWarnings.update(baseCommand, warningsSnapshot);
        }

        boolean satisfied = received >= required && (!requireData || hasData);
        if (!satisfied)
        {
            releaseResponses(snapshot);
            if (warningsSnapshot != null)
                warningsSnapshot.maybeAbort(baseCommand, cl, received, blockFor, hasData, failureSnapshot);

            if (unexpectedLocalErr != null)
            {
                if (unexpectedLocalErr instanceof RuntimeException)
                    throw (RuntimeException) unexpectedLocalErr;
                throw new RuntimeException(unexpectedLocalErr);
            }

            boolean timedOut = failureSnapshot.isEmpty() || RequestCallback.isTimeout(failureSnapshot);
            if (!timedOut)
                throw new ReadFailureException(cl, received, blockFor, hasData, failureSnapshot);

            if (speculated && cfs != null)
                cfs.metric.speculativeFailedRetries.inc();
            throw new ReadTimeoutException(cl, received, blockFor, hasData);
        }

        return new ParallelReadResult(replicas, snapshot);
    }

    private static void awaitUntil(Object monitor,
                                   int[] counters,
                                   int required,
                                   boolean requireData,
                                   long targetDeadlineNanos,
                                   boolean allowPendingSpeculation)
    {
        synchronized (monitor)
        {
            while (true)
            {
                boolean satisfied = counters[0] >= required && (!requireData || counters[2] > 0);
                if (satisfied)
                    return;
                boolean impossible = (counters[3] + (allowPendingSpeculation ? 1 : 0) - counters[1]) < required;
                if (impossible)
                    return;
                long remaining = targetDeadlineNanos - Clock.Global.nanoTime();
                if (remaining <= 0L)
                    return;
                long ms = remaining / 1_000_000L;
                int ns = (int) (remaining % 1_000_000L);
                try
                {
                    monitor.wait(ms, ns);
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private static void dispatchSlot(int idx,
                                     Replica replica,
                                     ReadCommand cmd,
                                     Verb verb,
                                     Verb internalRespVerb,
                                     Dispatcher.RequestTime requestTime,
                                     long deadlineNanos,
                                     boolean allowInlineLocal,
                                     Object monitor,
                                     boolean[] finished,
                                     TrieReadResponse[] results,
                                     Map<InetAddressAndPort, RequestFailureReason> failures,
                                     int[] counters,
                                     Throwable[] localError,
                                     WarningContext[] warningContextHolder)
    {
        synchronized (monitor)
        {
            counters[3]++;
        }

        if (replica.isSelf())
        {
            Runnable localTask = () -> {
                if (Clock.Global.nanoTime() >= deadlineNanos)
                {
                    synchronized (monitor)
                    {
                        if (!finished[0])
                        {
                            failures.put(FBUtilities.getBroadcastAddressAndPort(), RequestFailureReason.TIMEOUT);
                            counters[1]++;
                            monitor.notifyAll();
                        }
                    }
                    return;
                }
                InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
                MessageParams.reset();
                TrieReadResponse localRsp = null;
                boolean stored = false;
                try
                {
                    localRsp = executeLocally(cmd, requestTime, deadlineNanos);
                    if (Clock.Global.nanoTime() >= deadlineNanos)
                    {
                        synchronized (monitor)
                        {
                            if (!finished[0])
                            {
                                failures.put(self, RequestFailureReason.TIMEOUT);
                                counters[1]++;
                                monitor.notifyAll();
                            }
                        }
                        return;
                    }
                    Map<ParamType, Object> params = MessageParams.isEmpty()
                        ? Collections.emptyMap()
                        : MessageParams.addToMessage(Message.internalResponse(internalRespVerb, localRsp)).header.params();
                    synchronized (monitor)
                    {
                        if (finished[0])
                            return;
                        if (!params.isEmpty() && WarningContext.isSupported(params.keySet()))
                        {
                            RequestFailureReason reason = getWarningContext(warningContextHolder).updateCounters(params, self);
                            if (reason != null)
                            {
                                failures.put(self, reason);
                                counters[1]++;
                                monitor.notifyAll();
                                return;
                            }
                        }
                        results[idx] = localRsp;
                        stored = true;
                        counters[0]++;
                        if (!localRsp.isDigestResponse())
                            counters[2]++;
                        monitor.notifyAll();
                    }
                }
                catch (QueryCancelledException e)
                {
                    synchronized (monitor)
                    {
                        if (!finished[0])
                        {
                            failures.put(self, RequestFailureReason.TIMEOUT);
                            counters[1]++;
                            monitor.notifyAll();
                        }
                    }
                }
                catch (RejectException e)
                {
                    if (e instanceof TombstoneOverwhelmingException)
                    {
                        logger.error(e.getMessage());
                        synchronized (monitor)
                        {
                            if (!finished[0])
                            {
                                failures.put(self, RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
                                counters[1]++;
                                monitor.notifyAll();
                            }
                        }
                    }
                    else if (cmd.isTrackingWarnings())
                    {
                        logger.error(e.getMessage());
                        Map<ParamType, Object> params = MessageParams.isEmpty()
                            ? Collections.emptyMap()
                            : MessageParams.addToMessage(Message.internalResponse(internalRespVerb, NoPayload.noPayload)).header.params();
                        synchronized (monitor)
                        {
                            if (!finished[0])
                            {
                                RequestFailureReason reason = null;
                                if (!params.isEmpty() && WarningContext.isSupported(params.keySet()))
                                    reason = getWarningContext(warningContextHolder).updateCounters(params, self);
                                failures.put(self, reason != null ? reason : RequestFailureReason.UNKNOWN);
                                counters[1]++;
                                monitor.notifyAll();
                            }
                        }
                    }
                    else
                    {
                        synchronized (monitor)
                        {
                            if (!finished[0])
                            {
                                if (localError[0] == null)
                                    localError[0] = e;
                                failures.put(self, RequestFailureReason.UNKNOWN);
                                counters[1]++;
                                monitor.notifyAll();
                            }
                        }
                    }
                }
                catch (Throwable t)
                {
                    synchronized (monitor)
                    {
                        if (!finished[0])
                        {
                            if (localError[0] == null)
                                localError[0] = t;
                            failures.put(self, RequestFailureReason.UNKNOWN);
                            counters[1]++;
                            monitor.notifyAll();
                        }
                    }
                }
                finally
                {
                    if (!stored && localRsp != null)
                        releaseResponse(localRsp);
                    MessageParams.reset();
                }
            };
            if (allowInlineLocal)
                Stage.READ.maybeExecuteImmediately(localTask);
            else
                Stage.READ.execute(localTask);
            return;
        }

        List<MessageFlag> flags = cmd.isTrackingWarnings() ? READ_FLAGS_WITH_WARNINGS : READ_FLAGS_BASE;
        Message<ReadCommand> msg = Message.outWithFlags(verb, cmd, requestTime, flags);
        if (cmd instanceof PartitionRangeReadCommand)
            msg = ((PartitionRangeReadCommand) cmd).addReplicatedRanges(msg);
        MessagingService.instance().sendWithCallback(msg, replica.endpoint(), new RequestCallback<TrieReadResponse>()
        {
            @Override
            public void onResponse(Message<TrieReadResponse> response)
            {
                Map<ParamType, Object> params = response.header.params();
                synchronized (monitor)
                {
                    if (finished[0])
                        return;
                    if (WarningContext.isSupported(params.keySet()))
                    {
                        RequestFailureReason reason = getWarningContext(warningContextHolder).updateCounters(params, response.from());
                        if (reason != null)
                        {
                            failures.put(response.from(), reason);
                            counters[1]++;
                            monitor.notifyAll();
                            return;
                        }
                    }
                    response.payload.retain();
                    results[idx] = response.payload;
                    counters[0]++;
                    if (!response.payload.isDigestResponse())
                        counters[2]++;
                    monitor.notifyAll();
                }
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
            {
                synchronized (monitor)
                {
                    if (finished[0])
                        return;
                    failures.put(from, failureReason);
                    counters[1]++;
                    monitor.notifyAll();
                }
            }

            @Override
            public boolean invokeOnFailure()
            {
                return true;
            }
        });
    }

    private static WarningContext getWarningContext(WarningContext[] holder)
    {
        WarningContext ctx = holder[0];
        if (ctx == null)
        {
            ctx = new WarningContext();
            holder[0] = ctx;
        }
        return ctx;
    }

    private static TrieReadResponse executeLocally(ReadCommand command,
                                                   Dispatcher.RequestTime requestTime,
                                                   long deadlineNanos)
    {
        long timeoutNanos = Math.max(1L, deadlineNanos - requestTime.startedAtNanos());
        command.setMonitoringTime(requestTime.startedAtNanos(), false, timeoutNanos, DatabaseDescriptor.getSlowQueryTimeout(NANOSECONDS));
        TableMetadata metadata = command.metadata();
        ColumnFamilyStore cfs = Keyspace.openAndGetStore(metadata);
        try (ReadExecutionController controller = command.executionController(false))
        {
            return TrieLocalReadExecutor.execute(command, cfs, controller);
        }
    }

    private static void releaseResponse(@Nullable TrieReadResponse rsp)
    {
        if (rsp instanceof TrieReadResponse.TrieDataResponse)
            ((TrieReadResponse.TrieDataResponse) rsp).release();
    }

    private static void releaseResponses(TrieReadResponse[] responses)
    {
        for (int i = 0; i < responses.length; i++)
            releaseResponse(responses[i]);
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
