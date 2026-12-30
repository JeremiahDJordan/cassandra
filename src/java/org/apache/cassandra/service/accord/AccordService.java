/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.service.accord;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Stream;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.Uninterruptibles;

import org.agrona.collections.Long2LongHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.api.Key;
import accord.api.ProtocolModifiers;
import accord.api.RoutingKey;
import accord.api.Tracing;
import accord.coordinate.CheckInvalidated;
import accord.coordinate.CoordinateMaxConflict;
import accord.coordinate.CoordinateTransaction;
import accord.coordinate.CoordinationFailed;
import accord.coordinate.Infer.InvalidIf;
import accord.coordinate.KeyBarriers;
import accord.coordinate.Outcome;
import accord.coordinate.Preempted;
import accord.coordinate.Rejected;
import accord.impl.DefaultLocalListeners;
import accord.impl.DefaultRemoteListeners;
import accord.impl.RequestCallbacks;
import accord.impl.SizeOfIntersectionSorter;
import accord.impl.progresslog.DefaultProgressLog;
import accord.impl.progresslog.DefaultProgressLogs;
import accord.impl.progresslog.Progress;
import accord.local.BootstrapReason;
import accord.local.Catchup;
import accord.local.Catchup.Unsuccessful;
import accord.local.CommandStore;
import accord.local.CommandStores;
import accord.local.CommandStores.LatentStoreSelector;
import accord.local.Node;
import accord.local.Node.Id;
import accord.local.ShardDistributor.EvenSplit;
import accord.local.TimeService;
import accord.local.UniqueTimeService;
import accord.local.UniqueTimeService.AtomicUniqueTime;
import accord.local.UniqueTimeService.AtomicUniqueTimeWithStaleReservation;
import accord.local.cfk.CommandsForKey;
import accord.local.durability.DurabilityService.SyncLocal;
import accord.local.durability.DurabilityService.SyncReadable;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.local.durability.ShardDurability;
import accord.messages.Reply;
import accord.messages.Request;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.Ranges;
import accord.primitives.Seekable;
import accord.primitives.Seekables;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.primitives.TxnId.FastPath;
import accord.primitives.TxnId.FastPaths;
import accord.topology.ActiveEpochs;
import accord.topology.EpochReady;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.topology.TopologyManager;
import accord.topology.TopologyRange;
import accord.utils.DefaultRandom;
import accord.utils.Invariants;
import accord.utils.Reduce;
import accord.utils.UnhandledEnum;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChains;
import accord.utils.async.AsyncResult;
import accord.utils.async.AsyncResults;
import accord.utils.async.Cancellable;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.concurrent.Shutdownable;
import org.apache.cassandra.config.AccordConfig;
import org.apache.cassandra.config.AccordConfig.CatchupFallbackMode;
import org.apache.cassandra.config.AccordConfig.JournalConfig.ReplaySavePoint;
import org.apache.cassandra.config.AccordConfig.UniqueTimestampReservations;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.SystemKeyspace.BootstrapState;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.journal.Descriptor;
import org.apache.cassandra.journal.Params;
import org.apache.cassandra.journal.RecordPointer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.AccordCoordinatorMetrics;
import org.apache.cassandra.metrics.AccordExecutorMetrics;
import org.apache.cassandra.metrics.AccordReplicaMetrics;
import org.apache.cassandra.metrics.AccordSystemMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.metrics.TCMMetrics;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageDelivery;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordKeyspace.AccordColumnFamilyStores;
import org.apache.cassandra.service.accord.TimeOnlyRequestBookkeeping.LatencyRequestBookkeeping;
import org.apache.cassandra.service.accord.api.AccordAgent;
import org.apache.cassandra.service.accord.api.AccordRoutableKey;
import org.apache.cassandra.service.accord.api.AccordScheduler;
import org.apache.cassandra.service.accord.api.AccordTimeService;
import org.apache.cassandra.service.accord.api.AccordTopologySorter;
import org.apache.cassandra.service.accord.api.AccordViolationHandler;
import org.apache.cassandra.service.accord.api.CompositeTopologySorter;
import org.apache.cassandra.service.accord.api.TokenKey.KeyspaceSplitter;
import org.apache.cassandra.service.accord.execution.AccordCacheEntry;
import org.apache.cassandra.service.accord.execution.AccordExecutor;
import org.apache.cassandra.service.accord.execution.SafeTask;
import org.apache.cassandra.service.accord.execution.TaskRunner;
import org.apache.cassandra.service.accord.interop.AccordInteropAdapter;
import org.apache.cassandra.service.accord.interop.AccordInteropAdapter.AccordInteropFactory;
import org.apache.cassandra.service.accord.journal.AccordJournal;
import org.apache.cassandra.service.accord.journal.ReplayMarkers;
import org.apache.cassandra.service.accord.serializers.CommandSerializers;
import org.apache.cassandra.service.accord.serializers.TableMetadatas;
import org.apache.cassandra.service.accord.serializers.TableMetadatasAndKeys;
import org.apache.cassandra.service.accord.topology.AccordEndpointInfos;
import org.apache.cassandra.service.accord.topology.AccordEndpointMap;
import org.apache.cassandra.service.accord.topology.AccordNodeInfoCoordinator;
import org.apache.cassandra.service.accord.topology.AccordSyncPropagator;
import org.apache.cassandra.service.accord.topology.AccordSyncPropagator.Notification;
import org.apache.cassandra.service.accord.topology.AccordTopology;
import org.apache.cassandra.service.accord.topology.AccordTopologyService;
import org.apache.cassandra.service.accord.topology.FetchTopologies;
import org.apache.cassandra.service.accord.topology.WatermarkCollector;
import org.apache.cassandra.service.accord.txn.TxnQuery;
import org.apache.cassandra.service.accord.txn.TxnRead;
import org.apache.cassandra.service.accord.txn.TxnResult;
import org.apache.cassandra.service.accord.txn.TxnUpdate;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.service.consensus.migration.TableMigrationHistory;
import org.apache.cassandra.service.consensus.migration.TableMigrationState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Retry;
import org.apache.cassandra.tcm.listeners.ChangeListener;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ExecutorUtils;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.AsyncFuture;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Condition;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.apache.cassandra.utils.concurrent.Threads;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static accord.api.Journal.TopologyUpdate;
import static accord.api.ProtocolModifiers.FastExecution.MAY_BYPASS_SAFESTORE;
import static accord.coordinate.Coordination.CoordinationKind.Client;
import static accord.impl.progresslog.DefaultProgressLog.ModeFlag.CATCH_UP;
import static accord.local.BootstrapReason.CATCHUP;
import static accord.local.BootstrapReason.GAIN_OWNERSHIP;
import static accord.local.BootstrapReason.LOG_CORRUPTED;
import static accord.local.BootstrapReason.LOG_INCOMPLETE;
import static accord.local.ExecutionContext.Empty;
import static accord.local.durability.DurabilityService.SyncLocal.NoLocal;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static accord.local.durability.DurabilityService.SyncRemote.All;
import static accord.local.durability.DurabilityService.SyncRemote.NoRemote;
import static accord.messages.SimpleReply.Ok;
import static accord.primitives.Txn.Kind.EphemeralRead;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.primitives.Txn.Kind.Write;
import static accord.primitives.TxnId.MediumPath.NoMediumPath;
import static accord.primitives.TxnId.MediumPath.TrackStable;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.concurrent.ExecutorFactory.SimulatorThreadTag.JOB;
import static org.apache.cassandra.concurrent.ExecutorFactory.SystemThreadTag.DAEMON;
import static org.apache.cassandra.config.AccordConfig.CatchupFallbackMode.CONTINUE;
import static org.apache.cassandra.config.AccordConfig.CatchupFallbackMode.EXIT;
import static org.apache.cassandra.config.AccordConfig.CatchupFallbackMode.IGNORE;
import static org.apache.cassandra.config.AccordConfig.CatchupFallbackMode.REBOOTSTRAP;
import static org.apache.cassandra.config.AccordConfig.CatchupFallbackMode.REBOOTSTRAP_AND_CATCHUP;
import static org.apache.cassandra.config.AccordConfig.JournalConfig.ReplayMode.REBOOTSTRAP_INCOMPLETE;
import static org.apache.cassandra.config.AccordConfig.JournalConfig.ReplayMode.REBOOTSTRAP_RESET;
import static org.apache.cassandra.config.AccordConfig.JournalConfig.ReplayMode.RESET;
import static org.apache.cassandra.config.DatabaseDescriptor.getAccord;
import static org.apache.cassandra.config.DatabaseDescriptor.getAccordGlobalDurabilityCycle;
import static org.apache.cassandra.config.DatabaseDescriptor.getAccordJournalDirectory;
import static org.apache.cassandra.config.DatabaseDescriptor.getAccordShardDurabilityCycle;
import static org.apache.cassandra.config.DatabaseDescriptor.getAccordShardDurabilityMaxSplits;
import static org.apache.cassandra.config.DatabaseDescriptor.getAccordShardDurabilityTargetSplits;
import static org.apache.cassandra.config.DatabaseDescriptor.getPartitioner;
import static org.apache.cassandra.db.ColumnFamilyStore.FlushReason.DRAIN;
import static org.apache.cassandra.db.SystemKeyspace.BootstrapState.COMPLETED;
import static org.apache.cassandra.service.accord.topology.AccordNodeInfos.Ready.READY;
import static org.apache.cassandra.service.accord.topology.AccordNodeInfos.Ready.UNABLE_TO_CALCULATE_DEPS;
import static org.apache.cassandra.service.accord.topology.AccordNodeInfos.Ready.UNREADABLE;
import static org.apache.cassandra.service.accord.topology.AccordTopology.tcmIdToAccord;
import static org.apache.cassandra.service.consensus.migration.ConsensusRequestRouter.getTableMetadata;
import static org.apache.cassandra.tcm.ClusterMetadataService.State.GOSSIP;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

public class AccordService implements IAccordService, Shutdownable
{
    public static class MetadataChangeListener implements ChangeListener
    {
        // Listener is initialized before Accord is initialized
        public static MetadataChangeListener instance = new MetadataChangeListener();

        interface Sink
        {
            Sink update(ClusterMetadata next);
        }

        /**
         * Collects TCM events from startup util full Accord initialization to avoid races with TCM and creating gaps between
         * epochs restored from journal and reported by TCM.
         **/
        static final class Collector implements Sink
        {
            static final Collector EMPTY = new Collector(new ClusterMetadata[0]);
            final ClusterMetadata[] saved;

            Collector(ClusterMetadata[] saved)
            {
                this.saved = saved;
            }

            @Override
            public Sink update(ClusterMetadata next)
            {
                ClusterMetadata[] newSaved = Arrays.copyOf(saved, saved.length + 1);
                newSaved[saved.length] = next;
                return new Collector(newSaved);
            }

            public List<ClusterMetadata> getItems()
            {
                return Arrays.asList(saved);
            }
        }

        private final AtomicReference<Sink> sink = new AtomicReference<>(Collector.EMPTY);

        private MetadataChangeListener() {}

        @Override
        public void notifyPreCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
        {
            // once the epoch is committed Accord can execute a transaction in it
            TableMigrationHistory.instance.update(next);
        }

        @Override
        public void notifyPostCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
        {
            // the history may have been started since the call before the commit
            TableMigrationHistory.instance.update(next);
            while (true)
            {
                Sink curSink = sink.get();
                Sink nextSink = curSink.update(next);
                if (nextSink == curSink || sink.compareAndSet(curSink, nextSink))
                    return;
            }
        }

        Collector replaceSinkIfEmpty(Sink newSink)
        {
            while (true)
            {
                Sink curSink = sink.get();
                Invariants.require(curSink instanceof Collector);
                if (curSink == Collector.EMPTY)
                {
                    if (sink.compareAndSet(curSink, newSink))
                        return null;
                }
                else
                {
                    if (sink.compareAndSet(curSink, Collector.EMPTY))
                        return (Collector) curSink;
                }
            }
        }

        @VisibleForTesting
        public void unsafeResetForTesting(ClusterMetadata metadata)
        {
            sink.set(Collector.EMPTY.update(metadata));
            TableMigrationHistory.instance.reset();
        }
    }

    private static final Logger logger = LoggerFactory.getLogger(AccordService.class);

    // how often a transaction is coordinated that is rejected because its id is too old
    private static final int MAX_REJECTED_ATTEMPTS = 3;

    private static final Future<Void> EPOCH_READY = ImmediateFuture.success(null);
    static
    {
        ProtocolModifiers.Configure.setRateLimitedLogStatementFactory(new AccordRateLimitedLogFactory());
        ProtocolModifiers.Configure.setDataStoreRequiresUniqueHlcs(true);
        ProtocolModifiers.Configure.setDataStoreDetectsFutureReads(true);
        ProtocolModifiers.Configure.setFastReadExecution(MAY_BYPASS_SAFESTORE);
        ProtocolModifiers.Configure.setFastWriteExecution(MAY_BYPASS_SAFESTORE);
    }

    private static final int CATCHUP_RETRY_SECONDS = 10;

    private enum State { INIT, STARTING, STARTED, STOPPED, SHUTTING_DOWN, SHUTDOWN }

    private final Node node;
    private final AccordMessageSink messageSink;
    private final AccordEndpointMap endpointMapper;
    private final AccordTopologyService topologyService;
    private final AccordNodeInfoCoordinator nodeStatusCoordinator;
    private final AccordScheduler scheduler;
    private final AccordDataStore dataStore;
    private final AccordJournal journal;
    private final AccordVerbHandler<? extends Request> requestHandler;
    private final AccordResponseVerbHandler<? extends Reply> responseHandler;

    @GuardedBy("this")
    private volatile State state = State.INIT;

    private volatile BootstrapReason rebootstrapOnStart;
    private volatile boolean loggedHardRemoved;
    private volatile boolean hasReplayedJournal;
    private final Condition isShutdown = Condition.newOneTimeCondition();

    private static final IAccordService NOOP_SERVICE = new NoOpAccordService();

    // TODO (expected): wrap this in an inner class that is statically initialised and final
    //  tests can specify a DelegatingService if they want to override
    private static IAccordService instance;
    private static IAccordService unsafeInstance;
    private static volatile Node.Id nodeId;
    private static volatile IAccordService requestInstance;
    private static volatile IAccordService replyInstance;

    @VisibleForTesting
    public static void unsafeSetNewAccordService(IAccordService service)
    {
        unsafeInstance = instance = requestInstance = replyInstance = service;
    }

    @VisibleForTesting
    public static void unsafeSetNoop()
    {
        unsafeInstance = instance = requestInstance = replyInstance = NOOP_SERVICE;
    }

    public static void touch()
    {
    }

    public static IAccordService tryGetUnsafe()
    {
        return unsafeInstance;
    }

    public static boolean isSetup()
    {
        return instance != null;
    }

    public static boolean isSetupOrStarting()
    {
        return unsafeInstance != null;
    }

    public static boolean isStarted()
    {
        if (!isSetup())
            return false;
        IAccordService service = unsafeInstance;
        return service instanceof AccordService ? ((AccordService) service).state == State.STARTED : service.isEnabled();
    }

    /**
     * Sync the journal before a table is truncated.
     *
     * @return where the journal ended before, so that a replay can leave out the writes that were truncated. Null if the
     * table has no transactions, if Accord isn't running, or if the journal can't be synced.
     */
    @Nullable
    public static RecordPointer syncJournalForTruncate(TableMetadata table)
    {
        if (!isStarted())
            return null;

        AccordService service = (AccordService) unsafeInstance;
        boolean[] hasCommandStore = new boolean[1];
        service.node.commandStores().forAllUnsafe(store -> hasCommandStore[0] |= ((AccordCommandStore) store).tableId().equals(table.id));
        if (!hasCommandStore[0])
            return null;

        try
        {
            // the rest of the time is for the truncation
            return service.journal.syncToCurrentPosition(DatabaseDescriptor.getTruncateRpcTimeout(NANOSECONDS) / 2);
        }
        catch (UncheckedInterruptedException e)
        {
            throw e;
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn("Can't sync the journal of Accord before truncating {}. If this node crashes, some of its rows can come back " +
                        "when Accord replays the journal. Truncate it again in that case.", table, t);
            return null;
        }
    }

    /**
     * The epochs to answer a peer from that asks for topologies from {@code minEpoch} on, or null if we can't answer it yet.
     * We also answer while we start, once we have replayed our journal. Otherwise nodes that start together wait for each other.
     */
    public static @Nullable ActiveEpochs activeEpochsForPeers(long minEpoch)
    {
        if (isSetup())
            return instance().isEnabled() ? instance().topology().active() : null;

        IAccordService service = unsafeInstance;
        if (!(service instanceof AccordService) || !((AccordService) service).hasReplayedJournal)
            return null;

        // the peer asks nobody else after our answer, so leave it to a node that is up if we may be behind or if it needs all epochs
        ActiveEpochs epochs = service.topology().active();
        if (minEpoch <= 0 || epochs.isEmpty() || epochs.epoch() < minEpoch - 1 || epochs.epoch() < ClusterMetadata.current().epoch.getEpoch())
            return null;

        return epochs;
    }

    public static IVerbHandler<Void> watermarkHandlerOrNoop()
    {
        if (!isSetup() || !instance().isEnabled()) return ignore -> {};
        return instance().topologyService().watermarkCollector().handler;
    }

    public static IVerbHandler<? extends Request> requestHandlerOrNoop()
    {
        IAccordService accord = requestInstance;
        if (accord == null) return ignore -> {};
        return accord.requestHandler();
    }

    public static IVerbHandler<? extends Reply> responseHandlerOrNoop()
    {
        IAccordService accord = replyInstance;
        if (accord == null) return ignore -> {};
        return accord.responseHandler();
    }

    /**
     * Starts Accord with the id this node has registered with before, if it has. The metadata can have another node at its
     * address, for example one that has left, so the saved host id has to be the one of that node.
     */
    public static void localStartupBeforeRegistration()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId self = metadata.myNodeId();
        UUID hostId = SystemKeyspace.getLocalHostId();
        if (self != NodeId.UNREGISTERED && (self.toUUID().equals(hostId) || metadata.directory.hostId(self).equals(hostId)))
            localStartup(self);
    }

    public static void localStartupAfterRegistration(NodeId registered)
    {
        if (!isSetupOrStarting())
            localStartup(registered);
        else if (unsafeInstance instanceof AccordService && !tcmIdToAccord(registered).equals(nodeId))
            throw new IllegalStateException(String.format("Accord runs with node id %s, but this node has registered with node id %s", nodeId, registered.id()));
    }

    @VisibleForTesting
    public synchronized static void localStartup(NodeId tcmId)
    {
        Invariants.require(instance == null);
        if (!DatabaseDescriptor.getAccordTransactionsEnabled() || ClusterMetadataService.state() == GOSSIP)
        {
            if (DatabaseDescriptor.getAccordTransactionsEnabled())
                logger.error("Accord cannot be enabled in GOSSIP mode");
            unsafeSetNoop();
        }
        else
        {
            nodeId = new Node.Id(tcmId.id());
            AccordService as = new AccordService(tcmIdToAccord(tcmId));
            unsafeInstance = replyInstance = as;
            // before local startup, which can already run Accord work that uses them
            AccordCoordinatorMetrics.touch();
            AccordReplicaMetrics.touch();
            AccordSystemMetrics.touch();
            AccordExecutorMetrics.touch();
            as.localStartup();

            AccordViolationHandler.setup();
        }
    }

    public synchronized static AccordService distributedStartup()
    {
        if (unsafeInstance == NOOP_SERVICE)
            return null;

        AccordService as = (AccordService) unsafeInstance;
        if (as.state != State.STARTING)
            return as;

        as.distributedStartupInternal();
        return as;
    }

    @VisibleForTesting
    private boolean replayJournal(Long2LongHashMap minSegments)
    {
        if (getAccord().journal.replay == RESET)
        {
            if (getAccord().journal.replaySavePoint != ReplaySavePoint.NO)
                throw new IllegalArgumentException("Cannot reset state and replay from a save point; must modify either accord.journal.replay or accord.journal.replay_save_point");
            AccordKeyspace.truncateCommandsForKey();
        }

        logger.info("Starting journal replay.");
        long start = nanoTime();
        boolean success = journal().replay(node.commandStores(), minSegments);
        logger.info("Waiting for command stores to quiesce.");
        ((AccordCommandStores)node.commandStores()).waitForQuiescence();
        getBlocking(node.commandStores().forAll("Post Replay", safeStore -> ((AccordCommandStore)safeStore.commandStore()).rangeIndex().postReplay()));

        long end = nanoTime();
        logger.info("Finished journal replay. {}s elapsed", String.format("%.2f", NANOSECONDS.toMillis(end - start)/1000.0));
        return success;
    }

    public static IAccordService instance()
    {
        IAccordService i = instance;
        if (i == null)
            throw new IllegalStateException("AccordService was not started");
        return i;
    }

    public static IAccordService unsafeInstance()
    {
        IAccordService i = unsafeInstance;
        if (i == null)
            throw new IllegalStateException("AccordService was not started");
        return i;
    }

    public static Node.Id nodeId()
    {
        return nodeId;
    }

    public static boolean started()
    {
        if (!DatabaseDescriptor.getAccordTransactionsEnabled())
            return false;
        return instance != null;
    }

    @VisibleForTesting
    public AccordService(Id localId)
    {
        Invariants.require(localId != null, "static localId must be set before instantiating AccordService");
        logger.info("Starting accord with nodeId {}", localId);
        AccordAgent agent = FBUtilities.construct(CassandraRelevantProperties.ACCORD_TEST_AGENT_CLASS.getString(AccordAgent.class.getName()),
                                                  "AccordAgent",
                                                  AccordAgent.class);
        agent.setup(localId);
        AccordTimeService time = new AccordTimeService();
        this.scheduler = new AccordScheduler();
        // TODO (expected): can we pass ImmediateExecutor rather than Scheduler?
        final RequestCallbacks callbacks = new RequestCallbacks(time, scheduler);
        this.dataStore = new AccordDataStore();
        this.journal = new AccordJournal(DatabaseDescriptor.getAccord().journal);
        this.endpointMapper = new AccordEndpointInfos.Updateable();
        this.messageSink = new AccordMessageSink(endpointMapper, callbacks);
        this.topologyService = new AccordTopologyService(localId, endpointMapper);
        this.nodeStatusCoordinator = AccordNodeInfoCoordinator.create(localId, endpointMapper);
        this.node = new Node(localId,
                             messageSink,
                             topologyService,
                             time, uniqueTimeService(time),
                             () -> dataStore,
                             new KeyspaceSplitter(new EvenSplit<>(getAccord().commandStoreShardCount(), getPartitioner().accordSplitter())),
                             agent,
                             new DefaultRandom(),
                             scheduler,
                             CompositeTopologySorter.create(SizeOfIntersectionSorter.SUPPLIER,
                                                            new AccordTopologySorter.Supplier(endpointMapper, DatabaseDescriptor.getNodeProximity())),
                             DefaultRemoteListeners::new,
                             ignore -> callbacks,
                             DefaultProgressLogs::new,
                             DefaultLocalListeners.Factory::new,
                             AccordCommandStores.factory(),
                             new AccordInteropFactory(endpointMapper),
                             journal.durableBeforePersister(),
                             journal);
        this.requestHandler = new AccordVerbHandler<>(node, endpointMapper);
        this.responseHandler = new AccordResponseVerbHandler<>(node, callbacks, endpointMapper);
    }

    public static void applyProtocolModifiers(AccordConfig config)
    {
        if (config.coordinator_backlog_execution != null)
            ProtocolModifiers.Configure.setCoordinatorBacklogExecution(config.coordinator_backlog_execution);
        ProtocolModifiers.Configure.setPermitBacklogExecution(AccordInteropAdapter::permitsBacklogExecution);
        if (config.permit_coordinator_local_execution != null)
            ProtocolModifiers.Configure.setPermitCoordinatorLocalExecution(config.permit_coordinator_local_execution);
        if (config.permit_local_delivery != null)
            ProtocolModifiers.Configure.setPermitLocalDelivery(config.permit_local_delivery);
        if (config.permit_atomic_incremental_tasks != null)
            ProtocolModifiers.Configure.setPermitAtomicIncrementalTasks(config.permit_atomic_incremental_tasks);
        if (config.permit_fast_path != null)
            ProtocolModifiers.Configure.setPermittedFastPaths(new FastPaths(Stream.of(FastPath.values()).filter(fp -> fp.compareTo(config.permit_fast_path) <= 0).toArray(FastPath[]::new)));
        if (config.permit_track_stable_medium_path != null)
            ProtocolModifiers.Configure.setDefaultMediumPath(config.permit_track_stable_medium_path ? TrackStable : NoMediumPath);
        if (config.permit_fast_quorum_medium_path != null)
            ProtocolModifiers.Configure.setPermitFastQuorumMediumPath(config.permit_fast_quorum_medium_path);
        if (config.always_inform_durable_single_key != null)
            ProtocolModifiers.Configure.setInformOfSingleKeyDurabilityIfDepsSizeAtLeast(0);
        if (config.replica_execution != null)
            ProtocolModifiers.Configure.setReplicaExecution(config.replica_execution);
        ProtocolModifiers.Configure.setPermitReplicaExecution(TxnUpdate::permitsReplicaExecution);
        CommandSerializers.WritesSerializer.setSerializeKeys(config.alpha_compatibility_serialize_write_keys);
        if (config.replica_execution_distributed_persist_chance != null)
            ProtocolModifiers.Configure.setReplicaExecuteDistributedPersistChance(config.replica_execution_distributed_persist_chance);
        if (config.fast_read_execution != null)
            ProtocolModifiers.Configure.setFastReadExecution(config.fast_read_execution);
        if (config.fast_write_execution != null)
            ProtocolModifiers.Configure.setFastWriteExecution(config.fast_write_execution);
        if (config.clean_cfk_before != null)
            ProtocolModifiers.Configure.setCleanCfkBefore(config.clean_cfk_before);
        if (config.send_stable != null)
            ProtocolModifiers.Configure.setSendStableMessages(config.send_stable);
        if (config.send_minimal != null)
            ProtocolModifiers.Configure.setSendMinimal(config.send_minimal);
        if (config.unique_timestamp_on_conflict != null)
            ProtocolModifiers.Configure.setUniqueTimestampOnConflict(config.unique_timestamp_on_conflict);
    }

    /**
     * A rebootstrap needs a quorum of each range without this node, which doesn't exist with less than three replicas
     */
    private static void checkCanRebootstrap(ClusterMetadata metadata, Id self, boolean isMissing)
    {
        Set<String> oneReplica = new TreeSet<>(), twoReplicas = new TreeSet<>();
        boolean canRebootstrapOthers = false;
        for (Shard shard : AccordTopology.createAccordTopology(metadata).shards())
        {
            if (!shard.contains(self))
                continue;

            String table = metadata.schema.getTableMetadata(((TokenRange) shard.range).table()).toString();
            int replicas = shard.nodes.size() - shard.hardRemoved.size();
            if (replicas <= 1) oneReplica.add(table);
            else if (replicas == 2) twoReplicas.add(table);
            else canRebootstrapOthers = true;
        }

        if (oneReplica.isEmpty() && twoReplicas.isEmpty())
            return;

        String tables = "";
        if (!oneReplica.isEmpty()) tables += " Tables with one replica: " + oneReplica + '.';
        if (!twoReplicas.isEmpty()) tables += " Tables with two replicas: " + twoReplicas + '.';
        if (canRebootstrapOthers && isMissing)
        {
            // without a journal the node can't start in another way
            logger.error("The rebootstrap of Accord can't finish, because some tables have no quorum without this node.{} " +
                         "Until it has finished, the node takes part in reads and writes of tables without transactions, but in no transactions.", tables);
            return;
        }

        String message = "Cannot rebootstrap Accord, because as far as this node knows, some tables with transactions have no quorum without it." + tables;
        if (twoReplicas.isEmpty() && !canRebootstrapOthers)
            message += " Remove accord.journal.replay if it is set, and start once with accord.journal.stop_marker_failure_policy: ALLOW_UNSAFE_STARTUP. " +
                       "Transactions that were only in a lost part of the journal are gone then.";
        else if (!isMissing)
            message += " If only the process was killed, and no rebootstrap had been begun before, remove accord.journal.replay if it is set, " +
                       "and start once with accord.journal.stop_marker_failure_policy: ALLOW_UNSAFE_STARTUP. " +
                       "Otherwise, for example if the disk, the host or the power failed, the journal counts as lost. Empty " + getAccordJournalDirectory() + " then, and start again.";
        else
            message += " Replace the node.";
        message += " See \"Journal directory\" in the documentation of Accord.";
        throw new ConfigurationException(message);
    }

    @Override
    public synchronized void localStartup()
    {
        if (state != State.INIT)
            return;

        // a rebootstrap must also be possible if the marker can't be read
        boolean isMissing = !ReplayMarkers.startMarker().exists() && (AccordKeyspace.hasStarted() || journal.hasLostSegments());

        BootstrapReason rebootstrap = null;
        if (getAccord().journal.replay == REBOOTSTRAP_RESET)
        {
            rebootstrap = LOG_CORRUPTED;
        }
        else if (getAccord().journal.replay == REBOOTSTRAP_INCOMPLETE)
        {
            rebootstrap = LOG_INCOMPLETE;
        }
        else
        {
            long startMarker = ReplayMarkers.readStartMarker();
            long stopMarker = ReplayMarkers.readStopMarker();
            String incomplete = null;
            if (isMissing)
                incomplete = "Accord has run on this node before, but its journal or the journal's start marker is missing from " + getAccordJournalDirectory() + " (is it mounted?)";
            else if (stopMarker < startMarker)
                incomplete = "Stop marker is older than start marker (" + stopMarker + '<' + startMarker + ')';

            if (incomplete != null)
            {
                switch (getAccord().journal.stopMarkerFailurePolicy)
                {
                    default: throw new UnhandledEnum(getAccord().journal.stopMarkerFailurePolicy);
                    case EXIT:
                        throw new RuntimeException(incomplete + ", so cannot assume we have a complete log of our votes in any consensus groups. " +
                                                   "If all tables with transactions have three or more replicas, start once with accord.journal.replay set to REBOOTSTRAP_INCOMPLETE. " +
                                                   "We then rebuild our state from the other replicas, and wait until enough of them are up. Otherwise, or if they have lost their " +
                                                   "journals too, see \"Journal directory\" in the documentation of Accord. Exiting.");

                    case ALLOW_UNSAFE_STARTUP:
                    case UNSAFE_STARTUP:
                        logger.warn("{}, so cannot assume we have a complete log of our votes in any consensus groups. Continuing to startup as configured.", incomplete);
                        break;

                    case REBOOTSTRAP:
                        logger.info("{}. Rebootstrapping.", incomplete);
                        rebootstrap = LOG_INCOMPLETE;
                }
            }
        }

        if (rebootstrap != null)
            checkCanRebootstrap(ClusterMetadata.current(), node.id(), isMissing);

        // our journal gets new segments before its start marker, so another start couldn't tell from it that it was lost
        if (isMissing || rebootstrap != null)
            AccordKeyspace.setStarted();

        // New command stores mustn't load what earlier ones have saved for a key, as they don't have the bounds that go with it.
        // Without a rebootstrap we need the compacted part of the journal, and then also what goes with it.
        if (isMissing && journal.hasNoSegments())
        {
            if (rebootstrap != null)
            {
                AccordKeyspace.truncateJournal();
                if (ReplayMarkers.saveDirectory().exists())
                    ReplayMarkers.saveDirectory().deleteRecursive();
            }
            if (journal.maxTableDescriptor() == 0)
                AccordKeyspace.truncateCommandsForKey();
        }

        logger.info("Starting background compaction of system_accord");
        // We control this ourselves to ensure it starts when we need it, as especially commands_for_key
        // can accumulate a lot of state and degrade replay performance significantly.
        // We submit to non-accord executors so that they get shutdown after accord shutsdown, since these do not submit
        // any accord work (only compaction/flush of C* tables with accord data)
        ScheduledExecutors.scheduledFastTasks.scheduleWithFixedDelay(() -> {
            CompactionManager.instance.submitBackground(AccordColumnFamilyStores.commandsForKey);
            CompactionManager.instance.submitBackground(AccordColumnFamilyStores.journal);
        }, 0L, 1L, MINUTES);

        long durabilityFlushIntervalNanos = DatabaseDescriptor.getAccordDurabilityFlushInterval(NANOSECONDS);
        ScheduledExecutors.scheduledFastTasks.scheduleWithFixedDelay(() -> AccordDurableOnFlush.flushWaitingCfs(durabilityFlushIntervalNanos),
                                                                     durabilityFlushIntervalNanos, durabilityFlushIntervalNanos/2, NANOSECONDS);

        state = State.STARTING;
        node.unsafeSetReplaying(true);
        try
        {
            node.durability().stop();

            journal.open(node);
            node.load();

            ClusterMetadata metadata = ClusterMetadata.current();
            endpointMapper.updateMapping(metadata);

            // Initialise command stores using latest topology from the log;
            // if there are no local command stores, don't report any topologies and simply fetch the latest known in the cluster
            // this avoids a registered (not joined) node learning of topologies, then later restarting with some intervening
            // epochs having been garbage collected by the other nodes in the cluster

            topologyService.onStartup(node);
            List<TopologyUpdate> images = journal.loadTopologies();
            TopologyUpdate last = images.isEmpty() ? null : images.get(images.size() - 1);
            boolean initialiseCommandStores = last != null && !last.commandStores.isEmpty();
            // needed to compute the writes of the transactions that are executed by the replay
            TableMigrationHistory.instance.start(images.isEmpty() ? Epoch.EMPTY : Epoch.create(images.get(0).global.epoch()));
            if (initialiseCommandStores)
                node.commandStores().initializeTopologyUnsafe(last);

            node.commandStores().forAllUnsafe(cs -> cs.unsafeProgressLog().stop());

            // restore save points before starting the journal so we can validate consistency between journal and save point state (where possible)
            Long2LongHashMap minSegments;
            if (rebootstrap != null) minSegments = null;
            else
            {
                switch (getAccord().journal.replaySavePoint)
                {
                    default: throw new UnhandledEnum(getAccord().journal.replaySavePoint);
                    case NO: minSegments = new Long2LongHashMap(0L); break;
                    case LATEST: minSegments = restoreFromSavePoints(node.commandStores());
                }
            }

            // now start the journal before we replay, as replay may trigger its own new journal writes
            journal.start(node);

            if (initialiseCommandStores)
            {
                // Replay local topologies
                for (TopologyUpdate image : images)
                    node.topology().reportTopology(image.global);
                getBlocking(node.commandStores().repeatLostUnbootstraps());
                getBlocking(node.commandStores().markRegainedPermanentlyUnsafeToRead());
            }

            node.commandStores().forAllUnsafe(cs -> cs.unsafeProgressLog().start());
            if (rebootstrap != null)
            {
                // cannot rebootstrap until we register for topology updates, to ensure we keep up to date with advancement of epochs
                rebootstrapOnStart = rebootstrap;
            }
            else
            {
                replayJournal(minSegments);

                if (getAccord().execute_waiting_on_start)
                {
                    logger.info("Execute waiting transactions...");
                    List<AsyncResult<Void>> results = new ArrayList<>();
                    node.commandStores().forAllUnsafe(commandStore -> results.add(commandStore.tryToExecuteListeningTxns(false)));
                    if (!results.isEmpty())
                    {
                        Future<?> future = toFuture(AsyncResults.reduce(results, Reduce.toNull()));
                        long timeoutSeconds = getAccord().execute_waiting_on_start_timeout.toSeconds();
                        if (timeoutSeconds <= 0) future.awaitUninterruptibly().rethrowIfFailed();
                        else if (!future.awaitUninterruptibly(timeoutSeconds, SECONDS))
                        {
                            if (getAccord().execute_waiting_on_start_fail_on_timeout)
                                throw new RuntimeException("Timeout waiting to exeute waiting transactions");
                            logger.warn("Timeout waiting to exeute waiting transactions");
                        }
                        else future.rethrowIfFailed();
                    }
                }
            }
        }
        finally
        {
            node.unsafeSetReplaying(false);
        }
        node.commandStores().forAllUnsafe(commandStore -> ((AccordCommandStore)commandStore).ensureDurable());
        hasReplayedJournal = rebootstrap == null;
    }

    private Long2LongHashMap restoreFromSavePoints(CommandStores commandStores)
    {
        Long2LongHashMap result = new Long2LongHashMap(0);
        Future<List<Map.Entry<Integer, Long>>> future = toFuture(((AccordCommandStores)commandStores).restoreState());
        future.awaitThrowUncheckedOnInterrupt();
        List<Map.Entry<Integer, Long>> success = future.getNow();
        if (success != null)
        {
            for (Map.Entry<Integer, Long> e : success)
            {
                if (e != null && e.getValue() > 0)
                    result.put(e.getKey(), e.getValue());
            }
        }

        return result;
    }

    /**
     * We were down when we were unmarked as stale, see {@link AccordOperations#accordMarkRejoining}, so we need the latest metadata
     */
    private void checkRebuildNotRequired()
    {
        if (rebootstrapOnStart != null || DatabaseDescriptor.getUnsafeTCMMode())
            return;

        if (!fetchLatestMetadata().accordNodeInfos.getOrDefault(node.id()).isUnableToCalculateDeps())
            return;

        String reason = "The other replicas may have erased transactions that we have missed while we were marked stale";
        switch (getAccord().journal.stopMarkerFailurePolicy)
        {
            default:
                throw new RuntimeException(reason + ". To rebuild our state from the other replicas, empty " + getAccordJournalDirectory() + " and start once with " +
                                           "accord.journal.replay set to REBOOTSTRAP_INCOMPLETE. This waits until enough of them are up, which is never the case if a " +
                                           "keyspace with Accord tables has a replication factor of 1 or 2. If our state has been rebuilt since, start once with " +
                                           "accord.journal.stop_marker_failure_policy set to ALLOW_UNSAFE_STARTUP. Exiting.");

            case ALLOW_UNSAFE_STARTUP:
            case UNSAFE_STARTUP:
                logger.warn("{}. Continuing to startup as configured.", reason);
        }
    }

    /**
     * The CMS may still be starting too
     */
    private static ClusterMetadata fetchLatestMetadata()
    {
        long deadline = nanoTime() + DatabaseDescriptor.getCmsAwaitTimeout().to(NANOSECONDS);
        while (true)
        {
            try
            {
                return ClusterMetadataService.instance().processor().fetchLogAndWait(null, Retry.until(deadline, TCMMetrics.instance.fetchLogRetries));
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                if (nanoTime() >= deadline)
                {
                    logger.warn("Could not fetch the latest cluster metadata, so we don't know if our Accord state has to be rebuilt after nodetool accord mark_rejoining. Continuing to startup.", t);
                    return ClusterMetadata.current();
                }
                Uninterruptibles.sleepUninterruptibly(1, SECONDS);
            }
        }
    }

    private void distributedStartupInternal()
    {
        // stores that are added from here on bootstrap the ranges they gain with their topology change
        CommandStore[] restored = node.commandStores().all();
        finishTopologyInitialization();
        if (topology().current().hardRemovedIds().contains(node.id()) || ClusterMetadata.current().accordNodeInfos.hardRemoved().contains(node.id()))
            throw new ConfigurationException("This node was marked with nodetool accord mark_hard_removed and can't start again, " +
                                             "as the other replicas have decided Accord transactions without it. " +
                                             "Replace it with another node, unless it has been replaced or removed already.");
        WatermarkCollector.fetchAndReportWatermarksAsync(topology())
                          .addCallback((success, failure) -> {
                              topologyService.afterStartup(node);

                          });

        nodeStatusCoordinator.start();
        checkRebuildNotRequired();

        synchronized (this)
        {
            // a drain by the shutdown hook doesn't wait for the start of the node
            if (state != State.STARTING)
                throw new IllegalStateException("Unable to start Accord because the node is shutting down.");

            // we write the start marker before starting durability service because
            // even though we have not initialised the request handler we can self deliver
            // and count our self response to any global durability decision
            journal.writeStartMarker();
            AccordKeyspace.setStarted();

            // we set ourselves to STARTED before starting progress logs as this is the condition we use to decide if we
            // start the progress log on command store initialisation (so creates a synchronisation point)
            state = State.STARTED;
        }

        // TODO (required): we need to refuse self-delivery of messages until rebootstrap starts (from progress log)
        // durability requires TCM registration so we learn of new epochs that could block agreement of new sync points
        node.durability().shards().reconfigure(Ints.checkedCast(getAccordShardDurabilityTargetSplits()),
                                               Ints.checkedCast(getAccordShardDurabilityMaxSplits()),
                                               Ints.checkedCast(getAccordShardDurabilityCycle(SECONDS)), SECONDS);
        node.durability().global().setGlobalCycleTime(Ints.checkedCast(getAccordGlobalDurabilityCycle(SECONDS)), SECONDS);
        BootstrapReason rebootstrap = rebootstrapOnStart;
        if (rebootstrap == null)
            node.durability().start();

        // we start progress log before rebootstrap to help reduce the time to recover transactions we miss during the
        // period between deciding our log bound and ensuring it has reached a global quorum
        node.commandStores().forAllUnsafe(cs -> cs.unsafeProgressLog().start());

        if (rebootstrap != null)
        {
            logger.info("Rebootstrapping ({}) in epoch {}", rebootstrap, node.epoch());
            EpochReady ready = node.commandStores().rebootstrap(node, null, rebootstrap);

            // once every store is refusing to process requests we are safe to open up the network (we wrote the start marker earlier)
            getBlocking(ready.refusing());

            // rebootstrap requires durability service (which requires TCM), but as our log is incomplete this mustn't
            // sync the epochs we have replayed before we refuse requests
            node.durability().start();

            logger.info("Rebootstrap: Begin processing Accord messages from peers (unsafe queries will be rejected)");
            instance = requestInstance = this;

            // Once each store is processing some requests, we can advertise ourselves as up but UNREADABLE
            getBlocking(ready.notRefusing());
            logger.info("Rebootstrap: Declare to peers that Accord node is UP but UNABLE_TO_CALCULATE_DEPS");
            nodeStatusCoordinator.declareStarted(UNABLE_TO_CALCULATE_DEPS);

            getBlocking(ready.coordinate());
            logger.info("Rebootstrap: Coordination state has been successfully fetched from peers; now participating in quorum decisions");

            getBlocking(ready.reads());
            rebootstrapOnStart = null;
            logger.info("Rebootstrap ({}) complete in epoch {}", rebootstrap, node.epoch());
        }
        else
        {
            instance = requestInstance = this;
        }

        nodeStatusCoordinator.declareStarted(UNREADABLE);
        // finish bootstraps of ranges gained from other nodes; a node that is not a member yet resumes its own in BootstrapAndJoin
        if (rebootstrap == null && isMember())
        {
            for (CommandStore commandStore : restored)
                commandStore.resumeBootstrap(node, GAIN_OWNERSHIP).invoke(node.agent());
        }
        // trigger catchup only after our progress mechanisms are initialised
        catchup();
        if (!isStopRequested())
            nodeStatusCoordinator.declareStarted(READY);
    }

    // the bootstrap state is no substitute, as it is COMPLETED before a node that is joining becomes a member
    private static boolean isMember()
    {
        NodeState state = ClusterMetadata.current().myNodeState();
        return state == NodeState.JOINED || state == NodeState.LEAVING || state == NodeState.MOVING;
    }

    void catchup()
    {
        AccordConfig config = DatabaseDescriptor.getAccord();
        if (!config.catchup_on_start)
        {
            logger.info("Catchup disabled; continuing to startup");
            return;
        }

        BootstrapState bootstrapState = SystemKeyspace.getBootstrapState();
        if (bootstrapState == COMPLETED)
        {
            node.commandStores().forAllUnsafe(commandStore -> ((DefaultProgressLog)commandStore.unsafeProgressLog()).setMode(CATCH_UP));
            try
            {
                CatchupFallbackMode onError = supportedFallbackMode(config.catchup_on_start_on_error);
                CatchupFallbackMode onTimeout = supportedFallbackMode(config.catchup_on_start_on_timeout);
                if (onTimeout == CONTINUE && onError == IGNORE)
                    onError = CONTINUE;

                long maxLatencyNanos = config.catchup_on_start_fail_latency.toNanoseconds();
                int attempts = 1;
                UnlimitedCatchup unlimited = new UnlimitedCatchup(maxLatencyNanos);
                while (true)
                {
                    logger.info("Catchup with quorum...");
                    long start = nanoTime();
                    long failAt = start + maxLatencyNanos;
                    Future<Unsuccessful> f = toFuture(Catchup.catchup(node, onTimeout == CONTINUE ? start + DAYS.toNanos(1) : failAt, NANOSECONDS));
                    if (onTimeout == CONTINUE && !unlimited.await(f))
                        return;

                    Unsuccessful result = null;
                    if (f.awaitUntilThrowUncheckedOnInterrupt(failAt))
                    {
                        Throwable failed = f.cause();
                        result = f.getNow();

                        if (failed != null)
                        {
                            switch (onError)
                            {
                                default: throw new UnhandledEnum(onError);
                                case CONTINUE:
                                    logger.error("Could not catchup with peers; retrying", failed);
                                    if (!unlimited.awaitRetry())
                                        return;
                                    continue;
                                case EXIT:
                                    logger.error("Could not catchup with peers; exiting", failed);
                                    throw new RuntimeException("Could not catchup with peers", failed);
                                case IGNORE:
                                    logger.error("Could not catchup with peers; continuing to startup", failed);
                                    return;
                                case REBOOTSTRAP:
                                case REBOOTSTRAP_AND_CATCHUP:
                                    logger.error("Could not catchup with peers; rebootstrapping", failed);
                                    getBlocking(rebootstrap(CATCHUP, false));
                                    if (onError == REBOOTSTRAP)
                                        return;
                                    ++attempts;
                                    onError = onTimeout = rebootstrapFallbackMode(config);
                                    continue;
                            }
                        }

                        long end = nanoTime();
                        double seconds = NANOSECONDS.toMillis(end - start)/1000.0;
                        if (result == null)
                        {
                            logger.info("Finished catchup with all quorums. {}s elapsed.", String.format("%.2f", seconds));
                            if (seconds <= config.catchup_on_start_success_latency.toSeconds() || attempts >= config.catchup_on_start_max_slow_attempts)
                                return;

                            logger.info("Catchup was slow, so we may be behind again; retrying");
                            ++attempts;
                            continue;
                        }
                    }

                    switch (onTimeout)
                    {
                        default: throw new UnhandledEnum(onTimeout);
                        case CONTINUE:
                            logger.warn("Catchup was incomplete for {}; retrying", result.ranges);
                            if (!unlimited.awaitRetry())
                                return;
                            continue;
                        case EXIT:
                            if (result == null) logger.error("Catchup timed out; aborting after {} attempts and shutting down", attempts);
                            else logger.error("Catchup was incomplete for {}; aborting after {} attempts and shutting down", result.ranges, attempts);
                            throw new RuntimeException("Could not catchup with peers");
                        case IGNORE:
                            if (result == null) logger.info("Catchup timed out, continuing to startup after {} attempts", attempts);
                            else logger.info("Catchup was incomplete for {}, continuing to startup after {} attempts", result.ranges, attempts);
                            return;
                        case REBOOTSTRAP:
                        case REBOOTSTRAP_AND_CATCHUP:
                            if (result == null) logger.info("Catchup timed out, rebootstrapping after {} attempts", attempts);
                            else logger.info("Catchup was incomplete for {}, rebootstrapping after {} attempts", result.ranges, attempts);
                            getBlocking(rebootstrap(CATCHUP, result == null ? null : result.ranges, false)); // see above
                            if (onTimeout == REBOOTSTRAP)
                                return;
                            ++attempts;
                            onError = onTimeout = rebootstrapFallbackMode(config);
                            continue;
                    }
                }
            }
            finally
            {
                node.commandStores().forAllUnsafe(commandStore -> ((DefaultProgressLog)commandStore.unsafeProgressLog()).unsetMode(CATCH_UP));
            }
        }
        else
        {
            logger.info("No catchup, as bootstrap state is {}", bootstrapState);
        }
    }

    /**
     * Waits for a catchup however long it takes, and once it has taken longer than the limit, reports from time to time how far it is
     */
    private class UnlimitedCatchup
    {
        final long start = nanoTime();
        final long reportInterval;
        long reportAt;
        String prevMissing;

        UnlimitedCatchup(long maxLatencyNanos)
        {
            reportInterval = Math.min(MINUTES.toNanos(5), Math.max(MINUTES.toNanos(1), maxLatencyNanos));
            reportAt = start + maxLatencyNanos;
        }

        /**
         * @return false if the node is stopped or drained
         */
        boolean await(Future<Unsuccessful> catchup)
        {
            while (!catchup.awaitUntilThrowUncheckedOnInterrupt(nanoTime() + SECONDS.toNanos(1)))
            {
                if (isStopRequested())
                    return false;
                maybeReport();
            }
            return !isStopRequested();
        }

        /**
         * @return false if the node is stopped or drained
         */
        boolean awaitRetry()
        {
            for (int i = 0; i < CATCHUP_RETRY_SECONDS && !isStopRequested(); ++i)
            {
                maybeReport();
                Uninterruptibles.sleepUninterruptibly(1, SECONDS);
            }
            return !isStopRequested();
        }

        private void maybeReport()
        {
            if (nanoTime() - reportAt < 0)
                return;

            String missing = countMissing();
            List<InetAddressAndPort> down = new ArrayList<>();
            for (InetAddressAndPort endpoint : ClusterMetadata.current().directory.allJoinedEndpoints())
            {
                if (!FailureDetector.instance.isAlive(endpoint))
                    down.add(endpoint);
            }
            logger.warn("Accord has been catching up for {}s, and this node doesn't serve clients until it has caught up. Transactions that it knows of and still has to fetch, " +
                        "counted per command store: {}{}. Nodes that are down: {}. If too few replicas are up, start them. If this doesn't get on for long although they are up, " +
                        "restart this node with accord.catchup_on_start_on_timeout: REBOOTSTRAP and a short accord.catchup_on_start_fail_latency. If a quorum of the replicas is lost, restart it with IGNORE instead.",
                        NANOSECONDS.toSeconds(nanoTime() - start), missing, prevMissing == null ? "" : " (" + prevMissing + " in the last message)", down);
            prevMissing = missing;
            reportAt = nanoTime() + reportInterval;
        }

        private String countMissing()
        {
            List<AsyncChain<Integer>> chains = new ArrayList<>();
            for (CommandStore commandStore : node.commandStores().all())
            {
                chains.add(commandStore.chain((Empty) () -> "Report catchup", safeStore -> {
                    int count = 0;
                    DefaultProgressLog.ImmutableView view = ((DefaultProgressLog) commandStore.unsafeProgressLog()).immutableView();
                    while (view.advance())
                    {
                        if (view.waitingProgress() != Progress.NoneExpected)
                            ++count;
                    }
                    return count;
                }));
            }
            Future<Integer> count = toFuture(AsyncChains.reduce(chains, Integer::sum, 0));
            return count.awaitUntilThrowUncheckedOnInterrupt(nanoTime() + SECONDS.toNanos(10)) && count.isSuccess() ? count.getNow().toString() : "unknown";
        }
    }

    private boolean isStopRequested()
    {
        return state.compareTo(State.STOPPED) >= 0 || StorageService.instance.isStopRequested();
    }

    private CatchupFallbackMode supportedFallbackMode(CatchupFallbackMode mode)
    {
        if (mode != CONTINUE)
            return mode;

        for (Shard shard : node.topology().current().shards())
        {
            if (shard.contains(node.id()) && shard.nodes.size() - shard.hardRemoved.size() < 3)
            {
                logger.warn("Converting {} to {} for the catchup, as {} has fewer than three replicas and may not be able to catch up", mode, IGNORE, shard.range);
                return IGNORE;
            }
        }
        return mode;
    }

    private CatchupFallbackMode rebootstrapFallbackMode(AccordConfig config)
    {
        CatchupFallbackMode mode = supportedFallbackMode(config.catchup_on_start_on_rebootstrap_fallback);
        if (mode == REBOOTSTRAP_AND_CATCHUP)
        {
            CatchupFallbackMode newMode = EXIT;
            logger.warn("Converting {} to {} after first failed rebootstrap, to avoid infinite loop", mode, newMode);
            mode = newMode;
        }
        return mode;
    }

    /**
     * Startup is broken up in two phases: local and distributed startup. During local startup, we replay up to
     *  the latest epoch known to the node prior to restart. After that, we replay journal itself, and only after
     *  that we finish initialization and replay the rest of epochs.
     */
    void finishTopologyInitialization()
    {
        endpointMapper.updateMapping(ClusterMetadata.current());
        TopologyManager topology = node.topology();
        long highestKnown = -1;
        if (!topology.active().isEmpty())
        {
            highestKnown = topology.active().epoch();
        }
        try
        {
            TopologyRange remote = fetchTopologies(highestKnown + 1);

            if (remote != null) // TODO (required): if remote.min > highestKnown + 1, should we decide if we need to truncate our local topologies? Probably not until startup has finished.
            {
                // Accord needs consecutive epochs, so it waits for the missing ones forever if no other node has them either
                if (highestKnown >= 0 && remote.min > highestKnown + 1 && !forgetEpochsIfUnused())
                    logger.error("Accord has the epochs up to {} on this node, but the first node that answered only has those since {}. If no other node has the epochs " +
                                 "between, Accord doesn't follow the cluster metadata on this node, and transactions through it time out. If this node had no ranges of tables " +
                                 "with transactions when it was stopped, restart it once more after a few minutes. If that doesn't help and it still has none, remove the state " +
                                 "of Accord on it, after nodetool drain and a stop. If it had ranges, this is expected in a recovery of the cluster metadata, until the state " +
                                 "of Accord is removed on all nodes. If it was removed on all other nodes, it has to be removed on this one too, after nodetool drain and " +
                                 "a stop. Don't remove it earlier, as it can have the only copy of writes. See \"Recovery of the cluster metadata\" in the documentation on operating Accord.",
                                 highestKnown, remote.min);

                remote.forEach(node.topology()::reportTopology, remote.min, Integer.MAX_VALUE);
                if (remote.current > highestKnown)
                    highestKnown = remote.current;
            }

            // Subscribe to TCM events, and collect any we may have missed to report now
            MetadataChangeListener.Sink sink = new MetadataChangeListener.Sink()
            {
                @Override
                public MetadataChangeListener.Sink update(ClusterMetadata next)
                {
                    if (state != State.SHUTDOWN)
                        maybeReportMetadata(next);
                    return this;
                }
            };

            while (true)
            {
                MetadataChangeListener.Collector collector = MetadataChangeListener.instance.replaceSinkIfEmpty(sink);
                if (collector == null)
                    break;

                for (ClusterMetadata item : collector.getItems())
                {
                    if (item.epoch.getEpoch() > highestKnown)
                        maybeReportMetadata(item);
                }
            }
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            throw new UncheckedInterruptedException(e);
        }
        catch (ExecutionException e)
        {
            throw new RuntimeException(e);
        }
    }

    /**
     * If we have no ranges any more, we can start with the epochs that the other nodes still have, once we know from them
     * that ours are retired
     */
    private boolean forgetEpochsIfUnused() throws InterruptedException
    {
        return topology().active().currentLocal().isEmpty() &&
               WatermarkCollector.fetchAndReportWatermarksAsync(topology()).await(DatabaseDescriptor.getAccordRangeSyncPointTimeoutNanos(), NANOSECONDS) &&
               topology().forgetEpochsIfUnused();
    }

    private void maybeReportMetadata(ClusterMetadata metadata)
    {
        endpointMapper.updateMapping(metadata);
        if (!loggedHardRemoved && metadata.accordNodeInfos.hardRemoved().contains(node.id()))
        {
            loggedHardRemoved = true;
            logger.error("This node was marked hard removed for Accord. The other nodes ignore it, so its transactions fail. Stop it, and don't start it again.");
        }

        ActiveEpochs epochs = topology().active();
        if (!metadata.schema.hasAccordKeyspaces() && epochs.isEmpty())
            return;

        if (epochs.epoch() >= metadata.epoch.getEpoch())
            return;

        // On first boot, we have 2 options:
        //
        //  - we can start listening to TCM _before_ we replay topologies
        //  - we can start listening to TCM _after_ we replay topologies
        //
        // If we start listening to TCM _before_ we replay topologies from other nodes,
        // we may end up in a situation where TCM reports metadata that would create an
        // `epoch - 1` epoch state that is not associated with any topologies, and
        // therefore should not be listened upon.
        //
        // If we start listening to TCM _after_ we replay topologies, we may end up in a
        // situation where TCM reports metadata that is 1 (or more) epochs _ahead_ of the
        // last known epoch. Previous implementations were using TCM peer catch up, which
        // could have resulted in gaps.
        //
        // Current protocol solves both problems by _first_ replaying topologies form peers,
        // then subscribing to TCM _and_, if there are still any gaps, filling them again.
        // However, it still has a slight chance of creating an `epoch - 1` epoch state
        // not associated with any topologies, which under "right" circumstances could
        // have been waited upon with `epochReady`. This check precludes creation of this
        // epoch: by the time this code can be called, remote topology replay is already
        // done, so TCM listener will only report epochs that are _at least_ min epoch.
        Topology topology = AccordTopology.createAccordTopology(metadata);
        topology().reportTopology(topology);
        TableMigrationHistory.instance.truncateBefore(Epoch.create(topology().minEpoch()));
    }


    /**
     * Queries peers to discover min epoch, and then fetches all topologies between min and current epochs
     */
    private TopologyRange fetchTopologies(long from) throws ExecutionException, InterruptedException
    {
        ClusterMetadata metadata = ClusterMetadata.current();

        Set<InetAddressAndPort> peers = new HashSet<>();
        peers.addAll(metadata.directory.allAddresses());
        peers.remove(FBUtilities.getBroadcastAddressAndPort());

        // No peers: single node cluster or first node to boot
        if (peers.isEmpty())
            return null;

        try
        {
            logger.info("Fetching topologies for epochs [{}, {}] from {}", from, metadata.epoch.getEpoch(), peers);
            Future<TopologyRange> futures = FetchTopologies.fetch(SharedContext.Global.instance,
                                                                  peers,
                                                                  from,
                                                                  Long.MAX_VALUE);
            TopologyRange response = futures.get();
            logger.info("Fetched topologies {}", response);

            // We're behind and need to catch up CMS first.
            if (response.current > ClusterMetadata.current().epoch.getEpoch())
                ClusterMetadataService.instance().fetchLogFromCMS(Epoch.create(response.current));

            if (response.current >= from)
                return response;
        }
        catch (Throwable e)
        {
            logger.info("Failed to fetch epochs [{}, {}] from {}", from, metadata.epoch.getEpoch(), peers);
        }

        // After trying to contact all peers, and retrying according to retry spec on them, we give up.
        // If there were no new known TCM epochs, we still allow Accord to start up, assuming there are no new epochs.
        return null;
    }

    @Override
    public IVerbHandler<? extends Request> requestHandler()
    {
        return requestHandler;
    }

    @Override
    public IVerbHandler<? extends Reply> responseHandler()
    {
        return responseHandler;
    }

    public ShardDurability.ImmutableView shardDurability()
    {
        return node.durability().shards().immutableView();
    }

    @Override
    public AsyncResult<?> sync(Object requestedBy, TxnId minBound, Ranges ranges, @Nullable Collection<Id> include, Collection<Id> ineligible, SyncLocal syncLocal, SyncRemote syncRemote, SyncReadable readable, long timeout, TimeUnit timeoutUnits)
    {
        return node.durability().sync(requestedBy, ExclusiveSyncPoint, minBound, ranges, include, ineligible, syncLocal, syncRemote, readable, timeout, timeoutUnits);
    }

    @Override
    public AsyncChain<Void> syncKeysForMigration(TxnId minBound, Keys keys, SyncLocal syncLocal, SyncRemote syncRemote)
    {
        return coordinateEmpty(minBound, keys, MAX_REJECTED_ATTEMPTS).flatMap(txnId -> awaitApplied(txnId, keys, syncLocal, syncRemote));
    }

    private AsyncChain<TxnId> coordinateEmpty(TxnId minBound, Keys keys, int remainingAttempts)
    {
        TxnId txnId = node.nextTxnId(minBound, keys, Write);
        return node.withEpochAtLeast(txnId.epoch(), null, () -> {
            Txn txn = new Txn.InMemory(Write, keys, TxnRead.createNoOpRead(keys), TxnQuery.UNSAFE_EMPTY, TxnUpdate.empty(), new TableMetadatasAndKeys(TableMetadatas.none(), keys));
            return CoordinateTransaction.coordinate(node, txnId, txn).map(ignore -> txnId);
        }).recover(fail -> {
            if (remainingAttempts == 1 || !canBeTooOld(fail))
                return null;
            if (isOnlyTooOld(fail))
                return coordinateEmpty(minBound, keys, remainingAttempts - 1);
            // the next attempt would wait for this one as long as it is undecided on a replica. As it changes nothing,
            // it can run again whatever became of it.
            return recoverRefused(txnId, keys, fail).map(outcome -> true)
                                                    .recover(ignore -> AsyncChains.success(false))
                                                    .flatMap(ignore -> coordinateEmpty(minBound, keys, remainingAttempts - 1));
        });
    }

    private AsyncChain<? extends Outcome> recoverRefused(TxnId txnId, Seekables<?, ?> keys, Throwable refused)
    {
        // replicas can already know it with this home key
        FullRoute<?> route = keys.toRoute(AccordResult.findCoordinationFailed(refused).homeKey());
        return node.recover(txnId, InvalidIf.NotKnownToBeInvalid, route, LatentStoreSelector.standard());
    }

    // the coordinator has the result of a transaction before its replicas have applied it
    private AsyncChain<Void> awaitApplied(TxnId txnId, Keys keys, SyncLocal syncLocal, SyncRemote syncRemote)
    {
        List<AsyncChain<Boolean>> applied = new ArrayList<>(keys.size());
        for (Key key : keys)
        {
            KeyBarriers.Found barrier = new KeyBarriers.Found(txnId, key.toUnseekable(), NoLocal, NoRemote);
            applied.add(KeyBarriers.await(node, node.someExclusiveExecutor(), barrier, syncLocal, syncRemote));
        }
        return AsyncChains.allOf(applied).mapToNull();
    }

    @Override
    public AsyncChain<Timestamp> maxConflict(Ranges ranges)
    {
        return CoordinateMaxConflict.maxConflict(node, ranges);
    }

    static class AsyncFutureCallback<V> extends AsyncFuture<V> implements BiConsumer<V, Throwable>
    {
        private Cancellable cancel;
        @Override
        public void accept(V v, Throwable fail)
        {
            if (fail == null) trySuccess(v);
            else tryFailure(fail);
            cancel = null;
        }

        @Override
        public boolean cancel(boolean b)
        {
            if (!super.cancel(b))
                return false;

            Cancellable cancel = this.cancel;
            if (cancel != null)
            {
                this.cancel = null;
                cancel.cancel();
            }
            return true;
        }
    }

    public static <V> Future<V> toFuture(AsyncChain<V> chain)
    {
        AsyncFutureCallback<V> future = new AsyncFutureCallback<>();
        Cancellable cancel = chain.begin(future);
        if (cancel != null)
            future.cancel = cancel; // racey, but not enough of a problem to leak the reference to justify adding an extra read of isDone()
        return future;
    }

    public static <V> Future<V> toFuture(AsyncResult<V> result)
    {
        if (result instanceof Future<?>)
            return (Future<V>) result;

        AsyncPromise<V> promise = new AsyncPromise<>();
        result.invoke((success, failure) -> {
            if (failure == null) promise.trySuccess(success);
            else promise.tryFailure(failure);
        });
        return promise;
    }

    public static <V> V getBlocking(AsyncChain<V> async)
    {
        return syncAndRethrow(toFuture(async)).getNow();
    }

    public static <V> V getBlocking(AsyncResult<V> async)
    {
        return syncAndRethrow(toFuture(async)).getNow();
    }

    private static <V> Future<V> syncAndRethrow(Future<V> future)
    {
        future.syncThrowUncheckedOnInterrupt()
              .rethrowIfFailed();
        return future;
    }

    public static <V> V getBlocking(AsyncChain<V> async, Seekables<?, ?> keysOrRanges, RequestBookkeeping bookkeeping, long startedAt, long deadline, boolean isTxnRequest)
    {
        return getBlocking(async, null, keysOrRanges, bookkeeping, startedAt, deadline, isTxnRequest);
    }

    public static <V> V getBlocking(AsyncChain<V> async, @Nullable TxnId txnId, Seekables<?, ?> keysOrRanges, RequestBookkeeping bookkeeping, long startedAt, long deadline, boolean isTxnRequest)
    {
        AccordResult<V> result = new AccordResult<>(txnId, keysOrRanges, bookkeeping, startedAt, deadline, isTxnRequest, null);
        async.begin(result);
        return result.awaitAndGet();
    }

    public static <V> V getBlocking(AsyncResult<V> async, Seekables<?, ?> keysOrRanges, RequestBookkeeping bookkeeping, long startedAt, long deadline, boolean isTxnRequest)
    {
        return getBlocking(async, null, keysOrRanges, bookkeeping, startedAt, deadline, isTxnRequest);
    }

    public static <V> V getBlocking(AsyncResult<V> async, @Nullable TxnId txnId, Seekables<?, ?> keysOrRanges, RequestBookkeeping bookkeeping, long startedAt, long deadline, boolean isTxnRequest)
    {
        AccordResult<V> result = new AccordResult<>(txnId, keysOrRanges, bookkeeping, startedAt, deadline, isTxnRequest, null);
        async.invoke(result);
        return result.awaitAndGet();
    }

    public static <V> V getBlocking(AsyncChain<V> async, Seekables<?, ?> keysOrRanges, RequestBookkeeping bookkeeping, long startedAt, long deadline)
    {
        return getBlocking(async, keysOrRanges, bookkeeping, startedAt, deadline, false);
    }

    public static Keys intersecting(Keys keys)
    {
        if (keys.isEmpty())
            return keys;

        TableId tableId = tableId(keys, r -> ((AccordRoutableKey)r).table());
        return sliceToAccord(tableId, keys, Keys::overlapping, false);
    }

    public static Ranges intersecting(Ranges ranges)
    {
        if (ranges.isEmpty())
            return ranges;

        TableId tableId = tableId(ranges, r -> ((TokenRange)r).table());
        return sliceToAccord(tableId, ranges, Ranges::overlapping, true);
    }

    private static <C extends Seekables<?, ?>> C sliceToAccord(TableId tableId, C collection, BiFunction<C, Ranges, C> slice, boolean includeNotMigrating)
    {
        ClusterMetadata cm = ClusterMetadata.current();
        TableMetadata tm = getTableMetadata(cm, tableId);

        // Accord manages the ranges that don't migrate away from it yet
        if (includeNotMigrating && tm.params.transactionalMigrationFrom.migratingFromAccord())
            return collection;

        // Barriers can be needed just because it's an Accord managed range, but it could also be a migration back to Paxos
        // in which case we do want to barrier the migrating/migrated ranges even though the target for the migration is not Accord
        // In either case Accord should be aware of those ranges and not generate a topology mismatch
        if (tm.params.transactionalMode != TransactionalMode.off || tm.params.transactionalMigrationFrom.migratingFromAccord())
        {
            TableMigrationState tms = cm.consensusMigrationState.tableStates.get(tm.id);
            // null is fine could be completely migrated or was always an Accord table on creation
            if (tms == null)
                return collection;
            // Use migratingAndMigratedRanges (not accordSafeToReadRanges) because barriers are allowed even if Accord can't perform
            // a read because they are only finishing/recovering existing Accord transactions
            Ranges migratingAndMigratedRanges = AccordTopology.toAccordRanges(tms.tableId, tms.migratingAndMigratedRanges);
            return slice.apply(collection, migratingAndMigratedRanges);
        }

        return slice.apply(collection, Ranges.EMPTY);
    }


    private static <S extends Seekable, C extends Seekables<S, ?>> TableId tableId(C collection, Function<S, TableId> getTableId)
    {
        TableId tableId = getTableId.apply(collection.get(0));
        for (int i = 1, maxi = collection.size() ; i < maxi ; ++i)
        {
            TableId check = getTableId.apply(collection.get(i));
            Invariants.require(tableId.equals(check), "Currently only one table is handled here.");
        }
        return tableId;
    }

    @Override
    public long currentEpoch()
    {
        return topology().epoch();
    }

    @Override
    public TopologyManager topology()
    {
        return node.topology();
    }

    /**
     * Consistency level is just echoed back in timeouts, in the future it may be used for interoperability
     * with non-Accord operations.
     */
    @Override
    public @Nonnull TxnResult coordinate(long minEpoch, @Nonnull Txn txn, @Nonnull ConsistencyLevel consistencyLevel, @Nonnull Dispatcher.RequestTime requestTime, long minHlc) throws RequestExecutionException
    {
        return coordinateAsync(minEpoch, minHlc, txn, consistencyLevel, requestTime).awaitAndGet();
    }

    @Override
    public List<AccordExecutor> executors()
    {
        return ((AccordCommandStores)node.commandStores()).executors();
    }

    @Override
    public boolean isEnabled()
    {
        return true;
    }

    @Override
    public @Nonnull IAccordResult<TxnResult> coordinateAsync(long minEpoch, long minHlc, @Nonnull Txn txn, @Nonnull ConsistencyLevel consistencyLevel, @Nonnull Dispatcher.RequestTime requestTime)
    {
        TxnId txnId = node.nextTxnId(minEpoch, minHlc, txn);
        long timeout = txnId.isWrite() ? DatabaseDescriptor.getWriteRpcTimeout(NANOSECONDS) : DatabaseDescriptor.getReadRpcTimeout(NANOSECONDS);
        ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(null);
        ClientRequestBookkeeping bookkeeping = txn.isWrite() ? metrics.accordWriteBookkeeping : metrics.accordReadBookkeeping;
        bookkeeping.metrics.keySize.update(txn.keys().size());
        long deadlineNanos = requestTime.computeDeadline(timeout);
        Tracing tracing = agent().tracing().trace(txnId, txn.keys(), Client);
        AccordResult<TxnResult> result = new AccordResult<>(txnId, txn.keys(), bookkeeping, requestTime.startedAtNanos(), deadlineNanos, true, tracing);
        coordinate(txnId, txn, minEpoch, minHlc, deadlineNanos, result, canRetryRejected() ? MAX_REJECTED_ATTEMPTS : 1);
        return result;
    }

    private void coordinate(TxnId txnId, Txn txn, long minEpoch, long minHlc, long deadlineNanos, AccordResult<TxnResult> result, int remainingAttempts)
    {
        node.coordinate(txnId, txn, minEpoch, deadlineNanos).begin((success, fail) -> {
            if (fail == null || remainingAttempts == 1 || result.isDone() || nanoTime() - deadlineNanos >= 0)
                result.accept((TxnResult) success, fail);
            else if (isOnlyTooOld(fail))
                coordinateAgain(txn, minEpoch, minHlc, deadlineNanos, result, remainingAttempts - 1, fail);
            else if (!canBeTooOld(fail) || txnId.is(EphemeralRead)) // replicas don't keep an ephemeral read
                result.accept(null, fail);
            else
                CheckInvalidated.checkInvalidated(node, txnId, AccordResult.findCoordinationFailed(fail).homeKey()).invoke((isInvalidated, checkFailure) -> {
                    if (checkFailure != null)
                        fail.addSuppressed(checkFailure);
                    if (checkFailure == null && isInvalidated)
                        coordinateAgain(txn, minEpoch, minHlc, deadlineNanos, result, remainingAttempts - 1, fail);
                    else
                        result.accept(null, fail);
                });
        });
    }

    private void coordinateAgain(Txn txn, long minEpoch, long minHlc, long deadlineNanos, AccordResult<TxnResult> result, int remainingAttempts, Throwable refused)
    {
        if (result.isDone() || nanoTime() - deadlineNanos >= 0)
        {
            result.accept(null, refused);
            return;
        }

        try
        {
            TxnId retryId = node.nextTxnId(minEpoch, minHlc, txn);
            result.retryAs(retryId);
            coordinate(retryId, txn, minEpoch, minHlc, deadlineNanos, result, remainingAttempts);
        }
        catch (Throwable t)
        {
            t.addSuppressed(refused);
            result.accept(null, t);
        }
    }

    /**
     * Replicas of an earlier release can agree to invalidate a transaction that has been applied
     */
    private static boolean canRetryRejected()
    {
        return ClusterMetadata.current().directory.clusterMinVersion.compareTo(NodeVersion.CURRENT) >= 0;
    }

    /**
     * A transaction that runs while a new epoch begins is rejected, as the first sync points of the epoch come after all
     * ids of earlier ones. Nothing in it depends on its id, as its times and the ids of list cells come from its execution or
     * have been set before.
     */
    private static boolean isOnlyTooOld(Throwable fail)
    {
        CoordinationFailed failed = AccordResult.findCoordinationFailed(fail);
        return failed instanceof Rejected && ((Rejected) failed).isInvalidated() && !((Rejected) failed).isOverloaded();
    }

    private static boolean canBeTooOld(Throwable fail)
    {
        CoordinationFailed failed = AccordResult.findCoordinationFailed(fail);
        return failed instanceof Preempted || (failed instanceof Rejected && !((Rejected) failed).isOverloaded());
    }

    @Override
    public void setCacheSize(long kb)
    {
        long bytes = kb << 10;
        AccordCommandStores commandStores = (AccordCommandStores) node.commandStores();
        commandStores.setCapacity(bytes);
    }

    @Override
    public void setWorkingSetSize(long kb)
    {
        long bytes = kb << 10;
        AccordCommandStores commandStores = (AccordCommandStores) node.commandStores();
        commandStores.setWorkingSetSize(bytes);
    }

    @Override
    public boolean isTerminated()
    {
        return scheduler.isTerminated();
    }

    static class FlushingCacheEntries extends AsyncResults.CountingResult implements BiConsumer<Void, Throwable>
    {
        public FlushingCacheEntries() { super(1); }
        @Override public void accept(Void success, Throwable failure)
        {
            if (failure == null) decrement();
            else tryFailure(failure);
        }
    }

    public synchronized Future<Void> flushCaches()
    {
        FlushingCacheEntries flushing = new FlushingCacheEntries();
        AccordCommandStores commandStores = (AccordCommandStores) node.commandStores();
        commandStores.forAllUnsafe(unsafeStore -> {
            AccordCommandStore commandStore = (AccordCommandStore)unsafeStore;
            try (AccordCommandStore.ExclusiveCaches caches = commandStore.lockCaches())
            {
                caches.commandsForKeys().forEach(entry -> {
                    if (entry.isModified())
                    {
                        flushing.increment();
                        caches.global().saveWhenReadyExclusive(entry, flushing);
                    }
                });
            }
        });
        flushing.decrement();
        return toFuture(flushing);
    }

    public synchronized void stop()
    {
        if (state == State.INIT)
            return;

        logger.info("Stopping Accord");
        hasReplayedJournal = false;
        requestInstance = replyInstance = null;
        node.durability().stop();
        // TODO (expected): stop TopologyManager from reporting new topologies
        topologyService.shutdown();
        AccordCommandStores commandStores = (AccordCommandStores)node.commandStores();
        Set<TableId> tableIds = commandStores.shutdownStores();
        commandStores.waitForQuiescence();
        try
        {
            // without the marker the next start knows that our journal is incomplete, which only a finished rebootstrap changes
            if (rebootstrapOnStart == null)
                journal.writeSafeStopMarker();
        }
        catch (Throwable t)
        {
            // the rest of the node still has to stop cleanly
            JVMStabilityInspector.inspectThrowable(t);
            logger.error("Can't write the stop marker of the Accord journal, as the journal may not be complete on disk. With accord.journal.stopMarkerFailurePolicy: EXIT, " +
                         "the default, this node will not start again. Once the cause is fixed, start it once with REBOOTSTRAP, so that it gets the state of its ranges from the other replicas", t);
        }
        scheduler.shutdownNow();
        toFuture(flushCaches()).map(ignore -> {
            return AccordColumnFamilyStores.commandsForKey.forceFlush(DRAIN);
        });
        for (TableId tableId : tableIds)
        {
            ColumnFamilyStore cfs = Schema.instance.getColumnFamilyStoreInstance(tableId);
            if (cfs != null)
                cfs.forceFlush(DRAIN);
        }

        state = State.STOPPED;
        logger.info("Stopped Accord");
    }

    @Override
    public synchronized void shutdown()
    {
        if (state.compareTo(State.SHUTTING_DOWN) >= 0)
            return;

        if (state.compareTo(State.STOPPED) < 0)
            stop();

        logger.info("Shutting down Accord");
        state = State.SHUTTING_DOWN;
        long deadlineNanos = nanoTime() + DatabaseDescriptor.getAccord().shutdown_grace_period.toDuration().toNanos();
        executorFactory().startThread("ShutdownAccord", () -> {
            AccordCommandStores commandStores = (AccordCommandStores)node.commandStores();
            Throwable failure = Throwables.perform((Throwable) null,
                                                   () -> stopJournalAndSaveState(commandStores, deadlineNanos),
                                                   commandStores::shutdownExecutors,
                                                   journal::close);
            if (failure == null)
                logger.info("Accord Shutdown");
            else
                logger.error("Accord Shutdown with an error", failure);

            state = State.SHUTDOWN;
            isShutdown.signalAll(); // also after a failure, as the drain of the node waits for it
            if (failure != null)
                JVMStabilityInspector.inspectThrowable(failure);
        }, DAEMON, JOB);
    }

    private void stopJournalAndSaveState(AccordCommandStores commandStores, long deadlineNanos)
    {
        boolean safeShutdown = commandStores.awaitStoreTermination(deadlineNanos);
        if (!safeShutdown)
            logger.warn("Cannot write safe replay marker as not all command stores terminated promptly");

        commandStores.waitForQuiescence();
        Descriptor lastSegment = journal.stop();
        if (lastSegment == null && safeShutdown)
            logger.warn("Cannot write safe replay marker as no segment descriptor reported by journal");

        if (safeShutdown && lastSegment != null)
        {
            // stores that were still to be rebootstrapped have not replayed the journal
            boolean canSave = rebootstrapOnStart == null && isFlushed(commandStores, deadlineNanos);
            Future<Boolean> save = toFuture(commandStores.saveState(lastSegment, canSave));
            if (!save.awaitUntilThrowUncheckedOnInterrupt(deadlineNanos))
                logger.error("Timeout waiting to write safe replay markers");
            else if (save.cause() != null)
                logger.error("Failed to write some safe replay markers", save.cause());
            else if (!save.getNow())
                logger.warn("Did not write all safe replay markers, the next start replays more of the journal");
            else
                logger.info("Written safe replay markers");
        }
    }

    /**
     * What is written after the last flush of the stores is neither in the commit log, nor replayed from the journal if we save our state
     */
    private static boolean isFlushed(AccordCommandStores commandStores, long deadlineNanos)
    {
        try
        {
            Set<ColumnFamilyStore> tables = new HashSet<>();
            tables.add(AccordColumnFamilyStores.commandsForKey);
            for (CommandStore commandStore : commandStores.all())
            {
                try (AccordCommandStore.ExclusiveCaches caches = ((AccordCommandStore) commandStore).lockCaches())
                {
                    for (AccordCacheEntry<RoutingKey, CommandsForKey, ?> entry : caches.commandsForKeys())
                    {
                        if (entry.isModified() || entry.isInconsistent())
                        {
                            logger.warn("Not writing safe replay markers as the commands for key {} were not saved, the next start replays more of the journal", entry.key());
                            return false;
                        }
                    }
                }
                ColumnFamilyStore cfs = Schema.instance.getColumnFamilyStoreInstance(((AccordCommandStore) commandStore).tableId());
                if (cfs != null)
                    Iterables.addAll(tables, cfs.concatWithIndexes());
            }

            // the stores have ended once their tables are flushed, but the tables of indexes are flushed after that
            if (!AccordColumnFamilyStores.commandsForKey.waitForPriorFlushes().awaitUntilThrowUncheckedOnInterrupt(deadlineNanos))
            {
                logger.warn("Not writing safe replay markers as not all tables were flushed promptly, the next start replays more of the journal");
                return false;
            }

            for (ColumnFamilyStore cfs : tables)
            {
                View view = cfs.getTracker().getView();
                if (!view.flushingMemtables.isEmpty())
                {
                    logger.warn("Not writing safe replay markers as {}.{} was not flushed, the next start replays more of the journal", cfs.getKeyspaceName(), cfs.getTableName());
                    return false;
                }
                if (!Iterables.all(view.liveMemtables, Memtable::isClean))
                {
                    logger.info("Not writing safe replay markers as {}.{} was written to after its last flush, the next start replays more of the journal", cfs.getKeyspaceName(), cfs.getTableName());
                    return false;
                }
            }
            return true;
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn("Not writing safe replay markers, the next start replays more of the journal", t);
            return false;
        }
    }

    @Override
    public Object shutdownNow()
    {
        shutdown();
        return null;
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit units) throws InterruptedException
    {
        long deadlineNanos = nanoTime() + units.toNanos(timeout);
        boolean success = true;
        if (!isShutdown.awaitUntil(deadlineNanos))
        {
            logger.error("Accord command stores did not terminate before timeout elapsed");
            success = false;
        }
        try { ExecutorUtils.awaitTerminationUntil(deadlineNanos, Arrays.asList(scheduler, node.commandStores())); }
        catch (InterruptedException | TimeoutException e)
        {
            logger.error("Accord executors did not terminate before timeout elapsed");
            success = false;
        }
        if (!journal.awaitTerminationUntil(deadlineNanos))
        {
            logger.error("Accord journal did not terminate before timeout elapsed");
            success = false;
        }
        return success;
    }

    @VisibleForTesting
    @Override
    public void shutdownAndWait(long timeout, TimeUnit unit) throws InterruptedException, TimeoutException
    {
        ExecutorUtils.shutdownAndWait(timeout, unit, this);
    }

    @Override
    public AccordScheduler scheduler()
    {
        return scheduler;
    }

    @Override
    public long minEpoch()
    {
        return node.topology().minEpoch();
    }

    public AsyncResult<Void> rebootstrap(BootstrapReason reason, boolean declareUnreadable)
    {
        return rebootstrap(reason, null, declareUnreadable);
    }

    public AsyncResult<Void> rebootstrap(BootstrapReason reason, @Nullable Ranges ranges, boolean declareUnreadable)
    {
        if (declareUnreadable)
            nodeStatusCoordinator.declareStarted(UNREADABLE);

        EpochReady ready = node.commandStores().rebootstrap(node, ranges, reason);
        // a reason that refuses requests is not finished until it stops refusing them, which is what
        // EpochReady.coordinate reports; CATCHUP refuses nothing, and its readyToCoordinate polls for durability
        // on a much longer schedule, so waiting for it here would hold up startup long after the catchup is done
        AsyncResult<Void> done = reason == CATCHUP || reason == GAIN_OWNERSHIP ? ready.reads() : ready.coordinateAndReads();
        if (declareUnreadable)
            done.invokeIfSuccess(() -> nodeStatusCoordinator.declareStarted(READY));
        return done;
    }

    public Node node()
    {
        return node;
    }

    @Override
    public void ensureMinHlc(long minHlc)
    {
        toFuture(node.updateMinHlc(minHlc >= 0 ? minHlc : 0)).syncUninterruptibly();
    }

    public AccordJournal journal()
    {
        return journal;
    }

    @Override
    public Future<Void> epochReady(Epoch epoch, Function<EpochReady, AsyncResult<Void>> get)
    {
        return toFuture(topology().epochReady(epoch.getEpoch(), get));
    }

    @Override
    public Future<Void> epochReadyFor(ClusterMetadata metadata, Function<EpochReady, AsyncResult<Void>> get)
    {
        if (!metadata.schema.hasAccordKeyspaces())
            return EPOCH_READY;

        return epochReady(metadata.epoch, get);
    }

    @Override
    public void receive(Message<Notification> message)
    {
        receive(MessagingService.instance(), node.topology(), message);
    }

    @VisibleForTesting
    public static void receive(MessageDelivery sink, TopologyManager topologyManager, Message<Notification> message)
    {
        AccordSyncPropagator.Notification notification = message.payload;
        notification.process(topologyManager);
        sink.respond(Ok, message);
    }

    @VisibleForTesting
    public AccordEndpointMap endpointMapper()
    {
        return endpointMapper;
    }

    @Override
    public AccordTopologyService topologyService()
    {
        return topologyService;
    }

    @Override
    public AccordCompactionInfos getCompactionInfo()
    {
        AccordCompactionInfos compactionInfos = new AccordCompactionInfos(node.durableBefore(), node.topology().minEpoch());
        node.commandStores().forAllUnsafe(commandStore -> {
            compactionInfos.put(commandStore.id(), ((AccordCommandStore)commandStore).getCompactionInfo());
        });
        return compactionInfos;
    }

    @Override
    public AccordAgent agent()
    {
        return (AccordAgent) node.agent();
    }

    @Override
    public void awaitDone(TableId id, long epoch)
    {
        // Need to make sure no existing txn are still being processed for this table... this is only used by DROP TABLE so NEW txn are expected to be blocked, so just need to "wait" for existing ones to complete
        Topology topology = node.topology().current();
        List<TokenRange> rangeList = new ArrayList<>();
        for (Shard shard : topology.shards())
        {
            TokenRange range = (TokenRange) shard.range;
            if (id.equals(range.table()))
                rangeList.add(range);
        }
        if (rangeList.isEmpty()) return; // nothing to see here

        Ranges ranges = Ranges.of(rangeList.toArray(accord.primitives.Range[]::new));
        long timeout = DatabaseDescriptor.getAccordRepairTimeoutNanos();
        long startedAt = nanoTime();
        long deadline = startedAt + timeout;
        // TODO (required): relax this requirement - too expensive
        getBlocking(node.durability().sync("Drop Keyspace/Table (Epoch " + epoch + ')', ExclusiveSyncPoint, TxnId.minForEpoch(epoch), ranges, NoLocal, All, UnknownReadable, DatabaseDescriptor.getAccordRangeSyncPointTimeoutNanos(), NANOSECONDS), ranges, new LatencyRequestBookkeeping(null), startedAt, deadline, false);
    }

    public Params journalConfiguration()
    {
        return journal.configuration();
    }

    private static UniqueTimeService uniqueTimeService(TimeService time)
    {
        AccordConfig config = getAccord();
        UniqueTimestampReservations reservations = Invariants.nonNull(config.unique_timestamp_reservations);

        switch (reservations)
        {
            default: throw UnhandledEnum.unknown(reservations);
            case NONE: return new AtomicUniqueTime(time);
            case SMALL_SHARED: return new AtomicUniqueTimeWithStaleReservation(time);
            case HISTOGRAM:
                long millis = Invariants.nonNull(config.unique_timestamp_reservation_range).toMilliseconds();
                return new UniqueTimeService.AtomicUniqueAutoStaleTimes(time, millis, MILLISECONDS);
        }
    }

    static
    {
        class DebugDeletion
        {
            final String stack;
            final List<AccordJournal.DebugEntry> debug;

            DebugDeletion(String stack, List<AccordJournal.DebugEntry> debug)
            {
                this.stack = stack;
                this.debug = debug;
            }
        }
        if (DefaultProgressLog.DEBUG_LEVEL > 1)
        {
            DefaultProgressLog.setDebugDeletion(txnId -> {
                String stack = Threads.prettyPrintStackTrace(Thread.currentThread(), true, ";").intern();
                SafeTask<?> task = (SafeTask<?>) TaskRunner.get().accordActiveSelfTask();
                List<AccordJournal.DebugEntry> debug = null;
                if (task != null)
                {
                    AccordCommandStore commandStore = ((SafeTask<?>) TaskRunner.get().accordActiveSelfTask()).commandStore();
                    debug = ((AccordJournal)commandStore.journal).debugCommand(commandStore.id(), txnId);
                }
                return new DebugDeletion(stack, debug);
            });
        }
    }
}
