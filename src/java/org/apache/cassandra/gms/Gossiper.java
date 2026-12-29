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
package org.apache.cassandra.gms;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Uninterruptibles;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.FutureTask;
import org.apache.cassandra.concurrent.ScheduledExecutorPlus;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseDialectVersions;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.nodes.LocalInfo;
import org.apache.cassandra.nodes.NodeInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.migration.GossipSchemaCoordinator;
import org.apache.cassandra.tcm.transformations.Assassinate;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.ExecutorUtils;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.MBeanWrapper;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.concurrent.NotScheduledFuture;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.config.CassandraRelevantProperties.DISABLE_GOSSIP_ENDPOINT_REMOVAL;
import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIPER_QUARANTINE_DELAY;
import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIPER_SKIP_WAITING_TO_SETTLE;
import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIP_DISABLE_THREAD_VALIDATION;
import static org.apache.cassandra.config.CassandraRelevantProperties.SHUTDOWN_ANNOUNCE_DELAY_IN_MS;
import static org.apache.cassandra.config.CassandraRelevantProperties.VERY_LONG_TIME_MS;
import static org.apache.cassandra.config.DatabaseDescriptor.getClusterName;
import static org.apache.cassandra.config.DatabaseDescriptor.getPartitionerName;
import static org.apache.cassandra.gms.Gossiper.GossipedWith.CMS;
import static org.apache.cassandra.gms.Gossiper.GossipedWith.SEED;
import static org.apache.cassandra.gms.VersionedValue.BOOTSTRAPPING_STATUS;
import static org.apache.cassandra.gms.VersionedValue.HIBERNATE;
import static org.apache.cassandra.gms.VersionedValue.REMOVED_TOKEN;
import static org.apache.cassandra.gms.VersionedValue.REMOVING_TOKEN;
import static org.apache.cassandra.gms.VersionedValue.SHUTDOWN;
import static org.apache.cassandra.gms.VersionedValue.STATUS_LEFT;
import static org.apache.cassandra.gms.VersionedValue.unsafeMakeVersionedValue;
import static org.apache.cassandra.net.NoPayload.noPayload;
import static org.apache.cassandra.net.Verb.ECHO_REQ;
import static org.apache.cassandra.net.Verb.GOSSIP_DIGEST_SYN;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.FBUtilities.getBroadcastAddressAndPort;
import static org.apache.cassandra.utils.LocalizeString.toLowerCaseLocalized;

/**
 * This module is responsible for Gossiping information for the local endpoint. This abstraction
 * maintains the list of live and dead endpoints. Periodically i.e. every 1 second this module
 * chooses a random node and initiates a round of Gossip with it. A round of Gossip involves 3
 * rounds of messaging. For instance if node A wants to initiate a round of Gossip with node B
 * it starts off by sending node B a GossipDigestSynMessage. Node B on receipt of this message
 * sends node A a GossipDigestAckMessage. On receipt of this message node A sends node B a
 * GossipDigestAck2Message which completes a round of Gossip. This module as and when it hears one
 * of the three above mentioned messages updates the Failure Detector with the liveness information.
 * Upon hearing a GossipShutdownMessage, this module will instantly mark the remote node as down in
 * the Failure Detector.
 *
 * This class is not threadsafe and any state changes should happen in the gossip stage.
 */

public class Gossiper implements IFailureDetectionEventListener, GossiperMBean, IGossiper
{
    public static final String MBEAN_NAME = "org.apache.cassandra.net:type=Gossiper";

    private static final ScheduledExecutorPlus executor = executorFactory().scheduled("GossipTasks");

    static final ApplicationState[] STATES = ApplicationState.values();
    static final List<String> DEAD_STATES = Arrays.asList(REMOVING_TOKEN, REMOVED_TOKEN, STATUS_LEFT, HIBERNATE);
    static ArrayList<String> SILENT_SHUTDOWN_STATES = new ArrayList<>();
    static
    {
        SILENT_SHUTDOWN_STATES.addAll(DEAD_STATES);
    }

    private volatile ScheduledFuture<?> scheduledGossipTask;
    private static final ReentrantLock taskLock = new ReentrantLock();
    public final static int intervalInMillis = 1000;
    public final static int QUARANTINE_DELAY = GOSSIPER_QUARANTINE_DELAY.getInt(StorageService.RING_DELAY_MILLIS * 2);
    private static final Logger logger = LoggerFactory.getLogger(Gossiper.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 15L, TimeUnit.MINUTES);

    public static final Gossiper instance = new Gossiper(true);

    // Timestamp to prevent processing any in-flight messages for we've not send any SYN yet, see CASSANDRA-12653.
    volatile long firstSynSendAt = 0L;

    public static final long aVeryLongTime = getVeryLongTime();

    // Maximimum difference between generation value and local time we are willing to accept about a peer
    static final int MAX_GENERATION_DIFFERENCE = 86400 * 365;
    private final long fatClientTimeout;
    private final long failedBootstrapTimeout;
    private final Random random = new Random();

    /* subscribers for interest in EndpointState change */
    private final List<IEndpointStateChangeSubscriber> subscribers = new CopyOnWriteArrayList<>();

    /* live member set */
    @VisibleForTesting
    final Set<InetAddressAndPort> liveEndpoints = new ConcurrentSkipListSet<>();

    /* Inflight echo requests. */
    private final Map<InetAddressAndPort, InflightEcho> inflightEcho = new ConcurrentHashMap<>();

    /* unreachable member set */
    private final Map<InetAddressAndPort, Long> unreachableEndpoints = new ConcurrentHashMap<>();

    /* initial seeds for joining the cluster */
    @VisibleForTesting
    final Set<InetAddressAndPort> seeds = new ConcurrentSkipListSet<>();

    /* map where key is the endpoint and value is the state associated with the endpoint.
     * This is made public to be consumed by the GossipInfoTable virtual table */
    public final ConcurrentMap<InetAddressAndPort, EndpointState> endpointStateMap = new ConcurrentHashMap<>();

    /* map where key is endpoint and value is timestamp when this endpoint was removed from
     * gossip. We will ignore any gossip regarding these endpoints for QUARANTINE_DELAY time
     * after removal to prevent nodes from falsely reincarnating during the time when removal
     * gossip gets propagated to all nodes.
     * Note: in future, this need only be used when ClusterMetadataService is in the GOSSIP state,
     * i.e. during the major upgrade to the version with CEP-21, but before the CMS is initialized.
     * In this state, gossip is still used to propagate changes to broadcast address and release
     * version. Once the CMS initialization is complete, this is no longer necessary.
     * Currently in order to support a controlled rollout of that change to behaviour, quarantine
     * is still used by default, but can be disabled via config (gossip_quarantine_disabled) or
     * JMX (GossiperMBean::setQuarantineDisabled)
     */
    private final Map<InetAddressAndPort, Long> justRemovedEndpoints = new ConcurrentHashMap<>();

    private final Map<InetAddressAndPort, Long> expireTimeEndpointMap = new ConcurrentHashMap<>();

    private volatile long lastProcessedMessageAt = currentTimeMillis();

    public void clearUnsafe()
    {
        clearStatesUnsafe();
        Nodes.peers().get().forEach(peer -> Nodes.peers().remove(peer.getPeerAddressAndPort(), true, true));
    }

    /** Clears gossip without deleting the stored peers. */
    public void clearStatesUnsafe()
    {
        unreachableEndpoints.clear();
        liveEndpoints.clear();
        inflightEcho.clear();
        justRemovedEndpoints.clear();
        expireTimeEndpointMap.clear();
        endpointStateMap.values().forEach(EndpointState::maybeRemoveUpdater);
        endpointStateMap.clear();
    }

    private static final boolean disableThreadValidation = GOSSIP_DISABLE_THREAD_VALIDATION.getBoolean();

    /** Why gossip doesn't change the state of a node that the cluster metadata has as left. */
    private static final String LEFT_IN_CLUSTER_METADATA = "it left the cluster metadata, as after an assassination, " +
                                                           "and has to join the cluster again";

    private static volatile boolean disableEndpointRemoval = DISABLE_GOSSIP_ENDPOINT_REMOVAL.getBoolean();

    private static long getVeryLongTime()
    {
        long time = VERY_LONG_TIME_MS.getLong();
        String defaultValue = VERY_LONG_TIME_MS.getDefaultValue();

        if (!String.valueOf(time).equals(defaultValue))
            logger.info("Overriding {} from {} to {}ms", VERY_LONG_TIME_MS.getKey(), defaultValue, time);

        return time;
    }

    private static boolean isInGossipStage()
    {
        return Stage.GOSSIP.executor().inExecutor();
    }

    private static void checkProperThreadForStateMutation()
    {
        if (disableThreadValidation || isInGossipStage())
            return;

        IllegalStateException e = new IllegalStateException("Attempting gossip state mutation from illegal thread: " + Thread.currentThread().getName());
        if (DatabaseDescriptor.strictRuntimeChecks())
        {
            throw e;
        }
        else
        {
            noSpamLogger.getStatement(Throwables.getStackTraceAsString(e)).error(e.getMessage(), e);
        }
    }

    public Map<InetAddressAndPort, EndpointState> getEndpointStates()
    {
        return endpointStateMap;
    }

    private class GossipTask implements Runnable
    {
        public void run()
        {
            try
            {
                taskLock.lock();

                /* Update the local heartbeat counter. */
                EndpointState epstate = endpointStateMap.get(getBroadcastAddressAndPort());
                if (epstate == null)
                {
                    logger.warn("Node {} is not in gossip, not running GossipTask", getBroadcastAddressAndPort());
                    return;
                }
                epstate.updateHeartBeat();
                if (logger.isTraceEnabled())
                    logger.trace("My heartbeat is now {}", endpointStateMap.get(FBUtilities.getBroadcastAddressAndPort()).getHeartBeatState().getHeartBeatVersion());
                final List<GossipDigest> gDigests = new ArrayList<>();

                Gossiper.instance.makeGossipDigest(gDigests);

                if (gDigests.size() > 0)
                {
                    GossipDigestSyn digestSynMessage = new GossipDigestSyn(getClusterName(),
                                                                           getPartitionerName(),
                                                                           ClusterMetadata.current().metadataIdentifier,
                                                                           gDigests);
                    Message<GossipDigestSyn> message = Message.out(GOSSIP_DIGEST_SYN, digestSynMessage);
                    /* Gossip to some random live member */
                    EnumSet<GossipedWith> gossipedWith = doGossipToLiveMember(message);

                    /* Gossip to some unreachable member with some probability to check if he is back up */
                    maybeGossipToUnreachableMember(message);

                    /* Gossip to a seed if we did not do so above, or we have seen less nodes
                       than there are seeds.  This prevents partitions where each group of nodes
                       is only gossiping to a subset of the seeds.

                       The most straightforward check would be to check that all the seeds have been
                       verified either as live or unreachable.  To avoid that computation each round,
                       we reason that:

                       either all the live nodes are seeds, in which case non-seeds that come online
                       will introduce themselves to a member of the ring by definition,

                       or there is at least one non-seed node in the list, in which case eventually
                       someone will gossip to it, and then do a gossip to a random seed from the
                       gossipedToSeed check.

                       See CASSANDRA-150 for more exposition. */
                    if (!gossipedWith.contains(SEED) || liveEndpoints.size() < seeds.size())
                        gossipedWith.addAll(maybeGossipToSeed(message));

                    if (!gossipedWith.contains(CMS))
                        maybeGossipToCMS(message);

                    doStatusCheck();
                }
            }
            catch (Exception e)
            {
                JVMStabilityInspector.inspectThrowable(e);
                logger.error("Gossip error", e);
            }
            finally
            {
                taskLock.unlock();
            }
        }
    }

    @VisibleForTesting
    public Gossiper(boolean registerJmx)
    {
        // half of QUARATINE_DELAY, to ensure justRemovedEndpoints has enough leeway to prevent re-gossip
        fatClientTimeout = (QUARANTINE_DELAY / 2);
        long failedBootstrap = CassandraRelevantProperties.FAILED_BOOTSTRAP_TIMEOUT.getLong(fatClientTimeout * 10);
        failedBootstrapTimeout = failedBootstrap == -1 ? Long.MAX_VALUE : failedBootstrap;
        /* register with the Failure Detector for receiving Failure detector events */
        IFailureDetector.instance.registerFailureDetectionEventListener(this);

        // Register this instance with JMX
        if (registerJmx)
        {
            MBeanWrapper.instance.registerMBean(this, MBEAN_NAME);
        }

        subscribers.add(new IEndpointStateChangeSubscriber()
        {
            @Override
            public void onJoin(InetAddressAndPort endpoint, EndpointState state)
            {
                maybeRecompute(state);
            }

            @Override
            public void onAlive(InetAddressAndPort endpoint, EndpointState state)
            {
                maybeRecompute(state);
            }

            private void maybeRecompute(EndpointState state) {}

            public void onChange(InetAddressAndPort endpoint, ApplicationState state, VersionedValue value) {}
        });
    }

    public void setLastProcessedMessageAt(long timeInMillis)
    {
        this.lastProcessedMessageAt = timeInMillis;
    }

    /**
     * Register for interesting state changes.
     *
     * @param subscriber module which implements the IEndpointStateChangeSubscriber
     */
    @Override
    public void register(IEndpointStateChangeSubscriber subscriber)
    {
        subscribers.add(subscriber);
    }

    /**
     * Unregister interest for state changes.
     *
     * @param subscriber module which implements the IEndpointStateChangeSubscriber
     */
    @Override
    public void unregister(IEndpointStateChangeSubscriber subscriber)
    {
        subscribers.remove(subscriber);
    }

    /**
     * @return a list of live gossip participants, including fat clients
     */
    public Set<InetAddressAndPort> getLiveMembers()
    {
        Set<InetAddressAndPort> liveMembers = new HashSet<>(liveEndpoints);
        if (!liveMembers.contains(getBroadcastAddressAndPort()))
            liveMembers.add(getBroadcastAddressAndPort());
        return liveMembers;
    }

    /**
     * @return a list of live ring members.
     */
    public Set<InetAddressAndPort> getLiveTokenOwners()
    {
        return StorageService.instance.getLiveRingMembers(true);
    }

    /**
     * @return a list of unreachable gossip participants, including fat clients
     */
    public Set<InetAddressAndPort> getUnreachableMembers()
    {
        return unreachableEndpoints.keySet();
    }

    /**
     * @return a list of unreachable token owners
     */
    public Set<InetAddressAndPort> getUnreachableTokenOwners()
    {
        Set<InetAddressAndPort> tokenOwners = new HashSet<>();
        ClusterMetadata metadata = ClusterMetadata.current();
        for (InetAddressAndPort endpoint : unreachableEndpoints.keySet())
        {
            NodeId nodeId = metadata.directory.peerId(endpoint);
            // If the endpoint is not known to cluster metadata, the peer is probably a leftover of upgrading as
            // long-gone hibernating peers may persist indefinitely. By definition though, such a peer cannot be
            // a token owner, so it is safe to exclude it.
            if (nodeId == null)
                continue;
            NodeState state = metadata.directory.peerState(nodeId);
            switch (state)
            {
                case JOINED:
                case MOVING:
                case LEAVING:
                    tokenOwners.add(endpoint);
            }
        }
        return tokenOwners;
    }

    public long getEndpointDowntime(InetAddressAndPort ep)
    {
        Long downtime = unreachableEndpoints.get(ep);
        if (downtime != null)
            return TimeUnit.NANOSECONDS.toMillis(nanoTime() - downtime);
        else
            return 0L;
    }

    private boolean isShutdown(InetAddressAndPort endpoint)
    {
        EndpointState epState = endpointStateMap.get(endpoint);
        if (epState == null)
        {
            return false;
        }

        return isShutdown(epState);
    }

    public static boolean isShutdown(EndpointState epState)
    {
        VersionedValue versionedValue = epState.getApplicationState(ApplicationState.STATUS_WITH_PORT);
        if (versionedValue == null)
            versionedValue = epState.getApplicationState(ApplicationState.STATUS);
        return isShutdown(versionedValue);
    }

    public static boolean isShutdown(VersionedValue vv)
    {
        return matchesStatusString(vv, SHUTDOWN);
    }

    public static boolean isHibernate(EndpointState epState)
    {
        VersionedValue versionedValue = epState.getApplicationState(ApplicationState.STATUS_WITH_PORT);
        if (versionedValue == null)
            versionedValue = epState.getApplicationState(ApplicationState.STATUS);
        return isHibernate(versionedValue);
    }

    public static boolean isHibernate(VersionedValue vv)
    {
        return matchesStatusString(vv, HIBERNATE);
    }

    public static boolean isLeft(VersionedValue vv)
    {
        return matchesStatusString(vv, STATUS_LEFT);
    }

    private static boolean matchesStatusString(VersionedValue vv, String toMatch)
    {
        if (vv == null)
            return false;

        String[] pieces = vv.splitValue();
        assert (pieces.length > 0);
        String state = pieces[0];
        return state.equals(toMatch);
    }

    public static long extractExpireTime(String[] pieces)
    {
        if (pieces.length < 3)
            return 0L;
        try
        {
            return Long.parseLong(pieces[2]);
        }
        catch (NumberFormatException e)
        {
            logger.debug("Invalid value found for expire time ({}), ignoring", pieces[2]);
            return 0L;
        }
    }

    public static void runInGossipStageBlocking(Runnable runnable)
    {
        // run immediately if we're already in the gossip stage
        if (isInGossipStage())
        {
            runnable.run();
            return;
        }
        FutureTask<?> task = new FutureTask<>(runnable);
        try
        {
            Stage.GOSSIP.execute(task);

        }
        catch (RejectedExecutionException e)
        {
            if (e.getMessage() != null && e.getMessage().contains("GossipStage has shut down"))
            {
                logger.warn("Not executing task on GossipStage - it has shut down", e);
                return;
            }
            else
                throw e;
        }
        try
        {
            task.get();
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
        catch (ExecutionException e)
        {
            throw new AssertionError(e);
        }
    }

    /**
     * This method is part of IFailureDetectionEventListener interface. This is invoked
     * by the Failure Detector when it convicts an end point.
     *
     * @param endpoint end point that is convicted.
     */
    public void convict(InetAddressAndPort endpoint, double phi)
    {
        runInGossipStageBlocking(() -> {
            EndpointState epState = endpointStateMap.get(endpoint);
            if (epState == null)
                return;

            if (!epState.isAlive())
                return;

            logger.debug("Convicting {} with status {} - alive {}", endpoint, getGossipStatus(epState), epState.isAlive());

            if (isShutdown(endpoint))
            {
                markAsShutdown(endpoint);
            }
            else
            {
                markDead(endpoint, epState);
            }
            GossiperDiagnostics.convicted(this, endpoint, phi);
        });
    }

    /**
     * This method is used to mark a node as shutdown; that is it gracefully exited on its own and told us about it
     * @param endpoint endpoint that has shut itself down
     * @deprecated see CASSANDRA-18913
     */
    @Deprecated(since = "5.0") // can remove once 4.x is not supported
    protected void markAsShutdown(InetAddressAndPort endpoint)
    {
        checkProperThreadForStateMutation();
        EndpointState epState = endpointStateMap.get(endpoint);
        if (epState == null || epState.isStateEmpty())
            return;
        if (isShutdown(epState))
            return;
        VersionedValue shutdown = StorageService.instance.valueFactory.shutdown(true);
        epState.addApplicationState(ApplicationState.STATUS_WITH_PORT, shutdown);
        epState.addApplicationState(ApplicationState.STATUS, StorageService.instance.valueFactory.shutdown(true));
        epState.addApplicationState(ApplicationState.RPC_READY, StorageService.instance.valueFactory.rpcReady(false));
        epState.forceHighestPossibleVersionUnsafe();
        markDead(endpoint, epState);
        IFailureDetector.instance.forceConviction(endpoint);
        GossiperDiagnostics.markedAsShutdown(this, endpoint);
        for (IEndpointStateChangeSubscriber subscriber : subscribers)
            subscriber.onChange(endpoint, ApplicationState.STATUS_WITH_PORT, shutdown);
        logger.debug("Marked {} as shutdown", endpoint);
    }

    /**
     * This method is used to mark a node as shutdown; that is it gracefully exited on its own and told us about it
     * @param endpoint endpoint that has shut itself down
     * @param remoteState from the endpoint shutting down
     */
    protected void markAsShutdown(InetAddressAndPort endpoint, EndpointState remoteState)
    {
        checkProperThreadForStateMutation();
        EndpointState epState = endpointStateMap.get(endpoint);
        if (epState == null || epState.isStateEmpty() || DsePeers.ignoresGossipState(endpoint, null, remoteState))
            return;
        if (!VersionedValue.SHUTDOWN.equals(remoteState.getStatus()))
            throw new AssertionError("Remote shutdown sent but was not with a shutdown status?  " + remoteState);
        // added in 5.0 so we know STATUS_WITH_PORT is set
        VersionedValue shutdown = remoteState.getApplicationState(ApplicationState.STATUS_WITH_PORT);
        if (shutdown == null)
            throw new AssertionError("Remote shutdown sent but missing STATUS_WITH_PORT; " + remoteState);
        remoteState.forceHighestPossibleVersionUnsafe();
        // removeEndpoint() keeps the state of an endpoint that left the ring, but unwires it from Nodes. The shutdown
        // state of such an endpoint stays unwired, so that it doesn't bring the removed peer back into Nodes.
        if (epState.hasUpdater())
            putEndpointState(endpoint, remoteState);
        else
            endpointStateMap.put(endpoint, remoteState);
        markDead(endpoint, remoteState);
        FailureDetector.instance.forceConviction(endpoint);
        GossiperDiagnostics.markedAsShutdown(this, endpoint);
        for (IEndpointStateChangeSubscriber subscriber : subscribers)
            subscriber.onChange(endpoint, ApplicationState.STATUS_WITH_PORT, shutdown);
        logger.debug("Marked {} as shutdown", endpoint);
    }

    /**
     * Return either: the greatest heartbeat or application state
     *
     * @param epState
     * @return
     */
    static int getMaxEndpointStateVersion(EndpointState epState)
    {
        int maxVersion = epState.getHeartBeatState().getHeartBeatVersion();
        for (Map.Entry<ApplicationState, VersionedValue> state : epState.states())
            maxVersion = Math.max(maxVersion, state.getValue().version);
        return maxVersion;
    }

    /**
     * Removes the endpoint from gossip completely
     *
     * @param endpoint endpoint to be removed from the current membership.
     */
    public void evictFromMembership(InetAddressAndPort endpoint)
    {
        checkProperThreadForStateMutation();
        inflightEcho.remove(endpoint);
        unreachableEndpoints.remove(endpoint);
        removeEndpointState(endpoint);
        Nodes.peers().remove(endpoint, true, true);
        expireTimeEndpointMap.remove(endpoint);
        IFailureDetector.instance.remove(endpoint);
        quarantineEndpoint(endpoint);
        if (logger.isDebugEnabled())
            logger.debug("evicting {} from gossip", endpoint);
        GossiperDiagnostics.evictedFromMembership(this, endpoint);
    }

    /**
     * Removes the endpoint from Gossip but retains endpoint state
     */
    public void removeEndpoint(InetAddressAndPort endpoint)
    {
        checkProperThreadForStateMutation();
        // do subscribers first so anything in the subscriber that depends on gossiper state won't get confused
        for (IEndpointStateChangeSubscriber subscriber : subscribers)
            subscriber.onRemove(endpoint);

        if(seeds.contains(endpoint))
        {
            buildSeedsList();
            seeds.remove(endpoint);
            logger.info("removed {} from seeds, updated seeds list = {}", endpoint, seeds);
            if (seeds.isEmpty())
                logger.warn("Seeds list is now empty!");
        }

        inflightEcho.remove(endpoint);
        if (disableEndpointRemoval)
            return;

        endpointStateMap.computeIfPresent(endpoint, (key, value) -> {
            value.maybeRemoveUpdater();
            return value;
        });
        liveEndpoints.remove(endpoint);
        unreachableEndpoints.remove(endpoint);
        MessagingService.instance().versions.reset(endpoint);
        quarantineEndpoint(endpoint);
        // after the quarantine: AnnouncedDsePeers records no announcement of a quarantined peer
        if (DseCompat.enabled())
            DseDialectVersions.forgetRemovedEndpoint(endpoint);
        MessagingService.instance().closeOutbound(endpoint);
        MessagingService.instance().removeInbound(endpoint);
        logger.debug("removing endpoint {}", endpoint);
        GossiperDiagnostics.removedEndpoint(this, endpoint);
    }

    @VisibleForTesting
    public void unsafeAnnulEndpoint(InetAddressAndPort endpoint)
    {
        removeEndpoint(endpoint);
        justRemovedEndpoints.remove(endpoint);
        endpointStateMap.remove(endpoint);
        expireTimeEndpointMap.remove(endpoint);
        unreachableEndpoints.remove(endpoint);
    }

    /**
     * determine which endpoint started up earlier
     */
    public int compareEndpointStartup(InetAddressAndPort addr1, InetAddressAndPort addr2)
    {
        EndpointState ep1 = getEndpointStateForEndpoint(addr1);
        EndpointState ep2 = getEndpointStateForEndpoint(addr2);
        assert ep1 != null && ep2 != null;
        return ep1.getHeartBeatState().getGeneration() - ep2.getHeartBeatState().getGeneration();
    }

    /**
     * Quarantines the endpoint for QUARANTINE_DELAY
     *
     * @param endpoint
     */
    private void quarantineEndpoint(InetAddressAndPort endpoint)
    {
        quarantineEndpoint(endpoint, currentTimeMillis());
    }

    /**
     * Quarantines the endpoint until quarantineExpiration + QUARANTINE_DELAY
     *
     * @param endpoint
     * @param quarantineExpiration
     */
    private void quarantineEndpoint(InetAddressAndPort endpoint, long quarantineExpiration)
    {
        if (disableEndpointRemoval)
            return;

        // Quarantine is only necessary while upgrading from gossip-driven management of cluster metadata
        if (getQuarantineDisabled() && ClusterMetadata.current().epoch.isAfter(Epoch.UPGRADE_GOSSIP))
            return;

        justRemovedEndpoints.put(endpoint, quarantineExpiration);
        GossiperDiagnostics.quarantinedEndpoint(this, endpoint, quarantineExpiration);
    }

    public boolean isQuarantined(InetAddressAndPort endpoint)
    {
        return justRemovedEndpoints.containsKey(endpoint);
    }

    public void clearQuarantinedEndpoints()
    {
        logger.info("Clearing quarantined endpoints");
        justRemovedEndpoints.clear();
    }

    /**
     * The gossip digest is built based on randomization
     * rather than just looping through the collection of live endpoints.
     *
     * @param gDigests list of Gossip Digests.
     */
    @VisibleForTesting
    void makeGossipDigest(List<GossipDigest> gDigests)
    {
        EndpointState epState;
        int generation;
        int maxVersion;

        // local epstate will be part of endpointStateMap
        for (Entry<InetAddressAndPort, EndpointState> entry : endpointStateMap.entrySet())
        {
            epState = entry.getValue();
            if (epState != null)
            {
                generation = epState.getHeartBeatState().getGeneration();
                maxVersion = getMaxEndpointStateVersion(epState);
            }
            else
            {
                generation = 0;
                maxVersion = 0;
            }
            gDigests.add(new GossipDigest(entry.getKey(), generation, maxVersion));
        }

        if (logger.isTraceEnabled())
        {
            StringBuilder sb = new StringBuilder();
            for (GossipDigest gDigest : gDigests)
            {
                sb.append(gDigest);
                sb.append(' ');
            }
            logger.trace("Gossip Digests are : {}", sb);
        }
    }

    public void unsafeAssassinateEndpoint(String address) throws UnknownHostException
    {
        logger.warn("Gossiper.unsafeAssassinateEndpoint is deprecated and will be removed in the next release; use assassinateEndpoint instead");
        assassinateEndpoint(address);
    }

    /**
     * Do not call this method unless you know what you are doing.
     * It will try extremely hard to obliterate any endpoint from the ring,
     * even if it does not know about it.
     *
     * @param address
     * @throws UnknownHostException
     */
    public void assassinateEndpoint(String address) throws UnknownHostException
    {
        InetAddressAndPort endpoint = InetAddressAndPort.getByName(address);
        Assassinate.assassinateEndpoint(endpoint);
    }

    /**
     * Gossips the endpoint, which this node removes, as removing with this node as the removal coordinator, as if the
     * endpoint had changed its own state; before the cluster metadata service is initialized, as DataStax 5.0 does.
     */
    public void advertiseRemoving(InetAddressAndPort endpoint, UUID hostId, UUID localHostId)
    {
        checkProperThreadForStateMutation();
        EndpointState epState = endpointStateMap.get(endpoint);
        logger.info("Advertising removal for {}", endpoint);
        epState.updateTimestamp(); // make sure we don't evict it too soon
        epState.forceNewerGenerationUnsafe();
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.STATUS_WITH_PORT, StorageService.instance.valueFactory.removingNonlocal(hostId));
        states.put(ApplicationState.STATUS, StorageService.instance.valueFactory.removingNonlocal(hostId));
        states.put(ApplicationState.REMOVAL_COORDINATOR, StorageService.instance.valueFactory.removalCoordinator(localHostId));
        epState.addApplicationStates(states);
    }

    /**
     * Gossips the endpoint {@link #advertiseRemoving} removes as removed, and waits for a gossip round; before the
     * cluster metadata service is initialized, as DataStax 5.0 does.
     */
    public void advertiseTokenRemoved(InetAddressAndPort endpoint, UUID hostId)
    {
        runInGossipStageBlocking(() -> {
            EndpointState epState = endpointStateMap.get(endpoint);
            epState.updateTimestamp(); // make sure we don't evict it too soon
            epState.forceNewerGenerationUnsafe();
            long expireTime = computeExpireTime();
            epState.addApplicationState(ApplicationState.STATUS_WITH_PORT, StorageService.instance.valueFactory.removedNonlocal(hostId, expireTime));
            epState.addApplicationState(ApplicationState.STATUS, StorageService.instance.valueFactory.removedNonlocal(hostId, expireTime));
            logger.info("Completing removal of {}", endpoint);
            addExpireTimeForEndpoint(endpoint, expireTime);
        });
        // ensure at least one gossip round occurs before returning
        Uninterruptibles.sleepUninterruptibly(intervalInMillis * 2, TimeUnit.MILLISECONDS);
    }

    /**
     * Gossips the endpoint as left, unless it started again or gossiped since the given generation and heartbeat;
     * before the cluster metadata service is initialized, as DataStax 5.0's assassinate does. The caller waits for
     * the gossip rounds that spread it.
     */
    public void assassinateInGossipMode(InetAddressAndPort endpoint, int generation, int heartbeat, Collection<Token> tokens)
    {
        runInGossipStageBlocking(() -> {
            EndpointState epState = endpointStateMap.get(endpoint);
            if (epState == null)
            {
                logger.warn("Endpoint {} disappeared while trying to assassinate, continuing anyway", endpoint);
                epState = new EndpointState(new HeartBeatState((int) ((currentTimeMillis() + 60000) / 1000), 9999));
            }
            else if (epState.getHeartBeatState().getGeneration() != generation)
            {
                throw new RuntimeException("Endpoint still alive: " + endpoint + " generation changed while trying to assassinate it");
            }
            else if (epState.getHeartBeatState().getHeartBeatVersion() != heartbeat)
            {
                throw new RuntimeException("Endpoint still alive: " + endpoint + " heartbeat changed while trying to assassinate it");
            }
            else
            {
                epState.updateTimestamp(); // make sure we don't evict it too soon
                epState.forceNewerGenerationUnsafe();
            }
            long expireTime = computeExpireTime();
            epState.addApplicationState(ApplicationState.STATUS_WITH_PORT, StorageService.instance.valueFactory.left(tokens, expireTime));
            epState.addApplicationState(ApplicationState.STATUS, StorageService.instance.valueFactory.left(tokens, expireTime));
            handleMajorStateChange(endpoint, epState);
        });
    }

    public void reviveEndpoint(String address) throws UnknownHostException
    {
        InetAddressAndPort endpoint = InetAddressAndPort.getByName(address);
        EndpointState epState = endpointStateMap.get(endpoint);
        logger.warn("Reviving {} via gossip", endpoint);

        if (epState == null)
            throw new RuntimeException("Cannot revive endpoint " + endpoint + ": no endpoint-state");
        if (hasLeft(endpoint))
            throw new RuntimeException("Cannot revive endpoint " + endpoint + ": " + LEFT_IN_CLUSTER_METADATA);

        int generation = epState.getHeartBeatState().getGeneration();
        int heartbeat = epState.getHeartBeatState().getHeartBeatVersion();

        logger.info("Have endpoint-state for {}: status={}, generation={}, heartbeat={}",
                endpoint, epState.getStatus(), generation, heartbeat);

        if (!isSilentShutdownState(epState))
            throw new RuntimeException("Cannot revive endpoint " + endpoint + ": not in a (silent) shutdown state: " + epState.getStatus());

        if (FailureDetector.instance.isAlive(endpoint))
            throw new RuntimeException("Cannot revive endpoint " + endpoint + ": still alive (failure-detector)");

        logger.info("Sleeping for {}ms to ensure {} does not change", StorageService.RING_DELAY_MILLIS, endpoint);
        Uninterruptibles.sleepUninterruptibly(StorageService.RING_DELAY_MILLIS, TimeUnit.MILLISECONDS);
        // make sure the endpoint state did not change
        EndpointState newState = endpointStateMap.get(endpoint);
        if (newState == null)
            throw new RuntimeException("Cannot revive endpoint " + endpoint + ": endpoint-state disappeared");
        if (newState.getHeartBeatState().getGeneration() != generation)
            throw new RuntimeException("Cannot revive endpoint " + endpoint + ": still alive, generation changed while trying to reviving it");
        if (newState.getHeartBeatState().getHeartBeatVersion() != heartbeat)
            throw new RuntimeException("Cannot revive endpoint " + endpoint + ": still alive, heartbeat changed while trying to reviving it");

        epState.updateTimestamp(); // make sure we don't evict it too soon
        epState.forceNewerGenerationUnsafe();

        // using the tokens from the endpoint-state as that is the real source of truth
        Collection<Token> tokens = getTokensFromEndpointState(epState, DatabaseDescriptor.getPartitioner());
        if (tokens == null || tokens.isEmpty())
            throw new RuntimeException("Cannot revive endpoint " + endpoint + ": no tokens from TokenMetadata");

        epState.addApplicationState(ApplicationState.STATUS, StorageService.instance.valueFactory.normal(tokens));
        epState.addApplicationState(ApplicationState.STATUS_WITH_PORT, StorageService.instance.valueFactory.normal(tokens));
        handleMajorStateChange(endpoint, epState);
        Uninterruptibles.sleepUninterruptibly(intervalInMillis * 4, TimeUnit.MILLISECONDS);
        logger.warn("Finished reviving {}, status={}, generation={}, heartbeat={}",
                endpoint, epState.getStatus(), generation, heartbeat);
    }

    public void unsafeSetEndpointState(String address, String status) throws UnknownHostException
    {
        logger.warn("Forcibly changing gossip status of " + address + " to " + status);

        InetAddressAndPort endpoint = InetAddressAndPort.getByName(address);
        EndpointState epState = endpointStateMap.get(endpoint);

        if (epState == null)
            throw new RuntimeException("No state for endpoint " + endpoint);
        if (!"left".equals(toLowerCaseLocalized(status)) && hasLeft(endpoint))
            throw new RuntimeException("Cannot update status for endpoint " + endpoint + ": " + LEFT_IN_CLUSTER_METADATA);

        int generation = epState.getHeartBeatState().getGeneration();
        int heartbeat = epState.getHeartBeatState().getHeartBeatVersion();

        logger.info("Have endpoint-state for {}: status={}, generation={}, heartbeat={}",
                endpoint, epState.getStatus(), generation, heartbeat);

        if (FailureDetector.instance.isAlive(endpoint))
            throw new RuntimeException("Cannot update status for endpoint " + endpoint + ": still alive (failure-detector)");

        Collection<Token> tokens = getTokensFromEndpointState(epState, DatabaseDescriptor.getPartitioner());

        VersionedValue newStatus;
        switch (toLowerCaseLocalized(status))
        {
            case "hibernate":
                newStatus = StorageService.instance.valueFactory.hibernate(true);
                break;
            case "normal":
                newStatus = StorageService.instance.valueFactory.normal(tokens);
                break;
            case "left":
                newStatus = StorageService.instance.valueFactory.left(tokens, computeExpireTime());
                break;
            case "shutdown":
                newStatus = StorageService.instance.valueFactory.shutdown(true);
                break;
            default:
                throw new IllegalArgumentException("Unknown status '" + status + '\'');
        }

        epState.updateTimestamp(); // make sure we don't evict it too soon
        epState.forceNewerGenerationUnsafe();

        epState.addApplicationState(ApplicationState.STATUS, newStatus);
        epState.addApplicationState(ApplicationState.STATUS_WITH_PORT, newStatus);

        handleMajorStateChange(endpoint, epState);

        logger.warn("Forcibly changed gossip status of " + endpoint + " to " + newStatus);
    }

    public Collection<Token> getTokensFor(InetAddressAndPort endpoint, IPartitioner partitioner)
    {
        EndpointState state = getEndpointStateForEndpoint(endpoint);
        if (state == null)
            return Collections.emptyList();

        return getTokensFromEndpointState(state, partitioner);
    }

    private Collection<Token> getTokensFromEndpointState(EndpointState state, IPartitioner partitioner)
    {
        try
        {
            VersionedValue versionedValue = state.getApplicationState(ApplicationState.TOKENS);
            if (versionedValue == null)
                return Collections.emptyList();

            return TokenSerializer.deserialize(partitioner, new DataInputStream(new ByteArrayInputStream(versionedValue.toBytes())));
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }

    public int getCurrentGenerationNumber(InetAddressAndPort endpoint)
    {
        return endpointStateMap.get(endpoint).getHeartBeatState().getGeneration();
    }

    /**
     * Returns true if the chosen target was also a seed. False otherwise
     *
     * @param message
     * @param epSet   a set of endpoint from which a random endpoint is chosen.
     * @return true if the chosen endpoint is also a seed.
     */
    private EnumSet<GossipedWith> sendGossip(Message<GossipDigestSyn> message, Set<InetAddressAndPort> epSet)
    {
        List<InetAddressAndPort> endpoints = ImmutableList.copyOf(epSet);

        int size = endpoints.size();
        if (size < 1)
            return EnumSet.noneOf(GossipedWith.class);
        /* Generate a random number from 0 -> size */
        int index = (size == 1) ? 0 : random.nextInt(size);
        InetAddressAndPort to = endpoints.get(index);
        logger.trace("Sending a GossipDigestSyn to {} ...", to);
        if (firstSynSendAt == 0)
            firstSynSendAt = nanoTime();
        MessagingService.instance().send(message, to);
        EnumSet<GossipedWith> gossipedWith = EnumSet.noneOf(GossipedWith.class);

        if (seeds.contains(to))
            gossipedWith.add(SEED);
        if (ClusterMetadata.current().fullCMSMembers().contains(to))
            gossipedWith.add(CMS);
        GossiperDiagnostics.sendGossipDigestSyn(this, to);
        return gossipedWith;
    }

    /* Sends a Gossip message to a live member and returns true if the recipient was a seed */
    private EnumSet<GossipedWith> doGossipToLiveMember(Message<GossipDigestSyn> message)
    {
        int size = liveEndpoints.size();
        if (size == 0)
            return EnumSet.noneOf(GossipedWith.class);
        return sendGossip(message, liveEndpoints);
    }

    enum GossipedWith
    {
        SEED,
        CMS
    }

    /* Sends a Gossip message to an unreachable member */
    private void maybeGossipToUnreachableMember(Message<GossipDigestSyn> message)
    {
        double liveEndpointCount = liveEndpoints.size();
        double unreachableEndpointCount = unreachableEndpoints.size();
        if (unreachableEndpointCount > 0)
        {
            /* based on some probability */
            double prob = unreachableEndpointCount / (liveEndpointCount + 1);
            double randDbl = random.nextDouble();
            if (randDbl < prob)
            {
                sendGossip(message, Sets.filter(unreachableEndpoints.keySet(),
                                                ep -> !isDeadState(getEndpointStateMap().get(ep))));
            }
        }
    }

    /* Possibly gossip to a seed for facilitating partition healing */
    private EnumSet<GossipedWith> maybeGossipToSeed(Message<GossipDigestSyn> prod)
    {
        int size = seeds.size();
        EnumSet<GossipedWith> gossipedWith = EnumSet.noneOf(GossipedWith.class);
        if (size > 0)
        {
            if (size == 1 && seeds.contains(getBroadcastAddressAndPort()))
            {
                return gossipedWith;
            }

            if (liveEndpoints.size() == 0)
            {
                gossipedWith = sendGossip(prod, seeds);
            }
            else
            {
                /* Gossip with the seed with some probability. */
                double probability = seeds.size() / (double) (liveEndpoints.size() + unreachableEndpoints.size());
                double randDbl = random.nextDouble();
                if (randDbl <= probability)
                    gossipedWith = sendGossip(prod, seeds);
            }
        }
        return gossipedWith;
    }

    private void maybeGossipToCMS(Message<GossipDigestSyn> message)
    {
        Set<InetAddressAndPort> cms = ClusterMetadata.current().fullCMSMembers();
        if (cms.contains(getBroadcastAddressAndPort()))
            return;

        double probability = cms.size() / (double) (liveEndpoints.size() + unreachableEndpoints.size());
        double randDbl = random.nextDouble();
        if (randDbl <= probability)
        {
            logger.trace("Sending GossipDigestSyn to the CMS {}", cms);
            sendGossip(message, cms);
        }
    }

    public boolean isGossipOnlyMember(InetAddressAndPort endpoint)
    {
        EndpointState epState = endpointStateMap.get(endpoint);
        // gossip status only used for checking transient state HIBERNATE
        if (epState == null || Gossiper.getGossipStatus(epState).equals(HIBERNATE))
            return false;

        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId nodeId = metadata.directory.peerId(endpoint);
        if (nodeId == null)
            return true;
        return NodeState.isPreJoin(metadata.directory.states.get(nodeId));
    }

    @VisibleForTesting
    void doStatusCheck()
    {
        logger.trace("Performing status check ...");

        long now = currentTimeMillis();
        long nowNano = nanoTime();

        long pending = Stage.GOSSIP.getPendingTaskCount();
        if (pending > 0 && lastProcessedMessageAt < now - 1000)
        {
            // if some new messages just arrived, give the executor some time to work on them
            Uninterruptibles.sleepUninterruptibly(100, TimeUnit.MILLISECONDS);

            // still behind?  something's broke
            if (lastProcessedMessageAt < now - 1000)
            {
                logger.warn("Gossip stage has {} pending tasks; skipping status check (no nodes will be marked down)", pending);
                return;
            }
        }

        ClusterMetadata metadata = ClusterMetadata.current();
        Set<InetAddressAndPort> eps = endpointStateMap.keySet();
        for (InetAddressAndPort endpoint : eps)
        {
            if (endpoint.equals(getBroadcastAddressAndPort()))
                continue;

            IFailureDetector.instance.interpret(endpoint);
            EndpointState epState = endpointStateMap.get(endpoint);
            if (epState != null)
            {
                // check if this is a fat client. fat clients are removed automatically from
                // gossip after FatClientTimeout.  Do not remove dead states here.
                if (isGossipOnlyMember(endpoint)
                    && !justRemovedEndpoints.containsKey(endpoint)
                    && TimeUnit.NANOSECONDS.toMillis(nowNano - epState.getUpdateTimestamp()) > fatClientTimeout(epState, metadata))
                {
                    logger.info("FatClient {} has been silent for {}ms, removing from gossip", endpoint, fatClientTimeout(epState, metadata));
                    runInGossipStageBlocking(() -> {
                        if (!isGossipOnlyMember(endpoint))
                        {
                            // updating gossip and token metadata are not atomic, but rely on the single threaded gossip stage
                            // since status checks are done outside the gossip stage, need to confirm the state of the endpoint
                            // to make sure that the previous read data was correct
                            logger.info("Race condition marking {} as a FatClient; ignoring", endpoint);
                            return;
                        }
                        removeEndpoint(endpoint); // will put it in justRemovedEndpoints to respect quarantine delay
                        evictFromMembership(endpoint); // can get rid of the state immediately
                    });
                }

                // check for dead state removal
                evictIfExpired(endpoint, epState, metadata.directory, now);
            }
        }

        if (!justRemovedEndpoints.isEmpty())
        {
            for (Entry<InetAddressAndPort, Long> entry : justRemovedEndpoints.entrySet())
            {
                if ((now - entry.getValue()) > QUARANTINE_DELAY)
                {
                    if (logger.isDebugEnabled())
                        logger.debug("{} elapsed, {} gossip quarantine over", QUARANTINE_DELAY, entry.getKey());
                    justRemovedEndpoints.remove(entry.getKey());
                }
            }
        }
    }

    // before the first epoch, as DataStax 5.0, a bootstrapping or replacing node is given longer before it is removed
    private long fatClientTimeout(EndpointState epState, ClusterMetadata metadata)
    {
        if (metadata.epoch.isBefore(Epoch.EMPTY) && VersionedValue.BOOTSTRAPPING_STATUS.contains(getGossipStatus(epState)))
            return failedBootstrapTimeout;
        return fatClientTimeout;
    }

    @VisibleForTesting
    void evictIfExpired(InetAddressAndPort endpoint, EndpointState epState, Directory directory, long now)
    {
        if (!epState.isAlive() && (!directory.allJoinedEndpoints().contains(endpoint)))
        {
            long expireTime = getExpireTimeForEndpoint(endpoint);
            if (now > expireTime)
            {
                logger.info("Reached gossip expiry time for endpoint : {} ({})", endpoint, expireTime);
                runInGossipStageBlocking(() -> evictFromMembership(endpoint));
            }
        }
    }

    long getExpireTimeForEndpoint(InetAddressAndPort endpoint)
    {
        /* default expireTime is aVeryLongTime */
        Long storedTime = expireTimeEndpointMap.get(endpoint);
        return storedTime == null ? computeExpireTime() : storedTime;
    }

    @Override
    public EndpointState getEndpointStateForEndpoint(InetAddressAndPort ep)
    {
        return endpointStateMap.get(ep);
    }

    /** Whether an endpoint at {@code address}, at any port, is quarantined after its removal. */
    public boolean inJustRemovedAddresses(InetAddress address)
    {
        for (InetAddressAndPort ep : justRemovedEndpoints.keySet())
        {
            if (ep.getAddress().equals(address))
                return true;
        }
        return false;
    }

    public EndpointState copyEndpointStateForEndpoint(InetAddressAndPort ep)
    {
        EndpointState epState = endpointStateMap.get(ep);
        if (epState == null)
            return null;
        return new EndpointState(epState);
    }

    public int getEndpointCount()
    {
        return endpointStateMap.size();
    }

    Map<InetAddressAndPort, EndpointState> getEndpointStateMap()
    {
        return ImmutableMap.copyOf(endpointStateMap);
    }

    Map<InetAddressAndPort, Long> getJustRemovedEndpoints()
    {
        return ImmutableMap.copyOf(justRemovedEndpoints);
    }

    Map<InetAddressAndPort, Long> getUnreachableEndpoints()
    {
        return ImmutableMap.copyOf(unreachableEndpoints);
    }

    long getLastProcessedMessageAt()
    {
        return lastProcessedMessageAt;
    }

    /**
     * The value for the provided application state for the provided endpoint as currently known by this Gossip instance.
     *
     * @param endpoint the endpoint from which to get the endpoint state.
     * @param state the endpoint state to get.
     * @return the value of the application state {@code state} for {@code endpoint}, or {@code null} if either
     * {@code endpoint} is not known by Gossip or has no value for {@code state}.
     */
    public String getApplicationState(InetAddressAndPort endpoint, ApplicationState state)
    {
        EndpointState epState = endpointStateMap.get(endpoint);
        if (epState == null)
            return null;

        VersionedValue value = epState.getApplicationState(state);
        return value == null ? null : value.value;
    }

    EndpointState getStateForVersionBiggerThan(InetAddressAndPort forEndpoint, int version)
    {
        EndpointState epState = endpointStateMap.get(forEndpoint);
        EndpointState reqdEndpointState = null;

        if (epState != null)
        {
            /*
             * Here we try to include the Heart Beat state only if it is
             * greater than the version passed in. It might happen that
             * the heart beat version maybe lesser than the version passed
             * in and some application state has a version that is greater
             * than the version passed in. In this case we also send the old
             * heart beat and throw it away on the receiver if it is redundant.
            */
            HeartBeatState heartBeatState = epState.getHeartBeatState();
            int localHbGeneration = heartBeatState.getGeneration();
            int localHbVersion = heartBeatState.getHeartBeatVersion();
            if (localHbVersion > version)
            {
                reqdEndpointState = new EndpointState(new HeartBeatState(localHbGeneration, localHbVersion));
                if (logger.isTraceEnabled())
                    logger.trace("local heartbeat version {} greater than {} for {}", localHbVersion, version, forEndpoint);
            }
            /* Accumulate all application states whose versions are greater than "version" variable */
            Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
            for (Entry<ApplicationState, VersionedValue> entry : epState.states())
            {
                VersionedValue value = entry.getValue();
                if (value.version > version)
                {
                    if (reqdEndpointState == null)
                    {
                        reqdEndpointState = new EndpointState(new HeartBeatState(localHbGeneration, localHbVersion));
                    }
                    final ApplicationState key = entry.getKey();
                    logger.trace("Adding state {}: {}" , key, value.value);

                    states.put(key, value);
                }
            }
            if (reqdEndpointState != null)
                reqdEndpointState.addApplicationStates(states);
        }
        return reqdEndpointState;
    }

    @Override
    public void notifyFailureDetector(Map<InetAddressAndPort, EndpointState> remoteEpStateMap)
    {
        for (Entry<InetAddressAndPort, EndpointState> entry : remoteEpStateMap.entrySet())
        {
            notifyFailureDetector(entry.getKey(), entry.getValue());
        }
    }

    void notifyFailureDetector(InetAddressAndPort endpoint, EndpointState remoteEndpointState)
    {
        if (remoteEndpointState == null)
            return;

        EndpointState localEndpointState = endpointStateMap.get(endpoint);
        /*
         * If the local endpoint state exists then report to the FD only
         * if the versions workout.
        */
        if (localEndpointState != null)
        {
            // Messages about a quarantined endpoint are not applied, so each newer one would count as a heartbeat. Another
            // node that bootstraps with the address of one that has left still needs its heartbeats, to be convicted if it
            // stops.
            if (justRemovedEndpoints.containsKey(endpoint) && STATUS_LEFT.equals(getGossipStatus(localEndpointState)))
                return;

            IFailureDetector fd = IFailureDetector.instance;
            int localGeneration = localEndpointState.getHeartBeatState().getGeneration();
            int remoteGeneration = remoteEndpointState.getHeartBeatState().getGeneration();
            if (remoteGeneration > localGeneration)
            {
                if (DsePeers.ignoresGossipState(endpoint, null, remoteEndpointState) || lacksNodeStates(endpoint, localEndpointState, remoteEndpointState))
                    return;
                localEndpointState.updateTimestamp();
                // this node was dead and the generation changed, this indicates a reboot, or possibly a takeover
                // we will clean the fd intervals for it and relearn them
                if (!localEndpointState.isAlive())
                {
                    logger.debug("Clearing interval times for {} due to generation change", endpoint);
                    fd.remove(endpoint);
                }
                fd.report(endpoint);
                return;
            }

            if (remoteGeneration == localGeneration)
            {
                int localVersion = getMaxEndpointStateVersion(localEndpointState);
                int remoteVersion = remoteEndpointState.getHeartBeatState().getHeartBeatVersion();
                if (remoteVersion > localVersion && !DsePeers.ignoresGossipState(endpoint, localEndpointState, remoteEndpointState))
                {
                    localEndpointState.updateTimestamp();
                    // just a version change, report to the fd
                    fd.report(endpoint);
                }
            }
        }

    }

    private void markAlive(final InetAddressAndPort addr, final EndpointState localState)
    {
        localState.markDead();
        // a peer that hasn't been up since this node started is down until it answers
        if (!disableEndpointRemoval && !liveEndpoints.contains(addr))
            unreachableEndpoints.putIfAbsent(addr, nanoTime());

        InflightEcho echo = new InflightEcho(localState);
        // an echo already pending for this state stays in place, so that its own failure still removes it
        InflightEcho pending = inflightEcho.compute(addr, (ep, prev) ->
                                                    prev != null && localState.equals(prev.state) ? prev : echo);
        boolean sendEcho = pending == echo;
        if (sendEcho)
        {
            Message<NoPayload> echoMessage = Message.out(ECHO_REQ, noPayload);
            logger.trace("Sending ECHO_REQ to {}", addr);
            RequestCallback echoHandler = new RequestCallback()
            {
                @Override
                public void onResponse(Message msg)
                {
                    runInGossipStageBlocking(() -> {
                        InflightEcho inflight = inflightEcho.remove(addr);
                        // the state can become shutdown while the echo is in flight
                        if (inflight != null && !isShutdown(inflight.state))
                            realMarkAlive(addr, inflight.state);
                    });
                }

                @Override
                public boolean invokeOnFailure()
                {
                    return true;
                }

                @Override
                public void onFailure(InetAddressAndPort from, RequestFailure failure)
                {
                    logger.trace("ECHO_REQ to {} failed ({})", addr, failure);
                    // a late failure must not remove the entry of a newer echo
                    inflightEcho.remove(addr, echo);
                }
            };
            MessagingService.instance().sendWithCallback(echoMessage, addr, echoHandler);
        }
        else
            logger.trace("Skipping ECHO_REQ to {} since it is already inflight", addr);

        GossiperDiagnostics.markedAlive(this, addr, localState);
    }

    /** A pending ECHO_REQ; compared by identity, one instance per request sent. */
    private static final class InflightEcho
    {
        private final EndpointState state;

        private InflightEcho(EndpointState state)
        {
            this.state = state;
        }
    }

    @VisibleForTesting
    public void realMarkAlive(final InetAddressAndPort addr, final EndpointState localState)
    {
        checkProperThreadForStateMutation();
        logger.trace("marking as alive {}", addr);
        localState.markAlive();
        localState.updateTimestamp(); // prevents doStatusCheck from racing us and evicting if it was down > aVeryLongTime
        liveEndpoints.add(addr);
        unreachableEndpoints.remove(addr);
        expireTimeEndpointMap.remove(addr);
        logger.debug("removing expire time for endpoint : {}", addr);
        logger.info("InetAddress {} is now UP", addr);
        for (IEndpointStateChangeSubscriber subscriber : subscribers)
            subscriber.onAlive(addr, localState);

        logger.trace("Notified {}", subscribers);

        GossiperDiagnostics.realMarkedAlive(this, addr, localState);
    }

    @VisibleForTesting
    public void markDead(InetAddressAndPort addr, EndpointState localState)
    {
        checkProperThreadForStateMutation();
        logger.trace("marking as down {}", addr);
        silentlyMarkDead(addr, localState);
        logger.info("InetAddress {} is now DOWN", addr);

        // if the node isn't registered, don't notify
        if (ClusterMetadata.current().directory.peerId(addr) == null)
            return;
        for (IEndpointStateChangeSubscriber subscriber : subscribers)
            subscriber.onDead(addr, localState);

        logger.trace("Notified {}", subscribers);

        GossiperDiagnostics.markedDead(this, addr, localState);
    }

    /**
     * Used by {@link #markDead(InetAddressAndPort, EndpointState)}
     * to register a endpoint as dead.  This method is "silent" to avoid triggering listeners, diagnostics, or logs
     * on startup via addSavedEndpoint.
     */
    private void silentlyMarkDead(InetAddressAndPort addr, EndpointState localState)
    {
        localState.markDead();
        inflightEcho.remove(addr);
        if (!disableEndpointRemoval)
        {
            liveEndpoints.remove(addr);
            unreachableEndpoints.put(addr, nanoTime());
        }
    }

    /**
     * This method is called whenever there is a "big" change in ep state (a generation change for a known node).
     * It is public as the state change simulation is needed in testing, otherwise should not be used directly.
     *
     * @param ep      endpoint
     * @param epState EndpointState for the endpoint
     */
    @VisibleForTesting
    public void handleMajorStateChange(InetAddressAndPort ep, EndpointState epState)
    {
        checkProperThreadForStateMutation();
        EndpointState localEpState = endpointStateMap.get(ep);
        if (!isDeadState(epState))
        {
            // confusing log message, epState status might still be 'shutdown' - keeping if anyone is using it for automation
            // we're not actually marking it as up until we get the echo request response in markAlive below
            if (localEpState != null)
                logger.info("Node {} has restarted, now UP", ep);
            else
                logger.info("Node {} is now part of the cluster", ep);
        }

        logger.trace("Adding endpoint state for {}", ep);
        putEndpointState(ep, epState);

        if (localEpState != null)
        {   // the node restarted: it is up to the subscriber to take whatever action is necessary
            for (IEndpointStateChangeSubscriber subscriber : subscribers)
                subscriber.onRestart(ep, localEpState);
        }

        if (isShutdown(epState))
        {
            markDead(ep, epState);
            IFailureDetector.instance.forceConviction(ep);
        }
        else if (!isDeadState(epState))
            markAlive(ep, epState);
        else
        {
            logger.debug("Not marking {} alive due to dead state", ep);
            markDead(ep, epState);
        }
        for (IEndpointStateChangeSubscriber subscriber : subscribers)
            subscriber.onJoin(ep, epState);

        GossiperDiagnostics.majorStateChangeHandled(this, ep, epState);
    }

    public boolean isAlive(InetAddressAndPort endpoint)
    {
        EndpointState epState = getEndpointStateForEndpoint(endpoint);
        if (epState == null)
            return false;
        return epState.isAlive() && !isDeadState(epState);
    }

    public boolean isDeadState(EndpointState epState)
    {
        String status = getGossipStatus(epState);
        if (status.isEmpty())
            return false;

        return DEAD_STATES.contains(status);
    }

    public boolean isSilentShutdownState(EndpointState epState)
    {
        String status = getGossipStatus(epState);
        if (status.isEmpty())
            return false;

        return SILENT_SHUTDOWN_STATES.contains(status);
    }

    public static String getGossipStatus(EndpointState epState)
    {
        if (epState == null)
        {
            return "";
        }

        VersionedValue versionedValue = epState.getApplicationState(ApplicationState.STATUS_WITH_PORT);
        if (versionedValue == null)
        {
            versionedValue = epState.getApplicationState(ApplicationState.STATUS);
            if (versionedValue == null)
            {
                return "";
            }
        }

        String value = versionedValue.value;
        String[] pieces = value.split(VersionedValue.DELIMITER_STR, -1);
        assert (pieces.length > 0);
        return pieces[0];
    }

    /**
     * Gossip offers no happens-before relationship, but downstream subscribers assume a happens-before relationship
     * before being notified!  To attempt to be nicer to subscribers, this {@link Comparator} attempts to order EndpointState
     * within a map based off a few heuristics:
     * <ol>
     *     <li>STATUS - some STATUS depends on other instance STATUS, so make sure they are last; eg. BOOT, and BOOT_REPLACE</li>
     *     <li>generation - normally defined as system clock millis, this can be skewed and is a best effort</li>
     *     <li>address - tie breaker to make sure order is consistent</li>
     * </ol>
     * <p>
     * Problems:
     * Generation is normally defined as system clock millis, which can be skewed and in-consistent cross nodes
     * (generations do not have a happens-before relationship, so ordering is sketchy at best).
     * <p>
     * Motivations:
     * {@link Map#entrySet()} returns data in effectivlly random order, so can get into a situation such as the following example.
     * {@code
     * 3 node cluster: n1, n2, and n3
     * n2 goes down and n4 does host replacement and fails before completion
     * h5 tries to do a host replacement against n4 (ignore the fact this doesn't make sense)
     * }
     * In that case above, the {@link Map#entrySet()} ordering can be random, causing h4 to apply before h2, which will
     * be rejected by subscripers (only after updating gossip causing zero retries).
     */
    @VisibleForTesting
    static Comparator<Entry<InetAddressAndPort, EndpointState>> stateOrderMap()
    {
        // There apears to be some edge cases where the state we are ordering get added to the global state causing
        // ordering to change... to avoid that rely on a cache
        // see CASSANDRA-17908
        class Cache extends HashMap<InetAddressAndPort, EndpointState>
        {
            EndpointState get(Entry<InetAddressAndPort, EndpointState> e)
            {
                if (containsKey(e.getKey()))
                    return get(e.getKey());
                put(e.getKey(), new EndpointState(e.getValue()));
                return get(e.getKey());
            }
        }
        Cache cache = new Cache();
        return ((Comparator<Entry<InetAddressAndPort, EndpointState>>) (e1, e2) -> {
            String e1status = getGossipStatus(cache.get(e1));
            String e2status = getGossipStatus(cache.get(e2));

            if (Objects.equals(e1status, e2status) || (BOOTSTRAPPING_STATUS.contains(e1status) && BOOTSTRAPPING_STATUS.contains(e2status)))
                return 0;

            // check status first, make sure bootstrap status happens-after all others
            if (BOOTSTRAPPING_STATUS.contains(e1status))
                return 1;
            if (BOOTSTRAPPING_STATUS.contains(e2status))
                return -1;
            return 0;
        })
        .thenComparingInt((Entry<InetAddressAndPort, EndpointState> e) -> cache.get(e).getHeartBeatState().getGeneration())
        .thenComparing(Entry::getKey);
    }

    private static Iterable<Entry<InetAddressAndPort, EndpointState>> order(Map<InetAddressAndPort, EndpointState> epStateMap)
    {
        List<Entry<InetAddressAndPort, EndpointState>> list = new ArrayList<>(epStateMap.entrySet());
        Collections.sort(list, stateOrderMap());
        return list;
    }

    @VisibleForTesting
    @Override
    public void applyStateLocally(Map<InetAddressAndPort, EndpointState> epStateMap)
    {
        checkProperThreadForStateMutation();
        for (Entry<InetAddressAndPort, EndpointState> entry : order(epStateMap))
        {
            InetAddressAndPort ep = entry.getKey();
            if (ep.equals(getBroadcastAddressAndPort()))
                continue;

            if (justRemovedEndpoints.containsKey(ep))
            {
                logger.trace("Ignoring gossip for {} because it is quarantined", ep);
                continue;
            }

            EndpointState localEpStatePtr = endpointStateMap.get(ep);
            EndpointState remoteState = entry.getValue();
            // DSE 6 compatibility mode: a DSE node gossips its addresses and ports as separate states
            if (DseCompat.isDse6())
                DseGossipStates.deriveAddressesAndPorts(ep, remoteState, localEpStatePtr);

            remoteState.removeMajorVersion3LegacyApplicationStates();

            /*
                If state does not exist just add it. If it does then add it if the remote generation is greater.
                If there is a generation tie, attempt to break it by heartbeat version.
            */
            if (localEpStatePtr != null)
            {
                int localGeneration = localEpStatePtr.getHeartBeatState().getGeneration();
                int remoteGeneration = remoteState.getHeartBeatState().getGeneration();
                long localTime = currentTimeMillis() / 1000;
                if (logger.isTraceEnabled())
                    logger.trace("{} local generation {}, remote generation {}", ep, localGeneration, remoteGeneration);

                // We measure generation drift against local time, based on the fact that generation is initialized by time
                if (remoteGeneration > localTime + MAX_GENERATION_DIFFERENCE)
                {
                    // assume some peer has corrupted memory and is broadcasting an unbelievable generation about another peer (or itself)
                    logger.warn("received an invalid gossip generation for peer {}; local time = {}, received generation = {}", ep, localTime, remoteGeneration);
                }
                else if (remoteGeneration > localGeneration)
                {
                    if (logger.isTraceEnabled())
                        logger.trace("Updating heartbeat state generation to {} from {} for {}", remoteGeneration, localGeneration, ep);
                    // major state change will handle the update by inserting the remote state directly
                    if (!DsePeers.ignoresGossipState(ep, null, remoteState) && !lacksNodeStates(ep, localEpStatePtr, remoteState))
                        handleMajorStateChange(ep, remoteState);
                }
                else if (remoteGeneration == localGeneration) // generation has not changed, apply new states
                {
                    if (DsePeers.ignoresGossipState(ep, localEpStatePtr, remoteState))
                        continue;
                    /* find maximum state */
                    int localMaxVersion = getMaxEndpointStateVersion(localEpStatePtr);
                    int remoteMaxVersion = getMaxEndpointStateVersion(remoteState);
                    if (remoteMaxVersion > localMaxVersion)
                    {
                        // apply states, but do not notify since there is no major change
                        applyNewStates(ep, localEpStatePtr, remoteState);
                    }
                    else if (logger.isTraceEnabled())
                        logger.trace("Ignoring remote version {} <= {} for {}", remoteMaxVersion, localMaxVersion, ep);

                    if (isShutdown(localEpStatePtr))
                    {
                        // a shutdown this node didn't get in a GOSSIP_SHUTDOWN
                        if (localEpStatePtr.isAlive() || liveEndpoints.contains(ep))
                        {
                            markDead(ep, localEpStatePtr);
                            IFailureDetector.instance.forceConviction(ep);
                        }
                    }
                    else if (!localEpStatePtr.isAlive() && !isDeadState(localEpStatePtr)) // unless of course, it was dead
                        markAlive(ep, localEpStatePtr);
                }
                else
                {
                    logger.trace("Ignoring remote generation {} < {}", remoteGeneration, localGeneration);
                }
            }
            else
            {
                if (DsePeers.ignoresGossipState(ep, null, remoteState))
                    continue;
                // this is a new node, report it to the FD in case it is the first time we are seeing it AND it's not alive
                IFailureDetector.instance.report(ep);
                handleMajorStateChange(ep, remoteState);
            }
        }
    }

    /**
     * Whether, in gossip mode, the state of a later generation lacks a host id, datacenter or rack that the current state
     * has. An earlier release sends only some of the states if the node restarts before it answers our request for those of
     * the current generation. With the current generation in our next digest we get all of them.
     */
    private static boolean lacksNodeStates(InetAddressAndPort endpoint, EndpointState localState, EndpointState remoteState)
    {
        if (!GossipHelper.hasNodeStates(localState)
            || GossipHelper.hasNodeStates(remoteState)
            || DsePeers.hasLeftTheRing(remoteState)
            || !ClusterMetadata.current().epoch.is(Epoch.UPGRADE_GOSSIP))
            return false;

        logger.debug("Not using the state of a later generation of {} without a host id, datacenter or rack: {}", endpoint, remoteState);
        return true;
    }

    private void applyNewStates(InetAddressAndPort addr, EndpointState localState, EndpointState remoteState)
    {
        // don't assert here, since if the node restarts the version will go back to zero
        int oldVersion = localState.getHeartBeatState().getHeartBeatVersion();

        Set<Entry<ApplicationState, VersionedValue>> updatedStates = remoteState.states().stream().filter(entry -> {
            // filter out the states that are already up to date (has the same or higher version)
            VersionedValue local = localState.getApplicationState(entry.getKey());
            return (local == null || local.version < entry.getValue().version);
        }).collect(Collectors.toSet());

        if (logger.isTraceEnabled() && updatedStates.size() > 0)
        {
            for (Entry<ApplicationState, VersionedValue> entry : updatedStates)
            {
                logger.trace("Updating {} state version to {} for {}", entry.getKey().toString(), entry.getValue().version, addr);
            }
        }
        localState.addApplicationStates(updatedStates, remoteState.getHeartBeatState());
        if (logger.isTraceEnabled())
            logger.trace("Updating heartbeat state version to {} from {} for {} ...", localState.getHeartBeatState().getHeartBeatVersion(), oldVersion, addr);
        localState.removeMajorVersion3LegacyApplicationStates();

        // need to run STATUS or STATUS_WITH_PORT first to handle BOOT_REPLACE correctly (else won't be a member, so TOKENS won't be processed)
        for (Entry<ApplicationState, VersionedValue> updatedEntry : updatedStates)
        {
            switch (updatedEntry.getKey())
            {
                default:
                    continue;
                case STATUS:
                    if (localState.containsApplicationState(ApplicationState.STATUS_WITH_PORT))
                        continue;
                case STATUS_WITH_PORT:
            }
            doOnChangeNotifications(addr, updatedEntry.getKey(), updatedEntry.getValue());
        }

        for (Entry<ApplicationState, VersionedValue> updatedEntry : updatedStates)
        {
            switch (updatedEntry.getKey())
            {
                // We should have alredy handled these two states above:
                case STATUS_WITH_PORT:
                case STATUS:
                    continue;
            }
            // filters out legacy change notifications
            // only if local state already indicates that the peer has the new fields
            if ((ApplicationState.INTERNAL_IP == updatedEntry.getKey() && localState.containsApplicationState(ApplicationState.INTERNAL_ADDRESS_AND_PORT))
                || (ApplicationState.RPC_ADDRESS == updatedEntry.getKey() && localState.containsApplicationState(ApplicationState.NATIVE_ADDRESS_AND_PORT)))
                continue;
            doOnChangeNotifications(addr, updatedEntry.getKey(), updatedEntry.getValue());
        }
    }

    // notify that a local application state is going to change (doesn't get triggered for remote changes)
    private void doBeforeChangeNotifications(InetAddressAndPort addr, EndpointState epState, ApplicationState apState, VersionedValue newValue)
    {
        for (IEndpointStateChangeSubscriber subscriber : subscribers)
        {
            subscriber.beforeChange(addr, epState, apState, newValue);
        }
    }

    // notify that an application state has changed
    public void doOnChangeNotifications(InetAddressAndPort addr, ApplicationState state, VersionedValue value)
    {
        for (IEndpointStateChangeSubscriber subscriber : subscribers)
        {
            subscriber.onChange(addr, state, value);
        }
    }

    /* Request all the state for the endpoint in the gDigest */
    private void requestAll(GossipDigest gDigest, List<GossipDigest> deltaGossipDigestList, int remoteGeneration)
    {
        /* We are here since we have no data for this endpoint locally so request everthing. */
        deltaGossipDigestList.add(new GossipDigest(gDigest.getEndpoint(), remoteGeneration, 0));
        if (logger.isTraceEnabled())
            logger.trace("requestAll for {}", gDigest.getEndpoint());
    }

    /* Send all the data with version greater than maxRemoteVersion */
    private void sendAll(GossipDigest gDigest, Map<InetAddressAndPort, EndpointState> deltaEpStateMap, int maxRemoteVersion)
    {
        EndpointState localEpStatePtr = getStateForVersionBiggerThan(gDigest.getEndpoint(), maxRemoteVersion);
        if (localEpStatePtr != null)
            deltaEpStateMap.put(gDigest.getEndpoint(), localEpStatePtr);
    }

    /**
     * Used during a shadow round to collect the current state; this method clones the current state, no filtering
     * is done.
     *
     * During the shadow round its desirable to return gossip state for remote instances that were created by this
     * process also known as "empty", this is done for host replacement to be able to replace downed hosts that are
     * in the ring but have no state in gossip (see CASSANDRA-16213).
     *
     * This method is different than {@link #examineGossiper} with respect to how "empty" states are
     * dealt with; they are kept.
     */
    Map<InetAddressAndPort, EndpointState> examineShadowState()
    {
        logger.debug("Shadow request received, adding all states");
        Map<InetAddressAndPort, EndpointState> map = new HashMap<>();
        for (Entry<InetAddressAndPort, EndpointState> e : endpointStateMap.entrySet())
        {
            InetAddressAndPort endpoint = e.getKey();
            EndpointState state = new EndpointState(e.getValue());
            if (state.isEmptyWithoutStatus())
            {
                // We have no app states loaded for this endpoint, but we may well have
                // some state persisted in the system keyspace. This can happen in the case
                // of a full cluster bounce where one or more nodes fail to come up. As
                // gossip state is transient, the peers which do successfully start will be
                // aware of the failed nodes thanks to StorageService::initServer calling
                // Gossiper.instance::addSavedEndpoint with every endpoint in TokenMetadata,
                // which itself is populated from the system tables at startup.
                // Here we know that a peer which is starting up and attempting to perform
                // a shadow round of gossip. This peer is in one of two states:
                // * it is replacing a down node, in which case it needs to learn the tokens
                //   of the down node and optionally its host id.
                // * it needs to check that no other instance is already associated with its
                //   endpoint address and port.
                // To support both of these cases, we can add the tokens and host id from
                // the system table, if they exist. These are only ever persisted to the system
                // table when the actual node to which they apply enters the UP/NORMAL state.
                // This invariant will be preserved as nodes never persist or propagate the
                // results of a shadow round, so this communication will be strictly limited
                // to this node and the node performing the shadow round.
                UUID hostId = SystemKeyspace.loadHostIds().get(endpoint);
                if (null != hostId)
                {
                    state.addApplicationState(ApplicationState.HOST_ID,
                                              StorageService.instance.valueFactory.hostId(hostId));
                }
                Set<Token> tokens = SystemKeyspace.loadTokens().get(endpoint);
                if (null != tokens && !tokens.isEmpty())
                {
                    state.addApplicationState(ApplicationState.TOKENS,
                                              StorageService.instance.valueFactory.tokens(tokens));
                }
            }
            map.put(endpoint, state);
        }
        return map;
    }

    /**
     * This method is used to figure the state that the Gossiper has but Gossipee doesn't. The delta digests
     * and the delta state are built up.
     *
     * When a {@link EndpointState} is "empty" then it is filtered out and not added to the delta state (see CASSANDRA-16213).
     */
    void examineGossiper(List<GossipDigest> gDigestList, List<GossipDigest> deltaGossipDigestList,
                         Map<InetAddressAndPort, EndpointState> deltaEpStateMap)
    {
        assert !gDigestList.isEmpty() : "examineGossiper called with empty digest list";
        for ( GossipDigest gDigest : gDigestList )
        {
            int remoteGeneration = gDigest.getGeneration();
            int maxRemoteVersion = gDigest.getMaxVersion();
            /* Get state associated with the end point in digest */
            EndpointState epStatePtr = endpointStateMap.get(gDigest.getEndpoint());
            /*
                Here we need to fire a GossipDigestAckMessage. If we have some data associated with this endpoint locally
                then we follow the "if" path of the logic. If we have absolutely nothing for this endpoint we need to
                request all the data for this endpoint.
            */
            if (epStatePtr != null)
            {
                int localGeneration = epStatePtr.getHeartBeatState().getGeneration();
                /* get the max version of all keys in the state associated with this endpoint */
                int maxLocalVersion = getMaxEndpointStateVersion(epStatePtr);
                if (remoteGeneration == localGeneration && maxRemoteVersion == maxLocalVersion)
                    continue;

                if (remoteGeneration > localGeneration)
                {
                    /* we request everything from the gossiper */
                    requestAll(gDigest, deltaGossipDigestList, remoteGeneration);
                }
                else if (remoteGeneration < localGeneration)
                {
                    /* send all data with generation = localgeneration and version > -1 */
                    sendAll(gDigest, deltaEpStateMap, HeartBeatState.EMPTY_VERSION);
                }
                else if (remoteGeneration == localGeneration)
                {
                    /*
                        If the max remote version is greater then we request the remote endpoint send us all the data
                        for this endpoint with version greater than the max version number we have locally for this
                        endpoint.
                        If the max remote version is lesser, then we send all the data we have locally for this endpoint
                        with version greater than the max remote version.
                    */
                    if (maxRemoteVersion > maxLocalVersion)
                    {
                        deltaGossipDigestList.add(new GossipDigest(gDigest.getEndpoint(), remoteGeneration, maxLocalVersion));
                    }
                    else if (maxRemoteVersion < maxLocalVersion)
                    {
                        /* send all data with generation = localgeneration and version > maxRemoteVersion */
                        sendAll(gDigest, deltaEpStateMap, maxRemoteVersion);
                    }
                }
            }
            else
            {
                /* We are here since we have no data for this endpoint locally so request everything. */
                requestAll(gDigest, deltaGossipDigestList, remoteGeneration);
            }
        }
    }

    public void start(int generationNumber)
    {
        start(generationNumber, false);
    }

    /**
     * Start the gossiper with the generation number, preloading the map of application states before starting
     */
    public void start(int generationNbr, boolean mergeLocalStates)
    {
        buildSeedsList();
        /* initialize the heartbeat state for this localEndpoint */
        maybeInitializeLocalState(generationNbr);
        register(DatabaseDescriptor.getLocalAddressReconnectionHelper());

        ClusterMetadata metadata = ClusterMetadata.current();
        if (mergeLocalStates && metadata.myNodeId() != NodeId.UNREGISTERED)
            mergeNodeToGossip(metadata.myNodeId(), metadata);

        shutdownAnnounced.set(false);
        scheduledGossipTask = executor.scheduleWithFixedDelay(new GossipTask(),
                                                              Gossiper.intervalInMillis,
                                                              Gossiper.intervalInMillis,
                                                              TimeUnit.MILLISECONDS);
    }

    @VisibleForTesting
    void buildSeedsList()
    {
        for (InetAddressAndPort seed : DatabaseDescriptor.getSeeds())
        {
            if (seed.equals(getBroadcastAddressAndPort()))
                continue;
            seeds.add(seed);
        }
    }

    /**
     * JMX interface for triggering an update of the seed node list.
     */
    public List<String> reloadSeeds()
    {
        logger.trace("Triggering reload of seed node list");

        // Get the new set in the same that buildSeedsList does
        Set<InetAddressAndPort> tmp = new HashSet<>();
        try
        {
            for (InetAddressAndPort seed : DatabaseDescriptor.getSeeds())
            {
                if (seed.equals(getBroadcastAddressAndPort()))
                    continue;
                tmp.add(seed);
            }
        }
        // If using the SimpleSeedProvider invalid yaml added to the config since startup could
        // cause this to throw. Additionally, third party seed providers may throw exceptions.
        // Handle the error and return a null to indicate that there was a problem.
        catch (Throwable e)
        {
            JVMStabilityInspector.inspectThrowable(e);
            logger.warn("Error while getting seed node list: {}", e.getLocalizedMessage());
            return null;
        }

        if (tmp.size() == 0)
        {
            logger.trace("New seed node list is empty. Not updating seed list.");
            return getSeeds();
        }

        if (tmp.equals(seeds))
        {
            logger.trace("New seed node list matches the existing list.");
            return getSeeds();
        }

        // Add the new entries
        seeds.addAll(tmp);
        // Remove the old entries
        seeds.retainAll(tmp);
        logger.trace("New seed node list after reload {}", seeds);
        return getSeeds();
    }

    /**
     * JMX endpoint for getting the list of seeds from the node
     */
    public List<String> getSeeds()
    {
        List<String> seedList = new ArrayList<>();
        for (InetAddressAndPort seed : seeds)
        {
            seedList.add(seed.toString());
        }
        return seedList;
    }

    // initialize local HB state if needed, i.e., if gossiper has never been started before.
    public void maybeInitializeLocalState(int generationNbr)
    {
        HeartBeatState hbState = new HeartBeatState(generationNbr);
        EndpointState localState = new EndpointState(hbState);
        localState.markAlive();
        putEndpointStateIfAbsent(FBUtilities.getBroadcastAddressAndPort(), localState);
    }

    public void forceNewerGeneration()
    {
        EndpointState epstate = endpointStateMap.get(getBroadcastAddressAndPort());
        epstate.forceNewerGenerationUnsafe();
    }

    private void addLocalApplicationStateInternal(ApplicationState state, VersionedValue value)
    {
        assert taskLock.isHeldByCurrentThread();
        InetAddressAndPort epAddr = getBroadcastAddressAndPort();
        EndpointState epState = endpointStateMap.get(epAddr);
        // todo; this can be null during startup log replay when bootstrapping
        //  - we would have no state for ourselves
        if (epState == null) return;
        // Fire "before change" notifications:
        doBeforeChangeNotifications(epAddr, epState, state, value);
        // Notifications may have taken some time, so preventively raise the version
        // of the new value, otherwise it could be ignored by the remote node
        // if another value with a newer version was received in the meantime:
        value = StorageService.instance.valueFactory.cloneWithHigherVersion(value);
        // Add to local application state and fire "on change" notifications:
        epState.addApplicationState(state, value);
        doOnChangeNotifications(epAddr, state, value);
    }

    public void addLocalApplicationState(ApplicationState applicationState, VersionedValue value)
    {
        addLocalApplicationStates(Arrays.asList(Pair.create(applicationState, value)));
    }

    public void addLocalApplicationStates(List<Pair<ApplicationState, VersionedValue>> states)
    {
        taskLock.lock();
        try
        {
            for (Pair<ApplicationState, VersionedValue> pair : states)
            {
               addLocalApplicationStateInternal(pair.left, pair.right);
            }
        }
        finally
        {
            taskLock.unlock();
        }

    }

    /**
     * To avoid racing with ECHO requests, we need to make sure to establish happens-before relation between
     * announcing shutdown and responding to heartbeats. Once we are about to send the shutdown message, we
     * should not respond to heartbeats anymore.
     *
     * Unfortunately, there are some tests that use FD and have gossip handlers, but do not use Gossip feature.
     * To avoid reworking those, we rely on this atomic boolean rather than isEnabled to achieve this.
     */
    public AtomicBoolean shutdownAnnounced = new AtomicBoolean(false);

    public void stop()
    {
        EndpointState mystate = endpointStateMap.get(getBroadcastAddressAndPort());
        if (mystate != null && !isSilentShutdownState(mystate) && StorageService.instance.isJoined())
        {
            // HCD-73 note: not using announceShutdown() here because we clone the EndpointState for the message payload
            logger.info("Announcing shutdown");
            shutdownAnnounced.set(true);

            addLocalApplicationState(ApplicationState.STATUS_WITH_PORT, StorageService.instance.valueFactory.shutdown(true));
            addLocalApplicationState(ApplicationState.STATUS, StorageService.instance.valueFactory.shutdown(true));
            // Stop answering gossip syns before announcing and while we wait for the announcement to be delivered.
            // Otherwise, older peers that do not treat SHUTDOWN as a dead state can process our ack, call markAlive()
            // and leave a stale inflight ECHO_REQ that makes them ignore our restart (CNDB-19931).
            if (scheduledGossipTask != null)
                scheduledGossipTask.cancel(false);
            // clone endpointstate to avoid it changing between serializedSize and serialize calls
            EndpointState clone = new EndpointState(mystate);
            Message<GossipShutdown> message = Message.out(Verb.GOSSIP_SHUTDOWN, new GossipShutdown(clone));
            for (InetAddressAndPort ep : liveEndpoints)
                MessagingService.instance().send(message, ep);
            Uninterruptibles.sleepUninterruptibly(SHUTDOWN_ANNOUNCE_DELAY_IN_MS.getInt(), TimeUnit.MILLISECONDS);
        }
        else
            logger.warn("No local state, state is in silent shutdown, or node hasn't joined, not announcing shutdown");
        if (scheduledGossipTask != null)
            scheduledGossipTask.cancel(false);
    }

    /**
     * This method sends the node shutdown status to all live endpoints.
     * It does not close the gossiper itself.
     */
    public void announceShutdown()
    {
        logger.info("Announcing shutdown");
        addLocalApplicationState(ApplicationState.STATUS_WITH_PORT, StorageService.instance.valueFactory.shutdown(true));
        addLocalApplicationState(ApplicationState.STATUS, StorageService.instance.valueFactory.shutdown(true));
        Message<GossipShutdown> message = shutdownMessage();
        for (InetAddressAndPort ep : liveEndpoints)
            MessagingService.instance().send(message, ep);
        Uninterruptibles.sleepUninterruptibly(SHUTDOWN_ANNOUNCE_DELAY_IN_MS.getInt(), TimeUnit.MILLISECONDS);
    }

    /**
     * Whether this thread runs a gossip task now.
     */
    public static boolean isTaskLockHeldByCurrentThread()
    {
        return taskLock.isHeldByCurrentThread();
    }

    public boolean isEnabled()
    {
        ScheduledFuture<?> scheduledGossipTask = this.scheduledGossipTask;
        return (scheduledGossipTask != null) && (!scheduledGossipTask.isCancelled());
    }

    @VisibleForTesting
    public void initializeNodeUnsafe(InetAddressAndPort addr, UUID uuid, int generationNbr)
    {
        initializeNodeUnsafe(addr, uuid, MessagingService.current_version, generationNbr);
    }

    @VisibleForTesting
    public void initializeNodeUnsafe(InetAddressAndPort addr, UUID uuid, int netVersion, int generationNbr)
    {
        HeartBeatState hbState = new HeartBeatState(generationNbr);
        EndpointState newState = new EndpointState(hbState);
        newState.markAlive();
        EndpointState oldState = putEndpointStateIfAbsent(addr, newState);
        EndpointState localState = oldState == null ? newState : oldState;

        // always add the version state
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.NET_VERSION, StorageService.instance.valueFactory.networkVersion(netVersion));
        states.put(ApplicationState.HOST_ID, StorageService.instance.valueFactory.hostId(uuid));
        states.put(ApplicationState.RPC_ADDRESS, StorageService.instance.valueFactory.rpcaddress(addr.getAddress()));
        states.put(ApplicationState.INTERNAL_ADDRESS_AND_PORT, StorageService.instance.valueFactory.internalAddressAndPort(addr));
        states.put(ApplicationState.RELEASE_VERSION, StorageService.instance.valueFactory.releaseVersion());
        localState.addApplicationStates(states);
    }

    @VisibleForTesting
    public void injectApplicationState(InetAddressAndPort endpoint, ApplicationState state, VersionedValue value)
    {
        EndpointState localState = endpointStateMap.get(endpoint);
        localState.addApplicationState(state, value);
        localState.maybeSetUpdater(update -> updateNodeInfo(endpoint, update));
        localState.maybeUpdate();
    }

    public long getEndpointDowntime(String address) throws UnknownHostException
    {
        return getEndpointDowntime(InetAddressAndPort.getByName(address));
    }

    public int getCurrentGenerationNumber(String address) throws UnknownHostException
    {
        return getCurrentGenerationNumber(InetAddressAndPort.getByName(address));
    }

    public void addExpireTimeForEndpoint(InetAddressAndPort endpoint, long expireTime)
    {
        if (expireTime == 0L)
        {
            logger.debug("Supplied expire time for {} was 0, not recording", endpoint);
        }
        else
        {
            logger.debug("adding expire time for endpoint : {} ({})", endpoint, expireTime);
            expireTimeEndpointMap.put(endpoint, expireTime);
        }
    }

    public static long computeExpireTime()
    {
        return currentTimeMillis() + aVeryLongTime;
    }

    public Map<String, List<String>> getReleaseVersionsWithPort()
    {
        Map<String, List<String>> results = new HashMap<>();
        Iterable<InetAddressAndPort> allHosts = Iterables.concat(Gossiper.instance.getLiveMembers(), Gossiper.instance.getUnreachableMembers());

        for (InetAddressAndPort host : allHosts)
        {
            CassandraVersion version = getReleaseVersion(host);
            String stringVersion = version == null ? "" : version.toString();
            List<String> hosts = results.get(stringVersion);
            if (hosts == null)
            {
                hosts = new ArrayList<>();
                results.put(stringVersion, hosts);
            }
            hosts.add(host.getHostAddressAndPort());
        }

        return results;
    }

    @Nullable
    public UUID getSchemaVersion(InetAddressAndPort ep)
    {
        EndpointState state = getEndpointStateForEndpoint(ep);
        return state != null ? state.getSchemaVersion() : null;
    }

    /**
     * The schema version the given node gossips, unlike {@link #getSchemaVersion}, which is this node's for every node.
     */
    @Nullable
    public UUID getGossipedSchemaVersion(InetAddressAndPort ep)
    {
        EndpointState state = getEndpointStateForEndpoint(ep);
        VersionedValue schema = state == null ? null : state.getApplicationState(ApplicationState.SCHEMA);
        return schema == null ? null : UUID.fromString(schema.value);
    }

    // TODO: (TM/alexp): we do not need to wait for gossip to settle anymore, since main keys are now coming from TM
    public static void waitToSettle()
    {
        int forceAfter = GOSSIPER_SKIP_WAITING_TO_SETTLE.getInt();
        if (forceAfter == 0)
        {
            return;
        }
        convictJoinedPeers();
        awaitSettled(forceAfter);
    }

    /**
     * Marks the joined peers down until gossip marks them up, without waiting for gossip to settle.
     */
    public static void convictJoinedPeers()
    {
        convictPeers(ClusterMetadata.current().directory.allJoinedEndpoints());
    }

    /**
     * Marks the given peers down until gossip marks them up, without waiting for gossip to settle.
     */
    public static void convictPeers(Collection<InetAddressAndPort> peers)
    {
        if (GOSSIPER_SKIP_WAITING_TO_SETTLE.getInt() == 0)
            return;
        // Previously gossip contained only nodes that were actually in the cluster. Now we
        // initialize gossip with nodes that may be down. If we do not add the initial marker,
        // they will never be marked as up.
        for (InetAddressAndPort peer : peers)
        {
            if (!FBUtilities.getBroadcastAddressAndPort().equals(peer))
            {
                FailureDetector.instance.report(peer);
                FailureDetector.instance.forceConviction(peer);
            }
        }
    }

    /**
     * Waits until the number of endpoints in gossip stops changing, as DataStax 5.0 does after joining the ring,
     * without convicting the peers first.
     */
    public static void waitToSettleAfterJoin()
    {
        int forceAfter = GOSSIPER_SKIP_WAITING_TO_SETTLE.getInt();
        if (forceAfter != 0)
            awaitSettled(forceAfter);
    }

    private static void awaitSettled(int forceAfter)
    {
        final int GOSSIP_SETTLE_MIN_WAIT_MS = CassandraRelevantProperties.GOSSIP_SETTLE_MIN_WAIT_MS.getInt();
        final int GOSSIP_SETTLE_POLL_INTERVAL_MS = CassandraRelevantProperties.GOSSIP_SETTLE_POLL_INTERVAL_MS.getInt();
        final int GOSSIP_SETTLE_POLL_SUCCESSES_REQUIRED = CassandraRelevantProperties.GOSSIP_SETTLE_POLL_SUCCESSES_REQUIRED.getInt();

        logger.info("Waiting for gossip to settle...");
        Uninterruptibles.sleepUninterruptibly(GOSSIP_SETTLE_MIN_WAIT_MS, TimeUnit.MILLISECONDS);
        int totalPolls = 0;
        int numOkay = 0;
        int epSize = Gossiper.instance.getEndpointCount();
        while (numOkay < GOSSIP_SETTLE_POLL_SUCCESSES_REQUIRED)
        {
            Uninterruptibles.sleepUninterruptibly(GOSSIP_SETTLE_POLL_INTERVAL_MS, TimeUnit.MILLISECONDS);
            int currentSize = Gossiper.instance.getEndpointCount();
            totalPolls++;
            if (currentSize == epSize)
            {
                logger.debug("Gossip looks settled. {}", Gossiper.instance.endpointStateMap);
                numOkay++;
            }
            else
            {
                logger.info("Gossip not settled after {} polls.", totalPolls);
                numOkay = 0;
            }
            epSize = currentSize;
            if (forceAfter > 0 && totalPolls > forceAfter)
            {
                logger.warn("Gossip not settled but startup forced by cassandra.skip_wait_for_gossip_to_settle. Gossip total polls: {}",
                            totalPolls);
                break;
            }
        }
        if (totalPolls > GOSSIP_SETTLE_POLL_SUCCESSES_REQUIRED)
            logger.info("Gossip settled after {} extra polls; proceeding", totalPolls - GOSSIP_SETTLE_POLL_SUCCESSES_REQUIRED);
        else
            logger.info("No gossip backlog; proceeding");
    }

    /**
     * Blockingly wait for all other live ring members to have this node's schema version, which they gossip until the
     * metadata service is initialized; it propagates the schema afterwards, and there is nothing to wait for.
     *
     * @param maxWait maximum time to wait for schema agreement
     * @param unit TimeUnit of maxWait
     * @return true if agreement was reached, false if not
     */
    // TODO: (TM/alexp): we do not need to wait for schema convergence for the purpose of view building;
    // we will rely on different mechanisms for propagating mutations correctly
    public boolean waitForSchemaAgreement(long maxWait, TimeUnit unit, BooleanSupplier abortCondition)
    {
        int waited = 0;
        int toWait = 50;

        while (true)
        {
            if (nodesAgreeOnSchema())
                return true;

            if (waited >= unit.toMillis(maxWait) || abortCondition.getAsBoolean())
                return false;

            Uninterruptibles.sleepUninterruptibly(toWait, TimeUnit.MILLISECONDS);
            waited += toWait;
            toWait = Math.min(1000, toWait * 2);
        }
    }

    private boolean nodesAgreeOnSchema()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        if (!GossipSchemaCoordinator.isGossipMode(metadata))
            return true;

        // the version this node gossips is updated only after the build of a new view is submitted
        UUID expectedVersion = metadata.schema.getVersion();
        for (InetAddressAndPort node : getLiveTokenOwners())
        {
            if (node.equals(getBroadcastAddressAndPort()))
                continue;
            // a node that hasn't started to join the ring doesn't get the rows of views, and may not get the schema
            NodeId id = metadata.directory.peerId(node);
            if (id == null || metadata.directory.peerState(id) == NodeState.REGISTERED || metadata.directory.peerState(id) == NodeState.LEFT)
                continue;
            if (!expectedVersion.equals(getGossipedSchemaVersion(node)))
                return false;
        }

        return true;
    }

    @VisibleForTesting
    public void stopShutdownAndWait(long timeout, TimeUnit unit) throws InterruptedException, TimeoutException
    {
        stop();
        ExecutorUtils.shutdownAndWait(timeout, unit, executor);
    }

    public void shutdownAndWait(long timeout, TimeUnit unit) throws InterruptedException, TimeoutException
    {
        ExecutorUtils.shutdownAndWait(timeout, unit, executor);
    }

    @Nullable
    private String getReleaseVersionString(InetAddressAndPort ep)
    {
        EndpointState state = getEndpointStateForEndpoint(ep);
        if (state == null)
            return null;

        VersionedValue value = state.getApplicationState(ApplicationState.RELEASE_VERSION);
        return value == null ? null : value.value;
    }

    @Override
    public boolean getLooseEmptyEnabled()
    {
        return EndpointState.LOOSE_DEF_OF_EMPTY_ENABLED;
    }

    @Override
    public void setLooseEmptyEnabled(boolean enabled)
    {
        logger.info("Setting loose definition of empty to {}", enabled);
        EndpointState.LOOSE_DEF_OF_EMPTY_ENABLED = enabled;
    }

    public void unsafeSetEnabled()
    {
        scheduledGossipTask = new NotScheduledFuture<>();
        firstSynSendAt = 1;
    }

    public void unsafeSendShutdown(InetAddressAndPort to)
    {
        MessagingService.instance().send(shutdownMessage(), to);
    }

    /**
     * A GOSSIP_SHUTDOWN message carrying this node's endpoint state. The verb's serializer ({@link GossipShutdown#serializer})
     * casts the payload to {@link GossipShutdown} on 5.0-family messaging versions, so a message with no payload fails to
     * serialize there and is never delivered. The state is cloned so it can't change between serializedSize and serialize.
     */
    private Message<GossipShutdown> shutdownMessage()
    {
        EndpointState mystate = endpointStateMap.get(getBroadcastAddressAndPort());
        return Message.out(Verb.GOSSIP_SHUTDOWN, new GossipShutdown(new EndpointState(mystate)));
    }

    /**
     * A {@code GOSSIP_DIGEST_ACK2} carrying this node's heartbeat and its own states of version {@code fromVersion} or
     * later: a peer applies them without a gossip round of its own.
     */
    public Message<GossipDigestAck2> ownStatesAck2(int fromVersion)
    {
        InetAddressAndPort self = getBroadcastAddressAndPort();
        // a new EndpointState, which does not change between serializedSize and serialize
        EndpointState states = getStateForVersionBiggerThan(self, fromVersion - 1);
        if (states == null)
            throw new IllegalStateException("No local gossip state of version " + fromVersion + " or later");
        return Message.out(Verb.GOSSIP_DIGEST_ACK2, new GossipDigestAck2(Collections.singletonMap(self, states)));
    }

    public void unsafeSendLocalEndpointStateTo(InetAddressAndPort ep)
    {
        /* Update the local heartbeat counter. */
        EndpointState epState = endpointStateMap.get(getBroadcastAddressAndPort());
        if (epState == null)
            throw new IllegalStateException();

        GossipDigestAck2 digestAck2Message = new GossipDigestAck2(Collections.singletonMap(getBroadcastAddressAndPort(), epState));
        Message<GossipDigestAck2> message = Message.out(Verb.GOSSIP_DIGEST_ACK2, digestAck2Message);
        MessagingService.instance().send(message, ep);
    }

    public void unsafeBroadcastLeftStatus(InetAddressAndPort left,
                                          Collection<Token> tokens,
                                          Iterable<InetAddressAndPort> sendTo)
    {
        runInGossipStageBlocking(() -> {
            EndpointState epState = endpointStateMap.get(left);
            if (epState == null)
            {
                logger.info("No gossip state for node {}", left);
                return;
            }

            NodeState state = ClusterMetadata.current().directory.peerState(left);
            if (state != NodeState.LEFT)
            {
                logger.info("Node Status for {} is not LEFT ({})", left, state);
                return;
            }

            EndpointState toSend = new EndpointState(epState);
            toSend.forceNewerGenerationUnsafe();
            toSend.markDead();
            VersionedValue value = StorageService.instance.valueFactory.left(tokens, computeExpireTime());
            toSend.addApplicationState(ApplicationState.STATUS_WITH_PORT, value);
            GossipDigestAck2 payload = new GossipDigestAck2(Collections.singletonMap(left, toSend));
            logger.info("Sending app state with status {} to {}", value.value, sendTo);
            for (InetAddressAndPort ep : sendTo)
            {
                Message<GossipDigestAck2> message = Message.out(Verb.GOSSIP_DIGEST_ACK2, payload);
                MessagingService.instance().send(message, ep);
            }
        });
    }

    /**
     * @param keepsNodeInfo whether a new endpoint state gets the updater of its node information, which writes the
     *                      peers tables: in gossip mode, where nothing else writes them
     */
    private void unsafeUpdateEpStates(InetAddressAndPort endpoint, EndpointState epstate, boolean keepsNodeInfo)
    {
        checkProperThreadForStateMutation();
        assert !endpoint.equals(getBroadcastAddressAndPort()) || epstate.getHeartBeatState().getGeneration() > 0 :
        String.format("We should not update epstates with generation = 0 for the local host " +
                      "(endpoint: %s, broadcast: %s, generation: %s)",
                      endpoint, getBroadcastAddressAndPort(), epstate.getHeartBeatState().getGeneration());
        EndpointState old = endpointStateMap.get(endpoint);
        if (old == null && keepsNodeInfo)
            putEndpointState(endpoint, epstate);
        else if (old == null)
            endpointStateMap.put(endpoint, epstate);
        else
            old.addApplicationStates(epstate.states());

        if (!getBroadcastAddressAndPort().equals(endpoint))
        {
            // don't consider it a major state change if the generation is 0 - this means we have only added it locally for a remote node
            if (epstate.getHeartBeatState().getGeneration() > 0 &&
                (old == null || old.getHeartBeatState().getGeneration() < epstate.getHeartBeatState().getGeneration()))
                handleMajorStateChange(endpoint, epstate);
        }
    }


    /**
     * Basic idea is that we can't ever bump the generation or version for a remote node
     *
     * If the remote node is not yet known, set generation and version to 0 to make sure that we don't overwrite
     * any state generated by the remote node itself
     *
     * If the remote node is known, keep the remote generation and version and just update the versioned value in
     * place, this makes sure that if the remote node changed, those values will override anything we have here.
     */
    public void mergeNodeToGossip(NodeId nodeId, ClusterMetadata metadata)
    {
        mergeNodeToGossip(nodeId, metadata, metadata.tokenMap.tokens(nodeId), false);
    }
    public void mergeNodeToGossip(NodeId nodeId, ClusterMetadata metadata, boolean forceHibernate)
    {
        mergeNodeToGossip(nodeId, metadata, metadata.tokenMap.tokens(nodeId), forceHibernate);
    }
    public void mergeNodeToGossip(NodeId nodeId, ClusterMetadata metadata, Collection<Token> tokens)
    {
        mergeNodeToGossip(nodeId, metadata, tokens, false);
    }

    private void mergeNodeToGossip(NodeId nodeId, ClusterMetadata metadata, Collection<Token> tokens, boolean forceHibernate)
    {
        taskLock.lock();
        try
        {
            if (nodeId == NodeId.UNREGISTERED)
                return;

            boolean isLocal = nodeId.equals(metadata.myNodeId());
            IPartitioner partitioner = metadata.tokenMap.partitioner();
            NodeAddresses addresses = metadata.directory.getNodeAddresses(nodeId);
            Location location = metadata.directory.location(nodeId);
            InetAddressAndPort endpoint = addresses.broadcastAddress;

            VersionedValue.VersionedValueFactory valueFactory = isLocal ? StorageService.instance.valueFactory : new VersionedValue.VersionedValueFactory(partitioner, () -> 0);
            Gossiper.runInGossipStageBlocking(() -> {
                EndpointState epstate = getEndpointStateForEndpoint(endpoint);
                if (epstate == null)
                    epstate = new EndpointState(HeartBeatState.empty());
                Map<ApplicationState, VersionedValue> newStates = new EnumMap<>(ApplicationState.class);
                for (ApplicationState appState : ApplicationState.values())
                {
                    VersionedValue oldValue = epstate.getApplicationState(appState);
                    VersionedValue newValue = null;
                    switch (appState)
                    {
                        case DC:
                            newValue = valueFactory.datacenter(location.datacenter);
                            break;
                        case SCHEMA:
                            newValue = valueFactory.schema(metadata.schema.getVersion());
                            break;
                        case RACK:
                            newValue = valueFactory.rack(location.rack);
                            break;
                        case RELEASE_VERSION:
                            newValue = valueFactory.releaseVersion(metadata.directory.version(nodeId).cassandraVersion.toString());
                            break;
                        case RPC_ADDRESS:
                            // DSE nodes give it to their clients as the native address of this node
                            newValue = valueFactory.rpcaddress((isLocal && DseCompat.enabled() ? addresses.nativeAddress : endpoint).getAddress());
                            break;
                        case HOST_ID:
                            // If still running in gossip mode, meaning the upgrade to TCM isn't fully complete,
                            // continue to gossip the old host id value here, not the node id
                            UUID uuid = ClusterMetadataService.state(metadata) == ClusterMetadataService.State.GOSSIP
                                        ? metadata.directory.hostId(nodeId)
                                        : nodeId.toUUID();
                            newValue = valueFactory.hostId(uuid);
                            break;
                        case TOKENS:
                            if (tokens != null && !tokens.isEmpty())
                                newValue = valueFactory.tokens(tokens);
                            break;
                        case INTERNAL_ADDRESS_AND_PORT:
                            newValue = valueFactory.internalAddressAndPort(addresses.localAddress);
                            break;
                        case NATIVE_ADDRESS_AND_PORT:
                            newValue = valueFactory.nativeaddressAndPort(addresses.nativeAddress);
                            break;
                        case STATUS:
                            // only publish/add STATUS if there are non-upgraded hosts, or a node can roll back to DSE 5.1
                            if (!DseCompat.isDse51() && metadata.directory.versions.values().stream().allMatch(NodeVersion::isUpgraded))
                                break;
                        case STATUS_WITH_PORT:
                            // if StorageService.instance.shouldJoinRing() == false, the node was started with
                            // -Dcassandra.join_ring=false and an operator is yet to manually join via JMX.
                            // In this case, the app state will be set to `hibernate` by StorageService, so
                            // don't set it here as nodeStateToStatus only considers persistent states (e.g.
                            // ones stored in ClusterMetadata), it isn't aware of transient states like hibernate.
                            // forceHibernate can be true when upgrading from pre-tcm versions - if a node is hibernating
                            // we have no state for this in cluster metadata, so we need to explicitly keep that from
                            // the pre-upgrade gossip states
                            if (forceHibernate)
                            {
                                newValue = valueFactory.hibernate(true);
                                break;
                            }

                            if (isLocal && !StorageService.instance.shouldJoinRing())
                                break;

                            // If quarantine has been disabled and we have already seen a LEFT status for a remote peer
                            // which originated from the peer itself or the node which coordinated its removal (and so
                            // has a version > 0), keep it as this is how we ensure the gossip expiry time encoded in
                            // the status string converges across peers.
                            // Should a node leave and then rejoin after resetting its local state (i.e. wipe and
                            // rejoin), it is automatically unregistered which removes all gossip state for it so there
                            // will be no oldValue in that case.
                            //
                            // Note: don't reorder these conditions as isLeft includes a null check
                            if (getQuarantineDisabled() && !isLocal && Gossiper.isLeft(oldValue) && oldValue.version > 0)
                            {
                                logger.debug("Already seen a LEFT status for {} with a non-zero version, " +
                                             "dropping derived value {}", endpoint, newValue);
                                newValue = oldValue;
                            }
                            else
                            {
                                newValue = GossipHelper.nodeStateToStatus(nodeId, metadata, tokens, valueFactory, oldValue);
                                if (Gossiper.isLeft(newValue))
                                    Gossiper.instance.addExpireTimeForEndpoint(endpoint, Gossiper.extractExpireTime(newValue.splitValue()));
                            }
                            break;
                        default:
                            newValue = oldValue;
                    }
                    if (newValue != null)
                    {
                        // note that version needs to be > -1 here, otherwise Gossiper#sendAll on generation change doesn't send it
                        if (!isLocal)
                            newValue = unsafeMakeVersionedValue(newValue.value, oldValue == null ? 0 : oldValue.version);
                        newStates.put(appState, newValue);
                    }
                }
                HeartBeatState heartBeatState = new HeartBeatState(epstate.getHeartBeatState().getGeneration(), isLocal ? VersionGenerator.getNextVersion() : 0);
                EndpointState newepstate = new EndpointState(heartBeatState, newStates);
                unsafeUpdateEpStates(endpoint, newepstate, ClusterMetadataService.state(metadata) == ClusterMetadataService.State.GOSSIP);
                logger.debug("Updated epstates for {}: {}", endpoint, newepstate);
            });
        }
        catch (Exception e)
        {
            logger.warn("Could not merge node {} to gossip", nodeId, e);
        }
        finally
        {
            taskLock.unlock();
        }
    }

    public void triggerRoundWithCMS()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        Set<InetAddressAndPort> cms = metadata.fullCMSMembers();
        if (!cms.contains(getBroadcastAddressAndPort()))
        {
            logger.debug("Triggering gossip round with CMS {}", metadata.epoch);
            final List<GossipDigest> gDigests = new ArrayList<>();
            Gossiper.instance.makeGossipDigest(gDigests);
            GossipDigestSyn digestSynMessage = new GossipDigestSyn(getClusterName(),
                                                                   getPartitionerName(),
                                                                   ClusterMetadata.current().metadataIdentifier,
                                                                   gDigests);
            Message<GossipDigestSyn> message = Message.out(GOSSIP_DIGEST_SYN, digestSynMessage);
            sendGossip(message, cms);
        }
    }

    @Override
    public boolean getQuarantineDisabled()
    {
        return DatabaseDescriptor.getGossipQuarantineDisabled();
    }

    @Override
    public void setQuarantineDisabled(boolean enabled)
    {
        logger.info("Setting gossip_quarantine_disabled: {}", enabled);
        DatabaseDescriptor.setGossipQuarantineDisabled(enabled);
    }

    /**
     * Writes the node information gossip has for an endpoint. The local host id stays the one the node was given when
     * it registered or the metadata service was initialized, whatever gossip has for the node at its address.
     */
    private static void updateNodeInfo(InetAddressAndPort endpoint, UnaryOperator<NodeInfo<?>> update)
    {
        if (endpoint.equals(getBroadcastAddressAndPort()))
        {
            Nodes.local().update(info -> {
                UUID hostId = info.getHostId();
                return ((LocalInfo) update.apply(info)).setHostId(hostId);
            }, false);
        }
        else if (!hasLeft(endpoint))
        {
            Nodes.updateLocalOrPeer(endpoint, update, false);
        }
    }

    /**
     * Whether the cluster metadata has the peer at the given address as one that left. Gossip keeps announcing such a
     * peer for a while, and must not add it back to Nodes.
     */
    private static boolean hasLeft(InetAddressAndPort endpoint)
    {
        ClusterMetadata metadata = ClusterMetadata.currentNullable();
        if (metadata == null)
            return false;
        NodeId nodeId = metadata.directory.peerId(endpoint);
        return nodeId != null && metadata.directory.peerState(nodeId) == NodeState.LEFT;
    }

    /**
     * Adds the state of a peer learnt before gossip starts, as in the shadow round, with the updater of its node
     * information, which writes the peers tables. A peer that isn't alive is unreachable from then on.
     */
    public void addPeerStateBeforeStart(InetAddressAndPort endpoint, @Nonnull EndpointState state)
    {
        checkProperThreadForStateMutation();
        putEndpointState(endpoint, state);
        if (!state.isAlive())
            silentlyMarkDead(endpoint, state);
    }

    private EndpointState putEndpointState(InetAddressAndPort endpoint, @Nonnull EndpointState state)
    {
        state.maybeSetUpdater(update -> updateNodeInfo(endpoint, update));

        EndpointState prev = endpointStateMap.put(endpoint, state);
        if (prev != null && prev != state)
            prev.maybeRemoveUpdater();

        state.maybeUpdate();

        return prev;
    }

    private EndpointState putEndpointStateIfAbsent(InetAddressAndPort endpoint, @Nonnull EndpointState state)
    {
        state.maybeSetUpdater(update -> updateNodeInfo(endpoint, update));

        EndpointState prev = endpointStateMap.putIfAbsent(endpoint, state);

        if (prev != null && prev != state)
            state.maybeRemoveUpdater();
        else
            state.maybeUpdate();

        return prev;
    }

    private EndpointState removeEndpointState(InetAddressAndPort endpoint)
    {
        EndpointState removedState = endpointStateMap.remove(endpoint);
        if (removedState != null)
            removedState.maybeRemoveUpdater();
        return removedState;
    }
}
