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
package org.apache.cassandra.tcm;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.Uninterruptibles;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.NewGossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseDialectVersions;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.MessageDelivery;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.nodes.CC4UpgradeNodesPersistence;
import org.apache.cassandra.nodes.IPeerInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.CassandraDaemon;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.journal.ReplayMarkers;
import org.apache.cassandra.service.accord.topology.AccordTopology;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.discovery.Discovery;
import org.apache.cassandra.tcm.discovery.SurveyRequest;
import org.apache.cassandra.tcm.discovery.SurveyResponse;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.log.LogState;
import org.apache.cassandra.tcm.log.LogStorage;
import org.apache.cassandra.tcm.log.SystemKeyspaceStorage;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.migration.Admission;
import org.apache.cassandra.tcm.migration.CMSInitializationException;
import org.apache.cassandra.tcm.migration.CMSInitializationRequest;
import org.apache.cassandra.tcm.migration.Election;
import org.apache.cassandra.tcm.migration.GossipTopologyDriver;
import org.apache.cassandra.tcm.migration.IncompleteLocalLog;
import org.apache.cassandra.tcm.migration.StartupAdmission;
import org.apache.cassandra.tcm.migration.UpgradeSourceRecord;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.tcm.sequences.BootstrapAndReplace;
import org.apache.cassandra.tcm.sequences.InProgressSequences;
import org.apache.cassandra.tcm.sequences.ReconfigureCMS;
import org.apache.cassandra.tcm.sequences.ReplaceSameAddress;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.tcm.transformations.AccordUnmarkStale;
import org.apache.cassandra.tcm.transformations.PrepareJoin;
import org.apache.cassandra.tcm.transformations.PrepareReplace;
import org.apache.cassandra.tcm.transformations.UnsafeJoin;
import org.apache.cassandra.tcm.transformations.cms.Initialize;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.tcm.ClusterMetadataService.State.LOCAL;
import static org.apache.cassandra.tcm.ClusterMetadataService.State.REMOTE;
import static org.apache.cassandra.tcm.compatibility.GossipHelper.emptyWithSchemaFromSystemTables;
import static org.apache.cassandra.tcm.compatibility.GossipHelper.fromEndpointStates;
import static org.apache.cassandra.tcm.membership.NodeState.JOINED;
import static org.apache.cassandra.tcm.membership.NodeState.LEFT;
import static org.apache.cassandra.utils.FBUtilities.getBroadcastAddressAndPort;

/**
  * Initialize
  */
 public class Startup
{
    private static final Logger logger = LoggerFactory.getLogger(Startup.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    /**
     * The commit log is replayed before messaging starts if the node has its own cluster metadata. A new node replays it at
     * the end, when it has got the metadata from its peers, and for a start from gossip see
     * {@link #initializeFromGossip(Function, Runnable, Runnable)}.
     *
     * @param prepareReplay runs right before the replay of the commit log
     */
    public static void initialize(Set<InetAddressAndPort> seeds,
                                  Function<Processor, Processor> wrapProcessor,
                                  Runnable prepareReplay,
                                  Runnable initMessaging) throws InterruptedException, ExecutionException, IOException, StartupException
    {
        StartupMode mode = StartupMode.get(seeds);
        // the other modes are admitted once their peers are seen
        boolean hasMetadata = mode != StartupMode.VOTE && mode != StartupMode.UPGRADE;
        if (hasMetadata)
            CC4UpgradeNodesPersistence.archiveIfDue();
        Runnable replayAndInitMessaging = () -> {
            prepareReplay.run();
            CassandraDaemon.replayCommitLog();
            initMessaging.run();
        };
        switch (mode)
        {
            case FIRST_CMS:
                logger.info("Initializing as first CMS node in a new cluster");
                initializeAsNonCmsNode(wrapProcessor);
                initializeAsFirstCMSNode();
                replayAndInitMessaging.run();
                break;
            case NORMAL:
                logger.info("Initializing as non CMS node");
                // note: if this node was a member of the CMS, log replay will put it back into that state
                initializeAsNonCmsNode(wrapProcessor);
                UUID localHostId = SystemKeyspace.getLocalHostId();
                checkMetadataMode(ClusterMetadata.current().directory, DatabaseDescriptor.getStorageCompatibilityMode(), localHostId);
                // If null, this node has not yet registered so there will be more nothing to do here
                if (localHostId == null)
                {
                    replayAndInitMessaging.run();
                }
                else
                {
                    NodeId nodeId = NodeId.fromUUID(localHostId);
                    ClusterMetadata replayed = ClusterMetadata.current();
                    InetAddressAndPort oldAddress = replayed.directory.endpoint(nodeId);
                    InetAddressAndPort newAddress = FBUtilities.getBroadcastAddressAndPort();
                    if (!newAddress.equals(oldAddress) && replayed.directory.commonSerializationVersion.isAtLeast(Version.V9))
                    {
                        // Build temporary mappings for addressing CMS nodes who's addresses have been
                        // changed but not yet committed via the CMS or not yet been enacted locally.
                        ClusterMetadataService.instance().log().pause();
                        replayAndInitMessaging.run();
                        while (initializeCMSLookup(nodeId, replayed) == null)
                        {
                            if (Thread.interrupted())
                                throw new InterruptedException("Interrupted while searching for a majority of the CMS members");
                        }
                        ClusterMetadataService.instance().log().unpause();


                        // the committed change also has this node's version
                        checkApacheNodesHaveV11(localHostId);
                        logger.info("Detected change in local node addresses, committing update to Cluster Metadata Service");
                        Transformation transform = new org.apache.cassandra.tcm.transformations.Startup(nodeId,
                                                                                                        NodeAddresses.current(),
                                                                                                        NodeVersion.current());
                        replayed = ClusterMetadataService.instance().commit(transform);
                        logger.info("Committed local node address changes, current epoch is {}", replayed.epoch.getEpoch());
                        if (replayed.cmsLookup.isActive())
                            logger.info("Pending CMS address changes yet to complete {}", replayed.cmsLookup);
                    }
                    else
                    {
                        // nothing more to do, so just initialize messaging
                        replayAndInitMessaging.run();
                    }
                }
                break;
            case VOTE:
                logger.info("Initializing for discovery");
                initializeAsNonCmsNode(wrapProcessor);
                NewGossiper.instance.setInFirstBootDiscovery(true);
                try
                {
                    initializeForDiscovery(() -> {
                        initMessaging.run();
                        Admission.Admitted admitted;
                        try
                        {
                            admitted = Admission.admit(Admission.admission(), Admission.localState(StartupAdmission.LocalLog.NONE));
                            CC4UpgradeNodesPersistence.archiveIfDue();
                        }
                        catch (StartupException e)
                        {
                            throw new StartupRefusal(e);
                        }
                        if (admitted.decision.outcome == StartupAdmission.Outcome.GOSSIP_JOIN || admitted.decision.outcome == StartupAdmission.Outcome.GOSSIP_FOUND)
                            throw new GossipStart(admitted);
                        return admitted;
                    });
                }
                catch (StartupRefusal e)
                {
                    throw (StartupException) e.getCause();
                }
                catch (GossipStart start)
                {
                    if (start.admitted.decision.outcome == StartupAdmission.Outcome.GOSSIP_FOUND)
                        GossipTopologyDriver.initializeForGossipFound();
                    else
                        GossipTopologyDriver.initializeForGossipJoin(start.admitted.round.states);
                }
                finally
                {
                    NewGossiper.instance.setInFirstBootDiscovery(false);
                }
                break;
            case UPGRADE:
                logger.info("Initializing from gossip");
                initializeFromGossip(wrapProcessor, prepareReplay, initMessaging);
                break;
            case BOOT_WITH_CLUSTERMETADATA:
                String fileName = CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA.getString();
                logger.warn("Initializing with cluster metadata from: {}", fileName);
                reinitializeWithClusterMetadata(fileName, wrapProcessor, replayAndInitMessaging);
                break;
        }
        if (mode == StartupMode.VOTE)
        {
            prepareReplay.run();
            CassandraDaemon.replayCommitLog();
        }
    }

    /**
     * Make this node the _first_ CMS node.
     * <p>
     * (1) Append PreInitialize transformation to local in-memory log.
     * (1a) Once this enacted and the distributed metadata keyspace is initialized, the PreInitialize transformation
     * will be inserted into the log table. This is required since as before this point, the keyspace was not availble
     * or configured with any replication or placements.
     * (2) Commit Initialize transformation, which holds a complete snapshot of metadata as of now.
     * Other nodes in the cluster, if there are any, will receive both of these log entries and enact them locally.
     * <p>
     * This process is applicable for gossip upgrades as well as regular vote-and-startup process.
     */
    public static void initializeAsFirstCMSNode()
    {
        NodeAddresses addresses = NodeAddresses.current();
        Location location = DatabaseDescriptor.getLocator().local();
        ClusterMetadataService cms = ClusterMetadataService.instance();
        cms.log().bootstrap(addresses.broadcastAddress, location.datacenter, cms.logBootstrapCallback());
        ClusterMetadata metadata =  ClusterMetadata.current().forceInitializedState(addresses.broadcastAddress.hashCode(),
                                                                                    addresses,
                                                                                    NodeVersion.current(),
                                                                                    location);
        assert ClusterMetadataService.state(metadata) == LOCAL : String.format("Can't initialize as node hasn't transitioned to CMS state. State: %s.\n%s", ClusterMetadataService.state(),  metadata);
        Initialize initialize = new Initialize(metadata);
        ClusterMetadata initialized = ClusterMetadataService.instance().commit(initialize,
                                                                               m -> { logger.info("INITIALIZE_CMS committed successfully"); return m;},
                                                                               (code, message) -> {
                                                                                   logger.info("INITIALIZE_CMS commit failure: ({}) {}", code, message);
                                                                                   throw new CMSInitializationException();
                                                                               });
        NodeId id = initialized.myNodeId();
        SystemKeyspace.setLocalHostId(id.toUUID());
    }

    public static void initializeAsNonCmsNode(Function<Processor, Processor> wrapProcessor) throws StartupException
    {
        LocalLog.LogSpec logSpec = LocalLog.logSpec()
                                           .withStorage(LogStorage.SystemKeyspace)
                                           .afterReplay(Startup::scrubDataDirectories,
                                                        (metadata) -> StorageService.instance.registerMBeans())
                                           .withDefaultListeners();
        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      wrapProcessor,
                                                                      ClusterMetadataService::state,
                                                                      logSpec));
        ClusterMetadataService.instance().log().ready();
        checkReturningNode(ClusterMetadata.current());
    }

    private static void checkReturningNode(ClusterMetadata metadata) throws StartupException
    {
        // A failed catch-up can leave a local log, so check it on subsequent starts as well.
        UUID hostId = SystemKeyspace.getLocalHostId();
        if (hostId != null && metadata.epoch.isAfter(Epoch.FIRST))
        {
            NodeId previous = metadata.directory.nodeIdFromHostId(hostId);
            if (previous != null && !hostId.equals(previous.toUUID()) && !previous.equals(metadata.myNodeId()))
                throw new StartupException(StartupException.ERR_WRONG_MACHINE_STATE,
                                           "This node was registered at " + metadata.directory.endpoint(previous) +
                                           " when the cluster metadata service was initialized. Start it at that address before changing it");
            if (metadata.myNodeId() != NodeId.UNREGISTERED && metadata.directory.peerState(metadata.myNodeId()) == LEFT
                && SystemKeyspace.bootstrapComplete())
                throw new StartupException(StartupException.ERR_WRONG_MACHINE_STATE,
                                           "This node was removed from the ring. Bootstrap a new node with empty data directories");
        }
        checkLocalHostId(metadata);
    }

    /**
     * Check the committed directory before registering or updating the local version. The advertised minimum
     * can be higher than the version this node would write, which is capped by its own compatibility mode.
     */
    @VisibleForTesting
    public static void checkMetadataMode(Directory directory, StorageCompatibilityMode mode, @Nullable UUID localHostId)
    {
        org.apache.cassandra.tcm.transformations.Startup.checkApacheMetadataVersions(directory);
        int minimum = directory.minSerializationVersion();
        if (mode == StorageCompatibilityMode.CASSANDRA_6 && Version.isAtLeast(minimum, Version.DS_1.asInt()))
            throw new IllegalStateException("The cluster has left CASSANDRA_6 and requires metadata serialization version " +
                                            minimum + ". Start in UPGRADING or NONE");
        if (mode == StorageCompatibilityMode.NONE && !Version.isAtLeast(minimum, Version.DS_1.asInt()))
            throw new IllegalStateException("The cluster still uses Apache Cassandra 6.0 metadata. Start in CASSANDRA_6 " +
                                            "until every node runs DataStax 6.0, then restart all nodes in UPGRADING before NONE. " +
                                            "If every node already runs in UPGRADING or NONE and only this node's log is behind, " +
                                            "restart in UPGRADING to catch up before NONE." +
                                            (localHostId != null ? Admission.APACHE_6_ROLLBACK : ""));
    }

    /**
     * Refuses to start next to an Apache Cassandra 6.0 node that registered a metadata version before V11, before this
     * node registers its own version. That node may have been upgraded while this one was down, so what the local log
     * says is only used if it can't be updated from the CMS.
     */
    public static void checkApacheNodesHaveV11(@Nullable UUID localHostId)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        if (apacheNodeWithoutV11(metadata.directory, localHostId) == null)
            return;

        try
        {
            // a remote fetch has no time limit without an epoch, and a local one has to find the epoch it's given
            Epoch waitFor = ClusterMetadataService.state(metadata) == REMOTE ? metadata.nextEpoch() : null;
            metadata = ClusterMetadataService.instance().processor().fetchLogAndWait(waitFor);
        }
        catch (RuntimeException e)
        {
            logger.warn("Could not update the cluster metadata log before checking the versions of Apache Cassandra 6.0 nodes", e);
        }

        NodeId peer = apacheNodeWithoutV11(metadata.directory, localHostId);
        if (peer == null)
            return;
        NodeVersion version = metadata.directory.version(peer);
        throw new IllegalStateException(String.format("Cannot start node: node %s runs Apache Cassandra %s, whose cluster metadata " +
                                                      "serialization version is V%d. Upgrade it first to an Apache Cassandra 6.0 " +
                                                      "release that has V11, or remove it from the cluster if it can't be started. " +
                                                      "If it already runs such a release, this node couldn't get the current metadata " +
                                                      "log. Start this node again when the members of the cluster metadata service are up",
                                                      metadata.directory.endpoint(peer), version.cassandraVersion, version.serializationVersion));
    }

    /**
     * DataStax builds that share metadata with Apache nodes can have a version before V11 too, and may be upgraded one by
     * one. A node without a version ran a release before 6.0 when the metadata service was initialized without it. It has
     * to be upgraded in any case, which can be to a release that has V11.
     */
    @VisibleForTesting
    @Nullable
    public static NodeId apacheNodeWithoutV11(Directory directory, @Nullable UUID localHostId)
    {
        for (NodeId peer : directory.peerIds())
        {
            NodeVersion version = directory.version(peer);
            boolean isSelf = peer.toUUID().equals(localHostId) || directory.hostId(peer).equals(localHostId);
            boolean isDataStax = Version.dataStaxLevel(version.serializationVersion) > 0 || version.cassandraVersion.hotfix != CassandraVersion.NO_HOTFIX;
            if (isSelf || isDataStax || !version.isUpgraded() || directory.peerState(peer) == LEFT)
                continue;
            if (!Version.isAtLeast(version.serializationVersion, Version.V11.asInt()))
                return peer;
        }
        return null;
    }

    /**
     * Checks the host id in system.local against the node id of the broadcast address in the replayed metadata.
     */
    @VisibleForTesting
    public static void checkLocalHostId(ClusterMetadata metadata)
    {
        NodeId nodeId = metadata.myNodeId();
        UUID currentHostId = SystemKeyspace.getLocalHostId();
        if (nodeId != NodeId.UNREGISTERED && !Objects.equals(nodeId.toUUID(), currentHostId))
        {
            //Returning here if no host id was found in the system.local table means startup will fall
            //through to the path taken by a new node attempting to join the cluster with a broadcast
            //address that is already associated with an existing member. We could choose to report an
            //IP collision here unless StorageService.isReplacingSameAddress() is true, but that would
            //lead to inconsistent messages/logging across multiple restarts as it would be dependent
            //on whether the node had performed catch up from a peer or not.
            if (currentHostId == null)
            {
                logger.debug("No host id set for node {} in system.local", nodeId);
                return;
            }

            // the node applied the initialization of the metadata service, but stopped before it recorded its node id
            if (currentHostId.equals(metadata.directory.hostId(nodeId)))
            {
                logger.info("Updating local host id {} to {}, as the metadata service was initialized", currentHostId, nodeId);
                SystemKeyspace.setLocalHostId(nodeId.toUUID());
                return;
            }

            String error = String.format("NodeId does not match locally set one. Check for the IP address collision: %s vs %s %s.",
                                         currentHostId, nodeId.toUUID(), FBUtilities.getBroadcastAddressAndPort());
            logger.error(error);
            throw new IllegalStateException(error);
        }
    }


    /**
     * If the broadcast address of this node has changed, we must verify the endpoints it knows for
     * the members of the CMS are still reachable and valid. This is necessary for the node to submit
     * a STARTUP transformation which updates its broadcast address in ClusterMetadata.
     *
     * If the node is itself a CMS member, it is also a requirement to be able to contact a
     * majority of the other CMS members in order to perform the serial reads and writes which
     * constitute committing to and fetching from the distributed metadata log.
     *
     * To do this, we use a simple protocol:
     * 1. For each CMS member in our replayed ClusterMetadata, ping the associated broadcast address
     *   to query for id of the node at that address. This determines whether the endpoint still
     *   belongs to that same node (which is/was a CMS member).
     * 2. While we don't have confirmed current addresses for a majority of CMS nodes:
     * 2a. Run discovery to locate as many peer addresses as possible.
     * 2b. Query every discovered endpoint and ask for its node id.
     * If we still don't have confirmed addresses for a majority of CMS members, go to 2a and
     * repeat as peers may themselves still be starting up and so may have become discoverable.
     *
     * This process builds up a mapping of id -> current address for CMS members which can then be
     * used to construct a set of temporary redirects between addresses according to ClusterMetadata
     * and the newly discovered ones.
     *
     * As each CMS node with a changed address goes through the startup process, it will commit its
     * STARTUP transformation and the new broadcast address will be found in ClusterMetadata. A log
     * listener is used to react to these transformations by removing redundant address overrides
     * as they are enacted.
     *
     * @param nodeId derived from the persisted id of this node from the system.peers table
     * @param replayed current ClusterMetadata after replaying the metadata log for startup
     * @return null if no majority of the CMS members was found, as they may be starting too
     */
    private static ClusterMetadata initializeCMSLookup(NodeId nodeId, ClusterMetadata replayed)
    {
        InetAddressAndPort oldAddress = replayed.directory.endpoint(nodeId);
        InetAddressAndPort newAddress = FBUtilities.getBroadcastAddressAndPort();
        if (newAddress.equals(oldAddress))
            return replayed;

        logger.info("Initializing CMS lookup to submit STARTUP containing broadcast address change from {} to {}", oldAddress, newAddress);
        Map<NodeId, InetAddressAndPort> previousCMS = new HashMap<>();
        replayed.fullCMSMemberIds().forEach(id -> previousCMS.put(id, replayed.directory.endpoint(id)));
        Map<NodeId, InetAddressAndPort> confirmedCMS = new HashMap<>();

        Set<InetAddressAndPort> candidates = new HashSet<>(previousCMS.values());
        candidates.add(newAddress);
        candidates.addAll(DatabaseDescriptor.getSeeds());

        // Technically, if this node it not a CMS member it only needs to be able to contact a single peer which is a
        // CMS member to submit its STARTUP transformation. However, if this node is a CMS member, it will need to
        // confirm a majority of the other members in order to form the consensus group with them to commit its own
        // STARTUP. For simplicity we try to confirm a majority of CMS members before proceeding in either case.
        int quorum = (previousCMS.size() / 2) + 1;
        int rounds = DatabaseDescriptor.getDiscoveryRounds();
        long roundTimeNanos = DatabaseDescriptor.getDiscoveryTimeout(TimeUnit.NANOSECONDS) / rounds;
        int currentRound = 0;
        logger.info("Running survey and discovery for CMS nodes {} (quorum = {})", previousCMS, quorum);
        while (confirmedCMS.size() < quorum && currentRound < rounds)
        {
            logger.info("In round {} sending survey to {}", currentRound, candidates);
            SurveyRequest request = new SurveyRequest(replayed.metadataIdentifier);
            Collection<Pair<InetAddressAndPort, SurveyResponse>> surveyed = MessageDelivery.fanoutAndWait(MessagingService.instance(),
                                                                                                          candidates,
                                                                                                          Verb.TCM_DISCOVER_SURVEY_REQ,
                                                                                                          request,
                                                                                                          roundTimeNanos,
                                                                                                          TimeUnit.NANOSECONDS);
            logger.info("Survey of {} discovered {}", candidates, surveyed);
            surveyed.forEach(pair -> {
                SurveyResponse response = pair.right;
                if (response.metadataId == replayed.metadataIdentifier)
                {
                    if (previousCMS.containsKey(response.nodeId))
                    {
                        confirmedCMS.put(response.nodeId, response.broadcastAddress);
                        if (!response.broadcastAddress.equals(pair.left))
                        {
                            // not necessarily anything to be concerned about, but log it anyway
                            logger.debug("Broadcast address in survey response ({}) differs from message sender address ({})",
                                         response, pair.left);
                        }
                    }
                }
                else
                {
                    logger.info("Mismatching metadata id in survey response from {}, ignoring ({}/{})", pair.left, replayed.metadataIdentifier, response.metadataId);
                }
            });

            logger.info("Confirmed CMS members {}", confirmedCMS);
            if (confirmedCMS.size() < quorum || (previousCMS.size() == 1 && confirmedCMS.containsKey(nodeId)))
            {
                // In the single node CMS case we run discovery simply to propagate this node's new address to the rest of
                // the cluster via the seeds & discovery meshing. Otherwise, if every node has a new address the non-CMS
                // members have no way to discover the CMS and it has no way to know the new places to push updates to.
                logger.info("Running discovery round; either CMS quorum was not confirmed or this is the only CMS member");
                Discovery.DiscoveredNodes nodes = Discovery.instance.discover(DatabaseDescriptor.getDiscoveryRounds(), true);
                candidates.addAll(nodes.nodes());
                logger.info("Rediscovery completed, discovered nodes: {}", nodes);
            }
            currentRound++;
        }

        if (confirmedCMS.size() >= quorum)
        {
            logger.info("Identified a quorum of CMS members (found {}, required {}).", confirmedCMS.size(), quorum);
            if (confirmedCMS.values().containsAll(previousCMS.values()))
            {
                logger.info("No endpoint changes found for CMS members");
                return replayed;
            }
            else
            {
                logger.info("Applying temporary address overrides for uncommitted CMS endpoint changes");
                CMSLookup.InitialBuilder builder = CMSLookup.builder(replayed);
                for (NodeId confirmed : confirmedCMS.keySet())
                {
                    InetAddressAndPort prev = previousCMS.get(confirmed);
                    InetAddressAndPort next = confirmedCMS.get(confirmed);
                    if (!next.equals(prev))
                    {
                        logger.info("Added override for {}, ({} -> {})", confirmed, prev, next);
                        builder = builder.withOverride(confirmed, prev, next);
                    }
                }

                if (!builder.hasOverrides())
                {
                    logger.info("No overrides required for CMS members");
                    return replayed;
                }

                if (replayed.initCMSLookup(builder.build()))
                {
                    logger.info("Adding CMS lookup log listener");
                    ClusterMetadataService.instance().log().addListener(new CMSLookup.LogListener());
                    return replayed;
                }
                else
                    throw new RuntimeException("Could not initialize CMS lookup");
            }
        }
        else
        {
            noSpamLogger.warn("Found {} of the {} CMS members that this node needs to change its address from {} to {}: {}. The members " +
                              "in its own metadata log are {}. It keeps searching, as they may still be starting. If they are up, " +
                              "check that the seeds of this node are correct. If most of them have left the cluster since this node " +
                              "was stopped, start it with its old address or replace it.",
                              confirmedCMS.size(), quorum, oldAddress, newAddress, confirmedCMS, previousCMS);
            return null;
        }
    }

    public static void scrubDataDirectories(ClusterMetadata metadata) throws StartupException
    {
        // clean up debris in the rest of the keyspaces
        for (KeyspaceMetadata keyspace : metadata.schema.getKeyspaces())
        {
            // Skip system as we've already cleaned it
            if (keyspace.name.equals(SchemaConstants.SYSTEM_KEYSPACE_NAME) || keyspace.name.equals(SchemaConstants.ACCORD_KEYSPACE_NAME))
                continue;

            for (TableMetadata cfm : keyspace.tablesAndViews())
            {
                ColumnFamilyStore.scrubDataDirectories(cfm);
            }
        }
    }

    public interface AfterReplay
    {
        void accept(ClusterMetadata t) throws StartupException;
    }

    private static StartupRefusal unavailableMetadataService(Admission.Admitted admitted)
    {
        return new StartupRefusal(new StartupException(StartupException.ERR_WRONG_MACHINE_STATE,
                                                       String.format("The cluster metadata service is initialized (seen on %s), but none of its " +
                                                                     "members answered this node's discovery or log fetch requests. Check that this node " +
                                                                     "can reach them and start it again", admitted.metadataServiceMembers())));
    }

    /**
     * Initialization for Discovery.
     *
     * Node will attempt to discover other participants in the cluster by attempting to contact the seeds
     * it is aware of. After discovery, the node with a smallest ip address will move to propose itself as
     * a CMS initiator, and attempt to establish a CMS in via two-phase commit protocol.
     *
     * @param initMessagingAndAdmit starts messaging and admits the node
     */
    public static void initializeForDiscovery(Supplier<Admission.Admitted> initMessagingAndAdmit)
    {
        Admission.Admitted admitted = initMessagingAndAdmit.get();
        logger.debug("Discovering other nodes in the system");
        // A returning node can itself be the only seed. Include the peers that showed it the service.
        boolean catchUp = admitted.decision.outcome == StartupAdmission.Outcome.CATCH_UP;
        if (catchUp)
            admitted.metadataServiceMembers().forEach(Discovery.instance::discovered);
        Discovery.DiscoveredNodes candidates = Discovery.instance.discover();
        if (candidates.kind() == Discovery.DiscoveredNodes.Kind.KNOWN_PEERS)
        {
            // the members of the metadata service its peers showed didn't answer: the vote would start another one
            if (admitted.decision.outcome == StartupAdmission.Outcome.JOIN_CMS || catchUp)
                throw unavailableMetadataService(admitted);
            logger.debug("Got candidates: " + candidates);
            Optional<InetAddressAndPort> option = candidates.nodes().stream().min(InetAddressAndPort::compareTo);
            InetAddressAndPort min;
            if (!option.isPresent())
            {
                if (DatabaseDescriptor.getSeeds().contains(FBUtilities.getBroadcastAddressAndPort()))
                    min = FBUtilities.getBroadcastAddressAndPort();
                else
                    throw new IllegalArgumentException(String.format("Found no candidates during initialization. Check if the seeds are up: %s", DatabaseDescriptor.getSeeds()));
            }
            else
            {
                min = option.get();
            }

             // identify if you need to start the vote
            if (min.equals(FBUtilities.getBroadcastAddressAndPort()) || FBUtilities.getBroadcastAddressAndPort().compareTo(min) < 0)
            {
                Election.instance.nominateSelf(candidates.nodes(),
                                               Collections.singleton(FBUtilities.getBroadcastAddressAndPort()),
                                               ClusterMetadata.current(),
                                               false);
            }
        }

        if (catchUp && !RemoteProcessor.fetchLogForStartup(new RemoteProcessor.CandidateIterator(candidates.nodes(), false),
                                                          ClusterMetadataService.instance().log()))
            throw unavailableMetadataService(admitted);

        while (!ClusterMetadata.current().epoch.isAfter(Epoch.FIRST))
        {
            if (candidates.kind() == Discovery.DiscoveredNodes.Kind.CMS_ONLY)
            {
                RemoteProcessor.fetchLogAndWait(new RemoteProcessor.CandidateIterator(candidates.nodes(), false),
                                                ClusterMetadataService.instance().log());
            }
            else
            {
                CMSInitializationRequest.Initiator initiator = Election.instance.initiator();
                candidates = Discovery.instance.discoverOnce(initiator == null ? null : initiator.endpoint);
            }
            Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
        }

        assert ClusterMetadata.current().epoch.isAfter(Epoch.FIRST);
        checkMetadataMode(ClusterMetadata.current().directory, DatabaseDescriptor.getStorageCompatibilityMode(), SystemKeyspace.getLocalHostId());
        checkApacheNodesHaveV11(SystemKeyspace.getLocalHostId());
        Election.instance.migrated();
    }

    /**
     * This should only be called during startup. The schema tables keep the rows of the release the node upgrades
     * from, those of the distributed system keyspaces included, so that the schema digest agrees with the nodes of that
     * release. The node is admitted on what its peers show before the commit log replay, and again on the stored peers
     * the replay restored before the replay flushes them. A node ignored at initialization catches up with the
     * service after replay. Otherwise, once admitted the node writes its record and gossip generation and
     * sets the cluster metadata, whose tokens give the disk boundaries the replayed tables are flushed at. The peers keep
     * the gossip states they showed.
     * <p>
     * Messaging starts before the replay here, but the node ignores the requests of its peers until its cluster metadata is
     * set. By then the replayed mutations are applied and the uncommitted Paxos state is rebuilt from them.
     */
    public static void initializeFromGossip(Function<Processor, Processor> wrapProcessor, Runnable prepareReplay, Runnable initMessaging) throws StartupException
    {
        checkViewFormats();
        ClusterMetadata emptyFromSystemTables = emptyWithSchemaFromSystemTables();
        LocalLog.LogSpec logSpec = LocalLog.logSpec()
                                           .withInitialState(emptyFromSystemTables)
                                           .afterReplay(Startup::scrubDataDirectories,
                                                        (metadata) -> StorageService.instance.registerMBeans())
                                           .withStorage(LogStorage.SystemKeyspace)
                                           .withDefaultListeners();

        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      wrapProcessor,
                                                                      ClusterMetadataService::state,
                                                                      logSpec));

        CassandraDaemon.verifyDseSchemaAtStartup();
        ClusterMetadataService.instance().log().ready();
        initMessaging.run();

        logger.debug("Starting to initialize ClusterMetadata from gossip");
        StartupAdmission admission = Admission.admission();
        StartupAdmission.LocalState local = Admission.localState(StartupAdmission.LocalLog.NONE);
        Set<InetAddressAndPort> storedPeers = new HashSet<>(SystemKeyspace.loadHostIds().keySet());
        Admission.Admitted beforeReplay = Admission.admit(admission, local);
        // only for an admitted node, as a refused one is started again
        prepareReplay.run();
        CassandraDaemon.beforeCommitLogReplay();
        AtomicReference<Admission.Admitted> catchUp = new AtomicReference<>();
        // Normally the replay flush uses the ring's disk boundaries. An ignored node only learns its
        // tokens after this flush, when it can fetch the initialized directory.
        try
        {
            CommitLog.instance.recoverSegmentsOnDiskWithArchive(ColumnFamilyStore.FlushReason.STARTUP, () -> {
                // refused once the replay has flushed the restored log, which the next start then reads
                if (IncompleteLocalLog.read().log != StartupAdmission.LocalLog.NONE)
                    return;
                try
                {
                    // the replay may have changed the node information, whose peers the shadow round contacts
                    Nodes.getInstance().reload();
                    DseDialectVersions.seedFromSavedPeers(MessagingService.instance().versions);
                    StartupAdmission.LocalState replayed = Admission.localState(StartupAdmission.LocalLog.NONE);
                    Admission.Admitted admitted;
                    if (SystemKeyspace.loadHostIds().keySet().equals(storedPeers))
                        admitted = Admission.reclassify(admission, replayed, beforeReplay);
                    else
                        admitted = Admission.admit(admission, replayed);
                    if (admitted.decision.fromStoredPeers)
                        GossipTopologyDriver.checkStartFromStoredPeers();
                    if (admitted.decision.outcome != StartupAdmission.Outcome.CATCH_UP)
                        DatabaseDescriptor.getStartupChecksConfiguration().verifyLocation();
                    CC4UpgradeNodesPersistence.archiveIfDue();
                    CassandraDaemon.afterCommitLogReplay();
                    if (admitted.decision.outcome == StartupAdmission.Outcome.CATCH_UP)
                        catchUp.set(admitted);
                    else
                        initializeFromAdmission(emptyFromSystemTables, admitted);
                }
                catch (StartupException e)
                {
                    throw new StartupRefusal(e);
                }
            });
        }
        catch (StartupRefusal e)
        {
            throw (StartupException) e.getCause();
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
        checkLocalLogAfterReplay();
        if (catchUp.get() != null)
        {
            // A node ignored during initialization still has its old host id. Fetch the initialized
            // directory before registration so that the original id can be checked against that directory.
            try
            {
                initializeForDiscovery(catchUp::get);
                checkReturningNode(ClusterMetadata.current());
            }
            catch (StartupRefusal e)
            {
                throw (StartupException) e.getCause();
            }
        }
    }

    /**
     * Refuses the start with materialized views in the format of DSE 6.7 and later, which DataStax 5.0 keeps: without
     * their hidden columns this node could neither maintain them nor read their sstables. The start in a DSE mode
     * refuses every view once the schema is loaded.
     */
    private static void checkViewFormats() throws StartupException
    {
        if (DseCompat.enabled())
            return;
        List<String> views = SchemaKeyspace.viewsInDseFormat();
        if (!views.isEmpty())
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       String.format("These materialized views are in the format of DSE 6.7 and later, which this " +
                                                     "release doesn't support: %s. Keep the cluster on DataStax 5.0, or drop " +
                                                     "them there before the upgrade", String.join(", ", views)));
    }

    private static void initializeFromAdmission(ClusterMetadata emptyFromSystemTables, Admission.Admitted admitted)
    {
        if (DatabaseDescriptor.getStorageCompatibilityMode().isBefore(6))
            UpgradeSourceRecord.record(DatabaseDescriptor.getStorageCompatibilityMode());
        int generation = SystemKeyspace.incrementAndGetGeneration();

        Map<InetAddressAndPort, EndpointState> epStates = admitted.decision.fromStoredPeers
                                                          ? GossipHelper.storedEpstate(generation)
                                                          : new HashMap<>(admitted.round.states);
        epStates = DsePeers.withoutIgnoredGossipStates(epStates);
        InetAddressAndPort switchIp = null;
        if (!epStates.containsKey(getBroadcastAddressAndPort()))
        {
            UUID hostId = SystemKeyspace.getLocalHostId();
            for (Map.Entry<InetAddressAndPort, EndpointState> epstate : epStates.entrySet())
            {
                EndpointState state = epstate.getValue();
                VersionedValue gossipHostId = state.getApplicationState(ApplicationState.HOST_ID);
                if (gossipHostId != null && UUID.fromString(gossipHostId.value).equals(hostId))
                {
                    switchIp = epstate.getKey();
                    break;
                }
            }
            if (switchIp != null)
            {
                logger.info("Changing IP in gossip mode from {} to {}", switchIp, getBroadcastAddressAndPort());
                // we simply switch the key to the new ip here to make sure we grab NodeAddresses.current() for
                // this node when constructing the initial ClusterMetadata in GossipHelper#getAddressesFromEndpointState
                epStates.put(getBroadcastAddressAndPort(), epStates.remove(switchIp));
            }
        }

        EndpointState own = epStates.get(getBroadcastAddressAndPort());
        if (own != null && stoppedWhileHibernating(own))
        {
            Collection<Token> tokens = SystemKeyspace.getSavedTokens();
            own = new EndpointState(own);
            own.addApplicationState(ApplicationState.TOKENS, StorageService.instance.valueFactory.tokens(tokens));
            // with join_ring=false it keeps hibernating
            if (StorageService.instance.shouldJoinRing())
                own.addApplicationState(ApplicationState.STATUS_WITH_PORT, StorageService.instance.valueFactory.normal(tokens));
            epStates.put(getBroadcastAddressAndPort(), own);
        }

        logger.debug("Got epStates {}", epStates);
        ClusterMetadata initial = fromEndpointStates(emptyFromSystemTables.schema, epStates);
        logger.info("Created initial ClusterMetadata {}", initial.conciseToString());
        ClusterMetadataService.instance().setFromGossip(initial);
        // disk boundaries computed since the tables were opened, by a flush during the replay for example, don't have the
        // tokens, and setting the metadata from gossip doesn't notify the listeners that invalidate them
        StorageService.instance.invalidateLocalRanges();
        populateGossip(initial, epStates, switchIp);
        Gossiper.instance.maybeInitializeLocalState(generation);
        NodeId self = initial.directory.peerId(getBroadcastAddressAndPort());
        if (self != null)
            Gossiper.instance.mergeNodeToGossip(self, initial, Gossiper.isHibernate(epStates.get(getBroadcastAddressAndPort())));
    }

    /**
     * Whether the peers have this node, a member of the ring, hibernating from an earlier start, maybe without its tokens,
     * as a DSE node restarts: nothing would end the hibernation later. Not a replacement at the same address that hasn't
     * streamed all its data, which has to be replaced again.
     */
    private static boolean stoppedWhileHibernating(EndpointState own)
    {
        VersionedValue hostId = own.getApplicationState(ApplicationState.HOST_ID);
        return Gossiper.isHibernate(own)
               && SystemKeyspace.bootstrapComplete()
               && !SystemKeyspace.getSavedTokens().isEmpty()
               && hostId != null && UUID.fromString(hostId.value).equals(SystemKeyspace.getLocalHostId());
    }

    /**
     * Gives gossip, cleared first, the peers' states that the cluster metadata was derived from, transitional ones
     * included, as the peers showed them; a peer that isn't alive by its state is marked dead, and the members' states
     * write their peers rows again, keeping the datacenter, rack and tokens of the stored row that the derivation
     * completed a member's state from. Endpoints with the states of a node that the metadata leaves out, as replaced or
     * stale nodes, are quarantined, and so is this node's old address. The peers given a state are then marked down,
     * before gossip starts, until gossip marks them up, as DataStax 5.0 learns its peers through gossip after its shadow
     * round.
     */
    public static void populateGossip(ClusterMetadata initial, Map<InetAddressAndPort, EndpointState> epStates, @Nullable InetAddressAndPort switchIp)
    {
        Map<InetAddressAndPort, IPeerInfo> stored = new HashMap<>();
        Nodes.peers().get().forEach(peer -> stored.put(peer.getPeerAddressAndPort(), peer));
        if (DseCompat.isDse51())
            Gossiper.instance.clearStatesUnsafe();
        else
            Gossiper.instance.clearUnsafe();
        List<InetAddressAndPort> installed = new ArrayList<>();
        Gossiper.runInGossipStageBlocking(() -> {
            if (switchIp != null)
                Gossiper.instance.removeEndpoint(switchIp);
            for (Map.Entry<InetAddressAndPort, EndpointState> entry : epStates.entrySet())
            {
                InetAddressAndPort endpoint = entry.getKey();
                if (endpoint.equals(getBroadcastAddressAndPort()))
                    continue;
                if (initial.directory.peerId(endpoint) == null && GossipHelper.hasNodeStates(entry.getValue()))
                {
                    Gossiper.instance.removeEndpoint(endpoint);
                    continue;
                }
                EndpointState state = new EndpointState(entry.getValue());
                if (Gossiper.instance.isDeadState(state) || Gossiper.isShutdown(state))
                    state.markDead();
                NodeId id = initial.directory.peerId(endpoint);
                if (id != null && initial.directory.peerState(id) != LEFT)
                {
                    Gossiper.instance.addPeerStateBeforeStart(endpoint, state);
                    keepStoredLocation(endpoint, state, stored.get(endpoint));
                }
                else
                {
                    Gossiper.instance.endpointStateMap.put(endpoint, state);
                }
                installed.add(endpoint);
            }
        });
        if (DseCompat.isDse51())
            saveStoredPeers(initial, epStates, stored.values(), switchIp);
        Gossiper.convictPeers(installed);
    }

    /**
     * In {@code DSE_5_1} the stored peers aren't deleted before the members are written: DSE 5.1 reads
     * {@code system.peers} after a rollback, and a start that is interrupted has to find them. Once every peer is
     * written to both tables, deletes those gossip shows as gone or at another address, this node's own addresses, and
     * the rows of {@code peers_v2} from an upgrade before a rollback.
     */
    private static void saveStoredPeers(ClusterMetadata initial, Map<InetAddressAndPort, EndpointState> epStates, Collection<IPeerInfo> stored, @Nullable InetAddressAndPort switchIp)
    {
        Nodes.peers().forcePersist();
        for (IPeerInfo peer : stored)
        {
            InetAddressAndPort endpoint = peer.getPeerAddressAndPort();
            if (endpoint.equals(getBroadcastAddressAndPort()) || endpoint.equals(switchIp) || isGone(initial, epStates.get(endpoint), peer))
                Nodes.peers().remove(endpoint, true, true);
        }
        for (UntypedResultSet.Row row : QueryProcessor.executeInternal("SELECT peer, peer_port FROM system." + SystemKeyspace.PEERS_V2))
        {
            InetAddressAndPort endpoint = InetAddressAndPort.getByAddressOverrideDefaults(row.getInetAddress("peer"), row.getInt("peer_port"));
            if (Nodes.peers().get(endpoint) == null)
                Nodes.peers().remove(endpoint, true, true, true);
        }
    }

    /** Whether the stored peer left the ring, was replaced or has another address; one gossip doesn't know may be down. */
    private static boolean isGone(ClusterMetadata initial, @Nullable EndpointState shown, IPeerInfo peer)
    {
        NodeId id = initial.directory.peerId(peer.getPeerAddressAndPort());
        if (id != null && initial.directory.peerState(id) != LEFT)
            return false;
        if (peer.getHostId() != null && initial.directory.nodeIdFromHostId(peer.getHostId()) != null)
            return true;
        if (shown == null)
            return false;
        VersionedValue hostId = shown.getApplicationState(ApplicationState.HOST_ID);
        return GossipHelper.hasNodeStates(shown)
               || DsePeers.hasLeftTheRing(shown) && (peer.getHostId() == null || hostId != null && hostId.value.equals(peer.getHostId().toString()));
    }

    private static void keepStoredLocation(InetAddressAndPort endpoint, EndpointState state, @Nullable IPeerInfo row)
    {
        VersionedValue hostId = state.getApplicationState(ApplicationState.HOST_ID);
        if (row == null || hostId == null || !hostId.value.equals(String.valueOf(row.getHostId())))
            return;
        boolean dc = state.getApplicationState(ApplicationState.DC) == null && row.getDataCenter() != null;
        boolean rack = state.getApplicationState(ApplicationState.RACK) == null && row.getRack() != null;
        boolean tokens = state.getApplicationState(ApplicationState.TOKENS) == null && row.getTokens() != null && !row.getTokens().isEmpty();
        if (dc || rack || tokens)
            Nodes.peers().update(endpoint, info -> {
                if (dc)
                    info.setDataCenter(row.getDataCenter());
                if (rack)
                    info.setRack(row.getRack());
                if (tokens)
                    info.setTokens(row.getTokens());
                return info;
            });
    }

    /**
     * Stops a start without a local metadata log if the commit log replay restored entries of one, as from an
     * initialization of the metadata service whose first entry wasn't flushed. The replay has flushed them, so the next
     * start reads them.
     */
    private static void checkLocalLogAfterReplay() throws StartupException
    {
        IncompleteLocalLog.Contents replayed = IncompleteLocalLog.read();
        if (replayed.log == StartupAdmission.LocalLog.INCOMPLETE)
            throw new StartupException(StartupException.ERR_WRONG_DISK_STATE, IncompleteLocalLog.refusal(replayed));
        if (replayed.log == StartupAdmission.LocalLog.COMPLETE)
            throw new StartupException(StartupException.ERR_WRONG_DISK_STATE,
                                       "The commit log replay restored the local cluster metadata log, which this start read without it; " +
                                       (DatabaseDescriptor.getStorageCompatibilityMode().isBefore(6)
                                        ? "start the node again with storage_compatibility_mode: NONE"
                                        : "start the node again") + ", and it starts from the restored log");
    }

    /**
     * Accord needs consecutive epochs, but the epoch of a dump is later than any that the nodes have had.
     */
    private static void maybeWarnAboutAccordState(ClusterMetadata metadata)
    {
        if (metadata.schema.hasAccordKeyspaces())
            logger.warn("The cluster has Accord tables. After this start, Accord doesn't follow changes of the schema and the topology " +
                        "until its state is removed on all nodes, and data can be lost. Don't change the topology or create Accord tables " +
                        "before that. Keep the state for now, as {} can have the only copy of writes. See \"Recovery of the cluster " +
                        "metadata\" in the documentation on operating Accord for the steps.", DatabaseDescriptor.getAccordJournalDirectory());
    }

    /**
     * The local log is replayed on top of the dump, and transactions in the journal of Accord can only be replayed with their tables.
     */
    private static void checkReplacesLocalMetadata(ClusterMetadata metadata)
    {
        // the stub that is installed here has no snapshots
        LogState local = new SystemKeyspaceStorage(MetadataSnapshots.SystemKeyspaceMetadataSnapshots::new).getPersistedLogState();
        if (local.isEmpty())
            return;

        if (local.latestEpoch().isAfter(metadata.epoch))
            throw new IllegalStateException(String.format("The epoch %d of the cluster metadata in the file is earlier than the epoch %d of this node. " +
                                                          "If the node has already been started with the file, remove -D%s from its options. " +
                                                          "Otherwise write a new file with nodetool cms dump on the node with the highest epoch.",
                                                          metadata.epoch.getEpoch(), local.latestEpoch().getEpoch(),
                                                          CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA.getKey()));

        // there is no journal to replay if the state of Accord has been removed
        if (!DatabaseDescriptor.getAccordTransactionsEnabled() || !ReplayMarkers.startMarker().exists())
            return;

        List<String> missing = new ArrayList<>();
        for (KeyspaceMetadata keyspace : local.flatten().baseState.schema.getKeyspaces())
        {
            for (TableMetadata table : keyspace.tables)
            {
                if (table.requiresAccordSupport() && metadata.schema.getTableMetadata(table.id) == null)
                    missing.add(table + " (" + table.id + ')');
            }
        }
        if (!missing.isEmpty())
            throw new IllegalStateException(String.format("The cluster metadata in the file lacks the Accord tables %s of this node. The node " +
                                                          "would lose them, and its Accord journal can need them. If they were dropped, make the node that has written the file the member of " +
                                                          "the CMS instead of this one. Otherwise write a new file with nodetool cms dump on the node with the highest epoch.",
                                                          missing));
    }

    public static void reinitializeWithClusterMetadata(String fileName, Function<Processor, Processor> wrapProcessor, Runnable initMessaging) throws IOException, StartupException
    {
        ClusterMetadata prev = ClusterMetadata.currentNullable();
        // First set a minimal ClusterMetadata as some deserialization depends
        // on ClusterMetadata.current() to access the partitioner
        StubClusterMetadataService initial = StubClusterMetadataService.forClientTools();
        ClusterMetadataService.unsetInstance();
        StubClusterMetadataService.setInstance(initial);

        ClusterMetadata metadata = ClusterMetadataService.deserializeClusterMetadata(fileName);
        // if the partitioners are mismatching, we probably won't even get this far
        if (metadata.partitioner != DatabaseDescriptor.getPartitioner())
            throw new IllegalStateException(String.format("When reinitializing with cluster metadata, the same " +
                                                          "partitioner must be used. Configured: %s, Serialized: %s",
                                                          DatabaseDescriptor.getPartitioner().getClass().getCanonicalName(),
                                                          metadata.partitioner.getClass().getCanonicalName()));

        if (!metadata.isCMSMember())
            throw new IllegalStateException("When reinitializing with cluster metadata, we must be in the CMS");

        checkReplacesLocalMetadata(metadata);
        maybeWarnAboutAccordState(metadata);

        metadata = metadata.forceEpoch(metadata.epoch.nextEpoch());
        ClusterMetadataService.unsetInstance();
        LocalLog.LogSpec logSpec = LocalLog.logSpec()
                                           .afterReplay(Startup::scrubDataDirectories,
                                                        (_metadata) -> StorageService.instance.registerMBeans())
                                           .withPreviousState(prev)
                                           .withInitialState(metadata)
                                           .withStorage(LogStorage.SystemKeyspace)
                                           .withDefaultListeners()
                                           .isReset(true);

        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      wrapProcessor,
                                                                      ClusterMetadataService::state,
                                                                      logSpec));

        ClusterMetadataService.instance().log().ready();
        initMessaging.run();
        ClusterMetadataService.instance().forceSnapshot(metadata.forceEpoch(metadata.nextEpoch()));
        ClusterMetadataService.instance().triggerSnapshot();
        CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA.reset();
        assert ClusterMetadataService.state() == LOCAL;
        assert ClusterMetadataService.instance() != initial : "Aborting startup as temporary metadata service is still active";
    }

    public static void validateReplacement(InetAddressAndPort replaceAddress)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        Directory directory = metadata.directory;
        NodeId replaced = directory.peerId(replaceAddress);
        if (replaced == null || directory.peerState(replaced) != JOINED)
            throw new RuntimeException(String.format("Cannot replace node %s which is not currently joined", replaceAddress));

        // the registration through gossip is too late for this check, because by then the other nodes have dropped a node
        // that this one replaces at the same address
        if (GossipTopologyDriver.routes())
            DatabaseDescriptor.getInitialLocationProvider().validate(metadata);

        // with the metadata log, a node at the same address keeps the location of the old one
        boolean sameAddress = replaceAddress.equals(getBroadcastAddressAndPort());
        if (sameAddress && !GossipTopologyDriver.routes())
            return;

        MultiStepOperation<?> sequence = metadata.inProgressSequences.get(metadata.myNodeId());
        if (sequence instanceof BootstrapAndReplace && ((BootstrapAndReplace) sequence).startReplace.replaced().equals(replaced))
            return;

        Location previous = directory.location(replaced);
        Location local = sameAddress ? DatabaseDescriptor.getInitialLocationProvider().initialLocation()
                                     : DatabaseDescriptor.getLocator().local();
        if (previous.equals(local))
            return;

        if (sameAddress)
            throw new ConfigurationException(String.format("Cannot replace %s in datacenter %s and rack %s with a node at the same address in datacenter %s and rack %s, " +
                                                           "as other nodes can become replicas without the expected data. " +
                                                           "Correct the datacenter and rack of this node and clear its data and metadata directories.",
                                                           replaceAddress, previous.datacenter, previous.rack, local.datacenter, local.rack));

        if (!CassandraRelevantProperties.ALLOW_UNSAFE_REPLACE.getBoolean())
            throw new ConfigurationException(String.format("Cannot replace %s in datacenter %s and rack %s with a node in datacenter %s and rack %s. " +
                                                           "Replacement fails if other nodes have to take over ranges. " +
                                                           "Restart with the same datacenter and rack as the old node, or remove it and bootstrap the new node. " +
                                                           "Restart with -D%s=true only if no other node gains ranges.",
                                                           replaceAddress, previous.datacenter, previous.rack, local.datacenter, local.rack,
                                                           CassandraRelevantProperties.ALLOW_UNSAFE_REPLACE.getKey()));

        logger.warn("Replacing {} in datacenter {} and rack {} with a node in datacenter {} and rack {}. " +
                    "Replacement fails if other nodes have to take over ranges.",
                    replaceAddress, previous.datacenter, previous.rack, local.datacenter, local.rack);
    }

    public static void startup(boolean finishJoiningRing, boolean shouldBootstrap, boolean isReplacing)
    {
        startup(() -> getInitialTransformation(finishJoiningRing, shouldBootstrap, isReplacing), finishJoiningRing, shouldBootstrap, isReplacing);
    }

    /**
     * Cassandra startup process:
     *   * assume that startup could have been interrupted at any point in time, and attempt to finish any in-process
     *     sequences
     *   * after finishing an existing in-progress sequence, if any, we should jump to JOINED
     *   * otherwise, we assume a fresh setup, in which case we grab a startup sequence (Join or Replace), and try to
     *     bootstrap
     *
     * @param initialTransformation supplier of the Transformation which initiates the startup sequence
     * @param finishJoiningRing if false, node is left in a survey mode, which means it will receive writes in all cases
     *                          except if it is replacing the node with same address
     * @param shouldBootstrap if true, bootstrap streaming will be executed
     * @param isReplacing true, if the node is replacing some other node (with same or different address).
     */
    public static void startup(Supplier<Transformation> initialTransformation, boolean finishJoiningRing, boolean shouldBootstrap, boolean isReplacing)
    {
        if (GossipTopologyDriver.routes() && GossipTopologyDriver.startup(finishJoiningRing, shouldBootstrap, isReplacing))
            return;
        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId self = metadata.myNodeId();

        // finish in-progress sequences first
        InProgressSequences.finishInProgressSequences(self, true);
        metadata = ClusterMetadata.current();

        NodeState startingstate = metadata.directory.peerState(self);
        switch (startingstate)
        {
            case REGISTERED:
            case LEFT:
                AccordTopology.awaitCaughtUpForTopologyChange(metadata);
                metadata = ClusterMetadata.current();
                if (isReplacing)
                    ReconfigureCMS.maybeReconfigureCMS(metadata, DatabaseDescriptor.getReplaceAddress());

                Transformation transformation = initialTransformation.get();
                // a node that left was marked stale for Accord, and can return with the same id
                if (metadata.accordNodeInfos.stale().contains(AccordTopology.tcmIdToAccord(self)))
                    ClusterMetadataService.instance().commit(new AccordUnmarkStale(Collections.singleton(self)));

                // if this throws startup is aborted and operator needs to restart, in that case the IPS is resumed if
                // it was successfully committed
                ClusterMetadataService.instance().commit(transformation);
                // When Accord starts up it needs to check for any historic epochs that it needs to know about (in order
                // to handle pending transactions), in order to know what nodes to check with it needs to know what the
                // settled placement is (so it knows what peers to reach out to).
                InProgressSequences.finishInProgressSequences(self, true); // potentially finish the MSO committed above
                metadata = ClusterMetadata.current();

                if (metadata.directory.peerState(self) == JOINED)
                    SystemKeyspace.setBootstrapState(SystemKeyspace.BootstrapState.COMPLETED);
                else
                {
                    StorageService.instance.markBootstrapFailed();
                    logger.info("Did not finish joining the ring; node state is {}, bootstrap state is {}",
                                metadata.directory.peerState(self),
                                SystemKeyspace.getBootstrapState());
                    break;
                }
            case JOINED:
                if (StorageService.instance.isReplacing() && StorageService.isReplacingSameAddress())
                {
                    if (DatabaseDescriptor.getAccordTransactionsEnabled())
                    {
                        // TODO (required): we need to support a mode that changes the NodeId when replacing the same address for accord transaction safety
                        throw new IllegalStateException("Cannot replace same address when accord transactions are enabled.");
                    }

                    SystemKeyspace.setLocalHostId(self.toUUID());
                    ReplaceSameAddress.streamData(self, metadata, shouldBootstrap, finishJoiningRing);
                }

                MultiStepOperation<?> sequence = metadata.inProgressSequences.get(self);
                if (sequence != null && InProgressSequences.isLeave(sequence))
                {
                    // the state is LEAVING only once the first step has been executed
                    logger.info("Node is currently being decommissioned, resume with `nodetool decommission`");
                    StorageService.instance.markDecommissionFailed();
                    break;
                }

                // JOINED appears before BOOTSTRAPPING & BOOT_REPLACE so we can fall
                // through when we start as REGISTERED/LEFT and complete a full startup
                logger.info("{}", StorageService.Mode.NORMAL);

                // the node is only LEAVING after the first step
                MultiStepOperation<?> inProgress = metadata.inProgressSequences.get(self);
                if (inProgress != null && InProgressSequences.isLeave(inProgress))
                {
                    logger.info("The decommission of this node has not finished, resume with `nodetool decommission` or abort with `nodetool abortdecommission`");
                    StorageService.instance.markDecommissionFailed();
                }
                break;
            case BOOTSTRAPPING:
            case BOOT_REPLACING:
                if (finishJoiningRing)
                {
                    throw new IllegalStateException("Expected to complete startup sequence, but did not. " +
                                                    "Can't proceed from the state " + metadata.directory.peerState(self));
                }
                break;
            case LEAVING:
                logger.info("Node is currently being decommissioned, resume with `nodetool decommission`");
                StorageService.instance.markDecommissionFailed();
                break;
            case MOVING:
                logger.info("Node is currently moving, resume with nodetool move --resume or abort with nodetool abortmove");
                StorageService.instance.markMoveFailed();
                break;
            default:
                throw new IllegalStateException("Can't proceed from the state " + metadata.directory.peerState(self));
        }
    }

    /**
     * Returns:
     *   * {@link PrepareReplace}, the first step of the multi-step replacement process sequence, if {@param finishJoiningRing} is true
     *   * {@link UnsafeJoin}, a single-step join transformation, if {@param shouldBootstrap} is set to false, and the node is not
     *     in a write survey mode (in other words {@param finishJoiningRing} is true. This mode is mostly used for testing, but can
     *     also be used to quickly set up a fresh cluster.
     *   * and {@link PrepareJoin}, the first step of the multi-step join process, otherwise.
     */
    private static Transformation getInitialTransformation(boolean finishJoiningRing, boolean shouldBootstrap, boolean isReplacing)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        if (isReplacing)
        {
            InetAddressAndPort replacingEndpoint = DatabaseDescriptor.getReplaceAddress();
            if (FailureDetector.instance.isAlive(replacingEndpoint))
            {
                logger.error("Unable to replace live node {})", replacingEndpoint);
                throw new UnsupportedOperationException("Cannot replace a live node... ");
            }

            NodeId replaced = ClusterMetadata.current().directory.peerId(replacingEndpoint);

            return new PrepareReplace(replaced,
                                      metadata.myNodeId(),
                                      ClusterMetadataService.instance().placementProvider(),
                                      finishJoiningRing,
                                      shouldBootstrap);
        }
        else if (finishJoiningRing && !shouldBootstrap)
        {
            return new UnsafeJoin(metadata.myNodeId(),
                                  new HashSet<>(BootStrapper.getBootstrapTokens(ClusterMetadata.current(), getBroadcastAddressAndPort())),
                                  ClusterMetadataService.instance().placementProvider());
        }
        else
        {
            return new PrepareJoin(metadata.myNodeId(),
                                   new HashSet<>(BootStrapper.getBootstrapTokens(ClusterMetadata.current(), getBroadcastAddressAndPort())),
                                   ClusterMetadataService.instance().placementProvider(),
                                   finishJoiningRing,
                                   shouldBootstrap);
        }
    }

    /** Carries a refused start out of the messaging initializer that admits a new node. */
    private static class StartupRefusal extends RuntimeException
    {
        StartupRefusal(StartupException cause)
        {
            super(cause);
        }
    }

    /**
     * Ends the vote of a new node that joins a gossip-mode ring, or starts one, instead.
     */
    private static class GossipStart extends RuntimeException
    {
        final Admission.Admitted admitted;

        GossipStart(Admission.Admitted admitted)
        {
            this.admitted = admitted;
        }
    }

    /**
     * Initialization process
     */

    enum StartupMode
    {
        /**
         * Normal startup mode: node has already been a part of a CMS, and was restarted.
         */
        NORMAL,
        /**
         * An upgrade path from Gossip: node has been booted brefore and was a part of a Gossip cluster.
         */
        UPGRADE,
        /**
         * Node is starting for the first time, and should attempt to either discover existing CMS, or
         * participate in the leader election to establish a new one.
         */
        VOTE,
        /**
         * Node is starting for the first time, and is a designated first CMS node and can become a first CMS
         * node upon boot.
         */
        FIRST_CMS,
        /**
         * Node has to pick Cluster Metadata from the specified file. Used for testing and for (improbable) disaster recovery.
         */
        BOOT_WITH_CLUSTERMETADATA;

        static StartupMode get(Set<InetAddressAndPort> seeds) throws StartupException
        {
            if (CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA.isPresent())
            {
                logger.warn("Booting with ClusterMetadata from file: " + CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA.getString());
                return BOOT_WITH_CLUSTERMETADATA;
            }
            if (seeds.isEmpty())
                throw new IllegalArgumentException("Can not initialize CMS without any seeds");
            IncompleteLocalLog.Contents log = IncompleteLocalLog.read();
            if (CassandraRelevantProperties.DISCARD_INCOMPLETE_CMS_INITIALIZATION.getBoolean())
            {
                IncompleteLocalLog.discard(log);
                log = IncompleteLocalLog.read();
            }
            else if (log.log == StartupAdmission.LocalLog.INCOMPLETE)
            {
                throw new StartupException(StartupException.ERR_WRONG_DISK_STATE,
                                           IncompleteLocalLog.refusal(log));
            }
            boolean hasAnyEpoch = log.log != StartupAdmission.LocalLog.NONE;
            if (hasAnyEpoch)
                UpgradeSourceRecord.remove();
            Admission.checkLocal(Admission.admission(), Admission.localState(log.log));

            // For CCM and local dev clusters; in the other modes admission decides, as for any new node
            boolean isOnlySeed = DatabaseDescriptor.getSeeds().size() == 1
                                 && DatabaseDescriptor.getSeeds().contains(FBUtilities.getBroadcastAddressAndPort())
                                 && DatabaseDescriptor.getSeeds().iterator().next().getAddress().isLoopbackAddress()
                                 && DatabaseDescriptor.getStorageCompatibilityMode() == StorageCompatibilityMode.NONE;
            boolean hasBootedBefore = SystemKeyspace.getLocalHostId() != null;
            logger.info("hasAnyEpoch = {}, hasBootedBefore = {}", hasAnyEpoch, hasBootedBefore);
            if (!hasAnyEpoch && hasBootedBefore &&
                // Atomic long processor currently does not support upgrades
                !CassandraRelevantProperties.TCM_USE_ATOMIC_LONG_PROCESSOR.getBoolean())
                return UPGRADE;
            else if (hasAnyEpoch)
                return NORMAL;
            else if (isOnlySeed)
                return FIRST_CMS;
            else
                return VOTE;
        }
    }
}