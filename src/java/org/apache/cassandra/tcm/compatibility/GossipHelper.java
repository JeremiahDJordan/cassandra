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

package org.apache.cassandra.tcm.compatibility;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationState;
import org.apache.cassandra.tcm.CMSMembership;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MultiStepOperation;
import org.apache.cassandra.tcm.extensions.ExtensionKey;
import org.apache.cassandra.tcm.extensions.ExtensionValue;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.migration.GossipPendingRanges;
import org.apache.cassandra.tcm.migration.GossipRingIdentity;
import org.apache.cassandra.tcm.ownership.DataPlacement;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.PlacementProvider;
import org.apache.cassandra.tcm.ownership.TokenMap;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.tcm.sequences.BootstrapAndJoin;
import org.apache.cassandra.tcm.sequences.BootstrapAndReplace;
import org.apache.cassandra.tcm.sequences.InProgressSequences;
import org.apache.cassandra.tcm.sequences.LockedRanges;
import org.apache.cassandra.tcm.sequences.Move;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.gms.ApplicationState.DC;
import static org.apache.cassandra.gms.ApplicationState.HOST_ID;
import static org.apache.cassandra.gms.ApplicationState.INTERNAL_ADDRESS_AND_PORT;
import static org.apache.cassandra.gms.ApplicationState.INTERNAL_IP;
import static org.apache.cassandra.gms.ApplicationState.NATIVE_ADDRESS_AND_PORT;
import static org.apache.cassandra.gms.ApplicationState.NET_VERSION;
import static org.apache.cassandra.gms.ApplicationState.RACK;
import static org.apache.cassandra.gms.ApplicationState.RELEASE_VERSION;
import static org.apache.cassandra.gms.ApplicationState.RPC_ADDRESS;
import static org.apache.cassandra.gms.ApplicationState.STATUS_WITH_PORT;
import static org.apache.cassandra.gms.ApplicationState.TOKENS;
import static org.apache.cassandra.gms.Gossiper.isHibernate;
import static org.apache.cassandra.gms.Gossiper.isShutdown;
import static org.apache.cassandra.locator.InetAddressAndPort.getByName;
import static org.apache.cassandra.locator.InetAddressAndPort.getByNameOverrideDefaults;
import static org.apache.cassandra.utils.FBUtilities.getBroadcastAddressAndPort;

public class GossipHelper
{
    private static final Logger logger = LoggerFactory.getLogger(GossipHelper.class);

    public static void removeFromGossip(InetAddressAndPort addr)
    {
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.removeEndpoint(addr));
    }

    public static void removeAndEvict(InetAddressAndPort endpoint)
    {
        Gossiper.runInGossipStageBlocking(() -> {
            Gossiper.instance.removeEndpoint(endpoint);
            Gossiper.instance.evictFromMembership(endpoint);
        });
    }

    public static VersionedValue nodeStateToStatus(NodeId nodeId,
                                                   ClusterMetadata metadata,
                                                   Collection<Token> tokens,
                                                   VersionedValue.VersionedValueFactory valueFactory,
                                                   VersionedValue oldValue)
    {
        NodeState nodeState =  metadata.directory.peerState(nodeId);
        if ((tokens == null || tokens.isEmpty()) && !NodeState.isBootstrap(nodeState))
            return null;

        MultiStepOperation<?> sequence;
        VersionedValue status = null;
        switch (nodeState)
        {
            case JOINED:
                if (isShutdown(oldValue))
                    status = valueFactory.shutdown(true);
                else if (isHibernate(oldValue))
                    status = valueFactory.hibernate(true);
                else
                    status = valueFactory.normal(tokens);
                break;
            case LEFT:
                status = valueFactory.left(tokens, Gossiper.computeExpireTime());
                break;
            case BOOTSTRAPPING:
                sequence = metadata.inProgressSequences.get(nodeId);
                if (!(sequence instanceof BootstrapAndJoin))
                {
                    logger.error(String.format("Cannot construct gossip state. Node is in %s state, but the sequence is %s", NodeState.BOOTSTRAPPING, sequence));
                    return null;
                }
                Collection<Token> bootstrapTokens = getTokensFromOperation(sequence);
                status = valueFactory.bootstrapping(bootstrapTokens);
                break;
            case BOOT_REPLACING:
                sequence = metadata.inProgressSequences.get(nodeId);
                if (!(sequence instanceof BootstrapAndReplace))
                {
                    logger.error(String.format("Cannot construct gossip state. Node is in %s state, but the sequence is %s", NodeState.BOOT_REPLACING, sequence));
                    return null;
                }

                NodeId replaced = ((BootstrapAndReplace)sequence).startReplace.replaced();
                if (metadata.directory.versions.values().stream().allMatch(NodeVersion::isUpgraded))
                    status = valueFactory.bootReplacingWithPort(metadata.directory.endpoint(replaced));
                else
                    status = valueFactory.bootReplacing(metadata.directory.endpoint(replaced).getAddress());
                break;
            case LEAVING:
                status = valueFactory.leaving(tokens);
                break;
            case MOVING:
                sequence = metadata.inProgressSequences.get(nodeId);
                if (!(sequence instanceof Move))
                {
                    logger.error(String.format("Cannot construct gossip state. Node is in %s state, but sequence the is %s", NodeState.MOVING, sequence));
                    return null;
                }
                Collection<Token> moveTokens = getTokensFromOperation(sequence);
                if (!moveTokens.isEmpty())
                {
                    Token token = ((Move) sequence).tokens.iterator().next();
                    status = valueFactory.moving(token);
                }
                break;
            case REGISTERED:
                break;
            default:
                throw new RuntimeException("Bad NodeState " + nodeState);
        }
        return status;
    }

    public static Collection<Token> getTokensFromOperation(NodeId nodeId, ClusterMetadata metadata)
    {
        return getTokensFromOperation(metadata.inProgressSequences.get(nodeId));
    }

    public static Collection<Token> getTokensFromOperation(MultiStepOperation<?> sequence)
    {
        if (null == sequence)
            return Collections.emptySet();

        if (sequence.kind() == MultiStepOperation.Kind.JOIN)
            return new HashSet<>(((BootstrapAndJoin)sequence).finishJoin.tokens);
        else if (sequence.kind() == MultiStepOperation.Kind.REPLACE)
            return new HashSet<>(((BootstrapAndReplace)sequence).bootstrapTokens);
        else if (sequence.kind() == MultiStepOperation.Kind.MOVE)
            return new HashSet<>(((Move)sequence).tokens);

        throw new IllegalArgumentException(String.format("Extracting tokens from %s sequence is neither necessary nor supported here",
                                                         sequence.kind()));
    }

    private static NodeState toNodeState(InetAddressAndPort endpoint, EndpointState epState)
    {
        assert epState != null;

        String status = epState.getStatus();
        switch (status)
        {
            case "":
                return NodeState.REGISTERED;
            case VersionedValue.STATUS_BOOTSTRAPPING:
                return NodeState.BOOTSTRAPPING;
            case VersionedValue.STATUS_BOOTSTRAPPING_REPLACE:
                return NodeState.BOOT_REPLACING;
            case VersionedValue.STATUS_NORMAL:
            case VersionedValue.SHUTDOWN:
            case VersionedValue.HIBERNATE:
                return NodeState.JOINED;
            case VersionedValue.STATUS_LEAVING:
            case VersionedValue.REMOVING_TOKEN:
                return NodeState.LEAVING;
            case VersionedValue.STATUS_MOVING:
                return NodeState.MOVING;
            case VersionedValue.STATUS_LEFT:
            case VersionedValue.REMOVED_TOKEN:
                return NodeState.LEFT;
            default:
                throw new IllegalStateException("Unknown gossip status " + status + " for node " + endpoint);
        }
    }

    public static NodeAddresses getAddressesFromEndpointState(InetAddressAndPort endpoint, EndpointState epState)
    {
        if (endpoint.equals(getBroadcastAddressAndPort()))
            return NodeAddresses.current();
        try
        {
            InetAddressAndPort local = getEitherState(endpoint, epState, INTERNAL_ADDRESS_AND_PORT, INTERNAL_IP, DatabaseDescriptor.getStoragePort());
            InetAddressAndPort nativeAddress = getEitherState(endpoint, epState, NATIVE_ADDRESS_AND_PORT, RPC_ADDRESS, DatabaseDescriptor.getNativeTransportPort());
            return new NodeAddresses(UUID.randomUUID(), endpoint, local, nativeAddress);
        }
        catch (UnknownHostException e)
        {
            throw new ConfigurationException("Unknown host in epState for " + endpoint + " : " + epState, e);
        }
    }

    private static InetAddressAndPort getEitherState(InetAddressAndPort endpoint,
                                                     EndpointState epState,
                                                     ApplicationState primaryState,
                                                     ApplicationState deprecatedState,
                                                     int defaultPortForDeprecatedState) throws UnknownHostException
    {
        if (epState.getApplicationState(primaryState) != null)
        {
            return getByName(epState.getApplicationState(primaryState).value);
        }
        else if (epState.getApplicationState(deprecatedState) != null)
        {
            return getByNameOverrideDefaults(epState.getApplicationState(deprecatedState).value, defaultPortForDeprecatedState);
        }
        else
        {
            return endpoint.withPort(defaultPortForDeprecatedState);
        }
    }

    private static NodeVersion getVersionFromEndpointState(InetAddressAndPort endpoint, EndpointState epState, UUID hostId, Directory previous)
    {
        if (endpoint.equals(getBroadcastAddressAndPort()))
            return nodeVersion(NodeVersion.CURRENT.cassandraVersion, MessagingService.current_version);
        CassandraVersion releaseVersion = epState.getReleaseVersion();
        NodeId previousId = previous.nodeIdFromHostId(hostId);
        // until gossip has the release version, the messaging version updates the recorded release's node version
        if (releaseVersion == null && previousId != null)
            releaseVersion = previous.versions.get(previousId).cassandraVersion;
        return getNodeVersion(releaseVersion, epState);
    }

    /**
     * The version of a node in gossip mode: its release version, and the metadata serialization version of the
     * messaging version it announces: {@link Version#V10} for Apache Cassandra 6.0's, the current one for the
     * DataStax versions with cluster metadata (see {@link MessagingService#isVersion60OrLater}), or
     * {@link Version#OLD} for another one or none yet.
     */
    public static NodeVersion getNodeVersion(@Nullable CassandraVersion releaseVersion, EndpointState epState)
    {
        CassandraVersion cassandraVersion = releaseVersion == null ? NodeVersion.CURRENT.cassandraVersion : releaseVersion;
        VersionedValue netVersion = epState.getApplicationState(NET_VERSION);
        if (netVersion == null)
            return new NodeVersion(cassandraVersion, Version.OLD);

        try
        {
            return nodeVersion(cassandraVersion, Integer.parseInt(netVersion.value));
        }
        catch (NumberFormatException e)
        {
            return new NodeVersion(cassandraVersion, Version.OLD);
        }
    }

    private static NodeVersion nodeVersion(CassandraVersion cassandraVersion, int messagingVersion)
    {
        if (messagingVersion == MessagingService.VERSION_60)
            return new NodeVersion(cassandraVersion, Version.V10);
        return new NodeVersion(cassandraVersion, MessagingService.isVersion60OrLater(messagingVersion)
                                                 ? NodeVersion.CURRENT_METADATA_VERSION
                                                 : Version.OLD);
    }

    public static ClusterMetadata emptyWithSchemaFromSystemTables()
    {
        // If this instance was previously upgraded then subsequently downgraded, the metadata keyspace may have been
        // added to system_schema tables. If so, don't include it in the initial schema as this will cause it to be
        // incorrectly configured with the global partitioner. It will be created afresh from
        // DistributedMetadataLogKeyspace.initialMetadata.
        Keyspaces keyspaces = SchemaKeyspace.fetchNonSystemKeyspaces()
                                            .filter(k -> !k.name.equals(SchemaConstants.METADATA_KEYSPACE_NAME));
        return new ClusterMetadata(Epoch.UPGRADE_STARTUP,
                                   DatabaseDescriptor.getPartitioner(),
                                   DistributedSchema.fromSystemTables(keyspaces),
                                   Directory.EMPTY,
                                   new TokenMap(DatabaseDescriptor.getPartitioner()),
                                   DataPlacements.empty(),
                                   AccordNodeInfos.EMPTY,
                                   LockedRanges.EMPTY,
                                   InProgressSequences.EMPTY,
                                   ConsensusMigrationState.EMPTY,
                                   Collections.emptyMap(),
                                   CMSMembership.EMPTY);
    }

    public static ClusterMetadata fromEndpointStates(DistributedSchema schema, Map<InetAddressAndPort, EndpointState> epStates)
    {
        return fromEndpointStates(epStates, DatabaseDescriptor.getPartitioner(), schema);
    }

    /**
     * reads state for the local host from system keyspaces and creates an EndpointState, only to be used
     * if we can't contact any peers during upgrade
     */
    public static Map<InetAddressAndPort, EndpointState> storedEpstate()
    {
        EndpointState epstate = new EndpointState(new HeartBeatState(SystemKeyspace.incrementAndGetGeneration(), 0));
        VersionedValue.VersionedValueFactory vf = StorageService.instance.valueFactory;
        epstate.addApplicationState(DC, vf.datacenter(SystemKeyspace.getDatacenter()));
        epstate.addApplicationState(RACK, vf.rack(SystemKeyspace.getRack()));
        UUID hostId = SystemKeyspace.getLocalHostId();
        if (null != hostId)
        {
            epstate.addApplicationState(ApplicationState.HOST_ID,
                                        StorageService.instance.valueFactory.hostId(hostId));
        }
        Collection<Token> tokens = SystemKeyspace.getSavedTokens();
        epstate.addApplicationState(STATUS_WITH_PORT, vf.normal(tokens));
        epstate.addApplicationState(TOKENS, vf.tokens(tokens));
        epstate.addApplicationState(INTERNAL_ADDRESS_AND_PORT, vf.internalAddressAndPort(SystemKeyspace.getPreferredIP(FBUtilities.getLocalAddressAndPort())));
        epstate.addApplicationState(NATIVE_ADDRESS_AND_PORT, vf.nativeaddressAndPort(FBUtilities.getBroadcastNativeAddressAndPort()));

        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        epstates.put(FBUtilities.getBroadcastAddressAndPort(), epstate);
        epstates.putAll(SystemKeyspace.peerEndpointStates());
        return epstates;
    }

    /**
     * During upgrade, in gossip mode we allow nodes to change IP, this means that we can't decide the
     * nodeId based on the sorting of the ip address, since that might change during the upgrade
     *
     * Instead we sort by hostId which can't change - replacements are not allowed etc.
     *
     * If a node has no hostId, we add the endpoints to the end, sorted by ip (if a node doesn't have a hostid it can't change ip)
     *
     */
    public static List<InetAddressAndPort> sortEndpointsByHostId(Map<InetAddressAndPort, EndpointState> epStates)
    {
        Map<String, InetAddressAndPort> hostIdToEndpoint = new HashMap<>();
        List<InetAddressAndPort> noHostId = new ArrayList<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : epStates.entrySet())
        {
            VersionedValue vv = entry.getValue().getApplicationState(HOST_ID);
            if (vv == null)
                noHostId.add(entry.getKey());
            else
                hostIdToEndpoint.put(vv.value, entry.getKey());
        }
        List<InetAddressAndPort> sorted = new ArrayList<>(epStates.size());
        List<String> hostIds = new ArrayList<>(hostIdToEndpoint.keySet());
        Collections.sort(hostIds);
        for (String hostId : hostIds)
            sorted.add(hostIdToEndpoint.get(hostId));
        Collections.sort(noHostId);
        sorted.addAll(noHostId);
        return sorted;
    }

    @VisibleForTesting
    public static ClusterMetadata fromEndpointStates(Map<InetAddressAndPort, EndpointState> epStates,
                                                     IPartitioner partitioner,
                                                     DistributedSchema schema)
    {
        return fromEndpointStates(epStates, partitioner, schema, Directory.EMPTY);
    }

    /**
     * The cluster metadata of a node in gossip mode, derived from the gossip states of the nodes, with the nodes and
     * their tokens as {@link GossipRingIdentity} tells them. The release version of a node whose state doesn't have one
     * comes from the {@code previous} directory.
     */
    public static ClusterMetadata fromEndpointStates(Map<InetAddressAndPort, EndpointState> epStates,
                                                     IPartitioner partitioner,
                                                     DistributedSchema schema,
                                                     Directory previous)
    {
        return fromEndpointStates(epStates, partitioner, schema, previous, null);
    }

    /**
     * As {@link #fromEndpointStates(Map, IPartitioner, DistributedSchema, Directory)} after the previous metadata, whose
     * natural placements are kept if the ring and the replication of the keyspaces are the same.
     */
    public static ClusterMetadata fromEndpointStates(Map<InetAddressAndPort, EndpointState> epStates,
                                                     IPartitioner partitioner,
                                                     DistributedSchema schema,
                                                     ClusterMetadata previous)
    {
        return fromEndpointStates(epStates, partitioner, schema, previous.directory, previous);
    }

    private static ClusterMetadata fromEndpointStates(Map<InetAddressAndPort, EndpointState> epStates,
                                                      IPartitioner partitioner,
                                                      DistributedSchema schema,
                                                      Directory previous,
                                                      @Nullable ClusterMetadata previousMetadata)
    {
        Directory directory = new Directory().withLastModified(Epoch.UPGRADE_GOSSIP);
        TokenMap tokenMap = new TokenMap(partitioner).withLastModified(Epoch.UPGRADE_GOSSIP);

        GossipRingIdentity identity = ringIdentity(epStates, partitioner, previous, previousMetadata == null ? new TokenMap(partitioner) : previousMetadata.tokenMap);
        List<InetAddressAndPort> sortedEps = sortEndpointsByHostId(identity.endpoints);
        Map<ExtensionKey<?, ?>, ExtensionValue<?>> extensions = new HashMap<>();
        Map<NodeId, List<Token>> tokens = new HashMap<>();
        for (InetAddressAndPort endpoint : sortedEps)
        {
            EndpointState epState = identity.endpoints.get(endpoint);
            String dc = epState.getApplicationState(DC).value;
            String rack = epState.getApplicationState(RACK).value;
            String hostIdString = epState.getApplicationState(HOST_ID).value;
            UUID hostId = UUID.fromString(hostIdString);
            NodeAddresses nodeAddresses = getAddressesFromEndpointState(endpoint, epState);
            NodeVersion nodeVersion = getVersionFromEndpointState(endpoint, epState, hostId, previous);
            NodeState kept = identity.stateWithoutStatus(endpoint);
            NodeState nodeState = kept != null ? kept : toNodeState(endpoint, epState);
            directory = directory.withNonUpgradedNode(nodeAddresses,
                                                      new Location(dc, rack),
                                                      nodeVersion,
                                                      nodeState,
                                                      hostId);
            if (nodeState == NodeState.JOINED || nodeState == NodeState.LEAVING || nodeState == NodeState.MOVING)
            {
                NodeId nodeId = directory.peerId(endpoint);
                tokens.put(nodeId, identity.tokens(endpoint));
                // withNonUpgradedNode places only joined nodes by datacenter and rack
                if (nodeState != NodeState.JOINED)
                    directory = directory.withRackAndDC(nodeId);
            }
        }
        boolean sameTokens = previousMetadata != null
                             && previousMetadata.epoch.is(Epoch.UPGRADE_GOSSIP)
                             && sameTokens(previousMetadata, directory, tokens);
        tokenMap = sameTokens && sameNodeIds(previousMetadata.directory, directory, tokens.keySet())
                   ? previousMetadata.tokenMap
                   : tokenMap.assignTokens(tokens);

        ClusterMetadata forPlacementCalculation = new ClusterMetadata(Epoch.UPGRADE_GOSSIP,
                                                                      partitioner,
                                                                      schema,
                                                                      directory,
                                                                      tokenMap,
                                                                      DataPlacements.empty(),
                                                                      AccordNodeInfos.EMPTY,
                                                                      LockedRanges.EMPTY,
                                                                      InProgressSequences.EMPTY,
                                                                      ConsensusMigrationState.EMPTY,
                                                                      extensions,
                                                                      CMSMembership.EMPTY);
        PlacementProvider placementProvider = placementProvider();
        DataPlacements natural = sameTokens && sameNaturalRing(previousMetadata, directory, schema)
                                 ? naturalPlacements(previousMetadata.placements())
                                 : placementProvider.calculatePlacements(Epoch.UPGRADE_GOSSIP,
                                                                         tokenMap.toRanges(),
                                                                         forPlacementCalculation,
                                                                         schema.getKeyspaces());
        GossipPendingRanges placements = GossipPendingRanges.calculate(forPlacementCalculation,
                                                                       natural,
                                                                       ringChanges(identity, directory, partitioner, previousMetadata),
                                                                       schema.getKeyspaces(),
                                                                       placementProvider);
        return new ClusterMetadata(Epoch.UPGRADE_GOSSIP,
                                   partitioner,
                                   schema,
                                   directory,
                                   tokenMap,
                                   placements.placements,
                                   AccordNodeInfos.EMPTY,
                                   LockedRanges.EMPTY,
                                   InProgressSequences.EMPTY,
                                   ConsensusMigrationState.EMPTY,
                                   extensions,
                                   CMSMembership.EMPTY).setGossipModeRing(placements.inFlight);
    }

    // the endpoints own the same tokens as in the previous metadata, maybe with other node ids
    private static boolean sameTokens(ClusterMetadata previous, Directory directory, Map<NodeId, List<Token>> tokens)
    {
        int count = 0;
        for (Map.Entry<NodeId, List<Token>> entry : tokens.entrySet())
        {
            NodeId previousId = previous.directory.peerId(directory.endpoint(entry.getKey()));
            if (previousId == null || !previous.tokenMap.owns(previousId, entry.getValue()))
                return false;
            count += entry.getValue().size();
        }
        return count == previous.tokenMap.tokens().size();
    }

    private static boolean sameNodeIds(Directory previous, Directory directory, Set<NodeId> nodes)
    {
        for (NodeId node : nodes)
        {
            if (!node.equals(previous.peerId(directory.endpoint(node))))
                return false;
        }
        return true;
    }

    // with the same tokens, the natural placements follow from the datacenters and racks and the replication
    private static boolean sameNaturalRing(ClusterMetadata previous, Directory directory, DistributedSchema schema)
    {
        return previous.directory.allDatacenterRacks().equals(directory.allDatacenterRacks())
               && replications(previous.schema).equals(replications(schema));
    }

    private static Set<ReplicationParams> replications(DistributedSchema schema)
    {
        Set<ReplicationParams> replications = new HashSet<>();
        schema.getKeyspaces().forEach(keyspace -> replications.add(keyspace.params.replication));
        return replications;
    }

    private static DataPlacements naturalPlacements(DataPlacements placements)
    {
        DataPlacements.Builder natural = DataPlacements.builder(placements.size());
        placements.asMap().forEach((params, placement) -> natural.with(params, new DataPlacement(placement.reads, placement.reads)));
        return natural.build();
    }

    /**
     * The ring changes in flight by the gossip status of the nodes; a moving node without a status keeps the target the
     * previous metadata has for it.
     */
    private static GossipPendingRanges.RingChanges ringChanges(GossipRingIdentity identity, Directory directory, IPartitioner partitioner, @Nullable ClusterMetadata previous)
    {
        GossipPendingRanges.RingChanges changes = new GossipPendingRanges.RingChanges();
        for (NodeId nodeId : directory.peerIds())
        {
            EndpointState epState = identity.endpoints.get(directory.endpoint(nodeId));
            switch (directory.peerState(nodeId))
            {
                case BOOTSTRAPPING:
                    changes.bootstrap(nodeId, tokens(epState, partitioner));
                    break;
                case BOOT_REPLACING:
                    changes.bootstrap(nodeId, tokens(epState, partitioner));
                    NodeId replaced = directory.peerId(statusAddress(epState));
                    if (replaced != null)
                        changes.replaced(replaced);
                    break;
                case LEAVING:
                    changes.leave(nodeId);
                    break;
                case MOVING:
                    Token target = identity.stateWithoutStatus(directory.endpoint(nodeId)) == null
                                   ? partitioner.getTokenFactory().fromString(statusPieces(epState)[1])
                                   : previousMoveTarget(previous, directory.endpoint(nodeId));
                    if (target != null)
                        changes.move(nodeId, target);
                    break;
            }
        }
        return changes;
    }

    @Nullable
    private static Token previousMoveTarget(@Nullable ClusterMetadata previous, InetAddressAndPort endpoint)
    {
        if (previous == null || previous.gossipModeRing() == null)
            return null;
        NodeId previousId = previous.directory.peerId(endpoint);
        return previousId == null ? null : previous.gossipModeRing().changes.movingTo(previousId);
    }

    private static Collection<Token> tokens(EndpointState epState, IPartitioner partitioner)
    {
        Collection<Token> tokens = epState.getTokens(partitioner);
        return tokens == null ? Collections.emptyList() : tokens;
    }

    private static String[] statusPieces(EndpointState epState)
    {
        VersionedValue status = epState.getApplicationState(STATUS_WITH_PORT);
        if (status == null)
            status = epState.getApplicationState(ApplicationState.STATUS);
        return status.value.split(VersionedValue.DELIMITER_STR, -1);
    }

    @Nullable
    private static InetAddressAndPort statusAddress(EndpointState epState)
    {
        try
        {
            return getByName(statusPieces(epState)[1]);
        }
        catch (UnknownHostException | ArrayIndexOutOfBoundsException e)
        {
            return null;
        }
    }

    /**
     * Which endpoints are nodes, from the endpoint states with a host id, datacenter and rack, without old, removed
     * hibernating peers; without a previous directory, the stored peers are the ring of endpoints without a status. A
     * ring member without a status keeps the datacenter, rack and tokens it has in the previous directory and tokens,
     * or without a previous directory in the stored peers, until gossip has them: a restarting DataStax 5.0 node
     * announces its host id and tokens before its datacenter and rack.
     */
    public static GossipRingIdentity ringIdentity(Map<InetAddressAndPort, EndpointState> epStates, IPartitioner partitioner, Directory previous, TokenMap previousTokens)
    {
        Map<InetAddressAndPort, UUID> stored = new HashMap<>();
        Map<InetAddressAndPort, Collection<Token>> storedTokens = Collections.emptyMap();
        if (previous.isEmpty())
        {
            Map<InetAddressAndPort, UUID> hostIds = SystemKeyspace.loadHostIds();
            storedTokens = SystemKeyspace.loadTokens().asMap();
            for (InetAddressAndPort endpoint : storedTokens.keySet())
            {
                if (hostIds.containsKey(endpoint))
                    stored.put(endpoint, hostIds.get(endpoint));
            }
        }
        Map<InetAddressAndPort, EndpointState> states = withRingStatesKept(epStates, partitioner, previous, previousTokens, stored, storedTokens);
        return GossipRingIdentity.of(withoutStaleHibernatingPeers(withNodeStates(states)), partitioner, previous, stored);
    }

    private static Map<InetAddressAndPort, EndpointState> withRingStatesKept(Map<InetAddressAndPort, EndpointState> epStates,
                                                                            IPartitioner partitioner,
                                                                            Directory previous,
                                                                            TokenMap previousTokens,
                                                                            Map<InetAddressAndPort, UUID> stored,
                                                                            Map<InetAddressAndPort, Collection<Token>> storedTokens)
    {
        Map<InetAddressAndPort, EndpointState> kept = null;
        Map<InetAddressAndPort, Map<String, String>> storedLocations = null;
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : epStates.entrySet())
        {
            InetAddressAndPort endpoint = entry.getKey();
            EndpointState epState = entry.getValue();
            VersionedValue hostIdValue = epState.getApplicationState(HOST_ID);
            if (hostIdValue == null
                || (epState.getApplicationState(DC) != null && epState.getApplicationState(RACK) != null && epState.getApplicationState(TOKENS) != null)
                || !epState.getStatus().isEmpty())
                continue;

            UUID hostId = UUID.fromString(hostIdValue.value);
            Location location;
            Collection<Token> tokens;
            if (previous.isEmpty())
            {
                if (!hostId.equals(stored.get(endpoint)))
                    continue;
                if (storedLocations == null)
                    storedLocations = SystemKeyspace.loadDcRackInfo();
                Map<String, String> dcRack = storedLocations.get(endpoint);
                if (dcRack == null || dcRack.get("data_center") == null || dcRack.get("rack") == null)
                    continue;
                location = new Location(dcRack.get("data_center"), dcRack.get("rack"));
                tokens = storedTokens.get(endpoint);
            }
            else
            {
                NodeId id = previous.nodeIdFromHostId(hostId);
                NodeState state = id == null ? null : previous.peerState(id);
                if (id == null || !previous.endpoint(id).equals(endpoint)
                    || (state != NodeState.JOINED && state != NodeState.LEAVING && state != NodeState.MOVING))
                    continue;
                location = previous.location(id);
                tokens = previousTokens.tokens(id);
            }

            VersionedValue.VersionedValueFactory values = new VersionedValue.VersionedValueFactory(partitioner);
            EndpointState completed = new EndpointState(epState);
            if (epState.getApplicationState(DC) == null)
                completed.addApplicationState(DC, values.datacenter(location.datacenter));
            if (epState.getApplicationState(RACK) == null)
                completed.addApplicationState(RACK, values.rack(location.rack));
            if (epState.getApplicationState(TOKENS) == null && tokens != null && !tokens.isEmpty())
                completed.addApplicationState(TOKENS, values.tokens(tokens));
            if (kept == null)
                kept = new HashMap<>(epStates);
            kept.put(endpoint, completed);
        }
        return kept == null ? epStates : kept;
    }

    private static PlacementProvider placementProvider()
    {
        // tests derive the metadata before the service is set
        ClusterMetadataService service = ClusterMetadataService.instance();
        return service == null ? new UniformRangePlacement() : service.placementProvider();
    }

    /** Whether the state has what the metadata of a node is derived from: a host id, datacenter and rack. */
    public static boolean hasNodeStates(EndpointState epState)
    {
        return epState.getApplicationState(HOST_ID) != null && epState.getApplicationState(DC) != null && epState.getApplicationState(RACK) != null;
    }

    /** The endpoint states with a host id, datacenter and rack; gossip can hold nodes that haven't announced them yet. */
    private static Map<InetAddressAndPort, EndpointState> withNodeStates(Map<InetAddressAndPort, EndpointState> epStates)
    {
        Map<InetAddressAndPort, EndpointState> withNodeStates = new HashMap<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : epStates.entrySet())
        {
            EndpointState epState = entry.getValue();
            if (hasNodeStates(epState))
                withNodeStates.put(entry.getKey(), epState);
            else
                logger.debug("Ignoring endpoint {} without a host id, datacenter or rack: {}", entry.getKey(), epState);
        }
        return withNodeStates;
    }

    /** Without old, removed hibernating peers some clusters have in gossip: those missing from system.peers_v2. */
    private static Map<InetAddressAndPort, EndpointState> withoutStaleHibernatingPeers(Map<InetAddressAndPort, EndpointState> epStates)
    {
        Map<InetAddressAndPort, EndpointState> withoutStale = new HashMap<>(epStates);
        withoutStale.entrySet().removeIf(entry -> {
            InetAddressAndPort endpoint = entry.getKey();
            if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()) || !Gossiper.isHibernate(entry.getValue()) || SystemKeyspace.loadTokens().containsKey(endpoint))
                return false;
            logger.info("Ignoring endpoint {} with endpoint states {} since it is missing from system.peers_v2", endpoint, entry.getValue());
            return true;
        });
        return withoutStale;
    }

    public static boolean isValidForClusterMetadata(Map<InetAddressAndPort, EndpointState> epstates)
    {
        if (epstates.isEmpty())
            return false;
        EnumSet<ApplicationState> requiredStates = EnumSet.of(DC, RACK, HOST_ID, RELEASE_VERSION);
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : epstates.entrySet())
        {
            EndpointState epstate = entry.getValue();
            for (ApplicationState state : requiredStates)
                if (epstate.getApplicationState(state) == null)
                {
                    logger.warn("Invalid endpoint state for {}; {} - {}", entry.getKey(), state, epstates);
                    return false;
                }
        }
        return true;
    }
}
