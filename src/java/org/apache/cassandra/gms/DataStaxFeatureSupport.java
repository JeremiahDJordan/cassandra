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
package org.apache.cassandra.gms;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.function.IntPredicate;
import java.util.function.Predicate;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Locator;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.ownership.VersionedEndpoints;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Tells whether the nodes a read can contact support a DataStax-only feature of it, such as a query option that older
 * nodes can't read, and whether the nodes of the cluster are recent enough for a feature, by the messaging versions they
 * announced and those of our connections to them.
 */
public final class DataStaxFeatureSupport
{
    private DataStaxFeatureSupport()
    {
    }

    /**
     * Refuses a query option that needs the nodes the read can contact on a messaging version that supports it (see
     * {@link #nodesNotSupporting}).
     *
     * @throws InvalidRequestException with the given message if a node doesn't support the option
     */
    public static void checkReadSupport(String keyspace, ConsistencyLevel consistency, IntPredicate supportedVersion, String message)
    {
        if (!nodesNotSupporting(keyspace, consistency, supportedVersion).isEmpty())
            throw new InvalidRequestException(message);
    }

    /**
     * Returns the nodes that a read of the given keyspace at the given consistency level can contact, plus this node,
     * that don't support what the given messaging versions support: only this node at NODE_LOCAL, the nodes of this
     * node's datacenter at LOCAL_ONE, LOCAL_QUORUM and LOCAL_SERIAL, every node of the keyspace otherwise.
     * With {@code new_feature_peer_version_check: none} only this node is checked. No node is returned for a local or
     * virtual keyspace, nor in the DSE modes, where {@link org.apache.cassandra.service.DseReadGuard} refuses a read of
     * the replicas that carries the feature.
     */
    public static Set<InetAddressAndPort> nodesNotSupporting(String keyspace, ConsistencyLevel consistency, IntPredicate supportedVersion)
    {
        if (DseCompat.enabled() || Schema.isKeyspaceWithLocalStrategy(keyspace))
            return Collections.emptySet();

        Set<InetAddressAndPort> nodes = new HashSet<>();
        if (!supportedVersion.test(MessagingService.current_version))
            nodes.add(FBUtilities.getBroadcastAddressAndPort());

        nodes.addAll(readPeers(keyspace, consistency, node -> !supports(node, supportedVersion, false)));
        return nodes;
    }

    /**
     * Whether the nodes that a read of the given keyspace can contact are checked: not for a local or virtual keyspace,
     * whose rows only this node holds, nor with {@code new_feature_peer_version_check: none}.
     */
    private static boolean checksReads(String keyspace)
    {
        return DatabaseDescriptor.getNewFeaturePeerVersionCheck() != Config.NewFeaturePeerVersionCheck.none
               && !Schema.isKeyspaceWithLocalStrategy(keyspace);
    }

    /**
     * Returns the other nodes whose version counts for a read of the given keyspace at the given consistency level, in
     * any mode (see {@link #nodesNotSupporting(String, ConsistencyLevel, IntPredicate)}), and that meet the given
     * condition. The replicas of the keyspace are only looked at if a node of the cluster meets the condition.
     */
    public static Set<InetAddressAndPort> readPeers(String keyspace, ConsistencyLevel consistency, Predicate<InetAddressAndPort> condition)
    {
        if (consistency == ConsistencyLevel.NODE_LOCAL || !checksReads(keyspace))
            return Collections.emptySet();

        Set<InetAddressAndPort> peers = new HashSet<>();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        Locator locator = DatabaseDescriptor.getLocator();
        String datacenter = consistency.isDatacenterLocal() ? DatabaseDescriptor.getLocalDataCenter() : null;
        ClusterMetadata metadata = ClusterMetadata.current();
        Directory directory = metadata.directory;
        for (NodeId id : directory.peerIds())
        {
            InetAddressAndPort node = directory.endpoint(id);
            if (node.equals(local) || directory.peerState(id) == NodeState.LEFT)
                continue;
            if (datacenter != null && !datacenter.equals(locator.location(node).datacenter))
                continue;
            if (condition.test(node))
                peers.add(node);
        }
        return peers.isEmpty() ? peers : replicas(metadata, keyspace, peers);
    }

    /**
     * Returns those of the given nodes that replicate the given keyspace, as
     * {@link StorageService#getEndpointsForKeyspace} does without the ranges of each node, or all of them if the
     * keyspace isn't known.
     */
    private static Set<InetAddressAndPort> replicas(ClusterMetadata metadata, String keyspace, Set<InetAddressAndPort> nodes)
    {
        KeyspaceMetadata ksm = metadata.schema.getKeyspaces().getNullable(keyspace);
        if (ksm == null || ksm.params.replication.isLocal())
            return nodes;

        Set<InetAddressAndPort> replicas = new HashSet<>();
        for (VersionedEndpoints.ForRange endpoints : metadata.placement(ksm.params.replication).writes.endpoints)
        {
            for (Replica replica : endpoints.get())
            {
                if (nodes.contains(replica.endpoint()))
                    replicas.add(replica.endpoint());
            }
            if (replicas.size() == nodes.size())
                break;
        }
        return replicas;
    }

    /**
     * Whether a read at the given consistency level can page by bytes: whether this node and every node of the cluster
     * that hasn't left, of this node's datacenter only at LOCAL_ONE, LOCAL_QUORUM and LOCAL_SERIAL, read the bytes limit
     * of a page ({@link MessagingService#supportsBytesLimit}). At NODE_LOCAL, where the read runs only here, only this
     * node is checked. Otherwise every node counts, not only the replicas of the keyspace, so that a page doesn't change
     * unit when the placements change. A node whose messaging version isn't known counts while it's alive.
     */
    public static boolean supportsBytePaging(ConsistencyLevel consistency)
    {
        if (!MessagingService.supportsBytesLimit(MessagingService.current_version))
            return false;

        if (consistency == ConsistencyLevel.NODE_LOCAL)
            return true;

        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        Locator locator = DatabaseDescriptor.getLocator();
        String datacenter = consistency.isDatacenterLocal() ? DatabaseDescriptor.getLocalDataCenter() : null;
        Directory directory = ClusterMetadata.current().directory;
        for (InetAddressAndPort node : directory.allAddresses())
        {
            if (node.equals(local) || directory.peerState(node) == NodeState.LEFT)
                continue;
            if (datacenter != null && !datacenter.equals(locator.location(node).datacenter))
                continue;
            if (!supports(node, MessagingService::supportsBytesLimit, false))
                return false;
        }
        return true;
    }

    /**
     * Whether the reads that get a bytes limit on this node count their bytes as DataStax 5.0 does (see
     * {@link org.apache.cassandra.db.filter.DataLimits}): while this node or a node of the cluster that hasn't left runs
     * DataStax before 6.0, as it isn't registered at a cluster metadata version and announced a messaging version that
     * counts so ({@link MessagingService#countsBytesAsDataStax50}) or none that is known. Otherwise every node runs 6.0,
     * DataStax or Apache, and they count as Apache 6.0 does.
     */
    public static boolean countsBytesAsDataStax50()
    {
        if (MessagingService.countsBytesAsDataStax50(MessagingService.current_version))
            return true;

        ClusterMetadata metadata = ClusterMetadata.currentNullable();
        if (metadata == null || metadata.directory.allNodesUpgraded)
            return false;

        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        MessagingService messaging = MessagingService.instance();
        Directory directory = metadata.directory;
        for (NodeId id : directory.peerIds())
        {
            InetAddressAndPort node = directory.endpoint(id);
            if (node.equals(local) || directory.peerState(id) == NodeState.LEFT || directory.version(id).isUpgraded())
                continue;
            Integer version = messaging.versions.getRawIfKnown(node);
            if (version == null || MessagingService.countsBytesAsDataStax50(version))
                return true;
        }
        return false;
    }

    /**
     * Whether a node of the cluster that hasn't left speaks a messaging version before 5.0 (see
     * {@link MessagingService#isVersion50OrLater}). A node whose messaging version isn't known counts while it's alive,
     * unless it's registered at a cluster metadata version.
     */
    public static boolean hasNodesBefore50()
    {
        Directory directory = ClusterMetadata.current().directory;
        if (directory.allNodesUpgraded)
            return false;

        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        for (NodeId id : directory.peerIds())
        {
            InetAddressAndPort node = directory.endpoint(id);
            if (node.equals(local) || directory.peerState(id) == NodeState.LEFT || directory.version(id).isUpgraded())
                continue;
            if (!supports(node, MessagingService::isVersion50OrLater, false))
                return true;
        }
        return false;
    }

    /**
     * Returns the nodes of the cluster that haven't left, plus this node, that can't be relied on to run 6.0, DataStax
     * or Apache: those registered at no cluster metadata version, which in gossip mode are those that announced no
     * messaging version of 6.0 (see {@link org.apache.cassandra.tcm.compatibility.GossipHelper#getNodeVersion}), and
     * those that speak a messaging version before 6.0 (see {@link MessagingService#isVersion60OrLater}), as they
     * announced it or on a connection we have to them. A live node whose messaging version isn't known counts too.
     */
    public static Set<InetAddressAndPort> nodesBefore60()
    {
        Set<InetAddressAndPort> nodes = new HashSet<>();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        if (!MessagingService.isVersion60OrLater(MessagingService.current_version))
            nodes.add(local);

        Directory directory = ClusterMetadata.current().directory;
        for (NodeId id : directory.peerIds())
        {
            InetAddressAndPort node = directory.endpoint(id);
            if (node.equals(local) || directory.peerState(id) == NodeState.LEFT)
                continue;
            if (!directory.version(id).isUpgraded() || !supports(node, MessagingService::isVersion60OrLater, false))
                nodes.add(node);
        }
        return nodes;
    }

    /**
     * Returns the nodes of the given directory that can't be relied on to support SAI indexes on blob values
     * (CASSANDRA-20012), not counting the nodes that left. A node registered at a metadata version (Apache Cassandra or
     * DataStax 6.0) supports them. Any other node supports them if it speaks a messaging version that does (see
     * {@link MessagingService#supportsBlobIndexes}), as it announced it and on every connection we have to it; one whose
     * messaging version isn't known counts as not supporting them, as the schema also reaches the nodes that are down.
     * With {@code new_feature_peer_version_check: none} only the messaging version of this node is checked.
     */
    public static Set<InetAddressAndPort> nodesNotSupportingBlobIndexes(Directory directory)
    {
        Set<InetAddressAndPort> nodes = new HashSet<>();
        if (!checksPeers())
        {
            if (!MessagingService.supportsBlobIndexes(MessagingService.current_version))
                nodes.add(FBUtilities.getBroadcastAddressAndPort());
            return nodes;
        }

        for (NodeId id : directory.peerIds())
        {
            if (directory.peerState(id) == NodeState.LEFT || directory.version(id).isUpgraded())
                continue;

            InetAddressAndPort node = directory.endpoint(id);
            if (!supports(node, MessagingService::supportsBlobIndexes, true))
                nodes.add(node);
        }
        return nodes;
    }

    private static boolean checksPeers()
    {
        return DatabaseDescriptor.getNewFeaturePeerVersionCheck() != Config.NewFeaturePeerVersionCheck.none;
    }

    /**
     * Whether the given peer supports what the given messaging versions support: the version it announced and every
     * connection to it are supported. A peer whose version isn't known doesn't while it's alive, as it's about to
     * announce it, or always if {@code unknownIsUnsupported}.
     */
    public static boolean supports(InetAddressAndPort node, IntPredicate supportedVersion, boolean unknownIsUnsupported)
    {
        MessagingService messaging = MessagingService.instance();
        Integer messagingVersion = messaging.versions.getRawIfKnown(node);
        if (messagingVersion != null && !supportedVersion.test(messagingVersion))
            return false;

        if (messaging.hasConnectionWithVersionNotMatching(node, supportedVersion))
            return false;

        if (messagingVersion != null)
            return true;

        if (unknownIsUnsupported)
            return false;

        return !isAlive(node);
    }

    /** Whether gossip knows the given node and the failure detector considers it alive. */
    public static boolean isAlive(InetAddressAndPort node)
    {
        // the failure detector logs an error for a node without a gossip state
        return Gossiper.instance.getEndpointStateForEndpoint(node) != null && IFailureDetector.instance.isAlive(node);
    }
}
