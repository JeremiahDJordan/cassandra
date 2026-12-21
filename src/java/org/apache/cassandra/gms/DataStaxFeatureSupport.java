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

import javax.annotation.Nullable;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Locator;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.nodes.IPeerInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Tells which nodes can't be relied on to support the features that need every node of a request on DataStax 5.0.10
 * or later, such as a query or a schema change that older nodes would reject or mis-evaluate. Such a request is only
 * accepted when no node is returned.
 * <p>
 * A node supports the features if it speaks {@link MessagingService#VERSION_DS_22} or a later DataStax version (or,
 * for the methods that take them, the given messaging versions), as it announced it and on every connection we have
 * to it, whatever it runs. A node whose messaging version isn't known counts as not supporting them while it's alive,
 * or always if the caller asks (a schema change also reaches the nodes that are down); a node that {@link Nodes}
 * doesn't know can't be alive in gossip.
 */
public final class DataStaxFeatureSupport
{
    /** The results of {@link #checkRead} per keyspace and scope. */
    private static final PeerCheckCache<Set<InetAddressAndPort>> readChecks =
        new PeerCheckCache<>(DataStaxFeatureSupport::checkRead,
                             () -> nodesNotSupporting(Collections.emptySet(), DataStaxFeatureSupport::supportsLike, false));
    /** The results of {@link #checkRead50} per keyspace and scope. */
    private static final PeerCheckCache<Set<InetAddressAndPort>> read50Checks =
        new PeerCheckCache<>(DataStaxFeatureSupport::checkRead50,
                             () -> nodesNotSupporting(Collections.emptySet(), MessagingService::isVersion50OrLater, false));

    /** The results of {@link #checkBytesLimits} per scope. */
    private static final PeerCheckCache<Boolean> bytesLimitChecks =
        new PeerCheckCache<>((keyspace, datacenter) -> checkBytesLimits(datacenter),
                             () -> MessagingService.supportsBytesLimit(MessagingService.current_version));

    /** The result of {@link #checkDataStax50BytesCount}. */
    private static final PeerCheckCache<Boolean> bytesCountChecks =
        new PeerCheckCache<>((keyspace, datacenter) -> checkDataStax50BytesCount(), DataStaxFeatureSupport::checkDataStax50BytesCount);

    /** The result of {@link #checkNodesBefore50}. */
    private static final PeerCheckCache<Boolean> before50Checks =
        new PeerCheckCache<>((keyspace, datacenter) -> checkNodesBefore50(), DataStaxFeatureSupport::checkNodesBefore50);

    /** The result of {@link #checkNodesBefore60}. */
    private static final PeerCheckCache<Set<InetAddressAndPort>> before60Checks =
        new PeerCheckCache<>((keyspace, datacenter) -> checkNodesBefore60(), DataStaxFeatureSupport::checkNodesBefore60);

    private DataStaxFeatureSupport()
    {
    }

    /**
     * Returns the nodes that a read of the given keyspace at the given consistency level can contact, plus this node,
     * that can't be relied on to support the features: none at NODE_LOCAL, those of this node's datacenter at
     * LOCAL_ONE, LOCAL_QUORUM and LOCAL_SERIAL, every node otherwise. The result is reused until the nodes change (see
     * {@link PeerCheckCache}).
     */
    public static Set<InetAddressAndPort> nodesNotSupportingRead(String keyspace, ConsistencyLevel consistency)
    {
        return readChecks.get(keyspace, consistency);
    }

    private static Set<InetAddressAndPort> checkRead(String keyspace, @Nullable String datacenter)
    {
        return nodesNotSupporting(readEndpoints(keyspace, datacenter), DataStaxFeatureSupport::supportsLike, false);
    }

    /**
     * Whether a node on the given messaging version evaluates LIKE as this node does: DS 22 or later, or a DSE peer of a
     * DSE mode, for which DseReadGuard refuses the patterns DSE evaluates differently.
     */
    private static boolean supportsLike(int version)
    {
        return MessagingService.isDataStax22OrLater(version) || DseCompat.isPre40Layout(DseCompat.dialectFor(version));
    }

    /**
     * As {@link #nodesNotSupportingRead}, for the nodes that aren't on a 5.0 messaging version (see
     * {@link MessagingService#isVersion50OrLater}). At NODE_LOCAL only this node is checked.
     */
    public static Set<InetAddressAndPort> nodesBefore50ForRead(String keyspace, ConsistencyLevel consistency)
    {
        if (consistency == ConsistencyLevel.NODE_LOCAL)
            return nodesNotSupporting(Collections.emptySet(), MessagingService::isVersion50OrLater, false);
        return read50Checks.get(keyspace, consistency);
    }

    private static Set<InetAddressAndPort> checkRead50(String keyspace, @Nullable String datacenter)
    {
        return nodesNotSupporting(readEndpoints(keyspace, datacenter), MessagingService::isVersion50OrLater, false);
    }

    /**
     * Returns the nodes of the given keyspace that a read can contact: those of the given datacenter, or every node if
     * it's {@code null}.
     */
    public static Set<InetAddressAndPort> readEndpoints(String keyspace, @Nullable String datacenter)
    {
        Set<InetAddressAndPort> scoped = new HashSet<>();
        Locator locator = DatabaseDescriptor.getLocator();
        for (InetAddressAndPort endpoint : StorageService.instance.getEndpointsForKeyspace(keyspace))
        {
            if (datacenter == null || datacenter.equals(locator.location(endpoint).datacenter))
                scoped.add(endpoint);
        }
        return scoped;
    }

    /**
     * Refuses a query option that needs this node and the nodes of the given keyspace that a read at the given
     * consistency level can contact (none at NODE_LOCAL, those of this node's datacenter at LOCAL_ONE, LOCAL_QUORUM
     * and LOCAL_SERIAL, every node otherwise) on a messaging version that supports it, as this node's version and its
     * messaging connections to them show: a node without such a connection isn't refused. Nothing is checked with
     * {@code new_feature_peer_version_check: none}.
     *
     * @throws InvalidRequestException with the given message if a node is on a version that doesn't support it
     */
    public static void checkConnectionsSupport(String keyspace, ConsistencyLevel consistency, IntPredicate accepted, String message)
    {
        if (DatabaseDescriptor.getNewFeaturePeerVersionCheck() == Config.NewFeaturePeerVersionCheck.none)
            return;

        if (!accepted.test(MessagingService.current_version))
            throw new InvalidRequestException(message);

        if (consistency == ConsistencyLevel.NODE_LOCAL)
            return;

        MessagingService messaging = MessagingService.instance();
        String datacenter = consistency.isDatacenterLocal() ? DatabaseDescriptor.getLocalDataCenter() : null;
        for (InetAddressAndPort node : readEndpoints(keyspace, datacenter))
        {
            if (messaging.hasConnectionWithVersionNotMatching(node, accepted))
                throw new InvalidRequestException(message);
        }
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
        return bytesLimitChecks.get(consistency);
    }

    private static boolean checkBytesLimits(@Nullable String datacenter)
    {
        if (!MessagingService.supportsBytesLimit(MessagingService.current_version))
            return false;

        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        Locator locator = DatabaseDescriptor.getLocator();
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
     * DataStax before 6.0, as it announced a messaging version that counts so
     * ({@link MessagingService#countsBytesAsDataStax50}) or, if its version isn't known, it isn't registered at a cluster
     * metadata version. Otherwise every node runs 6.0, DataStax or Apache, and they count as Apache 6.0 does.
     */
    public static boolean countsBytesAsDataStax50()
    {
        return bytesCountChecks.get();
    }

    private static boolean checkDataStax50BytesCount()
    {
        if (MessagingService.countsBytesAsDataStax50(MessagingService.current_version))
            return true;

        ClusterMetadata metadata = ClusterMetadata.currentNullable();
        if (metadata == null)
            return false;

        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        MessagingService messaging = MessagingService.instance();
        Directory directory = metadata.directory;
        for (NodeId id : directory.peerIds())
        {
            InetAddressAndPort node = directory.endpoint(id);
            if (node.equals(local) || directory.peerState(id) == NodeState.LEFT)
                continue;
            Integer version = messaging.versions.getRawIfKnown(node);
            if (version == null ? !directory.version(id).isUpgraded() : MessagingService.countsBytesAsDataStax50(version))
                return true;
        }
        return false;
    }

    /**
     * Whether a node of the cluster that hasn't left speaks a messaging version before 5.0 (see
     * {@link MessagingService#isVersion50OrLater}). A node whose messaging version isn't known counts while it's alive.
     */
    public static boolean hasNodesBefore50()
    {
        return before50Checks.get();
    }

    private static boolean checkNodesBefore50()
    {
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        Directory directory = ClusterMetadata.current().directory;
        for (InetAddressAndPort node : directory.allAddresses())
        {
            if (node.equals(local) || directory.peerState(node) == NodeState.LEFT)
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
        return before60Checks.get();
    }

    private static Set<InetAddressAndPort> checkNodesBefore60()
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
     * Returns the nodes among the given endpoints, plus this node, that can't be relied on to support the features.
     *
     * @param endpoints the nodes involved, which may include this node
     * @param supportedVersion whether a messaging version supports the features
     * @param unknownIsUnsupported whether a node with an unknown messaging version counts as not supporting the
     * features even when it isn't alive
     * @return the nodes that can't be relied on to support the features, empty if there are none
     */
    public static Set<InetAddressAndPort> nodesNotSupporting(Iterable<InetAddressAndPort> endpoints,
                                                             IntPredicate supportedVersion,
                                                             boolean unknownIsUnsupported)
    {
        Set<InetAddressAndPort> nodes = new HashSet<>();

        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        if (!supportedVersion.test(MessagingService.current_version))
            nodes.add(local);

        for (InetAddressAndPort node : endpoints)
        {
            if (node.equals(local) || nodes.contains(node))
                continue;

            if (!supports(node, supportedVersion, unknownIsUnsupported))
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
     */
    public static Set<InetAddressAndPort> nodesNotSupportingBlobIndexes(Directory directory)
    {
        Set<InetAddressAndPort> nodes = new HashSet<>();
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

    /**
     * Whether the given peer supports what the given messaging versions support: the version it announced and every
     * connection to it are supported. A peer whose version isn't known doesn't while it's alive, or always if
     * {@code unknownIsUnsupported}.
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

        // A node whose version isn't known counts only while it's alive, as it's about to announce it, unless every
        // node must be shown to support the features (a schema change also reaches the nodes that are down). Versions
        // are only kept in memory: after a restart of this node, a node that is still down is unknown until it's back.
        if (unknownIsUnsupported)
            return false;

        // A ring member that Nodes doesn't know has never had its gossip state installed here: gossip records a node in
        // Nodes when it installs its state (Gossiper#putEndpointState), before the node can be marked alive. So the
        // failure detector shouldn't be asked about it (it would log an "Unknown endpoint" error).
        IPeerInfo peer = Nodes.peers().get(node);
        if (peer == null || peer.isRemoved())
            return true;

        return !IFailureDetector.instance.isAlive(node);
    }
}
