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
import java.util.Iterator;
import java.util.Set;
import java.util.function.IntPredicate;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.nodes.IPeerInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Tells whether the nodes a read can contact support a DataStax-only feature of it, such as a query option that older
 * nodes can't read, by the messaging versions they announced and those of our connections to them.
 */
public final class DataStaxFeatureSupport
{
    private DataStaxFeatureSupport()
    {
    }

    /**
     * Returns the nodes that a read of the given keyspace at the given consistency level can contact, plus this node,
     * that don't have JSON indexes (see {@link #nodesNotSupportingInAnyMode}).
     */
    public static Set<InetAddressAndPort> nodesWithoutJsonIndexForRead(String keyspace, ConsistencyLevel consistency)
    {
        return nodesNotSupportingInAnyMode(keyspace, consistency, MessagingService::supportsDataStax23Features);
    }

    /**
     * Returns the nodes that a schema change of the given keyspace reaches, which is every node: the endpoints with a
     * host ID, which include the ring members, and the other peers known to {@link Nodes}, such as joining nodes. A node
     * that is down gets it when it comes back.
     */
    public static Set<InetAddressAndPort> nodesOfSchemaChange(String keyspace)
    {
        Set<InetAddressAndPort> nodes = new HashSet<>(StorageService.instance.getTokenMetadataForKeyspace(keyspace).getAllEndpoints());
        for (Iterator<IPeerInfo> iter = Nodes.peers().get().iterator(); iter.hasNext(); )
        {
            IPeerInfo peer = iter.next();
            if (!peer.isRemoved())
                nodes.add(peer.getPeerAddressAndPort());
        }
        return nodes;
    }

    /**
     * Refuses a query option that needs the nodes the read can contact on the given messaging version or later (see
     * {@link #nodesNotSupporting}).
     *
     * @throws InvalidRequestException with the given message if a node doesn't support the option
     */
    public static void checkReadSupport(String keyspace, ConsistencyLevel consistency, int version, String message)
    {
        if (!nodesNotSupporting(keyspace, consistency, v -> v >= version).isEmpty())
            throw new InvalidRequestException(message);
    }

    /**
     * Returns the nodes that a read of the given keyspace at the given consistency level can contact, plus this node,
     * that don't support what the given messaging versions support: only this node at NODE_LOCAL, the nodes of this
     * node's datacenter at LOCAL_ONE, LOCAL_QUORUM and LOCAL_SERIAL, every node in the ring otherwise, replica or not.
     * With {@code new_feature_peer_version_check: none} only this node is checked. No node is returned for a local or
     * virtual keyspace, nor in the DSE modes, where {@link org.apache.cassandra.service.DseReadGuard} refuses a read of
     * the replicas that carries the feature.
     */
    public static Set<InetAddressAndPort> nodesNotSupporting(String keyspace, ConsistencyLevel consistency, IntPredicate supportedVersion)
    {
        return DseCompat.enabled() ? Collections.emptySet()
                                   : nodesNotSupportingInAnyMode(keyspace, consistency, supportedVersion);
    }

    /**
     * Same as {@link #nodesNotSupporting(String, ConsistencyLevel, IntPredicate)}, but with the nodes of the DSE modes
     * too, for what {@link org.apache.cassandra.service.DseReadGuard} doesn't check.
     */
    public static Set<InetAddressAndPort> nodesNotSupportingInAnyMode(String keyspace, ConsistencyLevel consistency, IntPredicate supportedVersion)
    {
        if (Schema.isKeyspaceWithLocalStrategy(keyspace))
            return Collections.emptySet();

        Set<InetAddressAndPort> nodes = new HashSet<>();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        if (!supportedVersion.test(MessagingService.featureVersion()))
            nodes.add(local);

        if (consistency == ConsistencyLevel.NODE_LOCAL || !checksPeers())
            return nodes;

        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        String datacenter = consistency.isDatacenterLocal() ? DatabaseDescriptor.getLocalDataCenter() : null;
        for (InetAddressAndPort node : StorageService.instance.getTokenMetadataForKeyspace(keyspace).getAllEndpoints())
        {
            if (!node.equals(local)
                && (datacenter == null || datacenter.equals(snitch.getDatacenter(node)))
                && !supports(node, supportedVersion, false))
                nodes.add(node);
        }
        return nodes;
    }

    /**
     * Returns the nodes among the given ones, plus this node, that don't support what the given messaging versions
     * support. For a change that also reaches the nodes that are down, such as one of the schema: a node whose version
     * isn't known counts, as after a restart of this node, which only keeps the versions in memory. With
     * {@code new_feature_peer_version_check: none} only this node is checked.
     */
    public static Set<InetAddressAndPort> nodesNotSupporting(Iterable<InetAddressAndPort> endpoints, IntPredicate supportedVersion)
    {
        Set<InetAddressAndPort> nodes = new HashSet<>();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        if (!supportedVersion.test(MessagingService.featureVersion()))
            nodes.add(local);

        if (!checksPeers())
            return nodes;

        for (InetAddressAndPort node : endpoints)
        {
            if (!node.equals(local) && !supports(node, supportedVersion, true))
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

        // the failure detector logs an error for a node without a gossip state, such as one of a custom token metadata provider
        return Gossiper.instance.getEndpointStateForEndpoint(node) == null || !IFailureDetector.instance.isAlive(node);
    }
}
