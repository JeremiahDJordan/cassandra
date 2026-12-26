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
package org.apache.cassandra.tcm.migration;

import java.net.UnknownHostException;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IFailureDetector;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Follows the ring of a node in gossip mode, before its first epoch: a change of a gossip state the cluster metadata is
 * derived from queues a derivation, and the gossip side of a ring change runs as DataStax 5.0's handlers run it. The
 * node a replacement replaced, and an endpoint whose tokens a node that started later took over, is removed from gossip
 * and evicted once that node is normal, unless it is alive; this node restores the replicas of an endpoint a DataStax
 * 5.0 node removes ({@link GossipReplicaRestoration}); an endpoint that left or was removed is removed from gossip, its
 * peers rows are removed and, if it was in the ring, its hints are dropped. Address and version changes are handled by
 * {@link GossipCMSListener}. The directory is derived on its own thread after gossip applies the states, so a callback
 * must not expect the derived directory to reflect the endpoint it is handling yet.
 */
public class GossipRingListener extends GossipCMSListener
{
    private static final Logger logger = LoggerFactory.getLogger(GossipRingListener.class);

    // a replacement and the node it announced it replaces, as DataStax 5.0 records them; on the gossip stage only
    private final Map<InetAddressAndPort, InetAddressAndPort> replacing = new HashMap<>();

    private static final Set<ApplicationState> RING_STATES = EnumSet.of(ApplicationState.STATUS,
                                                                        ApplicationState.STATUS_WITH_PORT,
                                                                        ApplicationState.TOKENS,
                                                                        ApplicationState.HOST_ID,
                                                                        ApplicationState.DC,
                                                                        ApplicationState.RACK,
                                                                        ApplicationState.REMOVAL_COORDINATOR);

    @Override
    public void onChange(InetAddressAndPort endpoint, ApplicationState state, VersionedValue value)
    {
        super.onChange(endpoint, state, value);
        if (!RING_STATES.contains(state) || !isGossipMode())
            return;

        EndpointState epState = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
        boolean isStatus = state == ApplicationState.STATUS_WITH_PORT
                           || (state == ApplicationState.STATUS && (epState == null || epState.getApplicationState(ApplicationState.STATUS_WITH_PORT) == null));
        // the ring before the derivation queued here, which may publish this status first
        ClusterMetadata metadata = ClusterMetadata.current();
        String[] pieces = isStatus ? value.splitValue() : null;
        if (pieces != null && VersionedValue.STATUS_MOVING.equals(pieces[0]))
            logger.debug("Node {} state {}, tokens {}", endpoint, VersionedValue.STATUS_MOVING, tokens(metadata, endpoint));
        if (!isStatus || epState == null || endpoint.equals(FBUtilities.getBroadcastAddressAndPort()))
        {
            ringChanged();
            return;
        }

        switch (pieces[0])
        {
            case VersionedValue.STATUS_BOOTSTRAPPING_REPLACE:
                InetAddressAndPort original = address(pieces);
                if (original != null)
                {
                    replacing.put(endpoint, original);
                    logger.debug("Node {} is replacing {}, tokens {}", endpoint, original, Gossiper.instance.getTokensFor(endpoint, metadata.partitioner));
                }
                ringChanged();
                break;
            case VersionedValue.STATUS_NORMAL:
            case VersionedValue.SHUTDOWN:
                evictReplaced(endpoint, metadata);
                ringChanged();
                break;
            case VersionedValue.REMOVING_TOKEN:
                ringChanged();
                // after the derivation just queued, which shows the node as removing
                GossipReplicaRestoration.restoreLater(endpoint);
                break;
            case VersionedValue.STATUS_LEFT:
            case VersionedValue.REMOVED_TOKEN:
                replacing.remove(endpoint);
                ringChanged();
                excise(endpoint, pieces, metadata);
                break;
            default:
                ringChanged();
        }
    }

    @Override
    public void onRemove(InetAddressAndPort endpoint)
    {
        // a replacement that failed, as DataStax 5.0 forgets it when it leaves gossip
        replacing.remove(endpoint);
        // after the gossip stage's current task, which removes the endpoint's state after notifying this
        if (isGossipMode())
            Stage.GOSSIP.executor().execute(GossipRingListener::ringChanged);
    }

    /**
     * Queues a derivation of the cluster metadata from the current endpoint states, as a change of a ring state does.
     */
    public static void ringChanged()
    {
        GossipMetadataPublisher.instance.gossipChanged();
    }

    private static boolean isGossipMode()
    {
        return ClusterMetadata.current().epoch.is(Epoch.UPGRADE_GOSSIP);
    }

    static void logCompletedReplacement(InetAddressAndPort replacement, InetAddressAndPort replaced, Collection<Token> tokens)
    {
        logger.info("Node {} will complete replacement of {} for tokens {}", replacement, replaced, tokens);
        for (Token token : tokens)
            logger.warn("Token {} changing ownership from {} to {}", token, replaced, replacement);
    }

    private static Collection<Token> tokens(ClusterMetadata metadata, InetAddressAndPort endpoint)
    {
        NodeId node = metadata.directory.peerId(endpoint);
        return node == null ? Collections.emptyList() : metadata.tokenMap.tokens(node);
    }

    @Nullable
    private static InetAddressAndPort address(String[] pieces)
    {
        try
        {
            return pieces.length < 2 ? null : InetAddressAndPort.getByName(pieces[1]);
        }
        catch (UnknownHostException e)
        {
            return null;
        }
    }

    /**
     * Removes from gossip the node the replacement replaced, as DataStax 5.0 removes it from its ring once the
     * replacement is normal, and the endpoints whose tokens all went to nodes that started later; not a node that is
     * alive, whose replacement DataStax 5.0 doesn't complete.
     */
    private void evictReplaced(InetAddressAndPort endpoint, ClusterMetadata metadata)
    {
        Set<InetAddressAndPort> replaced = new HashSet<>();
        InetAddressAndPort original = replacing.remove(endpoint);
        if (original != null && Gossiper.instance.getEndpointStateForEndpoint(original) != null)
            replaced.add(original);
        Map<InetAddressAndPort, EndpointState> states = GossipMetadataPublisher.withoutRemovedDuplicates(Gossiper.instance.getEndpointStates(),
                                                                                                         Gossiper.instance::isQuarantined);
        replaced.addAll(GossipHelper.ringIdentity(states, metadata.partitioner, metadata.directory, metadata.tokenMap).replaced);
        for (InetAddressAndPort node : replaced)
        {
            if (IFailureDetector.instance.isAlive(node))
            {
                logger.error("Node {} cannot complete the replacement of {}, which is alive; not removing it from gossip", endpoint, node);
                continue;
            }
            if (node.equals(original))
                logCompletedReplacement(endpoint, node, Gossiper.instance.getTokensFor(endpoint, metadata.partitioner));
            logger.info("Endpoint {} was replaced by {}; removing it from gossip", node, endpoint);
            GossipHelper.removeAndEvict(node);
        }
    }

    // the host id of the node the directory has at the endpoint before the derivation this status queues, as DataStax
    // 5.0 drops hints only for a ring member
    private static void excise(InetAddressAndPort endpoint, String[] pieces, ClusterMetadata metadata)
    {
        NodeId node = metadata.directory.peerId(endpoint);
        // The new owners have streamed the data of a node that left from it, so they lack the writes that there are hints
        // for, and these are written again for them. After a removal they have streamed from the other replicas.
        if (node != null && pieces[0].equals(VersionedValue.REMOVED_TOKEN))
        {
            UUID hostId = metadata.directory.hostId(node);
            // enough time for writes to expire and the timeout callbacks, which write most hints, to fire
            long delay = DatabaseDescriptor.getMinRpcTimeout(MILLISECONDS) + DatabaseDescriptor.getWriteRpcTimeout(MILLISECONDS);
            ScheduledExecutors.optionalTasks.schedule(() -> HintsService.instance.excise(hostId), delay, MILLISECONDS);
        }
        if (pieces[0].equals(VersionedValue.REMOVED_TOKEN) && pieces.length > 2)
            Gossiper.instance.addExpireTimeForEndpoint(endpoint, Gossiper.extractExpireTime(pieces));
        logger.info("Removing {}, which {}", endpoint, pieces[0].equals(VersionedValue.STATUS_LEFT) ? "left the ring" : "was removed");
        Gossiper.instance.removeEndpoint(endpoint);
        Nodes.peers().remove(endpoint, true, false);
    }
}
