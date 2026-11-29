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
package org.apache.cassandra.tcm.migration;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IFailureDetector;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.EndpointsByReplica;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.streaming.StreamState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Restores the replicas of a node a DataStax 5.0 node removes, as a DataStax 5.0 node does when its gossip shows the
 * node as {@code removing} ({@code StorageService.restoreReplicaCount}): this node fetches the ranges it gains once
 * every leaving node and the removed one are gone, from a live replica of each, and then tells the removal coordinator,
 * also when streaming failed, which completes the removal once every gaining node has.
 */
public final class GossipReplicaRestoration
{
    private static final Logger logger = LoggerFactory.getLogger(GossipReplicaRestoration.class);

    private GossipReplicaRestoration()
    {
    }

    /**
     * Restores the replicas of the removed endpoint once the cluster metadata the publisher derives next shows it as
     * removing; while the publisher is frozen, after it is unfrozen.
     */
    public static void restoreLater(InetAddressAndPort removed)
    {
        GossipMetadataPublisher.instance.submit(publisher -> {
            restore(publisher, removed);
            return null;
        });
    }

    private static void restore(GossipMetadataPublisher publisher, InetAddressAndPort removed)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        if (!metadata.epoch.is(Epoch.UPGRADE_GOSSIP))
            return;
        // the published ring may miss changes gossip shows while the publisher is frozen
        if (publisher.isFrozen())
        {
            logger.info("Restoring the replicas of {} once the metadata service initialization ends", removed);
            publisher.afterUnfreeze(p -> {
                restore(p, removed);
                return null;
            });
            return;
        }
        NodeId removedNode = metadata.directory.peerId(removed);
        if (removedNode == null || metadata.directory.peerState(removedNode) != NodeState.LEAVING || !isRemoving(removed))
        {
            logger.warn("Not restoring the replicas of {}, which the ring doesn't show as removing", removed);
            return;
        }
        InetAddressAndPort coordinator = coordinator(metadata, removed);
        if (coordinator == null)
        {
            logger.warn("Not restoring the replicas of {}, whose removal coordinator is unknown", removed);
            return;
        }

        StreamPlan stream;
        try
        {
            stream = plan(metadata, removedNode);
        }
        catch (RuntimeException e)
        {
            logger.error("Failed to plan the restoration of the replicas of {}", removed, e);
            confirm(coordinator);
            return;
        }
        logger.info("Restoring the replicas of {}, which {} removes", removed, coordinator);
        // the stream connects to its sources when it starts, which the publisher doesn't wait for
        Stage.MISC.executor().execute(() -> {
            try
            {
                stream.execute().addCallback((StreamState state) -> confirm(coordinator),
                                             failure -> {
                                                 logger.warn("Streaming to restore replica count failed", failure);
                                                 // the coordinator is told also then
                                                 confirm(coordinator);
                                             });
            }
            catch (RuntimeException e)
            {
                logger.warn("Streaming to restore replica count failed", e);
                confirm(coordinator);
            }
        });
    }

    /** Fetches what this node gains, from the closest live replica of each range. */
    private static StreamPlan plan(ClusterMetadata metadata, NodeId removedNode)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        Map<ReplicationParams, EndpointsByReplica> changed = GossipPendingRanges.changedReplicasForLeaving(metadata, removedNode, metadata.schema.getKeyspaces());
        StreamPlan stream = new StreamPlan(StreamOperation.RESTORE_REPLICA_COUNT);
        for (KeyspaceMetadata keyspace : metadata.schema.getKeyspaces())
        {
            EndpointsByReplica changedReplicas = changed.get(keyspace.params.replication);
            if (changedReplicas == null)
                continue;
            // by source, the replicas this node gains that the source has fully, then transiently
            Map<InetAddressAndPort, List<Replica>> full = new HashMap<>();
            Map<InetAddressAndPort, List<Replica>> transientReplicas = new HashMap<>();
            for (Map.Entry<Replica, Replica> entry : changedReplicas.flattenEntries())
            {
                if (!entry.getValue().endpoint().equals(self))
                    continue;
                Replica source = liveSource(metadata, keyspace.params.replication, entry.getKey(), entry.getValue());
                if (source == null)
                    logger.warn("Didn't find live replica to restore replication for {}", entry.getValue());
                else
                    (source.isFull() ? full : transientReplicas).computeIfAbsent(source.endpoint(), e -> new ArrayList<>()).add(entry.getValue());
            }
            Set<InetAddressAndPort> sources = new HashSet<>(full.keySet());
            sources.addAll(transientReplicas.keySet());
            for (InetAddressAndPort source : sources)
            {
                RangesAtEndpoint fullRanges = unwrapped(self, full.getOrDefault(source, Collections.emptyList()));
                RangesAtEndpoint transientRanges = unwrapped(self, transientReplicas.getOrDefault(source, Collections.emptyList()));
                logger.debug("Requesting from {} full replicas {} transient replicas {}", source, fullRanges, transientRanges);
                stream.requestRanges(source, keyspace.name, fullRanges, transientRanges);
            }
        }
        return stream;
    }

    // two ranges of the removed node can give one gained replica, which the builder keeps once, as in DataStax 5.0
    private static RangesAtEndpoint unwrapped(InetAddressAndPort self, List<Replica> replicas)
    {
        RangesAtEndpoint.Builder builder = RangesAtEndpoint.builder(self);
        for (Replica replica : replicas)
        {
            for (Range<Token> range : replica.range().unwrap())
                builder.add(new Replica(self, range, replica.isFull()));
        }
        return builder.build();
    }

    private static boolean isRemoving(InetAddressAndPort endpoint)
    {
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
        return state != null && state.getStatus().equals(VersionedValue.REMOVING_TOKEN);
    }

    @Nullable
    private static InetAddressAndPort coordinator(ClusterMetadata metadata, InetAddressAndPort removed)
    {
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(removed);
        VersionedValue value = state == null ? null : state.getApplicationState(ApplicationState.REMOVAL_COORDINATOR);
        if (value == null)
            return null;
        String[] pieces = value.splitValue();
        NodeId coordinator = pieces.length < 2 ? null : metadata.directory.nodeIdFromHostId(UUID.fromString(pieces[1]));
        return coordinator == null ? null : metadata.directory.endpoint(coordinator);
    }

    /** The closest live replica of the removed node's range, other than this node, as DataStax 5.0 picks it. */
    @Nullable
    private static Replica liveSource(ClusterMetadata metadata, ReplicationParams replication, Replica removedReplica, Replica gained)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        EndpointsForRange possibleReplicas = metadata.placement(replication).reads.forRange(removedReplica.range().right).get();
        EndpointsForRange sorted = DatabaseDescriptor.getNodeProximity().sortedByProximity(self, possibleReplicas);
        for (Replica possible : sorted)
        {
            if (possible.endpoint().equals(self) || (gained.isFull() && !possible.isFull()))
                continue;
            if (IFailureDetector.instance.isAlive(possible.endpoint()))
                return possible;
            logger.debug("Skipping down replica {}", possible);
        }
        return null;
    }

    /**
     * Tells the coordinator, again after each timeout while it is up, as DataStax 5.0's
     * {@code sendReplicationNotification}; the callback sends the next attempt, so no thread waits for an answer.
     */
    private static void confirm(InetAddressAndPort coordinator)
    {
        if (!IFailureDetector.instance.isAlive(coordinator))
        {
            logger.warn("Not notifying {} of replication completion, which is down", coordinator);
            return;
        }
        logger.debug("Notifying {} of replication completion", coordinator);
        MessagingService.instance().sendWithCallback(Message.out(Verb.REPLICATION_DONE_REQ, NoPayload.noPayload), coordinator, new RequestCallback<NoPayload>()
        {
            @Override
            public void onResponse(Message<NoPayload> response)
            {
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailure failure)
            {
                if (failure.reason == RequestFailureReason.TIMEOUT)
                    confirm(coordinator);
                else
                    logger.warn("Failed to notify {} of replication completion: {}", coordinator, failure);
            }

            @Override
            public boolean invokeOnFailure()
            {
                return true;
            }
        });
    }
}
