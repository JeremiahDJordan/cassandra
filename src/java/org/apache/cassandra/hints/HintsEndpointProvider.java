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
package org.apache.cassandra.hints;

import java.util.Optional;
import java.util.UUID;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IFailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.EndpointMessagingVersions;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_HINTS_ENDPOINT_PROVIDER;

/**
 * Provide endpoint info and host info for hints. It's used by CNDB to support cross-region hints
 */
public interface HintsEndpointProvider
{
    static final Logger LOGGER = LoggerFactory.getLogger(HintsDispatcher.class);

    HintsEndpointProvider instance = CUSTOM_HINTS_ENDPOINT_PROVIDER.isPresent()
                                     ? FBUtilities.construct(CUSTOM_HINTS_ENDPOINT_PROVIDER.getString(),
                                                             "Hinted Handoff Endpoint Provider")
                                     : new DefaultHintsEndpointProvider();

    boolean isSameSchemaVersion(UUID hostId);

    default boolean isSameSchemaVersion(InetAddressAndPort endpoint)
    {
        // a node that has left the ring has no host id, but keeps its gossip state while it transfers its hints
        UUID hostId = hostForEndpoint(endpoint);
        if (hostId != null)
            return isSameSchemaVersion(hostId);
        UUID peerVersion = Gossiper.instance.getGossipedSchemaVersion(endpoint);
        return peerVersion != null && peerVersion.equals(Schema.instance.getVersion());
    }

    boolean isAlive(UUID hostId);

    /**
     * Whether the host has left the cluster, so that its hints are written again for the current replicas.
     */
    default boolean hasLeft(UUID hostId)
    {
        return false;
    }

    /**
     * Whether the host is leaving the cluster and refuses hints, see {@link HintVerbHandler}.
     */
    default boolean isLeaving(UUID hostId)
    {
        return false;
    }

    InetAddressAndPort endpointForHost(UUID hostId);

    UUID hostForEndpoint(InetAddressAndPort endpoint);

    Optional<Integer> versionForEndpoint(InetAddressAndPort endpoint);

    class DefaultHintsEndpointProvider implements HintsEndpointProvider
    {
        @Override
        public InetAddressAndPort endpointForHost(UUID hostId)
        {
            return StorageService.instance.getEndpointForHostId(hostId);
        }

        @Override
        public UUID hostForEndpoint(InetAddressAndPort endpoint)
        {
            return StorageService.instance.getHostIdForEndpoint(endpoint);
        }

        @Override
        public Optional<Integer> versionForEndpoint(InetAddressAndPort endpoint)
        {
            EndpointMessagingVersions versions = MessagingService.instance().versions;
            if (versions.knows(endpoint))
            {
                try
                {
                    return Optional.of(versions.getRaw(endpoint));
                }
                catch (Exception e)
                {
                    LOGGER.debug("Failed to get raw version for endpoint {}", endpoint, e);
                }
            }
            return Optional.empty();
        }

        @Override
        public boolean isSameSchemaVersion(UUID hostId)
        {
            InetAddressAndPort peer = this.endpointForHost(hostId);
            UUID peerVersion = peer == null ? null : Gossiper.instance.getGossipedSchemaVersion(peer);
            return peerVersion != null && peerVersion.equals(Schema.instance.getVersion());
        }

        @Override
        public boolean isAlive(UUID hostId)
        {
            InetAddressAndPort address = this.endpointForHost(hostId);
            return address != null && IFailureDetector.instance.isAlive(address);
        }

        /**
         * Nodes that have left keep their address in the cluster metadata, in the gossip modes until gossip forgets them.
         * There, a node that isn't in the metadata can also be one that this node hasn't heard of yet.
         */
        @Override
        public boolean hasLeft(UUID hostId)
        {
            ClusterMetadata metadata = ClusterMetadata.current();
            NodeState state = state(metadata, hostId);
            return state == NodeState.LEFT || (state == null && !metadata.epoch.isBefore(Epoch.FIRST));
        }

        @Override
        public boolean isLeaving(UUID hostId)
        {
            ClusterMetadata metadata = ClusterMetadata.current();
            return !metadata.epoch.isBefore(Epoch.FIRST) && state(metadata, hostId) == NodeState.LEAVING;
        }

        @Nullable
        private static NodeState state(ClusterMetadata metadata, UUID hostId)
        {
            NodeId nodeId = NodeId.isValidNodeId(hostId) ? NodeId.fromUUID(hostId) : metadata.directory.nodeIdFromHostId(hostId);
            return nodeId == null ? null : metadata.directory.peerState(nodeId);
        }
    }
}
