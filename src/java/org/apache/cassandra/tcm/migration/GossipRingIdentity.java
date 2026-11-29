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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.ownership.TokenMap;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The nodes of a ring in gossip mode, as DataStax 5.0 tells them from the gossip states of the endpoints
 * ({@code StorageService.handleStateNormal}): of two endpoints with the same host id, the one that started later is the
 * node, and the local endpoint always is; of two ring members announcing the same token, the one the previous directory
 * has replacing a node owns it, otherwise the one that started later, and a ring member left without any of the tokens
 * it announces was replaced and isn't a node any more. With equal generations, the endpoint the previous directory has
 * for the host id keeps it, and a token stays with the endpoint that was a node, then goes to the lower address.
 * <p>
 * Node ids are assigned again by every derivation of the cluster metadata, so {@link #nodes} identifies the nodes of
 * cluster metadata in gossip mode by host id, to compare it between nodes.
 */
public final class GossipRingIdentity
{
    private static final Logger logger = LoggerFactory.getLogger(GossipRingIdentity.class);

    // the statuses of nodes that own their tokens: leaving, removed and moving nodes keep them until they are gone
    private static final Set<String> RING_MEMBER_STATUSES = ImmutableSet.of(VersionedValue.STATUS_NORMAL,
                                                                            VersionedValue.SHUTDOWN,
                                                                            VersionedValue.HIBERNATE,
                                                                            VersionedValue.STATUS_LEAVING,
                                                                            VersionedValue.REMOVING_TOKEN,
                                                                            VersionedValue.STATUS_MOVING);

    /** The endpoints that are nodes, one per host id, with their states. */
    public final Map<InetAddressAndPort, EndpointState> endpoints;
    /** The state an endpoint without a status keeps: the one it had in the ring, as after a restart. */
    private final Map<InetAddressAndPort, NodeState> statelessRingMembers;
    /** Endpoints whose host id an endpoint that started later has. */
    public final Set<InetAddressAndPort> duplicates;
    /** Ring members whose tokens all belong to ring members that started later. */
    public final Set<InetAddressAndPort> replaced;
    private final Map<InetAddressAndPort, List<Token>> tokens;

    private GossipRingIdentity(Map<InetAddressAndPort, EndpointState> endpoints,
                               Map<InetAddressAndPort, NodeState> statelessRingMembers,
                               Set<InetAddressAndPort> duplicates,
                               Set<InetAddressAndPort> replaced,
                               Map<InetAddressAndPort, List<Token>> tokens)
    {
        this.endpoints = Collections.unmodifiableMap(endpoints);
        this.statelessRingMembers = statelessRingMembers;
        this.duplicates = Collections.unmodifiableSet(duplicates);
        this.replaced = Collections.unmodifiableSet(replaced);
        this.tokens = tokens;
    }

    /**
     * @param states the gossip states of endpoints with a host id
     */
    public static GossipRingIdentity of(Map<InetAddressAndPort, EndpointState> states, IPartitioner partitioner, Directory previous)
    {
        return of(states, partitioner, previous, Collections.emptyMap());
    }

    /**
     * An endpoint without a status keeps the state the previous directory has for its host id at that endpoint, if it
     * was in the ring, as a DataStax 5.0 node keeps a restarting node in its ring, with a move in flight, until its
     * status arrives. Without a previous directory, as when this node starts, such an endpoint is in the
     * ring if {@code stored} has it, as DataStax 5.0 loads its ring from the peers tables when it starts.
     *
     * @param states the gossip states of endpoints with a host id
     * @param stored the host ids of the peers stored with tokens
     */
    public static GossipRingIdentity of(Map<InetAddressAndPort, EndpointState> states, IPartitioner partitioner, Directory previous, Map<InetAddressAndPort, UUID> stored)
    {
        Set<InetAddressAndPort> duplicates = new HashSet<>();
        Map<InetAddressAndPort, EndpointState> endpoints = withoutDuplicateHostIds(states, previous, duplicates);
        Map<InetAddressAndPort, NodeState> statelessRingMembers = new HashMap<>();
        Map<Token, InetAddressAndPort> owners = new HashMap<>();
        Map<InetAddressAndPort, List<Token>> announced = new HashMap<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : endpoints.entrySet())
        {
            InetAddressAndPort endpoint = entry.getKey();
            String status = entry.getValue().getStatus();
            if (status.isEmpty())
            {
                UUID hostId = UUID.fromString(entry.getValue().getApplicationState(ApplicationState.HOST_ID).value);
                NodeId id = previous.nodeIdFromHostId(hostId);
                NodeState state = id == null ? null : previous.peerState(id);
                if (id != null && previous.endpoint(id).equals(endpoint) && (state == NodeState.JOINED || state == NodeState.LEAVING || state == NodeState.MOVING))
                    statelessRingMembers.put(endpoint, state);
                else if (previous.isEmpty() && hostId.equals(stored.get(endpoint)))
                    statelessRingMembers.put(endpoint, NodeState.JOINED);
                else
                    continue;
            }
            else if (!RING_MEMBER_STATUSES.contains(status))
            {
                continue;
            }
            Collection<Token> endpointTokens = entry.getValue().getTokens(partitioner);
            announced.put(endpoint, endpointTokens == null ? Collections.emptyList() : new ArrayList<>(endpointTokens));
            for (Token token : announced.get(endpoint))
            {
                InetAddressAndPort owner = owners.get(token);
                if (owner == null || takesToken(endpoint, owner, endpoints, previous))
                {
                    if (owner != null)
                        logger.debug("Nodes {} and {} have the same token {}; {} is the owner", endpoint, owner, token, endpoint);
                    owners.put(token, endpoint);
                }
            }
        }

        Map<InetAddressAndPort, List<Token>> tokens = new HashMap<>();
        owners.forEach((token, owner) -> tokens.computeIfAbsent(owner, e -> new ArrayList<>()).add(token));
        Set<InetAddressAndPort> replaced = new HashSet<>();
        for (Map.Entry<InetAddressAndPort, List<Token>> entry : announced.entrySet())
        {
            if (!entry.getValue().isEmpty() && !tokens.containsKey(entry.getKey()))
            {
                logger.debug("Ring member {} has none of its tokens {}; it was replaced", entry.getKey(), entry.getValue());
                replaced.add(entry.getKey());
            }
        }
        endpoints.keySet().removeAll(replaced);
        return new GossipRingIdentity(endpoints, statelessRingMembers, duplicates, replaced, tokens);
    }

    /**
     * The ring tokens the endpoint owns, empty if it isn't a ring member.
     */
    public List<Token> tokens(InetAddressAndPort endpoint)
    {
        return tokens.getOrDefault(endpoint, Collections.emptyList());
    }

    /**
     * The state the endpoint keeps without a status, null if it has a status or wasn't in the ring.
     */
    @Nullable
    public NodeState stateWithoutStatus(InetAddressAndPort endpoint)
    {
        return statelessRingMembers.get(endpoint);
    }

    /**
     * Whether the endpoint started after the other: it has a newer generation, or the same one and is first by the
     * comparator, then by address. The local endpoint is never taken over.
     */
    private static boolean startedLater(InetAddressAndPort endpoint,
                                        InetAddressAndPort other,
                                        Map<InetAddressAndPort, EndpointState> states,
                                        Comparator<InetAddressAndPort> equalGenerations)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        if (endpoint.equals(self) || other.equals(self))
            return endpoint.equals(self);
        int generation = states.get(endpoint).getHeartBeatState().getGeneration();
        int otherGeneration = states.get(other).getHeartBeatState().getGeneration();
        if (generation != otherGeneration)
            return generation > otherGeneration;
        int compared = equalGenerations.compare(endpoint, other);
        return compared != 0 ? compared < 0 : endpoint.compareTo(other) < 0;
    }

    /**
     * Whether the endpoint takes a token the owner announces too: a replacement takes the tokens of the node it
     * replaces whatever their generations, as DataStax 5.0 gives them to the replacement it recorded from
     * {@code BOOT_REPLACE}; otherwise the one that started later, and with equal generations the one that was a node.
     */
    private static boolean takesToken(InetAddressAndPort endpoint, InetAddressAndPort owner, Map<InetAddressAndPort, EndpointState> states, Directory previous)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        boolean replacing = previousState(endpoint, previous) == NodeState.BOOT_REPLACING;
        if (!endpoint.equals(self) && !owner.equals(self) && replacing != (previousState(owner, previous) == NodeState.BOOT_REPLACING))
            return replacing;
        return startedLater(endpoint, owner, states, (e1, e2) -> Boolean.compare(!wasNode(e1, previous), !wasNode(e2, previous)));
    }

    private static NodeState previousState(InetAddressAndPort endpoint, Directory previous)
    {
        NodeId id = previous.peerId(endpoint);
        return id == null ? null : previous.peerState(id);
    }

    private static boolean wasNode(InetAddressAndPort endpoint, Directory previous)
    {
        NodeState state = previousState(endpoint, previous);
        return state != null && !NodeState.isPreJoin(state) && state != NodeState.LEFT;
    }

    private static Map<InetAddressAndPort, EndpointState> withoutDuplicateHostIds(Map<InetAddressAndPort, EndpointState> states,
                                                                                  Directory previous,
                                                                                  Set<InetAddressAndPort> duplicates)
    {
        Map<InetAddressAndPort, EndpointState> endpoints = new HashMap<>();
        Map<String, InetAddressAndPort> seenHostIds = new HashMap<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : states.entrySet())
        {
            InetAddressAndPort endpoint = entry.getKey();
            String hostId = entry.getValue().getApplicationState(ApplicationState.HOST_ID).value;
            InetAddressAndPort seen = seenHostIds.get(hostId);
            if (seen == null)
            {
                seenHostIds.put(hostId, endpoint);
                endpoints.put(endpoint, entry.getValue());
                continue;
            }

            logger.warn("Duplicate host id {} found: {} with generation {} and {} with generation {}, keeping the one that started later",
                        hostId, seen, states.get(seen).getHeartBeatState().getGeneration(),
                        endpoint, entry.getValue().getHeartBeatState().getGeneration());
            InetAddressAndPort previousEndpoint = previousEndpoint(previous, hostId);
            if (startedLater(endpoint, seen, states, (e1, e2) -> Boolean.compare(e2.equals(previousEndpoint), e1.equals(previousEndpoint))))
            {
                endpoints.remove(seen);
                duplicates.add(seen);
                endpoints.put(endpoint, entry.getValue());
                seenHostIds.put(hostId, endpoint);
            }
            else
            {
                duplicates.add(endpoint);
            }
        }
        return endpoints;
    }

    @Nullable
    private static InetAddressAndPort previousEndpoint(Directory previous, String hostId)
    {
        NodeId id = previous.nodeIdFromHostId(UUID.fromString(hostId));
        return id == null ? null : previous.endpoint(id);
    }

    /**
     * The nodes of cluster metadata in gossip mode by host id, without nodes that left.
     */
    public static Map<UUID, Node> nodes(Directory directory, TokenMap tokenMap)
    {
        ImmutableMap.Builder<UUID, Node> nodes = ImmutableMap.builder();
        for (NodeId id : directory.peerIds())
        {
            NodeState state = directory.peerState(id);
            if (state == NodeState.LEFT)
                continue;
            nodes.put(directory.hostId(id), new Node(directory.hostId(id),
                                                     directory.getNodeAddresses(id),
                                                     directory.location(id),
                                                     state,
                                                     directory.version(id),
                                                     tokenMap.tokens(id)));
        }
        return nodes.build();
    }

    /**
     * A node of cluster metadata in gossip mode, without its node id.
     */
    public static final class Node
    {
        public final UUID hostId;
        public final NodeAddresses addresses;
        public final Location location;
        public final NodeState state;
        public final NodeVersion version;
        public final Set<Token> tokens;

        public Node(UUID hostId, NodeAddresses addresses, Location location, NodeState state, NodeVersion version, Collection<Token> tokens)
        {
            this.hostId = hostId;
            this.addresses = addresses;
            this.location = location;
            this.state = state;
            this.version = version;
            this.tokens = Collections.unmodifiableSet(new TreeSet<>(tokens));
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) return true;
            if (!(o instanceof Node)) return false;
            Node node = (Node) o;
            return hostId.equals(node.hostId)
                   && addresses.equals(node.addresses)
                   && location.equals(node.location)
                   && state == node.state
                   && version.equals(node.version)
                   && tokens.equals(node.tokens);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(hostId, addresses, location, state, version, tokens);
        }

        @Override
        public String toString()
        {
            return "Node{" +
                   "hostId=" + hostId +
                   ", addresses=" + addresses +
                   ", location=" + location +
                   ", state=" + state +
                   ", version=" + version +
                   ", tokens=" + tokens +
                   '}';
        }
    }
}
