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
package org.apache.cassandra.tcm.migration.ds50;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Predicate;

import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;

import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.EndpointsByReplica;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaCollection.Builder.Conflict;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.utils.Pair;

import static com.google.common.collect.Iterables.tryFind;

/**
 * What a DataStax 5.0 node ({@code f5564097b4d}) makes of the ring from gossip: the order in which
 * {@code Gossiper.applyNewStates} notifies a peer's new states, and the parts of {@code StorageService}'s
 * {@code onJoin}, {@code onChange} and {@code onRemove} handlers that change its {@code TokenMetadata}, with pending
 * ranges calculated for every keyspace as {@code PendingRangeCalculatorService} does. Liveness is given by the
 * caller, as the failure detector's; host ids come from {@code HOST_ID}. The node never replaces and is never removed.
 */
public class GossipFollower
{
    public final InetAddressAndPort self;
    private final IPartitioner partitioner;
    private final Predicate<InetAddressAndPort> isAlive;
    private final Map<InetAddressAndPort, EndpointState> endpointStates = new HashMap<>();
    private final Map<String, ReplicationStrategy> keyspaces = new HashMap<>();
    private final Map<String, String> failedPendingRanges = new HashMap<>();
    private final TokenMetadata tokenMetadata;
    private final Set<InetAddressAndPort> quarantined = new HashSet<>();
    private final List<Removal> removals = new ArrayList<>();

    /** A removal this node restores replicas for, with what it gains per keyspace when it starts. */
    public static class Removal
    {
        public final InetAddressAndPort removed;
        public final InetAddressAndPort coordinator;
        public final Map<String, EndpointsByReplica> changedReplicas;

        Removal(InetAddressAndPort removed, InetAddressAndPort coordinator, Map<String, EndpointsByReplica> changedReplicas)
        {
            this.removed = removed;
            this.coordinator = coordinator;
            this.changedReplicas = changedReplicas;
        }
    }

    public GossipFollower(InetAddressAndPort self, IPartitioner partitioner, Predicate<InetAddressAndPort> isAlive)
    {
        this.self = self;
        this.partitioner = partitioner;
        this.isAlive = isAlive;
        this.tokenMetadata = new TokenMetadata(partitioner, this::location);
    }

    private Pair<String, String> location(InetAddressAndPort endpoint)
    {
        EndpointState state = endpointStates.get(endpoint);
        return Pair.create(state.getApplicationState(ApplicationState.DC).value,
                           state.getApplicationState(ApplicationState.RACK).value);
    }

    public TokenMetadata tokenMetadata()
    {
        return tokenMetadata;
    }

    public List<Removal> removals()
    {
        return Collections.unmodifiableList(removals);
    }

    public void setKeyspace(String keyspace, ReplicationParams replication)
    {
        keyspaces.put(keyspace, ReplicationStrategy.of(replication));
        calculatePendingRanges();
    }

    public EndpointsForToken naturalReplicas(String keyspace, Token token)
    {
        TokenMetadata metadata = tokenMetadata.cloneOnlyTokenMap();
        if (metadata.sortedTokens().isEmpty())
            return EndpointsForToken.empty(token);
        return keyspaces.get(keyspace).calculateNaturalReplicas(token, metadata).forToken(token);
    }

    public EndpointsForToken pendingReplicas(String keyspace, Token token)
    {
        return tokenMetadata.pendingEndpointsForToken(token, keyspace);
    }

    /**
     * Applies a peer's new application states, as a gossip round that brings them does: the states are added first,
     * then the status is handled, then the other states. A higher generation replaces the peer's states, as a restart
     * does. States of a peer removed from the ring are ignored until it is evicted, as its quarantine does.
     */
    public void apply(InetAddressAndPort endpoint, int generation, Map<ApplicationState, VersionedValue> updated)
    {
        if (quarantined.contains(endpoint))
            return;

        EndpointState state = endpointStates.get(endpoint);
        if (state == null || state.getHeartBeatState().getGeneration() < generation)
        {
            state = new EndpointState(new HeartBeatState(generation, 0));
            endpointStates.put(endpoint, state);
        }
        state.addApplicationStates(updated);

        for (Map.Entry<ApplicationState, VersionedValue> entry : updated.entrySet())
        {
            switch (entry.getKey())
            {
                default:
                    continue;
                case STATUS:
                    if (state.containsApplicationState(ApplicationState.STATUS_WITH_PORT))
                        continue;
                case STATUS_WITH_PORT:
            }
            onStatusChange(endpoint, entry.getValue());
        }

        if ((updated.containsKey(ApplicationState.DC) || updated.containsKey(ApplicationState.RACK))
            && !isDeadState(state) && tokenMetadata.isMember(endpoint))
            tokenMetadata.updateTopology(endpoint);
    }

    /**
     * The peer is removed from gossip and quarantined, as {@code Gossiper.removeEndpoint} does: its states stay until
     * it is evicted.
     */
    public void removeEndpoint(InetAddressAndPort endpoint)
    {
        quarantined.add(endpoint);
        tokenMetadata.removeEndpoint(endpoint);
        calculatePendingRanges();
    }

    /** The peer's states are dropped, as {@code Gossiper.evictFromMembership} does. */
    public void evict(InetAddressAndPort endpoint)
    {
        quarantined.remove(endpoint);
        endpointStates.remove(endpoint);
    }

    private static boolean isDeadState(EndpointState state)
    {
        String status = state.getStatus();
        return status.equals(VersionedValue.REMOVING_TOKEN) || status.equals(VersionedValue.REMOVED_TOKEN)
               || status.equals(VersionedValue.STATUS_LEFT) || status.equals(VersionedValue.HIBERNATE);
    }

    private void onStatusChange(InetAddressAndPort endpoint, VersionedValue value)
    {
        String[] pieces = value.value.split(VersionedValue.DELIMITER_STR, -1);
        assert (pieces.length > 0);

        String moveName = pieces[0];

        switch (moveName)
        {
            case VersionedValue.STATUS_BOOTSTRAPPING_REPLACE:
                handleStateBootreplacing(endpoint, pieces);
                break;
            case VersionedValue.STATUS_BOOTSTRAPPING:
                handleStateBootstrap(endpoint);
                break;
            case VersionedValue.STATUS_NORMAL:
                handleStateNormal(endpoint, VersionedValue.STATUS_NORMAL);
                break;
            case VersionedValue.SHUTDOWN:
                handleStateNormal(endpoint, VersionedValue.SHUTDOWN);
                break;
            case VersionedValue.REMOVING_TOKEN:
            case VersionedValue.REMOVED_TOKEN:
                handleStateRemoving(endpoint, pieces);
                break;
            case VersionedValue.STATUS_LEAVING:
                handleStateLeaving(endpoint);
                break;
            case VersionedValue.STATUS_LEFT:
                handleStateLeft(endpoint, pieces);
                break;
            case VersionedValue.STATUS_MOVING:
                handleStateMoving(endpoint, pieces);
                break;
        }
    }

    private Collection<Token> getTokensFor(InetAddressAndPort endpoint)
    {
        EndpointState state = endpointStates.get(endpoint);
        if (state == null)
            return Collections.emptyList();
        Collection<Token> tokens = state.getTokens(partitioner);
        return tokens == null ? Collections.emptyList() : tokens;
    }

    private UUID getHostId(InetAddressAndPort endpoint)
    {
        VersionedValue hostId = endpointStates.get(endpoint).getApplicationState(ApplicationState.HOST_ID);
        return hostId == null ? null : UUID.fromString(hostId.value);
    }

    private int compareEndpointStartup(InetAddressAndPort addr1, InetAddressAndPort addr2)
    {
        EndpointState ep1 = endpointStates.get(addr1);
        EndpointState ep2 = endpointStates.get(addr2);
        assert ep1 != null && ep2 != null;
        return ep1.getHeartBeatState().getGeneration() - ep2.getHeartBeatState().getGeneration();
    }

    private void handleStateBootstrap(InetAddressAndPort endpoint)
    {
        Collection<Token> tokens;
        // explicitly check for TOKENS, because a bootstrapping node might be bootstrapping in legacy mode; that is, not using vnodes and no token specified
        tokens = getTokensFor(endpoint);

        // if this node is present in token metadata, either we have missed intermediate states
        // or the node had crashed. Print warning if needed, clear obsolete stuff and
        // continue.
        if (tokenMetadata.isMember(endpoint))
            tokenMetadata.removeEndpoint(endpoint);

        tokenMetadata.addBootstrapTokens(tokens, endpoint);
        calculatePendingRanges();

        tokenMetadata.updateHostId(getHostId(endpoint), endpoint);
    }

    private void handleStateBootreplacing(InetAddressAndPort newNode, String[] pieces)
    {
        InetAddressAndPort oldNode;
        try
        {
            oldNode = InetAddressAndPort.getByName(pieces[1]);
        }
        catch (UnknownHostException e)
        {
            return;
        }

        if (isAlive.test(oldNode))
        {
            throw new RuntimeException(String.format("Node %s is trying to replace alive node %s.", newNode, oldNode));
        }

        Optional<InetAddressAndPort> replacingNode = tokenMetadata.getReplacingNode(newNode);
        if (replacingNode.isPresent() && !replacingNode.get().equals(oldNode))
        {
            throw new RuntimeException(String.format("Node %s is already replacing %s but is trying to replace %s.",
                                                     newNode, replacingNode.get(), oldNode));
        }

        Collection<Token> tokens = getTokensFor(newNode);

        tokenMetadata.addReplaceTokens(tokens, newNode, oldNode);
        calculatePendingRanges();

        tokenMetadata.updateHostId(getHostId(newNode), newNode);
    }

    private void ensureUpToDateTokenMetadata(String status, InetAddressAndPort endpoint)
    {
        Set<Token> tokens = new TreeSet<>(getTokensFor(endpoint));

        // If the node is previously unknown or tokens do not match, update tokenmetadata to
        // have this node as 'normal' (it must have been using this token before the
        // leave). This way we'll get pending ranges right.
        if (!tokenMetadata.isMember(endpoint))
            updateTokenMetadata(endpoint, tokens);
        else if (!tokens.equals(new TreeSet<>(tokenMetadata.getTokens(endpoint))))
            updateTokenMetadata(endpoint, tokens);
    }

    private void updateTokenMetadata(InetAddressAndPort endpoint, Iterable<Token> tokens)
    {
        updateTokenMetadata(endpoint, tokens, new HashSet<>());
    }

    private void updateTokenMetadata(InetAddressAndPort endpoint, Iterable<Token> tokens, Set<InetAddressAndPort> endpointsToRemove)
    {
        Set<Token> tokensToUpdateInMetadata = new HashSet<>();
        Multimap<InetAddressAndPort, Token> epToTokenCopy = null;

        for (final Token token : tokens)
        {
            // we don't want to update if this node is responsible for the token and it has a later startup time than endpoint.
            InetAddressAndPort currentOwner = tokenMetadata.getEndpoint(token);
            if (currentOwner == null)
            {
                tokensToUpdateInMetadata.add(token);
            }
            else if (endpoint.equals(currentOwner))
            {
                // set state back to normal, since the node may have tried to leave, but failed and is now back up
                tokensToUpdateInMetadata.add(token);
            }
            // Note: in test scenarios, there may not be any delta between the heartbeat generations of the old
            // and new nodes, so we first check whether the new endpoint is marked as a replacement for the old.
            else if (endpoint.equals(tokenMetadata.getReplacementNode(currentOwner).orElse(null)) || compareEndpointStartup(endpoint, currentOwner) > 0)
            {
                tokensToUpdateInMetadata.add(token);

                // currentOwner is no longer current, endpoint is.  Keep track of these moves, because when
                // a host no longer has any tokens, we'll want to remove it.
                if (epToTokenCopy == null)
                    epToTokenCopy = tokenMetadata.getEndpointToTokenMapForReading();
                epToTokenCopy.get(currentOwner).remove(token);
                if (epToTokenCopy.get(currentOwner).isEmpty())
                    endpointsToRemove.add(currentOwner);
            }
        }

        tokenMetadata.updateNormalTokens(tokensToUpdateInMetadata, endpoint);
        for (InetAddressAndPort ep : endpointsToRemove)
            removeEndpoint(ep);
    }

    private void handleStateNormal(final InetAddressAndPort endpoint, final String status)
    {
        Collection<Token> tokens = getTokensFor(endpoint);
        Set<InetAddressAndPort> endpointsToRemove = new HashSet<>();

        Optional<InetAddressAndPort> replacingNode = tokenMetadata.getReplacingNode(endpoint);
        if (replacingNode.isPresent())
        {
            assert !endpoint.equals(replacingNode.get()) : "Pending replacement endpoint with same address is not supported";
            if (isAlive.test(replacingNode.get()))
                return;
            endpointsToRemove.add(replacingNode.get());
        }

        // Order Matters, TM.updateHostID() should be called before TM.updateNormalToken(), (see CASSANDRA-4300).
        UUID hostId = getHostId(endpoint);
        InetAddressAndPort existing = tokenMetadata.getEndpointForHostId(hostId);
        if (existing != null && !existing.equals(endpoint))
        {
            if (existing.equals(self))
            {
                tokenMetadata.removeEndpoint(endpoint);
                endpointsToRemove.add(endpoint);
            }
            else if (compareEndpointStartup(endpoint, existing) > 0)
            {
                tokenMetadata.removeEndpoint(existing);
                endpointsToRemove.add(existing);
                tokenMetadata.updateHostId(hostId, endpoint);
            }
            else
            {
                tokenMetadata.removeEndpoint(endpoint);
                endpointsToRemove.add(endpoint);
            }
        }
        else
            tokenMetadata.updateHostId(hostId, endpoint);

        // capture because updateNormalTokens clears moving and member status
        boolean isMoving = tokenMetadata.isMoving(endpoint);

        updateTokenMetadata(endpoint, tokens, endpointsToRemove);

        if (isMoving)
            tokenMetadata.removeFromMoving(endpoint);

        calculatePendingRanges();
    }

    private void handleStateLeaving(InetAddressAndPort endpoint)
    {
        // If the node is previously unknown or tokens do not match, update tokenmetadata to
        // have this node as 'normal' (it must have been using this token before the
        // leave). This way we'll get pending ranges right.

        ensureUpToDateTokenMetadata(VersionedValue.STATUS_LEAVING, endpoint);

        // at this point the endpoint is certainly a member with this token, so let's proceed
        // normally
        tokenMetadata.addLeavingEndpoint(endpoint);
        calculatePendingRanges();
    }

    private void handleStateLeft(InetAddressAndPort endpoint, String[] pieces)
    {
        assert pieces.length >= 2;
        Collection<Token> tokens = getTokensFor(endpoint);

        excise(tokens, endpoint);
    }

    private void handleStateMoving(InetAddressAndPort endpoint, String[] pieces)
    {
        ensureUpToDateTokenMetadata(VersionedValue.STATUS_MOVING, endpoint);

        assert pieces.length >= 2;
        Token token = partitioner.getTokenFactory().fromString(pieces[1]);

        tokenMetadata.addMovingEndpoint(token, endpoint);

        calculatePendingRanges();
    }

    private void handleStateRemoving(InetAddressAndPort endpoint, String[] pieces)
    {
        assert (pieces.length > 0);
        assert !endpoint.equals(self);

        if (tokenMetadata.isMember(endpoint))
        {
            String state = pieces[0];
            Collection<Token> removeTokens = tokenMetadata.getTokens(endpoint);

            if (VersionedValue.REMOVED_TOKEN.equals(state))
            {
                excise(removeTokens, endpoint);
            }
            else if (VersionedValue.REMOVING_TOKEN.equals(state))
            {
                ensureUpToDateTokenMetadata(state, endpoint);

                // Note that the endpoint is being removed
                tokenMetadata.addLeavingEndpoint(endpoint);
                calculatePendingRanges();

                // find the endpoint coordinating this removal that we need to notify when we're done
                String[] coordinator = endpointStates.get(endpoint).getApplicationState(ApplicationState.REMOVAL_COORDINATOR).value.split(VersionedValue.DELIMITER_STR, -1);
                UUID hostId = UUID.fromString(coordinator[1]);
                // grab any data we are now responsible for and notify responsible node
                restoreReplicaCount(endpoint, tokenMetadata.getEndpointForHostId(hostId));
            }
        }
        else // now that the gossiper has told us about this nonexistent member, notify the gossiper to remove it
        {
            removeEndpoint(endpoint);
        }
    }

    private void restoreReplicaCount(InetAddressAndPort endpoint, InetAddressAndPort notifyEndpoint)
    {
        Map<String, EndpointsByReplica> changed = new HashMap<>();
        for (Map.Entry<String, ReplicationStrategy> keyspace : keyspaces.entrySet())
            changed.put(keyspace.getKey(), getChangedReplicasForLeaving(endpoint, tokenMetadata, keyspace.getValue()));
        removals.add(new Removal(endpoint, notifyEndpoint, changed));
    }

    private void excise(Collection<Token> tokens, InetAddressAndPort endpoint)
    {
        removeEndpoint(endpoint);
        tokenMetadata.removeEndpoint(endpoint);
        if (!tokens.isEmpty())
            tokenMetadata.removeBootstrapTokens(tokens);
        calculatePendingRanges();
    }

    /**
     * As {@code PendingRangeCalculatorService}, which logs a keyspace's failure to calculate its pending ranges and
     * keeps the ones it had: with a node gaining a range fully and the same range transiently, as a moving node can,
     * {@code PendingRangeMaps.addPendingRange} throws "Conflicting replica added".
     */
    private void calculatePendingRanges()
    {
        for (Map.Entry<String, ReplicationStrategy> keyspace : keyspaces.entrySet())
        {
            try
            {
                tokenMetadata.calculatePendingRanges(keyspace.getValue(), keyspace.getKey());
                failedPendingRanges.remove(keyspace.getKey());
            }
            catch (IllegalArgumentException e)
            {
                if (!e.getMessage().startsWith("Conflicting replica added") || !isPendingRangeInsertion(e))
                    throw e;
                failedPendingRanges.put(keyspace.getKey(), e.getMessage());
            }
        }
    }

    // thrown by the replica builder that PendingRangeMaps.addToMap adds to, not by another one
    private static boolean isPendingRangeInsertion(IllegalArgumentException e)
    {
        for (StackTraceElement frame : e.getStackTrace())
        {
            if (!frame.getClassName().startsWith("org.apache.cassandra.locator."))
                return frame.getClassName().equals(PendingRangeMaps.class.getName()) && frame.getMethodName().equals("addToMap");
        }
        return false;
    }

    /** The keyspaces whose pending ranges failed to be calculated last time, as DataStax 5.0 fails to, and why. */
    public Map<String, String> failedPendingRanges()
    {
        return Collections.unmodifiableMap(failedPendingRanges);
    }

    /**
     * The replicas each range of the leaving or removed endpoint gains once every leaving endpoint and this one are
     * gone, as {@code StorageService.getChangedReplicasForLeaving}.
     */
    public static EndpointsByReplica getChangedReplicasForLeaving(InetAddressAndPort endpoint, TokenMetadata tokenMetadata, ReplicationStrategy strat)
    {
        // First get all ranges the leaving endpoint is responsible for
        RangesAtEndpoint replicas = strat.getAddressReplicas(tokenMetadata.cloneOnlyTokenMap(), endpoint);

        Map<Replica, EndpointsForRange> currentReplicaEndpoints = Maps.newHashMapWithExpectedSize(replicas.size());

        // Find (for each range) all nodes that store replicas for these ranges as well
        TokenMetadata metadata = tokenMetadata.cloneOnlyTokenMap(); // don't do this in the loop! #7758
        for (Replica replica : replicas)
            currentReplicaEndpoints.put(replica, strat.calculateNaturalReplicas(replica.range().right, metadata));

        TokenMetadata temp = tokenMetadata.cloneAfterAllLeft();

        // endpoint might or might not be 'leaving'. If it was not leaving (that is, removenode
        // command was used), it is still present in temp and must be removed.
        if (temp.isMember(endpoint))
            temp.removeEndpoint(endpoint);

        EndpointsByReplica.Builder changedRanges = new EndpointsByReplica.Builder();

        // Go through the ranges and for each range check who will be
        // storing replicas for these ranges when the leaving endpoint
        // is gone. Whoever is present in newReplicaEndpoints list, but
        // not in the currentReplicaEndpoints list, will be needing the
        // range.
        for (Replica replica : replicas)
        {
            EndpointsForRange newReplicaEndpoints = strat.calculateNaturalReplicas(replica.range().right, temp);
            newReplicaEndpoints = newReplicaEndpoints.filter(newReplica -> {
                Optional<Replica> currentReplicaOptional =
                    tryFind(currentReplicaEndpoints.get(replica),
                            currentReplica -> newReplica.endpoint().equals(currentReplica.endpoint())
                    ).toJavaUtil();
                //If it is newly replicating then yes we must do something to get the data there
                if (!currentReplicaOptional.isPresent())
                    return true;

                Replica currentReplica = currentReplicaOptional.get();
                //This transition requires streaming to occur
                //Full -> transient is handled by nodetool cleanup
                //transient -> transient and full -> full don't require any action
                if (currentReplica.isTransient() && newReplica.isFull())
                    return true;
                return false;
            });

            changedRanges.putAll(replica, newReplicaEndpoints, Conflict.NONE);
        }

        return changedRanges.build();
    }
}
