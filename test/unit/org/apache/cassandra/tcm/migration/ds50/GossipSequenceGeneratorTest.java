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
package org.apache.cassandra.tcm.migration.ds50;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.EndpointsByReplica;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaLayout;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.migration.GossipMetadataPublisher;
import org.apache.cassandra.tcm.migration.GossipPendingRanges;
import org.apache.cassandra.tcm.migration.GossipRingIdentity;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.KeyspaceStep;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.Kind;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.Options;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.Replay;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.Sequence;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.StatesStep;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.Step;
import org.apache.cassandra.tcm.ownership.DataPlacement;
import org.apache.cassandra.tcm.ownership.TokenMap;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.tcm.compatibility.GossipHelper.fromEndpointStates;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class GossipSequenceGeneratorTest
{
    private static final int SEEDS = 40;

    private static final Options[] OPTIONS = {
        new Options().datacenters(1, 1, 4).tokensPerNode(1),
        new Options().datacenters(1, 3, 6).tokensPerNode(1),
        new Options().datacenters(2, 2, 4).tokensPerNode(1),
        new Options().datacenters(2, 3, 5).tokensPerNode(8),
        new Options().datacenters(2, 2, 5).tokensPerNode(4).transientReplicas(),
        new Options().datacenters(1, 3, 6).tokensPerNode(1).transientReplicas(),
    };

    /** What a node announces about itself when it starts, before its status. */
    private static final Set<ApplicationState> OWN_STATES = EnumSet.of(ApplicationState.DC, ApplicationState.RACK, ApplicationState.HOST_ID,
                                                                       ApplicationState.RELEASE_VERSION, ApplicationState.NET_VERSION,
                                                                       ApplicationState.INTERNAL_ADDRESS_AND_PORT, ApplicationState.NATIVE_ADDRESS_AND_PORT,
                                                                       ApplicationState.SCHEMA, ApplicationState.TOKENS);

    private static final Set<String> RING_STATUSES = ImmutableSet.of(VersionedValue.STATUS_NORMAL, VersionedValue.SHUTDOWN, VersionedValue.HIBERNATE,
                                                                     VersionedValue.STATUS_LEAVING, VersionedValue.REMOVING_TOKEN, VersionedValue.STATUS_MOVING);

    private static final Set<ApplicationState> LOCATION = EnumSet.of(ApplicationState.DC, ApplicationState.RACK);

    private static final Set<String> STEADY = ImmutableSet.of(VersionedValue.STATUS_NORMAL, VersionedValue.SHUTDOWN, VersionedValue.HIBERNATE,
                                                              VersionedValue.STATUS_LEFT, VersionedValue.REMOVED_TOKEN, "");

    private static IPartitioner partitioner;
    private static int gainedReplicasCompared;
    private static InetAddressAndPort self;
    private static boolean transientReplicationEnabled;

    @BeforeClass
    public static void beforeClass()
    {
        ServerTestUtils.prepareServerNoRegister();
        transientReplicationEnabled = DatabaseDescriptor.isTransientReplicationEnabled();
        DatabaseDescriptor.setTransientReplicationEnabledUnsafe(true);
        partitioner = Murmur3Partitioner.instance;
        self = FBUtilities.getBroadcastAddressAndPort();
    }

    @AfterClass
    public static void afterClass()
    {
        DatabaseDescriptor.setTransientReplicationEnabledUnsafe(transientReplicationEnabled);
    }

    /**
     * Every operation occurs, with three ring changes in flight at once, and reaches the transitions it stands for: each
     * endpoint announcing a ring change is in DataStax 5.0's matching set; a removal is announced under a new
     * generation with every state the node had, by a node other than the observer, and {@code removed} follows
     * {@code removing}; a forced removal completes the only removal in flight; a restart announces the node's own
     * states under a new generation; an endpoint is down while hibernating or removed and up once a restart or a
     * same-address replacement is {@code NORMAL}; a node is not ready for clients while joining or shut down; and a
     * keyspace's replication changes while the ring changes.
     */
    @Test
    public void testSequencesReachEveryTransition()
    {
        Set<Kind> kinds = EnumSet.noneOf(Kind.class);
        Map<String, Integer> reached = new TreeMap<>();
        int maxInFlight = 0;
        for (Options options : OPTIONS)
        {
            for (int seed = 0; seed < SEEDS; seed++)
            {
                Sequence sequence = GossipSequenceGenerator.generate(new Random(seed), options, self, partitioner);
                kinds.addAll(sequence.kinds());
                Replay replay = new Replay(sequence);
                Map<InetAddressAndPort, Integer> generations = new HashMap<>();
                Map<InetAddressAndPort, Kind> upAfterNext = new HashMap<>();
                Map<InetAddressAndPort, Kind> upNow = new HashMap<>();
                while (replay.hasNext())
                {
                    Step step = sequence.steps.get(replay.stepIndex() + 1);
                    TokenMetadata tm = replay.follower().tokenMetadata();
                    String where = String.format("seed %d (%s), step %d: %s", seed, options, replay.stepIndex() + 1, step);
                    if (step instanceof StatesStep)
                    {
                        StatesStep states = (StatesStep) step;
                        int previous = generations.getOrDefault(states.endpoint, 0);
                        String status = states.states.containsKey(ApplicationState.STATUS_WITH_PORT)
                                        ? states.states.get(ApplicationState.STATUS_WITH_PORT).value.split(VersionedValue.DELIMITER_STR)[0]
                                        : "";
                        EndpointState before = replay.endpointStates().get(states.endpoint);
                        boolean removal = status.equals(VersionedValue.REMOVING_TOKEN) || status.equals(VersionedValue.REMOVED_TOKEN);
                        if (removal)
                        {
                            assertTrue(where, states.generation > previous);
                            count(reached, "removal under a new generation");
                            String selfHostId = replay.endpointStates().get(self).getApplicationState(ApplicationState.HOST_ID).value;
                            assertFalse(where, states.states.get(ApplicationState.REMOVAL_COORDINATOR).value.endsWith(selfHostId));
                        }
                        if (status.equals(VersionedValue.REMOVED_TOKEN))
                        {
                            assertEquals(where, VersionedValue.REMOVING_TOKEN, before.getStatus());
                            count(reached, "removed after removing");
                            if (step.kind == Kind.REMOVE_FORCED)
                            {
                                assertEquals(where, ImmutableSet.of(states.endpoint), tm.getLeavingEndpoints());
                                count(reached, "forced removal of the only node leaving");
                            }
                        }
                        if (before != null && states.generation > previous)
                        {
                            Set<ApplicationState> expected = removal ? stateKeys(before) : step.kind == Kind.RESTART ? Sets.difference(OWN_STATES, LOCATION) : OWN_STATES;
                            assertTrue(where + ": misses " + expected, states.states.keySet().containsAll(expected));
                            count(reached, removal ? "removal keeps every state" : "new generation announces the node's own states");
                        }
                        if (step.kind == Kind.RESTART && states.generation > previous && !replay.isAlive().test(states.endpoint))
                        {
                            count(reached, "restart of a stopped node");
                            assertEquals(where, "", status);
                            count(reached, "restart without its status");
                            upAfterNext.put(states.endpoint, step.kind);
                        }
                        if (step.kind == Kind.RESTART && states.generation > previous && !states.states.containsKey(ApplicationState.DC))
                            count(reached, "restart without its datacenter and rack");
                        if (step.kind == Kind.RESTART && states.generation == previous && states.states.keySet().equals(LOCATION))
                            count(reached, "datacenter and rack after a restart");
                        if (step.kind == Kind.RESTART && states.generation == previous && status.equals(VersionedValue.STATUS_NORMAL))
                            count(reached, "status after a restart");
                        if (status.equals(VersionedValue.STATUS_NORMAL) && step.kind == Kind.REPLACE_SAME_ADDRESS && !replay.isAlive().test(states.endpoint))
                            upAfterNext.put(states.endpoint, step.kind);
                        if (status.equals(VersionedValue.STATUS_BOOTSTRAPPING_REPLACE))
                        {
                            InetAddressAndPort original = InetAddressAndPort.getByNameUnchecked(states.states.get(ApplicationState.STATUS_WITH_PORT).value.split(VersionedValue.DELIMITER_STR)[1]);
                            int originalGeneration = replay.endpointStates().get(original).getHeartBeatState().getGeneration();
                            if (states.generation < originalGeneration)
                                count(reached, "replacement started before the replaced node");
                            else if (states.generation == originalGeneration)
                                count(reached, "replacement with the replaced node's generation");
                        }
                        generations.put(states.endpoint, states.generation);
                    }
                    if (step instanceof KeyspaceStep && step.kind == Kind.ALTER_KEYSPACE)
                    {
                        KeyspaceMetadata altered = ((KeyspaceStep) step).keyspace;
                        assertNotEquals(where, replay.keyspaces().getNullable(altered.name).params.replication, altered.params.replication);
                        if (!tm.getBootstrapTokens().isEmpty() || !tm.getLeavingEndpoints().isEmpty() || !tm.getMovingEndpoints().isEmpty())
                            count(reached, "replication altered during a ring change");
                    }

                    replay.next();

                    for (Map.Entry<InetAddressAndPort, Kind> up : upNow.entrySet())
                    {
                        assertTrue(where + ": " + up.getKey() + " still down", replay.isAlive().test(up.getKey()));
                        count(reached, up.getValue() + " up");
                    }
                    upNow = upAfterNext;
                    upAfterNext = new HashMap<>();

                    Set<InetAddressAndPort> changing = new HashSet<>(tm.getBootstrapTokens().valueSet());
                    changing.addAll(tm.getLeavingEndpoints());
                    tm.getMovingEndpoints().forEach(moving -> changing.add(moving.right));
                    maxInFlight = Math.max(maxInFlight, changing.size());

                    Set<InetAddressAndPort> moving = new HashSet<>();
                    tm.getMovingEndpoints().forEach(m -> moving.add(m.right));
                    for (Map.Entry<InetAddressAndPort, EndpointState> entry : replay.endpointStates().entrySet())
                    {
                        InetAddressAndPort endpoint = entry.getKey();
                        String status = entry.getValue().getStatus();
                        if (status.isEmpty() && tm.isMember(endpoint) && !replay.isAlive().test(endpoint))
                            count(reached, "down before its status");
                        switch (status)
                        {
                            case VersionedValue.STATUS_BOOTSTRAPPING:
                                assertTrue(where, tm.getBootstrapTokens().valueSet().contains(endpoint));
                                count(reached, status);
                                break;
                            case VersionedValue.STATUS_BOOTSTRAPPING_REPLACE:
                                assertTrue(where, tm.getBootstrapTokens().valueSet().contains(endpoint));
                                assertTrue(where, tm.getReplacingNode(endpoint).isPresent());
                                count(reached, status);
                                break;
                            case VersionedValue.STATUS_LEAVING:
                            case VersionedValue.REMOVING_TOKEN:
                                assertTrue(where, tm.getLeavingEndpoints().contains(endpoint));
                                count(reached, status);
                                break;
                            case VersionedValue.STATUS_MOVING:
                                assertTrue(where, moving.contains(endpoint));
                                count(reached, status);
                                break;
                        }
                        if (status.equals(VersionedValue.HIBERNATE) || status.equals(VersionedValue.REMOVING_TOKEN)
                            || status.equals(VersionedValue.REMOVED_TOKEN))
                        {
                            assertFalse(where, replay.isAlive().test(endpoint));
                            count(reached, status + " while down");
                        }
                        VersionedValue rpcReady = entry.getValue().getApplicationState(ApplicationState.RPC_READY);
                        if (status.equals(VersionedValue.SHUTDOWN))
                        {
                            assertEquals(where, "false", rpcReady == null ? null : rpcReady.value);
                            count(reached, "not ready once shut down");
                        }
                        if (status.equals(VersionedValue.STATUS_BOOTSTRAPPING) || status.equals(VersionedValue.STATUS_BOOTSTRAPPING_REPLACE)
                            || status.equals(VersionedValue.HIBERNATE))
                        {
                            assertTrue(where, rpcReady == null || rpcReady.value.equals("false"));
                            count(reached, "not ready while joining");
                        }
                    }
                }
            }
        }
        assertEquals(EnumSet.allOf(Kind.class), kinds);
        assertTrue("at most " + maxInFlight + " ring changes in flight at once", maxInFlight >= 3);
        assertEquals(ImmutableSet.of(VersionedValue.STATUS_BOOTSTRAPPING, VersionedValue.STATUS_BOOTSTRAPPING_REPLACE,
                                     VersionedValue.STATUS_LEAVING, VersionedValue.REMOVING_TOKEN, VersionedValue.STATUS_MOVING,
                                     VersionedValue.HIBERNATE + " while down", VersionedValue.REMOVING_TOKEN + " while down",
                                     VersionedValue.REMOVED_TOKEN + " while down", "removal under a new generation",
                                     "restart of a stopped node", "replication altered during a ring change",
                                     "removed after removing", "forced removal of the only node leaving",
                                     "removal keeps every state", "new generation announces the node's own states",
                                     Kind.RESTART + " up", Kind.REPLACE_SAME_ADDRESS + " up",
                                     "restart without its status", "restart without its datacenter and rack",
                                     "datacenter and rack after a restart", "status after a restart", "down before its status",
                                     "replacement started before the replaced node", "replacement with the replaced node's generation",
                                     "not ready once shut down", "not ready while joining"),
                     reached.keySet());
    }

    private static Set<ApplicationState> stateKeys(EndpointState state)
    {
        Set<ApplicationState> keys = EnumSet.noneOf(ApplicationState.class);
        for (Map.Entry<ApplicationState, VersionedValue> entry : state.states())
            keys.add(entry.getKey());
        return keys;
    }

    private static void count(Map<String, Integer> reached, String transition)
    {
        reached.merge(transition, 1, Integer::sum);
    }

    /**
     * At every step, the natural replicas of DataStax 5.0 and the read placements of the gossip-mode cluster metadata
     * are the same, DataStax 5.0's natural and pending replicas and the write placements are the same, and so are the
     * write plans made from them: natural and pending replicas, the replicas blocked for, the replicas hinted when down
     * and the Paxos electorate. DataStax 5.0 has no pending replicas without a ring change in flight. The metadata is
     * what the gossip-mode publisher publishes from one step to the next, and the same as a node starting at that step
     * derives. When a node is removed, each node gains the same replicas. An endpoint is evicted from gossip once it is
     * found replaced, when DataStax 5.0 removes it from its ring.
     */
    @Test
    public void testPlacementsAtEveryStep() throws Exception
    {
        int compared = 0;
        int skipped = 0;
        int promotedInWrites = 0;
        Set<String> failedPendingRanges = new LinkedHashSet<>();
        int failedComparisons = 0;
        for (Options options : OPTIONS)
        {
            for (int seed = 0; seed < SEEDS; seed++)
            {
                Sequence sequence = GossipSequenceGenerator.generate(new Random(seed), options, self, partitioner);
                Replay replay = new Replay(sequence);
                Evictions evictions = new Evictions();
                Set<InetAddressAndPort> evicted = evictions.evicted;
                Nodes.peers().get().forEach(peer -> Nodes.peers().remove(peer.getPeerAddressAndPort(), false, true));
                AtomicReference<Map<InetAddressAndPort, EndpointState>> current = new AtomicReference<>();
                LocalLog log = LocalLog.logSpec()
                                       .withInitialState(new ClusterMetadata(partitioner).forceEpoch(Epoch.UPGRADE_STARTUP))
                                       .createLog();
                log.readyUnchecked();
                // the publisher drops the states of removed endpoints whose host id another endpoint has
                GossipMetadataPublisher publisher = new GossipMetadataPublisher(() -> log, current::get, evicted::contains, () -> false);
                Keyspaces published = null;
                int removalsCompared = 0;
                try
                {
                    while (replay.hasNext())
                    {
                        Step step = replay.next();
                        Map<InetAddressAndPort, EndpointState> states = evictions.after(step, replay, published == null ? null : log.metadata());
                        assertEquals(String.format("seed %d (%s), step %d%n%s", seed, options, replay.stepIndex(), sequence),
                                     replay.replaced(), Sets.intersection(evicted, replay.endpointStates().keySet()));
                        boolean steady = isSteady(states, replay);
                        recordRingPeers(states);

                        // what a node starting now derives, and what a running node publishes from the previous step
                        ClusterMetadata startup = fromEndpointStates(states, partitioner, new DistributedSchema(replay.keyspaces()));
                        current.set(states);
                        if (published == null)
                        {
                            log.unsafeSetCommittedFromGossip(startup);
                        }
                        else
                        {
                            DistributedSchema schema = published == replay.keyspaces() ? null : new DistributedSchema(replay.keyspaces());
                            publisher.runBlocking(p -> p.publish(schema, () -> {}));
                        }
                        published = replay.keyspaces();
                        ClusterMetadata metadata = log.metadata();
                        assertEquals(GossipRingIdentity.nodes(startup.directory, startup.tokenMap), GossipRingIdentity.nodes(metadata.directory, metadata.tokenMap));
                        assertTrue(startup.placements().equivalentTo(metadata.placements()));
                        List<GossipFollower.Removal> removals = replay.follower().removals();
                        for (GossipFollower.Removal removal : removals.subList(removalsCompared, removals.size()))
                            compareGainedReplicas(String.format("Seed %d (%s), step %d", seed, options, replay.stepIndex()), removal, metadata, replay.keyspaces());
                        removalsCompared = removals.size();
                        boolean movesInLearntOrder = movesInLearntOrder(replay.follower().tokenMetadata());
                        skipped += movesInLearntOrder ? 1 : 0;
                        for (KeyspaceMetadata keyspace : replay.keyspaces())
                        {
                            for (Token token : tokensToCompare(replay))
                            {
                                String where = String.format("Seed %d (%s), step %d, %s, token %s", seed, options, replay.stepIndex(), keyspace.params.replication, token);
                                EndpointsForToken natural = replay.follower().naturalReplicas(keyspace.name, token);
                                EndpointsForToken pending = replay.follower().pendingReplicas(keyspace.name, token);
                                DataPlacement placement = metadata.placements().get(keyspace.params.replication);
                                assertEquals(where + "\n" + sequence, replicas(natural), replicas(placement.reads.forToken(token).get()));
                                assertTrue(where, !steady || pending.isEmpty());
                                if (movesInLearntOrder)
                                    continue;
                                if (replay.follower().failedPendingRanges().containsKey(keyspace.name))
                                {
                                    failedPendingRanges.add(String.format("seed %d (%s), step %d, %s: %s", seed, options, replay.stepIndex(), keyspace.params.replication,
                                                                          replay.follower().failedPendingRanges().get(keyspace.name)));
                                    failedComparisons++;
                                    continue;
                                }
                                ReplicaLayout.ForTokenWrite expected = ReplicaLayout.forTokenWrite(keyspace.replicationStrategy, natural, pending);
                                assertEquals(where + "\n" + sequence, replicas(expected.all()), replicas(placement.writes.forToken(token).get()));
                                if (compareWritePlans(where, natural, pending, expected, ReplicaLayout.forTokenWriteLiveAndDown(metadata, keyspace, token), replay.isAlive()))
                                    promotedInWrites++;
                                compared++;
                            }
                        }
                    }
                }
                finally
                {
                    publisher.shutdownAndWait(1, TimeUnit.MINUTES);
                }
            }
        }
        System.out.println(String.format("%d comparisons; %d with a node natural transiently and pending fully, transient in 6.0's write plan; " +
                                         "%d without DataStax 5.0's pending replicas, which it failed to calculate: %s",
                                         compared, promotedInWrites, failedComparisons, failedPendingRanges));
        assertTrue(compared > 10000);
        assertTrue(gainedReplicasCompared + " removals compared", gainedReplicasCompared > 100);
        assertTrue(skipped + " steps with moves in the order DataStax 5.0 learnt them", skipped < 20);
    }

    /**
     * The replicas DataStax 5.0 and the gossip-mode cluster metadata gain when the node is removed: for each gaining
     * node, the ranges of the removed node it gains and whether it gains them fully.
     */
    private static void compareGainedReplicas(String where, GossipFollower.Removal removal, ClusterMetadata metadata, Keyspaces keyspaces)
    {
        Map<ReplicationParams, EndpointsByReplica> gained = GossipPendingRanges.changedReplicasForLeaving(metadata, metadata.directory.peerId(removal.removed), keyspaces);
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            assertEquals(where + ' ' + removal.removed + ' ' + keyspace.params.replication,
                         gainedRanges(removal.changedReplicas.get(keyspace.name)), gainedRanges(gained.get(keyspace.params.replication)));
            gainedReplicasCompared++;
        }
    }

    private static Map<String, List<Range<Token>>> gainedRanges(EndpointsByReplica changed)
    {
        Map<String, List<Range<Token>>> ranges = new HashMap<>();
        for (Map.Entry<Replica, Replica> entry : changed.flattenEntries())
            ranges.computeIfAbsent((entry.getValue().isFull() ? "Full(" : "Transient(") + entry.getValue().endpoint() + ')', e -> new ArrayList<>()).add(entry.getKey().range());
        ranges.replaceAll((replica, gainedRanges) -> Range.normalize(gainedRanges));
        return ranges;
    }

    /**
     * Whether DataStax 5.0's order of the moves in flight depends on the order it learnt them: with moves in one bucket
     * of its hash set, the write placements are compared only where they don't depend on it.
     */
    private static boolean movesInLearntOrder(TokenMetadata tm)
    {
        List<Pair<Token, InetAddressAndPort>> moves = new ArrayList<>(tm.getMovingEndpoints());
        if (moves.size() < 2)
            return false;
        List<Pair<Token, InetAddressAndPort>> reversed = new ArrayList<>(moves);
        Collections.reverse(reversed);
        return !new ArrayList<>(new HashSet<>(moves)).equals(new ArrayList<>(new HashSet<>(reversed)));
    }

    /**
     * What the ring listener evicts from gossip once a node is normal: the node it announced it replaces, and the
     * endpoints whose tokens all went to nodes that started later; not a node that is alive.
     */
    private static final class Evictions
    {
        final Set<InetAddressAndPort> evicted = new HashSet<>();
        private final Map<InetAddressAndPort, InetAddressAndPort> replacing = new HashMap<>();

        /** The endpoint states after the step, without the endpoints evicted. */
        Map<InetAddressAndPort, EndpointState> after(Step step, Replay replay, @Nullable ClusterMetadata published)
        {
            Map<InetAddressAndPort, EndpointState> states = replay.endpointStates();
            states.keySet().removeAll(evicted);
            String status = step instanceof StatesStep && states.containsKey(((StatesStep) step).endpoint)
                            ? states.get(((StatesStep) step).endpoint).getStatus() : null;
            if (VersionedValue.STATUS_BOOTSTRAPPING_REPLACE.equals(status))
            {
                StatesStep replace = (StatesStep) step;
                String pieces = states.get(replace.endpoint).getApplicationState(ApplicationState.STATUS_WITH_PORT).value;
                replacing.put(replace.endpoint, InetAddressAndPort.getByNameUnchecked(pieces.split(VersionedValue.DELIMITER_STR)[1]));
            }
            if (VersionedValue.STATUS_NORMAL.equals(status) || VersionedValue.SHUTDOWN.equals(status))
            {
                Set<InetAddressAndPort> replaced = new HashSet<>();
                InetAddressAndPort original = replacing.remove(((StatesStep) step).endpoint);
                if (original != null && states.containsKey(original))
                    replaced.add(original);
                replaced.addAll(published == null ? GossipHelper.ringIdentity(states, partitioner, Directory.EMPTY, new TokenMap(partitioner)).replaced
                                                  : GossipHelper.ringIdentity(states, partitioner, published.directory, published.tokenMap).replaced);
                replaced.removeIf(replay.isAlive());
                evicted.addAll(replaced);
                states.keySet().removeAll(evicted);
            }
            return states;
        }
    }

    /** The peers tables have the nodes in the ring, as a node that starts loads them. */
    private static void recordRingPeers(Map<InetAddressAndPort, EndpointState> states)
    {
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : states.entrySet())
        {
            if (entry.getKey().equals(self) || !RING_STATUSES.contains(entry.getValue().getStatus()))
                continue;
            UUID hostId = UUID.fromString(entry.getValue().getApplicationState(ApplicationState.HOST_ID).value);
            Collection<Token> tokens = entry.getValue().getTokens(partitioner);
            String dc = entry.getValue().getApplicationState(ApplicationState.DC).value;
            String rack = entry.getValue().getApplicationState(ApplicationState.RACK).value;
            Nodes.peers().update(entry.getKey(), peer -> peer.setHostId(hostId).setTokens(tokens).setDataCenter(dc).setRack(rack), false);
        }
    }

    /**
     * No endpoint is in a transitional state, and every endpoint in the ring by its status is in DataStax 5.0's ring.
     */
    private static boolean isSteady(Map<InetAddressAndPort, EndpointState> states, Replay replay)
    {
        boolean steady = true;
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : states.entrySet())
        {
            String status = entry.getValue().getStatus();
            if (!STEADY.contains(status))
                steady = false;
            else if (status.equals(VersionedValue.STATUS_NORMAL) || status.equals(VersionedValue.SHUTDOWN))
                assertTrue(String.format("step %d: %s is %s but not in DataStax 5.0's ring%n%s", replay.stepIndex(), entry.getKey(), status, replay.sequence),
                           replay.follower().tokenMetadata().isMember(entry.getKey()));
        }
        return steady;
    }

    /**
     * @return whether a node natural transiently and pending fully is transient in 6.0's write plan, which takes the
     * natural replicas from the read placements, where DataStax 5.0 writes to it fully
     */
    private static boolean compareWritePlans(String where, EndpointsForToken natural, EndpointsForToken pending,
                                             ReplicaLayout.ForTokenWrite expected, ReplicaLayout.ForTokenWrite actual, Predicate<InetAddressAndPort> isAlive)
    {
        // DataStax 5.0's replicas are of the wrapping range, 6.0's of the range up to the minimum token
        Set<String> promoted = new HashSet<>();
        for (Replica replica : natural)
        {
            Replica pendingReplica = pending.byEndpoint().get(replica.endpoint());
            if (replica.isTransient() && pendingReplica != null && pendingReplica.isFull())
                promoted.add("Full(" + replica.endpoint() + ')');
        }
        assertEquals(where, withTransient(replicas(expected.natural()), promoted), replicas(actual.natural()));
        assertEquals(where, replicas(expected.pending()), replicas(actual.pending()));
        assertEquals(where, withTransient(replicas(expected.all()), promoted), replicas(actual.all()));
        assertEquals(where, expected.all().filter(r -> !isAlive.test(r.endpoint())).endpoints(), actual.all().filter(r -> !isAlive.test(r.endpoint())).endpoints());
        // the replication factor of a keyspace replicated everywhere is the current metadata's
        if (expected.replicationStrategy().isPartitioned())
        {
            for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
                assertEquals(where + ' ' + cl, cl.blockForWrite(expected.replicationStrategy(), expected.pending()), cl.blockForWrite(actual.replicationStrategy(), actual.pending()));
        }
        return !promoted.isEmpty();
    }

    private static Set<String> withTransient(Set<String> replicas, Set<String> fullReplicas)
    {
        Set<String> with = new HashSet<>(Sets.difference(replicas, fullReplicas));
        fullReplicas.forEach(full -> with.add("Transient(" + full.substring(5)));
        return with;
    }

    private static Set<String> replicas(EndpointsForToken replicas)
    {
        Set<String> endpoints = new HashSet<>();
        replicas.forEach(replica -> endpoints.add((replica.isFull() ? "Full(" : "Transient(") + replica.endpoint() + ')'));
        return endpoints;
    }

    /** Every ring token, bootstrap token and token a node moves to, the token after it, and the minimum token. */
    private static Collection<Token> tokensToCompare(Replay replay)
    {
        TokenMetadata tm = replay.follower().tokenMetadata();
        Set<Token> ring = new TreeSet<>(tm.sortedTokens());
        ring.addAll(tm.getBootstrapTokens().keySet());
        tm.getMovingEndpoints().forEach(moving -> ring.add(moving.left));
        List<Token> tokens = new ArrayList<>();
        tokens.add(partitioner.getMinimumToken());
        for (Token token : ring)
        {
            tokens.add(token);
            tokens.add(token.nextValidToken());
        }
        return tokens;
    }
}
