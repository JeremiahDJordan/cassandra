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
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.migration.GossipMetadataPublisher;
import org.apache.cassandra.tcm.migration.GossipRingIdentity;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.KeyspaceStep;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.Kind;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.Options;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.Replay;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.Sequence;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.StatesStep;
import org.apache.cassandra.tcm.migration.ds50.GossipSequenceGenerator.Step;
import org.apache.cassandra.utils.FBUtilities;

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

    /** What a node announces about itself when it starts. */
    private static final Set<ApplicationState> OWN_STATES = EnumSet.of(ApplicationState.DC, ApplicationState.RACK, ApplicationState.HOST_ID,
                                                                       ApplicationState.RELEASE_VERSION, ApplicationState.NET_VERSION,
                                                                       ApplicationState.INTERNAL_ADDRESS_AND_PORT, ApplicationState.NATIVE_ADDRESS_AND_PORT,
                                                                       ApplicationState.SCHEMA, ApplicationState.TOKENS,
                                                                       ApplicationState.STATUS_WITH_PORT, ApplicationState.STATUS);

    private static final Set<String> STEADY = ImmutableSet.of(VersionedValue.STATUS_NORMAL, VersionedValue.SHUTDOWN, VersionedValue.HIBERNATE,
                                                              VersionedValue.STATUS_LEFT, VersionedValue.REMOVED_TOKEN, "");

    private static IPartitioner partitioner;
    private static InetAddressAndPort self;

    @BeforeClass
    public static void beforeClass()
    {
        ServerTestUtils.prepareServerNoRegister();
        DatabaseDescriptor.setTransientReplicationEnabledUnsafe(true);
        partitioner = Murmur3Partitioner.instance;
        self = FBUtilities.getBroadcastAddressAndPort();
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
                            Set<ApplicationState> expected = removal ? stateKeys(before) : OWN_STATES;
                            assertTrue(where + ": misses " + expected, states.states.keySet().containsAll(expected));
                            count(reached, removal ? "removal keeps every state" : "new generation announces the node's own states");
                        }
                        if (step.kind == Kind.RESTART && states.generation > previous && !replay.isAlive().test(states.endpoint))
                            count(reached, "restart of a stopped node");
                        if (status.equals(VersionedValue.STATUS_NORMAL) && (step.kind == Kind.RESTART || step.kind == Kind.REPLACE_SAME_ADDRESS)
                            && !replay.isAlive().test(states.endpoint))
                            upAfterNext.put(states.endpoint, step.kind);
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
                        count(reached, up.getValue() + " up once NORMAL");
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
                                     Kind.RESTART + " up once NORMAL", Kind.REPLACE_SAME_ADDRESS + " up once NORMAL",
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
     * are the same, and DataStax 5.0 has no pending replicas without a ring change in flight. The metadata is what the
     * gossip-mode publisher publishes from one step to the next, and the same as a node starting at that step derives.
     * An endpoint is evicted from gossip once it is found replaced, when DataStax 5.0 removes it from its ring.
     */
    @Test
    public void testNaturalReplicasAtEveryStep() throws Exception
    {
        int compared = 0;
        for (Options options : OPTIONS)
        {
            for (int seed = 0; seed < SEEDS; seed++)
            {
                Sequence sequence = GossipSequenceGenerator.generate(new Random(seed), options, self, partitioner);
                Replay replay = new Replay(sequence);
                Set<InetAddressAndPort> evicted = new HashSet<>();
                AtomicReference<Map<InetAddressAndPort, EndpointState>> current = new AtomicReference<>();
                LocalLog log = LocalLog.logSpec()
                                       .withInitialState(new ClusterMetadata(partitioner).forceEpoch(Epoch.UPGRADE_STARTUP))
                                       .createLog();
                log.readyUnchecked();
                // the publisher drops the states of removed endpoints whose host id another endpoint has
                GossipMetadataPublisher publisher = new GossipMetadataPublisher(() -> log, current::get, evicted::contains, () -> false);
                Keyspaces published = null;
                try
                {
                    while (replay.hasNext())
                    {
                        replay.next();
                        Map<InetAddressAndPort, EndpointState> states = withoutEvicted(replay.endpointStates(), evicted);
                        assertEquals(String.format("seed %d (%s), step %d%n%s", seed, options, replay.stepIndex(), sequence),
                                     replay.replaced(), Sets.intersection(evicted, replay.endpointStates().keySet()));
                        boolean steady = isSteady(states, replay);
                        recordHibernatingPeers(states);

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
                        for (KeyspaceMetadata keyspace : replay.keyspaces())
                        {
                            for (Token token : tokensToCompare(replay))
                            {
                                String where = String.format("Seed %d (%s), step %d, %s, token %s", seed, options, replay.stepIndex(), keyspace.params.replication, token);
                                Set<InetAddressAndPort> expected = replay.follower().naturalReplicas(keyspace.name, token).endpoints();
                                assertEquals(where + "\n" + sequence, expected, metadata.placements().get(keyspace.params.replication).reads.forToken(token).get().endpoints());
                                assertTrue(where, !steady || replay.follower().pendingReplicas(keyspace.name, token).isEmpty());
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
        assertTrue(compared > 10000);
    }

    /** The states without evicted endpoints, after evicting those the states show replaced. */
    static Map<InetAddressAndPort, EndpointState> withoutEvicted(Map<InetAddressAndPort, EndpointState> states, Set<InetAddressAndPort> evicted)
    {
        states.keySet().removeAll(evicted);
        Map<InetAddressAndPort, EndpointState> nodes = new HashMap<>(states);
        nodes.values().removeIf(state -> !GossipHelper.hasNodeStates(state));
        evicted.addAll(GossipRingIdentity.of(nodes, partitioner, Directory.EMPTY).replaced);
        states.keySet().removeAll(evicted);
        return states;
    }

    /**
     * A peer that hibernates replaces a node at its own address, so system.peers_v2 has it, as the derivation expects.
     */
    private static void recordHibernatingPeers(Map<InetAddressAndPort, EndpointState> states)
    {
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : states.entrySet())
        {
            if (!entry.getKey().equals(self) && entry.getValue().getStatus().equals(VersionedValue.HIBERNATE))
                SystemKeyspace.updateTokens(entry.getKey(), entry.getValue().getTokens(partitioner));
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

    /** Every ring token, the token after it, and the minimum token. */
    private static Collection<Token> tokensToCompare(Replay replay)
    {
        List<Token> tokens = new ArrayList<>();
        tokens.add(partitioner.getMinimumToken());
        for (Token token : replay.follower().tokenMetadata().sortedTokens())
        {
            tokens.add(token);
            tokens.add(token.nextValidToken());
        }
        return tokens;
    }
}
