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

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;

/**
 * Random sequences of the gossip states DataStax 5.0 nodes announce while the ring changes: bootstraps (some aborted),
 * decommissions, moves (single tokens only, as DataStax 5.0 allows), replacements with a new or the same address,
 * removals (some forced), restarts, with several operations in flight at once, and keyspaces created and their
 * replication altered in between. A {@link Replay} applies a sequence to a {@link GossipFollower} and keeps the
 * endpoint states a node holds after each step.
 */
public class GossipSequenceGenerator
{
    public enum Kind
    {
        INITIAL, BOOTSTRAP, BOOTSTRAP_ABORTED, DECOMMISSION, MOVE, REPLACE, REPLACE_SAME_ADDRESS, REMOVE, REMOVE_FORCED, RESTART,
        CREATE_KEYSPACE, ALTER_KEYSPACE
    }

    public static class Options
    {
        public int datacenters = 1;
        public int racksPerDatacenter = 1;
        public int initialNodesPerDatacenter = 4;
        public int tokensPerNode = 1;
        public int steps = 60;
        public int maxConcurrentOperations = 3;
        public boolean transientReplicas;

        public Options datacenters(int datacenters, int racksPerDatacenter, int initialNodesPerDatacenter)
        {
            this.datacenters = datacenters;
            this.racksPerDatacenter = racksPerDatacenter;
            this.initialNodesPerDatacenter = initialNodesPerDatacenter;
            return this;
        }

        public Options tokensPerNode(int tokensPerNode)
        {
            this.tokensPerNode = tokensPerNode;
            return this;
        }

        public Options steps(int steps, int maxConcurrentOperations)
        {
            this.steps = steps;
            this.maxConcurrentOperations = maxConcurrentOperations;
            return this;
        }

        /** Keyspaces with transient replicas too. */
        public Options transientReplicas()
        {
            this.transientReplicas = true;
            return this;
        }

        @Override
        public String toString()
        {
            return String.format("datacenters=%d, racksPerDatacenter=%d, initialNodesPerDatacenter=%d, tokensPerNode=%d, steps=%d, maxConcurrentOperations=%d, transientReplicas=%s",
                                 datacenters, racksPerDatacenter, initialNodesPerDatacenter, tokensPerNode, steps, maxConcurrentOperations, transientReplicas);
        }
    }

    public abstract static class Step
    {
        /** The operation or keyspace change this step belongs to. */
        public final Kind kind;

        Step(Kind kind)
        {
            this.kind = kind;
        }

        abstract void apply(Replay replay);
    }

    /** New application states of an endpoint, as one gossip round brings them. */
    public static class StatesStep extends Step
    {
        public final InetAddressAndPort endpoint;
        public final int generation;
        public final Map<ApplicationState, VersionedValue> states;
        /** The endpoint this replacement with another address takes over with these states, if any. */
        public final InetAddressAndPort takesOver;

        StatesStep(Kind kind, InetAddressAndPort endpoint, int generation, Map<ApplicationState, VersionedValue> states, InetAddressAndPort takesOver)
        {
            super(kind);
            this.endpoint = endpoint;
            this.generation = generation;
            this.states = states;
            this.takesOver = takesOver;
        }

        void apply(Replay replay)
        {
            EndpointState state = replay.endpointStates.get(endpoint);
            if (state == null || state.getHeartBeatState().getGeneration() < generation)
            {
                state = new EndpointState(new HeartBeatState(generation, 0));
                replay.endpointStates.put(endpoint, state);
            }
            state.addApplicationStates(states);
            replay.follower.apply(endpoint, generation, states);
            if (takesOver != null)
                replay.replaced.add(takesOver);
        }

        @Override
        public String toString()
        {
            return kind + " " + endpoint + " generation " + generation + ": " + states.entrySet().stream()
                                                                                     .filter(e -> e.getKey() != ApplicationState.TOKENS)
                                                                                     .map(e -> e.getKey() + "=" + e.getValue().value)
                                                                                     .collect(Collectors.joining(", "));
        }
    }

    public static class LivenessStep extends Step
    {
        public final InetAddressAndPort endpoint;
        public final boolean alive;

        LivenessStep(Kind kind, InetAddressAndPort endpoint, boolean alive)
        {
            super(kind);
            this.endpoint = endpoint;
            this.alive = alive;
        }

        void apply(Replay replay)
        {
            if (alive)
                replay.alive.add(endpoint);
            else
                replay.alive.remove(endpoint);
        }

        @Override
        public String toString()
        {
            return kind + " " + endpoint + (alive ? " up" : " down");
        }
    }

    /** A joining endpoint that stopped announcing itself is removed from gossip and evicted, as a fat client is. */
    public static class FatClientRemovalStep extends Step
    {
        public final InetAddressAndPort endpoint;

        FatClientRemovalStep(Kind kind, InetAddressAndPort endpoint)
        {
            super(kind);
            this.endpoint = endpoint;
        }

        void apply(Replay replay)
        {
            replay.follower.removeEndpoint(endpoint);
            replay.follower.evict(endpoint);
            replay.endpointStates.remove(endpoint);
        }

        @Override
        public String toString()
        {
            return kind + " " + endpoint + " removed as a fat client";
        }
    }

    /** The endpoint's states are dropped: its quarantine or its {@code LEFT} or {@code removed} expiry ended. */
    public static class EvictionStep extends Step
    {
        public final InetAddressAndPort endpoint;

        EvictionStep(Kind kind, InetAddressAndPort endpoint)
        {
            super(kind);
            this.endpoint = endpoint;
        }

        void apply(Replay replay)
        {
            replay.follower.evict(endpoint);
            replay.endpointStates.remove(endpoint);
            replay.replaced.remove(endpoint);
        }

        @Override
        public String toString()
        {
            return kind + " " + endpoint + " evicted";
        }
    }

    public static class KeyspaceStep extends Step
    {
        public final KeyspaceMetadata keyspace;

        KeyspaceStep(Kind kind, KeyspaceMetadata keyspace)
        {
            super(kind);
            this.keyspace = keyspace;
        }

        void apply(Replay replay)
        {
            replay.keyspaces = replay.keyspaces.withAddedOrUpdated(keyspace);
            replay.follower.setKeyspace(keyspace.name, keyspace.params.replication);
        }

        @Override
        public String toString()
        {
            return kind + " " + keyspace.name + " " + keyspace.params.replication;
        }
    }

    public static class Sequence
    {
        public final InetAddressAndPort self;
        public final IPartitioner partitioner;
        public final List<Step> steps;

        Sequence(InetAddressAndPort self, IPartitioner partitioner, List<Step> steps)
        {
            this.self = self;
            this.partitioner = partitioner;
            this.steps = Collections.unmodifiableList(steps);
        }

        public Set<Kind> kinds()
        {
            Set<Kind> kinds = EnumSet.noneOf(Kind.class);
            for (Step step : steps)
                kinds.add(step.kind);
            return kinds;
        }

        @Override
        public String toString()
        {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < steps.size(); i++)
                sb.append(i).append(": ").append(steps.get(i)).append('\n');
            return sb.toString();
        }
    }

    /**
     * Applies a sequence step by step. {@link #endpointStates()} are the states a node holds after the step, including
     * those of endpoints removed from the ring and not yet evicted.
     */
    public static class Replay
    {
        public final Sequence sequence;
        private final Map<InetAddressAndPort, EndpointState> endpointStates = new HashMap<>();
        private final Set<InetAddressAndPort> alive = new HashSet<>();
        private final Set<InetAddressAndPort> replaced = new HashSet<>();
        private final GossipFollower follower;
        private Keyspaces keyspaces = Keyspaces.NONE;
        private int next = 0;

        public Replay(Sequence sequence)
        {
            this.sequence = sequence;
            this.follower = new GossipFollower(sequence.self, sequence.partitioner, alive::contains);
        }

        public boolean hasNext()
        {
            return next < sequence.steps.size();
        }

        public Step next()
        {
            Step step = sequence.steps.get(next++);
            step.apply(this);
            return step;
        }

        public int stepIndex()
        {
            return next - 1;
        }

        public GossipFollower follower()
        {
            return follower;
        }

        public Keyspaces keyspaces()
        {
            return keyspaces;
        }

        public Predicate<InetAddressAndPort> isAlive()
        {
            return alive::contains;
        }

        /** Endpoints a replacement with another address took over, until they are evicted. */
        public Set<InetAddressAndPort> replaced()
        {
            return Collections.unmodifiableSet(replaced);
        }

        /** A copy of the endpoint states after the last step. */
        public Map<InetAddressAndPort, EndpointState> endpointStates()
        {
            Map<InetAddressAndPort, EndpointState> copy = new HashMap<>();
            endpointStates.forEach((endpoint, state) -> copy.put(endpoint, new EndpointState(state)));
            return copy;
        }
    }

    private static class Node
    {
        final InetAddressAndPort endpoint;
        final String dc;
        final String rack;
        final UUID hostId;
        int generation = 1;
        Collection<Token> tokens;
        boolean alive = true;
        boolean rpcReady;
        Kind operation;

        Node(InetAddressAndPort endpoint, String dc, String rack, UUID hostId, Collection<Token> tokens)
        {
            this.endpoint = endpoint;
            this.dc = dc;
            this.rack = rack;
            this.hostId = hostId;
            this.tokens = tokens;
        }
    }

    /** An operation in flight: its remaining steps, each produced when it is taken. */
    private interface Operation
    {
        /** @return false once the operation has no more steps. */
        boolean step();
    }

    private final Random random;
    private final Options options;
    private final InetAddressAndPort self;
    private final IPartitioner partitioner;
    private final VersionedValue.VersionedValueFactory values;
    private final List<Step> steps = new ArrayList<>();
    private final Map<InetAddressAndPort, Node> ring = new LinkedHashMap<>();
    private final Set<Token> usedTokens = new HashSet<>();
    private final List<Operation> inFlight = new ArrayList<>();
    private final Map<String, KeyspaceMetadata> keyspaces = new LinkedHashMap<>();
    private final UUID schemaVersion;
    private int nextAddress = 0;
    private int lastStart = 1;

    private GossipSequenceGenerator(Random random, Options options, InetAddressAndPort self, IPartitioner partitioner)
    {
        this.random = random;
        this.options = options;
        this.self = self;
        this.partitioner = partitioner;
        AtomicInteger versions = new AtomicInteger();
        this.values = new VersionedValue.VersionedValueFactory(partitioner, versions::incrementAndGet);
        this.schemaVersion = uuid();
    }

    /**
     * A sequence that starts with every initial node in {@code NORMAL} ({@code self} first) and a keyspace of each
     * replication strategy.
     */
    public static Sequence generate(Random random, Options options, InetAddressAndPort self, IPartitioner partitioner)
    {
        GossipSequenceGenerator generator = new GossipSequenceGenerator(random, options, self, partitioner);
        generator.generate();
        return new Sequence(self, partitioner, generator.steps);
    }

    private void generate()
    {
        for (int dc = 1; dc <= options.datacenters; dc++)
        {
            for (int i = 0; i < options.initialNodesPerDatacenter; i++)
            {
                InetAddressAndPort endpoint = dc == 1 && i == 0 ? self : nextAddress();
                Node node = new Node(endpoint, "dc" + dc, "rack" + (1 + i % options.racksPerDatacenter), uuid(), newTokens());
                ring.put(endpoint, node);
                states(Kind.INITIAL, node, normalStates(node, true));
                steps.add(new LivenessStep(Kind.INITIAL, endpoint, true));
            }
        }
        createKeyspace(Kind.INITIAL, KeyspaceParams.simple(1 + random.nextInt(3)), ntsParams(), KeyspaceParams.everywhere());
        if (options.transientReplicas)
        {
            List<Object> args = new ArrayList<>();
            for (int dc = 1; dc <= options.datacenters; dc++)
            {
                args.add("dc" + dc);
                args.add("3/1");
            }
            createKeyspace(Kind.INITIAL, KeyspaceParams.simple("3/1"), KeyspaceParams.nts(args.toArray()));
        }

        while (steps.size() < options.steps)
        {
            if (!inFlight.isEmpty() && (inFlight.size() >= options.maxConcurrentOperations || random.nextInt(3) == 0))
            {
                Operation operation = inFlight.get(random.nextInt(inFlight.size()));
                if (!operation.step())
                    inFlight.remove(operation);
                continue;
            }

            switch (random.nextInt(8))
            {
                case 0: case 1:
                    startBootstrap();
                    break;
                case 2:
                    startDecommission();
                    break;
                case 3:
                    if (options.tokensPerNode == 1)
                        startMove();
                    break;
                case 4:
                    startReplace(random.nextBoolean());
                    break;
                case 5:
                    startRemove();
                    break;
                case 6:
                    startRestart();
                    break;
                case 7:
                    if (random.nextBoolean())
                        createKeyspace(Kind.CREATE_KEYSPACE, randomKeyspaceParams());
                    else
                        alterKeyspace();
                    break;
            }
        }
    }

    private InetAddressAndPort nextAddress()
    {
        int address = ++nextAddress;
        try
        {
            return InetAddressAndPort.getByAddress(new byte[]{ 127, 0, (byte) (1 + address / 250), (byte) (1 + address % 250) });
        }
        catch (UnknownHostException e)
        {
            throw new AssertionError(e);
        }
    }

    private UUID uuid()
    {
        return new UUID(random.nextLong(), random.nextLong());
    }

    private Collection<Token> newTokens()
    {
        List<Token> tokens = new ArrayList<>(options.tokensPerNode);
        while (tokens.size() < options.tokensPerNode)
        {
            Token token = partitioner.getRandomToken(random);
            if (usedTokens.add(token))
                tokens.add(token);
        }
        return tokens;
    }

    private void states(Kind kind, Node node, Map<ApplicationState, VersionedValue> states)
    {
        steps.add(new StatesStep(kind, node.endpoint, node.generation, states, null));
    }

    private Map<ApplicationState, VersionedValue> identityStates(Node node)
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.DC, values.datacenter(node.dc));
        states.put(ApplicationState.RACK, values.rack(node.rack));
        states.put(ApplicationState.HOST_ID, values.hostId(node.hostId));
        states.put(ApplicationState.RELEASE_VERSION, values.releaseVersion("5.0.0"));
        states.put(ApplicationState.NET_VERSION, values.networkVersion(MessagingService.VERSION_DS_20));
        states.put(ApplicationState.INTERNAL_ADDRESS_AND_PORT, values.internalAddressAndPort(node.endpoint));
        states.put(ApplicationState.NATIVE_ADDRESS_AND_PORT, values.nativeaddressAndPort(node.endpoint.withPort(9042)));
        states.put(ApplicationState.SCHEMA, values.schema(schemaVersion));
        return states;
    }

    /** Every state of a node that is down, under a new generation, as a removal coordinator announces it. */
    private Map<ApplicationState, VersionedValue> removalStates(Node node, VersionedValue status, VersionedValue coordinator)
    {
        node.generation++;
        Map<ApplicationState, VersionedValue> states = identityStates(node);
        states.put(ApplicationState.RPC_READY, values.rpcReady(node.rpcReady));
        states.put(ApplicationState.TOKENS, values.tokens(node.tokens));
        states.put(ApplicationState.REMOVAL_COORDINATOR, coordinator);
        states.putAll(statusStates(status.value.split(VersionedValue.DELIMITER_STR)[0], status));
        return states;
    }

    private Map<ApplicationState, VersionedValue> statusStates(String status, VersionedValue value)
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.STATUS_WITH_PORT, value);
        states.put(ApplicationState.STATUS, value);
        assert value.value.startsWith(status);
        return states;
    }

    /** The node's {@code NORMAL} states, with its client transport ready. */
    private Map<ApplicationState, VersionedValue> normalStates(Node node, boolean withIdentity)
    {
        Map<ApplicationState, VersionedValue> states = withIdentity ? identityStates(node) : new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.TOKENS, values.tokens(node.tokens));
        states.putAll(statusStates(VersionedValue.STATUS_NORMAL, values.normal(node.tokens)));
        states.put(ApplicationState.RPC_READY, values.rpcReady(true));
        node.rpcReady = true;
        return states;
    }

    private List<Node> candidates(Predicate<Node> predicate)
    {
        return ring.values().stream()
                   .filter(n -> !n.endpoint.equals(self) && n.operation == null)
                   .filter(predicate)
                   .collect(Collectors.toList());
    }

    private <T> T pick(List<T> list)
    {
        return list.isEmpty() ? null : list.get(random.nextInt(list.size()));
    }

    /** Each datacenter keeps two nodes with no operation in flight. */
    private boolean canLeave(Node node)
    {
        return ring.values().stream().filter(n -> n.dc.equals(node.dc) && n.operation == null).count() > 2;
    }

    /** One of the datacenter's racks, or sometimes a new one. */
    private String randomRack()
    {
        return "rack" + (1 + random.nextInt(options.racksPerDatacenter + (random.nextInt(4) == 0 ? 1 : 0)));
    }

    /**
     * The generation of a node that starts now: a node's generation is the time it started, and a removal coordinator
     * only adds one to a removed node's generation.
     */
    private int nextStart()
    {
        lastStart += 1000;
        return lastStart;
    }

    private void startBootstrap()
    {
        String dc = "dc" + (1 + random.nextInt(options.datacenters));
        Node node = new Node(nextAddress(), dc, randomRack(), uuid(), newTokens());
        node.generation = nextStart();
        node.operation = random.nextInt(5) == 0 ? Kind.BOOTSTRAP_ABORTED : Kind.BOOTSTRAP;
        Kind kind = node.operation;
        ring.put(node.endpoint, node);
        boolean announced = random.nextBoolean();
        if (announced)
            states(kind, node, identityStates(node));

        inFlight.add(new Operation()
        {
            int phase = 0;

            public boolean step()
            {
                switch (phase++)
                {
                    case 0:
                        Map<ApplicationState, VersionedValue> states = announced ? new EnumMap<>(ApplicationState.class) : identityStates(node);
                        states.put(ApplicationState.TOKENS, values.tokens(node.tokens));
                        states.putAll(statusStates(VersionedValue.STATUS_BOOTSTRAPPING, values.bootstrapping(node.tokens)));
                        states(kind, node, states);
                        return true;
                    default:
                        if (kind == Kind.BOOTSTRAP_ABORTED)
                        {
                            steps.add(new LivenessStep(kind, node.endpoint, false));
                            steps.add(new FatClientRemovalStep(kind, node.endpoint));
                            ring.remove(node.endpoint);
                            usedTokens.removeAll(node.tokens);
                        }
                        else
                        {
                            states(kind, node, normalStates(node, false));
                            node.operation = null;
                        }
                        return false;
                }
            }
        });
        steps.add(new LivenessStep(kind, node.endpoint, true));
    }

    private void startDecommission()
    {
        Node node = pick(candidates(n -> n.alive && canLeave(n)));
        if (node == null)
            return;
        node.operation = Kind.DECOMMISSION;
        states(Kind.DECOMMISSION, node, statusStates(VersionedValue.STATUS_LEAVING, values.leaving(node.tokens)));
        inFlight.add(new Operation()
        {
            int phase = 0;

            public boolean step()
            {
                switch (phase++)
                {
                    case 0:
                        states(Kind.DECOMMISSION, node, statusStates(VersionedValue.STATUS_LEFT, values.left(node.tokens, Long.MAX_VALUE)));
                        steps.add(new LivenessStep(Kind.DECOMMISSION, node.endpoint, false));
                        ring.remove(node.endpoint);
                        return true;
                    default:
                        steps.add(new EvictionStep(Kind.DECOMMISSION, node.endpoint));
                        return false;
                }
            }
        });
    }

    private void startMove()
    {
        Node node = pick(candidates(n -> n.alive));
        if (node == null)
            return;
        node.operation = Kind.MOVE;
        Collection<Token> target = newTokens();
        states(Kind.MOVE, node, statusStates(VersionedValue.STATUS_MOVING, values.moving(target.iterator().next())));
        inFlight.add(() -> {
            usedTokens.removeAll(node.tokens);
            node.tokens = target;
            states(Kind.MOVE, node, normalStates(node, false));
            node.operation = null;
            return false;
        });
    }

    private void startReplace(boolean sameAddress)
    {
        Node old = pick(candidates(n -> !n.alive));
        if (old == null)
        {
            Node victim = pick(candidates(n -> n.alive && canLeave(n)));
            if (victim != null)
                stop(victim);
            return;
        }

        if (sameAddress)
        {
            old.operation = Kind.REPLACE_SAME_ADDRESS;
            old.generation = nextStart();
            Map<ApplicationState, VersionedValue> states = identityStates(old);
            states.put(ApplicationState.TOKENS, values.tokens(old.tokens));
            states.putAll(statusStates(VersionedValue.HIBERNATE, values.hibernate(true)));
            states(Kind.REPLACE_SAME_ADDRESS, old, states);
            inFlight.add(() -> {
                states(Kind.REPLACE_SAME_ADDRESS, old, normalStates(old, false));
                steps.add(new LivenessStep(Kind.REPLACE_SAME_ADDRESS, old.endpoint, true));
                old.alive = true;
                old.operation = null;
                return false;
            });
            return;
        }

        old.operation = Kind.REPLACE;
        Node node = new Node(nextAddress(), old.dc, old.rack, uuid(), old.tokens);
        // sometimes the replaced node's generation is ahead of the replacement's, as with a clock that was ahead
        int order = random.nextInt(6);
        node.generation = order == 0 ? Math.max(1, old.generation - 1) : order == 1 ? old.generation : nextStart();
        node.operation = Kind.REPLACE;
        ring.put(node.endpoint, node);
        Map<ApplicationState, VersionedValue> states = identityStates(node);
        states.put(ApplicationState.TOKENS, values.tokens(node.tokens));
        states.putAll(statusStates(VersionedValue.STATUS_BOOTSTRAPPING_REPLACE, values.bootReplacingWithPort(old.endpoint)));
        states.put(ApplicationState.STATUS, values.bootReplacing(old.endpoint.getAddress()));
        states(Kind.REPLACE, node, states);
        steps.add(new LivenessStep(Kind.REPLACE, node.endpoint, true));
        inFlight.add(new Operation()
        {
            int phase = 0;

            public boolean step()
            {
                switch (phase++)
                {
                    case 0:
                        steps.add(new StatesStep(Kind.REPLACE, node.endpoint, node.generation, normalStates(node, false), old.endpoint));
                        ring.remove(old.endpoint);
                        node.operation = null;
                        return true;
                    default:
                        steps.add(new EvictionStep(Kind.REPLACE, old.endpoint));
                        return false;
                }
            }
        });
    }

    private void startRemove()
    {
        Node node = pick(candidates(n -> !n.alive && canLeave(n)));
        if (node == null)
        {
            Node victim = pick(candidates(n -> n.alive && canLeave(n)));
            if (victim != null)
                stop(victim);
            return;
        }
        Node coordinator = pick(candidates(n -> n.alive));
        if (coordinator == null)
            return;
        // 5.0's forced removal completes every removal and decommission in flight, so it is generated only when none is
        boolean othersLeaving = ring.values().stream()
                                    .anyMatch(n -> n.operation == Kind.DECOMMISSION || n.operation == Kind.REMOVE || n.operation == Kind.REMOVE_FORCED);
        Kind kind = !othersLeaving && random.nextInt(4) == 0 ? Kind.REMOVE_FORCED : Kind.REMOVE;
        node.operation = kind;
        VersionedValue coordinatorState = values.removalCoordinator(coordinator.hostId);
        states(kind, node, removalStates(node, values.removingNonlocal(node.hostId), coordinatorState));
        // a forced removal completes at once, without waiting for the replicas to be restored
        if (kind == Kind.REMOVE_FORCED)
            removed(kind, node, coordinatorState);
        inFlight.add(new Operation()
        {
            int phase = kind == Kind.REMOVE_FORCED ? 1 : 0;

            public boolean step()
            {
                switch (phase++)
                {
                    case 0:
                        removed(kind, node, coordinatorState);
                        return true;
                    default:
                        steps.add(new EvictionStep(kind, node.endpoint));
                        return false;
                }
            }
        });
    }

    private void removed(Kind kind, Node node, VersionedValue coordinatorState)
    {
        states(kind, node, removalStates(node, values.removedNonlocal(node.hostId, Long.MAX_VALUE), coordinatorState));
        ring.remove(node.endpoint);
    }

    /** The node is stopped by a drain, which announces {@code shutdown}, or crashes. */
    private void stop(Node node)
    {
        if (random.nextBoolean())
        {
            Map<ApplicationState, VersionedValue> states = statusStates(VersionedValue.SHUTDOWN, values.shutdown(true));
            states.put(ApplicationState.RPC_READY, values.rpcReady(false));
            node.rpcReady = false;
            states(Kind.RESTART, node, states);
        }
        steps.add(new LivenessStep(Kind.RESTART, node.endpoint, false));
        node.alive = false;
    }

    private void startRestart()
    {
        Node node = pick(candidates(n -> true));
        if (node == null)
            return;
        if (node.alive)
        {
            stop(node);
            return;
        }
        // a node that starts announces its own states and tokens first, then its datacenter and rack, and its status
        // once it has joined the ring; it can stop before that
        node.generation = nextStart();
        node.operation = Kind.RESTART;
        Map<ApplicationState, VersionedValue> states = identityStates(node);
        states.remove(ApplicationState.DC);
        states.remove(ApplicationState.RACK);
        states.put(ApplicationState.TOKENS, values.tokens(node.tokens));
        states(Kind.RESTART, node, states);
        steps.add(new LivenessStep(Kind.RESTART, node.endpoint, true));
        node.alive = true;
        inFlight.add(new Operation()
        {
            boolean located;

            public boolean step()
            {
                if (!located)
                {
                    located = true;
                    Map<ApplicationState, VersionedValue> location = new EnumMap<>(ApplicationState.class);
                    location.put(ApplicationState.DC, values.datacenter(node.dc));
                    location.put(ApplicationState.RACK, values.rack(node.rack));
                    states(Kind.RESTART, node, location);
                    return true;
                }
                if (random.nextInt(4) == 0)
                {
                    steps.add(new LivenessStep(Kind.RESTART, node.endpoint, false));
                    node.alive = false;
                }
                else
                {
                    states(Kind.RESTART, node, normalStates(node, false));
                }
                node.operation = null;
                return false;
            }
        });
    }

    private KeyspaceParams ntsParams()
    {
        List<Object> args = new ArrayList<>();
        for (int dc = 1; dc <= options.datacenters; dc++)
        {
            args.add("dc" + dc);
            args.add(Integer.toString(1 + random.nextInt(3)));
        }
        return KeyspaceParams.nts(args.toArray());
    }

    private KeyspaceParams randomKeyspaceParams()
    {
        switch (random.nextInt(3))
        {
            case 0:
                return KeyspaceParams.simple(1 + random.nextInt(3));
            case 1:
                return ntsParams();
            default:
                return KeyspaceParams.everywhere();
        }
    }

    private void createKeyspace(Kind kind, KeyspaceParams... params)
    {
        for (KeyspaceParams p : params)
        {
            KeyspaceMetadata keyspace = KeyspaceMetadata.create("ks" + keyspaces.size(), p);
            keyspaces.put(keyspace.name, keyspace);
            steps.add(new KeyspaceStep(kind, keyspace));
        }
    }

    private void alterKeyspace()
    {
        KeyspaceMetadata keyspace = pick(new ArrayList<>(keyspaces.values()));
        KeyspaceParams params = randomKeyspaceParams();
        while (params.replication.equals(keyspace.params.replication))
            params = randomKeyspaceParams();
        KeyspaceMetadata altered = keyspace.withSwapped(params);
        keyspaces.put(altered.name, altered);
        steps.add(new KeyspaceStep(Kind.ALTER_KEYSPACE, altered));
    }
}
