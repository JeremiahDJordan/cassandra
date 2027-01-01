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
package org.apache.cassandra.index.json.search;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.locator.RackInferringSnitch;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.sorted.SearchScores;
import org.apache.cassandra.service.reads.sorted.SearchScoresTest;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class RackPlansTest
{
    private static final IEndpointSnitch SNITCH = new RackInferringSnitch();

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setDynamicUpdateInterval(1_000_000);
        DatabaseDescriptor.setEndpointSnitch(SNITCH);
        DatabaseDescriptor.setLocalDataCenter("0");
        StorageService.instance.unsafeInitialize();
    }

    @After
    public void restoreSnitch()
    {
        DatabaseDescriptor.setEndpointSnitch(SNITCH);
        SearchScoresTest.reset();
    }

    /** The address has the datacenter and the rack. */
    private static InetAddressAndPort node(int datacenter, int rack, int number)
    {
        try
        {
            return InetAddressAndPort.getByName("10." + datacenter + '.' + rack + '.' + number);
        }
        catch (UnknownHostException e)
        {
            throw new AssertionError(e);
        }
    }

    private static int rack(InetAddressAndPort node)
    {
        return Integer.parseInt(SNITCH.getRack(node));
    }

    /**
     * Nodes with random tokens, those of the racks in turn, and the nearest live replicas of all ranges.
     */
    private static final class Ring
    {
        private final TokenMetadata tokens = new TokenMetadata();
        private final List<InetAddressAndPort> nodes = new ArrayList<>();
        private final Set<InetAddressAndPort> down = new HashSet<>();
        private final Map<String, String> replicas = new HashMap<>();
        private final Map<Token, EndpointsForRange> natural = new HashMap<>();
        private final Random random;

        private Ring(int seed)
        {
            random = new Random(seed);
        }

        private Ring add(int datacenter, int racks, int count, int tokensOfNode)
        {
            natural.clear();
            replicas.put(String.valueOf(datacenter), "3");
            for (int i = 0; i < count; i++)
            {
                InetAddressAndPort node = node(datacenter, i % racks, 1 + i);
                nodes.add(node);
                Set<Token> ofNode = new HashSet<>();
                while (ofNode.size() < tokensOfNode)
                    ofNode.add(new LongToken(random.nextLong()));
                tokens.updateNormalTokens(ofNode, node);
            }
            return this;
        }

        private Set<InetAddressAndPort> ofRacks(Integer... racks)
        {
            Set<InetAddressAndPort> all = new HashSet<>();
            for (InetAddressAndPort node : nodes)
            {
                if (List.of(racks).contains(rack(node)))
                    all.add(node);
            }
            return all;
        }

        private List<ReplicaPlan.ForRangeRead> plans(ConsistencyLevel consistency, Map<InetAddressAndPort, Double> distances)
        {
            NetworkTopologyStrategy strategy = new NetworkTopologyStrategy("ks", tokens, SNITCH, replicas);
            int wanted = consistency.blockFor(strategy);
            List<ReplicaPlan.ForRangeRead> plans = new ArrayList<>();
            List<Token> sorted = tokens.sortedTokens();
            for (int i = 0; i < sorted.size(); i++)
            {
                Token right = sorted.get(i);
                Range<Token> range = new Range<>(sorted.get((i + sorted.size() - 1) % sorted.size()), right);
                EndpointsForRange candidates = natural.computeIfAbsent(right, token -> strategy.calculateNaturalReplicas(token, tokens))
                                                       .filter(replica -> !down.contains(replica.endpoint()))
                                                       .sorted((a, b) -> Double.compare(distances.get(a.endpoint()), distances.get(b.endpoint())));
                plans.add(new ReplicaPlan.ForRangeRead(null, strategy, consistency, Range.makeRowRange(range), candidates,
                                                       candidates.subList(0, Math.min(wanted, candidates.size())), 1));
            }
            return plans;
        }

        /** As a dynamic snitch orders them, by chance. */
        private List<ReplicaPlan.ForRangeRead> plans(ConsistencyLevel consistency)
        {
            Map<InetAddressAndPort, Double> distances = new HashMap<>();
            for (InetAddressAndPort node : nodes)
                distances.put(node, (node.addressBytes[1] == 0 ? 0 : 1) + random.nextDouble());
            return plans(consistency, distances);
        }
    }

    private static Set<InetAddressAndPort> asked(Collection<ReplicaPlan.ForRangeRead> plans)
    {
        Set<InetAddressAndPort> nodes = new HashSet<>();
        plans.forEach(plan -> nodes.addAll(plan.contacts().endpoints()));
        return nodes;
    }

    private static Set<Integer> racks(Collection<InetAddressAndPort> nodes)
    {
        Set<Integer> racks = new TreeSet<>();
        nodes.forEach(node -> racks.add(rack(node)));
        return racks;
    }

    private static void assertSameRanges(List<ReplicaPlan.ForRangeRead> plans, List<ReplicaPlan.ForRangeRead> nearest, int wanted)
    {
        assertThat(plans).hasSameSizeAs(nearest);
        for (int i = 0; i < plans.size(); i++)
        {
            assertThat(plans.get(i).range()).isEqualTo(nearest.get(i).range());
            assertThat(plans.get(i).readCandidates().endpointList()).isEqualTo(nearest.get(i).readCandidates().endpointList());
            assertThat(plans.get(i).contacts().size()).isEqualTo(wanted);
            assertThat(plans.get(i).readCandidates().endpoints()).containsAll(plans.get(i).contacts().endpoints());
        }
    }

    @Test
    public void testLayouts()
    {
        for (int racks = 1; racks <= 4; racks++)
        {
            for (int tokens : new int[]{ 1, 16 })
            {
                for (int nodes : new int[]{ 3, 6, 9, 10, 12, 30 })
                {
                    if (nodes < racks)
                        continue;
                    Ring ring = new Ring(100 * racks + nodes + tokens).add(0, racks, nodes, tokens);
                    for (ConsistencyLevel consistency : List.of(ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_ONE, ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.QUORUM))
                    {
                        int wanted = consistency == ConsistencyLevel.ONE || consistency == ConsistencyLevel.LOCAL_ONE ? 1 : 2;
                        for (InetAddressAndPort coordinator : ring.nodes.subList(0, racks))
                        {
                            for (int page = 0; page < 2; page++)
                            {
                                String description = racks + " racks, " + tokens + " tokens, " + nodes + " nodes, " + consistency;
                                List<ReplicaPlan.ForRangeRead> nearest = ring.plans(consistency);
                                List<ReplicaPlan.ForRangeRead> plans = RackPlans.of(nearest, consistency, coordinator);
                                assertSameRanges(plans, nearest, wanted);
                                if (plans == nearest)
                                {
                                    // with three racks each of them has one replica of every range
                                    if (racks == 3)
                                        assertThat(asked(nearest).size()).as(description).isLessThanOrEqualTo(wanted * (nodes + 2) / 3 + 1);
                                    continue;
                                }
                                // with fewer nodes than ranges a rack of four can have that by chance
                                assertThat(racks).as(description).isGreaterThan(2);
                                Set<InetAddressAndPort> asked = asked(plans);
                                assertThat(asked.size()).as(description).isLessThan(asked(nearest).size());
                                assertThat(racks(asked)).as(description).hasSize(wanted);
                                assertThat(asked).as(description).isEqualTo(ring.ofRacks(racks(asked).toArray(new Integer[0])));
                                for (ReplicaPlan.ForRangeRead plan : plans)
                                {
                                    for (int rack : racks(asked))
                                        assertThat(plan.readCandidates().endpointList()).as(description).filteredOn(node -> rack(node) == rack).hasSize(1);
                                }
                                if (racks == 3)
                                    assertThat(racks(asked)).as(description).contains(rack(coordinator));
                            }
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testNodesAreAskedEquallyOften()
    {
        for (int nodes : new int[]{ 9, 12, 30 })
        {
            Ring ring = new Ring(nodes).add(0, 3, nodes, 16);
            for (ConsistencyLevel consistency : List.of(ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_QUORUM))
            {
                int pages = 0;
                Map<InetAddressAndPort, Integer> timesAsked = new HashMap<>();
                for (InetAddressAndPort coordinator : ring.nodes)
                {
                    for (int page = 0; page < 10; page++, pages++)
                    {
                        for (InetAddressAndPort node : asked(RackPlans.of(ring.plans(consistency), consistency, coordinator)))
                            timesAsked.merge(node, 1, Integer::sum);
                    }
                }
                int expected = consistency == ConsistencyLevel.ONE ? pages / 3 : pages * 2 / 3;
                for (InetAddressAndPort node : ring.nodes)
                    assertThat(timesAsked.get(node)).as("%s of %s nodes at %s", node, nodes, consistency).isBetween(expected * 9 / 10, expected * 11 / 10 + 1);
            }
        }
    }

    @Test
    public void testNodesThatAreDown()
    {
        Ring ring = new Ring(1).add(0, 3, 9, 16);
        InetAddressAndPort coordinator = node(0, 0, 1);
        for (int page = 0; page < 10; page++)
        {
            // in another rack
            ring.down.clear();
            ring.down.add(node(0, 1, 5));
            assertThat(asked(RackPlans.of(ring.plans(ConsistencyLevel.LOCAL_QUORUM), ConsistencyLevel.LOCAL_QUORUM, coordinator))).isEqualTo(ring.ofRacks(0, 2));
            // in its own
            ring.down.clear();
            ring.down.add(node(0, 0, 4));
            assertThat(asked(RackPlans.of(ring.plans(ConsistencyLevel.LOCAL_QUORUM), ConsistencyLevel.LOCAL_QUORUM, coordinator))).isEqualTo(ring.ofRacks(1, 2));
            // there is only one whole rack
            ring.down.add(node(0, 1, 5));
            List<ReplicaPlan.ForRangeRead> nearest = ring.plans(ConsistencyLevel.LOCAL_QUORUM);
            assertThat(RackPlans.of(nearest, ConsistencyLevel.LOCAL_QUORUM, coordinator)).isSameAs(nearest);
            assertThat(asked(RackPlans.of(ring.plans(ConsistencyLevel.ONE), ConsistencyLevel.ONE, coordinator))).isEqualTo(ring.ofRacks(2));
        }
    }

    @Test
    public void testNodesThatRefuse()
    {
        for (int nodes : new int[]{ 3, 9 })
        {
            Ring ring = new Ring(nodes).add(0, 3, nodes, 16);
            for (int page = 0; page < 10; page++)
            {
                SearchScoresTest.reset();
                // in the coordinator's rack
                SearchScores.instance.onFailure(node(0, 0, nodes - 2));
                assertThat(askedRacks(ring, ConsistencyLevel.ONE)).isIn(Set.of(1), Set.of(2));
                assertThat(askedRacks(ring, ConsistencyLevel.LOCAL_QUORUM)).isEqualTo(Set.of(1, 2));
                // in another one as well, and one rack is too few for a quorum
                SearchScores.instance.onFailure(node(0, 1, nodes - 1));
                assertThat(askedRacks(ring, ConsistencyLevel.ONE)).isEqualTo(Set.of(2));
                assertThat(askedRacks(ring, ConsistencyLevel.LOCAL_QUORUM)).hasSize(2);
                // in all of them
                SearchScores.instance.onFailure(node(0, 2, nodes));
                assertThat(askedRacks(ring, ConsistencyLevel.ONE)).hasSize(1);
            }
        }
    }

    @Test
    public void testConcurrentSearchesAfterRefusal() throws Exception
    {
        Ring ring = new Ring(1).add(0, 3, 9, 16);
        InetAddressAndPort coordinator = node(0, 0, 1);
        InetAddressAndPort full = node(0, 0, 4);
        ConsistencyLevel consistency = ConsistencyLevel.LOCAL_QUORUM;
        List<ReplicaPlan.ForRangeRead> nearest = ring.plans(consistency);
        SearchScoresTest.reset();
        SearchScores.instance.onFailure(full);
        assertThat(asked(RackPlans.of(nearest, consistency, coordinator))).doesNotContain(full);
        SearchScoresTest.advance(40);

        // Six searches at the same coordinator, before the first gets its answer.
        ExecutorService executor = Executors.newFixedThreadPool(6);
        try
        {
            CyclicBarrier start = new CyclicBarrier(6);
            List<Future<Boolean>> searches = new ArrayList<>();
            for (int i = 0; i < 6; i++)
                searches.add(executor.submit(() -> {
                    start.await();
                    return asked(RackPlans.of(nearest, consistency, coordinator)).contains(full);
                }));
            int attempts = 0;
            for (Future<Boolean> search : searches)
                if (search.get())
                    attempts++;
            assertThat(attempts).isEqualTo(1);

            SearchScores.instance.record(Map.of(full, SearchScoresTest.millis(1), coordinator, SearchScoresTest.millis(1)));
            for (int i = 0; i < 6; i++)
                assertThat(asked(RackPlans.of(nearest, consistency, coordinator))).contains(full);
        }
        finally
        {
            executor.shutdown();
        }
    }

    @Test
    public void testScoresOfSearches()
    {
        Ring ring = new Ring(1).add(0, 3, 9, 16);
        InetAddressAndPort slow = node(0, 0, 4);
        Map<InetAddressAndPort, Long> times = Map.of(slow, SearchScoresTest.millis(100), node(0, 0, 1), SearchScoresTest.millis(1));
        SearchScores.instance.record(times);
        assertThat(askedRacks(ring, ConsistencyLevel.ONE)).isEqualTo(Set.of(0));
        SearchScores.instance.record(times);
        assertThat(askedRacks(ring, ConsistencyLevel.LOCAL_QUORUM)).isEqualTo(Set.of(1, 2));
        SearchScores.instance.onFailure(node(0, 1, 5));
        assertThat(askedRacks(ring, ConsistencyLevel.LOCAL_QUORUM)).isEqualTo(Set.of(0, 2));
    }

    @Test
    public void testRackThatCounts()
    {
        InetAddressAndPort a = node(0, 0, 1);
        InetAddressAndPort b = node(0, 1, 2);
        InetAddressAndPort c = node(0, 2, 3);
        List<Set<InetAddressAndPort>> racks = List.of(Set.of(a), Set.of(b), Set.of(c));
        SearchScores.instance.onFailure(a);
        RackPlans choice = new RackPlans();
        assertThat(choice.countingRack(racks, 0)).doesNotContain(a);
        assertThat(choice.countingRack(racks, 1)).containsOnly(b);
        assertThat(choice.countingRack(racks, 2)).containsOnly(c);
    }

    @Test
    public void testOneRange()
    {
        Ring ring = new Ring(1).add(0, 1, 6, 16);
        ConsistencyLevel consistency = ConsistencyLevel.LOCAL_QUORUM;
        List<ReplicaPlan.ForRangeRead> one = ring.plans(consistency).subList(0, 1);
        List<InetAddressAndPort> candidates = one.get(0).readCandidates().endpointList();
        SearchScores.instance.onFailure(candidates.get(0));
        assertThat(asked(RackPlans.of(one, consistency, ring.nodes.get(0)))).containsExactlyInAnyOrder(candidates.get(1), candidates.get(2));
    }

    private static Set<Integer> askedRacks(Ring ring, ConsistencyLevel consistency)
    {
        return racks(asked(RackPlans.of(ring.plans(consistency), consistency, node(0, 0, 1))));
    }

    @Test
    public void testSlowNodes()
    {
        Ring ring = new Ring(2).add(0, 3, 9, 16);
        InetAddressAndPort coordinator = node(0, 0, 1);
        assertThat(racksOf(ring, coordinator, null, 1)).isEqualTo(Set.of(Set.of(0, 1), Set.of(0, 2)));
        // in another rack, and in its own
        assertThat(racksOf(ring, coordinator, node(0, 1, 5), 20)).isEqualTo(Set.of(Set.of(0, 2)));
        assertThat(racksOf(ring, coordinator, node(0, 0, 4), 20)).isEqualTo(Set.of(Set.of(1, 2)));
        // not slow enough
        assertThat(racksOf(ring, coordinator, node(0, 0, 4), 2)).isEqualTo(Set.of(Set.of(0, 1), Set.of(0, 2)));
    }

    /**
     * @param times how much longer a node takes than the others
     * @return the racks of each page
     */
    private static Set<Set<Integer>> racksOf(Ring ring, InetAddressAndPort coordinator, InetAddressAndPort slow, int times)
    {
        DynamicEndpointSnitch snitch = new DynamicEndpointSnitch(SNITCH, "RackPlansTest" + System.nanoTime());
        try
        {
            Map<InetAddressAndPort, Double> distances = new HashMap<>();
            for (InetAddressAndPort node : ring.nodes)
            {
                int latency = node.equals(slow) ? 10 * times : 10;
                snitch.receiveTiming(node, latency, MILLISECONDS);
                distances.put(node, latency + node.addressBytes[3] / 100.0);
            }
            snitch.updateScores();
            DatabaseDescriptor.setEndpointSnitch(snitch);
            Set<Set<Integer>> racks = new HashSet<>();
            for (int page = 0; page < 10; page++)
                racks.add(racks(asked(RackPlans.of(ring.plans(ConsistencyLevel.LOCAL_QUORUM, distances), ConsistencyLevel.LOCAL_QUORUM, coordinator))));
            return racks;
        }
        finally
        {
            snitch.close();
        }
    }

    @Test
    public void testSeveralDatacenters()
    {
        Ring ring = new Ring(3).add(0, 3, 9, 16).add(1, 3, 9, 16);
        InetAddressAndPort coordinator = node(0, 0, 1);
        for (ConsistencyLevel consistency : List.of(ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_ONE, ConsistencyLevel.LOCAL_QUORUM))
        {
            Set<InetAddressAndPort> asked = asked(RackPlans.of(ring.plans(consistency), consistency, coordinator));
            assertThat(asked).as("%s", consistency).hasSize(consistency == ConsistencyLevel.LOCAL_QUORUM ? 6 : 3).allMatch(node -> node.addressBytes[1] == 0);
        }
        for (ConsistencyLevel consistency : List.of(ConsistencyLevel.QUORUM, ConsistencyLevel.EACH_QUORUM, ConsistencyLevel.TWO, ConsistencyLevel.ALL))
        {
            List<ReplicaPlan.ForRangeRead> nearest = ring.plans(consistency);
            assertThat(RackPlans.of(nearest, consistency, coordinator)).as("%s", consistency).isSameAs(nearest);
        }
    }

    /**
     * A search in one range stays with its nearest replicas, and one in two neighbours has a rack whose node has both.
     */
    @Test
    public void testFewRanges()
    {
        Ring ring = new Ring(4).add(0, 3, 9, 1);
        int whole = 0;
        // the pages begin with any of the other racks
        for (int page = 0; page < 36; page++)
        {
            int first = page % 9;
            List<ReplicaPlan.ForRangeRead> nearest = ring.plans(ConsistencyLevel.LOCAL_QUORUM);
            List<ReplicaPlan.ForRangeRead> one = nearest.subList(first, first + 1);
            assertThat(RackPlans.of(one, ConsistencyLevel.LOCAL_QUORUM, node(0, 0, 1))).isSameAs(one);
            if (first == 8)
                continue;
            List<ReplicaPlan.ForRangeRead> two = nearest.subList(first, first + 2);
            List<ReplicaPlan.ForRangeRead> plans = RackPlans.of(two, ConsistencyLevel.LOCAL_QUORUM, node(0, 0, 1));
            assertSameRanges(plans, two, 2);
            assertThat(asked(plans).size()).isLessThanOrEqualTo(asked(two).size());
            whole += plans == two ? 0 : 1;
        }
        assertThat(whole).isPositive();
    }
}
