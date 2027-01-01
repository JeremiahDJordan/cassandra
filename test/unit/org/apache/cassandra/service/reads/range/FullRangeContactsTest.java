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

package org.apache.cassandra.service.reads.range;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Predicate;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimap;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.gms.CustomFailureDetectorTest;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.locator.AbstractNetworkTopologySnitch;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.SimpleSnitch;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.sorted.SortedReadPlan;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_FAILURE_DETECTOR_PROPERTY;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The nodes that are chosen for the whole ring at once have to be those that are chosen range by range.
 */
public class FullRangeContactsTest
{
    private static final String TABLE = "tbl";
    private static final String[] INDEXES = { "idx1", "idx2" };
    private static final ConsistencyLevel[] LEVELS = { ConsistencyLevel.ONE, ConsistencyLevel.TWO, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL,
                                                       ConsistencyLevel.LOCAL_ONE, ConsistencyLevel.LOCAL_QUORUM };

    private static final Map<InetAddressAndPort, String[]> locations = new HashMap<>();
    private static final Set<InetAddressAndPort> deadNodes = new HashSet<>();
    private static final List<Keyspace> keyspaces = new ArrayList<>();
    private static IEndpointSnitch originalSnitch;
    private static WithProperties properties;

    public static class TestFailureDetector extends CustomFailureDetectorTest.TestFailureDetector
    {
        @Override
        public boolean isAlive(InetAddressAndPort endpoint)
        {
            return !deadNodes.contains(endpoint);
        }
    }

    private static class TestSnitch extends AbstractNetworkTopologySnitch
    {
        @Override
        public String getDatacenter(InetAddressAndPort endpoint)
        {
            return locations.getOrDefault(endpoint, new String[]{ "dc0", "rack0" })[0];
        }

        @Override
        public String getRack(InetAddressAndPort endpoint)
        {
            return locations.getOrDefault(endpoint, new String[]{ "dc0", "rack0" })[1];
        }
    }

    private static class TestQueryPlan implements Index.QueryPlan
    {
        private final Set<Index> indexes = Set.of(index(INDEXES[0]), index(INDEXES[1]));

        private static Index index(String name)
        {
            return new StubIndex(null, IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, Map.of("class_name", "StubIndex", "target", "val")))
            {
                @Override
                public boolean isQueryable(Status status)
                {
                    return status == Status.BUILD_SUCCEEDED || status == Status.UNKNOWN;
                }
            };
        }

        @Override
        public Set<Index> getIndexes()
        {
            return indexes;
        }

        @Override
        public boolean isTopK()
        {
            return true;
        }

        @Override
        public Index.Searcher searcherFor(ReadCommand command)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public RowFilter postIndexQueryFilter()
        {
            return RowFilter.none();
        }
    }

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        properties = new WithProperties().set(CUSTOM_FAILURE_DETECTOR_PROPERTY, TestFailureDetector.class.getName());
        SchemaLoader.prepareServer();
        // the dynamic snitch has no scores before
        StorageService.instance.unsafeInitialize();
        // the test updates them itself
        DatabaseDescriptor.setDynamicUpdateInterval(1000000);
        originalSnitch = DatabaseDescriptor.getEndpointSnitch();
        DatabaseDescriptor.setEndpointSnitch(new TestSnitch());
        DatabaseDescriptor.setLocalDataCenter("dc0");
        // a keyspace can only have datacenters with nodes
        InetAddressAndPort remoteNode = InetAddressAndPort.getByName("127.0.0.2");
        locations.put(remoteNode, new String[]{ "dc1", "rack0" });
        StorageService.instance.getTokenMetadata().updateHostId(UUID.randomUUID(), FBUtilities.getBroadcastAddressAndPort());
        StorageService.instance.getTokenMetadata().updateHostId(UUID.randomUUID(), remoteNode);
        KeyspaceParams[] params = { KeyspaceParams.simple(1), KeyspaceParams.simple(3), KeyspaceParams.nts("dc0", 1), KeyspaceParams.nts("dc0", 3),
                                    KeyspaceParams.nts("dc0", 2, "dc1", 3), KeyspaceParams.nts("dc1", 2) };
        for (int i = 0; i < params.length; i++)
        {
            String name = "full_range_contacts_" + i;
            SchemaLoader.createKeyspace(name, params[i], SchemaLoader.standardCFMD(name, TABLE));
            keyspaces.add(Keyspace.open(name));
        }
    }

    @AfterClass
    public static void tearDownClass()
    {
        DatabaseDescriptor.setEndpointSnitch(originalSnitch);
        properties.close();
    }

    @Test
    public void testRandomClusters() throws Throwable
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        int found = 0;
        int refused = 0;
        for (int i = 0; i < 300; i++)
        {
            List<InetAddressAndPort> nodes = createCluster(random);
            DynamicEndpointSnitch dynamicSnitch = createDynamicSnitch(random, nodes);
            try
            {
                for (IEndpointSnitch snitch : new IEndpointSnitch[]{ new TestSnitch(), dynamicSnitch })
                {
                    DatabaseDescriptor.setEndpointSnitch(snitch);
                    for (int change = 0; change < 3; change++)
                    {
                        changeStates(random, nodes);
                        for (Keyspace keyspace : keyspaces)
                        {
                            for (ConsistencyLevel level : LEVELS)
                            {
                                if (assertSameContacts("seed " + seed + ", cluster " + i, i % 2 == 0, keyspace, level))
                                    found++;
                                else
                                    refused++;
                            }
                        }
                    }
                }
            }
            finally
            {
                DatabaseDescriptor.setEndpointSnitch(new TestSnitch());
                dynamicSnitch.close();
            }
        }
        assertTrue(found > 1000);
        assertTrue(refused > 1000);
    }

    @Test
    public void testNotForWholeRing() throws Throwable
    {
        createCluster(new Random(1));
        deadNodes.clear();
        Keyspace keyspace = keyspaces.get(0);
        DataRange allData = DataRange.allData(Murmur3Partitioner.instance);
        assertNotNull(contacts(keyspace, ConsistencyLevel.ONE, allData));

        assertNull(contacts(keyspace, ConsistencyLevel.EACH_QUORUM, allData));
        Range<Token> part = new Range<>(new Murmur3Partitioner.LongToken(1), Murmur3Partitioner.instance.getMinimumToken());
        assertNull(contacts(keyspace, ConsistencyLevel.ONE, DataRange.forTokenRange(part)));

        IEndpointSnitch filteringSnitch = new TestSnitch()
        {
            @Override
            public Predicate<Replica> filterByAffinityForReads(String keyspace)
            {
                return replica -> true;
            }
        };
        DatabaseDescriptor.setEndpointSnitch(filteringSnitch);
        try
        {
            assertNull(contacts(keyspace, ConsistencyLevel.ONE, allData));
        }
        finally
        {
            DatabaseDescriptor.setEndpointSnitch(new TestSnitch());
        }
    }

    /**
     * The plan of a sorted read has the replicas that the plans for each range have, in another order.
     */
    @Test
    public void testSortedReadsOfRandomClusters() throws Throwable
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        int found = 0;
        for (int i = 0; i < 100; i++)
        {
            List<InetAddressAndPort> nodes = createCluster(random);
            DynamicEndpointSnitch snitch = createDynamicSnitch(random, nodes);
            DatabaseDescriptor.setEndpointSnitch(snitch);
            try
            {
                changeStates(random, nodes);
                for (Keyspace keyspace : keyspaces)
                {
                    for (ConsistencyLevel level : LEVELS)
                        found += assertSameReplicas("seed " + seed + ", cluster " + i + ", keyspace " + keyspace.getName() + ", " + level, keyspace, level) ? 1 : 0;
                }
            }
            finally
            {
                DatabaseDescriptor.setEndpointSnitch(new TestSnitch());
                snitch.close();
            }
        }
        assertTrue(found > 100);
    }

    private static boolean assertSameReplicas(String message, Keyspace keyspace, ConsistencyLevel level)
    {
        SortedReadPlan plan = sortedReadPlan(keyspace, level);
        if (contactsByRange(keyspace, level) == null)
        {
            assertNull(message, plan);
            return false;
        }
        assertNotNull(message, plan);
        PartitionRangeReadCommand command = command(keyspace, DataRange.allData(Murmur3Partitioner.instance));
        Iterator<SortedReadPlan.Range> ranges = plan.ranges.iterator();
        SortedReadPlan.Range range = ranges.next();
        assertTrue(message, range.bounds.left.isMinimum());
        ReplicaPlanIterator expected = new ReplicaPlanIterator(command.dataRange().keyRange(), command.indexQueryPlan(), keyspace, level);
        while (expected.hasNext())
        {
            ReplicaPlan.ForRangeRead ofRange = expected.next();
            if (!range.bounds.right.isMinimum() && range.bounds.right.compareTo(ofRange.range().left) <= 0)
            {
                SortedReadPlan.Range next = ranges.next();
                assertEquals(message, range.bounds.right, next.bounds.left);
                range = next;
            }
            assertEquals(message, ofRange.readCandidates().endpoints(), endpoints(range.replicas.candidates));
            assertEquals(message, ofRange.contacts().size(), range.replicas.contacts);
            // those with a complete index come first
            assertEquals(message, countComplete(keyspace, ofRange.contacts().endpoints()), countComplete(keyspace, endpoints(range.replicas.candidates.subList(0, range.replicas.contacts))));
        }
        assertTrue(message, range.bounds.right.isMinimum());
        assertFalse(message, ranges.hasNext());
        return true;
    }

    private static int countComplete(Keyspace keyspace, Set<InetAddressAndPort> nodes)
    {
        int complete = 0;
        for (InetAddressAndPort node : nodes)
        {
            boolean isComplete = true;
            for (String index : INDEXES)
                isComplete &= IndexStatusManager.instance.getIndexStatus(node, keyspace.getName(), index) == Index.Status.BUILD_SUCCEEDED;
            complete += isComplete ? 1 : 0;
        }
        return complete;
    }

    @Test
    public void testSortedReadsOfWholeRacks() throws Throwable
    {
        List<InetAddressAndPort> nodes = createRacks(99, 3);
        Keyspace keyspace = keyspaces.get(3);
        int[] reads = new int[3];
        for (int i = 0; i < 100; i++)
        {
            assertEquals(Set.copyOf(nodesOfRack(nodes, 0)), contactsOf(keyspace, ConsistencyLevel.ONE));
            Set<InetAddressAndPort> contacts = contactsOf(keyspace, ConsistencyLevel.QUORUM);
            assertEquals(66, contacts.size());
            for (int rack = 0; rack < 3; rack++)
                reads[rack] += contacts.containsAll(nodesOfRack(nodes, rack)) ? 1 : 0;
        }
        // the other racks are chosen at random
        assertEquals(100, reads[0]);
        assertEquals(100, reads[1] + reads[2]);
        assertTrue(reads[1] + " and " + reads[2], reads[1] >= 20 && reads[2] >= 20);
    }

    /**
     * The other nodes of its rack are still asked, as their load would go to the other racks.
     */
    @Test
    public void testSortedReadsWithADownNode() throws Throwable
    {
        List<InetAddressAndPort> nodes = createRacks(99, 3);
        List<InetAddressAndPort> others = new ArrayList<>(nodesOfRack(nodes, 0));
        InetAddressAndPort down = others.remove(1);
        deadNodes.add(down);
        try
        {
            for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
            {
                Set<InetAddressAndPort> contacts = contactsOf(keyspaces.get(3), level);
                assertTrue(contacts.containsAll(others));
                assertFalse(contacts.contains(down));
            }
        }
        finally
        {
            deadNodes.remove(down);
        }
    }

    @Test
    public void testSortedReadsAvoidSlowNodes() throws Throwable
    {
        List<InetAddressAndPort> nodes = createRacks(12, 3);
        Keyspace keyspace = keyspaces.get(3);
        DatabaseDescriptor.setDynamicBadnessThreshold(1);
        // one slow node takes its rack out
        assertContactsWithSlowNodes(keyspace, nodes, Set.of(nodes.get(4)), contacts -> assertTrue(Collections.disjoint(contacts, nodesOfRack(nodes, 1))));
        // with one in each rack, only ranges that have two of them need one
        Set<InetAddressAndPort> slow = Set.of(nodes.get(3), nodes.get(4), nodes.get(5));
        assertContactsWithSlowNodes(keyspace, nodes, slow, contacts -> {
            for (SortedReadPlan.Range range : sortedReadPlan(keyspace, ConsistencyLevel.QUORUM).ranges)
            {
                Set<InetAddressAndPort> candidates = new HashSet<>(endpoints(range.replicas.candidates));
                candidates.retainAll(slow);
                Set<InetAddressAndPort> asked = new HashSet<>(endpoints(range.replicas.candidates.subList(0, range.replicas.contacts)));
                asked.retainAll(slow);
                assertEquals(Math.max(0, candidates.size() - 1), asked.size());
            }
        });
    }

    private static void assertContactsWithSlowNodes(Keyspace keyspace, List<InetAddressAndPort> nodes, Set<InetAddressAndPort> slow, Consumer<Set<InetAddressAndPort>> check)
    {
        DynamicEndpointSnitch snitch = new DynamicEndpointSnitch(new TestSnitch(), "FullRangeContactsTest" + slow.size());
        try
        {
            for (InetAddressAndPort node : nodes)
                snitch.receiveTiming(node, slow.contains(node) ? 1000 : 10, MILLISECONDS);
            snitch.updateScores();
            DatabaseDescriptor.setEndpointSnitch(snitch);
            for (int i = 0; i < 4; i++)
                check.accept(contactsOf(keyspace, ConsistencyLevel.QUORUM));
        }
        finally
        {
            DatabaseDescriptor.setEndpointSnitch(new TestSnitch());
            snitch.close();
        }
    }

    private static SortedReadPlan sortedReadPlan(Keyspace keyspace, ConsistencyLevel level)
    {
        return SortedReadPlanner.planWholeRing(command(keyspace, DataRange.allData(Murmur3Partitioner.instance)), keyspace, level, 0);
    }

    private static Set<InetAddressAndPort> contactsOf(Keyspace keyspace, ConsistencyLevel level)
    {
        Set<InetAddressAndPort> contacts = new HashSet<>();
        for (SortedReadPlan.Range range : sortedReadPlan(keyspace, level).ranges)
            contacts.addAll(endpoints(range.replicas.candidates.subList(0, range.replicas.contacts)));
        return contacts;
    }

    private static Set<InetAddressAndPort> endpoints(List<Replica> replicas)
    {
        Set<InetAddressAndPort> endpoints = new HashSet<>();
        for (Replica replica : replicas)
            endpoints.add(replica.endpoint());
        return endpoints;
    }

    /**
     * @return the nodes, each in the next rack, and the first of them this one
     */
    private static List<InetAddressAndPort> createRacks(int count, int racks) throws UnknownHostException
    {
        Random random = new Random(1);
        List<InetAddressAndPort> nodes = new ArrayList<>();
        Multimap<InetAddressAndPort, Token> tokens = HashMultimap.create();
        locations.clear();
        deadNodes.clear();
        IndexStatusManager.instance.peerIndexStatus.clear();
        for (int i = 0; i < count; i++)
        {
            InetAddressAndPort node = i == 0 ? FBUtilities.getBroadcastAddressAndPort() : InetAddressAndPort.getByName("127.0.0." + (i + 1));
            nodes.add(node);
            locations.put(node, new String[]{ "dc0", "rack" + i % racks });
            for (int j = 0; j < 16; j++)
                tokens.put(node, Murmur3Partitioner.instance.getRandomToken(random));
        }
        TokenMetadata tokenMetadata = StorageService.instance.getTokenMetadata();
        tokenMetadata.clearUnsafe();
        tokenMetadata.updateNormalTokens(tokens);
        return nodes;
    }

    private static List<InetAddressAndPort> nodesOfRack(List<InetAddressAndPort> nodes, int rack)
    {
        List<InetAddressAndPort> ofRack = new ArrayList<>();
        for (InetAddressAndPort node : nodes)
        {
            if (locations.get(node)[1].equals("rack" + rack))
                ofRack.add(node);
        }
        return ofRack;
    }

    private static List<InetAddressAndPort> createCluster(Random random) throws UnknownHostException
    {
        List<InetAddressAndPort> nodes = new ArrayList<>();
        Multimap<InetAddressAndPort, Token> tokens = HashMultimap.create();
        int count = 1 + random.nextInt(9);
        int tokensOfNode = 1 + random.nextInt(8);
        locations.clear();
        IndexStatusManager.instance.peerIndexStatus.clear();
        for (int i = 0; i < count; i++)
        {
            InetAddressAndPort node = i == 0 ? FBUtilities.getBroadcastAddressAndPort() : InetAddressAndPort.getByName("127.0.0." + (i + 1));
            nodes.add(node);
            locations.put(node, new String[]{ i == 0 ? "dc0" : "dc" + random.nextInt(2), "rack" + random.nextInt(3) });
            for (int j = 0; j < tokensOfNode; j++)
                tokens.put(node, Murmur3Partitioner.instance.getRandomToken(random));
        }
        if (random.nextInt(3) == 0)
        {
            InetAddressAndPort node = nodes.get(random.nextInt(count));
            if (random.nextBoolean())
                tokens.removeAll(node);
            tokens.put(node, Murmur3Partitioner.instance.getMinimumToken());
        }
        TokenMetadata tokenMetadata = StorageService.instance.getTokenMetadata();
        tokenMetadata.clearUnsafe();
        tokenMetadata.updateNormalTokens(tokens);
        return nodes;
    }

    private static DynamicEndpointSnitch createDynamicSnitch(Random random, List<InetAddressAndPort> nodes)
    {
        DatabaseDescriptor.setDynamicBadnessThreshold(new double[]{ 0, 0.1, 1 }[random.nextInt(3)]);
        DynamicEndpointSnitch snitch = new DynamicEndpointSnitch(random.nextInt(4) == 0 ? new SimpleSnitch() : new TestSnitch(), "FullRangeContactsTest" + random.nextInt());
        int scores = 0;
        for (InetAddressAndPort node : nodes)
        {
            // some have no score, and some have the same
            if (random.nextInt(4) == 0)
                continue;
            snitch.receiveTiming(node, 100 + 20 * random.nextInt(10), MILLISECONDS);
            scores++;
        }
        snitch.updateScores();
        assertEquals(scores, snitch.getScores().size());
        return snitch;
    }

    private static void changeStates(Random random, List<InetAddressAndPort> nodes)
    {
        deadNodes.clear();
        int healthy = random.nextInt(8);
        Index.Status[] statuses = Index.Status.values();
        for (InetAddressAndPort node : nodes)
        {
            if (random.nextInt(8) > healthy)
                deadNodes.add(node);
            Map<String, Index.Status> statusOfIndexes = new HashMap<>();
            for (Keyspace keyspace : keyspaces)
                for (String index : INDEXES)
                    statusOfIndexes.put(keyspace.getName() + '.' + index, random.nextInt(8) > healthy ? statuses[random.nextInt(statuses.length)] : Index.Status.BUILD_SUCCEEDED);
            IndexStatusManager.instance.peerIndexStatus.put(node, statusOfIndexes);
        }
    }

    private static FullRangeContacts contacts(Keyspace keyspace, ConsistencyLevel level, DataRange range)
    {
        return FullRangeContacts.createForWholeRing(command(keyspace, range), keyspace, level);
    }

    /**
     * @return false if some range hasn't enough replicas
     */
    private static boolean assertSameContacts(String cluster, boolean isExpectedFirst, Keyspace keyspace, ConsistencyLevel level)
    {
        // the first one fills the cache of natural replicas
        FullRangeContacts expected = isExpectedFirst ? contactsByRange(keyspace, level) : null;
        FullRangeContacts contacts = contacts(keyspace, level, DataRange.allData(Murmur3Partitioner.instance));
        if (!isExpectedFirst)
            expected = contactsByRange(keyspace, level);

        String message = cluster + ", keyspace " + keyspace.getName() + ", " + level;
        if (expected == null)
        {
            assertNull(message, contacts);
            return false;
        }
        assertNotNull(message, contacts);
        assertEquals(message, expected.endpoints, contacts.endpoints);
        assertEquals(message, expected.replicatedRanges, contacts.replicatedRanges);
        assertEquals(message, expected.rangeCount, contacts.rangeCount);
        return true;
    }

    private static FullRangeContacts contactsByRange(Keyspace keyspace, ConsistencyLevel level)
    {
        PartitionRangeReadCommand command = command(keyspace, DataRange.allData(Murmur3Partitioner.instance));
        ReplicaPlanIterator plans = new ReplicaPlanIterator(command.dataRange().keyRange(), command.indexQueryPlan(), keyspace, level);
        try
        {
            return FullRangeContacts.create(plans, command, plans.size());
        }
        catch (UnavailableException | ReadFailureException e)
        {
            return null;
        }
    }

    private static PartitionRangeReadCommand command(Keyspace keyspace, DataRange range)
    {
        TableMetadata table = keyspace.getColumnFamilyStore(TABLE).metadata();
        return PartitionRangeReadCommand.create(table, FBUtilities.nowInSeconds(), ColumnFilter.all(table), RowFilter.none(), DataLimits.cqlLimits(10), range, new TestQueryPlan(), false);
    }
}
