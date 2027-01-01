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
package org.apache.cassandra.distributed.test.sai;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.google.common.collect.Collections2;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.RandomTextTable;
import org.apache.cassandra.index.json.RandomTextTable.Query;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.index.json.TextModel;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.sorted.SearchScoresTest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Three racks of two nodes with sixteen tokens, each rack with one replica of each row.
 * Covers missed writes on ranked, sorted, plain and vector queries, and rack-local routing.
 */
public class JsonMissedWritesDistributedTest extends SortedJsonQueryTester
{
    private static final int NODES = 6;
    private static final int RACKS = 3;
    private static final List<Set<Integer>> RACK_NODES = List.of(Set.of(1, 2), Set.of(3, 4), Set.of(5, 6));
    private static final ConsistencyLevel[] LEVELS = { ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL, ConsistencyLevel.EACH_QUORUM };
    private static final ConsistencyLevel[] VECTOR_LEVELS = { ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL };
    private static final String VECTOR_COLUMNS = "tenant, bucket, doc, chunk, body, embedding";
    // With 16 tokens per node the four buckets of t6 have four different sets of replicas.
    private static final String TENANT = "t6";
    private static final String GRANTED = "{\"acl\":\"a\"}";

    private static Cluster cluster;
    private static WithProperties properties;

    private final Map<String, Chunk> vectorModel = new HashMap<>();
    private final List<String> manyQueries = new ArrayList<>();
    private Random vectorRandom;
    private long vectorTimestamp;
    private int vectorMissing;

    @Override
    protected String indexClass()
    {
        return JsonIndex.class.getName();
    }

    @BeforeClass
    public static void startCluster() throws Exception
    {
        properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0);
        cluster = Cluster.build()
                         .withTokenCount(16)
                         .withRacks(1, RACKS, NODES / RACKS)
                         .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                     .set("hinted_handoff_enabled", false)
                                                     .set("dynamic_snitch", false))
                         .start();
        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3}");
    }

    @AfterClass
    public static void stopCluster()
    {
        try (WithProperties restore = properties)
        {
            if (cluster != null)
                cluster.close();
        }
    }

    @Before
    public void resetScores()
    {
        cluster.forEach(node -> node.runOnInstance(SearchScoresTest::reset));
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    @Test
    public void testRandomQueries()
    {
        double threshold = cluster.get(1).callOnInstance(DatabaseDescriptor::getDynamicBadnessThreshold);
        // Equal searches have to count on the same replicas.
        cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setDynamicBadnessThreshold(Double.MAX_VALUE)));
        try
        {
            for (int seed = 0; seed < 2; seed++)
            {
                String readRepair = seed == 0 ? "NONE" : "BLOCKING";
                createTable(cluster, readRepair, RandomTextTable.INDEX_OPTIONS);
                // it would change the counts of the whole table between two queries
                cluster.schemaChange("ALTER TABLE " + table + " WITH compaction = {'class': 'UnifiedCompactionStrategy', 'enabled': false}");
                Random random = new Random(seed);
                int keys = 10 + random.nextInt(50);
                RandomTextTable writes = new RandomTextTable(random, keys);
                JsonTableModel model = new JsonTableModel();
                for (int round = 0; round < 8; round++)
                {
                    int missing = 1 + random.nextInt(NODES);
                    IMessageFilters.Filter filter = cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).to(missing).drop();
                    try
                    {
                        for (int i = random.nextInt(80); i > 0; i--)
                        {
                            Write write = writes.write();
                            cluster.get(1 + (missing + random.nextInt(NODES - 1)) % NODES).coordinator().execute(write.withLiterals(table), ConsistencyLevel.QUORUM);
                            model.apply(write);
                        }
                    }
                    finally
                    {
                        filter.off();
                    }
                    cluster.get(1 + random.nextInt(NODES)).flush(KEYSPACE);
                    for (int i = 0; i < 30; i++)
                        compareOne(writes.query(), model.rows(), random.nextInt(3) == 0 ? null : someIds(random, keys), readRepair.equals("NONE"), false, random, "seed " + seed + ", round " + round);
                }
                String tableName = table.substring(KEYSPACE.length() + 1);
                cluster.forEach(node -> {
                    node.flush(KEYSPACE);
                    node.forceCompact(KEYSPACE, tableName);
                });
                for (int i = 0; i < 20; i++)
                    compareOne(writes.query(), model.rows(), someIds(random, keys), readRepair.equals("NONE"), true, random, "seed " + seed + ", compacted");
            }
        }
        finally
        {
            cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setDynamicBadnessThreshold(threshold)));
        }
    }

    private static Set<String> someIds(Random random, int keys)
    {
        Set<String> ids = new TreeSet<>();
        for (int i = 1 + random.nextInt(12); i > 0; i--)
            ids.add("k" + random.nextInt(keys));
        return ids;
    }

    /**
     * @param ids of the partitions that the query names, {@code null} for the whole table
     * @param isRepeatable whether the query leaves the replicas as they are
     * @param isCompacted whether all nodes have compacted away replaced rows
     */
    private void compareOne(Query query, Collection<Row> all, Set<String> ids, boolean isRepeatable, boolean isCompacted, Random random, String message)
    {
        String cql = String.format(query.cql(table.substring(KEYSPACE.length() + 1) + "_idx"), table);
        if (ids != null)
            cql = cql.replaceFirst(" WHERE ", ids.stream().map(id -> '\'' + id + '\'').collect(Collectors.joining(", ", " WHERE id IN (", ") AND ")));
        int coordinator = 1 + random.nextInt(NODES);
        ConsistencyLevel consistency = LEVELS[random.nextInt(LEVELS.length)];
        int pageSize = PAGE_SIZES[random.nextInt(PAGE_SIZES.length)];
        message += ", " + consistency + " at node " + coordinator + ", pages of " + pageSize + ", " + cql;
        boolean needsNodeRows = consistency == ConsistencyLevel.ONE || (query.search != null && ids != null && isCompacted);
        // before the query, which can repair them
        List<List<Row>> ofNodes = new ArrayList<>();
        if (needsNodeRows)
        {
            for (int node = 1; node <= NODES; node++)
                ofNodes.add(named(asRows(cluster.get(node).executeInternal("SELECT id, doc, note FROM " + table)), ids));
        }

        List<Row> found = select(coordinator, cql, consistency, pageSize);
        if (isRepeatable)
        {
            int otherSize = PAGE_SIZES[random.nextInt(PAGE_SIZES.length)];
            // at ONE a page of the whole table that begins elsewhere can be of another replica, as the ranges after it are merged in other groups
            if (consistency == ConsistencyLevel.ONE && ids == null)
                otherSize = pageSize;
            assertThat(select(coordinator, cql, consistency, otherSize)).as(message).isEqualTo(found);
        }
        if (consistency == ConsistencyLevel.ONE)
        {
            assertOfReplicas(message, query, ofNodes, found);
            return;
        }

        List<Row> rows = named(all, ids);
        if (query.search != null)
        {
            assertRanked(message, query, rows, found);
            if (ids != null && isCompacted)
                assertOrder(message, query, rows, possibleCounts(query.search, ofNodes, consistency == ConsistencyLevel.ALL ? RACKS : 2), found);
            return;
        }
        List<Row> expected = new ArrayList<>(query.select(rows));
        // these come in the order of the list
        if (ids != null && query.sort == null)
            expected.sort(Comparator.comparing(row -> row.id));
        JsonTableModel.assertSameRows(message, expected, found);
        Object[][] count = SortedJsonQueryTester.searchRows(cluster.get(coordinator), cql.replace("id, doc, note", "COUNT(*)"), consistency);
        assertThat(count[0][0]).as(message).isEqualTo((long) expected.size());
    }

    private static List<Row> select(int coordinator, String cql, ConsistencyLevel consistency, int pageSize)
    {
        List<Row> rows = new ArrayList<>();
        SortedJsonQueryTester.searchRows(cluster.get(coordinator), cql, consistency, pageSize).forEachRemaining(row -> rows.add(new Row((String) row[0], (String) row[1], (String) row[2])));
        return rows;
    }

    private static List<Row> asRows(Object[][] rows)
    {
        return Arrays.stream(rows).map(row -> new Row((String) row[0], (String) row[1], (String) row[2])).collect(Collectors.toList());
    }

    private static List<Row> named(Collection<Row> rows, Set<String> ids)
    {
        return rows.stream().filter(row -> ids == null || ids.contains(row.id)).collect(Collectors.toList());
    }

    private static List<Row> matching(Query query, Collection<Row> rows)
    {
        return query.filter(rows).stream().filter(row -> query.search == null || TextModel.matches(query.search, row)).collect(Collectors.toList());
    }

    /**
     * Each row comes once, in a version of one of its replicas, and none is missing that is the same on all of them.
     */
    private static void assertOfReplicas(String message, Query query, List<List<Row>> ofNodes, List<Row> found)
    {
        List<Row> versions = matching(query, ofNodes.stream().flatMap(List::stream).collect(Collectors.toList()));
        assertThat(found).as(message).isSubsetOf(versions);
        assertThat(found.stream().map(row -> row.id)).as(message).doesNotHaveDuplicates();
        if (query.limit > 0 && versions.stream().map(row -> row.id).distinct().count() > query.limit)
            return;
        List<Row> ofAll = versions.stream().filter(row -> versions.stream().filter(row::equals).count() == RACKS).collect(Collectors.toList());
        assertThat(found).as(message).containsAll(ofAll);
    }

    private static void assertRanked(String message, Query query, List<Row> rows, List<Row> found)
    {
        List<Row> expected = matching(query, rows);
        assertThat(found).as(message).doesNotHaveDuplicates().hasSize(Math.min(query.limit, expected.size())).isSubsetOf(expected);
    }

    /**
     * The rows of one rack count, and a pattern gets the words that only the others have which are read beside it.
     */
    private static Set<TextModel.Counts> possibleCounts(TextModel.Search search, List<List<Row>> ofNodes, int racks)
    {
        int nodes = NODES / RACKS;
        Set<TextModel.Counts> possible = new LinkedHashSet<>();
        for (int rack = 0; rack < RACKS; rack++)
        {
            TextModel.Counts counts = TextModel.Counts.of(search, ofNodes.subList(rack * nodes, (rack + 1) * nodes).stream().flatMap(List::stream).collect(Collectors.toList()));
            possible.add(counts);
            List<TextModel.Counts> others = new ArrayList<>();
            for (int node = (rack + 1) * nodes; node < (rack + racks) * nodes; node++)
                others.add(TextModel.Counts.of(search, ofNodes.get(node % NODES)));
            for (List<TextModel.Counts> inOrder : Collections2.permutations(others))
                possible.add(counts.withUnknownWords(inOrder));
        }
        return possible;
    }

    private static void assertOrder(String message, Query query, List<Row> rows, Set<TextModel.Counts> possible, List<Row> found)
    {
        List<String> errors = new ArrayList<>();
        for (TextModel.Counts counts : possible)
        {
            try
            {
                new TextModel(query.search, counts).assertPage(message, query.filter(rows), null, query.limit, found);
                return;
            }
            catch (AssertionError e)
            {
                errors.add(counts + ": " + e.getMessage());
            }
        }
        throw new AssertionError(String.join("\n", errors));
    }

    private static Set<Integer> rackOf(int node)
    {
        return RACK_NODES.get((node - 1) / 2);
    }

    /**
     * @return the nodes that search for the first page
     */
    private Set<Integer> asked(int coordinator, ConsistencyLevel consistency)
    {
        for (int node = 1; node <= NODES; node++)
        {
            if (!cluster.get(node).isShutdown())
                cluster.get(node).runOnInstance(() -> ScanningJsonIndex.searches.set(0));
        }
        Object[][] rows = cluster.get(coordinator).coordinator().execute(query(BY_PRICE) + " LIMIT 10", consistency);
        assertThat(rows.length).isEqualTo(10);
        for (int i = 0; i < 10; i++)
            assertThat(rows[i][0]).isEqualTo("k" + i);
        Set<Integer> asked = new TreeSet<>();
        for (int node = 1; node <= NODES; node++)
        {
            if (!cluster.get(node).isShutdown() && cluster.get(node).callOnInstance(() -> ScanningJsonIndex.searches.get()) > 0)
                asked.add(node);
        }
        return asked;
    }

    private static Set<Integer> together(Set<Integer> rack, Set<Integer> other)
    {
        Set<Integer> nodes = new TreeSet<>(rack);
        nodes.addAll(other);
        return nodes;
    }

    private Set<Set<Integer>> askedForPages(int coordinator)
    {
        Set<Set<Integer>> all = new HashSet<>();
        // so many that each of two equally near racks has its turn
        for (int page = 0; page < 24; page++)
            all.add(asked(coordinator, ConsistencyLevel.LOCAL_QUORUM));
        return all;
    }

    @Test
    public void testSlowNode()
    {
        createTable(cluster, "NONE", "{}", ScanningJsonIndex.class.getName());
        for (int i = 0; i < 50; i++)
            cluster.get(1).coordinator().execute("INSERT INTO " + table + " (id, doc) VALUES ('k" + i + "', '{\"price\": " + i + "}')", ConsistencyLevel.ALL);

        Set<Integer> others = together(rackOf(3), rackOf(5));
        try
        {
            for (int coordinator : new int[]{ 1, 3, 5 })
            {
                cluster.get(2).runOnInstance(() -> ScanningJsonIndex.delayMillis = 200);
                cluster.get(coordinator).runOnInstance(() -> SearchScoresTest.setSlowNode(2));
                for (int i = 0; i < 6; i++)
                    asked(coordinator, ConsistencyLevel.ALL);
                assertThat(askedForPages(coordinator)).isEqualTo(Set.of(others));
                assertThat(asked(coordinator, ConsistencyLevel.ONE)).doesNotContain(1, 2);

                cluster.get(2).runOnInstance(() -> ScanningJsonIndex.delayMillis = 0);
                cluster.get(coordinator).runOnInstance(() -> {
                    SearchScoresTest.setSlowNode(0);
                    SearchScoresTest.advance(60);
                });
                assertThat(askedForPages(coordinator)).contains(together(rackOf(1), rackOf(coordinator == 1 ? 3 : coordinator)));
            }
        }
        finally
        {
            cluster.get(2).runOnInstance(() -> ScanningJsonIndex.delayMillis = 0);
        }
    }

    @Test
    public void testNodesThatAreAsked() throws Exception
    {
        createTable(cluster, "NONE", "{}", ScanningJsonIndex.class.getName());
        for (int i = 0; i < 200; i++)
            cluster.get(1).coordinator().execute("INSERT INTO " + table + " (id, doc) VALUES ('k" + i + "', '{\"price\": " + i + "}')", ConsistencyLevel.ALL);

        for (int coordinator = 1; coordinator <= NODES; coordinator++)
        {
            Set<Integer> own = rackOf(coordinator);
            assertThat(asked(coordinator, ConsistencyLevel.ONE)).isEqualTo(own);
            assertThat(asked(coordinator, ConsistencyLevel.LOCAL_ONE)).isEqualTo(own);
            assertThat(asked(coordinator, ConsistencyLevel.ALL)).hasSize(NODES);
            Set<Set<Integer>> expected = new HashSet<>();
            for (Set<Integer> other : RACK_NODES)
            {
                if (!other.equals(own))
                    expected.add(together(own, other));
            }
            assertThat(askedForPages(coordinator)).isEqualTo(expected);
            assertThat(expected).contains(asked(coordinator, ConsistencyLevel.QUORUM));
        }

        // without the index in another rack, and then in its own
        String keyspace = KEYSPACE;
        String name = table.substring(KEYSPACE.length() + 1);
        for (int node : new int[]{ 3, 2 })
        {
            setIndexStatus(node, keyspace, name, Index.Status.BUILD_FAILED);
            assertThat(askedForPages(1)).allSatisfy(asked -> assertThat(asked).contains(1).doesNotContain(node));
            setIndexStatus(node, keyspace, name, Index.Status.BUILD_SUCCEEDED);
        }

        // down in its own rack
        cluster.get(2).shutdown().get();
        try
        {
            ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(2), "Down");
            assertThat(askedForPages(1)).allSatisfy(asked -> assertThat(asked).contains(1).doesNotContain(2));
            assertThat(asked(1, ConsistencyLevel.ONE)).contains(1).doesNotContain(2);
        }
        finally
        {
            cluster.get(2).startup();
            ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(2), "Up");
        }
    }

    /**
     * The nodes of the other rack send only the places and the digests of their hits.
     */
    @Test
    public void testRowsThatComeFromTheOwnRack()
    {
        createTable(cluster, "NONE", "{}", ScanningJsonIndex.class.getName());
        int size = 5_000;
        for (int i = 0; i < 60; i++)
            cluster.get(1).coordinator().execute("INSERT INTO " + table + " (id, doc) VALUES ('k" + i + "', '{\"price\": " + i + ", \"text\": \"" + "x".repeat(size) + "\"}')", ConsistencyLevel.ALL);

        Map<Integer, Long> bytes = new ConcurrentHashMap<>();
        IMessageFilters.Filter filter = cluster.filters().outbound().verbs(Verb.SORTED_READ_RSP.id).messagesMatching((from, to, message) -> {
            bytes.merge(from, (long) message.bytes().length, Long::sum);
            return false;
        }).drop();
        try
        {
            for (int coordinator = 1; coordinator <= NODES; coordinator++)
            {
                bytes.clear();
                assertThat(cluster.get(coordinator).coordinator().execute(query(BY_PRICE) + " LIMIT 10", ConsistencyLevel.LOCAL_QUORUM).length).isEqualTo(10);
                Set<Integer> own = rackOf(coordinator);
                assertThat(bytes).hasSize(3);
                bytes.forEach((node, sent) -> {
                    if (own.contains(node))
                        assertThat(sent).isGreaterThan(size);
                    else
                        assertThat(sent).isLessThan(size);
                });
            }
        }
        finally
        {
            filter.off();
        }
    }

    private static void setIndexStatus(int node, String keyspace, String table, Index.Status status)
    {
        cluster.get(node).runOnInstance(() -> {
            SecondaryIndexManager indexes = Keyspace.open(keyspace).getColumnFamilyStore(table).indexManager;
            Index index = indexes.getIndexByName(table + "_idx");
            if (status == Index.Status.BUILD_SUCCEEDED)
                indexes.makeIndexQueryable(index, status);
            else
                indexes.makeIndexNonQueryable(index, status);
        });
        await().atMost(30, TimeUnit.SECONDS).until(() -> cluster.get(1).callOnInstance(() -> {
            List<InetAddressAndPort> nodes = new ArrayList<>();
            for (InetAddressAndPort other : StorageService.instance.getTokenMetadata().getAllEndpoints())
            {
                if (other.addressBytes[3] == node)
                    nodes.add(other);
            }
            return IndexStatusManager.instance.getIndexStatus(nodes.get(0), keyspace, table + "_idx") == status;
        }));
    }

    private static class Chunk
    {
        final Row row;
        final List<Float> vector;

        Chunk(String id, String body, List<Float> vector)
        {
            this.row = new Row(id, body, vector.toString());
            this.vector = vector;
        }

        // Integer coordinates keep the squared distances below 2^23.
        int distance(List<Float> query)
        {
            int squares = 0;
            for (int i = 0; i < query.size(); i++)
            {
                int difference = vector.get(i).intValue() - query.get(i).intValue();
                squares += difference * difference;
            }
            return squares;
        }
    }

    @Test
    public void testVectorWithoutReadRepair()
    {
        testVectorSearch(0, "NONE");
    }

    @Test
    public void testVectorWithReadRepair()
    {
        testVectorSearch(1, "BLOCKING");
    }

    private void testVectorSearch(int seed, String repair)
    {
        vectorModel.clear();
        manyQueries.clear();
        vectorRandom = new Random(seed);
        vectorTimestamp = 0;
        vectorMissing = 0;
        String name = "chunks" + seed;
        table = KEYSPACE + '.' + name;
        cluster.schemaChange("CREATE TABLE " + table + " (tenant text, bucket int, doc text, chunk int, body text, embedding vector<float, 8>," +
                             " PRIMARY KEY ((tenant, bucket), doc, chunk)) WITH read_repair = '" + repair + "' AND compaction = {'class': 'UnifiedCompactionStrategy', 'enabled': false}");
        cluster.schemaChange("CREATE CUSTOM INDEX " + name + "_idx ON " + table + " (body) USING '" + JsonIndex.class.getName() + '\'');
        cluster.schemaChange("CREATE CUSTOM INDEX " + name + "_vectors ON " + table + " (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, name + "_idx");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, name + "_vectors");

        int wideLimit = 424;
        int missedWideWrites = 0;
        for (int round = 0; round < 6; round++)
        {
            vectorMissing = round % 2 == 0 ? 1 + vectorRandom.nextInt(NODES) : 0;
            IMessageFilters.Filter filter = vectorMissing == 0 ? null : cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).to(vectorMissing).drop();
            try
            {
                if (round == 4)
                {
                    missedWideWrites = vectorMissing;
                    for (int bucket = 0; bucket < 4; bucket++)
                        for (int i = 64; i < wideLimit; i++)
                            writeVector(TENANT, bucket, i, 0);
                }
                if (round == 2)
                    writeVector(TENANT, vectorRandom.nextInt(4), 0, 9);
                for (int i = 0; i < 120; i++)
                    writeVector(vectorRandom.nextInt(8) == 0 ? "t7" : TENANT, vectorRandom.nextInt(4), vectorRandom.nextInt(round < 4 ? 64 : wideLimit), vectorRandom.nextInt(9));
            }
            finally
            {
                if (filter != null)
                    filter.off();
            }
            cluster.get(1 + vectorRandom.nextInt(NODES)).flush(KEYSPACE);
            String message = "seed " + seed + ", round " + round + (vectorMissing == 0 ? "" : ", node " + vectorMissing + " missed writes");
            if (round < 4)
            {
                for (int buckets : new int[]{ 1, 2, 4 })
                {
                    for (boolean filtered : BOOLEANS)
                    {
                        searchVector(message, buckets, filtered, ConsistencyLevel.ONE, 0);
                        for (ConsistencyLevel level : VECTOR_LEVELS)
                            searchVector(message, buckets, filtered, level, 0);
                    }
                }
            }
        }

        int hits = 0;
        for (int i = 0; i < 20; i++)
            hits += searchVector("seed " + seed, 4, true, VECTOR_LEVELS[i % VECTOR_LEVELS.length], missedWideWrites);
        assertThat(hits).as("seed %s, %s", seed, manyQueries).isGreaterThanOrEqualTo(180);
    }

    private List<Float> randomVector()
    {
        List<Float> vector = new ArrayList<>();
        for (int i = 0; i < 8; i++)
            vector.add((float) vectorRandom.nextInt(1000));
        return vector;
    }

    private void writeVector(String tenant, int bucket, int number, int kind)
    {
        String doc = "d" + number / 8;
        int chunk = number % 8;
        String prefix = tenant + '/' + bucket + '/';
        String id = prefix + doc + '/' + chunk;
        String partition = " WHERE tenant = '" + tenant + "' AND bucket = " + bucket;
        String document = partition + " AND doc = '" + doc + '\'';
        String key = document + " AND chunk = " + chunk;
        String using = " USING TIMESTAMP " + ++vectorTimestamp;
        String cql;
        if (vectorMissing == 0)
        {
            Chunk old = vectorModel.get(id);
            if (old == null)
                return;
            boolean bodyOnly = vectorRandom.nextBoolean();
            String body = bodyOnly ? (GRANTED.equals(old.row.doc) ? "{\"acl\":\"b\"}" : GRANTED) : old.row.doc;
            List<Float> vector = bodyOnly ? old.vector : randomVector();
            vectorModel.put(id, new Chunk(id, body, vector));
            cql = "UPDATE " + table + using + " SET " + (bodyOnly ? "body = '" + body + '\'' : "embedding = " + vector) + key;
            cluster.get(1 + vectorRandom.nextInt(NODES)).coordinator().execute(cql, ConsistencyLevel.ALL);
            return;
        }
        if (kind == 9)
        {
            vectorModel.keySet().removeIf(k -> k.startsWith(prefix));
            cql = "DELETE FROM " + table + using + partition;
        }
        else if (kind == 8)
        {
            for (int i = chunk; i < chunk + 3; i++)
                vectorModel.remove(prefix + doc + '/' + i);
            cql = "DELETE FROM " + table + using + document + " AND chunk >= " + chunk + " AND chunk < " + (chunk + 3);
        }
        else if (kind == 7)
        {
            vectorModel.remove(id);
            cql = "DELETE FROM " + table + using + key;
        }
        else
        {
            String body = vectorRandom.nextInt(10) == 0 ? "{\"acl\":\"b\"}" : GRANTED;
            List<Float> vector = randomVector();
            vectorModel.put(id, new Chunk(id, body, vector));
            cql = "UPDATE " + table + using + " SET body = '" + body + "', embedding = " + vector + key;
        }
        cluster.get(1 + (vectorMissing + vectorRandom.nextInt(NODES - 1)) % NODES).coordinator().execute(cql, ConsistencyLevel.QUORUM);
    }

    private static Row vectorRow(Object[] columns)
    {
        return new Row(columns[0] + "/" + columns[1] + "/" + columns[2] + "/" + columns[3], (String) columns[4], String.valueOf(columns[5]));
    }

    @SuppressWarnings("unchecked")
    private int searchVector(String message, int buckets, boolean filtered, ConsistencyLevel level, int missedWideWrites)
    {
        boolean many = missedWideWrites != 0;
        List<Float> vector = randomVector();
        boolean isOfStatement = vectorRandom.nextBoolean();
        String filter = filtered ? "\"filter\": " + GRANTED : "";
        String expression = '{' + filter + (isOfStatement ? "" : (filtered ? ", " : "") + "\"sort\": {\"$vector\": " + vector + '}' + (many ? ", \"candidates\": 1000" : "")) + '}';
        String restriction = " WHERE tenant = '" + TENANT + "' AND bucket " + (buckets == 1 ? "= 0" : buckets == 2 ? "IN (0, 1)" : "IN (0, 1, 2, 3)");
        String cql = query(expression).replace("id, doc, note", VECTOR_COLUMNS).replace(" WHERE ", restriction + " AND ") + (isOfStatement ? " ORDER BY embedding ANN OF " + vector : "") +
                     " LIMIT 10" + (isOfStatement && many ? " WITH ann_options = {'rerank_k': 1000}" : "");
        int coordinator = 1 + vectorRandom.nextInt(NODES);
        // Each rack has one replica per bucket. For recall, use a rack that received the large batch.
        if (many && (coordinator - 1) / 2 == (missedWideWrites - 1) / 2)
            coordinator = 1 + (coordinator + 1) % NODES;
        message += ", " + level + " at node " + coordinator + ", " + cql;
        if (many)
            manyQueries.add(message);

        Map<String, Chunk> local = new HashMap<>();
        String select = "SELECT " + VECTOR_COLUMNS + " FROM " + table + restriction;
        for (Object[] columns : cluster.get(coordinator).coordinator().execute(select, ConsistencyLevel.ONE))
        {
            Row row = vectorRow(columns);
            if (columns[4] != null && columns[5] != null && (!filtered || GRANTED.equals(row.doc)))
                local.put(row.id, new Chunk(row.id, row.doc, (List<Float>) columns[5]));
        }
        List<Row> found = Arrays.stream(SortedJsonQueryTester.searchRows(cluster.get(coordinator), cql, level)).map(JsonMissedWritesDistributedTest::vectorRow).collect(Collectors.toList());
        assertThat(found.stream().map(row -> row.id)).as(message).doesNotHaveDuplicates();
        List<Row> expected = local.values().stream().sorted(Comparator.comparingInt(chunk -> chunk.distance(vector))).map(chunk -> chunk.row).collect(Collectors.toList());
        assertThat(expected.stream().limit(11).map(row -> local.get(row.id).distance(vector))).as(message).doesNotHaveDuplicates();
        List<Row> nearest = expected.subList(0, Math.min(10, expected.size()));
        if (!many)
        {
            JsonTableModel.assertSameRows(message, nearest, found);
            return 0;
        }
        assertThat(expected.size()).as(message).isGreaterThan(1000);
        assertThat(found).as(message).hasSize(10).isSubsetOf(expected);
        assertThat(found.stream().map(row -> local.get(row.id).distance(vector))).as(message).isSorted();
        return (int) found.stream().filter(nearest::contains).count();
    }
}
