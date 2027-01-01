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
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.monitoring.MonitoringTask;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.LogAction;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.RandomTextTable;
import org.apache.cassandra.index.json.RandomTextTable.Query;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.index.json.TextModel;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;
import org.apache.cassandra.index.json.search.NarrowSearches;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Ranked text searches of a JSON index over three replicas, including failures, paging and limits.
 */
public class JsonTextIndexDistributedTest extends JsonIndexTestBase
{
    private static final int[] PAGE_SIZES = { 1, 3, 7, 50 };
    private static final String RED_SHOES = "{\"query\":{\"match\":{\"title\":\"red shoes\"}}}";
    private static final String PREFIX = "{\"query\":{\"match_bool_prefix\":{\"title\":\"re\"}}}";
    private static final String SEARCH = "SELECT id, doc, note FROM %s WHERE expr(%s_idx, '" + RED_SHOES + "') LIMIT 10";
    private static final TextModel.Search ZORB = new TextModel.Search("zorb", Map.of("title", 1.0), false, 0, 0, true, 5);
    private static final String BY_ZORB = "{\"sort\": " + ZORB.sort() + '}';

    private static Cluster cluster;
    private static int tables;
    private static WithProperties withoutStatistics;

    private String table;

    @BeforeClass
    public static void startCluster() throws Exception
    {
        withoutStatistics = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0)
                                                .set(CassandraRelevantProperties.JSON_INDEX_MAX_RANKED_SEARCHES, 1);
        cluster = init(Cluster.build(3)
                              .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                          .set("hinted_handoff_enabled", false)
                                                          // a coordinator reads its own rows at ONE
                                                          .set("dynamic_snitch", false)
                                                          // Equal searches have to count on the same replicas.
                                                          .set("dynamic_snitch_badness_threshold", Double.MAX_VALUE))
                              .start());
        cluster.setUncaughtExceptionsFilter(e -> ScanningJsonIndex.FAILURE.equals(e.getMessage()));
    }

    @AfterClass
    public static void stopCluster()
    {
        try (WithProperties restore = withoutStatistics)
        {
            if (cluster != null)
                cluster.close();
            cluster = null;
        }
    }

    @After
    public void resetNodes()
    {
        cluster.filters().reset();
        cluster.forEach(node -> node.runOnInstance(() -> {
            ScanningJsonIndex.failingStatistics.set(0);
            ScanningJsonIndex.stepsForOtherWords = 0;
            ScanningJsonIndex.isFailingForOtherWords = false;
            ScanningJsonIndex.steps = 0;
            ScanningJsonIndex.isHeld = false;
            ScanningJsonIndex.delayMillis = 0;
            NarrowSearches.reset();
        }));
    }

    private void createTable(String options)
    {
        createTable(options, "BLOCKING", JsonIndex.class.getName());
    }

    private void createTable(String options, String readRepair)
    {
        createTable(options, readRepair, JsonIndex.class.getName());
    }

    private void createTable(String options, String readRepair, String indexClass)
    {
        createTable(KEYSPACE, options, readRepair, indexClass);
    }

    private void createTable(String keyspace, String options, String readRepair, String indexClass)
    {
        String name = "text" + tables++;
        table = keyspace + '.' + name;
        cluster.schemaChange("CREATE TABLE " + table + ' ' + JsonTableModel.COLUMNS + " WITH read_repair = '" + readRepair +
                             // a compaction between the counts and the search would change the weights
                             "' AND compaction = {'class': 'UnifiedCompactionStrategy', 'enabled': false}");
        cluster.schemaChange("CREATE CUSTOM INDEX " + name + "_idx ON " + table + " (doc) USING '" + indexClass + "' WITH OPTIONS = " + options);
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace, name + "_idx");
    }

    private String lastTable()
    {
        return table.substring(table.indexOf('.') + 1);
    }

    private String index()
    {
        return lastTable() + "_idx";
    }

    private Iterator<Row> select(int coordinator, String cql, ConsistencyLevel consistency, int pageSize)
    {
        return rows(SortedJsonQueryTester.searchRows(cluster.get(coordinator), String.format(cql, table), consistency, pageSize));
    }

    private Iterator<Row> selectClient(int coordinator, String cql, ConsistencyLevel consistency, int pageSize)
    {
        return rows(cluster.coordinator(coordinator).executeWithPaging(String.format(cql, table), consistency, pageSize));
    }

    private static Iterator<Row> rows(Iterator<Object[]> rows)
    {
        return new Iterator<>()
        {
            @Override
            public boolean hasNext()
            {
                return rows.hasNext();
            }

            @Override
            public Row next()
            {
                Object[] row = rows.next();
                return new Row((String) row[0], (String) row[1], (String) row[2]);
            }
        };
    }

    private static List<Row> list(Iterator<Row> rows)
    {
        List<Row> list = new ArrayList<>();
        rows.forEachRemaining(list::add);
        return list;
    }

    private static List<String> ids(Iterator<Row> rows)
    {
        List<String> ids = new ArrayList<>();
        rows.forEachRemaining(row -> ids.add(row.id));
        return ids;
    }

    private static int size(Iterator<Row> rows)
    {
        int size = 0;
        for (; rows.hasNext(); rows.next())
            size++;
        return size;
    }

    private static int firstNode()
    {
        return cluster.get(1).callOnInstance(() -> {
            TokenMetadata ring = StorageService.instance.getTokenMetadata();
            byte[] address = ring.getEndpoint(ring.sortedTokens().get(0)).addressBytes;
            return (int) address[address.length - 1];
        });
    }

    private int countingReplicas(TextModel.Search search, ConsistencyLevel consistency)
    {
        String name = lastTable();
        String expression = "{\"sort\": " + search.sort() + '}';
        int patterns = cluster.get(1).callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(name);
            AbstractJsonIndex index = (AbstractJsonIndex) cfs.indexManager.getIndexByName(name + "_idx");
            TextQuery query = index.customExpressionFor(cfs.metadata(), ByteBufferUtil.bytes(expression)).query().sort().search();
            return query.words().isEmpty() ? -1 : query.hasPatterns() ? 1 : 0;
        });
        if (patterns < 0)
            return 0;
        return patterns == 0 || consistency == ConsistencyLevel.ONE ? 1 : consistency == ConsistencyLevel.ALL ? 3 : 2;
    }

    private static Set<Integer> withCoordinator(List<Integer> asked, int coordinator, int replicas)
    {
        Set<Integer> nodes = new TreeSet<>(asked);
        if (nodes.size() < replicas)
            nodes.add(coordinator);
        return nodes;
    }

    private static IMessageFilters.Filter recordStatistics(int coordinator, List<Integer> asked)
    {
        return cluster.filters().outbound().verbs(Verb.JSON_STATISTICS_REQ.id).from(coordinator).messagesMatching((from, to, message) -> {
            asked.add(to);
            return false;
        }).drop();
    }

    private String searchFor(String expression)
    {
        return "SELECT id, doc, note FROM %s WHERE expr(" + index() + ", '" + expression + "') LIMIT 50";
    }

    private Set<Integer> countingNodes(int coordinator, TextModel.Search search, String expression, ConsistencyLevel consistency)
    {
        List<Integer> asked = new CopyOnWriteArrayList<>();
        IMessageFilters.Filter filter = recordStatistics(coordinator, asked);
        try
        {
            select(coordinator, searchFor(expression), consistency, 100).forEachRemaining(row -> {});
        }
        finally
        {
            filter.off();
        }
        return withCoordinator(asked, coordinator, countingReplicas(search, consistency));
    }

    private void write(int coordinator, Write write)
    {
        cluster.get(coordinator).coordinator().execute(write.withLiterals(table), ConsistencyLevel.QUORUM);
    }

    private TextModel.Counts countsOf(int node, TextModel.Search search)
    {
        String name = lastTable();
        return TextModel.Counts.of(cluster.get(node).callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(name);
            return TextModel.Counts.of(search, (AbstractJsonIndex) cfs.indexManager.getIndexByName(name + "_idx"), cfs.metadata()).toMaps();
        }));
    }

    /**
     * Each write is acknowledged by two of three replicas or by all, so any two of them have it.
     */
    @Test
    public void testRandomWritesThatAReplicaMisses()
    {
        for (long seed = 0; seed < 2; seed++)
        {
            // without a repair the replicas differ for all queries that follow
            createTable(RandomTextTable.INDEX_OPTIONS, seed == 0 ? "BLOCKING" : "NONE");
            Random random = new Random(seed);
            RandomTextTable writes = new RandomTextTable(random, 5 + random.nextInt(60));
            JsonTableModel rows = new JsonTableModel();
            for (int round = 0; round < 8; round++)
            {
                int missing = random.nextInt(4);
                IMessageFilters.Filter filter = missing == 0 ? null : cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).to(missing).drop();
                try
                {
                    for (int i = random.nextInt(60); i > 0; i--)
                    {
                        Write write = writes.write();
                        write(missing == 0 ? 1 + random.nextInt(3) : 1 + (missing + random.nextInt(2)) % 3, write);
                        rows.apply(write);
                    }
                }
                finally
                {
                    if (filter != null)
                        filter.off();
                }
                cluster.get(1 + random.nextInt(3)).flush(KEYSPACE);
                for (int i = 0; i < 12; i++)
                    compareOne(1 + random.nextInt(3), writes.query(), rows, random, "seed " + seed + ", round " + round);
            }
        }
    }

    private void compareOne(int coordinator, Query query, JsonTableModel rows, Random random, String message)
    {
        int pageSize = PAGE_SIZES[random.nextInt(PAGE_SIZES.length)];
        ConsistencyLevel consistency = random.nextInt(4) == 0 ? ConsistencyLevel.ALL : ConsistencyLevel.QUORUM;
        message += ", " + consistency + " at node " + coordinator + ", pages of " + pageSize + ", " + query;
        if (query.search == null)
        {
            JsonTableModel.assertSameRows(message, query.select(rows.rows()), list(select(coordinator, query.cql(index()), consistency, pageSize)));
            return;
        }

        List<TextModel.Counts> counts = new ArrayList<>();
        for (int node = 1; node <= 3; node++)
            counts.add(countsOf(node, query.search));
        int replicas = countingReplicas(query.search, consistency);
        List<Integer> askedForAllPages = new CopyOnWriteArrayList<>();
        IMessageFilters.Filter filter = recordStatistics(coordinator, askedForAllPages);
        List<Integer> asked;
        List<Row> result;
        try
        {
            Iterator<Row> pages = select(coordinator, query.cql(index()), consistency, pageSize);
            pages.hasNext();
            asked = new ArrayList<>(askedForAllPages);
            result = list(pages);
        }
        finally
        {
            filter.off();
        }
        if (!query.isInParts())
            assertThat(askedForAllPages).as(message).isEqualTo(asked);
        assertThat(asked).as(message).hasSizeLessThanOrEqualTo(2 * replicas);
        if (replicas == 0)
        {
            assertThat(result).as(message).isEmpty();
            return;
        }
        Set<Integer> nodes = withCoordinator(asked, coordinator, replicas);
        assertThat(nodes).as(message).hasSize(replicas);
        new TextModel(query.search, together(message, nodes, counts), query.isInParts()).assertPage(message, query.filter(rows.rows()), null, query.limit, result);
    }

    private TextModel.Counts together(String message, Set<Integer> nodes, List<TextModel.Counts> counts)
    {
        int first = firstNode();
        assertThat(nodes).as(message).contains(first);
        return counts.get(first - 1).withUnknownWords(nodes.stream().filter(node -> node != first).map(node -> counts.get(node - 1)).collect(Collectors.toList()));
    }

    /**
     * One of the nodes that give the counts has missed the row with a new word that matches the pattern.
     */
    @Test
    public void testNewWordThatTheCountsLack()
    {
        createTable("{'text_paths': 'title'}", "NONE");
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 60; i++)
            insert(rows, "big" + i, "{\"tenant\": \"big\", \"title\": \"zorb" + (char) ('a' + i % 20) + (char) ('a' + i / 20) + "\"}");
        for (int i = 0; i < 4; i++)
            insert(rows, "small" + i, "{\"tenant\": \"small\", \"title\": \"" + (i % 2 == 0 ? "zorb" : "zorbzz") + " x".repeat(i) + "\"}");
        for (int i = 0; i < 5; i++)
            insert(rows, "few" + i, "{\"tenant\": \"big\", \"title\": \"quab" + (char) ('a' + i) + "\"}");

        TextModel.Search many = new TextModel.Search("zorb", Map.of("title", 1.0), false, 0, 0, true, 50);
        TextModel.Search few = new TextModel.Search("quab", Map.of("title", 1.0), false, 0, 0, true);
        String narrow = "{\"filter\": {\"tenant\": \"small\"}, \"sort\": " + many.sort() + '}';
        String wide = "{\"sort\": " + few.sort() + '}';
        Set<Integer> counting = countingNodes(1, many, narrow, ConsistencyLevel.QUORUM);
        int lacking = counting.iterator().next();
        IMessageFilters.Filter missing = cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).to(lacking).drop();
        try
        {
            for (Write write : List.of(Write.insert("small4", "{\"tenant\": \"small\", \"title\": \"zorbnew\"}", null, 10),
                                       Write.insert("few5", "{\"tenant\": \"big\", \"title\": \"quabnew\"}", null, 10)))
            {
                write(1 + lacking % 3, write);
                rows.add(new Row((String) write.values[0], (String) write.values[1], null));
            }
        }
        finally
        {
            missing.off();
        }

        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            assertThat(countingNodes(coordinator, many, narrow, ConsistencyLevel.QUORUM)).isEqualTo(counting);
            List<Row> small = list(select(coordinator, searchFor(narrow), ConsistencyLevel.QUORUM, 2));
            assertThat(small).extracting(row -> row.id).hasSize(5).contains("small4");
            new TextModel(many, countsOf(counting, many)).assertPage("few rows", rowsWith(rows, "small"), null, 50, small);
            List<Row> found = list(select(coordinator, searchFor(wide), ConsistencyLevel.QUORUM, 4));
            assertThat(found).extracting(row -> row.id).hasSize(6).contains("few5");
            new TextModel(few, countsOf(counting, few)).assertPage("few words", rows, null, 50, found);

            assertThat(list(select(coordinator, searchFor(narrow).replace(" WHERE ", " WHERE id IN ('big1', 'small0', 'small4') AND "), ConsistencyLevel.QUORUM, 1)))
            .extracting(row -> row.id).containsExactlyInAnyOrder("small0", "small4");
            assertThat(list(select(coordinator, searchFor(wide).replace(" WHERE ", " WHERE id IN ('big1', 'few0', 'few5') AND "), ConsistencyLevel.QUORUM, 1)))
            .extracting(row -> row.id).containsExactlyInAnyOrder("few0", "few5");
        }
    }

    /**
     * The same search again uses the counts of the first one.
     */
    @Test
    public void testNewWordAfterTheCounts()
    {
        createTable("{'text_paths': 'title'}", "NONE");
        List<Row> rows = new ArrayList<>();
        insert(rows, "a", "{\"title\": \"shoes\"}");
        insert(rows, "b", "{\"title\": \"shoe\"}");
        TextModel.Search search = new TextModel.Search("shoes", Map.of("title", 1.0), false, 1, 0, false);
        String query = searchFor("{\"sort\": " + search.sort() + '}');
        for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
        {
            assertThat(list(select(1, query, consistency, 100))).hasSameSizeAs(rows);
            insert(rows, "new" + consistency, "{\"title\": \"shoe" + (consistency == ConsistencyLevel.ONE ? "x" : "y") + "\"}");
            assertThat(list(select(1, query, consistency, 100))).hasSameSizeAs(rows);
        }
    }

    /**
     * One of the replicas reads the rows of the partitions, and the others go through the lists of the words.
     */
    @Test
    public void testReplicaThatReadsTheRows()
    {
        createTable("{'text_paths': 'title'}", "NONE");
        List<Row> rows = new ArrayList<>();
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 80; i++)
        {
            insert(rows, "k" + i, "{\"title\": \"zorb" + i % 23 + " x".repeat(i % 6) + (i % 4 == 0 ? " zorc" : "") + "\"}");
            if (i % 2 == 0)
                ids.add("'k" + i + '\'');
            if (i == 50)
                cluster.get(2).flush(KEYSPACE);
        }
        TextModel.Search search = new TextModel.Search("zor", Map.of("title", 1.0), false, 0, 0, true);
        String query = searchFor("{\"sort\": " + search.sort() + '}').replace(" WHERE ", " WHERE id IN (" + String.join(", ", ids) + ") AND ");
        List<Row> expected = list(select(1, query, ConsistencyLevel.ALL, 100));
        assertThat(expected).hasSize(40);
        for (int reading = 1; reading <= 3; reading++)
        {
            cluster.get(reading).runOnInstance(NarrowSearches::readRows);
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                for (int pageSize : new int[]{ 3, 100 })
                    assertThat(list(select(coordinator, query, coordinator == 1 ? ConsistencyLevel.ALL : ConsistencyLevel.QUORUM, pageSize)))
                    .as("node %s reads the rows, coordinator %s, pages of %s", reading, coordinator, pageSize)
                    .extracting(row -> row.id).containsExactlyElementsOf(expected.stream().map(row -> row.id).collect(Collectors.toList()));
            }
            cluster.get(reading).runOnInstance(NarrowSearches::reset);
        }
    }

    private void insert(List<Row> rows, String id, String doc)
    {
        cluster.get(1).coordinator().execute(Write.insert(id, doc, null, 10).withLiterals(table), ConsistencyLevel.ALL);
        rows.add(new Row(id, doc, null));
    }

    private static List<Row> rowsWith(List<Row> rows, String tenant)
    {
        return rows.stream().filter(row -> row.id.startsWith(tenant)).collect(Collectors.toList());
    }

    private TextModel.Counts countsOf(Set<Integer> nodes, TextModel.Search search)
    {
        List<TextModel.Counts> counts = new ArrayList<>();
        for (int node = 1; node <= 3; node++)
            counts.add(countsOf(node, search));
        return together(search.toString(), nodes, counts);
    }

    /**
     * More words match than stand for one, and each replica lacks another one of the most frequent, which the other two have acknowledged.
     */
    @Test
    public void testFrequentWordsThatOneReplicaLacks()
    {
        createTable("{'text_paths': 'title'}", "NONE");
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 40; i++)
            insert(rows, "k" + i, "{\"title\": \"zorb" + (char) ('a' + i % 20) + (char) ('a' + i / 20) + "\"}");
        List<String> frequent = new ArrayList<>();
        for (int lacking = 1; lacking <= 3; lacking++)
        {
            IMessageFilters.Filter missing = cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).to(lacking).drop();
            try
            {
                for (int i = 0; i < 5; i++)
                {
                    frequent.add("lacked" + lacking + i);
                    write(1 + lacking % 3, Write.insert(frequent.get(frequent.size() - 1), "{\"title\": \"zorbnew" + lacking + "\"}", null, 10));
                }
            }
            finally
            {
                missing.off();
            }
        }
        String expression = "{\"sort\": " + new TextModel.Search("zorb", Map.of("title", 1.0), false, 0, 0, true, 5).sort() + '}';
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            for (int pageSize : new int[]{ 3, 100 })
                assertThat(list(select(coordinator, searchFor(expression), ConsistencyLevel.QUORUM, pageSize))).extracting(row -> row.id).containsAll(frequent);
        }
    }

    @Test
    public void testNegatedPhraseWhenAReplicaMissesAWrite()
    {
        String keyspace = KEYSPACE + "_phrase";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter0': 2}");
        createTable(keyspace, "{'text_paths': 'title'}", "NONE", JsonIndex.class.getName());
        String ordered = "{\"title\": \"red shoes\"}";
        String reversed = "{\"title\": \"shoes red\"}";
        String insert = "INSERT INTO " + table + " (id, doc) VALUES (?, ?) USING TIMESTAMP 10";
        cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, "ordered", ordered);
        cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, "reversed", reversed);
        cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, "changed", reversed);
        List<Integer> replicas = new ArrayList<>();
        for (int node = 1; node <= 3; node++)
            if (cluster.get(node).executeInternal("SELECT id FROM " + table + " WHERE id = 'changed'").length > 0)
                replicas.add(node);
        assertThat(replicas).hasSize(2);
        int current = replicas.get(0);
        int stale = replicas.get(1);
        cluster.get(current).executeInternal(Write.updateDoc("changed", ordered, 20).withLiterals(table));

        String query = searchFor("{\"filter\": {\"$not\": {\"title\": {\"$phrase\": \"red shoes\"}}}, \"sort\": {\"title\": \"red\"}}");
        assertThat(ids(select(stale, query, ConsistencyLevel.ONE, 1))).containsExactlyInAnyOrder("changed", "reversed");
        assertThat(ids(select(current, query, ConsistencyLevel.ONE, 1))).containsExactly("reversed");
        assertThat(ids(select(stale, query, ConsistencyLevel.ALL, 1))).containsExactly("reversed");
        String ranked = searchFor("{\"sort\":{\"$search\":{\"phrase\":\"red shoes\",\"path\":\"title\"}}}");
        assertThat(ids(select(stale, ranked, ConsistencyLevel.ALL, 1))).containsExactlyInAnyOrder("ordered", "changed");
    }

    @Test
    public void testRankedPhrasePages()
    {
        createTable("{'text_paths': 'title'}");
        String insert = "INSERT INTO " + table + " (id, doc) VALUES (?, ?)";
        cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, "once", "{\"title\":\"river walk blue\"}");
        cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, "twice", "{\"title\":\"river walk river\"}");
        String phrase = "{\"query\":{\"match_phrase\":{\"title\":{\"query\":\"river walk\",\"slop\":2}}}}";
        String where = " FROM " + table + " WHERE expr(" + index() + ", '" + phrase + "') LIMIT 10";
        Object[][] scores = cluster.coordinator(1).execute("SELECT id, score()" + where, ConsistencyLevel.ALL);
        assertThat(scores).hasNumberOfRows(2);
        assertThat(scores[0][0]).isEqualTo("twice");
        assertThat((Float) scores[0][1]).isGreaterThan((Float) scores[1][1]);

        String cql = "SELECT JSON id, score()" + where;
        List<String> rows = (List<String>) SortedJsonQueryTester.page(cluster, 1, cql, ConsistencyLevel.ALL, 10, null)[0];
        Object[] first = SortedJsonQueryTester.page(cluster, 2, cql, ConsistencyLevel.ALL, 1, null);
        Object[] second = SortedJsonQueryTester.page(cluster, 3, cql, ConsistencyLevel.ALL, 1, (byte[]) first[1]);
        assertThat(first[0]).isEqualTo(rows.subList(0, 1));
        assertThat(second[0]).isEqualTo(rows.subList(1, 2));
    }

    /**
     * The score is that of the newer document, and the repair of the replica with the older one doesn't write the score.
     */
    @Test
    public void testScoreOfAnOlderDocumentInAReplica()
    {
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            createTable("{'text_paths': 'title'}");
            String insert = "INSERT INTO " + table + " (id, doc) VALUES (?, ?)";
            cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, "same", "{\"title\": \"red red\"}");
            cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, "changed", "{\"title\": \"red x x x x x x x\"}");
            cluster.get(1).executeInternal(insert, "changed", "{\"title\": \"red red\"}");
            cluster.get(2).executeInternal(insert, "changed", "{\"title\": \"red red\"}");

            for (ConsistencyLevel consistency : List.of(ConsistencyLevel.QUORUM, ConsistencyLevel.ALL))
            {
                Object[][] rows = cluster.coordinator(coordinator).execute("SELECT id, score() FROM " + table + " WHERE expr(" + index() + ", '{\"query\":{\"match\":{\"title\":\"red\"}}}') LIMIT 10", consistency);
                assertThat(rows).hasNumberOfRows(2);
                assertThat((Float) rows[0][1]).as("%s at node %s", consistency, coordinator).isPositive().isEqualTo(rows[1][1]);
            }

            String name = lastTable();
            cluster.forEach(node -> assertThat(node.callOnInstance(() -> columnsOfStoredRows(name))).containsExactlyInAnyOrder("doc", "doc"));
            assertThat(cluster.get(3).executeInternal("SELECT doc FROM " + table + " WHERE id = 'changed'")[0][0]).isEqualTo("{\"title\": \"red red\"}");

            // the paging state has the weights, so another node goes on with the same scores
            String cql = "SELECT JSON id, score() FROM " + table + " WHERE expr(" + index() + ", '{\"query\":{\"match\":{\"title\":\"red\"}}}') LIMIT 10";
            List<String> rows = (List<String>) SortedJsonQueryTester.page(cluster, coordinator, cql, ConsistencyLevel.QUORUM, 10, null)[0];
            Object[] first = SortedJsonQueryTester.page(cluster, coordinator, cql, ConsistencyLevel.QUORUM, 1, null);
            Object[] second = SortedJsonQueryTester.page(cluster, 1 + coordinator % 3, cql, ConsistencyLevel.QUORUM, 1, (byte[]) first[1]);
            assertThat(first[0]).isEqualTo(rows.subList(0, 1));
            assertThat(second[0]).isEqualTo(rows.subList(1, 2));
        }
    }

    private static List<String> columnsOfStoredRows(String table)
    {
        List<String> columns = new ArrayList<>();
        ReadCommand command = PartitionRangeReadCommand.allDataRead(Keyspace.open(KEYSPACE).getColumnFamilyStore(table).metadata(), FBUtilities.nowInSeconds());
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    while (partition.hasNext())
                    {
                        for (ColumnData data : (org.apache.cassandra.db.rows.Row) partition.next())
                            columns.add(data.column().name.toString());
                    }
                }
            }
        }
        return columns;
    }

    /**
     * A node has older words of some rows, or newer ones, so that a row is among those of the best words there and among the others elsewhere.
     */
    @Test
    public void testRowsThatDifferBetweenTheParts()
    {
        createTable("{'text_paths': 'title'}", "NONE");
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 36; i++)
            insert(rows, "k" + i, "{\"title\": \"zorb" + (i < 6 ? "a" : i < 12 ? "b" : "" + (char) ('a' + i % 12) + (char) ('a' + i / 12)) + " x".repeat(i % 3) + "\"}");
        for (int node = 1; node <= 3; node++)
        {
            for (int i : new int[]{ node, 5 + node })
                cluster.get(node).executeInternal(Write.insert("k" + i, "{\"title\": \"zorbrare" + (char) ('a' + node) + "\"}", null, 20).withLiterals(table));
            for (int i : new int[]{ 11 + node, 20 + node })
                cluster.get(node).executeInternal(Write.insert("k" + i, "{\"title\": \"zorba\"}", null, 20).withLiterals(table));
        }
        String expression = "{\"sort\": " + new TextModel.Search("zorb", Map.of("title", 1.0), false, 0, 0, true, 2).sort() + '}';
        List<String> ids = rows.stream().map(row -> row.id).collect(Collectors.toList());
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            for (ConsistencyLevel consistency : List.of(ConsistencyLevel.ONE, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL))
            {
                List<Row> expected = list(select(coordinator, searchFor(expression), consistency, 100));
                assertThat(expected).as("%s", consistency).extracting(row -> row.id).containsExactlyInAnyOrderElementsOf(ids);
                // each page can ask other nodes, and so see other rows
                if (consistency == ConsistencyLevel.QUORUM)
                    continue;
                for (int pageSize : new int[]{ 1, 5 })
                    assertThat(list(select(coordinator, searchFor(expression), consistency, pageSize))).as("%s, pages of %s", consistency, pageSize).isEqualTo(expected);
            }
        }
    }

    /**
     * One replica has twelve versions of a few rows in separate sstables while the others have one.
     * Queries that ask only a light replica return all rows without a warning, queries that include the heavy replica warn,
     * and compacting the heavy replica restores complete results without a warning.
     */
    @Test
    public void testFewRowsWithTooManyVersions()
    {
        createTable("{'text_paths': 'title'}", "NONE");
        TextModel.Search search = new TextModel.Search("zorb", Map.of("title", 1.0), false, 0, 0, true, 2);
        String filter = "{\"filter\": {\"tenant\": 1}, \"sort\": " + search.sort() + '}';
        int onlyOne = countingNodes(1, search, filter, ConsistencyLevel.ONE).iterator().next();
        Set<Integer> quorum = countingNodes(1, search, filter, ConsistencyLevel.QUORUM);
        int heavy = quorum.stream().filter(node -> node != onlyOne).findFirst().orElseThrow();
        assertThat(countingNodes(onlyOne, search, filter, ConsistencyLevel.ONE)).containsExactly(onlyOne);

        Set<String> allIds = new TreeSet<>();
        for (int node = 1; node <= 3; node++)
        {
            for (int version = node == heavy ? 1 : 12; version <= 12; version++)
            {
                for (int i = 0; i < 950; i++)
                {
                    String id = "k" + i;
                    allIds.add(id);
                    cluster.get(node).executeInternal(Write.insert(id, "{\"tenant\": 1, \"title\": \"zorb" + (char) ('a' + i % 26) + (char) ('a' + i / 26 % 26) + "\"}", null, version)
                                                           .withLiterals(table));
                }
                cluster.get(node).flush(KEYSPACE);
            }
        }

        String request = "{\"query\":{\"bool\":{\"filter\":{\"term\":{\"tenant\":1}},\"must\":{\"match_bool_prefix\":{\"title\":{\"query\":\"zorb\",\"max_expansions\":2}}}}}}";
        String cql = String.format(searchFor(request), table).replace("LIMIT 50", "LIMIT 1000");
        // Keep maxOtherWords below the 676 distinct words so a non-narrow search must warn.
        try (WithProperties limit = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 50_000_000))
        {
            SimpleQueryResult light = cluster.get(onlyOne).coordinator().executeWithResult(cql, ConsistencyLevel.ONE);
            assertThat(light.warnings()).isEmpty();
            assertThat(Arrays.stream(light.toObjectArrays()).map(row -> (String) row[0]).collect(Collectors.toList()))
            .containsExactlyInAnyOrderElementsOf(allIds);

            SimpleQueryResult warned = cluster.get(1).coordinator().executeWithResult(cql, ConsistencyLevel.QUORUM);
            assertThat(warned.warnings()).singleElement().asString().contains("rows can be missing");
            List<String> partial = Arrays.stream(warned.toObjectArrays()).map(row -> (String) row[0]).collect(Collectors.toList());
            assertThat(partial).isNotEmpty().hasSizeLessThan(allIds.size()).doesNotHaveDuplicates().isSubsetOf(allIds);

            cluster.get(heavy).forceCompact(KEYSPACE, lastTable());
            for (ConsistencyLevel consistency : List.of(ConsistencyLevel.QUORUM, ConsistencyLevel.ALL))
            {
                SimpleQueryResult after = cluster.get(1).coordinator().executeWithResult(cql, consistency);
                assertThat(after.warnings()).as("compacted, %s", consistency).isEmpty();
                assertThat(Arrays.stream(after.toObjectArrays()).map(row -> (String) row[0]).collect(Collectors.toList()))
                .as("compacted, %s", consistency).containsExactlyInAnyOrderElementsOf(allIds);
            }
        }
    }

    /**
     * Two documents have two words of the search, and another one has a word that is rarer than these, though not as rare as both together. No word begins with the
     * last one, for which several replicas are asked.
     */
    @Test
    public void testSameOrderAtAllConsistencyLevels()
    {
        createTable("{'text_paths': 'title'}");
        List<Row> rows = new ArrayList<>();
        for (String title : List.of("red oak elm", "red blue green", "blue green oak", "blue green elm"))
            insert(rows, title.replace(' ', '-'), "{\"title\": \"" + title + "\"}");
        TextModel.Search search = new TextModel.Search("red blue green zo", Map.of("title", 1.0), false, 0, 0, true);
        String expression = "{\"sort\": " + search.sort() + '}';
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            for (ConsistencyLevel consistency : List.of(ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL))
            {
                List<Row> found = list(select(coordinator, searchFor(expression), consistency, 100));
                assertThat(found).as("%s", consistency).extracting(row -> row.id).startsWith("red-blue-green").endsWith("red-oak-elm").hasSize(4);
                new TextModel(search, TextModel.Counts.of(search, rows)).assertPage(consistency.toString(), rows, null, 50, found);
            }
        }
    }

    /**
     * The numbers are in many sstables of one replica and in one of the others. Whichever counts them, the search takes the same ones, all of them or, if these are too many for
     * the limit, the first ones.
     */
    @Test
    public void testManyNumbersInReplicasWithOtherSSTables()
    {
        createTable("{'text_paths': 'title'}");
        int rows = 1100;
        int numbersOfRow = 20;
        for (int i = 0; i < rows; i++)
        {
            int first = i * numbersOfRow;
            String title = IntStream.range(first, first + numbersOfRow).mapToObj(number -> String.valueOf(100_000 + number * 7919L % 90_000)).collect(Collectors.joining(" "));
            cluster.coordinator(1).execute("INSERT INTO " + table + " (id, doc) VALUES (?, ?)", ConsistencyLevel.ALL, "k" + i, "{\"title\": \"" + title + "\"}");
            if (i % 100 == 99)
                cluster.get(1).flush(KEYSPACE);
        }
        cluster.get(2).flush(KEYSPACE);
        cluster.get(3).flush(KEYSPACE);
        String expression = "{\"sort\": {\"$search\": {\"query\": \"1\", \"path\": \"title\", \"prefix\": true}}}";
        List<List<String>> found = new ArrayList<>();
        // each number and its row are looked at twice for a later page, which may take half of the steps
        for (long limit : new long[]{ 100_000_000, 340L * rows * numbersOfRow - 1000 })
        {
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, limit))
            {
                // at ONE the coordinator counts itself
                for (int coordinator = 1; coordinator <= 3; coordinator++)
                    found.add(ids(select(coordinator, searchFor(expression), ConsistencyLevel.ONE, 20)));
            }
        }
        assertThat(found.get(0)).hasSize(50).doesNotHaveDuplicates().isEqualTo(found.get(1)).isEqualTo(found.get(2));
        assertThat(found.get(3)).hasSize(50).doesNotHaveDuplicates().isEqualTo(found.get(4)).isEqualTo(found.get(5)).isNotEqualTo(found.get(0));
    }

    /**
     * The weights of the first page hold for the others, also when the node that gave the counts has gone.
     */
    @Test
    public void testNodeThatStopsBetweenPages() throws Exception
    {
        createTable(RandomTextTable.INDEX_OPTIONS);
        Random random = new Random(0);
        RandomTextTable writes = new RandomTextTable(random, 80);
        JsonTableModel rows = new JsonTableModel();
        for (int i = 0; i < 150; i++)
        {
            Write write = writes.write();
            write(1, write);
            rows.apply(write);
        }
        TextModel.Search search = new TextModel.Search("red shoes velo", Map.of("title", 2.0, "description", 1.0), false, 0, 0, false);
        String cql = "SELECT id, doc, note FROM %s WHERE expr(" + index() + ", '{\"sort\": " + search.sort() + "}') LIMIT 60";
        TextModel model = new TextModel(search, countsOf(1, search));
        List<List<Row>> results = new ArrayList<>();
        List<Iterator<Row>> pages = new ArrayList<>();
        for (int coordinator = 2; coordinator <= 3; coordinator++)
        {
            Iterator<Row> page = select(coordinator, cql, ConsistencyLevel.QUORUM, 7);
            List<Row> result = new ArrayList<>();
            for (int i = 0; i < 7; i++)
                result.add(page.next());
            pages.add(page);
            results.add(result);
        }
        // rows that would change the weights and aren't in the answer
        List<String> other = new ArrayList<>();
        for (int i = 0; i < 50; i++)
        {
            other.add("other" + i);
            write(2, Write.insert("other" + i, "{\"title\": \"ultraviolet shirt\", \"description\": \"long and blue\"}", null, 10));
        }

        cluster.get(1).shutdown().get();
        try
        {
            for (int i = 0; i < 2; i++)
            {
                pages.get(i).forEachRemaining(results.get(i)::add);
                model.assertPage("coordinator " + (i + 2), rows.rows(), null, 60, results.get(i));
            }
            TextModel.Search fresh = new TextModel.Search("ultraviolet", search.paths, false, 0, 0, false);
            for (int coordinator = 2; coordinator <= 3; coordinator++)
                assertThat(list(select(coordinator, searchFor("{\"sort\": " + fresh.sort() + '}'), ConsistencyLevel.QUORUM, 7)))
                .extracting(row -> row.id).containsExactlyInAnyOrderElementsOf(other);
        }
        finally
        {
            cluster.get(1).startup();
            ClusterUtils.awaitRingStatus(cluster.get(2), cluster.get(1), "Up");
        }
    }

    private String createScanningRows()
    {
        createTable("{'text_paths': 'title'}", "BLOCKING", ScanningJsonIndex.class.getName());
        String name = lastTable();
        for (int i = 0; i < 6; i++)
            cluster.get(1).coordinator().execute("INSERT INTO " + KEYSPACE + '.' + name + " (id, doc) VALUES ('k" + i + "', '{\"price\": 1, \"title\": \"red" +
                                                 " x".repeat(i) + "\"}')", ConsistencyLevel.ALL);
        return SEARCH.replace("%s_idx", name + "_idx");
    }

    @Test
    public void testNodesThatFailToGiveStatisticsOrWords()
    {
        String plain = createScanningRows();
        String prefix = plain.replace(RED_SHOES, PREFIX);
        List<String> expected = ids(selectClient(1, prefix, ConsistencyLevel.QUORUM, 100));
        assertThat(expected).hasSize(6);

        List<Integer> asked = new CopyOnWriteArrayList<>();
        IMessageFilters.Filter filter = cluster.filters().outbound().verbs(Verb.JSON_STATISTICS_REQ.id).messagesMatching((from, to, message) -> {
            asked.add(to);
            return false;
        }).drop();
        try
        {
            // One replica suffices for statistics, whereas a pattern needs a quorum of replicas for its words.
            for (boolean isPrefix : new boolean[]{ false, true })
            {
                String query = isPrefix ? prefix : plain;
                int maxFailing = isPrefix ? 1 : 2;
                for (int failing = 0; failing <= 3; failing++)
                {
                    for (int coordinator = 1; coordinator <= 3; coordinator++)
                    {
                        int node = coordinator;
                        for (int i = 1; i <= 3; i++)
                        {
                            int failures = i <= failing ? 1 : 0;
                            cluster.get(i).runOnInstance(() -> ScanningJsonIndex.failingStatistics.set(failures));
                        }
                        if (failing <= maxFailing)
                        {
                            if (isPrefix)
                                assertThat(ids(selectClient(node, query, ConsistencyLevel.QUORUM, 100))).isEqualTo(expected);
                            else
                                assertThat(size(selectClient(node, query, ConsistencyLevel.QUORUM, 100))).isEqualTo(6);
                        }
                        else
                        {
                            assertThatThrownBy(() -> selectClient(node, query, ConsistencyLevel.QUORUM, 100)).hasMessageContaining("Operation failed");
                        }
                        cluster.forEach(other -> other.runOnInstance(() -> ScanningJsonIndex.failingStatistics.set(0)));
                    }
                }
            }
        }
        finally
        {
            filter.off();
        }
        assertThat(asked).isNotEmpty();
    }

    /**
     * The node whose counts are taken fails, and those that are asked instead have each row, too.
     */
    @Test
    public void testOrderWhenACountingNodeFails()
    {
        createTable("{'text_paths': 'title'}", "BLOCKING", ScanningJsonIndex.class.getName());
        for (String title : List.of("red oak elm", "red blue green", "blue green oak", "blue green elm"))
            cluster.get(1).coordinator().execute("INSERT INTO " + KEYSPACE + '.' + lastTable() + " (id, doc) VALUES (?, ?)", ConsistencyLevel.ALL,
                                                 title.replace(' ', '-'), "{\"title\": \"" + title + "\"}");
        String search = searchFor("{\"sort\": " + new TextModel.Search("red blue green zo", Map.of("title", 1.0), false, 0, 0, true).sort() + '}');
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            fail(firstNode(), 1);
            assertThat(ids(select(coordinator, search, ConsistencyLevel.QUORUM, 100))).hasSize(4).endsWith("red-oak-elm");
            assertThat(cluster.get(firstNode()).callOnInstance(() -> ScanningJsonIndex.failingStatistics.get())).isZero();
        }
    }

    private int createRowsThatANodeLacks()
    {
        createTable("{'text_paths': 'title'}", "NONE", ScanningJsonIndex.class.getName());
        String insert = "INSERT INTO " + KEYSPACE + '.' + lastTable() + " (id, doc) VALUES (?, ?)";
        for (int i = 0; i < 40; i++)
            cluster.get(1).coordinator().execute(insert, ConsistencyLevel.ALL, "k" + i, "{\"title\": \"zorb" + (char) ('a' + i % 20) + (char) ('a' + i / 20) + "\"}");
        int lacking = countingNodes(1, ZORB, BY_ZORB, ConsistencyLevel.ONE).iterator().next();
        for (int node = 1; node <= 3; node++)
        {
            for (int i = 0; i < 5 && node != lacking; i++)
                cluster.get(node).executeInternal(insert + " USING TIMESTAMP 1", "lacked" + i, "{\"title\": \"zorbandlonger\"}");
        }
        return lacking;
    }

    private static List<String> idsOfPages(String cql, ConsistencyLevel consistency, int pageSize, Runnable afterFirstPage, int... coordinators)
    {
        List<String> ids = new ArrayList<>();
        byte[] state = null;
        int pages = 0;
        do
        {
            Object[] page = SortedJsonQueryTester.searchPage(cluster.get(coordinators[pages++ % coordinators.length]), cql, consistency, pageSize, state);
            for (Object[] row : (Object[][]) page[0])
                ids.add((String) row[0]);
            state = (byte[]) page[1];
            if (pages == 1)
                afterFirstPage.run();
        }
        while (state != null);
        return ids;
    }

    /**
     * A later page asks for the words that its state can't show, and the nodes can be others than for the first page.
     */
    @Test
    public void testWordsOfALaterPageThatANodeLacks()
    {
        int lacking = createRowsThatANodeLacks();
        String cql = String.format(searchFor(BY_ZORB), KEYSPACE + '.' + lastTable());
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            cluster.get(lacking).runOnInstance(() -> ScanningJsonIndex.failingStatistics.set(1));
            List<String> ids = idsOfPages(cql, ConsistencyLevel.QUORUM, 2, () -> cluster.get(lacking).runOnInstance(() -> ScanningJsonIndex.failingStatistics.set(0)),
                                          coordinator, 1 + coordinator % 3, 1 + (coordinator + 1) % 3);
            assertThat(ids).doesNotHaveDuplicates().hasSize(45);
            assertThat(ids.subList(0, 9)).contains("lacked0", "lacked1", "lacked2", "lacked3", "lacked4");
        }
    }

    /**
     * What a node has answered to a search that reads one replica isn't enough for one that reads two.
     */
    @Test
    public void testCountsThatAreKeptForAnotherConsistencyLevel()
    {
        createRowsThatANodeLacks();
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 600_000))
        {
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                assertThat(size(select(coordinator, searchFor(BY_ZORB), ConsistencyLevel.ONE, 100))).isPositive();
                List<String> ids = ids(select(coordinator, searchFor(BY_ZORB), ConsistencyLevel.LOCAL_QUORUM, 100));
                assertThat(ids.subList(0, 9)).contains("lacked0", "lacked1", "lacked2", "lacked3", "lacked4");
            }
        }
    }

    /**
     * A node that has no steps for the search for the other words leaves out their rows with a warning, and a broken one is an error.
     */
    @Test
    public void testNodesWithoutTheOtherWords()
    {
        createTable("{'text_paths': 'title'}", "BLOCKING", ScanningJsonIndex.class.getName());
        String tableName = KEYSPACE + '.' + lastTable();
        for (int i = 0; i < 26; i++)
            cluster.get(1).coordinator().execute("INSERT INTO " + tableName + " (id, doc) VALUES (?, ?)", ConsistencyLevel.ALL, "k" + i, "{\"title\": \"zorb" + (char) ('a' + i) + "\"}");
        String cql = String.format(searchFor("{\"query\":{\"match_bool_prefix\":{\"title\":{\"query\":\"zorb\",\"max_expansions\":5}}}}"), tableName);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 10_000_000))
        {
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                SimpleQueryResult all = cluster.get(coordinator).coordinator().executeWithResult(cql, ConsistencyLevel.ALL);
                assertThat(all.toObjectArrays()).hasDimensions(26, 3);
                assertThat(all.warnings()).isEmpty();

                int refusing = 1 + coordinator % 3;
                cluster.get(refusing).runOnInstance(() -> ScanningJsonIndex.stepsForOtherWords = 200_000);
                SimpleQueryResult best = cluster.get(coordinator).coordinator().executeWithResult(cql, ConsistencyLevel.ALL);
                assertThat(best.toObjectArrays()).hasDimensions(5, 3);
                assertThat(best.warnings()).singleElement().asString().contains("Not all words that match 'zorb' were searched");
                SimpleQueryResult full = cluster.get(coordinator).coordinator().executeWithResult(cql.replace("LIMIT 50", "LIMIT 5"), ConsistencyLevel.ALL);
                assertThat(full.toObjectArrays()).isEqualTo(best.toObjectArrays());
                assertThat(full.warnings()).isEmpty();
                cluster.get(refusing).runOnInstance(() -> ScanningJsonIndex.stepsForOtherWords = 0);

                int node = coordinator;
                cluster.get(refusing).runOnInstance(() -> ScanningJsonIndex.isFailingForOtherWords = true);
                assertThatThrownBy(() -> cluster.get(node).coordinator().execute(cql, ConsistencyLevel.ALL)).hasMessageContaining("Operation failed");
                assertThat(cluster.get(node).coordinator().execute(cql, ConsistencyLevel.QUORUM)).hasDimensions(26, 3);
                cluster.get(refusing).runOnInstance(() -> ScanningJsonIndex.isFailingForOtherWords = false);
            }
        }
    }

    private void fail(int node, int questions)
    {
        cluster.get(node).runOnInstance(() -> ScanningJsonIndex.failingStatistics.set(questions));
    }

    /**
     * At ONE, only the nodes that were asked for the first page know a word of the state, which some rows have beside another one.
     */
    @Test
    public void testWordsThatOnlyOtherNodesKnow()
    {
        int lacking = createRowsThatANodeLacks();
        String tableName = KEYSPACE + '.' + lastTable();
        for (int node = 1; node <= 3; node++)
        {
            for (int i = 0; i < 5; i++)
            {
                cluster.get(node).executeInternal("INSERT INTO " + tableName + " (id, doc) VALUES (?, '{\"title\": \"red\"}') USING TIMESTAMP 1", "red" + i);
                if (node != lacking)
                    cluster.get(node).executeInternal("INSERT INTO " + tableName + " (id, doc) VALUES (?, '{\"title\": \"red zorbandlonger\"}') USING TIMESTAMP 1", "both" + i);
            }
        }
        String cql = String.format(searchFor("{\"sort\": " + new TextModel.Search("red zorb", Map.of("title", 1.0), false, 0, 0, true, 5).sort() + '}'), tableName);
        int first = 1 + lacking % 3;
        int second = 1 + first % 3;
        fail(lacking, 1);
        List<String> expected = idsOfPages(cql, ConsistencyLevel.ONE, 1000, () -> {}, first);
        assertThat(expected).contains("both0", "lacked0", "lacked4", "red0");
        for (int pageSize : new int[]{ 2, 7 })
        {
            fail(lacking, 1);
            assertThat(idsOfPages(cql, ConsistencyLevel.ONE, pageSize, () -> fail(lacking, 0), first, second)).isEqualTo(expected);
        }

        // one of the two nodes that know it is enough
        fail(lacking, 1);
        assertThat(idsOfPages(cql, ConsistencyLevel.ONE, 12, () -> {
            fail(lacking, 0);
            fail(first, 1);
        }, first, second)).isEqualTo(expected);

        fail(lacking, 1);
        assertThatThrownBy(() -> idsOfPages(cql, ConsistencyLevel.ONE, 2, () -> {
            fail(lacking, 0);
            fail(first, 1);
            fail(second, 1);
        }, first, second)).hasMessageContaining("Operation failed");
    }

    /**
     * No node has a row with one of the words any more when the next page is read.
     */
    @Test
    public void testWordsThatVanishBetweenPages()
    {
        createTable("{'text_paths': 'title'}", "NONE", ScanningJsonIndex.class.getName());
        String tableName = KEYSPACE + '.' + lastTable();
        for (int i = 0; i < 40; i++)
            cluster.get(1).coordinator().execute("INSERT INTO " + tableName + " (id, doc) VALUES (?, ?)", ConsistencyLevel.ALL, "k" + i,
                                                 "{\"title\": \"zorb" + (char) ('a' + i % 4) + " x".repeat(i / 4) + "\"}");
        String expression = "{\"sort\": " + new TextModel.Search("zorb", Map.of("title", 1.0), false, 0, 0, true, 3).sort() + '}';
        String cql = String.format(searchFor(expression), tableName);
        for (ConsistencyLevel consistency : List.of(ConsistencyLevel.ONE, ConsistencyLevel.QUORUM))
        {
            List<String> before = ids(select(1, searchFor(expression), consistency, 100));
            assertThat(before).hasSize(40);
            List<String> vanished = before.stream().filter(id -> Integer.parseInt(id.substring(1)) % 4 == 1).collect(Collectors.toList());
            assertThat(vanished).hasSize(10);
            List<Integer> asked = new CopyOnWriteArrayList<>();
            IMessageFilters.Filter filter = cluster.filters().outbound().verbs(Verb.JSON_STATISTICS_REQ.id).messagesMatching((from, to, message) -> {
                asked.add(to);
                return false;
            }).drop();
            List<String> ids;
            try
            {
                ids = idsOfPages(cql, consistency, 2, () -> {
                    for (String id : vanished)
                        cluster.get(1).coordinator().execute("DELETE FROM " + tableName + " WHERE id = ?", ConsistencyLevel.ALL, id);
                }, 1, 2, 3);
            }
            finally
            {
                filter.off();
            }
            // only the second page asks all nodes for the words, as the next ones don't know of those that have vanished
            int pages = ids.size() / 2 + 1;
            assertThat(asked).hasSizeLessThanOrEqualTo(pages * (consistency == ConsistencyLevel.ONE ? 1 : 2) + 2);
            assertThat(ids.subList(0, 2)).isEqualTo(before.subList(0, 2));
            assertThat(ids.subList(2, ids.size())).isEqualTo(before.stream().skip(2).filter(id -> !vanished.contains(id)).collect(Collectors.toList()));
            for (String id : vanished)
                cluster.get(1).coordinator().execute("INSERT INTO " + tableName + " (id, doc) VALUES (?, ?)", ConsistencyLevel.ALL, id,
                                                     "{\"title\": \"zorbb" + " x".repeat(Integer.parseInt(id.substring(1)) / 4) + "\"}");
        }
    }

    /**
     * The node asked for counts at ONE has the filter's value in a few rows only, while the other replicas have it in many.
     * Covers both stale ONE reads and QUORUM reads where one replica looks narrow.
     */
    @Test
    public void testFilterThatIsWideOnlyWhereItIsRead()
    {
        createTable("{'text_paths': 'title'}", "NONE", ScanningJsonIndex.class.getName());
        int lacking = firstNode();
        String tableName = KEYSPACE + '.' + lastTable();
        for (int node = 1; node <= 3; node++)
        {
            for (int i = 0; i < 10_200; i++)
            {
                int tenant = node == lacking && i >= 5 ? 2 : 1;
                String title = "zorb" + (char) ('a' + i % 20) + (char) ('a' + i / 20 % 20) + " x".repeat(i % 7);
                cluster.get(node).executeInternal("INSERT INTO " + tableName + " (id, doc) VALUES (?, ?) USING TIMESTAMP " + (3 - tenant), "t" + i,
                                                  "{\"tenant\": " + tenant + ", \"title\": \"" + title + "\"}");
            }
        }
        String expression = "{\"filter\": {\"tenant\": 1}, \"sort\": " + ZORB.sort() + '}';
        String search = searchFor(expression);
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            assertThat(size(select(coordinator, search, ConsistencyLevel.QUORUM, 100))).isEqualTo(50);
            if (coordinator == lacking)
                continue;
            fail(lacking, 1);
            List<String> expected = ids(select(coordinator, search, ConsistencyLevel.ONE, 100));
            assertThat(expected).hasSize(50);
            assertThat(ids(select(coordinator, search, ConsistencyLevel.LOCAL_QUORUM, 100))).isEqualTo(expected);

            // too many rows for a search in few rows, on the first page and on the second one
            int other = coordinator;
            assertThatThrownBy(() -> ids(select(other, search, ConsistencyLevel.ONE, 100))).hasMessageContaining("many more rows than a replica has counted");
            assertThatThrownBy(() -> idsOfPages(String.format(search, tableName), ConsistencyLevel.ONE, 2, () -> {}, lacking, other))
            .hasMessageContaining("Start it again from its first page");
        }
    }

    private static int searches()
    {
        int searches = 0;
        for (IInvokableInstance node : cluster)
            searches += node.callOnInstance(() -> ScanningJsonIndex.searches.getAndSet(0));
        return searches;
    }

    private static long endedByLimit()
    {
        long refusals = 0;
        for (IInvokableInstance node : cluster)
            refusals += node.callOnInstance(() -> JsonSearchMetrics.endedByLimit.getCount());
        return refusals;
    }

    private static int heldSearches()
    {
        int held = 0;
        for (IInvokableInstance node : cluster)
            held += node.callOnInstance(() -> ScanningJsonIndex.heldSearches.get());
        return held;
    }

    private static void setSteps(int node, int steps)
    {
        cluster.get(node).runOnInstance(() -> ScanningJsonIndex.steps = steps);
    }

    private static void setHeld(boolean isHeld)
    {
        cluster.forEach(node -> node.runOnInstance(() -> ScanningJsonIndex.isHeld = isHeld));
    }

    /**
     * A search that needs too many steps ends with an error of its own, including when only a remote replica refuses it,
     * and no other replica is asked for the same.
     */
    @Test
    public void testLimitOfSteps()
    {
        String search = createScanningRows();
        String byPrice = search.replace(RED_SHOES, "{\"sort\": {\"price\": 1}}");
        String unsorted = search.replace(RED_SHOES, "{\"filter\": {\"price\": 1}}");
        long limit = 1_000_000;
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, limit))
        {
            for (int node = 1; node <= 3; node++)
                setSteps(node, 2 * (int) limit);
            searches();
            long begun = 0;
            long before = endedByLimit();
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                for (String query : new String[]{ search, byPrice })
                {
                    int node = coordinator;
                    assertThatThrownBy(() -> selectClient(node, query, ConsistencyLevel.QUORUM, 100)).hasMessageContaining("is too expensive.");
                    int ofQuery = searches();
                    assertThat(ofQuery).as(query).isLessThanOrEqualTo(2);
                    begun += ofQuery;
                }
            }
            await().atMost(10, TimeUnit.SECONDS).until(() -> endedByLimit() >= before + 6);
            long refused = endedByLimit() - before;
            assertThat(refused).isLessThanOrEqualTo(begun + searches());

            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                int node = coordinator;
                assertThatThrownBy(() -> selectClient(node, unsorted, ConsistencyLevel.QUORUM, 100)).hasMessageContaining("is too expensive.");
            }
            await().atMost(10, TimeUnit.SECONDS).until(() -> endedByLimit() >= before + refused + 3);
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                int node = coordinator;
                assertThatThrownBy(() -> selectClient(node, unsorted, ConsistencyLevel.ONE, 100)).hasMessageContaining("is too expensive.");
            }

            // Only remote replicas exceed the limit, so the refusal must travel back to the coordinator.
            setSteps(1, 0);
            setSteps(2, 2 * (int) limit);
            setSteps(3, 2 * (int) limit);
            for (String query : new String[]{ search, byPrice, unsorted })
                assertThatThrownBy(() -> selectClient(1, query, ConsistencyLevel.QUORUM, 100)).as(query).hasMessageContaining("is too expensive.");

            // six rows are read, each once, as they come with their hits
            for (int node = 1; node <= 3; node++)
                setSteps(node, (int) limit - 5 * SearchSteps.ROW_READ);
            assertThatThrownBy(() -> selectClient(1, byPrice, ConsistencyLevel.QUORUM, 100)).hasMessageContaining("is too expensive.");
            for (int node = 1; node <= 3; node++)
                setSteps(node, (int) limit - 7 * SearchSteps.ROW_READ);
            assertThat(size(selectClient(1, byPrice, ConsistencyLevel.QUORUM, 100))).isEqualTo(6);
        }
        finally
        {
            for (int node = 1; node <= 3; node++)
                setSteps(node, 0);
        }
        assertThat(size(selectClient(1, search, ConsistencyLevel.QUORUM, 100))).isEqualTo(6);
    }

    /**
     * The log of slow queries has the steps, and none of the words that were searched for.
     */
    @Test
    public void testSlowSearchesInTheLog()
    {
        String search = createScanningRows();
        String byPrice = search.replace(RED_SHOES, "{\"sort\": {\"price\": 1}}");
        cluster.forEach(node -> node.runOnInstance(() -> {
            MonitoringTask.instance.logOperations(approxTime.now());
            // slow by default is what takes 500 ms
            ScanningJsonIndex.delayMillis = 700;
        }));
        long[] marks = cluster.stream().mapToLong(node -> node.logs().mark()).toArray();
        try
        {
            for (String query : new String[]{ search, byPrice })
                assertThat(size(selectClient(1, query, ConsistencyLevel.ALL, 100))).isEqualTo(6);
        }
        finally
        {
            cluster.forEach(node -> node.runOnInstance(() -> {
                ScanningJsonIndex.delayMillis = 0;
                MonitoringTask.instance.logOperations(approxTime.now());
            }));
        }
        for (int node = 1; node <= 3; node++)
        {
            LogAction log = cluster.get(node).logs();
            long mark = marks[node - 1];
            await().atMost(10, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(log.grep(mark, "JSON index.* hits: [1-9][0-9]* steps of [0-9]+ that the page can use on this node, rowsFetched: 6, rowsReturned: 6").getResult()).isNotEmpty());
            // the queries came from the first node
            assertThat(log.grep(mark, "slow timeout [0-9]+ msec/cross-node").getResult().isEmpty()).isEqualTo(node == 1);
            // only the search was slow, although the page had other requests after it
            assertThat(log.grep(mark, "JSON index.* rows: ").getResult()).isEmpty();
            assertThat(log.grep(mark, "red shoes").getResult()).isEmpty();
        }
    }

    /**
     * A request whose time ends during the search is in the log as one that has timed out.
     */
    @Test
    public void testSearchesThatTimeOutWhileRunning()
    {
        String search = createScanningRows();
        long[] marks = cluster.stream().mapToLong(node -> node.logs().mark()).toArray();
        long timeout = cluster.get(1).callOnInstance(() -> DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS));
        try
        {
            setHeld(true);
            cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setRangeRpcTimeout(1000)));
            assertThatThrownBy(() -> selectClient(1, search, ConsistencyLevel.QUORUM, 100)).hasMessageContaining("timed out");
            String tableName = lastTable();
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                int found = 0;
                for (int node = 1; node <= 3; node++)
                {
                    cluster.get(node).runOnInstance(() -> MonitoringTask.instance.logOperations(approxTime.now()));
                    List<String> lines = cluster.get(node).logs().grep(marks[node - 1], ".*").getResult();
                    for (int i = 0; i + 2 < lines.size(); i++)
                    {
                        if (lines.get(i).contains("operations timed out")
                            && lines.get(i + 1).matches(".*" + tableName + ".*timeout [0-9]+ msec.*")
                            && lines.get(i + 2).contains("JSON index"))
                            found++;
                    }
                }
                assertThat(found).isPositive();
            });
        }
        finally
        {
            setHeld(false);
            cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setRangeRpcTimeout(timeout)));
        }
    }

    /**
     * When one node ends the search, the others don't go on until its time is over.
     */
    @Test
    public void testOtherNodesStop()
    {
        String search = createScanningRows();
        AtomicInteger stops = new AtomicInteger();
        IMessageFilters.Filter filter = cluster.filters().outbound().verbs(Verb.SORTED_READ_STOP.id).messagesMatching((from, to, message) -> {
            stops.incrementAndGet();
            return false;
        }).drop();
        int limit = 1_000_000_000;
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, limit))
        {
            setHeld(true);
            for (int failing = 1; failing <= 3; failing++)
            {
                setSteps(failing, limit + 1);
                for (int coordinator = 1; coordinator <= 3; coordinator++)
                {
                    int node = coordinator;
                    long start = System.nanoTime();
                    assertThatThrownBy(() -> selectClient(node, search, ConsistencyLevel.ALL, 100)).hasMessageContaining("is too expensive.");
                    waitForHeldSearches(0);
                    assertThat(System.nanoTime() - start).isLessThan(TimeUnit.SECONDS.toNanos(5));
                }
                setSteps(failing, 0);
            }
        }
        finally
        {
            filter.off();
            setHeld(false);
            for (int node = 1; node <= 3; node++)
                setSteps(node, 0);
        }
        assertThat(stops.get()).isPositive();
        assertThat(size(selectClient(1, search, ConsistencyLevel.ALL, 100))).isEqualTo(6);
    }

    private static void waitForHeldSearches(int count)
    {
        await().atMost(6, TimeUnit.SECONDS).until(() -> heldSearches() == count);
    }
}
