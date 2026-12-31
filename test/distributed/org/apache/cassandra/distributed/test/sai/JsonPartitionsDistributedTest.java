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

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.net.InetAddresses;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.RandomTenantTable;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.index.json.TextModel;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Five nodes of which three have each row, for queries that name partitions with one or many rows.
 */
public class JsonPartitionsDistributedTest extends SortedJsonQueryTester
{
    private static final int NODES = 5;

    private static Cluster cluster;
    private static WithProperties properties;

    @Override
    protected String indexClass()
    {
        return JsonIndex.class.getName();
    }

    @BeforeClass
    public static void startCluster() throws Exception
    {
        properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0);
        cluster = Cluster.build(NODES)
                         .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                     .set("hinted_handoff_enabled", false)
                                                     .set("dynamic_snitch", false)
                                                     // Equal searches have to count on the same replicas.
                                                     .set("dynamic_snitch_badness_threshold", Double.MAX_VALUE))
                         .start();
        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        cluster.setUncaughtExceptionsFilter(e -> ScanningJsonIndex.FAILURE.equals(e.getMessage()));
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

    @After
    public void resetNodes()
    {
        cluster.filters().reset();
        cluster.forEach(node -> node.runOnInstance(() -> {
            ScanningJsonIndex.failingStatistics.set(0);
            ScanningJsonIndex.writesAfterFirstRow = List.of();
            ScanningJsonIndex.queriesUntilWrites.set(0);
        }));
    }

    private Object[] page(int coordinator, String cql, ConsistencyLevel consistency, byte[] state)
    {
        return page(cluster, coordinator, cql, consistency, 3, state);
    }

    private void createClusteringsTable(String name, String readRepair, String indexClass)
    {
        table = KEYSPACE + '.' + name;
        cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, body text, tags map<text, text>, PRIMARY KEY (k, c)) WITH read_repair = '" + readRepair + '\'');
        cluster.schemaChange("CREATE CUSTOM INDEX " + name + "_idx ON " + table + " (body) USING '" + indexClass + '\'');
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, name + "_idx");
    }

    private String write(int k, int c, int price, String tag, long timestamp)
    {
        return "UPDATE " + table + " USING TIMESTAMP " + timestamp + " SET body = '{\"price\": " + price + "}', tags['" + tag + "'] = 'x' WHERE k = " + k + " AND c = " + c;
    }

    private String selectPrice1(String selected, String partitions)
    {
        return "SELECT " + selected + " FROM " + table + " WHERE k IN (" + partitions + ") AND expr(" + table.substring(KEYSPACE.length() + 1) + "_idx, '{\"filter\": {\"price\": 1}}')";
    }

    private List<Integer> replicas(int k)
    {
        List<Integer> replicas = new ArrayList<>();
        for (int node = 1; node <= NODES; node++)
        {
            if (cluster.get(node).executeInternal("SELECT c FROM " + table + " WHERE k = ?", k).length > 0)
                replicas.add(node);
        }
        return replicas;
    }

    private void createTextTable(String indexClass)
    {
        createTable(cluster, "NONE", "{'text_paths': 'title'}", indexClass);
    }

    private void insert(ConsistencyLevel consistency, String id, String doc)
    {
        cluster.get(1).coordinator().execute("INSERT INTO " + table + " (id, doc) VALUES (?, ?)", consistency, id, doc);
    }

    private String query(Collection<String> ids, String expression)
    {
        return query(expression).replace(" WHERE ", ids.stream().map(id -> '\'' + id + '\'').collect(Collectors.joining(", ", " WHERE id IN (", ") AND ")));
    }

    private List<Row> search(int coordinator, Collection<String> ids, TextModel.Search search, ConsistencyLevel consistency)
    {
        List<Row> rows = new ArrayList<>();
        for (Object[] row : SortedJsonQueryTester.searchRows(cluster.get(coordinator), query(ids, "{\"sort\": " + search.sort() + '}') + " LIMIT 1000", consistency))
            rows.add(new Row((String) row[0], (String) row[1], (String) row[2]));
        return rows;
    }

    private static List<String> ids(Object[][] rows)
    {
        return Arrays.stream(rows).map(row -> (String) row[0]).collect(Collectors.toList());
    }

    private static List<String> ids(String prefix, int count)
    {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < count; i++)
            ids.add(prefix + i);
        return ids;
    }

    private static List<Integer> asked(Verb verb)
    {
        List<Integer> asked = new CopyOnWriteArrayList<>();
        cluster.filters().outbound().verbs(verb.id).messagesMatching((from, to, message) -> {
            asked.add(to);
            return false;
        }).drop();
        return asked;
    }

    private Set<Integer> replicas(String id)
    {
        Set<Integer> replicas = new TreeSet<>();
        for (int node = 1; node <= NODES; node++)
        {
            if (cluster.get(node).executeInternal("SELECT id FROM " + table + " WHERE id = ?", id).length > 0)
                replicas.add(node);
        }
        return replicas;
    }

    private long rangeReads()
    {
        String name = table.substring(KEYSPACE.length() + 1);
        long reads = 0;
        for (int node = 1; node <= NODES; node++)
            reads += cluster.get(node).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(name).metric.rangeLatency.tableOrKeyspaceMetric().latency.getCount());
        return reads;
    }

    /**
     * The other nodes have the partitions of others, which are between those of a list in the order of the ring.
     */
    @Test
    public void testNodesThatAreAsked()
    {
        createTextTable(indexClass());
        for (String id : ids("k", 40))
            insert(ConsistencyLevel.ALL, id, "{\"price\": 1, \"title\": \"red\"}");
        String[] expressions = { BY_PRICE, "{\"filter\": {\"price\": 1}}", "{\"query\":{\"match\":{\"title\":\"red\"}}}" };
        for (int i = 0; i < 40; i++)
        {
            String id = "k" + i;
            Set<Integer> replicas = replicas(id);
            assertThat(replicas).hasSize(3);
            for (String expression : expressions)
            {
                List<Integer> hits = asked(Verb.JSON_SEARCH_REQ);
                List<Integer> counts = asked(Verb.JSON_STATISTICS_REQ);
                long ranges = rangeReads();
                assertThat(ids(cluster.get(1 + i % NODES).coordinator().execute(query(List.of(id), expression) + " LIMIT 5", ConsistencyLevel.LOCAL_QUORUM))).containsExactly(id);
                assertThat(hits).hasSizeLessThanOrEqualTo(2).isSubsetOf(replicas);
                assertThat(counts).hasSizeLessThanOrEqualTo(1).isSubsetOf(replicas);
                if (!expression.contains("title"))
                    assertThat(rangeReads()).as(expression).isEqualTo(ranges);
                cluster.filters().reset();
            }
        }

        // a node gets all its partitions at once
        for (String expression : new String[]{ expressions[0], expressions[2] })
        {
            List<Integer> hits = asked(Verb.JSON_SEARCH_REQ);
            assertThat(ids(cluster.get(1).coordinator().execute(query(ids("k", 20), expression) + " LIMIT 10", ConsistencyLevel.LOCAL_QUORUM))).hasSize(10);
            assertThat(hits).doesNotHaveDuplicates();
            cluster.filters().reset();
        }
    }

    /**
     * A node that isn't a replica any more may have removed the rows, and says then that there are none.
     */
    @Test
    public void testPartitionThatIsGivenAwayDuringAPage()
    {
        createTextTable(indexClass());
        for (String id : new String[]{ "k", "deleted" })
        {
            insert(ConsistencyLevel.ALL, id, "{\"price\": 1, \"title\": \"red\"}");
            Set<Integer> replicas = replicas(id);
            int coordinator = 1;
            while (replicas.contains(coordinator))
                coordinator++;
            int node = coordinator;
            if (id.equals("deleted"))
                cluster.get(node).coordinator().execute("DELETE FROM " + table + " WHERE id = ?", ConsistencyLevel.ALL, id);
            for (Verb verb : new Verb[]{ Verb.JSON_SEARCH_RSP, Verb.JSON_STATISTICS_RSP })
            {
                String query = query(List.of(id), verb == Verb.JSON_SEARCH_RSP ? BY_PRICE : "{\"query\":{\"match\":{\"title\":\"red\"}}}") + " LIMIT 10";
                int rows = cluster.get(node).coordinator().execute(query, ConsistencyLevel.ONE).length;
                assertThat(rows).isEqualTo(id.equals("k") ? 1 : 0);

                AtomicBoolean isChanged = new AtomicBoolean();
                List<String> changed = new CopyOnWriteArrayList<>();
                IMessageFilters.Filter filter = cluster.filters().outbound().verbs(verb.id).messagesMatching((from, to, message) -> {
                    if (isChanged.compareAndSet(false, true))
                    {
                        String address = cluster.get(from).config().broadcastAddress().getAddress().getHostAddress();
                        int port = cluster.get(from).config().broadcastAddress().getPort();
                        changed.addAll(cluster.get(node).callOnInstance(() -> leaveRing(address, port)));
                        changed.add(0, address);
                        changed.add(1, Integer.toString(port));
                    }
                    return false;
                }).drop();
                try
                {
                    assertThatThrownBy(() -> cluster.get(node).coordinator().execute(query, ConsistencyLevel.ONE)).as(query).hasMessageContaining("Cannot achieve consistency level ONE");
                }
                finally
                {
                    filter.off();
                    cluster.get(node).runOnInstance(() -> joinRing(changed.get(0), Integer.parseInt(changed.get(1)), new ArrayList<>(changed.subList(2, changed.size()))));
                }
                assertThat(cluster.get(node).coordinator().execute(query, ConsistencyLevel.ONE)).hasNumberOfRows(rows);
            }
        }
    }

    static List<String> leaveRing(String address, int port)
    {
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        InetAddressAndPort node = InetAddressAndPort.getByAddressOverrideDefaults(InetAddresses.forString(address), port);
        List<String> tokens = new ArrayList<>();
        for (Token token : ring.getTokens(node))
            tokens.add(token.toString());
        ring.removeEndpoint(node);
        return tokens;
    }

    static void joinRing(String address, int port, List<String> tokens)
    {
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        List<Token> all = new ArrayList<>();
        for (String token : tokens)
            all.add(ring.partitioner.getTokenFactory().fromString(token));
        ring.updateNormalTokens(all, InetAddressAndPort.getByAddressOverrideDefaults(InetAddresses.forString(address), port));
    }

    /**
     * Compares queries with a model, while one node misses the writes for some time. Some rows are deleted with others.
     */
    @Test
    public void testRandomRowsOfTenants()
    {
        for (int seed = 0; seed < 3; seed++)
        {
            String name = "tenants" + seed;
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + '.' + name + ' ' + RandomTenantTable.COLUMNS + " WITH read_repair = '" + (seed == 0 ? "NONE" : "BLOCKING") + '\'');
            cluster.schemaChange("CREATE CUSTOM INDEX " + name + "_idx ON " + KEYSPACE + '.' + name + " (body) USING '" + indexClass() + '\'');
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, name + "_idx");
            Random random = new Random(seed);
            RandomTenantTable tenants = new RandomTenantTable(random);
            for (int round = 0; round < 8; round++)
            {
                int missing = 1 + random.nextInt(NODES);
                IMessageFilters.Filter filter = cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).to(missing).drop();
                try
                {
                    for (int i = random.nextInt(80); i > 0; i--)
                        cluster.get(1 + (missing + random.nextInt(NODES - 1)) % NODES).coordinator().execute(String.format(tenants.write(), KEYSPACE + '.' + name), ConsistencyLevel.QUORUM);
                }
                finally
                {
                    filter.off();
                }
                cluster.get(1 + random.nextInt(NODES)).flush(KEYSPACE);
                for (int i = 0; i < 15; i++)
                {
                    RandomTenantTable.Query query = tenants.query();
                    int coordinator = 1 + random.nextInt(NODES);
                    int pageSize = PAGE_SIZES[random.nextInt(PAGE_SIZES.length)];
                    ConsistencyLevel consistency = random.nextBoolean() ? ConsistencyLevel.QUORUM : ConsistencyLevel.ALL;
                    List<Row> rows = new ArrayList<>();
                    SortedJsonQueryTester.searchRows(cluster.get(coordinator), String.format(query.cql(name + "_idx"), KEYSPACE + '.' + name), consistency, pageSize)
                           .forEachRemaining(row -> rows.add(RandomTenantTable.row(row)));
                    JsonTableModel.assertSameRows("seed " + seed + ", round " + round + ", node " + coordinator + ", " + consistency + ", pages of " + pageSize + ", " + query,
                                                  tenants.select(query), rows);
                }
            }
        }
    }

    /** Only one replica has the partition deletion, and all have a newer document. */
    @Test
    public void testDeletedStaticColumn()
    {
        createClusteringsTable("statics", "NONE", indexClass());
        cluster.schemaChange("ALTER TABLE " + table + " ADD (s int static, t int static)");
        cluster.get(1).coordinator().execute("UPDATE " + table + " USING TIMESTAMP 1 SET s = 1 WHERE k = 0", ConsistencyLevel.ALL);
        cluster.get(1).coordinator().execute(write(0, 1, 1, "new", 3), ConsistencyLevel.ALL);
        int node = replicas(0).get(0);
        cluster.get(node).executeInternal("DELETE FROM " + table + " USING TIMESTAMP 2 WHERE k = 0");
        cluster.get(node).executeInternal("UPDATE " + table + " USING TIMESTAMP 3 SET t = 2 WHERE k = 0");
        String select = "SELECT c, s, t FROM " + table + " WHERE k = 0";
        Object[][] expected = cluster.get(1).coordinator().execute(select, ConsistencyLevel.ALL);
        assertThat(expected).isEqualTo(new Object[][]{ { 1, null, 2 } });
        for (String expression : List.of("{}", BY_PRICE))
            assertThat(cluster.get(1).coordinator().execute(select + " AND expr(statics_idx, '" + expression + "')", ConsistencyLevel.ALL)).isEqualTo(expected);
    }

    /**
     * One replica has missed the later writes, and returns rows that the others have deleted or replaced, the first ones among them.
     */
    @Test
    public void testRowsThatOneReplicaFinds()
    {
        createClusteringsTable("missed", "NONE", indexClass());
        for (int k = 0; k < 2; k++)
        {
            for (int c = 0; c < 20; c++)
                cluster.get(1).coordinator().execute(write(k, c, 1, "old", 1), ConsistencyLevel.ALL);
            List<Integer> replicas = replicas(k);
            assertThat(replicas).hasSize(3);
            for (int node : replicas.subList(0, 2))
            {
                if (k == 1)
                    cluster.get(node).executeInternal("DELETE FROM " + table + " USING TIMESTAMP 5 WHERE k = 1");
                for (int c = 0; c < 20; c++)
                {
                    if (c % 4 == 0)
                        cluster.get(node).executeInternal("DELETE FROM " + table + " USING TIMESTAMP 10 WHERE k = ? AND c = ?", k, c);
                    else if (c % 4 == 1)
                        cluster.get(node).executeInternal(write(k, c, 2, "new", 10));
                    else if (c % 4 == 2)
                        cluster.get(node).executeInternal("DELETE FROM " + table + " USING TIMESTAMP 10 WHERE k = ? AND c >= ? AND c <= ?", k, c, c);
                    else if (k == 1 && c > 10)
                        cluster.get(node).executeInternal(write(k, c, 1, "new", 10));
                }
                cluster.get(node).executeInternal(write(k, 20, 1, "new", 10));
            }
            cluster.get(replicas.get(k)).flush(KEYSPACE);
        }

        List<List<Integer>> expected = List.of(List.of(0, 3), List.of(0, 7), List.of(0, 11), List.of(0, 15), List.of(0, 19), List.of(0, 20),
                                               List.of(1, 11), List.of(1, 15), List.of(1, 19), List.of(1, 20));
        for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
        {
            for (int coordinator = 1; coordinator <= NODES; coordinator++)
            {
                String description = consistency + " at node " + coordinator;
                for (int pageSize : new int[]{ 1, 2, 3, 100 })
                {
                    List<List<Integer>> found = new ArrayList<>();
                    cluster.get(coordinator).coordinator().executeWithPaging(selectPrice1("k, c, tags", "0, 1"), consistency, pageSize).forEachRemaining(row -> {
                        found.add(List.of((int) row[0], (int) row[1]));
                        if ((int) row[0] == 1)
                            assertThat(row[2]).as(description).isEqualTo(Map.of("new", "x"));
                    });
                    assertThat(found).as("%s, pages of %d", description, pageSize).isEqualTo(expected);
                }
                assertThat(cluster.get(coordinator).coordinator().execute(selectPrice1("k, c", "0, 1") + " LIMIT 1", consistency)).as(description).isEqualTo(new Object[][]{ { 0, 3 } });
                assertThat(cluster.get(coordinator).coordinator().execute(selectPrice1("COUNT(*)", "0, 1"), consistency)[0][0]).as(description).isEqualTo((long) expected.size());
            }
        }
    }

    /**
     * Each replica gives the first pages, also the one that has missed the later writes. The others come after the last row of these, as a quorum has them.
     */
    @Test
    public void testFirstPagesOfOneReplica()
    {
        createClusteringsTable("levels", "NONE", indexClass());
        for (int c = 0; c < 40; c++)
        {
            if (c % 5 != 1)
                cluster.get(1).coordinator().execute(write(0, c, c / 3, "x", 1), ConsistencyLevel.ALL);
        }
        List<Integer> replicas = replicas(0);
        for (int node : replicas.subList(1, 3))
        {
            for (int c = 0; c < 40; c++)
            {
                if (c % 5 == 1)
                    cluster.get(node).executeInternal(write(0, c, c / 3, "x", 10));
                else if (c % 5 == 2)
                    cluster.get(node).executeInternal("DELETE FROM " + table + " USING TIMESTAMP 10 WHERE k = 0 AND c = ?", c);
            }
        }
        List<Integer> all = IntStream.range(0, 40).boxed().collect(Collectors.toList());
        List<Integer> before = all.stream().filter(c -> c % 5 != 1).collect(Collectors.toList());
        List<Integer> after = all.stream().filter(c -> c % 5 != 2).collect(Collectors.toList());

        String query = select("c", BY_PRICE);
        for (int replica : replicas)
        {
            for (int pages : new int[]{ 1, 2, 5 })
            {
                List<Integer> expected = new ArrayList<>((replica == replicas.get(0) ? before : after).subList(0, 3 * pages));
                int last = expected.get(expected.size() - 1);
                after.stream().filter(c -> c > last).forEach(expected::add);

                List<Integer> found = new ArrayList<>();
                byte[] state = null;
                for (int i = 0; i == 0 || state != null; i++)
                {
                    Object[] page = i < pages ? page(replica, query, ConsistencyLevel.ONE, state) : page(1 + i % NODES, query, ConsistencyLevel.LOCAL_QUORUM, state);
                    ((List<String>) page[0]).forEach(c -> found.add(Integer.parseInt(c)));
                    state = (byte[]) page[1];
                }
                assertThat(found).as("%d pages of node %d", pages, replica).isEqualTo(expected);
            }
        }
    }

    /**
     * The pages of the whole table end inside of partitions, and each one is asked for by another node.
     */
    @Test
    public void testPagesOfAllPartitions()
    {
        createClusteringsTable("all_partitions", "NONE", indexClass());
        for (int k = 0; k < 12; k++)
        {
            for (int c = 0; c < 2 * k; c++)
                cluster.get(1).coordinator().execute(write(k, c, c % 3, "x", 1), ConsistencyLevel.ALL);
            if (k == 6)
                cluster.forEach(node -> node.flush(KEYSPACE));
        }
        cluster.get(1).coordinator().execute("DELETE FROM " + table + " USING TIMESTAMP 2 WHERE k = 11 AND c > 3 AND c < 12", ConsistencyLevel.ALL);
        List<Integer> rows = new ArrayList<>();
        for (Object[] row : cluster.get(1).coordinator().execute("SELECT k, c FROM " + table, ConsistencyLevel.ALL))
        {
            if ((Integer) row[1] % 3 == 1)
                rows.add((Integer) row[1]);
        }

        for (String sort : new String[]{ "", ", \"sort\": {\"price\": 1}" })
        {
            String query = "SELECT c FROM " + table + " WHERE expr(" + table.substring(KEYSPACE.length() + 1) + "_idx, '{\"filter\": {\"price\": 1}" + sort + "}')";
            for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_ONE, ConsistencyLevel.QUORUM })
            {
                List<Integer> found = new ArrayList<>();
                byte[] state = null;
                for (int i = 0; i == 0 || state != null; i++)
                {
                    Object[] page = page(1 + i % NODES, query, consistency, state);
                    ((List<String>) page[0]).forEach(c -> found.add(Integer.parseInt(c)));
                    state = (byte[]) page[1];
                }
                // in the order of the table in both cases, as all have the same price
                assertThat(found).as("%s, %s", consistency, sort).isEqualTo(rows);
                assertThat(cluster.get(2).coordinator().execute(query.replace("SELECT c ", "SELECT COUNT(*) "), consistency)[0][0]).isEqualTo((long) rows.size());
            }
        }
    }

    private String select(String selected, String expression)
    {
        return "SELECT " + selected + " FROM " + table + " WHERE k = 0 AND expr(" + table.substring(KEYSPACE.length() + 1) + "_idx, '" + expression + "')";
    }

    /**
     * A document gets a new version with fewer rows. A quorum with a replica that has it shows all of the new version, and one without it all of the old one.
     */
    @Test
    public void testNewVersionThatSomeReplicasMiss()
    {
        List<String> before = new ArrayList<>();
        List<String> after = new ArrayList<>();
        for (int c = 0; c < 6; c++)
            before.add(c + " {\"price\": " + (10 + c) + '}');
        for (int c = 0; c < 3; c++)
            after.add(c + " {\"price\": " + (20 + c) + '}');

        // while all nodes are alive for each other
        for (String readRepair : new String[]{ "NONE", "BLOCKING" })
        {
            for (int having = 1; having <= 2; having++)
            {
                for (boolean isSorted : new boolean[]{ false, true })
                {
                    createClusteringsTable(versions(readRepair, having, isSorted), readRepair, indexClass());
                    for (int c = 0; c < 6; c++)
                        cluster.get(1).coordinator().execute(write(0, c, 10 + c, "x", 1), ConsistencyLevel.ALL);
                }
            }
        }
        List<Integer> replicas = replicas(0);
        for (int i = 0; i < 3; i++)
            setAlive(replicas.get((i + 1) % 3), replicas.get(i), false);
        int withoutFirst = replicas.get(1);
        int withoutSecond = replicas.get(2);
        int withoutLast = replicas.get(0);
        try
        {
            for (String readRepair : new String[]{ "NONE", "BLOCKING" })
            {
                for (int having = 1; having <= 2; having++)
                {
                    for (boolean isSorted : new boolean[]{ false, true })
                    {
                        String name = versions(readRepair, having, isSorted);
                        table = KEYSPACE + '.' + name;
                        StringBuilder batch = new StringBuilder("BEGIN BATCH ");
                        for (int c = 0; c < 3; c++)
                            batch.append(write(0, c, 20 + c, "x", 10)).append("; ");
                        batch.append("DELETE FROM ").append(table).append(" USING TIMESTAMP 10 WHERE k = 0 AND c >= 3; APPLY BATCH");
                        for (int node : replicas.subList(0, having))
                            cluster.get(node).executeInternal(batch.toString());

                        List<String> unrepaired = having == 1 ? before : after;
                        String query = select("c, body", isSorted ? BY_PRICE : "{\"filter\": {\"price\": {\"$gte\": 0}}}") + " LIMIT ";
                        assertThat(rows(withoutFirst, query + 100)).as(name).isEqualTo(unrepaired);
                        assertThat(rows(withoutLast, query + 2)).as(name).isEqualTo(after.subList(0, 2));
                        List<String> between = rows(withoutFirst, query + 100);
                        if (readRepair.equals("NONE"))
                        {
                            assertThat(between).as(name).isEqualTo(unrepaired);
                        }
                        else
                        {
                            assertThat(between).as(name).containsAll(after.subList(0, 2)).containsAnyOf(before.get(2), after.get(2));
                            assertThat(between.stream().map(row -> row.charAt(0))).as(name).doesNotHaveDuplicates();
                        }
                        assertThat(rows(withoutLast, query + 100)).as(name).isEqualTo(after);
                        assertThat(rows(withoutFirst, query + 100)).as(name).isEqualTo(readRepair.equals("NONE") ? unrepaired : after);
                        assertThat(rows(withoutSecond, query + 100)).as(name).isEqualTo(after);
                    }
                }
            }
        }
        finally
        {
            for (int i = 0; i < 3; i++)
                setAlive(replicas.get((i + 1) % 3), replicas.get(i), true);
        }
    }

    private static String versions(String readRepair, int having, boolean isSorted)
    {
        return "versions_" + readRepair.toLowerCase() + having + (isSorted ? "_sorted" : "");
    }

    private static List<String> rows(int coordinator, String query)
    {
        return Arrays.stream(cluster.get(coordinator).coordinator().execute(query, ConsistencyLevel.QUORUM)).map(row -> row[0] + " " + row[1]).collect(Collectors.toList());
    }

    private static void setAlive(int node, int other, boolean isAlive)
    {
        if (!isAlive)
            cluster.filters().outbound().verbs(Verb.ECHO_REQ.id).from(node).to(other).drop();
        InetSocketAddress address = cluster.get(other).config().broadcastAddress();
        cluster.get(node).runOnInstance(() -> Gossiper.runInGossipStageBlocking(() -> {
            InetAddressAndPort endpoint = InetAddressAndPort.getByAddressOverrideDefaults(address.getAddress(), address.getPort());
            EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
            if (isAlive)
                Gossiper.instance.realMarkAlive(endpoint, state);
            else
                Gossiper.instance.markDead(endpoint, state);
        }));
    }

    /**
     * A replica gets a deletion after it has read the first row of a partition, which the other replicas miss.
     */
    @Test
    public void testDeletionBetweenTheRowsOfAPartition()
    {
        int round = 0;
        for (String readRepair : new String[]{ "NONE", "BLOCKING" })
        {
            createClusteringsTable("deletions_" + readRepair.toLowerCase(), readRepair, ScanningJsonIndex.class.getName());
            int partition = 0;
            for (String deleted : new String[]{ "", " AND c >= 2" })
            {
                for (List<Integer> rewritten : List.of(List.<Integer>of(), List.of(3), List.of(2, 3, 4)))
                {
                    int k = partition++;
                    for (int c = 1; c <= 4; c++)
                        cluster.get(1).coordinator().execute(write(k, c, 1, "old", 1), ConsistencyLevel.ALL);
                    int node = replicas(k).get(0);
                    // the digests differ, and the rows are read from all replicas with the second query
                    cluster.get(node).executeInternal(write(k, 1, 1, "other", 2));
                    List<String> writes = new ArrayList<>();
                    writes.add("DELETE FROM " + table + " USING TIMESTAMP 10 WHERE k = " + k + deleted);
                    for (int c : rewritten)
                        writes.add(write(k, c, 1, "new", 20));
                    cluster.get(node).runOnInstance(() -> {
                        ScanningJsonIndex.writesAfterFirstRow = writes;
                        ScanningJsonIndex.queriesUntilWrites.set(1);
                    });

                    List<Integer> found = new ArrayList<>();
                    String description = readRepair + deleted + ", " + rewritten;
                    for (Object[] row : cluster.get(1 + round++ % NODES).coordinator().execute(selectPrice1("c, tags", Integer.toString(k)), ConsistencyLevel.ALL))
                    {
                        if ((int) row[0] == 1)
                            continue;
                        found.add((int) row[0]);
                        assertThat(row[1]).as(description).isEqualTo(Map.of("new", "x"));
                    }
                    assertThat(found).as(description).isEqualTo(rewritten);
                    assertThat(cluster.get(node).callOnInstance(() -> ScanningJsonIndex.queriesUntilWrites.get())).isNegative();
                }
            }
        }
    }

    private static int countedPartitions()
    {
        int counted = 0;
        for (int node = 1; node <= NODES; node++)
            counted += cluster.get(node).callOnInstance(() -> ScanningJsonIndex.countedPartitions.getAndSet(0));
        return counted;
    }

    /**
     * More replicas are asked for the words of a pattern, but each partition counts once, and those of others don't.
     */
    @Test
    public void testOrderAtAllConsistencyLevels()
    {
        createTextTable(ScanningJsonIndex.class.getName());
        String[] words = { "red", "blue", "shoe", "shoes", "shoe", "wool", "coat" };
        Random random = new Random(1);
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 80; i++)
        {
            StringBuilder title = new StringBuilder();
            for (int j = 1 + random.nextInt(6); j > 0; j--)
                title.append(words[random.nextInt(i < 40 ? words.length : 2)]).append(' ');
            rows.add(new Row("k" + i, "{\"title\": \"" + title + "\"}", null));
            insert(ConsistencyLevel.ALL, "k" + i, rows.get(i).doc);
        }
        countedPartitions();
        for (int first : new int[]{ 0, 7, 30 })
        {
            List<Row> named = rows.subList(first, first + 13);
            List<String> ids = named.stream().map(row -> row.id).collect(Collectors.toList());
            for (TextModel.Search search : List.of(new TextModel.Search("red shoe coat", Map.of("title", 1.0), false, 0, 0, false),
                                                   new TextModel.Search("red sho", Map.of("title", 1.0), false, 0, 0, true)))
            {
                TextModel model = new TextModel(search, TextModel.Counts.of(search, named));
                List<Row> atOne = null;
                for (ConsistencyLevel consistency : List.of(ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.ALL))
                {
                    int replicas = !search.hasPrefix || consistency == ConsistencyLevel.ONE ? 1 : consistency == ConsistencyLevel.ALL ? 3 : 2;
                    for (int coordinator = 1; coordinator <= NODES; coordinator++)
                    {
                        List<Row> found = search(coordinator, ids, search, consistency);
                        model.assertPage(consistency + " at node " + coordinator, named, null, 1000, found);
                        atOne = atOne == null ? found : atOne;
                        assertThat(found).isEqualTo(atOne);
                        assertThat(countedPartitions()).as("%s at node %d", consistency, coordinator).isEqualTo(13 * replicas);
                    }
                }
            }
        }
    }

    /**
     * The searches of one partition take turns across its replicas, and coordinators that are not replicas count on the same replica as the others.
     */
    @Test
    public void testReplicasThatCountInTurn()
    {
        createTextTable(ScanningJsonIndex.class.getName());
        insert(ConsistencyLevel.ALL, "k", "{\"title\": \"red\"}");
        Set<Integer> owners = replicas("k");
        assertThat(owners).hasSize(3);
        countedPartitions();
        Set<Set<Integer>> nodes = new HashSet<>();
        for (int i = 0; i < 20; i++)
        {
            TextModel.Search search = new TextModel.Search("red w" + i, Map.of("title", 1.0), false, 0, 0, false);
            Set<Integer> ofSearch = new TreeSet<>();
            for (int coordinator = 1; coordinator <= NODES; coordinator++)
            {
                assertThat(search(coordinator, List.of("k"), search, ConsistencyLevel.QUORUM)).hasSize(1);
                for (int node = 1; node <= NODES; node++)
                {
                    if (cluster.get(node).callOnInstance(() -> ScanningJsonIndex.countedPartitions.getAndSet(0)) > 0)
                        ofSearch.add(node);
                }
            }
            assertThat(ofSearch).hasSize(1).isSubsetOf(owners);
            nodes.add(ofSearch);
        }
        assertThat(nodes).hasSize(3);
    }

    /**
     * After a failure others are asked for the partitions of the node that has failed, and not for those that are counted already.
     */
    @Test
    public void testNodeThatFailsToCount()
    {
        createTextTable(ScanningJsonIndex.class.getName());
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 20; i++)
        {
            rows.add(new Row("k" + i, "{\"title\": \"red" + " blue".repeat(i % 4) + " shoe".repeat(i % 3) + "\"}", null));
            insert(ConsistencyLevel.ALL, "k" + i, rows.get(i).doc);
        }
        countedPartitions();
        List<String> ids = ids("k", 20);
        for (TextModel.Search search : List.of(new TextModel.Search("red shoe", Map.of("title", 1.0), false, 0, 0, false),
                                               new TextModel.Search("red sho", Map.of("title", 1.0), false, 0, 0, true)))
        {
            TextModel model = new TextModel(search, TextModel.Counts.of(search, rows));
            for (int failing = 1; failing <= NODES; failing++)
            {
                cluster.get(failing).runOnInstance(() -> ScanningJsonIndex.failingStatistics.set(1));
                int coordinator = 1 + failing % NODES;
                model.assertPage("node " + failing + " fails, " + search, rows, null, 1000, search(coordinator, ids, search, ConsistencyLevel.QUORUM));
                assertThat(cluster.get(failing).callOnInstance(() -> ScanningJsonIndex.failingStatistics.getAndSet(0))).isZero();
                // a replica that has given its words can be asked again to count
                assertThat(countedPartitions()).isBetween(search.hasPrefix ? 40 : 20, search.hasPrefix ? 60 : 20);
            }
        }

        cluster.forEach(node -> node.runOnInstance(() -> ScanningJsonIndex.failingStatistics.set(1)));
        assertThatThrownBy(() -> search(1, ids, new TextModel.Search("red", Map.of("title", 1.0), false, 0, 0, false), ConsistencyLevel.QUORUM)).hasMessageContaining("Operation failed");
    }

    /**
     * The first page has a word that only one node knows. All others are asked for it on a later page, which fails as long as one of them can have it.
     */
    @Test
    public void testWordThatOneNodeKnows()
    {
        createTextTable(ScanningJsonIndex.class.getName());
        // more partitions than those in which all words count
        List<String> ids = ids("k", 1010);
        for (int i = 0; i < ids.size(); i++)
            insert(ConsistencyLevel.ALL, ids.get(i), "{\"title\": \"zorb" + (char) ('a' + i % 26) + (char) ('a' + i / 26 % 26) + "\"}");
        TextModel.Search search = new TextModel.Search("zorb", Map.of("title", 1.0), false, 0, 0, true, 5);
        String expression = "{\"query\":{\"match_bool_prefix\":{\"title\":{\"query\":\"zorb\",\"max_expansions\":5}}}}";

        // rows on one replica, which isn't the one that counts them
        int knowing = 5;
        List<String> known = new ArrayList<>();
        countedPartitions();
        for (int i = 0; known.size() < 8; i++)
        {
            String id = "known" + i;
            insert(ConsistencyLevel.ALL, id, "{\"title\": \"blue\"}");
            boolean isReplica = replicas(id).contains(knowing);
            assertThat(search(1, List.of(id), search, ConsistencyLevel.ONE)).isEmpty();
            boolean isCounting = cluster.get(knowing).callOnInstance(() -> ScanningJsonIndex.countedPartitions.get()) > 0;
            countedPartitions();
            if (!isReplica || isCounting)
                continue;
            known.add(id);
            cluster.get(knowing).executeInternal("INSERT INTO " + table + " (id, doc) VALUES (?, '{\"title\": \"zorbandlonger\"}')", id);
        }
        ids.addAll(known);
        String query = query(ids, expression) + " LIMIT 100";

        Object[] first = page(1, query, ConsistencyLevel.ALL, null);
        assertThat((List<String>) first[0]).hasSize(3);
        byte[] state = (byte[]) first[1];
        assertThat((List<String>) page(1, query, ConsistencyLevel.ONE, state)[0]).hasSize(3);

        // alive and without an answer
        cluster.get(knowing).runOnInstance(() -> ScanningJsonIndex.failingStatistics.set(Integer.MAX_VALUE));
        assertThatThrownBy(() -> page(1, query, ConsistencyLevel.ONE, state)).hasMessageContaining("Operation failed");
        cluster.get(knowing).runOnInstance(() -> ScanningJsonIndex.failingStatistics.set(0));

        // no node has it any more
        for (String id : known)
            cluster.get(knowing).executeInternal("DELETE FROM " + table + " WHERE id = ?", id);
        assertThat((List<String>) page(1, query, ConsistencyLevel.ONE, state)[0]).hasSize(3);
    }
}
