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
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IIsolatedExecutor;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.RandomJsonTable;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.reads.trie.TrieReadCommand;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Four nodes with several tokens of which three have each row, so that token ranges have different replicas.
 */
public class SortedJsonQueryRangesTest extends SortedJsonQueryTester
{
    private static final int NODES = 4;

    private static Cluster cluster;

    @BeforeClass
    public static void startCluster() throws Exception
    {
        cluster = start(NODES, 16);
        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
    }

    @AfterClass
    public static void stopCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    @Test
    public void testSeveralSortFields()
    {
        createTable(cluster, "NONE", "{}", JsonIndex.class.getName());
        JsonTableModel model = new JsonTableModel();
        Random random = new Random(83);
        for (int i = 0; i < 80; i++)
        {
            Write write = RandomJsonTable.withSeveralFields(random, i);
            cluster.get(1).coordinator().execute(write.withLiterals(table), ConsistencyLevel.ALL);
            model.apply(write);
            if (i % 30 == 29)
                cluster.forEach(node -> node.flush(KEYSPACE));
        }
        for (int i = 0; i < 6; i++)
        {
            Query query = i < 4 ? RandomJsonTable.severalFields(random)
                                : new Query(null, JsonTableModel.byFields("\"group\": 1, \"$key.id\": " + (i == 4 ? 1 : -1)), 0);
            int size = i == 0 ? 1 : i == 1 ? 50 : 1 + random.nextInt(50);
            List<Row> expected = model.select(query);
            List<Row> found = new ArrayList<>();
            byte[] state = null;
            do
            {
                Object[] page = pageRows(cluster, 1 + random.nextInt(NODES), query(query.expression()), ConsistencyLevel.QUORUM, size, state);
                found.addAll((List<Row>) page[0]);
                state = (byte[]) page[1];
                if (found.size() == size && state != null)
                {
                    Write delete = Write.deleteRow(expected.remove(expected.size() - 1).id, 5000 + i);
                    cluster.get(1).coordinator().execute(delete.withLiterals(table), ConsistencyLevel.ALL);
                    model.apply(delete);
                    if (i == 0)
                    {
                        String name = table.substring(KEYSPACE.length() + 1);
                        cluster.forEach(node -> node.forceCompact(KEYSPACE, name));
                    }
                }
            }
            while (state != null);
            JsonTableModel.assertSameRows(query.toString(), expected, found);
        }
    }

    @Test
    public void testSeveralTokensForEachNode()
    {
        ConsistencyLevel[] levels = { ConsistencyLevel.QUORUM, ConsistencyLevel.ALL };
        for (int seed = 0; seed < 2; seed++)
        {
            createTable(cluster, seed == 0 ? "NONE" : "BLOCKING", "{}", JsonIndex.class.getName());
            Random random = new Random(seed);
            RandomJsonTable writes = new RandomJsonTable(random, 10 + random.nextInt(60));
            JsonTableModel model = new JsonTableModel();
            for (int round = 0; round < 8; round++)
            {
                int missing = 1 + random.nextInt(NODES);
                IMessageFilters.Filter filter = cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).to(missing).drop();
                try
                {
                    for (int i = random.nextInt(60); i > 0; i--)
                    {
                        Write write = writes.write();
                        cluster.get(1 + (missing + random.nextInt(NODES - 1)) % NODES).coordinator()
                               .execute(write.withLiterals(table), ConsistencyLevel.QUORUM);
                        model.apply(write);
                    }
                }
                finally
                {
                    filter.off();
                }
                cluster.get(1 + random.nextInt(NODES)).flush(KEYSPACE);
                for (int i = 0; i < 15; i++)
                {
                    Query query = writes.query();
                    int coordinator = 1 + random.nextInt(NODES);
                    int pageSize = PAGE_SIZES[random.nextInt(PAGE_SIZES.length)];
                    ConsistencyLevel consistency = levels[random.nextInt(levels.length)];
                    List<Row> rows = new ArrayList<>();
                    cluster.get(coordinator).coordinator()
                           .executeWithPaging(String.format(query.cql(table.substring(KEYSPACE.length() + 1) + "_idx"), table), consistency, pageSize)
                           .forEachRemaining(row -> rows.add(new Row((String) row[0], (String) row[1], (String) row[2])));
                    JsonTableModel.assertSameRows("seed " + seed + ", round " + round + ", node " + coordinator + ", " + consistency +
                                                  ", pages of " + pageSize + ", " + query, model.select(query), rows);
                }
            }
        }
    }

    /**
     * However many token ranges the nodes have, each is asked once, and one replica of each range sends the rows. No coordinator has all of them.
     */
    @Test
    public void testMessagesOfAPage()
    {
        createTable(cluster, "BLOCKING");
        for (int i = 0; i < 200; i++)
            cluster.get(1).coordinator().execute("INSERT INTO " + table + " (id, doc) VALUES ('k" + i + "', '{\"price\": " + i + "}')", ConsistencyLevel.ALL);

        List<Integer> searches = new CopyOnWriteArrayList<>();
        List<Integer> rows = new CopyOnWriteArrayList<>();
        List<Integer> readsByKey = new CopyOnWriteArrayList<>();
        count(cluster, Verb.JSON_SEARCH_REQ, searches);
        count(cluster, Verb.JSON_ROWS_REQ, rows);
        count(cluster, Verb.READ_REQ, readsByKey);
        for (int coordinator = 1; coordinator <= NODES; coordinator++)
        {
            rows.clear();
            for (ConsistencyLevel consistency : List.of(ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL))
            {
                searches.clear();
                Object[][] page = cluster.get(coordinator).coordinator().execute(query(BY_PRICE) + " LIMIT 10", consistency);
                assertThat(page.length).isEqualTo(10);
                for (int i = 0; i < 10; i++)
                    assertThat(page[i][0]).isEqualTo("k" + i);
                assertThat(searches).doesNotHaveDuplicates().hasSizeBetween(1, 3);
                assertThat(rows).isEmpty();
                assertThat(readsByKey).isEmpty();
            }
        }
    }

    /**
     * The rows that fit come with the hits, and the others are read when the page needs them.
     */
    @Test
    public void testLargeRows()
    {
        // the last one is of rows of which one alone is too large
        for (int size : new int[]{ 100, 15_000, 100_000 })
        {
            createTable(cluster, "BLOCKING");
            int count = 60;
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < count; i++)
            {
                expected.add("{\"price\": " + i + ", \"text\": \"" + "x".repeat(size) + "\"}");
                cluster.get(1).coordinator().execute("INSERT INTO " + table + " (id, doc) VALUES (?, ?)", ConsistencyLevel.ALL, "k" + i, expected.get(i));
            }
            List<Integer> rows = new CopyOnWriteArrayList<>();
            AtomicLong largest = new AtomicLong();
            AtomicLong sum = new AtomicLong();
            IMessageFilters.Filter ofRows = cluster.filters().outbound().verbs(Verb.JSON_ROWS_REQ.id).messagesMatching((from, to, message) -> {
                rows.add(to);
                return false;
            }).drop();
            IMessageFilters.Filter ofHits = cluster.filters().outbound().verbs(Verb.JSON_SEARCH_RSP.id).messagesMatching((from, to, message) -> {
                largest.accumulateAndGet(message.bytes().length, Math::max);
                sum.addAndGet(message.bytes().length);
                return false;
            }).drop();
            try
            {
                for (int coordinator = 1; coordinator <= NODES; coordinator++)
                {
                    for (ConsistencyLevel consistency : List.of(ConsistencyLevel.ONE, ConsistencyLevel.QUORUM))
                    {
                        rows.clear();
                        largest.set(0);
                        sum.set(0);
                        List<Object> documents = new ArrayList<>();
                        for (Object[] row : cluster.get(coordinator).coordinator().execute(query(BY_PRICE) + " LIMIT 50", consistency))
                            documents.add(row[1]);
                        String description = "documents of " + size + " at node " + coordinator + ", " + consistency;
                        assertThat(documents).as(description).isEqualTo(expected.subList(0, 50));
                        assertThat(rows.isEmpty()).as(description).isEqualTo(size == 100);
                        // the places and digests beside the rows
                        assertThat(largest.get()).as(description).isLessThan((64 << 10) + 30_000);
                        assertThat(sum.get()).as(description).isLessThan((NODES - 1) * (64 << 10) + 60_000);
                    }
                }
            }
            finally
            {
                ofRows.off();
                ofHits.off();
            }
        }
    }

    /**
     * A write reaches the last replica after that has read the row for its hit, and before the rows of all replicas are compared.
     */
    @Test
    public void testRowThatAReplicaGetsDuringTheSearch()
    {
        createTable(cluster, "BLOCKING");
        cluster.get(1).coordinator().execute("INSERT INTO " + table + " (id, doc) VALUES ('k', '{\"price\": 1}') USING TIMESTAMP 1", ConsistencyLevel.ALL);
        List<Integer> replicas = new ArrayList<>();
        int coordinator = 0;
        for (int node = 1; node <= NODES; node++)
        {
            if (cluster.get(node).executeInternal("SELECT id FROM " + table).length > 0)
                replicas.add(node);
            else
                coordinator = node;
        }
        assertThat(replicas).hasSize(3);

        // one of the three sends the row with its hit
        for (int i = 0; i < 3; i++)
        {
            int last = replicas.get(i);
            String note = "new" + i;
            String update = "UPDATE %s USING TIMESTAMP " + (10 + i) + " SET note = '" + note + "' WHERE id = 'k'";
            execute(cluster, nodes(replicas.get((i + 1) % 3), replicas.get((i + 2) % 3)), update);
            AtomicInteger answers = new AtomicInteger();
            IMessageFilters.Filter filter = cluster.filters().outbound().verbs(Verb.JSON_SEARCH_RSP.id).from(last).messagesMatching((from, to, message) -> {
                if (answers.incrementAndGet() == 1)
                    execute(cluster, nodes(last), update);
                return false;
            }).drop();
            try
            {
                Object[][] rows = cluster.get(coordinator).coordinator().execute(query(BY_PRICE), ConsistencyLevel.ALL);
                assertThat(answers.get()).isPositive();
                assertThat(rows.length).isEqualTo(1);
                assertThat(rows[0][2]).isEqualTo(note);
                String name = table.substring(KEYSPACE.length() + 1);
                long repairs = cluster.get(coordinator).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(name).metric.readRepairRequests.getCount());
                assertThat(repairs).as("repairs after query %s", i).isZero();
            }
            finally
            {
                filter.off();
            }
        }
    }

    /**
     * A node searches for the vectors of all its ranges at once.
     */
    @Test
    public void testVectorsOfSeveralRanges()
    {
        createVectorTable(cluster, "ranges");
        String insert = "INSERT INTO " + table + " (id, doc, embedding) VALUES (?, ?, ";
        for (int i = 0; i < 1500; i++)
        {
            String document = "{\"acl\": \"" + (i % 3 == 0 ? "b" : "a") + "\", \"tenant\": " + i % 30 + '}';
            cluster.get(1 + i % NODES).coordinator().execute(insert + vector(0.1 * i) + ')', ConsistencyLevel.ALL, "k" + i, document);
            if (i == 1000)
                cluster.forEach(node -> node.flush(KEYSPACE));
        }

        List<Integer> searches = new CopyOnWriteArrayList<>();
        count(cluster, Verb.RANGE_REQ, searches);
        count(cluster, Verb.TRIE_RANGE_REQ, searches);
        for (int coordinator = 1; coordinator <= NODES; coordinator++)
        {
            for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
            {
                searches.clear();
                assertThat(ids(cluster, coordinator, "{\"tenant\": 7}", consistency)).containsExactly("k7", "k37", "k67", "k97", "k127");
                assertThat(searches).doesNotHaveDuplicates().hasSizeBetween(1, NODES);
                assertThat(ids(cluster, coordinator, "{\"acl\": \"a\"}", consistency)).containsExactly("k1", "k2", "k4", "k5", "k7");
                assertThat(ids(cluster, coordinator, "{}", consistency)).containsExactly("k0", "k1", "k2", "k3", "k4");
            }
        }
    }

    private List<String> ids(Cluster cluster, int coordinator, String filter, ConsistencyLevel consistency)
    {
        String query = query("{\"filter\": " + filter + ", \"sort\": {\"$vector\": [1, 0]}}").replace("id, doc, note", "id") + " LIMIT 5";
        List<String> ids = new ArrayList<>();
        SimpleQueryResult result = cluster.get(coordinator).coordinator().executeWithResult(query, consistency);
        String level = consistency == ConsistencyLevel.LOCAL_QUORUM ? "LOCAL_ONE" : "ONE";
        assertThat(result.warnings()).singleElement().asString().contains("Downgrading the consistency level to " + level + ".");
        for (Object[] row : result.toObjectArrays())
            ids.add((String) row[0]);
        return ids;
    }

    private static void count(Cluster cluster, Verb verb, List<Integer> nodes)
    {
        cluster.filters().outbound().verbs(verb.id).messagesMatching((from, to, message) -> {
            // nodes also read their own tables, in the background
            boolean read = verb == Verb.READ_REQ || verb == Verb.RANGE_REQ || verb == Verb.TRIE_RANGE_REQ;
            if (!read || cluster.get(from).callsOnInstance((IIsolatedExecutor.SerializableCallable<Boolean>) () -> isOfTest(Instance.deserializeMessage(message))).call())
                nodes.add(to);
            return false;
        }).drop();
    }

    private static boolean isOfTest(Message<?> read)
    {
        ReadCommand command = read.payload instanceof TrieReadCommand ? ((TrieReadCommand) read.payload).command : (ReadCommand) read.payload;
        return command.metadata().keyspace.equals(KEYSPACE);
    }
}
