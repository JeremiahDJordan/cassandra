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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Sorted and vector queries on a JSON index whose replicas differ. Writes go to single nodes, so that each has a known state.
 */
public class SortedJsonQueryTest extends SortedJsonQueryTester
{
    private static final String GRANTED = "{\"filter\": {\"acl\": \"a\"}, \"sort\": {\"$vector\": [1, 0]}}";

    private static Cluster cluster;

    @BeforeClass
    public static void startCluster() throws IOException
    {
        cluster = init(start(3));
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

    /**
     * Every pair of replicas gives these rows, whichever two a coordinator chooses.
     */
    private void assertIds(String... expected)
    {
        for (int coordinator : ALL)
        {
            for (int pageSize : PAGE_SIZES)
            {
                assertThat(ids(cluster, coordinator, ConsistencyLevel.QUORUM, pageSize))
                .as("node %s, pages of %s", coordinator, pageSize)
                .containsExactly(expected);
            }
            assertThat(ids(cluster, coordinator, ConsistencyLevel.ALL, 2)).containsExactly(expected);
        }
    }

    @Test
    public void testSameDocumentWithAnotherColumnThatDiffers()
    {
        createTable(cluster, "NONE");
        for (int stale : ALL)
            insert(cluster, ALL, "k" + stale, 1, 10);
        execute(cluster, nodes(2, 3), "UPDATE %s USING TIMESTAMP 20 SET note = 'x' WHERE id = 'k1'");
        execute(cluster, nodes(1, 3), "UPDATE %s USING TIMESTAMP 20 SET note = 'x' WHERE id = 'k2'");
        execute(cluster, nodes(1, 2), "UPDATE %s USING TIMESTAMP 20 SET note = 'x' WHERE id = 'k3'");
        for (int coordinator : ALL)
        {
            Object[][] rows = cluster.get(coordinator).coordinator().execute(query(BY_PRICE), ConsistencyLevel.QUORUM);
            assertThat(rows.length).isEqualTo(3);
            for (Object[] row : rows)
                assertThat(row[2]).isEqualTo("x");
        }
    }

    @Test
    public void testMissedDeletion()
    {
        createTable(cluster, "NONE");
        for (int i = 0; i < 9; i++)
            insert(cluster, ALL, "k" + i, i, 10);
        execute(cluster, nodes(1, 2), "DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'k0'");
        execute(cluster, nodes(2, 3), "DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'k3'");
        execute(cluster, nodes(1, 3), "DELETE doc FROM %s USING TIMESTAMP 20 WHERE id = 'k8'");
        assertIds("k1", "k2", "k4", "k5", "k6", "k7");
    }

    /**
     * The document that has expired is on two replicas, and hides the one that it replaced on the third.
     */
    @Test
    public void testExpiredDocument()
    {
        createTable(cluster, "NONE");
        for (int i = 0; i < 4; i++)
            insert(cluster, ALL, "k" + i, i, 10);
        execute(cluster, nodes(1, 2), "UPDATE %s USING TIMESTAMP 20 AND TTL 1 SET doc = '{\"price\": 5}' WHERE id = 'k1'");
        execute(cluster, nodes(2, 3), "UPDATE %s USING TIMESTAMP 20 AND TTL 1 SET doc = '{\"price\": 2}' WHERE id = 'k2'");
        await().atMost(5, TimeUnit.SECONDS).until(() -> Arrays.stream(cluster.get(2).executeInternal("SELECT doc FROM " + table + " WHERE id IN ('k1', 'k2')")).allMatch(row -> row[0] == null));
        assertIds("k0", "k3");
    }

    /**
     * The newer document is before or after the place where the stale replica lists the row, also on another page.
     */
    @Test
    public void testMissedMoves()
    {
        createTable(cluster, "NONE");
        for (int i = 0; i < 9; i++)
            insert(cluster, ALL, "k" + i, 10 * i, 10);
        insert(cluster, nodes(1, 2), "k1", 75, 20);
        insert(cluster, nodes(2, 3), "k7", 15, 20);
        insert(cluster, nodes(1, 3), "k4", 45, 20);
        assertIds("k0", "k7", "k2", "k3", "k4", "k5", "k6", "k1", "k8");
    }

    /**
     * The first batches of two replicas have deleted rows only, so they end before rows that the third one lacks.
     */
    @Test
    public void testReplicaWhoseBatchEndsEarly()
    {
        createTable(cluster, "NONE");
        for (int i = 0; i < 10; i++)
            insert(cluster, ALL, "k" + i, i, 10);
        for (int i = 0; i < 10; i++)
            execute(cluster, nodes(1), "DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'k" + i + '\'');
        List<String> expected = new ArrayList<>();
        for (int i = 10; i < 30; i++)
        {
            insert(cluster, i % 2 == 0 ? ALL : nodes(2), "k" + i, i, 10);
            expected.add("k" + i);
        }
        for (int coordinator : ALL)
            assertThat(ids(cluster, coordinator, ConsistencyLevel.ALL, 10)).isEqualTo(expected);
    }

    /**
     * A row that has its place in the page moves to a later one before the next batch of two replicas.
     */
    @Test
    public void testRowThatMovesBetweenTwoBatches()
    {
        createTable(cluster, "NONE");
        for (int i = 0; i < 20; i++)
            insert(cluster, ALL, "k" + i, 2 * i, 10);
        for (int i = 0; i < 10; i += 2)
            execute(cluster, nodes(1), "DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'k" + i + '\'');
        AtomicInteger requests = new AtomicInteger();
        IMessageFilters.Filter filter = cluster.filters().outbound().verbs(Verb.SORTED_READ_REQ.id).from(1).messagesMatching(SAIUtil.sortedReads(cluster, false, (from, to, message) -> {
            // the third request is the first one of the second batches
            if (requests.incrementAndGet() == 3)
                insert(cluster, ALL, "k1", 21, 30);
            return false;
        })).drop();
        try
        {
            Object[][] rows = cluster.get(1).coordinator().execute(query(BY_PRICE) + " LIMIT 10", ConsistencyLevel.ALL);
            List<String> ids = new ArrayList<>();
            for (Object[] row : rows)
                ids.add((String) row[0]);
            assertThat(requests.get()).isGreaterThan(2);
            assertThat(ids).containsExactly("k1", "k3", "k5", "k7", "k9", "k10", "k11", "k12", "k13", "k14");
        }
        finally
        {
            filter.off();
        }
    }

    @Test
    public void testPagesThatStartBetweenEqualValues()
    {
        createTable(cluster, "NONE");
        for (int i = 0; i < 20; i++)
        {
            insert(cluster, ALL, "k" + i, 1, 10);
            if (i % 2 == 0)
                insert(cluster, i % 4 == 0 ? nodes(1, 2) : nodes(2, 3), "k" + i, 1 + i % 3, 20);
        }
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 20; i++)
            rows.add(new Row("k" + i, "{\"price\": " + (i % 2 == 0 ? 1 + i % 3 : 1) + '}', null));
        List<String> expected = new ArrayList<>();
        for (Row row : JsonTableModel.select(rows, new Query(null, new SortOrder("price", false), 0)))
            expected.add(row.id);
        assertIds(expected.toArray(new String[0]));
    }

    @Test
    public void testReadRepair()
    {
        for (String readRepair : Arrays.asList("BLOCKING", "NONE"))
        {
            createTable(cluster, readRepair);
            insert(cluster, nodes(1, 2), "a", 1, 10);
            insert(cluster, ALL, "b", 2, 10);
            execute(cluster, nodes(1, 2), "DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'b'");
            assertThat(ids(cluster, 3, ConsistencyLevel.QUORUM, 10)).containsExactly("a");
            Object[][] rows = cluster.get(3).executeInternal("SELECT id FROM " + table);
            if (readRepair.equals("BLOCKING"))
                assertRows(rows, row("a"));
            else
                assertRows(rows, row("b"));
        }
    }

    /**
     * The coordinator has older rows than the others, and sends them itself with their hits.
     */
    @Test
    public void testOldRowsThatComeWithTheirHits()
    {
        for (String readRepair : Arrays.asList("BLOCKING", "NONE"))
        {
            createTable(cluster, readRepair);
            for (int i = 0; i < 6; i++)
                insert(cluster, ALL, "k" + i, i, 10);
            execute(cluster, nodes(2, 3), "UPDATE %s USING TIMESTAMP 20 SET note = 'new' WHERE id = 'k1'");
            execute(cluster, nodes(2, 3), "DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'k2'");
            execute(cluster, nodes(2, 3), "UPDATE %s USING TIMESTAMP 20 AND TTL 1 SET doc = '{\"price\": 3}' WHERE id = 'k3'");
            await().atMost(5, TimeUnit.SECONDS).until(() -> Arrays.stream(cluster.get(2).executeInternal("SELECT doc FROM " + table + " WHERE id = 'k3'")).allMatch(row -> row[0] == null));

            Object[][] expected = { row("k0", null), row("k1", "new"), row("k4", null), row("k5", null) };
            assertRows(idsAndNotes(cluster.get(1).coordinator().execute(query(BY_PRICE), ConsistencyLevel.ALL)), expected);
            // the row whose document has expired is still there without it
            Object[][] ofNode = idsAndNotes(Arrays.stream(cluster.get(1).executeInternal("SELECT id, doc, note FROM " + table))
                                                  .filter(row -> row[1] != null)
                                                  .toArray(Object[][]::new));
            Arrays.sort(ofNode, Comparator.comparing(row -> (String) row[0]));
            if (readRepair.equals("BLOCKING"))
                assertRows(ofNode, expected);
            else
                assertRows(ofNode, row("k0", null), row("k1", null), row("k2", null), row("k3", null), row("k4", null), row("k5", null));
        }
    }

    private static Object[][] idsAndNotes(Object[][] rows)
    {
        return Arrays.stream(rows).map(row -> row(row[0], row[2])).toArray(Object[][]::new);
    }

    @Test
    public void testMoreDifferencesThanTheLimit()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SORTED_READS_MAX_READS_OF_DIFFERENCES, 1))
        {
            createTable(cluster, "NONE");
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < 20; i++)
            {
                insert(cluster, nodes(1, 2), "k" + i, i, 10);
                expected.add("k" + i);
            }
            // the first two replicas are the same
            for (int coordinator : ALL)
                assertThat(ids(cluster, coordinator, ConsistencyLevel.QUORUM, 10)).isEqualTo(expected);
            assertTooManyDifferences(ConsistencyLevel.ALL);

            for (int i = 0; i < 20; i++)
                insert(cluster, nodes(3), "l" + i, i, 10);
            for (int i = 0; i < 20; i++)
                insert(cluster, nodes(1), "m" + i, i, 10);
            assertTooManyDifferences(ConsistencyLevel.QUORUM);
            assertThat(ids(cluster, 3, ConsistencyLevel.ONE, 10)).hasSize(20);
        }
    }

    private void assertTooManyDifferences(ConsistencyLevel consistency)
    {
        for (int coordinator : ALL)
            assertThatThrownBy(() -> ids(cluster, coordinator, consistency, 10)).hasMessageContaining("differ in too many rows");
    }

    @Test
    public void testReplicaThatFails()
    {
        createTable(cluster, "NONE");
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 40; i++)
        {
            int missing = 1 + i % 3;
            insert(cluster, missing == 1 ? nodes(2, 3) : missing == 2 ? nodes(1, 3) : nodes(1, 2), "k" + i, i, 10);
            expected.add("k" + i);
        }
        cluster.setUncaughtExceptionsFilter(e -> ScanningJsonIndex.FAILURE.equals(e.getMessage()));
        for (int failing : ALL)
        {
            // at once, and in a later batch
            for (int entries : new int[]{ 0, 40 })
            {
                try
                {
                    for (int coordinator : ALL)
                    {
                        failAfter(failing, entries);
                        assertThat(ids(cluster, coordinator, ConsistencyLevel.QUORUM, 12)).isEqualTo(expected);
                        failAfter(failing, entries);
                        assertThatThrownBy(() -> ids(cluster, coordinator, ConsistencyLevel.ALL, 12)).hasMessageContaining("Operation failed");
                    }
                }
                finally
                {
                    failAfter(failing, Integer.MAX_VALUE);
                }
            }
        }
    }

    /**
     * All replicas have listed the same row, and the one that is asked for it has a newer version meanwhile, which no other
     * has: no client may see it before a quorum has it.
     */
    @Test
    public void testRowThatChangesBeforeItIsRead()
    {
        createTable(cluster, "BLOCKING");
        // together too large to come with their hits
        for (int i = 0; i < 6; i++)
            insertLarge(ALL, "k" + i, i, 10);
        AtomicInteger requests = new AtomicInteger();
        // the coordinator reads the rows itself once all nodes have listed them
        IMessageFilters.Filter filter = cluster.filters().outbound().verbs(Verb.SORTED_READ_RSP.id).to(1).messagesMatching((from, to, message) -> {
            if (requests.incrementAndGet() == 2)
            {
                Uninterruptibles.sleepUninterruptibly(500, TimeUnit.MILLISECONDS);
                for (int i = 0; i < 6; i++)
                    insertLarge(nodes(to), "k" + i, 10 - i, 20);
            }
            return false;
        }).drop();
        try
        {
            Object[][] rows = cluster.get(1).coordinator().execute(query(BY_PRICE), ConsistencyLevel.ALL);
            assertThat(requests.get()).isPositive();
            assertThat(rows.length).isEqualTo(6);
            for (Object[] row : rows)
            {
                for (int node : ALL)
                {
                    if (((String) row[1]).contains("\"price\": " + (10 - Integer.parseInt(((String) row[0]).substring(1))) + ','))
                        assertRows(cluster.get(node).executeInternal("SELECT doc FROM " + table + " WHERE id = '" + row[0] + '\''), row(row[1]));
                }
            }
        }
        finally
        {
            filter.off();
        }
    }

    private void insertLarge(int[] nodes, String id, int price, long timestamp)
    {
        execute(cluster, nodes, "INSERT INTO %s (id, doc) VALUES ('" + id + "', '{\"price\": " + price + ", \"text\": \"" + "x".repeat(300_000) + "\"}') USING TIMESTAMP " + timestamp);
    }

    @Test
    public void testAnswersInTheErrorOfATimeout()
    {
        createTable(cluster, "NONE");
        insert(cluster, ALL, "k0", 0, 10);
        long timeout = cluster.get(1).callOnInstance(() -> DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS));
        cluster.filters().verbs(Verb.SORTED_READ_REQ.id).from(1).to(2, 3).drop();
        try
        {
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setRangeRpcTimeout(2000));
            assertThatThrownBy(() -> ids(cluster, 1, ConsistencyLevel.ALL, 10)).hasMessageContaining("received only 1 responses");
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setRangeRpcTimeout(timeout));
        }
    }

    /**
     * The replicas take longer to list their hits than a read by key may take.
     */
    @Test
    public void testReadsByKeyAfterSlowSearches()
    {
        createTable(cluster, "NONE");
        insert(cluster, nodes(1, 2), "k0", 0, 10);
        insert(cluster, nodes(2, 3), "k1", 1, 10);
        insert(cluster, nodes(1, 3), "k2", 2, 10);
        long timeout = cluster.get(1).callOnInstance(() -> DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MILLISECONDS));
        try
        {
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setReadRpcTimeout(400));
            cluster.forEach(node -> node.runOnInstance(() -> ScanningJsonIndex.delayMillis = 700));
            assertThat(ids(cluster, 1, ConsistencyLevel.ALL, 10)).containsExactly("k0", "k1", "k2");
        }
        finally
        {
            cluster.forEach(node -> node.runOnInstance(() -> ScanningJsonIndex.delayMillis = 0));
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setReadRpcTimeout(timeout));
        }
    }

    /**
     * Rows that stay where they are must be found, each once and in order, while others move around them.
     */
    @Test
    public void testRowsThatMoveMeanwhile() throws Throwable
    {
        createTable(cluster, "BLOCKING", "{}", JsonIndex.class.getName());
        List<String> stable = new ArrayList<>();
        for (int i = 0; i < 40; i++)
        {
            insert(cluster, ALL, "s" + i, 10 * i, 10);
            stable.add("s" + i);
        }
        AtomicBoolean isOver = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        List<Thread> writers = new ArrayList<>();
        AtomicInteger[] writes = { new AtomicInteger(), new AtomicInteger(), new AtomicInteger() };
        for (int i = 1; i <= writes.length; i++)
        {
            int node = i;
            Thread writer = new Thread(() -> {
                Random random = new Random(node);
                while (!isOver.get())
                {
                    String document = "{\"price\": " + random.nextInt(400) + '}';
                    cluster.get(node).coordinator().execute("INSERT INTO " + table + " (id, doc) VALUES (?, ?)", ConsistencyLevel.QUORUM,
                                                            "m" + random.nextInt(30), document);
                    // the document of a stable row changes, but not its place
                    int row = 3 * random.nextInt(13) + node - 1;
                    cluster.get(node).coordinator().execute("INSERT INTO " + table + " (id, doc) VALUES (?, ?)", ConsistencyLevel.QUORUM,
                                                            "s" + row, "{\"price\": " + 10 * row + ", \"n\": " + random.nextInt() + '}');
                    writes[node - 1].incrementAndGet();
                }
            });
            writer.setUncaughtExceptionHandler((thread, e) -> failure.compareAndSet(null, e));
            writer.start();
            writers.add(writer);
        }
        try
        {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            int reads = 0;
            while (reads < 25 || Arrays.stream(writes).anyMatch(count -> count.get() < 40))
            {
                assertThat(System.nanoTime()).as("timed out waiting for concurrent writes and reads").isLessThan(deadline);
                int pageSize = PAGE_SIZES[reads % PAGE_SIZES.length];
                List<String> ids = ids(cluster, 1 + reads % 3, ConsistencyLevel.QUORUM, pageSize);
                if (pageSize == 100)
                    assertThat(new HashSet<>(ids)).hasSameSizeAs(ids);
                ids.removeIf(id -> id.startsWith("m"));
                assertThat(ids).as("pages of %s", pageSize).isEqualTo(stable);
                reads++;
            }
        }
        finally
        {
            isOver.set(true);
            for (Thread writer : writers)
                writer.join(TimeUnit.MINUTES.toMillis(1));
        }
        if (failure.get() != null)
            throw new AssertionError(failure.get());
        for (Thread writer : writers)
            assertThat(writer.isAlive()).as(writer.getName()).isFalse();
        for (AtomicInteger count : writes)
            assertThat(count.get()).isGreaterThanOrEqualTo(40);
    }

    private void insertVector(int[] nodes, String id, String acl, double degrees, long timestamp)
    {
        execute(cluster, nodes, "INSERT INTO %s (id, doc, embedding) VALUES ('" + id + "', '{\"acl\": \"" + acl + "\"}', " + vector(degrees) + ") USING TIMESTAMP " + timestamp);
    }

    private List<String> searchVector(int coordinator, int limit)
    {
        String ofExpression = query(GRANTED).replace("id, doc, note", "id") + " LIMIT " + limit;
        String ofStatement = query("{\"filter\": {\"acl\": \"a\"}}").replace("id, doc, note", "id") + " ORDER BY embedding ANN OF [1, 0] LIMIT " + limit;
        List<String> ids = searchVector(coordinator, ofExpression);
        assertThat(searchVector(coordinator, ofStatement)).isEqualTo(ids);
        return ids;
    }

    private List<String> searchVector(int coordinator, String query)
    {
        List<String> ids = new ArrayList<>();
        for (Object[] row : cluster.get(coordinator).executeInternal(query))
            ids.add((String) row[0]);
        return ids;
    }

    private void assertVectorsFound(int coordinator, String... expected)
    {
        for (int limit : new int[]{ 1, 3, expected.length, 100 })
        {
            List<String> nearest = Arrays.asList(expected).subList(0, Math.min(limit, expected.length));
            assertThat(searchVector(coordinator, limit)).as("node %s, limit %s", coordinator, limit).isEqualTo(nearest);
        }
    }

    /** A search sees the writes of one replica. */
    @Test
    public void testVectorWritesThatAReplicaMissed()
    {
        createVectorTable(cluster, "missed");
        for (int i = 0; i < 12; i++)
            insertVector(ALL, "k" + i, "a", 10 * i, 10);
        insertVector(nodes(1, 2), "new1", "a", 1, 20);
        insertVector(nodes(2, 3), "new2", "a", 2, 20);
        insertVector(nodes(1, 3), "new3", "a", 3, 20);
        // access taken away
        execute(cluster, nodes(1, 2), "UPDATE %s USING TIMESTAMP 20 SET doc = '{\"acl\": \"b\"}' WHERE id = 'k0'");
        execute(cluster, nodes(2, 3), "UPDATE %s USING TIMESTAMP 20 SET doc = '{\"acl\": \"b\"}' WHERE id = 'k1'");
        execute(cluster, nodes(1, 3), "UPDATE %s USING TIMESTAMP 20 SET doc = '{\"acl\": \"b\"}' WHERE id = 'k2'");
        // other vectors, and none
        execute(cluster, nodes(1, 2), "UPDATE %s USING TIMESTAMP 20 SET embedding = " + vector(65) + " WHERE id = 'k3'");
        execute(cluster, nodes(2, 3), "UPDATE %s USING TIMESTAMP 20 SET embedding = " + vector(5) + " WHERE id = 'k10'");
        execute(cluster, nodes(1, 3), "DELETE embedding FROM %s USING TIMESTAMP 20 WHERE id = 'k4'");
        execute(cluster, nodes(1, 2), "DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'k5'");
        for (int i = 0; i < 2; i++)
        {
            assertVectorsFound(1, "new1", "new3", "k1", "k6", "k3", "k7", "k8", "k9", "k10", "k11");
            assertVectorsFound(2, "new1", "new2", "k10", "k2", "k4", "k6", "k3", "k7", "k8", "k9", "k11");
            assertVectorsFound(3, "k0", "new2", "new3", "k10", "k3", "k5", "k6", "k7", "k8", "k9", "k11");
            cluster.forEach(node -> node.flush(KEYSPACE));
        }
    }

    /**
     * The access is taken away after the replicas have found the rows, by a write that one of them misses.
     */
    @Test
    public void testVectorAccessTakenAwayBetweenTwoSearches()
    {
        createVectorTable(cluster, "access");
        for (int i = 0; i < 90; i++)
            insertVector(ALL, "k" + i, "a", i, 10);
        for (int coordinator : ALL)
            assertThat(searchVector(coordinator, 3)).containsExactly("k0", "k1", "k2");

        execute(cluster, nodes(1, 2), "UPDATE %s USING TIMESTAMP 20 SET doc = '{\"acl\": \"b\"}' WHERE id = 'k0'");
        assertThat(searchVector(1, 3)).containsExactly("k1", "k2", "k3");
        assertThat(searchVector(2, 3)).containsExactly("k1", "k2", "k3");
        assertThat(searchVector(3, 3)).containsExactly("k0", "k1", "k2");

        execute(cluster, nodes(2, 3), "UPDATE %s USING TIMESTAMP 20 SET doc = '{\"acl\": \"b\"}' WHERE id = 'k1'");
        assertThat(searchVector(1, 3)).containsExactly("k1", "k2", "k3");
        assertThat(searchVector(2, 3)).containsExactly("k2", "k3", "k4");
        assertThat(searchVector(3, 3)).containsExactly("k0", "k2", "k3");

        execute(cluster, nodes(1, 3), "UPDATE %s USING TIMESTAMP 20 SET doc = '{\"acl\": \"b\"}' WHERE id = 'k2'");
        assertThat(searchVector(1, 3)).containsExactly("k1", "k3", "k4");
        assertThat(searchVector(2, 3)).containsExactly("k2", "k3", "k4");
        assertThat(searchVector(3, 3)).containsExactly("k0", "k3", "k4");
    }

    /** Only the third replica has the second row without the first. */
    @Test
    public void testVectorNextRowWithAWrongScoreInTheIndex()
    {
        for (boolean isFiltered : new boolean[]{ true, false })
        {
            createVectorTable(cluster, isFiltered ? "scores" : "scores_of_all", 3, "dot_product");
            execute(cluster, ALL, "INSERT INTO %s (id, doc, embedding) VALUES ('first', '{\"acl\": \"a\"}', [0, 0.5, 0]) USING TIMESTAMP 10");
            execute(cluster, nodes(2, 3), isFiltered ? "UPDATE %s USING TIMESTAMP 20 SET doc = '{\"acl\": \"b\"}' WHERE id = 'first'"
                                                     : "DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'first'");
            execute(cluster, nodes(1, 3), "INSERT INTO %s (id, doc, embedding) VALUES ('second', '{\"acl\": \"a\"}', [1, 1, 1]) USING TIMESTAMP 20");
            String query = query("{" + (isFiltered ? "\"filter\": {\"acl\": \"a\"}, " : "") + "\"sort\": {\"$vector\": [100000000, -1, -100000000]}}") + " LIMIT 1";
            for (int coordinator : ALL)
            {
                Object[][] rows = cluster.get(coordinator).executeInternal(query);
                assertThat(rows).as("node %s, with filter %s", coordinator, isFiltered).hasNumberOfRows(coordinator == 2 ? 0 : 1);
                if (coordinator == 1)
                {
                    String ann = "SELECT id FROM " + table + " ORDER BY embedding ANN OF [100000000, -1, -100000000] LIMIT 1";
                    assertThat(rows[0][0]).isEqualTo(cluster.get(1).executeInternal(ann)[0][0]);
                }
                if (coordinator == 3)
                    assertThat(rows[0][0]).isEqualTo("second");
            }
        }
    }

    private static void failAfter(int node, int entries)
    {
        cluster.get(node).runOnInstance(() -> ScanningJsonIndex.entriesUntilFailure.set(entries));
    }
}
