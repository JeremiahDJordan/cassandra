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
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Sorted reads of replicas that have missed writes.
 */
public class SortedReadTest extends SortedReadTester
{
    private static final int[] ALL = { 1, 2, 3 };
    private static final int[] PAGE_SIZES = { 1, 2, 3, 100 };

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

    @Before
    public void createTable()
    {
        createTable(cluster, "NONE");
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    @Test
    public void testEqualReplicas()
    {
        Integer[] expected = new Integer[200];
        for (int i = 0; i < expected.length; i++)
        {
            insert(ALL, i, expected.length - i, i % 2, 10);
            expected[expected.length - 1 - i] = i;
            if (i == 100)
                cluster.get(2).flush(KEYSPACE);
        }
        for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
        {
            for (int pageSize : new int[]{ 7, 60, 1000 })
                assertThat(keys(cluster, 1, "SELECT * FROM " + table + " ORDER BY v LIMIT 1000", consistency, pageSize)).containsExactly(expected);
        }
        assertThat(requestsByKey()).isZero();
    }

    @Test
    public void testMissedDeletions()
    {
        for (int i = 0; i < 9; i++)
            insert(ALL, i, i, 0, 10);
        execute(nodes(1, 2), "DELETE FROM %s USING TIMESTAMP 20 WHERE k = 0");
        execute(nodes(2, 3), "DELETE FROM %s USING TIMESTAMP 20 WHERE k = 3 AND c = 3");
        execute(nodes(1, 3), "DELETE v FROM %s USING TIMESTAMP 20 WHERE k = 8 AND c = 8");
        execute(nodes(1, 2), "DELETE FROM %s USING TIMESTAMP 20 WHERE k = 5 AND c > 0");
        assertKeys("ORDER BY v", 1, 2, 4, 6, 7);
        assertKeys("WHERE x = 0 ORDER BY v DESC", 7, 6, 4, 2, 1);
    }

    @Test
    public void testMissedMoves()
    {
        for (int i = 0; i < 6; i++)
            insert(ALL, i, 10 * i, 0, 10);
        // to the end, to the start, and out of the filter
        insert(nodes(1, 2), 1, 100, 0, 20);
        insert(nodes(2, 3), 4, -1, 0, 20);
        insert(nodes(1, 3), 3, 30, 1, 20);
        assertKeys("ORDER BY v", 4, 0, 2, 3, 5, 1);
        assertKeys("WHERE x = 0 ORDER BY v", 4, 0, 2, 5, 1);
        assertKeys("WHERE x = 0 ORDER BY v DESC", 1, 5, 2, 0, 4);
    }

    @Test
    public void testOtherColumnThatDiffers()
    {
        for (int i = 0; i < 4; i++)
            insert(ALL, i, i, 0, 10);
        execute(nodes(2, 3), "UPDATE %s USING TIMESTAMP 20 SET note = 'new' WHERE k = 1 AND c = 1");
        execute(nodes(1, 3), "UPDATE %s USING TIMESTAMP 20 SET note = 'new' WHERE k = 2 AND c = 2");
        for (int coordinator : ALL)
            assertThat(read(cluster, coordinator, "SELECT * FROM " + table + " ORDER BY v LIMIT 10", ConsistencyLevel.QUORUM, 10, false))
            .containsExactly("0 null", "1 new", "2 new", "3 null");
    }

    @Test
    public void testNamedPartition()
    {
        insert(ALL, 2, 0, 0, 10);
        for (int i = 0; i < 12; i++)
            execute(ALL, "INSERT INTO %s (k, c, v, note) VALUES (1, " + i + ", " + -i + ", 'c" + i + "') USING TIMESTAMP 10");
        execute(nodes(1, 2), "DELETE FROM %s USING TIMESTAMP 20 WHERE k = 1 AND c = 3");
        execute(nodes(2, 3), "UPDATE %s USING TIMESTAMP 20 SET v = 1 WHERE k = 1 AND c = 9");
        String query = "SELECT * FROM " + table + " WHERE k = 1 ORDER BY v LIMIT 100";
        for (int coordinator : ALL)
        {
            for (int pageSize : PAGE_SIZES)
                assertThat(read(cluster, coordinator, query, ConsistencyLevel.QUORUM, pageSize, false))
                .containsExactly("1 c11", "1 c10", "1 c8", "1 c7", "1 c6", "1 c5", "1 c4", "1 c2", "1 c1", "1 c0", "1 c9");
        }
    }

    @Test
    public void testExpiredRow() throws InterruptedException
    {
        for (int i = 0; i < 4; i++)
            insert(ALL, i, i, 0, 10);
        execute(nodes(1, 2), "UPDATE %s USING TIMESTAMP 20 AND TTL 1 SET v = 9 WHERE k = 1 AND c = 1");
        TimeUnit.MILLISECONDS.sleep(2100);
        assertKeys("ORDER BY v", 0, 2, 3);
    }

    /**
     * The first 40 rows of its list are deleted, which the node doesn't know. So it is asked for 40 more.
     */
    @Test
    public void testSizeOfSecondRequest()
    {
        for (int i = 0; i < 200; i++)
            insert(ALL, i, i, 0, 10);
        for (int i = 0; i < 40; i++)
            execute(nodes(2, 3), "DELETE FROM %s USING TIMESTAMP 20 WHERE k = " + i + " AND c = " + i);
        recordRequestsForHits(cluster, 1);
        assertThat(keys(cluster, 3, "SELECT * FROM " + table + " ORDER BY v LIMIT 1000", ConsistencyLevel.ALL, 100)).hasSize(160).startsWith(40).endsWith(199);
        assertThat(requestedHits(cluster, 1)).startsWith(100, 40);
    }

    @Test
    public void testReadRepair()
    {
        createTable(cluster, "BLOCKING");
        for (int i = 0; i < 3; i++)
            insert(ALL, i, i, 0, 10);
        insert(nodes(1), 1, 7, 0, 20);
        assertThat(keys(cluster, 1, "SELECT * FROM " + table + " ORDER BY v LIMIT 10", ConsistencyLevel.ALL, 10)).containsExactly(0, 2, 1);
        for (int node : ALL)
            assertThat(cluster.get(node).executeInternal("SELECT v FROM " + table + " WHERE k = 1")).isEqualTo(new Object[][]{ { 7 } });
    }

    @Test
    public void testRowsThatDoNotFit()
    {
        String note = "x".repeat(1_000_000);
        for (int i = 0; i < 20; i++)
        {
            insert(ALL, i, i, 0, 10);
            execute(ALL, "UPDATE %s USING TIMESTAMP 10 SET note = '" + note + "' WHERE k = " + i + " AND c = " + i);
        }
        Integer[] expected = new Integer[20];
        Arrays.setAll(expected, i -> i);
        for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
        {
            for (int coordinator : ALL)
                assertThat(keys(cluster, coordinator, "SELECT * FROM " + table + " ORDER BY v LIMIT 20", consistency, 20)).containsExactly(expected);
        }
        assertThat(requestsByKey()).isPositive();
    }

    @Test
    public void testMoreDifferencesThanTheLimit()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SORTED_READS_MAX_READS_OF_DIFFERENCES, 1))
        {
            Integer[] expected = new Integer[20];
            for (int i = 0; i < expected.length; i++)
            {
                insert(nodes(1, 2), i, i, 0, 10);
                expected[i] = i;
            }
            // the first two replicas are the same
            String query = "SELECT * FROM " + table + " ORDER BY v LIMIT 20";
            for (int coordinator : ALL)
            {
                assertThat(keys(cluster, coordinator, query, ConsistencyLevel.QUORUM, 10)).containsExactly(expected);
                assertThatThrownBy(() -> keys(cluster, coordinator, query, ConsistencyLevel.ALL, 10)).hasStackTraceContaining("differ in too many rows");
            }
        }
    }

    @Test
    public void testFailedReplica()
    {
        for (int i = 0; i < 30; i++)
            insert(ALL, i, i, 0, 10);
        Integer[] expected = new Integer[30];
        Arrays.setAll(expected, i -> i);
        failSortedReads(cluster, 2, true);
        try
        {
            for (int pageSize : new int[]{ 7, 100 })
                assertThat(keys(cluster, 1, "SELECT * FROM " + table + " ORDER BY v LIMIT 100", ConsistencyLevel.QUORUM, pageSize)).containsExactly(expected);
            assertThatThrownBy(() -> keys(cluster, 1, "SELECT * FROM " + table + " ORDER BY v LIMIT 100", ConsistencyLevel.ALL, 100))
            .hasStackTraceContaining("Operation failed");
        }
        finally
        {
            failSortedReads(cluster, 2, false);
        }
    }

    /**
     * The node is told to stop as another one has failed. That it doesn't answer then isn't a timeout.
     */
    @Test
    public void testLatencyOfStoppedNode()
    {
        for (int i = 0; i < 10; i++)
            insert(ALL, i, i, 0, 10);
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setRangeRpcTimeout(2000));
        delaySortedReads(cluster, 3, 300);
        failSortedReads(cluster, 2, true);
        try
        {
            recordLatencies(cluster, 1, 3);
            assertThatThrownBy(() -> keys(cluster, 1, "SELECT * FROM " + table + " ORDER BY v LIMIT 100", ConsistencyLevel.ALL, 100))
            .hasStackTraceContaining("Operation failed");
            // expired requests are looked for each second
            Uninterruptibles.sleepUninterruptibly(4, TimeUnit.SECONDS);
            assertThat(latencies(cluster, 1)).allMatch(latency -> latency < 2000);
        }
        finally
        {
            failSortedReads(cluster, 2, false);
            failSortedReads(cluster, 3, false);
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setRangeRpcTimeout(10_000));
        }
    }

    /**
     * Every pair of replicas gives these rows, whichever two a coordinator asks.
     */
    private void assertKeys(String clauses, Integer... expected)
    {
        String query = "SELECT * FROM " + table + ' ' + clauses + " LIMIT 100";
        for (int coordinator : ALL)
        {
            for (int pageSize : PAGE_SIZES)
            {
                for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
                    assertThat(keys(cluster, coordinator, query, consistency, pageSize)).as("%s: node %s, %s, pages of %s", clauses, coordinator, consistency, pageSize)
                                                                                         .containsExactly(expected);
            }
        }
    }

    /**
     * @return how many requests for rows by their keys all nodes have run
     */
    private long requestsByKey()
    {
        String name = table.substring(KEYSPACE.length() + 1);
        long requests = 0;
        for (int node : ALL)
            requests += cluster.get(node).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(name).metric.readRequests.getCount());
        return requests;
    }

    private static int[] nodes(int... nodes)
    {
        return nodes;
    }

    private void insert(int[] nodes, int key, int v, int x, long timestamp)
    {
        execute(nodes, "INSERT INTO %s (k, c, v, x) VALUES (" + key + ", " + key + ", " + v + ", " + x + ") USING TIMESTAMP " + timestamp);
    }

    private void execute(int[] nodes, String statement)
    {
        for (int node : nodes)
            cluster.get(node).executeInternal(String.format(statement, table));
    }
}
