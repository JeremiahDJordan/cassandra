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
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.net.Verb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Sorted reads of named partitions while a node is slow, with the options of {@code speculative_retry}.
 */
public class SortedReadRetryTest extends SortedReadTester
{
    private static final int PARTITIONS = 11;

    private static Cluster cluster;

    @BeforeClass
    public static void startCluster() throws IOException
    {
        cluster = init(start(4), 3);
    }

    @AfterClass
    public static void stopCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @Before
    public void createRows()
    {
        cluster.filters().reset();
        createTable(cluster, "NONE");
        for (int i = 0; i < 100; i++)
            cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, v, x) VALUES (?, ?, ?, 0)", ConsistencyLevel.ALL, i % PARTITIONS, i, i);
    }

    private void setRetry(String option)
    {
        cluster.schemaChange("ALTER TABLE " + table + " WITH speculative_retry = '" + option + '\'');
        String name = table.substring(table.indexOf('.') + 1);
        cluster.forEach(node -> node.runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(name).updateSpeculationThreshold()));
    }

    private Object[][] read(int key, ConsistencyLevel level)
    {
        return cluster.coordinator(1).execute("SELECT v FROM " + table + " WHERE k = " + key + " ORDER BY v LIMIT 5", level);
    }

    /**
     * Some of the partitions have a replica on each of the nodes.
     */
    private void assertRows(ConsistencyLevel level)
    {
        for (int key = 0; key < PARTITIONS; key++)
        {
            Object[][] expected = new Object[5][];
            for (int i = 0; i < expected.length; i++)
                expected[i] = new Object[]{ key + i * PARTITIONS };
            assertThat(read(key, level)).as("partition %s, %s", key, level).isDeepEqualTo(expected);
        }
    }

    /**
     * @return how many of the partitions can't be read in time
     */
    private int timeouts(ConsistencyLevel level)
    {
        int timeouts = 0;
        for (int key = 0; key < PARTITIONS; key++)
        {
            try
            {
                read(key, level);
            }
            catch (RuntimeException e)
            {
                assertThat(e).hasStackTraceContaining("timed out");
                timeouts++;
            }
        }
        return timeouts;
    }

    @Test
    public void testSilentNode()
    {
        cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setReadRpcTimeout(1000)));
        IMessageFilters.Filter silent = cluster.filters().outbound().verbs(Verb.SORTED_READ_RSP.id).from(2).drop();
        try
        {
            for (String option : new String[]{ "100ms", "ALWAYS" })
            {
                setRetry(option);
                assertRows(ConsistencyLevel.ONE);
                assertRows(ConsistencyLevel.QUORUM);
            }
            // no replica is left for the partitions of the node
            assertThat(timeouts(ConsistencyLevel.ALL)).isBetween(1, PARTITIONS - 1);
            setRetry("NEVER");
            assertThat(timeouts(ConsistencyLevel.QUORUM)).isPositive();
        }
        finally
        {
            silent.off();
            cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setReadRpcTimeout(10_000)));
        }
        assertRows(ConsistencyLevel.ALL);
    }

    /**
     * The node gives its hits but no rows by key, which are needed as its rows differ from those of the coordinator. Another
     * one stands in, which was asked before because of the option and wasn't needed.
     */
    @Test
    public void testNodeThatFailsLater()
    {
        setRetry("ALWAYS");
        for (int i = 0; i < 100; i++)
            cluster.get(1).executeInternal("UPDATE " + table + " SET x = 1 WHERE k = " + i % PARTITIONS + " AND c = " + i);
        failSortedReads(cluster, 2, true, true);
        try
        {
            assertRows(ConsistencyLevel.QUORUM);
        }
        finally
        {
            failSortedReads(cluster, 2, false);
        }
    }

    /**
     * The coordinator has the rows before the slow node answers, but still learns how slow it is.
     */
    @Test
    public void testLatencyOfSlowNode()
    {
        setRetry("100ms");
        cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setReadRpcTimeout(1000)));
        IMessageFilters.Filter silent = cluster.filters().outbound().verbs(Verb.SORTED_READ_RSP.id).from(2).drop();
        try
        {
            recordLatencies(cluster, 1, 2);
            assertRows(ConsistencyLevel.QUORUM);
            await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertThat(latencies(cluster, 1)).anyMatch(latency -> latency >= 900));
        }
        finally
        {
            silent.off();
            cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setReadRpcTimeout(10_000)));
        }
    }

    /**
     * Each 1,000 rows are a read of their own, which all together take longer than a node may take for one.
     */
    @Test
    public void testSeveralReadsOfARequest()
    {
        setRetry("1500ms");
        for (int i = 0; i < 2500; i++)
            cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, v, x) VALUES (0, ?, ?, 0)", ConsistencyLevel.ALL, i, i);
        for (int node = 2; node <= 4; node++)
            delaySortedReads(cluster, node, 600);
        try
        {
            String name = table.substring(KEYSPACE.length() + 1);
            assertThat(cluster.coordinator(1).execute("SELECT v FROM " + table + " WHERE k = 0 ORDER BY v LIMIT 2500", ConsistencyLevel.QUORUM).length).isEqualTo(2500);
            assertThat(cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(name).metric.speculativeRetries.getCount())).isZero();
        }
        finally
        {
            for (int node = 2; node <= 4; node++)
                failSortedReads(cluster, node, false);
        }
    }

    /**
     * The spare node sends the rows with its hits, as the silent one would have, so they aren't read by key.
     */
    @Test
    public void testSpareNodeSendsRows()
    {
        setRetry("100ms");
        IMessageFilters.Filter silent = cluster.filters().outbound().verbs(Verb.SORTED_READ_RSP.id).from(2).drop();
        int retried = 0;
        // the nodes take turns at being the first one
        for (int i = 0; i < 20 * PARTITIONS && retried < 3; i++)
        {
            int key = i % PARTITIONS;
            List<Integer> asked = new CopyOnWriteArrayList<>();
            IMessageFilters.Filter record = cluster.filters().outbound().verbs(Verb.SORTED_READ_REQ.id).from(1).messagesMatching((from, to, message) -> {
                asked.add(to);
                return false;
            }).drop();
            assertThat(read(key, ConsistencyLevel.ONE).length).isEqualTo(5);
            record.off();
            if (!asked.contains(2))
                continue;
            assertThat(asked).as("partition %s", key).hasSize(2);
            retried++;
        }
        silent.off();
        assertThat(retried).isPositive();
    }

    /**
     * A large page needs several reads. A coordinator without the partition can ask each of its replicas.
     */
    @Test
    public void testLargePageWhileReplicasDiffer()
    {
        setRetry("NEVER");
        int rows = 5500;
        for (int start = 0; start < rows; start += 500)
        {
            StringBuilder batch = new StringBuilder("BEGIN UNLOGGED BATCH ");
            for (int c = start; c < start + 500; c++)
                batch.append("INSERT INTO ").append(table).append(" (k, c, v) VALUES (1000, ").append(c).append(", ").append(c).append("); ");
            cluster.coordinator(1).execute(batch + "APPLY BATCH", ConsistencyLevel.ALL);
        }
        for (int node = 1; node <= 4; node++)
        {
            for (int c = 0; c < 100; c++)
                cluster.get(node).executeInternal("UPDATE " + table + " SET v = ? WHERE k = 1000 AND c = ?", (c * 53 + node * 1300) % rows, c);
        }
        for (int coordinator = 1; coordinator <= 4; coordinator++)
        {
            Object[][] found = cluster.coordinator(coordinator).execute("SELECT c FROM " + table + " WHERE k = 1000 ORDER BY v LIMIT 6000", ConsistencyLevel.ONE);
            assertThat(found.length).as("coordinator %s", coordinator).isEqualTo(rows);
            assertThat(Arrays.stream(found).map(row -> row[0]).distinct().count()).as("coordinator %s", coordinator).isEqualTo(rows);
        }
    }

    /**
     * The node that was asked first answers late, and the spare one not at all.
     */
    @Test
    public void testSlowNodeThatIsFirst()
    {
        setRetry("100ms");
        for (int key = 0; key < PARTITIONS; key++)
        {
            String query = "SELECT c FROM " + table + " WHERE k = " + key + " ORDER BY v LIMIT 5";
            Object[][] rows = cluster.coordinator(1).execute(query, ConsistencyLevel.ALL);
            assertThat(rows.length).isEqualTo(5);
            List<Integer> asked = new CopyOnWriteArrayList<>();
            IMessageFilters.Filter requests = cluster.filters().outbound().verbs(Verb.SORTED_READ_REQ.id).from(1).messagesMatching((from, to, message) -> {
                asked.add(to);
                return false;
            }).drop();
            IMessageFilters.Filter answers = cluster.filters().outbound().verbs(Verb.SORTED_READ_RSP.id).messagesMatching((from, to, message) -> {
                if (from != asked.get(0))
                    return true;
                Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
                return false;
            }).drop();
            assertThat(cluster.coordinator(1).execute(query, ConsistencyLevel.ONE)).as("partition %s", key).isDeepEqualTo(rows);
            requests.off();
            answers.off();
        }
    }
}
