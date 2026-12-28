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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;

/**
 * Tests ORDER BY on several columns when the rows with the same value of the first column are on several replicas.
 */
public class MultiColumnOrderByDistributedTest extends TestBaseImpl
{
    @BeforeClass
    public static void initClient()
    {
        DatabaseDescriptor.clientInitialization();
    }

    @Test
    public void testOneReplica() throws Throwable
    {
        testTiesAcrossReplicas(1);
    }

    @Test
    public void testSeveralReplicas() throws Throwable
    {
        testTiesAcrossReplicas(2);
    }

    private void testTiesAcrossReplicas(int rf) throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.set("storage_compatibility_mode", "NONE")
                                                                       .set("trie_read_path_enabled", true)
                                                                       .with(GOSSIP).with(NETWORK))
                                           .start(), rf))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, s int static, a int, b int, e int, PRIMARY KEY (k, c))"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(a) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(e) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

            // the rows of each value of a are in all the partitions, and the best ones by b are the last ones of theirs
            List<Object[]> rows = new ArrayList<>();
            for (int k = 0; k < 12; k++)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, s) VALUES (?, ?)"), ConsistencyLevel.ALL, k, k % 4);
                for (int c = 0; c < 8; c++)
                {
                    Integer b = c == 3 ? null : 1000 - 100 * c - k;
                    cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, a, e) VALUES (?, ?, ?, ?)"),
                                                   ConsistencyLevel.ALL, k, c, c % 2, c % 3);
                    if (b != null)
                        cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t SET b = ? WHERE k = ? AND c = ?"),
                                                       ConsistencyLevel.ALL, b, k, c);
                    rows.add(row(k, c, k % 4, c % 2, b, c % 3));
                }
            }

            List<Object[]> matching = new ArrayList<>(rows);
            matching.removeIf(row -> !row[5].equals(1));

            for (boolean flush : new boolean[]{ false, true })
            {
                if (flush)
                    cluster.forEach(node -> node.flush(KEYSPACE));

                // k and c make the expected order total
                assertSorted(cluster, rows, "", "a, b, k, c", byColumn(3, true), byColumn(4, true), byColumn(0, true), byColumn(1, true));
                assertSorted(cluster, rows, "", "a DESC, b DESC NULLS FIRST, k DESC",
                             byColumn(3, false),
                             Comparator.comparing(row -> (Integer) row[4], Comparator.nullsFirst(Comparator.reverseOrder())),
                             byColumn(0, false));
                assertSorted(cluster, rows, "", "a, s DESC, c DESC, k", byColumn(3, true), byColumn(2, false), byColumn(1, false), byColumn(0, true));
                assertSorted(cluster, matching, "WHERE e = 1 ", "a DESC, b, k", byColumn(3, false), byColumn(4, true), byColumn(0, true));
            }
        }
    }

    /**
     * Every partition has rows that tie on all the columns, which then come in primary key order.
     */
    @Test
    public void testPrimaryKeyOrderAndPartitionLimitsAndFacets() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.set("storage_compatibility_mode", "NONE")
                                                                       .with(GOSSIP, NETWORK, NATIVE_PROTOCOL))
                                           .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, a int, b int, d int, brand text, PRIMARY KEY (k, c))"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(a) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(brand) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

            int partitions = 12;
            for (int k = 0; k < partitions; k++)
                for (int c = 0; c < 3; c++)
                    cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, a, b, d, brand) VALUES (?, ?, 1, ?, ?, ?)"),
                                                   ConsistencyLevel.ALL, k, c, c == 0 ? 2 : 1, 100 * c + k, c == 0 ? "x" : "y");

            // by b, the rows with c = 1 and c = 2 tie in all the partitions, before those with c = 0
            Object[][] keys = cluster.coordinator(1).execute(withKeyspace("SELECT DISTINCT k FROM %s.t"), ConsistencyLevel.ALL);
            assertEquals(partitions, keys.length);
            List<Object[]> byKey = new ArrayList<>();
            for (Object[] key : keys)
            {
                byKey.add(row(key[0], 1));
                byKey.add(row(key[0], 2));
            }
            List<Object[]> firstByKey = new ArrayList<>();
            for (Object[] key : keys)
            {
                byKey.add(row(key[0], 0));
                firstByKey.add(row(key[0], 1));
            }

            // by d, the best rows of each partition are its last ones
            List<Object[]> byValue = new ArrayList<>();
            for (int c = 2; c >= 0; c--)
                for (int k = partitions - 1; k >= 0; k--)
                    byValue.add(row(k, c));

            for (boolean flush : new boolean[]{ false, true })
            {
                if (flush)
                    cluster.forEach(node -> node.flush(KEYSPACE));

                for (String where : new String[]{ "", "WHERE a = 1 " })
                {
                    assertFirstRows(cluster, where + "ORDER BY a, b", byKey);
                    assertFirstRows(cluster, where + "ORDER BY a, b PER PARTITION LIMIT 1", firstByKey);
                    assertFirstRows(cluster, where + "ORDER BY a, d DESC PER PARTITION LIMIT 1", byValue.subList(0, partitions));
                    assertFirstRows(cluster, where + "ORDER BY a, d DESC PER PARTITION LIMIT 2", byValue.subList(0, 2 * partitions));
                }
                assertFacets(cluster, byValue.subList(0, 7));
            }
        }
    }

    private static void assertFirstRows(Cluster cluster, String query, List<Object[]> rows)
    {
        for (int node = 1; node <= cluster.size(); node++)
            for (int limit : new int[]{ 1, 5, 8, 17, 1000 })
                assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT k, c FROM %s.t " + query + " LIMIT " + limit), ConsistencyLevel.ONE),
                           rows.subList(0, Math.min(limit, rows.size())).toArray(new Object[0][]));
    }

    /**
     * The facets count all the rows that match, not only the ones that the ordering returns.
     */
    private static void assertFacets(Cluster cluster, List<Object[]> rows) throws Throwable
    {
        for (int node = 1; node <= cluster.size(); node++)
        {
            try (SimpleClient client = SimpleClient.builder("127.0.0." + node, 9042).protocolVersion(ProtocolVersion.V5).build())
            {
                client.connect(false);
                String query = "SELECT k, c FROM %s.t WHERE a = 1 ORDER BY a, d DESC LIMIT " + rows.size() + " FACET BY brand";
                ResultMessage<?> response = client.execute(withKeyspace(query), org.apache.cassandra.db.ConsistencyLevel.ONE);
                List<Object[]> returned = new ArrayList<>();
                for (List<ByteBuffer> row : ((ResultMessage.Rows) response).result.rows)
                    returned.add(row(Int32Type.instance.compose(row.get(0)), Int32Type.instance.compose(row.get(1))));
                assertRows(returned.toArray(new Object[0][]), rows.toArray(new Object[0][]));
                assertEquals("{\"brand\": [{\"value\": \"y\", \"count\": 24}, {\"value\": \"x\", \"count\": 12}]}",
                             ByteBufferUtil.string(response.getCustomPayload().get("facets")));
            }
        }
    }

    private static Comparator<Object[]> byColumn(int column, boolean ascending)
    {
        Comparator<Integer> values = ascending ? Comparator.naturalOrder() : Comparator.reverseOrder();
        return Comparator.comparing(row -> (Integer) row[column], Comparator.nullsLast(values));
    }

    @SafeVarargs
    private static void assertSorted(Cluster cluster, List<Object[]> rows, String where, String orderBy, Comparator<Object[]>... comparators)
    {
        List<Object[]> sorted = new ArrayList<>(rows);
        for (int i = comparators.length - 1; i >= 0; i--)
            sorted.sort(comparators[i]);

        for (int node = 1; node <= cluster.size(); node++)
        {
            for (int limit : new int[]{ 1, 5, 13, 40, 1000 })
            {
                String query = "SELECT k, c, s, a, b, e FROM %s.t " + where + "ORDER BY " + orderBy + " LIMIT " + limit;
                assertRows(cluster.coordinator(node).execute(withKeyspace(query), ConsistencyLevel.ONE),
                           sorted.subList(0, Math.min(limit, sorted.size())).toArray(new Object[0][]));
            }
        }
    }
}
