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
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.function.Predicate;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class OrderByDeepPagingDistributedTest extends TestBaseImpl
{
    @Test
    public void testPagingAcrossReplicas() throws Throwable
    {
        testPaging(1);
    }

    @Test
    public void testPagingReplicatedTable() throws Throwable
    {
        testPaging(3);
    }

    private void testPaging(int replicationFactor) throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(cfg -> cfg.with(Feature.GOSSIP, Feature.NETWORK)
                                                                 .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name()))
                                           .start(), replicationFactor))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int, ck int, price int, dept text, PRIMARY KEY (pk, ck))"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(price) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(dept) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            String insert = withKeyspace("INSERT INTO %s.t (pk, ck, price, dept) VALUES (?, ?, ?, ?)");
            for (int i = 0; i < 2103; i++)
            {
                cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, i % 103, i, i % 3, i % 2 == 0 ? "a" : "b");
                if (i == 1600)
                    cluster.forEach(node -> node.flush(KEYSPACE));
            }
            cluster.coordinator(2).execute(withKeyspace("DELETE FROM %s.t WHERE pk = 0 AND ck = 0"), ConsistencyLevel.ALL);
            cluster.coordinator(2).execute(insert, ConsistencyLevel.ALL, 1, 1, -1, "b");

            Object[][] rows = cluster.coordinator(1).execute(withKeyspace("SELECT token(pk), pk, ck, price, dept FROM %s.t"), ConsistencyLevel.ONE);
            assertEquals(2102, rows.length);
            for (boolean asc : new boolean[]{ true, false })
            {
                Comparator<Object[]> price = Comparator.comparingInt(r -> (int) r[3]);
                Arrays.sort(rows, (asc ? price : price.reversed()).thenComparingLong(r -> (long) r[0])
                                                                 .thenComparingInt(r -> (int) r[1])
                                                                 .thenComparingInt(r -> (int) r[2]));
                assertPages(cluster, rows, "ORDER BY price", asc);
                Object[][] equalPrice = filter(rows, r -> r[3].equals(2));
                assertPages(cluster, equalPrice, "WHERE price = 2 ORDER BY price", asc);
                Object[][] equalPriceAndDept = filter(equalPrice, r -> r[4].equals("a"));
                assertPages(cluster, equalPriceAndDept, "WHERE price = 2 AND dept = 'a' ORDER BY price", asc);
                assertPages(cluster, equalPriceAndDept, "WHERE price = 2 AND dept = 'a' ORDER BY dept", asc);
            }
        }
    }

    /**
     * Most rows of the order are in partitions that have enough, and no replica has all deletions.
     */
    @Test
    public void testPerPartitionLimit() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(cfg -> cfg.with(Feature.GOSSIP, Feature.NETWORK)
                                                                 .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name()))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.p (pk int, ck int, price int, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.p(price) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            for (int i = 0; i < 600; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.p (pk, ck, price) VALUES (?, ?, ?)"), ConsistencyLevel.ALL, i < 500 ? i % 2 : i % 7, i, i);
            // each of the first 20 rows is deleted on two of the three nodes
            for (int i = 0; i < 20; i++)
            {
                for (int node = 1; node <= 3; node++)
                {
                    if (node != i % 3 + 1)
                        cluster.get(node).executeInternal(withKeyspace("DELETE FROM %s.p WHERE pk = ? AND ck = ?"), i % 2, i);
                }
            }

            for (int limit : new int[]{ 1, 3 })
            {
                List<Integer> expected = new ArrayList<>();
                int[] rows = new int[7];
                for (int i = 20; i < 600; i++)
                {
                    if (rows[i < 500 ? i % 2 : i % 7]++ < limit)
                        expected.add(i);
                }
                for (int rowLimit : new int[]{ 5, 100 })
                {
                    String query = withKeyspace("SELECT ck FROM %s.p ORDER BY price PER PARTITION LIMIT " + limit + " LIMIT " + rowLimit);
                    List<Integer> found = new ArrayList<>();
                    for (Object[] row : cluster.coordinator(2).execute(query, ConsistencyLevel.QUORUM))
                        found.add((Integer) row[0]);
                    assertEquals(query, expected.subList(0, Math.min(rowLimit, expected.size())), found);
                }
            }
        }
    }

    private static Object[][] filter(Object[][] rows, Predicate<Object[]> predicate)
    {
        return Arrays.stream(rows).filter(predicate).toArray(Object[][]::new);
    }

    private static void assertPages(Cluster cluster, Object[][] rows, String clauses, boolean asc)
    {
        String query = withKeyspace("SELECT ck FROM %s.t " + clauses + (asc ? " ASC" : " DESC LIMIT 1500"));
        for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
            assertPages(cluster, rows, query, asc, level);
    }

    private static void assertPages(Cluster cluster, Object[][] rows, String query, boolean asc, ConsistencyLevel level)
    {
        Iterator<Object[]> actual = cluster.coordinator(asc ? 2 : 3).executeWithPaging(query, level, 50);
        int count = asc ? rows.length : Math.min(rows.length, 1500);
        for (int i = 0; i < count; i++)
        {
            assertTrue(query, actual.hasNext());
            assertEquals(query, rows[i][2], actual.next()[0]);
        }
        assertFalse(query, actual.hasNext());
    }
}
