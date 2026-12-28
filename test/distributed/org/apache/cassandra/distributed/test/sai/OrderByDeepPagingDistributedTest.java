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

import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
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
        try (WithProperties properties = new WithProperties().set(SAI_ENABLE_DEEP_PAGING, true);
             Cluster cluster = init(Cluster.build(3)
                                           .withConfig(cfg -> cfg.with(Feature.GOSSIP, Feature.NETWORK)
                                                                 .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name()))
                                           .start(), replicationFactor))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int, ck int, price int, PRIMARY KEY (pk, ck))"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(price) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            String insert = withKeyspace("INSERT INTO %s.t (pk, ck, price) VALUES (?, ?, ?)");
            for (int i = 0; i < 2103; i++)
            {
                cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, i % 103, i, i % 3);
                if (i == 1600)
                    cluster.forEach(node -> node.flush(KEYSPACE));
            }
            cluster.coordinator(2).execute(withKeyspace("DELETE FROM %s.t WHERE pk = 0 AND ck = 0"), ConsistencyLevel.ALL);
            cluster.coordinator(2).execute(insert, ConsistencyLevel.ALL, 1, 1, -1);

            Object[][] rows = cluster.coordinator(1).execute(withKeyspace("SELECT token(pk), pk, ck, price FROM %s.t"), ConsistencyLevel.ONE);
            assertEquals(2102, rows.length);
            for (boolean asc : new boolean[]{ true, false })
            {
                Comparator<Object[]> price = Comparator.comparingInt(r -> (int) r[3]);
                Arrays.sort(rows, (asc ? price : price.reversed()).thenComparingLong(r -> (long) r[0])
                                                                 .thenComparingInt(r -> (int) r[1])
                                                                 .thenComparingInt(r -> (int) r[2]));
                String query = withKeyspace("SELECT ck FROM %s.t ORDER BY price " + (asc ? "ASC" : "DESC LIMIT 1500"));
                Iterator<Object[]> actual = cluster.coordinator(asc ? 2 : 3).executeWithPaging(query, ConsistencyLevel.ONE, 50);
                int count = asc ? rows.length : 1500;
                for (int i = 0; i < count; i++)
                {
                    assertTrue(actual.hasNext());
                    assertEquals(rows[i][2], actual.next()[0]);
                }
                assertFalse(actual.hasNext());
            }
            testPrimaryKeyColumns(cluster);
        }
    }

    private void testPrimaryKeyColumns(Cluster cluster) throws Throwable
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t2 (pk int, ck int, price int, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t2(pk) USING 'sai'"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t2(ck) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
        for (int i = 0; i < 200; i++)
        {
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t2 (pk, ck, price) VALUES (?, ?, ?)"), ConsistencyLevel.ALL, i % 13, i / 10, i * 7 % 10);
            if (i == 150)
                cluster.forEach(node -> node.flush(KEYSPACE));
        }

        Object[][] rows = cluster.coordinator(1).execute(withKeyspace("SELECT token(pk), pk, ck, price FROM %s.t2"), ConsistencyLevel.ONE);
        for (boolean asc : new boolean[]{ true, false })
        {
            for (int column : new int[]{ 1, 2 })
            {
                Comparator<Object[]> value = Comparator.comparingInt(r -> (int) r[column]);
                value = asc ? value : value.reversed();
                String orderBy = (column == 1 ? "pk" : "ck") + (asc ? " ASC" : " DESC");

                Comparator<Object[]> clusteringOrder = Comparator.comparingInt(r -> -(int) r[2]);
                Arrays.sort(rows, value.thenComparingLong(r -> (long) r[0]).thenComparing(clusteringOrder));
                assertRows(cluster.coordinator(2).executeWithPaging(withKeyspace("SELECT token(pk), pk, ck, price FROM %s.t2 ORDER BY " + orderBy),
                                                                    ConsistencyLevel.ONE, 7), rows);

                Arrays.sort(rows, value.thenComparingInt(r -> -(int) r[3]).thenComparingLong(r -> (long) r[0]).thenComparing(clusteringOrder));
                assertRows(cluster.coordinator(3).execute(withKeyspace("SELECT token(pk), pk, ck, price FROM %s.t2 ORDER BY " + orderBy + ", price DESC LIMIT 50"),
                                                          ConsistencyLevel.ONE), Arrays.copyOf(rows, 50));
            }
        }
    }
}
