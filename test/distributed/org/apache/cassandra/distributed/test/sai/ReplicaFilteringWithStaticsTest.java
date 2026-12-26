/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.util.Set;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class ReplicaFilteringWithStaticsTest extends TestBaseImpl
{
    private static Cluster CLUSTER;

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        CLUSTER = init(Cluster.build(3).withConfig(config -> config.set("hinted_handoff_enabled", false).with(GOSSIP).with(NETWORK)).start());
    }

    @Test
    public void testRangeTombstoneFromOtherReplica()
    {
        String table = "index_query_range_tombstone";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 boolean, v1 set<int>, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s." + table + "(pk1) USING 'StorageAttachedIndex'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        CLUSTER.disableAutoCompaction(KEYSPACE);

        // node 2 has the stale element, node 1 has the range tombstone and the new row
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1) VALUES (1, 2, false, {1}) USING TIMESTAMP 1"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= false AND ck0 <= false"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 3 SET v1 = v1 + {2, 3, 4} WHERE pk0 = 1 AND pk1 = 2 AND ck0 = false"));

        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk1 = 2 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(false, Set.of(2, 3, 4)));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(false, Set.of(2, 3, 4)));
    }

    @Test
    public void testRangeTombstoneWithinSinglePartition()
    {
        String table = "index_query_single_partition_range_tombstone";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 boolean, v1 set<int>, x int, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        // x, not pk1, is indexed here, so a fully specified partition key can still use the index for
        // row filtering within that one partition, without turning the read into a multi-partition scan.
        CLUSTER.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s." + table + "(x) USING 'StorageAttachedIndex'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        CLUSTER.disableAutoCompaction(KEYSPACE);

        // node 2 has the stale element, node 1 has the range tombstone and the new row
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1, x) VALUES (1, 2, false, {1}, 5) USING TIMESTAMP 1"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= false AND ck0 <= false"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 3 SET v1 = v1 + {2, 3, 4}, x = 5 WHERE pk0 = 1 AND pk1 = 2 AND ck0 = false"));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        // v1 is only selected, and both replicas return the row
        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk0 = 1 AND pk1 = 2 AND x = 5 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(false, Set.of(2, 3, 4)));
    }

    @Test
    public void testRangeTombstoneWithClusteringRangeAndNonKeyColumn()
    {
        String table = "index_query_clustering_range_non_key";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 int, v1 set<int>, x int, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        // x, not pk1, is indexed here, so the fully specified partition key plus clustering range can
        // still use the index for row filtering within that one partition and clustering slice.
        CLUSTER.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s." + table + "(x) USING 'StorageAttachedIndex'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        CLUSTER.disableAutoCompaction(KEYSPACE);

        // node 2 has the stale element, node 1 has the range tombstone and the new row
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1, x) VALUES (1, 2, 3, {1}, 5) USING TIMESTAMP 1"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 3 AND ck0 <= 3"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 3 SET v1 = v1 + {2, 3, 4}, x = 5 WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 3"));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 0 AND ck0 <= 10 AND x = 5 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(3, Set.of(2, 3, 4)));
    }

    @Test
    public void testAdjoiningRangeTombstonesAcrossABoundary()
    {
        String table = "index_query_boundary_markers";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 int, v1 set<int>, x int, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s." + table + "(x) USING 'StorageAttachedIndex'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        CLUSTER.disableAutoCompaction(KEYSPACE);

        // node 2 has a stale element in each of two adjoining ranges deleted on node 1
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1, x) VALUES (1, 2, 2, {1}, 5) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1, x) VALUES (1, 2, 4, {9}, 5) USING TIMESTAMP 1"));

        // the two ranges meet at ck0 = 3
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 1 AND ck0 < 3"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 3 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 3 AND ck0 < 6"));

        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET v1 = v1 + {2, 3, 4}, x = 5 WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 2"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 5 SET v1 = v1 + {5, 6, 7}, x = 5 WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 4"));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        // control: no index involved
        String control = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk0 = 1 AND pk1 = 2");
        assertRows(CLUSTER.coordinator(1).execute(control, ALL), row(2, Set.of(2, 3, 4)), row(4, Set.of(5, 6, 7)));

        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk0 = 1 AND pk1 = 2 AND x = 5 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(2, Set.of(2, 3, 4)), row(4, Set.of(5, 6, 7)));
    }

    @Test
    public void testAdjoiningRangeTombstonesInPartitionRead()
    {
        String table = "index_query_partition_boundary_markers";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 int, s int static, v1 set<int>, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        // the key of the static row on node 1 reads the whole partition, with the boundary marker at ck0 = 3
        CLUSTER.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s." + table + "(pk1) USING 'StorageAttachedIndex'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        CLUSTER.disableAutoCompaction(KEYSPACE);

        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1) VALUES (1, 2, 2, {1}) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1) VALUES (1, 2, 4, {9}) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1) VALUES (1, 2, 7, {8}) USING TIMESTAMP 1"));

        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET s = 1 WHERE pk0 = 1 AND pk1 = 2"));
        // ck0 = 7 is after both ranges
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 1 AND ck0 < 3"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 3 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 3 AND ck0 < 6"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET v1 = v1 + {2, 3, 4} WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 2"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET v1 = v1 + {5, 6, 7} WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 4"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET v1 = v1 + {10} WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 7"));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk1 = 2 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(2, Set.of(2, 3, 4)), row(4, Set.of(5, 6, 7)), row(7, Set.of(8, 10)));
    }

    @Test
    public void testOverlappingRangeTombstonesAcrossABoundary()
    {
        String table = "index_query_overlapping_boundary_markers";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 int, v1 set<int>, x int, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s." + table + "(x) USING 'StorageAttachedIndex'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        CLUSTER.disableAutoCompaction(KEYSPACE);

        // node 2 has a stale element inside the overlap of two ranges deleted on node 1
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1, x) VALUES (1, 2, 4, {1}, 5) USING TIMESTAMP 2"));

        // the two ranges overlap at ck0 in [3, 5)
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 1 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 1 AND ck0 < 5"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 3 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 3 AND ck0 < 8"));

        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET v1 = v1 + {2, 3, 4}, x = 5 WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 4"));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        // node 2's element is newer than the first deletion (1) and older than the second (3)
        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk0 = 1 AND pk1 = 2 AND x = 5 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(4, Set.of(2, 3, 4)));
    }

    @AfterClass
    public static void shutDownCluster()
    {
        if (CLUSTER != null)
            CLUSTER.close();
    }
}
