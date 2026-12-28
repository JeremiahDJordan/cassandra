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
import java.util.List;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class PartitionKeyQueriesDistributedTest extends TestBaseImpl
{
    @Test
    public void testPartitionKeyReads() throws Throwable
    {
        try (Cluster cluster = Cluster.build(3)
                                      .withConfig(config -> SAIUtil.withNonStrictReplicaFiltering(config, true)
                                                                   .set("memtable", Map.of("configurations", Map.of("default", Map.of("class_name", "TrieMemtable"))))
                                                                   .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                                   .set("trie_read_path_enabled", true)
                                                                   .with(GOSSIP).with(NETWORK))
                                      .start())
        {
            for (int rf : new int[]{ 3, 1 })
                testQueries(cluster, rf);
            testDivergedReplicas(cluster);
        }
    }

    private void testQueries(Cluster cluster, int rf) throws Throwable
    {
        String keyspace = KEYSPACE + rf;
        String table = keyspace + ".t";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + rf + "}");
        cluster.schemaChange("CREATE TABLE " + table + " (pk int, ck int, status text, n int, PRIMARY KEY (pk, ck))");
        cluster.schemaChange("CREATE INDEX ON " + table + "(pk) USING 'sai'");
        cluster.schemaChange("CREATE INDEX ON " + table + "(status) USING 'sai'");
        cluster.schemaChange("CREATE INDEX ON " + table + "(n) USING 'sai'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);

        String insert = "INSERT INTO " + table + " (pk, ck, status, n) VALUES (?, ?, ?, ?)";
        cluster.coordinator(1).execute(insert, ALL, 1, 1, "closed", 1);
        cluster.coordinator(2).execute(insert, ALL, 1, 2, "open", 2);
        cluster.coordinator(3).execute(insert, ALL, 2, 3, "open", 1);
        cluster.coordinator(1).execute(insert, ALL, 3, 4, "closed", 2);
        String select = "SELECT pk, ck FROM " + table + " WHERE ";
        String disjunction = select + "pk = 1 OR status = 'open'";
        String in = select + "pk IN (1, 2, 3) AND status = 'open'";
        beforeAndAfterFlush(cluster, keyspace, () -> {
            ICoordinator coordinator = cluster.coordinator(2);
            assertRows(coordinator.execute(select + "pk > 1 AND pk < 3", QUORUM), row(2, 3));
            assertRows(coordinator.executeWithPaging(disjunction, QUORUM, 1), row(1, 1), row(1, 2), row(2, 3));
            assertRows(coordinator.executeWithPaging(in, QUORUM, 1), row(1, 2), row(2, 3));
            assertRows(coordinator.execute(in + " AND n = 1", QUORUM), row(2, 3));
            assertRows(coordinator.execute(in + " AND n = 1 AND token(pk) = token(2)", QUORUM), row(2, 3));
            ByteBuffer singleKey = ListType.getInstance(Int32Type.instance, false).decompose(List.of(2));
            assertRows(coordinator.execute(select + "pk IN ? AND status = 'open' AND n = 1", QUORUM, singleKey), row(2, 3));
        });

        cluster.coordinator(3).execute("UPDATE " + table + " SET status = 'closed' WHERE pk = 2 AND ck = 3", QUORUM);
        cluster.coordinator(2).execute("DELETE FROM " + table + " WHERE pk = 1 AND ck = 1", QUORUM);
        cluster.coordinator(1).execute("DELETE FROM " + table + " WHERE pk = 3", QUORUM);
        for (int node = 1; node <= cluster.size(); node++)
        {
            ICoordinator coordinator = cluster.coordinator(node);
            assertRows(coordinator.execute(select + "pk != 2", QUORUM), row(1, 2));
            assertRows(coordinator.execute(disjunction, QUORUM), row(1, 2));
            assertRows(coordinator.executeWithPaging(in, QUORUM, 1), row(1, 2));
        }
    }

    /** The replicas hold different versions of the rows, and only the reconciled rows are filtered. */
    private void testDivergedReplicas(Cluster cluster) throws Throwable
    {
        String keyspace = KEYSPACE + "_diverged";
        String table = keyspace + ".t";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        cluster.schemaChange("CREATE TABLE " + table + " (pk int, ck int, status text, n int, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'");
        cluster.schemaChange("CREATE INDEX ON " + table + "(pk) USING 'sai'");
        cluster.schemaChange("CREATE INDEX ON " + table + "(status) USING 'sai'");
        cluster.schemaChange("CREATE INDEX ON " + table + "(n) USING 'sai'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);

        // the columns of a matching row are on different replicas
        cluster.get(1).executeInternal("INSERT INTO " + table + " (pk, ck, status) VALUES (1, 1, 'open')");
        cluster.get(2).executeInternal("INSERT INTO " + table + " (pk, ck, n) VALUES (1, 1, 1)");
        // a stale match, updated or deleted on the other replicas
        cluster.get(1).executeInternal("INSERT INTO " + table + " (pk, ck, status, n) VALUES (2, 2, 'open', 1) USING TIMESTAMP 1");
        cluster.get(1).executeInternal("INSERT INTO " + table + " (pk, ck, status, n) VALUES (3, 3, 'open', 1) USING TIMESTAMP 1");
        for (int node = 2; node <= 3; node++)
        {
            cluster.get(node).executeInternal("INSERT INTO " + table + " (pk, ck, status, n) VALUES (2, 2, 'closed', 1) USING TIMESTAMP 2");
            cluster.get(node).executeInternal("DELETE FROM " + table + " USING TIMESTAMP 2 WHERE pk = 3");
        }

        String select = "SELECT pk, ck FROM " + table + " WHERE ";
        beforeAndAfterFlush(cluster, keyspace, () -> {
            ICoordinator coordinator = cluster.coordinator(1);
            assertRows(coordinator.execute(select + "pk IN (1, 2, 3) AND status = 'open' AND n = 1", ALL), row(1, 1));
            assertRows(coordinator.executeWithPaging(select + "pk IN (1, 2, 3) AND status = 'open'", ALL, 1), row(1, 1));
            assertRows(coordinator.execute(select + "pk = 3 OR status = 'open'", ALL), row(1, 1));
            assertRows(coordinator.execute(select + "pk = 2 OR status = 'open'", ALL), row(1, 1), row(2, 2));
        });
    }
}
