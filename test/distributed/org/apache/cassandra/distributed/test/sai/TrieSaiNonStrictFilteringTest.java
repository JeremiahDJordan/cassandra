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

import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.NetworkTopology.dcAndRack;
import static org.apache.cassandra.distributed.shared.NetworkTopology.networkTopology;

/// Non-strict SAI reads with the trie read path enabled. `LOCAL_QUORUM` in a datacenter with one replica reads only
/// that replica, which returns the rows that match any of the restrictions, so the coordinator must filter them.
public class TrieSaiNonStrictFilteringTest extends TestBaseImpl
{
    @Test
    public void testLocalQuorumWithOneLocalReplica() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withNodeIdTopology(networkTopology(2, node -> dcAndRack("dc" + node, "rack1")))
                                      .withConfig(config -> SAIUtil.withNonStrictReplicaFiltering(config, true)
                                                                   .set("memtable", Map.of("configurations", Map.of("default", Map.of("class_name", "TrieMemtable"))))
                                                                   .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                                   .set("trie_read_path_enabled", true)
                                                                   .with(GOSSIP).with(NETWORK))
                                      .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, a int, b int, PRIMARY KEY (k, c))"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(a) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(b) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, a, b) VALUES (0, 0, 1, 9)"), ConsistencyLevel.ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, a, b) VALUES (0, 1, 1, 2)"), ConsistencyLevel.ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, a, b) VALUES (0, 2, 9, 2)"), ConsistencyLevel.ALL);

            beforeAndAfterFlush(cluster, KEYSPACE, () -> {
                for (int node = 1; node <= cluster.size(); node++)
                {
                    assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT k, c FROM %s.t WHERE a = 1 AND b = 2"), ConsistencyLevel.LOCAL_QUORUM), row(0, 1));
                    assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT k, c FROM %s.t WHERE k = 0 AND a = 1 AND b = 2"), ConsistencyLevel.LOCAL_QUORUM), row(0, 1));
                }
            });
        }
    }
}
