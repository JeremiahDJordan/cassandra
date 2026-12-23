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

package org.apache.cassandra.distributed.upgrade;

import java.time.Duration;
import java.util.regex.Pattern;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.junit.Assert.assertEquals;

/**
 * Tests upgrading a node from Apache Cassandra 5.0 to storage_compatibility_mode CASSANDRA_5 and rolling it back,
 * with the default of the UnifiedCompactionStrategy option max_sstables_per_shard_factor (CASSANDRA-21615), which
 * Apache Cassandra 5.0 doesn't know.
 * <p>
 * Without the option on any table, the upgraded node compacts an oversize shard using the default factor. Node 1 then
 * rolls back to Apache Cassandra 5.0 with no schema change and reads the sstables it wrote.
 */
public class MaxSSTablesPerShardFactorSchemaUpgradeTest extends ApacheMixedClusterTestBase
{
    @Test
    public void testDefaultFactorUpgradeAndRollback() throws Throwable
    {
        Version apache = apacheVersion();

        // One data directory, as each directory has its own compaction strategy and would get only some of the sstables.
        // The Apache nodes read the sstable identifiers of this build after the rollback
        try (UpgradeableCluster cluster = init(startCluster(2,
                                                            config -> config.set("data_file_directories", new String[]{ ((String[]) config.get("data_file_directories"))[0] })
                                                                            .set("uuid_sstable_identifiers_enabled", true),
                                                            apache, apache)))
        {
            // Both options are known to Apache Cassandra 5.0. With T2 and the default factor of 10 a shard may hold 20
            // sstables, and the flush size override keeps every tiny sstable on level 0, which counts as one shard
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int PRIMARY KEY, v int) " +
                                 "WITH compaction = {'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T2', " +
                                 "'flush_size_override': '16MiB'}");

            // Upgrade only node 1 to current version
            IUpgradeableInstance node1 = cluster.get(1);
            node1.shutdown().get();
            node1.setVersion(CURRENT_VERSION);
            node1.config().set("storage_compatibility_mode", "CASSANDRA_5");
            node1.startup(cluster);
            awaitLiveMembers(cluster);
            assertSchemaAgreement(cluster);

            // 21 single row flushes on node 1 give 21 disjoint sstables in one shard, one more than the default allows
            node1.nodetool("disableautocompaction", KEYSPACE, "tbl");
            for (int pk = 0; pk < 21; pk++)
            {
                cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".tbl (pk, v) VALUES (?, ?)", ConsistencyLevel.ALL, pk, pk);
                node1.flush(KEYSPACE);
            }

            // The sstables never overlap, so with T2 only the oversize shard pick can compact all 21 of them together
            long mark = node1.logs().mark();
            node1.nodetool("enableautocompaction", KEYSPACE, "tbl");
            node1.logs().watchFor(mark, Duration.ofMinutes(2), Pattern.compile("Compacted \\(.*\\) 21 sstables to"));

            // Rollback: downgrade node 1 back to Apache Cassandra 5.0
            node1.shutdown().get();
            node1.setVersion(apache);
            node1.config().set("storage_compatibility_mode", "NONE");
            node1.startup(cluster);
            awaitLiveMembers(cluster);
            assertSchemaAgreement(cluster);

            // Without the option in the schema both Apache nodes accept ALTER TABLE ... ADD
            cluster.schemaChange("ALTER TABLE " + KEYSPACE + ".tbl ADD x int", false, cluster.get(1));
            cluster.schemaChange("ALTER TABLE " + KEYSPACE + ".tbl ADD y int", false, cluster.get(2));

            // The sstables written by the upgraded node are read by Apache Cassandra 5.0, and node 1 keeps writing
            // and flushing
            assertEquals("Node 1 should still hold every row after rollback", 21,
                         node1.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl").length);
            cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".tbl (pk, v) VALUES (?, ?)", ConsistencyLevel.ALL, 21, 21);
            node1.flush(KEYSPACE);
            assertEquals("Data should be readable from node 1 after rollback", 22,
                         cluster.coordinator(1).execute("SELECT * FROM " + KEYSPACE + ".tbl", ConsistencyLevel.ALL).length);
            assertEquals("Data should be readable from node 2 after rollback", 22,
                         cluster.coordinator(2).execute("SELECT * FROM " + KEYSPACE + ".tbl", ConsistencyLevel.ALL).length);
        }
    }
}
