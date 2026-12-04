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

import java.nio.file.Path;
import java.nio.file.Paths;

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

public class VectorValidationTest extends TestBaseImpl
{
    /**
     * Node 1, which creates the index, has one data directory, and node 2 has several of them.
     */
    @Test
    public void vectorIndexFlushesOnNodeWithMultipleDataDirectories() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withTokenCount(1)
                                      .withDataDirCount(1)
                                      .withConfig(config -> {
                                          config.with(GOSSIP, NETWORK);
                                          if (config.num() == 2)
                                          {
                                              Path dataDir = Paths.get(((String[]) config.get("data_file_directories"))[0]);
                                              config.set("data_file_directories", new String[]{ dataDir.toString(),
                                                                                                dataDir.resolveSibling("data1").toString(),
                                                                                                dataDir.resolveSibling("data2").toString() });
                                          }
                                      })
                                      .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            String[] compactions = { "{'class': 'SizeTieredCompactionStrategy'}", "{'class': 'UnifiedCompactionStrategy'}" };
            for (int t = 0; t < compactions.length; t++)
            {
                String table = "flush_test_" + t;
                cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk int primary key, val vector<float, 2>) WITH compaction = " + compactions[t]));
                cluster.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(val) USING 'sai' WITH OPTIONS = {'similarity_function': 'euclidean'}"));
                SAIUtil.waitForIndexQueryable(cluster, KEYSPACE);

                for (int i = 0; i < 100; i++)
                    cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (pk, val) VALUES (" + i + ", [" + i + ", " + i + "])"), ConsistencyLevel.ALL);

                cluster.get(2).flush(KEYSPACE);
                int sstables = cluster.get(2).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(table).getLiveSSTables().size());
                assertThat(sstables).isEqualTo(1);
                assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT pk FROM %s." + table + " ORDER BY val ANN OF [42.1, 42.1] LIMIT 1")),
                           row(42));
            }
        }
    }
}
