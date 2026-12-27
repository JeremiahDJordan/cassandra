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

package org.apache.cassandra.distributed.test.accord;

import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

@RequiresClusterMetadataService
public class AccordTombstonePurgeAfterJoinTest extends TestBaseImpl
{
    /**
     * The old replicas give ranges away to the new node. They still have to drop what expires later in their other ranges.
     */
    @Test
    public void testExpiredSSTableIsDroppedAfterJoin() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withoutVNodes()
                                      .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                  .set("accord.command_store_shard_count", 2)
                                                                  .set("accord.queue_shard_count", 2)
                                                                  .set("accord.shard_durability_target_splits", "1")
                                                                  .set("accord.shard_durability_cycle", "10s")
                                                                  .set("accord.global_durability_cycle", "10s")
                                                                  .set("accord.retry_syncpoint", "1s*attempts")
                                                                  .set("accord.retry_durability", "1s*attempts"))
                                      .start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE ks.tbl (k int PRIMARY KEY, v int) WITH transactional_mode = 'full' AND gc_grace_seconds = 0 AND " +
                                 "compaction = {'class': 'TimeWindowCompactionStrategy', 'expired_sstable_check_frequency_seconds': 1}");
            bootstrapAndJoinNode(cluster);

            for (int k = 0; k < 100; k++)
                cluster.coordinator(1).execute("INSERT INTO ks.tbl (k, v) VALUES (?, ?) USING TTL 1", ConsistencyLevel.QUORUM, k, k);
            for (IInvokableInstance node : cluster)
            {
                Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> {
                    node.flush("ks");
                    return node.callOnInstance(() -> {
                        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists("ks", "tbl");
                        CompactionManager.instance.submitBackground(cfs);
                        return cfs.getLiveSSTables().isEmpty();
                    });
                });
            }
        }
    }
}
