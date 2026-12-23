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

import org.junit.Test;

import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.hints.Hint;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.hints.HintsService.RETRY_ON_DIFFERENT_SYSTEM_UUID;
import static org.awaitility.Awaitility.await;

@RequiresClusterMetadataService
public class AccordHintsRestartTest extends TestBaseImpl
{
    /**
     * The batchlog writes a hint for an Accord table under an id of no host, and the node restarts before it is delivered.
     */
    @Test
    public void testBatchlogHintIsDeliveredAfterRestart() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withoutVNodes()
                                           .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                       .set("accord.catchup_on_start", "false"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH " + TransactionalMode.full.asCqlParam()));
            IInvokableInstance node = cluster.get(1);
            ClusterUtils.awaitAccordEpochReady(cluster, ClusterUtils.getCurrentEpoch(node).getEpoch());

            node.runOnInstance(() -> {
                HintsService.instance.pauseDispatch();
                PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(Schema.instance.getTableMetadata(KEYSPACE, "tbl"), 1);
                builder.row().add("v", 2);
                Mutation mutation = builder.buildAsMutation();
                HintsService.instance.write(RETRY_ON_DIFFERENT_SYSTEM_UUID, Hint.create(mutation, Clock.Global.currentTimeMillis()));
            });

            ClusterUtils.stopUnchecked(node);
            node.startup();

            await().atMost(1, TimeUnit.MINUTES)
                   .untilAsserted(() -> assertRows(node.executeInternal(withKeyspace("SELECT k, v FROM %s.tbl")), row(1, 2)));
        }
    }
}
