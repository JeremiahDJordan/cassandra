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

import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class AccordOnlyRepairAfterFullTest extends AccordBootstrapTestBase
{
    @Test
    public void testAccordOnlyRepairAfterFull() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("paxos_variant", "v2"))
                                           .start()))
        {
            String ks = KEYSPACE;
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            awaitMaxEpochReadyToRead(cluster);

            int rows = 30;
            IMessageFilters.Filter dropApply = cluster.filters()
                                                      .verbs(Verb.ACCORD_APPLY_REQ.id, Verb.ACCORD_APPLY_AND_WAIT_REQ.id)
                                                      .to(2, 3)
                                                      .drop();
            for (int i = 0; i < rows; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, i, i);

            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode = 'off'"));
            dropApply.off();
            awaitMaxEpochReadyToRead(cluster);

            Assert.assertTrue(cluster.get(1).callOnInstance(() -> {
                TableId tableId = Schema.instance.getTableMetadata(ks, "tbl").id;
                return ClusterMetadata.current().consensusMigrationState.tableStates.containsKey(tableId);
            }));

            for (IInvokableInstance node : cluster)
                node.nodetoolResult("repair", "--full", "--accord-only", "-pr", ks, "tbl").asserts().success();

            for (IInvokableInstance node : cluster)
            {
                for (int i = 0; i < rows; i++)
                    assertRows(node.executeInternal(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?"), i), row(i, i));
            }

            Util.spinUntilTrue(() -> cluster.stream().allMatch(node -> node.callOnInstance(() -> {
                TableId tableId = Schema.instance.getTableMetadata(ks, "tbl").id;
                return !ClusterMetadata.current().consensusMigrationState.tableStates.containsKey(tableId);
            })), 60, TimeUnit.SECONDS);
        }
    }
}
