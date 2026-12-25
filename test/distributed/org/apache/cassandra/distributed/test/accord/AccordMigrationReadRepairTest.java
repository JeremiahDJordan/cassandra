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

import org.junit.Test;

import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.ReadCommand.PotentialTxnConflicts;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

@RequiresClusterMetadataService
public class AccordMigrationReadRepairTest extends TestBaseImpl
{
    /**
     * The table migrates to Accord, but its data isn't repaired yet. Only node 1 has the row.
     */
    @Test
    public void testReadRepairBeforeDataRepair() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.with(NETWORK, GOSSIP).set("paxos_variant", "v2")).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode='full'"));

            String select = withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1");
            assertRows(cluster.get(2).executeInternal(select));
            assertRows(cluster.coordinator(1).execute(select, ConsistencyLevel.QUORUM), row(1, 1));
            assertRows(cluster.get(2).executeInternal(select), row(1, 1));
        }
    }

    /**
     * The table migrates away from Accord. Only node 1 has the row.
     */
    @Test
    public void testReadRepairOnTheWayBack() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.with(NETWORK, GOSSIP).set("paxos_variant", "v2")).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            cluster.get(1).runOnInstance(() -> {
                TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE, "tbl");
                new Mutation(new RowUpdateBuilder(table, 1, 1).add("v", 1).buildUpdate(), PotentialTxnConflicts.ALLOW).apply();
            });
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode='off'"));

            String select = withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1");
            assertRows(cluster.coordinator(1).execute(select, ConsistencyLevel.QUORUM), row(1, 1));
            assertRows(cluster.get(2).executeInternal(select), row(1, 1));
        }
    }
}
