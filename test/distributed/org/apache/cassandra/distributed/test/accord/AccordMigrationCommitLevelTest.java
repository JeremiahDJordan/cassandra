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

import com.google.common.collect.Iterables;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.consensus.migration.TableMigrationState;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class AccordMigrationCommitLevelTest extends TestBaseImpl
{
    /**
     * The data is repaired, but Paxos isn't. Writes go through Accord already, and non-SERIAL reads don't.
     */
    @Test
    public void testAcknowledgedWritesAreRead() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(NETWORK, GOSSIP).set("paxos_variant", "v2").set("write_request_timeout", "5s")).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH speculative_retry='ALWAYS'"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode='full'"));
            for (int i = 1; i <= 3; i++)
                cluster.get(i).nodetoolResult("repair", "-skip-paxos", "-skip-accord", KEYSPACE, "tbl").asserts().success();
            for (int i = 1; i <= 3; i++)
                cluster.get(i).runOnInstance(() -> spinUntilTrue(AccordMigrationCommitLevelTest::isDataRepaired, 60));

            // nodes 2 and 3 are the quorum of the reads
            cluster.filters().verbs(Verb.READ_REQ.id).from(2, 3).to(1).drop();
            IMessageFilters.Filter applies = cluster.filters().verbs(Verb.ACCORD_APPLY_REQ.id, Verb.ACCORD_APPLY_AND_WAIT_REQ.id, Verb.ACCORD_INTEROP_APPLY_REQ.id).to(2, 3).drop();
            if (writeIsAcknowledged(cluster, 0))
                assertIsRead(cluster, 0);

            applies.off();
            assertTrue(writeIsAcknowledged(cluster, 1));
            assertIsRead(cluster, 1);
        }
    }

    private static boolean isDataRepaired()
    {
        TableMigrationState state = Iterables.getOnlyElement(ClusterMetadata.current().consensusMigrationState.tableStates.values());
        return state.repairPendingRanges.isEmpty() && !state.migratingRanges.isEmpty() && state.migratedRanges.isEmpty();
    }

    private static boolean writeIsAcknowledged(Cluster cluster, int k)
    {
        try
        {
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, k);
            return true;
        }
        catch (Throwable t)
        {
            assertThat(t.getClass().getName()).isEqualTo(WriteTimeoutException.class.getName());
            return false;
        }
    }

    private static void assertIsRead(Cluster cluster, int k)
    {
        assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?"), ConsistencyLevel.QUORUM, k), row(k, k));
    }
}
