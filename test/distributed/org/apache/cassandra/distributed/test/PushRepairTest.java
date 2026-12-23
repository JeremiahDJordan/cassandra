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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;

public class PushRepairTest extends TestBaseImpl
{
    /**
     * A push repair doesn't copy the row of node 2 to the node that coordinates it, so the next repair still has to.
     */
    @Test
    public void testIncrementalRepairAfterPushRepair() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(config -> config.with(GOSSIP, NETWORK)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY)"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (id) VALUES (1)"));
            cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.tbl (id) VALUES (2)"));

            cluster.get(1).nodetoolResult("repair", "--push", KEYSPACE, "tbl").asserts().success();
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT id FROM %s.tbl")), row(1));
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT id FROM %s.tbl")), row(1), row(2));
            cluster.forEach(instance -> await().atMost(1, TimeUnit.MINUTES).until(() -> instance.callOnInstance(PushRepairTest::hasNoPendingRepair)));

            cluster.get(1).nodetoolResult("repair", KEYSPACE, "tbl").asserts().success();
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT id FROM %s.tbl")), row(1), row(2));
        }
    }

    private static boolean hasNoPendingRepair()
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl");
        CompactionManager.instance.submitBackground(cfs);
        return cfs.getLiveSSTables().stream().noneMatch(SSTableReader::isPendingRepair);
    }
}
