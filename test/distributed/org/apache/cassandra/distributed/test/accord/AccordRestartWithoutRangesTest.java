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

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.Util.spinAssertEquals;
import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertTrue;

/**
 * A node loses all its ranges, and stops before it knows that its epochs are retired. The other nodes also retire the epochs
 * after them before the node starts again.
 */
@RequiresClusterMetadataService
public class AccordRestartWithoutRangesTest extends TestBaseImpl
{
    private static final int NODE = 4;
    private static final int WAIT_SECONDS = 180;
    private static final int ROWS = 10;
    private static final String CREATE_TABLE = "CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'";

    @Test
    public void testTableCreatedAfterStart() throws Throwable
    {
        test("DROP TABLE %s.tbl", CREATE_TABLE, false);
    }

    @Test
    public void testTableCreatedWhileDown() throws Throwable
    {
        test("DROP TABLE %s.tbl", CREATE_TABLE, true);
    }

    @Test
    public void testDatacenterAddedAfterStart() throws Throwable
    {
        test(replication(0), replication(1), false);
    }

    @Test
    public void testDatacenterAddedWhileDown() throws Throwable
    {
        test(replication(0), replication(1), true);
    }

    private static void test(String loseRanges, String regainRanges, boolean regainsWhileDown) throws Throwable
    {
        try (Cluster cluster = Cluster.build()
                                      .withDC("datacenter1", 3)
                                      .withDC("datacenter2", 1)
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("write_request_timeout", "10s")
                                                        .set("read_request_timeout", "10s")
                                                        .set("accord.shard_durability_cycle", "5s")
                                                        .set("accord.global_durability_cycle", "5s")
                                                        .set("accord.topology_watermark_interval", "5s"))
                                      .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3, 'datacenter2': 1}"));
            cluster.schemaChange(withKeyspace(CREATE_TABLE));
            write(cluster, 0);

            IInvokableInstance node = cluster.get(NODE);
            cluster.filters().verbs(Verb.ACCORD_SYNC_NOTIFY_REQ.id, Verb.ACCORD_FETCH_WATERMARKS_RSP.id).to(NODE).drop();
            node.runOnInstance(() -> AccordService.instance().node().durability().stop());
            cluster.schemaChange(withKeyspace(loseRanges));
            awaitEpoch(cluster, node);
            long epoch = node.callOnInstance(() -> AccordService.instance().currentEpoch());
            // the others can't retire the last epoch in which the node was a replica without it
            awaitRetiredBefore(cluster, epoch);
            assertTrue(node.callOnInstance(() -> AccordService.instance().node().commandStores().count() > 0));
            node.shutdown().get();
            cluster.filters().reset();

            for (int i = 0; i < 3; i++)
                cluster.get(1).schemaChangeInternal(withKeyspace("CREATE TABLE %s.other" + i + " (k int PRIMARY KEY)"));
            awaitRetiredBefore(cluster, epoch + 2);
            boolean hasTable = !loseRanges.startsWith("DROP");
            if (hasTable)
                write(cluster, ROWS);

            if (regainsWhileDown)
            {
                cluster.get(1).schemaChangeInternal(withKeyspace(regainRanges));
                write(cluster, 2 * ROWS);
            }
            node.startup();
            awaitEpoch(cluster, node);
            if (!regainsWhileDown)
            {
                cluster.get(1).schemaChangeInternal(withKeyspace(regainRanges));
                awaitEpoch(cluster, node);
                write(cluster, 2 * ROWS);
            }

            int first = hasTable ? 0 : 2 * ROWS;
            for (int k = first; k < 3 * ROWS; k++)
                assertRows(cluster.coordinator(NODE).execute(withKeyspace("SELECT * FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, k), row(k, k));
            spinAssertEquals(3 * ROWS - first, WAIT_SECONDS, () -> node.executeInternal(withKeyspace("SELECT * FROM %s.tbl")).length);
        }
    }

    private static String replication(int replicas)
    {
        return "ALTER KEYSPACE %s WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3, 'datacenter2': " + replicas + '}';
    }

    private static void write(Cluster cluster, int first)
    {
        for (int k = first; k < first + ROWS; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, k);
    }

    private static void awaitRetiredBefore(Cluster cluster, long epoch)
    {
        for (int i = 1; i <= 3; i++)
        {
            IInvokableInstance node = cluster.get(i);
            spinUntilTrue(() -> node.callOnInstance(() -> AccordService.instance().topology().minEpoch()) >= epoch, WAIT_SECONDS);
        }
    }

    private static void awaitEpoch(Cluster cluster, IInvokableInstance node)
    {
        long epoch = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
        spinUntilTrue(() -> node.callOnInstance(() -> AccordService.instance().currentEpoch()) >= epoch, WAIT_SECONDS);
    }
}
