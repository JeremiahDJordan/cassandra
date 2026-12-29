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

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.journal.AccordJournal;

import static org.apache.cassandra.Util.spinAssertEquals;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopUnchecked;
import static org.junit.Assert.assertTrue;

/**
 * The journal is cleaned up again after a table has been dropped
 */
@RequiresClusterMetadataService
public class AccordDropTableJournalTest extends TestBaseImpl
{
    private static final int TXNS = 200;

    @Test
    public void testJournalAfterDrop() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withoutVNodes()
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("write_request_timeout", "10s")
                                                             .set("read_request_timeout", "10s")
                                                             .set("accord.shard_durability_cycle", "5s")
                                                             .set("accord.global_durability_cycle", "5s")
                                                             .set("accord.topology_watermark_interval", "5s"))
                                           .start()))
        {
            for (String table : new String[] { "dropped", "live" })
                cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            write(cluster, "dropped");
            cluster.schemaChange(withKeyspace("DROP TABLE %s.dropped"));

            write(cluster, "live");
            assertJournalIsCleanedUp(cluster);

            stopUnchecked(cluster.get(2));
            cluster.get(2).startup();
            write(cluster, "live");
            assertJournalIsCleanedUp(cluster);
        }
    }

    // transactions on two keys
    private static void write(Cluster cluster, String table)
    {
        String insert = withKeyspace("  INSERT INTO %s." + table + " (k, v) VALUES (");
        for (int i = 0; i < TXNS; i++)
            AccordTestBase.executeWithRetry(cluster, "BEGIN TRANSACTION\n" +
                                                     insert + i + ", 1);\n" +
                                                     insert + (TXNS + i) + ", 1);\n" +
                                                     "COMMIT TRANSACTION");
    }

    private static void assertJournalIsCleanedUp(Cluster cluster)
    {
        for (int i = 1; i <= 3; i++)
        {
            int node = i;
            spinAssertEquals(true, 120, () -> {
                cluster.get(node).runOnInstance(() -> {
                    AccordJournal journal = ((AccordService) AccordService.instance()).journal();
                    journal.closeCurrentSegmentForTestingIfNonEmpty();
                    journal.runCompactorForTesting();
                    journal.forceCompaction();
                });
                TimeUnit.SECONDS.sleep(2);
                return cluster.get(node).executeInternal("SELECT DISTINCT key FROM system_accord.journal").length < TXNS;
            });
            // no sync point is started for the dropped table once its last epoch is retired
            assertTrue(cluster.get(node).logs().grep("not found in any active epoch").getResult().isEmpty());
        }
    }
}
