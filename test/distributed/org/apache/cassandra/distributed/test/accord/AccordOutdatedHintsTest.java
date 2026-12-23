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

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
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
import static org.junit.Assert.assertEquals;

/**
 * Hints that are delivered as Accord transactions, and must not be applied any more at that time.
 */
@RequiresClusterMetadataService
public class AccordOutdatedHintsTest extends TestBaseImpl
{
    @Test
    public void testTableTruncatedAfterHint() throws Throwable
    {
        testHintIsDropped(0, "TRUNCATE %s.tbl");
    }

    @Test
    public void testGcGraceSecondsReducedAfterHint() throws Throwable
    {
        testHintIsDropped(TimeUnit.HOURS.toMillis(2), "ALTER TABLE %s.tbl WITH gc_grace_seconds = 3600");
    }

    private void testHintIsDropped(long hintAgeMillis, String statementAfterHint) throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withoutVNodes()
                                           .withConfig(config -> config.with(GOSSIP, NETWORK))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH " + TransactionalMode.full.asCqlParam()));
            IInvokableInstance node = cluster.get(1);
            ClusterUtils.awaitAccordEpochReady(cluster, ClusterUtils.getCurrentEpoch(node).getEpoch());

            node.runOnInstance(() -> HintsService.instance.pauseDispatch());
            writeHint(node, 1, hintAgeMillis);
            cluster.coordinator(1).execute(withKeyspace(statementAfterHint), ConsistencyLevel.ALL);
            writeHint(node, 2, 0);
            node.runOnInstance(() -> HintsService.instance.flushAndFsyncBlockingly());
            assertEquals(1, countHintsFiles(node));
            node.runOnInstance(() -> HintsService.instance.resumeDispatch());

            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> countHintsFiles(node) == 0);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.tbl WHERE k = 1"), ConsistencyLevel.SERIAL));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.tbl WHERE k = 2"), ConsistencyLevel.SERIAL), row(2));
        }
    }

    private static int countHintsFiles(IInvokableInstance node)
    {
        return node.callOnInstance(() -> DatabaseDescriptor.getHintsDirectory().tryListNames((dir, name) -> name.endsWith(".hints") && !name.endsWith("-Statistics.hints")).length);
    }

    private static void writeHint(IInvokableInstance node, int key, long ageMillis)
    {
        node.runOnInstance(() -> {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(Schema.instance.getTableMetadata(KEYSPACE, "tbl"), key);
            builder.row().add("v", key);
            Hint hint = Hint.create(builder.buildAsMutation(), Clock.Global.currentTimeMillis() - ageMillis);
            HintsService.instance.write(RETRY_ON_DIFFERENT_SYSTEM_UUID, hint);
        });
    }
}
