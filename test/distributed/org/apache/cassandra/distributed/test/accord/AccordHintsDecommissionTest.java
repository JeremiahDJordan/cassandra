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

package org.apache.cassandra.distributed.test.accord;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.hints.Hint;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.DecommissionHook;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.transformations.PrepareLeave;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeCommit;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseCommits;
import static org.apache.cassandra.hints.HintsService.RETRY_ON_DIFFERENT_SYSTEM_UUID;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

@RequiresClusterMetadataService
public class AccordHintsDecommissionTest extends TestBaseImpl
{
    /**
     * The batchlog writes hints for an Accord table under an id of no host, one before and one after the node leaves the
     * ring, and the decommission delivers them.
     */
    @Test
    public void testBatchlogHintsAreDeliveredByDecommission() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withoutVNodes()
                                           .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                       .set("accord.catchup_on_start", "false"))
                                           .start(), 1))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH " + TransactionalMode.full.asCqlParam()));
            IInvokableInstance leaving = cluster.get(2);
            ClusterUtils.awaitAccordEpochReady(cluster, ClusterUtils.getCurrentEpoch(leaving).getEpoch());

            leaving.runOnInstance(() -> {
                writeHint(1);
                StorageService.instance.registerDecommissionHook(new HintAfterLeaving());
            });
            Callable<Epoch> beforeLeaving = pauseBeforeCommit(cluster.get(1), e -> e instanceof PrepareLeave.FinishLeave);
            CompletableFuture<NodeToolResult> decommission = CompletableFuture.supplyAsync(() -> leaving.nodetoolResult("decommission", "--force", "--skip-accord-wait"));
            try
            {
                beforeLeaving.call();
                awaitRow(cluster, 1);
            }
            finally
            {
                unpauseCommits(cluster.get(1));
            }
            decommission.get(2, TimeUnit.MINUTES).asserts().success();

            assertEquals(0, (int) leaving.callOnInstance(() -> HintsService.instance.getTotalFilesNum()));
            awaitRow(cluster, 2);
        }
    }

    /**
     * The decommission waits for Accord, and has not finished while a hook runs.
     */
    @Test
    public void testHookAfterWaitingForAccord() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withoutVNodes()
                                           .withConfig(config -> config.with(GOSSIP, NETWORK))
                                           .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH " + TransactionalMode.full.asCqlParam()));
            IInvokableInstance leaving = cluster.get(3);
            leaving.runOnInstance(() -> StorageService.instance.registerDecommissionHook(new WaitingHook()));
            CompletableFuture<NodeToolResult> decommission = CompletableFuture.supplyAsync(() -> leaving.nodetoolResult("decommission", "--force"));
            try
            {
                await().atMost(4, TimeUnit.MINUTES).until(() -> decommission.isDone() || leaving.callOnInstance(() -> WaitingHook.started));
                leaving.nodetoolResult("decommission", "--force").asserts().failure().errorContains("DECOMMISSIONED state");
            }
            finally
            {
                leaving.runOnInstance(() -> WaitingHook.release.countDown());
            }
            decommission.get(2, TimeUnit.MINUTES).asserts().success();

            await().atMost(1, TimeUnit.MINUTES)
                   .untilAsserted(() -> assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1"), ConsistencyLevel.SERIAL), row(1, 2)));
        }
    }

    public static class WaitingHook implements DecommissionHook
    {
        static final CountDownLatch release = new CountDownLatch(1);
        static volatile boolean started;

        @Override
        public String name()
        {
            return "waiting";
        }

        @Override
        public void onDecommission() throws Exception
        {
            started = true;
            release.await();
            writeHint(1);
        }
    }

    public static class HintAfterLeaving implements DecommissionHook
    {
        @Override
        public String name()
        {
            return "hint-after-leaving";
        }

        @Override
        public void onDecommission()
        {
            writeHint(2);
        }
    }

    /** A transaction completes before each replica has applied it. */
    private static void awaitRow(Cluster cluster, int key)
    {
        await().atMost(1, TimeUnit.MINUTES)
               .untilAsserted(() -> assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?"), key), row(key, 2)));
    }

    private static void writeHint(int key)
    {
        HintsService.instance.pauseDispatch();
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(Schema.instance.getTableMetadata(KEYSPACE, "tbl"), key);
        builder.row().add("v", 2);
        Mutation mutation = builder.buildAsMutation();
        HintsService.instance.write(RETRY_ON_DIFFERENT_SYSTEM_UUID, Hint.create(mutation, Clock.Global.currentTimeMillis()));
    }
}
