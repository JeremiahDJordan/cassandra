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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.awaitility.Awaitility;
import org.junit.Test;

import accord.local.Node;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.accord.AccordRestartCatchupTest.KEYS;
import static org.apache.cassandra.distributed.test.accord.AccordRestartCatchupTest.createTable;
import static org.apache.cassandra.distributed.test.accord.AccordRestartCatchupTest.startAsync;
import static org.apache.cassandra.distributed.test.accord.AccordRestartCatchupTest.startCluster;
import static org.apache.cassandra.distributed.test.accord.AccordRestartCatchupTest.write;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * accord.catchup_on_start_on_timeout: CONTINUE
 */
@RequiresClusterMetadataService
public class AccordContinuedCatchupTest extends TestBaseImpl
{
    @Test
    public void testCatchupContinuesAfterLimit() throws Throwable
    {
        try (Cluster cluster = startCluster(3))
        {
            IInvokableInstance node = cluster.get(2);
            Future<?> start = startWithoutMissedWrites(cluster, node);
            awaitLog(node, "still has to fetch, counted per command store: \\d+ \\(\\d+ in the last message\\). Nodes that are down: \\[\\]");
            assertFalse(start.isDone());
            node.nodetoolResult("accord", "describe").asserts().success().stdoutContains("Status of this node: NORMAL, UNREADABLE");

            cluster.filters().reset();
            start.get(5, TimeUnit.MINUTES);
            node.nodetoolResult("accord", "describe").asserts().success().stdoutContains("Status of this node: NORMAL, READY");
            for (int k = 0; k < KEYS; k++)
                assertRows(node.executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE k = ?"), k), row(2));
        }
    }

    @Test
    public void testDrainEndsCatchup() throws Throwable
    {
        try (Cluster cluster = startCluster(3, 3, NATIVE_PROTOCOL))
        {
            IInvokableInstance node = cluster.get(2);
            Future<?> start = startWithoutMissedWrites(cluster, node);
            awaitLog(node, "Accord has been catching up for");

            node.nodetoolResult("drain").asserts().success();
            start.get(1, TimeUnit.MINUTES);
            assertTrue(node.callOnInstance(() -> StorageService.instance.isDrained()));
            assertEquals("UNREADABLE", cluster.get(1).callOnInstance(() -> ClusterMetadata.current().accordNodeInfos.getOrDefault(new Node.Id(2)).ready().toString()));
            assertTrue(node.logs().grep("Finished catchup with all quorums").getResult().isEmpty());
            assertFalse(node.callOnInstance(() -> StorageService.instance.isNativeTransportRunning()));
        }
    }

    @Test
    public void testTableIsDroppedDuringCatchup() throws Throwable
    {
        try (Cluster cluster = startCluster(3))
        {
            IInvokableInstance node = cluster.get(2);
            Future<?> start = startWithoutMissedWrites(cluster, node);
            awaitLog(node, "Accord has been catching up for");

            // waits until all replicas have applied the transactions of the table
            Future<?> drop = CompletableFuture.runAsync(() -> cluster.get(1).schemaChangeInternal(withKeyspace("DROP TABLE %s.tbl")));
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !cluster.get(1).logs().grep("requested by Drop Keyspace/Table").getResult().isEmpty());
            cluster.filters().reset();
            start.get(5, TimeUnit.MINUTES);
            drop.get(5, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testCatchupWithTwoReplicasEndsAtLimit() throws Throwable
    {
        try (Cluster cluster = startCluster(2))
        {
            IInvokableInstance node = cluster.get(2);
            startWithoutMissedWrites(cluster, node).get(5, TimeUnit.MINUTES);
            assertFalse(node.logs().grep("Converting CONTINUE to IGNORE for the catchup").getResult().isEmpty());
            assertFalse(node.logs().grep("continuing to startup after 1 attempts").getResult().isEmpty());
        }
    }

    private static Future<?> startWithoutMissedWrites(Cluster cluster, IInvokableInstance node)
    {
        createTable(cluster);
        write(cluster, 1);
        ClusterUtils.stopUnchecked(node);
        if (cluster.size() > 2)
            write(cluster, 2);

        int num = node.config().num();
        // the start asks for topologies before it catches up
        int[] verbs = Stream.of(Verb.values()).filter(verb -> verb.name().startsWith("ACCORD_") && !verb.name().contains("FETCH")).mapToInt(verb -> verb.id).toArray();
        cluster.filters().verbs(verbs).messagesMatching((from, to, message) -> from == num || to == num).drop();
        node.config().set("accord.catchup_on_start_on_timeout", "CONTINUE");
        node.config().set("accord.catchup_on_start_fail_latency", "10s");
        return startAsync(node);
    }

    private static void awaitLog(IInvokableInstance node, String regex)
    {
        Awaitility.await().atMost(3, TimeUnit.MINUTES).ignoreExceptions().until(() -> !node.logs().grep(regex).getResult().isEmpty());
    }
}
