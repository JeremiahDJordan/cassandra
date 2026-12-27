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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertFalse;

/**
 * A node was down and marked as stale, so the other replicas can have erased transactions that it has missed
 */
@RequiresClusterMetadataService
public class AccordRejoinTest extends TestBaseImpl
{
    @Test
    public void testRebuildAfterMarkRejoining() throws IOException
    {
        try (Cluster cluster = startCluster())
        {
            IInvokableInstance node = cluster.get(2);
            stopAndMarkStale(cluster, node);
            cluster.get(1).nodetoolResult("accord", "mark_rejoining", "2").asserts().success();
            assertStartIsRefused(node);

            ClusterUtils.getJournalDirectory(node).deleteRecursive();
            node.config().set("accord.journal.replay", "REBOOTSTRAP_INCOMPLETE");
            node.startup();
            assertRead(cluster, 2);

            // the rebuild isn't needed a second time
            ClusterUtils.stopUnchecked(node);
            node.config().set("accord.journal.replay", "PART_NON_DURABLE");
            node.startup();
            ClusterUtils.stopUnchecked(cluster.get(3));
            assertRead(cluster, 2);
        }
    }

    @Test
    public void testUnsafeStartAfterMarkRejoining() throws IOException
    {
        try (Cluster cluster = startCluster())
        {
            IInvokableInstance node = cluster.get(2);
            stopAndMarkStale(cluster, node);
            cluster.get(1).nodetoolResult("accord", "mark_rejoining", "2").asserts().success();
            assertStartIsRefused(node);

            node.config().set("accord.journal.stop_marker_failure_policy", "ALLOW_UNSAFE_STARTUP");
            node.startup();
            assertRead(cluster, 2);
        }
    }

    @Test
    public void testStartAfterForceMarkRejoining() throws IOException
    {
        try (Cluster cluster = startCluster())
        {
            IInvokableInstance node = cluster.get(2);
            stopAndMarkStale(cluster, node);
            cluster.get(1).nodetoolResult("accord", "mark_rejoining", "--force", "2").asserts().success();
            node.startup();
            assertRead(cluster, 2);
        }
    }

    /**
     * The other nodes can't fetch the latest metadata until node 1 is up
     */
    @Test
    public void testStartWhileCMSIsDown() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            for (int i = 1; i <= 3; i++)
                ClusterUtils.stopUnchecked(cluster.get(i));

            List<Future<?>> starts = new ArrayList<>();
            for (int i = 2; i <= 3; i++)
                starts.add(startAsync(cluster.get(i)));
            Thread.sleep(20_000);
            for (Future<?> start : starts)
                assertFalse(start.isDone());

            cluster.get(1).startup();
            for (Future<?> start : starts)
                start.get(2, TimeUnit.MINUTES);
            assertRead(cluster, 1);
        }
    }

    private static Future<?> startAsync(IInvokableInstance node)
    {
        FutureTask<Void> start = new FutureTask<>(node::startup, null);
        new Thread(start, "start-" + node.config().num()).start();
        return start;
    }

    private static Cluster startCluster() throws IOException
    {
        Cluster cluster = init(Cluster.build(3)
                                      .withoutVNodes()
                                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                  .set("accord.catchup_on_start", false)
                                                                  // so that a node that refused to start can be stopped
                                                                  .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                      .start());
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
        write(cluster, 1);
        return cluster;
    }

    private static void stopAndMarkStale(Cluster cluster, IInvokableInstance node)
    {
        ClusterUtils.stopUnchecked(node);
        cluster.get(1).nodetoolResult("accord", "mark_stale", "2").asserts().success();
        write(cluster, 2);
    }

    private static void assertStartIsRefused(IInvokableInstance node)
    {
        assertThatThrownBy(node::startup).hasMessageContaining("may have erased transactions that we have missed while we were marked stale");
        ClusterUtils.stopUnchecked(node);
    }

    private static void write(Cluster cluster, int value)
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, ?)"), ConsistencyLevel.QUORUM, value);
    }

    private static void assertRead(Cluster cluster, int value)
    {
        for (int node = 1; node <= 2; node++)
            assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT * FROM %s.tbl WHERE k = 1"), ConsistencyLevel.SERIAL), row(1, value));
    }
}
