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

import java.util.concurrent.CompletableFuture;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.distributed.action.GossipHelper.withProperty;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AccordRestartAfterDecommissionTest extends AccordDecommissionTestBase
{
    @Test
    public void testReplicaRestartsAfterDecommission() throws Throwable
    {
        try (Cluster cluster = start(5, 2))
        {
            cluster.get(2).nodetoolResult("decommission").asserts().success();
            cluster.get(3).shutdown().get();
            cluster.get(3).startup();
            awaitAlive(cluster.get(1), cluster.get(3), true);
            sync(cluster.get(1));
            assertReadsAndWrites(cluster, 3, 0);
        }
    }

    @Test
    public void testNodeReturnsAfterDecommission() throws Throwable
    {
        try (Cluster cluster = start(5, 2))
        {
            cluster.get(2).nodetoolResult("decommission").asserts().success();
            assertTrue(isStale(cluster, 2));
            int id = nodeId(cluster, 2);

            cluster.get(2).shutdown().get();
            withProperty(CassandraRelevantProperties.OVERRIDE_DECOMMISSION, true, () -> cluster.get(2).startup());
            awaitAlive(cluster.get(1), cluster.get(2), true);
            assertEquals(id, nodeId(cluster, 2));
            assertFalse(isStale(cluster, 2));
        }
    }

    @Test
    public void testLeavingNodeRestartsDuringWait() throws Throwable
    {
        try (Cluster cluster = start(5, 2))
        {
            decommissionWaitingFor(cluster, 3);
            cluster.get(2).shutdown(false).get();
            cluster.filters().reset();

            cluster.get(2).startup();
            awaitAlive(cluster.get(2), cluster.get(3), true);
            cluster.get(2).nodetoolResult("decommission").asserts().success();
            assertTrue(isStale(cluster, 2));
            sync(cluster.get(1));
            assertReadsAndWrites(cluster, 3, 0);
        }
    }

    @Test
    public void testLeavingNodeStopsBeforeMarkIsConfirmed() throws Throwable
    {
        try (Cluster cluster = start(5, 2))
        {
            cluster.filters().verbs(Verb.TCM_COMMIT_RSP.id).to(2).messagesMatching((from, to, message) -> isStale(cluster, 2)).drop();
            CompletableFuture.runAsync(() -> cluster.get(2).nodetoolResult("decommission"));
            spinUntilTrue(() -> isStale(cluster, 2), WAIT_SECONDS);
            cluster.get(2).shutdown(false).get();
            cluster.filters().reset();

            // so that the node is shut down when the cluster is closed
            cluster.get(2).config().set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
            assertThatThrownBy(() -> cluster.get(2).startup()).hasMessageContaining("This node was removed from the ring");
        }
    }
}
