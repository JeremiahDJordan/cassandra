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
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AccordRemoveNodeRefusedTest extends AccordDecommissionTestBase
{
    @Test
    public void testKeyspaceWithoutAccordAndTooFewReplicas() throws Throwable
    {
        try (Cluster cluster = start(4, 6, 3, "5m"))
        {
            cluster.schemaChange("CREATE KEYSPACE ks_rf1 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            join(cluster);
            stop(cluster, 5);
            assertRemovalRefused(cluster, 5, "'ks_rf1'");
            assertRemovalRefused(cluster, 5, "--skip-accord-wait");
        }
    }

    @Test
    public void testNoRangeReturned() throws Throwable
    {
        try (Cluster cluster = start(5, 3))
        {
            // only the replicas of tables that use Accord matter
            cluster.schemaChange("CREATE KEYSPACE ks_rf1 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            stop(cluster, 5);
            cluster.get(2).nodetoolResult("removenode", "5").asserts().success();
            assertTrue(isStale(cluster, 5));
            assertReadsAndWrites(cluster, 6, 0);
        }
    }

    @Test
    public void testRefusedWithoutQuorum() throws Throwable
    {
        try (Cluster cluster = start(5, 3))
        {
            stop(cluster, 4);
            stop(cluster, 5);
            assertRemovalRefused(cluster, 5, "4 (");
        }
    }

    @Test
    public void testRefusedWithStaleReplica() throws Throwable
    {
        try (Cluster cluster = start(5, 3))
        {
            cluster.get(1).nodetoolResult("accord", "mark_stale", "4").asserts().success();
            stop(cluster, 5);
            assertRemovalRefused(cluster, 5, "mark_rejoining");
        }
    }

    @Test
    public void testTwoReplicas() throws Throwable
    {
        try (Cluster cluster = start(4, 2))
        {
            stop(cluster, 4);
            assertRemovalRefused(cluster, 4, "mark_hard_removed 4");

            cluster.get(2).nodetoolResult("removenode", "4", "--force", "--skip-accord-wait").asserts().success();
            assertFalse(isStale(cluster, 4));
            cluster.get(2).nodetoolResult("accord", "mark_hard_removed", "4").asserts().success();
            for (int node = 1; node <= 3; node++)
                spinUntilTrue(cluster.get(node).callsOnInstance(AccordDecommissionTestBase::isReady)::call, WAIT_SECONDS);
            assertReads(cluster, 1, 0);
            write(cluster, 1, 1);
            assertReads(cluster, 3, 1);
        }
    }

    @Test
    public void testOneReplica() throws Throwable
    {
        try (Cluster cluster = start(4, 1))
        {
            stop(cluster, 4);
            assertRemovalRefused(cluster, 4, "only replica");
        }
    }

    private static void assertRemovalRefused(Cluster cluster, int node, String error)
    {
        IInvokableInstance instance = cluster.get(2);
        long epoch = epoch(instance);
        instance.nodetoolResult("removenode", Integer.toString(node), "--force").asserts().failure().errorContains(error).errorContains("Nothing has been changed");
        assertEquals(epoch, epoch(instance));
        assertTrue(instance.callOnInstance(() -> ClusterMetadata.current().inProgressSequences.isEmpty()));
    }
}
