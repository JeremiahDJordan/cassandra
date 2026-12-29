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

import java.util.Collections;

import com.google.common.base.Throwables;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.SimpleSeedProvider;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertNotEquals;

/**
 * An empty node joins at the address of a node that has left.
 */
public class AccordAddressReuseTest extends TestBaseImpl
{
    private static final int KEYS = 100;

    static
    {
        // the leak detector starts after two minutes, and needs more heap than several nodes leave
        CassandraRelevantProperties.TEST_DEBUG_REF_COUNT.setBoolean(false);
    }

    @Test
    public void testAfterDecommission() throws Throwable
    {
        testAddressReuse(4, false);
    }

    /**
     * The metadata was initialized on the node that leaves.
     */
    @Test
    public void testAfterDecommissionOfFirstNode() throws Throwable
    {
        testAddressReuse(1, false);
    }

    /**
     * The new node was started once before the other one was removed, and has saved the metadata of that time.
     */
    @Test
    public void testAfterRemoveNode() throws Throwable
    {
        testAddressReuse(4, true);
    }

    private static void testAddressReuse(int node, boolean removeNode) throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(4)
                                           .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("accord.command_store_shard_count", 2)
                                                             .set("accord.queue_shard_count", 2)
                                                             .set("write_request_timeout", "20s")
                                                             .set("read_request_timeout", "20s")
                                                             .set("seed_provider", new ParameterizedClass(SimpleSeedProvider.class.getName(),
                                                                                                          Collections.singletonMap("seeds", "127.0.0.1,127.0.0.2"))))
                                           .start(), 3))
        {
            // nodes that take over the ranges can still ask the node that has left for data, and the new one at its address refuses
            cluster.setUncaughtExceptionsFilter(t -> Throwables.getStackTraceAsString(t).contains("AbstractFetchCoordinator$FetchResponse"));
            for (String mode : new String[]{ "full", "mixed_reads" })
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl_" + mode + " (k int PRIMARY KEY, v int) WITH transactional_mode='" + mode + "'"));
            writeAndRead(cluster, 0);

            IInvokableInstance left = cluster.get(node);
            String hostId = left.callOnInstance(() -> SystemKeyspace.getLocalHostId().toString());
            if (!removeNode)
                left.nodetoolResult("decommission").asserts().success();
            ClusterUtils.stopUnchecked(left);
            ClusterUtils.getDirectories(left).forEach(File::tryDeleteRecursive);
            cluster.unsafeRemoveNode(left);

            IInvokableInstance added = cluster.bootstrap(cluster.createInstanceConfig(node)
                                                                .set("auto_bootstrap", true)
                                                                .set(Constants.KEY_DTEST_FULL_STARTUP, !removeNode)
                                                                .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false));
            if (removeNode)
            {
                assertThatThrownBy(added::startup).hasMessageContaining("already exists, cancelling join");
                ClusterUtils.stopUnchecked(added);
                cluster.get(1).nodetoolResult("removenode", hostId, "--force").asserts().success();
            }
            added.startup();
            assertNotEquals(hostId, added.callOnInstance(() -> SystemKeyspace.getLocalHostId().toString()));
            writeAndRead(cluster, 1);
        }
    }

    private static void writeAndRead(Cluster cluster, int round)
    {
        for (String table : new String[]{ "tbl_full", "tbl_mixed_reads" })
        {
            for (int node = 1; node <= 4 && round > 0; node++)
                assertValues(cluster, table, node, round - 1);
            for (int k = 0; k < KEYS; k++)
                cluster.coordinator(4).execute(withKeyspace("INSERT INTO %s." + table + " (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, round);
            for (int node = 1; node <= 4; node++)
                assertValues(cluster, table, node, round);
        }
    }

    private static void assertValues(Cluster cluster, String table, int node, int expected)
    {
        for (int k = 0; k < KEYS; k++)
            assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT k, v FROM %s." + table + " WHERE k = ?"), ConsistencyLevel.QUORUM, k),
                       row(k, expected));
    }
}
