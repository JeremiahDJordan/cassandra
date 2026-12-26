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
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordOperations;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.IAccordService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.Util.spinUntilSuccess;
import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RequiresClusterMetadataService
public class AccordAbortedBootstrapTest extends TestBaseImpl
{
    private static final int KEYS = 24;

    @Test
    public void testReplace() throws Throwable
    {
        try (Cluster cluster = start(4, node -> node > 4 ? 2 : node))
        {
            boolean[] replaced = keysOf(cluster, 2);
            stop(cluster, cluster.get(2));
            failBootstrap(cluster, 5);
            IInvokableInstance failed = ClusterUtils.replaceHostAndStart(cluster, cluster.get(2));
            assertThat(needsReplacedNode(failed)).isFalse();
            abort(cluster, failed, () -> {
                int open = 0;
                for (int k = 0; k < KEYS; k++)
                {
                    int key = k;
                    if (!replaced[k])
                        write(cluster, 1, k, 1);
                    // two of the four replicas since the replacement are left, so the outcome of these transactions stays open
                    else if (open++ < 4)
                        assertThatThrownBy(() -> write(cluster, 1, key, 1)).as("key " + key).isInstanceOf(RuntimeException.class);
                }
                assertThat(open).isBetween(4, KEYS - 1);
            });
            // two are enough now, as the one that failed is hard removed, also to recover the transactions from before
            for (int k = 0; k < KEYS; k++)
            {
                int key = k;
                spinUntilSuccess(() -> write(cluster, 1, key, 2), 300);
            }
            assertKeys(cluster, 1, 2);

            // the next replacement doesn't need the replaced node either
            CompletableFuture<IInvokableInstance> replacement = CompletableFuture.supplyAsync(() -> ClusterUtils.replaceHostAndStart(cluster, cluster.get(2), (i, p) -> {}, c -> c.set("accord.retry_join_bootstrap", "5s*attempts,attempts=20")));
            assertThat(needsReplacedNode(replacement.get(10, TimeUnit.MINUTES))).isFalse();
            assertKeys(cluster, 6, 2);
        }
    }

    @Test
    public void testJoinWithReplicaDown() throws Throwable
    {
        try (Cluster cluster = start(3, node -> node))
        {
            failBootstrap(cluster, 4);
            IInvokableInstance failed = ClusterUtils.addInstance(cluster, cluster.get(1).config(), c -> c.set("auto_bootstrap", true));
            failed.startup();
            stop(cluster, cluster.get(3));
            abort(cluster, failed, () -> {});
        }
    }

    @Test
    public void testAccordNotStarted() throws Throwable
    {
        try (Cluster cluster = start(3, node -> node))
        {
            cluster.get(2).runOnInstance(() -> {
                IAccordService service = AccordService.instance();
                AccordService.unsafeSetNoop();
                try
                {
                    assertThatThrownBy(() -> AccordOperations.instance.markAborted(new NodeId(4))).hasMessageContaining("mark_hard_removed 4").hasMessageContaining("not started");
                }
                finally
                {
                    AccordService.unsafeSetNewAccordService(service);
                }
            });
        }
    }

    private interface TokenIndex
    {
        int of(int node);
    }

    private static Cluster start(int nodes, TokenIndex index) throws Throwable
    {
        TokenSupplier tokens = TokenSupplier.evenlyDistributedTokens(4, 1);
        Cluster cluster = init(Cluster.build(nodes)
                                      .withTokenSupplier((TokenSupplier) node -> tokens.tokens(index.of(node)))
                                      .withConfig(c -> c.with(NETWORK, GOSSIP).set("accord.retry_join_bootstrap", "1s,attempts=1"))
                                      .start(), 3);
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
        for (int k = 0; k < KEYS; k++)
            write(cluster, 1, k, 0);
        return cluster;
    }

    private static boolean needsReplacedNode(IInvokableInstance instance)
    {
        return !instance.logs().grep("Can't finish the bootstrap for Accord yet").getResult().isEmpty();
    }

    private static void failBootstrap(Cluster cluster, int node)
    {
        cluster.filters().verbs(Verb.ACCORD_GET_MAX_CONFLICT_REQ.id).from(node).drop();
    }

    private static boolean[] keysOf(Cluster cluster, int node)
    {
        boolean[] keys = new boolean[KEYS];
        for (int k = 0; k < KEYS; k++)
        {
            int key = k;
            keys[k] = cluster.get(node).callOnInstance(() -> StorageService.instance.getNaturalReplicasForToken(KEYSPACE, Int32Type.instance.decompose(key))
                                                                                  .endpoints().contains(FBUtilities.getBroadcastAddressAndPort()));
        }
        return keys;
    }

    private static void write(Cluster cluster, int coordinator, int k, int v)
    {
        cluster.coordinator(coordinator).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, v);
    }

    private static void abort(Cluster cluster, IInvokableInstance failed, Runnable beforeAbort)
    {
        String id = nodeId(failed);
        stop(cluster, failed);
        beforeAbort.run();
        cluster.filters().reset();
        cluster.get(1).nodetoolResult("abortbootstrap", "--node", id).asserts().success();
        cluster.get(1).nodetoolResult("accord", "mark_hard_removed", id).asserts().failure().errorContains("it already is");
    }

    private static String nodeId(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> Integer.toString(ClusterMetadata.current().myNodeId().id()));
    }

    private static void stop(Cluster cluster, IInvokableInstance instance)
    {
        ClusterUtils.stopUnchecked(instance);
        String address = instance.config().broadcastAddress().getAddress().getHostAddress();
        cluster.get(1).runOnInstance(() -> spinUntilTrue(() -> Gossiper.instance.getLiveMembers().stream().noneMatch(e -> e.getHostAddress(false).equals(address)), 60));
    }

    private static void assertKeys(Cluster cluster, int coordinator, int expected)
    {
        for (int k = 0; k < KEYS; k++)
            assertRows(cluster.coordinator(coordinator).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, k), row(k, expected));
    }
}
