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

package org.apache.cassandra.distributed.test;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.snapshot.SnapshotManager;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.distributed.action.GossipHelper.withProperty;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertTrue;

public class JoiningNodeAutoSnapshotTest extends TestBaseImpl
{
    /**
     * A node that joins with nodetool join takes the automatic snapshots, and refuses nodetool snapshot.
     */
    @Test
    public void testTruncateAndDrop() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                             .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                             .withConfig(config -> config.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "NONE"))
                                             .withInstanceInitializer(BBHelper::install)
                                             .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.truncated (id int PRIMARY KEY)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.dropped (id int PRIMARY KEY)"));

            IInvokableInstance joining = cluster.bootstrap(cluster.newInstanceConfig().set("auto_bootstrap", true));
            withProperty(JOIN_RING, false, () -> joining.startup(cluster));
            CompletableFuture<NodeToolResult> join = CompletableFuture.supplyAsync(() -> joining.nodetoolResult("join"));
            try
            {
                assertTrue(Join.started.await(1, TimeUnit.MINUTES));
                joining.nodetoolResult("snapshot", KEYSPACE).asserts().failure().errorContains("Cannot snapshot until bootstrap completes");
                cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.truncated"), ConsistencyLevel.ALL);
                cluster.coordinator(1).execute(withKeyspace("DROP TABLE %s.dropped"), ConsistencyLevel.ALL);
                for (String table : new String[]{ "truncated", "dropped" })
                    await().atMost(1, TimeUnit.MINUTES)
                           .until(() -> joining.callOnInstance(() -> SnapshotManager.instance.exists(snapshot -> snapshot.getTableName().equals(table))));
            }
            finally
            {
                Join.proceed.countDown();
            }
            join.get(2, TimeUnit.MINUTES).asserts().success();
        }
    }

    @Shared
    public static class Join
    {
        public static final CountDownLatch started = new CountDownLatch(1);
        public static final CountDownLatch proceed = new CountDownLatch(1);
    }

    public static class BBHelper
    {
        static void install(ClassLoader cl, int nodeNumber)
        {
            if (nodeNumber != 3)
                return;
            new ByteBuddy().rebase(StorageService.class)
                           .method(named("markViewsAsBuilt"))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void markViewsAsBuilt(@SuperCall Callable<Void> zuper) throws Exception
        {
            Join.started.countDown();
            Join.proceed.await();
            zuper.call();
        }
    }
}
