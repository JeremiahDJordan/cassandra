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

package org.apache.cassandra.distributed.test.ring;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.impl.DistributedTestSnitch;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.RangeRelocator;
import org.apache.cassandra.service.StorageService;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.RING_DELAY;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;

public class WritesDuringMoveAndDecommissionTest extends TestBaseImpl
{
    static
    {
        RING_DELAY.setLong(5000);
    }

    @Test
    public void testWriteToNodePendingForOverlappingRanges() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(5)
                                        .withoutVNodes()
                                        .withTokenSupplier(node -> node * 10L)
                                        .withConfig(config -> config.with(NETWORK, GOSSIP))
                                        .withInstanceInitializer(BB::install)
                                        .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk blob PRIMARY KEY, v int)");

            // node3 is pending for (10, 20] as node2 leaves and for (50, 20] as node1 moves to 45
            CompletableFuture<Void> decommission = CompletableFuture.runAsync(() -> cluster.get(2).nodetoolResult("decommission").asserts().success());
            cluster.get(2).runOnInstance(() -> Uninterruptibles.awaitUninterruptibly(BB.leaving, 1, TimeUnit.MINUTES));
            CompletableFuture<Void> move = CompletableFuture.runAsync(() -> cluster.get(1).nodetoolResult("move", "45").asserts().success());
            cluster.get(1).runOnInstance(() -> Uninterruptibles.awaitUninterruptibly(BB.moving, 1, TimeUnit.MINUTES));
            try
            {
                await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(4).appliesOnInstance((InetSocketAddress node3) -> {
                    InetAddressAndPort endpoint = DistributedTestSnitch.toCassandraInetAddressAndPort(node3);
                    return StorageService.instance.getTokenMetadata().getPendingRanges(KEYSPACE, endpoint).size() == 2;
                }).apply(cluster.get(3).broadcastAddress()));

                ByteBuffer key = Murmur3Partitioner.LongToken.keyForToken(new Murmur3Partitioner.LongToken(15));
                cluster.coordinator(4).execute("INSERT INTO " + KEYSPACE + ".tbl (pk, v) VALUES (?, 1)", ConsistencyLevel.ALL, key);
                assertRows(cluster.get(3).executeInternal("SELECT v FROM " + KEYSPACE + ".tbl WHERE pk = ?", key), row(1));
            }
            finally
            {
                cluster.get(1).runOnInstance(() -> BB.move.countDown());
                cluster.get(2).runOnInstance(() -> BB.leave.countDown());
            }
            move.join();
            decommission.join();
        }
    }

    public static class BB
    {
        public static final CountDownLatch moving = new CountDownLatch(1);
        public static final CountDownLatch move = new CountDownLatch(1);
        public static final CountDownLatch leaving = new CountDownLatch(1);
        public static final CountDownLatch leave = new CountDownLatch(1);

        private static void install(ClassLoader cl, Integer node)
        {
            if (node == 1)
            {
                new ByteBuddy().rebase(RangeRelocator.class)
                               .method(named("calculateToFromStreams"))
                               .intercept(MethodDelegation.to(BB.class))
                               .make()
                               .load(cl, ClassLoadingStrategy.Default.INJECTION);
            }
            else if (node == 2)
            {
                new ByteBuddy().rebase(StorageService.class)
                               .method(named("leaveRing"))
                               .intercept(MethodDelegation.to(BB.class))
                               .make()
                               .load(cl, ClassLoadingStrategy.Default.INJECTION);
            }
        }

        public static void calculateToFromStreams(@SuperCall Runnable zuper)
        {
            moving.countDown();
            Uninterruptibles.awaitUninterruptibly(move, 1, TimeUnit.MINUTES);
            zuper.run();
        }

        public static void leaveRing(@SuperCall Runnable zuper)
        {
            leaving.countDown();
            Uninterruptibles.awaitUninterruptibly(leave, 1, TimeUnit.MINUTES);
            zuper.run();
        }
    }
}
