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

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.exceptions.RequestTimeoutException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.AssertionUtils;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopUnchecked;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertTrue;

public class RestartTest extends TestBaseImpl
{
    @Test
    public void test() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2).withDataDirCount(1).start()))
        {
            FBUtilities.waitOnFuture(cluster.get(2).shutdown());
            FBUtilities.waitOnFuture(cluster.get(1).shutdown());
            cluster.get(1).startup();
            cluster.get(2).startup();
        }
    }

    /**
     * Node 1 must not get an answer from node 2, the only replica, before node 2 has replayed its commit log.
     */
    @Test
    public void testRequestsDuringCommitLogReplay() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2).withInstanceInitializer(BlockedReplay::install).start(), 1))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, c counter)"));
            // a leader of counter updates has to accept clients, which nodes without native transport don't report
            cluster.get(1).runOnInstance(() -> {
                for (InetAddressAndPort endpoint : ClusterMetadata.current().directory.allJoinedEndpoints())
                    Gossiper.instance.injectApplicationState(endpoint, ApplicationState.RPC_READY, StorageService.instance.valueFactory.rpcReady(true));
            });
            String update = withKeyspace("UPDATE %s.tbl SET c = c + 1 WHERE pk = ?");
            String select = withKeyspace("SELECT c FROM %s.tbl WHERE pk = ?");
            for (int i = 0; i < 5; i++)
                for (int pk = 0; pk < 20; pk++)
                    cluster.coordinator(1).execute(update, ConsistencyLevel.ONE, pk);
            Object pk = cluster.get(2).executeInternal(withKeyspace("SELECT pk FROM %s.tbl"))[0][0];

            restartWithBlockedReplay(cluster.get(2), () -> {
                for (String query : List.of(update, select))
                    assertThatThrownBy(() -> cluster.coordinator(1).execute(query, ConsistencyLevel.ONE, pk))
                        .is(AssertionUtils.isInstanceof(RequestTimeoutException.class));
            });

            assertRows(cluster.coordinator(1).execute(select, ConsistencyLevel.ONE, pk), row(5L));
        }
    }

    @Test
    public void testDaemonListensAfterCommitLogReplay() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK))
                                           .withInstanceInitializer(BlockedReplay::install)
                                           .start()))
        {
            InetSocketAddress address = cluster.get(1).broadcastAddress();
            cluster.get(1).config().set(Constants.KEY_DTEST_FULL_STARTUP, true);
            restartWithBlockedReplay(cluster.get(1), () -> {
                assertThatThrownBy(() -> connect(address)).isInstanceOf(ConnectException.class);
            });
            connect(address);
        }
    }

    private static void connect(InetSocketAddress address) throws IOException
    {
        try (Socket socket = new Socket())
        {
            socket.connect(address);
        }
    }

    private static void restartWithBlockedReplay(IInvokableInstance instance, Runnable duringReplay) throws Exception
    {
        stopUnchecked(instance);
        BlockedReplay.State.block();
        Future<?> startup = CompletableFuture.runAsync(instance::startup);
        try
        {
            assertTrue(BlockedReplay.State.blocked.await(2, TimeUnit.MINUTES));
            duringReplay.run();
        }
        finally
        {
            BlockedReplay.State.released.countDown();
        }
        startup.get(2, TimeUnit.MINUTES);
    }

    public static class BlockedReplay
    {
        static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(CommitLog.class)
                           .method(named("recoverSegmentsOnDisk"))
                           .intercept(MethodDelegation.to(BlockedReplay.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static int recoverSegmentsOnDisk(@SuperCall Callable<Integer> zuper) throws Exception
        {
            State.blocked.countDown();
            State.released.await();
            return zuper.call();
        }

        @Shared
        public static class State
        {
            public static volatile CountDownLatch blocked = new CountDownLatch(0);
            public static volatile CountDownLatch released = new CountDownLatch(0);

            public static void block()
            {
                released = new CountDownLatch(1);
                blocked = new CountDownLatch(1);
            }
        }
    }
}
