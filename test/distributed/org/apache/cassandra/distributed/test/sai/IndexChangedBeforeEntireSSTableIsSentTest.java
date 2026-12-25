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

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.db.streaming.CassandraOutgoingFile;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The files of an SSTable change on the sender after it has announced the ones it streams, and before it sends them.
 */
public class IndexChangedBeforeEntireSSTableIsSentTest extends TestBaseImpl
{
    private static final String INDEX = "tbl_v";

    @Test
    public void testIndexBuiltBeforeEntireSSTableIsSent() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            NodeToolResult rebuild = rebuildAndChangeIndex(cluster, () -> createIndex(cluster));

            rebuild.asserts().success();
            assertThat(cluster.get(2).logs().grep("Incoming stream entireSSTable=true").getResult()).isNotEmpty();
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT pk, v FROM %s.tbl WHERE v = 2")), row(1, 2));
        }
    }

    @Test
    public void testIndexDroppedBeforeEntireSSTableIsSent() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            createIndex(cluster);
            NodeToolResult rebuild = rebuildAndChangeIndex(cluster, () -> cluster.schemaChange(withKeyspace("DROP INDEX %s." + INDEX)));

            rebuild.asserts().failure();
            assertThat(cluster.get(1).logs().grep("Entire SSTable streaming expects .*, but the SSTable no longer has it").getResult()).isNotEmpty();
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT pk, v FROM %s.tbl")));
        }
    }

    private static Cluster startCluster() throws IOException
    {
        Cluster cluster = init(Cluster.build(2)
                                      .withConfig(c -> c.with(NETWORK, GOSSIP).set("stream_entire_sstables", true))
                                      .withInstanceInitializer((cl, num) -> {
                                          if (num == 1)
                                              BBHelper.install(cl);
                                      })
                                      .start());
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
        return cluster;
    }

    private static void createIndex(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE INDEX " + INDEX + " ON %s.tbl(v) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
    }

    /** Rebuilds node 2 from node 1, which changes the index after it has planned the stream and before it sends the SSTable. */
    private static NodeToolResult rebuildAndChangeIndex(Cluster cluster, Runnable changeIndex) throws Exception
    {
        cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 2)"));
        cluster.get(1).flush(KEYSPACE);

        CompletableFuture<NodeToolResult> rebuild = CompletableFuture.supplyAsync(() -> cluster.get(2).nodetoolResult("rebuild", "--keyspace", KEYSPACE));
        assertThat(cluster.get(1).callOnInstance(() -> BBHelper.sending.awaitUninterruptibly(1, TimeUnit.MINUTES))).isTrue();
        changeIndex.run();
        cluster.get(1).runOnInstance(() -> BBHelper.proceed.decrement());
        return rebuild.get(1, TimeUnit.MINUTES);
    }

    public static class BBHelper
    {
        static final CountDownLatch sending = CountDownLatch.newCountDownLatch(1);
        static final CountDownLatch proceed = CountDownLatch.newCountDownLatch(1);

        @SuppressWarnings("unused")
        public static void write(@SuperCall Callable<Void> zuper) throws Exception
        {
            sending.decrement();
            assertThat(proceed.awaitUninterruptibly(2, TimeUnit.MINUTES)).isTrue();
            zuper.call();
        }

        static void install(ClassLoader classLoader)
        {
            new ByteBuddy().rebase(CassandraOutgoingFile.class)
                           .method(named("write").and(takesArguments(3)))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }
    }
}
