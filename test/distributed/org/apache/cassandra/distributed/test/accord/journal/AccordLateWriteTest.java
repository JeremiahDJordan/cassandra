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

package org.apache.cassandra.distributed.test.accord.journal;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.implementation.bind.annotation.This;

import org.junit.Test;

import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChains;
import accord.utils.async.Cancellable;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.memtable.Flushing;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.accord.AccordCommandStores;
import org.apache.cassandra.service.accord.txn.TxnWrite;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.Throwables.anyCauseMatches;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class AccordLateWriteTest extends TestBaseImpl
{
    /**
     * The flush at the stop of the command stores contains the late write and fails, a later one does not
     */
    @Test
    public void testFailedFlushAtStop() throws Throwable
    {
        testLateWrite("shutdownStores", 1);
    }

    /**
     * The late write comes after the flush at the stop of the command stores, and the node is killed before the next one
     */
    @Test
    public void testKilledAfterStop() throws Throwable
    {
        testLateWrite("awaitStoreTermination", Integer.MAX_VALUE);
    }

    /**
     * The drain flushes the late write, but the change of commands_for_key is not saved any more
     */
    @Test
    public void testFlushedByDrain() throws Throwable
    {
        testLateWrite("awaitStoreTermination", 0);
    }

    @Test
    public void testDrainWithoutLateWrite() throws Throwable
    {
        try (Cluster cluster = start())
        {
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (2, 2)"), ConsistencyLevel.QUORUM);
            cluster.get(1).nodetoolResult("drain").asserts().success();
            assertFalse(cluster.get(1).logs().grep("Written safe replay markers").getResult().isEmpty());
            restart(cluster);
        }
    }

    /**
     * The table of an index is flushed after its base table, which is what the command stores wait for
     */
    @Test
    public void testDrainWithSlowFlushOfIndex() throws Throwable
    {
        try (Cluster cluster = start("CREATE INDEX idx ON %s.tbl (v) USING 'legacy_local_table'"))
        {
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (2, 2)"), ConsistencyLevel.QUORUM);
            cluster.get(1).runOnInstance(() -> BB.delayIndex = true);
            cluster.get(1).nodetoolResult("drain").asserts().success();
            assertFalse(cluster.get(1).logs().grep("Written safe replay markers").getResult().isEmpty());
            restart(cluster);
        }
    }

    private static void testLateWrite(String writeAfter, int failedFlushes) throws Throwable
    {
        try (Cluster cluster = start())
        {
            cluster.get(1).flush(KEYSPACE);

            cluster.get(1).runOnInstance(() -> {
                BB.failedFlushes.set(failedFlushes);
                BB.writeAfter = writeAfter;
            });
            CompletableFuture<?> write = CompletableFuture.runAsync(() -> cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (2, 2)"), ConsistencyLevel.QUORUM));
            assertTrue(cluster.get(1).callOnInstance(() -> await(BB.waiting)));
            cluster.get(1).nodetoolResult("drain").asserts().success();
            write.exceptionally(failure -> null).get(1, TimeUnit.MINUTES);
            restart(cluster);
        }
    }

    private static Cluster start(String... ddls) throws Throwable
    {
        Cluster cluster = init(Cluster.build(1)
                                      .withInstanceInitializer(BB::install)
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("accord.catchup_on_start", "false")
                                                        .set("disk_failure_policy", "ignore"))
                                      .start());
        cluster.setUncaughtExceptionsFilter(t -> anyCauseMatches(t, cause -> "injected failure".equals(cause.getMessage()) || cause instanceof RejectedExecutionException));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
        for (String ddl : ddls)
            cluster.schemaChange(withKeyspace(ddl));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"), ConsistencyLevel.QUORUM);
        // an insert is acknowledged before it is applied
        assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.tbl WHERE k = 1"), ConsistencyLevel.QUORUM), row(1, 1));
        return cluster;
    }

    private static void restart(Cluster cluster) throws Throwable
    {
        cluster.get(1).shutdown().get(2, TimeUnit.MINUTES);
        cluster.get(1).startup();
        for (int k = 1; k <= 2; k++)
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.tbl WHERE k = ?"), ConsistencyLevel.QUORUM, k), row(k, k));
    }

    private static boolean await(CountDownLatch latch)
    {
        try
        {
            return latch.await(1, TimeUnit.MINUTES);
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }

    public static class BB
    {
        static volatile String writeAfter;
        static volatile boolean delayIndex;
        static final AtomicInteger failedFlushes = new AtomicInteger();
        static final CountDownLatch waiting = new CountDownLatch(1);
        static final CountDownLatch stopped = new CountDownLatch(1);
        static final CountDownLatch terminated = new CountDownLatch(1);
        static final CountDownLatch written = new CountDownLatch(1);

        static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(TxnWrite.class)
                           .method(named("applyDirect"))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(AccordCommandStores.class)
                           .method(named("shutdownStores").or(named("awaitStoreTermination")))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(Flushing.class)
                           .method(named("flushRunnables").and(takesArguments(3)))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static AsyncChain<Void> applyDirect(@SuperCall Callable<AsyncChain<Void>> zuper) throws Exception
        {
            AsyncChain<Void> write = zuper.call();
            if (writeAfter == null)
                return write;

            waiting.countDown();
            return new AsyncChains.Head<>()
            {
                @Override
                protected Cancellable start(BiConsumer<? super Void, Throwable> callback)
                {
                    new Thread(() -> {
                        await(stopped);
                        write.begin((success, failure) -> {
                            callback.accept(success, failure);
                            written.countDown();
                        });
                    }).start();
                    return null;
                }
            };
        }

        @SuppressWarnings("unused")
        public static Set<TableId> shutdownStores(@This AccordCommandStores commandStores, @SuperCall Callable<Set<TableId>> zuper) throws Exception
        {
            Set<TableId> result = zuper.call();
            commandStores.waitForQuiescence(); // they would wait for the flush of a write that comes before they stop
            maybeWrite("shutdownStores");
            return result;
        }

        @SuppressWarnings("unused")
        public static boolean awaitStoreTermination(@SuperCall Callable<Boolean> zuper) throws Exception
        {
            boolean result = zuper.call();
            terminated.countDown();
            maybeWrite("awaitStoreTermination");
            return result;
        }

        private static void maybeWrite(String after)
        {
            if (after.equals(writeAfter))
            {
                stopped.countDown();
                await(written);
            }
        }

        @SuppressWarnings("unused")
        public static List<?> flushRunnables(@Argument(0) ColumnFamilyStore cfs, @SuperCall Callable<List<?>> zuper) throws Exception
        {
            if (delayIndex && cfs.isIndex())
            {
                await(terminated);
                TimeUnit.SECONDS.sleep(1); // after the state would have been saved
            }
            if (cfs.getKeyspaceName().equals(KEYSPACE) && written.getCount() == 0 && failedFlushes.getAndDecrement() > 0)
                throw new FSWriteError(new IOException("injected failure"), new File("injected"));
            return zuper.call();
        }
    }
}
