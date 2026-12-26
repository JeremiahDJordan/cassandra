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
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import com.google.common.base.Throwables;
import com.google.common.util.concurrent.Uninterruptibles;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.Config.DiskFailurePolicy;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.memtable.Flushing;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertFalse;

public class AccordFailedFlushTest extends TestBaseImpl
{
    @Test
    public void testRestartAfterFailedFlush() throws Throwable
    {
        test(DiskFailurePolicy.ignore);
    }

    @Test
    public void testRestartAfterFailedFlushWithPolicyStop() throws Throwable
    {
        test(DiskFailurePolicy.stop);
    }

    /**
     * A later flush must not report the writes as durable that are only in the memtable whose flush has failed
     */
    private void test(DiskFailurePolicy policy) throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                               .set("storage_compatibility_mode", "NONE")
                                                               .set("accord.enabled", true)
                                                               .set("accord.shard_durability_cycle", "5s")
                                                               .set("accord.global_durability_cycle", "5s")
                                                               .set("accord.durability_txnid_lag", "1s")
                                                               .set("accord.durability_flush_interval", "1s")
                                                               .set("accord.shutdown_grace_period", "10s") // the node can't stop cleanly, and waits for this
                                                               .set("disk_failure_policy", policy.name()))
                                             .withInstanceInitializer(FailFlush::install)
                                             .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> "injected failure".equals(Throwables.getRootCause(t).getMessage()));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            IInvokableInstance node = cluster.get(1);
            node.runOnInstance(() -> FailFlush.enabled = true);
            insert(cluster, 0);
            Util.spinAssertEquals(true, () -> hasRow(node, 0), 30);
            node.runOnInstance(() -> {
                try
                {
                    Keyspace.open(KEYSPACE).getColumnFamilyStore("t").forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
                }
                catch (RuntimeException e)
                {
                    // expected
                }
            });
            assertFalse(node.callOnInstance(() -> FailFlush.enabled));

            // several durability cycles, each with a flush that succeeds
            for (int k = 1; k <= 40; k++)
            {
                insert(cluster, k);
                Uninterruptibles.sleepUninterruptibly(500, TimeUnit.MILLISECONDS);
            }

            assertFalse(node.logs().grep("can't report its writes to .* as durable").getResult().isEmpty());

            node.shutdown().get();
            node.startup();
            for (int k = 0; k <= 40; k++)
            {
                int key = k;
                Util.spinAssertEquals(true, () -> hasRow(node, key), 30);
            }
        }
    }

    private static void insert(Cluster cluster, int k)
    {
        cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, 1)"), ConsistencyLevel.QUORUM, k);
    }

    private static boolean hasRow(IInvokableInstance node, int k)
    {
        return node.executeInternal(withKeyspace("SELECT * FROM %s.t WHERE k = ?"), k).length == 1;
    }

    public static class FailFlush
    {
        static volatile boolean enabled;

        static void install(ClassLoader classLoader, int num)
        {
            if (num != 1)
                return;
            new ByteBuddy().rebase(Flushing.class)
                           .method(named("flushRunnables").and(takesArguments(3)))
                           .intercept(MethodDelegation.to(FailFlush.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static List<?> flushRunnables(@Argument(0) ColumnFamilyStore cfs, @SuperCall Callable<List<?>> zuper) throws Exception
        {
            if (enabled && cfs.name.equals("t"))
            {
                enabled = false;
                throw new FSWriteError(new IOException("injected failure"), new File("injected"));
            }
            return zuper.call();
        }
    }
}
