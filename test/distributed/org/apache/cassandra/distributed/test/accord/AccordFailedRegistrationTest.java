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

import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import com.google.common.base.Throwables;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.awaitility.Awaitility;
import org.junit.Test;

import accord.local.Command;
import accord.local.RedundantBefore;
import accord.local.cfk.CommandsForKey;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.primitives.Ranges;
import accord.primitives.Status;
import accord.primitives.TxnId;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.AccordKeyspace.CommandsForKeyAccessor;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.api.TokenKey;

import static accord.local.durability.DurabilityService.SyncLocal.NoLocal;
import static accord.local.durability.DurabilityService.SyncLocal.Self;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.service.accord.AccordService.getBlocking;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AccordFailedRegistrationTest extends TestBaseImpl
{
    private static final int ROWS = 100;
    private static final String ERROR = "Accord could not update what (\\S+) waits for, or what waits for it, in table .*\\.t\\.";

    @Test
    public void testRestartRepeatsFailedRegistration() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                               .set("accord.enabled", true)
                                                               .set("storage_compatibility_mode", "NONE")
                                                               .set("accord.command_store_shard_count", 1)
                                                               .set("accord.cache_size", "0MiB") // so that a task of its own registers with the keys
                                                               .set("accord.shutdown_grace_period", "10s"))
                                             .withInstanceInitializer(FailLoad::install)
                                             .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> "injected failure".equals(Throwables.getRootCause(t).getMessage()));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            IInvokableInstance node = cluster.get(1);
            insertAll(cluster);
            awaitShardBounds(node);
            insertAll(cluster);

            node.runOnInstance(() -> FailLoad.enabled = true);
            cluster.get(2).runOnInstance(() -> {
                TableMetadata metadata = Keyspace.open(KEYSPACE).getColumnFamilyStore("t").metadata();
                Ranges ranges = Ranges.single(TokenRange.fullRange(metadata.id, metadata.partitioner));
                getBlocking(AccordService.instance().sync(null, TxnId.NONE, ranges, null, null, NoLocal, SyncRemote.Quorum, UnknownReadable, 1L, TimeUnit.MINUTES));
            });
            Util.spinAssertEquals(false, () -> node.logs().grep(ERROR).getResult().isEmpty(), 30);
            node.runOnInstance(() -> FailLoad.enabled = false);

            Matcher error = Pattern.compile(ERROR).matcher(node.logs().grep(ERROR).getResult().get(0));
            assertTrue(error.find());
            String txnId = error.group(1);
            Util.spinAssertEquals(true, () -> isApplied(cluster.get(2), txnId) && isApplied(cluster.get(3), txnId), 30);
            assertFalse(isApplied(node, txnId));

            node.shutdown().get();
            node.startup();
            Util.spinAssertEquals(true, () -> isApplied(node, txnId), 60);
        }
    }

    /**
     * Accord has cleaned up behind its bounds, as on a cluster that has run for a while
     */
    private static void awaitShardBounds(IInvokableInstance node)
    {
        node.runOnInstance(() -> {
            AccordService accord = (AccordService) AccordService.instance();
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("t");
            Ranges ranges = Ranges.single(TokenRange.fullRange(cfs.metadata().id, cfs.metadata().partitioner));
            getBlocking(accord.sync(null, TxnId.NONE, ranges, null, null, Self, SyncRemote.All, UnknownReadable, 1L, TimeUnit.MINUTES));
            // the bounds wait for a flush of the table
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            Awaitility.await().until(() -> Stream.of(accord.node().commandStores().all())
                                                 .allMatch(store -> store.unsafeGetRedundantBefore().min(ranges, RedundantBefore.Bounds::cleanCfkBefore).hlc() > 0));
        });
    }

    private static void insertAll(Cluster cluster)
    {
        for (int k = 0; k < ROWS; k++)
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, 1)"), ConsistencyLevel.QUORUM, k);
    }

    private static boolean isApplied(IInvokableInstance node, String id)
    {
        return node.callOnInstance(() -> {
            TxnId txnId = TxnId.parse(id);
            AtomicBoolean applied = new AtomicBoolean();
            ((AccordService) AccordService.instance()).node().commandStores().forAllUnsafe(store -> {
                Command command = ((AccordCommandStore) store).loadCommand(txnId);
                if (command != null && command.hasBeen(Status.Applied))
                    applied.set(true);
            });
            return applied.get();
        });
    }

    public static class FailLoad
    {
        static volatile boolean enabled;

        static void install(ClassLoader classLoader, int num)
        {
            if (num != 1)
                return;
            new ByteBuddy().rebase(CommandsForKeyAccessor.class)
                           .method(named("load").and(takesArguments(2)))
                           .intercept(MethodDelegation.to(FailLoad.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static CommandsForKey load(@Argument(0) int commandStoreId, @Argument(1) TokenKey key, @SuperCall Callable<CommandsForKey> zuper) throws Exception
        {
            if (enabled)
                throw new RuntimeException("injected failure");
            return zuper.call();
        }
    }
}
