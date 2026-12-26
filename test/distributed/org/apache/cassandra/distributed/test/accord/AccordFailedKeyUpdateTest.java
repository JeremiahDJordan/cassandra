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

import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentSkipListSet;

import com.google.common.base.Throwables;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import accord.local.SafeCommandStore;
import accord.primitives.Status;
import accord.primitives.TxnId;
import accord.primitives.Unseekables;

import org.apache.cassandra.Util;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArgument;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class AccordFailedKeyUpdateTest extends TestBaseImpl
{
    // more than one task updates at once, so that the last ones are updated by a task of their own
    private static final int ROWS = 100;

    @Test
    public void testRestartRepeatsFailedUpdate() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                               .set("storage_compatibility_mode", "NONE")
                                                               .set("accord.enabled", true)
                                                               .set("accord.command_store_shard_count", 1)
                                                               .set("accord.enable_virtual_debug_only_keyspace", true)
                                                               .set("accord.shutdown_grace_period", "10s")) // the node can't stop cleanly, and waits for this
                                             .withInstanceInitializer(FailUpdate::install)
                                             .start()))
        {
            cluster.setUncaughtExceptionsFilter(AccordFailedKeyUpdateTest::isExpected);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            IInvokableInstance node = cluster.get(1);

            node.runOnInstance(() -> FailUpdate.enabled = true);
            cluster.coordinator(2).execute(insertAll(1), ConsistencyLevel.QUORUM);
            Util.spinAssertEquals(true, () -> node.callOnInstance(() -> FailUpdate.txnId != null), 30);
            List<String> keys = node.callOnInstance(() -> List.copyOf(FailUpdate.keys));
            String txnId = node.callOnInstance(() -> FailUpdate.txnId);
            Util.spinAssertEquals(true, () -> !node.logs().grep("Accord could not update its state of key .* of table .*\\.t").getResult().isEmpty(), 30);

            // the node refuses the keys, and the others go on without it
            cluster.coordinator(2).execute(insertAll(2), ConsistencyLevel.QUORUM);
            Util.spinAssertEquals(true, () -> !node.logs().grep("InconsistentEntryException").getResult().isEmpty(), 30);

            for (String key : keys)
                assertThatThrownBy(() -> isApplied(node, key, txnId)).isInstanceOf(RuntimeException.class);

            node.shutdown().get();
            node.startup();
            long mark = node.logs().mark();

            for (String key : keys)
                Util.spinAssertEquals(true, () -> isApplied(node, key, txnId), 60);
            cluster.coordinator(1).execute(insertAll(3), ConsistencyLevel.QUORUM);
            for (int k = 0; k < ROWS; k++)
                assertEquals(3, cluster.coordinator(1).execute(withKeyspace("SELECT v FROM %s.t WHERE k = ?"), ConsistencyLevel.SERIAL, k)[0][0]);
            assertTrue(node.logs().grep(mark, "InconsistentEntryException").getResult().isEmpty());
        }
    }

    // the injected failure, and what a key that can't be used leads to
    private static boolean isExpected(Throwable t)
    {
        String message = String.valueOf(Throwables.getRootCause(t).getMessage());
        return message.equals("injected failure") || message.startsWith("an update is outstanding") || message.contains("is FAILED but still holds");
    }

    private static boolean isApplied(IInvokableInstance node, String key, String txnId)
    {
        for (Object[] row : node.executeInternal("SELECT txn_id, status FROM system_accord_debug.commands_for_key WHERE key = ?", key))
        {
            if (row[0].equals(txnId))
                return ((String) row[1]).startsWith("APPLIED");
        }
        return false;
    }

    private static String insertAll(int v)
    {
        StringBuilder statement = new StringBuilder("BEGIN TRANSACTION\n");
        for (int k = 0; k < ROWS; k++)
            statement.append("INSERT INTO ").append(KEYSPACE).append(".t (k, v) VALUES (").append(k).append(", ").append(v).append(");\n");
        return statement.append("COMMIT TRANSACTION").toString();
    }

    public static class FailUpdate
    {
        static volatile boolean enabled;
        static volatile String txnId;
        static final Set<String> keys = new ConcurrentSkipListSet<>();

        static void install(ClassLoader classLoader, int num)
        {
            if (num != 1)
                return;
            new ByteBuddy().rebase(SafeCommandStore.class)
                           .method(named("updateManagedCommandsForKey").and(takesArguments(4)).and(takesArgument(1, Unseekables.class)))
                           .intercept(MethodDelegation.to(FailUpdate.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        // fails once, in the task that marks the last keys of a transaction as applied
        @SuppressWarnings("unused")
        public static void updateManagedCommandsForKey(@Argument(0) SafeCommandStore safeStore, @Argument(1) Unseekables<?> update, @Argument(2) TxnId id, @SuperCall Callable<Void> zuper) throws Exception
        {
            if (enabled && "Update CommandsForKey".equals(safeStore.context().reason()) && safeStore.unsafeGetNoLogFault(id).current().hasBeen(Status.PreApplied))
            {
                enabled = false;
                for (int i = 0; i < update.size(); i++)
                    keys.add(update.get(i).toString());
                txnId = id.toString();
                throw new RuntimeException("injected failure");
            }
            zuper.call();
        }
    }
}
