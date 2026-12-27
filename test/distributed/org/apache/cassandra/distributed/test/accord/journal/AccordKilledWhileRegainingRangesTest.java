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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import accord.api.Journal;
import accord.local.CommandStore;
import accord.primitives.Ranges;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.journal.AccordJournal;

import static accord.primitives.Routables.Slice.Minimal;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_ALTER_RF_DURING_RANGE_MOVEMENT;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node that gets back a range keeps the command store that had it before. It is killed before that store has saved that
 * the range must not be read from it any more.
 */
@RequiresClusterMetadataService
public class AccordKilledWhileRegainingRangesTest extends TestBaseImpl
{
    @Test
    public void testNotReadFromPreviousStore() throws Throwable
    {
        // or else the replication factor is only raised once the previous store is not needed any more
        try (WithProperties properties = new WithProperties().set(ALLOW_ALTER_RF_DURING_RANGE_MOVEMENT, true);
             Cluster cluster = init(Cluster.build(4)
                                           .withInstanceInitializer(BB::install)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("accord.catchup_on_start", "false")
                                                             .set("accord.command_store_shard_count", "1")
                                                             .set("accord.journal.stop_marker_failure_policy", "ALLOW_UNSAFE_STARTUP"))
                                           .start(), 4))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            IInvokableInstance node = cluster.get(2);
            alterReplicationFactor(cluster, 3);
            node.runOnInstance(() -> BB.dropsStoreState = true);
            alterReplicationFactor(cluster, 4);
            spinUntilTrue(() -> node.callOnInstance(() -> BB.isDropping), 60);
            spinUntilTrue(() -> node.callOnInstance(AccordKilledWhileRegainingRangesTest::readableFromPreviousStores).equals("[]"), 60);

            node.shutdown(false).get(2, TimeUnit.MINUTES);
            node.startup();
            assertThat(node.callOnInstance(AccordKilledWhileRegainingRangesTest::readableFromPreviousStores)).isEqualTo("[]");
            node.runOnInstance(() -> AccordService.unsafeInstance().node().commandStores().forAllUnsafe(store ->
                assertThat(store.unsafeGetPermanentlyUnsafeToRead().intersects(store.unsafeGetRangesForEpoch().currentRanges())).isFalse()));
        }
    }

    private static void alterReplicationFactor(Cluster cluster, int rf)
    {
        cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + rf + '}'));
    }

    // the ranges that count as safe to read in a command store although a later one has them
    private static String readableFromPreviousStores()
    {
        List<CommandStore> stores = new ArrayList<>();
        AccordService.unsafeInstance().node().commandStores().forAllUnsafe(stores::add);
        assertThat(stores).hasSizeGreaterThan(1);
        Ranges readable = Ranges.EMPTY;
        for (CommandStore previous : stores)
        {
            for (CommandStore later : stores)
            {
                if (later.id() <= previous.id())
                    continue;
                for (Ranges safeToRead : previous.unsafeGetSafeToRead().values())
                    readable = readable.with(safeToRead.slice(later.unsafeGetRangesForEpoch().all(), Minimal));
            }
        }
        return readable.toString();
    }

    public static class BB
    {
        static volatile boolean dropsStoreState;
        static volatile boolean isDropping;

        static void install(ClassLoader cl, int node)
        {
            if (node != 2)
                return;

            new ByteBuddy().rebase(AccordJournal.class)
                           .method(named("saveStoreState").or(named("writeSafeStopMarker")))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        // nothing is saved any more once a range must not be read from the store that had it
        @SuppressWarnings("unused")
        public static void saveStoreState(@Argument(1) Journal.FieldUpdates updates, @SuperCall Callable<Void> zuper) throws Exception
        {
            if (dropsStoreState && updates.newPermanentlyUnsafeToRead != null)
                isDropping = true;
            if (!isDropping)
                zuper.call();
        }

        @SuppressWarnings("unused")
        public static void writeSafeStopMarker(@SuperCall Runnable zuper)
        {
            if (!dropsStoreState)
                zuper.run();
        }
    }
}
