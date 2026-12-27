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
import net.bytebuddy.implementation.StubMethod;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import accord.api.Journal;
import accord.local.CommandStores;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.journal.AccordJournal;
import org.apache.cassandra.tcm.ClusterMetadata;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node that loses ranges saves the topology and then which ranges its command stores have left. It is killed or stopped
 * between the two.
 */
@RequiresClusterMetadataService
public class AccordKilledWhileLosingRangesTest extends TestBaseImpl
{
    private static final String REPEATED = "did not record that it lost";

    @Test
    public void testKilled() throws Throwable
    {
        test("ALLOW_UNSAFE_STARTUP", 4, false, 3);
    }

    @Test
    public void testKilledRebootstrap() throws Throwable
    {
        test("REBOOTSTRAP", 4, false, 3);
    }

    @Test
    public void testStopped() throws Throwable
    {
        test("EXIT", 4, true, 3);
    }

    // the command store that is created for the first change has not saved any ranges when it loses them with the second
    @Test
    public void testKilledBeforeFirstSave() throws Throwable
    {
        test("ALLOW_UNSAFE_STARTUP", 3, false, 4, 3);
    }

    private static void test(String stopMarkerFailurePolicy, int rf, boolean graceful, int... newRfs) throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(4)
                                           .withInstanceInitializer(BB::install)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("accord.catchup_on_start", "false")
                                                             .set("accord.command_store_shard_count", "1")
                                                             // a start after a rebuild can wait without a limit
                                                             .set("accord.execute_waiting_on_start_timeout", "10s")
                                                             .set("accord.journal.stop_marker_failure_policy", stopMarkerFailurePolicy))
                                           .start(), rf))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            for (int k = 0; k < 10; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, 1)"), ConsistencyLevel.QUORUM, k);

            IInvokableInstance node = cluster.get(2);
            node.runOnInstance(() -> {
                BB.dropsStopMarker = !graceful;
                BB.dropsStoreState = true;
            });
            for (int newRf : newRfs)
            {
                cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + newRf + '}'));
                long epoch = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
                spinUntilTrue(() -> node.callOnInstance(() -> AccordService.unsafeInstance().currentEpoch()) >= epoch, 60);
            }
            spinUntilTrue(() -> node.callOnInstance(() -> BB.isDropping), 60);
            long lostIn = node.callOnInstance(() -> AccordService.unsafeInstance().currentEpoch());

            restart(cluster, graceful);
            assertThat(node.logs().grep(REPEATED).getResult()).hasSize(1);
            assertThat(endEpochs(node)).contains(lostIn);

            long mark = node.logs().mark();
            restart(cluster, true);
            assertThat(node.logs().grep(mark, REPEATED).getResult()).isEmpty();
            assertThat(endEpochs(node)).contains(lostIn);
        }
    }

    private static void restart(Cluster cluster, boolean graceful) throws Throwable
    {
        cluster.get(2).shutdown(graceful).get(2, TimeUnit.MINUTES);
        cluster.get(2).startup();
        for (int k = 0; k < 10; k++)
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT * FROM %s.tbl WHERE k = ?"), ConsistencyLevel.QUORUM, k), row(k, 1));
    }

    private static List<Object> endEpochs(IInvokableInstance node)
    {
        List<Object> epochs = new ArrayList<>();
        for (Object[] row : node.executeInternal("SELECT end_epoch FROM system_accord_debug.redundant_before"))
            epochs.add(row[0]);
        return epochs;
    }

    public static class BB
    {
        static volatile boolean dropsStoreState;
        static volatile boolean dropsStopMarker;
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
            // a store without any ranges left would be deleted once the epochs before are retired
            new ByteBuddy().rebase(CommandStores.class)
                           .method(named("removeCommandStoresBefore"))
                           .intercept(StubMethod.INSTANCE)
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        // nothing is saved from the first record of ranges on
        @SuppressWarnings("unused")
        public static void saveStoreState(@Argument(1) Journal.FieldUpdates updates, @SuperCall Callable<Void> zuper) throws Exception
        {
            if (dropsStoreState && updates.newRangesForEpoch != null)
                isDropping = true;
            if (!isDropping)
                zuper.call();
        }

        @SuppressWarnings("unused")
        public static void writeSafeStopMarker(@SuperCall Runnable zuper)
        {
            if (!dropsStopMarker)
                zuper.run();
        }
    }
}
