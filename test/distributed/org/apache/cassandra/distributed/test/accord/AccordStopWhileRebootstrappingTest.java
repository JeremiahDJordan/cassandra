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

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;

import org.awaitility.Awaitility;
import org.junit.Test;

import accord.local.CommandStores;
import accord.topology.EpochReady;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceInitializer;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.topology.AccordNodeInfoCoordinator;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

@RequiresClusterMetadataService
public class AccordStopWhileRebootstrappingTest extends TestBaseImpl
{
    private static final String READ = withKeyspace("SELECT * FROM %s.tbl WHERE k = 1");

    @Test
    public void testNextStartIsRefused() throws IOException
    {
        try (Cluster cluster = startCluster())
        {
            IInvokableInstance node = cluster.get(2);
            ClusterUtils.stopUnchecked(node);
            stopWhileRebootstrapping(node);
            assertThatThrownBy(node::startup).hasMessageContaining("Stop marker is older than start marker");
            // the failed start leaves its port in use
            node.runOnInstance(() -> MessagingService.instance().shutdown());
        }
    }

    @Test
    public void testNextUnsafeStartReplaysJournal() throws IOException
    {
        try (Cluster cluster = startCluster())
        {
            IInvokableInstance node = cluster.get(2);
            Awaitility.await().until(() -> node.executeInternal(READ).length == 1);
            ClusterUtils.stopUnchecked(node);

            // as if the node had been killed before it flushed the table
            for (File directory : ClusterUtils.getDataDirectories(node))
                new File(directory, KEYSPACE).deleteRecursive();
            File journal = ClusterUtils.getJournalDirectory(node);
            new File(journal, "stopped").delete();
            new File(journal, "save_state").deleteRecursive();

            stopWhileRebootstrapping(node);
            node.config().set("accord.journal.stop_marker_failure_policy", "ALLOW_UNSAFE_STARTUP");
            node.startup();
            assertRows(node.executeInternal(READ), row(1, 1));
        }
    }

    /**
     * The shutdown hook can stop Accord while the node starts
     */
    @Test
    public void testStopBeforeAccordHasStarted() throws IOException
    {
        try (Cluster cluster = startCluster(StopHelper::install))
        {
            IInvokableInstance node = cluster.get(2);
            ClusterUtils.stopUnchecked(node);
            assertThatThrownBy(node::startup).hasStackTraceContaining("the node is shutting down");
            ClusterUtils.stopUnchecked(node);
            node.startup();
            assertRows(node.executeInternal(READ), row(1, 1));
        }
    }

    @Test
    public void testDrainDuringCatchup() throws IOException
    {
        try (Cluster cluster = startCluster(DrainHelper::install))
        {
            IInvokableInstance node = cluster.get(2);
            ClusterUtils.stopUnchecked(node);
            // the rest of the start can fail, and so can the flush at the stop, as the node is drained
            catchThrowable(node::startup);
            catchThrowable(() -> ClusterUtils.stopUnchecked(node));
            node.startup();
            assertRows(node.executeInternal(READ), row(1, 1));
        }
    }

    private static Cluster startCluster() throws IOException
    {
        return startCluster((cl, group, node, generation) -> BBHelper.install(cl, node));
    }

    private static Cluster startCluster(IInstanceInitializer initializer) throws IOException
    {
        Cluster cluster = init(Cluster.build(3)
                                      .withoutVNodes()
                                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                  .set("accord.catchup_on_start", false)
                                                                  .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                      .addInstanceInitializer(initializer)
                                      .start());
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"), ConsistencyLevel.QUORUM);
        return cluster;
    }

    private static void stopWhileRebootstrapping(IInvokableInstance node)
    {
        node.config().set("accord.journal.replay", "REBOOTSTRAP_INCOMPLETE");
        assertThatThrownBy(node::startup).hasStackTraceContaining(BBHelper.MESSAGE);
        ClusterUtils.stopUnchecked(node);
        node.config().set("accord.journal.replay", "PART_NON_DURABLE");
        node.config().set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, true);
    }

    public static class BBHelper
    {
        static final String MESSAGE = "Failed to rebootstrap";

        static void install(ClassLoader cl, int nodeNumber)
        {
            if (nodeNumber != 2)
                return;

            new ByteBuddy().rebase(CommandStores.class)
                           .method(named("rebootstrap"))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static EpochReady rebootstrap()
        {
            throw new RuntimeException(MESSAGE);
        }
    }

    public static class StopHelper
    {
        static void install(ClassLoader cl, ThreadGroup group, int node, int generation)
        {
            if (node != 2 || generation != 1)
                return;

            new ByteBuddy().rebase(AccordNodeInfoCoordinator.class)
                           .method(named("start"))
                           .intercept(MethodDelegation.to(StopHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void start()
        {
            AccordService service = (AccordService) AccordService.unsafeInstance();
            service.stop();
            // the journal can go on to its next segment before it's closed
            service.journal().closeCurrentSegmentForTestingIfNonEmpty();
        }
    }

    public static class DrainHelper
    {
        static void install(ClassLoader cl, ThreadGroup group, int node, int generation)
        {
            if (node != 2 || generation != 1)
                return;

            new ByteBuddy().rebase(AccordService.class)
                           .method(named("catchup"))
                           .intercept(MethodDelegation.to(DrainHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void catchup() throws Exception
        {
            StorageService.instance.drain();
        }
    }
}
