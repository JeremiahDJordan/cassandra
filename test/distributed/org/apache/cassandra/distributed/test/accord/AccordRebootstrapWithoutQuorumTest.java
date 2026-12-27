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

import java.nio.file.Path;
import java.util.function.BiConsumer;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.service.accord.api.AccordAgent;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RequiresClusterMetadataService
public class AccordRebootstrapWithoutQuorumTest extends TestBaseImpl
{
    // a refused node keeps its ports until the JVM ends
    private static int subnet;

    @Test
    public void testOneReplica() throws Throwable
    {
        try (Cluster cluster = start(1))
        {
            IInvokableInstance node = cluster.get(1);
            stopWithoutMarker(node);
            node.config().set("accord.journal.stop_marker_failure_policy", "ALLOW_UNSAFE_STARTUP");
            node.startup();
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1"), ConsistencyLevel.SERIAL), row(1, 1));

            stopWithoutMarker(node);
            node.config().set("accord.journal.stop_marker_failure_policy", "REBOOTSTRAP");
            assertThatThrownBy(node::startup).hasStackTraceContaining(withKeyspace("Tables with one replica: [%s.tbl]. Remove accord.journal.replay if it is set, " +
                                                                                   "and start once with accord.journal.stop_marker_failure_policy: ALLOW_UNSAFE_STARTUP"));
        }
    }

    @Test
    public void testTwoReplicas() throws Throwable
    {
        try (Cluster cluster = start(2))
        {
            IInvokableInstance node = cluster.get(2);
            stopWithoutMarker(node);
            assertThatThrownBy(node::startup).hasStackTraceContaining(withKeyspace("Tables with two replicas: [%s.tbl]. If only the process was killed"));
        }
    }

    @Test
    public void testTwoReplicasWithoutJournal() throws Throwable
    {
        try (Cluster cluster = start(2))
        {
            IInvokableInstance node = cluster.get(2);
            stopAndRemoveJournal(node);
            assertThatThrownBy(node::startup).hasStackTraceContaining(withKeyspace("Tables with two replicas: [%s.tbl]. Replace the node"));
        }
    }

    @Test
    public void testOnlySomeTables() throws Throwable
    {
        try (Cluster cluster = start(3))
        {
            createTableWithOneReplica(cluster);
            IInvokableInstance node = cluster.get(2);
            stopWithoutMarker(node);
            assertThatThrownBy(node::startup).hasStackTraceContaining("Tables with one replica: [one.tbl]. If only the process was killed");
        }
    }

    @Test
    public void testOnlySomeTablesWithoutJournal() throws Throwable
    {
        try (Cluster cluster = start(3, BB::install))
        {
            createTableWithOneReplica(cluster);
            IInvokableInstance node = cluster.get(2);
            stopAndRemoveJournal(node);
            assertThatThrownBy(node::startup);
            assertThat(node.logs().grep("some tables have no quorum without this node. Tables with one replica: \\[one.tbl\\]").getResult()).isNotEmpty();
        }
    }

    private static void createTableWithOneReplica(Cluster cluster)
    {
        cluster.schemaChange("CREATE KEYSPACE one WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        cluster.schemaChange("CREATE TABLE one.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'");
    }

    private static Cluster start(int nodes) throws Throwable
    {
        return start(nodes, (cl, num) -> {});
    }

    private static Cluster start(int nodes, BiConsumer<ClassLoader, Integer> initializer) throws Throwable
    {
        Cluster cluster = init(Cluster.build(nodes)
                                      .withSubnet(subnet++)
                                      .withInstanceInitializer(initializer)
                                      .withConfig(config -> config.with(Feature.NETWORK, Feature.GOSSIP)
                                                                  .set("accord.catchup_on_start", false)
                                                                  .set("accord.shutdown_grace_period", "10s")
                                                                  .set("accord.journal.stop_marker_failure_policy", "REBOOTSTRAP"))
                                      .start(), nodes);
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"), ConsistencyLevel.QUORUM);
        return cluster;
    }

    // as after a kill
    private static void stopWithoutMarker(IInvokableInstance node)
    {
        ClusterUtils.stopUnchecked(node);
        PathUtils.delete(Path.of(node.config().get("accord.journal_directory").toString()).resolve("stopped"));
    }

    private static void stopAndRemoveJournal(IInvokableInstance node)
    {
        ClusterUtils.stopUnchecked(node);
        ClusterUtils.getJournalDirectory(node).deleteRecursive();
    }

    // the start would try again for ever
    public static class BB
    {
        static void install(ClassLoader cl, int num)
        {
            new ByteBuddy().rebase(AccordAgent.class)
                           .method(named("onFailedBootstrap"))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void onFailedBootstrap(@Argument(4) Runnable fail)
        {
            fail.run();
        }
    }
}
