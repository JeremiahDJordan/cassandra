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
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.transformations.PrepareJoin;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_BBFAILHELPER_ENABLED;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.api.TokenSupplier.evenlyDistributedTokens;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitRingHealthy;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeCommit;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopAbrupt;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseCommits;
import static org.apache.cassandra.distributed.shared.NetworkTopology.singleDcNetworkTopology;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class FailingTruncationTest extends TestBaseImpl
{
    @Test
    public void testFailingTruncation() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withInstanceInitializer(BBFailHelper::install)
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> "truncateBlocking".equals(t.getMessage()));
            TEST_BBFAILHELPER_ENABLED.setBoolean(true);
            cluster.schemaChange("create table " + KEYSPACE + ".tbl (id int primary key, t int)");
            try
            {
                cluster.coordinator(1).execute("TRUNCATE " + KEYSPACE + ".tbl", ConsistencyLevel.ALL);
                fail("Truncate should fail on node 2");
            }
            catch (Exception e)
            {
                assertTrue(e.getMessage().contains("Truncate failed on replica /127.0.0.2"));
            }
        }
    }

    /**
     * A node that restarts while another one is down doesn't see that one alive after its start.
     */
    @Test
    public void testTruncateOnNodeRestartedWhileAnotherIsDown() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "NONE"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY, t int)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (id, t) VALUES (1, 1)"), ConsistencyLevel.ALL);

            stopAbrupt(cluster, cluster.get(2));
            cluster.get(3).shutdown().get();
            cluster.get(3).startup();
            assertThatThrownBy(() -> cluster.coordinator(3).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL))
            .hasMessageContaining("Cannot achieve consistency level ALL. Required 3 but only 2 alive");
            for (int node : new int[]{ 1, 3 })
                assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT id, t FROM %s.tbl")), row(1, 1));

            cluster.get(2).startup();
            awaitRingHealthy(cluster.get(3));
            cluster.coordinator(3).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
            for (int node = 1; node <= 3; node++)
                assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT id, t FROM %s.tbl")));
        }
    }

    /**
     * A joining node that serves reads already, and that the coordinator doesn't know to be alive, has to be truncated.
     */
    @Test
    public void testTruncateWhileJoiningNodeServesReads() throws Exception
    {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withTokenSupplier(evenlyDistributedTokens(3))
                                             .withNodeIdTopology(singleDcNetworkTopology(3, "dc0", "rack0"))
                                             .withConfig(config -> config.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "NONE"))
                                             .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY, t int)"));
            for (int i = 0; i < 100; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (id, t) VALUES (?, 1)"), ConsistencyLevel.ALL, i);

            cluster.filters().outbound().verbs(Verb.ECHO_REQ.id).from(1).to(3).drop();
            IInvokableInstance node3 = cluster.bootstrap(cluster.newInstanceConfig()
                                                                .set("auto_bootstrap", true)
                                                                .set(Constants.KEY_DTEST_FULL_STARTUP, true));
            Callable<?> beforeFinishJoin = pauseBeforeCommit(cluster.get(1), e -> e instanceof PrepareJoin.FinishJoin);
            Future<?> startup = executor.submit(() -> node3.startup());
            try
            {
                beforeFinishJoin.call();
                // a joining node doesn't matter for the keyspace of a node-local table
                for (int node : new int[]{ 1, 2 })
                    cluster.get(node).executeInternal("INSERT INTO system.built_views (keyspace_name, view_name) VALUES ('ks', 'view')");
                cluster.coordinator(1).execute("TRUNCATE system.built_views", ConsistencyLevel.ALL);
                for (int node : new int[]{ 1, 2 })
                    assertRows(cluster.get(node).executeInternal("SELECT * FROM system.built_views"));

                assertThatThrownBy(() -> cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL))
                .hasMessageContaining("Cannot achieve consistency level ALL. Required 3 but only 2 alive");
                assertTrue(node3.executeInternal(withKeyspace("SELECT id FROM %s.tbl")).length > 0);
            }
            finally
            {
                cluster.filters().reset();
                unpauseCommits(cluster.get(1));
                startup.get(2, TimeUnit.MINUTES);
            }

            awaitRingHealthy(cluster.get(1));
            cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
            cluster.forEach(instance -> assertRows(instance.executeInternal(withKeyspace("SELECT id FROM %s.tbl"))));
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    public static class BBFailHelper
    {

        static void install(ClassLoader cl, int nodeNumber)
        {
            if (nodeNumber == 2)
            {
                new ByteBuddy().redefine(ColumnFamilyStore.class)
                               .method(named("truncateBlocking"))
                               .intercept(MethodDelegation.to(BBFailHelper.class))
                               .make()
                               .load(cl, ClassLoadingStrategy.Default.INJECTION);
            }
        }

        public static void truncateBlocking()
        {
            if (TEST_BBFAILHELPER_ENABLED.getBoolean())
                throw new RuntimeException("truncateBlocking");
        }
    }
}
