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

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.view.TableViews;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Materialized views of tables with a {@code transactional_mode}.
 */
@RequiresClusterMetadataService
public class AccordViewTest extends TestBaseImpl
{
    private static final String CREATE_VIEW = "CREATE MATERIALIZED VIEW %1$s.v AS SELECT * FROM %1$s.t WHERE a IS NOT NULL AND k IS NOT NULL PRIMARY KEY (a, k)";

    @Test
    public void testUpdates() throws Exception
    {
        try (Cluster cluster = init(cluster(3)))
        {
            createTable(cluster, "full");
            cluster.schemaChange(withKeyspace(CREATE_VIEW));
            execute(cluster, "INSERT INTO %s.t (k, a) VALUES (1, 1)");
            awaitView(cluster, row(1, 1));
            execute(cluster, "UPDATE %s.t SET a = 2 WHERE k = 1");
            awaitView(cluster, row(2, 1));
            execute(cluster, "UPDATE %s.t SET a = 3 WHERE k = 1 IF a = 2");
            awaitView(cluster, row(3, 1));
            execute(cluster, "DELETE FROM %s.t WHERE k = 1");
            awaitView(cluster);
        }
    }

    @Test
    public void testBuild() throws Exception
    {
        try (Cluster cluster = init(cluster(3)))
        {
            createTable(cluster, "full");
            execute(cluster, "INSERT INTO %s.t (k, a) VALUES (1, 1)");
            cluster.schemaChange(withKeyspace(CREATE_VIEW));
            awaitView(cluster, row(1, 1));
        }
    }

    @Test
    public void testCrashFull() throws Exception
    {
        testCrash("full");
    }

    @Test
    public void testCrashMixedReads() throws Exception
    {
        testCrash("mixed_reads");
    }

    private void testCrash(String mode) throws Exception
    {
        try (Cluster cluster = init(cluster(1)))
        {
            createTable(cluster, mode);
            cluster.schemaChange(withKeyspace(CREATE_VIEW));
            for (boolean flushTable : new boolean[]{ true, false })
            {
                for (int k = 1; k <= 3; k++)
                    execute(cluster, "INSERT INTO %s.t (k, a) VALUES (" + k + ", 1)");
                awaitView(cluster, row(1, 1), row(1, 2), row(1, 3));
                cluster.get(1).flush(KEYSPACE);

                execute(cluster, "UPDATE %s.t SET a = 2 WHERE k = 2");
                execute(cluster, "DELETE FROM %s.t WHERE k = 3");
                execute(cluster, "INSERT INTO %s.t (k, a) VALUES (4, 1)");
                Object[][] view = { row(1, 1), row(1, 4), row(2, 2) };
                awaitView(cluster, view);
                if (flushTable)
                    cluster.get(1).nodetoolResult("flush", KEYSPACE, "t").asserts().success();

                cluster.get(1).shutdown(false).get();
                cluster.get(1).startup();
                awaitView(cluster, view);
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, a FROM %s.t"), ConsistencyLevel.QUORUM), row(1, 1), row(2, 2), row(4, 1));
                execute(cluster, "DELETE FROM %s.t WHERE k = 4");
            }
        }
    }

    @Test
    public void testCrashWithUpdatesForOtherReplica() throws Exception
    {
        try (Cluster cluster = init(cluster(2), 1))
        {
            createTable(cluster, "full");
            cluster.schemaChange(withKeyspace(CREATE_VIEW));
            cluster.filters().verbs(Verb.MUTATION_REQ.id).drop();
            Object[][] view = new Object[10][];
            for (int k = 0; k < view.length; k++)
            {
                execute(cluster, "INSERT INTO %s.t (k, a) VALUES (" + k + ", 1)");
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a FROM %s.t WHERE k = " + k), ConsistencyLevel.QUORUM), row(1));
                view[k] = row(1, k);
            }

            for (int i = 1; i <= 2; i++)
                cluster.get(i).nodetoolResult("flush", KEYSPACE, "t").asserts().success();
            for (int i = 1; i <= 2; i++)
            {
                cluster.get(i).shutdown(false).get();
                cluster.get(i).startup();
            }
            cluster.filters().reset();
            await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> {
                cluster.forEach(i -> i.runOnInstance(() -> {
                    try
                    {
                        BatchlogManager.instance.forceBatchlogReplay();
                    }
                    catch (Exception e)
                    {
                        throw new RuntimeException(e);
                    }
                }));
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a, k FROM %s.v"), ConsistencyLevel.ALL), view);
            });
        }
    }

    @Test
    public void testLocalUpdateLargerThanMaxMutationSize() throws Exception
    {
        testUpdatesLargerThanMaxMutationSize(1, 60, 1);
    }

    @Test
    public void testBatchLargerThanMaxMutationSize() throws Exception
    {
        // each of the 8 partitions of the view is below the limit, but those on the other node together aren't
        testUpdatesLargerThanMaxMutationSize(2, 240, 8);
    }

    private void testUpdatesLargerThanMaxMutationSize(int nodes, int rows, int viewPartitions) throws Exception
    {
        try (Cluster cluster = init(cluster(nodes), 1))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c text, a int, PRIMARY KEY (k, c)) WITH transactional_mode = 'full'"));
            cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %1$s.v AS SELECT * FROM %1$s.t WHERE a IS NOT NULL AND k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (a, k, c)"));
            String c = "x".repeat(10 * 1024);
            for (int i = 0; i < rows; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, a) VALUES (1, ?, ?)"), ConsistencyLevel.QUORUM, c + i, i % viewPartitions);

            execute(cluster, "DELETE FROM %s.t WHERE k = 1");
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a FROM %s.t WHERE k = 1"), ConsistencyLevel.QUORUM));
            await().untilAsserted(() -> assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a FROM %s.v"), ConsistencyLevel.ALL)));
            assertTrue(cluster.stream().anyMatch(i -> !i.logs().grep("without the commit log").getResult().isEmpty()));
        }
    }

    @Test
    public void testDeletionOverTombstoneThreshold() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                                             .set("materialized_views_enabled", "true")
                                                             .set("tombstone_warn_threshold", 5)
                                                             .set("tombstone_failure_threshold", 10))
                                           .start()))
        {
            for (String mode : new String[]{ "mixed_reads", "full" })
            {
                String table = KEYSPACE + ".t_" + mode;
                cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, a int, PRIMARY KEY (k, c)) WITH transactional_mode = '" + mode + "'");
                cluster.schemaChange("CREATE MATERIALIZED VIEW " + KEYSPACE + ".v_" + mode + " AS SELECT * FROM " + table +
                                     " WHERE a IS NOT NULL AND k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (a, k, c)");
                execute(cluster, "INSERT INTO " + table + " (k, c, a) VALUES (1, 100, 1)");
                for (int c = 0; c < 20; c++)
                    execute(cluster, "DELETE FROM " + table + " WHERE k = 1 AND c = " + c);

                execute(cluster, "DELETE FROM " + table + " WHERE k = 1");
                execute(cluster, "INSERT INTO " + table + " (k, c, a) VALUES (1, 200, 2)");
                assertRows(cluster.coordinator(1).execute("SELECT c FROM " + table + " WHERE k = 1", ConsistencyLevel.QUORUM), row(200));
                await().untilAsserted(() -> assertRows(cluster.coordinator(1).execute("SELECT a, c FROM " + KEYSPACE + ".v_" + mode, ConsistencyLevel.ALL), row(2, 200)));
            }
        }
    }

    @Test
    public void testPairedReplicaDown() throws Exception
    {
        try (Cluster cluster = init(cluster(2), 1))
        {
            createTable(cluster, "full");
            cluster.schemaChange(withKeyspace(CREATE_VIEW));
            // the row of the table is on node 1, those of the view first on node 1 and then on node 2
            int k = keyOwnedBy(cluster.get(1), 0);
            int a1 = keyOwnedBy(cluster.get(1), k + 1);
            int a2 = keyOwnedBy(cluster.get(2), 0);
            execute(cluster, "INSERT INTO %s.t (k, a) VALUES (" + k + ", " + a1 + ")");
            awaitView(cluster, row(a1, k));

            cluster.get(2).shutdown().get();
            ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(2), "Down");
            execute(cluster, "INSERT INTO %s.t (k, a) VALUES (" + k + ", " + a2 + ")");
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a FROM %s.t WHERE k = " + k), ConsistencyLevel.QUORUM), row(a2));

            cluster.get(2).startup();
            ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(2), "Up");
            await().atMost(1, TimeUnit.MINUTES)
                   .untilAsserted(() -> assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a, k FROM %s.v"), ConsistencyLevel.ALL), row(a2, k)));
        }
    }

    private static int keyOwnedBy(IInvokableInstance instance, int first)
    {
        return instance.callOnInstance(() -> {
            int key = first;
            while (StorageService.instance.getNaturalReplicasForToken(KEYSPACE, "t", String.valueOf(key)).selfIfPresent() == null)
                key++;
            return key;
        });
    }

    @Test
    public void testFailedUpdateOfView() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK).set("materialized_views_enabled", "true"))
                                           .withInstanceInitializer(FailingViewUpdate::install)
                                           .start()))
        {
            createTable(cluster, "full");
            cluster.schemaChange(withKeyspace(CREATE_VIEW));
            for (int a = 1; a <= 2; a++)
            {
                execute(cluster, "INSERT INTO %s.t (k, a) VALUES (1, " + a + ")");
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a FROM %s.t WHERE k = 1"), ConsistencyLevel.QUORUM), row(a));
            }
            execute(cluster, "INSERT INTO %s.t (k, a) VALUES (2, 1)");
            awaitView(cluster, row(1, 2));
            assertEquals(1, cluster.get(1).logs().grep("without updating its materialized views \\[v\\]").getResult().size());
        }
    }

    /** Fails the view updates of the partition 1 */
    public static class FailingViewUpdate
    {
        static void install(ClassLoader classLoader, int node)
        {
            new ByteBuddy().rebase(TableViews.class)
                           .method(named("pushViewReplicaUpdates"))
                           .intercept(MethodDelegation.to(FailingViewUpdate.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void pushViewReplicaUpdates(@Argument(0) PartitionUpdate update, @SuperCall Callable<Void> zuper) throws Exception
        {
            if (update.partitionKey().getKey().equals(ByteBufferUtil.bytes(1)))
                throw new RuntimeException("failed view update");
            zuper.call();
        }
    }

    private static Cluster cluster(int nodes) throws Exception
    {
        return Cluster.build(nodes)
                      .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                        .set("materialized_views_enabled", "true")
                                        .set("max_mutation_size", "512KiB")
                                        .set("accord.catchup_on_start", "false"))
                      .start();
    }

    private static void createTable(Cluster cluster, String mode)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, a int) WITH transactional_mode = '" + mode + "'"));
    }

    private static void execute(Cluster cluster, String query)
    {
        cluster.coordinator(1).execute(withKeyspace(query), ConsistencyLevel.QUORUM);
    }

    private static void awaitView(Cluster cluster, Object[]... rows)
    {
        await().untilAsserted(() -> assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a, k FROM %s.v"), ConsistencyLevel.ALL), rows));
    }
}
