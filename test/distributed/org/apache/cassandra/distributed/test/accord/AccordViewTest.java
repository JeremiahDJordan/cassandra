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

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;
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
