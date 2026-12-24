/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.distributed.upgrade;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.tcm.ClusterMetadataService;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * DETERMINISTIC and MONOTONIC functions created on DataStax 5.0, whose dtest jar is in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir}, along the upgrade to 6.0 in HCD_2, then UPGRADING, then NONE, and
 * the initialization of the cluster metadata service, after which the nodes' record of the release they upgrade from
 * is gone by their next start.
 */
public class FunctionFlagsDataStax50UpgradeTest extends DataStaxUpgradeTestBase
{
    private static final int NODES = 2;

    @Test
    public void testUpgrade() throws Throwable
    {
        // the security manager the daemon of this release installs refuses nodetool while functions run without threads
        UpgradeableCluster.Builder builder = builder(NODES, dataStax50Version(), FunctionFlagsDataStax50UpgradeTest::withFunctions);
        try (UpgradeableCluster cluster = gossipEraCluster(builder, "NONE", FunctionFlagsDataStax50UpgradeTest::setup))
        {
            assertFunctions(cluster);
            for (IUpgradeableInstance node : cluster)
                assertEquals("HCD_2", record(node));

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= NODES; n++)
            {
                IUpgradeableInstance node = cluster.get(n);
                await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadataService.state() != ClusterMetadataService.State.GOSSIP));
            }
            assertFunctions(cluster);

            cluster.get(1).nodetoolResult("cms", "snapshot").asserts().success();
            for (int n = NODES; n >= 1; n--)
            {
                cluster.get(n).shutdown().get();
                cluster.get(n).startup();
                // the local metadata log holds the initialization, so the record is gone
                assertNull(record(cluster.get(n)));
            }
            assertFunctions(cluster);
        }
    }

    /** Functions with a type that is named by a keyword, whose rows DataStax 5.0 wrote, are dropped in HCD_2. */
    @Test
    public void testDropFunctionsWithKeywordType() throws Throwable
    {
        try (UpgradeableCluster cluster = builder(1, dataStax50Version(), config -> config.set("user_defined_functions_enabled", true)).start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            for (String type : new String[]{ "count", "int" })
            {
                cluster.schemaChange(withKeyspace("CREATE TYPE %s.\"" + type + "\" (a int)"));
                cluster.schemaChange(withKeyspace("CREATE FUNCTION %s.f_" + type + " (s bigint, v \"" + type + "\") CALLED ON NULL INPUT " +
                                                  "RETURNS bigint LANGUAGE java AS 'return s;'"));
                cluster.schemaChange(withKeyspace("CREATE AGGREGATE %s.agg_" + type + " (\"" + type + "\") SFUNC f_" + type + " STYPE bigint"));
            }
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            for (String type : new String[]{ "count", "int" })
            {
                cluster.schemaChange(withKeyspace("DROP AGGREGATE %s.agg_" + type));
                cluster.schemaChange(withKeyspace("DROP FUNCTION %s.f_" + type));
            }
            cluster.get(1).shutdown().get();
            cluster.get(1).startup();
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT aggregate_name FROM system_schema.aggregates WHERE keyspace_name = '%s'")));
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT function_name FROM system_schema.functions WHERE keyspace_name = '%s'")));
        }
    }

    /** DataStax 5.0 lets a statement replace the state function of an aggregate by one that returns a compatible type. */
    @Test
    public void testAggregateWithOtherStateFunctionReturnType() throws Throwable
    {
        UpgradeableCluster.Builder builder = builder(1, dataStax50Version(), FunctionFlagsDataStax50UpgradeTest::withFunctions);
        try (UpgradeableCluster cluster = gossipEraCluster(builder, "NONE", FunctionFlagsDataStax50UpgradeTest::createAggregate))
        {
            IUpgradeableInstance node = cluster.get(1);
            node.nodetoolResult("cms", "initialize").asserts().success();
            node.nodetoolResult("cms", "snapshot").asserts().success();
            node.shutdown().get();
            node.startup();
            assertRows(node.executeInternal(withKeyspace("SELECT %s.agg(v) FROM %<s.tbl")), row("a12"));
        }
    }

    private static void createAggregate(UpgradeableCluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int, c int, v int, PRIMARY KEY (k, c))"));
        cluster.schemaChange(withKeyspace("CREATE FUNCTION %s.f_state (s ascii, v int) CALLED ON NULL INPUT RETURNS ascii LANGUAGE java AS 'return s + v;'"));
        cluster.schemaChange(withKeyspace("CREATE AGGREGATE %s.agg (int) SFUNC f_state STYPE ascii INITCOND 'a'"));
        cluster.schemaChange(withKeyspace("CREATE OR REPLACE FUNCTION %s.f_state (s ascii, v int) CALLED ON NULL INPUT RETURNS text LANGUAGE java AS 'return s + v;'"));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, c, v) VALUES (1, 1, 1)"), ALL);
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, c, v) VALUES (1, 2, 2)"), ALL);
    }

    private static void withFunctions(IInstanceConfig config)
    {
        config.set("user_defined_functions_enabled", true)
              .set("user_defined_functions_threads_enabled", false)
              .set("allow_insecure_udfs", true)
              .set(Constants.KEY_DTEST_FULL_STARTUP, false);
    }

    private static void setup(UpgradeableCluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.grouped (k int, c int, v int, PRIMARY KEY (k, c))"));
        cluster.schemaChange(withKeyspace("CREATE FUNCTION %s.f_monotonic (input int) CALLED ON NULL INPUT RETURNS int " +
                                          "DETERMINISTIC MONOTONIC LANGUAGE java AS 'return input / 2;'"));
        cluster.schemaChange(withKeyspace("CREATE FUNCTION %s.f_monotonic_on (input int, divisor int) CALLED ON NULL INPUT RETURNS int " +
                                          "MONOTONIC ON input LANGUAGE java AS 'return input / divisor;'"));
        for (int c = 0; c < 4; c++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.grouped (k, c, v) VALUES (1, ?, 1)"), ALL, c);
        assertFunctions(cluster);
    }

    private static void assertFunctions(UpgradeableCluster cluster)
    {
        for (int n = 1; n <= NODES; n++)
        {
            assertRows(cluster.get(n).executeInternal(withKeyspace("SELECT function_name, deterministic, monotonic, monotonic_on FROM system_schema.functions " +
                                                                   "WHERE keyspace_name = '%s'")),
                       row("f_monotonic", true, true, Collections.singletonList("input")),
                       row("f_monotonic_on", false, false, Collections.singletonList("input")));
            assertRows(cluster.coordinator(n).execute(withKeyspace("SELECT k, %s.f_monotonic(c), count(*) FROM %<s.grouped WHERE k = 1 GROUP BY k, %<s.f_monotonic(c)"), ALL),
                       row(1, 0, 2L), row(1, 1, 2L));
            assertRows(cluster.coordinator(n).execute(withKeyspace("SELECT k, %s.f_monotonic_on(c, 2), count(*) FROM %<s.grouped WHERE k = 1 GROUP BY k, %<s.f_monotonic_on(c, 2)"), ALL),
                       row(1, 0, 2L), row(1, 1, 2L));
        }
    }
}
