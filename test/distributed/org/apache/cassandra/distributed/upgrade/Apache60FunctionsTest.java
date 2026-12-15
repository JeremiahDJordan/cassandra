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

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_60_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertTrue;

public class Apache60FunctionsTest extends ApacheMixedClusterTestBase
{
    @Test
    public void testFunctionFlagsRefusedWithApacheNodes() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set("user_defined_functions_enabled", true), apache, apache))
        {
            Apache60UpgradeTest.restart(cluster, 2, CURRENT, "CASSANDRA_6");
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            String function = "CREATE FUNCTION " + KEYSPACE + ".%s (input int) CALLED ON NULL INPUT RETURNS int %s LANGUAGE java AS 'return input;'";
            assertThatThrownBy(() -> cluster.coordinator(2).execute(String.format(function, "f_flagged", "DETERMINISTIC"), ALL))
            .hasMessageContaining("DETERMINISTIC and MONOTONIC functions are not supported while storage_compatibility_mode is CASSANDRA_6");

            cluster.schemaChange(String.format(function, "f", ""));
            assertRows(cluster.coordinator(1).execute("SELECT " + KEYSPACE + ".f(1) FROM system.local", ALL), row(1));
        }
    }

    @Test
    public void testFunctionsAlongTheUpgradeFromApache() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set("user_defined_functions_enabled", true)
                                                                          .set("user_defined_functions_threads_enabled", false)
                                                                          .set("allow_insecure_udfs", true),
                                                       apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.grouped (k int, c int, v int, PRIMARY KEY (k, c))"));
            for (int c = 0; c < 4; c++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.grouped (k, c, v) VALUES (1, ?, 1)"), ALL, c);

            // the metadata service node first: it writes the log entries and the snapshots that the Apache node reads
            Apache60UpgradeTest.restart(cluster, 1, CURRENT, "CASSANDRA_6");
            long mark = cluster.get(2).logs().mark();
            cluster.get(2).shutdown().get();
            schemaChangeOn(cluster.get(1), withKeyspace("CREATE FUNCTION %s.f (input int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return input / 2;'"));
            cluster.get(1).nodetoolResult("cms", "snapshot").asserts().success();
            schemaChangeOn(cluster.get(1), withKeyspace("CREATE FUNCTION %s.f_sum (state int, input int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return state + input;'"));
            schemaChangeOn(cluster.get(1), withKeyspace("CREATE AGGREGATE %s.a_sum (int) SFUNC f_sum STYPE int INITCOND 0"));
            // with two snapshots newer than its last epoch, the Apache node catches up from the latest one
            cluster.get(1).nodetoolResult("cms", "snapshot").asserts().success();
            schemaChangeOn(cluster.get(1), withKeyspace("CREATE TABLE %s.after_snapshot (k int PRIMARY KEY)"));
            cluster.get(2).startup();
            await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT table_name FROM system_schema.tables WHERE keyspace_name = '%s' AND table_name = 'after_snapshot'")).length == 1);
            assertTrue(cluster.get(2).logs().grep(mark, "Enacted ForceSnapshot").getResult().size() > 0);
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT %s.f(4), %<s.a_sum(v) FROM %<s.grouped WHERE k = 1"), ALL), row(2, 4));
            assertLowestVersion(cluster.get(2), 10);

            Apache60UpgradeTest.restart(cluster, 2, CURRENT, "CASSANDRA_6");
            Apache60UpgradeTest.assertVersions(cluster, 10, 10);
            Apache60UpgradeTest.restart(cluster, 1, CURRENT, "UPGRADING");
            Apache60UpgradeTest.assertVersions(cluster, 10, 1010);
            assertThatThrownBy(() -> schemaChangeOn(cluster.get(1), withKeyspace("CREATE FUNCTION %s.f_flagged (input int) CALLED ON NULL INPUT " +
                                                                                  "RETURNS int DETERMINISTIC LANGUAGE java AS 'return input;'")))
            .hasMessageContaining("metadata serialization version of the cluster is V10");
            Apache60UpgradeTest.restart(cluster, 2, CURRENT, "UPGRADING");
            assertLowestVersion(cluster.get(1), 1010);
            assertLowestVersion(cluster.get(2), 1010);
            schemaChangeOn(cluster.get(2), withKeyspace("CREATE FUNCTION %s.f_monotonic (input int) CALLED ON NULL INPUT RETURNS int " +
                                                      "DETERMINISTIC MONOTONIC LANGUAGE java AS 'return input / 2;'"));
            String groupBy = withKeyspace("SELECT k, %s.f_monotonic(c), count(*) FROM %<s.grouped WHERE k = 1 GROUP BY k, %<s.f_monotonic(c)");
            for (int n = 1; n <= 2; n++)
                assertRows(cluster.coordinator(n).execute(groupBy, ALL), row(1, 0, 2L), row(1, 1, 2L));

            cluster.get(1).nodetoolResult("cms", "snapshot").asserts().success();
            for (int n = 1; n <= 2; n++)
            {
                Apache60UpgradeTest.restart(cluster, n, CURRENT, "NONE");
            }
            for (int n = 1; n <= 2; n++)
                assertRows(cluster.coordinator(n).execute(groupBy, ALL), row(1, 0, 2L), row(1, 1, 2L));
        }
    }

    private static void schemaChangeOn(IUpgradeableInstance node, String query)
    {
        node.coordinator().execute(query, ALL);
    }

    /**
     * Waits until the lowest metadata version that the nodes advertise, as {@code node} sees them, is {@code version}.
     */
    private static void assertLowestVersion(IUpgradeableInstance node, int version)
    {
        await().atMost(1, TimeUnit.MINUTES).until(() -> {
            int lowest = Integer.MAX_VALUE;
            for (Object[] row : node.executeInternal("SELECT serialization_version FROM system_views.cluster_metadata_directory"))
                lowest = Math.min(lowest, (Integer) row[0]);
            return lowest == version;
        });
    }
}
