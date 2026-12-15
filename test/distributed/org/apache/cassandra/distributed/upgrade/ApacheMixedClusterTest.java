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

import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertTrue;

public class ApacheMixedClusterTest extends ApacheMixedClusterTestBase
{
    private static final int ROWS = 20;

    @Test
    public void testReadAndWriteAcrossNodeKinds() throws Throwable
    {
        Version apache = apacheVersion();
        try (UpgradeableCluster cluster = startCluster(3, config -> {}, apache, CURRENT))
        {
            assertTrue(cluster.get(1).getReleaseVersionString().startsWith(apache.version.getValue()));
            awaitMigrationDelay();
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"),
                                 false, cluster.get(1), 10, TimeUnit.SECONDS);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"), false, cluster.get(2), 10, TimeUnit.SECONDS);

            for (int pk = 0; pk < ROWS; pk++)
                cluster.coordinator(pk % 2 + 1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), ALL, pk, pk);
            assertAllRows(cluster, 1, 2);

            bootstrapNode(cluster, CURRENT);
            assertAllRows(cluster, 1, 2, 3);
        }
    }

    @Test
    public void testSchemaChangeWhileApacheNodeIsDown() throws Throwable
    {
        Version apache = apacheVersion();
        Assume.assumeTrue(apache.version.getMajor() == 5);
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));

            IUpgradeableInstance upgraded = cluster.get(1);
            upgraded.shutdown().get();
            useCassandra5Mode(upgraded);
            upgraded.setVersion(CURRENT);
            upgraded.startup();
            assertCassandra5Mode(upgraded);
            ClusterUtils.recordOwnMessagingVersions(cluster);
            cluster.forEach(ClusterUtils::awaitRingHealthy);

            awaitMigrationDelay();
            cluster.get(2).shutdown().get();
            cluster.coordinator(1).execute(withKeyspace("ALTER TABLE %s.tbl ADD extra int"), ALL);
            cluster.get(2).startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            await().atMost(10, TimeUnit.SECONDS).until(() -> upgraded.schemaVersion().equals(cluster.get(2).schemaVersion()));
            cluster.forEach(ClusterUtils::awaitRingHealthy);
            ClusterUtils.awaitGossipSchemaMatch(cluster);

            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (pk, extra) VALUES (1, 42)"), ALL);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT extra FROM %s.tbl WHERE pk = 1"), ALL), row(42));
        }
    }

    @Test
    public void testFunctionFlagsRefusedWithApacheNodes() throws Throwable
    {
        Version apache = apacheVersion();
        Assume.assumeTrue("Only Apache Cassandra 6.0 nodes share the cluster metadata log", apache.version.getMajor() == 6);
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set("user_defined_functions_enabled", true), apache, CURRENT))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            String function = "CREATE FUNCTION " + KEYSPACE + ".%s (input int) CALLED ON NULL INPUT RETURNS int %s LANGUAGE java AS 'return input;'";
            assertThatThrownBy(() -> cluster.coordinator(2).execute(String.format(function, "f_flagged", "DETERMINISTIC"), ALL))
            .hasMessageContaining("DETERMINISTIC and MONOTONIC functions are not supported while the metadata serialization version of the cluster is V10");

            cluster.schemaChange(String.format(function, "f", ""));
            assertRows(cluster.coordinator(1).execute("SELECT " + KEYSPACE + ".f(1) FROM system.local", ALL), row(1));
        }
    }

    @Test
    public void testFunctionsAlongTheUpgradeFromApache() throws Throwable
    {
        Version apache = apacheVersion();
        Assume.assumeTrue("Only Apache Cassandra 6.0 nodes share the cluster metadata log", apache.version.getMajor() == 6);
        // BIG sstables: the nodes upgraded from Apache Cassandra 6.0 can't read its BTI (ea) ones yet
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set("user_defined_functions_enabled", true)
                                                                          .set("user_defined_functions_threads_enabled", false)
                                                                          .set("allow_insecure_udfs", true)
                                                                          .set("sstable", Map.of("selected_format", "big")),
                                                       apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.grouped (k int, c int, v int, PRIMARY KEY (k, c))"));
            for (int c = 0; c < 4; c++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.grouped (k, c, v) VALUES (1, ?, 1)"), ALL, c);

            // the metadata service node first: it writes the log entries and the snapshots that the Apache node reads
            upgrade(cluster.get(1));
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

            upgrade(cluster.get(2));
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
                cluster.get(n).shutdown().get();
                cluster.get(n).startup();
            }
            for (int n = 1; n <= 2; n++)
                assertRows(cluster.coordinator(n).execute(groupBy, ALL), row(1, 0, 2L), row(1, 1, 2L));
        }
    }

    private static void upgrade(IUpgradeableInstance node) throws Exception
    {
        node.shutdown().get();
        node.setVersion(CURRENT);
        node.startup();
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

    private static void assertAllRows(UpgradeableCluster cluster, int... coordinators)
    {
        for (int node : coordinators)
        {
            for (int pk = 0; pk < ROWS; pk++)
                assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT pk, v FROM %s.tbl WHERE pk = ?"), ALL, pk), row(pk, pk));
        }
    }
}
