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

import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;

import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_50_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

/**
 * DataStax 5.0 nodes with a materialized view in the format of DSE 6.7 and later, which this release doesn't support.
 */
public class DseFormatViewDataStax50UpgradeTest extends TopologyDriveTestBase
{
    private static final String VIEW = KEYSPACE + ".mv";

    /**
     * The refused start leaves the node as it was for DataStax 5.0, also the writes that are only in its commit log.
     */
    @Test
    public void testRefusedNodeReturnsToDataStax50() throws Throwable
    {
        Version earlier = versionWithDseFormatViews();
        try (UpgradeableCluster cluster = builder(1, earlier, DseFormatViewDataStax50UpgradeTest::configure).start())
        {
            createView(cluster);
            IUpgradeableInstance node = cluster.get(1);
            write(cluster, 1);
            node.flush(KEYSPACE);
            write(cluster, 2);
            node.shutdown(false).get();

            node.config().set("storage_compatibility_mode", "HCD_2");
            node.setVersion(CURRENT_VERSION);
            assertStartupRefused(node, "These materialized views are in the format of DSE 6.7 and later, which this release doesn't support: " +
                                       VIEW + ". Keep the cluster on DataStax 5.0, or drop them there before the upgrade");

            node.config().set("storage_compatibility_mode", earlierMode(earlier));
            node.setVersion(earlier);
            node.startup();
            write(cluster, 3);
            assertRows(node.executeInternal("SELECT version FROM system_schema.views WHERE keyspace_name = ? AND view_name = 'mv'", KEYSPACE),
                       row(1));
            assertRows(node.executeInternal("SELECT column_name FROM system_schema.hidden_columns WHERE keyspace_name = ?", KEYSPACE),
                       row(".v"));
            for (int k = 1; k <= 3; k++)
            {
                assertRows(cluster.coordinator(1).execute("SELECT k, c, v FROM " + TABLE + " WHERE k = ?", ConsistencyLevel.ALL, k), row(k, k, k));
                assertRows(cluster.coordinator(1).execute("SELECT c, k FROM " + VIEW + " WHERE c = ?", ConsistencyLevel.ALL, k), row(k, k));
            }
        }
    }

    /**
     * A new node can't get the schema, and its start ends with an error that says why.
     */
    @Test
    public void testNewNodeRefused() throws Throwable
    {
        Version earlier = versionWithDseFormatViews();
        try (UpgradeableCluster cluster = builder(1, earlier, DseFormatViewDataStax50UpgradeTest::configure)
                                          .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(2))
                                          .start())
        {
            createView(cluster);
            write(cluster, 1);
            IInstanceConfig config = newNode(cluster, "HCD_2");
            IUpgradeableInstance joiner = cluster.bootstrap(config, CURRENT_VERSION);
            assertStartupRefused(joiner, "materialized views in the format of DSE 6.7 and later");
        }
    }

    /**
     * The view is dropped on DataStax 5.0, as the refusal says, and the deletions of its hidden columns are still in the
     * schema tables. The nodes exchange schema changes during the upgrade.
     */
    @Test
    public void testUpgradeAfterDrop() throws Throwable
    {
        Version earlier = versionWithDseFormatViews();
        try (UpgradeableCluster cluster = builder(3, earlier, DseFormatViewDataStax50UpgradeTest::configure).start())
        {
            createView(cluster);
            cluster.coordinator(1).execute("DROP MATERIALIZED VIEW " + VIEW, ConsistencyLevel.ONE);
            awaitSchema(cluster);
            for (IUpgradeableInstance node : cluster)
                assertRows(node.executeInternal("SELECT * FROM system_schema.hidden_columns"));

            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            createTable(cluster, 2, "on50");
            createTable(cluster, 1, "on60");

            // node 1 gets this change only with the whole schema of a DataStax 5.0 node
            cluster.get(1).shutdown().get();
            createTable(cluster, 3, "missed");
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            awaitSchema(cluster);
            assertRows(cluster.get(1).executeInternal("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 'missed'", KEYSPACE),
                       row("missed"));

            restart(cluster, 2, CURRENT_VERSION, "HCD_2");
            restart(cluster, 3, CURRENT_VERSION, "HCD_2");
            createTable(cluster, 2, "last");
        }
    }

    private static void createTable(UpgradeableCluster cluster, int node, String table)
    {
        cluster.coordinator(node).execute("CREATE TABLE " + KEYSPACE + '.' + table + " (k int PRIMARY KEY)", ConsistencyLevel.ONE);
        awaitSchema(cluster);
    }

    /** Waits until every running node has the same schema version. */
    private static void awaitSchema(UpgradeableCluster cluster)
    {
        await().atMost(2, TimeUnit.MINUTES).untilAsserted(() -> {
            Set<Object> versions = new HashSet<>();
            for (IUpgradeableInstance node : cluster)
            {
                if (!node.isShutdown())
                    versions.add(node.executeInternal("SELECT schema_version FROM system.local WHERE key = 'local'")[0][0]);
            }
            assertEquals(1, versions.size());
        });
    }

    private static Version versionWithDseFormatViews() throws Exception
    {
        Version version = dataStax50Version();
        try (JarFile jar = new JarFile(dtestJar(TEST_DATASTAX_50_DTEST_JAR_DIR)))
        {
            Assume.assumeTrue("The DataStax 5.0 dtest jar doesn't support views in DSE's format",
                              jar.getEntry("org/apache/cassandra/db/view/ViewColumns.class") != null);
        }
        return version;
    }

    private static void configure(IInstanceConfig config)
    {
        config.set("materialized_views_enabled", true)
              .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
    }

    /** Creates a view and gives it the schema rows that DSE writes for it. */
    private static void createView(UpgradeableCluster cluster)
    {
        ClusterUtils.recordOwnMessagingVersions(cluster);
        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int, c int, v int, PRIMARY KEY (k, c))");
        cluster.schemaChange("CREATE MATERIALIZED VIEW " + VIEW + " AS SELECT k, c FROM " + TABLE +
                             " WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        ByteBuffer name = ByteBufferUtil.bytes(".v");
        long timestamp = FBUtilities.timestampMicros();
        for (IUpgradeableInstance node : cluster)
        {
            node.executeInternal("UPDATE system_schema.views USING TIMESTAMP ? SET version = 1 WHERE keyspace_name = ? AND view_name = 'mv'", timestamp, KEYSPACE);
            node.executeInternal("INSERT INTO system_schema.hidden_columns (keyspace_name, table_name, column_name, clustering_order, column_name_bytes, " +
                                 "kind, position, type, required_for_liveness) VALUES (?, 'mv', '.v', 'none', ?, 'regular', -1, 'int', false) USING TIMESTAMP ?",
                                 KEYSPACE, name, timestamp);
            node.flush("system_schema");
            node.nodetoolResult("reloadlocalschema").asserts().success();
        }
    }

    private static void write(UpgradeableCluster cluster, int key)
    {
        cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, c, v) VALUES (?, ?, ?)", ConsistencyLevel.ALL, key, key, key);
    }
}
