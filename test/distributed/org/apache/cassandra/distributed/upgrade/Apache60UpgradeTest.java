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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_60_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public class Apache60UpgradeTest extends UpgradeTestBase
{
    @Test
    public void testUpgradeAndRollback() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        assertThat(apache.version.getMajor()).isEqualTo(6);
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set("sstable", Map.of("selected_format", "bti")), apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"), ALL);
            cluster.forEach(node -> node.flush(KEYSPACE));
            IUpgradeableInstance first = cluster.get(1);
            IUpgradeableInstance second = cluster.get(2);
            List<String> dataFiles = new ArrayList<>();
            for (File dir : ClusterUtils.getDataDirectories(first))
            {
                File keyspace = new File(dir, KEYSPACE);
                if (!keyspace.exists())
                    continue;
                for (File table : keyspace.listUnchecked(file -> file.name().startsWith("tbl-")))
                {
                    for (File data : table.listUnchecked(file -> file.name().endsWith("-Data.db")))
                        dataFiles.add(data.name());
                }
            }
            assertThat(dataFiles).hasSize(1).allMatch(name -> name.startsWith("ea-") && name.endsWith("-bti-Data.db"));
            UUID firstId = hostId(first);
            UUID secondId = hostId(second);
            assertVersions(cluster, 10, 10);
            // Replay from INITIALIZE_CMS, before the first snapshot records the system table definitions.
            assertRows(first.executeInternal("SELECT snapshot FROM system.metadata_snapshots"));

            // Move the CMS member first. The native Apache node must replay its changes.
            restart(cluster, 1, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 10, 10);
            assertThat(hostId(first)).isEqualTo(firstId);
            for (String keyspace : new String[]{ "system_auth", "system_distributed", "system_traces" })
            {
                String query = "SELECT table_name, compaction FROM system_schema.tables WHERE keyspace_name = '" + keyspace + "'";
                Object[][] expected = second.executeInternal(query);
                assertThat(expected).isNotEmpty();
                assertRows(first.executeInternal(query), expected);
            }
            assertRows(first.executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE k = 1")), row(10));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD extra int"), false, first);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v, extra) VALUES (2, 20, 21)"), ALL);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.apache (k int PRIMARY KEY)"), false, second);
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT extra FROM %s.tbl WHERE k = 2"), ALL), row(21));
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 10, 10);
            assertThat(hostId(second)).isEqualTo(secondId);
            first.nodetoolResult("cms", "snapshot").asserts().success();

            assertApacheMetadata(first);
            assertApacheMetadata(second);

            // Even after every binary has changed, an Apache node must still be able to restart from disk.
            for (int n = 2; n >= 1; n--)
            {
                cluster.get(n).nodetoolResult("drain").asserts().success();
                restart(cluster, n, apache, "NONE");
                assertVersions(cluster, 10, 10);
                assertRows(cluster.get(n).executeInternal(withKeyspace("SELECT extra FROM %s.tbl WHERE k = 2")), row(21));
            }
            assertThat(hostId(first)).isEqualTo(firstId);
            assertThat(hostId(second)).isEqualTo(secondId);
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.apache ADD v int"));
        }
    }

    @Test
    public void testUndrainedRollbackWithHints() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set("hinted_handoff_enabled", true), apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            IUpgradeableInstance first = cluster.get(1);
            IUpgradeableInstance second = cluster.get(2);
            UUID peer = hostId(second);
            first.nodetoolResult("drain").asserts().success();
            restart(cluster, 1, CURRENT_VERSION, "CASSANDRA_6");
            second.shutdown().get();
            ClusterUtils.awaitRingStatus(first, second, "Down");
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10) USING TTL 100000"), ONE);
            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> ((IInvokableInstance) first).callOnInstance(() -> HintsService.instance.getTotalHintsSize(peer)) > 0);

            // Apache must replay the commit log and deliver the hint written in CASSANDRA_6.
            first.shutdown().get();
            start(first, apache, "NONE");
            String query = withKeyspace("SELECT v FROM %s.tbl WHERE k = 1");
            assertRows(first.executeInternal(query), row(10));
            second.startup();
            cluster.forEach(ClusterUtils::awaitRingHealthy);
            await().atMost(2, TimeUnit.MINUTES).untilAsserted(() -> assertRows(second.executeInternal(query), row(10)));
        }
    }

    private static void assertApacheMetadata(IUpgradeableInstance node)
    {
        // Both formats start with the metadata version as an unsigned vint. V10 takes one byte.
        for (String query : new String[]{ "SELECT snapshot FROM system.metadata_snapshots",
                                         "SELECT transformation FROM system.local_metadata_log" })
        {
            await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> {
                Object[][] rows = node.executeInternal(query);
                assertThat(rows.length).as(query).isPositive();
                for (Object[] row : rows)
                {
                    ByteBuffer bytes = (ByteBuffer) row[0];
                    assertThat(bytes.get(bytes.position())).as(query).isEqualTo((byte) 10);
                }
            });
        }
    }

    private static UUID hostId(IUpgradeableInstance node)
    {
        return (UUID) node.executeInternal("SELECT host_id FROM system.local")[0][0];
    }

    static void restart(UpgradeableCluster cluster, int n, Version version, String mode) throws Exception
    {
        IUpgradeableInstance node = cluster.get(n);
        node.shutdown().get();
        start(node, version, mode);
        cluster.forEach(ClusterUtils::awaitRingHealthy);
    }

    static void start(IUpgradeableInstance node, Version version, String mode)
    {
        // DataStax uses UUID identifiers by default. Apache must accept them when it reopens those files.
        if (version != CURRENT_VERSION)
            node.config().set("uuid_sstable_identifiers_enabled", true);
        node.config().set("storage_compatibility_mode", mode);
        node.setVersion(version);
        node.startup();
        assertThat(node.executeInternal("SELECT value FROM system_views.settings WHERE name = 'storage_compatibility_mode'")[0][0]).isEqualTo(mode);
        if (version == CURRENT_VERSION)
            assertThat(node.getReleaseVersionString()).isEqualTo(FBUtilities.getReleaseVersionString());
        else
            assertThat(node.getReleaseVersionString()).startsWith(version.version.getValue());
    }

    static void assertVersions(UpgradeableCluster cluster, Object... versions)
    {
        for (IUpgradeableInstance node : cluster)
            await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> {
                Object[][] rows = node.executeInternal("SELECT serialization_version FROM system_views.cluster_metadata_directory");
                Object[] actual = new Object[rows.length];
                for (int i = 0; i < rows.length; i++)
                    actual[i] = rows[i][0];
                assertThat(actual).containsExactlyInAnyOrder(versions);
            });
    }
}
