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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.commons.io.FileUtils;
import org.junit.Test;

import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.exceptions.UnauthorizedException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.cassandra.Util;
import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.auth.DataResource;
import org.apache.cassandra.auth.RoleResource;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.util.Auth;
import org.apache.cassandra.distributed.util.SingleHostLoadBalancingPolicy;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseNode;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.nodes.TruncationRecord;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.msgpack.jackson.dataformat.MessagePackFactory;

import static org.apache.cassandra.config.CassandraRelevantProperties.SUPERUSER_SETUP_DELAY_MS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node starts in a DSE mode on the files a DSE node of that release left, with DSE's schema version, its system
 * keyspaces and its data, then moves to UPGRADING and NONE; nodes in DSE_6_8 restarted one at a time to UPGRADING and
 * NONE agree on the schema version, take schema changes the DSE release loads while a node runs in DSE_6_8, and take
 * TRUNCATE and changes of roles and permissions.
 */
public class DseModeUpgradeTest extends TestBaseImpl
{
    @Test
    public void testDse68() throws Throwable
    {
        testUpgrade(DseNode.DSE_6_8_66, "DSE_6_8");
    }

    @Test
    public void testDse69() throws Throwable
    {
        testUpgrade(DseNode.DSE_6_9_26, "DSE_6_9");
    }

    /**
     * As {@link #testDse68()}, on the files a DSE 5.1.51 node left, its system.local included, with its secondary index,
     * legacy views and grants: the views are maintained, and the node fills in NONE the reverse index of grants it owed
     * since DSE_5_1.
     */
    @Test
    public void testDse51() throws Throwable
    {
        testUpgrade(DseNode.DSE_5_1_51, "DSE_5_1");
    }

    /**
     * Two nodes in DSE_6_8 restart one at a time to UPGRADING, then to NONE, and agree on the schema version after each
     * restart: a node in UPGRADING computes it as DSE does while the other runs in DSE_6_8, and the auth tables a node
     * in NONE adds reach the other. Both start without DSE files, which the fixtures hold for single nodes only. Schema
     * changes are checked against DSE 6.8 while a node runs in DSE_6_8, and both coordinators take TRUNCATE throughout.
     */
    @Test
    public void testRollingRestarts() throws Throwable
    {
        testRollingRestarts("DSE_6_8", "DSE 6.8");
    }

    /**
     * As {@link #testRollingRestarts()}, from DSE_5_1.
     */
    @Test
    public void testRollingRestartsDse51() throws Throwable
    {
        testRollingRestarts("DSE_5_1", "DSE 5.1");
    }

    private static void testRollingRestarts(String mode, String release) throws Throwable
    {
        try (Cluster cluster = Cluster.build(2).withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                         .set("storage_compatibility_mode", mode)
                                                                         .set("sstable", ImmutableMap.of("selected_format", mode.equals("DSE_5_1") ? "big" : "bti"))).start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            assertSchemaChecked(cluster, 1, "storage_compatibility_mode " + mode, release);
            UUID dseVersion = assertAgreement(cluster);
            assertTruncates(cluster);
            restart(cluster.get(1), "UPGRADING");
            assertThat(assertAgreement(cluster)).isEqualTo(dseVersion);
            assertTruncates(cluster);
            assertSchemaChecked(cluster, 1, "storage_compatibility_mode UPGRADING after " + mode, release);
            dseVersion = assertAgreement(cluster);
            restart(cluster.get(2), "UPGRADING");
            assertThat(assertAgreement(cluster)).isNotEqualTo(dseVersion);
            assertTruncates(cluster);
            assertSchemaUnchecked(cluster, 2);
            assertAgreement(cluster);
            restart(cluster.get(1), "NONE");
            assertAgreement(cluster);
            assertThat(cluster.get(2).callOnInstance(() -> Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.IDENTITY_TO_ROLES) != null))
            .isTrue();
            assertTruncates(cluster);
            restart(cluster.get(2), "NONE");
            assertAgreement(cluster);
        }
    }

    /**
     * Two nodes in DSE_6_8 whose role_permissions is DSE's restart one at a time to UPGRADING, then to NONE: each fills
     * the reverse index of grants once it runs in NONE, the first while the other runs in UPGRADING, and the revocation
     * of everything granted on a role removes the grant DSE made on it.
     */
    @Test
    public void testResourceIndexFill() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(SUPERUSER_SETUP_DELAY_MS, 1000);
             Cluster cluster = Cluster.build(2).withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                         .set("storage_compatibility_mode", "DSE_6_8")
                                                                         .set("authenticator", "PasswordAuthenticator")
                                                                         .set("authorizer", "CassandraAuthorizer")
                                                                         .set("role_manager", "CassandraRoleManager")).start())
        {
            // the index table exists from the start, as the cluster starts without DSE's system_auth
            cluster.get(1).runOnInstance(DseFixtures::addDseRolePermissionsColumns);
            cluster.coordinator(1).execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('dse_user', 'roles/granted', {'DESCRIBE'})",
                                           ConsistencyLevel.ALL);
            assertAgreement(cluster);

            restart(cluster.get(1), "UPGRADING");
            restart(cluster.get(2), "UPGRADING");
            for (IInvokableInstance node : cluster)
                assertThat(isResourceIndexFilled(node)).isFalse();
            restart(cluster.get(1), "NONE");
            Util.spinAssertEquals(true, () -> isResourceIndexFilled(cluster.get(1)), 60);
            assertThat(isResourceIndexFilled(cluster.get(2))).isFalse();
            assertRows(cluster.coordinator(1).execute("SELECT role FROM system_auth.resource_role_permissons_index WHERE resource = 'roles/granted'", ConsistencyLevel.ALL),
                       row("dse_user"));
            restart(cluster.get(2), "NONE");
            Util.spinAssertEquals(true, () -> isResourceIndexFilled(cluster.get(2)), 60);

            // as DROP ROLE does, which the coordinator can't run without a login
            cluster.get(2).runOnInstance(() -> DatabaseDescriptor.getAuthorizer().revokeAllOn(RoleResource.role("granted")));
            assertRows(cluster.coordinator(1).execute("SELECT role FROM system_auth.role_permissions WHERE role = 'dse_user' AND resource = 'roles/granted'", ConsistencyLevel.ALL));
        }
    }

    /**
     * A node on DSE 6.9's files whose schema has a drop of resource_role_permissons_index newer than the generation of
     * system_auth's tables, which a DSE 6.9 cluster from DSE 5.1 that dropped the table has, adds the table again at
     * its first start in NONE and fills it.
     */
    @Test
    public void testResourceIndexDroppedOnDse() throws Throwable
    {
        try (Cluster cluster = cluster(DseNode.DSE_6_9_26, "DSE_6_9", config -> config.set("authenticator", "PasswordAuthenticator")
                                                                                     .set("authorizer", "CassandraAuthorizer")
                                                                                     .set("role_manager", "CassandraRoleManager")))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            for (String table : new String[]{ "tables", "columns" })
                node.executeInternal("DELETE FROM system_schema." + table + " USING TIMESTAMP ? WHERE keyspace_name = ? AND table_name = ?",
                                     FBUtilities.timestampMicros(), SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
            node.executeInternal("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('dse_user', 'roles/granted', {'DESCRIBE'})");

            for (String mode : new String[]{ "UPGRADING", "NONE" })
            {
                node.shutdown().get();
                node.config().set("storage_compatibility_mode", mode);
                node.startup();
            }
            assertResourceIndex(node, true);
            // stored newer than the drop, so that the schema tables have it too
            assertRows(node.executeInternal("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?",
                                            SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX),
                       row(AuthKeyspace.RESOURCE_ROLE_INDEX));
            Util.spinAssertEquals(true, () -> isResourceIndexFilled(node), 60);
            assertRows(node.executeInternal("SELECT role FROM system_auth.resource_role_permissons_index WHERE resource = 'roles/granted'"),
                       row("dse_user"));
        }
    }

    private static boolean isResourceIndexFilled(IInvokableInstance node)
    {
        return node.callOnInstance(() -> SystemKeyspace.isIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX));
    }

    /**
     * Two nodes on DSE 6.8's system_auth restart one at a time from DSE_6_8 to UPGRADING, then to NONE. The roles and
     * grants made on either node meanwhile apply on both, and the grants on a table dropped in NONE go with it.
     */
    @Test
    public void testAuthChangesDuringRollingRestarts() throws Throwable
    {
        DseNode dse = DseNode.DSE_6_8_66;
        try (Cluster cluster = Cluster.build(2)
                                      .withTokenSupplier((TokenSupplier) nodeId -> Collections.singletonList(nodeId == 1 ? dse.token : "0"))
                                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(2, "dc1", "rack1"))
                                      .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                  .set("cluster_name", "dse_fixture")
                                                                  .set("storage_compatibility_mode", "DSE_6_8")
                                                                  .set("authenticator", "PasswordAuthenticator")
                                                                  .set("authorizer", "CassandraAuthorizer")
                                                                  .set("role_manager", "CassandraRoleManager")
                                                                  .set("roles_validity", "0ms")
                                                                  .set("permissions_validity", "0ms")
                                                                  .set("credentials_validity", "0ms"))
                                      .createWithoutStarting())
        {
            IInvokableInstance node1 = cluster.get(1);
            IInvokableInstance node2 = cluster.get(2);
            install(node1, dse);
            FileUtils.copyDirectory(DseFixtures.nodeKeyspaceDirectory(dse, SchemaConstants.SCHEMA_KEYSPACE_NAME).toFile(),
                                    Paths.get(((String[]) node2.config().get("data_file_directories"))[0]).resolve(SchemaConstants.SCHEMA_KEYSPACE_NAME).toFile());
            cluster.startup();
            Auth.waitForExistingRoles(node1);

            execute(node1, "cassandra", "cassandra", "CREATE ROLE reader WITH LOGIN = true AND PASSWORD = 'reader'",
                    "CREATE ROLE readers", "GRANT readers TO reader", "GRANT SELECT ON ks.t TO readers", "GRANT ALL ON ks.c TO reader");
            execute(node2, "reader", "reader", "SELECT * FROM ks.t");
            assertThatThrownBy(() -> execute(node2, "reader", "reader", "INSERT INTO ks.t (id, ck) VALUES (100, 'ck')")).isInstanceOf(UnauthorizedException.class);
            assertRows(cluster.coordinator(1).execute("SELECT permissions FROM system_auth.role_permissions WHERE role = 'reader' AND resource = 'data/ks/c'", ConsistencyLevel.ONE),
                       row(ImmutableSet.of("ALTER", "AUTHORIZE", "DROP", "MODIFY", "SELECT")));

            restart(cluster, node1, "UPGRADING");
            execute(node2, "cassandra", "cassandra", "GRANT MODIFY ON ks.t TO reader");
            execute(node1, "reader", "reader", "INSERT INTO ks.t (id, ck) VALUES (100, 'ck')");
            execute(node1, "cassandra", "cassandra", "REVOKE readers FROM reader", "CREATE ROLE dropped", "GRANT SELECT ON ks.t TO dropped", "DROP ROLE dropped");
            assertThatThrownBy(() -> execute(node2, "reader", "reader", "SELECT * FROM ks.t")).isInstanceOf(UnauthorizedException.class);
            assertRows(cluster.coordinator(2).execute("SELECT * FROM system_auth.role_permissions WHERE role = 'dropped'", ConsistencyLevel.ONE));

            restart(cluster, node2, "UPGRADING");
            restart(cluster, node1, "NONE");
            assertResourceIndex(node1, true);
            // node 1 fills the index once node 2, in UPGRADING, has it too; node 2 then writes its entries
            Util.spinAssertEquals(true, () -> isResourceIndexFilled(node1), 60);
            execute(node2, "cassandra", "cassandra", "GRANT SELECT ON ks.c TO readers");
            assertRows(cluster.coordinator(1).execute("SELECT role FROM system_auth.resource_role_permissons_index WHERE resource = 'data/ks/c' AND role = 'readers'", ConsistencyLevel.ONE),
                       row("readers"));
            restart(cluster, node2, "NONE");
            assertAgreement(cluster);
            // the grants made before NONE, without index entries, are added by the fill and go with their table
            Util.spinAssertEquals(true, () -> isResourceIndexFilled(node2), 60);
            assertRows(cluster.coordinator(2).execute("SELECT role FROM system_auth.resource_role_permissons_index WHERE resource = 'data/ks/t'", ConsistencyLevel.ONE),
                       row("reader"), row("readers"));
            execute(node2, "cassandra", "cassandra", "DROP TABLE ks.c", "CREATE TABLE ks.c (k int PRIMARY KEY, c counter)");
            for (String role : new String[]{ "reader", "readers" })
                assertRows(cluster.coordinator(1).execute("SELECT * FROM system_auth.role_permissions WHERE role = ? AND resource = 'data/ks/c'", ConsistencyLevel.ONE, role));

            execute(node2, "cassandra", "cassandra", "GRANT SELECT ON ks.c TO reader");
            assertRows(cluster.coordinator(2).execute("SELECT role FROM system_auth.resource_role_permissons_index WHERE resource = 'data/ks/c' AND role = 'reader'", ConsistencyLevel.ONE),
                       row("reader"));
            execute(node2, "cassandra", "cassandra", "DROP ROLE reader");
            assertRows(cluster.coordinator(2).execute("SELECT * FROM system_auth.role_permissions WHERE role = 'reader'", ConsistencyLevel.ONE));
            assertRows(cluster.coordinator(2).execute("SELECT * FROM system_auth.resource_role_permissons_index WHERE resource = 'data/ks/c' AND role = 'reader'", ConsistencyLevel.ONE));
        }
    }

    private static void execute(IInvokableInstance node, String user, String password, String... statements)
    {
        InetAddress address = node.broadcastAddress().getAddress();
        try (com.datastax.driver.core.Cluster client = com.datastax.driver.core.Cluster.builder()
                                                                                       .addContactPoints(address)
                                                                                       .withLoadBalancingPolicy(new SingleHostLoadBalancingPolicy(address))
                                                                                       .withProtocolVersion(ProtocolVersion.V4)
                                                                                       .withCredentials(user, password)
                                                                                       .build();
             Session session = client.connect())
        {
            for (String statement : statements)
                session.execute(statement);
        }
    }

    private static void restart(Cluster cluster, IInvokableInstance node, String mode) throws Exception
    {
        restart(node, mode);
        cluster.forEach(other -> ClusterUtils.awaitRingStatus(other, node, "Up"));
    }

    // system_traces.sessions, which both nodes have from the start
    private static void assertTruncates(Cluster cluster)
    {
        for (int coordinator = 1; coordinator <= 2; coordinator++)
        {
            cluster.coordinator(coordinator).execute("INSERT INTO system_traces.sessions (session_id, request) VALUES (?, 'r')", ConsistencyLevel.ALL, UUID.randomUUID());
            cluster.coordinator(coordinator).execute("TRUNCATE system_traces.sessions", ConsistencyLevel.ALL);
            assertRows(cluster.coordinator(coordinator).execute("SELECT session_id FROM system_traces.sessions", ConsistencyLevel.ALL));
        }
    }

    /**
     * A truncation in DSE_6_9 is also recorded in DSE's nodes/local, which keeps its other keys, and a record that
     * missed the file reaches it at the next start or at a drain.
     */
    @Test
    public void testTruncationRecords() throws Throwable
    {
        try (Cluster cluster = cluster(DseNode.DSE_6_9_26, "DSE_6_9", config -> {}))
        {
            IInvokableInstance node = cluster.get(1);
            Path nodes = Paths.get((String) node.config().get("metadata_directory")).resolve("nodes");
            JsonNode dse = readLocal(nodes);
            node.startup();

            cluster.coordinator(1).execute("TRUNCATE ks.t", ConsistencyLevel.ALL);
            assertRows(node.executeInternal("SELECT count(*) FROM ks.t"), row(0L));
            UUID table = node.callOnInstance(() -> Schema.instance.getTableMetadata("ks", "t").id.asUUID());
            assertMirrored(node, nodes, table);
            JsonNode local = readLocal(nodes);
            dse.fieldNames().forEachRemaining(key -> {
                if (!key.equals("truncated_at"))
                    assertThat(local.get(key)).as(key).isEqualTo(dse.get(key));
            });

            UUID atStart = UUID.randomUUID();
            addTruncationRecord(node, atStart);
            node.shutdown().get();
            node.startup();
            assertMirrored(node, nodes, atStart);

            UUID atDrain = UUID.randomUUID();
            addTruncationRecord(node, atDrain);
            node.nodetoolResult("drain").asserts().success();
            assertMirrored(node, nodes, atDrain);
            node.shutdown().get();
        }
    }

    private static void addTruncationRecord(IInvokableInstance node, UUID table)
    {
        node.runOnInstance(() -> Nodes.local().update(info -> info.addTruncationRecord(table, new TruncationRecord(CommitLogPosition.NONE, System.currentTimeMillis())), true));
    }

    private static void assertMirrored(IInvokableInstance node, Path nodes, UUID table) throws IOException
    {
        List<Long> record = node.callOnInstance(() -> {
            CommitLogPosition position = SystemKeyspace.getTruncatedPosition(TableId.fromUUID(table));
            return Arrays.asList(SystemKeyspace.getTruncatedAt(TableId.fromUUID(table)), position.segmentId, (long) position.position);
        });
        JsonNode mirrored = readLocal(nodes).path("truncated_at").path(table.toString());
        assertThat(Arrays.asList(mirrored.path(0).asLong(), mirrored.path(1).asLong(), mirrored.path(2).asLong())).isEqualTo(record);
    }

    private static JsonNode readLocal(Path nodes) throws IOException
    {
        return new ObjectMapper(new MessagePackFactory()).readTree(nodes.resolve("local").toFile()); // checkstyle: permit this instantiation
    }

    private static void restart(IInvokableInstance node, String mode) throws Exception
    {
        node.shutdown().get();
        node.config().set("storage_compatibility_mode", mode);
        node.startup();
    }

    /**
     * Asserts that schema changes through node {@code coordinator} are checked against {@code release}.
     */
    private static void assertSchemaChecked(Cluster cluster, int coordinator, String mode, String release)
    {
        // within DSE 5.1's 48 characters
        String table = "ks.checked_" + coordinator + '_' + mode.replace("storage_compatibility_mode ", "").replaceAll("\\W", "_").toLowerCase();
        cluster.coordinator(coordinator).execute("CREATE TABLE " + table + " (k int PRIMARY KEY, v text)", ConsistencyLevel.ONE);
        // DSE 5.1 has no storage-attached index
        cluster.coordinator(coordinator).execute("CREATE INDEX ON " + table + " (v)" + (release.equals("DSE 5.1") ? "" : " USING 'StorageAttachedIndex'"), ConsistencyLevel.ONE);
        assertCompaction(cluster, table, "SizeTieredCompactionStrategy");
        assertThatThrownBy(() -> cluster.coordinator(coordinator).execute("ALTER TABLE " + table + " WITH compaction = {'class': 'UnifiedCompactionStrategy'}", ConsistencyLevel.ONE))
        .hasMessage("Refused in " + mode + ", as " + release + " doesn't support: table " + table + ": compaction strategy org.apache.cassandra.db.compaction.UnifiedCompactionStrategy");
    }

    /**
     * Asserts that a table created through node {@code coordinator} without a compaction gets this release's default.
     */
    private static void assertSchemaUnchecked(Cluster cluster, int coordinator)
    {
        String table = "ks.unchecked_" + coordinator;
        cluster.coordinator(coordinator).execute("CREATE TABLE " + table + " (k int PRIMARY KEY)", ConsistencyLevel.ONE);
        assertCompaction(cluster, table, "UnifiedCompactionStrategy");
    }

    private static void assertCompaction(Cluster cluster, String table, String strategy)
    {
        String[] name = table.split("\\.");
        cluster.forEach(node -> Util.spinAssertEquals(strategy, () -> node.callOnInstance(() -> {
            TableMetadata metadata = Schema.instance.getTableMetadata(name[0], name[1]);
            return metadata == null ? null : metadata.params.compaction.klass().getSimpleName();
        }), 60));
    }

    private static UUID assertAgreement(Cluster cluster)
    {
        // each node's version and the one it gossips, as the other sees it
        Util.spinAssertEquals(true, () -> {
            UUID version = cluster.get(1).callOnInstance(() -> Schema.instance.getVersion());
            return version.equals(cluster.get(2).callOnInstance(() -> Schema.instance.getVersion()))
                   && version.equals(gossipedVersion(cluster.get(2), cluster.get(1)))
                   && version.equals(gossipedVersion(cluster.get(1), cluster.get(2)));
        }, 60);
        return cluster.get(1).callOnInstance(() -> Schema.instance.getVersion());
    }

    private static UUID gossipedVersion(IInvokableInstance observer, IInvokableInstance node)
    {
        InetSocketAddress address = node.broadcastAddress();
        return observer.callOnInstance(() -> Gossiper.instance.getSchemaVersion(InetAddressAndPort.getByAddress(address)));
    }

    /**
     * A node in a DSE mode doesn't start with a RESTRICT row recovered from the commit log.
     */
    @Test
    public void testStartRefusals() throws Throwable
    {
        try (Cluster cluster = cluster(DseNode.DSE_6_8_66, "DSE_6_8", config -> {}))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            node.executeInternal("INSERT INTO system_auth.role_permissions (role, resource, permissions, restricted) VALUES ('r', 'data/ks/t', {'SELECT'}, {'MODIFY'})");
            node.shutdown(false).get();
            assertThatThrownBy(node::startup).hasMessageContaining("RESTRICT MODIFY on data/ks/t of role r");
        }
    }

    /**
     * A node starts in DSE_5_1 with dse_table_features_enabled on the files of a DSE 5.1.51 node that ran Analytics and
     * Graph, whose CFS sblocks tables are on DSE's CFSCompactionStrategy. It compacts them as size-tiered, keeps DSE's
     * class and options, and moves to UPGRADING and NONE.
     */
    @Test
    public void testDse51Cfs() throws Throwable
    {
        DseNode dse = DseNode.DSE_5_1_51_FEATURES;
        try (Cluster cluster = cluster(dse, "DSE_5_1", c -> c.set("sstable", ImmutableMap.of("selected_format", "big"))
                                                             .set("cluster_name", "Test Cluster")
                                                             .set("dse_table_features_enabled", true)))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            assertThat(node.callOnInstance(() -> Schema.instance.getVersion())).isEqualTo(dse.schemaVersion);
            assertCfs(node, "me");
            node.executeInternal("INSERT INTO cfs.sblocks (key, column1, value) VALUES (0x01, 0x01, 0x01)");
            node.flush("cfs");
            node.forceCompact("cfs", "sblocks");
            assertCfs(node, "me");

            restart(node, "UPGRADING");
            assertCfs(node, "me");
            restart(node, "NONE");
            node.forceCompact("cfs", "sblocks");
            assertCfs(node, node.callOnInstance(() -> BigFormat.getInstance().getLatestVersion().version));
        }
    }

    /**
     * Asserts that cfs.sblocks has the block of the file CFS wrote and one sstable of {@code version}, and runs on DSE's
     * CFSCompactionStrategy with DSE's options.
     */
    private static void assertCfs(IInvokableInstance node, String version)
    {
        // the start of the block of /etc/hosts, which CFS compressed
        assertThat(Arrays.stream(node.executeInternal("SELECT value FROM cfs.sblocks")).map(row -> ByteBufferUtil.bytesToHex((ByteBuffer) row[0])))
        .anyMatch(value -> value.startsWith("8802543132372e302e302e31"));
        assertThat(node.callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open("cfs").getColumnFamilyStore("sblocks");
            return cfs.getLiveSSTables().stream().map(sstable -> sstable.descriptor.version.version).collect(Collectors.toList())
                   + " " + cfs.getCompactionStrategyContainer().getStrategies().get(0).getClass().getName()
                   + " " + new TreeMap<>(cfs.metadata().params.compaction.asMap());
        })).isEqualTo("[" + version + "] com.datastax.bdp.hadoop.cfs.compaction.CFSCompactionStrategy " +
                      "{class=com.datastax.bdp.hadoop.cfs.compaction.CFSCompactionStrategy, max_threshold=64, min_threshold=2}");
    }

    private static boolean isDse51FillOwed(IInvokableInstance node)
    {
        return node.callOnInstance(() -> new File(DatabaseDescriptor.getMetadataDirectory(), CassandraAuthorizer.DSE_51_INDEX_FILL_OWED).exists());
    }

    private static void testUpgrade(DseNode dse, String mode) throws Throwable
    {
        boolean dse51 = dse == DseNode.DSE_5_1_51;
        Consumer<IInstanceConfig> auth = config -> config.set("authenticator", "PasswordAuthenticator")
                                                         .set("authorizer", "CassandraAuthorizer")
                                                         .set("role_manager", "CassandraRoleManager");
        // DSE 5.1 reads no bti
        try (WithProperties properties = new WithProperties().set(SUPERUSER_SETUP_DELAY_MS, 1000);
             Cluster cluster = cluster(dse, mode, dse51 ? auth.andThen(config -> config.set("sstable", ImmutableMap.of("selected_format", "big"))) : auth))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();

            assertThat(node.callOnInstance(() -> Schema.instance.getVersion())).isEqualTo(dse.schemaVersion);
            assertDseData(node, dse);
            assertResourceIndex(node, false);
            assertSchemaChecked(cluster, 1, "storage_compatibility_mode " + mode, dse51 ? "DSE 5.1" : mode.equals("DSE_6_8") ? "DSE 6.8" : "DSE 6.9");
            if (dse51)
            {
                assertThat(isDse51FillOwed(node)).isTrue();
                cluster.coordinator(1).execute("INSERT INTO v.lt (k, c, v, a, b) VALUES (100, 1, 70, 1, 1)", ConsistencyLevel.ONE);
                assertRows(cluster.coordinator(1).execute("SELECT k, c FROM v.lt_v WHERE v = 70", ConsistencyLevel.ONE), row(100, 1));
                cluster.coordinator(1).execute("DELETE FROM v.lt WHERE k = 100 AND c = 1", ConsistencyLevel.ONE);
                assertRows(cluster.coordinator(1).execute("SELECT k, c FROM v.lt_v WHERE v = 70", ConsistencyLevel.ONE));
            }

            restart(node, "UPGRADING");
            assertDseData(node, dse);
            assertResourceIndex(node, false);
            assertSchemaUnchecked(cluster, 1);
            if (dse51)
                assertThat(isDse51FillOwed(node)).isTrue();

            restart(node, "NONE");
            assertDseData(node, dse);
            assertResourceIndex(node, true);
            if (dse51)
            {
                Util.spinAssertEquals(false, () -> isDse51FillOwed(node), 60);
                assertThat(isResourceIndexFilled(node)).isTrue();
                assertRows(node.executeInternal("SELECT role FROM system_auth.resource_role_permissons_index WHERE resource = 'data/ks/t' AND role = 'app'"), row("app"));
            }
        }
    }

    /**
     * A one-node cluster in {@code mode} whose node, not started, has the files of {@code dse}.
     */
    private static Cluster cluster(DseNode dse, String mode, Consumer<IInstanceConfig> config) throws IOException
    {
        Cluster cluster = Cluster.build(1)
                                 .withTokenSupplier((TokenSupplier) nodeId -> Collections.singletonList(dse.token))
                                 .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(1, "dc1", "rack1"))
                                 .withConfig(c -> {
                                     // close() shuts down a node whose start was refused
                                     c.with(NETWORK, GOSSIP).set("cluster_name", "dse_fixture").set("storage_compatibility_mode", mode)
                                      .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
                                     config.accept(c);
                                 })
                                 .createWithoutStarting();
        install(cluster.get(1), dse);
        return cluster;
    }

    private static void assertDseData(IInvokableInstance node, DseNode dse)
    {
        assertRows(node.executeInternal("SELECT count(*) FROM ks.t"), row(20L));
        assertRows(node.executeInternal("SELECT c FROM ks.c WHERE k = 7"), row(7L));
        if (dse == DseNode.DSE_5_1_51)
        {
            assertRows(node.executeInternal("SELECT count(*) FROM ks.t WHERE n = 2"), row(7L));
            assertRows(node.executeInternal("SELECT count(*) FROM ks.me"), row(1000L));
            // the rows DSE 5.1 printed for its legacy views
            assertRows(node.executeInternal("SELECT count(*) FROM v.lt_v WHERE v < 70 ALLOW FILTERING"), row(12L));
            assertRows(node.executeInternal("SELECT count(*) FROM v.lt_sub"), row(17L));
            assertRows(node.executeInternal("SELECT count(*) FROM v.lt_keyonly"), row(14L));
            // DSE 5.1's grants, without its PROXY.LOGIN on ops
            assertThat(node.callOnInstance(() -> DatabaseDescriptor.getAuthorizer().authorize(new AuthenticatedUser("app"), DataResource.table("ks", "t")).toString()))
            .isEqualTo("[SELECT]");
            assertThat(node.callOnInstance(() -> DatabaseDescriptor.getAuthorizer().authorize(new AuthenticatedUser("app"), RoleResource.role("ops")).toString()))
            .isEqualTo("[ALTER]");
            return;
        }
        assertRows(node.executeInternal("SELECT id FROM ks.t WHERE v = 'val5'"), row(5));
        // DSE 6.9's vector index: e = [k, 1.0, 0.5]
        if (dse == DseNode.DSE_6_9_26)
            assertRows(node.executeInternal("SELECT k FROM ks.vec ORDER BY e ANN OF [3.0, 1.0, 0.5] LIMIT 1"), row(3));
    }

    private static void assertResourceIndex(IInvokableInstance node, boolean exists)
    {
        assertThat(node.callOnInstance(() -> Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX) != null))
        .isEqualTo(exists);
    }

    /**
     * Copies the files of the DSE node into the data and metadata directories of {@code node}.
     */
    private static void install(IInvokableInstance node, DseNode dse) throws IOException
    {
        Path data = Paths.get(((String[]) node.config().get("data_file_directories"))[0]);
        try (Stream<Path> directories = Files.list(DseFixtures.nodeDirectory(dse)))
        {
            for (Path directory : (Iterable<Path>) directories::iterator)
            {
                // DSE 6's node metadata, in the metadata directory
                Path target = directory.getFileName().toString().equals("nodes")
                              ? Paths.get((String) node.config().get("metadata_directory")).resolve("nodes")
                              : data.resolve(directory.getFileName().toString());
                FileUtils.copyDirectory(directory.toFile(), target.toFile());
            }
        }
    }
}
