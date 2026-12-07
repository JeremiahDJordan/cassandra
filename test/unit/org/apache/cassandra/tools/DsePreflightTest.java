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

package org.apache.cassandra.tools;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;
import java.util.zip.CRC32;

import com.google.common.collect.ImmutableMap;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.security.EncryptionContext;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.tools.DsePreflight.Report;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.FBUtilities.updateChecksumInt;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The checks of {@code dsepreflight}: the schema over CQL, loaded and checked as a node in a DSE mode does at its
 * start, the DSE settings and the files of DSE nodes.
 */
public class DsePreflightTest extends CQLTester
{
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private StorageCompatibilityMode mode;

    @BeforeClass
    public static void setUpClass()
    {
        CQLTester.setUpClass();
        requireNetwork();
    }

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testNotADseNode() throws Throwable
    {
        Report report = new Report();
        DsePreflight.check(sessionNet(ProtocolVersion.V4), new DsePreflightNode.Inputs(), report);
        assertThat(report.blocking).singleElement().asString().endsWith(" records no DSE release: it isn't a DSE node");
    }

    @Test
    public void testSchema() throws Throwable
    {
        assertThat(checkSchema().blocking).isEmpty();

        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        String table = createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("UPDATE system_schema.keyspaces SET replication = ? WHERE keyspace_name = ?",
                ImmutableMap.of("class", "org.apache.cassandra.locator.OldNetworkTopologyStrategy", "replication_factor", "1"), keyspace);
        assertThat(checkSchema().blocking).singleElement().asString()
                                          .startsWith("a node in storage_compatibility_mode DSE_6_8 can't load keyspace " + keyspace + ": keyspace " + keyspace + ": The support for the OldNetworkTopologyStrategy");

        execute("UPDATE system_schema.keyspaces SET replication = ? WHERE keyspace_name = ?",
                ImmutableMap.of("class", "org.apache.cassandra.locator.LocalStrategy"), keyspace);
        assertThat(checkSchema().blocking).containsExactly("keyspace " + keyspace + " has LocalStrategy, which this release refuses: drop it on DSE before the upgrade");
        execute("UPDATE system_schema.keyspaces SET replication = ? WHERE keyspace_name = ?",
                ImmutableMap.of("class", "org.apache.cassandra.locator.SimpleStrategy", "replication_factor", "1"), keyspace);

        execute("INSERT INTO system_schema.indexes (keyspace_name, table_name, index_name, kind, options) VALUES (?, ?, 'unknown', 'CUSTOM', ?)",
                keyspace, table, ImmutableMap.of("class_name", "com.example.UnknownIndex", "target", "v"));
        assertThat(checkSchema().blocking).singleElement().asString().startsWith("index unknown of " + keyspace + '.' + table + ": ");
        execute("UPDATE system_schema.indexes SET options = ? WHERE keyspace_name = ? AND table_name = ? AND index_name = 'unknown'",
                ImmutableMap.of("class_name", "org.apache.cassandra.index.sasi.SASIIndex", "target", "v"), keyspace, table);
        Report report = checkSchema();
        assertThat(report.blocking).isEmpty();
        assertThat(report.warnings).hasSize(2);
        assertThat(report.warnings.get(0)).startsWith("SASI index unknown of " + keyspace + '.' + table + ": ");
        assertThat(report.warnings.get(1)).startsWith("SASI index " + keyspace + ".unknown: a node in storage_compatibility_mode DSE_6_8 doesn't start with them without dse_table_features_enabled: true");
        execute("UPDATE system_schema.indexes SET options = ? WHERE keyspace_name = ? AND table_name = ? AND index_name = 'unknown'",
                ImmutableMap.of("class_name", "com.datastax.bdp.cassandra.index.solr.Cql3SolrSecondaryIndex", "target", "v"), keyspace, table);
        assertThat(checkSchema().warnings).singleElement().asString().startsWith("DSE Search index unknown of " + keyspace + '.' + table + ": ");
        execute("DELETE FROM system_schema.indexes WHERE keyspace_name = ? AND table_name = ? AND index_name = 'unknown'", keyspace, table);
    }

    @Test
    public void testDse51FeatureKeyspaces() throws Throwable
    {
        schemaChange("CREATE KEYSPACE IF NOT EXISTS cfs WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE KEYSPACE IF NOT EXISTS dsefs WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TABLE cfs.sblocks (k int PRIMARY KEY)");
        try
        {
            // the keyspaces of DSE's features load, and stay
            assertThat(checkSchema(StorageCompatibilityMode.DSE_5_1).blocking).isEmpty();

            execute("UPDATE system_schema.tables SET compaction = ? WHERE keyspace_name = 'cfs' AND table_name = 'sblocks'",
                    ImmutableMap.of("class", "com.datastax.bdp.hadoop.cfs.compaction.CFSCompactionStrategy"));
            // as the other DSE table features, CFS's sblocks tables load, and need dse_table_features_enabled
            Report report = checkSchema(StorageCompatibilityMode.DSE_5_1);
            assertThat(report.blocking).isEmpty();
            assertThat(report.warnings).containsExactly("CFSCompactionStrategy table cfs.sblocks: a node in storage_compatibility_mode DSE_5_1 doesn't start with " +
                                                        "them without dse_table_features_enabled: true in this release's cassandra.yaml, which keeps them " +
                                                        "(Upgrading from DSE, Configuration of this release)");
        }
        finally
        {
            schemaChange("DROP KEYSPACE cfs");
            schemaChange("DROP KEYSPACE dsefs");
        }
    }

    @Test
    public void testCredentialsFile() throws Throwable
    {
        Path file = folder.newFile().toPath();
        Files.write(file, List.of("; a comment", "[other]", "username = x", "[plain_text_auth]", "username = admin", "password: p=w:d",
                                  "[other] ; a comment", "password = y"));
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
        assertThat(DsePreflight.credentialsFileProblem(file)).isNull();
        assertThat(DsePreflight.readCredentials(file)).containsExactlyInAnyOrderEntriesOf(ImmutableMap.of("username", "admin", "password", "p=w:d"));

        Files.write(file, List.of("[PlainTextAuthProvider]", "username = fred", "password = !!bang!!$"));
        assertThat(DsePreflight.readCredentials(file)).containsExactlyInAnyOrderEntriesOf(ImmutableMap.of("username", "fred", "password", "!!bang!!$"));

        for (String readable : new String[]{ "rw-r-----", "rw----r--" })
        {
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString(readable));
            assertThat(DsePreflight.credentialsFileProblem(file)).isEqualTo("the credentials file " + file + " is readable by group or others: chmod 600 it");
        }

        Files.write(file, List.of("[plain_text_auth]", "username = admin"));
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        assertThat(DsePreflight.run(new String[]{ "--cassandra-yaml", "c.yaml", "--dse-yaml", "d.yaml", "--credentials", file.toString() },
                                    new PrintStream(new ByteArrayOutputStream()), new PrintStream(err)))
            .isEqualTo(DsePreflight.ERROR);
        assertThat(err.toString()).contains("has no username or password");
    }

    @Test
    public void testReleases() throws Throwable
    {
        assertThat(DsePreflightNode.modeOf("6.8.66")).isEqualTo(StorageCompatibilityMode.DSE_6_8);
        assertThat(DsePreflightNode.modeOf("6.9.26")).isEqualTo(StorageCompatibilityMode.DSE_6_9);
        assertThat(DsePreflightNode.modeOf("5.1.51")).isEqualTo(StorageCompatibilityMode.DSE_5_1);
        assertThat(DsePreflightNode.modeOf("6.8.60")).isEqualTo(StorageCompatibilityMode.DSE_6_8);
        assertThat(DsePreflightNode.modeOf("6.0.18")).isNull();
        assertThat(DsePreflightNode.modeOf("5.1.40")).isNull();

        Report report = new Report();
        DsePreflightNode node = new DsePreflightNode(sessionNet(ProtocolVersion.V4), new DsePreflightNode.Inputs(), report);
        assertThat(node.checkRelease("5.1.51")).isEqualTo(StorageCompatibilityMode.DSE_5_1);
        assertThat(node.checkRelease("6.8.60")).isEqualTo(StorageCompatibilityMode.DSE_6_8);
        assertThat(node.checkRelease("5.1.40")).isNull();
        assertThat(report.blocking).containsExactly("this node ran DSE 5.1.40, not DSE 5.1.51; upgrade DSE to 5.1.51 first: start each node in the DSE mode " +
                                                    "that takes the release it ran, upgrading DSE first where said");
    }

    @Test
    public void testViews() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        assertThat(checkSchema().blocking).isEmpty();

        execute("INSERT INTO system.view_builds_in_progress (keyspace_name, view_name, start_token, end_token) VALUES (?, ?, '0', '1')", KEYSPACE, view);
        assertThat(checkSchema().blocking).singleElement().asString()
                                          .startsWith("materialized view " + KEYSPACE + '.' + view + " is being built on this node: ");
        // DSE 5.1 has no view_builds_in_progress, and a view it builds isn't in built_views
        assertThat(checkSchema(StorageCompatibilityMode.DSE_5_1).blocking).isEmpty();
        execute("DELETE FROM system.view_builds_in_progress WHERE keyspace_name = ? AND view_name = ?", KEYSPACE, view);

        execute("DELETE FROM system.built_views WHERE keyspace_name = ? AND view_name = ?", KEYSPACE, view);
        for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_5_1 })
            assertThat(checkSchema(dseMode).blocking).singleElement().asString()
                                                     .startsWith("materialized view " + KEYSPACE + '.' + view + " isn't built on this node: ");
    }

    @Test
    public void testAccessRestrictions() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        DseFixtures.addDseRolePermissionsColumns();
        execute("INSERT INTO system_auth.role_permissions (role, resource, restricted) VALUES ('r', 'data/ks/u', {'SELECT'})");
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('r', 'rows/eu/data/ks/t', {'UPDATE'})");
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('r', 'data/ks/t', {'UPDATE'})");
        execute("UPDATE system_schema.tables SET extensions = ? WHERE keyspace_name = ? AND table_name = ?",
                ImmutableMap.of("DSE_RLACA", ByteBuffer.wrap(new byte[]{ 1 })), KEYSPACE, table);
        try
        {
            Report report = checkSchema();
            assertThat(report.blocking).containsExactly("RESTRICT SELECT on data/ks/u of role r, which this release doesn't enforce: remove it, see " + DsePreflightNode.SECTION_ACCESS,
                                                        "row-level grant of UPDATE on rows/eu/data/ks/t of role r, which this release doesn't enforce: remove it, see " + DsePreflightNode.SECTION_ACCESS,
                                                        "RESTRICT ROWS on " + KEYSPACE + '.' + table + ", which this release doesn't enforce: remove it, see " + DsePreflightNode.SECTION_ACCESS);
            assertThat(report.warnings).singleElement().asString().startsWith("role r has UPDATE on data/ks/t without TRUNCATE");
        }
        finally
        {
            execute("DELETE FROM system_auth.role_permissions WHERE role = 'r'");
        }
    }

    @Test
    public void testSettings() throws Throwable
    {
        Report report = checkSettings(StorageCompatibilityMode.DSE_6_8,
                                      ImmutableMap.of("endpoint_snitch", "GossipingPropertyFileSnitch", "nodesync", ImmutableMap.of("enabled", false)),
                                      ImmutableMap.of(), Collections.emptyList());
        assertThat(report.blocking).isEmpty();

        report = checkSettings(StorageCompatibilityMode.DSE_6_9,
                               ImmutableMap.of("hints_compression", List.of(ImmutableMap.of("class_name", "com.datastax.bdp.EncryptingLZ4Compressor")),
                                               "server_encryption_options", ImmutableMap.of("internode_encryption", "all"),
                                               "backup_service", ImmutableMap.of("enabled", true)),
                               ImmutableMap.of("dsefs_options", ImmutableMap.of("enabled", true), "system_info_encryption", ImmutableMap.of("enabled", "true")),
                               List.of("-Ddse.schema_change_forwarding.enabled=true"));
        assertThat(report.blocking).containsExactly("dsefs_options.enabled is true in dse.yaml: turn it off, see " + DsePreflightNode.SECTION_REMOVE,
                                                    "system_info_encryption.enabled is true in dse.yaml: turn it off, see " + DsePreflightNode.SECTION_REMOVE,
                                                    "the node runs DseSimpleSnitch, which this release doesn't have: switch to GossipingPropertyFileSnitch, see " + DsePreflightNode.SECTION_SETTINGS,
                                                    "hints_compression in cassandra.yaml is a compressor this release doesn't have (com.datastax.bdp.EncryptingLZ4Compressor): change it and let DSE replay or deliver what it wrote with it, see " + DsePreflightNode.SECTION_REMOVE,
                                                    "NodeSync isn't turned off (nodesync.enabled: false in cassandra.yaml), see " + DsePreflightNode.SECTION_SETTINGS,
                                                    "the backup service is on (backup_service.enabled in cassandra.yaml): turn it off, see " + DsePreflightNode.SECTION_SETTINGS,
                                                    "internode encryption without server_encryption_options.enable_legacy_ssl_storage_port: true, see " + DsePreflightNode.SECTION_SETTINGS);
        assertThat(report.warnings).singleElement().asString().startsWith("JVM option -Ddse.schema_change_forwarding.enabled=true");

        report = checkSettings(StorageCompatibilityMode.DSE_5_1,
                               ImmutableMap.of("endpoint_snitch", "com.datastax.bdp.snitch.DseDelegateSnitch", "start_rpc", true),
                               ImmutableMap.of("delegated_snitch", "org.apache.cassandra.locator.GossipingPropertyFileSnitch"),
                               List.of("-Denable-old-dse-state=true"));
        assertThat(report.blocking).containsExactly("start_rpc is true: move Thrift clients to CQL and set start_rpc: false, see " + DsePreflightNode.SECTION_DSE_51,
                                                    "JVM option -Denable-old-dse-state=true: remove it, see " + DsePreflightNode.SECTION_DSE_51);

        DsePreflightNode.Inputs inputs = new DsePreflightNode.Inputs();
        inputs.cassandraYaml = ImmutableMap.of("endpoint_snitch", "GossipingPropertyFileSnitch", "nodesync", ImmutableMap.of("enabled", false));
        report = new Report();
        DsePreflightNode node = new DsePreflightNode(sessionNet(ProtocolVersion.V4), inputs, report);
        node.mode = StorageCompatibilityMode.DSE_6_8;
        node.hasSai = true;
        node.checkSettings();
        assertThat(report.blocking).containsExactly("the node has SAI indexes and runs without -Ddse.disable_endpoint_group_range_reads=true, see " + DsePreflightNode.SECTION_SETTINGS);
    }

    @Test
    public void testWorkloads() throws Throwable
    {
        Report report = new Report();
        DsePreflightNode node = new DsePreflightNode(sessionNet(ProtocolVersion.V4), new DsePreflightNode.Inputs(), report);
        node.checkWorkloads("this node", "127.0.0.1", Set.of("Cassandra"), false);
        node.checkWorkloads("this node", "127.0.0.1", Set.of("Cassandra"), null);
        assertThat(report.blocking).isEmpty();
        assertThat(report.warnings).isEmpty();

        String remedy = ": turn DSE Graph and Analytics off on every DSE node before the upgrade, see " + DsePreflightNode.SECTION_REMOVE;
        node.checkWorkloads("this node", "127.0.0.1", Set.of("Cassandra", "Analytics"), false);
        node.checkWorkloads("node 127.0.0.3 (host id h3)", "127.0.0.3", Set.of("Cassandra"), true);
        node.checkWorkloads("node 127.0.0.4 (host id h4)", "127.0.0.4", Set.of("SearchAnalytics"), false);
        assertThat(report.blocking).containsExactly("this node runs the workloads [Analytics, Cassandra]" + remedy,
                                                    "node 127.0.0.3 (host id h3) runs DSE Graph" + remedy,
                                                    "node 127.0.0.4 (host id h4) runs the workloads [SearchAnalytics]" + remedy);
        assertThat(report.warnings).singleElement().asString().startsWith("node 127.0.0.4 runs the Search workload");
    }

    @Test
    public void testFilesOfDseNodes() throws Throwable
    {
        for (DseFixtures.DseNode node : DseFixtures.DseNode.values())
        {
            Path data = folder.newFolder(node.dir).toPath();
            FileUtils.copyDirectory(DseFixtures.nodeDirectory(node).toFile(), data.toFile());
            // the node that ran DSE's features has no commit log or hints fixtures of its own
            String killed = node == DseFixtures.DseNode.DSE_5_1_51_FEATURES ? DseFixtures.DseNode.DSE_5_1_51.dir : node.dir;
            Report report = checkFiles(DseFixtures.KILLED_NODE_RELEASES.get(killed), data, killed);
            assertThat(report.blocking).isEmpty();
            assertThat(report.warnings).isEmpty();
        }
    }

    @Test
    public void testSSTables() throws Throwable
    {
        Path data = folder.newFolder("data").toPath();
        FileUtils.copyDirectory(DseFixtures.nodeDirectory(DseFixtures.DseNode.DSE_6_8_66).toFile(), data.toFile());
        Path table;
        try (Stream<Path> tables = Files.list(data.resolve("ks")))
        {
            table = tables.filter(p -> p.getFileName().toString().startsWith("t-")).findFirst().get();
        }
        Path compressionInfo;
        try (Stream<Path> files = Files.list(table))
        {
            compressionInfo = files.filter(p -> p.getFileName().toString().endsWith("-CompressionInfo.db")).findFirst().get();
        }
        setCompressor(compressionInfo, "org.apache.cassandra.io.compress.Encryptor");
        // the start refuses an encrypted compression info without its data file too
        Files.copy(compressionInfo, table.resolve("bb-9-bti-CompressionInfo.db"));
        Path truncated;
        try (Stream<Path> files = Files.walk(data.resolve("ks")))
        {
            truncated = files.filter(p -> p.getFileName().toString().endsWith("-CompressionInfo.db") && !p.startsWith(table)).findFirst().get();
        }
        Files.write(truncated, new byte[]{ 0 });
        try (Stream<Path> files = Files.walk(data.resolve("ks")))
        {
            for (Path file : (Iterable<Path>) files::iterator)
                Files.setLastModifiedTime(file, FileTime.fromMillis(System.currentTimeMillis() - 120_000));
        }
        Files.createFile(table.resolve("lb-2-big-Data.db"));
        Path encrypted = Path.of(compressionInfo.toString().replace("-CompressionInfo.db", "-Data.db"));

        Report report = checkFiles(StorageCompatibilityMode.DSE_6_8, data, "dse-6.8.66");
        assertThat(report.blocking).hasSize(3);
        assertThat(report.blocking.get(0)).startsWith("sstables of a version a node in storage_compatibility_mode DSE_6_8 doesn't read; run nodetool upgradesstables on DSE: ")
                                          .contains("lb-2-big-Data.db");
        assertThat(report.blocking.get(1)).startsWith("sstables that DSE's transparent data encryption encrypted, which this release can't read: ")
                                          .endsWith(": " + encrypted + ", " + table.resolve("bb-9-bti-Data.db"));
        assertThat(report.blocking.get(2)).isEqualTo("sstables whose CompressionInfo.db can't be read, nor by this release; find out why: " +
                                                     truncated.toString().replace("-CompressionInfo.db", "-Data.db"));
    }

    @Test
    public void testHintsAndCommitLogHeaders() throws Throwable
    {
        Path data = folder.newFolder("data").toPath();
        Path commitLog = folder.newFolder("commitlog").toPath();
        Path hints = folder.newFolder("hints").toPath();
        long id = System.currentTimeMillis();
        writeSegmentHeader(commitLog.resolve("CommitLog-680-" + id + ".log"), 680, id, null, ImmutableMap.of("encCipher", "AES/CBC/PKCS5Padding"));
        writeSegmentHeader(commitLog.resolve("CommitLog-680-" + (id + 1) + ".log"), 680, id + 1, new ParameterizedClass("com.datastax.bdp.EncryptingLZ4Compressor"), ImmutableMap.of());
        writeSegmentHeader(commitLog.resolve("CommitLog-680-" + (id + 2) + ".log"), 680, id + 2, new ParameterizedClass("LZ4Compressor"), ImmutableMap.of());
        Files.write(commitLog.resolve("CommitLog-680-" + (id + 3) + ".log"), new byte[1024]);
        UUID hostId = UUID.randomUUID();
        writeHintsHeader(hints.resolve(hostId + "-" + id + "-v1.hints"), -1, hostId, id, "{\"encryption\":{\"cipher\":\"AES\"}}");
        writeHintsHeader(hints.resolve(hostId + "-" + (id + 1) + "-v1.hints"), -1, hostId, id + 1, "{\"compression\":{\"class_name\":\"com.datastax.Unknown\"}}");
        writeHintsHeader(hints.resolve(hostId + "-" + (id + 2) + "-v1.hints"), -1, hostId, id + 2, "{\"compression\":{\"class_name\":\"LZ4Compressor\"}}");
        writeHintsHeader(hints.resolve(hostId + "-" + (id + 3) + "-7.hints"), 7, hostId, id + 3, "{}");
        // a header that doesn't checksum: blocking once settled, ignored while it may still be written
        Path damaged = hints.resolve(hostId + "-" + (id + 4) + "-v1.hints"), written = hints.resolve(hostId + "-" + (id + 5) + "-v1.hints");
        Files.write(damaged, new byte[64]);
        Files.setLastModifiedTime(damaged, FileTime.fromMillis(System.currentTimeMillis() - 120_000));
        Files.write(written, new byte[]{ 1 });

        DsePreflightNode.Inputs inputs = new DsePreflightNode.Inputs();
        inputs.dataDirectories.add(data);
        inputs.commitLogDirectory = commitLog;
        inputs.hintsDirectory = hints;
        Report report = new Report();
        DsePreflightNode node = new DsePreflightNode(sessionNet(ProtocolVersion.V4), inputs, report);
        node.mode = StorageCompatibilityMode.DSE_6_8;
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        node.checkFiles();
        assertThat(report.warnings).isEmpty();
        assertThat(report.blocking).containsExactlyInAnyOrder(
            "commit log segments this release can't read (encrypted); let DSE replay or deliver them first, see " + DsePreflightNode.SECTION_REMOVE + ": " + commitLog.resolve("CommitLog-680-" + id + ".log"),
            "commit log segments this release can't read (a compressor this release doesn't have (com.datastax.bdp.EncryptingLZ4Compressor)); let DSE replay or deliver them first, see " + DsePreflightNode.SECTION_REMOVE + ": " + commitLog.resolve("CommitLog-680-" + (id + 1) + ".log"),
            "hints files this release can't read (encrypted); let DSE replay or deliver them first, see " + DsePreflightNode.SECTION_REMOVE + ": " + hints.resolve(hostId + "-" + id + "-v1.hints"),
            "hints files this release can't read (a compressor this release doesn't have (com.datastax.Unknown)); let DSE replay or deliver them first, see " + DsePreflightNode.SECTION_REMOVE + ": " + hints.resolve(hostId + "-" + (id + 1) + "-v1.hints"),
            "hints files this release can't read (hints version 7, which this release doesn't read); let DSE replay or deliver them first, see " + DsePreflightNode.SECTION_REMOVE + ": " + hints.resolve(hostId + "-" + (id + 3) + "-7.hints"),
            "hints files whose header can't be read, nor by this release; find out why: " + damaged);
    }

    private Report checkSchema() throws Throwable
    {
        return checkSchema(StorageCompatibilityMode.DSE_6_8);
    }

    private Report checkSchema(StorageCompatibilityMode dseMode) throws Throwable
    {
        Report report = new Report();
        DsePreflightNode node = new DsePreflightNode(sessionNet(ProtocolVersion.V4), new DsePreflightNode.Inputs(), report);
        node.mode = dseMode;
        DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
        DatabaseDescriptor.setDseTableFeaturesEnabled(true);
        try
        {
            node.checkSchema();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            DatabaseDescriptor.setDseTableFeaturesEnabled(false);
        }
        return report;
    }

    private Report checkSettings(StorageCompatibilityMode mode, Map<String, Object> cassandraYaml, Map<String, Object> dseYaml, List<String> jvmArguments) throws Throwable
    {
        DsePreflightNode.Inputs inputs = new DsePreflightNode.Inputs();
        inputs.cassandraYaml = cassandraYaml;
        inputs.dseYaml = dseYaml;
        inputs.jvmArguments = jvmArguments;
        Report report = new Report();
        DsePreflightNode node = new DsePreflightNode(sessionNet(ProtocolVersion.V4), inputs, report);
        node.mode = mode;
        node.checkSettings();
        return report;
    }

    private Report checkFiles(StorageCompatibilityMode mode, Path data, String killedRelease) throws Throwable
    {
        DsePreflightNode.Inputs inputs = new DsePreflightNode.Inputs();
        inputs.dataDirectories.add(data);
        inputs.commitLogDirectory = folder.newFolder().toPath();
        inputs.hintsDirectory = folder.newFolder().toPath();
        DseFixtures.copyKilledNodeFiles(killedRelease, "commitlog", inputs.commitLogDirectory);
        DseFixtures.copyKilledNodeFiles(killedRelease, "hints", inputs.hintsDirectory);
        Report report = new Report();
        DsePreflightNode node = new DsePreflightNode(sessionNet(ProtocolVersion.V4), inputs, report);
        node.mode = mode;
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        node.checkFiles();
        return report;
    }

    /** Rewrites the compressor class name at the start of a {@code CompressionInfo.db} file. */
    private static void setCompressor(Path compressionInfo, String className) throws IOException
    {
        byte[] bytes = Files.readAllBytes(compressionInfo);
        int nameLength = new DataInputStream(new ByteArrayInputStream(bytes)).readUnsignedShort();
        ByteArrayOutputStream rewritten = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(rewritten))
        {
            out.writeUTF(className);
            out.write(bytes, 2 + nameLength, bytes.length - 2 - nameLength);
        }
        Files.write(compressionInfo, rewritten.toByteArray());
    }

    private static void writeSegmentHeader(Path file, int version, long id, ParameterizedClass compression, Map<String, String> additionalHeaders) throws IOException
    {
        ByteBuffer buffer = ByteBuffer.allocate(4096);
        CommitLogDescriptor.writeHeader(buffer, new CommitLogDescriptor(version, id, compression, new EncryptionContext()), additionalHeaders);
        Files.write(file, buffer.array());
    }

    /** Writes a hints file descriptor as {@code HintsDescriptor} lays it out. */
    private static void writeHintsHeader(Path file, int version, UUID hostId, long timestamp, String parameters) throws IOException
    {
        byte[] params = parameters.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes))
        {
            CRC32 crc = new CRC32();
            out.writeInt(version);
            updateChecksumInt(crc, version);
            out.writeLong(timestamp);
            updateChecksumInt(crc, (int) timestamp);
            updateChecksumInt(crc, (int) (timestamp >>> 32));
            for (long half : new long[]{ hostId.getMostSignificantBits(), hostId.getLeastSignificantBits() })
            {
                out.writeLong(half);
                updateChecksumInt(crc, (int) half);
                updateChecksumInt(crc, (int) (half >>> 32));
            }
            out.writeInt(params.length);
            updateChecksumInt(crc, params.length);
            out.writeInt((int) crc.getValue());
            out.write(params);
            crc.update(params, 0, params.length);
            out.writeInt((int) crc.getValue());
        }
        Files.write(file, bytes.toByteArray());
    }
}
