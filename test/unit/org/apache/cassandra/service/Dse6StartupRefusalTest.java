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
package org.apache.cassandra.service;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.After;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.StartupChecksConfiguration;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.nodes.CC4NodesFileReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.dsecompat.DseFixtures.DseVersion.DSE_6_8_65;
import static org.apache.cassandra.dsecompat.DseFixtures.DseVersion.DSE_6_9_26;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_5_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_9;
import static org.apache.cassandra.utils.StorageCompatibilityMode.HCD_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.HCD_2;
import static org.apache.cassandra.utils.StorageCompatibilityMode.NONE;
import static org.apache.cassandra.utils.StorageCompatibilityMode.UPGRADING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A start that the DSE 6 upgrade marker, DSE's node metadata or the directories of a DSE 5.1 node refuse, run through
 * {@link CassandraDaemon#setup}: the refusal comes before the commit log starts, so the start leaves the node's
 * directories as they were, and the start in {@code DSE_6} that the refusal names as its remedy is not refused by anything the refused start left.
 * <p>
 * A class of its own: the daemon's setup installs process-wide state (the security manager, the file system error
 * handler) that the other tests of the startup checks do not expect. It works in the directories of the test
 * configuration, emptied first, rather than in directories of its own: the construction of the commit log, which
 * this test must not reach, would set the directories back to the configured ones.
 */
public class Dse6StartupRefusalTest
{
    private static final StartupChecksConfiguration OPTIONS = new StartupChecksConfiguration(new StartupChecks().withDefaultTests(), new HashMap<>());

    private static final StorageCompatibilityMode[] MODES = { StorageCompatibilityMode.HCD_2, StorageCompatibilityMode.HCD_1,
                                                              StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE,
                                                              DSE_6_8, DSE_6_9 };

    /** Written by the first start that passes the startup checks. */
    private static final String PAXOS_BALLOTS = "system/_paxos_repair_state/ballot.meta";
    private static final String PEERS_V2 = "system/peers_v2-c4325fbb8e5e3bafbd070f9250ed818e";
    private static final String LOCAL = "system/local-7ad54392bcdd35a684174e047860b377";
    private static final String HIDDEN_COLUMNS = "system_schema/hidden_columns-2461e8b28f6a31a1ac7230b9cd9c6ca5";
    private static final String INSIGHTS_CONFIG = "dse_insights_local/insights_config-7ba4135a6fa13a9f8274ecb5ad677659";

    private static StorageCompatibilityMode storageModeBefore;

    @BeforeClass
    public static void init()
    {
        DatabaseDescriptor.daemonInitialization();
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void tearDown() throws IOException
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        // the test build does not empty the metadata directory after the tests
        Files.deleteIfExists(DseUpgradeMarker.path());
    }

    /** The node's directories: data, commit log, metadata, hints, saved caches and, when set, CDC. */
    private static List<File> directories()
    {
        List<File> directories = new ArrayList<>(Arrays.asList(DatabaseDescriptor.getAllDataFileLocations()));
        directories.add(DatabaseDescriptor.getCommitLogLocation());
        directories.add(DatabaseDescriptor.getMetadataDirectory());
        directories.add(DatabaseDescriptor.getHintsDirectory());
        directories.add(DatabaseDescriptor.getSavedCachesLocation());
        if (DatabaseDescriptor.getCDCLogLocation() != null)
            directories.add(DatabaseDescriptor.getCDCLogLocation());
        return directories;
    }

    /**
     * Every file and directory under the node's directories, by path, with its size (-1 for a directory) and its last
     * modification time.
     */
    private static Map<String, String> content() throws IOException
    {
        Map<String, String> content = new TreeMap<>();
        for (File directory : directories())
        {
            try (Stream<Path> paths = Files.walk(directory.toPath()))
            {
                for (Path path : (Iterable<Path>) paths::iterator)
                {
                    BasicFileAttributes attributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                    content.put(path.toString(), (attributes.isDirectory() ? -1 : attributes.size()) + " " +
                                                 attributes.lastModifiedTime());
                }
            }
        }
        return content;
    }

    private static void emptyDirectories()
    {
        for (File directory : directories())
        {
            if (directory.exists())
                directory.deleteRecursive();
            directory.createDirectoriesIfNotExists();
        }
    }

    @Test
    public void aStartInNoneRefusedByTheMarkerLeavesTheDirectoriesAsTheyWere() throws Exception
    {
        emptyDirectories();

        // a storage mode whose commit log segments the start in DSE_6 refuses: had the commit log started before the
        // refusal, its first segment would have been one of them
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        String segmentOfThisMode = new CommitLogDescriptor(1, null, null).fileName();
        assertThat(DseStartupChecks.isCommitLogSegmentRefused(segmentOfThisMode, DSE_6_8)).isTrue();

        assertThat(DseUpgradeMarker.writeIfAbsent("DSE 6")).isTrue();
        Map<String, String> before = content();

        // the check itself refuses, so that setup below stops at it rather than going through a whole start
        assertThatThrownBy(() -> DseStartupChecks.beforeCommitLogStart(OPTIONS))
        .isInstanceOf(StartupException.class)
        .satisfies(e -> assertThat(((StartupException) e).returnCode).isEqualTo(StartupException.ERR_WRONG_CONFIG));

        assertThatThrownBy(() -> new CassandraDaemon(true).setup())
        .isExactlyInstanceOf(RuntimeException.class)
        .hasNoCause()
        .hasMessageStartingWith("storage_compatibility_mode is NONE but the DSE upgrade marker " +
                                DseUpgradeMarker.path() + " exists");

        assertThat(content()).isEqualTo(before);
        assertThat(DatabaseDescriptor.getCommitLogLocation().toPath()).isEmptyDirectory();
    }

    /**
     * A start on DSE 6 data in another mode is refused with nothing written, nor moved from the second data directory, so
     * that the DSE mode then accepts it.
     */
    @Test
    public void aStartOnDse6DataOutsideTheModeLeavesTheDirectoriesAsTheyWere() throws Exception
    {
        File[] dataDirectories = DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations();
        File second = new File(Files.createTempDirectory("second"));
        try
        {
            DatabaseDescriptor.setDataDirectories(new File[]{ dataDirectories[0], second });
            for (DseFixtures.DseVersion version : DseFixtures.DseVersion.values())
            {
                emptyDirectories();
                Path table = Files.createDirectories(second.toPath().resolve("system_schema/tables-afddfb9dbc1e30688056eed6c302ba09"));
                Files.write(table.resolve("bb-1-bti-Data.db"), new byte[]{ 1 });
                DseFixtures.installNodesDirectory(DatabaseDescriptor.getMetadataDirectory().toPath(), version, false);

                StorageCompatibilityMode dseMode = version == DSE_6_9_26 ? DSE_6_9 : DSE_6_8;
                assertRefusedWithNothingWritten("nodes/local in the metadata directory names DSE release " + version.releaseVersion +
                                                ": start this node in storage_compatibility_mode " + dseMode + ", not ",
                                                HCD_2, HCD_1, UPGRADING, NONE, DSE_5_1, dseMode == DSE_6_8 ? DSE_6_9 : DSE_6_8);

                DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
                DseStartupChecks.beforeCommitLogStart(OPTIONS);
                DseStartupChecks.checkDseArtefacts.execute(OPTIONS);
            }
        }
        finally
        {
            emptyDirectories();
            DatabaseDescriptor.setDataDirectories(dataDirectories);
            second.deleteRecursive();
        }
    }

    /** A crash of DSE while it wrote nodes/local leaves the last complete content in its backup. */
    @Test
    public void anInterruptedWriteOfDseIsReadFromItsBackup() throws Exception
    {
        String refusal = "nodes/local in the metadata directory names DSE release 4.0.0.6926";
        emptyDirectories();
        Path nodes = DseFixtures.installNodesDirectory(DatabaseDescriptor.getMetadataDirectory().toPath(), DSE_6_9_26, false);
        Files.move(nodes.resolve("local"), nodes.resolve("local.old"));
        assertRefusedWithNothingWritten(refusal);

        Files.write(nodes.resolve("local"), new byte[]{ 1 });
        assertRefusedWithNothingWritten(refusal);
        emptyDirectories();
    }

    /** The release is read whatever the other fields hold, such as tokens the configured partitioner cannot read. */
    @Test
    public void theTokensOfAnotherPartitionerDontHideTheRelease() throws Exception
    {
        emptyDirectories();
        Path nodes = DseFixtures.installNodesDirectory(DatabaseDescriptor.getMetadataDirectory().toPath(), DSE_6_9_26, false);
        ObjectMapper mapper = CC4NodesFileReader.createCC4ObjectMapper();
        Map<String, Object> local = mapper.readValue(Files.readAllBytes(nodes.resolve("local")), new TypeReference<Map<String, Object>>() {});
        local.put("tokens", Arrays.asList(new byte[]{ 1 }));
        Files.write(nodes.resolve("local"), mapper.writeValueAsBytes(local));
        IPartitioner partitioner = DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        try
        {
            assertRefusedWithNothingWritten("nodes/local in the metadata directory names DSE release 4.0.0.6926");
        }
        finally
        {
            DatabaseDescriptor.setPartitionerUnsafe(partitioner);
        }
        emptyDirectories();
    }

    @Test
    public void aStartOnDse67DataIsRefusedInEveryMode() throws Exception
    {
        emptyDirectories();
        installNodesDirectory("4.0.0.6712");
        assertRefusedWithNothingWritten("nodes/local in the metadata directory names DSE release 4.0.0.6712: this release upgrades in " +
                                        "place only from DSE 5.1, 6.8 and 6.9", StorageCompatibilityMode.values());
        emptyDirectories();
    }

    @Test
    public void nodeMetadataThatCannotBeReadRefusesTheStart() throws Exception
    {
        emptyDirectories();
        Path nodes = Files.createDirectories(DatabaseDescriptor.getMetadataDirectory().toPath().resolve("nodes"));
        DatabaseDescriptor.setStorageCompatibilityMode(HCD_2);
        DseStartupChecks.beforeCommitLogStart(OPTIONS);

        Files.write(nodes.resolve("local"), new byte[]{ 1 });
        assertRefusedWithNothingWritten("Unable to check the node metadata files for a DSE release: Failed to read the " +
                                        "release version from the node metadata file " + nodes.resolve("local"));
        emptyDirectories();
    }

    /** As when the directory still belongs to DSE's user: what it holds can't be told, so it doesn't count as absent. */
    @Test
    public void aMetadataDirectoryThatCannotBeSearchedRefusesTheStart() throws Exception
    {
        emptyDirectories();
        Path metadata = DatabaseDescriptor.getMetadataDirectory().toPath();
        DseFixtures.installNodesDirectory(metadata, DSE_6_9_26, false);
        assertRefusedWithPermissions(metadata, "---------",
                                     "Unable to check the node metadata files for a DSE release: Failed to read the release version " +
                                     "from the node metadata file " + metadata.resolve("nodes").resolve("local.old"));
        emptyDirectories();
    }

    private static void assertRefusedWithNothingWritten(String refusal, StorageCompatibilityMode... modes) throws IOException
    {
        Map<String, String> before = content();
        assertRefused(refusal, modes);
        assertThat(content()).isEqualTo(before);
    }

    /** As {@link #assertRefusedWithNothingWritten}, while {@code directory} has only {@code permissions}. */
    private static void assertRefusedWithPermissions(Path directory, String permissions, String refusal, StorageCompatibilityMode... modes) throws IOException
    {
        Assume.assumeTrue("POSIX permissions", FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
        Map<String, String> before = content();
        Set<PosixFilePermission> permissionsBefore = Files.getPosixFilePermissions(directory);
        Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString(permissions));
        try
        {
            Assume.assumeFalse("the directory stays searchable (run as root?)", Files.isExecutable(directory));
            assertRefused(refusal, modes);
        }
        finally
        {
            Files.setPosixFilePermissions(directory, permissionsBefore);
        }
        assertThat(content()).isEqualTo(before);
    }

    /** Both the check and the daemon's setup refuse the start, in the given modes or, without any, outside the DSE modes. */
    private static void assertRefused(String refusal, StorageCompatibilityMode... modes)
    {
        for (StorageCompatibilityMode mode : modes.length > 0 ? modes : new StorageCompatibilityMode[]{ HCD_2, HCD_1, UPGRADING, NONE })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThatThrownBy(() -> DseStartupChecks.beforeCommitLogStart(OPTIONS))
            .isInstanceOf(StartupException.class)
            .hasMessageStartingWith(refusal);
            assertThatThrownBy(() -> new CassandraDaemon(true).setup())
            .isExactlyInstanceOf(RuntimeException.class)
            .hasMessageStartingWith(refusal);
        }
    }

    /** What the refused start leaves, the marker in otherwise empty directories, doesn't refuse a start in DSE 6. */
    @Test
    public void aStartInDse6IsNotRefusedByWhatTheRefusedStartLeft() throws Exception
    {
        emptyDirectories();
        assertThat(DseUpgradeMarker.writeIfAbsent("DSE 6")).isTrue();

        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
        DseStartupChecks.beforeCommitLogStart(OPTIONS);
        DseStartupChecks.checkDseArtefacts.execute(OPTIONS);
    }

    /**
     * The directories a DSE 5.1.51 node made at its first start, in each of two data directories, as DSE makes them, next to
     * the separate system directory this release can have.
     */
    @Test
    public void aStartOnDse51DataOutsideTheModeLeavesTheDirectoriesAsTheyWere() throws Exception
    {
        inTheDirectoriesOfDse51(data -> {
            Path fixture = DseFixtures.dse51().tableDirectory(DseFixtures.dse51().systemSSTables(false), "local");
            Path local = data[1].toPath().resolve("system").resolve(fixture.getFileName());
            for (Path component : DseFixtures.dse51().sstableComponents(fixture))
                Files.copy(component, local.resolve(component.getFileName()));
            // no table directory
            Files.createFile(data[0].toPath().resolve("system").resolve("repairs-old"));
            assertRefused();
            assertStartsIn(StorageCompatibilityMode.DSE_5_1);

            createTableDirectoriesOfThisSoftware(data[0]);
            assertRefused();
            assertStartsIn(StorageCompatibilityMode.DSE_5_1);
        });
    }

    /** The directories of DSE 6 nodes that never ran a repair, started on another metadata directory than DSE's. */
    @Test
    public void aStartOnDse6DataWithoutItsNodeMetadataLeavesTheDirectoriesAsTheyWere() throws Exception
    {
        for (String release : new String[]{ "6.8.66", "6.9.26" })
            inTheDirectoriesOf(DseFixtures.dataDirectories(release), data -> {
                assertRefusedWithNothingWritten("The data directories are those of a DSE 6 node, with ", StorageCompatibilityMode.values());
                assertThatThrownBy(() -> DseStartupChecks.beforeCommitLogStart(OPTIONS))
                .hasMessageEndingWith(", but the metadata directory " + DatabaseDescriptor.getMetadataDirectory() +
                                      " has no nodes/local: set metadata_directory to DSE's and storage_compatibility_mode to " +
                                      "DSE_6_8 or DSE_6_9, that of its DSE release");
                // as the rollback in place to DSE 6 leaves them
                createTableDirectoriesOfThisSoftware(data[0]);
                Files.write(data[0].toPath().resolve(PEERS_V2).resolve("bb-1-bti-Data.db"), new byte[]{ 1 });
                assertRefusedWithNothingWritten("The data directories are those of a DSE 6 node, with ", StorageCompatibilityMode.values());

                boolean dse68 = release.startsWith("6.8");
                DseFixtures.installNodesDirectory(DatabaseDescriptor.getMetadataDirectory().toPath(), dse68 ? DSE_6_8_65 : DSE_6_9_26, false);
                assertStartsIn(dse68 ? DSE_6_8 : DSE_6_9);
            });
    }

    /** A copy of the tables of DSE that have files, without the directories that are empty. */
    @Test
    public void aStartOnACopyOfDseDataWithoutEmptyDirectoriesLeavesItAsItWas() throws Exception
    {
        inTheDirectoriesOf(Arrays.asList(INSIGHTS_CONFIG, LOCAL), data -> {
            assertRefused();
            assertStartsIn(DSE_5_1);
            createTableDirectoriesOfThisSoftware(data[0]);
            assertRefused();
            assertStartsIn(DSE_5_1);
        });
        inTheDirectoriesOf(Arrays.asList(INSIGHTS_CONFIG, HIDDEN_COLUMNS), data -> {
            assertRefusedWithNothingWritten("The data directories are those of a DSE 6 node, with ", StorageCompatibilityMode.values());
            // as the rollback in place to DSE 6 leaves them
            createTableDirectoriesOfThisSoftware(data[0]);
            Files.write(data[0].toPath().resolve(PEERS_V2).resolve("bb-1-bti-Data.db"), new byte[]{ 1 });
            assertRefusedWithNothingWritten("The data directories are those of a DSE 6 node, with ", StorageCompatibilityMode.values());

            Files.write(data[0].toPath().resolve(PAXOS_BALLOTS), new byte[]{ 1 });
            assertStartsIn(StorageCompatibilityMode.values());
        });
    }

    /** Only directories show DSE's data, also behind a link, whose target can be on a disk that isn't mounted. */
    @Test
    public void filesAreNotTheTablesOfDse() throws Exception
    {
        inTheDirectoriesOf(Arrays.asList(LOCAL, PEERS_V2, "system_schema", "dse_insights_local"), data -> {
            // absolute, as the links resolve relative targets against their own directory
            Path root = data[1].toPath().toAbsolutePath();
            Path hiddenColumns = root.resolve(HIDDEN_COLUMNS);
            Path insightsConfig = root.resolve(INSIGHTS_CONFIG);
            Path missing = root.resolve("missing");
            Path danglingLink = Files.createSymbolicLink(root.resolve(PEERS_V2).resolve("backups"), missing);
            for (Path table : new Path[]{ hiddenColumns, insightsConfig })
            {
                Files.write(table, new byte[]{ 1 });
                assertStartsIn(StorageCompatibilityMode.values());
                Files.delete(table);
                Files.createSymbolicLink(table, missing);
                assertRefusedWithNothingWritten("The data directories are those of a DSE ");
                Files.delete(table);
            }

            Files.delete(danglingLink);
            Path target = Files.createDirectories(root.resolve("table"));
            Files.createSymbolicLink(insightsConfig, target);
            assertRefused();
            Files.createSymbolicLink(hiddenColumns, target);
            assertRefusedWithNothingWritten("The data directories are those of a DSE 6 node, with " + data[1].toPath().resolve(HIDDEN_COLUMNS), StorageCompatibilityMode.values());
        });
    }

    @Test
    public void dataDirectoriesThatCannotBeReadRefuseTheStart() throws Exception
    {
        String refusal = "Unable to check the data directories for those of a DSE node: cannot read ";
        List<String> directories = Arrays.asList(LOCAL, "system/_paxos_repair_state", "system_schema", "dse_insights_local");
        for (String directory : new String[]{ "system", "system/_paxos_repair_state", "system_schema", "dse_insights_local" })
            inTheDirectoriesOf(directories, data -> {
                assertStartsIn(StorageCompatibilityMode.values());
                Path unreadable = data[1].toPath().resolve(directory);
                assertRefusedWithPermissions(unreadable, "---------", refusal + unreadable, StorageCompatibilityMode.values());
            });
        // a directory that can be listed but not searched
        inTheDirectoriesOfDse51(data -> {
            Path ballots = data[1].toPath().resolve(PAXOS_BALLOTS);
            Files.createDirectories(ballots.getParent());
            Files.write(ballots, new byte[]{ 1 });
            assertStartsIn(StorageCompatibilityMode.values());
            assertRefusedWithPermissions(ballots.getParent(), "r--r--r--", refusal + ballots, StorageCompatibilityMode.values());
        });
        for (String table : new String[]{ HIDDEN_COLUMNS, INSIGHTS_CONFIG })
            inTheDirectoriesOf(Arrays.asList(LOCAL, table), data -> {
                Path directory = data[1].toPath().resolve(table);
                assertRefusedWithPermissions(directory.getParent(), "r--r--r--", refusal + directory, StorageCompatibilityMode.values());
            });
    }

    @Test
    public void dataOfOtherReleasesIsNotRefusedAsThatOfDse() throws Exception
    {
        // a start of a later release passed the startup checks
        for (List<String> directories : Arrays.asList(DseFixtures.dse51().dataDirectories(), DseFixtures.dataDirectories("6.8.66"), DseFixtures.dataDirectories("6.9.26")))
            inTheDirectoriesOf(directories, data -> {
                createTableDirectoriesOfThisSoftware(data[0]);
                Files.write(data[0].toPath().resolve(PAXOS_BALLOTS), new byte[]{ 1 });
                assertStartsIn(MODES);
                assertStartsIn(DSE_5_1);
            });
        // of a DSE 5.1 node, any file of a table DSE lacks shows it
        inTheDirectoriesOfDse51(data -> {
            createTableDirectoriesOfThisSoftware(data[0]);
            Files.write(data[0].toPath().resolve(PEERS_V2).resolve("me-1-big-Data.db"), new byte[]{ 1 });
            assertStartsIn(MODES);
        });
        // a former DSE node on HCD 1.2, which keeps its peers in the metadata directory
        inTheDirectoriesOf(DseFixtures.dataDirectories("6.9.26"), data -> {
            createTableDirectoriesOfThisSoftware(data[0]);
            installNodesDirectory("4.0.11.0");
            assertStartsIn(HCD_1);
        });
        // such a node, killed in the start that archived that directory
        inTheDirectoriesOf(DseFixtures.dataDirectories("6.9.26"), data -> {
            createTableDirectoriesOfThisSoftware(data[0]);
            Path metadata = DatabaseDescriptor.getMetadataDirectory().toPath();
            Files.createDirectories(metadata.resolve("nodes.migrated"));
            assertStartsIn(HCD_2, UPGRADING, NONE);

            // DSE's files put back are looked at all the same
            installNodesDirectory("4.0.0.6926");
            assertRefusedWithNothingWritten("nodes/local in the metadata directory names DSE release 4.0.0.6926");
        });
        // the node metadata of DSE 6 comes first
        inTheDirectoriesOfDse51(data -> {
            DseFixtures.installNodesDirectory(DatabaseDescriptor.getMetadataDirectory().toPath(), DSE_6_9_26, false);
            assertStartsIn(DSE_6_9);
        });
        // the keyspaces of a DSE cluster copied to a new node
        inTheDirectoriesOfDse51(data -> {
            for (File dataDirectory : data)
                new File(dataDirectory, "system").deleteRecursive();
            assertStartsIn(MODES);
        });
        // Apache Cassandra 3.11, with a keyspace a user made
        inTheDirectoriesOfDse51(data -> {
            for (File dataDirectory : data)
            {
                for (File keyspace : dataDirectory.tryList(file -> file.name().startsWith("dse_")))
                    keyspace.deleteRecursive();
                Files.createDirectories(dataDirectory.toPath().resolve("dse_security").resolve("role_options-6facf040d9c711f19bf335f92a6d7d8d"));
            }
            assertStartsIn(MODES);
        });
    }

    /** The node metadata files of a node of the given release. */
    private static void installNodesDirectory(String release) throws IOException
    {
        Path nodes = DseFixtures.installNodesDirectory(DatabaseDescriptor.getMetadataDirectory().toPath(), DSE_6_9_26, false);
        ObjectMapper mapper = CC4NodesFileReader.createCC4ObjectMapper();
        Map<String, Object> local = mapper.readValue(Files.readAllBytes(nodes.resolve("local")), new TypeReference<Map<String, Object>>() {});
        local.put("release_version", release);
        Files.write(nodes.resolve("local"), mapper.writeValueAsBytes(local));
    }

    /** The empty directories that a start leaves which a check refuses once the system keyspace is open. */
    private static void createTableDirectoriesOfThisSoftware(File dataDirectory) throws IOException
    {
        for (String table : new String[]{ "system/_paxos_repair_state", PEERS_V2, "system/repairs-a3d277d1cfaf36f5a2a738d5eea9ad6a" })
            Files.createDirectories(dataDirectory.toPath().resolve(table));
    }

    private interface DseDirectoriesTest
    {
        void run(File[] dataDirectories) throws Exception;
    }

    private static void inTheDirectoriesOfDse51(DseDirectoriesTest test) throws Exception
    {
        inTheDirectoriesOf(DseFixtures.dse51().dataDirectories(), test);
    }

    private static void inTheDirectoriesOf(List<String> directories, DseDirectoriesTest test) throws Exception
    {
        File[] configured = DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations();
        File[] data = { configured[0], new File(configured[0].path() + "_2") };
        File system = new File(configured[0].path() + "_system");
        DatabaseDescriptor.setDataDirectories(data);
        DatabaseDescriptor.setSpecificLocationForLocalSystemData(system);
        try
        {
            emptyDirectories();
            for (File dataDirectory : data)
                for (String directory : directories)
                    Files.createDirectories(dataDirectory.toPath().resolve(directory));
            test.run(data);
        }
        finally
        {
            emptyDirectories();
            data[1].deleteRecursive();
            system.deleteRecursive();
            DatabaseDescriptor.setDataDirectories(configured);
            DatabaseDescriptor.setSpecificLocationForLocalSystemData(null);
        }
    }

    private static void assertRefused() throws IOException
    {
        Map<String, String> before = content();
        for (StorageCompatibilityMode mode : MODES)
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThatThrownBy(() -> DseStartupChecks.beforeCommitLogStart(OPTIONS))
            .isInstanceOf(StartupException.class)
            .hasMessageStartingWith("The data directories are those of a DSE 5.1 node, with ")
            .hasMessageEndingWith(": start this node in storage_compatibility_mode DSE_5_1, not " + mode);
            assertThatThrownBy(() -> new CassandraDaemon(true).setup())
            .isExactlyInstanceOf(RuntimeException.class)
            .hasMessageStartingWith("The data directories are those of a DSE 5.1 node, with ");
        }
        assertThat(content()).isEqualTo(before);
    }

    private static void assertStartsIn(StorageCompatibilityMode... modes) throws StartupException
    {
        for (StorageCompatibilityMode mode : modes)
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            DseStartupChecks.beforeCommitLogStart(OPTIONS);
        }
    }
}
