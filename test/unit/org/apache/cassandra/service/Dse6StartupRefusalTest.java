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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.StartupChecksOptions;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_5_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_9;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A start outside the DSE 6 compatibility mode that the DSE 6 upgrade marker refuses, and a start on the data of a DSE
 * node outside the mode of its release, run through {@link CassandraDaemon#setup}: the refusal comes before the local
 * system data moves between data directories and before the commit log starts, so the start leaves the node's
 * directories as they were, and the start in the mode that the refusal names as its remedy is not refused by anything
 * the refused start left.
 * <p>
 * A class of its own: the daemon's setup installs process-wide state (the security manager, the file system error
 * handler) that the other tests of the startup checks do not expect. It works in the directories of the test
 * configuration, emptied first, rather than in directories of its own: the construction of the commit log, which
 * this test must not reach, would set the directories back to the configured ones.
 */
public class Dse6StartupRefusalTest
{
    private static final StartupChecksOptions OPTIONS = new StartupChecksOptions();

    private static final String LOCAL = "system/local-7ad54392bcdd35a684174e047860b377";
    private static final String REPAIRS = "system/repairs-a3d277d1cfaf36f5a2a738d5eea9ad6a";
    private static final String PEERS_V2 = "system/peers_v2-c4325fbb8e5e3bafbd070f9250ed818e";
    private static final String PEERS_V2_FILE = PEERS_V2 + "/nb-1-big-Data.db";
    private static final String HIDDEN_COLUMNS = "system_schema/hidden_columns-2461e8b28f6a31a1ac7230b9cd9c6ca5";
    private static final String VERTICES = "system_schema/vertices-17d1d9319590371bae20ff78d3c9ca0c";
    private static final String DSE_6_SCHEMA_FILE = "system_schema/tables-afddfb9dbc1e30688056eed6c302ba09/bb-20001-bti-Data.db";
    private static final String DSE_TABLE = "dse_insights_local/insights_config-7ba4135a6fa13a9f8274ecb5ad677659";
    private static final String USER_TABLE = "dse_insights_local/insights_config-6facf040d9c711f19bf335f92a6d7d8d";
    /** What a start of this software writes after it replayed the commit log. */
    private static final String PAXOS_BALLOTS = "system/_paxos_repair_state/ballot.meta";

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

        // a start in the DSE 6 mode finds nothing to refuse
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        DseStartupChecks.checkDseArtefacts.execute(OPTIONS);
    }

    @Test
    public void dse6DataStartsOnlyInTheModeOfItsRelease() throws Exception
    {
        inTwoDataDirectories(data -> {
            for (DseVersion version : DseVersion.values())
            {
                emptyDirectories();
                createDirectories(data[1], DseFixtures.dataDirectories());
                Path nodes = DseFixtures.installNodesDirectory(metadata(), version, false);
                StorageCompatibilityMode dseMode = version == DseVersion.DSE_6_8_65 ? DSE_6_8 : DSE_6_9;
                String refusal = "nodes/local in the metadata directory names DSE release " + version.releaseVersion +
                                 ": start this node in storage_compatibility_mode " + dseMode + ", not ";
                assertRefused(refusal, allBut(dseMode));
                assertStartsIn(dseMode);

                // a crash of DSE while it wrote nodes/local leaves the last complete content in its backup
                Files.move(nodes.resolve("local"), nodes.resolve("local.old"));
                Files.write(nodes.resolve("local"), new byte[]{ 1 });
                assertRefused(refusal, allBut(dseMode));
                assertStartsIn(dseMode);
            }
        });
    }

    @Test
    public void dse67DataIsRefusedInEveryMode() throws Exception
    {
        inTwoDataDirectories(data -> {
            Path nodes = DseFixtures.installNodesDirectory(metadata(), DseVersion.DSE_6_9_26, false);
            DseFixtures.setReleaseVersion(nodes.resolve("local"), "4.0.0.678");
            assertRefused("nodes/local in the metadata directory names DSE release 4.0.0.678: this release upgrades in " +
                          "place only from DSE 5.1, 6.8 and 6.9", StorageCompatibilityMode.values());
        });
    }

    @Test
    public void nodeMetadataThatCannotBeReadIsRefusedInEveryMode() throws Exception
    {
        String refusal = "Unable to check the node metadata files for a DSE release: Failed to read the release version " +
                         "from the node metadata file ";
        inTwoDataDirectories(data -> {
            Path nodes = DseFixtures.installNodesDirectory(metadata(), DseVersion.DSE_6_9_26, false);
            // DSE and the import read the backup first
            Files.write(nodes.resolve("local.old"), new byte[]{ 1 });
            assertRefused(refusal + nodes.resolve("local.old"), StorageCompatibilityMode.values());

            Files.delete(nodes.resolve("local.old"));
            assertStartsIn(DSE_6_9);
            Files.write(nodes.resolve("local"), new byte[]{ 1 });
            assertRefused(refusal + nodes.resolve("local"), StorageCompatibilityMode.values());
        });
        inTwoDataDirectories(data -> {
            assertStartsIn(allBut());
            assertRefusedWithPermissions(metadata(), "---------", refusal + metadata().resolve("nodes").resolve("local.old") +
                                                                  " (java.nio.file.AccessDeniedException: ");
        });
    }

    @Test
    public void dataDirectoriesThatCannotBeListedAreRefusedInEveryMode() throws Exception
    {
        for (String directory : new String[]{ "system", "system/_paxos_repair_state", "system_schema", "dse_insights_local" })
        {
            inTwoDataDirectories(data -> {
                createDirectories(data[1], List.of(LOCAL, "system/_paxos_repair_state", "system_schema", "dse_insights_local"));
                assertStartsIn(allBut());
                Path unreadable = data[1].toPath().resolve(directory);
                assertRefusedWithPermissions(unreadable, "---------", "Unable to check for the data of a DSE node: cannot read " +
                                                                      unreadable);
            });
        }
        // a directory that can be listed but not searched
        inTwoDataDirectories(data -> {
            createDirectories(data[1], DseFixtures.dataDirectories());
            createFile(data[1], PAXOS_BALLOTS);
            assertStartsIn(allBut());
            Path ballots = data[1].toPath().resolve(PAXOS_BALLOTS);
            assertRefusedWithPermissions(ballots.getParent(), "r--r--r--", "Unable to check for the data of a DSE node: cannot read " +
                                                                           ballots);
        });
        for (String table : List.of(VERTICES, DSE_TABLE))
        {
            inTwoDataDirectories(data -> {
                createDirectories(data[1], List.of(LOCAL, table));
                Path directory = data[1].toPath().resolve(table);
                assertRefusedWithPermissions(directory.getParent(), "r--r--r--", "Unable to check for the data of a DSE node: cannot read " +
                                                                                 directory);
            });
        }
    }

    @Test
    public void dse6DataWithoutItsNodeMetadataIsRefusedInEveryMode() throws Exception
    {
        String refusal = "The data directories are those of a DSE 6 node, with ";
        for (boolean withEmptyDirectories : new boolean[]{ true, false })
        {
            inTwoDataDirectories(data -> {
                createDirectories(data[1], withEmptyDirectories ? DseFixtures.dataDirectories() : List.of(DSE_TABLE));
                if (!withEmptyDirectories)
                    createFile(data[1], DSE_6_SCHEMA_FILE);
                assertRefused(refusal, StorageCompatibilityMode.values());

                // a rollback in place deletes the ballots only
                createFile(data[0], PEERS_V2_FILE);
                assertRefused(refusal, StorageCompatibilityMode.values());

                createFile(data[0], PAXOS_BALLOTS);
                assertStartsIn(allBut());
            });
        }
    }

    @Test
    public void dse51DataStartsOnlyInItsMode() throws Exception
    {
        String refusal = "The data directories are those of a DSE 5.1 node, with ";
        for (List<String> directories : List.of(DseFixtures.dse51().dataDirectories(), List.of(DSE_TABLE, LOCAL)))
        {
            inTwoDataDirectories(data -> {
                createDirectories(data[1], directories);
                assertRefused(refusal, allBut(DSE_5_1));
                assertStartsIn(DSE_5_1);

                // a first start in DSE_5_1 that a check refused after it opened the system keyspace
                createDirectories(data[0], List.of(REPAIRS, PEERS_V2 + "/backups", HIDDEN_COLUMNS));
                assertRefused(refusal, allBut(DSE_5_1));
                assertStartsIn(DSE_5_1);

                createFile(data[0], PAXOS_BALLOTS);
                assertStartsIn(allBut());
            });
        }
    }

    @Test
    public void dseTableOnADiskThatIsNotMountedIsRefused() throws Exception
    {
        for (String table : List.of(VERTICES, DSE_TABLE))
        {
            inTwoDataDirectories(data -> {
                Path directory = data[1].toPath().resolve(table);
                Files.createDirectories(directory.getParent());
                Files.createSymbolicLink(directory, Path.of("missing"));
                assertRefused("The data directories are those of a DSE ", allBut(DSE_5_1));
            });
        }
    }

    @Test
    public void otherDataIsNotRefused() throws Exception
    {
        List<List<String>> nodes = List.of(List.of(),
                                           // Apache Cassandra 3.11 and 4.0, with keyspaces a user made
                                           List.of(LOCAL, USER_TABLE),
                                           List.of(LOCAL, REPAIRS, PEERS_V2, USER_TABLE),
                                           // a first start of this release that ended before it replayed the commit log
                                           List.of(LOCAL, REPAIRS, PEERS_V2, HIDDEN_COLUMNS));
        inTwoDataDirectories(data -> {
            for (List<String> directories : nodes)
            {
                emptyDirectories();
                createDirectories(data[1], directories);
                assertStartsIn(allBut());
            }
            // files with the names of DSE's tables
            for (String file : List.of(VERTICES + ".tar", DSE_TABLE))
            {
                emptyDirectories();
                createFile(data[1], file);
                assertStartsIn(allBut());
            }
            // links to a file that does not exist
            for (String table : List.of(PEERS_V2, "system/_paxos_repair_state"))
            {
                emptyDirectories();
                createDirectories(data[1], List.of(table));
                Files.createSymbolicLink(data[1].toPath().resolve(table).resolve("link"), Path.of("missing"));
                assertStartsIn(allBut());
                // the link does not count as a file of the table either
                createDirectories(data[1], List.of(DSE_TABLE));
                assertRefused("The data directories are those of a DSE 5.1 node, with ", allBut(DSE_5_1));
            }
            // Apache Cassandra 4.0 with the keyspaces of a DSE cluster
            emptyDirectories();
            createDirectories(data[1], List.of(LOCAL, REPAIRS, DSE_TABLE));
            assertRefused("The data directories are those of a DSE 5.1 node, with ", allBut(DSE_5_1));
            createFile(data[1], PEERS_V2_FILE);
            assertStartsIn(allBut());
        });
    }

    private interface DataDirectoriesTest
    {
        void run(File[] data) throws Exception;
    }

    /** Runs {@code test} in two empty data directories, next to a directory for the local system data. */
    private static void inTwoDataDirectories(DataDirectoriesTest test) throws Exception
    {
        File[] configured = DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations();
        File[] data = { configured[0], new File(configured[0].path() + "_2") };
        File system = new File(configured[0].path() + "_system");
        DatabaseDescriptor.setDataDirectories(data);
        DatabaseDescriptor.setSpecificLocationForLocalSystemData(system);
        try
        {
            emptyDirectories();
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

    private static Path metadata()
    {
        return DatabaseDescriptor.getMetadataDirectory().toPath();
    }

    private static void createDirectories(File dataDirectory, List<String> directories) throws IOException
    {
        for (String directory : directories)
            Files.createDirectories(dataDirectory.toPath().resolve(directory));
    }

    private static void createFile(File dataDirectory, String name) throws IOException
    {
        Path file = dataDirectory.toPath().resolve(name);
        Files.createDirectories(file.getParent());
        Files.createFile(file);
    }

    private static StorageCompatibilityMode[] allBut(StorageCompatibilityMode... modes)
    {
        return Arrays.stream(StorageCompatibilityMode.values())
                     .filter(mode -> !Arrays.asList(modes).contains(mode))
                     .toArray(StorageCompatibilityMode[]::new);
    }

    /** Both the check and the daemon's setup refuse the start, which changes no file. */
    private static void assertRefused(String refusal, StorageCompatibilityMode... modes) throws IOException
    {
        Map<String, String> before = content();
        for (StorageCompatibilityMode mode : modes)
            assertRefusedIn(mode, refusal);
        assertThat(content()).isEqualTo(before);
    }

    private static void assertRefusedIn(StorageCompatibilityMode mode, String refusal)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        assertThatThrownBy(() -> DseStartupChecks.beforeCommitLogStart(OPTIONS))
        .as("%s", mode)
        .isInstanceOf(StartupException.class)
        .hasMessageStartingWith(refusal);
        assertThatThrownBy(() -> new CassandraDaemon(true).setup())
        .as("%s", mode)
        .isExactlyInstanceOf(RuntimeException.class)
        .hasMessageStartingWith(refusal);
    }

    /** As {@link #assertRefused}, in every mode, while {@code directory} has only {@code permissions}. */
    private static void assertRefusedWithPermissions(Path directory, String permissions, String refusal) throws IOException
    {
        Assume.assumeTrue("POSIX permissions", FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
        Map<String, String> before = content();
        Set<PosixFilePermission> permissionsBefore = Files.getPosixFilePermissions(directory);
        Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString(permissions));
        try
        {
            Assume.assumeFalse("the directory stays searchable (run as root?)", Files.isExecutable(directory));
            for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
                assertRefusedIn(mode, refusal);
        }
        finally
        {
            Files.setPosixFilePermissions(directory, permissionsBefore);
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
