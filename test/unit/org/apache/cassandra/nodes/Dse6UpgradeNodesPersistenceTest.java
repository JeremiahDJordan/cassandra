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

package org.apache.cassandra.nodes;

import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.StartupChecksOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.Dse6UpgradeNodesPersistence.ImportState;
import org.apache.cassandra.service.DseStartupChecks;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Which import {@link Nodes} takes for a {@code nodes} directory ({@link Nodes#nodesDirectoryImport()}), and that the
 * import of {@link Dse6UpgradeNodesPersistence} outside the DSE 6 compatibility mode flushes nothing and archives the
 * directory inline, as {@link CC4UpgradeNodesPersistence} does. The import of DSE's files in the DSE 6 compatibility
 * mode is tested by {@link CC4NodesFileReaderDseTest}.
 */
public class Dse6UpgradeNodesPersistenceTest extends CQLTester
{
    private static final UUID HOST_6926 = UUID.fromString("55771b40-b5c1-4123-94e5-8af8ce644811");

    private Path tempDir;
    private Path dataDir;
    private File originalMetadataDir;
    private File[] originalDataDirs;
    private StorageCompatibilityMode modeBefore;

    @Before
    public void setUp() throws Exception
    {
        tempDir = Files.createTempDirectory("dse6-upgrade-test");
        originalMetadataDir = DatabaseDescriptor.getMetadataDirectory();
        DatabaseDescriptor.setMetadataDirectory(new File(tempDir));
        dataDir = Files.createDirectory(tempDir.resolve("data"));
        originalDataDirs = DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations();
        DatabaseDescriptor.setDataDirectories(new File[]{ new File(dataDir) });
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        // the system tables are shared by the tests of this class: start every test without peers
        NodesPersistence tables = new NodesPersistence();
        for (PeerInfo peer : tables.loadPeers().collect(Collectors.toList()))
            tables.deletePeer(peer.getPeerAddressAndPort());
    }

    @After
    public void tearDown()
    {
        try
        {
            Dse6UpgradeNodesPersistence.awaitPendingCompletion();
        }
        finally
        {
            DatabaseDescriptor.setMetadataDirectory(originalMetadataDir);
            DatabaseDescriptor.setDataDirectories(originalDataDirs);
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            new File(tempDir).deleteRecursive();
        }
    }

    @Test
    public void withoutTheModeAndWithoutAMarkerTheCC4ImportArchivesInTheLoad() throws Exception
    {
        // a mode that can't go back to CC4, in which the CC4 import archives the directory
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        assertThat(Dse6UpgradeNodesPersistence.handlesNodesDirectory()).isFalse();
        NodesPersistence persistence = Nodes.nodesDirectoryImport();
        assertThat(persistence).isExactlyInstanceOf(CC4UpgradeNodesPersistence.class);

        assertThat(persistence.loadLocal().getHostId()).isEqualTo(HOST_6926);
        assertThat(Files.isDirectory(nodes)).isTrue();
        assertThat(persistence.loadPeers().map(PeerInfo::getPeerAddressAndPort))
            .containsExactly(address("127.0.0.2", 7000));
        // the directory is archived by the load itself
        assertThat(Files.exists(nodes)).isFalse();
        assertThat(Files.exists(tempDir.resolve("nodes.migrated").resolve("peers"))).isTrue();
    }

    @Test
    public void theDseImportInDse6ModeOrWithAMarker() throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertThat(Dse6UpgradeNodesPersistence.handlesNodesDirectory()).isTrue();
        assertThat(Nodes.nodesDirectoryImport()).isExactlyInstanceOf(Dse6UpgradeNodesPersistence.class);

        // the flag dropped: a directory under the marker's name is no marker, a file of that name is one, whatever
        // its content
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        Path marker = nodes.resolve(Dse6UpgradeNodesPersistence.IMPORT_MARKER_NAME);
        Files.createDirectory(marker);
        assertThat(Dse6UpgradeNodesPersistence.handlesNodesDirectory()).isFalse();
        assertThat(Nodes.nodesDirectoryImport()).isExactlyInstanceOf(CC4UpgradeNodesPersistence.class);
        Files.delete(marker);
        Files.write(marker, new byte[0]);
        assertThat(Dse6UpgradeNodesPersistence.handlesNodesDirectory()).isTrue();
        assertThat(Nodes.nodesDirectoryImport()).isExactlyInstanceOf(Dse6UpgradeNodesPersistence.class);
    }

    @Test
    public void aNodesDirectoryThatCannotBeReadFailsTheChoice() throws Exception
    {
        Assume.assumeTrue("POSIX permissions",
                          FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        Set<PosixFilePermission> before = Files.getPosixFilePermissions(nodes);
        // searchable but not readable: the choice fails closed
        Files.setPosixFilePermissions(nodes, PosixFilePermissions.fromString("-wx------"));
        try
        {
            Assume.assumeFalse("the directory stays readable (run as root?)", Files.isReadable(nodes));
            assertThatThrownBy(Nodes::nodesDirectoryImport).isInstanceOf(RuntimeException.class)
                                                           .hasMessage("Failed to read " + nodes + ": whether it holds the import marker cannot be told");
        }
        finally
        {
            Files.setPosixFilePermissions(nodes, before);
        }
    }

    @Test
    public void aNodesDirectoryThatCannotBeSearchedFailsTheChoice() throws Exception
    {
        Assume.assumeTrue("POSIX permissions",
                          FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        Set<PosixFilePermission> before = Files.getPosixFilePermissions(nodes);
        // readable but not searchable: the attributes of the marker cannot be read, the choice fails closed
        Files.setPosixFilePermissions(nodes, PosixFilePermissions.fromString("r--------"));
        try
        {
            Assume.assumeFalse("the directory stays searchable (run as root?)", Files.isExecutable(nodes));
            Path marker = nodes.resolve(Dse6UpgradeNodesPersistence.IMPORT_MARKER_NAME);
            assertThatThrownBy(Nodes::nodesDirectoryImport).isInstanceOf(RuntimeException.class)
                                                           .hasMessage("Failed to read the attributes of " + marker);
        }
        finally
        {
            Files.setPosixFilePermissions(nodes, before);
        }
    }

    @Test
    public void withTheFlagDroppedTheLoadsNeverFlushAndArchiveInline() throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        // a marker that no longer matches the files (DSE ran after the import), then the flag dropped
        Path marker = nodes.resolve(Dse6UpgradeNodesPersistence.IMPORT_MARKER_NAME);
        Files.write(marker, "local=absent\npeers=absent\n".getBytes(StandardCharsets.UTF_8));
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        assertThat(Dse6UpgradeNodesPersistence.importState(false)).isEqualTo(ImportState.STALE);

        // the loads run while Nodes is initialised, when no flush can end: with the flag dropped they flush nothing
        // at all and archive the directory themselves, as the CC4 import does
        DeferredSyncPersistence persistence = new DeferredSyncPersistence(() -> false);
        try
        {
            assertThat(persistence.loadLocal().getHostId()).isEqualTo(HOST_6926);
            assertThat(Files.isDirectory(nodes)).isTrue();
            assertThat(persistence.loadPeers().map(PeerInfo::getPeerAddressAndPort))
                .containsExactly(address("127.0.0.2", 7000));
            assertThat(Files.exists(nodes)).isFalse();
            assertThat(Files.exists(tempDir.resolve("nodes.migrated").resolve("local"))).isTrue();
        }
        finally
        {
            persistence.loadsReturned();
        }
        // a completion scheduled by mistake with the flag dropped would flush now that the loads returned: none may
        // have run
        Dse6UpgradeNodesPersistence.awaitPendingCompletion();
        assertThat(persistence.flushes).isEmpty();
    }

    /**
     * Outside the mode a start is refused on DSE's files until a start in the mode imported them and replayed the commit
     * log. UPGRADING and NONE, where the import archives them, are accepted then, until DSE runs again.
     */
    @Test
    public void aNodeThatLeftTheModeStartsOutsideIt() throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        assertStartsOnlyIn(StorageCompatibilityMode.DSE_6_9);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        Dse6UpgradeNodesPersistence persistence = new Dse6UpgradeNodesPersistence();
        persistence.loadLocal();
        persistence.loadPeers().close();
        Dse6UpgradeNodesPersistence.awaitPendingCompletion();
        // a later check refused the start
        assertStartsOnlyIn(StorageCompatibilityMode.DSE_6_9);

        Files.createDirectories(dataDir.resolve("system").resolve("_paxos_repair_state"));
        assertStartsOnlyIn(StorageCompatibilityMode.DSE_6_9);
        Files.createFile(dataDir.resolve("system").resolve("_paxos_repair_state").resolve("ballot.meta"));
        assertStartsOnlyIn(StorageCompatibilityMode.DSE_6_9, StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE);

        // DSE ran
        byte[] imported = Files.readAllBytes(nodes.resolve("local"));
        FileTime modified = Files.getLastModifiedTime(nodes.resolve("local"));
        Files.copy(DseFixtures.nodesLocalAfterTruncate(), nodes.resolve("local"), StandardCopyOption.REPLACE_EXISTING);
        assertStartsOnlyIn(StorageCompatibilityMode.DSE_6_9);
        Files.write(nodes.resolve("local"), imported);
        Files.setLastModifiedTime(nodes.resolve("local"), modified);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        persistence.loadLocal();
        persistence.loadPeers().close();
        assertThat(nodes).doesNotExist();
        assertStarts(StorageCompatibilityMode.UPGRADING);
        assertStarts(StorageCompatibilityMode.NONE);
    }

    /** HCD 1 has the same files; whether DSE's were imported is not looked up for them. */
    @Test
    public void theFilesOfHcdAreNotRefused() throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        assertStartsOnlyIn(StorageCompatibilityMode.DSE_6_9);
        DseFixtures.setReleaseVersion(nodes.resolve("local"), "4.0.11.0");
        // of a node that was upgraded from DSE 6
        Files.createDirectories(dataDir.resolve("system_schema").resolve("hidden_columns-2461e8b28f6a31a1ac7230b9cd9c6ca5"));
        assertStartsOnlyIn(StorageCompatibilityMode.values());

        Assume.assumeTrue("POSIX permissions",
                          FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
        Set<PosixFilePermission> before = Files.getPosixFilePermissions(nodes);
        Files.setPosixFilePermissions(nodes, PosixFilePermissions.fromString("-wx------"));
        try
        {
            assertStartsOnlyIn(StorageCompatibilityMode.values());
        }
        finally
        {
            Files.setPosixFilePermissions(nodes, before);
        }
    }

    /** A first start on the data of HCD 1 that ends after the import and before it replayed the commit log. */
    @Test
    public void anInterruptedStartOnTheDataOfHcdIsNotRefused() throws Exception
    {
        Files.createDirectories(dataDir.resolve("system_schema").resolve("hidden_columns-2461e8b28f6a31a1ac7230b9cd9c6ca5"));
        Path archive = tempDir.resolve("nodes.migrated");
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE })
        {
            Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
            DseFixtures.setReleaseVersion(nodes.resolve("local"), "4.0.11.0");
            assertStarts(mode);
            NodesPersistence persistence = Nodes.nodesDirectoryImport();
            assertThat(persistence).isExactlyInstanceOf(CC4UpgradeNodesPersistence.class);
            persistence.loadLocal();
            persistence.loadPeers().close();
            assertThat(nodes).doesNotExist();
            assertThat(archive).isDirectory();
            assertStarts(mode);

            new File(archive).deleteRecursive();
            assertThatThrownBy(() -> assertStarts(mode))
            .isInstanceOf(StartupException.class)
            .hasMessageStartingWith("The data directories are those of a DSE 6 node, with ");
        }
    }

    private static void assertStartsOnlyIn(StorageCompatibilityMode... modes) throws StartupException
    {
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            if (Arrays.asList(modes).contains(mode))
                assertStarts(mode);
            else
                assertRefused(mode);
        }
    }

    private static void assertStarts(StorageCompatibilityMode mode) throws StartupException
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DseStartupChecks.beforeCommitLogStart(new StartupChecksOptions());
    }

    private static void assertRefused(StorageCompatibilityMode mode)
    {
        assertThatThrownBy(() -> assertStarts(mode))
        .isInstanceOf(StartupException.class)
        .hasMessage("nodes/local in the metadata directory names DSE release 4.0.0.6926: start this node in " +
                    "storage_compatibility_mode DSE_6_9, not " + mode);
    }

    private static InetAddressAndPort address(String host, int port) throws Exception
    {
        return InetAddressAndPort.getByNameOverrideDefaults(host, port);
    }
}
