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
import java.util.HashMap;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.StartupChecksConfiguration;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.Dse6UpgradeNodesPersistence.ImportState;
import org.apache.cassandra.service.DseStartupChecks;
import org.apache.cassandra.service.StartupChecks;
import org.apache.cassandra.tcm.migration.Admission;
import org.apache.cassandra.tcm.migration.StartupAdmission;
import org.apache.cassandra.tcm.migration.UpgradeSourceRecord;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Which import {@link Nodes} takes for a {@code nodes} directory ({@link Nodes#nodesDirectoryImport()}), and that the
 * import of {@link Dse6UpgradeNodesPersistence} outside the DSE 6 compatibility mode flushes nothing and archives the
 * directory once the start is admitted, as {@link CC4UpgradeNodesPersistence} does. The import of DSE's files in the
 * DSE 6 compatibility mode is tested by {@link CC4NodesFileReaderDseTest}.
 */
public class Dse6UpgradeNodesPersistenceTest extends CQLTester
{
    private static final UUID HOST_6926 = UUID.fromString("55771b40-b5c1-4123-94e5-8af8ce644811");

    private Path tempDir;
    private File originalMetadataDir;
    private StorageCompatibilityMode modeBefore;

    @Before
    public void setUp() throws Exception
    {
        tempDir = Files.createTempDirectory("dse6-upgrade-test");
        originalMetadataDir = DatabaseDescriptor.getMetadataDirectory();
        DatabaseDescriptor.setMetadataDirectory(new File(tempDir));
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        // the system tables are shared by the tests of this class: start every test without peers
        NodesPersistence tables = new NodesPersistence();
        for (PeerInfo peer : tables.loadPeers().collect(Collectors.toList()))
            tables.deletePeer(peer.getPeerAddressAndPort());
        // nor the gossip generation of this test node, newer than those of the fixtures
        QueryProcessor.executeInternal("DELETE gossip_generation FROM system.local WHERE key = 'local'");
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
            CC4UpgradeNodesPersistence.resetForTesting();
            DatabaseDescriptor.setMetadataDirectory(originalMetadataDir);
            UpgradeSourceRecord.resetForTesting();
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
        // the directory is archived once the start is admitted
        assertThat(Files.exists(nodes)).isTrue();
        CC4UpgradeNodesPersistence.archiveIfDue();
        assertThat(Files.exists(nodes)).isFalse();
        assertThat(Files.exists(tempDir.resolve("nodes.migrated").resolve("peers"))).isTrue();
    }

    @Test
    public void theDseImportInDse6ModeOrWithAMarker() throws Exception
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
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
    public void withTheFlagDroppedTheLoadsNeverFlushAndArchiveOnceAdmitted() throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        // a marker that no longer matches the files (DSE ran after the import), then the flag dropped
        Path marker = nodes.resolve(Dse6UpgradeNodesPersistence.IMPORT_MARKER_NAME);
        Files.write(marker, "local=absent\npeers=absent\n".getBytes(StandardCharsets.UTF_8));
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        assertThat(Dse6UpgradeNodesPersistence.importState(false)).isEqualTo(ImportState.STALE);

        // the loads run while Nodes is initialised, when no flush can end: with the flag dropped they flush nothing
        // at all, and leave the directory to a refused start
        DeferredSyncPersistence persistence = new DeferredSyncPersistence(() -> false);
        try
        {
            assertThat(persistence.loadLocal().getHostId()).isEqualTo(HOST_6926);
            assertThat(persistence.loadPeers().map(PeerInfo::getPeerAddressAndPort))
                .containsExactly(address("127.0.0.2", 7000));
            assertThat(Files.isDirectory(nodes)).isTrue();
        }
        finally
        {
            persistence.loadsReturned();
        }
        // a completion scheduled by mistake with the flag dropped would flush now that the loads returned: none may
        // have run
        Dse6UpgradeNodesPersistence.awaitPendingCompletion();
        assertThat(persistence.flushes).isEmpty();
        assertArchivedOnceAdmitted(nodes);
    }

    /** A marker that matches the files: the rows of the earlier import are kept, and the directory archived once admitted. */
    @Test
    public void withTheFlagDroppedAMatchingMarkerArchivesOnceAdmitted() throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        Dse6UpgradeNodesPersistence.refreshImportMarker();
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        // the import that wrote these rows, in the mode: here it imports the files again for the test node's identity
        Dse6UpgradeNodesPersistence imported = new Dse6UpgradeNodesPersistence();
        assertThat(imported.loadLocal().getHostId()).isEqualTo(HOST_6926);
        imported.loadPeers().close();
        CC4UpgradeNodesPersistence.resetForTesting();
        assertThat(Dse6UpgradeNodesPersistence.importState(true)).isEqualTo(ImportState.DONE);

        Dse6UpgradeNodesPersistence persistence = new Dse6UpgradeNodesPersistence();
        assertThat(persistence.loadLocal().getHostId()).isEqualTo(HOST_6926);
        assertThat(persistence.loadPeers().map(PeerInfo::getPeerAddressAndPort))
            .containsExactly(address("127.0.0.2", 7000));
        assertThat(Files.isDirectory(nodes)).isTrue();
        assertArchivedOnceAdmitted(nodes);
    }

    /**
     * Outside the mode a start is refused on DSE's files, also once the mode imported them, until a start in the mode was
     * admitted; the start in UPGRADING is then admitted too. DSE's files are refused again if DSE ran since.
     */
    @Test
    public void aNodeThatLeftTheModeStartsOutsideIt() throws Exception
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_9);
        StartupChecksConfiguration options = new StartupChecksConfiguration(new StartupChecks(), new HashMap<>());
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, true);
        assertRefusedOutsideTheMode(options);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        Dse6UpgradeNodesPersistence persistence = new Dse6UpgradeNodesPersistence();
        persistence.loadLocal();
        persistence.loadPeers().close();
        Dse6UpgradeNodesPersistence.awaitPendingCompletion();
        assertRefusedOutsideTheMode(options);

        // what the start in the mode writes once it is admitted
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        Nodes.getInstance().reload();
        assertThat(admit()).isEqualTo(StartupAdmission.Outcome.UPGRADE);
        UpgradeSourceRecord.record(StorageCompatibilityMode.DSE_6_9);
        SystemKeyspace.persistLocalMetadata();

        byte[] imported = Files.readAllBytes(nodes.resolve("local"));
        FileTime modified = Files.getLastModifiedTime(nodes.resolve("local"));
        Files.copy(DseFixtures.nodesLocalAfterTruncate(), nodes.resolve("local"), StandardCopyOption.REPLACE_EXISTING);
        assertRefusedOutsideTheMode(options);
        Files.write(nodes.resolve("local"), imported);
        Files.setLastModifiedTime(nodes.resolve("local"), modified);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        DseStartupChecks.beforeCommitLogStart(options);
        assertThat(persistence.loadLocal().getReleaseVersion()).isEqualTo(new CassandraVersion(FBUtilities.getReleaseVersionString()));
        persistence.loadPeers().close();
        Nodes.getInstance().reload();
        assertThat(admit()).isEqualTo(StartupAdmission.Outcome.UPGRADE);
        assertArchivedOnceAdmitted(nodes);
        DseStartupChecks.beforeCommitLogStart(options);
    }

    private static void assertRefusedOutsideTheMode(StartupChecksConfiguration options)
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE, StorageCompatibilityMode.UPGRADING })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThatThrownBy(() -> DseStartupChecks.beforeCommitLogStart(options))
            .isInstanceOf(StartupException.class)
            .hasMessageStartingWith("nodes/local in the metadata directory names DSE release 4.0.0.6926");
        }
    }

    /** Admits a start in the current mode, with the record of the source mode as it is on disk. */
    private static StartupAdmission.Outcome admit() throws StartupException
    {
        UpgradeSourceRecord.resetForTesting();
        return Admission.admit(Admission.admission(), Admission.localState(StartupAdmission.LocalLog.NONE)).decision.outcome;
    }

    /** The directory is archived once the start is admitted. */
    private void assertArchivedOnceAdmitted(Path nodes)
    {
        CC4UpgradeNodesPersistence.archiveIfDue();
        assertThat(Files.exists(nodes)).isFalse();
        assertThat(Files.exists(tempDir.resolve("nodes.migrated").resolve("local"))).isTrue();
        assertThat(new NodesPersistence().loadLocal().getHostId()).isEqualTo(HOST_6926);
    }

    private static InetAddressAndPort address(String host, int port) throws Exception
    {
        return InetAddressAndPort.getByNameOverrideDefaults(host, port);
    }
}
