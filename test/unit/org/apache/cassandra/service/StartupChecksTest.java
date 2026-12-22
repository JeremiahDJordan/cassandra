/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileStore;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.FileTime;
import java.nio.file.spi.FileSystemProvider;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;

import com.vdurmont.semver4j.Semver;

import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config.DiskAccessMode;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.StartupChecksConfiguration;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.filesystem.ForwardingFileSystem;
import org.apache.cassandra.io.filesystem.ForwardingFileSystemProvider;
import org.apache.cassandra.io.filesystem.ForwardingPath;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileSystems;
import org.apache.cassandra.nodes.ILocalInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.service.DataResurrectionCheck.Heartbeat;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.SystemInfo;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import static java.util.Collections.singletonList;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_CASSANDRA_TESTTAG;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_INVALID_LEGACY_SSTABLE_ROOT;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_LEGACY_SSTABLE_ROOT;
import static org.apache.cassandra.io.util.FileUtils.createTempFile;
import static org.apache.cassandra.service.DataResurrectionCheck.HEARTBEAT_FILE_CONFIG_PROPERTY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class StartupChecksTest
{
    static
    {
        // This test was failing because in the middle of file deletions in @Before hook, it happened that some
        // thread modified system.local table. Each change to system.local is immediately flushed to disk. Creation
        // of those new files when the directory was being deleted caused the test to fail occasionally.
        // The property below disables flushing system.local after each change.
        CassandraRelevantProperties.UNSAFE_SYSTEM.setBoolean(true);
    }

    StartupChecks startupChecks;
    Path sstableDir;
    File heartbeatFile;
    private ListAppender<ILoggingEvent> testAppender;

    StartupChecksConfiguration options = new StartupChecksConfiguration(new StartupChecks().withDefaultTests(), new HashMap<>());

    @BeforeClass
    public static void setupServer()
    {
        SchemaLoader.prepareServer();
    }

    @Before
    public void setup() throws IOException
    {
        for (ColumnFamilyStore cfs : Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStores())
            cfs.clearUnsafe();
        for (File dataDir : Directories.getKSChildDirectories(SchemaConstants.SYSTEM_KEYSPACE_NAME))
            dataDir.deleteRecursive();

        File dataDir = DatabaseDescriptor.getAllDataFileLocations()[0];
        sstableDir = Paths.get(dataDir.absolutePath(), "Keyspace1", "Standard1");
        Files.createDirectories(sstableDir);

        heartbeatFile = createTempFile("cassandra-heartbeat-" + UUID.randomUUID(), "");

        options.enable("check_data_resurrection");
        options.getConfig("check_data_resurrection")
               .put(HEARTBEAT_FILE_CONFIG_PROPERTY, heartbeatFile.absolutePath());

        startupChecks = new StartupChecks();

        // Create and attach an in-memory ListAppender to capture warnings logged
        testAppender = new ListAppender<>();
        testAppender.start();
        ((Logger) LoggerFactory.getLogger(StartupChecks.class)).addAppender(testAppender);
    }

    @After
    public void tearDown() throws IOException
    {
        new File(sstableDir).deleteRecursive();
        ((Logger) LoggerFactory.getLogger(StartupChecks.class)).detachAppender(testAppender);
        testAppender.stop();
        heartbeatFile.delete();
    }

    @Test
    public void failStartupIfInvalidSSTablesFound() throws Exception
    {
        startupChecks = startupChecks.withTest(StartupChecks.checkSSTablesFormat);

        copyInvalidLegacySSTables(sstableDir);

        verifyFailure(startupChecks, "Detected unreadable sstables");

        // we should ignore invalid sstables in a snapshots directory
        new File(sstableDir).deleteRecursive();
        Path snapshotDir = sstableDir.resolve("snapshots");
        Files.createDirectories(snapshotDir);
        copyInvalidLegacySSTables(snapshotDir); startupChecks.verify(options);

        // and in a backups directory
        new File(sstableDir).deleteRecursive();
        Path backupDir = sstableDir.resolve("backups");
        Files.createDirectories(backupDir);
        copyInvalidLegacySSTables(backupDir);
        startupChecks.verify(options);

        // and in the system directory as of CASSANDRA-17777
        new File(backupDir).deleteRecursive();
        File dataDir = DatabaseDescriptor.getAllDataFileLocations()[0];
        Path systemDir = Paths.get(dataDir.absolutePath(), "system", "InvalidSystemDirectory");
        Files.createDirectories(systemDir);
        copyInvalidLegacySSTables(systemDir);
        startupChecks.verify(options);
    }

    @Test
    public void checkNewerSSTablesInStorageCompatibilityMode() throws Exception
    {
        startupChecks = startupChecks.withTest(StartupChecks.checkSSTablesFormat);
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (String version : new String[]{ "na", "oa", "pa", "da" })
            {
                new File(sstableDir).deleteRecursive();
                Files.createDirectories(sstableDir);
                copyLegacySSTables(version, sstableDir);

                // as in Apache Cassandra, CASSANDRA_4 refuses big oa and pa, CASSANDRA_5 big pa, and both read bti da
                for (StorageCompatibilityMode compatibilityMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.CASSANDRA_4, StorageCompatibilityMode.CASSANDRA_5 })
                {
                    DatabaseDescriptor.setStorageCompatibilityMode(compatibilityMode);
                    testAppender.list.clear();
                    if (version.equals("pa") || (version.equals("oa") && compatibilityMode == StorageCompatibilityMode.CASSANDRA_4))
                        verifyFailure(startupChecks, "newer than storage_compatibility_mode " + compatibilityMode);
                    else
                        startupChecks.verify(options);
                    assertTrue(testAppender.list.stream().noneMatch(event -> event.getFormattedMessage().contains("sstables of versions newer than a release of storage_compatibility_mode")));
                }

                for (StorageCompatibilityMode compatibilityMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_1, StorageCompatibilityMode.HCD_2, StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE })
                {
                    DatabaseDescriptor.setStorageCompatibilityMode(compatibilityMode);
                    testAppender.list.clear();
                    startupChecks.verify(options);
                    boolean newer = compatibilityMode == StorageCompatibilityMode.HCD_1 ? !version.equals("na")
                                                                                         : compatibilityMode == StorageCompatibilityMode.HCD_2 && version.equals("pa");
                    assertEquals(version + " in " + compatibilityMode,
                                 newer,
                                 testAppender.list.stream().anyMatch(event -> event.getFormattedMessage().contains("sstables of versions newer than a release of storage_compatibility_mode")));
                }
            }

            new File(sstableDir).deleteRecursive();
            Files.createDirectories(sstableDir);
            copyLegacySSTables("oa", sstableDir);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_4);
            verifyFailure(startupChecks, "To use this mode, restart with storage_compatibility_mode HCD_1 and the big sstable format, rewrite these sstables " +
                                         "with nodetool upgradesstables -a, which writes them as nb, then restart with storage_compatibility_mode CASSANDRA_4");
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
            testAppender.list.clear();
            startupChecks.verify(options);
            assertTrue(testAppender.list.stream().anyMatch(event -> Level.WARN == event.getLevel() &&
                                                                    event.getFormattedMessage().contains("Found 1 sstables of versions newer than a release of storage_compatibility_mode HCD_1 " +
                                                                                                         "reads (big nb, bti cc), in Keyspace1.Standard1. A downgrade to such a release " +
                                                                                                         "isn't possible while they exist; see NEWS.txt for how to rewrite them")));

            new File(sstableDir).deleteRecursive();
            Files.createDirectories(sstableDir);
            copyLegacySSTables("pa", sstableDir);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_5);
            verifyFailure(startupChecks, "To use this mode, restart with storage_compatibility_mode HCD_2 and the big sstable format, rewrite these sstables " +
                                         "with nodetool upgradesstables -a, which writes them as oa, then restart with storage_compatibility_mode CASSANDRA_5");
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_2);
            testAppender.list.clear();
            startupChecks.verify(options);
            assertTrue(testAppender.list.stream().anyMatch(event -> Level.WARN == event.getLevel() &&
                                                                    event.getFormattedMessage().contains("Found 1 sstables of versions newer than a release of storage_compatibility_mode HCD_2 " +
                                                                                                         "reads (big oa, bti da), in Keyspace1.Standard1.")));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void failStartupIfInvalidSSTableOfNewerVersionFound() throws Exception
    {
        startupChecks = startupChecks.withTest(StartupChecks.checkSSTablesFormat);
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        Files.write(sstableDir.resolve("oa-badid-big-Data.db"), new byte[0]);
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_4);
            verifyFailure(startupChecks, "Detected unreadable sstables");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void compatibilityCheckIgnoresNonDbFiles() throws Exception
    {
        startupChecks = startupChecks.withTest(StartupChecks.checkSSTablesFormat);

        copyLegacyNonSSTableFiles(sstableDir);
        assertNotEquals(0, new File(sstableDir).tryList().length);

        startupChecks.verify(options);
    }

    @Test
    public void checkReadAheadKbSettingCheck() throws Exception
    {
        // This test just validates if the verify function
        // doesn't throw any exceptions
        startupChecks = startupChecks.withTest(StartupChecks.checkReadAheadKbSetting);
        startupChecks.verify(options);
    }

    @Test
    public void testGetReadAheadKBPath()
    {
        Path sdaDirectory = StartupChecks.getReadAheadKBPath("/dev/sda12");
        assertEquals(Paths.get("/sys/block/sda/queue/read_ahead_kb"), sdaDirectory);

        Path scsiDirectory = StartupChecks.getReadAheadKBPath("/dev/scsi1");
        assertEquals(Paths.get("/sys/block/scsi/queue/read_ahead_kb"), scsiDirectory);

        Path dirWithoutNumbers = StartupChecks.getReadAheadKBPath("/dev/sca");
        assertEquals(Paths.get("/sys/block/sca/queue/read_ahead_kb"), dirWithoutNumbers);

        Path invalidDir = StartupChecks.getReadAheadKBPath("/invaliddir/xpto");
        Assert.assertNull(invalidDir);
    }

    @Test
    public void maxMapCountCheck() throws Exception
    {
        startupChecks = startupChecks.withTest(StartupChecks.checkMaxMapCount);
        startupChecks.verify(options);
    }

    private void copyLegacyNonSSTableFiles(Path targetDir) throws IOException
    {

        Path legacySSTableRoot = Paths.get(TEST_INVALID_LEGACY_SSTABLE_ROOT.getString(),
                                           "Keyspace1",
                                           "Standard1");
        for (String filename : new String[]{"Keyspace1-Standard1-ic-0-TOC.txt",
                                            "Keyspace1-Standard1-ic-0-Digest.sha1",
                                            "legacyleveled.json"})
            Files.copy(Paths.get(legacySSTableRoot.toString(), filename), targetDir.resolve(filename));
    }

    @Test
    public void testDataResurrectionCheck() throws Exception
    {
        DataResurrectionCheck check = new DataResurrectionCheck() {
            @Override
            List<String> getKeyspaces()
            {
                return singletonList("abc");
            }

            @Override
            List<TableGCPeriod> getTablesGcPeriods(String userKeyspace)
            {
                return singletonList(new TableGCPeriod("def", 10));
            }
        };

        Heartbeat heartbeat = new Heartbeat(Instant.ofEpochMilli(Clock.Global.currentTimeMillis()));
        heartbeat.serializeToJsonFile(heartbeatFile);

        Thread.sleep(15 * 1000);

        startupChecks.withTest(check);

        verifyFailure(startupChecks, "Invalid tables: abc.def");
    }

    @Test
    public void testDataResurrectionCheckLastModifiedFallback() throws Exception
    {
        DataResurrectionCheck check = new DataResurrectionCheck() {
            @Override
            List<String> getKeyspaces()
            {
                return singletonList("test_ks");
            }

            @Override
            List<TableGCPeriod> getTablesGcPeriods(String userKeyspace)
            {
                return singletonList(new TableGCPeriod("test_table", 10));
            }
        };

        int originalHintWindow = DatabaseDescriptor.getMaxHintWindow();
        try
        {
            DatabaseDescriptor.setMaxHintWindow(5 * 1000);

            // Empty file
            Files.write(heartbeatFile.toPath(), "".getBytes(StandardCharsets.UTF_8));
            Instant recentTimestamp = Instant.ofEpochMilli(Clock.Global.currentTimeMillis());
            Files.setLastModifiedTime(heartbeatFile.toPath(), FileTime.from(recentTimestamp));

            startupChecks.withTest(check);
            verifySuccess(startupChecks);
        }
        finally
        {
            DatabaseDescriptor.setMaxHintWindow(originalHintWindow);
        }
    }

    private void verifySuccess(StartupChecks tests) {
        try
        {
            tests.verify(options);
        }
        catch (StartupException e)
        {
            fail("Failed startup check with error: " + e.getMessage());
        }
    }

    @Test
    public void testKernelBug1057843Check() throws Exception
    {
        Assume.assumeTrue(DatabaseDescriptor.getCommitLogCompression() == null); // we would not be able to enable direct io otherwise
        Assume.assumeTrue("Skipping this test on non-Linux OS", FBUtilities.isLinux);

        // Commit log direct writes
        testKernelBug1057843Check("ext4", DiskAccessMode.direct, DiskAccessMode.standard, new Semver("6.1.63.1-generic"), false);
        testKernelBug1057843Check("ext4", DiskAccessMode.direct, DiskAccessMode.standard, new Semver("6.1.64.1-generic"), true);
        testKernelBug1057843Check("ext4", DiskAccessMode.direct, DiskAccessMode.standard, new Semver("6.1.65.1-generic"), true);
        testKernelBug1057843Check("ext4", DiskAccessMode.direct, DiskAccessMode.standard, new Semver("6.1.66.1-generic"), false);
        testKernelBug1057843Check("tmpfs", DiskAccessMode.direct, DiskAccessMode.standard, new Semver("6.1.64.1-generic"), false);
        testKernelBug1057843Check("ext4", DiskAccessMode.mmap, DiskAccessMode.standard, new Semver("6.1.64.1-generic"), false);

        // Background (data dir) direct writes hit the same check; kernel/fs-type logic is swept above, so
        // here we only prove the data-dir branch reaches it (ext4 trips, tmpfs filtered out). Commit log is
        // mmap, not standard: standard is rejected for the commit log unless compression/encryption is on.
        testKernelBug1057843Check("ext4", DiskAccessMode.mmap, DiskAccessMode.direct, new Semver("6.1.64.1-generic"), true);
        testKernelBug1057843Check("tmpfs", DiskAccessMode.mmap, DiskAccessMode.direct, new Semver("6.1.64.1-generic"), false);

        // Both commit log and background data dir direct writes at once
        testKernelBug1057843Check("ext4", DiskAccessMode.direct, DiskAccessMode.direct, new Semver("6.1.64.1-generic"), true);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testErrorneousCustomCheckFailsStartup()
    {
        // ServiceLoader instantiates providers lazily: a custom StartupCheck whose no-arg
        // constructor throws does NOT fail ServiceLoader.load(), it fails later, during
        // iteration, surfacing as a ServiceConfigurationError from the iterator. We model that
        // here by having the iterator throw on next(). withServiceLoaderTests() must catch the
        // error around the iteration loop and rethrow it as a ConfigurationException, rather than
        // letting it escape uncaught (which would be wrapped by applyStartupChecks() into a
        // misleading "Invalid configuration of startup_checks" failure).
        ServiceConfigurationError error = new ServiceConfigurationError("org.example.BadCheck could not be instantiated",
                                                                        new RuntimeException("Failure to instantiate"));

        Iterator<StartupCheck> failingIterator = mock(Iterator.class);
        when(failingIterator.hasNext()).thenReturn(true);
        when(failingIterator.next()).thenThrow(error);

        ServiceLoader<StartupCheck> loader = mock(ServiceLoader.class);
        doReturn(failingIterator).when(loader).iterator();

        try (MockedStatic<ServiceLoader> serviceLoader = Mockito.mockStatic(ServiceLoader.class))
        {
            serviceLoader.when(() -> ServiceLoader.load(StartupCheck.class)).thenReturn(loader);

            assertThatExceptionOfType(ConfigurationException.class)
                .isThrownBy(() -> new StartupChecks().withDefaultTests().withServiceLoaderTests())
                .withMessageContaining("Unable to get startup checks via ServiceLoader")
                .withCause(error);
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testExternalCheckIsLoaded() throws StartupException
    {
        StartupCheck externalCheck = spy(new StartupCheck()
        {
            @Override
            public String name()
            {
                return "my_custom_check";
            }

            @Override
            public void execute(StartupChecksConfiguration configuration)
            {

            }

            @Override
            public boolean isConfigurable()
            {
                return true;
            }

            @Override
            public boolean isDisabledByDefault()
            {
                return false;
            }
        });

        ServiceLoader<StartupCheck> loader = mock(ServiceLoader.class);
        doReturn(List.of(externalCheck).iterator()).when(loader).iterator();
        try (MockedStatic<ServiceLoader> serviceLoader = Mockito.mockStatic(ServiceLoader.class)) {
            serviceLoader.when(() -> ServiceLoader.load(StartupCheck.class)).thenReturn(loader);

            StartupChecks checks = new StartupChecks().withDefaultTests().withServiceLoaderTests();

            StartupCheck myCustomCheck = checks.getCheck("my_custom_check");
            assertNotNull(myCustomCheck);

            StartupChecksConfiguration configuration = new StartupChecksConfiguration(checks, new HashMap<>());

            checks.verify(configuration);
            verify(externalCheck, times(1)).execute(configuration);
        }
    }

    @Test
    public void testLoadingCustomChecksWithNotUniqueNameIsForbidden()
    {
        StartupCheck externalCheck = spy(new StartupCheck()
        {
            @Override
            public String name()
            {
                return "my_custom_check";
            }

            @Override
            public void execute(StartupChecksConfiguration configuration)
            {

            }

            @Override
            public boolean isConfigurable()
            {
                return true;
            }

            @Override
            public boolean isDisabledByDefault()
            {
                return false;
            }
        });

        ServiceLoader<StartupCheck> loader = mock(ServiceLoader.class);

        // two times! We model loading of two checks with same name
        doReturn(List.of(externalCheck, externalCheck).iterator()).when(loader).iterator();

        try (MockedStatic<ServiceLoader> serviceLoader = Mockito.mockStatic(ServiceLoader.class)) {
            serviceLoader.when(() -> ServiceLoader.load(StartupCheck.class)).thenReturn(loader);

            try
            {
                new StartupChecks().withDefaultTests().withServiceLoaderTests();
                fail("it should not be possible to specify two custom checks with same name");
            }
            catch (Throwable t)
            {
                assertEquals("There was an attempt to load custom startup checks with same name which is ambiguous: [my_custom_check]",
                             t.getMessage());
            }
        }
    }

    @Test
    public void testCustomCheckHasSameNameAsInBuiltCheck()
    {
        StartupCheck externalCheck = spy(new StartupCheck()
        {
            @Override
            public String name()
            {
                // for the sake of it being same as one of in-builts
                return StartupChecks.checkLz4Native.name();
            }

            @Override
            public void execute(StartupChecksConfiguration configuration)
            {

            }

            @Override
            public boolean isConfigurable()
            {
                return true;
            }

            @Override
            public boolean isDisabledByDefault()
            {
                return false;
            }
        });

        ServiceLoader<StartupCheck> loader = mock(ServiceLoader.class);

        // two times! We model loading of two checks with same name
        doReturn(List.of(externalCheck, externalCheck).iterator()).when(loader).iterator();

        try (MockedStatic<ServiceLoader> serviceLoader = Mockito.mockStatic(ServiceLoader.class)) {
            serviceLoader.when(() -> ServiceLoader.load(StartupCheck.class)).thenReturn(loader);

            try
            {
                new StartupChecks().withDefaultTests().withServiceLoaderTests();
                fail("it should not be possible to specify a check with same name as in-built check");
            }
            catch (Throwable t)
            {
                assertEquals("There was an attempt to load custom startup checks with same name which is ambiguous: [" + StartupChecks.checkLz4Native.name() + ']',
                             t.getMessage());
            }
        }
    }

    private <R> void withPathOverriddingFileSystem(Map<String, String> pathOverrides, Callable<? extends R> callable) throws Exception
    {
        Map<String, FileStore> fileStores = Set.copyOf(pathOverrides.values()).stream().collect(Collectors.toMap(s -> s, s -> {
            FileStore fs = mock(FileStore.class);
            when(fs.type()).thenReturn(s);
            return fs;
        }));
        FileSystem savedFileSystem = File.unsafeGetFilesystem();
        try
        {
            ForwardingFileSystemProvider fsp = new ForwardingFileSystemProvider(savedFileSystem.provider())
            {
                @Override
                public FileStore getFileStore(Path path) throws IOException
                {
                    String override = pathOverrides.get(path.toString());
                    if (override != null)
                        return fileStores.get(override);

                    return super.getFileStore(path);
                }
            };

            ForwardingFileSystem fs = new ForwardingFileSystem(File.unsafeGetFilesystem())
            {
                private final FileSystem thisFileSystem = this;

                @Override
                public FileSystemProvider provider()
                {
                    return fsp;
                }

                @Override
                protected Path wrap(Path p)
                {
                    return new ForwardingPath(p)
                    {
                        @Override
                        public FileSystem getFileSystem()
                        {
                            return thisFileSystem;
                        }
                    };
                }
            };
            File.unsafeSetFilesystem(fs);
            callable.call();
        }
        finally
        {
            File.unsafeSetFilesystem(savedFileSystem);
        }
    }

    private void testKernelBug1057843Check(String fsType,
                                           DiskAccessMode commitLogMode,
                                           DiskAccessMode backgroundMode,
                                           Semver kernelVersion,
                                           boolean expectToFail) throws Exception
    {
        File commitLogLocation = new File(Files.createTempDirectory("testKernelBugCheck"));

        File savedCommitLogLocation = DatabaseDescriptor.getCommitLogLocation();
        DiskAccessMode savedCommitLogWriteDiskAccessMode = DatabaseDescriptor.getCommitLogWriteDiskAccessMode();
        DiskAccessMode savedBackgroundWriteDiskAccessMode = DatabaseDescriptor.getBackgroundWriteDiskAccessMode();
        File[] savedDataDirectories = DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations();
        File savedLocalSystemDataDirectory = DatabaseDescriptor.useSpecificLocationForLocalSystemData()
                                             ? DatabaseDescriptor.getLocalSystemKeyspacesDataFileLocations()[0]
                                             : null;
        SystemInfo savedSystemInfo = FBUtilities.getSystemInfo();
        try
        {
            DatabaseDescriptor.setBackgroundWriteDiskAccessMode(backgroundMode);
            DatabaseDescriptor.setCommitLogLocation(commitLogLocation);
            DatabaseDescriptor.setCommitLogWriteDiskAccessMode(commitLogMode);
            DatabaseDescriptor.initializeCommitLogDiskAccessMode();
            assertThat(DatabaseDescriptor.getCommitLogWriteDiskAccessMode()).isEqualTo(commitLogMode);
            FBUtilities.setSystemInfoSupplier(() -> new SystemInfo()
            {
                @Override
                public Semver getKernelVersion()
                {
                    return kernelVersion;
                }
            });

            // Override the filesystem type for every path getDirectIOWritePaths() may return (commit log and
            // all data dirs) so the check sees only our synthetic type, never the real test filesystem.
            Map<String, String> pathOverrides = new HashMap<>();
            pathOverrides.put(commitLogLocation.toPath().toString(), fsType);
            for (File dataDir : DatabaseDescriptor.getAllDataFileLocations())
                pathOverrides.put(dataDir.toPath().toString(), fsType);

            withPathOverriddingFileSystem(pathOverrides, () -> {
                // the locations are Files, whose paths stay on the file system they were created on
                DatabaseDescriptor.setCommitLogLocation(new File(commitLogLocation.path()));
                DatabaseDescriptor.setDataDirectories(Arrays.stream(savedDataDirectories).map(dir -> new File(dir.path())).toArray(File[]::new));
                if (savedLocalSystemDataDirectory != null)
                    DatabaseDescriptor.setSpecificLocationForLocalSystemData(new File(savedLocalSystemDataDirectory.path()));
                if (expectToFail)
                    assertThatExceptionOfType(StartupException.class).isThrownBy(() -> StartupChecks.checkKernelBug1057843.execute(options));
                else
                    StartupChecks.checkKernelBug1057843.execute(options);
                return null;
            });
        }
        finally
        {
            DatabaseDescriptor.setCommitLogLocation(savedCommitLogLocation);
            DatabaseDescriptor.setDataDirectories(savedDataDirectories);
            DatabaseDescriptor.setSpecificLocationForLocalSystemData(savedLocalSystemDataDirectory);
            DatabaseDescriptor.setCommitLogWriteDiskAccessMode(savedCommitLogWriteDiskAccessMode);
            DatabaseDescriptor.initializeCommitLogDiskAccessMode();
            DatabaseDescriptor.setBackgroundWriteDiskAccessMode(savedBackgroundWriteDiskAccessMode);
            FBUtilities.setSystemInfoSupplier(() -> savedSystemInfo);
        }
    }

    /**
     * Copies the legacy sstables of a version; for big "pa", which has none, the "oa" ones under "pa" names, which the
     * startup check reads.
     */
    private void copyLegacySSTables(String version, Path targetDir) throws IOException
    {
        String source = version.equals("pa") ? "oa" : version;
        File legacySSTableDir = new File(Paths.get(TEST_LEGACY_SSTABLE_ROOT.getString(),
                                                   source,
                                                   "legacy_tables",
                                                   String.format("legacy_%s_simple", source)));
        for (File f : legacySSTableDir.tryList())
            Files.copy(f.toPath(), targetDir.resolve(f.name().replaceFirst("^" + source + "-", version + "-")));
    }

    private void copyInvalidLegacySSTables(Path targetDir) throws IOException
    {
        File legacySSTableRoot = new File(Paths.get(TEST_INVALID_LEGACY_SSTABLE_ROOT.getString(),
                                                    "Keyspace1",
                                                    "Standard1"));
        for (File f : legacySSTableRoot.tryList())
            Files.copy(f.toPath(), targetDir.resolve(f.name()));

    }

    private void verifyFailure(StartupChecks tests, String message)
    {
        try
        {
            tests.verify(options);
            fail("Expected a startup exception but none was thrown");
        }
        catch (StartupException e)
        {
            assertTrue(e.getMessage().contains(message));
        }
    }

    @Test
    public void testFindDirectIOUnsupportedLocationsSkipsNonExistentDirs()
    {
        // Non-existent directories should be skipped, not added to unsupported list
        List<String> unsupported = StartupChecks.findDirectIOUnsupportedLocations(
            new File[] { new File("/this/path/does/not/exist/for/testing") });
        assertThat(unsupported).isEmpty();
    }

    @Test
    public void testFindDirectIOUnsupportedLocationsChecksTheDirectoryFileSystem() throws IOException
    {
        // the directory exists only on its own file system, which doesn't support Direct I/O
        try (FileSystem fs = FileSystems.jimfs())
        {
            Path dir = fs.getPath("/startup-checks-test/data");
            Files.createDirectories(dir);
            List<String> unsupported = StartupChecks.findDirectIOUnsupportedLocations(new File[] { new File(dir) });
            assertThat(unsupported).containsExactly(dir.toString());
        }
    }

    @Test(expected = StartupException.class)
    public void yamlConfigFail() throws Exception
    {
        // this is expected to fail because of ServerTestUtils.prepare() enabling enable_transient_replication
        // hack unset `cassandra.test`
        try (WithProperties properties = new WithProperties().clear(TEST_CASSANDRA_TESTTAG))
        {
            startupChecks = startupChecks.withTest(StartupChecks.checkYamlConfig);
            startupChecks.verify(options);
        }
    }

    @Test(expected = StartupException.class)
    public void yamlConfigFailOnSASI() throws Exception
    {
        try
        {
            DatabaseDescriptor.setTransientReplicationEnabledUnsafe(false);
            DatabaseDescriptor.getRawConfig().sasi_indexes_enabled = true;
            try (WithProperties properties = new WithProperties().clear(TEST_CASSANDRA_TESTTAG))
            {
                startupChecks = startupChecks.withTest(StartupChecks.checkYamlConfig);
                startupChecks.verify(options);
            }
        }
        finally
        {
            DatabaseDescriptor.setTransientReplicationEnabledUnsafe(true);
            DatabaseDescriptor.getRawConfig().sasi_indexes_enabled = false;
        }
    }

    @Test
    public void yamlConfig() throws Exception
    {
        // this only works because checkYamlConfig detects this is a test and skips the check
        startupChecks = startupChecks.withTest(StartupChecks.checkYamlConfig);
        startupChecks.verify(options);
    }

    @Test
    public void yamlConfigExplicit() throws Exception
    {
        boolean previous = DatabaseDescriptor.isTransientReplicationEnabled();
        try
        {
            DatabaseDescriptor.setTransientReplicationEnabledUnsafe(false);
            startupChecks = startupChecks.withTest(StartupChecks.checkYamlConfig);
            startupChecks.verify(options);
        }
        finally
        {
            DatabaseDescriptor.setTransientReplicationEnabledUnsafe(previous);
        }
    }

    @Test
    public void yamlConfigWarn() throws Exception
    {
        SSTableFormat<?, ?> selectedSSTableType = DatabaseDescriptor.getSelectedSSTableFormat();
        int tokens = DatabaseDescriptor.getNumTokens();
        boolean hcdDefaults = DatabaseDescriptor.isHcdGuardrailsDefaults();
        int tombstone_failure_threshold = DatabaseDescriptor.getGuardrailsConfig().getTombstoneFailThreshold();
        int batch_size_fail_threshold_in_kb = DatabaseDescriptor.getBatchSizeFailThresholdInKiB();
        int columns_per_table_failure_threshold = DatabaseDescriptor.getGuardrailsConfig().getColumnsPerTableFailThreshold();
        int fields_per_udt_failure_threshold = DatabaseDescriptor.getGuardrailsConfig().getFieldsPerUDTFailThreshold();
        DataStorageSpec.LongBytesBound collection_size_warn_threshold_in_kb = DatabaseDescriptor.getGuardrailsConfig().getCollectionSizeWarnThreshold();
        int items_per_collection_warn_threshold = DatabaseDescriptor.getGuardrailsConfig().getItemsPerCollectionWarnThreshold();
        int tables_warn_threshold = DatabaseDescriptor.getGuardrailsConfig().getTablesWarnThreshold();
        int tables_failure_threshold = DatabaseDescriptor.getGuardrailsConfig().getTablesFailThreshold();
        int in_select_cartesian_product_failure_threshold = DatabaseDescriptor.getGuardrailsConfig().getInSelectCartesianProductFailThreshold();
        int partition_keys_in_select_failure_threshold = DatabaseDescriptor.getGuardrailsConfig().getPartitionKeysInSelectFailThreshold();
        Set<ConsistencyLevel> write_consistency_levels_disallowed = DatabaseDescriptor.getGuardrailsConfig().getWriteConsistencyLevelsDisallowed();
        try
        {
            DatabaseDescriptor.setHcdGuardrailsDefaults(true);
            DatabaseDescriptor.getGuardrailsConfig().applyConfig();
            DatabaseDescriptor.setSelectedSSTableFormat(BigFormat.getInstance());
            DatabaseDescriptor.getRawConfig().num_tokens = 17;
            DatabaseDescriptor.getGuardrailsConfig().setTombstonesThreshold(DatabaseDescriptor.getGuardrailsConfig().getTombstoneWarnThreshold(), 100001);
            DatabaseDescriptor.setBatchSizeFailThresholdInKiB(641);
            DatabaseDescriptor.getGuardrailsConfig().setColumnsPerTableThreshold(DatabaseDescriptor.getGuardrailsConfig().getColumnsPerTableWarnThreshold(), 201);;
            DatabaseDescriptor.getGuardrailsConfig().setFieldsPerUDTThreshold(DatabaseDescriptor.getGuardrailsConfig().getFieldsPerUDTWarnThreshold(), 101);
            DatabaseDescriptor.getGuardrailsConfig().setCollectionSizeThreshold(new DataStorageSpec.LongBytesBound.LongBytesBound(10481, DataStorageSpec.DataStorageUnit.KIBIBYTES), DatabaseDescriptor.getGuardrailsConfig().getCollectionSizeFailThreshold());
            DatabaseDescriptor.getGuardrailsConfig().setItemsPerCollectionThreshold(201, DatabaseDescriptor.getGuardrailsConfig().getItemsPerCollectionFailThreshold());
            DatabaseDescriptor.getGuardrailsConfig().setTablesThreshold(101, 201);
            DatabaseDescriptor.getGuardrailsConfig().setInSelectCartesianProductThreshold(DatabaseDescriptor.getGuardrailsConfig().getInSelectCartesianProductWarnThreshold(), 26);
            DatabaseDescriptor.getGuardrailsConfig().setPartitionKeysInSelectThreshold(DatabaseDescriptor.getGuardrailsConfig().getPartitionKeysInSelectWarnThreshold(), 21);
            DatabaseDescriptor.getGuardrailsConfig().setWriteConsistencyLevelsDisallowed(Collections.emptySet());
            startupChecks = startupChecks.withTest(StartupChecks.checkYamlConfig);
            startupChecks.verify(options);
            assertWarningLogged("Not using murmur3 partitioner (org.apache.cassandra.dht.ByteOrderedPartitioner).");
            assertWarningLogged("num_tokens 17 too high. Values over 16 poorly impact repairs and node bootstrapping/decommissioning.");
            assertWarningLogged("Materialised Views should not be enabled.");
            assertWarningLogged("Using `DROP COMPACT STORAGE` on tables should not be enabled.");
            assertWarningLogged("Guardrails value 100001 for tombstone_failure_threshold is too high (>100000).");
            assertWarningLogged("Guardrails value 641 for batch_size_fail_threshold_in_kb is too high (>640).");
            assertWarningLogged("Guardrails value 201 for columns_per_table_fail_threshold is too high (>200).");
            assertWarningLogged("Guardrails value 101 for fields_per_udt_fail_threshold is too high (>100).");
            assertWarningLogged("Guardrails value 10481KiB for collection_size_warn_threshold is too high (>10480).");
            assertWarningLogged("Guardrails value 201 for items_per_collection_warn_threshold is too high (>200).");
            assertWarningLogged("Guardrails value 101 for tables_warn_threshold is too high (>100).");
            assertWarningLogged("Guardrails value 201 for tables_fail_threshold is too high (>200).");
            assertWarningLogged("Guardrails value 26 for in_select_cartesian_product_fail_threshold is too high (>25).");
            assertWarningLogged("Guardrails value 21 for partition_keys_in_select_fail_threshold is too high (>20).");
            assertWarningLogged("Guardrails value \"\" for write_consistency_levels_disallowed does not contain \"ANY\".");
            assertWarningLogged("Trie-based SSTables (bti) should always be the default (current is big).");
        }
        finally
        {
            DatabaseDescriptor.setHcdGuardrailsDefaults(hcdDefaults);
            DatabaseDescriptor.getGuardrailsConfig().applyConfig();
            DatabaseDescriptor.setSelectedSSTableFormat(selectedSSTableType);

            DatabaseDescriptor.getRawConfig().num_tokens = tokens;
            DatabaseDescriptor.getGuardrailsConfig().setTombstonesThreshold(DatabaseDescriptor.getGuardrailsConfig().getTombstoneWarnThreshold(), tombstone_failure_threshold);
            DatabaseDescriptor.setBatchSizeFailThresholdInKiB(batch_size_fail_threshold_in_kb);
            DatabaseDescriptor.getGuardrailsConfig().setColumnsPerTableThreshold(DatabaseDescriptor.getGuardrailsConfig().getColumnsPerTableWarnThreshold(), columns_per_table_failure_threshold);
            DatabaseDescriptor.getGuardrailsConfig().setFieldsPerUDTThreshold(DatabaseDescriptor.getGuardrailsConfig().getFieldsPerUDTWarnThreshold(), fields_per_udt_failure_threshold);
            DatabaseDescriptor.getGuardrailsConfig().setCollectionSizeThreshold(collection_size_warn_threshold_in_kb, DatabaseDescriptor.getGuardrailsConfig().getCollectionSizeWarnThreshold());
            DatabaseDescriptor.getGuardrailsConfig().setItemsPerCollectionThreshold(items_per_collection_warn_threshold, DatabaseDescriptor.getGuardrailsConfig().getItemsPerCollectionFailThreshold());
            DatabaseDescriptor.getGuardrailsConfig().setTablesThreshold(tables_warn_threshold, tables_failure_threshold);
            DatabaseDescriptor.getGuardrailsConfig().setInSelectCartesianProductThreshold(DatabaseDescriptor.getGuardrailsConfig().getInSelectCartesianProductWarnThreshold(), in_select_cartesian_product_failure_threshold);
            DatabaseDescriptor.getGuardrailsConfig().setPartitionKeysInSelectThreshold(DatabaseDescriptor.getGuardrailsConfig().getPartitionKeysInSelectWarnThreshold(), partition_keys_in_select_failure_threshold);
            DatabaseDescriptor.getGuardrailsConfig().setWriteConsistencyLevelsDisallowed(write_consistency_levels_disallowed);
        }
    }

    @Test
    public void yamlConfigNoBtiWarnInModesThatWriteBig() throws Exception
    {
        SSTableFormat<?, ?> selectedSSTableType = DatabaseDescriptor.getSelectedSSTableFormat();
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setSelectedSSTableFormat(BigFormat.getInstance());
            startupChecks = startupChecks.withTest(StartupChecks.checkYamlConfig);
            for (StorageCompatibilityMode bigMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.CASSANDRA_4, StorageCompatibilityMode.DSE_5_1 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(bigMode);
                startupChecks.verify(options);
                assertFalse(bigMode.name(), logged("Trie-based SSTables (bti)"));
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            DatabaseDescriptor.setSelectedSSTableFormat(selectedSSTableType);
        }
    }

    @Test
    public void checkDatacenter() throws Exception
    {
        checkLocation(StartupChecks.checkDatacenter, CassandraRelevantProperties.IGNORE_DC, new Location("previous_dc", configuredLocation().rack),
                      "Cannot start node if snitch's data center (" + configuredLocation().datacenter + ") differs from previous data center (previous_dc)");
    }

    @Test
    public void checkRack() throws Exception
    {
        checkLocation(StartupChecks.checkRack, CassandraRelevantProperties.IGNORE_RACK, new Location(configuredLocation().datacenter, "previous_rack"),
                      "Cannot start node if snitch's rack (" + configuredLocation().rack + ") differs from previous rack (previous_rack)");
    }

    private void checkLocation(StartupCheck check, CassandraRelevantProperties ignore, Location previous, String message) throws Exception
    {
        ILocalInfo saved = Nodes.local().get();
        StartupChecksConfiguration configuration = new StartupChecksConfiguration(startupChecks, new HashMap<>());
        try
        {
            setSavedLocation(configuredLocation().datacenter, configuredLocation().rack);
            configuration.verifyLocation();

            setSavedLocation(previous.datacenter, previous.rack);
            assertThatThrownBy(configuration::verifyLocation).isInstanceOf(StartupException.class).hasMessageStartingWith(message);
            try (WithProperties properties = new WithProperties().set(ignore, true))
            {
                configuration.verifyLocation();
            }
            configuration.disable(check.name());
            configuration.verifyLocation();
            configuration.enable(check.name());

            setSavedLocation(null, null);
            configuration.verifyLocation();
        }
        finally
        {
            setSavedLocation(saved.getDataCenter(), saved.getRack());
        }
    }

    private static Location configuredLocation()
    {
        return DatabaseDescriptor.getInitialLocationProvider().initialLocation();
    }

    private static void setSavedLocation(String datacenter, String rack)
    {
        Nodes.local().update(local -> local.setDataCenter(datacenter).setRack(rack), true);
    }

    @Test
    public void checkDataDirs() throws Exception
    {
        startupChecks = startupChecks.withTest(StartupChecks.checkDataDirs);
        startupChecks.verify(options);
    }

    @Test
    public void checkDataDirsWarn() throws Exception
    {
        startupChecks = startupChecks.withTest(StartupChecks.checkDataDirs);
        startupChecks.verify(options);
        File[] previous = DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations();
        try
        {
            DatabaseDescriptor.setDataDirectories(new File[]{previous[0], new File(Files.createTempDirectory("StartupChecksTest.checkDataDirsFail"))});
            startupChecks = startupChecks.withTest(StartupChecks.checkDataDirs);
            startupChecks.verify(options);
            assertWarningLogged("Multiple 2 data_dir configured.  Best practice is to use a (striped) LVM.");
        }
        finally
        {
            DatabaseDescriptor.setDataDirectories(previous);
        }
    }
    @Test
    public void checkTableSettings() throws Exception
    {
        QueryProcessor.executeInternal("CREATE KEYSPACE IF NOT EXISTS startupcheckstest WITH replication={ 'class' : 'SimpleStrategy', 'replication_factor' : 1 }");
        QueryProcessor.executeInternal("CREATE TABLE startupcheckstest.c1(pk int, ck int, v int, PRIMARY KEY(pk, ck))");
        startupChecks = startupChecks.withTest(StartupChecks.checkTableSettings);
        startupChecks.verify(options);
    }

    @Test
    public void checkTableSettingsWarn() throws Exception
    {
        QueryProcessor.executeInternal("CREATE KEYSPACE IF NOT EXISTS startupcheckstest WITH replication={ 'class' : 'SimpleStrategy', 'replication_factor' : 1 }");
        QueryProcessor.executeInternal("CREATE TABLE startupcheckstest.c2(pk int, ck int, v int, PRIMARY KEY(pk, ck)) WITH compaction={'class': 'SizeTieredCompactionStrategy'}");
        QueryProcessor.executeInternal("CREATE TABLE startupcheckstest.c3(pk int PRIMARY KEY, v int) WITH COMPACT STORAGE");
        startupChecks = startupChecks.withTest(StartupChecks.checkTableSettings);
        startupChecks.verify(options);
        assertWarningLogged("The following tables using STCS and LCS should be altered to use UnifiedCompactionStrategy (UCS): startupcheckstest.c2");
        assertWarningLogged("The following tables are `WITH COMPACT STORAGE` and need to be manually migrated to normal tables (Avoid using `DROP COMPACT STORAGE`): startupcheckstest.c3");
    }

    private boolean logged(String message)
    {
        for (ILoggingEvent event : testAppender.list)
        {
            if (event.getFormattedMessage().contains(message))
                return true;
        }
        return false;
    }

    private void assertWarningLogged(String expectedMessage)
    {
        boolean found = testAppender.list.stream()
                .anyMatch(event -> Level.WARN == event.getLevel() && event.getFormattedMessage().contains(expectedMessage));

        assertTrue("Expected warning not logged: " + expectedMessage, found);
    }
}
