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

package org.apache.cassandra.db;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;

import org.apache.commons.lang3.StringUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cache.RowCacheKey;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.FileUtils;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableUtils;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.TOCComponent;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.SSTableAddingNotification;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.service.snapshot.SnapshotManager;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.transformations.Register;
import org.apache.cassandra.tcm.transformations.UnsafeJoin;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.JVMKiller;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.KillerForTests;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * @see org.apache.cassandra.tools.nodetool.Import
 */
public class ImportTest extends CQLTester
{
    @BeforeClass
    public static void setup() throws Throwable
    {
        startJMXServer();
    }

    @Override
    public void afterTest() throws Throwable
    {
        super.afterTest();
        SSTableReader.resetTidying();
    }

    @Test
    public void basicImportByMovingTest() throws Throwable
    {
        File backupDir = prepareBasicImporting();
        // copy is false - so importing will be done by moving
        importSSTables(SSTableImporter.Options.options(backupDir.toString()).copyData(false).build(), 10);
        // files were moved
        Assert.assertEquals(0, countFiles(backupDir));
    }

    @Test
    public void testCassandra6ModeRefusesAdaptiveCompression() throws Throwable
    {
        writeSSTablesForImport("CREATE TABLE %s (id int PRIMARY KEY, d int) WITH compression = {'class': 'AdaptiveCompressor'}", null);
        getCurrentColumnFamilyStore().clearUnsafe();
        assertThatThrownBy(() -> loadNewSSTables(StorageCompatibilityMode.CASSANDRA_6)).rootCause()
        .hasMessageContaining("storage_compatibility_mode CASSANDRA_6 doesn't import")
        .hasMessageContaining("compressor org.apache.cassandra.io.compress.AdaptiveCompressor");
    }

    @Test
    public void testCassandra5ModeRefusesWhatApacheCantRead() throws Throwable
    {
        writeSSTablesForImport("CREATE TABLE %s (id int PRIMARY KEY, d int) WITH compression = {'class': 'AdaptiveCompressor'}", null);
        getCurrentColumnFamilyStore().clearUnsafe();
        assertThatThrownBy(this::loadNewSSTablesInCassandra5Mode).rootCause()
                                                                 .hasMessageContaining("storage_compatibility_mode CASSANDRA_5 doesn't import")
                                                                 .hasMessageContaining("compressor org.apache.cassandra.io.compress.AdaptiveCompressor");

        // SAI files of an index the table doesn't have
        writeSSTablesForImport("CREATE TABLE %s (id int PRIMARY KEY, d int)", "CREATE CUSTOM INDEX ON %s(d) USING 'StorageAttachedIndex'");
        Set<SSTableReader> indexed = getCurrentColumnFamilyStore().getLiveSSTables();
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        File directory = getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables();
        for (SSTableReader sstable : indexed)
        {
            for (Component component : sstable.components())
                Files.copy(sstable.descriptor.fileFor(component).toPath(), new File(directory, sstable.descriptor.fileFor(component).name()).toPath());
        }
        String groupMeta = null;
        for (SSTableReader sstable : indexed)
        {
            for (Component component : sstable.components())
            {
                if (component.name.endsWith("+GroupMeta.db"))
                    groupMeta = component.name;
            }
        }
        assertNotNull(groupMeta);
        assertThatThrownBy(this::loadNewSSTablesInCassandra5Mode).rootCause()
                                                                 .hasMessageContaining("SAI component " + groupMeta);
    }

    @Test
    public void testCassandra5ModeImportsWhatApacheReads() throws Throwable
    {
        // Apache's SAI files, used as they are
        createTable("CREATE TABLE %s (pk int, ck int, st int static, s text, n bigint, PRIMARY KEY (pk, ck))");
        for (String column : new String[]{ "s", "n", "st" })
            createIndex("CREATE INDEX wide_" + column + " ON %s(" + column + ") USING 'sai'");
        FileUtils.copySSTablesAndIndexes(getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables().toJavaIOFile(), "apache-aa/wide");
        loadNewSSTablesInCassandra5Mode();
        assertEquals(2, getCurrentColumnFamilyStore().getLiveSSTables().size());
        assertEquals(100, execute("SELECT pk, ck FROM %s WHERE s = 'w1'").size());

        // no SAI files, so the index is built
        writeSSTablesForImport("CREATE TABLE %s (id int PRIMARY KEY, d int)", null);
        getCurrentColumnFamilyStore().clearUnsafe();
        createIndex("CREATE CUSTOM INDEX ON %s(d) USING 'StorageAttachedIndex'");
        loadNewSSTablesInCassandra5Mode();
        assertEquals(1, execute("SELECT id FROM %s WHERE d = 3").size());
    }

    @Test
    public void testCassandra6ModeImportsApache60Files() throws Throwable
    {
        for (SSTableFormat<?, ?> format : List.of(SSTableUtils.btiFormat("ea"), SSTableUtils.bigFormat("pa")))
        {
            writeSSTablesForImport("CREATE TABLE %s (id int PRIMARY KEY, d int) WITH compression = {'class': 'ZstdDictionaryCompressor'}", null, format);
            getCurrentColumnFamilyStore().clearUnsafe();
            loadNewSSTables(StorageCompatibilityMode.CASSANDRA_6);
            assertEquals(10, execute("SELECT * FROM %s").size());
        }
    }

    /**
     * Creates a table, and an index if not null, and writes bti sstables, compacted with the table's compressor.
     */
    private void writeSSTablesForImport(String table, String index) throws Throwable
    {
        writeSSTablesForImport(table, index, SSTableUtils.btiFormat("da"));
    }

    private void writeSSTablesForImport(String table, String index, SSTableFormat<?, ?> selected) throws Throwable
    {
        SSTableFormat<?, ?> format = DatabaseDescriptor.getSelectedSSTableFormat();
        StorageCompatibilityMode original = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setSelectedSSTableFormat(selected);
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            createTable(table);
            if (index != null)
                createIndex(index);
            for (int i = 0; i < 10; i++)
                execute("insert into %s (id, d) values (?, ?)", i, i);
            // a flush writes with a fast compressor, a compaction with the table's
            flush();
            compact();
            LifecycleTransaction.waitForDeletions();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(original);
            DatabaseDescriptor.setSelectedSSTableFormat(format);
        }
    }

    /**
     * Loads the sstables in the table's directories, as nodetool refresh does, in storage_compatibility_mode
     * CASSANDRA_5, which fails with the reason of a refusal.
     */
    private void loadNewSSTablesInCassandra5Mode()
    {
        loadNewSSTables(StorageCompatibilityMode.CASSANDRA_5);
    }

    private void loadNewSSTables(StorageCompatibilityMode target)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(target);
        try
        {
            getCurrentColumnFamilyStore().loadNewSSTables();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void basicImportByCopyingTest() throws Throwable
    {
        File backupDir = prepareBasicImporting();
        // copy is true - so importing will be done by copying
        importSSTables(SSTableImporter.Options.options(backupDir.toString()).copyData(true).build(), 10);
        // files are left there as they were just copied
        assertNotEquals(0, countFiles(backupDir));
    }

    private File prepareBasicImporting() throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");


        for (int i = 0; i < 10; i++)
        {
            execute("insert into %s (id, d) values (?, ?)", i, i);
        }
        flush();

        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();

        File backupdir = moveToBackupDir(sstables);

        assertEquals(0, execute("select * from %s").size());

        return backupdir;
    }

    private List<String> importSSTables(SSTableImporter.Options options, int expectedRows) throws Throwable {
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        List<String> failedDirectories = importer.importNewSSTables(options);
        assertEquals(expectedRows, execute("select * from %s").size());
        return failedDirectories;
    }

    /**
     * The compaction strategies can reload for new disk boundaries while an import adds its sstables, for which the
     * import takes the locks that the reload holds.
     */
    @Test
    public void importDuringDiskBoundariesReloadTest() throws Throwable
    {
        importDuringDiskBoundariesRefresh("SizeTieredCompactionStrategy", ColumnFamilyStore::getSSTableCountPerLevel);
    }

    /**
     * The disk boundaries can be refreshed while an import adds its sstables, whatever the compaction strategy.
     */
    @Test
    public void importDuringDiskBoundariesRefreshTest() throws Throwable
    {
        importDuringDiskBoundariesRefresh("UnifiedCompactionStrategy", ColumnFamilyStore::getDiskBoundaries);
    }

    private void importDuringDiskBoundariesRefresh(String compactionStrategy, Consumer<ColumnFamilyStore> refresh) throws Throwable
    {
        File backupDir = prepareBasicImporting();
        execute("ALTER TABLE %s WITH compaction = {'class': '" + compactionStrategy + "'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        AtomicBoolean refreshed = new AtomicBoolean();
        INotificationConsumer consumer = (notification, sender) -> {
            if (!(notification instanceof SSTableAddingNotification))
                return;

            cfs.invalidateLocalRangesAndDiskBoundaries();
            FutureTask<Void> task = new FutureTask<>(() -> refresh.accept(cfs), null);
            new Thread(task).start();
            FBUtilities.waitOnFuture(task, Duration.ofMinutes(1));
            refreshed.set(true);
        };
        cfs.getTracker().subscribe(consumer);
        try
        {
            assertTrue(cfs.importNewSSTables(Collections.singleton(backupDir.toString()), false, false, false, false, false, false, false).isEmpty());
        }
        finally
        {
            cfs.getTracker().unsubscribe(consumer);
        }
        assertTrue(refreshed.get());
        assertEquals(10, execute("select * from %s").size());
    }

    @Test
    public void basicImportMultiDirTest() throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");
        for (int i = 0; i < 10; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();

        File backupdir = moveToBackupDir(sstables);
        for (int i = 10; i < 20; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();

        File backupdir2 = moveToBackupDir(sstables);

        assertEquals(0, execute("select * from %s").size());

        SSTableImporter.Options options = SSTableImporter.Options.options(Sets.newHashSet(backupdir.toString(), backupdir2.toString())).build();
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        importer.importNewSSTables(options);

        assertEquals(20, execute("select * from %s").size());
    }


    /** @deprecated See CASSANDRA-6719 */
    @Test
    @Deprecated(since = "4.0")
    public void refreshTest() throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");
        for (int i = 0; i < 10; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();
        sstables.forEach(s -> s.selfRef().release());
        assertEquals(0, execute("select * from %s").size());
        getCurrentColumnFamilyStore().loadNewSSTables();
        assertEquals(10, execute("select * from %s").size());
    }

    @Test
    public void importResetLevelTest() throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");
        for (int i = 0; i < 10; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();
        for (SSTableReader sstable : sstables)
            sstable.descriptor.getMetadataSerializer().mutateLevel(sstable.descriptor, 8);
        File backupdir = moveToBackupDir(sstables);
        assertEquals(0, execute("select * from %s").size());

        SSTableImporter.Options options = SSTableImporter.Options.options(backupdir.toString()).build();
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        importer.importNewSSTables(options);

        assertEquals(10, execute("select * from %s").size());
        sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        assertEquals(1, sstables.size());
        for (SSTableReader sstable : sstables)
            assertEquals(8, sstable.getSSTableLevel());

        getCurrentColumnFamilyStore().clearUnsafe();
        backupdir = moveToBackupDir(sstables);

        options = SSTableImporter.Options.options(backupdir.toString()).resetLevel(true).build();
        importer.importNewSSTables(options);

        sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        assertEquals(1, sstables.size());
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            assertEquals(0, sstable.getSSTableLevel());
    }


    /**
     * A legacy index gets the imported rows of a partition that was in the row cache.
     */
    @Test
    public void importIndexesCachedPartitionTest() throws Throwable
    {
        CacheService.instance.setRowCacheCapacityInMB(1);
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH caching = { 'keys': 'NONE', 'rows_per_partition': 'ALL' }");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 1)");
        flush();
        Set<SSTableReader> sstables = cfs.getLiveSSTables();
        cfs.clearUnsafe();
        File backupdir = moveToBackupDir(sstables);

        createIndex("CREATE INDEX ON %s (v) USING 'legacy_local_table'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 0)");
        assertRows(execute("SELECT ck FROM %s WHERE pk = 0"), row(0));

        new SSTableImporter(cfs).importNewSSTables(SSTableImporter.Options.options(backupdir.toString()).invalidateCaches(true).build());

        assertRows(execute("SELECT ck FROM %s WHERE v = 1"), row(1));
        CacheService.instance.invalidateRowCache();
    }

    @Test
    public void importClearRepairedTest() throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");
        for (int i = 0; i < 10; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();
        for (SSTableReader sstable : sstables)
            sstable.descriptor.getMetadataSerializer().mutateRepairMetadata(sstable.descriptor, 111, null, false);

        File backupdir = moveToBackupDir(sstables);
        assertEquals(0, execute("select * from %s").size());

        SSTableImporter.Options options = SSTableImporter.Options.options(backupdir.toString()).build();
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        importer.importNewSSTables(options);

        assertEquals(10, execute("select * from %s").size());
        sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        assertEquals(1, sstables.size());
        for (SSTableReader sstable : sstables)
            assertTrue(sstable.isRepaired());

        getCurrentColumnFamilyStore().clearUnsafe();
        backupdir = moveToBackupDir(sstables);

        options = SSTableImporter.Options.options(backupdir.toString()).clearRepaired(true).build();
        importer.importNewSSTables(options);
        sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        assertEquals(1, sstables.size());
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            assertFalse(sstable.isRepaired());
    }

    private File moveToBackupDir(Set<SSTableReader> sstables, String keyspace, String table) throws IOException
    {
        Path temp = Files.createTempDirectory("importtest");
        Path backupdir = createDirectories(temp.toString(), keyspace, table);
        for (SSTableReader sstable : sstables)
        {
            sstable.selfRef().release();
            for (File f : sstable.descriptor.directory.tryList())
            {
                if (f.toUri().toString().contains(sstable.descriptor.baseFileUri()))
                {
                    System.out.println("move " + f.toPath() + " to " + backupdir);
                    File moveFileTo = new File(backupdir, f.name());
                    moveFileTo.deleteOnExit();
                    Files.move(f.toPath(), moveFileTo.toPath());
                }
            }
        }
        PathUtils.deleteRecursiveOnExit(temp);
        return new File(backupdir);
    }

    private File moveToBackupDir(Set<SSTableReader> sstables) throws IOException
    {
        SSTableReader sst = sstables.iterator().next();
        String tabledir = sst.descriptor.directory.name();
        String ksdir = sst.descriptor.directory.parent().name();
        return moveToBackupDir(sstables, ksdir, tabledir);
    }

    private Path createDirectories(String base, String ... subdirs)
    {
        File b = new File(base);
        b.tryCreateDirectory();
        System.out.println("mkdir "+b);
        b.deleteOnExit();
        for (String subdir : subdirs)
        {
            b = new File(b, subdir);
            b.tryCreateDirectory();
            System.out.println("mkdir "+b);
            b.deleteOnExit();
        }
        return b.toPath();
    }

    @Test
    public void testGetCorrectDirectory() throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        // generate sstables with different first tokens
        for (int i = 0; i < 10; i++)
        {
            execute("insert into %s (id, d) values (?, ?)", i, i);
            flush();
        }

        Set<SSTableReader> toMove = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();
        File dir = moveToBackupDir(toMove);

        Path tmpDir = Files.createTempDirectory("ImportTest");

        Directories dirs = new Directories(getCurrentColumnFamilyStore().metadata(), Lists.newArrayList(new Directories.DataDirectory(new File(tmpDir, "1")),
                                                                                                        new Directories.DataDirectory(new File(tmpDir, "2")),
                                                                                                        new Directories.DataDirectory(new File(tmpDir, "3"))));
        MockCFS mock = new MockCFS(getCurrentColumnFamilyStore(), dirs);
        SSTableImporter importer = new SSTableImporter(mock);

        importer.importNewSSTables(SSTableImporter.Options.options(dir.toString()).build());
        for (SSTableReader sstable : mock.getLiveSSTables())
        {
            File movedDir = sstable.descriptor.directory.toCanonical();
            File correctDir = mock.getDiskBoundaries().getCorrectDiskForSSTable(sstable).location.toCanonical();
            assertTrue(movedDir.toString().startsWith(correctDir.toString()));
        }
        for (SSTableReader sstable : mock.getLiveSSTables())
            sstable.selfRef().release();
    }

    private void testCorruptHelper(boolean verify, boolean copy) throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");
        for (int i = 0; i < 10; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        SSTableReader sstableToCorrupt = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        for (int i = 0; i < 10; i++)
            execute("insert into %s (id, d) values (?, ?)", i + 10, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();

        getCurrentColumnFamilyStore().clearUnsafe();

        File fileToCorrupt = sstableToCorrupt.descriptor.fileFor(Components.STATS);
        try (FileChannel fileChannel = fileToCorrupt.newReadWriteChannel())
        {
            fileChannel.position(0);
            fileChannel.write(ByteBufferUtil.bytes(StringUtils.repeat('z', 2)));
        }

        File backupdir = moveToBackupDir(sstables);

        // now move a correct sstable to another directory to make sure that directory gets properly imported
        for (int i = 100; i < 130; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        Set<SSTableReader> correctSSTables = getCurrentColumnFamilyStore().getLiveSSTables();

        getCurrentColumnFamilyStore().clearUnsafe();
        File backupdirCorrect = moveToBackupDir(correctSSTables);

        Set<File> beforeImport = Sets.newHashSet(backupdir.tryList());
        // first we moved out 2 sstables, one correct and one corrupt in to a single directory (backupdir)
        // then we moved out 1 sstable, a correct one (in backupdirCorrect).
        // now import should fail import on backupdir, but import the one in backupdirCorrect.
        SSTableImporter.Options options = SSTableImporter.Options.options(Sets.newHashSet(backupdir.toString(), backupdirCorrect.toString())).copyData(copy).verifySSTables(verify).build();
        ToolRunner.ToolResult result = assertImportFailed(getCurrentColumnFamilyStore(), options);
        assertThat(result.getStderr()).contains("Some directories failed to import, check server logs for details");
        assertThat(result.getStderr()).contains(backupdir.toString());
        UntypedResultSet res = execute("SELECT * FROM %s");
        for (UntypedResultSet.Row r : res)
        {
            int pk = r.getInt("id");
            assertTrue("pk = "+pk, pk >= 100 && pk < 130);
        }
        assertEquals("Data dir should contain one file", 1, countFiles(getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables()));
        assertEquals("backupdir contained 2 files before import, should still contain 2 after failing to import it", beforeImport, Sets.newHashSet(backupdir.tryList()));
        if (copy)
        {
            assertEquals("backupdirCorrect contained 1 file before import, should contain 1 after import too", 1, countFiles(backupdirCorrect));
        }
        else
        {
            assertEquals("backupdirCorrect contained 1 file before import, should be empty after import", 0, countFiles(backupdirCorrect));
        }
    }

    private int countFiles(File dir)
    {
        int fileCount = 0;

        for (File f : dir.tryList())
        {
            if (f.isFile() && f.toString().contains("-Data.db"))
            {
                fileCount++;
            }
        }
        return fileCount;
    }

    @Test
    public void testImportCorrupt() throws Throwable
    {
        testCorruptHelper(true, false);
    }

    @Test
    public void testImportCorruptWithCopying() throws Throwable
    {
        testCorruptHelper(true, true);
    }

    @Test
    public void testImportCorruptWithoutValidation() throws Throwable
    {
        testCorruptHelper(false, false);
    }

    @Test
    public void testImportCorruptWithoutValidationWithCopying() throws Throwable
    {
        testCorruptHelper(false, true);
    }

    @Test
    public void testImportOutOfRange() throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");
        for (int i = 0; i < 1000; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();

        getCurrentColumnFamilyStore().clearUnsafe();

        InetAddressAndPort ep1 = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort ep2 = InetAddressAndPort.getByName("127.0.0.2");
        InetAddressAndPort ep3 = InetAddressAndPort.getByName("127.0.0.3");

        // ep1 is registered during fixture setup
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(ep1));
        UnsafeJoin.unsafeJoin(Register.register(new NodeAddresses(ep2)),
                              BootStrapper.getRandomTokens(ClusterMetadata.current(), 5));
        UnsafeJoin.unsafeJoin(Register.register(new NodeAddresses(ep3)),
                              BootStrapper.getRandomTokens(ClusterMetadata.current(), 5));

        File backupdir = moveToBackupDir(sstables);

        SSTableImporter.Options options = SSTableImporter.Options.options(backupdir.toString()).verifySSTables(true).verifyTokens(true).build();
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        List<String> failed = importer.importNewSSTables(options);
        assertEquals(Collections.singletonList(backupdir.toString()), failed);

        // verify that we check the tokens if verifySSTables == false but verifyTokens == true:
        options = SSTableImporter.Options.options(backupdir.toString()).verifySSTables(false).verifyTokens(true).build();
        importer = new SSTableImporter(getCurrentColumnFamilyStore());
        failed = importer.importNewSSTables(options);
        assertEquals(Collections.singletonList(backupdir.toString()), failed);

        // and that we can import with it disabled:
        options = SSTableImporter.Options.options(backupdir.toString()).verifySSTables(true).verifyTokens(false).build();
        importer = new SSTableImporter(getCurrentColumnFamilyStore());
        failed = importer.importNewSSTables(options);
        assertTrue(failed.isEmpty());
    }

    @Test
    public void testImportOutOfRangeExtendedVerify() throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");
        for (int i = 0; i < 1000; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();

        getCurrentColumnFamilyStore().clearUnsafe();
        InetAddressAndPort ep1 = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort ep2 = InetAddressAndPort.getByName("127.0.0.2");
        InetAddressAndPort ep3 = InetAddressAndPort.getByName("127.0.0.3");

        // ep1 is registered during fixture setup
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(ep1));
        UnsafeJoin.unsafeJoin(Register.register(new NodeAddresses(ep2)),
                              BootStrapper.getRandomTokens(ClusterMetadata.current(), 5));
        UnsafeJoin.unsafeJoin(Register.register(new NodeAddresses(ep3)),
                              BootStrapper.getRandomTokens(ClusterMetadata.current(), 5));
        File backupdir = moveToBackupDir(sstables);
        SSTableImporter.Options options = SSTableImporter.Options.options(backupdir.toString())
                                                                                 .verifySSTables(true)
                                                                                 .verifyTokens(true)
                                                                                 .extendedVerify(true).build();
        assertThat(assertImportFailed(getCurrentColumnFamilyStore(), options).getStderr()).contains(backupdir.toString());
    }


    @Test
    public void testImportInvalidateCache() throws Throwable
    {
        createTable("create table %s (id int primary key, d int) WITH caching = { 'keys': 'NONE', 'rows_per_partition': 'ALL' }");
        for (int i = 0; i < 10; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        CacheService.instance.setRowCacheCapacityInMB(1);

        Set<RowCacheKey> keysToInvalidate = new HashSet<>();

        // populate the row cache with keys from the sstable we are about to remove
        for (int i = 0; i < 10; i++)
        {
            execute("SELECT * FROM %s WHERE id = ?", i);
        }
        Iterator<RowCacheKey> it = CacheService.instance.rowCache.keyIterator();
        while (it.hasNext())
        {
            keysToInvalidate.add(it.next());
        }
        SSTableReader sstableToImport = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        getCurrentColumnFamilyStore().clearUnsafe();


        for (int i = 10; i < 20; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();

        Set<RowCacheKey> allCachedKeys = new HashSet<>();

        // populate row cache with sstable we are keeping
        for (int i = 10; i < 20; i++)
        {
            execute("SELECT * FROM %s WHERE id = ?", i);
        }
        it = CacheService.instance.rowCache.keyIterator();
        while (it.hasNext())
        {
            allCachedKeys.add(it.next());
        }
        assertEquals(20, CacheService.instance.rowCache.size());
        File backupdir = moveToBackupDir(Collections.singleton(sstableToImport));
        // make sure we don't wipe caches with invalidateCaches = false:
        Set<SSTableReader> beforeFirstImport = getCurrentColumnFamilyStore().getLiveSSTables();

        SSTableImporter.Options options = SSTableImporter.Options.options(backupdir.toString()).verifySSTables(true).verifyTokens(true).build();
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        importer.importNewSSTables(options);
        assertEquals(20, CacheService.instance.rowCache.size());
        Set<SSTableReader> toMove = Sets.difference(getCurrentColumnFamilyStore().getLiveSSTables(), beforeFirstImport);
        getCurrentColumnFamilyStore().clearUnsafe();
        // move away the sstable we just imported again:
        backupdir = moveToBackupDir(toMove);
        beforeFirstImport.forEach(s -> s.selfRef().release());
        options = SSTableImporter.Options.options(backupdir.toString()).verifySSTables(true).verifyTokens(true).invalidateCaches(true).build();
        importer.importNewSSTables(options);
        Thread.sleep(2000);
        assertEquals(10, CacheService.instance.rowCache.size());
        it = CacheService.instance.rowCache.keyIterator();
        while (it.hasNext())
        {
            // make sure the keys from the sstable we are importing are invalidated and that the other one is still there
            RowCacheKey rck = it.next();
            assertTrue(allCachedKeys.contains(rck));
            assertFalse(keysToInvalidate.contains(rck));
        }
    }

    /**
     * The next update of a counter adds to the imported value of this node.
     */
    @Test
    public void testImportCounterCacheInvalidation() throws Throwable
    {
        String table = createTable("create table %s (id int primary key, c counter)");
        execute("update %s set c = c + 1 where id = 0");

        createTable("create table %s (id int primary key, c counter)");
        execute("update %s set c = c + 10 where id = 0");
        flush();
        ColumnFamilyStore source = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = source.getLiveSSTables();
        source.clearUnsafe();
        File backupdir = moveToBackupDir(sstables);

        ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, table);
        new SSTableImporter(cfs).importNewSSTables(SSTableImporter.Options.options(backupdir.toString()).build());
        assertRows(execute(String.format("select c from %s.%s where id = 0", KEYSPACE, table)), row(10L));

        execute(String.format("update %s.%s set c = c + 1 where id = 0", KEYSPACE, table));
        assertRows(execute(String.format("select c from %s.%s where id = 0", KEYSPACE, table)), row(11L));
    }

    @Test
    public void testImportCacheInvalidationIfIndexFails() throws Throwable
    {
        createTable("create table %s (pk int, ck int, v int, primary key (pk, ck)) WITH caching = { 'keys': 'NONE', 'rows_per_partition': 'ALL' }");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING '" + RowCacheCQLTest.FailingIndex.class.getName() + '\'');
        CacheService.instance.setRowCacheCapacityInMB(1);
        execute("insert into %s (pk, ck, v) values (0, 0, 0)");
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();
        File backupdir = moveToBackupDir(sstables);

        execute("insert into %s (pk, ck, v) values (0, 1, 1)");
        assertRows(execute("select ck from %s where pk = 0"), row(1));

        SSTableImporter.Options options = SSTableImporter.Options.options(backupdir.toString()).invalidateCaches(true).build();
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        RowCacheCQLTest.FailingIndex.shouldFail = true;
        try
        {
            assertThatThrownBy(() -> importer.importNewSSTables(options)).hasStackTraceContaining("Index failure");
        }
        finally
        {
            RowCacheCQLTest.FailingIndex.shouldFail = false;
        }

        assertRows(execute("select ck from %s where pk = 0"), row(0), row(1));
        CacheService.instance.invalidateRowCache();
    }

    @Test
    public void testImportCacheEnabledWithoutSrcDir() throws Throwable
    {
        createTable("create table %s (id int primary key, d int) WITH caching = { 'keys': 'NONE', 'rows_per_partition': 'ALL' }");
        for (int i = 0; i < 10; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        CacheService.instance.setRowCacheCapacityInMB(1);
        getCurrentColumnFamilyStore().clearUnsafe();
        sstables.forEach(s -> s.selfRef().release());
        SSTableImporter.Options options = SSTableImporter.Options.options().invalidateCaches(true).build();
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        importer.importNewSSTables(options);
        assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
    }

    @Test
    public void testRefreshCorrupt() throws Throwable
    {
        createTable("create table %s (id int primary key, d int) WITH compaction = {'class':'SizeTieredCompactionStrategy'} AND caching = { 'keys': 'NONE', 'rows_per_partition': 'ALL' }");
        for (int i = 0; i < 10; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();
        sstables.forEach(s -> s.selfRef().release());
        // corrupt the sstable which is still in the data directory
        SSTableReader sstableToCorrupt = sstables.iterator().next();
        File fileToCorrupt = sstableToCorrupt.descriptor.fileFor(Components.STATS);
        try (FileChannel fileChannel = fileToCorrupt.newReadWriteChannel())
        {
            fileChannel.position(0);
            fileChannel.write(ByteBufferUtil.bytes(StringUtils.repeat('z', 2)));
        }

        for (int i = 10; i < 20; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        for (int i = 20; i < 30; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();

        Set<SSTableReader> expectedFiles = new HashSet<>(getCurrentColumnFamilyStore().getLiveSSTables());

        SSTableImporter.Options options = SSTableImporter.Options.options().build();
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        boolean gotException = false;
        try
        {
            importer.importNewSSTables(options);
        }
        catch (Throwable t)
        {
            gotException = true;
        }
        assertTrue(gotException);
        assertEquals(2, getCurrentColumnFamilyStore().getLiveSSTables().size());
        // for nodetool refresh we leave corrupt sstables in the data directory
        assertEquals(3, countFiles(sstableToCorrupt.descriptor.directory));
        int rowCount = 0;
        for (UntypedResultSet.Row r : execute("SELECT * FROM %s"))
        {
            rowCount++;
            int pk = r.getInt("id");
            assertTrue("pk = "+pk, pk >= 10 && pk < 30);
        }
        assertEquals(20, rowCount);
        assertEquals(expectedFiles, getCurrentColumnFamilyStore().getLiveSSTables());
        for (SSTableReader sstable : expectedFiles)
            assertTrue(sstable.descriptor.fileFor(Components.DATA).exists());
        getCurrentColumnFamilyStore().truncateBlocking();
        LifecycleTransaction.waitForDeletions();
        for (File f : sstableToCorrupt.descriptor.directory.tryList()) // clean up the corrupt files which truncate does not handle
            f.tryDelete();

    }

    @Test
    public void testImportOtherPartitioner() throws Throwable
    {
        testImportOtherPartitioner(true);
    }

    @Test
    public void testImportOtherPartitionerWithoutVerification() throws Throwable
    {
        testImportOtherPartitioner(false);
    }

    /**
     * An sstable with another partitioner than the table, here one of a legacy index, isn't imported, and doesn't stop
     * the node.
     */
    private void testImportOtherPartitioner(boolean verify) throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        createIndex("CREATE INDEX ON %s (d) USING 'legacy_local_table'");
        execute("INSERT INTO %s (id, d) VALUES (0, 0)");
        flush();
        ColumnFamilyStore indexCfs = getCurrentColumnFamilyStore().indexManager.getAllIndexColumnFamilyStores().iterator().next();
        File indexDir = indexCfs.getLiveSSTables().iterator().next().descriptor.directory;
        Path temp = Files.createTempDirectory("importtest");
        PathUtils.deleteRecursiveOnExit(temp);
        Path source = createDirectories(temp.toString(), "ks", "t");
        for (File file : indexDir.tryList())
            Files.copy(file.toPath(), source.resolve(file.name()));

        // like the index with one clustering column, because opening the sstable fails earlier otherwise
        createTable("CREATE TABLE %s (id int, c int, d int, PRIMARY KEY (id, c))");
        SSTableImporter.Options options = SSTableImporter.Options.options(source.toString()).verifySSTables(verify).verifyTokens(verify).build();
        Config.DiskFailurePolicy policy = DatabaseDescriptor.getDiskFailurePolicy();
        KillerForTests killer = new KillerForTests();
        JVMKiller originalKiller = JVMStabilityInspector.replaceKiller(killer);
        try
        {
            DatabaseDescriptor.setDiskFailurePolicy(Config.DiskFailurePolicy.die);
            List<String> failedDirectories = new SSTableImporter(getCurrentColumnFamilyStore()).importNewSSTables(options);
            assertEquals(Collections.singletonList(source.toString()), failedDirectories);
            assertFalse(killer.wasKilled());

            // the same with nodetool refresh
            File tableDir = getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables();
            for (File file : indexDir.tryList())
                Files.copy(file.toPath(), tableDir.toPath().resolve(file.name()));
            assertThatThrownBy(() -> getCurrentColumnFamilyStore().loadNewSSTables()).hasStackTraceContaining("is not the partitioner");
        }
        finally
        {
            DatabaseDescriptor.setDiskFailurePolicy(policy);
            JVMStabilityInspector.replaceKiller(originalKiller);
        }
        assertFalse(killer.wasKilled());
        assertEmpty(execute("SELECT * FROM %s"));
    }

    /**
     * The data directories of tables and indexes can't be imported, but snapshots can.
     */
    @Test
    public void testImportFromDataDirectory() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        createIndex("CREATE INDEX ON %s (d) USING 'legacy_local_table'");
        execute("INSERT INTO %s (id, d) VALUES (0, 0)");
        flush();
        ColumnFamilyStore source = getCurrentColumnFamilyStore();
        SSTableReader sstable = source.getLiveSSTables().iterator().next();
        SSTableReader indexSSTable = source.indexManager.getAllIndexColumnFamilyStores().iterator().next().getLiveSSTables().iterator().next();
        SnapshotManager.instance.takeSnapshot("import", source.getKeyspaceTableName());
        Path temp = Files.createTempDirectory("importtest");
        PathUtils.deleteRecursiveOnExit(temp);
        Path link = temp.resolve("link");
        Files.createSymbolicLink(link, sstable.descriptor.directory.toPath());

        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        String ownDirectory = getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables().toString();
        for (String directory : new String[]{ sstable.descriptor.directory.toString(), link.toString(), indexSSTable.descriptor.directory.toString(), ownDirectory })
        {
            SSTableImporter.Options options = SSTableImporter.Options.options(directory).build();
            assertThatThrownBy(() -> importer.importNewSSTables(options)).hasMessageContaining("it is the data directory of");
        }
        SSTableImporter.Options ownOptions = SSTableImporter.Options.options(ownDirectory).build();
        assertThatThrownBy(() -> importer.importNewSSTables(ownOptions)).hasMessageContaining("Use nodetool refresh");
        assertTrue(sstable.descriptor.fileFor(Components.DATA).exists());
        assertTrue(indexSSTable.descriptor.fileFor(Components.DATA).exists());
        assertEmpty(execute("SELECT * FROM %s"));

        File snapshot = Directories.getSnapshotDirectory(sstable.descriptor, "import");
        importer.importNewSSTables(SSTableImporter.Options.options(snapshot.toString()).copyData(true).build());
        assertRows(execute("SELECT * FROM %s"), row(0, 0));
    }

    /**
     * If a user gives a bad directory we don't import any directories - we should let the user correct the directories
     */
    @Test
    public void importBadDirectoryTest() throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");
        for (int i = 0; i < 10; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();

        File backupdir = moveToBackupDir(sstables);
        for (int i = 10; i < 20; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();

        File backupdir2 = moveToBackupDir(sstables);

        assertEquals(0, execute("select * from %s").size());

        SSTableImporter.Options options = SSTableImporter.Options.options(Sets.newHashSet(backupdir.toString(), backupdir2.toString(), "/tmp/DOESNTEXIST")).build();
        assertThat(assertImportFailed(getCurrentColumnFamilyStore(), options).getStderr()).contains("error: Directory /tmp/DOESNTEXIST does not exist");
        assertEquals(0, execute("select * from %s").size());
        assertEquals(0, getCurrentColumnFamilyStore().getLiveSSTables().size());
    }

    @Test
    public void importExoticTableNamesTest() throws Throwable
    {
        for (String table : new String[] { "snapshot", "snapshots", "backup", "backups",
                                           "\"Snapshot\"", "\"Snapshots\"", "\"Backups\"", "\"Backup\""})
        {
            try
            {
                String unquotedTableName = table.replaceAll("\"", "");
                schemaChange(String.format("CREATE TABLE %s.%s (id int primary key, d int)", KEYSPACE, table));
                for (int i = 0; i < 10; i++)
                    execute(String.format("INSERT INTO %s.%s (id, d) values (?, ?)", KEYSPACE, table), i, i);

                ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, unquotedTableName);

                Util.flush(cfs);

                Set<SSTableReader> sstables = cfs.getLiveSSTables();
                cfs.clearUnsafe();

                File backupDir = moveToBackupDir(sstables);

                assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, table)).size());

                // copy is true - so importing will be done by copying

                SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString()).copyData(true).build();
                assertImportSuccessfull(cfs, options);
                assertEquals(10, execute(String.format("select * from %s.%s", KEYSPACE, table)).size());

                // files are left there as they were just copied
                assertNotEquals(0, countFiles(backupDir));
            }
            finally
            {
                execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, table));
            }
        }
    }

    /**
     * This test verifies that we successfully import SSTables which are in a directory structure
     * where table name and keyspace name (current dir name and parent dir name) do not match the keyspace and
     * table arguments on the command line.
     *
     * @see <a href="https://issues.apache.org/jira/browse/CASSANDRA-19401">CASSANDRA-19401</a>
     */
    @Test
    public void importFromNonMatchingKeyspaceTableDir() throws Throwable
    {
        String table = "nonmatchingtable";
        try
        {
            schemaChange(String.format("CREATE TABLE %s.%s (id int primary key, d int)", KEYSPACE, table));

            for (int i = 0; i < 10; i++)
                execute(String.format("INSERT INTO %s.%s (id, d) values (?, ?)", KEYSPACE, table), i, i);

            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, table);
            Util.flush(cfs);

            Set<SSTableReader> sstables = cfs.getLiveSSTables();
            cfs.clearUnsafe();

            File backupDir = moveToBackupDir(sstables, "randomdir1", "randomdir2");

            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, table)).size());

            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString()).copyData(true).build();
            assertImportSuccessfull(cfs, options);
            assertEquals(10, execute(String.format("select * from %s.%s", KEYSPACE, table)).size());

            // files are left there as they were just copied
            assertNotEquals(0, countFiles(backupDir));
        }
        finally
        {
            execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, table));
        }
    }

    @Test
    public void importFromDirWithNonWordNames() throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");
        for (int i = 0; i < 10; i++)
            execute("insert into %s (id, d) values (?, ?)", i, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();
        File backupDir = moveToBackupDir(sstables, "backup-1.0", "table-copy");
        // a temporary file left by an interrupted rewrite of the statistics
        for (File stats : backupDir.tryList((dir, name) -> name.endsWith(Components.STATS.name)))
            Files.copy(stats.toPath(), new File(backupDir, stats.name() + Descriptor.TMP_EXT).toPath());

        importSSTables(SSTableImporter.Options.options(backupDir.toString()).resetLevel(true).build(), 10);
    }

    @Test
    public void mustNotFailOnBuiltSAIIndexesWhenRequiredTest() throws Throwable
    {
        try
        {
            schemaChange(String.format("CREATE TABLE %s.%s (id int primary key, d int)", KEYSPACE, "sai_test"));
            schemaChange(String.format("CREATE INDEX idx1 ON %s.%s (d) USING 'sai'", KEYSPACE, "sai_test"));

            for (int i = 0; i < 10; i++)
                execute(String.format("INSERT INTO %s.%s (id, d) values (?, ?)", KEYSPACE, "sai_test"), i, i);

            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, "sai_test");
            Util.flush(cfs);

            Set<SSTableReader> sstables = cfs.getLiveSSTables();
            cfs.clearUnsafe();

            File backupDir = moveToBackupDir(sstables);

            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_test")).size());

            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString())
                                                                     .copyData(true)
                                                                     .failOnMissingIndex(true)
                                                                     .build();
            assertImportSuccessfull(cfs, options);
            assertEquals(10, execute(String.format("SELECT * FROM %s.%s WHERE d >= 0", KEYSPACE, "sai_test")).size());
        }
        finally
        {
            execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, "sai_test"));
        }
    }

    @Test
    public void requiringSAIIndexesDoesNotLeakSSTableReadersTest() throws Throwable
    {
        try
        {
            schemaChange(String.format("CREATE TABLE %s.%s (id int primary key, d int)", KEYSPACE, "sai_test"));
            createIndexAndWait(String.format("CREATE INDEX idx1 ON %s.%s (d) USING 'sai'", KEYSPACE, "sai_test"), "idx1");

            for (int i = 0; i < 10; i++)
                execute(String.format("INSERT INTO %s.%s (id, d) values (?, ?)", KEYSPACE, "sai_test"), i, i);

            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, "sai_test");
            Util.flush(cfs);

            Set<SSTableReader> sstables = cfs.getLiveSSTables();
            cfs.clearUnsafe();

            File backupDir = moveToBackupDir(sstables);

            // clearUnsafe() doesn't tell the index group, so forget about the SSTables it removed
            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
            group.sstableContextManager().clear();

            SSTableImporter importer = new SSTableImporter(cfs);
            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString())
                                                                     .copyData(true)
                                                                     .failOnMissingIndex(true)
                                                                     .build();
            assertTrue(importer.importNewSSTables(options).isEmpty());
            assertEquals(10, execute(String.format("SELECT * FROM %s.%s WHERE d >= 0", KEYSPACE, "sai_test")).size());

            // Checking the SAI components of the SSTables to import must not open them, and so must not leave
            // descriptors for readers of the source files cached in the index group: only the imported SSTables count.
            assertEquals(cfs.getLiveSSTables().size(), group.sstableContextManager().getDescriptorCount());
        }
        finally
        {
            execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, "sai_test"));
        }
    }

    @Test
    public void mustNotFailOnMissingSAIIndexWhenSAIDoesNotExistTest() throws Throwable
    {
        try
        {
            schemaChange(String.format("CREATE TABLE %s.%s (id int primary key, d int)", KEYSPACE, "sai_less_test"));

            for (int i = 0; i < 10; i++)
                execute(String.format("INSERT INTO %s.%s (id, d) values (?, ?)", KEYSPACE, "sai_less_test"), i, i);

            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, "sai_less_test");
            Util.flush(cfs);

            Set<SSTableReader> sstables = cfs.getLiveSSTables();
            cfs.clearUnsafe();

            File backupDir = moveToBackupDir(sstables);

            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_less_test")).size());

            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString())
                                                                     .copyData(true)
                                                                     // this does not mean anything
                                                                     // because our table does not have any SAI index
                                                                     .failOnMissingIndex(true)
                                                                     .build();
            assertImportSuccessfull(cfs, options);
            assertEquals(10, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_less_test")).size());
        }
        finally
        {
            execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, "sai_less_test"));
        }
    }

    @Test
    public void mustFailOnMissingSAIWhenRequiredTest() throws Throwable
    {
        File backupDir = null;
        try
        {
            schemaChange(String.format("CREATE TABLE %s.%s (id int primary key, d int)", KEYSPACE, "sai_test"));

            for (int i = 0; i < 10; i++)
                execute(String.format("INSERT INTO %s.%s (id, d) values (?, ?)", KEYSPACE, "sai_test"), i, i);

            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, "sai_test");
            Util.flush(cfs);

            Set<SSTableReader> sstables = cfs.getLiveSSTables();
            cfs.clearUnsafe();

            backupDir = moveToBackupDir(sstables);

            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_test")).size());

            // create index and load sstables, they will be without indexes (because we created
            // data when index was not created yet)
            schemaChange(String.format("CREATE INDEX idx1 ON %s.%s (d) USING 'sai'", KEYSPACE, "sai_test"));

            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString())
                                                                     .copyData(true)
                                                                     .failOnMissingIndex(true)
                                                                     .build();
            assertThat(assertImportFailed(cfs, options).getStderr()).contains("Some directories failed to import, check server logs for details");
            assertEquals(0, execute(String.format("SELECT * FROM %s.%s WHERE d >= 0", KEYSPACE, "sai_test")).size());
        }
        finally
        {
            if (backupDir != null)
            {
                backupDir.deleteRecursive();
                backupDir.parent().deleteRecursive();
            }

            execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, "sai_test"));
        }
    }

    /** A stopped build of the indexes missing on the imported SSTables fails the import; the index stays queryable. */
    @Test
    public void mustFailWithoutAffectingIndexWhenSAIBuildIsStoppedTest() throws Throwable
    {
        File backupDir = null;
        Injections.Barrier holdBuild = Injections.newBarrier("hold_import_sai_build", 2, false)
                                                 .add(InvokePointBuilder.newInvokePoint()
                                                                        .onClass(StorageAttachedIndexBuilder.class)
                                                                        .onMethod("indexSSTable"))
                                                 .build();
        try
        {
            schemaChange(String.format("CREATE TABLE %s.%s (id int primary key, d int)", KEYSPACE, "sai_stopped_test"));

            for (int i = 0; i < 10; i++)
                execute(String.format("INSERT INTO %s.%s (id, d) values (?, ?)", KEYSPACE, "sai_stopped_test"), i, i);

            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, "sai_stopped_test");
            Util.flush(cfs);

            Set<SSTableReader> sstables = cfs.getLiveSSTables();
            cfs.clearUnsafe();

            backupDir = moveToBackupDir(sstables);

            // The SSTables were written before the index, so the import has to build it on them...
            createIndexAndWait(String.format("CREATE INDEX idx1 ON %s.%s (d) USING 'sai'", KEYSPACE, "sai_stopped_test"), "idx1");
            assertTrue(cfs.indexManager.isIndexQueryable("idx1"));

            // ...and that build is stopped, as nodetool stop INDEX_BUILD would.
            Injections.inject(holdBuild);
            SSTableImporter importer = new SSTableImporter(cfs);
            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString())
                                                                     .copyData(true)
                                                                     .build();
            CompletableFuture<List<String>> result = CompletableFuture.supplyAsync(() -> importer.importNewSSTables(options));
            Util.spinAssertEquals(1L, holdBuild::getCount, 60);
            CompactionManager.instance.stopCompaction("INDEX_BUILD");
            holdBuild.countDown();
            holdBuild.disable();

            assertThatThrownBy(() -> result.get(60, TimeUnit.SECONDS)).hasStackTraceContaining("Failed adding SSTables")
                                                                      .hasRootCauseInstanceOf(CompactionInterruptedException.class);

            // The SSTables weren't added, and the index is unaffected.
            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_stopped_test")).size());
            assertTrue(cfs.indexManager.isIndexQueryable("idx1"));
            assertEquals(0, execute(String.format("SELECT * FROM %s.%s WHERE d >= 0", KEYSPACE, "sai_stopped_test")).size());
        }
        finally
        {
            holdBuild.disable();
            Injections.deleteAll();

            if (backupDir != null)
            {
                backupDir.deleteRecursive();
                backupDir.parent().deleteRecursive();
            }

            execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, "sai_stopped_test"));
        }
    }

    @Test
    public void skipIndexChecksumOnSAITest() throws Throwable
    {
        try
        {
            schemaChange(String.format("CREATE TABLE %s.%s (id int primary key, d int)", KEYSPACE, "sai_test"));
            schemaChange(String.format("CREATE INDEX idx1 ON %s.%s (d) USING 'sai'", KEYSPACE, "sai_test"));

            for (int i = 0; i < 10; i++)
                execute(String.format("INSERT INTO %s.%s (id, d) values (?, ?)", KEYSPACE, "sai_test"), i, i);

            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, "sai_test");
            Util.flush(cfs);

            Set<SSTableReader> sstables = cfs.getLiveSSTables();
            cfs.clearUnsafe();

            File backupDir = moveToBackupDir(sstables);

            // corrupt the checksum of the largest SAI file of the sstable
            File corrupted = Arrays.stream(backupDir.tryList())
                                   .filter(f -> f.name().contains("-SAI+") && !f.name().endsWith("Complete.db"))
                                   .max(Comparator.comparingLong(File::length))
                                   .orElseThrow();
            try (RandomAccessFile file = new RandomAccessFile(corrupted.toJavaIOFile(), "rw"))
            {
                file.seek(file.length() - 1);
                int last = file.read();
                file.seek(file.length() - 1);
                file.write(last ^ 1);
            }
            // a copy, for the import without validation once the import with validation has failed
            Path copy = Files.createTempDirectory("importtest");
            PathUtils.deleteRecursiveOnExit(copy);
            Path unvalidated = copy.resolve(backupDir.parent().name()).resolve(backupDir.name());
            Files.createDirectories(unvalidated);
            for (File file : backupDir.tryList())
                Files.copy(file.toPath(), unvalidated.resolve(file.name()));

            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_test")).size());

            SSTableImporter importer = new SSTableImporter(cfs);
            SSTableImporter.Options validating = SSTableImporter.Options.options(backupDir.toString())
                                                                        .copyData(true)
                                                                        .failOnMissingIndex(true)
                                                                        .validateIndexChecksum(true)
                                                                        .build();
            // the checksum is validated, and the import fails
            assertThatThrownBy(() -> importer.importNewSSTables(validating)).hasStackTraceContaining("Invalid SAI components");
            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_test")).size());

            SSTableImporter.Options options = SSTableImporter.Options.options(unvalidated.toString())
                                                                     .copyData(true)
                                                                     .failOnMissingIndex(true)
                                                                     .validateIndexChecksum(false)
                                                                     .build();

            // without the validation of the checksum, it imports
            assertImportSuccessfull(cfs, options);
            assertEquals(10, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_test")).size());
        }
        finally
        {
            execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, "sai_test"));
        }
    }

    @Test
    public void skipEmptyIndexChecksumOnSAITest() throws Throwable
    {
        try
        {
            schemaChange(String.format("CREATE TABLE %s.%s (id int primary key, d int)", KEYSPACE, "sai_test"));
            schemaChange(String.format("CREATE INDEX idx1 ON %s.%s (d) USING 'sai'", KEYSPACE, "sai_test"));

            // no data in indexed column = empty index
            for (int i = 0; i < 10; i++)
                execute(String.format("INSERT INTO %s.%s (id) values (?)", KEYSPACE, "sai_test"), i);

            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, "sai_test");
            Util.flush(cfs);

            Set<SSTableReader> sstables = cfs.getLiveSSTables();
            cfs.clearUnsafe();

            File backupDir = moveToBackupDir(sstables);

            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_test")).size());
            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString())
                                                                     .copyData(true)
                                                                     .failOnMissingIndex(true)
                                                                     .validateIndexChecksum(true)
                                                                     .build();
            assertImportSuccessfull(cfs, options);
            assertEquals(10, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_test")).size());
        }
        finally
        {
            execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, "sai_test"));
        }
    }

    private static void assertImportSuccessfull(ColumnFamilyStore cfs, SSTableImporter.Options options)
    {
        ToolRunner.ToolResult result = doImportWithNodetool(cfs, options);
        result.assertOnCleanExit();
        assertThat(result.getStderr()).doesNotContain("Some directories failed to import, check server logs for details");
    }

    private static ToolRunner.ToolResult assertImportFailed(ColumnFamilyStore cfs, SSTableImporter.Options options)
    {
        ToolRunner.ToolResult result = doImportWithNodetool(cfs, options);
        assertNotEquals(0, result.getExitCode());
        return result;
    }

    private static ToolRunner.ToolResult doImportWithNodetool(ColumnFamilyStore cfs, SSTableImporter.Options options)
    {
        List<String> args = new ArrayList<>();
        args.add("import");
        if (!options.resetLevel)
            args.add("--keep-level");
        if (!options.clearRepaired)
            args.add("--keep-repaired");
        if (!options.verifySSTables)
            args.add("--no-verify");
        if (!options.verifyTokens)
            args.add("--no-tokens");
        if (!options.invalidateCaches)
            args.add("--no-invalidate-caches");
        if (options.extendedVerify)
            args.add("--extended-verify");
        if (options.copyData)
            args.add("--copy-data");
        if (options.failOnMissingIndex)
            args.add("--require-index-components");
        if (!options.validateIndexChecksum)
            args.add("--no-index-validation");

        args.add(cfs.keyspace.getName());
        args.add(cfs.getTableName());
        args.addAll(options.srcPaths);

        return ToolRunner.invokeNodetoolInJvm(args.toArray(new String[0]));
    }

    @Test
    public void testVerifiedCopyOfSSTableWithoutFilterKeepsSource() throws Throwable
    {
        File backupDir = prepareIndexedBackup();
        onlyFile(backupDir, "-Filter.db").delete();
        Map<String, String> files = contents(backupDir);
        SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString()).copyData(true).verifySSTables(true).failOnMissingIndex(true).build();
        assertTrue(importSSTables(options, 10).isEmpty());
        assertEquals(files, contents(backupDir));
    }

    @Test
    public void testVerifiedImportWithoutIndexFiles() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        File backupDir = moveNewSSTableToBackupDir();
        createIndex("CREATE INDEX ON %s (d) USING 'sai'");

        assertFalse(importSSTables(SSTableImporter.Options.options(backupDir.toString()).verifySSTables(true).failOnMissingIndex(true).build(), 0).isEmpty());

        assertTrue(importSSTables(SSTableImporter.Options.options(backupDir.toString()).verifySSTables(true).build(), 10).isEmpty());
        assertEquals(10, execute("SELECT * FROM %s WHERE d >= 0").size());
    }

    @Test
    public void testVerifiedImportWithWrongIndexChecksum() throws Throwable
    {
        File backupDir = prepareIndexedBackup();
        breakIndexChecksum(backupDir, "+KDTree.db");

        assertTrue(importSSTables(SSTableImporter.Options.options(backupDir.toString()).verifySSTables(true).validateIndexChecksum(false).build(), 10).isEmpty());
        assertEquals(10, execute("SELECT * FROM %s WHERE d >= 0").size());
    }

    @Test
    public void testVerifiedImportWithDamagedIndex() throws Throwable
    {
        File backupDir = prepareIndexedBackup();
        breakIndexChecksum(backupDir, "+KDTree.db");
        Map<String, String> files = contents(backupDir);

        assertFalse(importSSTables(SSTableImporter.Options.options(backupDir.toString()).verifySSTables(true).build(), 0).isEmpty());
        assertFalse(importSSTables(SSTableImporter.Options.options(backupDir.toString()).verifyTokens(true).build(), 0).isEmpty());
        assertEquals(files, contents(backupDir));
    }

    /**
     * The checksum of these files is compared whenever the index is opened.
     */
    @Test
    public void testVerifiedImportWithDamagedIndexMetadata() throws Throwable
    {
        for (String component : new String[]{ "+GroupMeta.db", "+Meta.db" })
        {
            File backupDir = prepareIndexedBackup();
            breakIndexChecksum(backupDir, component);
            Map<String, String> files = contents(backupDir);

            assertFalse(importSSTables(SSTableImporter.Options.options(backupDir.toString()).verifySSTables(true).validateIndexChecksum(false).build(), 0).isEmpty());
            assertEquals(files, contents(backupDir));
        }
    }

    @Test
    public void testVerifiedImportWithVersionThatCannotHoldVectors() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int, e int, v vector<float, 2>)");
        File backupDir;
        SAIUtil.setCurrentVersion(Version.BA);
        try
        {
            createIndex("CREATE INDEX ON %s (d) USING 'sai'");
            backupDir = moveNewSSTableToBackupDir();
        }
        finally
        {
            SAIUtil.resetCurrentVersion();
        }
        createIndex("CREATE INDEX ON %s (e) USING 'sai'");
        SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString()).verifySSTables(true).copyData(true).build();
        assertTrue(importSSTables(options, 10).isEmpty());

        execute("TRUNCATE %s");
        createIndex("CREATE INDEX ON %s (v) USING 'sai'");
        Map<String, String> files = contents(backupDir);

        assertFalse(importSSTables(options, 0).isEmpty());
        assertEquals(files, contents(backupDir));
    }

    private static void breakIndexChecksum(File directory, String component) throws IOException
    {
        File file = onlyFile(directory, component);
        byte[] bytes = Files.readAllBytes(file.toPath());
        bytes[bytes.length - 1] ^= 1;
        Files.write(file.toPath(), bytes);
    }

    @Test
    public void testCopyOfSSTableWithoutIndexFilesKeepsSource() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        File backupDir = moveNewSSTableToBackupDir();
        createIndex("CREATE INDEX ON %s (d) USING 'sai'");

        importCopyAndCompareSource(backupDir);
    }

    @Test
    public void testCopyOfSSTableWithoutFilterKeepsSource() throws Throwable
    {
        File backupDir = prepareIndexedBackup();
        onlyFile(backupDir, "-Filter.db").delete();

        importCopyAndCompareSource(backupDir);
    }

    @Test
    public void testCopyWithIndexFilesOfUnknownVersion() throws Throwable
    {
        File backupDir = prepareIndexedBackup();
        File known = onlyFile(backupDir, "+GroupMeta.db");
        known.move(new File(backupDir, known.name().replaceFirst("SAI\\+..\\+", "SAI+zz+")));
        Map<String, String> files = contents(backupDir);

        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        assertTrue(importSSTables(SSTableImporter.Options.options(backupDir.toString()).copyData(true).build(), 10).isEmpty());
        assertEquals(files, contents(backupDir));
        Descriptor imported = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next().descriptor;
        assertEquals(0, imported.directory.tryList(f -> f.name().contains("SAI")).length);
        assertEquals(TOCComponent.loadTOC(imported, false), TOCComponent.loadTOC(imported));
    }

    @Test
    public void testFailureToChangeMetadataOfCopy() throws Throwable
    {
        File backupDir = prepareIndexedBackup();
        Descriptor source = Descriptor.fromFile(onlyFile(backupDir, "-Data.db"));
        source.getMetadataSerializer().mutateLevel(source, 2);
        Map<String, String> files = contents(backupDir);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<Descriptor> copies = new ArrayList<>();
        ColumnFamilyStore mock = new MockCFS(cfs, cfs.getDirectories())
        {
            @Override
            Descriptor getUniqueDescriptorFor(Descriptor descriptor, File targetDirectory)
            {
                Descriptor copy = super.getUniqueDescriptorFor(descriptor, targetDirectory);
                // in the way of the new metadata file
                copy.tmpFileFor(Components.STATS).tryCreateDirectory();
                copies.add(copy);
                return copy;
            }
        };

        SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString()).copyData(true).resetLevel(true).build();
        assertEquals(1, new SSTableImporter(mock).importNewSSTables(options).size());
        assertEquals(files, contents(backupDir));
        assertEquals(1, copies.size());
        for (Component component : TOCComponent.loadTOC(source))
            assertFalse(component.name, copies.get(0).fileFor(component).exists());
    }

    @Test
    public void testCopyOfRepairedSSTableKeepsSource() throws Throwable
    {
        File backupDir = prepareIndexedBackup();
        Descriptor source = Descriptor.fromFile(onlyFile(backupDir, "-Data.db"));
        source.getMetadataSerializer().mutateRepairMetadata(source, 1, null, false);
        source.getMetadataSerializer().mutateLevel(source, 2);

        importCopyAndCompareSource(backupDir);
        SSTableReader imported = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        assertFalse(imported.isRepaired());
        assertEquals(0, imported.getSSTableLevel());
    }

    private void importCopyAndCompareSource(File backupDir) throws Throwable
    {
        Map<String, String> files = contents(backupDir);
        assertTrue(importSSTables(SSTableImporter.Options.options(backupDir.toString()).copyData(true).resetLevel(true).clearRepaired(true).build(), 10).isEmpty());
        assertEquals(10, execute("SELECT * FROM %s WHERE d >= 0").size());
        assertEquals(files, contents(backupDir));

        Descriptor imported = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next().descriptor;
        assertEquals(TOCComponent.loadTOC(imported, false), TOCComponent.loadTOC(imported));
    }

    private File prepareIndexedBackup() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        createIndex("CREATE INDEX ON %s (d) USING 'sai'");
        return moveNewSSTableToBackupDir();
    }

    private static File onlyFile(File directory, String suffix)
    {
        File[] files = directory.tryList(f -> f.name().endsWith(suffix));
        assertEquals(1, files.length);
        return files[0];
    }

    private static Map<String, String> contents(File directory) throws IOException
    {
        Map<String, String> contents = new TreeMap<>();
        for (File file : directory.tryList())
            contents.put(file.name(), Hex.bytesToHex(Files.readAllBytes(file.toPath())));
        return contents;
    }

    private File moveNewSSTableToBackupDir() throws Throwable
    {
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (id, d) VALUES (?, ?)", i, i);
        flush();
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        getCurrentColumnFamilyStore().clearUnsafe();
        return moveToBackupDir(sstables);
    }

    private static class MockCFS extends ColumnFamilyStore
    {
        public MockCFS(ColumnFamilyStore cfs, Directories dirs)
        {
            super(cfs.keyspace, cfs.getTableName(), Util.newSeqGen(), cfs.metadata.get(), dirs, false, false);
        }
    }

    private void createIndexAndWait(String query, String indexName)
    {
        schemaChange(query);
        waitForIndexQueryableOnFirstNode(KEYSPACE, indexName);
    }

}
