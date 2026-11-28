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
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.apache.commons.lang3.StringUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cache.RowCacheKey;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.SSTableAddingNotification;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.db.ColumnFamilyStore.FlushReason.UNIT_TESTS;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * @see org.apache.cassandra.tools.nodetool.Import
 */
public class ImportTest extends CQLTester
{
    @BeforeClass
    public static void setupClass() throws Throwable
    {
        startJMXServer();
    }

    @Override
    public void afterTest() throws Throwable
    {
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
    public void basicImportByCopyingTest() throws Throwable
    {
        File backupDir = prepareBasicImporting();
        // copy is true - so importing will be done by copying
        importSSTables(SSTableImporter.Options.options(backupDir.toString()).copyData(true).build(), 10);
        // files are left there as they were just copied
        assertNotEquals(0, countFiles(backupDir));
    }

    @Test
    public void testImportRefusesWhatApacheCassandra40CannotReadInCassandra4Mode() throws Throwable
    {
        createTable("create table %s (id int primary key, d int)");
        execute("insert into %s (id, d) values (1, 1)");
        try (WithProperties properties = new WithProperties(SSTableFormat.FORMAT_DEFAULT_PROP, SSTableFormat.Type.BIG.name))
        {
            flush();
        }
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        Descriptor descriptor = sstables.iterator().next().descriptor;
        assertEquals(SSTableFormat.Type.BIG, descriptor.formatType);
        getCurrentColumnFamilyStore().clearUnsafe();
        File backupDir = moveToBackupDir(sstables);

        // a big sstable with a CRC32C digest
        File digest = new File(backupDir, descriptor.fileFor(Component.DIGEST).name());
        Files.move(digest.toPath(), new File(backupDir, descriptor.fileFor(Component.DIGEST_CRC32C).name()).toPath());
        Path toc = new File(backupDir, descriptor.fileFor(Component.TOC).name()).toPath();
        Files.write(toc, Files.readAllLines(toc).stream()
                              .map(line -> line.equals(Component.DIGEST.name) ? Component.DIGEST_CRC32C.name : line)
                              .collect(Collectors.toList()));

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_4);
        try
        {
            List<String> failedDirectories = importSSTables(SSTableImporter.Options.options(backupDir.toString()).build(), 0);
            assertEquals(Collections.singletonList(backupDir.toString()), failedDirectories);
            assertNotEquals(0, countFiles(backupDir));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        }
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
        FutureTask<Void> task = new FutureTask<>(() -> refresh.accept(cfs), null);
        Thread thread = new Thread(task);
        INotificationConsumer consumer = (notification, sender) -> {
            if (!(notification instanceof SSTableAddingNotification))
                return;

            cfs.invalidateLocalRangesAndDiskBoundaries();
            thread.start();
            FBUtilities.waitOnFuture(task, Duration.ofMinutes(1));
        };
        cfs.getTracker().subscribe(consumer);
        try
        {
            assertTrue(cfs.importNewSSTables(Collections.singleton(backupDir.toString()), false, false, false, false, false, false, false).isEmpty());
        }
        finally
        {
            cfs.getTracker().unsubscribe(consumer);
            thread.join(TimeUnit.MINUTES.toMillis(1));
        }
        assertTrue(task.isDone());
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


    @Test
    @Deprecated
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
        backupdir = moveToBackupDir(sstables, KEYSPACE, currentTable());

        options = SSTableImporter.Options.options(backupdir.toString()).clearRepaired(true).build();
        importer.importNewSSTables(options);
        sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        assertEquals(1, sstables.size());
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            assertFalse(sstable.isRepaired());
    }

    private File moveToBackupDir(Set<SSTableReader> sstables) throws IOException
    {
        SSTableReader sst = sstables.iterator().next();
        return moveToBackupDir(sstables, sst.descriptor.directory.parent().name(), sst.descriptor.directory.name());
    }

    private File moveToBackupDir(Set<SSTableReader> sstables, String ksdir, String tabledir) throws IOException
    {
        Path temp = Files.createTempDirectory("importtest");
        Path backupdir = createDirectories(temp.toString(), ksdir, tabledir);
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
        return new File(backupdir);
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
        TokenMetadata metadata = StorageService.instance.getTokenMetadata();
        metadata.updateNormalTokens(BootStrapper.getRandomTokens(metadata, 10), FBUtilities.getBroadcastAddressAndPort());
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

        Directories dirs = new Directories(getCurrentColumnFamilyStore().metadata(), Lists.newArrayList(new Directories.DataDirectory(new File("/tmp/1")),
                                                                                                        new Directories.DataDirectory(new File("/tmp/2")),
                                                                                                        new Directories.DataDirectory(new File("/tmp/3"))));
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

        File filenameToCorrupt = sstableToCorrupt.descriptor.fileFor(Component.STATS);
        try (RandomAccessFile file = new RandomAccessFile(filenameToCorrupt.toJavaIOFile(), "rw"))
        {
            file.seek(0);
            file.writeBytes(StringUtils.repeat('z', 2));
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
        assertThat(result.getStderr()).contains("Some directories failed to import, check server logs for details:");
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
    public void testImportAgainAfterMissingIndexFile() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        createIndex("CREATE CUSTOM INDEX ON %s(d) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (id, d) VALUES (?, ?)", i, i);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        File dataDir = cfs.getLiveSSTables().iterator().next().descriptor.directory;
        Path backupDir = createDirectories(Files.createTempDirectory("importtest").toString(), dataDir.parent().name(), dataDir.name());
        Path indexFile = null;
        for (File file : dataDir.tryList())
        {
            if (!file.isFile())
                continue;
            Path copy = Files.copy(file.toPath(), backupDir.resolve(file.name()));
            if (file.name().contains("SAI") && file.name().endsWith("Meta.db") && !file.name().contains("Group"))
                indexFile = copy;
        }
        cfs.truncateBlocking();

        SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString()).copyData(true).verifySSTables(true).build();
        Path elsewhere = Files.createTempDirectory("importtest").resolve("index");
        Files.move(indexFile, elsewhere);
        assertEquals(Collections.singletonList(backupDir.toString()), new SSTableImporter(cfs).importNewSSTables(options));

        Files.move(elsewhere, indexFile);
        assertTrue(new SSTableImporter(cfs).importNewSSTables(options).isEmpty());
        assertRows(execute("SELECT id FROM %s WHERE d = 5"), row(5));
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

        TokenMetadata tmd = StorageService.instance.getTokenMetadata();

        tmd.updateNormalTokens(BootStrapper.getRandomTokens(tmd, 15), InetAddressAndPort.getByName("127.0.0.1"));
        tmd.updateNormalTokens(BootStrapper.getRandomTokens(tmd, 15), InetAddressAndPort.getByName("127.0.0.2"));
        tmd.updateNormalTokens(BootStrapper.getRandomTokens(tmd, 15), InetAddressAndPort.getByName("127.0.0.3"));


        File backupdir = moveToBackupDir(sstables, KEYSPACE, currentTable());
        try
        {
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
        finally
        {
            tmd.clearUnsafe();
        }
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

        TokenMetadata tmd = StorageService.instance.getTokenMetadata();

        tmd.updateNormalTokens(BootStrapper.getRandomTokens(tmd, 5), InetAddressAndPort.getByName("127.0.0.1"));
        tmd.updateNormalTokens(BootStrapper.getRandomTokens(tmd, 5), InetAddressAndPort.getByName("127.0.0.2"));
        tmd.updateNormalTokens(BootStrapper.getRandomTokens(tmd, 5), InetAddressAndPort.getByName("127.0.0.3"));


        File backupdir = moveToBackupDir(sstables);
        try
        {
            SSTableImporter.Options options = SSTableImporter.Options.options(backupdir.toString())
                                                                                     .verifySSTables(true)
                                                                                     .verifyTokens(true)
                                                                                     .extendedVerify(true).build();
            SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
            List<String> failedDirectories = importer.importNewSSTables(options);
            assertEquals(Collections.singletonList(backupdir.toString()), failedDirectories);
        }
        finally
        {
            tmd.clearUnsafe();
        }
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

        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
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
        File filenameToCorrupt = sstableToCorrupt.descriptor.fileFor(Component.STATS);
        try (RandomAccessFile file = new RandomAccessFile(filenameToCorrupt.toJavaIOFile(), "rw"))
        {
            file.seek(0);
            file.writeBytes(StringUtils.repeat('z', 2));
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
            assertTrue(sstable.descriptor.fileFor(Component.DATA).exists());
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

    @Test
    public void testRefreshOtherPartitioner() throws Throwable
    {
        File indexDir = createIndexSSTable();

        createTable("CREATE TABLE %s (id int, c int, PRIMARY KEY (id, c))");
        copyFiles(indexDir, getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables().toPath());
        assertThatThrownBy(() -> getCurrentColumnFamilyStore().loadNewSSTables()).hasStackTraceContaining("is not the partitioner");
        assertEmpty(execute("SELECT * FROM %s"));
    }

    /**
     * An sstable with another partitioner than the table, here one of a legacy index, isn't imported.
     */
    private void testImportOtherPartitioner(boolean verify) throws Throwable
    {
        File indexDir = createIndexSSTable();
        Path source = createDirectories(Files.createTempDirectory("importtest").toString(), "ks", "t");
        copyFiles(indexDir, source);

        createTable("CREATE TABLE %s (id int, c int, PRIMARY KEY (id, c))");
        SSTableImporter.Options options = SSTableImporter.Options.options(source.toString()).verifySSTables(verify).verifyTokens(verify).build();
        List<String> failedDirectories = new SSTableImporter(getCurrentColumnFamilyStore()).importNewSSTables(options);
        assertEquals(Collections.singletonList(source.toString()), failedDirectories);
        assertEmpty(execute("SELECT * FROM %s"));
    }

    private File createIndexSSTable() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        createIndex("CREATE INDEX ON %s (d)");
        execute("INSERT INTO %s (id, d) VALUES (0, 0)");
        flush();
        ColumnFamilyStore indexCfs = getCurrentColumnFamilyStore().indexManager.getAllIndexColumnFamilyStores().iterator().next();
        return indexCfs.getLiveSSTables().iterator().next().descriptor.directory;
    }

    private static void copyFiles(File from, Path to) throws IOException
    {
        for (File file : from.tryList())
            Files.copy(file.toPath(), to.resolve(file.toPath().getFileName()));
    }

    /**
     * The data directories of tables and indexes can't be imported, but snapshots can.
     */
    @Test
    public void testImportFromDataDirectory() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        createIndex("CREATE INDEX ON %s (d)");
        execute("INSERT INTO %s (id, d) VALUES (0, 0)");
        flush();
        ColumnFamilyStore source = getCurrentColumnFamilyStore();
        SSTableReader sstable = source.getLiveSSTables().iterator().next();
        SSTableReader indexSSTable = source.indexManager.getAllIndexColumnFamilyStores().iterator().next().getLiveSSTables().iterator().next();
        source.snapshot("import");
        Path link = Files.createTempDirectory("importtest").resolve("link");
        Files.createSymbolicLink(link, sstable.descriptor.directory.toPath());

        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        String ownDirectory = getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables().toString();
        for (String directory : new String[]{ sstable.descriptor.directory.toString(), link.toString(), indexSSTable.descriptor.directory.toString(), ownDirectory })
        {
            SSTableImporter.Options options = SSTableImporter.Options.options(directory).build();
            assertThatThrownBy(() -> importer.importNewSSTables(options)).hasMessageContaining("it is the data directory of");
        }
        assertTrue(new File(sstable.getFilename()).exists());
        assertTrue(new File(indexSSTable.getFilename()).exists());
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

                ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(KEYSPACE, unquotedTableName);
                cfs.forceBlockingFlush(UNIT_TESTS);

                Set<SSTableReader> sstables = cfs.getLiveSSTables();
                cfs.clearUnsafe();

                File backupDir = moveToBackupDir(sstables);

                assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, table)).size());

                // copy is true - so importing will be done by copying

                SSTableImporter importer = new SSTableImporter(cfs);
                SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString()).copyData(true).build();
                List<String> failedDirectories = importer.importNewSSTables(options);
                assertTrue(failedDirectories.isEmpty());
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

            ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(KEYSPACE, table);
            cfs.forceBlockingFlush(UNIT_TESTS);

            Set<SSTableReader> sstables = cfs.getLiveSSTables();
            cfs.clearUnsafe();

            File backupDir = moveToBackupDir(sstables, "randomdir1", "randomdir2");
            Descriptor source = Descriptor.fromFilename(backupDir.tryList()[0]);
            assertEquals("randomdir1", source.ksname);
            assertEquals("randomdir2", source.cfname);

            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, table)).size());

            SSTableImporter importer = new SSTableImporter(cfs);
            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString()).copyData(true).build();
            List<String> failedDirectories = importer.importNewSSTables(options);
            assertTrue(failedDirectories.isEmpty());
            assertEquals(10, execute(String.format("select * from %s.%s", KEYSPACE, table)).size());

            // files are left there as they were just copied
            assertNotEquals(0, countFiles(backupDir));
        }
        finally
        {
            execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, table));
        }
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
            args.add("-cd");

        args.add(cfs.keyspace.getName());
        args.add(cfs.getTableName());
        args.addAll(options.srcPaths);

        return  ToolRunner.invokeNodetool(args.toArray(new String[0]));
    }

    private static class MockCFS extends ColumnFamilyStore
    {
        public MockCFS(ColumnFamilyStore cfs, Directories dirs)
        {
            super(cfs.keyspace, cfs.getTableName(), Util.newSeqGen(), cfs.metadata, dirs, false, false, true);
        }
    }
}
