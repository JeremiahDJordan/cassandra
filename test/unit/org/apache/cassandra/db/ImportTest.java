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
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Uninterruptibles;
import org.apache.commons.lang3.StringUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cache.RowCacheKey;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.v1.SSTableIndexWriter;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.TOCComponent;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;
import org.assertj.core.api.Assertions;

import static org.apache.lucene.codecs.CodecUtil.FOOTER_MAGIC;
import static org.apache.lucene.codecs.CodecUtil.writeBEInt;
import static org.apache.lucene.codecs.CodecUtil.writeBELong;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ImportTest extends CQLTester
{
    @After
    public void afterTest()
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
        Assert.assertNotEquals(0, countFiles(backupDir));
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
        SSTableImporter importer = new SSTableImporter(getCurrentColumnFamilyStore());
        List<String> failedDirectories = importer.importNewSSTables(options);
        assertEquals(Collections.singletonList(backupdir.toString()), failedDirectories);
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

        TokenMetadata tmd = StorageService.instance.getTokenMetadata();

        tmd.updateNormalTokens(BootStrapper.getRandomTokens(tmd, 15), InetAddressAndPort.getByName("127.0.0.1"));
        tmd.updateNormalTokens(BootStrapper.getRandomTokens(tmd, 15), InetAddressAndPort.getByName("127.0.0.2"));
        tmd.updateNormalTokens(BootStrapper.getRandomTokens(tmd, 15), InetAddressAndPort.getByName("127.0.0.3"));


        File backupdir = moveToBackupDir(sstables);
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

                ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, unquotedTableName);

                Util.flush(cfs);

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
                Assert.assertNotEquals(0, countFiles(backupDir));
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

            SSTableImporter importer = new SSTableImporter(cfs);
            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString()).copyData(true).build();
            List<String> failedDirectories = importer.importNewSSTables(options);
            assertTrue(failedDirectories.isEmpty());
            assertEquals(10, execute(String.format("select * from %s.%s", KEYSPACE, table)).size());

            // files are left there as they were just copied
            Assert.assertNotEquals(0, countFiles(backupDir));
        }
        finally
        {
            execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, table));
        }
    }

    @Test
    public void mustNotFailOnBuiltSAIIndexesWhenRequiredTest() throws Throwable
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

            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_test")).size());

            SSTableImporter importer = new SSTableImporter(cfs);
            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString())
                                                                     .copyData(true)
                                                                     .failOnMissingIndex(true)
                                                                     .build();
            assertTrue(importer.importNewSSTables(options).isEmpty());
            assertEquals(10, execute(String.format("SELECT * FROM %s.%s WHERE d >= 0", KEYSPACE, "sai_test")).size());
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

            SSTableImporter importer = new SSTableImporter(cfs);
            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString())
                                                                     .copyData(true)
                                                                     // this does not mean anything
                                                                     // because our table does not have any SAI index
                                                                     .failOnMissingIndex(true)
                                                                     .build();
            assertTrue(importer.importNewSSTables(options).isEmpty());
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
            createIndexAndWait(String.format("CREATE INDEX idx1 ON %s.%s (d) USING 'sai'", KEYSPACE, "sai_test"),  "idx1");

            SSTableImporter importer = new SSTableImporter(cfs);
            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString())
                                                                     .copyData(true)
                                                                     .failOnMissingIndex(true)
                                                                     .build();
            assertFalse(importer.importNewSSTables(options).isEmpty());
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

    @Test
    public void skipIndexChecksumOnSAITest() throws Throwable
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

            File[] dataFiles = backupDir.list(f -> f.name().endsWith('-' + BigFormat.Components.DATA.type.repr));

            Descriptor descriptor = Descriptor.fromFile(dataFiles[0]);
            IndexDescriptor indexDescriptor = IndexDescriptor.empty(descriptor);
            IndexContext indexContext = SAITester.createIndexContext("idx1", UTF8Type.instance);

            // corrupt one of index files
            IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
            try (IndexOutputWriter output = components.addOrGet(components.completionMarkerComponent()).openOutput())
            {
                SAICodecUtils.writeHeader(output);
                output.writeByte((byte) 0);
                // taken from SAICodecUtils#writeFooter
                writeBEInt(output, FOOTER_MAGIC);
                writeBEInt(output, 0);
                writeBELong(output, 123); // some garbage checksum value to prove the point
            }

            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_test")).size());

            SSTableImporter importer = new SSTableImporter(cfs);
            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString())
                                                                     .copyData(true)
                                                                     .failOnMissingIndex(true)
                                                                     .validateIndexChecksum(false)
                                                                     .build();

            // even with corrupted column completion marker (wrong checksum), it will import
            assertTrue(importer.importNewSSTables(options).isEmpty());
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
            createIndexAndWait(String.format("CREATE INDEX idx1 ON %s.%s (d) USING 'sai'", KEYSPACE, "sai_test"), "idx1");

            // no data in indexed column = empty index
            for (int i = 0; i < 10; i++)
                execute(String.format("INSERT INTO %s.%s (id) values (?)", KEYSPACE, "sai_test"), i);

            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, "sai_test");
            Util.flush(cfs);

            Set<SSTableReader> sstables = cfs.getLiveSSTables();
            cfs.clearUnsafe();

            File backupDir = moveToBackupDir(sstables);

            assertEquals(0, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_test")).size());

            SSTableImporter importer = new SSTableImporter(cfs);
            SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString())
                                                                     .copyData(true)
                                                                     .failOnMissingIndex(true)
                                                                     .validateIndexChecksum(true)
                                                                     .build();
            assertTrue(importer.importNewSSTables(options).isEmpty());
            assertEquals(10, execute(String.format("SELECT * FROM %s.%s", KEYSPACE, "sai_test")).size());
        }
        finally
        {
            execute(String.format("DROP TABLE IF EXISTS %s.%s", KEYSPACE, "sai_test"));
        }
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
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        createIndex("CREATE INDEX ON %s (d) USING 'sai'");
        File backupDir = moveNewSSTableToBackupDir();
        breakIndexChecksum(backupDir, "+KDTree.db");

        assertTrue(importSSTables(SSTableImporter.Options.options(backupDir.toString()).verifySSTables(true).validateIndexChecksum(false).build(), 10).isEmpty());
        assertEquals(10, execute("SELECT * FROM %s WHERE d >= 0").size());
    }

    @Test
    public void testVerifiedImportWithDamagedIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        createIndex("CREATE INDEX ON %s (d) USING 'sai'");
        File backupDir = moveNewSSTableToBackupDir();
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
            createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
            createIndex("CREATE INDEX ON %s (d) USING 'sai'");
            File backupDir = moveNewSSTableToBackupDir();
            breakIndexChecksum(backupDir, component);

            assertFalse(importSSTables(SSTableImporter.Options.options(backupDir.toString()).verifySSTables(true).validateIndexChecksum(false).build(), 0).isEmpty());
        }
    }

    @Test
    public void testRequiredIndexFilesAreMissingInSecondImport() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        createIndex("CREATE INDEX ON %s (d) USING 'sai'");
        File backupDir = moveNewSSTableToBackupDir();
        breakIndexChecksum(backupDir, "+KDTree.db");
        SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString()).verifySSTables(true).failOnMissingIndex(true).build();

        assertFalse(importSSTables(options, 0).isEmpty());
        for (File file : backupDir.tryList(f -> f.name().contains("SAI")))
            file.delete();
        assertFalse(importSSTables(options, 0).isEmpty());
    }

    @Test
    public void testVerifiedImportWithVersionThatCannotHoldVectors() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int, v vector<float, 2>)");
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
        createIndex("CREATE INDEX ON %s (v) USING 'sai'");
        Map<String, String> files = contents(backupDir);

        assertFalse(importSSTables(SSTableImporter.Options.options(backupDir.toString()).verifySSTables(true).build(), 0).isEmpty());
        assertEquals(files, contents(backupDir));
    }

    private static void breakIndexChecksum(File directory, String component) throws IOException
    {
        File[] files = directory.tryList(f -> f.name().endsWith(component));
        assertEquals(1, files.length);
        byte[] bytes = Files.readAllBytes(files[0].toPath());
        bytes[bytes.length - 1] ^= 1;
        Files.write(files[0].toPath(), bytes);
    }

    private static final AtomicInteger builds = new AtomicInteger();

    /**
     * @return true for the first build of an index, the others go on after it has failed
     */
    public static boolean isFirstBuild()
    {
        if (builds.getAndIncrement() == 0)
            return true;
        Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
        return false;
    }

    @Test
    public void testRefreshAfterFailedIndexBuild() throws Throwable
    {
        testRefreshAfterFailedIndexBuild(StorageAttachedIndexBuilder.class, "completeSSTable");
    }

    /**
     * The files that all indexes of the SSTable share are complete, and those of its index aren't.
     */
    @Test
    public void testRefreshAfterIndexBuildFailedLate() throws Throwable
    {
        testRefreshAfterFailedIndexBuild(SSTableIndexWriter.class, "complete");
    }

    private void testRefreshAfterFailedIndexBuild(Class<?> failingClass, String failingMethod) throws Throwable
    {
        for (boolean isCopy : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
            List<File> backupDirs = new ArrayList<>();
            for (int i = 0; i < 3; i++)
                backupDirs.add(moveNewSSTableToBackupDir(10 * i));
            String index = createIndex("CREATE INDEX ON %s (d) USING 'sai'");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

            builds.set(0);
            Injections.inject(Injections.newCustom("fail_first_build")
                                        .add(InvokePointBuilder.newInvokePoint().onClass(failingClass).onMethod(failingMethod))
                                        .add(ActionBuilder.newActionBuilder()
                                                          .conditions().when(Expression.expr(ImportTest.class.getName()).method("isFirstBuild").args())
                                                          .actions().doThrow(RuntimeException.class, Expression.quote("Injected failure!")))
                                        .build());
            try
            {
                String table = KEYSPACE + ' ' + currentTable();
                assertFailedImport(backupDirs, isCopy, "nodetool refresh " + table + " adds them, and then nodetool rebuild_index " + table + ' ' + index + ' ');
            }
            finally
            {
                Injections.deleteAll();
            }
            for (StorageAttachedIndex attached : StorageAttachedIndexGroup.getIndexGroup(cfs).getIndexes())
                assertEquals(0, attached.getIndexContext().getView().getIndexes().size());
            assertEquals(0, StorageAttachedIndexGroup.getIndexGroup(cfs).openIndexFiles());

            cfs.loadNewSSTables();
            assertEquals(3, cfs.getLiveSSTables().size());
            cfs.indexManager.rebuildIndexesBlocking(Set.of(index));
            assertEquals(30, execute("SELECT * FROM %s").size());
            assertEquals(30, execute("SELECT * FROM %s WHERE d >= 0").size());
            assertEquals(30, execute("SELECT * FROM %s ORDER BY d LIMIT 100").size());

            // opens the files as a start does
            cfs.clearUnsafe();
            cfs.loadNewSSTables();
            assertEquals(3, cfs.getLiveSSTables().size());
            for (SSTableReader sstable : cfs.getLiveSSTables())
            {
                for (StorageAttachedIndex attached : StorageAttachedIndexGroup.getIndexGroup(cfs).getIndexes())
                    assertTrue(IndexDescriptor.isIndexBuildCompleteOnDisk(sstable, attached.getIndexContext()));
            }
        }
    }

    public static boolean isDataFile(File file)
    {
        return file.name().endsWith("-Data.db");
    }

    @Test
    public void testMoveThatFailsBeforeTheDataFileIsUndone() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
        createIndex("CREATE INDEX ON %s (d) USING 'sai'");
        File backupDir = moveNewSSTableToBackupDir();
        Map<String, String> files = contents(backupDir);
        SSTableImporter.Options options = SSTableImporter.Options.options(backupDir.toString()).build();

        Injections.inject(Injections.newCustom("fail_move_of_data")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(File.class).onMethod("move"))
                                    .add(ActionBuilder.newActionBuilder()
                                                      .conditions().when(Expression.expr(ImportTest.class.getName()).method("isDataFile").args(Expression.THIS))
                                                      .actions().doThrow(RuntimeException.class, Expression.quote("Injected failure!")))
                                    .build());
        try
        {
            assertFalse(importSSTables(options, 0).isEmpty());
        }
        finally
        {
            Injections.deleteAll();
        }
        assertNoFilesInDataDirectories();
        assertEquals(files, contents(backupDir));
        assertTrue(importSSTables(options, 10).isEmpty());
    }

    private void assertNoFilesInDataDirectories()
    {
        for (File directory : getCurrentColumnFamilyStore().getDirectories().getCFDirectories())
            assertEquals(0, directory.tryList(File::isFile).length);
    }

    @Test
    public void testImportWithDamagedIndexIsUndone() throws Throwable
    {
        for (boolean isCopy : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, d int)");
            createIndex("CREATE INDEX ON %s (d) USING 'sai'");
            File damaged = moveNewSSTableToBackupDir();
            breakIndexChecksum(damaged, "+KDTree.db");
            File other = moveNewSSTableToBackupDir();
            // these are made when it is opened
            onlyFile(other, "-Filter.db").delete();
            onlyFile(other, "-TOC.txt").delete();
            Map<String, String> filesOfDamaged = contents(damaged);
            Map<String, String> filesOfOther = contents(other);

            assertFailedImport(List.of(damaged, other), isCopy, "Failed adding SSTables");
            assertNoFilesInDataDirectories();
            assertEquals(filesOfOther, contents(other));
            // without copies the check has deleted the files of the damaged index, so the same import builds it
            if (isCopy)
                assertEquals(filesOfDamaged, contents(damaged));
            else
                assertTrue(importSSTables(SSTableImporter.Options.options(damaged.toString()).build(), 10).isEmpty());
            assertTrue(importSSTables(SSTableImporter.Options.options(other.toString()).copyData(isCopy).build(), 10).isEmpty());
            assertEquals(10, execute("SELECT * FROM %s WHERE d >= 0").size());
        }
    }

    private void assertFailedImport(List<File> sources, boolean isCopy, String message) throws Throwable
    {
        Set<String> directories = sources.stream().map(File::toString).collect(Collectors.toSet());
        Assertions.assertThatThrownBy(() -> importSSTables(SSTableImporter.Options.options(directories).copyData(isCopy).build(), 0))
                  .hasMessageContaining(message);
        assertEquals(0, execute("SELECT * FROM %s").size());
        assertEquals(0, getCurrentColumnFamilyStore().getLiveSSTables().size());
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
    public void testCopyOfSSTableWithIncompleteIndexKeepsSource() throws Throwable
    {
        File backupDir = prepareIndexedBackup();
        onlyFile(backupDir, "+ColumnComplete.db").delete();

        importCopyAndCompareSource(backupDir);
    }

    @Test
    public void testCopyOfSSTableWithIncompleteSharedIndexFilesKeepsSource() throws Throwable
    {
        File backupDir = prepareIndexedBackup();
        onlyFile(backupDir, "+GroupComplete.db").delete();
        FileUtils.truncate(onlyFile(backupDir, "+GroupMeta.db"), 5);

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
        for (Component component : TOCComponent.loadTOC(Descriptor.fromFile(onlyFile(backupDir, "-Data.db"))))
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
        return moveNewSSTableToBackupDir(0);
    }

    private File moveNewSSTableToBackupDir(int firstId) throws Throwable
    {
        for (int i = firstId; i < firstId + 10; i++)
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
            super(cfs.keyspace, cfs.getTableName(), Util.newSeqGen(), cfs.metadata, dirs, false, false, true);
        }
    }

    private void createIndexAndWait(String query, String indexName)
    {
        schemaChange(query);
        waitForIndexQueryableOnFirstNode(KEYSPACE, indexName);
    }

}
