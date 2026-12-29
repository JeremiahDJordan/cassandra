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

package org.apache.cassandra.index.sai.cql;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;
import org.junit.runners.model.RunnerBuilder;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.FileUtils;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_STORAGE_PROVIDER;
import static org.apache.cassandra.config.CassandraRelevantProperties.IMMUTABLE_SAI_COMPONENTS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Index files whose name was used before, with a storage provider that reads them through the chunk cache.
 */
@RunWith(IndexChunkCacheInvalidationTest.Runner.class)
public class IndexChunkCacheInvalidationTest
{
    /** Sets the provider before the first class of the server is loaded. */
    public static class Runner extends Suite
    {
        public Runner(Class<?> outer, RunnerBuilder builder) throws Throwable
        {
            super(builder, withProvider(outer), new Class<?>[]{ WithChunkCache.class });
        }

        private static Class<?> withProvider(Class<?> outer)
        {
            CUSTOM_STORAGE_PROVIDER.setString(ChunkCacheStorageProvider.class.getName());
            return outer;
        }
    }

    public static class ChunkCacheStorageProvider extends StorageProvider.DefaultProvider
    {
        @Override
        public FileHandle.Builder fileHandleBuilderFor(IndexComponent.ForRead component)
        {
            return new FileHandle.Builder(component.file()).withChunkCache(ChunkCache.instance);
        }
    }

    public static class WithChunkCache extends SAITester
    {
        @Rule
        public final TemporaryFolder tempFolder = new TemporaryFolder();

        @Before
        public void checkProvider()
        {
            assertTrue(StorageProvider.instance instanceof ChunkCacheStorageProvider);
            assertNotNull(ChunkCache.instance);
        }

        @Test
        public void testNumericIndexOfOtherColumn()
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, b int)");
            execute("INSERT INTO %s (k, a, b) VALUES (0, 10, 20)");
            execute("INSERT INTO %s (k, a, b) VALUES (1, 20, 10)");
            flush();

            createNamedIndex("a");
            assertRows(execute("SELECT k FROM %s WHERE a = 10"), row(0));
            replaceIndex("b");
            assertRows(execute("SELECT k FROM %s WHERE b = 10"), row(1));
        }

        @Test
        public void testVectorIndexOfOtherColumn()
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a vector<float, 3>, b vector<float, 3>)");
            execute("INSERT INTO %s (k, a, b) VALUES (0, [1, 0, 0], [0, 1, 0])");
            execute("INSERT INTO %s (k, a, b) VALUES (1, [0, 1, 0], [0, 0, 1])");
            execute("INSERT INTO %s (k, a, b) VALUES (2, [0, 0, 1], [1, 0, 0])");
            flush();

            createNamedIndex("a");
            assertRows(execute("SELECT k FROM %s ORDER BY a ANN OF [1, 0, 0] LIMIT 1"), row(0));
            replaceIndex("b");
            assertRows(execute("SELECT k FROM %s ORDER BY b ANN OF [1, 0, 0] LIMIT 1"), row(2));
        }

        @Test
        public void testLargerFiles()
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a text, b text)");
            for (int k = 0; k < 10; k++)
                execute("INSERT INTO %s (k, a, b) VALUES (?, 'a', ?)", k, "b".repeat(30) + k);
            flush();

            createNamedIndex("a");
            assertRowCount(execute("SELECT k FROM %s WHERE a = 'a'"), 10);
            replaceIndex("b");
            assertRows(execute("SELECT k FROM %s WHERE b = ?", "b".repeat(30) + 5), row(5));
        }

        @Test
        public void testImmutableComponents()
        {
            try (WithProperties properties = new WithProperties().set(IMMUTABLE_SAI_COMPONENTS, true))
            {
                testNumericIndexOfOtherColumn();
            }
        }

        /**
         * A build reads what it wrote for a segment before it adds the next one to the same file.
         */
        @Test
        public void testBuildOfSeveralSegments()
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a int)");
            for (int k = 0; k < 100; k++)
                execute("INSERT INTO %s (k, a) VALUES (?, ?)", k, k);
            flush();

            SegmentBuilder.updateLastValidSegmentRowId(10);
            createNamedIndex("a");
            for (int k = 0; k < 100; k++)
                assertRows(execute("SELECT k FROM %s WHERE a = ?", k), row(k));
        }

        /**
         * The cache forgets the files of an sstable when they are deleted.
         */
        @Test
        public void testFilesOfDeletedSSTables()
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a int)");
            disableCompaction();
            createNamedIndex("a");
            for (int k = 0; k < 10; k++)
            {
                execute("INSERT INTO %s (k, a) VALUES (?, ?)", k, k);
                flush();
                assertRows(execute("SELECT k FROM %s WHERE a = ?", k), row(k));
            }
            Set<File> files = filesOfIndexes();
            assertThat(files).hasSizeGreaterThanOrEqualTo(10);
            compact();
            assertRows(execute("SELECT k FROM %s WHERE a = 5"), row(5));

            LifecycleTransaction.waitForDeletions();
            assertThat(files).noneMatch(File::exists);
            assertThat(filesOfIndexes()).isNotEmpty().doesNotContainAnyElementsOf(files);
        }

        /**
         * The cache forgets the files of a dropped index that Apache Cassandra has written.
         */
        @Test
        public void testFilesOfDroppedApacheIndex() throws Exception
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text, n int, v vector<float, 3>, x int)");
            disableCompaction();
            createIndex("CREATE INDEX skinny_n ON %s(n) USING 'sai'");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            FileUtils.copySSTablesAndIndexes(cfs.getDirectories().getDirectoryForNewSSTables().toJavaIOFile(), "apache-aa/skinny");
            cfs.loadNewSSTables();
            execute("SELECT pk FROM %s WHERE n = 1");

            assertThat(filesOfIndexes()).anyMatch(file -> file.name().contains("SAI+aa+skinny_n"));
            dropIndex("DROP INDEX %s.skinny_n");
            waitForAssert(() -> assertThat(filesOfIndexes()).noneMatch(file -> file.name().contains("SAI+aa+skinny_n")));
        }

        /**
         * Importing twice from the same directory with same-named sstables of different content accepts the second
         * sstable and returns its rows from index queries.
         */
        @Test
        public void testImportSameNamedSSTables() throws Throwable
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a int)");
            disableCompaction();
            createNamedIndex("a");

            execute("INSERT INTO %s (k, a) VALUES (0, 10)");
            flush();
            File firstStaged = new File(tempFolder.newFolder("first"));
            String prefix = stageSingleSSTable(firstStaged, null);
            truncate(false);

            for (int k = 1; k <= 20; k++)
                execute("INSERT INTO %s (k, a) VALUES (?, ?)", k, (k + 1) * 10);
            flush();
            File secondStaged = new File(tempFolder.newFolder("second"));
            stageSingleSSTable(secondStaged, prefix);
            truncate(false);
            LifecycleTransaction.waitForDeletions();

            assertEmpty(execute("SELECT k FROM %s"));

            File importDir = newImportDir("import-move");
            replaceDirectoryContents(firstStaged, importDir);
            assertThat(importSSTables(importDir, true, false, true)).isEmpty();
            assertRows(execute("SELECT k FROM %s WHERE a = 10"), row(0));

            replaceDirectoryContents(secondStaged, importDir);
            assertThat(importSSTables(importDir, true, false, true)).isEmpty();
            assertRows(execute("SELECT k FROM %s WHERE a = 10"), row(0));
            assertRows(execute("SELECT k FROM %s WHERE a = 160"), row(15));
            assertRows(execute("SELECT k FROM %s WHERE a = 210"), row(20));

            truncate(false);
            LifecycleTransaction.waitForDeletions();

            File copyImportDir = newImportDir("import-copy");
            replaceDirectoryContents(firstStaged, copyImportDir);
            assertThat(importSSTables(copyImportDir, true, true, true)).isEmpty();
            assertRows(execute("SELECT k FROM %s WHERE a = 10"), row(0));

            replaceDirectoryContents(secondStaged, copyImportDir);
            assertThat(importSSTables(copyImportDir, true, true, true)).isEmpty();
            assertRows(execute("SELECT k FROM %s WHERE a = 10"), row(0));
            assertRows(execute("SELECT k FROM %s WHERE a = 160"), row(15));
            assertRows(execute("SELECT k FROM %s WHERE a = 210"), row(20));
        }

        /**
         * A damaged index file of the same name and length as a previously imported one is refused during verification.
         */
        @Test
        public void testImportDamagedIndexOfSameLength() throws Throwable
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a int)");
            disableCompaction();
            createNamedIndex("a");

            for (int k = 0; k < 20; k++)
                execute("INSERT INTO %s (k, a) VALUES (?, ?)", k, k * 10);
            flush();
            File staged = new File(tempFolder.newFolder("staged"));
            stageSingleSSTable(staged, null);
            truncate(false);
            LifecycleTransaction.waitForDeletions();

            File importDir = newImportDir("import-damaged");
            replaceDirectoryContents(staged, importDir);
            assertThat(importSSTables(importDir, true, false, true)).isEmpty();
            assertRows(execute("SELECT k FROM %s WHERE a = 50"), row(5));
            int liveAfterFirst = getCurrentColumnFamilyStore().getLiveSSTables().size();

            // Same-named files of the same length, with a corrupted byte in the payload of an index file
            replaceDirectoryContents(staged, importDir);
            corruptLargestIndexFile(importDir);
            assertThat(importSSTables(importDir, true, false, false)).containsExactly(importDir.path());
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(liveAfterFirst);
            assertThat(filesIn(importDir)).isEmpty();
        }

        /**
         * Failing the missing-index check doesn't stop a later import of good same-named sstables from the same
         * directory, and leaves no source files in the cache.
         */
        @Test
        public void testImportAfterFailedMissingIndexCheck() throws Throwable
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a int)");
            disableCompaction();

            execute("INSERT INTO %s (k, a) VALUES (0, 10)");
            flush();
            File withoutIndexes = new File(tempFolder.newFolder("without-indexes"));
            String prefix = stageSingleSSTable(withoutIndexes, null);
            truncate(false);
            LifecycleTransaction.waitForDeletions();

            createNamedIndex("a");
            for (int k = 1; k <= 20; k++)
                execute("INSERT INTO %s (k, a) VALUES (?, ?)", k, k * 10);
            flush();
            File withIndexes = new File(tempFolder.newFolder("with-indexes"));
            stageSingleSSTable(withIndexes, prefix);
            truncate(false);
            LifecycleTransaction.waitForDeletions();

            File importDir = newImportDir("import-missing-index");
            replaceDirectoryContents(withoutIndexes, importDir);
            assertThat(importSSTables(importDir, true, false, true, true)).containsExactly(importDir.path());

            replaceDirectoryContents(withIndexes, importDir);
            assertThat(importSSTables(importDir, true, false, true, true)).isEmpty();
            assertRows(execute("SELECT k FROM %s WHERE a = 150"), row(15));
            assertThat(filesIn(importDir)).isEmpty();

            File failedDir = newImportDir("import-missing-index-failed");
            replaceDirectoryContents(withoutIndexes, failedDir);
            assertThat(importSSTables(failedDir, true, false, true, true)).containsExactly(failedDir.path());
            assertThat(filesIn(failedDir)).isEmpty();
        }

        /**
         * The cache knows no file of the source directory after an import.
         */
        @Test
        public void testFilesOfImportedSSTables() throws Throwable
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a int)");
            disableCompaction();
            createNamedIndex("a");

            for (int k = 0; k < 20; k++)
                execute("INSERT INTO %s (k, a) VALUES (?, ?)", k, k * 10);
            flush();
            File staged = new File(tempFolder.newFolder("staged"));
            stageSingleSSTable(staged, null);
            truncate(false);
            LifecycleTransaction.waitForDeletions();

            File moveDir = newImportDir("import-move");
            replaceDirectoryContents(staged, moveDir);
            assertThat(importSSTables(moveDir, true, false, true)).isEmpty();
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
            assertThat(filesIn(moveDir)).isEmpty();

            File copyDir = newImportDir("import-copy");
            replaceDirectoryContents(staged, copyDir);
            assertThat(importSSTables(copyDir, true, true, true)).isEmpty();
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(2);
            assertThat(filesIn(copyDir)).isEmpty();

            File noVerifyDir = newImportDir("import-noverify");
            replaceDirectoryContents(staged, noVerifyDir);
            assertThat(importSSTables(noVerifyDir, false, false, true)).isEmpty();
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(3);
            assertThat(filesIn(noVerifyDir)).isEmpty();
        }

        private File newImportDir(String name) throws IOException
        {
            File tableDir = getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables();
            return new File(tempFolder.newFolder(name, tableDir.parent().name(), tableDir.name()));
        }

        private String stageSingleSSTable(File destination, String targetPrefix) throws IOException
        {
            Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
            assertThat(sstables).hasSize(1);
            SSTableReader sstable = sstables.iterator().next();
            String sourcePrefix = sstable.descriptor.filenamePart();
            String prefix = targetPrefix == null ? sourcePrefix : targetPrefix;
            for (File file : sstable.descriptor.directory.tryList())
            {
                if (file.name().startsWith(sourcePrefix + '-'))
                {
                    String targetName = prefix + file.name().substring(sourcePrefix.length());
                    Files.copy(file.toPath(), destination.toPath().resolve(targetName), StandardCopyOption.REPLACE_EXISTING);
                }
            }
            return prefix;
        }

        private static void replaceDirectoryContents(File source, File destination) throws IOException
        {
            for (File file : destination.tryList())
                file.deleteIfExists();
            for (File file : source.tryList())
                Files.copy(file.toPath(), destination.toPath().resolve(file.name()), StandardCopyOption.REPLACE_EXISTING);
        }

        private static void corruptLargestIndexFile(File directory) throws IOException
        {
            File target = null;
            for (File file : directory.tryList())
            {
                if (file.name().contains("SAI") && (target == null || file.length() > target.length()))
                    target = file;
            }
            assertNotNull(target);
            assertThat(target.length()).isGreaterThan(32L);
            try (FileChannel channel = FileChannel.open(target.toPath(), StandardOpenOption.READ, StandardOpenOption.WRITE))
            {
                long offset = target.length() / 2;
                ByteBuffer buf = ByteBuffer.allocate(1);
                assertThat(channel.read(buf, offset)).isEqualTo(1);
                buf.put(0, (byte) (buf.get(0) ^ 0xFF));
                buf.flip();
                assertThat(channel.write(buf, offset)).isEqualTo(1);
            }
        }

        private List<String> importSSTables(File importDir, boolean verifySSTables, boolean copyData, boolean validateIndexChecksum)
        {
            return importSSTables(importDir, verifySSTables, copyData, false, validateIndexChecksum);
        }

        private List<String> importSSTables(File importDir, boolean verifySSTables, boolean copyData, boolean failOnMissingIndex, boolean validateIndexChecksum)
        {
            return getCurrentColumnFamilyStore().importNewSSTables(Collections.singleton(importDir.path()),
                                                                   false, false, verifySSTables, false,
                                                                   true, false, copyData, failOnMissingIndex, validateIndexChecksum);
        }

        private static Set<File> filesIn(File directory)
        {
            Path dir = directory.toPath().toAbsolutePath().normalize();
            return ChunkCache.instance.files().stream()
                                      .filter(file -> file.toPath().toAbsolutePath().normalize().startsWith(dir))
                                      .collect(Collectors.toSet());
        }

        private Set<File> filesOfIndexes()
        {
            return ChunkCache.instance.files().stream()
                                      .filter(file -> file.path().contains(currentTable()) && file.name().contains("SAI"))
                                      .collect(Collectors.toSet());
        }

        private void createNamedIndex(String column)
        {
            createIndex("CREATE CUSTOM INDEX same_name ON %s(" + column + ") USING 'StorageAttachedIndex'");
        }

        private void replaceIndex(String column)
        {
            dropIndex("DROP INDEX %s.same_name");
            createNamedIndex(column);
        }
    }
}
