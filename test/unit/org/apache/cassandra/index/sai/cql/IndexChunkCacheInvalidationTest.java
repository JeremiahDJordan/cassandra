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

import java.util.Set;
import java.util.stream.Collectors;

import org.junit.Before;
import org.junit.Test;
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
