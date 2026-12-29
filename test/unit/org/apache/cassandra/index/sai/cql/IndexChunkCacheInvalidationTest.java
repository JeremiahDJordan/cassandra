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

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;
import org.junit.runners.model.RunnerBuilder;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.FileHandle;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_STORAGE_PROVIDER;
import static org.apache.cassandra.config.CassandraRelevantProperties.IMMUTABLE_SAI_COMPONENTS;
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
            try (WithProperties properties = new WithProperties())
            {
                properties.set(IMMUTABLE_SAI_COMPONENTS, true);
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
