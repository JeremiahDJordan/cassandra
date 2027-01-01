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
package org.apache.cassandra.index.sai.json;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.primitives.Ints;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.disk.json.RowKeysReader;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.index.sai.disk.v10.V10RebuffererPageSource;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.filesystem.NetworkFileSystem;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Finished files can only be read through the handles of the storage provider, and not mapped, changed or opened by their paths.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class JsonIndexOnRemoteStorageTest
{
    public static class WithServer extends JsonIndexTest
    {
        @Override
        protected byte[] bytes(File file)
        {
            return super.bytes(new File(NetworkStorageProvider.fileSystem().ofHandle(file.toPath())));
        }

        /**
         * The readers of vectors keep their chunks until the index is closed.
         */
        @After
        @Override
        public void checkNoChunksAreInUse()
        {
            dropTable("DROP TABLE IF EXISTS %s");
            super.checkNoChunksAreInUse();
        }

        @Test
        public void testSearchAsksForKeysAhead() throws Exception
        {
            createTableWithIndex();
            execute("INSERT INTO %s (id, doc) VALUES ('first', '{\"n\":1}')");
            execute("INSERT INTO %s (id, doc) VALUES ('second', '{\"n\":2}')");
            flush();

            JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
            StorageReads reads = NetworkStorageProvider.fileSystem().reads;
            long before = reads.counts().getOrDefault("SAI RowKeys.db", 0L);
            StorageReads.Recording search = NetworkStorageProvider.readsOf(() -> {
                try (JsonIndexView view = group.view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
                {
                    view.askForKeys(view.segments(), List.of(new int[]{ 0, 1 }), steps -> {});
                    Awaitility.await().until(() -> reads.counts().getOrDefault("SAI RowKeys.db", 0L) > before);
                    JsonIndexView.Segment segment = view.segments().get(0);
                    assertThat(List.of(segment.key(0), segment.key(1))).containsExactlyInAnyOrder(ByteBufferUtil.bytes("first"), ByteBufferUtil.bytes("second"));
                }
                return null;
            });
            assertThat(search.reads()).filteredOn(read -> read.kind.equals("SAI RowKeys.db")).hasSize(1);
        }

        @Test
        public void testDamagedTransferIsReadAgain() throws Exception
        {
            createTableWithIndex();
            execute("INSERT INTO %s (id, doc) VALUES ('first', '{\"n\":1}')");
            flush();

            for (String kind : new String[]{ "SAI Keys.db", "SAI RowKeys.db" })
            {
                NetworkStorageProvider.fileSystem().damageNextReadOf(kind);
                try
                {
                    StorageReads.Recording search = NetworkStorageProvider.readsOf(() -> {
                        assertRows(execute("SELECT id FROM %s WHERE expr(" + currentIndex() + ", '{\"filter\":{\"n\":1}}')"), row("first"));
                        return null;
                    });
                    assertThat(search.reads()).filteredOn(read -> read.kind.equals(kind)).hasSize(2);
                }
                finally
                {
                    NetworkStorageProvider.fileSystem().damageNextReadOf(null);
                }
            }
        }

        private void assertWaitsForKeys(String index, String expression, int rows) throws Exception
        {
            StorageReads.Recording search = NetworkStorageProvider.readsOf(() -> assertThat(execute("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 100", expression)).hasSize(rows));
            List<StorageReads.Read> keys = new ArrayList<>(search.reads());
            keys.removeIf(read -> !read.kind.equals("SAI RowKeys.db"));
            assertThat(keys).isNotEmpty();
            assertThat(StorageReads.inSequence(keys)).as(search.toString()).isLessThan(14);
        }

        /**
         * The first search after many updates looks for the rows in the SSTables, and later ones for all parts of those that match.
         */
        @Test
        public void testLookUpsOfUpdatedRows() throws Exception
        {
            checkLookUpsOfUpdatedRows(4096, 200);
        }

        /**
         * More pages are missing than a search can ask for at once.
         */
        @Test
        public void testLookUpsInLargeChunks() throws Exception
        {
            checkLookUpsOfUpdatedRows(65536, 2000);
        }

        private void checkLookUpsOfUpdatedRows(int bytesOfChunk, int bytesOfKey) throws Exception
        {
            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            int chunkBytes = storage.chunkBytes();
            storage.setChunkBytes(bytesOfChunk);
            try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_ROWS, true))
            {
                createTable("CREATE TABLE %s (id text PRIMARY KEY, a int, b int)");
                disableCompaction();
                String index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + indexClass() + "'");
                String start = "x".repeat(bytesOfKey);
                for (int i = 0; i < 4000; i++)
                {
                    execute("INSERT INTO %s (id, a) VALUES (?, ?)", start + i, i % 100);
                    if (i % 2000 == 1999)
                        flush();
                }
                for (int i = 0; i < 4000; i += 8)
                    execute("UPDATE %s SET b = 1 WHERE id = ?", start + i);
                // reads overlap only if they take some time
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 3, TimeUnit.MILLISECONDS);
                assertWaitsForKeys(index, "{\"filter\": {\"a\": 8, \"b\": 1}}", 20);
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
                flush();
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 3, TimeUnit.MILLISECONDS);
                // these rows are looked up before the sort begins
                assertWaitsForKeys(index, "{\"filter\": {\"a\": {\"$lt\": 50}}, \"sort\": {\"b\": -1}}", 100);
            }
            finally
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
                storage.setChunkBytes(chunkBytes);
            }
        }

        /**
         * A sort waits for the keys of its rows together. The step limit counts each page of them once.
         */
        @Test
        public void testRowKeysOfSorts() throws Exception
        {
            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
            disableCompaction();
            String index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "'");
            String start = "x".repeat(2000);
            for (int i = 0; i < 4000; i++)
            {
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", start + i, "{\"few\": " + i % 10 + ", \"many\": " + i * 7 % 4001 + '}');
                if (i % 1000 == 999)
                    flush();
            }
            String query = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 100";
            String expression = "{\"filter\": {\"few\": 7}, \"sort\": {\"many\": -1}}";
            try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 780_000))
            {
                assertThat(executeSearch(query, expression)).hasSize(100);
            }
            ChunkCache.instance.clear();
            storage.setReadTime(NetworkFileSystem.Layer.SLOW, 3, TimeUnit.MILLISECONDS);
            try
            {
                StorageReads.Recording search = NetworkStorageProvider.readsOf(() -> assertThat(executeSearch(query, expression)).hasSize(100));
                List<StorageReads.Read> keys = new ArrayList<>(search.reads());
                keys.removeIf(read -> !read.kind.equals("SAI RowKeys.db"));
                assertThat(keys).hasSizeGreaterThan(80);
                assertThat(StorageReads.inSequence(keys)).as(search.toString()).isLessThan(50);
            }
            finally
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
            }
        }

        /**
         * The rest of a page is asked for as soon as its beginning is there.
         */
        @Test
        public void testLookUpInPageOfManyChunks() throws Exception
        {
            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            createTableWithIndex();
            Random random = new Random(1);
            Set<ByteBuffer> keys = new HashSet<>();
            for (int i = 0; i < 4; i++)
            {
                String key = random.ints(60000, 'a', 'z').collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append).toString();
                keys.add(ByteBufferUtil.bytes(key));
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"n\":1}')", key);
            }
            flush();
            JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
            try (JsonIndexView view = group.view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
            {
                ChunkCache.instance.clear();
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 3, TimeUnit.MILLISECONDS);
                ByteBuffer[] found = new ByteBuffer[keys.size()];
                StorageReads.Recording lookUps = NetworkStorageProvider.readsOf(() -> {
                    view.lookUp(found.length, i -> found[i] = view.segments().get(0).key(i), steps -> {});
                    return null;
                });
                assertThat(found).containsExactlyInAnyOrderElementsOf(keys);
                assertThat(lookUps.inSequence()).as(lookUps.toString()).isLessThan(8);
            }
            finally
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
            }
        }

        /**
         * The cache loses each page before the look-up comes to it again. After some runs it reads the page as any other reader.
         */
        @Test
        public void testLookUpWhosePagesDoNotStay() throws Exception
        {
            createTableWithIndex();
            execute("INSERT INTO %s (id, doc) VALUES ('first', '{\"n\":1}')");
            flush();
            JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
            try (JsonIndexView view = group.view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
            {
                AtomicInteger runs = new AtomicInteger();
                ByteBuffer[] key = new ByteBuffer[1];
                view.lookUp(1, i -> {
                    runs.incrementAndGet();
                    ChunkCache.instance.clear();
                    key[0] = view.segments().get(0).key(0);
                }, steps -> {});
                assertThat(key[0]).isEqualTo(ByteBufferUtil.bytes("first"));
                assertThat(runs.get()).isGreaterThan(2);
            }
        }

        /**
         * The search has asked for as much as it may, so its look-ups read one page after the other. They end with the time of the search.
         */
        @Test
        public void testLookUpsThatCanNotAsk() throws Exception
        {
            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            createTableWithIndex();
            String start = "x".repeat(2000);
            for (int i = 0; i < 600; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"n\":1}')", start + i);
            flush();
            JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
            try (JsonIndexView view = group.view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
            {
                JsonIndexView.Segment segment = view.segments().get(0);
                long[] expected = new long[600];
                for (int row = 0; row < expected.length; row++)
                    expected[row] = segment.token(row);
                ChunkCache.instance.clear();
                Path file = Files.createTempFile("others", "");
                Files.write(file, new byte[Ints.checkedCast(2 * view.prefetches().available())]);
                try (FileHandle others = new FileHandle.Builder(new File(file)).withChunkCache(ChunkCache.instance).complete())
                {
                    // not started, so that they stay
                    view.prefetches().ask(others, 0, others.dataLength());
                    assertThat(view.prefetches().available()).isLessThan(storage.chunkBytes());
                    storage.setReadTime(NetworkFileSystem.Layer.SLOW, 5, TimeUnit.MILLISECONDS);
                    long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50);
                    AtomicInteger runs = new AtomicInteger();
                    assertThatThrownBy(() -> view.lookUp(expected.length, i -> { segment.token(i); runs.incrementAndGet(); }, steps -> {
                        if (System.nanoTime() > end)
                            throw new AbortedOperationException();
                    })).isInstanceOf(AbortedOperationException.class);
                    assertThat(runs.get()).isLessThan(expected.length / 2);
                    storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
                    long[] found = new long[expected.length];
                    view.lookUp(expected.length, i -> found[i] = segment.token(i), steps -> {});
                    assertThat(found).isEqualTo(expected);
                }
                finally
                {
                    Files.delete(file);
                }
            }
            finally
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
            }
        }

        /**
         * A merge reads its files from their start to their end, in large parts that don't go into the chunk cache.
         */
        @Test
        public void testReadsOfMerge() throws Exception
        {
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
            disableCompaction();
            String index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
            for (int i = 0; i < 20_000; i++)
            {
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "the key of document " + i, "{\"n\": " + i + ", \"title\": \"red shoe" + i + "\"}");
                if (i % 10_000 == 9999)
                    flush();
            }
            Map<String, Long> expected = new HashMap<>();
            long bytesOfKeys = 0;
            for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            {
                for (File file : sstable.descriptor.directory.tryList())
                {
                    String kind = NetworkFileSystem.kindOf(file.name());
                    if (!file.name().startsWith(sstable.descriptor.filenamePart()) || kind == null || !kind.startsWith("SAI "))
                        continue;
                    expected.merge(kind, 1 + file.length() / V10RebuffererPageSource.SCAN_BUFFER_BYTES, Long::sum);
                    bytesOfKeys += kind.equals("SAI Keys.db") ? file.length() : 0;
                }
            }
            StorageReads.Recording merge = NetworkStorageProvider.readsOf(() -> {
                compact();
                return null;
            });
            Map<String, Integer> reads = merge.countBy(read -> read.kind);
            for (String kind : List.of("SAI Keys.db", "SAI RowKeys.db"))
                assertThat(reads.get(kind)).as("%s, %s", kind, expected).isBetween(1, expected.get(kind).intValue());
            assertThat(merge.loadedBytes()).isLessThan(bytesOfKeys / 2);
            assertThat(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"n\": 19999}}')")).hasSize(1);
            assertThat(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"title\": {\"$match\": \"shoe7\"}}}')")).hasSize(1);
        }

        /**
         * A merge compares what it reads with the checksums, and reads it again if that is damaged.
         */
        @Test
        public void testDamagedReadOfMerge() throws Exception
        {
            int[] reads = new int[2];
            for (boolean isDamaged : new boolean[]{ false, true })
            {
                createTable("CREATE TABLE %s (id int PRIMARY KEY, doc text)");
                disableCompaction();
                String index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + '\'');
                for (int i = 0; i < 2000; i++)
                {
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", i, "{\"n\": " + i + '}');
                    if (i % 1000 == 999)
                        flush();
                }
                NetworkStorageProvider.fileSystem().damageNextReadOf(isDamaged ? "SAI Keys.db" : null);
                try
                {
                    StorageReads.Recording merge = NetworkStorageProvider.readsOf(() -> {
                        compact();
                        return null;
                    });
                    reads[isDamaged ? 1 : 0] = merge.countBy(read -> read.kind).get("SAI Keys.db");
                }
                finally
                {
                    NetworkStorageProvider.fileSystem().damageNextReadOf(null);
                }
                assertThat(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"n\": {\"$gte\": 0}}}')")).hasSize(2000);
            }
            assertThat(reads[1]).isEqualTo(reads[0] + 1);
        }

        /**
         * The index of each SSTable is opened with a read, and a start doesn't make them one after the other.
         */
        @Test
        public void testOpeningOfManySSTables() throws Exception
        {
            int sstables = 40;
            createTable("CREATE TABLE %s (id int PRIMARY KEY, doc text)");
            disableCompaction();
            String index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + '\'');
            for (int i = 0; i < sstables; i++)
            {
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"n\": 1}')", i);
                flush();
            }
            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            storage.setReadTime(NetworkFileSystem.Layer.SLOW, 5, TimeUnit.MILLISECONDS);
            try
            {
                StorageReads.Recording start = NetworkStorageProvider.readsOf(() -> {
                    ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
                    return null;
                });
                List<StorageReads.Read> reads = new ArrayList<>(start.reads());
                reads.removeIf(read -> !read.kind.equals("SAI JsonMeta.db"));
                assertThat(reads.size()).isGreaterThanOrEqualTo(sstables);
                assertThat(StorageReads.inSequence(reads)).as("%s", start).isLessThan(sstables);
            }
            finally
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
            }
            assertThat(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"n\": 1}}')")).hasSize(sstables);
        }

        /**
         * Each request takes about as long as a read.
         */
        @Test
        public void testSearchesAskForNoFile() throws Exception
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, doc text)");
            disableCompaction();
            String index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title', 'pattern_paths': 'sku'}");
            for (int i = 0; i < 2000; i++)
            {
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", i, "{\"price\": " + i % 700 + ", \"sku\": \"a" + i + "\", \"title\": \"red shoe" + i % 90 + "\"}");
                if (i % 1000 == 999)
                    flush();
            }
            String[] expressions = { "{\"filter\": {\"price\": 7}}", "{\"filter\": {\"price\": {\"$lt\": 70}}, \"sort\": {\"price\": 1}}", "{\"filter\": {\"sku\": {\"$like\": \"%%19%%\"}}}",
                                     "{\"sort\": {\"title\": \"shoe7\"}}", "{\"filter\": {\"title\": {\"$match\": \"shoe7\"}}, \"sort\": {\"price\": 1}}" };
            JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
            try (JsonIndexView view = group.view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
            {
                StorageReads.Recording opening = NetworkStorageProvider.readsOf(() -> {
                    try (SegmentReader segment = new SegmentReader(view.segments().get(0).segment.files); RowKeysReader keys = new RowKeysReader(segment))
                    {
                        assertThat(keys.rowCount()).isEqualTo(1000);
                    }
                    return null;
                });
                // of the file that has the lengths of the others
                assertThat(opening.requests(StorageReads.Request.LENGTH)).as("%s", opening).isEqualTo(1);
                assertThat(opening.requests(StorageReads.Request.EXISTS)).as("%s", opening).isZero();
            }
            // each of them for the first time, too
            for (int round = 0; round < 2; round++)
            {
                for (String expression : expressions)
                {
                    StorageReads.Recording reads = NetworkStorageProvider.readsOf(() -> {
                        UntypedResultSet found = executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT 100");
                        assertThat(found.size()).as(expression).isPositive();
                        return null;
                    });
                    assertThat(reads.reads()).as(expression).isNotEmpty();
                    for (StorageReads.Request request : StorageReads.Request.values())
                        assertThat(reads.requests(request)).as("%s of a file for %s, %s", request, expression, reads).isZero();
                }
            }
        }
    }
}
