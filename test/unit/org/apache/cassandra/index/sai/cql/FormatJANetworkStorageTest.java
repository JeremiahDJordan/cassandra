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

import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.read.ListAppender;
import com.datastax.driver.core.exceptions.ReadTimeoutException;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.ComponentsBuildId;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.io.filesystem.NetworkFileSystem;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.Throwables;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies SAI format JA string, numeric, compressed, and BM25 writes, flushes, cold component reads,
 * compaction, and immutable index rebuilds under {@link NetworkStorageProvider}.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class FormatJANetworkStorageTest
{
    public static class WithServer extends SAITester
    {
        private static final Set<String> KEY_FILES = Set.of("SAI RowToToken.db", "SAI PartitionToToken.db", "SAI RowToPartition.db", "SAI PartitionToStartRow.db",
                                                            "SAI PKBlocks.db", "SAI PKBlockOffsets.db", "SAI CKBlocks.db", "SAI CKBlockOffsets.db");

        private StorageCompatibilityMode savedMode;

        @Before
        public void setupJA()
        {
            savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            SAIUtil.setCurrentVersion(Version.JA);
        }

        @After
        public void cleanupAndVerifyNoLeakedChunks()
        {
            dropTable("DROP TABLE IF EXISTS %s");
            SAIUtil.resetCurrentVersion();
            if (savedMode != null)
                DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
            ChunksInUse.assertNone();
        }

        @Test
        public void testSparseRows() throws Throwable
        {
            createTable("CREATE TABLE %s (k int, c int, n int, body text, PRIMARY KEY (k, c))");
            createIndex("CREATE INDEX ON %s (n) USING 'sai'");
            createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            execute("INSERT INTO %s (k, c, n, body) VALUES (1, 1, 5, 'red')");
            execute("INSERT INTO %s (k, c) VALUES (1, 2)");
            execute("INSERT INTO %s (k, c, n, body) VALUES (1, 3, 3, 'blue')");
            flush();
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            StorageReads.Recording reads = NetworkStorageProvider.readsOf(() -> {
                assertRows(execute("SELECT c FROM %s ORDER BY n NULLS LAST LIMIT 1"), row(3));
                return null;
            });
            assertThat(reads.reads()).noneMatch(r -> "SAI PostingLists.db".equals(r.kind));
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            assertRows(executeCheckingComponentRead("SELECT c FROM %s WHERE n IS NULL", "SAI PostingLists.db"), row(2));
            assertRows(execute("SELECT c FROM %s ORDER BY n NULLS FIRST LIMIT 2"), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT c FROM %s WHERE NOT (body : 'red')"), row(2), row(3));
        }

        @Test
        public void testStringNumericAndCompressedWritesQueriesAndCompaction() throws Throwable
        {
            createTable("CREATE TABLE %s ("
                        + "pk int, ck int, "
                        + "v_text text, v_text_lz4 text, v_text_zstd text, "
                        + "v_int int, v_int_zstd int, v_body text, "
                        + "PRIMARY KEY (pk, ck))");
            disableCompaction();

            createIndex("CREATE INDEX ON %s (v_text) USING 'sai'");
            createIndex("CREATE INDEX ON %s (v_text_lz4) USING 'sai' WITH OPTIONS = {'compression': '{\"class\": \"LZ4Compressor\"}'}");
            createIndex("CREATE INDEX ON %s (v_text_zstd) USING 'sai' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");
            createIndex("CREATE INDEX ON %s (v_int) USING 'sai'");
            createIndex("CREATE INDEX ON %s (v_int_zstd) USING 'sai' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");
            createIndex("CREATE INDEX ON %s (v_body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");

            String[] corpus = new String[]
            {
                "cassandra storage attached fast search",
                "database block compression network storage",
                "distributed query engine postings",
                "cassandra cassandra index ranking bm25 score",
                "columnar numeric range lookup trie dictionary"
            };

            for (int i = 0; i < 300; i++)
            {
                int pk = i / 10;
                int ck = i % 10;
                String url = String.format("https://tenant-%02d.example.com/proj-%02d/item-%04d", i % 5, (i / 5) % 4, i);
                int num = (i * 17) % 300;
                StringBuilder body = new StringBuilder(corpus[i % corpus.length]).append(" doc").append(i % 15);
                if (i % 5 == 3)
                {
                    int extra = i / 5;
                    for (int w = 0; w < extra; w++)
                        body.append(" pad").append(w);
                }
                execute("INSERT INTO %s (pk, ck, v_text, v_text_lz4, v_text_zstd, v_int, v_int_zstd, v_body) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        pk, ck, url, url, url, num, num, body.toString());
                if (i % 100 == 99)
                    flush();
            }

            // Add > MAX_INLINE_ROWS rows sharing one term to force a real external POSTING_LISTS read.
            int extRows = V10PostingsWriter.MAX_INLINE_ROWS + 20;
            for (int i = 0; i < extRows; i++)
            {
                execute("INSERT INTO %s (pk, ck, v_text, v_text_lz4, v_text_zstd, v_int, v_int_zstd, v_body) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        100 + (i / 10), i % 10, "external-shared-term", "external-shared-term", "external-shared-term",
                        999, 999, "cassandra external posting");
            }
            flush();

            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(4);
            assertJAComponentsPresent();

            // Cold queries must record actual JA TermsData.db and PostingLists.db reads through NetworkStorageProvider.
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            UntypedResultSet extRes = executeCheckingComponentRead("SELECT pk, ck FROM %s WHERE v_text = 'external-shared-term'",
                                                                   "SAI TermsData.db", "SAI PostingLists.db");
            assertThat(extRes.size()).isEqualTo(extRows);

            String[] unorderedQueries = new String[]
            {
                "SELECT pk, ck FROM %s WHERE v_text = 'https://tenant-02.example.com/proj-01/item-0127'",
                "SELECT pk, ck FROM %s WHERE v_text_lz4 = 'https://tenant-02.example.com/proj-01/item-0127'",
                "SELECT pk, ck FROM %s WHERE v_text_zstd = 'https://tenant-02.example.com/proj-01/item-0127'",
                "SELECT pk, ck FROM %s WHERE v_text = 'https://missing.example.com/none'",
                "SELECT pk, ck FROM %s WHERE v_text_zstd = 'https://missing.example.com/none'",
                "SELECT pk, ck FROM %s WHERE v_text >= 'https://tenant-01.example.com/' AND v_text < 'https://tenant-03.example.com/'",
                "SELECT pk, ck FROM %s WHERE v_text_zstd >= 'https://tenant-01.example.com/' AND v_text_zstd < 'https://tenant-03.example.com/'",
                "SELECT pk, ck FROM %s WHERE v_text LIKE 'https://tenant-03.example.com/%%'",
                "SELECT pk, ck FROM %s WHERE v_text_lz4 LIKE '%%proj-02%%'",
                "SELECT pk, ck FROM %s WHERE v_text_zstd LIKE '%%item-012_'",
                "SELECT pk, ck FROM %s WHERE v_text LIKE 'https://tenant-0_.example.com/proj-01/%%'",
                "SELECT pk, ck FROM %s WHERE v_int = 34",
                "SELECT pk, ck FROM %s WHERE v_int_zstd = 34",
                "SELECT pk, ck FROM %s WHERE v_int >= 20 AND v_int <= 80",
                "SELECT pk, ck FROM %s WHERE v_int_zstd >= 20 AND v_int_zstd <= 80",
                "SELECT pk, ck FROM %s WHERE v_body : 'cassandra' AND v_body : 'index'"
            };

            String[] orderedQueries = new String[]
            {
                "SELECT pk, ck FROM %s ORDER BY v_int ASC LIMIT 15",
                "SELECT pk, ck FROM %s ORDER BY v_int DESC LIMIT 15",
                "SELECT pk, ck FROM %s WHERE v_int_zstd >= 30 AND v_int_zstd <= 90 ORDER BY v_int_zstd ASC LIMIT 20",
                "SELECT pk, ck FROM %s ORDER BY v_text ASC LIMIT 15",
                "SELECT pk, ck FROM %s ORDER BY v_text_zstd DESC LIMIT 15",
                "SELECT pk, ck FROM %s WHERE v_text_zstd LIKE '%%proj-02%%' ORDER BY v_text_zstd ASC LIMIT 10",
                "SELECT pk, ck FROM %s WHERE v_text_lz4 LIKE '%%item-00__' ORDER BY v_text_lz4 DESC LIMIT 10",
                "SELECT pk, ck FROM %s ORDER BY v_body BM25 OF 'cassandra index' LIMIT 10"
            };

            List<Object[][]> unorderedExpected = new ArrayList<>(unorderedQueries.length);
            List<UntypedResultSet> unorderedResults = new ArrayList<>(unorderedQueries.length);
            for (String q : unorderedQueries)
            {
                UntypedResultSet rs = execute(q);
                unorderedResults.add(rs);
                unorderedExpected.add(getRows(rs));
            }
            assertThat(unorderedExpected.get(0)).hasDimensions(1, 2);
            assertRowsIgnoringOrder(unorderedResults.get(1), unorderedExpected.get(0));
            assertRowsIgnoringOrder(unorderedResults.get(2), unorderedExpected.get(0));
            assertThat(unorderedExpected.get(3)).isEmpty();
            assertThat(unorderedExpected.get(4)).isEmpty();
            assertRowsIgnoringOrder(unorderedResults.get(6), unorderedExpected.get(5));
            assertThat(unorderedExpected.get(7)).isNotEmpty();
            assertThat(unorderedExpected.get(8)).isNotEmpty();
            assertThat(unorderedExpected.get(9)).isNotEmpty();
            assertThat(unorderedExpected.get(10)).isNotEmpty();
            assertRowsIgnoringOrder(unorderedResults.get(12), unorderedExpected.get(11));
            assertRowsIgnoringOrder(unorderedResults.get(14), unorderedExpected.get(13));
            assertThat(unorderedExpected.get(15)).isNotEmpty();

            List<Object[][]> orderedExpected = new ArrayList<>(orderedQueries.length);
            for (String q : orderedQueries)
            {
                Object[][] rows = getRows(execute(q));
                assertThat(rows).as(q).isNotEmpty();
                orderedExpected.add(rows);
            }

            enableCompaction();
            FormatJAParityTest.compactWithMode(this, savedMode);
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
            assertJAComponentsPresent();

            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            assertThat(executeCheckingComponentRead("SELECT pk, ck FROM %s WHERE v_text_zstd = 'external-shared-term'",
                                                    "SAI TermsData.db", "SAI PostingLists.db").size())
                .isEqualTo(extRows);

            for (int i = 0; i < unorderedQueries.length; i++)
                assertRowsIgnoringOrder(execute(unorderedQueries[i]), unorderedExpected.get(i));
            for (int i = 0; i < orderedQueries.length; i++)
                assertRows(execute(orderedQueries[i]), orderedExpected.get(i));
        }

        @Test
        public void testRebuildOnRemoteStorageUsesImmutableBuildIds() throws Throwable
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, label text, score int)");
            disableCompaction();
            String labelIdx = createIndex("CREATE INDEX ON %s (label) USING 'sai' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");
            String scoreIdx = createIndex("CREATE INDEX ON %s (score) USING 'sai'");

            for (int i = 0; i < 120; i++)
            {
                execute("INSERT INTO %s (id, label, score) VALUES (?, ?, ?)", i, "grp-" + (i % 12) + "-item-" + i, i % 40);
                if (i == 59 || i == 119)
                    flush();
            }

            Map<SSTableId<?>, ComponentsBuildId> beforeLabelBuilds = capturePerIndexBuilds(labelIdx);
            Map<SSTableId<?>, ComponentsBuildId> beforeScoreBuilds = capturePerIndexBuilds(scoreIdx);
            assertThat(beforeLabelBuilds).hasSize(2);
            assertThat(beforeScoreBuilds).hasSize(2);

            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            Object[][] beforeLabel = getRows(executeCheckingComponentRead("SELECT id FROM %s WHERE label LIKE 'grp-3-%%'", "SAI TermsData.db"));
            Object[][] beforeScore = getRows(executeCheckingComponentRead("SELECT id FROM %s WHERE score >= 10 AND score <= 20", "SAI TermsData.db"));
            assertThat(beforeLabel).isNotEmpty();
            assertThat(beforeScore).isNotEmpty();

            rebuildIndexes(labelIdx, scoreIdx);
            assertJAComponentsPresent();

            Map<SSTableId<?>, ComponentsBuildId> afterLabelBuilds = capturePerIndexBuilds(labelIdx);
            Map<SSTableId<?>, ComponentsBuildId> afterScoreBuilds = capturePerIndexBuilds(scoreIdx);
            assertFreshBuildIds(beforeLabelBuilds, afterLabelBuilds);
            assertFreshBuildIds(beforeScoreBuilds, afterScoreBuilds);

            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            assertRowsIgnoringOrder(executeCheckingComponentRead("SELECT id FROM %s WHERE label LIKE 'grp-3-%%'", "SAI TermsData.db"), beforeLabel);
            assertRowsIgnoringOrder(executeCheckingComponentRead("SELECT id FROM %s WHERE score >= 10 AND score <= 20", "SAI TermsData.db"), beforeScore);
        }

        /**
         * Each segment after the first one begins with reading the footer of the one before.
         */
        @Test
        public void testSeveralSegments() throws Throwable
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, label text, score int)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s (label) USING 'sai'");
            createIndex("CREATE INDEX ON %s (score) USING 'sai'");
            for (int i = 0; i < 400; i++)
            {
                execute("INSERT INTO %s (id, label, score) VALUES (?, ?, ?)", i, "label-" + i % 40, i);
                if (i % 200 == 199)
                    flush();
            }

            SegmentBuilder.updateLastValidSegmentRowId(100L);
            try
            {
                enableCompaction();
                FormatJAParityTest.compactWithMode(this, savedMode);
            }
            finally
            {
                SegmentBuilder.updateLastValidSegmentRowId(-1L);
            }

            for (StorageAttachedIndex index : StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).getIndexes())
            {
                for (SSTableIndex sstableIndex : index.getIndexContext().getView())
                    assertThat(sstableIndex.getSegments().size()).isGreaterThan(2);
            }
            assertThat(execute("SELECT id FROM %s WHERE label = 'label-7'").size()).isEqualTo(10);
            assertThat(execute("SELECT id FROM %s WHERE label LIKE '%%-3_'").size()).isEqualTo(100);
            assertThat(execute("SELECT id FROM %s WHERE score >= 50 AND score < 350").size()).isEqualTo(300);
            assertRows(execute("SELECT id FROM %s ORDER BY score DESC LIMIT 3"), row(399), row(398), row(397));
        }

        /**
         * Each pair of terms has a long prefix of its own, so a pattern that starts with a wildcard walks a trie of many
         * pages.
         */
        @Test
        public void testBroadLikeStopsReadingAfterTimeout() throws Throwable
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, v text)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s (v) USING 'sai'");
            for (int i = 0; i < 300; i++)
                execute("INSERT INTO %s (id, v) VALUES (?, ?)", i, String.format("%03d", i / 2) + "p".repeat(3000) + i % 2 + "s".repeat(3000));
            flush();

            String query = "SELECT id FROM %s WHERE v LIKE '%%absent%%'";
            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            long readTimeout = DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MILLISECONDS);
            long rangeTimeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS);
            int all = NetworkStorageProvider.readsOf(() -> executeNet(query)).reads().size();
            try
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 50, TimeUnit.MILLISECONDS);
                DatabaseDescriptor.setReadRpcTimeout(200);
                DatabaseDescriptor.setRangeRpcTimeout(200);
                int aborted = NetworkStorageProvider.readsOf(() -> {
                    assertThatThrownBy(() -> executeNet(query)).isInstanceOf(ReadTimeoutException.class);
                    // the replica can still search after the coordinator has given up
                    waitForAssert(() -> assertThat(Stage.READ.executor().getActiveTaskCount()).isZero());
                    return null;
                }).reads().size();
                assertThat(aborted).isLessThan(all / 3);
            }
            finally
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
                DatabaseDescriptor.setReadRpcTimeout(readTimeout);
                DatabaseDescriptor.setRangeRpcTimeout(rangeTimeout);
            }
        }

        @Test
        public void testCorruptionDetectedThroughChunkCache() throws Throwable
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

            int rows = V10PostingsWriter.MAX_INLINE_ROWS + 200;
            for (int i = 0; i < rows; i++)
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, "shared_net_tok unique_" + String.format("%05d", i) + "_padding");
            flush();

            // Warm the chunk cache before corrupting storage
            assertThat(execute("SELECT pk FROM %s WHERE v : 'shared_net_tok'").size()).isEqualTo(rows);

            SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
            StorageAttachedIndex index = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).getIndexes().iterator().next();
            IndexComponents.ForRead comps = IndexDescriptor.load(sstable, Collections.singleton(index.getIndexContext()))
                                                           .perIndexComponents(index.getIndexContext());
            IndexComponent.ForRead termsComp = comps.get(IndexComponentType.TERMS_DATA);
            IndexComponent.ForRead postingsComp = comps.get(IndexComponentType.POSTING_LISTS);
            IndexComponent.ForRead checksumsComp = comps.get(IndexComponentType.PAGE_CHECKSUMS);

            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            Path termsLocal = storage.local(termsComp.file().toPath());
            Path postingsLocal = storage.local(postingsComp.file().toPath());
            Path checksumsLocal = storage.local(checksumsComp.file().toPath());

            byte[] origTerms = Files.readAllBytes(termsLocal);
            byte[] origPostings = Files.readAllBytes(postingsLocal);
            byte[] origChecksums = Files.readAllBytes(checksumsLocal);

            try
            {
                // 1. Corrupt TERMS_DATA on storage while ChunkCache is warm: full verification scan must bypass cache and fail
                byte[] badTerms = origTerms.clone();
                badTerms[64] ^= 0x55;
                Files.write(termsLocal, badTerms);
                storage.emptyFasterLayers();
                assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(termsComp, true))
                    .isInstanceOf(UncheckedIOException.class);
                if (ChunkCache.instance != null)
                    ChunkCache.instance.clear();
                assertThatThrownBy(() -> executeInternal("SELECT pk FROM %s WHERE v : 'shared_net_tok'"))
                    .satisfies(t -> assertThat(Throwables.isCausedBy(t, CorruptSSTableException.class::isInstance)).isTrue());
                Files.write(termsLocal, origTerms);

                // 2. Corrupt POSTING_LISTS on storage and verify chunk-cache read & validation fail
                byte[] badPostings = origPostings.clone();
                badPostings[64] ^= 0xAA;
                Files.write(postingsLocal, badPostings);
                storage.emptyFasterLayers();
                if (ChunkCache.instance != null)
                    ChunkCache.instance.clear();
                assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(postingsComp, true))
                    .isInstanceOf(UncheckedIOException.class);
                assertThatThrownBy(() -> executeInternal("SELECT pk FROM %s WHERE v : 'shared_net_tok'"))
                    .satisfies(t -> assertThat(Throwables.isCausedBy(t, CorruptSSTableException.class::isInstance)).isTrue());
                Files.write(postingsLocal, origPostings);

                // 3. Corrupt PAGE_CHECKSUMS on storage and verify chunk-cache read & validation fail
                byte[] badChecksums = origChecksums.clone();
                badChecksums[16] ^= 0xFF;
                Files.write(checksumsLocal, badChecksums);
                storage.emptyFasterLayers();
                if (ChunkCache.instance != null)
                    ChunkCache.instance.clear();
                assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(checksumsComp, true))
                    .isInstanceOf(UncheckedIOException.class);
                assertThatThrownBy(() -> executeInternal("SELECT pk FROM %s WHERE v : 'shared_net_tok'"))
                    .satisfies(t -> assertThat(Throwables.isCausedBy(t, CorruptSSTableException.class::isInstance)).isTrue());
            }
            finally
            {
                Files.write(termsLocal, origTerms);
                Files.write(postingsLocal, origPostings);
                Files.write(checksumsLocal, origChecksums);
                storage.emptyFasterLayers();
                if (ChunkCache.instance != null)
                    ChunkCache.instance.clear();
            }
        }

        /**
         * The pages of a whole key are read by three steps of a table with clustering columns and by two of another.
         */
        @Test
        public void testPagesOfKeyAreLoadedTogether() throws Throwable
        {
            testPagesOfKeyAreLoadedTogether("k, c", 3);
            testPagesOfKeyAreLoadedTogether("k", 2);
        }

        private void testPagesOfKeyAreLoadedTogether(String key, int steps) throws Throwable
        {
            int rows = 2_000;
            int rowsPerKey = key.equals("k") ? 1 : 10;
            createTable("CREATE TABLE %s (k bigint, c bigint, v int, w int, body text, PRIMARY KEY (" + key + "))");
            disableCompaction();
            createIndex("CREATE INDEX ON %s (v) USING 'sai'");
            createIndex("CREATE INDEX ON %s (w) USING 'sai'");
            createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            for (int i = 0; i < rows; i++)
                execute("INSERT INTO %s (k, c, v, w, body) VALUES (?, ?, ?, ?, ?)", (long) i / rowsPerKey, (long) i, i, i, "word" + i);
            flush();

            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            // much longer than a thread takes to start a read
            storage.setReadTime(NetworkFileSystem.Layer.SLOW, 100, TimeUnit.MILLISECONDS);
            try
            {
                for (int i : new int[]{ 0, rows / 2, rows - 1 })
                {
                    Object[] row = row((long) i / rowsPerKey, (long) i);
                    assertStepsOfKeys(steps, "SELECT k, c FROM %s WHERE v = " + i, row);
                }
                Object[] row = row((long) 777 / rowsPerKey, 777L);
                // looks up the start of the token range first
                assertStepsOfKeys(steps + 1, "SELECT k, c FROM %s WHERE v = 777 OR w = 777", row);
                assertStepsOfKeys(steps, "SELECT k, c FROM %s WHERE v >= 777 ORDER BY v LIMIT 1", row);
                assertStepsOfKeys(steps, "SELECT k, c FROM %s ORDER BY body BM25 OF 'word777' LIMIT 1", row);

                assertEndsWhileKeysAreLoaded("SELECT k, c FROM %s WHERE v >= 0", rows);
            }
            finally
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
            }
        }

        /**
         * The query times out during its first read of a key file, as the other files are in the cache.
         *
         * @return the key files that it reads, in this order
         */
        private List<String> assertEndsWhileKeysAreLoaded(String query, int rows) throws Throwable
        {
            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
            assertThat(execute(query).size()).isEqualTo(rows);
            for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            {
                for (IndexComponent component : IndexDescriptor.load(sstable, Collections.emptySet()).perSSTableComponents().all())
                    ChunkCache.instance.invalidateFileNow(component.file());
            }

            long rangeTimeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS);
            long timeout = 2_000;
            List<String> reads = Collections.synchronizedList(new ArrayList<>());
            DatabaseDescriptor.setRangeRpcTimeout(timeout);
            storage.failReadsWhen((kind, bytes) -> {
                if (KEY_FILES.contains(kind))
                {
                    boolean isFirst = reads.isEmpty();
                    reads.add(kind);
                    if (isFirst)
                        Uninterruptibles.sleepUninterruptibly(timeout, TimeUnit.MILLISECONDS);
                }
                return false;
            });
            try
            {
                assertThatThrownBy(() -> executeNet(query)).isInstanceOf(ReadTimeoutException.class);
                // that no chunk is still in use is checked after each test
                waitForAssert(() -> assertThat(Stage.READ.executor().getActiveTaskCount()).isZero());
                assertThat(reads).isNotEmpty();
                return reads;
            }
            finally
            {
                storage.failReadsWhen(null);
                DatabaseDescriptor.setRangeRpcTimeout(rangeTimeout);
            }
        }

        /**
         * The keys of all rows that a ranked search returns take as many steps as one.
         */
        @Test
        public void testKeysOfBestRowsAreLoadedTogether() throws Throwable
        {
            testKeysOfBestRowsAreLoadedTogether("k, c", 3);
            // the last step is left out
            assertThat(assertEndsWhileKeysAreLoaded("SELECT k, c FROM %s ORDER BY v LIMIT 10", 10)).doesNotContain("SAI PKBlocks.db");
            testKeysOfBestRowsAreLoadedTogether("k", 2);
        }

        private void testKeysOfBestRowsAreLoadedTogether(String key, int steps) throws Throwable
        {
            int rows = 2_000;
            int limit = 10;
            int rowsPerKey = key.equals("k") ? 1 : 10;
            createTable("CREATE TABLE %s (k bigint, c bigint, v int, body text, title text, PRIMARY KEY (" + key + "))");
            disableCompaction();
            createIndex("CREATE INDEX ON %s (v) USING 'sai'");
            createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE INDEX ON %s (title) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            Object[][] first = new Object[limit][];
            for (int sstable = 0; sstable < 2; sstable++)
            {
                for (int i = sstable; i < rows; i += 2)
                {
                    // the best rows are far from each other, in both SSTables
                    int place = i % 201 == 7 ? i / 201 : limit + i;
                    String body = place < limit ? "word ".repeat(2 * limit - place) : "word and some others";
                    String title = place < limit ? "word word" : "word and some others";
                    if (place < limit)
                        first[place] = row((long) i / rowsPerKey, (long) i);
                    execute("INSERT INTO %s (k, c, v, body, title) VALUES (?, ?, ?, ?, ?)", (long) i / rowsPerKey, (long) i, place, body, title);
                }
                flush();
            }

            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            storage.setReadTime(NetworkFileSystem.Layer.SLOW, 100, TimeUnit.MILLISECONDS);
            try
            {
                assertStepsOfKeys(steps, "SELECT k, c FROM %s ORDER BY v LIMIT " + limit, first);
                assertStepsOfKeys(steps, "SELECT k, c FROM %s ORDER BY body BM25 OF 'word' LIMIT " + limit, first);

                // rows with equal scores are in the order of their tokens, whose pages the merge reads first, one after the other:
                // for each SSTable those of two files, or two of one file without clustering columns
                Arrays.sort(first, Comparator.comparing(row -> Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes((long) row[0]))));
                assertStepsOfKeys(6, "SELECT k, c FROM %s ORDER BY title BM25 OF 'word' LIMIT " + limit, first);
            }
            finally
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
            }
        }

        /**
         * The rows that replace stale ones are loaded together, too.
         */
        @Test
        public void testStaleAndRepeatedRowsAmongBestRows() throws Throwable
        {
            testStaleAndRepeatedRowsAmongBestRows("k, c", 3);
            testStaleAndRepeatedRowsAmongBestRows("k", 2);
        }

        private void testStaleAndRepeatedRowsAmongBestRows(String key, int steps) throws Throwable
        {
            int rows = 10_000;
            int limit = 10;
            int rowsPerKey = key.equals("k") ? 1 : 10;
            createTable("CREATE TABLE %s (k bigint, c bigint, v int, body text, PRIMARY KEY (" + key + "))");
            disableCompaction();
            createIndex("CREATE INDEX ON %s (v) USING 'sai'");
            createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            // in another order than that of the keys
            long[] rowOfValue = new long[rows];
            for (int i = 0; i < rows; i++)
            {
                int value = (int) (i * 7L % rows);
                rowOfValue[value] = i;
                insert(i, rowsPerKey, value);
            }
            flush();

            for (int value : new int[]{ 0, 1, 4, 6 })
                execute("DELETE FROM %s WHERE k = ?" + (rowsPerKey == 1 ? "" : " AND c = " + rowOfValue[value]), rowOfValue[value] / rowsPerKey);
            insert(rowOfValue[8], rowsPerKey, rows);
            flush();
            int[] best = { 2, 3, 5, 7, 9, 10, 11, 12, 13, 14 };
            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            storage.setReadTime(NetworkFileSystem.Layer.SLOW, 100, TimeUnit.MILLISECONDS);
            try
            {
                assertStepsOfKeys(2 * steps, "SELECT k, c FROM %s ORDER BY v LIMIT " + limit, bestRows(rowOfValue, rowsPerKey, best));
            }
            finally
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
            }
            assertBestRows(rowOfValue, rowsPerKey, limit, best);

            // the same row with an equal score in another SSTable, next to one of its partition
            for (long row : new long[]{ rowOfValue[2], rowOfValue[2] ^ 1, rowOfValue[5] })
                insert(row, rowsPerKey, (int) (row * 7 % rows));
            flush();
            assertBestRows(rowOfValue, rowsPerKey, limit, best);
        }

        private void insert(long row, int rowsPerKey, int value) throws Throwable
        {
            execute("INSERT INTO %s (k, c, v, body) VALUES (?, ?, ?, ?)", row / rowsPerKey, row, value, "word ".repeat(Math.max(1, 30 - value)));
        }

        private void assertBestRows(long[] rowOfValue, int rowsPerKey, int limit, int... values) throws Throwable
        {
            Object[][] rows = bestRows(rowOfValue, rowsPerKey, values);
            assertRows(execute("SELECT k, c FROM %s ORDER BY v LIMIT " + limit), rows);
            assertRows(execute("SELECT k, c FROM %s ORDER BY body BM25 OF 'word' LIMIT " + limit), rows);
        }

        private static Object[][] bestRows(long[] rowOfValue, int rowsPerKey, int... values)
        {
            Object[][] rows = new Object[values.length][];
            for (int i = 0; i < rows.length; i++)
                rows[i] = row(rowOfValue[values[i]] / rowsPerKey, rowOfValue[values[i]]);
            return rows;
        }

        private void assertStepsOfKeys(int steps, String query, Object[]... rows) throws Throwable
        {
            StorageReads.Recording reads = NetworkStorageProvider.readsOf(() -> {
                assertRows(execute(query), rows);
                return null;
            });
            List<StorageReads.Read> ofKeys = new ArrayList<>();
            for (StorageReads.Read read : reads.reads())
            {
                if (KEY_FILES.contains(read.kind))
                    ofKeys.add(read);
            }
            assertThat(StorageReads.inSequence(ofKeys)).as("%s: %s", query, reads).isBetween(1, steps);
        }

        @Test
        public void testDamagedKeysAndDocLengths() throws Throwable
        {
            createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c))");
            disableCompaction();
            createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            for (int i = 0; i < 300; i++)
                execute("INSERT INTO %s (k, c, body) VALUES (?, ?, ?)", i / 10, i % 10, "word ".repeat(1 + i % 5));
            flush();

            SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
            StorageAttachedIndex index = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).getIndexes().iterator().next();
            IndexDescriptor descriptor = IndexDescriptor.load(sstable, Collections.singleton(index.getIndexContext()));
            for (IndexComponent.ForRead component : List.of(descriptor.perSSTableComponents().get(IndexComponentType.CLUSTERING_KEY_BLOCKS),
                                                            descriptor.perIndexComponents(index.getIndexContext()).get(IndexComponentType.DOC_LENGTHS)))
            {
                String query = component.componentType() == IndexComponentType.DOC_LENGTHS
                               ? "SELECT k, c FROM %s ORDER BY body BM25 OF 'word' LIMIT 3"
                               : "SELECT k, c FROM %s WHERE body : 'word'";
                NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
                StorageReads.Recording reads = NetworkStorageProvider.readsOf(() -> executeNet(query));
                String kind = NetworkFileSystem.kindOf(component.file().name());
                assertThat(reads.reads()).anyMatch(r -> kind.equals(r.kind));
                // in memory since the index was opened
                assertThat(reads.reads()).noneMatch(r -> "SAI GroupPageChecksums.db".equals(r.kind));

                Path file = storage.local(component.file().toPath());
                byte[] bytes = Files.readAllBytes(file);
                byte[] damaged = bytes.clone();
                damaged[bytes.length / 2] ^= 0x01;
                ListAppender<ILoggingEvent> appender = new ListAppender<>();
                Logger logger = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
                appender.start();
                logger.addAppender(appender);
                try
                {
                    Files.write(file, damaged);
                    storage.emptyFasterLayers();
                    ChunkCache.instance.clear();
                    assertThatThrownBy(() -> executeNet(query)).hasMessageNotContaining("SAI+").hasMessageNotContaining(".db");
                    assertThat(appender.list).anyMatch(event -> event.getThrowableProxy() != null
                                                                && ThrowableProxyUtil.asString(event.getThrowableProxy()).contains(component.file().name()));
                }
                finally
                {
                    logger.detachAppender(appender);
                    Files.write(file, bytes);
                    storage.emptyFasterLayers();
                    ChunkCache.instance.clear();
                }
                assertThat(executeNet(query).all()).isNotEmpty();
            }
        }

        private Map<SSTableId<?>, ComponentsBuildId> capturePerIndexBuilds(String indexName)
        {
            Map<SSTableId<?>, ComponentsBuildId> result = new HashMap<>();
            for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            {
                ComponentsBuildId buildId = SSTableIndexComponentsState.of(sstable).perIndexBuild(indexName);
                assertThat(buildId).isNotNull();
                assertThat(buildId.version()).isEqualTo(Version.JA);
                result.put(sstable.descriptor.id, buildId);
            }
            return result;
        }

        private static void assertFreshBuildIds(Map<SSTableId<?>, ComponentsBuildId> before,
                                                Map<SSTableId<?>, ComponentsBuildId> after)
        {
            assertThat(after.keySet()).isEqualTo(before.keySet());
            for (Map.Entry<SSTableId<?>, ComponentsBuildId> entry : before.entrySet())
            {
                ComponentsBuildId prev = entry.getValue();
                ComponentsBuildId next = after.get(entry.getKey());
                assertThat(next.version()).isEqualTo(Version.JA);
                assertThat(next.generation()).as("Rebuild must advance immutable build generation for %s", entry.getKey())
                                             .isGreaterThan(prev.generation());
            }
        }

        private UntypedResultSet executeCheckingComponentRead(String query, String... expectedKinds) throws Exception
        {
            UntypedResultSet[] holder = new UntypedResultSet[1];
            StorageReads.Recording reads = NetworkStorageProvider.readsOf(() -> {
                holder[0] = execute(query);
                return null;
            });
            assertThat(reads.loadedBytes()).as("loaded bytes for %s", query).isPositive();
            for (String kind : expectedKinds)
            {
                assertThat(reads.reads().stream().anyMatch(r -> kind.equals(r.kind)))
                    .as("Expected remote read of %s for query: %s (observed: %s)", kind, query, reads.reads())
                    .isTrue();
            }
            return holder[0];
        }

        private void assertJAComponentsPresent()
        {
            boolean sawJATerms = false;
            boolean sawJAPostings = false;
            boolean sawJAChecksums = false;
            for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            {
                for (Component component : sstable.components())
                {
                    if (!component.name.startsWith("SAI+ja+"))
                        continue;
                    if (component.name.endsWith("TermsData.db"))
                        sawJATerms = true;
                    else if (component.name.endsWith("PostingLists.db"))
                        sawJAPostings = true;
                    else if (component.name.endsWith("PageChecksums.db"))
                        sawJAChecksums = true;
                }
            }
            assertThat(sawJATerms).isTrue();
            assertThat(sawJAPostings).isTrue();
            assertThat(sawJAChecksums).isTrue();
        }
    }
}
