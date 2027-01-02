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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.Util;
import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.filesystem.NetworkFileSystem;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PrefetchPoolUsage;
import org.apache.cassandra.io.util.Prefetches;

import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link FormatJALikeParityTest} on index files that are read through the chunk cache.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class FormatJALikeParityNetworkStorageTest
{
    public static class WithServer extends FormatJALikeParityTest
    {
        @Test
        public void testLikeContainsAvoidsFullDictionaryScanDuringPlanningAndDroppedExecution() throws Throwable
        {
            SAIUtil.setCurrentVersion(Version.JA);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, title text)");
            createIndex("CREATE CUSTOM INDEX tag_idx ON %s(tag) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX title_idx ON %s(title) USING 'StorageAttachedIndex'");

            String pad = "p".repeat(120);
            for (int i = 0; i < 2400; i++)
            {
                String tag = (i < 5) ? "rare_tag" : "tag_" + (i % 40);
                String title = (i % 4 == 0)
                               ? String.format("entry_%05d_commonword_%s", i, pad)
                               : String.format("entry_%05d_other_%s", i, pad);
                execute("INSERT INTO %s (pk, tag, title) VALUES (?, ?, ?)", i, tag, title);
            }
            flush();

            // Measure full dictionary TermsData reads for a single-predicate LIKE scan as a baseline.
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            StorageReads.Recording fullScanReads = NetworkStorageProvider.readsOf(() -> {
                execute("SELECT pk FROM %s WHERE title LIKE '%%commonword%%' " +
                        "WITH optimizer_options = {'use_term_statistics': 'false'}");
                return null;
            });
            long fullTermsBytes = termsBytes(fullScanReads);
            assertThat(fullTermsBytes).isGreaterThan(20L * PageAware.PAGE_SIZE);

            // Planning a single-leaf prefixless LIKE query must perform zero TermsData reads.
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            ReadCommand singleCmd = parseReadCommand("SELECT pk FROM %s WHERE title LIKE '%%commonword%%' LIMIT 20 " +
                                                     "WITH optimizer_options = {'use_term_statistics': 'false'}");
            StorageAttachedIndexQueryPlan queryPlan = (StorageAttachedIndexQueryPlan) singleCmd.indexQueryPlan();
            assertThat(queryPlan).isNotNull();
            StorageReads.Recording planOnlyReads = NetworkStorageProvider.readsOf(() -> {
                StorageAttachedIndexSearcher searcher = queryPlan.searcherFor(singleCmd);
                try
                {
                    assertThat(searcher.buildPlan()).isNotNull();
                }
                finally
                {
                    searcher.abort();
                }
                return null;
            });
            long planOnlyTermsReads = planOnlyReads.reads().stream()
                                                   .filter(r -> "SAI TermsData.db".equals(r.kind))
                                                   .count();
            assertThat(planOnlyTermsReads).isZero();

            // Multi-predicate query with a selective sibling samples only a few blocks during planning,
            // drops title_idx, and reads far less of TermsData than a full dictionary scan.
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            StorageReads.Recording selectiveReads = NetworkStorageProvider.readsOf(() -> {
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE tag = 'rare_tag' AND title LIKE '%%commonword%%' LIMIT 20 " +
                                                "WITH optimizer_options = {'use_term_statistics': 'false'}"),
                                        row(0), row(4));
                return null;
            });
            assertThat(termsBytes(selectiveReads)).isLessThan(fullTermsBytes / 2);

            // With use_term_statistics=true, planning uses the histograms and does not read TermsData.
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            ReadCommand statsCmd = parseReadCommand("SELECT pk FROM %s WHERE tag = 'rare_tag' AND title LIKE '%%commonword%%' LIMIT 20 " +
                                                    "WITH optimizer_options = {'use_term_statistics': 'true'}");
            StorageAttachedIndexQueryPlan statsPlan = (StorageAttachedIndexQueryPlan) statsCmd.indexQueryPlan();
            assertThat(statsPlan).isNotNull();
            StorageReads.Recording statsPlanReads = NetworkStorageProvider.readsOf(() -> {
                StorageAttachedIndexSearcher searcher = statsPlan.searcherFor(statsCmd);
                try
                {
                    assertThat(searcher.buildPlan()).isNotNull();
                }
                finally
                {
                    searcher.abort();
                }
                return null;
            });
            long statsTermsReads = statsPlanReads.reads().stream()
                                                 .filter(r -> "SAI TermsData.db".equals(r.kind))
                                                 .count();
            assertThat(statsTermsReads).isZero();
        }

        private static List<StorageReads.Read> termsReads(StorageReads.Recording reads)
        {
            return reads.reads().stream().filter(read -> "SAI TermsData.db".equals(read.kind)).collect(Collectors.toList());
        }

        private static long termsBytes(StorageReads.Recording reads)
        {
            return termsReads(reads).stream().mapToLong(read -> read.bytes).sum();
        }

        /**
         * @return some of the values
         */
        private List<String> createTableWithManyBlocks(String options) throws Throwable
        {
            SAIUtil.setCurrentVersion(Version.JA);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + options);
            Random random = new Random(5);
            List<String> values = new ArrayList<>();
            for (int i = 0; i < 20000; i++)
            {
                StringBuilder value = new StringBuilder();
                for (int length = 6 + random.nextInt(4); length > 0; length--)
                    value.append((char) ('a' + random.nextInt(20)));
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, value.toString());
                if (i % 5000 == 0)
                    values.add(value.toString());
            }
            flush();
            return values;
        }

        @Test
        public void testBlocksAreLoadedTogether() throws Throwable
        {
            // with the longer chunks a block takes several pages
            for (String options : new String[]{ "", " WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}",
                                                " WITH OPTIONS = {'compression': '{\"class\": \"LZ4Compressor\", \"chunk_length_in_kb\": 16}'}" })
            {
                createTableWithManyBlocks(options);
                // these read all blocks, and no value has a z
                for (String filter : new String[]{ "v LIKE '%%zz%%'", "v LIKE '%%zz'", "v LIKE '%%ab%%z%%'" })
                    assertTermsWaits(filter, 20, 4);
                // one or two blocks for each first letter, which are known after a walk through the trie
                assertTermsWaits("v LIKE '_z%%'", 15, 6);
            }
        }

        @Test
        public void testPagesOfTrieAreLoadedTogether() throws Throwable
        {
            SAIUtil.setCurrentVersion(Version.JA);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            // the trie over the starts of the blocks is large, as it has all of the long starts
            List<Object[]> endWith99 = new ArrayList<>();
            for (int i = 0; i < 20000; i++)
            {
                if (i / 200 == 50)
                    continue;
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, String.format("a%03d%s%03d", i / 200, "e".repeat(200), i % 200));
                if (i % 100 == 99)
                    endWith99.add(row(i));
            }
            // in the last block of the strings with 049, whose starts don't match the pattern below
            execute("INSERT INTO %s (pk, v) VALUES (-1, 'a050x')");
            flush();

            // has to walk through the whole trie
            assertTermsWaits("v LIKE 'a%%_zz'", 25, 8);
            ChunkCache.instance.clear();
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE 'a%%_99'"), endWith99.toArray(new Object[0][]));
            ChunkCache.instance.clear();
            assertRows(execute("SELECT pk FROM %s WHERE v LIKE 'a_50x'"), row(-1));
        }

        @Test
        public void testOrderedWalkLoadsMoreTheLongerItIs() throws Throwable
        {
            createTableWithManyBlocks("");
            for (String order : new String[]{ " ORDER BY v ASC", " ORDER BY v DESC" })
            {
                // no value has a z, so these go on to the end, over all blocks and over those that the trie gives
                assertTermsWaits("v LIKE '%%zz%%'" + order + " LIMIT 10", 20, 8);
                assertTermsWaits("v LIKE '_z%%'" + order + " LIMIT 10", 15, 9);
                // and these find their row in the first block
                assertThat(termsBytes(readsOfSearch("v LIKE '%%a%%'" + order + " LIMIT 1"))).isLessThanOrEqualTo(4L * PageAware.PAGE_SIZE);
            }
        }

        @Test
        public void testOrderedWalkOverSeveralSteps() throws Throwable
        {
            createTableWithManyBlocks("");
            // a few rows in each block, found in all blocks and in those that the trie gives
            for (String filter : new String[]{ "v LIKE '%%ab%%'", "v LIKE '_a%%b'" })
            {
                List<String> expected = Arrays.stream(getRows(execute("SELECT v FROM %s WHERE " + filter))).map(row -> (String) row[0]).sorted().collect(Collectors.toList());
                assertThat(expected.size()).as(filter).isGreaterThan(30);
                for (String order : new String[]{ "ASC", "DESC" })
                {
                    ChunkCache.instance.clear();
                    assertThat(Arrays.stream(getRows(execute("SELECT v FROM %s WHERE " + filter + " ORDER BY v " + order + " LIMIT 1000"))).map(row -> (String) row[0]))
                        .as(filter + ' ' + order).containsExactlyElementsOf(expected);
                    Collections.reverse(expected);
                }
            }
        }

        private void assertTermsWaits(String filter, int minPages, int maxWaits) throws Throwable
        {
            ChunkCache.instance.clear();
            StorageReads.Recording reads = TermsDistributionNetworkStorageTest.WithServer.slowReadsOf(() -> execute("SELECT pk FROM %s WHERE " + filter));
            assertThat(termsBytes(reads)).as(filter).isGreaterThan((long) minPages * PageAware.PAGE_SIZE);
            assertThat(StorageReads.inSequence(termsReads(reads))).as(filter + ' ' + reads).isLessThanOrEqualTo(maxWaits);
        }

        @Test
        public void testTwoEditsReadOnlyBlocksWithSimilarStarts() throws Throwable
        {
            SAIUtil.setCurrentVersion(Version.JA);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            // enough strings with the same start that the blocks of the others aren't read along
            for (int i = 0; i < 40000; i++)
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, String.format("%s%05d", String.valueOf((char) ('a' + i % 4)).repeat(8), i));
            flush();

            long allBlocks = termsBytes(readsOfSearch("v LIKE '%%x%%y%%'"));
            assertThat(allBlocks).isGreaterThan(20L * PageAware.PAGE_SIZE);
            assertRows(execute("SELECT pk FROM %s WHERE v FUZZY 'bbbbbbbb1xxxx'~2"));
            assertThat(termsBytes(readsOfSearch("v FUZZY 'bbbbbbbb1xxxx'~2"))).isPositive().isLessThan(allBlocks / 2);
        }

        private StorageReads.Recording readsOfSearch(String filter) throws Throwable
        {
            ChunkCache.instance.clear();
            return NetworkStorageProvider.readsOf(() -> execute("SELECT pk FROM %s WHERE " + filter));
        }

        @Test
        public void testFailedAndCancelledWalks() throws Throwable
        {
            String value = createTableWithManyBlocks("").get(1);
            for (String filter : new String[]{ "v LIKE '%%" + value.substring(1, 5) + "%%'", "v LIKE '%%" + value.substring(3) + '\'', "v FUZZY '" + value + "'~1" })
            {
                String query = "SELECT pk FROM %s WHERE " + filter;
                ReadCommand command = parseReadCommand(query);
                Object[][] expected = getRows(execute(query));
                assertThat(expected).as(filter).isNotEmpty();

                // the first page can be read, and the next ones are damaged
                NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
                AtomicInteger termsReads = new AtomicInteger();
                ChunkCache.instance.clear();
                storage.failReadsWhen((read, bytes) -> "SAI TermsData.db".equals(read) && termsReads.incrementAndGet() > 1);
                try
                {
                    assertThatThrownBy(() -> Util.getAllUnfiltered(command)).as(filter)
                                                                            .hasMessageContaining("TermsData.db")
                                                                            .hasRootCauseMessage("Storage read failed");
                }
                finally
                {
                    storage.failReadsWhen(null);
                }
                assertNothingIsLoading();
                // once for what is loaded ahead, and once for the page that the search needs
                assertThat(termsReads.get()).as(filter).isLessThan(12);
                assertRowsIgnoringOrder(execute(query), expected);

                ChunkCache.instance.clear();
                AbortedQueryResourceCleanupTest.abortAtNextCheckpointAfter(newInvokePoint().onClass(Prefetches.class).onMethod("start").atEntry());
                assertThatThrownBy(() -> Util.getAllUnfiltered(command)).as(filter).isInstanceOf(AbortedOperationException.class);
                Injections.deleteAll();
                assertNothingIsLoading();
                assertRowsIgnoringOrder(execute(query), expected);
            }
        }

        private void assertNothingIsLoading()
        {
            waitForAssert(() -> assertThat(PrefetchPoolUsage.inFlight()).isZero());
            ChunksInUse.assertNone();
        }

        @Test
        public void testGaAndMixedPlanningReadsOnlyTermsDistributions() throws Throwable
        {
            SAIUtil.setCurrentVersion(Version.GA);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, title text)");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX tag_idx ON %s(tag) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX title_idx ON %s(title) USING 'StorageAttachedIndex'");

            for (int i = 0; i < 200; i++)
                execute("INSERT INTO %s (pk, tag, title) VALUES (?, ?, ?)", i, i < 3 ? "rare_tag" : "tag_" + (i % 10), "ga_title_" + i);
            flush();

            SAIUtil.setCurrentVersion(Version.JA);
            for (int i = 200; i < 400; i++)
                execute("INSERT INTO %s (pk, tag, title) VALUES (?, ?, ?)", i, "tag_" + (i % 10), "ja_title_" + i);
            flush();

            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            ReadCommand cmd = parseReadCommand("SELECT pk FROM %s WHERE tag = 'rare_tag' AND title LIKE '%%title%%' LIMIT 20 " +
                                               "WITH optimizer_options = {'use_term_statistics': 'true'}");
            StorageAttachedIndexQueryPlan queryPlan = (StorageAttachedIndexQueryPlan) cmd.indexQueryPlan();
            assertThat(queryPlan).isNotNull();
            StorageReads.Recording reads = NetworkStorageProvider.readsOf(() -> {
                StorageAttachedIndexSearcher searcher = queryPlan.searcherFor(cmd);
                try
                {
                    assertThat(searcher.buildPlan()).isNotNull();
                }
                finally
                {
                    searcher.abort();
                }
                return null;
            });
            assertThat(reads.countBy(read -> read.kind)).containsOnlyKeys("SAI Meta.db");
            assertThat(reads.requests(StorageReads.Request.LENGTH)).isZero();
            assertThat(reads.requests(StorageReads.Request.EXISTS)).isZero();
        }
    }
}
