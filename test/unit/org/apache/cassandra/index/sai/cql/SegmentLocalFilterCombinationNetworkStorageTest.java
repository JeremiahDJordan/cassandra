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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.Util;
import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.filesystem.NetworkFileSystem;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.io.util.LoadedPages;
import org.apache.cassandra.io.util.PrefetchPoolUsage;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.index.sai.cql.TermsDistributionNetworkStorageTest.WithServer.slowReadsOf;
import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies format JA per-segment union under {@link NetworkStorageProvider} (chunk cache, no mmap)
 * across compressed and uncompressed JA indexes, overlapping SSTables, single compacted SSTable, and
 * multi-segment SSTables with zero leaked chunks.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class SegmentLocalFilterCombinationNetworkStorageTest
{
    public static class WithServer extends SAITester
    {
        private StorageCompatibilityMode savedMode;
        private boolean savedComboFlag;

        @Before
        public void setupJA()
        {
            savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
            savedComboFlag = CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.getBoolean();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            SAIUtil.setCurrentVersion(Version.JA);
        }

        @After
        public void cleanupAndVerifyNoLeakedChunks()
        {
            CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(savedComboFlag);
            SegmentBuilder.updateLastValidSegmentRowId(-1L);
            dropTable("DROP TABLE IF EXISTS %s");
            SAIUtil.resetCurrentVersion();
            if (savedMode != null)
                DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
            ChunksInUse.assertNone();
        }

        @Test
        public void testColdCacheFilterCombinationMultiSSTableAndCompacted() throws Throwable
        {
            SegmentBuilder.updateLastValidSegmentRowId(50);
            createTable("CREATE TABLE %s (id int PRIMARY KEY, cat text, tags set<text>, ztags set<text>, votes int, created int)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s (cat) USING 'sai'");
            createIndex("CREATE INDEX ON %s (tags) USING 'sai'");
            createIndex("CREATE INDEX ON %s (ztags) USING 'sai' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");
            createIndex("CREATE INDEX ON %s (votes) USING 'sai'");
            createIndex("CREATE INDEX ON %s (created) USING 'sai'");

            for (int i = 0; i < 160; i++)
            {
                Set<String> tags = new HashSet<>();
                if (i % 2 == 0)
                    tags.add("ajax");
                tags.add("t" + (i % 35));
                execute("INSERT INTO %s (id, cat, tags, ztags, votes, created) VALUES (?, ?, ?, ?, ?, ?)",
                        i, "c" + (i % 35), tags, tags, i, 1000 + i);
                if (i == 79)
                    flush();
            }
            flush();
            for (int i = 0; i < 80; i += 4)
                execute("UPDATE %s SET tags = tags + {'t34'}, ztags = ztags + {'t34'} WHERE id = ?", i);
            flush();

            String tagsOr = buildContainsOr("tags", 0, 35);
            String ztagsOr = buildContainsOr("ztags", 0, 35);
            String catIn = buildTextIn("cat", "c", 0, 35);
            String[] queries = new String[]
            {
                "SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND (" + tagsOr + ")",
                "SELECT id FROM %s WHERE ztags CONTAINS 'ajax' AND (" + ztagsOr + ")",
                "SELECT id FROM %s WHERE votes >= 50 AND (" + ztagsOr + ")",
                "SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND " + catIn,
                "SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND (" + tagsOr + ") ORDER BY created DESC LIMIT 15"
            };

            for (int phase = 0; phase < 2; phase++)
            {
                for (int q = 0; q < queries.length; q++)
                {
                    boolean ordered = q == 4;
                    if (ChunkCache.instance != null)
                        ChunkCache.instance.clear();
                    CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(false);
                    Object[][] baseline = getRows(execute(queries[q]));
                    assertThat(baseline.length).isGreaterThan(0);

                    if (ChunkCache.instance != null)
                        ChunkCache.instance.clear();
                    CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(true);
                    if (ordered)
                        assertRows(execute(queries[q]), baseline);
                    else
                        assertRowsIgnoringOrder(execute(queries[q]), baseline);
                }

                if (phase == 0)
                    FormatJAParityTest.compactWithMode(this, savedMode);
            }
        }

        @Test
        public void testColdCacheStandaloneUnionOverLargeExternalPostings() throws Throwable
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, bucket text)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s (bucket) USING 'sai'");

            // 8 terms x 320 rows each (> 2 BP128 blocks per external posting list), plus 1600 non-matching rows
            List<Object[]> expected = new ArrayList<>();
            for (int i = 0; i < 4160; i++)
            {
                String bucket = i < 2560 ? "b" + (i % 8) : "other" + (i % 8);
                execute("INSERT INTO %s (id, bucket) VALUES (?, ?)", i, bucket);
                if (i < 2560 && (i % 8) < 6)
                    expected.add(row(i));
            }
            flush();

            String query = "SELECT id FROM %s WHERE " + buildTextIn("bucket", "b", 0, 6);
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TableQueryMetrics.PerQuery perQuery = StorageAttachedIndexGroup.getIndexGroup(cfs)
                                                                           .queryMetrics()
                                                                           .perQueryMetrics
                                                                           .get(TableQueryMetrics.QueryKind.ALL);

            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(true);
            assertRowsIgnoringOrder(execute(query), expected.toArray(new Object[0][]));
            long combinedSegmentsHit = perQuery.segmentsHit.getSnapshot().getMax();

            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(false);
            assertRowsIgnoringOrder(execute(query), expected.toArray(new Object[0][]));
            long baselineSegmentsHit = perQuery.segmentsHit.getSnapshot().getMax();

            assertThat(combinedSegmentsHit).isEqualTo(1L);
            assertThat(baselineSegmentsHit).isGreaterThanOrEqualTo(6L);

            // Selective token-range query exercises advance() across BP128 blocks in the combined external postings.
            String rangeQuery = "SELECT id FROM %s WHERE token(id) > token(1000) AND " + buildTextIn("bucket", "b", 0, 6);
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(false);
            Object[][] rangeBaseline = getRows(execute(rangeQuery));
            assertThat(rangeBaseline.length).isGreaterThan(0);

            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(true);
            assertRowsIgnoringOrder(execute(rangeQuery), rangeBaseline);
        }

        @Test
        public void testLookUpsOfSeveralValuesWaitTogether() throws Throwable
        {
            createTableWithRareValues(2);
            int ofOneValue = waitsOfPlan("n = 700");
            for (String filter : new String[]{ buildIntIn("n", 0, 3000, 50), buildIntIn("n", 10000, 10060, 1), "t = 't120' AND n = 120 AND u = 'u120'" })
                assertThat(waitsOfPlan(filter)).as(filter).isLessThanOrEqualTo(ofOneValue + 2);
            // these are left to the filter of the rows, as x has no index
            assertThat(waitsOfPlan("n = 700 AND (" + buildIntIn("n", 0, 3000, 50) + " OR x = 1)")).isLessThanOrEqualTo(ofOneValue);
            assertThat(readsOfPlan("n = 700 AND (" + buildIntIn("n", 0, 3000, 50) + " OR x = 1)").reads()).hasSameSizeAs(readsOfPlan("n = 700").reads());

            // the statistics have these values, so the search is the first one to look them up
            StorageReads.Recording reads = slowReadsOf(() -> execute("SELECT id FROM %s WHERE t IN ('big0', 'big1') LIMIT 1"));
            List<StorageReads.Read> postings = reads.reads().stream().filter(read -> read.kind.equals("SAI PostingLists.db")).collect(Collectors.toList());
            assertThat(postings.size()).as(reads.toString()).isGreaterThan(1);
            assertThat(StorageReads.inSequence(postings)).as(reads.toString()).isEqualTo(1);
        }

        private int waitsOfPlan(String filter) throws Exception
        {
            return readsOfPlan(filter).inSequence();
        }

        private StorageReads.Recording readsOfPlan(String filter) throws Exception
        {
            return TermsDistributionNetworkStorageTest.WithServer.readsOfPlan(parseReadCommand("SELECT id FROM %s WHERE " + filter + " ALLOW FILTERING"));
        }

        @Test
        public void testResultsOfSeveralValues() throws Throwable
        {
            String indexed = createTableWithRareValues(3);
            execute("DELETE FROM %s WHERE id = 120");
            execute("DELETE t, n FROM %s WHERE id = 121");
            flush();
            execute("UPDATE %s SET t = 't130', n = 130 WHERE id = 122");
            Object[][] rows = getRows(execute("SELECT id, t, n, u, x FROM %s"));
            String other = createTable("CREATE TABLE %s (id int PRIMARY KEY, t text, n int, u text, x int)");
            for (Object[] row : rows)
                execute("INSERT INTO %s (id, t, n, u, x) VALUES (?, ?, ?, ?, ?)", row);

            String[] filters = { "t IN ('t120', 't120', 't121', 'none', 't130', 't5', 'big1')", "n IN (120, 121, -5, 130, 130, 5, 100000)",
                                 // more look-ups than go on together
                                 buildIntIn("n", 0, 1000, 1), buildTextIn("t", "t", 0, 200), buildTextIn("t", "none", 0, 200), "t IN ('big0', 'big1')",
                                 "t = 't140' AND n = 140 AND u = 'u140'", "t = 't140' AND n = 141 AND u = 'u140'", "t = 'none' AND n = 140",
                                 "u = 'u140' AND " + buildIntIn("n", 100, 200, 1), "t = 't120' OR n = 131 OR u = 'u132'",
                                 "n != 140 AND " + buildTextIn("t", "t", 130, 150), "n = 140 AND (u = 'u140' OR x = 1)" };
            for (String filter : filters)
                assertSameResults(indexed, filter, other, filter);
            // the index on u doesn't regard case
            assertSameResults(indexed, "u IN ('U140', 'U141') AND n = 140", other, "u IN ('u140', 'u141') AND n = 140");

            // nothing can be loaded ahead, as other requests load as much as all may together
            Injections.inject(Injections.newCustom("refuse_ask")
                                        .add(newInvokePoint().onClass(Prefetches.class).onMethod("ask"))
                                        .add(newActionBuilder().actions().doReturn("$2"))
                                        .build());
            for (String filter : filters)
                assertSameResults(indexed, filter, other, filter);
        }

        private void assertSameResults(String indexed, String filter, String other, String otherFilter) throws Throwable
        {
            Object[][] expected = getRows(execute("SELECT id FROM " + KEYSPACE + '.' + other + " WHERE " + otherFilter + " ALLOW FILTERING"));
            for (boolean useTermStatistics : new boolean[]{ false, true })
            {
                ChunkCache.instance.clear();
                assertRowsIgnoringOrder(execute("SELECT id FROM " + KEYSPACE + '.' + indexed + " WHERE " + filter +
                                                " ALLOW FILTERING WITH optimizer_options = {'use_term_statistics': '" + useTermStatistics + "'}"), expected);
            }
        }

        @Test
        public void testFailedLookUps() throws Throwable
        {
            createTableWithRareValues(2);
            expectEstimateFailures = true;
            String query = "SELECT id FROM %s WHERE " + buildTextIn("u", "u", 0, 200);
            Object[][] expected = getRows(execute(query));
            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            AtomicInteger failures = new AtomicInteger();

            ChunkCache.instance.clear();
            storage.failReadsWhen((read, bytes) -> "SAI TermsData.db".equals(read) && failures.incrementAndGet() > 0);
            try
            {
                ReadCommand command = parseReadCommand(query);
                assertThatThrownBy(() -> Util.getAllUnfiltered(command)).hasMessageContaining("TermsData.db").hasRootCauseMessage("Storage read failed");
            }
            finally
            {
                storage.failReadsWhen(null);
            }
            // each of the 200 estimates in an sstable reads the page itself, loading ahead adds only a few reads
            assertThat(failures.get()).isLessThan(2 * 200 + 20);
            waitForAssert(() -> assertThat(PrefetchPoolUsage.inFlight()).isZero());
            assertRowsIgnoringOrder(execute(query), expected);
        }

        @Test
        public void testCancelledLookUps() throws Throwable
        {
            createTableWithRareValues(2);
            String query = "SELECT id FROM %s WHERE " + buildIntIn("n", 0, 3000, 10);
            Object[][] expected = getRows(execute(query));

            // the query waits for the first page then, and has asked for more
            AbortedQueryResourceCleanupTest.abortAtNextCheckpointAfter(newInvokePoint().onClass(LoadedPages.NotLoadedException.class).onMethod("load").atEntry());
            assertThatThrownBy(() -> slowReadsOf(() -> execute(query)));
            Injections.deleteAll();
            waitForAssert(() -> assertThat(PrefetchPoolUsage.inFlight()).isZero());
            assertRowsIgnoringOrder(execute(query), expected);
        }

        /**
         * Each sstable has two segments, in which two values have so many rows that these are in the postings file.
         */
        private String createTableWithRareValues(int sstables) throws Throwable
        {
            String table = createTable("CREATE TABLE %s (id int PRIMARY KEY, t text, n int, u text, x int)");
            disableCompaction();
            int rows = 1500;
            for (int sstable = 0; sstable < sstables; sstable++)
            {
                for (int i = sstable; i < sstables * rows; i += sstables)
                    execute("INSERT INTO %s (id, t, n, u) VALUES (?, ?, ?, ?)", i, i < 200 ? "t" + i : "big" + i / 4 % 2, i, 'u' + Integer.toString(i));
                flush();
            }
            SegmentBuilder.updateLastValidSegmentRowId(rows / 2);
            createIndex("CREATE INDEX ON %s (t) USING 'sai'");
            createIndex("CREATE INDEX ON %s (n) USING 'sai'");
            createIndex("CREATE INDEX ON %s (u) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
            return table;
        }

        private static String buildIntIn(String col, int fromInclusive, int toExclusive, int step)
        {
            StringBuilder sb = new StringBuilder(col).append(" IN (").append(fromInclusive);
            for (int i = fromInclusive + step; i < toExclusive; i += step)
                sb.append(", ").append(i);
            return sb.append(')').toString();
        }

        private static String buildContainsOr(String col, int fromInclusive, int toExclusive)
        {
            StringBuilder sb = new StringBuilder();
            for (int i = fromInclusive; i < toExclusive; i++)
            {
                if (i > fromInclusive)
                    sb.append(" OR ");
                sb.append(col).append(" CONTAINS 't").append(i).append('\'');
            }
            return sb.toString();
        }

        private static String buildTextIn(String col, String prefix, int fromInclusive, int toExclusive)
        {
            StringBuilder sb = new StringBuilder();
            sb.append(col).append(" IN (");
            for (int i = fromInclusive; i < toExclusive; i++)
            {
                if (i > fromInclusive)
                    sb.append(", ");
                sb.append('\'').append(prefix).append(i).append('\'');
            }
            sb.append(')');
            return sb.toString();
        }
    }
}
