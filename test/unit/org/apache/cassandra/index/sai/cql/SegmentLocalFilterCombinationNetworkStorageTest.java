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

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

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
