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
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.rows.RowPurger;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CQL parity tests verifying format JA per-segment union ({@link CassandraRelevantProperties#SAI_SEGMENT_LOCAL_FILTER_COMBINATION})
 * produces identical results ON and OFF across small and 500-term OR and IN queries, mixed AND + OR/IN,
 * overlapping SSTables, live memtables, updates, deletes, range tombstones, empty segments, pagination,
 * cross-column OR, wide tables with static columns, multi-segment SSTables, inet ranges, non-strict
 * replica filtering, and BM25 ranking.
 */
public class SegmentLocalFilterCombinationTest extends SAITester
{
    private static final String MAPPED_LOOPBACK = "blobAsInet(0x00000000000000000000ffff7f000001)";

    private StorageCompatibilityMode savedMode;
    private boolean savedComboFlag;
    private boolean savedTermStats;
    private boolean savedNonStrict;

    @Before
    public void setUp()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        savedComboFlag = CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.getBoolean();
        savedTermStats = CassandraRelevantProperties.SAI_QUERY_OPTIMIZATION_USE_TERM_STATISTICS.getBoolean();
        savedNonStrict = DatabaseDescriptor.getSAINonStrictReplicaFilteringEnabled();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void tearDown()
    {
        CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(savedComboFlag);
        CassandraRelevantProperties.SAI_QUERY_OPTIMIZATION_USE_TERM_STATISTICS.setBoolean(savedTermStats);
        DatabaseDescriptor.setSAINonStrictReplicaFilteringEnabled(savedNonStrict);
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        SAIUtil.resetCurrentVersion();
        if (savedMode != null)
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    @Test
    public void testSmallAndLarge500TermOrAndInWithAndUpdatesDeletesAndEmptySegments() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, cat text, tags set<text>, n int, created int)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (cat) USING 'sai'");
        createIndex("CREATE INDEX ON %s (tags) USING 'sai'");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        createIndex("CREATE INDEX ON %s (created) USING 'sai'");

        // SSTable 1: rows 0..399
        for (int i = 0; i < 400; i++)
        {
            Set<String> tags = new HashSet<>();
            if (i % 2 == 0)
                tags.add("ajax");
            tags.add("t" + (i % 450));
            execute("INSERT INTO %s (id, cat, tags, n, created) VALUES (?, ?, ?, ?, ?)",
                    i, "c" + (i % 450), tags, i % 450, 1000 + i);
        }
        flush();

        // SSTable 2: overlapping updates + new rows 400..599
        for (int i = 0; i < 200; i += 5)
            execute("UPDATE %s SET tags = tags + {'t460', 't499'} WHERE id = ?", i);
        for (int i = 400; i < 600; i++)
        {
            Set<String> tags = new HashSet<>();
            tags.add("ajax");
            tags.add("t" + (i % 500));
            execute("INSERT INTO %s (id, cat, tags, n, created) VALUES (?, ?, ?, ?, ?)",
                    i, "c" + (i % 500), tags, i % 500, 1000 + i);
        }
        flush();

        // SSTable 3: rows with disjoint terms so queried ranges miss this SSTable (empty-match segment)
        for (int i = 1000; i < 1040; i++)
        {
            execute("INSERT INTO %s (id, cat, tags, n, created) VALUES (?, ?, ?, ?, ?)",
                    i, "other_" + i, Collections.singleton("other_" + i), 9000 + i, 5000 + i);
        }
        // Plus deletes and tag removals covering SSTable 1 rows
        for (int i = 10; i < 40; i += 2)
            execute("DELETE FROM %s WHERE id = ?", i);
        for (int i = 0; i < 60; i += 10)
            execute("UPDATE %s SET tags = tags - {'t460'} WHERE id = ?", i);
        flush();

        // Live memtable updates and inserts
        for (int i = 2; i < 50; i += 4)
            execute("UPDATE %s SET tags = tags + {'t480'} WHERE id = ?", i);
        execute("INSERT INTO %s (id, cat, tags, n, created) VALUES (700, 'c495', {'ajax', 't495'}, 495, 2000)");

        String smallOr = buildContainsOr("tags", 0, 3);
        String largeOr500 = buildContainsOr("tags", 0, 500);
        String smallCatIn = buildTextIn("cat", "c", 0, 3);
        String largeCatIn500 = buildTextIn("cat", "c", 0, 500);
        String largeIntIn500 = buildIntIn("n", 0, 500);
        String missOr = buildContainsOr("tags", 600, 620);

        for (boolean termStats : new boolean[] { false, true })
        {
            CassandraRelevantProperties.SAI_QUERY_OPTIMIZATION_USE_TERM_STATISTICS.setBoolean(termStats);
            assertParityNonEmpty("SELECT id FROM %s WHERE " + smallOr, false);
            assertParityNonEmpty("SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND (" + smallOr + ")", false);
            assertParityNonEmpty("SELECT id FROM %s WHERE " + largeOr500, false);
            assertParityNonEmpty("SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND (" + largeOr500 + ")", false);
            assertParityNonEmpty("SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND (" + largeOr500 + ") ORDER BY created DESC LIMIT 25", true);
            assertParityNonEmpty("SELECT id FROM %s WHERE " + smallCatIn, false);
            assertParityNonEmpty("SELECT id FROM %s WHERE " + largeCatIn500, false);
            assertParityNonEmpty("SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND " + largeCatIn500, false);
            assertParityNonEmpty("SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND " + largeIntIn500, false);
            assertParityEmpty("SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND (" + missOr + ")");
        }
    }

    @Test
    public void testPaginationAndRangeTombstones() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, cat text, tags set<text>, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (cat) USING 'sai'");
        createIndex("CREATE INDEX ON %s (tags) USING 'sai'");

        for (int pk = 0; pk < 30; pk++)
        {
            for (int ck = 0; ck < 10; ck++)
            {
                Set<String> tags = new HashSet<>();
                if ((pk + ck) % 2 == 0)
                    tags.add("keep");
                tags.add("t" + ((pk * 10 + ck) % 60));
                execute("INSERT INTO %s (pk, ck, cat, tags) VALUES (?, ?, ?, ?)",
                        pk, ck, "c" + ((pk * 10 + ck) % 60), tags);
            }
            if (pk == 14)
                flush();
        }
        flush();

        // Range tombstones shadowing slices across flushed partitions, plus live memtable writes
        for (int pk = 0; pk < 20; pk += 3)
            execute("DELETE FROM %s WHERE pk = ? AND ck >= 2 AND ck <= 6", pk);
        execute("INSERT INTO %s (pk, ck, cat, tags) VALUES (3, 4, 'c12', {'keep', 't12'})");

        String tagsOr = buildContainsOr("tags", 0, 50);
        String catIn = buildTextIn("cat", "c", 0, 50);
        String[] queries = new String[]
        {
            "SELECT pk, ck FROM %s WHERE " + tagsOr,
            "SELECT pk, ck FROM %s WHERE tags CONTAINS 'keep' AND (" + tagsOr + ")",
            "SELECT pk, ck FROM %s WHERE " + catIn,
            "SELECT pk, ck FROM %s WHERE tags CONTAINS 'keep' AND " + catIn
        };

        for (int pageSize : new int[] { 1, 7, 23 })
        {
            for (String query : queries)
            {
                CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(false);
                List<String> baseline = collectPagedPkCk(query, pageSize);
                assertThat(baseline).isNotEmpty();

                CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(true);
                List<String> actual = collectPagedPkCk(query, pageSize);
                assertThat(actual).containsExactlyInAnyOrderElementsOf(baseline);
            }
        }
    }

    @Test
    public void testCrossColumnOrAndWideTableStaticAndRegular() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, r text, tags set<text>, n int, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (s) USING 'sai'");
        createIndex("CREATE INDEX ON %s (r) USING 'sai'");
        createIndex("CREATE INDEX ON %s (tags) USING 'sai'");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");

        for (int pk = 0; pk < 30; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, "s" + (pk % 10));
            for (int ck = 0; ck < 6; ck++)
            {
                Set<String> tags = new HashSet<>();
                tags.add("t" + ((pk * 6 + ck) % 25));
                if (ck % 2 == 0)
                    tags.add("even");
                execute("INSERT INTO %s (pk, ck, r, tags, n) VALUES (?, ?, ?, ?, ?)",
                        pk, ck, "r" + ((pk + ck) % 20), tags, pk * 10 + ck);
            }
            if (pk == 9 || pk == 19)
                flush();
        }

        String staticOr = buildEqOr("s", "s", 0, 6);
        String regOr = buildEqOr("r", "r", 0, 12);
        String tagsOr = buildContainsOr("tags", 0, 15);

        for (int phase = 0; phase < 2; phase++)
        {
            assertParityNonEmpty("SELECT pk, ck FROM %s WHERE (" + staticOr + ") OR (" + regOr + ")", false);
            assertParityNonEmpty("SELECT pk, ck FROM %s WHERE (" + regOr + ") OR (" + tagsOr + ")", false);
            assertParityNonEmpty("SELECT pk, ck FROM %s WHERE s = 's1' AND (" + regOr + ")", false);
            assertParityNonEmpty("SELECT pk, ck FROM %s WHERE s = 's1' AND (" + tagsOr + ")", false);
            assertParityNonEmpty("SELECT pk, ck FROM %s WHERE (" + staticOr + ") AND tags CONTAINS 'even'", false);
            assertParityNonEmpty("SELECT pk, ck FROM %s WHERE tags CONTAINS 'even' AND (" + tagsOr + ")", false);
            assertParityNonEmpty("SELECT pk, ck FROM %s WHERE s = 's1' AND (" + tagsOr + ") ORDER BY n DESC LIMIT 10", true);

            if (phase == 0)
            {
                flush();
                FormatJAParityTest.compactWithMode(this, savedMode);
            }
        }
    }

    @Test
    public void testInetRangeBoundsInDisjunction() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i inet, v int)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (i) USING 'sai'");
        createIndex("CREATE INDEX ON %s (v) USING 'sai'");

        execute("INSERT INTO %s (k, i, v) VALUES (1, '127.0.0.1', 1)");
        execute("INSERT INTO %s (k, i, v) VALUES (2, " + MAPPED_LOOPBACK + ", 1)");
        flush();
        execute("INSERT INTO %s (k, i, v) VALUES (3, '2001:db8::1', 1)");
        execute("INSERT INTO %s (k, i, v) VALUES (4, '10.0.0.1', 1)");
        execute("INSERT INTO %s (k, i, v) VALUES (5, '10.0.0.9', 99)");
        execute("INSERT INTO %s (k, i, v) VALUES (6, '200.0.0.1', 99)");

        String orQuery = "SELECT k FROM %s WHERE i < '127.0.0.1' OR v = 99";
        String orLeQuery = "SELECT k FROM %s WHERE i <= '10.0.0.9' OR v = 99";
        String andOrQuery = "SELECT k FROM %s WHERE i < '127.0.0.1' AND (v = 1 OR v = 2 OR v = 3 OR v = 4 OR v = 5 OR v = 6)";

        for (int phase = 0; phase < 3; phase++)
        {
            for (boolean termStats : new boolean[] { false, true })
            {
                CassandraRelevantProperties.SAI_QUERY_OPTIMIZATION_USE_TERM_STATISTICS.setBoolean(termStats);
                assertParityNonEmpty(orQuery, false);
                assertParityNonEmpty(orLeQuery, false);
                assertParityNonEmpty(andOrQuery, false);

                CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(true);
                assertRowsIgnoringOrder(execute(orQuery), row(2), row(3), row(4), row(5), row(6));
                assertRowsIgnoringOrder(execute(andOrQuery), row(2), row(3), row(4));
            }
            if (phase == 0)
                flush();
            else if (phase == 1)
                FormatJAParityTest.compactWithMode(this, savedMode);
        }
    }

    @Test
    public void testNonStrictUnrepairedIntersection() throws Throwable
    {
        DatabaseDescriptor.setSAINonStrictReplicaFilteringEnabled(true);
        String ks = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '2'}");
        createTable(ks, "CREATE TABLE %s (k int PRIMARY KEY, a int, tags set<text>)");
        disableCompaction(ks);
        createIndex(ks, "CREATE INDEX ON %s (a) USING 'sai'");
        createIndex(ks, "CREATE INDEX ON %s (tags) USING 'sai'");

        String table = ks + '.' + currentTable();
        for (int i = 0; i < 40; i++)
        {
            Set<String> tags = new HashSet<>();
            tags.add("t" + (i % 15));
            execute("INSERT INTO " + table + " (k, a, tags) VALUES (?, ?, ?)", i, i % 3, tags);
        }
        flush(ks);

        ColumnFamilyStore cfs = getColumnFamilyStore(ks, currentTable());
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            sstable.descriptor.getMetadataSerializer().mutateRepairMetadata(sstable.descriptor, 1, null, false);
            sstable.reloadSSTableMetadata();
        }
        assertThat(cfs.getLiveSSTables()).allMatch(SSTableReader::isRepaired);

        String tagsOr = buildContainsOr("tags", 0, 12);
        String where = "a = 1 AND (" + tagsOr + ")";
        assertNonStrictParity(table, where);

        for (int i = 40; i < 60; i++)
        {
            Set<String> tags = new HashSet<>();
            tags.add("t" + (i % 15));
            execute("INSERT INTO " + table + " (k, a, tags) VALUES (?, ?, ?)", i, i % 4, tags);
        }
        flush(ks);
        execute("INSERT INTO " + table + " (k, a, tags) VALUES (60, 1, {'unmatched'})");
        execute("INSERT INTO " + table + " (k, a, tags) VALUES (61, 9, {'t3'})");

        assertNonStrictParity(table, where);
    }

    @Test
    public void testMultiSegmentSSTableAndBm25() throws Throwable
    {
        SegmentBuilder.updateLastValidSegmentRowId(40);
        createTable("CREATE TABLE %s (id int PRIMARY KEY, tags set<text>, body text, created int)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (tags) USING 'sai'");
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE INDEX ON %s (created) USING 'sai'");

        for (int i = 0; i < 200; i++)
        {
            Set<String> tags = new HashSet<>();
            if (i % 2 == 0)
                tags.add("ajax");
            tags.add("t" + (i % 35));
            String body = (i % 3 == 0 ? "search engine " : "database index ") + "doc" + (i % 10);
            execute("INSERT INTO %s (id, tags, body, created) VALUES (?, ?, ?, ?)", i, tags, body, i);
            if (i == 99)
                flush();
        }
        flush();

        String tagsOr30 = buildContainsOr("tags", 0, 30);
        assertParityNonEmpty("SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND (" + tagsOr30 + ")", false);
        assertParityNonEmpty("SELECT id FROM %s WHERE " + tagsOr30, false);
        assertParityNonEmpty("SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND (" + tagsOr30 + ") ORDER BY created DESC LIMIT 15", true);
        assertParityNonEmpty("SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND (" + tagsOr30 + ") ORDER BY body BM25 OF 'search' LIMIT 15", true);
    }

    @Test
    public void testSegmentLocalUnionReducesSegmentsHit() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, tags set<text>, created int)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (tags) USING 'sai'");
        createIndex("CREATE INDEX ON %s (created) USING 'sai'");

        for (int sstable = 0; sstable < 4; sstable++)
        {
            for (int i = 0; i < 120; i++)
            {
                int id = sstable * 120 + i;
                Set<String> tags = new HashSet<>();
                if (id % 2 == 0)
                    tags.add("ajax");
                tags.add("t" + (id % 40));
                execute("INSERT INTO %s (id, tags, created) VALUES (?, ?, ?)", id, tags, id);
            }
            flush();
        }

        String query = "SELECT id FROM %s WHERE tags CONTAINS 'ajax' AND (" + buildContainsOr("tags", 0, 40) + ")";
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableQueryMetrics.PerQuery perQuery = StorageAttachedIndexGroup.getIndexGroup(cfs)
                                                                       .queryMetrics()
                                                                       .perQueryMetrics
                                                                       .get(TableQueryMetrics.QueryKind.ALL);

        CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(true);
        Object[][] combinedRows = getRows(execute(query));
        assertThat(combinedRows.length).isEqualTo(240);
        long combinedSegmentsHit = perQuery.segmentsHit.getSnapshot().getMax();

        CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(false);
        assertRowsIgnoringOrder(execute(query), combinedRows);
        long baselineSegmentsHit = perQuery.segmentsHit.getSnapshot().getMax();

        assertThat(combinedSegmentsHit).isLessThan(baselineSegmentsHit / 4);
    }

    private List<String> collectPagedPkCk(String query, int pageSize)
    {
        ResultSet rs = executeNetWithPaging(query, pageSize);
        List<String> out = new ArrayList<>();
        for (Row row : rs)
            out.add(row.getInt("pk") + ":" + row.getInt("ck"));
        return out;
    }

    private void assertNonStrictParity(String table, String where)
    {
        CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(false);
        ReadCommand baselineCmd = quorumCommand(table, where);
        assertThat(baselineCmd.rowFilter().isStrict()).isFalse();
        Set<Integer> baseline = localMatches(baselineCmd);
        assertThat(baseline).isNotEmpty();

        CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(true);
        ReadCommand combinedCmd = quorumCommand(table, where);
        assertThat(combinedCmd.rowFilter().isStrict()).isFalse();
        Set<Integer> combined = localMatches(combinedCmd);
        assertThat(combined).isEqualTo(baseline);
    }

    private ReadCommand quorumCommand(String table, String where)
    {
        SelectStatement select = (SelectStatement) parseStatement("SELECT * FROM " + table + " WHERE " + where +
                                                                  " WITH optimizer_options = {'query_optimization_level': '0'}");
        QueryOptions options = QueryOptions.forInternalCalls(ConsistencyLevel.QUORUM, Collections.emptyList());
        ReadQuery query = select.getQuery(options, FBUtilities.nowInSeconds());
        assertThat(query).isInstanceOf(ReadCommand.class);
        return (ReadCommand) query;
    }

    private static Set<Integer> localMatches(ReadCommand command)
    {
        Set<Integer> keys = new TreeSet<>();
        for (Partition partition : Util.getAllUnfiltered(command))
        {
            try (UnfilteredRowIterator rows = partition.unfilteredIterator())
            {
                while (rows.hasNext())
                {
                    Unfiltered unfiltered = rows.next();
                    if (unfiltered.isRow() && ((org.apache.cassandra.db.rows.Row) unfiltered).hasLiveData(command.nowInSec(), RowPurger.PURGE_EMPTY_ROWS))
                        keys.add(Int32Type.instance.compose(partition.partitionKey().getKey()));
                }
            }
        }
        return keys;
    }

    private void assertParityNonEmpty(String query, boolean ordered) throws Throwable
    {
        CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(false);
        Object[][] baseline = getRows(execute(query));
        assertThat(baseline.length).as("Expected non-empty result for: %s", query).isGreaterThan(0);

        CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(true);
        if (ordered)
            assertRows(execute(query), baseline);
        else
            assertRowsIgnoringOrder(execute(query), baseline);
    }

    private void assertParityEmpty(String query) throws Throwable
    {
        CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(false);
        Object[][] baseline = getRows(execute(query));
        assertThat(baseline).as("Expected empty result for: %s", query).isEmpty();

        CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.setBoolean(true);
        assertRows(execute(query));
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

    private static String buildEqOr(String col, String prefix, int fromInclusive, int toExclusive)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = fromInclusive; i < toExclusive; i++)
        {
            if (i > fromInclusive)
                sb.append(" OR ");
            sb.append(col).append(" = '").append(prefix).append(i).append('\'');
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

    private static String buildIntIn(String col, int fromInclusive, int toExclusive)
    {
        StringBuilder sb = new StringBuilder();
        sb.append(col).append(" IN (");
        for (int i = fromInclusive; i < toExclusive; i++)
        {
            if (i > fromInclusive)
                sb.append(", ");
            sb.append(i);
        }
        sb.append(')');
        return sb.toString();
    }
}
