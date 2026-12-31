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
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RepairedDataInfo;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.SortedReadResponse;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.TrackingIndexFileUtils;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.InvertedIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v1.postings.PostingsReader;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.CassandraDiskAnn;
import org.apache.cassandra.index.sai.memory.CompactTextMemtableIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.memory.TrieMemtableIndex;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests three things about SAI ORDER BY queries:
 * <ul>
 *   <li>a query executed as filter-then-sort switches to sort-then-filter when more keys match than
 *   {@link CassandraRelevantProperties#SAI_MAX_FILTER_THEN_SORT_KEYS};</li>
 *   <li>a query that the planner executes as sort-then-filter falls back to filter-then-sort when it reads many more
 *   keys than expected;</li>
 *   <li>every sorting path stops when the query times out.</li>
 * </ul>
 */
public class FilterThenSortBoundsTest extends SAITester
{
    private static volatile Injections.Counter reads;
    private static volatile int readsToDeadline;

    @After
    public void restoreDefaults()
    {
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.reset();
        CassandraRelevantProperties.SAI_QUERY_PLAN_METRICS_ENABLED.reset();
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.reset();
        CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING.reset();
        SAIUtil.resetCurrentVersion();
    }

    public static boolean isDeadlinePassed()
    {
        return reads.get() >= readsToDeadline;
    }

    /**
     * Two partitions of 6 rows; {@code val = 0} matches the even clustering keys, and {@code str_val} decreases with
     * the partition and clustering keys.
     *
     * @return the name of the index on {@code val}
     */
    private String insertRows()
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, str_val text, PRIMARY KEY (pk, ck))");
        String valIndex = createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 2; pk++)
            for (int ck = 0; ck < 6; ck++)
                execute("INSERT INTO %s (pk, ck, val, str_val) VALUES (?, ?, ?, ?)", pk, ck, ck % 2, String.format("%02d", 20 - pk * 6 - ck));
        return valIndex;
    }

    private String insertDocumentRows()
    {
        SAIUtil.setCurrentVersion(Version.ED);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        String docIndex = createIndex("CREATE CUSTOM INDEX ON %s(doc) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int pk = 0; pk < 20; pk++)
        {
            execute("INSERT INTO %s (pk, val, doc) VALUES (?, ?, ?)", pk, pk % 2, "apple" + " x".repeat(pk));
            if (pk == 9)
                flush();
        }
        flush();
        return docIndex;
    }

    private void insertVectorRows()
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int pk = 0; pk < 2; pk++)
            for (int ck = 0; ck < 10; ck++)
                execute("INSERT INTO %s (pk, ck, val, vec) VALUES (?, ?, ?, ?)", pk, ck, ck % 2, vector((float) (pk * 10 + ck), 1f));
        flush();
    }

    private void insertInterleavedDocumentRows(boolean flush)
    {
        createTable("CREATE TABLE %s (pk int, ck int, doc text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(doc) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        // no row has both terms, and there are more rows than the 1024 steps between two timeout checks
        for (int ck = 0; ck < 2048; ck++)
            execute("INSERT INTO %s (pk, ck, doc) VALUES (1, ?, ?)", ck, ck % 2 == 0 ? "apple" : "pear");
        if (flush)
            flush();
    }

    private TableQueryMetrics.PerTable perTableMetrics()
    {
        return StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                        .queryMetrics()
                                        .perTableMetrics.get(TableQueryMetrics.QueryKind.ALL);
    }

    /**
     * Runs a query, and checks its rows and whether it was executed as sort-then-filter in the end.
     */
    private void assertSwitch(boolean switched, String query, Object[]... rows)
    {
        TableQueryMetrics.PerTable.QueryPlanMetrics planMetrics = perTableMetrics().queryPlanMetrics;
        long sortThenFilter = planMetrics.sortThenFilterQueriesCompleted.getCount();
        long filterThenSort = planMetrics.filterThenSortQueriesCompleted.getCount();
        assertRows(execute(query), rows);
        assertThat(planMetrics.sortThenFilterQueriesCompleted.getCount() - sortThenFilter).isEqualTo(switched ? 1 : 0);
        assertThat(planMetrics.filterThenSortQueriesCompleted.getCount() - filterThenSort).isEqualTo(switched ? 0 : 1);
    }

    /**
     * Makes every timeout check fail once the given invoke point has been reached the given number of times, as if
     * the query timed out there.
     *
     * @return the number of times the invoke point is reached
     */
    private static Injections.Counter timeOutAt(InvokePointBuilder read, int readsToDeadline) throws Throwable
    {
        Injections.deleteAll();
        reads = Injections.newCounter("reads").add(read).build();
        FilterThenSortBoundsTest.readsToDeadline = readsToDeadline;
        Injections.inject(reads, Injections.newCustom("timeout")
                                           .add(newInvokePoint().onClass(QueryContext.class).onMethod("checkpoint"))
                                           .add(newActionBuilder().conditions().when(FilterThenSortBoundsTest.class.getName() + ".isDeadlinePassed()")
                                                                  .actions().doThrow(Expression.newInstance(AbortedOperationException.class).args()))
                                           .build());
        return reads;
    }

    private static Injections.Counter timeOutAt(InvokePointBuilder read) throws Throwable
    {
        return timeOutAt(read, 1);
    }

    private void assertTimesOut(String query)
    {
        assertThatThrownBy(() -> execute(query)).isInstanceOf(ReadTimeoutException.class);
    }

    @Test
    public void testSwitchToSortThenFilterAboveTheCap()
    {
        insertRows();
        String query = "SELECT pk, ck FROM %s WHERE val = 0 ORDER BY str_val LIMIT 3" + FILTER_THEN_SORT;

        // 6 matching keys in the whole ring
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(6);
        assertSwitch(false, query, row(1, 4), row(1, 2), row(1, 0));
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(5);
        assertSwitch(true, query, row(1, 4), row(1, 2), row(1, 0));
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(0);
        assertSwitch(false, query, row(1, 4), row(1, 2), row(1, 0));

        // 3 matching keys in a partition: the cap doesn't apply to a restricted generic ORDER BY
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(2);
        assertSwitch(false, "SELECT pk, ck FROM %s WHERE pk = 0 AND val = 0 ORDER BY str_val LIMIT 2" + FILTER_THEN_SORT,
                     row(0, 4), row(0, 2));
    }

    @Test
    public void testSwitchCountsTheRowsOfWholePartitionKeys()
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, num int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(num) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, s) VALUES (0, 0)");
        for (int ck = 0; ck < 5; ck++)
            execute("INSERT INTO %s (pk, ck, num) VALUES (0, ?, ?)", ck, ck);
        String query = "SELECT pk, ck FROM %s WHERE s = 0 ORDER BY num LIMIT 2" + FILTER_THEN_SORT;

        // one matching key, of the static row, which stands for the 5 rows of its partition
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(5);
        assertSwitch(false, query, row(0, 0), row(0, 1));
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(4);
        assertSwitch(true, query, row(0, 0), row(0, 1));
    }

    @Test
    public void testSwitchKeepsRestrictionOnOrderingColumn()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, num int)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(num) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, val, num) VALUES (?, ?, ?)", pk, pk % 2, pk);
        flush();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(2);
        long keysFetched = perTableMetrics().totalKeysFetched.getCount();

        // 10 matching keys; the ordered scan starts at num = 80
        assertSwitch(true, "SELECT pk FROM %s WHERE val = 0 AND num >= 80 ORDER BY num LIMIT 3" + FILTER_THEN_SORT,
                     row(80), row(82), row(84));
        assertThat(perTableMetrics().totalKeysFetched.getCount() - keysFetched).isLessThan(20);
    }

    @Test
    public void testSwitchKeepsEqualityOnFirstOrderingColumn()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, num int, str_val text, other int)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(num) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, val, num, str_val, other) VALUES (?, ?, ?, ?, ?)", pk, pk % 2, pk / 10, "s" + pk / 10, pk);
        flush();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(2);

        for (String ordering : new String[]{ "num = 8 ORDER BY num", "str_val = 's8' ORDER BY str_val" })
        {
            long keysFetched = perTableMetrics().totalKeysFetched.getCount();

            // 5 matching keys; the ordered scan only reads the 10 rows with the value
            assertSwitch(true, "SELECT pk FROM %s WHERE val = 0 AND " + ordering + ", other DESC LIMIT 3" + FILTER_THEN_SORT,
                         row(88), row(86), row(84));
            assertThat(perTableMetrics().totalKeysFetched.getCount() - keysFetched).isLessThan(20);
        }
    }

    @Test
    public void testBm25SwitchAboveTheCap()
    {
        insertDocumentRows();
        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT 3" + FILTER_THEN_SORT;

        // 10 matching keys
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(10);
        assertSwitch(false, query, row(0), row(2), row(4));
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(9);
        assertSwitch(true, query, row(0), row(2), row(4));
    }

    @Test
    public void testAnnSwitchAboveTheCap()
    {
        insertVectorRows();

        // 10 matching keys in the whole ring, 5 in a partition
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(4);
        assertSwitch(true, "SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT,
                     row(0, 0), row(0, 2), row(0, 4));
        assertSwitch(true, "SELECT pk, ck FROM %s WHERE pk = 1 AND val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT,
                     row(1, 0), row(1, 2), row(1, 4));
        // the switched search doesn't ask for more than an explicit rerank_k
        assertSwitch(true, "SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT +
                           " AND ann_options = {'rerank_k': 3}",
                     row(0, 0), row(0, 2), row(0, 4));
    }

    @Test
    public void testFailedSwitchReleasesIndexesOnce() throws Throwable
    {
        String valIndex = insertRows();
        flush();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(1);
        Injections.inject(Injections.newCustom("failing_scan")
                                    .add(newInvokePoint().onClass(SSTableIndex.class).onMethod("orderBy"))
                                    .add(newActionBuilder().actions().doThrow(Expression.newInstance(AbortedOperationException.class).args()))
                                    .build());

        String query = "SELECT pk, ck FROM %s WHERE val = 0 ORDER BY str_val LIMIT 3" + FILTER_THEN_SORT;
        assertTimesOut(query);
        for (SSTableIndex index : getIndexContext(valIndex).getView())
            assertThat(index.isReleased()).isFalse();

        Injections.deleteAll();
        assertRows(execute(query), row(1, 4), row(1, 2), row(1, 0));
    }

    /**
     * Two partitions of 1500 rows, flushed. {@code r} and {@code r2} grow with the primary key,
     * {@code last} sorts the rows with a low {@code r} last, except for the first 3, which it sorts first, and
     * {@code spread} is independent of {@code r}.
     */
    private String insertCorrelatedRows()
    {
        createTable("CREATE TABLE %s (pk int, ck int, r int, r2 int, last int, spread int, PRIMARY KEY (pk, ck))");
        String rIndex = createIndex("CREATE CUSTOM INDEX ON %s(r) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(r2) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX last_idx ON %s(last) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(spread) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 3000; i++)
            execute("INSERT INTO %s (pk, ck, r, r2, last, spread) VALUES (?, ?, ?, ?, ?, ?)",
                    i / 1500, i % 1500, i, i, i < 3 ? i - 3 : 3000 - i, i * 7 % 3000);
        flush();
        return rIndex;
    }

    private static Injections.Counter countOrderedRowReads() throws Throwable
    {
        Injections.Counter rowReads = Injections.newCounter("row_reads")
                                                .add(newInvokePoint().onClass(StorageAttachedIndexSearcher.ScoreOrderedResultRetriever.class)
                                                                     .onMethod("readAndValidatePartition"))
                                                .build();
        Injections.inject(rowReads);
        return rowReads;
    }

    @Test
    public void testFallBackToFilterThenSort() throws Throwable
    {
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(true);
        String rIndex = insertCorrelatedRows();
        Injections.Counter rowReads = countOrderedRowReads();
        long queries = getIndexContext(rIndex).getIndexMetrics().orElseThrow().queriesCount.getCount();

        // 300 matching rows, of which the ordered scan finds the first 3 at once and the others after 2700 rows; it
        // falls back after 1024 rows, and the filter-then-sort reads the 5 rows it returns
        String query = "SELECT r FROM %s WHERE r < 300 ORDER BY last LIMIT 5";
        assertSwitch(false, query, row(0), row(1), row(2), row(299), row(298));
        assertThat(rowReads.get()).isBetween(1024L, 1100L);
        assertThat(getIndexContext(rIndex).getIndexMetrics().orElseThrow().queriesCount.getCount()).isEqualTo(queries + 1);

        // the 1500 rows of the other partition don't count
        rowReads.reset();
        assertSwitch(false, "SELECT r FROM %s WHERE pk = 0 AND r < 300 ORDER BY last LIMIT 5",
                     row(0), row(1), row(2), row(299), row(298));
        assertThat(rowReads.get()).isBetween(1024L, 1100L);

        // all matching rows are in one partition
        rowReads.reset();
        assertSwitch(false, "SELECT r FROM %s WHERE r < 300 ORDER BY last PER PARTITION LIMIT 2 LIMIT 5", row(0), row(1));
        assertThat(rowReads.get()).isBetween(1024L, 1100L);

        // the matching rows are spread over the order
        rowReads.reset();
        assertSwitch(true, "SELECT spread FROM %s WHERE r < 300 ORDER BY spread LIMIT 5",
                     row(0), row(7), row(14), row(21), row(28));
        assertThat(rowReads.get()).isLessThan(1024);

        // sorting the 1800 matching rows costs more than the 1200 rows before them
        rowReads.reset();
        assertSwitch(true, "SELECT r FROM %s WHERE r >= 1200 ORDER BY r2 LIMIT 5",
                     row(1200), row(1201), row(1202), row(1203), row(1204));
        assertThat(rowReads.get()).isBetween(1200L, 1300L);

        // the query asks for the ordered scan
        for (String options : new String[]{ SORT_THEN_FILTER, " WITH included_indexes = {last_idx}" })
        {
            rowReads.reset();
            assertSwitch(true, query + options, row(0), row(1), row(2), row(299), row(298));
            assertThat(rowReads.get()).isGreaterThan(2700);
        }

        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(false);
        rowReads.reset();
        assertSwitch(true, query, row(0), row(1), row(2), row(299), row(298));
        assertThat(rowReads.get()).isGreaterThan(2700);
    }

    @Test
    public void testFallBackToFilterThenSortFormatJA() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        insertCorrelatedRows();
        Injections.Counter rowReads = countOrderedRowReads();

        // With 1200 matching rows on format JA, the planner picks sort-then-filter, reads 1024 rows, and falls back
        String query = "SELECT r FROM %s WHERE r < 1200 ORDER BY last LIMIT 5";
        assertSwitch(false, query, row(0), row(1), row(2), row(1199), row(1198));
        assertThat(rowReads.get()).isBetween(1024L, 1100L);

        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(false);
        rowReads.reset();
        assertSwitch(true, query, row(0), row(1), row(2), row(1199), row(1198));
        assertThat(rowReads.get()).isGreaterThan(1800);
    }

    @Test
    public void testFallBackWithDeletedAndUpdatedRows() throws Throwable
    {
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(true);
        insertCorrelatedRows();
        execute("DELETE FROM %s WHERE pk = 0 AND ck >= 290 AND ck < 299");
        execute("INSERT INTO %s (pk, ck, r, last) VALUES (0, 295, 295, 2705)");
        execute("DELETE FROM %s WHERE pk = 0 AND ck = 289");
        execute("DELETE last FROM %s WHERE pk = 0 AND ck = 288");
        execute("UPDATE %s SET last = 5000 WHERE pk = 0 AND ck = 287");
        execute("UPDATE %s SET r = 5000 WHERE pk = 0 AND ck = 286");
        beforeAndAfterFlush(() -> assertSwitch(false, "SELECT r FROM %s WHERE r < 300 ORDER BY last LIMIT 6",
                                               row(0), row(1), row(2), row(299), row(295), row(285)));
    }

    @Test
    public void testNoFallBackAboveTheCap() throws Throwable
    {
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(true);
        insertCorrelatedRows();
        Injections.Counter rowReads = countOrderedRowReads();

        // the planner expects 300 matching keys
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(200);
        assertSwitch(true, "SELECT r FROM %s WHERE r < 300 ORDER BY last LIMIT 5", row(0), row(1), row(2), row(299), row(298));
        assertThat(rowReads.get()).isBetween(2700L, 2800L);
    }

    @Test
    public void testOrderedScanWithSeveralConditions()
    {
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(false);
        String rIndex = insertCorrelatedRows();
        String query = "SELECT spread FROM %s WHERE r < 1500 AND r2 < 1500 ORDER BY spread LIMIT 5";
        Object[][] rows = { row(0), row(2), row(3), row(6), row(7) };
        assertSwitch(false, query, rows);

        // each condition alone matches more rows than the planner expects of both
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(true);
        assertSwitch(true, query, rows);
        assertSwitch(false, query + " WITH included_indexes = {" + rIndex + '}', rows);
        // the ordered scan reads the keys of the whole index
        assertSwitch(false, "SELECT spread FROM %s WHERE pk = 0 AND r < 1500 AND r2 < 1500 ORDER BY spread LIMIT 5", rows);

        // the planner expects 800 of the 100 matching keys, more than a filter-then-sort may collect
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(700);
        assertSwitch(true, "SELECT r FROM %s WHERE r < 1500 AND r2 >= 1400 ORDER BY last LIMIT 2", row(1499), row(1498));
    }

    /**
     * The ordered scan reads the keys of the whole index, and the plan is costed as if the partitions had all rows.
     */
    @Test
    public void testSortedReadOfNamedPartitions()
    {
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(true);
        insertCorrelatedRows();
        PartitionRangeReadCommand query = (PartitionRangeReadCommand) parseReadCommand("SELECT spread FROM %s WHERE r < 1500 AND r2 < 1500 ORDER BY spread LIMIT 5");
        List<DecoratedKey> partitions = new ArrayList<>();
        for (int pk = 0; pk < 2; pk++)
            partitions.add(query.metadata().partitioner.decorateKey(Int32Type.instance.decompose(pk)));
        Collections.sort(partitions);
        ClusteringIndexFilter filter = query.clusteringIndexFilter(partitions.get(0));

        long filterThenSort = perTableMetrics().queryPlanMetrics.filterThenSortQueriesCompleted.getCount();
        assertThat(hits(SortedReadCommand.hitsOfRanges(query, query.dataRange(), null, null, 5, null, 0, 0, 0))).isEqualTo(5);
        assertThat(perTableMetrics().queryPlanMetrics.filterThenSortQueriesCompleted.getCount()).isEqualTo(filterThenSort);
        assertThat(hits(SortedReadCommand.hitsOfPartitions(query, partitions, filter, new BitSet(), 5, null, 0, 0, 0))).isEqualTo(5);
        assertThat(perTableMetrics().queryPlanMetrics.filterThenSortQueriesCompleted.getCount()).isEqualTo(filterThenSort + 1);
    }

    private static int hits(SortedReadCommand command)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller))
        {
            return ((SortedReadResponse) command.createResponse(partitions, RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO)).hits.size();
        }
    }

    @Test
    public void testFallBackThatExceedsTheCap() throws Throwable
    {
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(true);
        insertCorrelatedRows();
        Injections.Counter rowReads = countOrderedRowReads();

        // the planner expects 120 of the 600 matching keys, so the filter-then-sort goes back to the ordered scan
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(200);
        assertSwitch(true, "SELECT r FROM %s WHERE r < 600 AND r2 < 600 ORDER BY last LIMIT 5", row(0), row(1), row(2), row(599), row(598));
        assertThat(rowReads.get()).isGreaterThan(1024 + 2400);
    }

    @Test
    public void testNoFallBackForKeysOfPartitions() throws Throwable
    {
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(true);
        // 350 partitions of 40 rows; the static column matches from partition 50 on, and the partition key component
        // from partition 300 on
        createTable("CREATE TABLE %s (a int, b int, ck int, s int static, num int, PRIMARY KEY ((a, b), ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex'");
        String staticIndex = createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(num) USING 'StorageAttachedIndex'");
        for (int b = 0; b < 350; b++)
        {
            int a = b < 300 ? 0 : 1;
            execute("INSERT INTO %s (a, b, s) VALUES (?, ?, ?)", a, b, b < 50 ? 0 : 1);
            for (int ck = 0; ck < 40; ck++)
                execute("INSERT INTO %s (a, b, ck, num) VALUES (?, ?, ?, ?)", a, b, ck, b * 40 + ck);
        }
        flush();
        Injections.Counter rowReads = countOrderedRowReads();

        assertSwitch(true, "SELECT b, ck FROM %s WHERE s = 1 ORDER BY num LIMIT 1", row(50, 0));
        assertThat(rowReads.get()).isGreaterThan(2000);
        rowReads.reset();
        assertSwitch(true, "SELECT b, ck FROM %s WHERE a = 1 ORDER BY num LIMIT 1", row(300, 0));
        assertThat(rowReads.get()).isGreaterThan(12000);

        // the sstable still has the static rows
        dropIndex("DROP INDEX %s." + staticIndex);
        alterTable("ALTER TABLE %s DROP s");
        rowReads.reset();
        assertSwitch(true, "SELECT b, ck FROM %s WHERE a = 1 ORDER BY num LIMIT 1", row(300, 0));
        assertThat(rowReads.get()).isGreaterThan(12000);
    }

    @Test
    public void testNoFallBackWithIncompleteLiteralWhereIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, tag text, n int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");

        String oversized = "a" + "x".repeat((int) IndexContext.MAX_STRING_TERM_SIZE + 64);
        for (int i = 0; i < 3000; i++)
        {
            String tag = i == 0 ? oversized : (i >= 2700 ? "a" : "z");
            execute("INSERT INTO %s (pk, ck, tag, n) VALUES (?, ?, ?, ?)", i / 1500, i % 1500, tag, i);
        }

        String query = "SELECT n FROM %s WHERE tag < 'b' ORDER BY n LIMIT 2";
        beforeAndAfterFlush(() -> {
            CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(false);
            assertSwitch(true, query, row(0), row(2700));
            CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(true);
            assertSwitch(true, query, row(0), row(2700));
        });

        // Oversized row flushed alone produces an EmptyIndex SSTable alongside a normal SSTable
        createTable("CREATE TABLE %s (pk int, ck int, tag text, n int, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, ck, tag, n) VALUES (0, 0, ?, 0)", oversized);
        flush();
        for (int i = 1; i < 3000; i++)
        {
            String tag = i >= 2700 ? "a" : "z";
            execute("INSERT INTO %s (pk, ck, tag, n) VALUES (?, ?, ?, ?)", i / 1500, i % 1500, tag, i);
        }
        flush();

        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(false);
        assertSwitch(true, query, row(0), row(2700));
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(true);
        assertSwitch(true, query, row(0), row(2700));
    }

    @Test
    public void testNoFallBackWithCompactTextMemtableIndexExceededAnalyzedSize()
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int, ck int, body text, n int, PRIMARY KEY (pk, ck))");
        String bodyIndex = createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' " +
                                       "WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");

        String oversizedDoc = "needle " + "word ".repeat((int) (IndexContext.maxAnalyzedSize(Version.JA) / 4) + 100);
        execute("INSERT INTO %s (pk, ck, body, n) VALUES (0, 0, ?, 0)", oversizedDoc);
        for (int i = 1; i < 3000; i++)
        {
            String body = i >= 2700 ? "needle" : "other";
            execute("INSERT INTO %s (pk, ck, body, n) VALUES (?, ?, ?, ?)", i / 1500, i % 1500, body, i);
        }

        Collection<MemtableIndex> liveMemtables = getIndexContext(bodyIndex).getLiveMemtables().values();
        assertThat(liveMemtables).hasSize(1);
        MemtableIndex live = liveMemtables.iterator().next();
        assertThat(live).isInstanceOf(CompactTextMemtableIndex.class);
        assertThat(((CompactTextMemtableIndex) live).hasSkippedTerms()).isTrue();

        String query = "SELECT n FROM %s WHERE body : 'needle' ORDER BY n LIMIT 2";
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(false);
        assertSwitch(true, query, row(0), row(2700));
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(true);
        assertSwitch(true, query, row(0), row(2700));
    }

    @Test
    public void testNoMultiPredicateOrderedScanWithOversizedLiteral() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, r int, r2 int, title text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(r) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(r2) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex'");

        String oversized = "0" + "a".repeat((int) IndexContext.MAX_STRING_TERM_SIZE + 64);
        for (int i = 0; i < 3000; i++)
        {
            String title = i == 100 ? oversized : String.format("b_%04d", i);
            execute("INSERT INTO %s (pk, ck, r, r2, title) VALUES (?, ?, ?, ?, ?)",
                    i / 1500, i % 1500, i, i, title);
        }

        String query = "SELECT pk, ck FROM %s WHERE r < 1500 AND r2 < 1500 ORDER BY title LIMIT 1";
        beforeAndAfterFlush(() -> assertSwitch(false, query, row(0, 100)));

        // An EmptyIndex SSTable (sole row had an oversized literal) also prevents switching to an ordered scan
        createTable("CREATE TABLE %s (pk int, ck int, r int, r2 int, title text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(r) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(r2) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, ck, r, r2, title) VALUES (1, 1499, 2999, 2999, ?)", oversized);
        flush();
        for (int i = 0; i < 2999; i++)
            execute("INSERT INTO %s (pk, ck, r, r2, title) VALUES (?, ?, ?, ?, ?)",
                    i / 1500, i % 1500, i, i, String.format("b_%04d", i));
        flush();
        assertSwitch(false, query, row(0, 0));
    }

    @Test
    public void testNoSinglePredicateOrderedScanWithOversizedLiteral() throws Throwable
    {
        String query = "SELECT pk, ck FROM %s WHERE tag = 'x' ORDER BY title LIMIT 1";

        // When the literal ordering index is complete (including legacy pre-ED SSTables without known skipped terms),
        // the query chooses the ordered scan both before and after flush.
        createTable("CREATE TABLE %s (pk int, ck int, tag text, title text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 3000; i++)
            execute("INSERT INTO %s (pk, ck, tag, title) VALUES (?, ?, ?, ?)",
                    i / 1500, i % 1500, i < 1500 ? "x" : "y", String.format("b_%04d", i));

        beforeAndAfterFlush(() -> assertSwitch(true, query, row(0, 0)));

        // When an oversized literal value is skipped, automatic leaf removal keeps KeysSort (both in memtable and
        // on format >= ED SSTables which record exact term counts) so the oversized row is still returned.
        if (!Version.current(KEYSPACE).onOrAfter(Version.ED))
            SAIUtil.setCurrentVersion(Version.ED);
        createTable("CREATE TABLE %s (pk int, ck int, tag text, title text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex'");

        String oversized = "0" + "a".repeat((int) IndexContext.MAX_STRING_TERM_SIZE + 64);
        for (int i = 0; i < 3000; i++)
        {
            String tag = i < 1500 ? "x" : "y";
            String title = i == 100 ? oversized : String.format("b_%04d", i);
            execute("INSERT INTO %s (pk, ck, tag, title) VALUES (?, ?, ?, ?)",
                    i / 1500, i % 1500, tag, title);
        }

        beforeAndAfterFlush(() -> assertSwitch(false, query, row(0, 100)));
    }

    @Test
    public void testNoFallBackForIsNullWithDroppedStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, tag text, last int, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(last) USING 'StorageAttachedIndex'");

        // SSTable 1 holds static rows and 3000 non-null rows sorting first
        for (int pk = 0; pk < 2; pk++)
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, 1);
        for (int i = 0; i < 3000; i++)
            execute("INSERT INTO %s (pk, ck, tag, last) VALUES (?, ?, 'v', ?)", i / 1500, i % 1500, i);
        flush();

        // SSTable 2 holds static rows and 10 null-tag rows sorting after the 3000 non-null rows
        for (int pk = 0; pk < 2; pk++)
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, 2);
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, ck, last) VALUES (?, ?, ?)", i / 5, 1500 + (i % 5), 5000 + i);
        flush();

        execute("ALTER TABLE %s DROP s");
        Injections.Counter rowReads = countOrderedRowReads();
        assertSwitch(true, "SELECT pk, ck FROM %s WHERE tag IS NULL ORDER BY last LIMIT 5",
                     row(0, 1500), row(0, 1501), row(0, 1502), row(0, 1503), row(0, 1504));
        assertThat(rowReads.get()).isGreaterThan(2900);
    }

    @Test
    public void testExactBudgetBoundaryPagingAndPerPartitionLimit() throws Throwable
    {
        insertCorrelatedRows();

        // Put the 4th and 5th matching rows at sorted positions 1022 and 1023 (the 1024th key) to test the exact boundary
        execute("UPDATE %s SET r = 249 WHERE pk = 1 AND ck = 480");
        execute("UPDATE %s SET r = 250 WHERE pk = 1 AND ck = 479");
        flush();

        Injections.Counter rowReads = countOrderedRowReads();
        assertSwitch(true, "SELECT r FROM %s WHERE r < 300 ORDER BY last LIMIT 5",
                     row(0), row(1), row(2), row(249), row(250));
        assertThat(rowReads.get()).isEqualTo(1024L);

        rowReads.reset();
        assertSwitch(false, "SELECT r FROM %s WHERE r < 300 ORDER BY last LIMIT 6",
                     row(0), row(1), row(2), row(249), row(250), row(299));
        assertThat(rowReads.get()).isBetween(1024L, 1060L);

        // PER PARTITION LIMIT with fallback returns the same rows as without fallback
        String perPartitionQuery = "SELECT pk, r FROM %s WHERE r < 300 ORDER BY last PER PARTITION LIMIT 4 LIMIT 6";
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(false);
        Object[][] expectedPerPartition = getRows(execute(perPartitionQuery));
        CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.setBoolean(true);
        assertSwitch(false, perPartitionQuery, expectedPerPartition);

        // Paged ORDER BY stays sort-then-filter on page 1 and falls back on page 2 past the cursor
        CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING.setBoolean(true);
        TableQueryMetrics.PerTable.QueryPlanMetrics planMetrics = perTableMetrics().queryPlanMetrics;
        long filterThenSortBefore = planMetrics.filterThenSortQueriesCompleted.getCount();
        long sortThenFilterBefore = planMetrics.sortThenFilterQueriesCompleted.getCount();

        ResultSet rs = executeNetWithPaging("SELECT r FROM %s WHERE r < 300 ORDER BY last", 3);
        List<Integer> paged = new ArrayList<>();
        for (Row row : rs)
            paged.add(row.getInt("r"));

        assertThat(paged).hasSize(302);
        assertThat(paged.subList(0, 6)).containsExactly(0, 1, 2, 249, 250, 299);
        assertThat(planMetrics.sortThenFilterQueriesCompleted.getCount() - sortThenFilterBefore).isGreaterThanOrEqualTo(1L);
        assertThat(planMetrics.filterThenSortQueriesCompleted.getCount() - filterThenSortBefore).isGreaterThanOrEqualTo(1L);
    }

    @Test
    public void testSortLookupsStopAtTimeout() throws Throwable
    {
        insertRows();
        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY str_val LIMIT 3" + FILTER_THEN_SORT;

        // 6 matching keys in the memtable, then in an SSTable
        Injections.Counter cellReads = timeOutAt(newInvokePoint().onClass(TrieMemtableIndex.class).onMethod("getCellForKey"));
        assertTimesOut(query);
        assertThat(cellReads.get()).isLessThan(6);

        flush();
        Injections.Counter rowReads = timeOutAt(newInvokePoint().onClass(IndexSearcher.class).onMethod("encode"));
        assertTimesOut(query);
        assertThat(rowReads.get()).isLessThan(6);
    }

    @Test
    public void testSkippedKeysStopAtTimeout() throws Throwable
    {
        insertRows();
        flush();
        Injections.Counter skips = timeOutAt(newInvokePoint().onClass(StorageAttachedIndexSearcher.ScoreOrderedResultRetriever.class)
                                                             .onMethod("isInRange"));

        // the ordered scan returns the 6 keys of partition 1 first
        assertTimesOut("SELECT pk, ck FROM %s WHERE pk = 0 AND val = 0 ORDER BY str_val LIMIT 3" + SORT_THEN_FILTER);
        assertThat(skips.get()).isLessThan(6);
    }

    @Test
    public void testBm25DocumentReadsStopAtTimeout() throws Throwable
    {
        insertDocumentRows();
        Injections.Counter documents = timeOutAt(newInvokePoint().onClass(InvertedIndexSearcher.class).onMethod("readColumn"));

        // 5 matching keys in each SSTable
        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT 3" + FILTER_THEN_SORT);
        assertThat(documents.get()).isLessThan(5);
    }

    @Test
    public void testBm25OrderedScanStopsAtTimeout() throws Throwable
    {
        insertDocumentRows();
        Injections.Counter lengths = timeOutAt(newInvokePoint().onClass(DocLengthsReader.class).onMethod("get"));

        // 10 documents in each SSTable
        assertTimesOut("SELECT pk FROM %s ORDER BY doc BM25 OF 'apple' LIMIT 3");
        assertThat(lengths.get()).isLessThan(10);
    }

    @Test
    public void testBm25ScoringStopsAtTimeout() throws Throwable
    {
        // one SSTable with more documents than a check interval
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s(doc) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int pk = 0; pk < 1100; pk++)
            execute("INSERT INTO %s (pk, doc) VALUES (?, 'apple')", pk);
        flush();
        Injections.Counter scores = timeOutAt(newInvokePoint().onClass(BM25Utils.class).onMethod("scoreDoc"), 2);

        assertTimesOut("SELECT pk FROM %s ORDER BY doc BM25 OF 'apple' LIMIT 3");
        assertThat(scores.get()).isLessThanOrEqualTo(2 + 1024);
    }

    @Test
    public void testAnnKeyMappingStopsAtTimeout() throws Throwable
    {
        insertVectorRows();
        Injections.Counter mappings = timeOutAt(newInvokePoint().onClass(V2VectorIndexSearcher.class)
                                                                .onMethod("flatmapPrimaryKeysToBitsAndRows")
                                                                .at("INVOKE PrimaryKeyMap.exactRowIdOrInvertedCeiling"));

        // 10 matching keys
        assertTimesOut("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT);
        assertThat(mappings.get()).isLessThan(10);
    }

    @Test
    public void testBm25PostingsIntersectionStopsAtTimeout() throws Throwable
    {
        insertInterleavedDocumentRows(true);
        Injections.Counter advances = timeOutAt(newInvokePoint().onClass(PostingsReader.class).onMethod("advance"));

        assertTimesOut("SELECT ck FROM %s ORDER BY doc BM25 OF 'apple pear' LIMIT 1");
        assertThat(advances.get()).isLessThanOrEqualTo(1024);
    }

    @Test
    public void testBm25MemtableIntersectionStopsAtTimeout() throws Throwable
    {
        insertInterleavedDocumentRows(false);
        Injections.Counter skips = timeOutAt(newInvokePoint().onClass("org.apache.cassandra.index.sai.memory.TrieMemoryIndex$SortedSetKeyRangeIterator")
                                                             .onMethod("performSkipTo"));

        assertTimesOut("SELECT ck FROM %s ORDER BY doc BM25 OF 'apple pear' LIMIT 1");
        assertThat(skips.get()).isLessThanOrEqualTo(1024);
    }

    @Test
    public void testAnnSegmentSearchesStopAtTimeout() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, vec vector<float, 2>)");
        for (int pk = 0; pk < 40; pk++)
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", pk, vector((float) pk, 1f));
        flush();
        // an index of 3 segments
        long lastValidSegmentRowId = SegmentBuilder.updateLastValidSegmentRowId(17);
        try
        {
            createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(lastValidSegmentRowId);
        }
        Injections.Counter searches = timeOutAt(newInvokePoint().onClass(CassandraDiskAnn.class).onMethod("search"));

        assertTimesOut("SELECT pk FROM %s ORDER BY vec ANN OF [1, 1] LIMIT 1");
        assertThat(searches.get()).isLessThan(3);
    }

    @Test
    public void testSlowQueryLogAfterSwitchReleasesIndexes()
    {
        String docIndex = insertDocumentRows();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(9);
        CassandraRelevantProperties.SAI_QUERY_PLAN_METRICS_ENABLED.setBoolean(false);

        // a slow query logs its plan once it has completed and released its indexes
        ReadCommand command = parseReadCommand("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT 3" + FILTER_THEN_SORT);
        command.setMonitoringTime(approxTime.now() - SECONDS.toNanos(1), false, SECONDS.toNanos(30), 1);
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            command.createResponse(iterator, controller.getRepairedDataInfo());
        }
        assertThat(command.isSlow()).isTrue();
        command.complete();

        Collection<SSTableIndex> indexes = getIndexContext(docIndex).getView().getIndexes();
        assertThat(indexes).isNotEmpty();
        dropIndex("DROP INDEX %s." + docIndex);
        for (SSTableIndex index : indexes)
            assertThat(index.isReleased()).isTrue();
    }

    @Test
    public void testIndexSearchStoppedAtTimeoutClosesPostings() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, str_val text)");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, str_val) VALUES (0, 'a')");
        flush();
        TrackingIndexFileUtils inputs = new TrackingIndexFileUtils(IndexFileUtils.DEFAULT_WRITER_OPTION);
        IndexFileUtils.setOverrideInstance(inputs);
        try
        {
            // the search of the SSTable index times out as it reads its first key, after it has opened the postings
            timeOutAt(newInvokePoint().onClass(IndexSearcher.class).onMethod("toPrimaryKeyIterator"));

            assertTimesOut("SELECT pk FROM %s WHERE str_val = 'a'");
            assertThat(inputs.getOpenInputs()).isEmpty();
        }
        finally
        {
            IndexFileUtils.setOverrideInstance(null);
        }
    }
}
