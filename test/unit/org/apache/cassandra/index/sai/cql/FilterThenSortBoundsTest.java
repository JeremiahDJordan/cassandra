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
import java.util.Comparator;
import java.util.List;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.PostingListKeyRangeIterator;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.AbstractSSTableIterator;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that an ORDER BY query executed as filter-then-sort returns the same rows as sort-then-filter, that ANN
 * returns the closest matching rows whatever the number of matching keys, and that each way of sorting stops at the
 * query timeout.
 */
public class FilterThenSortBoundsTest extends SAITester
{
    private static final int ROWS = 3000;
    private static final int LIMIT = 10;
    private static final String FILTER_THEN_SORT = " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}";
    private static final String SORT_THEN_FILTER = " WITH optimizer_options = {'hybrid_sort_order': 'sort_then_filter'}";

    private static volatile boolean deadlinePassed;

    private final int globalBruteForceRows = V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS;
    private final int memtableBruteForceRows = VectorMemtableIndex.GLOBAL_BRUTE_FORCE_ROWS;

    @After
    public void restoreDefaults()
    {
        V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS = globalBruteForceRows;
        VectorMemtableIndex.GLOBAL_BRUTE_FORCE_ROWS = memtableBruteForceRows;
        SAIUtil.resetCurrentVersion();
    }

    public static void passDeadline()
    {
        deadlinePassed = true;
    }

    public static boolean isDeadlinePassed()
    {
        return deadlinePassed;
    }

    /**
     * Half of the rows match {@code val = 0}; the first half of the table is flushed, the rest is in the memtable.
     */
    private void insertRows(boolean flushAll)
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, str_val text)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        for (int i = 0; i < ROWS; i++)
        {
            execute("INSERT INTO %s (pk, val, str_val) VALUES (?, ?, ?)", i, i % 2, String.format("%06d", ROWS - i));
            if (i == ROWS / 2)
                flush();
        }
        if (flushAll)
            flush();
    }

    private Object[][] expectedRows(boolean ascending)
    {
        // str_val decreases with pk, and only even pks match
        List<Object[]> rows = new ArrayList<>();
        int lastEven = (ROWS - 1) & ~1;
        for (int i = 0; i < LIMIT; i++)
            rows.add(row(ascending ? lastEven - 2 * i : 2 * i));
        return rows.toArray(new Object[0][]);
    }

    /**
     * Four partitions of 50 rows; {@code val = 0} matches the even clustering keys, and the vectors are closer to
     * {@code [0, 1]} the lower the partition and clustering keys.
     */
    private void insertVectorRows()
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int pk = 0; pk < 4; pk++)
            for (int ck = 0; ck < 50; ck++)
                execute("INSERT INTO %s (pk, ck, val, vec) VALUES (?, ?, ?, ?)", pk, ck, ck % 2, vector((float) (pk * 50 + ck), 1f));
        flush();
    }

    /**
     * Ten partitions of 50 rows; {@code val = 0} matches the even clustering keys, and {@code str_val} increases
     * with the partition and clustering keys.
     */
    private void insertPartitionRows()
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, str_val text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 10; pk++)
            for (int ck = 0; ck < 50; ck++)
                execute("INSERT INTO %s (pk, ck, val, str_val) VALUES (?, ?, ?, ?)", pk, ck, ck % 2, String.format("%06d", pk * 50 + ck));
        flush();
    }

    /**
     * 200 rows of an index written in version ED, in two sstables; {@code val = 0} matches the even pks, and the
     * documents get longer, so score lower for {@code apple}, the higher the pk.
     */
    private void insertDocumentRows()
    {
        SAIUtil.setCurrentVersion(Version.ED);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(doc) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int i = 0; i < 200; i++)
        {
            execute("INSERT INTO %s (pk, val, doc) VALUES (?, ?, ?)", i, i % 2, "apple" + " x".repeat(i));
            if (i == 100)
                flush();
        }
        flush();
    }

    /**
     * {@link #ROWS} rows in one sstable with an index written in version EC, which doesn't store the term count of
     * its segments; {@code val = 0} matches the even pks.
     */
    private void insertOldDocumentRows()
    {
        SAIUtil.setCurrentVersion(Version.EC);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(doc) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (pk, val, doc) VALUES (?, ?, ?)", i, i % 2, "apple " + i);
        flush();
    }

    /**
     * Makes every timeout check fail once the given invoke point has been reached, as if the query timed out there.
     *
     * @return the number of times the invoke point is reached
     */
    private Injections.Counter timeOutAt(Supplier<InvokePointBuilder> read) throws Throwable
    {
        deadlinePassed = false;
        String test = FilterThenSortBoundsTest.class.getName();
        Injection deadline = Injections.newCustom("deadline")
                                       .add(read.get())
                                       .add(newActionBuilder().actions().doAction(test + ".passDeadline()"))
                                       .build();
        Injection timeout = Injections.newCustom("timeout")
                                      .add(newInvokePoint().onClass(QueryContext.class).onMethod("checkpoint"))
                                      .add(newActionBuilder().conditions().when(test + ".isDeadlinePassed()")
                                                             .actions().doThrow(Expression.newInstance(AbortedOperationException.class).args()))
                                      .build();
        Injections.Counter reads = Injections.newCounter("reads").add(read.get()).build();
        Injections.inject(deadline, timeout, reads);
        return reads;
    }

    private static InvokePointBuilder partitionRead()
    {
        return newInvokePoint().onClass(QueryController.class)
                               .onMethod("getPartition", "java.util.List", "org.apache.cassandra.db.ColumnFamilyStore$ViewFragment",
                                         "org.apache.cassandra.db.ReadExecutionController");
    }

    private void assertTimesOut(String query)
    {
        assertThatThrownBy(() -> execute(query)).isInstanceOf(ReadTimeoutException.class);
    }

    @Test
    public void testFilterThenSortResults()
    {
        insertRows(false);

        String asc = "SELECT pk FROM %s WHERE val = 0 ORDER BY str_val ASC LIMIT " + LIMIT;
        String desc = "SELECT pk FROM %s WHERE val = 0 ORDER BY str_val DESC LIMIT " + LIMIT;

        assertRows(execute(asc + FILTER_THEN_SORT), expectedRows(true));
        assertRows(execute(desc + FILTER_THEN_SORT), expectedRows(false));
        assertRows(execute(asc + SORT_THEN_FILTER), expectedRows(true));
        assertRows(execute(desc + SORT_THEN_FILTER), expectedRows(false));

        // overwritten rows are ordered by their live value
        execute("UPDATE %s SET str_val = '000000' WHERE pk = 0");
        execute("UPDATE %s SET val = 1 WHERE pk = 2998");
        flush();
        // after these updates pk 2998, the first row, doesn't match, and pk 0 sorts first
        Object[][] expected = expectedRows(true);
        expected[0] = row(0);
        assertRows(execute(asc + FILTER_THEN_SORT), expected);
        assertRows(execute(asc + SORT_THEN_FILTER), expected);

        assertRows(execute("SELECT pk FROM %s WHERE val = 0 AND pk = 4 ORDER BY str_val ASC LIMIT " + LIMIT + FILTER_THEN_SORT),
                   row(4));
    }

    @Test
    public void testFilterThenSortWithDeletions()
    {
        // ten partitions of 250 rows, str_val decreasing with the primary key, val = 0 for even clustering keys, so
        // that each partition has more matching keys than a partition read batch
        createTable("CREATE TABLE %s (pk int, ck int, val int, str_val text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 10; pk++)
        {
            for (int ck = 0; ck < 250; ck++)
                execute("INSERT INTO %s (pk, ck, val, str_val) VALUES (?, ?, ?, ?)", pk, ck, ck % 2, String.format("%06d", 100000 - 250 * pk - ck));
            if (pk == 4)
                flush();
        }
        flush();

        // the 100th matching key of a partition is ck 198
        execute("UPDATE %s SET str_val = '000000' WHERE pk = 0 AND ck = 2");
        execute("DELETE FROM %s WHERE pk = 9 AND ck = 248");
        execute("DELETE FROM %s WHERE pk = 9 AND ck >= 190 AND ck < 210");
        flush();
        execute("DELETE FROM %s WHERE pk = 8");
        execute("UPDATE %s SET val = 1 WHERE pk = 9 AND ck = 188");
        execute("INSERT INTO %s (pk, ck, val, str_val) VALUES (7, 1, 0, '000001')");

        for (String order : new String[]{ FILTER_THEN_SORT, SORT_THEN_FILTER })
        {
            assertRows(execute("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY str_val ASC LIMIT 5" + order),
                       row(0, 2), row(7, 1), row(9, 246), row(9, 244), row(9, 242));
            assertRows(execute("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY str_val DESC LIMIT 5" + order),
                       row(0, 0), row(0, 4), row(0, 6), row(0, 8), row(0, 10));
            assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 9 AND val = 0 ORDER BY str_val ASC LIMIT 3" + order),
                       row(9, 246), row(9, 244), row(9, 242));
            assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 9 AND ck < 212 AND val = 0 ORDER BY str_val ASC LIMIT 3" + order),
                       row(9, 210), row(9, 186), row(9, 184));
            assertEmpty(execute("SELECT pk, ck FROM %s WHERE pk = 8 AND val = 0 ORDER BY str_val ASC LIMIT 3" + order));
        }
    }

    @Test
    public void testEmptyOrderingValuesAreNotOrdered()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, o int)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(o) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 1000; i++)
            execute("INSERT INTO %s (pk, val, o) VALUES (?, 0, ?)", i, i);
        flush();
        // the index doesn't hold empty values, so these rows aren't ordered by either way of sorting
        for (int i = 0; i < 1000; i += 100)
            execute("UPDATE %s SET o = blobAsInt(0x) WHERE pk = ?", i);

        for (String order : new String[]{ FILTER_THEN_SORT, SORT_THEN_FILTER })
            assertRows(execute("SELECT pk FROM %s WHERE val = 0 ORDER BY o ASC LIMIT 3" + order), row(1), row(2), row(3));
    }

    @Test
    public void testNaNOrderingValues()
    {
        for (String type : new String[]{ "double", "float" })
        {
            String negativeNaN = type.equals("double") ? "blobAsDouble(0xfff8000000000000)" : "blobAsFloat(0xffc00000)";
            for (boolean flush : new boolean[]{ false, true })
            {
                createTable("CREATE TABLE %s (pk int, ck int, val int, o " + type + ", PRIMARY KEY (pk, ck))");
                createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
                createIndex("CREATE CUSTOM INDEX ON %s(o) USING 'StorageAttachedIndex'");
                for (int ck = 0; ck < 300; ck++)
                    execute("INSERT INTO %s (pk, ck, val, o) VALUES (0, ?, 0, " + ck + ")", ck);
                execute("UPDATE %s SET o = Infinity WHERE pk = 0 AND ck = 50");
                execute("UPDATE %s SET o = " + negativeNaN + " WHERE pk = 0 AND ck = 100");
                execute("UPDATE %s SET o = NaN WHERE pk = 0 AND ck = 200");
                execute("UPDATE %s SET o = -Infinity WHERE pk = 0 AND ck = 250");
                if (flush)
                    flush();

                // the rows are selected in the order of the index terms, where a NaN with the sign bit set comes
                // first and a NaN without it last, and returned in the order of the type, where both come last
                for (String order : new String[]{ FILTER_THEN_SORT, SORT_THEN_FILTER })
                {
                    assertRows(execute("SELECT ck FROM %s WHERE val = 0 ORDER BY o ASC LIMIT 3" + order), row(250), row(0), row(100));
                    assertRows(execute("SELECT ck FROM %s WHERE val = 0 ORDER BY o DESC LIMIT 3" + order), row(200), row(50), row(299));
                }
            }
        }
    }

    @Test
    public void testAnnFilterThenSortResults()
    {
        // 30 partitions of 100 rows over four sstables, val a permutation of the row numbers
        int rows = 3000;
        createTable("CREATE TABLE %s (pk int, ck int, val int, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        disableCompaction();
        float[] position = new float[rows];
        int[] value = new int[rows];
        boolean[] deleted = new boolean[rows];
        for (int i = 0; i < rows; i++)
        {
            position[i] = i;
            value[i] = (i * 7) % rows;
            execute("INSERT INTO %s (pk, ck, val, vec) VALUES (?, ?, ?, ?)", i / 100, i % 100, value[i], vector(position[i], 1f));
            if (i == 999 || i == 1999 || i == 2499)
                flush();
        }
        flush();
        // move some vectors into a newer sstable and others into the memtable, then delete rows and change values
        for (int i = 0; i < rows; i += 11)
        {
            position[i] = rows - i + 0.25f;
            execute("UPDATE %s SET vec = ? WHERE pk = ? AND ck = ?", vector(position[i], 1f), i / 100, i % 100);
        }
        flush();
        for (int i = 7; i < rows; i += 23)
        {
            position[i] = rows - i + 0.5f;
            execute("UPDATE %s SET vec = ? WHERE pk = ? AND ck = ?", vector(position[i], 1f), i / 100, i % 100);
        }
        for (int i = 5; i < rows; i += 13)
        {
            deleted[i] = true;
            execute("DELETE FROM %s WHERE pk = ? AND ck = ?", i / 100, i % 100);
        }
        for (int i = 3; i < rows; i += 17)
        {
            value[i] = rows + i;
            execute("UPDATE %s SET val = ? WHERE pk = ? AND ck = ?", value[i], i / 100, i % 100);
        }

        float x = 1500.1f;
        Function<String, String> query = restriction -> "SELECT pk, ck FROM %s WHERE " + restriction + "val < ? ORDER BY vec ANN OF [" + x + ", 1] LIMIT " + LIMIT + FILTER_THEN_SORT;
        long minToken = Math.min(tokenOf(5), tokenOf(20));
        long maxToken = Math.max(tokenOf(5), tokenOf(20));
        String tokenRange = String.format("token(pk) > %d AND token(pk) <= %d AND ", minToken, maxToken);

        // brute force where it is cheaper, and the graph search only
        for (int bruteForceRows : new int[]{ Integer.MAX_VALUE, 0 })
        {
            V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS = bruteForceRows;
            VectorMemtableIndex.GLOBAL_BRUTE_FORCE_ROWS = bruteForceRows;
            for (int matching : new int[]{ 1, 10, 100, 1000, rows })
            {
                IntPredicate matches = i -> !deleted[i] && value[i] < matching;
                assertRows(execute(query.apply(""), matching),
                           closestRows(rows, matches, position, x));
                assertRows(execute(query.apply("pk = 12 AND "), matching),
                           closestRows(rows, i -> i / 100 == 12 && matches.test(i), position, x));
                assertRows(execute(query.apply("pk = 12 AND ck < 50 AND "), matching),
                           closestRows(rows, i -> i / 100 == 12 && i % 100 < 50 && matches.test(i), position, x));
                assertRows(execute(query.apply(tokenRange), matching),
                           closestRows(rows, i -> tokenOf(i / 100) > minToken && tokenOf(i / 100) <= maxToken && matches.test(i), position, x));
            }
        }
    }

    @Test
    public void testAnnStaticKeyMatchesVectorRowOfItsPartition()
    {
        for (Version version : new Version[]{ Version.EC, Version.GA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (pk int, ck int, s int static, v vector<float, 2>, PRIMARY KEY (pk, ck))");
            createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
            disableCompaction();
            // the only vector row of the partition in one sstable, its static column in another
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, [1, 1])");
            flush();
            execute("UPDATE %s SET s = 1 WHERE pk = 0");
            flush();
            assertRows(execute("SELECT pk, ck FROM %s WHERE s = 1 ORDER BY v ANN OF [1, 1] LIMIT " + LIMIT + FILTER_THEN_SORT),
                       row(0, 0));
        }
    }

    @Test
    public void testAnnFilterThenSortOverSegments()
    {
        // 10 partitions of 100 rows in one sstable, val a permutation of the row numbers; the vector index, built over
        // the existing data, has five segments
        int rows = 1000;
        createTable("CREATE TABLE %s (pk int, ck int, val int, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        disableCompaction();
        float[] position = new float[rows];
        int[] value = new int[rows];
        for (int i = 0; i < rows; i++)
        {
            position[i] = i;
            value[i] = (i * 7) % rows;
            execute("INSERT INTO %s (pk, ck, val, vec) VALUES (?, ?, ?, ?)", i / 100, i % 100, value[i], vector(position[i], 1f));
        }
        flush();
        SegmentBuilder.updateLastValidSegmentRowId(199);
        String vecIndex = createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        SegmentBuilder.updateLastValidSegmentRowId(-1);
        assertThat(getIndexContext(vecIndex).getView().getIndexes().iterator().next().getSegments()).hasSize(5);

        float x = 500.1f;
        // a rerank_k above the rows of a segment makes each segment score its matching rows by brute force
        String query = "SELECT pk, ck FROM %s WHERE val < ? ORDER BY vec ANN OF [" + x + ", 1] LIMIT " + LIMIT +
                       FILTER_THEN_SORT + " AND ann_options = {'rerank_k': 1000}";
        for (int matching : new int[]{ 1, 10, 100, rows })
        {
            IntPredicate matches = i -> value[i] < matching;
            assertRows(execute(query, matching), closestRows(rows, matches, position, x));

            // a graph built over existing data can leave a node unreachable, so the graph search is only checked for
            // returning matching rows by distance
            V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS = 0;
            UntypedResultSet result = execute(query, matching);
            V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS = globalBruteForceRows;
            assertThat(result.size()).isBetween(1, LIMIT);
            float distance = 0;
            for (UntypedResultSet.Row row : result)
            {
                int i = row.getInt("pk") * 100 + row.getInt("ck");
                assertThat(matches.test(i)).isTrue();
                assertThat(Math.abs(position[i] - x)).isGreaterThanOrEqualTo(distance);
                distance = Math.abs(position[i] - x);
            }
        }
    }

    private static long tokenOf(int pk)
    {
        return Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(pk)).getLongValue();
    }

    private static Object[][] closestRows(int rows, IntPredicate matches, float[] position, float x)
    {
        return IntStream.range(0, rows)
                        .filter(matches)
                        .boxed()
                        .sorted(Comparator.comparingDouble(i -> Math.abs(position[i] - x)))
                        .limit(LIMIT)
                        .map(i -> row(i / 100, i % 100))
                        .toArray(Object[][]::new);
    }

    @Test
    public void testRowReadsStopAtTimeout() throws Throwable
    {
        insertRows(true);
        Injections.Counter reads = timeOutAt(FilterThenSortBoundsTest::partitionRead);

        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY str_val ASC LIMIT " + LIMIT + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testBm25TermCountStopsAtTimeout() throws Throwable
    {
        insertOldDocumentRows();
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(DocLengthsReader.class)
                                                                    .onMethod("sum")
                                                                    .at("INVOKE IndexInputReader.readInt"));

        // the document lengths are summed with a timeout check every 1024 rows
        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT " + LIMIT + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1024);
    }

    @Test
    public void testAnnKeyMappingTimeoutReleasesIndexesOnce() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, vec vector<float, 2>)");
        String valIndex = createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        String vecIndex = createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (pk, val, vec) VALUES (?, 0, ?)", i, vector((float) i, 1f));
        flush();
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(V2VectorIndexSearcher.class.getName() + "$ResultsCollector")
                                                                    .onMethod("flatmapPrimaryKeysToBitsAndRows")
                                                                    .at("INVOKE PrimaryKeyMap.exactRowIdOrInvertedCeiling"));

        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT;
        assertTimesOut(query);
        assertThat(reads.get()).isEqualTo(1);
        for (String indexName : new String[]{ valIndex, vecIndex })
            for (SSTableIndex index : getIndexContext(indexName).getView())
                assertThat(index.isReleased()).isFalse();

        Injections.deleteAll();
        assertRows(execute(query), row(0), row(1), row(2));
    }

    @Test
    public void testTimedOutPartitionReadClosesTheSSTableIterator() throws Throwable
    {
        // one sstable, so that each partition read returns the iterator of that sstable
        insertPartitionRows();
        Injections.Counter reads = timeOutAt(FilterThenSortBoundsTest::partitionRead);
        Injections.Counter opened = Injections.newCounter("opened")
                                              .add(newInvokePoint().onClass(AbstractSSTableIterator.class).onMethod("<init>"))
                                              .build();
        Injections.Counter closed = Injections.newCounter("closed")
                                              .add(newInvokePoint().onClass(AbstractSSTableIterator.class).onMethod("close"))
                                              .build();
        Injections.inject(opened, closed);

        assertTimesOut("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY str_val LIMIT 3" + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
        assertThat(opened.get()).isEqualTo(1);
        assertThat(closed.get()).isEqualTo(1);
    }

    @Test
    public void testFailedBm25StatisticsCloseTheKeys() throws Throwable
    {
        insertDocumentRows();
        Injection failingStatistics = Injections.newCustom("failing_statistics")
                                                .add(newInvokePoint().onClass(QueryController.class).onMethod("computeBm25Statistics"))
                                                .add(newActionBuilder().actions().doThrow(Expression.newInstance(AbortedOperationException.class).args()))
                                                .build();
        Injections.Counter opened = Injections.newCounter("opened")
                                              .add(newInvokePoint().onClass(PostingListKeyRangeIterator.class).onMethod("<init>"))
                                              .build();
        Injections.Counter closed = Injections.newCounter("closed")
                                              .add(newInvokePoint().onClass(PostingListKeyRangeIterator.class).onMethod("close"))
                                              .build();
        Injections.inject(failingStatistics, opened, closed);

        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT " + LIMIT + FILTER_THEN_SORT);
        assertThat(opened.get()).isPositive();
        assertThat(closed.get()).isEqualTo(opened.get());
    }

    @Test
    public void testSkippedKeysStopAtTimeout() throws Throwable
    {
        insertPartitionRows();
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(StorageAttachedIndexSearcher.ScoreOrderedResultRetriever.class)
                                                                    .onMethod("isInRange"));

        // the ordered scan returns the keys of the other partitions first; a single partition read reports the
        // aborted local read as a failure
        assertThatThrownBy(() -> execute("SELECT pk, ck FROM %s WHERE pk = 9 AND val = 0 ORDER BY str_val LIMIT 3" + SORT_THEN_FILTER))
        .isInstanceOf(ReadFailureException.class);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testBm25OrderedScanStopsAtTimeout() throws Throwable
    {
        insertDocumentRows();
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(DocLengthsReader.class).onMethod("get"));

        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT " + LIMIT + SORT_THEN_FILTER);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testBm25ScoringStopsAtTimeout() throws Throwable
    {
        insertDocumentRows();
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(BM25Utils.class).onMethod("scoreDoc"));

        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT " + LIMIT + SORT_THEN_FILTER);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testSSTableAnnBruteForceStopsAtTimeout() throws Throwable
    {
        insertVectorRows();
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass("org.apache.cassandra.index.sai.utils.SegmentRowIdOrdinalPairs$1")
                                                                    .onMethod("topScore"));

        assertTimesOut("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testMemtableAnnKeyMappingStopsAtTimeout() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int ck = 0; ck < 200; ck++)
            execute("INSERT INTO %s (pk, ck, val, vec) VALUES (?, ?, ?, ?)", 0, ck, ck % 2, vector((float) ck, 1f));
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(CassandraOnHeapGraph.class).onMethod("vectorForKey"));

        assertTimesOut("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testAnnSegmentSearchesStopAtTimeout() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, vec vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        disableCompaction();
        for (int sstable = 0; sstable < 3; sstable++)
        {
            for (int i = sstable * 100; i < (sstable + 1) * 100; i++)
                execute("INSERT INTO %s (pk, val, vec) VALUES (?, 0, ?)", i, vector((float) i, 1f));
            flush();
        }
        Injections.Counter searches = timeOutAt(() -> newInvokePoint().onClass(V2VectorIndexSearcher.class.getName() + "$ResultsCollector")
                                                                       .onMethod("orderResults"));

        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT);
        assertThat(searches.get()).isEqualTo(1);
    }

    @Test
    public void testPartitionReadsSkipSSTablesNotHoldingTheKey() throws Throwable
    {
        // four sstables with disjoint key ranges; the even pks match
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, num int)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(num) USING 'StorageAttachedIndex'");
        disableCompaction();
        int[] pks = IntStream.range(0, 400).boxed().sorted(Comparator.comparingLong(FilterThenSortBoundsTest::tokenOf)).mapToInt(i -> i).toArray();
        for (int i = 0; i < pks.length; i++)
        {
            execute("INSERT INTO %s (pk, val, num) VALUES (?, ?, ?)", pks[i], pks[i] % 2, pks[i]);
            if (i % 100 == 99)
                flush();
        }
        Injections.Counter skipped = Injections.newCounter("skipped")
                                               .add(newInvokePoint().onClass(SSTableReader.class).onMethod("notifySkipped"))
                                               .build();
        Injections.inject(skipped);

        Object[][] expected = IntStream.range(0, LIMIT).mapToObj(i -> row(2 * i)).toArray(Object[][]::new);
        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY num LIMIT " + LIMIT;
        assertRows(execute(query + SORT_THEN_FILTER), expected);
        assertRows(execute(query + FILTER_THEN_SORT), expected);
        assertThat(skipped.get()).isZero();
    }
}
