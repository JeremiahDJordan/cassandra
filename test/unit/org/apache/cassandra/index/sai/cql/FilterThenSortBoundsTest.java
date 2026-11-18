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
import java.util.UUID;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.function.IntPredicate;
import java.util.function.IntUnaryOperator;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.AbstractShardedMemtable;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.PostingListKeyRangeIterator;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.InvertedIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.disk.vector.WholeGraphSearch;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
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
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.db.memtable.AbstractShardedMemtable.SHARDED_MEMTABLE_CONFIG;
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
    private static final int PARTITION_ROWS = ROWS / 2;
    private static final String FILTER_THEN_SORT = " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}";
    private static final String SORT_THEN_FILTER = " WITH optimizer_options = {'hybrid_sort_order': 'sort_then_filter'}";
    private static final String ORDERING_RANGE_KEYS = StorageAttachedIndexSearcher.class.getName() + "$OrderingRangeKeys";

    private static volatile boolean deadlinePassed;

    private String rIndex;
    private String oIndex;
    private String oCorrIndex;

    private final int globalBruteForceRows = V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS;
    private final int memtableBruteForceRows = VectorMemtableIndex.GLOBAL_BRUTE_FORCE_ROWS;
    private final int memtableShardCount = AbstractShardedMemtable.getDefaultShardCount();

    @BeforeClass
    public static void setupNetwork()
    {
        requireNetwork();
    }

    @After
    public void restoreDefaults()
    {
        V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS = globalBruteForceRows;
        VectorMemtableIndex.GLOBAL_BRUTE_FORCE_ROWS = memtableBruteForceRows;
        SHARDED_MEMTABLE_CONFIG.setDefaultShardCount(Integer.toString(memtableShardCount));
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
     * {@link #ROWS} rows in one sstable with an index written in the given version; {@code val = 0} matches the even
     * pks.
     */
    private void insertManyDocumentRows(Version version)
    {
        SAIUtil.setCurrentVersion(version);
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

    /**
     * Five partitions of 1000 rows and 200 partitions of 10 rows over three sstables, an sstable of overwritten values
     * and the memtable, with deleted and no longer matching rows. {@code val = 0} matches the even rows, {@code o}
     * has five rows per value in an order unrelated to the primary key and some empty values, {@code d} and {@code f}
     * have negative values and NaNs with and without the sign bit, {@code seq} decreases with the clustering key, and
     * more than ten matching rows tie for the first value of {@code o} in each direction.
     */
    @Test
    public void testOrderingRangeResults() throws Throwable
    {
        int rows = 7000;
        // u and t hold uuids and time uuids in the order of uo, the value of o before it is made empty
        int[] pk = new int[rows], ck = new int[rows], val = new int[rows], o = new int[rows], seq = new int[rows], uo = new int[rows];
        double[] d = new double[rows];
        float[] f = new float[rows];
        boolean[] deleted = new boolean[rows], noO = new boolean[rows];
        createTable("CREATE TABLE %s (pk int, ck int, val int, o int, d double, f float, seq int, u uuid, t timeuuid, PRIMARY KEY (pk, ck))");
        for (String column : new String[]{ "ck", "val", "o", "d", "f", "seq", "u", "t" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex'");
        disableCompaction();
        for (int i = 0; i < rows; i++)
        {
            pk[i] = i < 5000 ? i / 1000 : 10 + (i - 5000) / 10;
            ck[i] = i < 5000 ? i % 1000 : (i - 5000) % 10;
            val[i] = i % 2;
            o[i] = (int) (i * 2654435761L % 1400);
            d[i] = (i * 40503L % 2000 - 1000) / 4.0;
            f[i] = (float) d[i];
            seq[i] = -ck[i];
            uo[i] = o[i];
            execute("INSERT INTO %s (pk, ck, val, o, d, f, seq, u, t) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    pk[i], ck[i], val[i], o[i], d[i], f[i], seq[i], uuid(uo[i]), timeUuid(uo[i]));
            if (i == 2333 || i == 4666)
                flush();
        }
        flush();
        for (int i = 0; i < rows; i += 13)
        {
            o[i] = (o[i] + 700) % 1400;
            d[i] = -d[i];
            f[i] = -f[i];
            uo[i] = o[i];
            execute("UPDATE %s SET o = ?, d = ?, f = ?, u = ?, t = ? WHERE pk = ? AND ck = ?", o[i], d[i], f[i], uuid(uo[i]), timeUuid(uo[i]), pk[i], ck[i]);
        }
        setNaNs(997, d, f, pk, ck);
        flush();
        for (int i = 0; i < rows; i++)
        {
            if (i % 17 == 0 || pk[i] == 3 || (pk[i] == 1 && ck[i] >= 100 && ck[i] < 300))
                deleted[i] = true;
            else if (i % 19 == 0)
                val[i] = 1;
            else if (i % 23 == 0)
                o[i] = o[i] / 2;
            else if (i % 151 == 2)
                o[i] = -3;
            else if (i % 151 == 4)
                o[i] = 2000;
            else if (i % 29 == 3)
                noO[i] = true;
            else
                continue;
            execute("UPDATE %s SET val = ?, o = " + (noO[i] ? "blobAsInt(0x)" : String.valueOf(o[i])) + " WHERE pk = ? AND ck = ?", val[i], pk[i], ck[i]);
            if (!noO[i])
            {
                uo[i] = o[i];
                execute("UPDATE %s SET u = ?, t = ? WHERE pk = ? AND ck = ?", uuid(uo[i]), timeUuid(uo[i]), pk[i], ck[i]);
            }
        }
        setNaNs(991, d, f, pk, ck);
        for (int i = 0; i < rows; i += 17)
            execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk[i], ck[i]);
        execute("DELETE FROM %s WHERE pk = 3");
        execute("DELETE FROM %s WHERE pk = 1 AND ck >= 100 AND ck < 300");

        long minToken = Math.min(tokenOf(0), tokenOf(4));
        long maxToken = Math.max(tokenOf(0), tokenOf(4));
        Object[][] restrictions = {
            { "", (IntPredicate) i -> true },
            { "pk = 0 AND ", (IntPredicate) i -> pk[i] == 0 },
            { "pk = 1 AND ck < 800 AND ", (IntPredicate) i -> pk[i] == 1 && ck[i] < 800 },
            { String.format("token(pk) > %d AND token(pk) <= %d AND ", minToken, maxToken),
              (IntPredicate) i -> tokenOf(pk[i]) > minToken && tokenOf(pk[i]) <= maxToken }
        };
        // the rows are selected in the order of the index terms and returned in the order of the type, which differ
        // for NaNs; empty values aren't ordered
        Object[][] orderings = {
            { "o", (Function<Integer, Comparable<?>>) i -> o[i], (Function<Integer, Comparable<?>>) i -> o[i], (IntPredicate) i -> !noO[i] },
            { "d", (Function<Integer, Comparable<?>>) i -> indexOrder(d[i]), (Function<Integer, Comparable<?>>) i -> d[i], (IntPredicate) i -> true },
            { "f", (Function<Integer, Comparable<?>>) i -> indexOrder(f[i]), (Function<Integer, Comparable<?>>) i -> f[i], (IntPredicate) i -> true },
            { "seq", (Function<Integer, Comparable<?>>) i -> seq[i], (Function<Integer, Comparable<?>>) i -> seq[i], (IntPredicate) i -> true },
            { "u", (Function<Integer, Comparable<?>>) i -> uo[i], (Function<Integer, Comparable<?>>) i -> uo[i], (IntPredicate) i -> true },
            { "t", (Function<Integer, Comparable<?>>) i -> uo[i], (Function<Integer, Comparable<?>>) i -> uo[i], (IntPredicate) i -> true }
        };
        Injections.Counter builds = orderingRangeBuilds();
        Injection tryRange = rangePaysToTry();
        Injection keepRange = rangeDoesNotPay(false);
        Injection dropRange = rangeDoesNotPay(true);
        Injections.inject(tryRange, keepRange, dropRange);
        for (Object[] restriction : restrictions)
        {
            IntPredicate selected = (IntPredicate) restriction[1];
            for (Object[] ordering : orderings)
            {
                IntPredicate hasValue = (IntPredicate) ordering[3];
                for (boolean ascending : new boolean[]{ true, false })
                {
                    Comparator<Integer> selection = order(ordering[1], ascending, pk, ck);
                    Comparator<Integer> returned = order(ordering[2], ascending, pk, ck);
                    for (int limit : new int[]{ 10, 100 })
                    {
                        String query = "SELECT pk, ck FROM %s WHERE " + restriction[0] + "val = 0 ORDER BY " + ordering[0] +
                                       (ascending ? " ASC" : " DESC") + " LIMIT " + limit + FILTER_THEN_SORT;
                        Object[][] expected = IntStream.range(0, rows)
                                                       .filter(i -> !deleted[i] && val[i] == 0 && selected.test(i) && hasValue.test(i))
                                                       .boxed()
                                                       .sorted(selection)
                                                       .limit(limit)
                                                       .sorted(returned)
                                                       .map(i -> row(pk[i], ck[i]))
                                                       .toArray(Object[][]::new);
                        // with ranges tried at every check and kept, or dropped at their first check
                        for (Injection rule : new Injection[]{ keepRange, dropRange })
                        {
                            for (Injection injection : new Injection[]{ keepRange, dropRange })
                                injection.disable();
                            rule.enable();
                            builds.reset();
                            assertRows(execute(query), expected);
                            // a uuid index only supports equality, so it gives no range
                            if (!ordering[0].equals("u"))
                                assertThat(builds.get()).as(query).isPositive();
                        }
                    }
                }
            }
        }
    }

    /**
     * Sets a NaN with the sign bit in {@code d} and {@code f} of the rows whose number leaves the remainder 5 by the
     * divisor, and one without it where it leaves 6.
     */
    private void setNaNs(int divisor, double[] d, float[] f, int[] pk, int[] ck)
    {
        for (int i = 0; i < d.length; i++)
        {
            if (i % divisor != 5 && i % divisor != 6)
                continue;
            boolean signBit = i % divisor == 5;
            d[i] = Double.longBitsToDouble(signBit ? 0xfff8000000000000L : 0x7ff8000000000000L);
            f[i] = Float.intBitsToFloat(signBit ? 0xffc00000 : 0x7fc00000);
            execute(String.format("UPDATE %%s SET d = blobAsDouble(0x%016x), f = blobAsFloat(0x%08x) WHERE pk = ? AND ck = ?",
                                  Double.doubleToRawLongBits(d[i]), Float.floatToRawIntBits(f[i])), pk[i], ck[i]);
        }
    }

    /** The order of the index terms of a double: by its bits, with those of negative values reversed. */
    private static long indexOrder(double value)
    {
        long bits = Double.doubleToRawLongBits(value);
        return bits < 0 ? bits ^ Long.MAX_VALUE : bits;
    }

    private static int indexOrder(float value)
    {
        int bits = Float.floatToRawIntBits(value);
        return bits < 0 ? bits ^ Integer.MAX_VALUE : bits;
    }

    @SuppressWarnings("unchecked")
    private static Comparator<Integer> order(Object value, boolean ascending, int[] pk, int[] ck)
    {
        Comparator<Integer> byValue = Comparator.comparing((Function<Integer, Comparable<Object>>) value);
        return (ascending ? byValue : byValue.reversed()).thenComparing(i -> tokenOf(pk[i])).thenComparing(i -> ck[i]);
    }

    @Test
    public void testOrderingRangeBuiltAndDropped() throws Throwable
    {
        Injections.Counter builds = orderingRangeBuilds();
        Injections.Counter drops = Injections.newCounter("ordering_range_drops")
                                             .add(newInvokePoint().onClass(ORDERING_RANGE_KEYS).onMethod("dropRange"))
                                             .build();
        Injections.inject(drops);

        // every row matches and the ordering values are unrelated to the key, so the range removes most keys
        int[] o = insertUnrelatedOrderingValues(20000);
        String query = "SELECT pk, ck FROM %s WHERE val = 0 ORDER BY o LIMIT 100" + FILTER_THEN_SORT;
        Object[][] expected = IntStream.range(0, o.length).boxed().sorted(Comparator.comparing(i -> o[i])).limit(100)
                                       .map(i -> row(i / 100, i % 100)).toArray(Object[][]::new);
        assertRows(execute(query), expected);
        assertThat(builds.get()).isPositive();

        // the same rows with the range dropped at its first check
        Injections.inject(rangeDoesNotPay(true));
        assertRows(execute(query), expected);
        assertThat(drops.get()).isPositive();
    }

    private static UUID uuid(int value)
    {
        return new UUID(0x4000L, value + 10);
    }

    private static UUID timeUuid(int value)
    {
        return TimeUUID.atUnixMicrosWithLsbAsUUID((value + 10) * 1000L, 0);
    }

    /**
     * Partitions of 100 rows, every row matching {@code val = 0}, and {@code o} unrelated to the primary key.
     */
    private int[] insertUnrelatedOrderingValues(int rows)
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, o int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(o) USING 'StorageAttachedIndex'");
        int[] o = new int[rows];
        for (int i = 0; i < rows; i++)
        {
            o[i] = (int) (i * 2654435761L % 1000000);
            execute("INSERT INTO %s (pk, ck, val, o) VALUES (?, ?, 0, ?)", i / 100, i % 100, o[i]);
        }
        flush();
        return o;
    }

    @Test
    public void testOrderingRangeNotUsed() throws Throwable
    {
        Injections.Counter builds = orderingRangeBuilds();
        Injections.inject(rangePaysToTry());
        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY %s LIMIT " + LIMIT + FILTER_THEN_SORT;

        // a text column
        insertRows(true);
        assertRows(execute(String.format(query, "%s", "str_val")), expectedRows(true));

        // BM25
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(doc) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int i = 0; i < 1000; i++)
            execute("INSERT INTO %s (pk, val, doc) VALUES (?, ?, ?)", i, i % 2, "apple" + " x".repeat(i % 100));
        assertThat(execute(String.format(query, "%s", "doc BM25 OF 'apple'")).size()).isEqualTo(LIMIT);

        // a table with a static column
        createTable("CREATE TABLE %s (pk int, ck int, s int static, val int, o int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(o) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 1000; i++)
            execute("INSERT INTO %s (pk, ck, s, val, o) VALUES (?, ?, ?, ?, ?)", i % 2, i, i, i % 4 / 2, 1000 - i);
        flush();
        assertRows(execute("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY o LIMIT " + LIMIT + FILTER_THEN_SORT),
                   IntStream.range(0, 1000).map(i -> 999 - i).filter(i -> i % 4 < 2).limit(LIMIT).mapToObj(i -> row(i % 2, i)).toArray(Object[][]::new));

        // an index that isn't row-aware
        SAIUtil.setCurrentVersion(Version.AA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, o int)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(o) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 1000; i++)
            execute("INSERT INTO %s (pk, val, o) VALUES (?, ?, ?)", i, i % 2, 1000 - i);
        flush();
        assertRows(execute(String.format(query, "%s", "o")), IntStream.range(0, LIMIT).mapToObj(i -> row(998 - 2 * i)).toArray(Object[][]::new));

        assertThat(builds.get()).isZero();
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

    private static Injection rangePaysToTry()
    {
        return Injections.newCustom("range_pays_to_try")
                         .add(newInvokePoint().onClass(ORDERING_RANGE_KEYS).onMethod("paysToTry"))
                         .add(newActionBuilder().actions().doReturn(true))
                         .build();
    }

    private static Injection rangeDoesNotPay(boolean doesNotPay)
    {
        return Injections.newCustom("range_does_not_pay_" + doesNotPay)
                         .add(newInvokePoint().onClass(ORDERING_RANGE_KEYS).onMethod("doesNotPay"))
                         .add(newActionBuilder().actions().doReturn(doesNotPay))
                         .build();
    }

    private static Injections.Counter orderingRangeBuilds() throws Throwable
    {
        Injections.Counter builds = Injections.newCounter("ordering_range_builds")
                                              .add(newInvokePoint().onClass(QueryController.class).onMethod("buildOrderingRangeIterator"))
                                              .build();
        Injections.inject(builds);
        return builds;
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

    /**
     * Two partitions of {@link #PARTITION_ROWS} rows in one sstable; {@code r} copies the clustering key,
     * {@code o_corr} decreases with it, so that the rows matching {@code r < x} sort last, except for the first three
     * rows, which sort first, and {@code o} is a permutation of the row numbers.
     */
    private void insertCorrelatedRows()
    {
        createTable("CREATE TABLE %s (pk int, ck int, r int, o int, o_corr int, PRIMARY KEY (pk, ck))");
        rIndex = createIndex("CREATE CUSTOM INDEX ON %s(r) USING 'StorageAttachedIndex'");
        oIndex = createIndex("CREATE CUSTOM INDEX ON %s(o) USING 'StorageAttachedIndex'");
        oCorrIndex = createIndex("CREATE CUSTOM INDEX ON %s(o_corr) USING 'StorageAttachedIndex'");
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (pk, ck, r, o, o_corr) VALUES (?, ?, ?, ?, ?)",
                    i / PARTITION_ROWS, i % PARTITION_ROWS, i % PARTITION_ROWS, uncorrelated(i), correlated(i));
        flush();
    }

    private static int uncorrelated(int i)
    {
        return (i * 7) % ROWS;
    }

    private static int correlated(int i)
    {
        return i < 3 ? i - 3 : ROWS - 2 * (i % PARTITION_ROWS) + i / PARTITION_ROWS;
    }

    private static Object[][] lowestRows(IntPredicate matches, IntUnaryOperator value)
    {
        return IntStream.range(0, ROWS)
                        .filter(matches)
                        .boxed()
                        .sorted(Comparator.comparingInt(value::applyAsInt))
                        .limit(LIMIT)
                        .map(i -> row(i / PARTITION_ROWS, i % PARTITION_ROWS))
                        .toArray(Object[][]::new);
    }

    private TableQueryMetrics.PerTable.QueryPlanMetrics queryPlanMetrics()
    {
        TableQueryMetrics metrics = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).queryMetrics();
        return metrics.perTableMetrics.get(TableQueryMetrics.QueryKind.ALL).queryPlanMetrics;
    }

    private long indexQueries(String indexName)
    {
        return getIndexContext(indexName).getIndexMetrics().orElseThrow().queriesCount.getCount();
    }

    private static InvokePointBuilder orderedRowRead()
    {
        return newInvokePoint().onClass(StorageAttachedIndexSearcher.ScoreOrderedResultRetriever.class)
                               .onMethod("readAndValidatePartition");
    }

    @Test
    public void testSortThenFilterFallsBackToFilterThenSort() throws Throwable
    {
        insertCorrelatedRows();
        Injections.Counter reads = Injections.newCounter("reads").add(orderedRowRead()).build();
        Injections.inject(reads);

        // the planner sorts then filters, which finds the three rows that sort first and drops them when it falls
        // back after reading the rows of 1024 keys, its least budget
        String query = "SELECT pk, ck FROM %s WHERE r < 150 ORDER BY o_corr ASC LIMIT " + LIMIT;
        Object[][] expected = lowestRows(i -> i % PARTITION_ROWS < 150, FilterThenSortBoundsTest::correlated);
        TableQueryMetrics.PerTable.QueryPlanMetrics metrics = queryPlanMetrics();
        long sortThenFilter = metrics.sortThenFilterQueriesCompleted.getCount();
        long filterThenSort = metrics.filterThenSortQueriesCompleted.getCount();
        long rQueries = indexQueries(rIndex);
        long oCorrQueries = indexQueries(oCorrIndex);
        assertRows(execute(query), expected);
        assertThat(reads.get()).isEqualTo(1024);
        assertThat(metrics.sortThenFilterQueriesCompleted.getCount()).isEqualTo(sortThenFilter);
        assertThat(metrics.filterThenSortQueriesCompleted.getCount()).isEqualTo(filterThenSort + 1);
        assertThat(indexQueries(rIndex)).isEqualTo(rQueries + 1);
        assertThat(indexQueries(oCorrIndex)).isEqualTo(oCorrQueries + 1);
        assertRowsNet(executeNetWithPaging(query, 3), expected);

        // the fallback keeps the intersection clause limit
        reads.reset();
        rQueries = indexQueries(rIndex);
        long oQueries = indexQueries(oIndex);
        assertRows(execute("SELECT pk, ck FROM %s WHERE r < 150 AND o >= 0 ORDER BY o_corr ASC LIMIT " + LIMIT +
                           " WITH optimizer_options = {'intersection_clause_limit': '1'}"), expected);
        assertThat(reads.get()).isEqualTo(1024);
        assertThat(indexQueries(rIndex)).isEqualTo(rQueries + 1);
        assertThat(indexQueries(oIndex)).isEqualTo(oQueries);

        // a forced sort-then-filter has no budget
        reads.reset();
        sortThenFilter = metrics.sortThenFilterQueriesCompleted.getCount();
        assertRows(execute(query + SORT_THEN_FILTER), expected);
        assertThat(reads.get()).isGreaterThan(2 * (PARTITION_ROWS - 150));
        assertThat(metrics.sortThenFilterQueriesCompleted.getCount()).isEqualTo(sortThenFilter + 1);

        // only the keys of the queried partition count
        reads.reset();
        String partitionQuery = "SELECT pk, ck FROM %s WHERE pk = 1 AND r < 150 ORDER BY o_corr ASC LIMIT " + LIMIT;
        Object[][] partitionExpected = lowestRows(i -> i / PARTITION_ROWS == 1 && i % PARTITION_ROWS < 150, FilterThenSortBoundsTest::correlated);
        assertRows(execute(partitionQuery), partitionExpected);
        assertThat(reads.get()).isEqualTo(1024);
        assertRowsNet(executeNetWithPaging(partitionQuery, 3), partitionExpected);
    }

    @Test
    public void testSortThenFilterWithinBudget() throws Throwable
    {
        insertCorrelatedRows();
        Injections.Counter reads = Injections.newCounter("reads").add(orderedRowRead()).build();
        Injections.inject(reads);

        String query = "SELECT pk, ck FROM %s WHERE r < 150 ORDER BY o ASC LIMIT " + LIMIT;
        TableQueryMetrics.PerTable.QueryPlanMetrics metrics = queryPlanMetrics();
        long sortThenFilter = metrics.sortThenFilterQueriesCompleted.getCount();
        long filterThenSort = metrics.filterThenSortQueriesCompleted.getCount();
        assertRows(execute(query), lowestRows(i -> i % PARTITION_ROWS < 150, FilterThenSortBoundsTest::uncorrelated));
        assertThat(reads.get()).isBetween((long) LIMIT, 1023L);
        assertThat(metrics.sortThenFilterQueriesCompleted.getCount()).isEqualTo(sortThenFilter + 1);
        assertThat(metrics.filterThenSortQueriesCompleted.getCount()).isEqualTo(filterThenSort);
    }

    @Test
    public void testSortThenFilterBudgetCoversFilterThenSort() throws Throwable
    {
        // in the order of o and of ot, no row matches before row 1500; s = 1 matches every other row from there on,
        // and t = 1 every other row from row 5000
        int rows = 8000;
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, s int, t int, o int, ot text)");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(o) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ot) USING 'StorageAttachedIndex'");
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (pk, s, t, o, ot) VALUES (?, ?, ?, ?, ?)",
                    i, i >= 1500 && i % 2 == 0 ? 1 : 0, i >= 5000 && i % 2 == 0 ? 1 : 0, i, String.format("%05d", i));
        flush();
        Injections.Counter reads = Injections.newCounter("reads").add(orderedRowRead()).build();
        Injections.inject(reads);
        TableQueryMetrics.PerTable.QueryPlanMetrics metrics = queryPlanMetrics();
        Object[][] sRows = IntStream.range(0, LIMIT).mapToObj(i -> row(1500 + 2 * i)).toArray(Object[][]::new);

        // ordered by text, the filter-then-sort reads the row of each of the 3250 keys matching s = 1, more than the
        // sort-then-filter reads
        long sortThenFilter = metrics.sortThenFilterQueriesCompleted.getCount();
        assertRows(execute("SELECT pk FROM %s WHERE s = 1 ORDER BY ot ASC LIMIT " + LIMIT), sRows);
        assertThat(reads.get()).isGreaterThan(1500);
        assertThat(metrics.sortThenFilterQueriesCompleted.getCount()).isEqualTo(sortThenFilter + 1);

        // the 1500 keys matching t = 1 are fewer than the sort-then-filter needs
        reads.reset();
        long filterThenSort = metrics.filterThenSortQueriesCompleted.getCount();
        assertRows(execute("SELECT pk FROM %s WHERE t = 1 ORDER BY ot ASC LIMIT " + LIMIT),
                   IntStream.range(0, LIMIT).mapToObj(i -> row(5000 + 2 * i)).toArray(Object[][]::new));
        assertThat(reads.get()).isBetween(1025L, 1500L);
        assertThat(metrics.filterThenSortQueriesCompleted.getCount()).isEqualTo(filterThenSort + 1);

        // ordered by int, the filter-then-sort skips the keys of s = 1 outside a range of o, so the sort-then-filter
        // falls back at its least budget
        reads.reset();
        filterThenSort = metrics.filterThenSortQueriesCompleted.getCount();
        assertRows(execute("SELECT pk FROM %s WHERE s = 1 ORDER BY o ASC LIMIT " + LIMIT), sRows);
        assertThat(reads.get()).isEqualTo(1024);
        assertThat(metrics.filterThenSortQueriesCompleted.getCount()).isEqualTo(filterThenSort + 1);
    }

    @Test
    public void testSortThenFilterWithStaticWhereColumnHasNoBudget() throws Throwable
    {
        // 350 partitions of 40 rows, o increasing with the primary key; s = 1 from partition 50 on
        createTable("CREATE TABLE %s (pk int, ck int, s int static, o int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(o) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 350; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk >= 50 ? 1 : 0);
            for (int ck = 0; ck < 40; ck++)
                execute("INSERT INTO %s (pk, ck, o) VALUES (?, ?, ?)", pk, ck, pk * 40 + ck);
        }
        flush();
        Injections.Counter reads = Injections.newCounter("reads").add(orderedRowRead()).build();
        Injections.inject(reads);
        TableQueryMetrics.PerTable.QueryPlanMetrics metrics = queryPlanMetrics();

        // each key of s = 1 stands for 40 rows, so the sort-then-filter reads on past 1024 rows
        long sortThenFilter = metrics.sortThenFilterQueriesCompleted.getCount();
        assertRows(execute("SELECT pk, ck FROM %s WHERE s = 1 ORDER BY o ASC LIMIT 1"), row(50, 0));
        assertThat(reads.get()).isEqualTo(2001);
        assertThat(metrics.sortThenFilterQueriesCompleted.getCount()).isEqualTo(sortThenFilter + 1);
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

    /**
     * The keys of the predicate missing from an sstable lead to their ceiling row there, which can be the static row of
     * a partition, whose key compares equal to the row keys of that partition: partition (3, 3) has a static row in the
     * sstable, and (4, 1) sorts before it and is in the memtable only.
     */
    @Test
    public void testAnnKeyCeilingAtAStaticRow()
    {
        for (String staticRowWrite : new String[]{ "DELETE st FROM %s WHERE pk1 = 3 AND pk2 = 3", "INSERT INTO %s (pk1, pk2, st) VALUES (3, 3, 5)" })
        {
            createTable("CREATE TABLE %s (pk1 int, pk2 int, ck int, st int static, v int, vec vector<float, 2>, PRIMARY KEY ((pk1, pk2), ck))");
            createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
            disableCompaction();
            execute(staticRowWrite);
            execute("INSERT INTO %s (pk1, pk2, ck, v, vec) VALUES (4, 0, 5, 124, [7.746041, 8.3552])");
            execute("INSERT INTO %s (pk1, pk2, ck, v, vec) VALUES (3, 3, 2, 125, [5.55044, 9.288937])");
            flush();
            execute("INSERT INTO %s (pk1, pk2, ck) VALUES (4, 1, 2)");

            String query = "SELECT pk1, pk2, ck FROM %s WHERE ck >= 0 ORDER BY vec ANN OF [1, 0] LIMIT 1000" + FILTER_THEN_SORT;
            assertRowsIgnoringOrder(execute(query), row(3, 3, 2), row(4, 0, 5));
            flush();
            assertRowsIgnoringOrder(execute(query), row(3, 3, 2), row(4, 0, 5));
        }
    }

    @Test
    public void testAnnRowsAlternatingBetweenSSTables()
    {
        createTable("CREATE TABLE %s (pk int, ck int, st int static, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        disableCompaction();

        // the key of each row of the second sstable is missing from the first, where its ceiling is the static row of
        // the next partition, which compares equal to both keys of that partition; after ten such keys they are
        // skipped by a sequential scan instead of a binary search
        Object[][] rows = new Object[40][];
        for (int pk = 0; pk < 20; pk++)
        {
            execute("INSERT INTO %s (pk, ck, st, vec) VALUES (?, 0, 1, [?, 1])", pk, (float) pk);
            rows[2 * pk] = row(pk, 0);
        }
        flush();
        for (int pk = 0; pk < 20; pk++)
        {
            execute("INSERT INTO %s (pk, ck, vec) VALUES (?, 1, [?, 1])", pk, (float) pk);
            rows[2 * pk + 1] = row(pk, 1);
        }
        flush();

        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE ck >= 0 ORDER BY vec ANN OF [1, 0] LIMIT 1000" + FILTER_THEN_SORT), rows);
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

    /**
     * Counts the searches of the whole graph, and of these the searches of sstable segments.
     */
    private static Injections.Counter[] countWholeGraphSearches() throws Throwable
    {
        Injections.Counter all = Injections.newCounter("all")
                                           .add(newInvokePoint().onClass(WholeGraphSearch.class).onMethod("searchLimit"))
                                           .build();
        Injections.Counter sstables = Injections.newCounter("sstables")
                                                .add(newInvokePoint().onClass(V2VectorIndexSearcher.class.getName() + "$ResultsCollector")
                                                                     .onMethod("searchWholeGraph"))
                                                .build();
        Injections.inject(all, sstables);
        return new Injections.Counter[]{ all, sstables };
    }

    /**
     * Makes the planner choose filter-then-sort, as the {@code hybrid_sort_order} option would without asking for it.
     */
    private static void plannerChoosesFilterThenSort() throws Throwable
    {
        Injections.inject(Injections.newCustom("planner_chooses_filter_then_sort")
                                    .add(newInvokePoint().onClass(QueryController.class).onMethod("applyHybridSortOrderOverrideToRows"))
                                    .add(newActionBuilder().actions().doReturn("$0.withFilterThenSort($1) == null ? $1 : $0.withFilterThenSort($1)"))
                                    .build());
    }

    @Test
    public void testAnnNonSelectiveFilterSearchesTheWholeGraph() throws Throwable
    {
        // 25000 rows in 250 partitions, the even rows in one sstable and the odd rows in another, and 300 rows in three
        // partitions in the memtable; val = 9 for every tenth row
        int rows = 25300;
        createTable("CREATE TABLE %s (pk int, ck int, val int, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        disableCompaction();
        float[] position = new float[rows];
        int[] value = new int[rows];
        IntConsumer insert = i -> {
            position[i] = i;
            value[i] = i % 10;
            execute("INSERT INTO %s (pk, ck, val, vec) VALUES (?, ?, ?, ?)", i / 100, i % 100, value[i], vector(position[i], 1f));
        };
        for (int sstable = 0; sstable < 2; sstable++)
        {
            for (int i = sstable; i < 25000; i += 2)
                insert.accept(i);
            flush();
        }
        for (int i = 25000; i < rows; i++)
            insert.accept(i);
        Injections.Counter[] searches = countWholeGraphSearches();

        float x = 22000.1f;
        String query = "SELECT pk, ck FROM %s WHERE val < ? ORDER BY vec ANN OF [" + x + ", 1] LIMIT " + LIMIT;
        // for the non-selective filter, the keys of the first batch match enough partitions of each sstable to search
        // its whole graph, also within an explicit rerank_k, but not of the memtable; the selective filter has a single
        // batch of keys
        plannerChoosesFilterThenSort();
        for (String options : new String[]{ "", " WITH ann_options = {'rerank_k': " + LIMIT + '}' })
        {
            assertMatchingByDistance(execute(query + options, 9), i -> value[i] < 9, position, x);
            assertThat(searches[0].get()).isEqualTo(2);
            assertThat(searches[1].get()).isEqualTo(2);
            searches[0].reset();
            searches[1].reset();
        }
        assertMatchingByDistance(execute(query, 1), i -> value[i] < 1, position, x);
        assertThat(searches[0].get()).isZero();

        // a query restricted to a token range maps every key, even if the range holds every row
        String restricted = "SELECT pk, ck FROM %s WHERE token(pk) < " + Long.MAX_VALUE + " AND val < ? ORDER BY vec ANN OF [" + x + ", 1] LIMIT " + LIMIT;
        assertMatchingByDistance(execute(restricted, 9), i -> value[i] < 9, position, x);
        assertThat(searches[0].get()).isZero();

        // a query that asks for filter-then-sort maps every key
        assertMatchingByDistance(execute(query + FILTER_THEN_SORT, 9), i -> value[i] < 9, position, x);
        assertThat(searches[0].get()).isZero();

        // the rows of both sstables in one sstable: mapping its keys needs no lookup, so its whole graph isn't searched
        createTable("CREATE TABLE %s (pk int, ck int, val int, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        disableCompaction();
        for (int i = 0; i < 25000; i++)
            insert.accept(i);
        flush();
        assertMatchingByDistance(execute(query, 9), i -> value[i] < 9, position, x);
        assertThat(searches[0].get()).isZero();
    }

    @Test
    public void testAnnStaticVectorSearchesTheWholeMemtableGraph() throws Throwable
    {
        // 300 partitions of 80 rows in the memtable, each with its static vector; val = 9 for every tenth row
        createTable("CREATE TABLE %s (pk int, ck int, val int, vec vector<float, 2> static, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int pk = 0; pk < 300; pk++)
        {
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", pk, vector((float) pk, 1f));
            for (int ck = 0; ck < 80; ck++)
                execute("INSERT INTO %s (pk, ck, val) VALUES (?, ?, ?)", pk, ck, ck % 10);
        }
        Injections.Counter[] searches = countWholeGraphSearches();

        plannerChoosesFilterThenSort();
        UntypedResultSet result = execute("SELECT pk, val FROM %s WHERE val < 9 ORDER BY vec ANN OF [150.1, 1] LIMIT 1");
        assertThat(searches[0].get()).isEqualTo(1);
        assertThat(searches[1].get()).isZero();
        assertThat(result.size()).isEqualTo(1);
        UntypedResultSet.Row row = result.one();
        assertThat(row.getInt("pk")).isEqualTo(150);
        assertThat(row.getInt("val")).isLessThan(9);
    }

    /**
     * A graph of points on a line can leave a search far from the closest node, so the rows are only checked for
     * matching and coming by distance.
     */
    private static void assertMatchingByDistance(UntypedResultSet result, IntPredicate matches, float[] position, float x)
    {
        assertThat(result.size()).isEqualTo(LIMIT);
        float distance = 0;
        for (UntypedResultSet.Row row : result)
        {
            int i = row.getInt("pk") * 100 + row.getInt("ck");
            assertThat(matches.test(i)).isTrue();
            assertThat(Math.abs(position[i] - x)).isGreaterThanOrEqualTo(distance);
            distance = Math.abs(position[i] - x);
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
        // version EC doesn't store the term count of its segments
        insertManyDocumentRows(Version.EC);
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(DocLengthsReader.class)
                                                                    .onMethod("sum")
                                                                    .at("INVOKE IndexInputReader.readInts"));

        // the document lengths are read in blocks of 1024 rows, with a timeout check per block
        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT " + LIMIT + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testBm25TermCountKeepsSummedSegments() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.EC);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (pk, val, doc) VALUES (?, ?, ?)", i, i % 2, "apple " + i);
        flush();
        SegmentBuilder.updateLastValidSegmentRowId(ROWS / 2 - 1);
        String docIndex = createIndex("CREATE CUSTOM INDEX ON %s(doc) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        SegmentBuilder.updateLastValidSegmentRowId(-1);
        assertThat(getIndexContext(docIndex).getView().getIndexes().iterator().next().getSegments()).hasSize(2);

        // the first query times out once the first segment is summed
        timeOutAt(() -> newInvokePoint().onClass(DocLengthsReader.class).onMethod("sum").atExit());
        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT " + LIMIT + FILTER_THEN_SORT;
        assertTimesOut(query);

        Injections.deleteAll();
        Injections.Counter sums = Injections.newCounter("sums")
                                            .add(newInvokePoint().onClass(DocLengthsReader.class).onMethod("sum"))
                                            .build();
        Injections.inject(sums);
        assertThat(execute(query)).hasSize(LIMIT);
        assertThat(sums.get()).isEqualTo(1);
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

        // the keys are mapped with a timeout check every 1024 keys
        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT;
        assertTimesOut(query);
        assertThat(reads.get()).isEqualTo(1024);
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
        insertManyDocumentRows(Version.ED);
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(DocLengthsReader.class).onMethod("get"));

        // the postings are read with a timeout check every 1024 documents
        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT " + LIMIT + SORT_THEN_FILTER);
        assertThat(reads.get()).isEqualTo(1024);
    }

    @Test
    public void testBm25ScoringStopsAtTimeout() throws Throwable
    {
        insertManyDocumentRows(Version.ED);
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(BM25Utils.class).onMethod("score", "int[]", "int", "double[]", "double"));

        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT " + LIMIT + SORT_THEN_FILTER);
        assertThat(reads.get()).isEqualTo(1024);
    }

    @Test
    public void testBm25KeptDocumentsStopAtTimeout() throws Throwable
    {
        insertManyDocumentRows(Version.ED);
        Injections.Counter pops = timeOutAt(() -> newInvokePoint().onClass(InvertedIndexSearcher.class.getName() + "$ScoredDocuments")
                                                                   .onMethod("scan")
                                                                   .at("INVOKE pop"));

        // a limit of 1000 keeps every document, which are taken from the heap with a timeout check every 1024
        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT 1000" + SORT_THEN_FILTER);
        assertThat(pops.get()).isEqualTo(1024);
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
        for (int ck = 0; ck < ROWS; ck++)
            execute("INSERT INTO %s (pk, ck, val, vec) VALUES (?, ?, ?, ?)", 0, ck, ck % 2, vector((float) ck, 1f));
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(CassandraOnHeapGraph.class).onMethod("vectorForKey"));

        // the keys are mapped with a timeout check every 1024 keys
        assertTimesOut("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1024);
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
