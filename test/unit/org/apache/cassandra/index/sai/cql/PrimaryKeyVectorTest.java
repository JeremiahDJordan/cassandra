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

import java.util.Collection;

import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.vector.VectorPostings;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * ANN ordering by a vector that is a primary key column: a clustering column, or a partition key column, whose static
 * row and rows all have the partition's vector, and where the key of the static row compares equal to every row key of
 * its partition.
 */
public class PrimaryKeyVectorTest extends VectorTester.Versioned
{
    private static final String FILTER_THEN_SORT = " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}";
    private static final String SORT_THEN_FILTER = " WITH optimizer_options = {'hybrid_sort_order': 'sort_then_filter'}";
    private static final String PARTITION_KEY_VECTOR_TABLE = "CREATE TABLE %s (k1 int, k2 vector<float, 2>, c int, s int static, r int, PRIMARY KEY ((k1, k2), c))";
    private static final String PARTITION_KEY_VECTOR_INDEX = "CREATE CUSTOM INDEX ON %s(k2) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}";
    private static final String[] DEATHS = { "deleted in the memtable", "deleted after the flush", "deleted in a second sstable",
                                             "deleted, compacted", "expired", "a cell tombstone of a row that doesn't exist" };
    private static final int WIDE = 300;

    @Parameterized.Parameters(name = "version={0} enableNVQ={1} enableFused={2}")
    public static Collection<Object[]> data()
    {
        return data(v -> v.onOrAfter(Version.EC));
    }

    /**
     * Filter-then-sort replaces a partition-level key (the key of a static row, from an index on a partition key
     * component or a static column) by the keys of the partition's rows. A primary key column has a value in every
     * row, but no cell holds it, so the rows must not be looked for by a cell of the ordered column.
     */
    @Test
    public void testFilterThenSortOnPartitionKeyVector() throws Throwable
    {
        createTable(PARTITION_KEY_VECTOR_TABLE);
        createIndex(PARTITION_KEY_VECTOR_INDEX);
        createIndex("CREATE CUSTOM INDEX ON %s(k1) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        disableCompaction();
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 1, 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 2, 2)");
        execute("INSERT INTO %s (k1, k2, s) VALUES (1, [1, 0], 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (2, [1, 0.1], 1, 1)");
        execute("INSERT INTO %s (k1, k2, s) VALUES (3, [1, 0.2], 1)");

        beforeAndAfterFlush(() -> {
            for (String plan : new String[]{ "", FILTER_THEN_SORT })
            {
                assertRows(execute("SELECT k1, c FROM %s WHERE k1 = 1 ORDER BY k2 ANN OF [1, 0] LIMIT 10" + plan), row(1, 1), row(1, 2));
                assertRows(execute("SELECT k1, c FROM %s WHERE k1 = 2 ORDER BY k2 ANN OF [1, 0] LIMIT 10" + plan), row(2, 1));
                // a partition with a static row alone is a match too, as without a predicate
                assertRows(execute("SELECT k1, c FROM %s WHERE k1 = 3 ORDER BY k2 ANN OF [1, 0] LIMIT 10" + plan), row(3, null));
                assertRowsIgnoringOrder(execute("SELECT k1, c FROM %s WHERE s = 1 ORDER BY k2 ANN OF [1, 0] LIMIT 10" + plan),
                                        row(1, 1), row(1, 2), row(3, null));
            }
        });
    }

    /**
     * The static row and the rows of a partition all have the partition's vector, so their keys are in the postings of
     * the same vector, where the key of the static row is equal to the keys of the rows. Each must stay there: the rows
     * are returned through their keys, and the static row only for a partition without rows.
     */
    @Test
    public void testOrderByPartitionKeyVectorWithStaticRows() throws Throwable
    {
        createTable(PARTITION_KEY_VECTOR_TABLE);
        createIndex(PARTITION_KEY_VECTOR_INDEX);
        disableCompaction();
        // 1: the static row, then the rows; 2: rows only; 3: the static row only; 4: the rows, then the static row
        execute("INSERT INTO %s (k1, k2, s) VALUES (1, [1, 0], 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 1, 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 2, 2)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (2, [1, 0.1], 1, 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (2, [1, 0.1], 2, 2)");
        execute("INSERT INTO %s (k1, k2, s) VALUES (3, [1, 0.2], 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (4, [1, 0.3], 1, 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (4, [1, 0.3], 2, 2)");
        execute("INSERT INTO %s (k1, k2, s) VALUES (4, [1, 0.3], 2)");

        Object[][] all = { row(1, 1), row(1, 2), row(2, 1), row(2, 2), row(3, null), row(4, 1), row(4, 2) };
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT 10"), all);
            // the two rows of partition 1, then one of partition 2 (its rows have the same score)
            UntypedResultSet limited = execute("SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT 3");
            assertEquals(3, limited.size());
            assertEquals(2, countRowsOfPartition(limited, 1));
            assertEquals(1, countRowsOfPartition(limited, 2));
            assertRowsIgnoringOrder(execute("SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT 2"), row(1, 1), row(1, 2));
            // a partition restriction (brute force over the keys of the partition)
            assertRowsIgnoringOrder(execute("SELECT k1, c FROM %s WHERE k1 = 1 AND k2 = [1, 0] ORDER BY k2 ANN OF [1, 0] LIMIT 10"),
                                    row(1, 1), row(1, 2));
            assertRows(execute("SELECT k1, c FROM %s WHERE k1 = 3 AND k2 = [1, 0.2] ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(3, null));
        });

        // deleting a row takes its key out of the postings, not the key of the static row, which is equal to it
        execute("DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 1");
        execute("DELETE FROM %s WHERE k1 = 4 AND k2 = [1, 0.3] AND c = 1");
        execute("DELETE FROM %s WHERE k1 = 4 AND k2 = [1, 0.3] AND c = 2");
        beforeAndAfterFlush(() -> assertRowsIgnoringOrder(execute("SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT 10"),
                                                          row(1, 2), row(2, 1), row(2, 2), row(3, null), row(4, null)));
    }

    private static int countRowsOfPartition(UntypedResultSet rows, int k1)
    {
        int count = 0;
        for (UntypedResultSet.Row row : rows)
            if (row.getInt("k1") == k1)
                count++;
        return count;
    }

    @Test
    public void testFilterThenSortOnClusteringVector() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c vector<float, 2>, s int static, r int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        disableCompaction();
        execute("INSERT INTO %s (k, c, s, r) VALUES (1, [1, 0], 1, 1)");
        execute("INSERT INTO %s (k, c, r) VALUES (1, [1, 0.5], 2)");
        execute("INSERT INTO %s (k, c, s, r) VALUES (2, [1, 0.1], 2, 1)");
        execute("INSERT INTO %s (k, s) VALUES (3, 1)");

        beforeAndAfterFlush(() -> {
            for (String plan : new String[]{ "", FILTER_THEN_SORT })
                assertRows(execute("SELECT k, r FROM %s WHERE s = 1 ORDER BY c ANN OF [1, 0] LIMIT 10" + plan), row(1, 1), row(1, 2));
        });
    }

    /**
     * A partition with a static row alone is a match, through the key of its static row. That key can come from
     * several sources (a memtable and an sstable, two sstables), and its copies give the partition once, taking one
     * slot of the limit.
     */
    @Test
    public void testStaticOnlyPartitionInSeveralSources() throws Throwable
    {
        String select = "SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT ";
        // the result depends on the token order of the two partitions, so try both orders of a few pairs
        for (int[] ids : new int[][]{ { 1, 2 }, { 2, 1 }, { 3, 4 }, { 4, 3 }, { 5, 6 }, { 6, 5 } })
        {
            for (boolean secondSSTable : new boolean[]{ false, true })
            {
                createTable(PARTITION_KEY_VECTOR_TABLE);
                createIndex(PARTITION_KEY_VECTOR_INDEX);
                disableCompaction();
                int a = ids[0], p = ids[1];
                // a, the nearest, has a static row and a row; p has a static row alone, written twice
                execute("INSERT INTO %s (k1, k2, s) VALUES (?, [1, 0], 1)", a);
                execute("INSERT INTO %s (k1, k2, c, r) VALUES (?, [1, 0], 1, 1)", a);
                execute("INSERT INTO %s (k1, k2, s) VALUES (?, [1, 0.1], 1)", p);
                execute("INSERT INTO %s (k1, k2, c, r) VALUES (7, [1, 0.2], 1, 1)");
                execute("INSERT INTO %s (k1, k2, c, r) VALUES (8, [1, 0.3], 1, 1)");
                execute("INSERT INTO %s (k1, k2, c, r) VALUES (9, [1, 0.4], 1, 1)");
                flush();
                execute("INSERT INTO %s (k1, k2, s) VALUES (?, [1, 0.1], 2)", p);
                if (secondSSTable)
                    flush();

                assertRows(execute(select + 2), row(a, 1), row(p, null));
                assertRows(execute(select + 3), row(a, 1), row(p, null), row(7, 1));
                assertRows(execute(select + 4), row(a, 1), row(p, null), row(7, 1), row(8, 1));
                assertRows(execute(select + 10), row(a, 1), row(p, null), row(7, 1), row(8, 1), row(9, 1));
            }
        }
    }

    /**
     * A partition with a static row alone is a match on its own, as a row with a null clustering. Rows of a partition
     * are tied, and come in clustering order.
     */
    @Test
    public void testStaticOnlyPartitionWithPerPartitionLimit() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 vector<float, 2>, c int, s int static, PRIMARY KEY((k1, k2), c))");
        createIndex(PARTITION_KEY_VECTOR_INDEX);
        execute("INSERT INTO %s (k1, k2, c) VALUES (1, [1, 0], 1)");
        execute("INSERT INTO %s (k1, k2, c) VALUES (1, [1, 0], 2)");
        execute("INSERT INTO %s (k1, k2, c) VALUES (2, [1, 0.1], 1)");
        execute("INSERT INTO %s (k1, k2, s) VALUES (3, [1, 0.2], 3)");
        execute("INSERT INTO %s (k1, k2, c) VALUES (4, [1, 0.3], 1)");
        execute("INSERT INTO %s (k1, k2, c) VALUES (4, [1, 0.3], 2)");

        beforeAndAfterFlush(() -> {
            String select = "SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] ";
            assertRows(execute(select + "LIMIT 10"), row(1, 1), row(1, 2), row(2, 1), row(3, null), row(4, 1), row(4, 2));
            assertRows(execute(select + "PER PARTITION LIMIT 1 LIMIT 10"), row(1, 1), row(2, 1), row(3, null), row(4, 1));
            assertRows(execute(select + "PER PARTITION LIMIT 1 LIMIT 3"), row(1, 1), row(2, 1), row(3, null));
            assertRows(execute(select + "PER PARTITION LIMIT 2 LIMIT 4"), row(1, 1), row(1, 2), row(2, 1), row(3, null));
        });
    }

    /**
     * A partition whose only row is dead (deleted, expired, or with all its cells deleted) and that has a live static
     * row isn't a match for a filter that the static row doesn't satisfy on its own, even if the dead row satisfies it
     * (a negation on a regular column, which a missing value satisfies).
     */
    @Test
    public void testDeadRowSatisfyingNegationWithLiveStaticRow() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 vector<float, 2>, c int, s int static, r int, l set<int>, PRIMARY KEY ((k1, k2), c))");
        createIndex(PARTITION_KEY_VECTOR_INDEX);
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(r) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(l) USING 'StorageAttachedIndex'");
        disableCompaction();

        // every partition has a live static row with s = 1
        for (int k = 1; k <= 5; k++)
            execute("INSERT INTO %s (k1, k2, s) VALUES (?, ?, 1)", k, vector(1f, k / 10f));
        // 1: a deleted row
        execute("INSERT INTO %s (k1, k2, c, r, l) VALUES (1, [1, 0.1], 1, 0, {2})");
        execute("DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0.1] AND c = 1");
        // 2: an expired row
        execute("INSERT INTO %s (k1, k2, c, r, l) VALUES (2, [1, 0.2], 1, 0, {2}) USING TTL 1");
        // 3: a row without a marker, whose cells are deleted
        execute("UPDATE %s SET r = 0 WHERE k1 = 3 AND k2 = [1, 0.3] AND c = 1");
        execute("DELETE r FROM %s WHERE k1 = 3 AND k2 = [1, 0.3] AND c = 1");
        // 4: a live row that matches; 5: a live row that doesn't
        execute("INSERT INTO %s (k1, k2, c, r, l) VALUES (4, [1, 0.4], 1, 0, {2})");
        execute("INSERT INTO %s (k1, k2, c, r, l) VALUES (5, [1, 0.5], 1, 0, {1})");
        Thread.sleep(2500);

        String select = "SELECT k1, c FROM %s WHERE s = 2 OR l NOT CONTAINS 1 ORDER BY k2 ANN OF [1, 0] LIMIT ";
        beforeAndAfterFlush(() -> {
            for (String plan : new String[]{ "", FILTER_THEN_SORT, SORT_THEN_FILTER })
            {
                assertRowsIgnoringOrder(execute(select + 10 + plan), row(4, 1));
                assertRowsIgnoringOrder(executeInternal(formatQuery(select + 10 + plan)), row(4, 1));
                // the partitions with a dead row are nearer: their static rows must not take the slot of the limit
                assertRows(execute(select + 1 + plan), row(4, 1));
            }
        });
    }

    private void killRow(String death, String insert, String delete, String deleteCell) throws Throwable
    {
        switch (death)
        {
            case "deleted in the memtable":
                execute(insert);
                execute(delete);
                break;
            case "deleted after the flush":
                execute(insert);
                flush();
                execute(delete);
                break;
            case "deleted in a second sstable":
            case "deleted, compacted":
                execute(insert);
                flush();
                execute(delete);
                flush();
                if (death.endsWith("compacted"))
                    compact();
                break;
            case "expired":
                execute(insert + " USING TTL 1");
                Thread.sleep(2100);
                break;
            default:
                execute(deleteCell);
        }
    }

    /**
     * The index has keys for rows that were deleted or expired since, or that only ever had tombstones. A primary key
     * column has no cell to tell such a key is stale with, so the row has to be live.
     */
    @Test
    public void testClusteringVectorWithDeadRows() throws Throwable
    {
        for (String death : DEATHS)
        {
            createTable("CREATE TABLE %s (k int, c vector<float, 2>, r int, PRIMARY KEY (k, c))");
            createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
            disableCompaction();
            execute("INSERT INTO %s (k, c, r) VALUES (1, [1, 0.1], 11)");
            execute("INSERT INTO %s (k, c, r) VALUES (2, [1, 0.2], 22)");
            execute("INSERT INTO %s (k, c, r) VALUES (2, [1, 0.3], 23)");
            execute("INSERT INTO %s (k, c, r) VALUES (3, [1, 0.4], 34)");
            // the nearest row, [1, 0] of partition 1, is the one that dies
            killRow(death,
                    "INSERT INTO %s (k, c, r) VALUES (1, [1, 0], 1)",
                    "DELETE FROM %s WHERE k = 1 AND c = [1, 0]",
                    "DELETE r FROM %s WHERE k = 1 AND c = [1, 0]");

            assertRows(execute("SELECT k, r FROM %s ORDER BY c ANN OF [1, 0] LIMIT 1"), row(1, 11));
            assertRows(execute("SELECT k, r FROM %s ORDER BY c ANN OF [1, 0] LIMIT 2"), row(1, 11), row(2, 22));
            assertRows(execute("SELECT k, r FROM %s ORDER BY c ANN OF [1, 0] LIMIT 10"), row(1, 11), row(2, 22), row(2, 23), row(3, 34));
            assertRows(execute("SELECT k, r FROM %s ORDER BY c ANN OF [1, 0] PER PARTITION LIMIT 1 LIMIT 10"), row(1, 11), row(2, 22), row(3, 34));
            assertRows(execute("SELECT k, r FROM %s WHERE k = 1 ORDER BY c ANN OF [1, 0] LIMIT 1"), row(1, 11));
        }
    }

    @Test
    public void testPartitionKeyVectorWithDeadRows() throws Throwable
    {
        for (boolean withStatic : new boolean[]{ false, true })
        {
            for (String death : DEATHS)
            {
                createTable("CREATE TABLE %s (k1 int, k2 vector<float, 2>, c int, " + (withStatic ? "s int static, " : "") + "r int, PRIMARY KEY ((k1, k2), c))");
                createIndex(PARTITION_KEY_VECTOR_INDEX);
                disableCompaction();
                if (withStatic)
                    execute("INSERT INTO %s (k1, k2, s) VALUES (1, [1, 0], 1)");
                execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 2, 1)");
                execute("INSERT INTO %s (k1, k2, c, r) VALUES (2, [1, 0.2], 1, 1)");
                execute("INSERT INTO %s (k1, k2, c, r) VALUES (3, [1, 0.4], 1, 1)");
                // row c = 1 of partition 1, as near as row c = 2, is the one that dies
                killRow(death,
                        "INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 1, 1)",
                        "DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 1",
                        "DELETE r FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 1");

                String select = "SELECT k1, c FROM %s ";
                assertRows(execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 1"), row(1, 2));
                assertRows(execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 2"), row(1, 2), row(2, 1));
                assertRows(execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, 2), row(2, 1), row(3, 1));
                assertRows(execute(select + "ORDER BY k2 ANN OF [1, 0] PER PARTITION LIMIT 1 LIMIT 10"), row(1, 2), row(2, 1), row(3, 1));
                assertRows(execute(select + "WHERE k1 = 1 AND k2 = [1, 0] ORDER BY k2 ANN OF [1, 0] LIMIT 1"), row(1, 2));
            }
        }
    }

    /**
     * When every row of a partition has died, its static row is all that is left of it, and the static row answers
     * for the partition; when that is dead too, nothing does.
     */
    @Test
    public void testPartitionKeyVectorWithDeadRowsAndStaticRow() throws Throwable
    {
        createTable(PARTITION_KEY_VECTOR_TABLE);
        createIndex(PARTITION_KEY_VECTOR_INDEX);
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        disableCompaction();
        execute("INSERT INTO %s (k1, k2, s) VALUES (1, [1, 0], 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 1, 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 2, 2)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (2, [1, 0.2], 1, 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (3, [1, 0.4], 1, 1)");
        execute("UPDATE %s SET s = 1 WHERE k1 = 3 AND k2 = [1, 0.4]");
        flush();
        execute("DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 1");
        execute("DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 2");
        // partition 3 loses its row and its static row
        execute("DELETE FROM %s WHERE k1 = 3 AND k2 = [1, 0.4] AND c = 1");
        execute("DELETE s FROM %s WHERE k1 = 3 AND k2 = [1, 0.4]");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, null), row(2, 1));
            assertRows(execute("SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT 1"), row(1, null));
            // filter-then-sort expands the key of the static row, which the predicate gives
            for (String plan : new String[]{ "", FILTER_THEN_SORT })
                assertRows(execute("SELECT k1, c FROM %s WHERE s = 1 ORDER BY k2 ANN OF [1, 0] LIMIT 10" + plan), row(1, null));
        });
        compact();
        assertRows(execute("SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, null), row(2, 1));
    }

    /**
     * The first key of a partition that the search gives reads the partition once, as many rows as the limits can
     * take: a wide partition with a static row isn't read whole for a few rows, whichever key comes first, and however
     * many sources have the key of its static row.
     */
    @Test
    public void testWidePartitionWithStaticRow() throws Throwable
    {
        createTable(PARTITION_KEY_VECTOR_TABLE);
        createIndex(PARTITION_KEY_VECTOR_INDEX);
        disableCompaction();
        // the nearest partition: its static row, written first, then many rows
        execute("INSERT INTO %s (k1, k2, s) VALUES (1, [1, 0], 1)");
        for (int c = 0; c < WIDE; c++)
            execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], ?, ?)", c, c);
        for (int k = 2; k <= 21; k++)
            execute("INSERT INTO %s (k1, k2, c, r) VALUES (?, ?, 0, 0)", k, vector(1f, k / 100f));

        for (int stage = 0; stage < 3; stage++)
        {
            // in the memtable, flushed, and with the static row in the memtable and the sstable
            if (stage == 1)
                flush();
            if (stage == 2)
                execute("INSERT INTO %s (k1, k2, s) VALUES (1, [1, 0], 2)");

            assertReadsFewRows("ORDER BY k2 ANN OF [1, 0] LIMIT 1", 1, row(1, 0));
            assertReadsFewRows("ORDER BY k2 ANN OF [1, 0] LIMIT 3", 3, row(1, 0), row(1, 1), row(1, 2));
            assertReadsFewRows("WHERE k1 = 1 AND k2 = [1, 0] ORDER BY k2 ANN OF [1, 0] LIMIT 3", 3, row(1, 0), row(1, 1), row(1, 2));
            assertReadsFewRows("ORDER BY k2 ANN OF [1, 0] PER PARTITION LIMIT 2 LIMIT 4", 4, row(1, 0), row(1, 1), row(2, 0), row(3, 0));
        }
    }

    /**
     * Checks the rows of the query, and that the replica's searcher, read up to the limit as the replica reads it,
     * fetches at most two rows per row returned: a key of the wide partition gives at most {@code limit} of its rows,
     * the other keys a row each.
     */
    private void assertReadsFewRows(String where, int limit, Object[]... rows)
    {
        String query = "SELECT k1, c FROM %s " + where;
        assertRows(execute(query), rows);
        long fetched = searchAndSnapshot(query, limit).rowsFetched;
        assertTrue(fetched + " rows fetched for " + limit + " rows", fetched <= 2L * limit);
    }

    /**
     * An sstable index whose postings have, for a partition, the key of its static row alone or the keys of its rows
     * alone (as earlier releases flushed them): those keys give the partition, its live rows, or its static row once
     * no row is live.
     */
    @Test
    public void testIndexFlushedWithOldPostings() throws Throwable
    {
        createTable(PARTITION_KEY_VECTOR_TABLE);
        createIndex(PARTITION_KEY_VECTOR_INDEX);
        disableCompaction();

        Injections.Counter oldPostings = injectOldPostings();
        execute("INSERT INTO %s (k1, k2, s) VALUES (1, [1, 0], 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 1, 1)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 2, 2)");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (2, [1, 0.1], 1, 1)");
        // the postings of partition 1's vector have the key of its static row alone
        assertThat(oldPostings.get()).isPositive();
        flush();
        Injections.deleteAll();

        String select = "SELECT k1, c FROM %s ";
        assertRowsIgnoringOrder(execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, 1), row(1, 2), row(2, 1));
        assertEquals(1, execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 1").one().getInt("k1"));
        assertRowsIgnoringOrder(execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 2"), row(1, 1), row(1, 2));
        assertRowsIgnoringOrder(execute(select + "WHERE k1 = 1 AND k2 = [1, 0] ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, 1), row(1, 2));
        assertEquals(2, execute(select + "ORDER BY k2 ANN OF [1, 0] PER PARTITION LIMIT 1 LIMIT 10").size());

        // a row deleted since, and rows written since with both keys in the postings
        execute("DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 1");
        execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 3, 3)");
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, 2), row(1, 3), row(2, 1));
            assertRowsIgnoringOrder(execute(select + "WHERE k1 = 1 AND k2 = [1, 0] ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, 2), row(1, 3));
        });

        compact();
        assertRowsIgnoringOrder(execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, 2), row(1, 3), row(2, 1));
    }

    /**
     * The rows written before the static row, in postings as earlier releases flushed them: the postings have the row
     * keys alone, which give the static row once all the rows are dead.
     */
    @Test
    public void testIndexFlushedWithOldPostingsRowsFirst() throws Throwable
    {
        for (String death : new String[]{ "none", "deleted in the memtable", "deleted and flushed", "expired", "deleted and compacted" })
        {
            createTable(PARTITION_KEY_VECTOR_TABLE);
            createIndex(PARTITION_KEY_VECTOR_INDEX);
            disableCompaction();

            Injections.Counter oldPostings = injectOldPostings();
            String ttl = death.equals("expired") ? " USING TTL 1" : "";
            execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 1, 1)" + ttl);
            execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 2, 2)" + ttl);
            execute("INSERT INTO %s (k1, k2, s) VALUES (1, [1, 0], 1)");
            execute("INSERT INTO %s (k1, k2, c, r) VALUES (2, [1, 0.1], 1, 1)");
            // the postings of partition 1's vector have the keys of its rows alone
            assertThat(oldPostings.get()).isPositive();
            flush();
            Injections.deleteAll();

            String select = "SELECT k1, c FROM %s ";
            if (death.equals("none"))
            {
                assertRowsIgnoringOrder(execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, 1), row(1, 2), row(2, 1));
                assertRowsIgnoringOrder(execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 2"), row(1, 1), row(1, 2));
                assertRowsIgnoringOrder(execute(select + "WHERE k1 = 1 AND k2 = [1, 0] ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, 1), row(1, 2));
                continue;
            }

            if (death.equals("expired"))
            {
                Thread.sleep(2100);
            }
            else
            {
                execute("DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 1");
                execute("DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 2");
                if (!death.endsWith("memtable"))
                    flush();
                if (death.endsWith("compacted"))
                    compact();
            }
            // partition 1 is its static row alone
            assertRowsIgnoringOrder(execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, null), row(2, 1));
            assertRowsIgnoringOrder(execute(select + "ORDER BY k2 ANN OF [1, 0] LIMIT 1"), row(1, null));
            assertRowsIgnoringOrder(execute(select + "WHERE k1 = 1 AND k2 = [1, 0] ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, null));
        }
    }

    /**
     * Postings as earlier releases flushed them, where a row key and the key of the static row of its partition are the
     * same key.
     */
    private static Injections.Counter injectOldPostings() throws Throwable
    {
        Injections.Counter oldPostings = Injections.newCounter("old_vector_postings")
                                                   .add(InvokePointBuilder.newInvokePoint().onClass(VectorPostings.class).onMethod("isSameKey").atEntry())
                                                   .withLastActionBuilder(action -> action.actions().doReturn("$1.equals($2)"))
                                                   .build();
        Injections.inject(oldPostings);
        return oldPostings;
    }

    /**
     * The key of a static row gives the rows of its partition, so one key can produce several rows: they must not make
     * the rows of a worse partition push the rows of a better one out of the limit.
     */
    @Test
    public void testStaticKeyGivingSeveralRows() throws Throwable
    {
        // the result depends on the token order of the partitions, so try both orders of a few pairs
        for (int[] ids : new int[][]{ { 1, 2 }, { 2, 1 }, { 3, 4 }, { 4, 3 }, { 5, 6 }, { 6, 5 } })
        {
            createTable(PARTITION_KEY_VECTOR_TABLE);
            createIndex(PARTITION_KEY_VECTOR_INDEX);
            disableCompaction();
            int b = ids[0], c = ids[1];
            // the nearest partition has a static row and two rows, the next one a static row alone, then one row
            execute("INSERT INTO %s (k1, k2, s) VALUES (9, [1, 0], 1)");
            execute("INSERT INTO %s (k1, k2, c, r) VALUES (9, [1, 0], 1, 1)");
            execute("INSERT INTO %s (k1, k2, c, r) VALUES (9, [1, 0], 2, 2)");
            execute("INSERT INTO %s (k1, k2, s) VALUES (?, [1, 0.1], 1)", b);
            execute("INSERT INTO %s (k1, k2, c, r) VALUES (?, [1, 0.2], 1, 1)", c);
            beforeAndAfterFlush(() -> assertRowsIgnoringOrder(execute("SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT 3"),
                                                              row(9, 1), row(9, 2), row(b, null)));
        }
    }
}
