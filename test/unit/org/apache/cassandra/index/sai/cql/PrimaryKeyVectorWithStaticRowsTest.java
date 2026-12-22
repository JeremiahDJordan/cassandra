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
import java.util.List;

import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.junit.Assert.assertEquals;

/**
 * ANN ordering by a vector in a primary key column. A vector in the partition key is the vector of the static row and
 * of every row of the partition, and the key of a static row compares equal to every row key of its partition.
 */
public class PrimaryKeyVectorWithStaticRowsTest extends SAITester.Versioned
{
    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        return List.of(new Object[]{ Version.EC }, new Object[]{ Version.GA });
    }

    private void createPartitionKeyVectorTable()
    {
        createTable("CREATE TABLE %s (k1 int, k2 vector<float, 2>, c int, s int static, r int, l set<int>, PRIMARY KEY ((k1, k2), c))");
        createIndex("CREATE CUSTOM INDEX ON %s(k2) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        disableCompaction();
    }

    @Test
    public void testRowsAndStaticRows() throws Throwable
    {
        createPartitionKeyVectorTable();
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

        String select = "SELECT k1, c FROM %s ";
        String ann = "ORDER BY k2 ANN OF [1, 0] ";
        beforeAndAfterFlush(() -> {
            assertRows(execute(select + ann + "LIMIT 10"), row(1, 1), row(1, 2), row(2, 1), row(2, 2), row(3, null), row(4, 1), row(4, 2));
            assertRows(execute(select + ann + "LIMIT 3"), row(1, 1), row(1, 2), row(2, 1));
            assertRows(execute(select + ann + "PER PARTITION LIMIT 1 LIMIT 10"), row(1, 1), row(2, 1), row(3, null), row(4, 1));
            assertRows(execute(select + "WHERE k1 = 1 AND k2 = [1, 0] " + ann + "LIMIT 10"), row(1, 1), row(1, 2));
            assertRows(execute(select + "WHERE k1 = 3 AND k2 = [1, 0.2] " + ann + "LIMIT 10"), row(3, null));
        });

        // partition 1 keeps one live row and partition 4 keeps only its static row
        execute("DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 1");
        execute("DELETE FROM %s WHERE k1 = 4 AND k2 = [1, 0.3] AND c = 1");
        execute("DELETE FROM %s WHERE k1 = 4 AND k2 = [1, 0.3] AND c = 2");
        beforeAndAfterFlush(() -> assertRows(execute(select + ann + "LIMIT 10"),
                                             row(1, 2), row(2, 1), row(2, 2), row(3, null), row(4, null)));
    }

    @Test
    public void testPredicates() throws Throwable
    {
        createPartitionKeyVectorTable();
        createIndex("CREATE CUSTOM INDEX ON %s(k1) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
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
                assertRows(execute("SELECT k1, c FROM %s WHERE k1 = 3 ORDER BY k2 ANN OF [1, 0] LIMIT 10" + plan), row(3, null));
                assertRows(execute("SELECT k1, c FROM %s WHERE s = 1 ORDER BY k2 ANN OF [1, 0] LIMIT 10" + plan),
                           row(1, 1), row(1, 2), row(3, null));
            }
        });
    }

    /**
     * A partition with a static row alone, whose key is in several sources, takes one slot of the limit.
     */
    @Test
    public void testStaticOnlyPartitionInSeveralSources() throws Throwable
    {
        String select = "SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT ";
        // the result depends on the token order of the two partitions
        for (int[] ids : new int[][]{ { 1, 2 }, { 2, 1 } })
        {
            for (boolean secondFlush : new boolean[]{ false, true })
            {
                createPartitionKeyVectorTable();
                int a = ids[0], p = ids[1];
                // a, the nearest, has a static row and a row; p has a static row alone, written twice
                execute("INSERT INTO %s (k1, k2, s) VALUES (?, [1, 0], 1)", a);
                execute("INSERT INTO %s (k1, k2, c, r) VALUES (?, [1, 0], 1, 1)", a);
                execute("INSERT INTO %s (k1, k2, s) VALUES (?, [1, 0.1], 1)", p);
                execute("INSERT INTO %s (k1, k2, c, r) VALUES (7, [1, 0.2], 1, 1)");
                execute("INSERT INTO %s (k1, k2, c, r) VALUES (8, [1, 0.3], 1, 1)");
                flush();
                execute("INSERT INTO %s (k1, k2, s) VALUES (?, [1, 0.1], 2)", p);
                if (secondFlush)
                    flush();

                assertRows(execute(select + 2), row(a, 1), row(p, null));
                assertRows(execute(select + 3), row(a, 1), row(p, null), row(7, 1));
                assertRows(execute(select + 10), row(a, 1), row(p, null), row(7, 1), row(8, 1));
            }
        }
    }

    /**
     * The index has keys for rows that were deleted or expired since. A primary key column has no cell to tell such a
     * key is stale with, so the row has to be live, or the key takes a slot of the limit and of its partition.
     */
    @Test
    public void testStaleKeys() throws Throwable
    {
        for (String variant : new String[]{ "deleted in the memtable", "deleted in a second sstable", "expired" })
        {
            createTable("CREATE TABLE %s (k int, c vector<float, 2>, r int, PRIMARY KEY (k, c))");
            createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
            disableCompaction();
            execute("INSERT INTO %s (k, c, r) VALUES (1, [1, 0.1], 11)");
            execute("INSERT INTO %s (k, c, r) VALUES (2, [1, 0.2], 22)");
            execute("INSERT INTO %s (k, c, r) VALUES (2, [1, 0.3], 23)");
            // the nearest row, [1, 0] of partition 1, is the one that dies
            killRow(variant, "INSERT INTO %s (k, c, r) VALUES (1, [1, 0], 1)", "DELETE FROM %s WHERE k = 1 AND c = [1, 0]");

            assertRows(execute("SELECT k, r FROM %s ORDER BY c ANN OF [1, 0] LIMIT 2"), row(1, 11), row(2, 22));
            assertRows(execute("SELECT k, r FROM %s ORDER BY c ANN OF [1, 0] PER PARTITION LIMIT 1 LIMIT 10"), row(1, 11), row(2, 22));

            createPartitionKeyVectorTable();
            execute("INSERT INTO %s (k1, k2, s) VALUES (1, [1, 0], 1)");
            execute("INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 2, 1)");
            execute("INSERT INTO %s (k1, k2, c, r) VALUES (2, [1, 0.2], 1, 1)");
            // row c = 1 of partition 1, as near as row c = 2, is the one that dies
            killRow(variant,
                    "INSERT INTO %s (k1, k2, c, r) VALUES (1, [1, 0], 1, 1)",
                    "DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 1");

            assertRows(execute("SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT 1"), row(1, 2));
            assertRows(execute("SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT 10"), row(1, 2), row(2, 1));
        }
    }

    /**
     * A partition whose rows are dead isn't a match through its live static row for a filter that the static row
     * doesn't satisfy on its own, even if a dead row satisfies it (a negation on a regular column).
     */
    @Test
    public void testDeadRowsWithLiveStaticRow() throws Throwable
    {
        createPartitionKeyVectorTable();
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(l) USING 'StorageAttachedIndex'");
        // 1: a deleted row; 2: a row without a marker whose cells are deleted; 3: a live row that matches
        for (int k = 1; k <= 3; k++)
            execute("INSERT INTO %s (k1, k2, s) VALUES (?, ?, 1)", k, vector(1f, k / 10f));
        execute("INSERT INTO %s (k1, k2, c, l) VALUES (1, [1, 0.1], 1, {2})");
        execute("DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0.1] AND c = 1");
        execute("UPDATE %s SET l = {2} WHERE k1 = 2 AND k2 = [1, 0.2] AND c = 1");
        execute("DELETE l FROM %s WHERE k1 = 2 AND k2 = [1, 0.2] AND c = 1");
        execute("INSERT INTO %s (k1, k2, c, l) VALUES (3, [1, 0.3], 1, {2})");

        beforeAndAfterFlush(() -> {
            for (int limit : new int[]{ 1, 10 })
                assertRows(execute("SELECT k1, c FROM %s WHERE s = 2 OR l NOT CONTAINS 1 ORDER BY k2 ANN OF [1, 0] LIMIT " + limit),
                           row(3, 1));
        });
    }

    private void killRow(String variant, String insert, String delete) throws Throwable
    {
        switch (variant)
        {
            case "deleted in the memtable":
                execute(insert);
                execute(delete);
                break;
            case "deleted in a second sstable":
                execute(insert);
                flush();
                execute(delete);
                flush();
                break;
            default:
                execute(insert + " USING TTL 1");
                Thread.sleep(2100);
        }
    }

    @Test
    public void testOrderByPartitionKeyVectorWithStaticRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 vector<float, 2>, c int, s int static, r int, PRIMARY KEY ((k1, k2), c))");
        createIndex("CREATE CUSTOM INDEX ON %s(k2) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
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
        CheckedFunction check = () -> {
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
        };
        beforeAndAfterFlush(check);
        compact();
        check.apply();

        // deleting a row takes its key out of the postings, not the key of the static row, which is equal to it
        execute("DELETE FROM %s WHERE k1 = 1 AND k2 = [1, 0] AND c = 1");
        execute("DELETE FROM %s WHERE k1 = 4 AND k2 = [1, 0.3] AND c = 1");
        execute("DELETE FROM %s WHERE k1 = 4 AND k2 = [1, 0.3] AND c = 2");
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k1, c FROM %s ORDER BY k2 ANN OF [1, 0] LIMIT 10"),
                                    row(1, 2), row(2, 1), row(2, 2), row(3, null), row(4, null));
        });
    }

    private static int countRowsOfPartition(UntypedResultSet rows, int k1)
    {
        int count = 0;
        for (UntypedResultSet.Row row : rows)
            if (row.getInt("k1") == k1)
                count++;
        return count;
    }
}
