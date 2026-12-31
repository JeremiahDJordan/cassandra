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

import java.util.Arrays;

import org.junit.Before;
import org.junit.Test;

/**
 * Ordering by an index on a non-static column (ANN, generic {@code ORDER BY}, BM25) with a predicate on an index on a
 * static column or on a partition key component, whose keys stand for their whole partition.
 */
public class StaticPredicateOrderByTest extends VectorTester
{
    private static final String[] PLANS = { "", FILTER_THEN_SORT, SORT_THEN_FILTER };

    @Before
    public void setExactSearch()
    {
        // the ANN results are checked exactly
        setMaxBruteForceRows(Integer.MAX_VALUE);
    }

    // the orderings of the rows by v, n and t are the same
    private static final String[] ORDERINGS = { "ORDER BY v ANN OF [1, 0]", "ORDER BY n ASC", "ORDER BY t BM25 OF 'apple'" };

    private void assertOrdered(String query, Object[]... expected)
    {
        assertOrderedWithOptions(query, "", expected);
    }

    private void assertOrderedWithOptions(String query, String extraOption, Object[]... expected)
    {
        for (String plan : PLANS)
        {
            String options = plan;
            if (!extraOption.isEmpty())
                options = options.isEmpty() ? " WITH " + extraOption : options + " AND " + extraOption;
            for (int limit : new int[]{ 1, 2, 3, 100 })
            {
                Object[][] rows = Arrays.copyOf(expected, Math.min(limit, expected.length));
                assertRows(execute(String.format("%s LIMIT %d%s", query, limit, options)), rows);
            }
        }
    }

    private void createOrderingIndexes()
    {
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = { 'index_analyzer': 'standard' }");
    }

    /**
     * Inserts a row whose rank is the distance of v to [1, 0], n, and the number of words other than "apple" in t.
     */
    private void insertRow(String keyColumns, int rank, Object... key)
    {
        Object[] values = Arrays.copyOf(key, key.length + 3);
        values[key.length] = vector(1f, rank / 10f);
        values[key.length + 1] = rank;
        values[key.length + 2] = "pear ".repeat(rank) + "apple ".repeat(7 - rank);
        execute("INSERT INTO %s (" + keyColumns + ", v, n, t) VALUES (" + "?, ".repeat(key.length) + "?, ?, ?)", values);
    }

    @Test
    public void testStaticColumnPredicate() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v vector<float, 2>, n int, t text, PRIMARY KEY(pk, ck))");
        createOrderingIndexes();
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        disableCompaction();

        // partitions 0, 1 and 2 have s = 0, 1 and 2; by rank, the rows are (0, 2), (1, 2), (2, 1), (1, 1), (0, 1), (2, 2)
        for (int pk = 0; pk < 3; pk++)
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
        int[][] rows = { { 0, 1, 5 }, { 0, 2, 0 }, { 1, 1, 3 }, { 1, 2, 1 }, { 2, 1, 2 }, { 2, 2, 6 } };
        for (int[] row : rows)
            insertRow("pk, ck", row[2], row[0], row[1]);

        runThenFlushThenCompact(() -> {
            for (String ordering : ORDERINGS)
            {
                assertOrdered("SELECT pk, ck FROM %s WHERE s >= 1 " + ordering, row(1, 2), row(2, 1), row(1, 1), row(2, 2));
                assertOrdered("SELECT pk, ck FROM %s WHERE s = 2 " + ordering, row(2, 1), row(2, 2));
                assertOrdered("SELECT pk, ck FROM %s WHERE pk = 1 AND s = 1 " + ordering, row(1, 2), row(1, 1));
                assertOrdered("SELECT pk, ck FROM %s WHERE s = 7 " + ordering);
                for (String plan : PLANS)
                    assertRows(execute("SELECT pk, ck FROM %s WHERE s >= 1 " + ordering + " PER PARTITION LIMIT 1 LIMIT 10" + plan),
                               row(1, 2), row(2, 1));
            }
            assertOrdered("SELECT pk, ck FROM %s WHERE s >= 1 ORDER BY n DESC", row(2, 2), row(1, 1), row(2, 1), row(1, 2));
        });

        // a partition whose rows are deleted, and one whose static value no longer matches
        execute("DELETE FROM %s WHERE pk = 1 AND ck >= 0");
        execute("UPDATE %s SET s = 0 WHERE pk = 2");
        execute("UPDATE %s SET s = 5 WHERE pk = 0");
        runThenFlushThenCompact(() -> {
            for (String ordering : ORDERINGS)
                assertOrdered("SELECT pk, ck FROM %s WHERE s >= 1 " + ordering, row(0, 2), row(0, 1));
        });
    }

    @Test
    public void testPartitionKeyComponentPredicate() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, ck int, s int static, v vector<float, 2>, n int, t text, PRIMARY KEY((k1, k2), ck))");
        createOrderingIndexes();
        createIndex("CREATE CUSTOM INDEX ON %s(k1) USING 'StorageAttachedIndex'");
        disableCompaction();

        // (1, 1): a static row and rows; (1, 2): rows; (1, 3): a static row; (2, 1): rows of another k1
        execute("INSERT INTO %s (k1, k2, s) VALUES (1, 1, 1)");
        insertRow("k1, k2, ck", 1, 1, 1, 1);
        insertRow("k1, k2, ck", 4, 1, 1, 2);
        insertRow("k1, k2, ck", 2, 1, 2, 1);
        insertRow("k1, k2, ck", 3, 1, 2, 2);
        execute("INSERT INTO %s (k1, k2, s) VALUES (1, 3, 1)");
        insertRow("k1, k2, ck", 0, 2, 1, 1);

        runThenFlushThenCompact(() -> {
            for (String ordering : ORDERINGS)
                assertOrdered("SELECT k1, k2, ck FROM %s WHERE k1 = 1 " + ordering, row(1, 1, 1), row(1, 2, 1), row(1, 2, 2), row(1, 1, 2));
        });
    }

    /**
     * A predicate on a regular column, sorted by another index whose sstable segment starts at the static row of the
     * first partition, which compares equal to every row of that partition: all those rows stay in range.
     */
    @Test
    public void testRegularPredicate() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, q int, v vector<float, 2>, n int, t text, PRIMARY KEY(pk, ck))");
        createOrderingIndexes();
        createIndex("CREATE CUSTOM INDEX ON %s(q) USING 'StorageAttachedIndex'");
        disableCompaction();

        // the static values and the rows in the same memtable; the rows with q = 1 are, by rank, (1, 2), (2, 2), (1, 1), (2, 1)
        for (int pk = 0; pk < 3; pk++)
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
        int[][] rows = { { 0, 1, 5 }, { 0, 2, 0 }, { 1, 1, 3 }, { 1, 2, 1 }, { 2, 1, 4 }, { 2, 2, 2 } };
        for (int[] row : rows)
        {
            insertRow("pk, ck", row[2], row[0], row[1]);
            execute("UPDATE %s SET q = ? WHERE pk = ? AND ck = ?", row[0] >= 1 ? 1 : 0, row[0], row[1]);
        }

        runThenFlushThenCompact(() -> {
            for (String ordering : ORDERINGS)
                assertOrdered("SELECT pk, ck FROM %s WHERE q = 1 " + ordering, row(1, 2), row(2, 2), row(1, 1), row(2, 1));
        });
    }

    /**
     * A vector in a clustering column has a value in every row, but no cell holds it.
     */
    @Test
    public void testClusteringVector() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c vector<float, 2>, s int static, r int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        disableCompaction();
        execute("INSERT INTO %s (k, c, s, r) VALUES (1, [1, 0], 1, 1)");
        execute("INSERT INTO %s (k, c, r) VALUES (1, [1, 0.5], 2)");
        execute("INSERT INTO %s (k, c, s, r) VALUES (2, [1, 0.1], 2, 1)");
        execute("INSERT INTO %s (k, s) VALUES (3, 1)");

        beforeAndAfterFlush(() -> assertOrdered("SELECT k, r FROM %s WHERE s = 1 ORDER BY c ANN OF [1, 0]", row(1, 1), row(1, 2)));
    }

    /**
     * After dropping the last static column, pre-drop SSTables still emit static partition-key entries without a
     * clustering. Overlapping pre-drop and post-drop SSTables must expand those keys for ANN, generic ORDER BY, and
     * disjunctive BM25 queries that do not intersect with term postings.
     */
    @Test
    public void testDroppedStaticColumnWithPartitionKeyPredicate() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, ck int, s int static, v vector<float, 2>, n int, t text, PRIMARY KEY ((k1, k2), ck))");
        createOrderingIndexes();
        createIndex("CREATE CUSTOM INDEX ON %s(k1) USING 'StorageAttachedIndex'");
        disableCompaction();

        // Pre-drop SSTable holds static rows and regular rows for partitions (1, 1), (1, 2), and (2, 1).
        execute("INSERT INTO %s (k1, k2, s) VALUES (1, 1, 1)");
        insertRow("k1, k2, ck", 1, 1, 1, 1);
        execute("INSERT INTO %s (k1, k2, s) VALUES (1, 2, 2)");
        insertRow("k1, k2, ck", 3, 1, 2, 1);
        execute("INSERT INTO %s (k1, k2, s) VALUES (2, 1, 3)");
        insertRow("k1, k2, ck", 0, 2, 1, 1);
        flush();

        execute("ALTER TABLE %s DROP s");

        // Post-drop writes add rows to the same partitions (1, 1) and (1, 2), plus a new partition (1, 3).
        insertRow("k1, k2, ck", 4, 1, 1, 2);
        insertRow("k1, k2, ck", 2, 1, 2, 2);
        insertRow("k1, k2, ck", 5, 1, 3, 1);

        runThenFlushThenCompact(() -> {
            assertRowsIgnoringOrder(execute("SELECT k1, k2, ck FROM %s WHERE k1 = 1"),
                                    row(1, 1, 1), row(1, 1, 2), row(1, 2, 1), row(1, 2, 2), row(1, 3, 1));
            for (String ordering : ORDERINGS)
            {
                assertOrdered("SELECT k1, k2, ck FROM %s WHERE k1 = 1 " + ordering,
                              row(1, 1, 1), row(1, 2, 2), row(1, 2, 1), row(1, 1, 2), row(1, 3, 1));
            }
            assertOrderedWithOptions("SELECT k1, k2, ck FROM %s WHERE k1 = 1 ORDER BY t BM25 OF 'apple missing'",
                                     "bm25_options = {'operator': 'OR'}",
                                     row(1, 1, 1), row(1, 2, 2), row(1, 2, 1), row(1, 1, 2), row(1, 3, 1));
        });
    }

    /**
     * After dropping the last static column, regular-column full scans such as NOT CONTAINS must skip historical
     * static keys in pre-drop SSTables so unioning with overlapping post-drop SSTables does not collapse regular rows.
     */
    @Test
    public void testDroppedStaticColumnWithRegularNotContainsScan() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, tags set<text>, v vector<float, 2>, n int, t text, PRIMARY KEY (pk, ck))");
        createOrderingIndexes();
        createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex'");
        disableCompaction();

        // Pre-drop SSTable with static rows and regular rows.
        execute("INSERT INTO %s (pk, s) VALUES (1, 1)");
        insertRow("pk, ck", 0, 1, 1);
        execute("UPDATE %s SET tags = {'skip'} WHERE pk = 1 AND ck = 1");
        insertRow("pk, ck", 3, 1, 2);
        execute("UPDATE %s SET tags = {'keep'} WHERE pk = 1 AND ck = 2");
        execute("INSERT INTO %s (pk, s) VALUES (2, 2)");
        insertRow("pk, ck", 2, 2, 1);
        execute("UPDATE %s SET tags = {'keep'} WHERE pk = 2 AND ck = 1");
        flush();

        execute("ALTER TABLE %s DROP s");

        // Post-drop writes to overlapping partitions 1 and 2.
        insertRow("pk, ck", 1, 1, 3);
        execute("UPDATE %s SET tags = {'keep'} WHERE pk = 1 AND ck = 3");
        insertRow("pk, ck", 4, 2, 2);
        execute("UPDATE %s SET tags = {'keep'} WHERE pk = 2 AND ck = 2");

        runThenFlushThenCompact(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE tags NOT CONTAINS 'skip'"),
                                    row(1, 2), row(1, 3), row(2, 1), row(2, 2));
            for (String ordering : ORDERINGS)
            {
                assertOrdered("SELECT pk, ck FROM %s WHERE tags NOT CONTAINS 'skip' " + ordering,
                              row(1, 3), row(2, 1), row(1, 2), row(2, 2));
            }
            assertOrderedWithOptions("SELECT pk, ck FROM %s WHERE tags NOT CONTAINS 'skip' ORDER BY t BM25 OF 'apple missing'",
                                     "bm25_options = {'operator': 'OR'}",
                                     row(1, 3), row(2, 1), row(1, 2), row(2, 2));
        });
    }
}
