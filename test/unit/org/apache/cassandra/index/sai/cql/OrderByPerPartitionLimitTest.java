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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;

/**
 * Index ordering (ANN, BM25 and generic {@code ORDER BY ... ASC/DESC}) with {@code PER PARTITION LIMIT}: the results
 * have the best rows of each partition, in the order of the query, so the best row of a partition must be kept even
 * when it isn't its first row in clustering order.
 */
public class OrderByPerPartitionLimitTest extends SAITester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Test
    public void testRegularVector() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, r int, v vector<float, 2>, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        createIndex("CREATE CUSTOM INDEX ON %s(r) USING 'StorageAttachedIndex'");

        // by distance to [1, 0]: (0, 3), (1, 2), (2, 1), (1, 1), (0, 2), (0, 1)
        double[][] data = { { 0, 1, 0.5 }, { 0, 2, 0.4 }, { 0, 3, 0.0 },
                            { 1, 1, 0.3 }, { 1, 2, 0.1 },
                            { 2, 1, 0.2 } };
        for (double[] d : data)
            execute("INSERT INTO %s (pk, ck, r, v) VALUES (?, ?, ?, [1, " + d[2] + "])", (int) d[0], (int) d[1], (int) d[1]);

        String select = "SELECT pk, ck FROM %s ";
        String ann = "ORDER BY v ANN OF [1, 0] ";
        runThenFlushThenCompact(() -> {
            assertRows(execute(select + ann + "PER PARTITION LIMIT 1 LIMIT 100"), row(0, 3), row(1, 2), row(2, 1));
            assertRows(execute(select + ann + "PER PARTITION LIMIT 1 LIMIT 2"), row(0, 3), row(1, 2));
            assertRows(execute(select + ann + "PER PARTITION LIMIT 2 LIMIT 4"), row(0, 3), row(1, 2), row(2, 1), row(1, 1));
            assertRows(execute(select + ann + "PER PARTITION LIMIT 2 LIMIT 100"), row(0, 3), row(1, 2), row(2, 1), row(1, 1), row(0, 2));
            assertRows(execute(select + "WHERE r >= 2 " + ann + "PER PARTITION LIMIT 1 LIMIT 100"), row(0, 3), row(1, 2));
            assertRowsNet(executeNetWithPaging(select + ann + "PER PARTITION LIMIT 1 LIMIT 100", 2), row(0, 3), row(1, 2), row(2, 1));
        });
    }

    @Test
    public void testGenericOrderBy() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, r int, val int, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(r) USING 'StorageAttachedIndex'");

        // by val: (0, 3), (3, 1), (1, 2), (2, 1), (1, 1), (0, 2), (3, 2), (0, 1)
        int[][] data = { { 0, 1, 50 }, { 0, 2, 40 }, { 0, 3, 0 },
                         { 1, 1, 30 }, { 1, 2, 10 },
                         { 2, 1, 20 },
                         { 3, 1, 5 }, { 3, 2, 45 } };
        for (int[] d : data)
            execute("INSERT INTO %s (pk, ck, r, val) VALUES (?, ?, ?, ?)", d[0], d[1], d[1], d[2]);

        String select = "SELECT pk, ck FROM %s ";
        runThenFlushThenCompact(() -> {
            assertRows(execute(select + "ORDER BY val ASC PER PARTITION LIMIT 1 LIMIT 100"), row(0, 3), row(3, 1), row(1, 2), row(2, 1));
            assertRows(execute(select + "ORDER BY val ASC PER PARTITION LIMIT 1 LIMIT 3"), row(0, 3), row(3, 1), row(1, 2));
            assertRows(execute(select + "ORDER BY val ASC PER PARTITION LIMIT 2 LIMIT 100"),
                       row(0, 3), row(3, 1), row(1, 2), row(2, 1), row(1, 1), row(0, 2), row(3, 2));
            assertRows(execute(select + "ORDER BY val DESC PER PARTITION LIMIT 1 LIMIT 100"), row(0, 1), row(3, 2), row(1, 1), row(2, 1));
            assertRows(execute(select + "WHERE r >= 2 ORDER BY val ASC PER PARTITION LIMIT 1 LIMIT 100"), row(0, 3), row(1, 2), row(3, 2));
            assertRowsNet(executeNetWithPaging(select + "ORDER BY val ASC PER PARTITION LIMIT 1 LIMIT 100", 2),
                          row(0, 3), row(3, 1), row(1, 2), row(2, 1));
        });
    }

    @Test
    public void testBM25() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, t text, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // { pk, ck, occurrences of the term in a document of 10 words }: by score, (0, 3), (1, 2), (2, 1), (1, 1),
        // (0, 2), (0, 1)
        int[][] data = { { 0, 1, 1 }, { 0, 2, 2 }, { 0, 3, 9 },
                         { 1, 1, 3 }, { 1, 2, 7 },
                         { 2, 1, 5 } };
        for (int[] d : data)
            execute("INSERT INTO %s (pk, ck, t) VALUES (?, ?, ?)", d[0], d[1], "apple ".repeat(d[2]) + "pear ".repeat(10 - d[2]));

        String select = "SELECT pk, ck FROM %s ORDER BY t BM25 OF 'apple' ";
        runThenFlushThenCompact(() -> {
            assertRows(execute(select + "PER PARTITION LIMIT 1 LIMIT 100"), row(0, 3), row(1, 2), row(2, 1));
            assertRows(execute(select + "PER PARTITION LIMIT 2 LIMIT 4"), row(0, 3), row(1, 2), row(2, 1), row(1, 1));
            assertRowsNet(executeNetWithPaging(select + "PER PARTITION LIMIT 1 LIMIT 100", 2), row(0, 3), row(1, 2), row(2, 1));
        });
    }

    /**
     * Keys whose rows were deleted or changed after a flush, so the index of the sstable has keys that are no longer
     * valid: they don't take a slot of their partition. The best row of partition 0 is deleted, and the best row of
     * partition 1 gets a worse value.
     */
    @Test
    public void testStaleKeys() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, 2>, PRIMARY KEY(pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        disableCompaction();
        double[][] data = { { 0, 1, 0.5 }, { 0, 2, 0.4 }, { 0, 3, 0.0 },
                            { 1, 1, 0.3 }, { 1, 2, 0.1 },
                            { 2, 1, 0.2 } };
        for (double[] d : data)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, [1, " + d[2] + "])", (int) d[0], (int) d[1]);
        flush();
        execute("DELETE FROM %s WHERE pk = 0 AND ck = 3");
        execute("UPDATE %s SET v = [1, 0.9] WHERE pk = 1 AND ck = 2");

        // by distance to [1, 0]: (2, 1), (1, 1), (0, 2), (0, 1), (1, 2)
        String select = "SELECT pk, ck FROM %s ORDER BY v ANN OF [1, 0] ";
        runThenFlushThenCompact(() -> {
            assertRows(execute(select + "PER PARTITION LIMIT 1 LIMIT 100"), row(2, 1), row(1, 1), row(0, 2));
            assertRows(execute(select + "PER PARTITION LIMIT 1 LIMIT 2"), row(2, 1), row(1, 1));
        });
    }
}
