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

package org.apache.cassandra.db.memtable;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link Memtable#estimateRowCount} divides {@link Memtable#getLiveDataSize()} by
 * {@link Memtable#getEstimatedAverageRowSize()}, so both must measure a row the same way. {@link TrieMemtable} does not
 * count keys (clustering, cell paths) in its live data size, but reads rows back as {@code BTreeRow}s whose
 * {@code dataSize()} does (CNDB-19778), which made the estimate shrink as the keys grew. The SAI query planner and the
 * EstimatedRowCount table metric use this estimate.
 */
public class TrieMemtableRowCountEstimateTest extends CQLTester
{
    private static final int PARTITIONS = 10;
    private static final int ROWS_PER_PARTITION = 10;
    private static final int ROWS = PARTITIONS * ROWS_PER_PARTITION;

    @Test
    public void testTextClusteringAndCollections() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, s set<int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
            {
                // A 64-byte clustering key and 32-byte map keys: neither is counted in the trie's live data size.
                // Setting whole collections also writes a complex deletion for each of them.
                String ck = String.format("%064d", r);
                execute("INSERT INTO %s (pk, ck, v, m, s) VALUES (?, ?, ?, ?, ?)",
                        pk, ck, r,
                        map(String.format("%032d", 1), 1, String.format("%032d", 2), 2, String.format("%032d", 3), 3),
                        set(1, 2, 3));
            }
        }

        assertEstimatedRowCount();
    }

    @Test
    public void testCollectionAppends() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<text, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();

        // UPDATEs: no row marker and no complex deletion, only map cells with 32-byte keys
        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
                execute("UPDATE %s SET m = m + ? WHERE pk = ? AND ck = ?",
                        map(String.format("%032d", ck), ck, String.format("%032d", ck + 1), ck + 1), pk, ck);

        assertEstimatedRowCount();
    }

    @Test
    public void testOverwrites() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int round = 0; round < 3; round++)
            for (int pk = 0; pk < PARTITIONS; pk++)
                for (int r = 0; r < ROWS_PER_PARTITION; r++)
                    execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?)",
                            pk, String.format("%064d", r), round + r,
                            map(String.format("%032d", round), round, String.format("%032d", 9), 9));

        assertEstimatedRowCount();
    }

    @Test
    public void testTtls() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
                execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?) USING TTL 100000",
                        pk, String.format("%064d", r), r,
                        map(String.format("%032d", 1), 1, String.format("%032d", 2), 2));

        assertEstimatedRowCount();
    }

    @Test
    public void testDeletesOfRowsWithData() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
            {
                String ck = String.format("%064d", r);
                execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?)",
                        pk, ck, r, map(String.format("%032d", 1), 1, String.format("%032d", 2), 2));
                // all the data of the row is deleted after it was written
                execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);
            }
        }

        assertEstimatedRowCount();
    }

    @Test
    public void testUpdates() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        // UPDATE does not write a primary key liveness
        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
                execute("UPDATE %s SET v = ?, m = ? WHERE pk = ? AND ck = ?",
                        r, map(String.format("%032d", 1), 1, String.format("%032d", 2), 2),
                        pk, String.format("%064d", r));

        assertEstimatedRowCount();
    }

    @Test
    public void testDeletesOfUpdatedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
            {
                String ck = String.format("%064d", r);
                execute("UPDATE %s SET v = ?, m = ? WHERE pk = ? AND ck = ?",
                        r, map(String.format("%032d", 1), 1, String.format("%032d", 2), 2), pk, ck);
                execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);
            }
        }

        assertEstimatedRowCount();
    }

    @Test
    public void testBlindRowDeletes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
                execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, String.format("%064d", r));

        assertEstimatedRowCount();
    }

    @Test
    public void testBlindCollectionDeletes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
                execute("DELETE m FROM %s WHERE pk = ? AND ck = ?", pk, String.format("%064d", r));

        assertEstimatedRowCount();
    }

    @Test
    public void testCollectionDeletesOfRowsWithData() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
            {
                String ck = String.format("%064d", r);
                execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?)",
                        pk, ck, r, map(String.format("%032d", 1), 1, String.format("%032d", 2), 2));
                execute("DELETE m FROM %s WHERE pk = ? AND ck = ?", pk, ck);
            }
        }

        assertEstimatedRowCount();
    }

    private void assertEstimatedRowCount()
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getCurrentMemtable();
        assertThat(memtable).isInstanceOf(TrieMemtable.class);

        // the size of every row, measured the way the estimate does, is what the live data size counts
        long rowCount = 0;
        long totalSize = 0;
        try (OpOrder.Group ignored = memtable.readOrdering().start();
             var partitions = memtable.partitionIterator(ColumnFilter.all(cfs.metadata()),
                                                         DataRange.allData(cfs.getPartitioner()),
                                                         SSTableReadsListener.NOOP_LISTENER))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator rows = partitions.next())
                {
                    while (rows.hasNext())
                    {
                        Unfiltered unfiltered = rows.next();
                        if (unfiltered.isRow())
                        {
                            rowCount++;
                            totalSize += ((TrieMemtable) memtable).rowDataSizeForEstimate((Row) unfiltered);
                        }
                    }
                }
            }
        }
        assertThat(rowCount).isEqualTo(ROWS);
        assertThat(totalSize).isEqualTo(memtable.getLiveDataSize());

        long estimate = Memtable.estimateRowCount(memtable);
        // the average is truncated to whole bytes, and sampled from the first 100 rows
        assertThat(estimate).isBetween((long) (ROWS * 0.99), (long) (ROWS * 1.01) + 1);
    }
}
