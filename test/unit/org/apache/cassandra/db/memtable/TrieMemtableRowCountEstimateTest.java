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

import java.nio.ByteBuffer;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link Memtable#estimateRowCount} divides {@link Memtable#getLiveDataSize()} by
 * {@link Memtable#getEstimatedAverageRowSize()}, so both must measure a row the same way. {@link TrieMemtable} does not
 * count the clustering in its live data size, so a table here has a long clustering key.
 * The SAI query planner and the EstimatedRowCount table metric use this estimate.
 * <p>
 * The live data size counts 8 bytes for a primary key liveness, 12 bytes for a row deletion, also when they are empty,
 * and 16 bytes plus the value and the cell path for a cell.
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
                    "WITH memtable = {'class': 'TrieMemtable'}");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
            {
                // A 64-byte clustering key, which is not counted in the trie's live data size, and 32-byte map keys.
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
    public void testRowMarkersOverwritten() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = {'class': 'TrieMemtable'}");
        disableCompaction();

        // Rows written with an expiring row marker, then overwritten with a row marker that doesn't expire
        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
            {
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TTL 10000", pk, ck, ck);
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ck);
            }
        }

        assertEstimatedRowCount();
        // the rows all have the same size
        Memtable memtable = getCurrentColumnFamilyStore().getTracker().getView().getCurrentMemtable();
        assertThat(memtable.getEstimatedAverageRowSize()).isEqualTo(memtable.getLiveDataSize() / ROWS);
    }

    @Test
    public void testRowsUnderPartitionDeletion() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = {'class': 'TrieMemtable'}");
        disableCompaction();

        // Half of the partitions have large rows and are then deleted; the live data size keeps their rows
        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            boolean deleted = pk % 2 == 0;
            for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ByteBuffer.allocate(deleted ? 1000 : 10));
            if (deleted)
                execute("DELETE FROM %s WHERE pk = ?", pk);
        }

        assertEstimatedRowCount();
    }

    @Test
    public void testAverageRowSizeFollowsWrites() throws Throwable
    {
        testAverageRowSizeFollowsWrites("TrieMemtable");
    }

    @Test
    public void testAverageRowSizeFollowsWritesStage1() throws Throwable
    {
        testAverageRowSizeFollowsWrites("TrieMemtableStage1");
    }

    private void testAverageRowSizeFollowsWrites(String memtableClass) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = {'class': '" + memtableClass + "'}");
        disableCompaction();
        Memtable memtable = getCurrentColumnFamilyStore().getTracker().getView().getCurrentMemtable();
        assertThat(memtable.getEstimatedAverageRowSize()).isEqualTo(0);

        // the rows of each round all have the same size
        for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)", ck, ByteBuffer.allocate(10));
        assertThat(memtable.getEstimatedAverageRowSize()).isEqualTo(memtable.getLiveDataSize() / ROWS_PER_PARTITION);
        assertThat(Memtable.estimateRowCount(memtable)).isEqualTo(ROWS_PER_PARTITION);

        for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)", ck, ByteBuffer.allocate(1000));
        assertThat(memtable.getEstimatedAverageRowSize()).isEqualTo(memtable.getLiveDataSize() / ROWS_PER_PARTITION);
        assertThat(Memtable.estimateRowCount(memtable)).isEqualTo(ROWS_PER_PARTITION);
    }

    private void assertEstimatedRowCount()
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getTracker().getView().getCurrentMemtable();
        assertThat(memtable).isInstanceOf(TrieMemtable.class);
        // allow for the average row size being truncated to whole bytes
        assertThat(Memtable.estimateRowCount(memtable)).isBetween((long) (ROWS * 0.99), (long) (ROWS * 1.01));
    }
}
