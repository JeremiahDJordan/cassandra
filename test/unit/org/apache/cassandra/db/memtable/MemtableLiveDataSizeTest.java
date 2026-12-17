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

import java.util.List;

import com.google.common.collect.ImmutableList;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;

/**
 * Tests that the live data size of a memtable, and the on-heap memory it owns, are the same for the same rows, whether
 * a row was written once or merged from several writes.
 */
@RunWith(Parameterized.class)
public class MemtableLiveDataSizeTest extends CQLTester
{
    private static final String INSERT = "INSERT INTO %s (pk, ck, v) VALUES (0, ?, 1) USING TIMESTAMP ";

    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static List<Object> parameters()
    {
        return ImmutableList.of("SkipListMemtable", "TrieMemtableStage1", "TrieMemtable");
    }

    @Test
    public void testTtlAddedToRowMarker()
    {
        assertEquals(liveDataSize(INSERT + "2000 AND TTL 100000"),
                     liveDataSize(INSERT + "1000", INSERT + "2000 AND TTL 100000"));
    }

    @Test
    public void testTtlRemovedFromRowMarker()
    {
        assertEquals(liveDataSize(INSERT + "2000"),
                     liveDataSize(INSERT + "1000 AND TTL 100000", INSERT + "2000"));
    }

    @Test
    public void testRowDeletionOverRowMarkerWithTtl()
    {
        String delete = "DELETE FROM %s USING TIMESTAMP 2000 WHERE pk = 0 AND ck = ?";
        assertEquals(liveDataSize(delete),
                     liveDataSize(INSERT + "1000 AND TTL 100000", delete));
    }

    @Test
    public void testRowDeletionKeepingNewerCell()
    {
        String update = "UPDATE %s USING TIMESTAMP 3000 SET v = 2 WHERE pk = 0 AND ck = ?";
        String delete = "DELETE FROM %s USING TIMESTAMP 2000 WHERE pk = 0 AND ck = ?";
        assertEquals(liveDataSize(delete, update),
                     liveDataSize(INSERT + "1000 AND TTL 100000", update, delete));
    }

    @Test
    public void testRowDeletionOverCollection()
    {
        String delete = "DELETE FROM %s USING TIMESTAMP 2000 WHERE pk = 0 AND ck = ?";
        assertEquals(liveDataSize(delete),
                     liveDataSize("INSERT INTO %s (pk, ck, s) VALUES (0, ?, {1}) USING TIMESTAMP 1000", delete));
        assertEquals(liveDataSize(delete),
                     liveDataSize("UPDATE %s USING TIMESTAMP 1000 SET s = s + {1} WHERE pk = 0 AND ck = ?", delete));
    }

    private long liveDataSize(String... writes)
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, s set<int>, PRIMARY KEY (pk, ck)) WITH memtable = {'class': '" + memtable + "'}");
        for (int ck = 0; ck < 10; ck++)
        {
            for (String write : writes)
                execute(write, ck);
        }
        return getCurrentColumnFamilyStore().getCurrentMemtable().getLiveDataSize();
    }

    /**
     * A row marker that a write adds to an existing row is owned on-heap as when the row is written with it at once.
     */
    @Test
    public void testRowMarkerAddedToExistingRow()
    {
        assertSameOnHeap("UPDATE %s USING TIMESTAMP 1000 SET v = 1 WHERE pk = 0 AND ck = ?",
                         "INSERT INTO %s (pk, ck, v) VALUES (0, ?, 1) USING TIMESTAMP 1000");
    }

    /**
     * A row deletion that a write adds to an existing row is owned on-heap as when the row is written with it at once.
     */
    @Test
    public void testRowDeletionAddedToExistingRow()
    {
        assertSameOnHeap("UPDATE %s USING TIMESTAMP 1000 SET v = 1 WHERE pk = 0 AND ck = ?",
                         "DELETE FROM %s USING TIMESTAMP 500 WHERE pk = 0 AND ck = ?");
    }

    /**
     * Applies the two writes to each row of one table one after the other, and to each row of another table in one
     * batch, and checks that both tables own the same on-heap memory.
     */
    private void assertSameOnHeap(String first, String second)
    {
        assumeTrue(memtable.equals("TrieMemtable"));
        String merged = createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = {'class': '" + memtable + "'}");
        String batched = createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = {'class': '" + memtable + "'}");
        ColumnFamilyStore cfsMerged = getColumnFamilyStore(KEYSPACE, merged);
        ColumnFamilyStore cfsBatched = getColumnFamilyStore(KEYSPACE, batched);
        Util.flush(cfsMerged);
        Util.flush(cfsBatched);
        Memtable memtableMerged = cfsMerged.getTracker().getView().getCurrentMemtable();
        Memtable memtableBatched = cfsBatched.getTracker().getView().getCurrentMemtable();

        String mergedTable = KEYSPACE + '.' + merged;
        String batchedTable = KEYSPACE + '.' + batched;
        for (int ck = 0; ck < 50; ck++)
        {
            execute(String.format(first, mergedTable), ck);
            execute(String.format(second, mergedTable), ck);
            execute("BEGIN UNLOGGED BATCH " + String.format(first, batchedTable) + "; " + String.format(second, batchedTable) + "; APPLY BATCH", ck, ck);
        }

        assertSame(memtableMerged, cfsMerged.getTracker().getView().getCurrentMemtable());
        assertSame(memtableBatched, cfsBatched.getTracker().getView().getCurrentMemtable());
        assertEquals(memtable, memtableMerged.getClass().getSimpleName());
        assertEquals(Memtable.getMemoryUsage(memtableBatched).ownsOnHeap, Memtable.getMemoryUsage(memtableMerged).ownsOnHeap);
    }

    /**
     * A failed merge leaves the trie of a trie memtable unchanged, so it must not change the memtable's live data size,
     * which {@link Memtable#estimateRowCount} divides by the average row size, nor its other statistics.
     */
    @Test
    public void testFailedMergeLeavesLiveDataSizeUnchanged()
    {
        createTrieMemtableTable();
        execute("INSERT INTO %s (pk, ck, v, s) VALUES (0, 1, 1, {1, 2}) USING TIMESTAMP 10");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        long liveDataSize = memtable().getLiveDataSize();

        // A new row, failing once it has been merged.
        PartitionUpdate.SimpleBuilder insertBuilder = PartitionUpdate.simpleBuilder(cfs.metadata(), 0).timestamp(20);
        insertBuilder.row(2).add("v", 2).add("s", set(3, 4));
        PartitionUpdate insert = insertBuilder.build();
        putFailing(insert, new FailingUpdateTransaction(false, 0));
        assertEquals(liveDataSize, memtable().getLiveDataSize());

        // A row deletion, failing once it has been merged.
        PartitionUpdate.SimpleBuilder deleteBuilder = PartitionUpdate.simpleBuilder(cfs.metadata(), 0).timestamp(30);
        deleteBuilder.row(1).delete();
        PartitionUpdate deletion = deleteBuilder.build();
        putFailing(deletion, new FailingUpdateTransaction(false, 0));
        assertEquals(liveDataSize, memtable().getLiveDataSize());

        // A failure before anything is merged.
        putFailing(insert, new FailingUpdateTransaction(true, Integer.MAX_VALUE));
        assertEquals(liveDataSize, memtable().getLiveDataSize());

        put(insert, new FailingUpdateTransaction(false, Integer.MAX_VALUE));
        put(deletion, new FailingUpdateTransaction(false, Integer.MAX_VALUE));
        assertRows(execute("SELECT ck, v, s FROM %s WHERE pk = 0"), row(2, 2, set(3, 4)));
    }

    /**
     * Failed deletions of a row can't take the live data size below zero, which would make the estimated row count
     * negative and fail SAI queries.
     */
    @Test
    public void testSAIQueryAfterFailedDeletions()
    {
        createTrieMemtableTable();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 1) USING TIMESTAMP 10");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        long liveDataSize = memtable().getLiveDataSize();

        for (int i = 0; i < 5; ++i)
        {
            PartitionUpdate.SimpleBuilder deleteBuilder = PartitionUpdate.simpleBuilder(cfs.metadata(), 0).timestamp(20);
            deleteBuilder.row(1).delete();
            putFailing(deleteBuilder.build(), new FailingUpdateTransaction(false, 0));
        }

        assertEquals(liveDataSize, memtable().getLiveDataSize());
        assertTrue(Memtable.estimateRowCount(memtable()) >= 0);
        assertRows(execute("SELECT pk, ck FROM %s WHERE v = 1"), row(0, 1));
    }

    /**
     * The minimum timestamp of the memtable, which flush writes to the SSTable metadata, and its operation count.
     */
    @Test
    public void testFailedMergeLeavesStatisticsUnchanged()
    {
        createTrieMemtableTable();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 1) USING TIMESTAMP 10");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable current = memtable();
        long minTimestamp = current.getMinTimestamp();
        long operations = current.getOperations();

        // An older row, failing once it has been merged.
        PartitionUpdate.SimpleBuilder insertBuilder = PartitionUpdate.simpleBuilder(cfs.metadata(), 0).timestamp(5);
        insertBuilder.row(2).add("v", 2);
        putFailing(insertBuilder.build(), new FailingUpdateTransaction(false, 0));
        // An older partition deletion, failing before anything is merged.
        putFailing(PartitionUpdate.simpleBuilder(cfs.metadata(), 0).timestamp(3).delete().build(),
                   new FailingUpdateTransaction(true, Integer.MAX_VALUE));

        assertEquals(minTimestamp, current.getMinTimestamp());
        assertEquals(operations, current.getOperations());
        assertRows(execute("SELECT pk, ck, v FROM %s"), row(0, 1, 1));
    }

    private void createTrieMemtableTable()
    {
        assumeTrue(!memtable.equals("SkipListMemtable"));
        createTable("CREATE TABLE %s (pk int, ck int, v int, s set<int>, PRIMARY KEY (pk, ck)) WITH memtable = {'class': '" + memtable + "'}");
    }

    private Memtable memtable()
    {
        Memtable current = getCurrentColumnFamilyStore().getTracker().getView().getCurrentMemtable();
        assertEquals(memtable, current.getClass().getSimpleName());
        return current;
    }

    private void put(PartitionUpdate update, UpdateTransaction indexer)
    {
        try (OpOrder.Group writeGroup = Keyspace.writeOrder.start())
        {
            memtable().put(update, indexer, writeGroup);
        }
    }

    private void putFailing(PartitionUpdate update, FailingUpdateTransaction indexer)
    {
        try
        {
            put(update, indexer);
            fail("Expected the write to fail");
        }
        catch (InjectedFailure e)
        {
            // expected
        }
    }

    private static class InjectedFailure extends RuntimeException
    {
        InjectedFailure()
        {
            super("Injected failure");
        }
    }

    /**
     * Index transaction that fails the write in {@link #start}, or at the row event that follows the given number of
     * successful ones. The trie memtables report a row while merging, after it has been applied.
     */
    private static class FailingUpdateTransaction implements UpdateTransaction
    {
        private final boolean failInStart;
        private int rowsBeforeFailure;

        FailingUpdateTransaction(boolean failInStart, int rowsBeforeFailure)
        {
            this.failInStart = failInStart;
            this.rowsBeforeFailure = rowsBeforeFailure;
        }

        public void start()
        {
            if (failInStart)
                throw new InjectedFailure();
        }

        public void onInserted(Row row)
        {
            maybeFail();
        }

        public void onUpdated(Row existing, Row updated)
        {
            maybeFail();
        }

        private void maybeFail()
        {
            if (rowsBeforeFailure-- == 0)
                throw new InjectedFailure();
        }

        public void onPartitionDeletion(DeletionTime deletionTime) {}
        public void onRangeTombstone(RangeTombstone rangeTombstone) {}
        public void commit() {}
    }
}
