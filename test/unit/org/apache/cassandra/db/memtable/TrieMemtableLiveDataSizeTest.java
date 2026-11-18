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

import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/// Checks that the live data size of a trie memtable, which [Memtable#estimateRowCount] divides by the average row
/// size, accounts for exactly the content of the memtable as it is modified by deletions and overwrites.
public class TrieMemtableLiveDataSizeTest extends CQLTester
{
    private static final String TABLE = "CREATE TABLE %s (pk int, ck int, s int static, v int, c set<int>, " +
                                        "m map<int, int>, f frozen<list<int>>, b blob, PRIMARY KEY (pk, ck)) " +
                                        "WITH memtable = 'trie'";

    @Test
    public void testPartitionDeletionOverCollections()
    {
        createTable(TABLE);
        execute("INSERT INTO %s (pk, ck, c) VALUES (0, 1, {1}) USING TIMESTAMP 10");
        execute("INSERT INTO %s (pk, ck, c) VALUES (0, 2, {2}) USING TIMESTAMP 10");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0");
        assertLiveDataSizeMatchesContent();
    }

    @Test
    public void testPartitionDeletionsAroundNewerRangeDeletion()
    {
        createTable(TABLE);
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck > 1");
        execute("DELETE FROM %s USING TIMESTAMP 10 WHERE pk = 0");
        assertLiveDataSizeMatchesContent();
        execute("DELETE FROM %s USING TIMESTAMP 30 WHERE pk = 0");
        assertLiveDataSizeMatchesContent();
    }

    @Test
    public void testRowMarkerReinsertedOverRowDeletion()
    {
        createTable(TABLE);
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 1) USING TIMESTAMP 10");
        execute("UPDATE %s USING TIMESTAMP 30 SET v = 2 WHERE pk = 0 AND ck = 1");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 1");
        assertLiveDataSizeMatchesContent();
        execute("INSERT INTO %s (pk, ck) VALUES (0, 1) USING TIMESTAMP 40");
        assertLiveDataSizeMatchesContent();
    }

    @Test
    public void testSAIQueryAfterDeletions()
    {
        createTable(TABLE);
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 1) USING TIMESTAMP 10");
        // Planning this query computes the average row size of the memtable from the row above.
        assertRows(execute("SELECT pk, ck FROM %s WHERE v = 1"), row(0, 1));

        for (int pk = 1; pk <= 10; ++pk)
        {
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = ? AND ck > 1", pk);
            execute("DELETE FROM %s USING TIMESTAMP 10 WHERE pk = ?", pk);
            execute("DELETE FROM %s USING TIMESTAMP 30 WHERE pk = ?", pk);
        }
        assertRows(execute("SELECT pk, ck FROM %s WHERE v = 1"), row(0, 1));
        assertLiveDataSizeMatchesContent();
    }

    @Test
    public void testFailedIndexTransactionStartLeavesLiveDataSizeUnchanged()
    {
        createTable(TABLE);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(cfs.metadata(), 0).timestamp(10);
        builder.row(1).add("v", 1);
        put(builder.build(), new FailingUpdateTransaction(false, Integer.MAX_VALUE));
        long liveDataSize = cfs.getCurrentMemtable().getLiveDataSize();
        assertLiveDataSizeMatchesContent();

        // Nothing is merged, but the updater still holds the size change of the write above.
        builder = PartitionUpdate.simpleBuilder(cfs.metadata(), 0).timestamp(20);
        builder.row(2).add("v", 2);
        putFailing(builder.build(), new FailingUpdateTransaction(true, Integer.MAX_VALUE));
        assertEquals(liveDataSize, cfs.getCurrentMemtable().getLiveDataSize());
        assertLiveDataSizeMatchesContent();
    }

    private void put(PartitionUpdate update, UpdateTransaction indexer)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (OpOrder.Group writeGroup = cfs.keyspace.writeOrder.start())
        {
            cfs.getCurrentMemtable().put(update, indexer, writeGroup);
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

    private void assertLiveDataSizeMatchesContent()
    {
        assertLiveDataSizeMatchesContent("");
    }

    /// Checks that the live data size of the current memtable is equal to the summed weight of its content, and to the
    /// live data size of a new memtable into which the current content of the memtable is written with one update per
    /// partition.
    private void assertLiveDataSizeMatchesContent(String message)
    {
        assertLiveDataSizeMatchesStoredContent(message);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getCurrentMemtable();
        Memtable rewritten = cfs.metadata().params.memtable.factory().create(null, cfs.metadata, cfs);
        try
        {
            ColumnFilter columnFilter = ColumnFilter.all(cfs.metadata());
            try (OpOrder.Group readGroup = memtable.readOrdering().start();
                 UnfilteredPartitionIterator partitions = memtable.partitionIterator(columnFilter,
                                                                                     DataRange.allData(cfs.getPartitioner()),
                                                                                     SSTableReadsListener.NOOP_LISTENER);
                 OpOrder.Group writeGroup = cfs.keyspace.writeOrder.start())
            {
                while (partitions.hasNext())
                {
                    try (UnfilteredRowIterator partition = partitions.next())
                    {
                        rewritten.put(TriePartitionUpdate.fromIterator(partition), UpdateTransaction.NO_OP, writeGroup);
                    }
                }
            }
            assertEquals(message, rewritten.getLiveDataSize(), memtable.getLiveDataSize());
        }
        finally
        {
            OpOrder.Barrier barrier = cfs.keyspace.writeOrder.newBarrier();
            barrier.issue();
            rewritten.switchOut(barrier, new AtomicReference<>(CommitLogPosition.NONE));
            rewritten.discard();
        }
    }

    /// Checks that the live data size of the current memtable is not negative and is equal to the summed weight of
    /// the content stored in its trie: cells, row markers other than [LivenessInfo#EMPTY], and the deletion opened by
    /// each tombstone boundary that changes the deletion.
    private void assertLiveDataSizeMatchesStoredContent(String message)
    {
        Memtable memtable = getCurrentColumnFamilyStore().getCurrentMemtable();
        assertTrue(memtable instanceof TrieMemtable);
        assertTrue(message + " live data size " + memtable.getLiveDataSize(), memtable.getLiveDataSize() >= 0);
        assertTrue(message, Memtable.estimateRowCount(memtable) >= 0);

        long storedSize = 0;
        try (OpOrder.Group readGroup = memtable.readOrdering().start())
        {
            for (Object content : ((TrieMemtable) memtable).mergedTrie.contentOnlyTrie().values())
            {
                if (content instanceof CellData)
                    storedSize += ((CellData<?, ?>) content).dataSizeWithoutPath();
                else if (content instanceof LivenessInfo && !((LivenessInfo) content).isEmpty())
                    storedSize += ((LivenessInfo) content).dataSize();
            }
            for (TrieTombstoneMarker marker : ((TrieMemtable) memtable).mergedTrie.deletionOnlyTrie().values())
            {
                DeletionTime rightSide = marker.rightDeletion();
                if (marker.isBoundary() && rightSide != null && !rightSide.equals(marker.leftDeletion()))
                    storedSize += rightSide.dataSize();
            }
        }
        assertEquals(message, storedSize, memtable.getLiveDataSize());
    }

    private static class InjectedFailure extends RuntimeException
    {
        InjectedFailure()
        {
            super("Injected failure");
        }
    }

    /// Index transaction that fails the write in [#start], or in the call to [#onCellUpdate] that follows the given
    /// number of successful ones. The trie memtable makes that call while merging, after the cell has been applied.
    private static class FailingUpdateTransaction implements UpdateTransaction
    {
        private final boolean failInStart;
        private int cellUpdatesBeforeFailure;

        FailingUpdateTransaction(boolean failInStart, int cellUpdatesBeforeFailure)
        {
            this.failInStart = failInStart;
            this.cellUpdatesBeforeFailure = cellUpdatesBeforeFailure;
        }

        public void start()
        {
            if (failInStart)
                throw new InjectedFailure();
        }

        public void onCellUpdate(Cell<?> original, Cell<?> merged)
        {
            if (cellUpdatesBeforeFailure-- == 0)
                throw new InjectedFailure();
        }

        public void onPartitionDeletion(DeletionTime deletionTime) {}
        public void onRangeTombstone(RangeTombstone rangeTombstone) {}
        public void onInserted(Row row) {}
        public void onUpdated(Row existing, Row updated) {}
        public void startRow(Clustering clustering, LivenessInfo existingLiveness, Row.Deletion existingDeletion,
                             LivenessInfo updatedLiveness, Row.Deletion updatedDeletion) {}
        public void onComplexColumnDeletion(ColumnMetadata column, DeletionTime deletionTime) {}
        public void commit() {}
    }
}
