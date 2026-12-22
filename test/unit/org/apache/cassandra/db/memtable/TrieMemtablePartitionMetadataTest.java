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
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TrieMemtablePartitionMetadataTest extends CQLTester
{
    private TrieMemtable currentTrieMemtable()
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable mt = cfs.getTracker().getView().getCurrentMemtable();
        assertTrue("Expected TrieMemtable but got " + mt.getClass(), mt instanceof TrieMemtable);
        return (TrieMemtable) mt;
    }

    private TrieMemtable.PartitionData partitionDataFor(TrieMemtable mt, int pk)
    {
        DecoratedKey dk = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(pk));
        DeletionAwareTrie<Object, TrieTombstoneMarker> trie = mt.partitionTrie(dk);
        assertNotNull("Expected partition " + pk + " in memtable", trie);
        Object root = trie.get(ByteComparable.EMPTY);
        assertTrue(root instanceof TrieMemtable.PartitionData);
        return (TrieMemtable.PartitionData) root;
    }

    @Test
    public void testLiveOnlyPartitionHasZeroDeletionMetadata() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 100) USING TIMESTAMP 500");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 200) USING TIMESTAMP 600");

        TrieMemtable mt = currentTrieMemtable();
        assertFalse(mt.hasDeletionOrExpiringTimestamp());
        assertEquals(Long.MIN_VALUE, mt.maxDeletionOrExpiringTimestamp());

        TrieMemtable.PartitionData pd = partitionDataFor(mt, 1);
        assertEquals(0, pd.totalDeletionBranchMarkers());
        assertEquals(0, pd.deletionFlags());
        assertFalse(pd.hasMaxDeletionOrExpiringTimestamp());
        assertEquals(Long.MIN_VALUE, pd.maxDeletionOrExpiringTimestamp());
    }

    @Test
    public void testRowRangeAndPartitionDeletionsTrackFlagsCountAndMaxTimestamp() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");

        // Partition 1: row deletion (1000) + complex deletion from whole-map replacement (1200 - 1 = 1199)
        execute("DELETE FROM %s USING TIMESTAMP 1000 WHERE pk = 1 AND ck = 5");
        execute("UPDATE %s USING TIMESTAMP 1200 SET m = {1: 10} WHERE pk = 1 AND ck = 6");

        TrieMemtable mt = currentTrieMemtable();
        assertTrue(mt.hasDeletionOrExpiringTimestamp());
        assertEquals(1199L, mt.maxDeletionOrExpiringTimestamp());

        TrieMemtable.PartitionData pd1 = partitionDataFor(mt, 1);
        assertTrue(pd1.totalDeletionBranchMarkers() >= 2);
        assertTrue((pd1.deletionFlags() & TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH) != 0);
        assertEquals(0, pd1.deletionFlags() & TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION);
        assertTrue(pd1.hasMaxDeletionOrExpiringTimestamp());
        assertEquals(1199L, pd1.maxDeletionOrExpiringTimestamp());

        // Partition 2: partition deletion sets PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION
        execute("DELETE FROM %s USING TIMESTAMP 2500 WHERE pk = 2");
        TrieMemtable.PartitionData pd2 = partitionDataFor(mt, 2);
        assertTrue(pd2.totalDeletionBranchMarkers() >= 1);
        assertTrue((pd2.deletionFlags() & TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH) != 0);
        assertTrue((pd2.deletionFlags() & TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION) != 0);
        assertEquals(2500L, pd2.maxDeletionOrExpiringTimestamp());
        assertEquals(2500L, mt.maxDeletionOrExpiringTimestamp());

        // Superseding partition deletion on pk=1 subsumes inner markers; count stays non-negative and drops shadowed ones
        int beforeSupersede = pd1.totalDeletionBranchMarkers();
        execute("DELETE FROM %s USING TIMESTAMP 3000 WHERE pk = 1");
        assertTrue(pd1.totalDeletionBranchMarkers() < beforeSupersede);
        assertTrue(pd1.totalDeletionBranchMarkers() >= 1);
        assertEquals(3000L, pd1.maxDeletionOrExpiringTimestamp());
        assertEquals(3000L, mt.maxDeletionOrExpiringTimestamp());
    }

    @Test
    public void testCellTombstoneExpiringCellAndNegativeTimestamp() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");

        // Negative timestamp cell tombstone
        execute("DELETE v FROM %s USING TIMESTAMP -500 WHERE pk = 10 AND ck = 1");

        TrieMemtable mt = currentTrieMemtable();
        assertTrue(mt.hasDeletionOrExpiringTimestamp());
        assertEquals(-500L, mt.maxDeletionOrExpiringTimestamp());

        TrieMemtable.PartitionData pd10 = partitionDataFor(mt, 10);
        assertEquals(0, pd10.totalDeletionBranchMarkers());
        assertTrue((pd10.deletionFlags() & TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING) != 0);
        assertTrue(pd10.hasMaxDeletionOrExpiringTimestamp());
        assertEquals(-500L, pd10.maxDeletionOrExpiringTimestamp());

        // Expiring row + cell at higher negative timestamp
        execute("INSERT INTO %s (pk, ck, v) VALUES (11, 1, 42) USING TIMESTAMP -100 AND TTL 3600");
        TrieMemtable.PartitionData pd11 = partitionDataFor(mt, 11);
        assertTrue((pd11.deletionFlags() & TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING) != 0);
        assertTrue(pd11.hasMaxDeletionOrExpiringTimestamp());
        assertEquals(-100L, pd11.maxDeletionOrExpiringTimestamp());
        assertEquals(-100L, mt.maxDeletionOrExpiringTimestamp());
    }

    @Test
    public void testFailedIndexCommitLeavesWriteEpochStable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 10) USING TIMESTAMP 500");

        TrieMemtable mt = currentTrieMemtable();
        DecoratedKey key = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(1));
        long epoch = mt.partitionWriteEpoch(key);
        assertNotEquals(TrieMemtable.UNSTABLE_WRITE_EPOCH, epoch);

        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), 1).timestamp(600);
        builder.row(2).add("v", 20);
        PartitionUpdate update = builder.build();
        try (OpOrder.Group group = Keyspace.writeOrder.start())
        {
            mt.put(update, new FailingCommitTransaction(), group);
            fail("Expected the index commit to fail");
        }
        catch (IllegalStateException e)
        {
            assertEquals("index commit failed", e.getMessage());
        }

        assertNotEquals(TrieMemtable.UNSTABLE_WRITE_EPOCH, mt.partitionWriteEpoch(key));
        assertNotEquals(TrieMemtable.UNSTABLE_WRITE_EPOCH, mt.totalWriteEpoch());

        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 3, 30) USING TIMESTAMP 700");
        long after = mt.partitionWriteEpoch(key);
        assertNotEquals(TrieMemtable.UNSTABLE_WRITE_EPOCH, after);
        assertTrue(after > epoch);
        assertRows(execute("SELECT ck, v FROM %s WHERE pk = 1"), row(1, 10), row(2, 20), row(3, 30));
    }

    private static class FailingCommitTransaction implements UpdateTransaction
    {
        public void start() {}
        public void onPartitionDeletion(DeletionTime deletionTime) {}
        public void onRangeTombstone(RangeTombstone rangeTombstone) {}
        public void onInserted(Row row) {}
        public void onUpdated(Row existing, Row updated) {}
        public void startRow(Clustering clustering, LivenessInfo existingLiveness, Row.Deletion existingDeletion, LivenessInfo updatedLiveness, Row.Deletion updatedDeletion) {}
        public void onCellUpdate(Cell<?> original, Cell<?> merged) {}
        public void onComplexColumnDeletion(ColumnMetadata column, DeletionTime deletionTime) {}

        public void commit()
        {
            throw new IllegalStateException("index commit failed");
        }
    }

    @Test
    public void testStaticColumnTableMarksPartitionOrStaticDeletionFlag() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        execute("DELETE s FROM %s USING TIMESTAMP 700 WHERE pk = 1");

        TrieMemtable mt = currentTrieMemtable();
        TrieMemtable.PartitionData pd = partitionDataFor(mt, 1);
        assertTrue((pd.deletionFlags() & TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING) != 0);
        assertTrue((pd.deletionFlags() & TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION) != 0);
        assertEquals(700L, pd.maxDeletionOrExpiringTimestamp());
    }
}
