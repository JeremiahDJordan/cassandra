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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.BTreePartitionUpdate;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdateSerializer;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.trie.TrieReadMergeResolver;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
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

    @Test
    public void testFailedIndexCommitLeavesWriteEpochStable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 10) USING TIMESTAMP 500");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 20) USING TIMESTAMP 500");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 3, 30) USING TIMESTAMP 500");

        TrieMemtable mt = currentTrieMemtable();
        DecoratedKey key = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(1));
        long epoch = mt.partitionWriteEpoch(key);
        assertNotEquals(TrieMemtable.UNSTABLE_WRITE_EPOCH, epoch);

        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), 1).timestamp(600);
        builder.row(2).delete();
        PartitionUpdate update = builder.build();
        assertTrue(update.mayHaveDeletionOrExpiring());
        try (OpOrder.Group group = Keyspace.writeOrder.start())
        {
            mt.put(update, new CommitTransaction(() -> { throw new IllegalStateException("index commit failed"); }), group);
            fail("Expected the index commit to fail");
        }
        catch (IllegalStateException e)
        {
            assertEquals("index commit failed", e.getMessage());
        }

        long afterFailed = mt.partitionWriteEpoch(key);
        assertNotEquals(TrieMemtable.UNSTABLE_WRITE_EPOCH, afterFailed);
        assertNotEquals(TrieMemtable.UNSTABLE_WRITE_EPOCH, mt.totalWriteEpoch());
        assertTrue(afterFailed > epoch);

        execute("DELETE FROM %s USING TIMESTAMP 700 WHERE pk = 1 AND ck = 3");
        long after = mt.partitionWriteEpoch(key);
        assertNotEquals(TrieMemtable.UNSTABLE_WRITE_EPOCH, after);
        assertTrue(after > afterFailed);
        assertRows(execute("SELECT ck, v FROM %s WHERE pk = 1"), row(1, 10));
    }

    @Test
    public void testWriteEpochSkippedForPureLiveInsertsAndBumpedForDeletionsAndExpiring() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, m map<int, text>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        TableMetadata meta = currentTableMetadata();
        TrieMemtable mt = currentTrieMemtable();
        DecoratedKey key1 = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(1));
        DecoratedKey key2 = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(2));

        // Pure live non-expiring writes across new and existing partitions, static columns, and map element updates
        // leave partitionWriteEpoch and totalWriteEpoch unchanged.
        long baseTotal = mt.totalWriteEpoch();
        assertEquals(0L, mt.partitionWriteEpoch(key1));
        execute("INSERT INTO %s (pk, ck, s, v, m) VALUES (1, 1, 100, 10, {1: 'a'}) USING TIMESTAMP 100");
        // A collection literal {1: 'a'} carries a complex deletion, so it advances the epoch.
        long afterCollectionInit = mt.partitionWriteEpoch(key1);
        long totalAfterInit = mt.totalWriteEpoch();
        assertTrue(afterCollectionInit > 0L);
        assertTrue(totalAfterInit > baseTotal);

        execute("INSERT INTO %s (pk, ck, s, v) VALUES (1, 2, 101, 20) USING TIMESTAMP 110");
        assertEquals(afterCollectionInit, mt.partitionWriteEpoch(key1));
        assertEquals(totalAfterInit, mt.totalWriteEpoch());

        execute("UPDATE %s USING TIMESTAMP 120 SET m[2] = 'b' WHERE pk = 1 AND ck = 1");
        assertEquals(afterCollectionInit, mt.partitionWriteEpoch(key1));
        assertEquals(totalAfterInit, mt.totalWriteEpoch());

        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 10) USING TIMESTAMP 130");
        assertEquals(0L, mt.partitionWriteEpoch(key2));
        assertEquals(totalAfterInit, mt.totalWriteEpoch());

        // Remote-deserialized pure live TriePartitionUpdate and BTreePartitionUpdate also skip write-epoch bumps.
        PartitionUpdate.SimpleBuilder liveBuilder = PartitionUpdate.simpleBuilder(meta, 2).timestamp(140);
        liveBuilder.row(2).add("v", 20);
        TriePartitionUpdate liveTrieUpdate = TriePartitionUpdate.asTrieUpdate(liveBuilder.build());
        assertFalse(liveTrieUpdate.mayHaveDeletionOrExpiring());
        TriePartitionUpdate remoteLive = roundTripRemote(liveTrieUpdate, meta);
        assertFalse(remoteLive.mayHaveDeletionOrExpiring());

        ColumnMetadata vCol = meta.getColumn(ByteBuffer.wrap("v".getBytes()));
        Row.Builder btreeRowBuilder = BTreeRow.unsortedBuilder();
        btreeRowBuilder.newRow(Clustering.make(Int32Type.instance.decompose(3)));
        btreeRowBuilder.addPrimaryKeyLivenessInfo(LivenessInfo.create(150L, 0));
        btreeRowBuilder.addCell(BufferCell.live(vCol, 150L, Int32Type.instance.decompose(30)));
        BTreePartitionUpdate.Builder btreeBuilder = new BTreePartitionUpdate.Builder(meta, key2, meta.regularAndStaticColumns(), 1);
        btreeBuilder.add(btreeRowBuilder.build());
        BTreePartitionUpdate builtBTreeLive = btreeBuilder.build();
        assertFalse(builtBTreeLive.mayHaveDeletionOrExpiring());
        try (OpOrder.Group group = Keyspace.writeOrder.start())
        {
            mt.put(remoteLive, UpdateTransaction.NO_OP, group);
            assertEquals(0L, mt.partitionWriteEpoch(key2));
            assertEquals(totalAfterInit, mt.totalWriteEpoch());

            mt.put(builtBTreeLive, UpdateTransaction.NO_OP, group);
            assertEquals(0L, mt.partitionWriteEpoch(key2));
            assertEquals(totalAfterInit, mt.totalWriteEpoch());
        }
        assertRows(execute("SELECT ck, v FROM %s WHERE pk = 2"), row(1, 10), row(2, 20), row(3, 30));

        // Every deletion and expiring form advances both partitionWriteEpoch and totalWriteEpoch.
        long prevPart = mt.partitionWriteEpoch(key1);
        long prevTotal = mt.totalWriteEpoch();

        // Cell tombstone
        execute("UPDATE %s USING TIMESTAMP 200 SET v = NULL WHERE pk = 1 AND ck = 2");
        prevPart = assertEpochAdvanced(mt, key1, prevPart, prevTotal);
        prevTotal = mt.totalWriteEpoch();

        // Expiring cell (TTL)
        execute("UPDATE %s USING TTL 60 AND TIMESTAMP 210 SET v = 21 WHERE pk = 1 AND ck = 2");
        prevPart = assertEpochAdvanced(mt, key1, prevPart, prevTotal);
        prevTotal = mt.totalWriteEpoch();

        // Expiring row liveness (INSERT USING TTL)
        execute("INSERT INTO %s (pk, ck) VALUES (1, 3) USING TTL 60 AND TIMESTAMP 220");
        prevPart = assertEpochAdvanced(mt, key1, prevPart, prevTotal);
        prevTotal = mt.totalWriteEpoch();

        // Complex column deletion (collection overwrite)
        execute("UPDATE %s USING TIMESTAMP 230 SET m = ? WHERE pk = 1 AND ck = 1", Collections.singletonMap(3, "c"));
        prevPart = assertEpochAdvanced(mt, key1, prevPart, prevTotal);
        prevTotal = mt.totalWriteEpoch();

        // Row deletion
        execute("DELETE FROM %s USING TIMESTAMP 240 WHERE pk = 1 AND ck = 2");
        prevPart = assertEpochAdvanced(mt, key1, prevPart, prevTotal);
        prevTotal = mt.totalWriteEpoch();

        // Range tombstone
        execute("DELETE FROM %s USING TIMESTAMP 250 WHERE pk = 1 AND ck >= 3 AND ck <= 5");
        prevPart = assertEpochAdvanced(mt, key1, prevPart, prevTotal);
        prevTotal = mt.totalWriteEpoch();

        // Partition deletion
        execute("DELETE FROM %s USING TIMESTAMP 260 WHERE pk = 1");
        assertEpochAdvanced(mt, key1, prevPart, prevTotal);

        // Remote-deserialized deletion update bumps writeEpoch as well.
        PartitionUpdate.SimpleBuilder delBuilder = PartitionUpdate.simpleBuilder(meta, 2).timestamp(300);
        delBuilder.row(2).delete();
        TriePartitionUpdate delTrieUpdate = TriePartitionUpdate.asTrieUpdate(delBuilder.build());
        assertTrue(delTrieUpdate.mayHaveDeletionOrExpiring());
        TriePartitionUpdate remoteDel = roundTripRemote(delTrieUpdate, meta);
        assertTrue(remoteDel.mayHaveDeletionOrExpiring());
        long key2Part = mt.partitionWriteEpoch(key2);
        long key2Total = mt.totalWriteEpoch();
        try (OpOrder.Group group = Keyspace.writeOrder.start())
        {
            mt.put(remoteDel, UpdateTransaction.NO_OP, group);
        }
        assertEpochAdvanced(mt, key2, key2Part, key2Total);
    }

    @Test
    public void testViewTokenChangesOnlyForDeletionsAndExpiringWrites() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieMemtable mt = currentTrieMemtable();
        DecoratedKey key1 = cfs.decorateKey(Int32Type.instance.decompose(1));
        DecoratedKey key2 = cfs.decorateKey(Int32Type.instance.decompose(2));
        assertEquals(0L, mt.partitionWriteEpoch(key1));
        assertEquals(0L, mt.totalWriteEpoch());
        long cleanToken = viewToken(cfs, key1);

        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 10)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 20)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 10)");
        assertEquals(0L, mt.partitionWriteEpoch(key1));
        assertEquals(0L, mt.partitionWriteEpoch(key2));
        assertEquals(0L, mt.totalWriteEpoch());
        assertEquals(cleanToken, viewToken(cfs, key1));

        // The token is unstable while the first deletion is being written.
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), 1);
        builder.row(1).delete();
        AtomicLong tokenDuringWrite = new AtomicLong();
        try (OpOrder.Group group = Keyspace.writeOrder.start())
        {
            mt.put(builder.build(), new CommitTransaction(() -> tokenDuringWrite.set(viewToken(cfs, key1))), group);
        }
        assertEquals(TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN, tokenDuringWrite.get());
        long deletionEpoch = mt.partitionWriteEpoch(key1);
        long deletionTotal = mt.totalWriteEpoch();
        long deletionToken = viewToken(cfs, key1);
        assertTrue(deletionEpoch > 0L);
        assertTrue(deletionTotal > 0L);
        assertNotEquals(TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN, deletionToken);
        assertNotEquals(cleanToken, deletionToken);

        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 30) USING TTL 60");
        assertEpochAdvanced(mt, key1, deletionEpoch, deletionTotal);
        assertNotEquals(deletionToken, viewToken(cfs, key1));
        assertEquals(0L, mt.partitionWriteEpoch(key2));
    }

    private static long viewToken(ColumnFamilyStore cfs, DecoratedKey key)
    {
        return TrieReadMergeResolver.computeViewToken(cfs, cfs.select(View.select(SSTableSet.LIVE, key)), key);
    }

    private static long assertEpochAdvanced(TrieMemtable mt, DecoratedKey key, long prevPart, long prevTotal)
    {
        long part = mt.partitionWriteEpoch(key);
        long total = mt.totalWriteEpoch();
        assertNotEquals(TrieMemtable.UNSTABLE_WRITE_EPOCH, part);
        assertNotEquals(TrieMemtable.UNSTABLE_WRITE_EPOCH, total);
        assertTrue("Expected partition write epoch to advance: " + part + " <= " + prevPart, part > prevPart);
        assertTrue("Expected total write epoch to advance: " + total + " <= " + prevTotal, total > prevTotal);
        return part;
    }

    private static TriePartitionUpdate roundTripRemote(TriePartitionUpdate update, TableMetadata meta) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TriePartitionUpdateSerializer.serialize(update, out, MessagingService.VERSION_DS_21);
            ByteBuffer bytes = out.buffer();
            try (DataInputBuffer in = new DataInputBuffer(bytes, false))
            {
                return TriePartitionUpdateSerializer.deserialize(in, MessagingService.VERSION_DS_21, DeserializationHelper.Flag.FROM_REMOTE, meta);
            }
        }
    }

    private static class CommitTransaction implements UpdateTransaction
    {
        private final Runnable onCommit;

        CommitTransaction(Runnable onCommit)
        {
            this.onCommit = onCommit;
        }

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
            onCommit.run();
        }
    }
}
