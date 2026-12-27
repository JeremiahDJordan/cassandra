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
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;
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
}
