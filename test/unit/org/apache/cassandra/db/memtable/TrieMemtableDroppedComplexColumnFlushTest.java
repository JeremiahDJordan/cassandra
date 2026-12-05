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

import com.google.common.collect.Lists;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;

/// A trie memtable that holds cells of a dropped complex column hands the sstable writer rows without that column.
public class TrieMemtableDroppedComplexColumnFlushTest extends CQLTester
{
    @Test
    public void testFlushedRowsLeaveOutDroppedComplexColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        TableMetadata before = currentTableMetadata();
        long timestamp = FBUtilities.timestampMicros();
        Thread.sleep(5);
        execute("ALTER TABLE %s DROP m");

        // a write built before the drop and applied after it
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.make(Int32Type.instance.decompose(0)));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(timestamp, FBUtilities.nowInSeconds()));
        builder.addCell(BufferCell.live(before.getColumn(ByteBufferUtil.bytes("v")), timestamp, Int32Type.instance.decompose(1)));
        builder.addCell(BufferCell.live(before.getColumn(ByteBufferUtil.bytes("m")), timestamp, Int32Type.instance.decompose(1),
                                        CellPath.create(Int32Type.instance.decompose(1))));
        new Mutation(PartitionUpdate.singleRowUpdate(before, Util.makeKey(before, 0), builder.build())).apply();

        ColumnMetadata v = currentTableMetadata().getColumn(ByteBufferUtil.bytes("v"));
        int rows = 0;
        for (Partition partition : getCurrentColumnFamilyStore().getCurrentMemtable().getFlushSet(null, null))
        {
            try (UnfilteredRowIterator iterator = partition.unfilteredIterator())
            {
                while (iterator.hasNext())
                {
                    Row row = (Row) iterator.next();
                    assertEquals(1, row.columnCount());
                    assertEquals(List.of(v), Lists.newArrayList(row.columns()));
                    rows++;
                }
            }
        }
        assertEquals(1, rows);
    }
}
