/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.rows;

import java.util.ArrayList;
import java.util.List;

import com.google.common.collect.Lists;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class BTreeRowTest
{
    private final TableMetadata metadata = TableMetadata.builder("", "")
                                                        .addPartitionKeyColumn("pk", Int32Type.instance)
                                                        .addClusteringColumn("ck", Int32Type.instance)
                                                        .addRegularColumn("v1", Int32Type.instance)
                                                        .addRegularColumn("v2", Int32Type.instance)
                                                        .build();
    private final ColumnMetadata v2Metadata = metadata.regularAndStaticColumns().columns(false).getSimple(1);
    private final ColumnMetadata v1Metadata = metadata.regularAndStaticColumns().columns(false).getSimple(0);

    private BTreeRow.Builder row(int ck, Cell<?>... columns)
    {
        BTreeRow.Builder builder = new BTreeRow.Builder(true);
        builder.newRow(Util.clustering(metadata.comparator, ck));
        for (Cell<?> cell : columns)
            builder.addCell(cell);
        return builder;
    }

    private Cell<?> cell(ColumnMetadata metadata, int v, long timestamp)
    {
        return new BufferCell(metadata,
                              timestamp,
                              BufferCell.NO_TTL,
                              BufferCell.NO_DELETION_TIME,
                              ByteBufferUtil.bytes(v),
                              null);
    }

    @Test
    public void testRowMinTimespampFromCells()
    {
        int v1CellTimestamp = 1000;
        int v2CellTimestamp = 500;
        int primaryKeyTimestamp = 2000;
        BTreeRow.Builder builder = row(1, cell(v1Metadata, 1, v1CellTimestamp), cell(v2Metadata, 1, v2CellTimestamp));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(primaryKeyTimestamp, FBUtilities.nowInSeconds()));
        Row row = builder.build();
        assertEquals(v2CellTimestamp, row.minTimestamp());
    }

    @Test
    public void testRowMinTimespampFromPrimaryKeyListener()
    {
        int v1CellTimestamp = 1000;
        int v2CellTimestamp = 500;
        int primaryKeyTimestamp = 100;
        BTreeRow.Builder builder = row(2, cell(v1Metadata, 1, v1CellTimestamp), cell(v2Metadata, 1, v2CellTimestamp));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(primaryKeyTimestamp, FBUtilities.nowInSeconds()));
        Row row = builder.build();
        assertEquals(primaryKeyTimestamp, row.minTimestamp());
    }

    @Test
    public void testRowMinTimespampFromDeletionShadowable()
    {
        int v1CellTimestamp = 1000;
        int v2CellTimestamp = 500;
        int primaryKeyTimestamp = 100;
        int deletionTimestamp = 50;
        BTreeRow.Builder builder = row(3, cell(v1Metadata, 1, v1CellTimestamp), cell(v2Metadata, 1, v2CellTimestamp));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(primaryKeyTimestamp, FBUtilities.nowInSeconds()));
        builder.addRowDeletion(new Row.Deletion(DeletionTime.build(deletionTimestamp, FBUtilities.nowInSeconds()), true));
        Row row = builder.build();
        assertEquals(primaryKeyTimestamp, row.minTimestamp());
    }

    @Test
    public void testRowMinTimespampFromDeletion()
    {
        int v1CellTimestamp = 1000;
        int v2CellTimestamp = 500;
        int primaryKeyTimestamp = 100;
        int deletionTimestamp = 50;
        BTreeRow.Builder builder = row(3, cell(v1Metadata, 1, v1CellTimestamp), cell(v2Metadata, 1, v2CellTimestamp));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(primaryKeyTimestamp, FBUtilities.nowInSeconds()));
        builder.addRowDeletion(new Row.Deletion(DeletionTime.build(deletionTimestamp, FBUtilities.nowInSeconds()), false));
        Row row = builder.build();
        assertEquals(deletionTimestamp, row.minTimestamp());
    }

    @Test
    public void testFilterDropsComplexDeletionOfDroppedColumn()
    {
        TableMetadata table = TableMetadata.builder("ks", "tbl")
                                           .addPartitionKeyColumn("pk", Int32Type.instance)
                                           .addClusteringColumn("ck", Int32Type.instance)
                                           .addRegularColumn("m", MapType.getInstance(Int32Type.instance, Int32Type.instance, true))
                                           .build();
        ColumnMetadata m = table.getColumn(ByteBufferUtil.bytes("m"));
        long now = FBUtilities.nowInSeconds();
        DeletionTime complexDeletion = DeletionTime.build(5, now);

        BTreeRow.Builder builder = BTreeRow.sortedBuilder();
        builder.newRow(Util.clustering(table.comparator, 1));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(100, now));
        builder.addComplexDeletion(m, complexDeletion);
        builder.addCell(BufferCell.live(m, 20, ByteBufferUtil.bytes(1), CellPath.create(ByteBufferUtil.bytes(1))));
        Row row = builder.build();

        // Dropped before the complex deletion: nothing is filtered.
        ComplexColumnData filtered = row.filter(ColumnFilter.all(table), table.unbuild().recordColumnDrop(m, 3).build())
                                        .getComplexColumnData(m);
        assertEquals(complexDeletion, filtered.complexDeletion());
        assertEquals(1, filtered.cellsCount());

        // Dropped after the complex deletion but before the cell: like sstable reads, drop the complex deletion.
        filtered = row.filter(ColumnFilter.all(table), table.unbuild().recordColumnDrop(m, 10).build())
                      .getComplexColumnData(m);
        assertEquals(DeletionTime.LIVE, filtered.complexDeletion());
        assertEquals(1, filtered.cellsCount());

        // Dropped after everything: the column is gone.
        assertNull(row.filter(ColumnFilter.all(table), table.unbuild().recordColumnDrop(m, 30).build())
                      .getComplexColumnData(m));
    }

    @Test
    public void testComplexCellsInAnyOrder()
    {
        TableMetadata table = TableMetadata.builder("ks", "tbl")
                                           .addPartitionKeyColumn("pk", Int32Type.instance)
                                           .addClusteringColumn("ck", Int32Type.instance)
                                           .addRegularColumn("m", MapType.getInstance(Int32Type.instance, Int32Type.instance, true))
                                           .build();
        ColumnMetadata m = table.getColumn(ByteBufferUtil.bytes("m"));
        DeletionTime complexDeletion = DeletionTime.build(5, FBUtilities.nowInSeconds());

        Cell<?> shadowed = mapCell(m, 0, 0, 4);
        Cell<?> older = mapCell(m, 1, 1, 10);
        Cell<?> newer = mapCell(m, 1, 2, 20);
        Cell<?> second = mapCell(m, 2, 2, 10);
        Cell<?> third = mapCell(m, 3, 3, 10);

        List<List<Cell<?>>> orders = List.of(List.of(shadowed, older, second, third),
                                             List.of(shadowed, older, newer, second, third),
                                             List.of(third, newer, shadowed, second, older),
                                             List.of(second, third, older, shadowed));
        for (List<Cell<?>> order : orders)
        {
            for (boolean withDeletion : new boolean[]{ false, true })
            {
                BTreeRow.Builder builder = BTreeRow.unsortedBuilder();
                builder.newRow(Util.clustering(table.comparator, 1));
                if (withDeletion)
                    builder.addComplexDeletion(m, complexDeletion);
                order.forEach(builder::addCell);
                ComplexColumnData data = builder.build().getComplexColumnData(m);

                List<Cell<?>> expected = new ArrayList<>();
                if (!withDeletion)
                    expected.add(shadowed);
                expected.add(order.contains(newer) ? newer : older);
                expected.add(second);
                expected.add(third);
                assertEquals(withDeletion ? complexDeletion : DeletionTime.LIVE, data.complexDeletion());
                assertEquals(expected, Lists.newArrayList(data.iterator()));
            }
        }
    }

    private static Cell<?> mapCell(ColumnMetadata column, int key, int value, long timestamp)
    {
        return BufferCell.live(column, timestamp, ByteBufferUtil.bytes(value), CellPath.create(ByteBufferUtil.bytes(key)));
    }
}
