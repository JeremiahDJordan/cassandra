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

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.DeletionPurger;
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
import static org.junit.Assert.assertTrue;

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
    public void testStrictLivenessPurgeKeepsRowWithoutLivenessInfo()
    {
        long now = FBUtilities.nowInSeconds();
        Row row = row(1, BufferCell.tombstone(v1Metadata, 10, now), cell(v2Metadata, 1, 10)).build();
        Row purged = row.purge((timestamp, localDeletionTime) -> false, now, true);
        assertTrue(purged.getCell(v1Metadata).isTombstone());
        assertEquals(1, purged.getCell(v2Metadata).buffer().getInt());
    }

    @Test
    public void testStrictLivenessPurgeDropsRowWhoseLivenessInfoIsPurged()
    {
        long now = FBUtilities.nowInSeconds();
        BTreeRow.Builder builder = row(1, cell(v1Metadata, 1, 10));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.expiring(10, 1, now - 7200));
        assertNull(builder.build().purge(purgeOlderThanAnHour(now), now, true));
    }

    @Test
    public void testStrictLivenessPurgeKeepsOnlyTombstonesOfRowWhoseLivenessInfoIsPurged()
    {
        long now = FBUtilities.nowInSeconds();
        BTreeRow.Builder builder = row(1, BufferCell.tombstone(v1Metadata, 20, now), cell(v2Metadata, 1, 10));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.expiring(10, 1, now - 7200));
        Row purged = builder.build().purge(purgeOlderThanAnHour(now), now, true);
        assertTrue(purged.primaryKeyLivenessInfo().isEmpty());
        assertTrue(purged.getCell(v1Metadata).isTombstone());
        assertNull(purged.getCell(v2Metadata));
        assertNull(purged.purge((timestamp, localDeletionTime) -> true, now, true));
    }

    @Test
    public void testStrictLivenessPurgeKeepsLivenessInfoWhileOtherSourcesHoldThePartition()
    {
        long now = FBUtilities.nowInSeconds();
        BTreeRow.Builder builder = row(1, BufferCell.tombstone(v1Metadata, 20, now - 7200), cell(v2Metadata, 1, 30));
        LivenessInfo liveness = LivenessInfo.expiring(10, 1, now - 7200);
        builder.addPrimaryKeyLivenessInfo(liveness);
        // another source holds data of the partition from timestamp 1000
        Row purged = builder.build().purge((timestamp, localDeletionTime) -> localDeletionTime < now - 3600 && timestamp < 1000, now, true);
        assertEquals(liveness, purged.primaryKeyLivenessInfo());
        assertNull(purged.getCell(v1Metadata));
        assertEquals(1, purged.getCell(v2Metadata).buffer().getInt());

        // or while a row deletion is left
        builder = row(1, cell(v2Metadata, 1, 30));
        builder.addPrimaryKeyLivenessInfo(liveness);
        builder.addRowDeletion(Row.Deletion.regular(DeletionTime.build(5, now)));
        assertEquals(liveness, builder.build().purge(purgeOlderThanAnHour(now), now, true).primaryKeyLivenessInfo());
    }

    @Test
    public void testStrictLivenessPurgeKeepsLiveCellsOfRowWhoseDeletionIsPurged()
    {
        long now = FBUtilities.nowInSeconds();
        BTreeRow.Builder builder = row(1, BufferCell.tombstone(v1Metadata, 20, now), cell(v2Metadata, 1, 30));
        builder.addRowDeletion(Row.Deletion.regular(DeletionTime.build(5, now - 7200)));
        Row purged = builder.build().purge(purgeOlderThanAnHour(now), now, true);
        assertTrue(purged.deletion().isLive());
        assertTrue(purged.getCell(v1Metadata).isTombstone());
        assertEquals(1, purged.getCell(v2Metadata).buffer().getInt());
    }

    @Test
    public void testStrictLivenessPurgeKeepsComplexDeletionOfRowWhoseLivenessInfoIsPurged()
    {
        TableMetadata table = TableMetadata.builder("ks", "tbl")
                                           .addPartitionKeyColumn("pk", Int32Type.instance)
                                           .addClusteringColumn("ck", Int32Type.instance)
                                           .addRegularColumn("m", MapType.getInstance(Int32Type.instance, Int32Type.instance, true))
                                           .build();
        ColumnMetadata m = table.getColumn(ByteBufferUtil.bytes("m"));
        long now = FBUtilities.nowInSeconds();
        Row.Builder builder = BTreeRow.sortedBuilder();
        builder.newRow(Util.clustering(table.comparator, 1));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.expiring(10, 1, now - 7200));
        builder.addComplexDeletion(m, DeletionTime.build(20, now));
        builder.addCell(BufferCell.live(m, 30, ByteBufferUtil.bytes(1), CellPath.create(ByteBufferUtil.bytes(1))));
        Row purged = builder.build().purge(purgeOlderThanAnHour(now), now, true);
        assertEquals(DeletionTime.build(20, now), purged.getComplexColumnData(m).complexDeletion());
        assertEquals(0, purged.getComplexColumnData(m).cellsCount());
    }

    @Test
    public void testStrictLivenessPurgeAllDropsRowWithoutLivenessInfo()
    {
        long now = FBUtilities.nowInSeconds();
        Row row = row(1, BufferCell.tombstone(v1Metadata, 10, now), cell(v2Metadata, 1, 10)).build();
        assertNull(row.purge(DeletionPurger.PURGE_ALL, now, true));
        assertNull(row(1, cell(v2Metadata, 1, 10)).build().purge(DeletionPurger.PURGE_ALL, now, true));
        BTreeRow.Builder expired = row(1, cell(v2Metadata, 1, 30));
        expired.addPrimaryKeyLivenessInfo(LivenessInfo.expiring(10, 1, now - 10));
        assertNull(expired.build().purge(DeletionPurger.PURGE_ALL, now, true));
    }

    private static DeletionPurger purgeOlderThanAnHour(long nowInSec)
    {
        return (timestamp, localDeletionTime) -> localDeletionTime < nowInSec - 3600;
    }
}
