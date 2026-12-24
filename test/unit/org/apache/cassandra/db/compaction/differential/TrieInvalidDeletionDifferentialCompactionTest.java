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

package org.apache.cassandra.db.compaction.differential;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.Config.CorruptedTombstoneStrategy;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringPrefix.Kind;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.UnfilteredValidation;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import static org.apache.cassandra.db.compaction.differential.SSTableRecords.cellRecord;
import static org.apache.cassandra.db.compaction.differential.SSTableRecords.complexRecord;
import static org.apache.cassandra.db.compaction.differential.SSTableRecords.markerRecord;
import static org.apache.cassandra.db.compaction.differential.SSTableRecords.partitionRecord;
import static org.apache.cassandra.db.compaction.differential.SSTableRecords.staticRowRecord;
import static org.apache.cassandra.db.compaction.differential.DirectSSTableWriter.complex;
import static org.apache.cassandra.db.compaction.differential.DirectSSTableWriter.elementTombstone;
import static org.apache.cassandra.db.compaction.differential.DirectSSTableWriter.expiring;
import static org.apache.cassandra.db.compaction.differential.DirectSSTableWriter.expiringElement;
import static org.apache.cassandra.db.compaction.differential.DirectSSTableWriter.live;
import static org.apache.cassandra.db.compaction.differential.DirectSSTableWriter.liveElement;
import static org.apache.cassandra.db.compaction.differential.DirectSSTableWriter.rangeTombstone;
import static org.apache.cassandra.db.compaction.differential.DirectSSTableWriter.staticRow;
import static org.apache.cassandra.db.compaction.differential.DirectSSTableWriter.tombstone;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * Deletion times that CQL cannot write, written straight to an sstable with {@link DirectSSTableWriter}:
 * <ul>
 *   <li>a complex deletion with timestamp {@code Long.MIN_VALUE}, with and without cells, in a regular row,
 *       in the static row, under a partition deletion, and across two sstables;</li>
 *   <li>an invalid local deletion time on a partition deletion, a range tombstone bound or boundary marker,
 *       a row deletion, a complex deletion, a cell tombstone and an expiring cell, in a regular row and in
 *       the static row;</li>
 *   <li>row liveness with an expiration time below its ttl;</li>
 *   <li>the lowest and highest valid local deletion times, 0 and {@link Cell#MAX_DELETION_TIME}.</li>
 * </ul>
 * An invalid local deletion time is a negative value or a value above {@link Cell#MAX_DELETION_TIME}.  Both
 * are stored as {@link Cell#INVALID_DELETION_TIME}, so one value covers both.
 * <p>
 * Under {@code corrupted_tombstone_strategy: disabled} and {@code warn}, both paths must write the same
 * sstables.  Under {@code warn}, each path must log the warnings the test asserts.  Under {@code exception},
 * each path must end the compaction as the test asserts.  Where the two paths differ today, the test asserts
 * each path on its own, so it fails when either behaviour changes.
 * <p>
 * Shapes that the writer cannot write:
 * <ul>
 *   <li>a row with no liveness, no deletion and no columns: the sstable writer asserts that a row is not
 *       empty.  {@link TrieEmptyCollectionDifferentialCompactionTest} writes one through a collection written at
 *       {@code Long.MIN_VALUE + 1};</li>
 *   <li>row liveness or a cell with a negative local deletion time: the header stores it as an offset from
 *       the sstable minimum, and the reader decodes a value below the ttl as
 *       {@link Cell#INVALID_DELETION_TIME};</li>
 *   <li>row liveness with a negative ttl, read back: the writer writes it, but the iterator read asserts
 *       "Invalid TTL" in {@code UnfilteredSerializer.deserializeRowBody}.  {@link #rowLivenessWithNegativeTtl}
 *       checks that both compactions reject it.</li>
 * </ul>
 */
public class TrieInvalidDeletionDifferentialCompactionTest extends TrieDifferentialCompactionTester
{
    private static final Pipeline[] PIPELINES = { Pipeline.BTI_ITERATOR, Pipeline.TRIE_ITERATOR, Pipeline.TRIE_MERGER };
    private static final long TS = 1000;
    /** A recent local deletion time, so the default gc grace keeps the tombstone. */
    private static final long NOW_LDT = FBUtilities.nowInSeconds();
    /** A negative local deletion time.  A value above {@link Cell#MAX_DELETION_TIME} gives the same object. */
    private static final DeletionTime INVALID_LDT = DeletionTime.build(TS, -1);

    private static final String COMPLETED = "completed";
    private static final String REJECTED = "rejected, suspect";
    private static final String REJECTED_ONE_INPUT_SUSPECT = "rejected, some suspect";
    /** The read of the input failed on corrupt bytes, so the sstable is marked suspect. */
    private static final String CORRUPT = "corrupt, suspect";

    private static final String REGULAR_TABLE = "CREATE TABLE %s (pk int, ck int, v int, m map<int, int>, PRIMARY KEY (pk, ck))";
    /** A materialized view with the columns of REGULAR_TABLE, so it enforces strict liveness.  See {@link #table}. */
    private static final String VIEW_TABLE = "view of (pk int PRIMARY KEY, ck int, v int, m map<int, int>)";
    private static final String TWO_COLLECTIONS_TABLE = "CREATE TABLE %s (pk int, ck int, v int, m map<int, int>, m2 map<int, int>, PRIMARY KEY (pk, ck))";
    private static final String SIMPLE_STATIC_TABLE = "CREATE TABLE %s (pk int, ck int, v int, m map<int, int>, sv int static, PRIMARY KEY (pk, ck))";
    private static final String STATIC_TABLE = "CREATE TABLE %s (pk int, ck int, v int, m map<int, int>, sv int static, sm map<int, int> static, PRIMARY KEY (pk, ck))";

    private CorruptedTombstoneStrategy savedStrategy;
    private int savedColumnIndexSizeInKiB;

    /** A view build waits for the native transport, as in TrieMaterializedViewDifferentialCompactionTest. */
    @BeforeClass
    public static void startNetwork()
    {
        requireNetwork();
    }

    /** A verification fails on some of the invalid data. */
    @Override
    protected boolean verifiesOutputs()
    {
        return false;
    }

    @Before
    public void saveSettings()
    {
        savedStrategy = DatabaseDescriptor.getCorruptedTombstoneStrategy();
        savedColumnIndexSizeInKiB = DatabaseDescriptor.getColumnIndexSizeInKiB();
        selectSSTableFormat(BtiFormat.NAME);
    }

    @After
    public void restoreSettings()
    {
        DatabaseDescriptor.setCorruptedTombstoneStrategy(savedStrategy);
        DatabaseDescriptor.setColumnIndexSizeInKiB(savedColumnIndexSizeInKiB);
        restoreSelectedFormat();
    }

    // ---- a complex deletion at Long.MIN_VALUE ----

    /**
     * The collection has no cells and a complex deletion with timestamp Long.MIN_VALUE and a recent local
     * deletion time.  The row builder keeps a complex deletion only if its timestamp is above Long.MIN_VALUE,
     * so the iterator reads this one as LIVE.
     */
    @Test
    public void complexDeletionAtMinTimestampWithNoCells() throws Throwable
    {
        assertOutputsMatch(CorruptedTombstoneStrategy.exception, REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0,
                           liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, complex(m, minTimestampDeletion())))
                .write();
            return List.of(rowRecord(1, TS), complexRecord(m, DeletionTime.LIVE, 0));
        });
    }

    @Test
    public void complexDeletionAtMinTimestampWithCells() throws Throwable
    {
        assertOutputsMatch(CorruptedTombstoneStrategy.exception, REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0,
                           liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                   complex(m, minTimestampDeletion(), liveElement(m, TS + 1, 1, 1), liveElement(m, TS + 1, 2, 2))))
                .write();
            return List.of(rowRecord(1, TS), complexRecord(m, DeletionTime.LIVE, 2));
        });
    }

    @Test
    public void complexDeletionAtMinTimestampInStaticRow() throws Throwable
    {
        assertOutputsMatch(CorruptedTombstoneStrategy.exception, STATIC_TABLE, cfs -> {
            ColumnMetadata sm = column(cfs, "sm");
            new DirectSSTableWriter(cfs)
                .partition(0, staticRow(DeletionTime.LIVE, complex(sm, minTimestampDeletion(), liveElement(sm, TS + 1, 1, 1))), liveRow(cfs, 0))
                .write();
            return List.of(staticRowRecord(LivenessInfo.EMPTY, DeletionTime.LIVE), complexRecord(sm, DeletionTime.LIVE, 1));
        });
    }

    @Test
    public void complexDeletionAtMinTimestampUnderPartitionDeletion() throws Throwable
    {
        assertOutputsMatch(CorruptedTombstoneStrategy.exception, REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0, DeletionTime.build(TS - 1, NOW_LDT), new RangeTombstone[0],
                           liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                   complex(m, minTimestampDeletion(), liveElement(m, TS + 1, 1, 1))))
                .write();
            return List.of(partitionRecord(ByteBufferUtil.bytes(0), DeletionTime.build(TS - 1, NOW_LDT)), rowRecord(1, TS), complexRecord(m, DeletionTime.LIVE, 1));
        });
    }

    /** The second sstable has the same row with a newer cell and a row the first does not have. */
    @Test
    public void complexDeletionAtMinTimestampAcrossTwoSSTables() throws Throwable
    {
        assertOutputsMatch(CorruptedTombstoneStrategy.exception, REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0, DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, complex(m, minTimestampDeletion())))
                .write();
            writeOverlappingSSTable(cfs);
            return List.of(rowRecord(1, TS), complexRecord(m, DeletionTime.LIVE, 0));
        });
    }

    // ---- invalid local deletion times in a regular row ----

    /**
     * Each row has one invalid complex deletion, so each path logs one warning for it.
     */
    @Test
    public void invalidComplexDeletion() throws Throwable
    {
        assertEveryStrategy(STATIC_TABLE, this::writeInvalidComplexDeletion, REJECTED, 2);
    }

    @Test
    public void invalidComplexDeletionInTableWithNoStaticColumns() throws Throwable
    {
        assertEveryStrategy(REGULAR_TABLE, this::writeInvalidComplexDeletion, REJECTED, 2);
    }

    /** The second sstable is valid, so the iterator marks only the first suspect. */
    @Test
    public void invalidComplexDeletionAcrossTwoSSTables() throws Throwable
    {
        assertEveryStrategy(STATIC_TABLE, cfs -> {
            List<String> records = writeInvalidComplexDeletion(cfs);
            writeOverlappingSSTable(cfs);
            return records;
        }, REJECTED_ONE_INPUT_SUSPECT, 2);
    }

    /**
     * In a view, a row with no liveness and a cell tombstone is dropped, but its collection must still be checked.
     */
    @Test
    public void invalidComplexDeletionInViewRowThatIsDropped() throws Throwable
    {
        assertEveryStrategy(VIEW_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0, DirectSSTableWriter.row(1, LivenessInfo.EMPTY, DeletionTime.LIVE,
                                                      tombstone(column(cfs, "v"), TS, NOW_LDT),
                                                      complex(m, INVALID_LDT, liveElement(m, TS + 1, 1, 1))))
                .write();
            return List.of(complexRecord(m, INVALID_LDT, 1));
        }, REJECTED, 1);
    }

    /**
     * The partition deletion in the second sstable makes the merge ignore the invalid complex deletion of a view row with no
     * liveness.  Each path must still log one warning.
     */
    @Test
    public void invalidComplexDeletionInViewRowThatIsMerged() throws Throwable
    {
        assertEveryStrategy(VIEW_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0, DirectSSTableWriter.row(1, LivenessInfo.EMPTY, DeletionTime.LIVE,
                                                      live(column(cfs, "v"), TS + 20, 1),
                                                      complex(m, INVALID_LDT)))
                .write();
            new DirectSSTableWriter(cfs).partition(0, DeletionTime.build(TS + 10, NOW_LDT), new RangeTombstone[0]).write();
            return List.of(complexRecord(m, INVALID_LDT, 0));
        }, REJECTED_ONE_INPUT_SUSPECT, 1);
    }

    /** The drop filter removes a complex deletion at or below the drop time, so neither path checks it. */
    @Test
    public void invalidComplexDeletionBelowDropTime() throws Throwable
    {
        assertEveryStrategy(REGULAR_TABLE, cfs -> {
            writeInvalidComplexDeletion(cfs);
            alterTable("ALTER TABLE %s DROP m");
            alterTable("ALTER TABLE %s ADD m map<int, int>");
            return List.of(rowRecord(1, TS), rowRecord(2, TS));
        }, COMPLETED, 0);
    }

    /** A complex deletion above the drop time of a column dropped and added again survives the drop filter. */
    @Test
    public void invalidComplexDeletionAboveDropTime() throws Throwable
    {
        long future = FBUtilities.timestampMicros() + TimeUnit.DAYS.toMicros(1);
        assertEveryStrategy(REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                   complex(m, DeletionTime.build(future, -1), liveElement(m, future + 1, 1, 1))))
                .write();
            alterTable("ALTER TABLE %s DROP m");
            alterTable("ALTER TABLE %s ADD m map<int, int>");
            return List.of(rowRecord(1, TS), complexRecord(m, DeletionTime.build(future, -1), 1));
        }, REJECTED, 1);
    }

    /**
     * A row with no liveness and no row deletion, in an sstable with a dropped column.  The complex deletion must be
     * checked once.  Row 2 holds only a cell of the dropped column, so both paths skip it.
     */
    @Test
    public void invalidComplexDeletionInRowThatCanBeEmpty() throws Throwable
    {
        assertEveryStrategy(REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            ColumnMetadata v = column(cfs, "v");
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, LivenessInfo.EMPTY, DeletionTime.LIVE, live(v, TS, 1), complex(m, INVALID_LDT)),
                           DirectSSTableWriter.row(2, LivenessInfo.EMPTY, DeletionTime.LIVE, live(v, TS, 2)))
                .write();
            alterTable("ALTER TABLE %s DROP v");
            return List.of(complexRecord(m, INVALID_LDT, 0));
        }, REJECTED, 1);
    }

    /** One row with an invalid row deletion and an invalid complex deletion.  Each path logs one warning for the row. */
    @Test
    public void invalidRowDeletionAndComplexDeletionInOneRow() throws Throwable
    {
        assertEveryStrategy(REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, LivenessInfo.EMPTY, INVALID_LDT, complex(m, INVALID_LDT, liveElement(m, TS + 1, 1, 1))))
                .write();
            return List.of();
        }, REJECTED, 1);
    }

    /** One row with two invalid complex deletions.  Each path logs one warning for the row. */
    @Test
    public void twoInvalidComplexDeletionsInOneRow() throws Throwable
    {
        assertEveryStrategy(TWO_COLLECTIONS_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            ColumnMetadata m2 = column(cfs, "m2");
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                   complex(m, INVALID_LDT, liveElement(m, TS + 1, 1, 1)),
                                                   complex(m2, INVALID_LDT)))
                .write();
            return List.of(complexRecord(m, INVALID_LDT, 1), complexRecord(m2, INVALID_LDT, 0));
        }, REJECTED, 1);
    }

    /**
     * One row with an invalid complex deletion and an invalid cell tombstone, then a row with only an invalid
     * cell tombstone.  Each path logs one warning for each row.
     */
    @Test
    public void invalidComplexDeletionAndCellTombstoneInOneRow() throws Throwable
    {
        assertEveryStrategy(REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            ColumnMetadata v = column(cfs, "v");
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                   tombstone(v, TS, Cell.INVALID_DELETION_TIME),
                                                   complex(m, INVALID_LDT, liveElement(m, TS + 1, 1, 1))),
                           DirectSSTableWriter.row(2, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                   tombstone(v, TS, Cell.INVALID_DELETION_TIME)))
                .write();
            return List.of(rowRecord(1, TS), cellRecord(v, "-", TS, 0, Cell.INVALID_DELETION_TIME, ""),
                           complexRecord(m, INVALID_LDT, 1),
                           rowRecord(2, TS), cellRecord(v, "-", TS, 0, Cell.INVALID_DELETION_TIME, ""));
        }, REJECTED, 2);
    }

    /** Two collections in a row, one with a valid deletion.  Row 1 has the invalid one first, row 2 second. */
    @Test
    public void invalidComplexDeletionNextToValidComplexDeletion() throws Throwable
    {
        assertEveryStrategy(TWO_COLLECTIONS_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            ColumnMetadata m2 = column(cfs, "m2");
            DeletionTime valid = DeletionTime.build(TS, NOW_LDT);
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                   complex(m, INVALID_LDT, liveElement(m, TS + 1, 1, 1)),
                                                   complex(m2, valid, liveElement(m2, TS + 1, 1, 1))),
                           DirectSSTableWriter.row(2, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                   complex(m, valid, liveElement(m, TS + 1, 1, 1)),
                                                   complex(m2, INVALID_LDT, liveElement(m2, TS + 1, 1, 1))))
                .write();
            return List.of(complexRecord(m, INVALID_LDT, 1), complexRecord(m2, INVALID_LDT, 1));
        }, REJECTED, 2);
    }

    @Test
    public void invalidRowDeletion() throws Throwable
    {
        assertEveryStrategy(STATIC_TABLE, this::writeInvalidRowDeletion, REJECTED, 2);
    }

    @Test
    public void invalidRowDeletionInTableWithNoStaticColumns() throws Throwable
    {
        assertEveryStrategy(REGULAR_TABLE, this::writeInvalidRowDeletion, REJECTED, 2);
    }

    @Test
    public void invalidRowDeletionAcrossTwoSSTables() throws Throwable
    {
        assertEveryStrategy(STATIC_TABLE, cfs -> {
            List<String> records = writeInvalidRowDeletion(cfs);
            writeOverlappingSSTable(cfs);
            return records;
        }, REJECTED_ONE_INPUT_SUSPECT, 2);
    }

    @Test
    public void invalidCellTombstone() throws Throwable
    {
        assertEveryStrategy(STATIC_TABLE, this::writeInvalidCellTombstone, REJECTED, 1);
    }

    // ---- invalid cells that the row builder drops before the iterator validates the row ----

    /**
     * BTreeRow.Builder.addCell drops a cell at or below the row deletion, so the iterator does not check
     * it.  A cell above the row deletion is kept and checked.  The trie merger must check the same cells.
     */
    @Test
    public void invalidCellTombstoneUnderRowDeletion() throws Throwable
    {
        Object[][] cases = { { TS - 1, true }, { TS, true }, { TS + 1, false } };
        for (Object[] c : cases)
        {
            long cellTimestamp = (Long) c[0];
            boolean dropped = (Boolean) c[1];
            DeletionTime rowDeletion = DeletionTime.build(TS, NOW_LDT);
            assertDroppedCellIsNotChecked(REGULAR_TABLE, dropped, dropped, cfs -> {
                ColumnMetadata v = column(cfs, "v");
                new DirectSSTableWriter(cfs)
                    .partition(0, liveRow(cfs, 0),
                               DirectSSTableWriter.row(1, LivenessInfo.EMPTY, rowDeletion, tombstone(v, cellTimestamp, Cell.INVALID_DELETION_TIME)))
                    .write();
                List<String> records = new ArrayList<>();
                records.add(SSTableRecords.rowRecord(clustering(1), LivenessInfo.EMPTY, rowDeletion, false));
                if (!dropped)
                    records.add(cellRecord(v, "-", cellTimestamp, 0, Cell.INVALID_DELETION_TIME, ""));
                return records;
            });
        }
    }

    /** As {@link #invalidCellTombstoneUnderRowDeletion}, for a collection element. */
    @Test
    public void invalidElementTombstoneUnderRowDeletion() throws Throwable
    {
        Object[][] cases = { { TS - 1, true }, { TS, true }, { TS + 1, false } };
        for (Object[] c : cases)
        {
            long cellTimestamp = (Long) c[0];
            boolean dropped = (Boolean) c[1];
            DeletionTime rowDeletion = DeletionTime.build(TS, NOW_LDT);
            assertDroppedCellIsNotChecked(REGULAR_TABLE, dropped, dropped, cfs -> {
                ColumnMetadata m = column(cfs, "m");
                new DirectSSTableWriter(cfs)
                    .partition(0, liveRow(cfs, 0),
                               DirectSSTableWriter.row(1, LivenessInfo.EMPTY, rowDeletion,
                                                       complex(m, DeletionTime.LIVE, elementTombstone(m, cellTimestamp, Cell.INVALID_DELETION_TIME, 1))))
                    .write();
                List<String> records = new ArrayList<>();
                records.add(SSTableRecords.rowRecord(clustering(1), LivenessInfo.EMPTY, rowDeletion, false));
                if (!dropped)
                    records.add(complexRecord(m, DeletionTime.LIVE, 1));
                return records;
            });
        }
    }

    /**
     * BTreeRow.CellResolver drops a collection element below the complex deletion, and keeps one at the
     * same timestamp.  The iterator checks only the elements it keeps.
     */
    @Test
    public void invalidElementTombstoneUnderComplexDeletion() throws Throwable
    {
        Object[][] cases = { { TS - 1, true }, { TS, false }, { TS + 1, false } };
        for (Object[] c : cases)
        {
            long cellTimestamp = (Long) c[0];
            boolean dropped = (Boolean) c[1];
            DeletionTime complexDeletion = DeletionTime.build(TS, NOW_LDT);
            assertDroppedCellIsNotChecked(REGULAR_TABLE, dropped, cellTimestamp <= TS, cfs -> {
                ColumnMetadata m = column(cfs, "m");
                new DirectSSTableWriter(cfs)
                    .partition(0, liveRow(cfs, 0),
                               DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                       complex(m, complexDeletion, elementTombstone(m, cellTimestamp, Cell.INVALID_DELETION_TIME, 1))))
                    .write();
                return List.of();
            });
        }
    }

    /**
     * In a view, a row with no liveness and a cell tombstone is skipped.  An element that the complex deletion drops must
     * not be checked.
     */
    @Test
    public void invalidElementTombstoneUnderComplexDeletionInViewRowThatIsDropped() throws Throwable
    {
        Object[][] cases = { { TS - 1, true }, { TS, false } };
        for (Object[] c : cases)
        {
            long cellTimestamp = (Long) c[0];
            boolean dropped = (Boolean) c[1];
            DeletionTime complexDeletion = DeletionTime.build(TS, NOW_LDT);
            assertDroppedCellIsNotChecked(VIEW_TABLE, dropped, cellTimestamp <= TS, cfs -> {
                ColumnMetadata m = column(cfs, "m");
                new DirectSSTableWriter(cfs)
                    .partition(0, DirectSSTableWriter.row(1, LivenessInfo.EMPTY, DeletionTime.LIVE,
                                                          tombstone(column(cfs, "v"), TS, NOW_LDT),
                                                          complex(m, complexDeletion, elementTombstone(m, cellTimestamp, Cell.INVALID_DELETION_TIME, 1))))
                    .write();
                return List.of();
            });
        }
    }

    /**
     * A dropped cell gives no warning and completes; a kept one gives one warning and rejects.  A cell at the timestamp of
     * its complex deletion is kept in a BTI sstable and dropped from a trie one.
     */
    private void assertDroppedCellIsNotChecked(String cql, boolean droppedByBti, boolean droppedByTrie, SSTableSetup setup) throws Throwable
    {
        assertEveryStrategy(cql, setup,
                            droppedByBti ? COMPLETED : REJECTED, droppedByTrie ? COMPLETED : REJECTED,
                            droppedByBti ? 0 : 1, droppedByTrie ? 0 : 1);
    }

    @Test
    public void invalidExpiringCell() throws Throwable
    {
        assertEveryStrategy(REGULAR_TABLE, cfs -> {
            ColumnMetadata v = column(cfs, "v");
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0), DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                                       expiring(v, TS, 100, Cell.INVALID_DELETION_TIME, 1)))
                .write();
            return List.of(rowRecord(1, TS), "CELL v path=- live=" + TS + ",100," + Cell.INVALID_DELETION_TIME);
        }, REJECTED, 1);
    }

    /**
     * The iterators do not see an invalid partition deletion of a BTI sstable during compaction: they complete and log no
     * warning.  The scanner reads the deletion with {@code DeletionTime.Serializer.deserialize}, which gives
     * an {@code ImmutableDeletionTime}, and its {@code validate()} always returns true.  Compactions of trie sstables check
     * the value, so they warn and reject.
     */
    @Test
    public void invalidPartitionDeletion() throws Throwable
    {
        assumeStoresAllDeletionTimes();
        assertEveryStrategy(REGULAR_TABLE, cfs -> {
            new DirectSSTableWriter(cfs)
                .partition(0, INVALID_LDT, new RangeTombstone[0], liveRow(cfs, 0))
                .partition(1, liveRow(cfs, 0))
                .write();
            return List.of(partitionRecord(ByteBufferUtil.bytes(0), INVALID_LDT));
        }, COMPLETED, REJECTED, 0, 1);
    }

    /** One range tombstone, so the sstable holds an open and a close bound marker, both invalid. */
    @Test
    public void invalidRangeTombstoneBound() throws Throwable
    {
        assertEveryStrategy(REGULAR_TABLE, cfs -> {
            new DirectSSTableWriter(cfs)
                .partition(0, DeletionTime.LIVE, new RangeTombstone[]{ rangeTombstone(1, 3, INVALID_LDT) }, liveRow(cfs, 0), liveRow(cfs, 4))
                .write();
            return List.of(markerRecord(Kind.INCL_START_BOUND, clustering(1), INVALID_LDT, null),
                           markerRecord(Kind.INCL_END_BOUND, clustering(3), INVALID_LDT, null));
        }, REJECTED, 2);
    }

    /**
     * A valid range tombstone, then a newer invalid one that overlaps it.  The first invalid marker is the
     * boundary marker, whose open deletion is the invalid one.
     */
    @Test
    public void invalidRangeTombstoneBoundary() throws Throwable
    {
        assertEveryStrategy(REGULAR_TABLE, this::writeInvalidRangeTombstoneBoundary, REJECTED, 2);
    }

    private List<String> writeInvalidRangeTombstoneBoundary(ColumnFamilyStore cfs)
    {
        new DirectSSTableWriter(cfs)
            .partition(0, DeletionTime.LIVE,
                       new RangeTombstone[]{ rangeTombstone(1, 5, DeletionTime.build(TS - 1, NOW_LDT)), rangeTombstone(3, 7, INVALID_LDT) },
                       liveRow(cfs, 0), liveRow(cfs, 8))
            .write();
        return List.of(markerRecord(Kind.INCL_START_BOUND, clustering(1), DeletionTime.build(TS - 1, NOW_LDT), null),
                       markerRecord(Kind.EXCL_END_INCL_START_BOUNDARY, clustering(3), DeletionTime.build(TS - 1, NOW_LDT), INVALID_LDT),
                       markerRecord(Kind.INCL_END_BOUND, clustering(7), INVALID_LDT, null));
    }

    /**
     * Row liveness with a negative ttl.  The iterator read asserts "Invalid TTL" in
     * {@code UnfilteredSerializer.deserializeRowBody}, and both paths must reject the sstable under every strategy.
     */
    @Test
    public void rowLivenessWithNegativeTtl() throws Throwable
    {
        SSTableSetup setup = cfs -> {
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0), DirectSSTableWriter.row(1, LivenessInfo.withExpirationTime(TS, -5, NOW_LDT), DeletionTime.LIVE, live(column(cfs, "v"), TS, 1)))
                .write();
            return List.of();
        };
        assertBothPathsCorrupt(REGULAR_TABLE, setup);
    }

    /**
     * A cell with a negative ttl.  The iterator read throws "Invalid TTL" in {@code Cell.Serializer.deserialize}
     * for every cell it reads, so both paths must find the sstable corrupt under every strategy.
     */
    @Test
    public void cellWithNegativeTtl() throws Throwable
    {
        assertBothPathsCorrupt(REGULAR_TABLE, cfs -> {
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0), DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                                       expiring(column(cfs, "v"), TS, -5, NOW_LDT, 1)))
                .write();
            return List.of();
        });
    }

    /** As {@link #cellWithNegativeTtl}, for a collection element. */
    @Test
    public void elementWithNegativeTtl() throws Throwable
    {
        assertBothPathsCorrupt(REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0), DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                                       complex(m, DeletionTime.LIVE, expiringElement(m, TS, -5, NOW_LDT, 1, 1))))
                .write();
            return List.of();
        });
    }

    /**
     * In a view, a row with no liveness and a cell tombstone is dropped.  All paths must find the negative ttl of another cell.
     */
    @Test
    public void cellWithNegativeTtlInViewRowThatIsDropped() throws Throwable
    {
        assertBothPathsCorrupt(VIEW_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0, DirectSSTableWriter.row(1, LivenessInfo.EMPTY, DeletionTime.LIVE,
                                                      tombstone(column(cfs, "v"), TS, NOW_LDT),
                                                      complex(m, DeletionTime.LIVE, expiringElement(m, TS, -5, NOW_LDT, 1, 1))))
                .write();
            return List.of();
        });
    }

    /**
     * The static columns are dropped.  All paths must find the negative ttl in the static row.
     */
    @Test
    public void cellWithNegativeTtlInStaticRowThatIsSkipped() throws Throwable
    {
        assertBothPathsCorrupt(SIMPLE_STATIC_TABLE, cfs -> {
            new DirectSSTableWriter(cfs)
                .partition(0, staticRow(DeletionTime.LIVE, expiring(column(cfs, "sv"), TS, -5, NOW_LDT, 1)), liveRow(cfs, 0))
                .write();
            alterTable("ALTER TABLE %s DROP sv");
            return List.of();
        });
    }

    /**
     * A row whose only cell belongs to a dropped column has a negative ttl.  The iterator reads the cell before the
     * drop filter removes it, so both paths must find the sstable corrupt.
     */
    @Test
    public void cellWithNegativeTtlInDroppedColumnOnlyCell() throws Throwable
    {
        assertBothPathsCorrupt(REGULAR_TABLE, cfs -> {
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0), DirectSSTableWriter.row(1, LivenessInfo.EMPTY, DeletionTime.LIVE,
                                                                       expiring(column(cfs, "v"), TS, -5, NOW_LDT, 1)))
                .write();
            alterTable("ALTER TABLE %s DROP v");
            return List.of();
        });
    }

    /**
     * A row with no liveness holds a cell of a dropped column, then an element with a negative ttl.  All paths must find the
     * sstable corrupt.
     */
    @Test
    public void elementWithNegativeTtlAfterDroppedColumnCell() throws Throwable
    {
        assertBothPathsCorrupt(REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0), DirectSSTableWriter.row(1, LivenessInfo.EMPTY, DeletionTime.LIVE,
                                                                       live(column(cfs, "v"), TS, 1),
                                                                       complex(m, DeletionTime.LIVE, expiringElement(m, TS, -5, NOW_LDT, 1, 1))))
                .write();
            alterTable("ALTER TABLE %s DROP v");
            return List.of();
        });
    }

    /** As {@link #elementWithNegativeTtlAfterDroppedColumnCell}, for a row with liveness, which is read in full. */
    @Test
    public void elementWithNegativeTtlAfterDroppedColumnCellInLiveRow() throws Throwable
    {
        assertBothPathsCorrupt(REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0, liveRow(cfs, 0), DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE,
                                                                       live(column(cfs, "v"), TS, 1),
                                                                       complex(m, DeletionTime.LIVE, expiringElement(m, TS, -5, NOW_LDT, 1, 1))))
                .write();
            alterTable("ALTER TABLE %s DROP v");
            return List.of();
        });
    }

    /** Under every strategy, all pipelines fail on corrupt bytes and mark the sstable suspect.  No read accepts the sstable. */
    private void assertBothPathsCorrupt(String cql, SSTableSetup setup) throws Exception
    {
        for (CorruptedTombstoneStrategy strategy : CorruptedTombstoneStrategy.values())
            for (Pipeline pipeline : PIPELINES)
                assertEquals(strategy + " " + pipeline, CORRUPT, compactOnce(cql, setup, strategy, pipeline, false).result);
    }

    /** Valid deletions of each kind, then an invalid cell tombstone, then more valid deletions, in one partition. */
    @Test
    public void validAndInvalidDeletionsInOnePartition() throws Throwable
    {
        assertEveryStrategy(REGULAR_TABLE, cfs -> {
            ColumnMetadata v = column(cfs, "v");
            ColumnMetadata m = column(cfs, "m");
            DeletionTime valid = DeletionTime.build(TS - 1, NOW_LDT);
            new DirectSSTableWriter(cfs)
                .partition(0, valid, new RangeTombstone[]{ rangeTombstone(10, 12, DeletionTime.build(TS, NOW_LDT)) },
                           liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, LivenessInfo.EMPTY, DeletionTime.build(TS, NOW_LDT)),
                           DirectSSTableWriter.row(2, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, complex(m, DeletionTime.build(TS, NOW_LDT), liveElement(m, TS + 1, 1, 1))),
                           DirectSSTableWriter.row(3, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, tombstone(v, TS, Cell.INVALID_DELETION_TIME)),
                           DirectSSTableWriter.row(4, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, tombstone(v, TS, NOW_LDT)),
                           liveRow(cfs, 20))
                .write();
            return List.of(partitionRecord(ByteBufferUtil.bytes(0), DeletionTime.build(TS - 1, NOW_LDT)),
                           SSTableRecords.rowRecord(clustering(1), LivenessInfo.EMPTY, DeletionTime.build(TS, NOW_LDT), false),
                           complexRecord(m, DeletionTime.build(TS, NOW_LDT), 1),
                           cellRecord(v, "-", TS, 0, Cell.INVALID_DELETION_TIME, ""),
                           cellRecord(v, "-", TS, 0, NOW_LDT, ""),
                           markerRecord(Kind.INCL_START_BOUND, clustering(10), DeletionTime.build(TS, NOW_LDT), null));
        }, REJECTED, 1);
    }

    /**
     * An invalid range tombstone that is open across many row index blocks.
     */
    @Test
    public void invalidRangeTombstoneOpenAcrossRowIndexBlocks() throws Throwable
    {
        DatabaseDescriptor.setColumnIndexSizeInKiB(1);
        SSTableSetup setup = cfs -> writeWidePartition(cfs, DeletionTime.build(TS - 1, -1), NOW_LDT);
        assertEveryStrategy(REGULAR_TABLE, setup, REJECTED, 2);
    }

    /** A range tombstone at the highest valid local deletion time that is open across many row index blocks. */
    @Test
    public void maxLocalDeletionTimeRangeTombstoneOpenAcrossRowIndexBlocks() throws Throwable
    {
        DatabaseDescriptor.setColumnIndexSizeInKiB(1);
        assertOutputsMatch(CorruptedTombstoneStrategy.exception, REGULAR_TABLE,
                           cfs -> writeWidePartition(cfs, DeletionTime.build(TS - 1, Cell.MAX_DELETION_TIME), MIN_LDT_FOR_MAX));
    }

    // ---- invalid local deletion times in the static row ----

    /**
     * SSTableIdentityIterator.readStaticRow does not validate the static row, so compactions of BTI sstables complete.
     * Compactions of trie sstables validate the static row deletion, so they reject.
     */
    @Test
    public void invalidStaticRowDeletion() throws Throwable
    {
        assertEveryStrategy(STATIC_TABLE, this::writeInvalidStaticRowDeletion, COMPLETED, REJECTED, 0, 1);
    }

    /** A static row with an invalid deletion and no cells.  The paths differ as in {@link #invalidStaticRowDeletion}. */
    @Test
    public void invalidStaticRowDeletionWithNoCells() throws Throwable
    {
        assertEveryStrategy(STATIC_TABLE, cfs -> {
            new DirectSSTableWriter(cfs).partition(0, staticRow(INVALID_LDT), liveRow(cfs, 0)).write();
            return List.of(staticRowRecord(LivenessInfo.EMPTY, INVALID_LDT));
        }, COMPLETED, REJECTED, 0, 1);
    }

    @Test
    public void staticRowDeletionWithNoCells() throws Throwable
    {
        assertOutputsMatch(CorruptedTombstoneStrategy.exception, STATIC_TABLE, cfs -> {
            new DirectSSTableWriter(cfs).partition(0, staticRow(DeletionTime.build(TS, NOW_LDT)), liveRow(cfs, 0)).write();
            return List.of(staticRowRecord(LivenessInfo.EMPTY, DeletionTime.build(TS, NOW_LDT)));
        });
    }

    /** The paths differ as in {@link #invalidStaticCellTombstone}: only the ones of trie sstables validate the static row. */
    @Test
    public void invalidStaticComplexDeletion() throws Throwable
    {
        assertEveryStrategy(STATIC_TABLE, this::writeInvalidStaticComplexDeletion, COMPLETED, REJECTED, 0, 1);
    }

    /**
     * SSTableIdentityIterator.readStaticRow does not validate the static row, so compactions of BTI sstables complete.
     * Compactions of trie sstables validate the static cells, so they reject.
     */
    @Test
    public void invalidStaticCellTombstone() throws Throwable
    {
        assertEveryStrategy(STATIC_TABLE, this::writeInvalidStaticCellTombstone, COMPLETED, REJECTED, 0, 1);
    }

    /**
     * The static columns are dropped, but the cell is above the drop time, so the drop filter keeps it.  Compactions of BTI
     * sstables do not check the static row, as in {@link #invalidStaticCellTombstone}.
     */
    @Test
    public void invalidStaticCellTombstoneInStaticRowThatIsSkipped() throws Throwable
    {
        long future = FBUtilities.timestampMicros() + TimeUnit.DAYS.toMicros(1);
        assertEveryStrategy(SIMPLE_STATIC_TABLE, cfs -> {
            new DirectSSTableWriter(cfs)
                .partition(0, staticRow(DeletionTime.LIVE, tombstone(column(cfs, "sv"), future, Cell.INVALID_DELETION_TIME)), liveRow(cfs, 0))
                .write();
            alterTable("ALTER TABLE %s DROP sv");
            return List.of(rowRecord(0, TS));
        }, COMPLETED, REJECTED, 0, 1);
    }

    // ---- the lowest and highest valid local deletion times ----

    private static final String KEEP_FOR_60_YEARS = " WITH gc_grace_seconds = 2000000000";

    @Test
    public void zeroLocalDeletionTimePurgedComplexDeletion() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.COMPLEX_DELETION, 0, "");
    }

    @Test
    public void zeroLocalDeletionTimeKeptComplexDeletion() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.COMPLEX_DELETION, 0, KEEP_FOR_60_YEARS);
    }

    @Test
    public void maxLocalDeletionTimeComplexDeletion() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.COMPLEX_DELETION, Cell.MAX_DELETION_TIME, "");
    }

    @Test
    public void zeroLocalDeletionTimePurgedRowDeletion() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.ROW_DELETION, 0, "");
    }

    @Test
    public void zeroLocalDeletionTimeKeptRowDeletion() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.ROW_DELETION, 0, KEEP_FOR_60_YEARS);
    }

    @Test
    public void maxLocalDeletionTimeRowDeletion() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.ROW_DELETION, Cell.MAX_DELETION_TIME, "");
    }

    @Test
    public void zeroLocalDeletionTimePurgedCellTombstone() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.CELL_TOMBSTONE, 0, "");
    }

    @Test
    public void zeroLocalDeletionTimeKeptCellTombstone() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.CELL_TOMBSTONE, 0, KEEP_FOR_60_YEARS);
    }

    @Test
    public void maxLocalDeletionTimeCellTombstone() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.CELL_TOMBSTONE, Cell.MAX_DELETION_TIME, "");
    }

    @Test
    public void zeroLocalDeletionTimePurgedPartitionDeletion() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.PARTITION_DELETION, 0, "");
    }

    @Test
    public void zeroLocalDeletionTimeKeptPartitionDeletion() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.PARTITION_DELETION, 0, KEEP_FOR_60_YEARS);
    }

    @Test
    public void maxLocalDeletionTimePartitionDeletion() throws Throwable
    {
        assumeStoresAllDeletionTimes();
        assertValidLocalDeletionTimeMatches(DeletionKind.PARTITION_DELETION, Cell.MAX_DELETION_TIME, "");
    }

    @Test
    public void zeroLocalDeletionTimePurgedRangeTombstoneBound() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.RANGE_TOMBSTONE_BOUND, 0, "");
    }

    @Test
    public void zeroLocalDeletionTimeKeptRangeTombstoneBound() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.RANGE_TOMBSTONE_BOUND, 0, KEEP_FOR_60_YEARS);
    }

    @Test
    public void maxLocalDeletionTimeRangeTombstoneBound() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.RANGE_TOMBSTONE_BOUND, Cell.MAX_DELETION_TIME, "");
    }

    @Test
    public void zeroLocalDeletionTimePurgedRangeTombstoneBoundary() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.RANGE_TOMBSTONE_BOUNDARY, 0, "");
    }

    @Test
    public void zeroLocalDeletionTimeKeptRangeTombstoneBoundary() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.RANGE_TOMBSTONE_BOUNDARY, 0, KEEP_FOR_60_YEARS);
    }

    @Test
    public void maxLocalDeletionTimeRangeTombstoneBoundary() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.RANGE_TOMBSTONE_BOUNDARY, Cell.MAX_DELETION_TIME, "");
    }

    @Test
    public void maxLocalDeletionTimeExpiringCell() throws Throwable
    {
        assertValidLocalDeletionTimeMatches(DeletionKind.EXPIRING_CELL, Cell.MAX_DELETION_TIME, "");
    }

    // ---- sstable setups ----

    private interface SSTableSetup
    {
        /** Writes the sstables and returns records that the iterator must read back from them, in order. */
        List<String> write(ColumnFamilyStore cfs);
    }

    /** Row 1 has an invalid complex deletion and one element; row 2 has an invalid complex deletion and no cells. */
    private List<String> writeInvalidComplexDeletion(ColumnFamilyStore cfs)
    {
        ColumnMetadata m = column(cfs, "m");
        new DirectSSTableWriter(cfs)
            .partition(0,
                       liveRow(cfs, 0),
                       DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, complex(m, INVALID_LDT, liveElement(m, TS + 1, 1, 1))),
                       DirectSSTableWriter.row(2, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, complex(m, INVALID_LDT)))
            .write();
        return List.of(rowRecord(1, TS), complexRecord(m, INVALID_LDT, 1),
                       rowRecord(2, TS), complexRecord(m, INVALID_LDT, 0));
    }

    private List<String> writeInvalidRowDeletion(ColumnFamilyStore cfs)
    {
        new DirectSSTableWriter(cfs)
            .partition(0, liveRow(cfs, 0), DirectSSTableWriter.row(1, LivenessInfo.EMPTY, INVALID_LDT))
            .partition(1, liveRow(cfs, 0), DirectSSTableWriter.row(1, LivenessInfo.EMPTY, INVALID_LDT))
            .write();
        String record = SSTableRecords.rowRecord(clustering(1), LivenessInfo.EMPTY, INVALID_LDT, false);
        return List.of(record, record);
    }

    private List<String> writeInvalidCellTombstone(ColumnFamilyStore cfs)
    {
        new DirectSSTableWriter(cfs)
            .partition(0, liveRow(cfs, 0),
                       DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, tombstone(column(cfs, "v"), TS, Cell.INVALID_DELETION_TIME)))
            .write();
        return List.of(rowRecord(1, TS), cellRecord(column(cfs, "v"), "-", TS, 0, Cell.INVALID_DELETION_TIME, ""));
    }

    private List<String> writeInvalidStaticRowDeletion(ColumnFamilyStore cfs)
    {
        new DirectSSTableWriter(cfs)
            .partition(0, staticRow(INVALID_LDT, live(column(cfs, "sv"), TS + 1, 1)), liveRow(cfs, 0))
            .write();
        return List.of(staticRowRecord(LivenessInfo.EMPTY, INVALID_LDT), "CELL sv path=- live=" + (TS + 1) + ",0," + Long.MAX_VALUE);
    }

    private List<String> writeInvalidStaticComplexDeletion(ColumnFamilyStore cfs)
    {
        ColumnMetadata sm = column(cfs, "sm");
        new DirectSSTableWriter(cfs)
            .partition(0, staticRow(DeletionTime.LIVE, complex(sm, INVALID_LDT, liveElement(sm, TS + 1, 1, 1))), liveRow(cfs, 0))
            .write();
        return List.of(staticRowRecord(LivenessInfo.EMPTY, DeletionTime.LIVE), complexRecord(sm, INVALID_LDT, 1));
    }

    private List<String> writeInvalidStaticCellTombstone(ColumnFamilyStore cfs)
    {
        new DirectSSTableWriter(cfs)
            .partition(0, staticRow(DeletionTime.LIVE, tombstone(column(cfs, "sv"), TS, Cell.INVALID_DELETION_TIME)), liveRow(cfs, 0))
            .write();
        return List.of(staticRowRecord(LivenessInfo.EMPTY, DeletionTime.LIVE), cellRecord(column(cfs, "sv"), "-", TS, 0, Cell.INVALID_DELETION_TIME, ""));
    }

    /** A second sstable with a newer row 1 and a row 5, both valid, in partition 0. */
    private static void writeOverlappingSSTable(ColumnFamilyStore cfs)
    {
        ColumnMetadata v = column(cfs, "v");
        new DirectSSTableWriter(cfs)
            .partition(0,
                       DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS + 5), DeletionTime.LIVE, live(v, TS + 5, 1)),
                       DirectSSTableWriter.row(5, DirectSSTableWriter.liveness(TS + 5), DeletionTime.LIVE, live(v, TS + 5, 5)))
            .write();
    }

    private static final int WIDE_PARTITION_ROWS = 1000;

    /**
     * One partition of {@link #WIDE_PARTITION_ROWS} rows under one range tombstone.  The deletion must be older
     * than the rows, or the writer drops them.
     * Row 0 holds a cell tombstone at {@code minLdt}, which sets the minimum local deletion time of the sstable.
     */
    private static List<String> writeWidePartition(ColumnFamilyStore cfs, DeletionTime deletion, long minLdt)
    {
        ColumnMetadata v = column(cfs, "v");
        Row[] rows = new Row[WIDE_PARTITION_ROWS + 1];
        rows[0] = DirectSSTableWriter.row(0, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, tombstone(v, TS, minLdt));
        for (int ck = 1; ck <= WIDE_PARTITION_ROWS; ck++)
            rows[ck] = liveRow(cfs, ck);
        new DirectSSTableWriter(cfs)
            .partition(0, DeletionTime.LIVE, new RangeTombstone[]{ rangeTombstone(1, WIDE_PARTITION_ROWS, deletion) }, rows)
            .write();
        return List.of(markerRecord(Kind.INCL_START_BOUND, clustering(1), deletion, null),
                       rowRecord(1, TS),
                       rowRecord(WIDE_PARTITION_ROWS, TS),
                       markerRecord(Kind.INCL_END_BOUND, clustering(WIDE_PARTITION_ROWS), deletion, null));
    }

    // ---- checks ----

    /** Both paths must write the same sstables under {@code strategy}, at two generations. */
    private CapturedOutput assertOutputsMatch(CorruptedTombstoneStrategy strategy, String cql, SSTableSetup setup) throws Throwable
    {
        DatabaseDescriptor.setCorruptedTombstoneStrategy(CorruptedTombstoneStrategy.disabled);
        ColumnFamilyStore cfs = table(cql);
        assertReadBack(cfs, setup.write(cfs));
        DatabaseDescriptor.setCorruptedTombstoneStrategy(strategy);
        return assertTrieMatchesBtiAcrossGenerations(cfs);
    }

    /** Runs the setup under every strategy and checks each pipeline ends as given. */
    private void assertEveryStrategy(String cql, SSTableSetup setup, String exceptionOutcome, int warnings) throws Throwable
    {
        assertEveryStrategy(cql, setup, exceptionOutcome, exceptionOutcome, warnings, warnings);
    }

    /** As above, for data that the BTI iterators don't check and the trie pipelines do. */
    private void assertEveryStrategy(String cql, SSTableSetup setup, String btiException, String trieException, int btiWarnings, int trieWarnings) throws Throwable
    {
        assertOutputsMatch(CorruptedTombstoneStrategy.disabled, cql, setup);
        assertOutputsMatch(CorruptedTombstoneStrategy.warn, cql, setup);
        for (Pipeline pipeline : PIPELINES)
        {
            boolean isTrie = pipeline.format() == TrieTableFormat.getInstance();
            Outcome warn = compactOnce(cql, setup, CorruptedTombstoneStrategy.warn, pipeline, true);
            assertEquals(pipeline.toString(), COMPLETED, warn.result);
            assertEquals("whether " + pipeline + " warns", (isTrie ? trieWarnings : btiWarnings) > 0, warn.warnings > 0);
            assertEquals(pipeline.toString(), isTrie ? trieException : btiException,
                         compactOnce(cql, setup, CorruptedTombstoneStrategy.exception, pipeline, true).result);
        }
        if (btiException.equals(COMPLETED) && trieException.equals(COMPLETED))
            assertOutputsMatch(CorruptedTombstoneStrategy.exception, cql, setup);
    }

    private enum DeletionKind
    {
        COMPLEX_DELETION, ROW_DELETION, CELL_TOMBSTONE, PARTITION_DELETION, RANGE_TOMBSTONE_BOUND, RANGE_TOMBSTONE_BOUNDARY, EXPIRING_CELL
    }

    /**
     * The minimum local deletion time of an sstable that holds {@link Cell#MAX_DELETION_TIME}.  Each local
     * deletion time is stored as a signed int offset from this minimum, so the minimum must be above about
     * 2038.  The header reads the minimum back by adding two ints, so a minimum above Integer.MAX_VALUE wraps
     * negative.  Integer.MAX_VALUE meets both limits.
     */
    private static final long MIN_LDT_FOR_MAX = Integer.MAX_VALUE;

    /**
     * One deletion of the given kind at {@code ldt}, next to a row 0 that holds a cell tombstone, alone in one
     * sstable.  The cell tombstone sets the minimum local deletion time of the sstable.  The deletion has
     * timestamp {@code TS - 1} where it would otherwise shadow row 0.
     */
    private void assertValidLocalDeletionTimeMatches(DeletionKind kind, long ldt, String tableOptions) throws Throwable
    {
        boolean purged = ldt == 0 && tableOptions.isEmpty();
        long minLdt = ldt == Cell.MAX_DELETION_TIME ? MIN_LDT_FOR_MAX : ldt;
        CapturedOutput gen1 = assertOutputsMatch(CorruptedTombstoneStrategy.exception, REGULAR_TABLE + tableOptions, cfs -> {
            ColumnMetadata v = column(cfs, "v");
            ColumnMetadata m = column(cfs, "m");
            DeletionTime deletion = DeletionTime.build(TS, ldt);
            DeletionTime partitionDeletion = DeletionTime.LIVE;
            List<RangeTombstone> rangeTombstones = new ArrayList<>();
            List<Row> rows = new ArrayList<>();
            rows.add(DirectSSTableWriter.row(0, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, tombstone(v, TS, minLdt)));
            String record;
            switch (kind)
            {
                case COMPLEX_DELETION:
                    rows.add(DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS + 1), DeletionTime.LIVE, complex(m, deletion, liveElement(m, TS + 1, 1, 1))));
                    record = complexRecord(m, deletion, 1);
                    break;
                case ROW_DELETION:
                    rows.add(DirectSSTableWriter.row(1, LivenessInfo.EMPTY, deletion));
                    record = SSTableRecords.rowRecord(clustering(1), LivenessInfo.EMPTY, deletion, false);
                    break;
                case CELL_TOMBSTONE:
                    rows.add(DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, tombstone(v, TS, ldt)));
                    record = cellRecord(v, "-", TS, 0, ldt, "");
                    break;
                case PARTITION_DELETION:
                    partitionDeletion = DeletionTime.build(TS - 1, ldt);
                    record = partitionRecord(ByteBufferUtil.bytes(0), partitionDeletion);
                    break;
                case RANGE_TOMBSTONE_BOUND:
                    rangeTombstones.add(rangeTombstone(1, 3, DeletionTime.build(TS - 1, ldt)));
                    record = markerRecord(Kind.INCL_START_BOUND, clustering(1), DeletionTime.build(TS - 1, ldt), null);
                    break;
                case RANGE_TOMBSTONE_BOUNDARY:
                    rangeTombstones.add(rangeTombstone(1, 5, DeletionTime.build(TS - 2, ldt)));
                    rangeTombstones.add(rangeTombstone(3, 7, DeletionTime.build(TS - 1, ldt)));
                    record = markerRecord(Kind.EXCL_END_INCL_START_BOUNDARY, clustering(3), DeletionTime.build(TS - 2, ldt), DeletionTime.build(TS - 1, ldt));
                    break;
                default:
                    rows.add(DirectSSTableWriter.row(1, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, expiring(v, TS, 100, ldt, 1)));
                    record = "CELL v path=- live=" + TS + ",100," + ldt;
            }
            new DirectSSTableWriter(cfs)
                .partition(0, partitionDeletion, rangeTombstones.toArray(new RangeTombstone[0]), rows.toArray(new Row[0]))
                .write();
            return List.of(record);
        });

        String json = allJson(gen1);
        switch (kind)
        {
            case CELL_TOMBSTONE:
                assertEquals("cell tombstones in the output", purged ? 0 : 2, countOccurrences(json, CELL_TOMBSTONE));
                break;
            case EXPIRING_CELL:
                assertTrue("the expiring cell is not in the output:\n" + json, json.contains("\"ttl\""));
                break;
            default:
                assertEquals("a deletion is in the output:\n" + json, !purged, json.contains("\"marked_deleted\""));
        }
    }

    /** Reads the live sstables back with the iterator scanner and checks the records are there, in order. */
    private static void assertReadBack(ColumnFamilyStore cfs, List<String> expected) throws Exception
    {
        // trie sstables leave out what a deletion of the same sstable covers
        if (!BtiFormat.isSelected())
            return;
        List<String> records = new ArrayList<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
            records.addAll(SSTableRecords.records(sstable));
        assertRecordsInOrder(records, expected);
    }

    /**
     * Checks that each expected record is in {@code records}, in order.  An expected record matches a whole
     * record, or the start of one up to a space, so a cell record can leave out its value.
     */
    private static void assertRecordsInOrder(List<String> records, List<String> expected)
    {
        int next = 0;
        for (String e : expected)
        {
            while (next < records.size() && !(records.get(next).equals(e) || records.get(next).startsWith(e + ' ')))
                next++;
            if (next == records.size())
                throw new AssertionError("the sstable does not hold \"" + e + "\" in order; it holds:\n" + String.join("\n", records));
            next++;
        }
    }

    /** The BTI versions of the older storage compatibility modes cap the times of partition deletions at 2038. */
    private static void assumeStoresAllDeletionTimes()
    {
        assumeTrue(BtiFormat.getInstance().getLatestVersion().hasUIntDeletionTime());
    }

    private static final class Outcome
    {
        /** "completed", "rejected" or "corrupt", then ", suspect" when every input is marked suspect, or ", some suspect". */
        final String result;
        /** The warnings UnfilteredValidation logged. */
        final int warnings;
        /** The records of the output sstables, when the compaction completed. */
        final List<String> output;

        /** The Data.db bytes of the output sstables, when the compaction completed. */
        final byte[] data;

        Outcome(String result, int warnings, List<String> output, byte[] data)
        {
            this.result = result;
            this.warnings = warnings;
            this.output = output;
            this.data = data;
        }
    }

    /**
     * Writes the input to a new table and runs one compaction over it under {@code strategy}.  A compaction
     * may fail only with a CorruptSSTableException: a rejected deletion time, which a MarshalException causes,
     * or a failed read of corrupt bytes.  After a failure, the live set must still be the inputs, and the data
     * directory must hold only the input files.  {@code readBack} false skips the reads of the input and the output,
     * which no read accepts.
     */
    private Outcome compactOnce(String cql, SSTableSetup setup, CorruptedTombstoneStrategy strategy, Pipeline pipeline, boolean readBack) throws Exception
    {
        ColumnFamilyStore cfs = table(cql);
        DatabaseDescriptor.setSelectedSSTableFormat(pipeline.format());
        DatabaseDescriptor.setCorruptedTombstoneStrategy(CorruptedTombstoneStrategy.disabled);
        List<String> written = setup.write(cfs);
        if (readBack)
            assertReadBack(cfs, written);
        Set<SSTableReader> inputs = cfs.getLiveSSTables();
        Set<Descriptor> inputDescriptors = descriptors(inputs);
        Set<String> inputFiles = dataFiles(cfs);
        DatabaseDescriptor.setCorruptedTombstoneStrategy(strategy);
        long gcBefore = cfs.gcBefore(FBUtilities.nowInSeconds());
        LifecycleTransaction txn = cfs.getTracker().tryModify(inputs, OperationType.COMPACTION);
        assertNotNull("unable to mark the inputs compacting", txn);

        // The warnings go through a NoSpamLogger that logs one statement once a minute.  Its clock moves two
        // minutes on each read here, so every warning is logged.
        Logger logger = (Logger) LoggerFactory.getLogger(UnfilteredValidation.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        AtomicLong nanos = new AtomicLong(Clock.Global.nanoTime());
        NoSpamLogger.unsafeSetClock(() -> nanos.addAndGet(TimeUnit.MINUTES.toNanos(2)));

        Throwable thrown = null;
        boolean allSuspect = true;
        boolean anySuspect = false;
        try (WithProperties properties = pipeline.select())
        {
            new CompactionTask(cfs, txn, gcBefore, true, null).execute();
        }
        catch (Throwable t)
        {
            thrown = t;
        }
        finally
        {
            NoSpamLogger.unsafeSetClock(Clock.Global::nanoTime);
            logger.detachAppender(appender);
            for (SSTableReader sstable : inputs)
            {
                allSuspect &= sstable.isMarkedSuspect();
                anySuspect |= sstable.isMarkedSuspect();
                sstable.unmarkSuspect();
            }
        }

        int warnings = 0;
        for (ILoggingEvent event : appender.list)
            if (event.getLevel() == Level.WARN && event.getFormattedMessage().startsWith("Key "))
                warnings++;

        StringBuilder result = new StringBuilder();
        List<String> output = new ArrayList<>();
        ByteArrayOutputStream dataBytes = new ByteArrayOutputStream();
        if (thrown == null)
        {
            result.append(COMPLETED);
            DatabaseDescriptor.setCorruptedTombstoneStrategy(CorruptedTombstoneStrategy.disabled);
            for (SSTableReader sstable : cfs.getLiveSSTables())
                if (readBack && !inputDescriptors.contains(sstable.descriptor))
                {
                    output.addAll(SSTableRecords.records(sstable));
                    dataBytes.write(Files.readAllBytes(sstable.descriptor.fileFor(Components.DATA).toPath()));
                }
        }
        else if (isRejection(thrown) || isCorrupt(thrown))
        {
            result.append(isRejection(thrown) ? "rejected" : "corrupt");
            LifecycleTransaction.waitForDeletions();
            assertEquals("the live set changed after a failed compaction", inputDescriptors, descriptors(cfs.getLiveSSTables()));
            assertTrue("sstables are still marked compacting", cfs.getTracker().getCompacting().isEmpty());
            assertEquals("files left after a failed compaction", inputFiles, dataFiles(cfs));
        }
        else
        {
            throw new AssertionError("the compaction failed with an unexpected error", thrown);
        }

        if (allSuspect)
            result.append(", suspect");
        else if (anySuspect)
            result.append(", some suspect");
        return new Outcome(result.toString(), warnings, output, dataBytes.toByteArray());
    }

    private static boolean isRejection(Throwable thrown)
    {
        for (Throwable t = thrown; t != null; t = t.getCause())
            if (t instanceof CorruptSSTableException && t.getCause() instanceof MarshalException)
                return true;
        return false;
    }

    /** A corrupt sstable error that is not a rejected deletion time, such as a failed read of the row. */
    private static boolean isCorrupt(Throwable thrown)
    {
        if (isRejection(thrown))
            return false;
        for (Throwable t = thrown; t != null; t = t.getCause())
            if (t instanceof CorruptSSTableException)
                return true;
        return false;
    }

    /** The names of the files in the data directories of the table, without subdirectories. */
    private static Set<String> dataFiles(ColumnFamilyStore cfs)
    {
        Set<String> files = new TreeSet<>();
        for (File dir : cfs.getDirectories().getCFDirectories())
            for (File file : dir.tryList())
                if (file.isFile())
                    files.add(file.name());
        assertFalse("the table has no data files", files.isEmpty());
        return files;
    }

    private ColumnFamilyStore table(String cql)
    {
        ColumnFamilyStore cfs;
        if (VIEW_TABLE.equals(cql))
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, ck int, v int, m map<int, int>)");
            String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE pk IS NOT NULL AND ck IS NOT NULL PRIMARY KEY (pk, ck)");
            cfs = getColumnFamilyStore(KEYSPACE, view);
            assertTrue("ck is a base column that is not in the base primary key, so the view enforces strict liveness",
                       cfs.metadata().enforceStrictLiveness());
        }
        else
        {
            createTable(cql);
            cfs = getCurrentColumnFamilyStore();
        }
        cfs.disableAutoCompaction();
        return cfs;
    }

    private static DeletionTime minTimestampDeletion()
    {
        return DeletionTime.build(Long.MIN_VALUE, NOW_LDT);
    }

    private static Row liveRow(ColumnFamilyStore cfs, int ck)
    {
        return DirectSSTableWriter.row(ck, DirectSSTableWriter.liveness(TS), DeletionTime.LIVE, live(column(cfs, "v"), TS, ck));
    }

    private static ColumnMetadata column(ColumnFamilyStore cfs, String name)
    {
        return cfs.metadata().getColumn(ByteBufferUtil.bytes(name));
    }

    private static Clustering<ByteBuffer> clustering(int ck)
    {
        return Clustering.make(ByteBufferUtil.bytes(ck));
    }

    private static String rowRecord(int ck, long timestamp)
    {
        return SSTableRecords.rowRecord(clustering(ck), DirectSSTableWriter.liveness(timestamp), DeletionTime.LIVE, false);
    }
}
