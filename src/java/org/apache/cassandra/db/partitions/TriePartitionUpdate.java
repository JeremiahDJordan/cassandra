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
package org.apache.cassandra.db.partitions;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import com.google.common.base.Predicates;
import com.google.common.collect.Iterators;
import com.google.common.primitives.Ints;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import net.openhft.chronicle.values.NotNull;
import org.agrona.collections.Object2IntHashMap;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionInfo;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.MutableDeletionInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Cells;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.tries.BasicDeletionAwareTrie;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/**
 * A trie-backed PartitionUpdate. Immutable.
 * <p>
 * Provides factories for simple variations (e.g. singleRowUpdate) and a mutable builder for constructing one.
 * The builder holds a mutable trie to which content may be added in any order, also taking care of
 * merging any duplicate rows, and keeping track of statistics and column coverage.
 */
public class TriePartitionUpdate extends TrieBackedPartition implements PartitionUpdate
{
    protected static final Logger logger = LoggerFactory.getLogger(TriePartitionUpdate.class);

    public static final Factory FACTORY = new TrieFactory();

    private static EnumSet<TrieTombstoneMarker.Kind> ROW_DELETION_KINDS =
        EnumSet.of(TrieTombstoneMarker.Kind.ROW, TrieTombstoneMarker.Kind.RANGE, TrieTombstoneMarker.Kind.PARTITION);

    final int dataSize;
    /// The serialization of a mutation of only this update at the versions [TrieWriteEncoder#hasEncoding] accepts,
    /// whose end this update's trie is read from, or null.
    private final byte[] serializedAsMutation;
    /// The bytes that the trie is read from if they are its serialization with the stats of this update, or null.
    private final ByteBuffer serializedTrie;
    /// The number of columns in the trie that [#affectedColumnCount] counts, or -1 until it is counted.
    private int columnCount;
    /// The number of columns of the rows other than the static row, or -1 if it was not counted when the update was
    /// built.
    private final int rowsColumnCount;
    private final boolean mayHaveDeletionOrExpiring;
    /// Set by [Builder#build] only.
    private boolean hasDroppedLiveData;

    /**
     * Package-private constructor used by {@link TriePartitionUpdateSerializer} and {@link TrieBuilder}
     * to instantiate immutable trie partition update instances.
     */
    TriePartitionUpdate(TableMetadata metadata,
                        DecoratedKey key,
                        RegularAndStaticColumns columns,
                        EncodingStats stats,
                        int rowCountIncludingStatic,
                        int tombstoneCount,
                        int dataSize,
                        DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                        boolean mayHaveDeletionOrExpiring)
    {
        this(metadata, key, columns, stats, rowCountIncludingStatic, tombstoneCount, dataSize, trie, null, mayHaveDeletionOrExpiring);
    }

    /// Used by [TriePartitionUpdateSerializer], which gives the bytes that the trie was read from.
    TriePartitionUpdate(TableMetadata metadata,
                        DecoratedKey key,
                        RegularAndStaticColumns columns,
                        EncodingStats stats,
                        int rowCountIncludingStatic,
                        int tombstoneCount,
                        int dataSize,
                        DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                        ByteBuffer serializedTrie,
                        boolean mayHaveDeletionOrExpiring)
    {
        super(key, columns, stats, rowCountIncludingStatic, tombstoneCount, trie, metadata);
        this.dataSize = dataSize;
        this.serializedAsMutation = null;
        this.serializedTrie = serializedTrie;
        this.columnCount = -1;
        this.rowsColumnCount = -1;
        this.mayHaveDeletionOrExpiring = mayHaveDeletionOrExpiring;
    }

    /// Used by [TrieWriteEncoder], which gives the partition deletion, whether there is a static row, and the counts of
    /// columns.
    TriePartitionUpdate(TableMetadata metadata,
                        DecoratedKey key,
                        RegularAndStaticColumns columns,
                        EncodingStats stats,
                        int rowCountIncludingStatic,
                        int tombstoneCount,
                        int dataSize,
                        DeletionTime partitionLevelDeletion,
                        boolean hasStaticRow,
                        DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                        byte[] serializedAsMutation,
                        int columnCount,
                        int rowsColumnCount,
                        boolean mayHaveDeletionOrExpiring)
    {
        super(key, columns, stats, rowCountIncludingStatic, tombstoneCount, partitionLevelDeletion, hasStaticRow, trie, metadata);
        this.dataSize = dataSize;
        this.serializedAsMutation = serializedAsMutation;
        this.serializedTrie = null;
        this.columnCount = columnCount;
        this.rowsColumnCount = rowsColumnCount;
        this.mayHaveDeletionOrExpiring = mayHaveDeletionOrExpiring;
    }

    @Override
    public boolean hasDroppedLiveData()
    {
        return hasDroppedLiveData;
    }

    @Override
    public boolean mayHaveDeletionOrExpiring()
    {
        return mayHaveDeletionOrExpiring;
    }

    /// The serialization of a mutation of only this update at the versions [TrieWriteEncoder#hasEncoding] accepts, or
    /// null if it was not built with one. It must not be modified.
    public byte[] serializedAsMutation()
    {
        return serializedAsMutation;
    }

    /// The serialization of the trie, or null if it has to be laid out. It must not be modified.
    ByteBuffer serializedTrie()
    {
        return serializedTrie;
    }

    /// This is extremely inefficient and is to be used by tests only.
    @Override
    public boolean equals(Object obj)
    {
        if (obj == this)
            return true;
        if (!(obj instanceof TriePartitionUpdate))
            return false;

        TriePartitionUpdate that = (TriePartitionUpdate) obj;
        return partitionKey.equals(that.partitionKey)
               && metadata().id.equals(that.metadata().id)
               && deletionInfo().equals(that.deletionInfo())
               && staticRow().equals(that.staticRow())
               && Iterators.elementsEqual(rowIterator(), that.rowIterator());
    }

    @Override
    public int hashCode()
    {
        throw new UnsupportedOperationException();
    }

    /** @see PartitionUpdate.Factory#emptyUpdate  */
    public static TriePartitionUpdate emptyUpdate(TableMetadata metadata, DecoratedKey key)
    {
        return new TriePartitionUpdate(metadata,
                                       key,
                                       RegularAndStaticColumns.NONE,
                                       EncodingStats.NO_STATS,
                                       0,
                                       0,
                                       0,
                                       newTrieWithPartitionMarker(),
                                       false);
    }

    /** @see PartitionUpdate.Factory#fullPartitionDelete */
    public static TriePartitionUpdate fullPartitionDelete(TableMetadata metadata, DecoratedKey key, long timestamp, long nowInSec)
    {
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = newTrieWithPartitionMarker();
        DeletionTime deletionTime = DeletionTime.build(timestamp, nowInSec);
        putPartitionDeletionInTrie(makeNoConflictMutator(trie), deletionTime);
        return new TriePartitionUpdate(metadata,
                                       key,
                                       RegularAndStaticColumns.NONE,
                                       new EncodingStats(timestamp, nowInSec, LivenessInfo.NO_TTL),
                                       0,
                                       1,
                                       deletionTime.dataSize(),
                                       trie,
                                       true);
    }

    /** @see PartitionUpdate.Factory#singleRowUpdate */
    public static TriePartitionUpdate singleRowUpdate(TableMetadata metadata, DecoratedKey key, Row row)
    {
        EncodingStats.Collector statsCollector = new EncodingStats.Collector();
        if (!row.isEmpty())
            Rows.collectStats(row, statsCollector);
        EncodingStats stats = row.isEmpty() ? EncodingStats.NO_STATS : statsCollector.get();
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = newTrieWithPartitionMarker();

        RegularAndStaticColumns columns;
        if (row.isStatic())
            columns = new RegularAndStaticColumns(Columns.from(row.columns()), Columns.NONE);
        else
            columns = new RegularAndStaticColumns(Columns.NONE, Columns.from(row.columns()));

        // Only count the row if it has live data, as the other ways of building trie-backed partitions do.
        boolean hasLiveData = putInTrie(trie, makeNoConflictMutator(trie), metadata, metadata.comparator, row);

        return new TriePartitionUpdate(metadata,
                                       key,
                                       columns,
                                       stats,
                                       hasLiveData ? 1 : 0,
                                       row.deletion().isLive() ? 0 : 1,
                                       row.dataSize(),
                                       trie,
                                       statsCollector.hasDeletionOrExpiring() || trie.hasDeletionBranchAtRoot());
    }

    /** @see PartitionUpdate.Factory#fromIterator(UnfilteredRowIterator)  */
    @SuppressWarnings("resource")
    public static TriePartitionUpdate fromIterator(UnfilteredRowIterator iterator)
    {
        TableMetadata metadata = withDroppedColumns(iterator.metadata(), iterator.columns());
        ContentBuilder builder = build(iterator, metadata, true);

        return new TriePartitionUpdate(metadata,
                                       iterator.partitionKey(),
                                       iterator.columns(),
                                       iterator.stats(),
                                       builder.rowCountIncludingStatic(),
                                       builder.tombstoneCount(),
                                       builder.dataSize(),
                                       builder.trie(),
                                       builder.hasDeletionOrExpiring() || builder.trie().hasDeletionBranchAtRoot());
    }

    /**
     * Convert the given update (with unknown implementation type) to a TriePartitionUpdate for insertion in a trie.
     */
    public static TriePartitionUpdate asTrieUpdate(PartitionUpdate update)
    {
        if (update instanceof TriePartitionUpdate)
            return (TriePartitionUpdate) update;

        try (UnfilteredRowIterator iterator = update.unfilteredIterator())
        {
            return fromIterator(iterator);
        }
    }

    /**
     * Convert the given update (with unknown implementation type) to its trie representation, including the partition
     * key prefix.
     */
    public static DeletionAwareTrie<Object, TrieTombstoneMarker> asMergableTrie(PartitionUpdate update)
    {
        if (update instanceof TriePartitionUpdate)
            return ((TriePartitionUpdate) update).trie.prefixedBy(update.partitionKey());

        try (UnfilteredRowIterator iterator = update.unfilteredIterator())
        {
            assert iterator.stats() != null;
            return build(iterator, false).trie().prefixedBy(update.partitionKey());
        }
    }

    /**
     * Convert the given update (with unknown implementation type) to its trie representation, including the partition
     * key prefix, for merging into a trie whose cells are keyed with the column ids of the given table metadata, i.e.
     * the destination memtable's.
     * <p>
     * Column ids are positions in one version of the table's columns. The update may have been built with another
     * version than the destination's (a write in flight during a schema change is decoded before, and applied after,
     * the memtable switch, or the other way round), so its columns are resolved by name against the destination's.
     * An update with the destination's columns, or one that is not a trie and only has columns of the destination, is not
     * converted, see {@link PartitionUpdateTrieView}.
     */
    public static BasicDeletionAwareTrie<Object, TrieTombstoneMarker> asMergableTrie(PartitionUpdate update, TableMetadata destination)
    {
        if (hasSameColumns(update.metadata(), destination))
            return PartitionUpdateTrieView.mergableTrie(update);
        if (!(update instanceof TriePartitionUpdate) && hasColumns(destination, update.columns()))
            return PartitionUpdateTrieView.of(update, destination);

        try (UnfilteredRowIterator iterator = update.unfilteredIterator())
        {
            return build(iterator, destination, false).trie().prefixedBy(update.partitionKey());
        }
    }

    private static boolean hasSameColumns(TableMetadata a, TableMetadata b)
    {
        return a == b || a.regularAndStaticColumns().equals(b.regularAndStaticColumns());
    }

    /** Whether the given version of a table's metadata has all of the given columns. */
    public static boolean hasColumns(TableMetadata metadata, RegularAndStaticColumns columns)
    {
        for (ColumnMetadata column : columns)
        {
            ColumnMetadata metadataColumn = metadata.getColumn(column.name);
            if (metadataColumn == null || metadataColumn.kind != column.kind)
                return false;
        }
        return true;
    }

    /**
     * Return the given update's trie representation without the partition prefix. Used for testing.
     */
    public static DeletionAwareTrie<Object, TrieTombstoneMarker> asMergableTrieWithoutPartitionPrefix(PartitionUpdate update)
    {
        return asTrieUpdate(update).trie;
    }

    @Override
    public TriePartitionUpdate withUpdatedTimestamps(long newTimestamp)
    {

        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> t = TrieBackedRow.newTrie();
        try
        {
            t.apply(trie,
                    (shouldBeNull, o) ->
                    {
                        assert shouldBeNull == null;
                        if (o instanceof CellData)
                            return ((CellData<?, ?>) o).updateAllTimestamp(newTimestamp);

                        if (o == TrieBackedRow.COMPLEX_COLUMN_MARKER)
                            return o;

                        if (o == LivenessInfo.EMPTY)
                            return o;   // Empty liveness should remain unchanged.

                        if (o instanceof LivenessInfo)
                            return ((LivenessInfo) o).withUpdatedTimestamp(newTimestamp);

                        if (o instanceof PartitionMarker)
                            return o;

                        throw new AssertionError("Unexpected data in trie: " + o);
                    },
                    (shouldBeNull, o) ->
                    {
                        assert shouldBeNull == null;
                        return o.withUpdatedTimestamp(newTimestamp - 1);
                    },
                    noIncomingSelfDeletion(),
                    noExistingSelfDeletion(),
                    true,
                    x -> false);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        // Note: the tombstoneCount here may be an overestimation (some boundaries become covering deletions).
        TriePartitionUpdate updated = new TriePartitionUpdate(metadata, partitionKey, columns, stats, rowCountIncludingStatic, tombstoneCount, dataSize, t, mayHaveDeletionOrExpiring);
        // Paxos reads the proposing ballot back from stats().minTimestamp (Commit.isReproposal)
        EncodingStats updatedStats = EncodingStats.Collector.collect(updated.staticRow(), updated.rowIterator(), updated.deletionInfo());
        return new TriePartitionUpdate(metadata, partitionKey, columns, updatedStats, rowCountIncludingStatic, tombstoneCount, dataSize, t, mayHaveDeletionOrExpiring);
    }

    @Override
    public DeletionInfo deletionInfo()
    {
        // Collect deletion info from the trie.
        DeletionTime partitionLevelDeletion = partitionLevelDeletion();
        MutableDeletionInfo.Builder builder = MutableDeletionInfo.builder(partitionLevelDeletion, metadata.comparator, false);
        // The markers of a row, at its clustering and below it, give the row's deletions, not range tombstones: a range
        // tombstone around the row is on both sides of them, and its own markers bound it.
        byte[] rowKey = null;
        for (Map.Entry<ByteComparable.Preencoded, TrieTombstoneMarker> entry : trie.deletionBranchAtRoot().entrySet())
        {
            byte[] key = entry.getKey().asByteComparableArray(BYTE_COMPARABLE_VERSION);
            if (rowKey != null && key.length >= rowKey.length && Arrays.equals(key, 0, rowKey.length, rowKey, 0, rowKey.length))
                continue;
            rowKey = null;
            if (entry.getValue().hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW))
            {
                rowKey = key;
                continue;
            }
            RangeTombstoneMarker marker = entry.getValue().toRangeTombstoneMarker(entry.getKey(), BYTE_COMPARABLE_VERSION, metadata.comparator);
            if (marker != null)
                builder.add(marker);
        }
        return builder.build();
    }

    /// @inheritDoc
    /// Note: This will not count rows that contain only column-level deletions, as these are not represented in either
    /// the live row count or the tombstone count. As this method is meant to get an approximation, we would rather
    /// spare the cost of correcting this.
    @Override
    public int operationCount()
    {
        return rowCountIncludingStatic + tombstoneCount;
    }


    /// @inheritDoc
    /// Note: This will not count rows that contain only column-level deletions, as these are not represented in either
    /// the live row count or the tombstone count. As this method is meant to get an approximation, we would rather
    /// spare the cost of correcting this.
    @Override
    public int affectedRowCount()
    {
        // If there is a partition-level deletion, we intend to delete at least the columns of one row.
        if (!partitionLevelDeletion().isLive())
            return 1;

        return rowCountIncludingStatic + tombstoneCount;
    }

    @Override
    public int affectedColumnCount()
    {
        // If there is a partition-level deletion, we intend to delete at least the columns of one row.
        if (!partitionLevelDeletion().isLive())
            return metadata().regularAndStaticColumns().size();

        // The update is immutable, so the count is kept; a race only counts it more than once.
        int count = columnCount;
        if (count < 0)
            columnCount = count = TrieBackedRow.countColumns(trie);
        return count +
               // Each range delete should correspond to at least one intended row deletion, and with it, its regular columns.
               tombstoneCount * metadata().regularColumns().size();
    }

    @Override
    public int rowsColumnCount()
    {
        return rowsColumnCount >= 0 ? rowsColumnCount : PartitionUpdate.super.rowsColumnCount();
    }

    @Override
    public int dataSize()
    {
        return dataSize;
    }

    @Override
    public long unsharedHeapSize()
    {
        // A deserialized update walks the bytes it arrived in and deserializes its content afresh on every access,
        // so those bytes are all it holds on to.
        if (trie instanceof OnDiskDeletionAwareTrie)
            return ((OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker>) trie).sizeInBytes();

        assert trie instanceof InMemoryDeletionAwareTrie;
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> inMemoryTrie = (InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>) trie;
        class Collector implements DeletionAwareTrie.ValueConsumer<Object, TrieTombstoneMarker>
        {
            long heapSize = inMemoryTrie.usedSizeOnHeap();

            @Override
            public void deletionMarker(TrieTombstoneMarker marker)
            {
                heapSize += marker.unsharedHeapSize();
            }

            @Override
            public void content(Object o)
            {
                if (o instanceof CellData)
                    heapSize += ((CellData<?, ?>) o).unsharedHeapSize();
                else if (o instanceof LivenessInfo)
                    heapSize += ((LivenessInfo) o).unsharedHeapSize();
            }
        }
        Collector collector = new Collector();
        inMemoryTrie.process(Direction.FORWARD, collector);
        return collector.heapSize;
    }

    @Override
    public void validate()
    {
        try (CloseableIterator<Row> it = rowsIncludingStatic())
        {
            while (it.hasNext())
            {
                Row row = it.next();
                metadata().comparator.validate(row.clustering());

                for (Cell<?> cell : row.cells())
                    cell.validate();
            }
        }
    }

    @Override
    public long maxTimestamp()
    {
        long maxTimestamp = LivenessInfo.NO_TIMESTAMP;
        for (Iterator<TrieTombstoneMarker> it = trie.deletionBranchAtRoot().valueIterator(); it.hasNext();)
        {
            TrieTombstoneMarker next = it.next();
            DeletionTime pointDeletion = next.pointDeletion();
            if (pointDeletion != null)
                maxTimestamp = Math.max(maxTimestamp, pointDeletion.markedForDeleteAt());
            DeletionTime rightDeletion = next.rightDeletion(); // we can ignore left side as it has appeared on the right first
            if (rightDeletion != null)
                maxTimestamp = Math.max(maxTimestamp, rightDeletion.markedForDeleteAt());
        }
        for (Iterator<Row> it = rowsIncludingStatic(); it.hasNext();)
            maxTimestamp = Math.max(maxTimestamp, Rows.collectMaxTimestamp(it.next()));

        return maxTimestamp;
    }

    @Override
    public List<CounterMark> collectCounterMarks()
    {
        assert metadata().isCounter();
        // We will take aliases on the rows of this update, and update them in-place. So we should be sure the
        // update is now immutable for all intent and purposes.
        List<CounterMark> marks = new ArrayList<>();
        for (Iterator<Row> it = rowsIncludingStatic(); it.hasNext();)
        {
            Row row = it.next();
            addMarksForRow(row, marks);
        }
        return marks;
    }

    private void addMarksForRow(Row row, List<CounterMark> marks)
    {
        for (Cell<?> cell : row.cells())
        {
            if (cell.isCounterCell())
                marks.add(new CounterMark(this, row, cell.column(), cell.path()));
        }
    }

    @Override
    public void setCounterMarkValue(CounterMark mark, ByteBuffer value)
    {
        Row row = mark.row();
        ColumnMetadata column = mark.column();
        CellPath path = mark.path();
        ByteComparable key = v ->
            ByteSource.concat(metadata.comparator.asByteComparable(row.clustering()).asComparableBytes(v),
                              TrieBackedRow.columnKey(metadata.regularAndStaticColumns().columns(row.isStatic()), column),
                              path != null ? TrieBackedRow.cellPathKey(column, path, v) : ByteSource.EMPTY);
        try
        {
            ((InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>) trie).apply(
                DeletionAwareTrie.<ByteBuffer, TrieTombstoneMarker>singleton(key, BYTE_COMPARABLE_VERSION, value),
                (c, v) ->
                {
                    CellData<?, ?> cell = (CellData<?, ?>) c;
                    return cell.withNewData(cell.timestamp(), cell.localDeletionTime(), cell.ttl(), v);
                },
                (x, y) -> x,
                (x, y) -> x,
                (x, y) -> y,
                true,
                Predicates.alwaysFalse()
            );
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
    }

    @Override
    public PartitionUpdate withOnlyPresentColumns()
    {
        Set<ColumnMetadata> columnSet = new HashSet<>();

        try (CloseableIterator<Row> rows = rowsIncludingStatic())
        {
            while (rows.hasNext())
                for (ColumnData column : rows.next())
                    columnSet.add(column.column());
        }

        RegularAndStaticColumns columns = RegularAndStaticColumns.builder().addAll(columnSet).build();
        return new TriePartitionUpdate(metadata,
                                       partitionKey,
                                       columns,
                                       stats,
                                       rowCountIncludingStatic,
                                       tombstoneCount,
                                       dataSize,
                                       trie,
                                       mayHaveDeletionOrExpiring);
    }

    /// Copies the given trie, typically one read in place from its serialized form, into a new in-memory trie that
    /// can be modified.
    static InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> copyToMemory(DeletionAwareTrie<Object, TrieTombstoneMarker> source)
    {
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = TrieBackedRow.newTrie();
        try
        {
            makeNoConflictMutator(trie).apply(source);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return trie;
    }

    /// Rebuild an update whose trie keys its columns by indices other than the ones `metadata` gives them, so that it
    /// keys them by those: one read from a node whose schema numbers the columns differently from this node's, or one
    /// built or read before a schema change that renumbered them, to merge into a memtable created after the change.
    /// `staticColumnIds` and `regularColumnIds` give the index the update's trie keys each of its columns by (see
    /// [TrieBackedRow#columnIds]). Columns `metadata` does not have are left out, and so is the data of a dropped column
    /// that is not newer than the drop.
    public static TriePartitionUpdate withColumnIndexes(TriePartitionUpdate source,
                                                        TableMetadata metadata,
                                                        Object2IntHashMap<ColumnIdentifier> staticColumnIds,
                                                        Object2IntHashMap<ColumnIdentifier> regularColumnIds)
    {
        RegularAndStaticColumns.Builder columns = RegularAndStaticColumns.builder();
        for (ColumnMetadata column : source.columns())
        {
            // Of the same kind: a column dropped can have its name taken by a primary key column renamed since, which
            // the header already gives in its place.
            ColumnMetadata metadataColumn = metadata.getColumn(column.name);
            if (metadataColumn != null && metadataColumn.kind == column.kind && !metadataColumn.isPrimaryKeyColumn())
                columns.add(metadataColumn);
        }

        Builder builder = new Builder(metadata, source.partitionKey(), columns.build());
        DeletionInfo deletionInfo = source.deletionInfo();
        builder.addPartitionDeletion(deletionInfo.getPartitionDeletion());
        for (Iterator<RangeTombstone> it = deletionInfo.rangeIterator(false); it.hasNext();)
            builder.add(it.next());
        ColumnFilter allColumns = ColumnFilter.all(metadata);
        for (Iterator<Row> it = source.rowsIncludingStatic(); it.hasNext();)
        {
            TrieBackedRow row = (TrieBackedRow) it.next();
            boolean isStatic = row.isStatic();
            Row local = TrieBackedRow.withColumnIndexes(metadata,
                                                        row.clustering(),
                                                        row.trie(),
                                                        source.columns().columns(isStatic),
                                                        isStatic ? staticColumnIds : regularColumnIds)
                                     .filter(allColumns, metadata);
            if (local != null)
                builder.add(local);
        }
        return builder.build();
    }

    /// Returns true iff the given marker has a new row-level deletion on its right side.
    static boolean startsRowDeletion(TrieTombstoneMarker update)
    {
        TrieTombstoneMarker.Covering right = update.rightDeletion();
        // Don't count if it's not a boundary, or if it does not introduce a new deletion
        // (row level marker under covering deletion).
        TrieTombstoneMarker.Covering left = update.leftDeletion();
        if (right == null || Objects.equals(right, left))
            return false;

        // Note that we will overcount boundaries under a covering deletion (we count once
        // on entry, and once on exit). There's no easy way to avoid this and not risk
        // undercounting (e.g. when two ranges partially overlap).

        return ROW_DELETION_KINDS.contains(right.deletionKind()) && (left == null || ROW_DELETION_KINDS.contains(left.deletionKind()));
    }

    /**
     * Builder for PartitionUpdates
     *
     * This class is not thread safe, but the PartitionUpdate it produces is (since it is immutable).
     */
    public static class Builder implements PartitionUpdate.Builder
    {
        private final TableMetadata metadata;
        private final DecoratedKey key;
        private final RegularAndStaticColumns columns;
        private final InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = newTrieWithPartitionMarker();
        private final InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator;
        private final EncodingStats.Collector statsCollector = new EncodingStats.Collector();
        /// Counts live rows (i.e. instances of LivenessInfo including EMPTY)
        private int rowCountIncludingStatic;
        /// Counts tombstone ranges and row deletions
        private int tombstoneCount;
        private long dataSize;

        private boolean isBuilt;
        private boolean hasAnyMutation;
        private boolean hasDroppedLiveData;

        public Builder(TableMetadata metadata,
                       DecoratedKey key,
                       RegularAndStaticColumns columns)
        {
            this.metadata = metadata;
            this.key = key;
            this.columns = columns;
            isBuilt = false;
            rowCountIncludingStatic = 0;
            tombstoneCount = 0;
            dataSize = 0;
            mutator = trie.mutator(this::mergeIncomingData,
                                   this::mergeTombstones,
                                   this::applyIncomingTombstone,
                                   this::applyExistingTombstoneToIncomingRow,
                                   true,
                                   Predicates.alwaysFalse(),
                                   Predicates.alwaysFalse(),
                                   this::dropLevelMarker);
        }

        void assertNotBuilt()
        {
            assert !isBuilt : "A PartitionUpdate.Builder cannot be used after build()";
        }

        @Override
        public void add(Row row)
        {
            assertNotBuilt();
            if (row.isEmpty())
                return;

            hasAnyMutation = true;
            putInTrie(mutator, metadata, metadata.comparator, row);
        }

        @Override
        public void addPartitionDeletion(DeletionTime deletionTime)
        {
            assertNotBuilt();
            if (!deletionTime.isLive())
                hasAnyMutation = true;
            putPartitionDeletionInTrie(mutator, deletionTime);
        }

        @Override
        public void add(RangeTombstone range)
        {
            assertNotBuilt();
            hasAnyMutation = true;
            putRangeDeletionInTrie(mutator,
                                   metadata.comparator.asByteComparable(range.deletedSlice().start()),
                                   metadata.comparator.asByteComparable(range.deletedSlice().end()),
                                   range.deletionTime());
        }

        public void addRangeDeletion(byte[] startBoundOss50, byte[] endBoundOss50, DeletionTime deletionTime)
        {
            assertNotBuilt();
            if (deletionTime.isLive())
                return;
            hasAnyMutation = true;
            putRangeDeletionInTrie(mutator,
                                   ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, startBoundOss50),
                                   ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, endBoundOss50),
                                   deletionTime);
        }

        public void addRowDeletion(byte[] clusteringPath, DeletionTime deletionTime)
        {
            assertNotBuilt();
            if (deletionTime.isLive())
                return;
            hasAnyMutation = true;
            ByteComparable rowKey = ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, clusteringPath);
            try
            {
                mutator.delete(RangeTrie.branch(rowKey,
                                                BYTE_COMPARABLE_VERSION,
                                                TrieTombstoneMarker.covering(deletionTime, TrieTombstoneMarker.Kind.ROW)));
                mutator.delete(RangeTrie.point(rowKey,
                                               BYTE_COMPARABLE_VERSION,
                                               true,
                                               TrieTombstoneMarker.LevelMarker.ROW));
                mutator.delete(RangeTrie.point(rowKey,
                                               BYTE_COMPARABLE_VERSION,
                                               false,
                                               TrieTombstoneMarker.LevelMarker.ROW));
            }
            catch (TrieSpaceExhaustedException e)
            {
                throw new AssertionError(e);
            }
        }

        public void addComplexDeletion(byte[] clusteringPath, byte[] colPath, DeletionTime deletionTime)
        {
            assertNotBuilt();
            // a collection written at the lowest timestamp that CQL accepts has a deletion that deletes nothing
            if (deletionTime.markedForDeleteAt() == Long.MIN_VALUE)
                return;
            hasAnyMutation = true;
            ByteComparable rowKey = ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, clusteringPath);
            ByteComparable colKey = ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, colPath);
            try
            {
                mutator.delete(RangeTrie.branch(colKey,
                                                BYTE_COMPARABLE_VERSION,
                                                TrieTombstoneMarker.covering(deletionTime, TrieTombstoneMarker.Kind.COLUMN)));
                mutator.delete(RangeTrie.point(rowKey,
                                               BYTE_COMPARABLE_VERSION,
                                               true,
                                               TrieTombstoneMarker.LevelMarker.ROW));
                mutator.delete(RangeTrie.point(rowKey,
                                               BYTE_COMPARABLE_VERSION,
                                               false,
                                               TrieTombstoneMarker.LevelMarker.ROW));
            }
            catch (TrieSpaceExhaustedException e)
            {
                throw new AssertionError(e);
            }
        }

        public void addLivenessInfo(byte[] clusteringPath, LivenessInfo info)
        {
            assertNotBuilt();
            if (info.isEmpty())
                return;
            hasAnyMutation = true;
            ByteComparable rowKey = ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, clusteringPath);
            try
            {
                mutator.apply(DeletionAwareTrie.singleton(rowKey, BYTE_COMPARABLE_VERSION, info));
            }
            catch (TrieSpaceExhaustedException e)
            {
                throw new AssertionError(e);
            }
        }

        public void addCellData(byte[] clusteringPath, byte[] fullCellPath, byte[] complexColPath, CellData<?, ?> cell)
        {
            assertNotBuilt();
            hasAnyMutation = true;
            // Apply row marker, optional complex marker, and cell leaf in a single trie so empty ancestor markers are
            // not pruned before their child cell is attached.
            int[] lengths = complexColPath != null ? new int[]{ clusteringPath.length, complexColPath.length, fullCellPath.length }
                                                   : new int[]{ clusteringPath.length, fullCellPath.length };
            Object[] contents = complexColPath != null ? new Object[]{ LivenessInfo.EMPTY, TrieBackedRow.COMPLEX_COLUMN_MARKER, cell }
                                                       : new Object[]{ LivenessInfo.EMPTY, cell };
            try
            {
                mutator.apply(DeletionAwareTrie.path(fullCellPath, BYTE_COMPARABLE_VERSION, lengths, contents));
            }
            catch (TrieSpaceExhaustedException e)
            {
                throw new AssertionError(e);
            }
        }

        public boolean isEmpty()
        {
            return !hasAnyMutation && rowCountIncludingStatic == 0 && tombstoneCount == 0 && dataSize == 0;
        }

        @Override
        public DecoratedKey partitionKey()
        {
            return key;
        }

        @Override
        public TableMetadata metadata()
        {
            return metadata;
        }

        @Override
        public TriePartitionUpdate build()
        {
            assertNotBuilt();
            isBuilt = true;
            TriePartitionUpdate update = new TriePartitionUpdate(metadata,
                                                                 partitionKey(),
                                                                 columns,
                                                                 statsCollector.get(),
                                                                 rowCountIncludingStatic,
                                                                 tombstoneCount,
                                                                 Ints.saturatedCast(dataSize),
                                                                 trie,
                                                                 statsCollector.hasDeletionOrExpiring() || trie.hasDeletionBranchAtRoot());
            update.hasDroppedLiveData = hasDroppedLiveData;
            return update;
        }

        /** Merge in live data from the update trie. This can be various markers, liveness info or cells. */
        private Object mergeIncomingData(Object existing, Object update)
        {
            if (update instanceof CellData)
            {
                CellData<?, ?> updateCell = (CellData<?, ?>) update;
                CellData<?, ?> existingCell = (CellData<?, ?>) existing; // existing must be either null or a cell
                statsCollector.update(updateCell);
                CellData<?, ?> reconciled;
                if (existingCell == null)
                {
                    reconciled = updateCell;
                    dataSize += reconciled.dataSizeWithoutPath();
                }
                else
                {
                    //noinspection unchecked
                    reconciled = Cells.<CellData>reconcile(existingCell, updateCell);
                    if (reconciled != existingCell)
                        dataSize += reconciled.dataSizeWithoutPath() - existingCell.dataSizeWithoutPath();
                }
                return reconciled;
            }
            else if (update == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                assert existing == null || existing == TrieBackedRow.COMPLEX_COLUMN_MARKER;
                return update;
            }
            else if (update instanceof LivenessInfo)
            {
                LivenessInfo rowUpdate = (LivenessInfo) update;
                LivenessInfo existingRow = (LivenessInfo) existing; // existing must be either null or LivenessIndo
                statsCollector.update(rowUpdate);
                LivenessInfo reconciled;

                if (existingRow == null)
                {
                    ++rowCountIncludingStatic;
                    dataSize += rowUpdate.dataSize();
                    reconciled = rowUpdate;
                }
                else
                {
                    reconciled = LivenessInfo.merge(existingRow, rowUpdate);
                    dataSize += reconciled.dataSize() - existingRow.dataSize();
                }
                return reconciled;
            }
            else if (update instanceof PartitionMarker)
            {
                assert update == PARTITION_MARKER;
                assert existing == null || existing == PARTITION_MARKER;
                return PARTITION_MARKER;
            }

            throw new AssertionError("Unknown data in trie: " + update);
        }

        /** Apply an existing tombstone to incoming data before merging that data in the trie. */
        private Object applyExistingTombstoneToIncomingRow(TrieTombstoneMarker marker, Object o)
        {
            // This is done before merging the data; we will reflect size changes when the data is merged if it survives.
            return applyTombstone(marker, o, false);
        }

        /** Apply an incoming tombstone to existing data, possibly removing it from the trie. */
        private Object applyIncomingTombstone(Object o, TrieTombstoneMarker marker)
        {
            return applyTombstone(marker, o, true);
        }

        private Object applyTombstone(TrieTombstoneMarker marker, Object o, boolean updateDataSize)
        {
            TrieTombstoneMarker.Covering deletion = marker.applicableToPointForward();
            if (deletion == null)
                return o;

            boolean isOfRows = deletion.deletionKind() == TrieTombstoneMarker.Kind.PARTITION || deletion.deletionKind() == TrieTombstoneMarker.Kind.RANGE;
            if (o instanceof CellData)
            {
                CellData<?, ?> cell = (CellData<?, ?>) o;
                if (!deletion.deletes(cell))
                    return o;
                hasDroppedLiveData |= isOfRows && !cell.isTombstone();
                if (updateDataSize)
                    dataSize -= cell.dataSizeWithoutPath();
                return null;
            }
            else if (o == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                return o;
            }
            else if (o instanceof LivenessInfo)
            {
                LivenessInfo info = (LivenessInfo) o;
                if (!deletion.deletes(info))
                    return o;

                hasDroppedLiveData |= isOfRows && !info.isEmpty();
                if (updateDataSize)
                    dataSize -= info.dataSize();
                return LivenessInfo.EMPTY;
            }
            else if (o instanceof PartitionMarker)
            {
                return o;
            }
            throw new AssertionError("Unknown data in trie: " + o);
        }

        /**
         * Merge an incoming tombstone with existing deletions.
         * This will be called for all boundary tombstones in the update, but also for all existing boundaries that are
         * covered by an incoming range.
         */
        private TrieTombstoneMarker mergeTombstones(TrieTombstoneMarker existing, @NotNull TrieTombstoneMarker update)
        {
            updateStats(update);
            if (existing == null)
            {
                // We are adding a new tombstone. We are counting tombstones on the row level, so ones that introduce
                // or close column deletions should not count.
                // We will only count one of the sides as we want to increase the count by one for each pair.
                if (startsRowDeletion(update))
                    ++tombstoneCount;
                return update;
            }
            else
            {
                TrieTombstoneMarker merged = update.mergeWith(existing);
                int hadTombstone = startsRowDeletion(existing) ? 1 : 0;
                int hasTombstone = merged != null && startsRowDeletion(merged) ? 1 : 0;
                tombstoneCount += hasTombstone - hadTombstone;
                return merged;
            }
        }

        private void updateStats(TrieTombstoneMarker update)
        {
            // Only process the right sides of a boundary as every newly-introduced deletion will appear in one.
            if (!update.isBoundary())
                return;

            TrieTombstoneMarker.Covering rightSide = update.rightDeletion();
            if (rightSide != null)
                statsCollector.update(rightSide);
        }

        private void dropLevelMarker(Object o)
        {
            if (o == LivenessInfo.EMPTY)
                --rowCountIncludingStatic;
            // Dropping ineffective row markers does not change tombstoneCount
        }

        @Override
        public RegularAndStaticColumns columns()
        {
            return columns;
        }

        @Override
        public DeletionTime partitionLevelDeletion()
        {
            return TrieTombstoneMarker.applicableDeletionOrLiveAtRoot(trie);
        }

        @Override
        public String toString()
        {
            return "Builder{" +
                   "metadata=" + metadata +
                   ", key=" + key +
                   ", columns=" + columns +
                   '}';
        }
    }

    public static class TrieFactory implements PartitionUpdate.Factory
    {
        @Override
        public Row.Builder rowBuilder(Columns columns, boolean dataIsSorted)
        {
            return TrieBackedRow.builder(columns);
        }

        @Override
        public PartitionUpdate.Builder builder(TableMetadata metadata, DecoratedKey partitionKey, RegularAndStaticColumns columns, int initialRowCapacity)
        {
            return new TriePartitionUpdate.Builder(metadata, partitionKey, columns);
        }

        @Override
        public PartitionUpdate emptyUpdate(TableMetadata metadata, DecoratedKey partitionKey)
        {
            return TriePartitionUpdate.emptyUpdate(metadata, partitionKey);
        }

        @Override
        public PartitionUpdate singleRowUpdate(TableMetadata metadata, DecoratedKey valueKey, Row row)
        {
            return TriePartitionUpdate.singleRowUpdate(metadata, valueKey, row);
        }

        @Override
        public PartitionUpdate fullPartitionDelete(TableMetadata metadata, DecoratedKey key, long timestamp, long nowInSec)
        {
            return TriePartitionUpdate.fullPartitionDelete(metadata, key, timestamp, nowInSec);
        }

        @Override
        public PartitionUpdate fromIterator(UnfilteredRowIterator iterator)
        {
            return TriePartitionUpdate.fromIterator(iterator);
        }

        @Override
        public PartitionUpdate fromIterator(UnfilteredRowIterator iterator, ColumnFilter filter)
        {
            return TriePartitionUpdate.fromIterator(UnfilteredRowIterators.withOnlyQueriedData(iterator, filter));
        }
    }
}
