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

import java.util.Iterator;
import java.util.Map;
import java.util.NavigableSet;
import java.util.function.BiFunction;
import java.util.function.Predicate;

import javax.annotation.Nullable;

import com.google.common.base.Predicates;
import com.google.common.collect.MapMaker;
import com.google.common.primitives.Ints;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowBuildingFilter;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryBaseTrie;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TrieSet;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.memory.HeapCloner;

/// In-memory partition backed by a deletion-aware trie. The rows of the partition are values in the leaves of the trie,
/// where the key to the row is only stored as the path to reach that leaf; static rows are also treated as a row with
/// `STATIC_CLUSTERING` path; the deletion information is placed in a deletion branch of the trie which starts at the
/// root of the partition. This matches how `TrieMemtable` stores partitions within the larger map, so that
/// `TrieBackedPartition` objects can be created directly from `TrieMemtable` tail tries.
///
/// This object also holds the partition key, as well as some metadata (columns and statistics).
/// Currently, all descendants and instances of this class are immutable (even tail tries from mutable memtables are
/// guaranteed to not change as we use forced copying below the partition level), though this may change in the future.
public class TrieBackedPartition implements Partition
{
    public static final ByteComparable.Version BYTE_COMPARABLE_VERSION = ByteComparable.Version.OSS50;

    /** Leading byte of STATIC_CLUSTERING in BYTE_COMPARABLE_VERSION. */
    public static final int STATIC_CLUSTERING_BYTE = ClusteringPrefix.Kind.STATIC_CLUSTERING.asByteComparableValue(BYTE_COMPARABLE_VERSION);

    /** Pre-made path for STATIC_CLUSTERING, to avoid creating path object when querying static path. */
    public static final ByteComparable STATIC_CLUSTERING_PATH = v -> ByteSource.oneByte(ClusteringPrefix.Kind.STATIC_CLUSTERING.asByteComparableValue(v));

    /// Returns true if the byte-comparable clustering-or-cell path at `pathBytes[offset..offset+length)` starts with
    /// the static clustering marker byte.
    public static boolean isStaticClusteringPath(byte[] pathBytes, int offset, int length)
    {
        return length >= 1 && (pathBytes[offset] & 0xFF) == STATIC_CLUSTERING_BYTE;
    }

    /// Returns true if `pathBytes[offset..offset+length)` is exactly the static clustering path.
    public static boolean isExactStaticClusteringPath(byte[] pathBytes, int offset, int length)
    {
        return length == 1 && (pathBytes[offset] & 0xFF) == STATIC_CLUSTERING_BYTE;
    }
    /** Pre-made path for BOTTOM, to avoid creating path object when iterating rows. */
    public static final ByteComparable BOTTOM_PATH = v -> ByteSource.oneByte(ClusteringPrefix.Kind.INCL_START_BOUND.asByteComparableValue(v));

    /// Interface implemented by partition markers, both the singleton below used for standalone [TrieBackedPartition],
    /// and the marker used in tail tries in `TrieMemtable`s.
    public interface PartitionMarker
    {
        /// Whether complex columns have deletions at their nodes, see [org.apache.cassandra.db.rows.PackedCells].
        default boolean hasColumnDeletions()
        {
            return false;
        }
    }

    /// Singleton partition marker used for standalone [TrieBackedPartition] and [TriePartitionUpdate] objects.
    public static final PartitionMarker PARTITION_MARKER = new PartitionMarker()
    {
        public String toString()
        {
            return "PARTITION_MARKER";
        }
    };

    /// Predicate to identify partition boundaries in tries. This accepts any [PartitionMarker], not just the
    /// [#PARTITION_MARKER] used for standalone trie-backed partitions.
    public static final Predicate<Object> IS_PARTITION_BOUNDARY = TrieBackedPartition::isPartitionBoundary;

    /// Returns true if the given content is a partition marker.
    public static boolean isPartitionBoundary(Object content)
    {
        return content instanceof TrieBackedPartition.PartitionMarker;
    }

    private static final Map<TableMetadata, TableMetadata> withDroppedColumnsCache = new MapMaker().weakKeys().makeMap();

    protected final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
    protected final DecoratedKey partitionKey;
    protected final TableMetadata metadata;
    protected final RegularAndStaticColumns columns;
    protected final EncodingStats stats;
    /// Number of rows in the partition. This will count only the rows that have live data.
    protected final int rowCount;
    protected final int rowCountIncludingStatic;
    protected final DeletionTime partitionLevelDeletion;
    /// Number of tombstone boundary pairs on the row-level or above: partition, range and row tombstones.
    protected final int tombstoneCount;
    protected final DeletionAwareTrie<Object, TrieTombstoneMarker> staticRowTrie;

    public TrieBackedPartition(DecoratedKey partitionKey,
                               RegularAndStaticColumns columns,
                               EncodingStats stats,
                               int rowCountIncludingStatic,
                               int tombstoneCount,
                               DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                               TableMetadata metadata)
    {
        this.partitionKey = partitionKey;
        this.trie = trie;
        this.metadata = metadata;
        this.columns = columns;
        this.stats = stats;
        this.rowCountIncludingStatic = rowCountIncludingStatic;
        if (!columns.statics.isEmpty())
        {
            // Prepare the static row in advance, to be able to answer hasStaticRow quickly.
            // Unlike getRow, staticRow() does not apply any covering deletion to the returned row.
            this.staticRowTrie = trie.tailTrie(STATIC_CLUSTERING_PATH, false);
            // rowCountIncludingStatic includes only live rows; only subtract one for the static row if it has a live part.
            this.rowCount = rowCountIncludingStatic - (staticRowTrie != null && staticRowTrie.get(ByteComparable.EMPTY) != null ? 1 : 0);
        }
        else
        {
            this.staticRowTrie = null;
            this.rowCount = rowCountIncludingStatic;
        }
        this.tombstoneCount = tombstoneCount;
        // A static row may have no live content, only deletions (e.g. a whole complex column deletion).
        this.partitionLevelDeletion = TrieTombstoneMarker.applicableDeletionOrLiveAtRoot(trie);
        assert stats != null;
    }

    /// Constructor for a [TriePartitionUpdate] whose partition deletion and static-row presence are known, which
    /// saves probing the trie for them.
    TrieBackedPartition(DecoratedKey partitionKey,
                        RegularAndStaticColumns columns,
                        EncodingStats stats,
                        int rowCountIncludingStatic,
                        int tombstoneCount,
                        DeletionTime partitionLevelDeletion,
                        boolean hasStaticRow,
                        DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                        TableMetadata metadata)
    {
        this.partitionKey = partitionKey;
        this.trie = trie;
        this.metadata = metadata;
        this.columns = columns;
        this.stats = stats;
        this.rowCountIncludingStatic = rowCountIncludingStatic;
        if (hasStaticRow && !columns.statics.isEmpty())
        {
            this.staticRowTrie = trie.tailTrie(STATIC_CLUSTERING_PATH, false);
            this.rowCount = rowCountIncludingStatic - (staticRowTrie != null && staticRowTrie.get(ByteComparable.EMPTY) != null ? 1 : 0);
        }
        else
        {
            this.staticRowTrie = null;
            this.rowCount = rowCountIncludingStatic;
        }
        this.tombstoneCount = tombstoneCount;
        this.partitionLevelDeletion = partitionLevelDeletion;
        assert stats != null;
    }

    public static TrieBackedPartition fromIterator(UnfilteredRowIterator iterator)
    {
        ContentBuilder builder = build(iterator, false);
        return new TrieBackedPartition(iterator.partitionKey(),
                                       iterator.columns(),
                                       iterator.stats(),
                                       builder.rowCountIncludingStatic(),
                                       builder.tombstoneCount(),
                                       builder.trie(),
                                       iterator.metadata());
    }

    protected static ContentBuilder build(UnfilteredRowIterator iterator, boolean collectDataSize)
    {
        return build(iterator, iterator.metadata(), collectDataSize);
    }

    /// Build the content of the given iterator, keying cells with the column ids of the given version of the table's
    /// metadata, which may be another one than the iterator's.
    protected static ContentBuilder build(UnfilteredRowIterator iterator, TableMetadata metadata, boolean collectDataSize)
    {
        ContentBuilder builder = new ContentBuilder(metadata, iterator.partitionLevelDeletion(), iterator.isReverseOrder(), collectDataSize);

        builder.addStatic(iterator.staticRow());

        while (iterator.hasNext())
            builder.addUnfiltered(iterator.next());

        return builder.complete();
    }

    /// Create a row with the given properties and content, making sure to copy all off-heap data to keep it alive when
    /// the given access mode requires it. The cells are keyed with the column ids of `metadata`. Partitions copied to
    /// the heap, which reads get, report `droppedColumnsSource`, the table's current metadata. Rows are always
    /// materialized when they are copied (see [#materializeRows]).
    public static TrieBackedPartition create(DecoratedKey partitionKey,
                                             RegularAndStaticColumns columnMetadata,
                                             EncodingStats encodingStats,
                                             int rowCountIncludingStatic,
                                             int tombstoneCount,
                                             DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                                             TableMetadata metadata,
                                             TableMetadata droppedColumnsSource,
                                             boolean copyToHeap,
                                             boolean materializeRows)
    {
        return copyToHeap
               ? new WithCopyingToHeap(partitionKey, columnMetadata, encodingStats, rowCountIncludingStatic, tombstoneCount, trie, metadata, droppedColumnsSource)
               : new WithDroppedColumnsSource(partitionKey, columnMetadata, encodingStats, rowCountIncludingStatic, tombstoneCount, trie, metadata, droppedColumnsSource, materializeRows);
    }

    /// Create a partition whose deletion and static-row presence are known, which saves probing the trie for them.
    public static TrieBackedPartition create(DecoratedKey partitionKey,
                                             EncodingStats encodingStats,
                                             int rowCountIncludingStatic,
                                             int tombstoneCount,
                                             DeletionTime partitionLevelDeletion,
                                             boolean hasDeletions,
                                             boolean hasStaticRow,
                                             DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                                             TableMetadata metadata)
    {
        return new TrieBackedPartition(partitionKey, metadata.regularAndStaticColumns(), encodingStats, rowCountIncludingStatic, tombstoneCount,
                                       partitionLevelDeletion, hasStaticRow, trie, metadata)
        {
            @Override
            boolean materializeRows()
            {
                return true;
            }

            @Override
            boolean buildsRowsInOneWalk()
            {
                return !hasDeletions;
            }
        };
    }

    /// Identifies the root of a row in a partition trie: the row's liveness info, or for a row that only has
    /// deletions, its row level marker in the deletion branch. Null for any other position.
    public static Object rowMarker(Object live, TrieTombstoneMarker marker)
    {
        return live instanceof LivenessInfo ? live
                                            : marker != null && marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW) ? marker
                                                                                                                           : null;
    }

    /// Decodes the clustering at `path[start, end)` of a partition trie, as found by [RowWalker].
    public static Clustering<?> clusteringFromPath(ClusteringComparator comparator, byte[] path, int start, int end)
    {
        if (isExactStaticClusteringPath(path, start, end - start))
            return Clustering.STATIC_CLUSTERING;
        if (comparator.size() == 0)
            return Clustering.EMPTY;
        return comparator.clusteringFromByteComparable(ByteBufferAccessor.instance,
                                                       ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, path, start, end - start),
                                                       BYTE_COMPARABLE_VERSION);
    }

    private static Object partitionOrRowMarker(Object live, TrieTombstoneMarker marker)
    {
        return isPartitionBoundary(live) ? live : rowMarker(live, marker);
    }

    /// Walks the rows of a trie that holds one partition (rooted at its partition marker) or several (e.g. the trie of
    /// a memtable or sstable), in order. The rows are those [#rowsIncludingStatic] presents: the static row if it has
    /// any content, and every row with liveness info or a row level deletion marker, including rows that only hold
    /// deletions. Range tombstone bounds are not rows.
    ///
    /// Writers of sstables and index builds use this walk to number the rows of an sstable identically.
    public static abstract class RowWalker
    {
        private DeletionAwareCursor.SwitchableLiveAndDeletionsMergeCursor<Object, TrieTombstoneMarker, Object> cursor;

        /// Called at the start of each partition; `path[0, keyLength)` is its key, empty for a single partition trie.
        protected abstract void onPartition(byte[] path, int keyLength);

        /// Called for each row of the current partition; `path[rowStart, rowEnd)` is its clustering.
        protected abstract void onRow(byte[] path, int rowStart, int rowEnd);

        /// The trie of the row given to [#onRow], without covering deletions, as the row iterators present it.
        protected DeletionAwareTrie<Object, TrieTombstoneMarker> rowTrie()
        {
            return cursor.deletionAwareTail(false);
        }

        public void walk(DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
        {
            try (DeletionAwareCursor.SwitchableLiveAndDeletionsMergeCursor<Object, TrieTombstoneMarker, Object> c =
                     trie.mergedCursorSwitchable(TrieBackedPartition::partitionOrRowMarker, Direction.FORWARD))
            {
                cursor = c;
                TriePathReconstructor path = new TriePathReconstructor();
                int keyLength = 0;
                Object content = BasicCursor.content(c, c.encodedPosition());
                while (true)
                {
                    if (content == null)
                    {
                        content = c.advanceToContent(path);
                        if (content == null)
                            return;
                    }

                    if (isPartitionBoundary(content))
                    {
                        keyLength = path.keyPos;
                        onPartition(path.keyBytes, keyLength);
                        content = null;
                        continue;
                    }

                    onRow(path.keyBytes, keyLength, path.keyPos);
                    long pos = c.skipTo(Cursor.positionForSkippingBranch(c.encodedPosition()));
                    if (Cursor.isExhausted(pos))
                        return;
                    int depth = Cursor.depth(pos);
                    if (depth > 0)
                    {
                        path.resetPathLength(depth - 1);
                        path.addPathByte(Cursor.incomingTransition(pos));
                    }
                    else
                        path.resetPathLength(0);
                    content = BasicCursor.content(c, pos);
                }
            }
            finally
            {
                cursor = null;
            }
        }
    }

    /// Implementation of an iterator over rows. Note that because the legacy containers store deleted rows as [Row]s
    /// with a row deletion time and empty content and present them here, we must also present fully deleted rows
    /// (but not range deletions).
    class RowIterator extends TrieTailsIterator.DeletionAware<Object, TrieTombstoneMarker, Object, Row>
    {
        public RowIterator(DeletionAwareTrie<Object, TrieTombstoneMarker> trie, Direction direction)
        {
            super(trie, direction, TrieBackedPartition::rowMarker, false);
        }

        @Override
        protected Row mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
        {
            return toRow(tailTrie, getClustering(bytes, byteLength));
        }
    }

    private Iterator<Row> rowIterator(DeletionAwareTrie<Object, TrieTombstoneMarker> trie, Direction direction)
    {
        return new RowIterator(trie, direction);
    }

    /// Conversion from row branch to [Row]: a trie-backed view of the row, or with [#materializeRows] a [BTreeRow] built
    /// in one walk of the trie, copied with [#cloner] if it gives one.
    Row toRow(DeletionAwareTrie<Object, TrieTombstoneMarker> rowContent, Clustering<?> clustering)
    {
        if (rowContent == null)
            return null;
        if (!materializeRows())
            return TrieBackedRow.create(metadata, clustering, rowContent);
        return TrieBackedRow.toBTreeRow(metadata, clustering, rowContent, cloner());
    }

    /// Like [#toRow], with only the columns selected. Returns null if nothing of the row is left.
    ///
    /// @param filter what the selection and the dropped columns leave, or null to filter the row after it is built
    private Row toFilteredRow(DeletionAwareTrie<Object, TrieTombstoneMarker> rowContent, Clustering<?> clustering, @Nullable ColumnFilter selection, @Nullable RowBuildingFilter filter)
    {
        if (filter == null || !materializeRows())
            return toRow(rowContent, clustering).filter(selection, droppedColumnsSource());
        Row row = TrieBackedRow.toBTreeRow(metadata, clustering, rowContent, cloner(), filter);
        return row.isEmpty() ? null : row;
    }

    /// Whether rows are presented as [BTreeRow]s rather than views of the trie. A consumer that walks a row more than
    /// once (e.g. a flush, which collects statistics and serializes) then walks the trie only once.
    boolean materializeRows()
    {
        return false;
    }

    /// Whether iterators can build the rows in one walk of the trie, which has no deletion branch then.
    boolean buildsRowsInOneWalk()
    {
        return false;
    }

    /// The cloner materialized rows are copied with, or null to leave their cells referencing the trie's memory.
    HeapCloner cloner()
    {
        return null;
    }

    /// Put the given row in the trie, used by methods to build stand-alone partitions.
    ///
    /// @param mutator    destination trie's mutator
    /// @param comparator for converting key to byte-comparable
    /// @param untypedRow content to put
    /// @return true if the row has live data, i.e. content at its root (liveness info, or the empty liveness marker
    ///         added for rows with cells). Trie-backed partitions only count such rows, see [#rowCount].
    protected static boolean putInTrie(InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator,
                                       TableMetadata metadata,
                                       ClusteringComparator comparator,
                                       Row untypedRow)
    {
        TrieBackedRow row;
        if (untypedRow instanceof TrieBackedRow
            && ((TrieBackedRow) untypedRow).usesColumnIdsOf(metadata)
            && !((TrieBackedRow) untypedRow).hasOnDiskCellOrColumnMarkers())
            row = (TrieBackedRow) untypedRow;
        else
            row = TrieBackedRow.from(metadata, untypedRow);

        ByteComparable comparableClustering = comparator.asByteComparable(row.clustering());

        try
        {
            mutator.apply(row.trie().prefixedBySeparately(comparableClustering, true));
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        // The mutators used with this method do not apply existing deletions to the incoming data, so the root
        // content of the row is now also in the destination trie.
        return row.trie().get(ByteComparable.EMPTY) != null;
    }

    /// Put the given row in the trie, used by methods to build stand-alone partitions where each row is new to the
    /// trie. Rows that are not trie-backed are written directly into the trie.
    ///
    /// @param trie       destination trie
    /// @param mutator    destination trie's mutator, made by [#makeNoConflictMutator]
    /// @param comparator for converting key to byte-comparable
    /// @param row        content to put
    /// @return true if the row has live data, as for [#putInTrie(InMemoryDeletionAwareTrie.Mutator, TableMetadata, ClusteringComparator, Row)]
    protected static boolean putInTrie(InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                                       InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator,
                                       TableMetadata metadata,
                                       ClusteringComparator comparator,
                                       Row row)
    {
        if (row instanceof TrieBackedRow)
            return putInTrie(mutator, metadata, comparator, row);

        try
        {
            return TrieBackedRow.putInPartitionTrie(trie,
                                                    mutator,
                                                    metadata,
                                                    comparator.asByteComparable(row.clustering()),
                                                    row);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
    }

    protected static
    InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker>
    makeNoConflictMutator(InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie)
    {
        return trie.mutator(noConflictInData(),
                            mergeTombstoneRanges(),
                            noIncomingSelfDeletion(),
                            noExistingSelfDeletion(),
                            true,
                            Predicates.alwaysFalse());
    }

    protected static void putRangeDeletionInTrie(InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator,
                                                 ByteComparable start, ByteComparable end,
                                                 DeletionTime deletionTime)
    {
        assert !deletionTime.isLive();
        try
        {
            mutator.delete(RangeTrie.range(start, true,
                                           end, false, // must be false to ensure intersecting intervals can be properly treated
                                           BYTE_COMPARABLE_VERSION,
                                           TrieTombstoneMarker.covering(deletionTime, TrieTombstoneMarker.Kind.RANGE)));
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
    }

    protected static void putRangeDeletionInTrie(InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator,
                                                 ClusteringComparator comparator,
                                                 RangeTombstoneMarker openMarker,
                                                 RangeTombstoneMarker closeMarker)
    {
        DeletionTime deletionTime = openMarker.openDeletionTime(false);
        assert deletionTime.equals(closeMarker.closeDeletionTime(false));
        ByteComparable start = comparator.asByteComparable(openMarker.clustering());
        ByteComparable end = comparator.asByteComparable(closeMarker.clustering());
        putRangeDeletionInTrie(mutator, start, end, deletionTime);
    }

    protected static void putPartitionDeletionInTrie(InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator,
                                                     DeletionTime deletionTime)
    {
        if (deletionTime.isLive())
            return;

        try
        {
            mutator.delete(RangeTrie.branch(ByteComparable.EMPTY,
                                            BYTE_COMPARABLE_VERSION,
                                            TrieTombstoneMarker.covering(deletionTime, TrieTombstoneMarker.Kind.PARTITION)));
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
    }

    protected static void putPartitionMarkerInTrie(InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie)
    {
        try
        {
            trie.putSingleton(ByteComparable.EMPTY, PARTITION_MARKER, noConflictInData());
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
    }


    @Override
    public TableMetadata metadata()
    {
        return metadata;
    }

    @Override
    public DecoratedKey partitionKey()
    {
        return partitionKey;
    }

    @Override
    public DeletionTime partitionLevelDeletion()
    {
        return partitionLevelDeletion;
    }

    @Override
    public RegularAndStaticColumns columns()
    {
        return columns;
    }

    @Override
    public EncodingStats stats()
    {
        return stats;
    }

    /// @inheritDoc
    /// Trie-backed partitions only count rows with live data. If a row only contains a row deletion, or a column-level
    /// deletion with no overriding live cells, it will not be counted in this number. Though this is somewhat wrong,
    /// the uses of the row count do not require the number to be precise, and getting the right count can be expensive.
    @Override
    public int rowCount()
    {
        return rowCount;
    }

    /// Encoded with the types of `metadata()`, which for a memtable partition read after ALTER TYPE ... ADD is the
    /// table's current metadata: the read's values can have the new field, and a value without it encodes the same
    /// with either type.
    public ByteComparable path(ClusteringPrefix<?> clustering)
    {
        return metadata().comparator.asByteComparable(clustering);
    }

    @Override
    public Row staticRow()
    {
        if (staticRowTrie == null)
            return Rows.EMPTY_STATIC_ROW;

        return toRow(staticRowTrie, Clustering.STATIC_CLUSTERING);
    }

    @Override
    public boolean isEmpty()
    {
        // We don't count row that only contain deleted columns in tombstoneCount. To account for these, check if the
        // trie has a deletion branch.
        // However, we may use the fact that we have a tombstone to know that the row is not empty quicker.
        // The counters are updated in place while an update is merged and are not restored when the merge fails and
        // the trie is rolled back, so a sum of zero does not prove that the partition has no rows either. Flush skips
        // empty partitions, so confirm with the trie before reporting one.
        return rowCountIncludingStatic + tombstoneCount == 0 && !trie.hasDeletionBranchAtRoot() && !hasContentBelowRoot();
    }

    /// Whether the trie holds anything (row marker, cell, complex column marker) other than the partition marker.
    private boolean hasContentBelowRoot()
    {
        try (CloseableIterator<Object> contents = trie.contentOnlyTrie().valueIterator())
        {
            while (contents.hasNext())
                if (!isPartitionBoundary(contents.next()))
                    return true;
        }
        return false;
    }

    @Override
    public boolean hasRows()
    {
        return rowCount > 0;
    }

    /// Provides read access to the trie for users that can take advantage of it directly (e.g. `TrieMemtable`).
    public DeletionAwareTrie<Object, TrieTombstoneMarker> trie()
    {
        return trie;
    }

    private DeletionAwareTrie<Object, TrieTombstoneMarker> nonStaticSubtrie()
    {
        // skip static row if present - the static clustering sorts before BOTTOM so that it's never included in
        // any slices (we achieve this by using the byte ByteSource.EXCLUDED for its representation, which is lower
        // than BOTTOM's ByteSource.LT_NEXT_COMPONENT).
        return trie.subtrie(BOTTOM_PATH, null);
    }

    @Override
    public Iterator<Row> rowIterator()
    {
        return rowIterator(nonStaticSubtrie(), Direction.FORWARD);
    }

    /// Iterator over all rows of the partition including the static one.
    public CloseableIterator<Row> rowsIncludingStatic()
    {
        return new RowIterator(trie, Direction.FORWARD);
    }

    @Override
    public Row lastRow()
    {
        try (RowIterator reverseIterator = new RowIterator(nonStaticSubtrie(), Direction.REVERSE))
        {
            return reverseIterator.hasNext() ? reverseIterator.next() : null;
        }
    }

    @Override
    public Row getRow(Clustering<?> clustering)
    {
        // getRow must return range and partition deletion applicable to the row
        return toRow(trie.tailTrie(path(clustering), true), clustering);
    }

    @Override
    public UnfilteredRowIterator unfilteredIterator()
    {
        return new UnfilteredIterator(null, nonStaticSubtrie(), staticRow(null), false);
    }

    private Clustering<?> getClustering(byte[] bytes, int byteLength)
    {
        return metadata.comparator.clusteringFromByteComparable(ByteBufferAccessor.instance,
                                                                ByteComparable.preencoded(BYTE_COMPARABLE_VERSION,
                                                                                          bytes, 0, byteLength),
                                                                BYTE_COMPARABLE_VERSION);
    }

    /// Combine live and deletion branch markers to identify row roots in the trie. Must return non-null when a row
    /// is identified; the actual value is passed on to [UnfilteredIterator#mapContent] below.
    private static Object combineDataAndDeletionForUnfilteredIterator(Object data, TrieTombstoneMarker deletion)
    {
        if (data instanceof LivenessInfo)
            return data; // We don't need to return the deletion marker as it will be included in the tail trie.

        if (deletion != null)
        {
            // There are several ways we can end up here:
            // - The partition deletion starts or ends. This is treated like a range deletion here but thrown away in
            //   mapContent.
            // - A range deletion starts or ends. In this case we don't care about the tail trie as it only contains
            //   the marker we return.
            // - We have a row level marker in the deletion path for a row that has no live data but row, column or cell
            //   deletion. We will return this branch as a deleted row; since we skip the branch, we will also skip the
            //   return path marker.

            if (deletion.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW))
                return LivenessInfo.EMPTY; // Treat this branch as a row.
            else
                return deletion; // Range or partition deletion marker.
        }

        return null;
    }

    /// Source of dropped columns, if they could be different from the metadata in use.
    /// To be overridden by memtable partitions.
    protected TableMetadata droppedColumnsSource()
    {
        return metadata;
    }

    /// The static row with only the columns selected, never null.
    private Row staticRow(@Nullable ColumnFilter selection)
    {
        if (selection != null && selection.fetchedColumns().statics.isEmpty())
            return Rows.EMPTY_STATIC_ROW;

        if (staticRowTrie == null)
            return Rows.EMPTY_STATIC_ROW;

        RowBuildingFilter buildingFilter = mayFilterColumns(selection, droppedColumnsSource())
                                           ? RowBuildingFilter.create(selection, droppedColumnsSource(), metadata.staticColumns())
                                           : null;
        Row row = toFilteredRow(staticRowTrie, Clustering.STATIC_CLUSTERING, selection, buildingFilter);
        return row == null ? Rows.EMPTY_STATIC_ROW : row;
    }

    /// Whether rows can have columns that are not selected or were dropped.
    static boolean mayFilterColumns(ColumnFilter selection, TableMetadata droppedColumnsSource)
    {
        return !droppedColumnsSource.droppedColumns.isEmpty() ||
               selection != null && (!selection.fetchesAllColumns(false) ||
                                     !selection.fetchesAllColumns(true) ||
                                     !selection.allFetchedColumnsAreQueried());
    }

    /// Implementation of [UnfilteredRowIterator] for this partition.
    ///
    /// Looks for row and tombstone markers in the trie and presents each branch as a [TrieBackedRow] or
    /// [RangeTombstoneMarker]. Because the legacy convention is that the static row and partition-level deletion are
    /// given separately by methods of the iterator, they are filtered out from the returned content -- the former by
    /// excluding the static key from the translation of [Slice#ALL], and the latter by excluding covering deletions
    /// in the returned trie and filtering out the non-range sides of all tombstone boundaries.
    class UnfilteredIterator
    extends TrieTailsIterator.DeletionAware<Object, TrieTombstoneMarker, Object, Unfiltered>
    implements UnfilteredRowIterator
    {
        final boolean reversed;
        final ColumnFilter selection;
        final Row staticRow;
        final boolean mayFilterColumns;
        @Nullable
        final RowBuildingFilter buildingFilter;

        protected UnfilteredIterator(ColumnFilter selection, DeletionAwareTrie<Object, TrieTombstoneMarker> trie, Row staticRow, boolean reversed)
        {
            super(trie, Direction.fromBoolean(reversed), TrieBackedPartition::combineDataAndDeletionForUnfilteredIterator, false);
            this.selection = selection;
            this.staticRow = staticRow;
            this.reversed = reversed;
            this.mayFilterColumns = mayFilterColumns(selection, droppedColumnsSource());
            this.buildingFilter = mayFilterColumns ? RowBuildingFilter.create(selection, droppedColumnsSource(), metadata.regularColumns()) : null;
        }

        @Override
        protected Unfiltered mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
        {
            // content is as prepared by combineDataAndDeletionForUnfilteredIterator above.
            if (content instanceof LivenessInfo)
            {
                // Row.
                Clustering<?> clustering = getClustering(bytes, byteLength);
                return mayFilterColumns && tailTrie != null ? toFilteredRow(tailTrie, clustering, selection, buildingFilter) : toRow(tailTrie, clustering);
            }
            else
            {
                // Range or partition deletion marker.
                // The method below will present only range tombstones, identified by their marker kind.
                return ((TrieTombstoneMarker) content).toRangeTombstoneMarker(
                    ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, bytes, 0, byteLength),
                    BYTE_COMPARABLE_VERSION,
                    metadata.comparator);
            }
        }

        @Override
        public DeletionTime partitionLevelDeletion()
        {
            return TrieBackedPartition.this.partitionLevelDeletion;
        }

        @Override
        public EncodingStats stats()
        {
            return stats;
        }

        @Override
        public TableMetadata metadata()
        {
            return TrieBackedPartition.this.metadata();
        }

        @Override
        public boolean isReverseOrder()
        {
            return reversed;
        }

        @Override
        public RegularAndStaticColumns columns()
        {
            return selection != null ? selection.fetchedColumns() : TrieBackedPartition.this.columns;
        }

        @Override
        public DecoratedKey partitionKey()
        {
            return partitionKey;
        }

        @Override
        public Row staticRow()
        {
            return staticRow;
        }

        @Override
        public boolean stopIssuingTombstones()
        {
            stopIssuingDeletions(current -> !current.isRow() || ((Row) current).isEmptyAfterDeletion());
            return true;
        }
    }

    private UnfilteredRowIterator unfilteredIterator(ColumnFilter selection, ByteComparable[] bounds, boolean reversed)
    {
        Row staticRow = staticRow(selection);
        if (bounds.length == 0)
            return UnfilteredRowIterators.noRowsIterator(metadata(), partitionKey, staticRow, partitionLevelDeletion(), reversed);

        return unfilteredIterator(selection, trie.intersect(TrieSet.ranges(BYTE_COMPARABLE_VERSION, bounds)), staticRow, reversed);
    }

    private UnfilteredRowIterator unfilteredIterator(ColumnFilter selection, DeletionAwareTrie<Object, TrieTombstoneMarker> slicedTrie, Row staticRow, boolean reversed)
    {
        return buildsRowsInOneWalk()
               ? new LiveRowIterator(metadata, partitionKey, selection, staticRow, stats, slicedTrie.cursor(Direction.fromBoolean(reversed)))
               : new UnfilteredIterator(selection, slicedTrie, staticRow, reversed);
    }

    @Override
    public UnfilteredRowIterator unfilteredIterator(ColumnFilter selection, Slices slices, boolean reversed)
    {
        if (slices == Slices.ALL && buildsRowsInOneWalk())
            return unfilteredIterator(selection, trie, staticRow(selection), reversed);
        ByteComparable[] bounds = new ByteComparable[slices.size() * 2];
        int index = 0;
        for (Slice slice : slices)
        {
            bounds[index++] = path(slice.start());
            bounds[index++] = path(slice.end());
        }
        return unfilteredIterator(selection, bounds, reversed);
    }

    @Override
    public UnfilteredRowIterator unfilteredIterator(ColumnFilter selection, NavigableSet<Clustering<?>> clusteringsInQueryOrder, boolean reversed)
    {
        ByteComparable[] bounds = new ByteComparable[clusteringsInQueryOrder.size() * 2];
        // Trie intersection requires the boundaries to be given in forward order. Our clusterings are given in query
        // order, which is why we have to reverse them if we are making a reversed iterator.
        int index = reversed ? (clusteringsInQueryOrder.size() - 1) * 2 : 0;
        int indexInc = reversed ? -2 : +2;
        for (Clustering<?> clustering : clusteringsInQueryOrder)
        {
            bounds[index + 0] = path(clustering.asStartBound());
            bounds[index + 1] = path(clustering.asEndBound());
            index += indexInc;
        }
        return unfilteredIterator(selection, bounds, reversed);
    }

    @Override
    public String toString()
    {
        return Partition.toString(this);
    }

    private static class WithDroppedColumnsSource extends TrieBackedPartition
    {
        final TableMetadata droppedColumnsSource;
        final boolean materializeRows;

        public WithDroppedColumnsSource(DecoratedKey partitionKey, RegularAndStaticColumns columns, EncodingStats stats, int rowCountIncludingStatic, int tombstoneCount, DeletionAwareTrie<Object, TrieTombstoneMarker> trie, TableMetadata metadata, TableMetadata droppedColumnsSource, boolean materializeRows)
        {
            super(partitionKey, columns, stats, rowCountIncludingStatic, tombstoneCount, trie, metadata);
            this.droppedColumnsSource = droppedColumnsSource;
            this.materializeRows = materializeRows;
        }

        @Override
        protected TableMetadata droppedColumnsSource()
        {
            return droppedColumnsSource;
        }

        @Override
        boolean materializeRows()
        {
            return materializeRows;
        }
    }

    /// A snapshot of the current [TrieBackedPartition] data, copied on heap when retrieved.
    private static final class WithCopyingToHeap extends WithDroppedColumnsSource
    {
        public WithCopyingToHeap(DecoratedKey partitionKey,
                                 RegularAndStaticColumns columns,
                                 EncodingStats stats,
                                 int rowCountIncludingStatic,
                                 int tombstoneCount,
                                 DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                                 TableMetadata metadata,
                                 TableMetadata droppedColumnsSource)
        {
            super(partitionKey, columns, stats, rowCountIncludingStatic, tombstoneCount, trie, metadata, droppedColumnsSource, true);
        }

        @Override
        public TableMetadata metadata()
        {
            return droppedColumnsSource;
        }

        /// Copies the row to the heap as a `BTreeRow`, built directly from the trie cells. Readers of memtable data
        /// convert rows to `BTreeRow` anyway (e.g. `ImmutableBTreePartition` via `BTreeRow.asBTreeRow`), so this
        /// does the one copy that is needed instead of rebuilding the row as a new on-heap trie.
        @Override
        HeapCloner cloner()
        {
            return HeapCloner.instance;
        }
    }

    /// Resolver for operations with trie-backed partitions. We don't permit any overwrites/merges.
    @SuppressWarnings("rawtypes")
    private static final InMemoryBaseTrie.UpsertTransformer NO_CONFLICT_RESOLVER =
            (existing, update) ->
            {
                if (existing != null)
                    throw new AssertionError("Unique rows expected.");
                return update;
            };

    /// Resolver for data in trie-backed partitions. We don't permit any overwrites/merges.
    @SuppressWarnings("unchecked")
    public static InMemoryBaseTrie.UpsertTransformer<Object, Object> noConflictInData()
    {
        return NO_CONFLICT_RESOLVER;
    }

    /// Tombstone merging resolver. Even though we don't support overwrites, we get requests to add the two sides
    /// of a boundary separately and must join them.
    private static final InMemoryRangeTrie.UpsertTransformerWithoutReturnPath<TrieTombstoneMarker, TrieTombstoneMarker> MERGE_TOMBSTONE_RANGES =
        (existing, update) -> existing != null ? existing.mergeWith(update) : update;

    /// Tombstone merging resolver. Even though we don't support overwrites, we get requests to add the two sides
    /// of a boundary separately and must join them.
    public static InMemoryRangeTrie.UpsertTransformerWithoutReturnPath<TrieTombstoneMarker, TrieTombstoneMarker> mergeTombstoneRanges()
    {
        return MERGE_TOMBSTONE_RANGES;
    }

    private static final InMemoryBaseTrie.UpsertTransformer<Object, TrieTombstoneMarker> IGNORE_UPDATE = (left, right) -> left;

    /// Resolver for applying incoming deletions to existing data in trie-backed partitions. We assume that the data is
    /// not affected by the deletion.
    public static InMemoryBaseTrie.UpsertTransformer<Object, TrieTombstoneMarker> noIncomingSelfDeletion()
    {
        return IGNORE_UPDATE;
    }

    private static final BiFunction<TrieTombstoneMarker, Object, Object> IGNORE_EXISTING = (left, right) -> right;

    /// Resolver for applying existing deletions to incoming data in trie-backed partitions. We assume that the data is
    /// not affected by the deletion.
    public static BiFunction<TrieTombstoneMarker, Object, Object> noExistingSelfDeletion()
    {
        return IGNORE_EXISTING;
    }

    /// The given metadata with the dropped columns that are not columns of the table any more put back as columns, so
    /// that late writes of cells newer than the drop have a column id in a trie memtable. Reads and flushes filter the
    /// dropped columns' data by drop time using the table's current metadata.
    public static TableMetadata withDroppedColumns(TableMetadata metadata)
    {
        for (DroppedColumn dropped : metadata.droppedColumns.values())
        {
            if (metadata.getColumn(dropped.column.name) == null)
                return withDroppedColumnsCache.computeIfAbsent(metadata, TrieBackedPartition::addDroppedColumns);
        }
        return metadata;
    }

    /// The metadata to number the columns of stored or sent data with, which has some of the given columns: the given
    /// metadata, or the one [#withDroppedColumns(TableMetadata)] returns if one of `columns` is a dropped column.
    public static TableMetadata withDroppedColumns(TableMetadata metadata, RegularAndStaticColumns columns)
    {
        if (metadata.droppedColumns.isEmpty())
            return metadata;
        for (ColumnMetadata column : columns)
        {
            if (metadata.getColumn(column.name) == null && metadata.getDroppedColumn(column.name.bytes, column.isStatic()) != null)
                return withDroppedColumns(metadata);
        }
        return metadata;
    }

    private static TableMetadata addDroppedColumns(TableMetadata metadata)
    {
        TableMetadata.Builder builder = null;
        for (DroppedColumn dropped : metadata.droppedColumns.values())
        {
            // re-added, or the name is now used by another column
            if (metadata.getColumn(dropped.column.name) != null)
                continue;
            if (builder == null)
                builder = metadata.unbuild();
            ColumnMetadata column = dropped.column;
            builder.addColumn(new ColumnMetadata(column.ksName, column.cfName, column.name, column.type, ColumnMetadata.NO_POSITION, column.kind, null, false));
        }
        return builder == null ? metadata : builder.build();
    }

    protected static InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> newTrieWithPartitionMarker()
    {
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = TrieBackedRow.newTrie();
        putPartitionMarkerInTrie(trie);
        return trie;
    }

    /// Helper class for constructing tries and deletion info from an iterator.
    public static class ContentBuilder
    {
        final TableMetadata metadata;
        final ClusteringComparator comparator;

        private final InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie;
        private final InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator;

        private final boolean collectDataSize;

        private int rowCountIncludingStatic;
        private int tombstoneCount;
        private long dataSize;
        private boolean hasDeletionOrExpiring;

        private RangeTombstoneMarker openMarker = null;
        private final boolean isReverseOrder;

        public ContentBuilder(TableMetadata metadata, DeletionTime partitionLevelDeletion, boolean isReverseOrder, boolean collectDataSize)
        {
            this.metadata = metadata;
            this.comparator = metadata.comparator;

            this.trie = newTrieWithPartitionMarker();
            this.mutator = makeNoConflictMutator(this.trie);

            this.collectDataSize = collectDataSize;

            rowCountIncludingStatic = 0;
            tombstoneCount = 0;
            dataSize = 0;
            this.isReverseOrder = isReverseOrder;

            if (!partitionLevelDeletion.isLive())
            {
                putPartitionDeletionInTrie(mutator, partitionLevelDeletion);
                ++tombstoneCount;
                hasDeletionOrExpiring = true;
            }
        }

        public ContentBuilder addStatic(Row staticRow)
        {
            if (!staticRow.isEmpty())
                return addRow(staticRow);
            else
                return this;
        }

        public ContentBuilder addRow(Row row)
        {
            // Only count rows with live data, as the memtable and the partition update builder do. The partition
            // constructor relies on this to decide whether to exclude the static row from the row count.
            if (putInTrie(trie, mutator, metadata, comparator, row))
                ++rowCountIncludingStatic;
            if (collectDataSize)
            {
                dataSize += row.dataSize();
                if (!hasDeletionOrExpiring && rowHasDeletionOrExpiring(row))
                    hasDeletionOrExpiring = true;
            }
            if (!row.deletion().isLive())
                ++tombstoneCount;
            return this;
        }

        public ContentBuilder addRangeTombstoneMarker(RangeTombstoneMarker unfiltered)
        {
            hasDeletionOrExpiring = true;
            if (openMarker != null)
            {
                // This will check that unfiltered closes openMarker
                putRangeDeletionInTrie(mutator,
                                       comparator,
                                       isReverseOrder ? unfiltered : openMarker,
                                       isReverseOrder ? openMarker : unfiltered);
                ++tombstoneCount; // we only count one side of a range, to match DeletionInfo.rangeCount
                if (unfiltered.isOpen(isReverseOrder))
                    openMarker = unfiltered;
                else
                    openMarker = null;
            }
            else
            {
                assert unfiltered.isOpen(isReverseOrder);
                openMarker = unfiltered;
            }
            return this;
        }

        public ContentBuilder addUnfiltered(Unfiltered unfiltered)
        {
            if (unfiltered.kind() == Unfiltered.Kind.ROW)
                return addRow((Row) unfiltered);
            else
                return addRangeTombstoneMarker((RangeTombstoneMarker) unfiltered);
        }

        public ContentBuilder complete()
        {
            assert openMarker == null;
            return this;
        }

        public InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie()
        {
            return trie;
        }

        public int rowCountIncludingStatic()
        {
            return rowCountIncludingStatic;
        }

        public int tombstoneCount()
        {
            return tombstoneCount;
        }

        public int dataSize()
        {
            assert collectDataSize;
            return Ints.saturatedCast(dataSize);
        }

        public boolean hasDeletionOrExpiring()
        {
            assert collectDataSize;
            return hasDeletionOrExpiring;
        }

        private static boolean rowHasDeletionOrExpiring(Row row)
        {
            if (!row.deletion().isLive() || row.primaryKeyLivenessInfo().isExpiring())
                return true;
            for (ColumnData cd : row)
            {
                if (cd.column().isSimple())
                {
                    Cell<?> cell = (Cell<?>) cd;
                    if (cell.isTombstone() || cell.isExpiring())
                        return true;
                }
                else
                {
                    ComplexColumnData complex = (ComplexColumnData) cd;
                    if (!complex.complexDeletion().isLive())
                        return true;
                    for (Cell<?> cell : complex)
                    {
                        if (cell.isTombstone() || cell.isExpiring())
                            return true;
                    }
                }
            }
            return false;
        }
    }
}
