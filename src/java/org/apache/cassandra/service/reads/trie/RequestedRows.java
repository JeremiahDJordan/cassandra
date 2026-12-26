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

package org.apache.cassandra.service.reads.trie;

import java.util.Arrays;
import java.util.List;
import java.util.NavigableSet;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// What the sources of a partition have for a read of some of its rows by their clusterings, and of the static row if that
/// is read too. Once all that the read can return is newer than some timestamp, older data and deletions cannot change the
/// result.
///
/// Like the names reads of [SinglePartitionReadCommand], this needs the liveness of each row to know that it exists. Unlike
/// those, it needs all the fetched columns and not only the queried ones if the liveness has expired, because the cells of
/// the others can also keep a row alive, and if the response is compared or merged. The columns are then part of it, or if
/// it is projected, another replica can lack a deletion that is newer than what it has for one of them. Of a collection
/// or UDT, it needs the deletion that replacing it leaves, because it does not know all the elements.
final class RequestedRows
{
    /// The static or regular columns of the table by their index.
    private static final class ReadColumns
    {
        final boolean isStatic;
        final boolean[] isFetched;
        final boolean[] isQueried;
        final boolean[] isComplex;
        /// The position of each fetched column among them.
        final int[] fetchedIndex;
        final int fetchedCount;

        ReadColumns(boolean isStatic, Columns all, ColumnFilter filter)
        {
            this.isStatic = isStatic;
            this.isFetched = new boolean[all.size()];
            this.isQueried = new boolean[all.size()];
            this.isComplex = new boolean[all.size()];
            this.fetchedIndex = new int[all.size()];
            int fetched = 0;
            int i = 0;
            for (ColumnMetadata column : all)
            {
                isFetched[i] = filter.fetches(column);
                if (isFetched[i])
                    fetchedIndex[i] = fetched++;
                isQueried[i] = isFetched[i] && filter.fetchedColumnIsQueried(column);
                isComplex[i++] = column.isComplex();
            }
            this.fetchedCount = fetched;
        }
    }

    /// The newest timestamps of a row.
    private final class RowTimestamps
    {
        final byte[] path;
        final ReadColumns columns;
        /// Of the cell of each simple fetched column, and of the deletion of each complex one, or null if there are none.
        @Nullable
        private long[] columnTimestamps;
        LivenessInfo liveness = LivenessInfo.EMPTY;
        long deletion = Long.MIN_VALUE;
        private long completeSince = Long.MIN_VALUE;

        RowTimestamps(byte[] path, ReadColumns columns)
        {
            this.path = path;
            this.columns = columns;
        }

        private long columnTimestamp(int column)
        {
            return columnTimestamps == null ? Long.MIN_VALUE : columnTimestamps[columns.fetchedIndex[column]];
        }

        private void addColumnTimestamp(int column, long timestamp)
        {
            if (timestamp == Long.MIN_VALUE)
                return;
            if (columnTimestamps == null)
            {
                columnTimestamps = new long[columns.fetchedCount];
                Arrays.fill(columnTimestamps, Long.MIN_VALUE);
            }
            int index = columns.fetchedIndex[column];
            columnTimestamps[index] = Math.max(columnTimestamps[index], timestamp);
        }

        /// Whether the sources have something newer than the timestamp for all of the row. The columns are only examined if the
        /// deletion and the liveness do not tell.
        boolean isNewerThan(long timestamp, List<TrieSourceCollector.PartitionSource> sources)
        {
            if (completeSince <= timestamp)
            {
                examineRows(sources);
                completeSince = Math.max(completeSince, deletion);
                if (completeSince <= timestamp && (columns.isStatic || liveness.timestamp() > timestamp))
                    completeSince(sources);
            }
            return completeSince > timestamp;
        }

        long completeSince(List<TrieSourceCollector.PartitionSource> sources)
        {
            examineRows(sources);
            examineColumns(sources);
            boolean[] isNeeded = needsAllColumns || !liveness.isLive(nowInSec) ? columns.isFetched : columns.isQueried;
            long since = columns.isStatic ? Long.MAX_VALUE : liveness.timestamp();
            for (int i = 0; i < isNeeded.length; i++)
            {
                if (isNeeded[i])
                    since = Math.min(since, columnTimestamp(i));
            }
            completeSince = Math.max(since, deletion);
            return completeSince;
        }

        private void addDeletion(DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
        {
            try (RangeCursor<TrieTombstoneMarker> cursor = trie.deletionBranchAtRoot().cursor(Direction.FORWARD))
            {
                TrieTombstoneMarker state = cursor.descendAlong(ByteSource.preencoded(path)) ? cursor.state() : cursor.precedingState();
                TrieTombstoneMarker.Covering covering = state != null ? state.applicableToPointForward() : null;
                if (covering != null)
                    deletion = Math.max(deletion, covering.markedForDeleteAt());
            }
        }

        private void addDeletionsOfColumns(DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
        {
            try (RangeCursor<TrieTombstoneMarker> cursor = trie.deletionBranchAtRoot().cursor(Direction.FORWARD))
            {
                if (cursor.descendAlong(ByteSource.preencoded(path)))
                    addColumns(cursor);
            }
        }

        /// Adds what is below the row, where the cursor is.
        private void addColumns(Cursor<?> cursor)
        {
            TriePathReconstructor columnPath = new TriePathReconstructor();
            for (byte b : path)
                columnPath.addPathByte(b);
            int[] columnEnd = new int[1];
            long position = cursor.encodedPosition();
            Object content = null;
            while (true)
            {
                long next = content == TrieBackedRow.COMPLEX_COLUMN_MARKER ? cursor.skipTo(Cursor.positionForSkippingBranch(position))
                                                                           : cursor.advanceMultiple(columnPath);
                if (Cursor.isExhausted(next) || Cursor.depth(next) <= path.length)
                    return;
                TrieReadMergeResolver.advancePath(columnPath, position, next);
                position = next;

                content = cursor.content();
                if (content == null)
                    continue;
                int column = TrieSchemaNormalizer.decodeColumnIndexAndEnd(columnPath.keyBytes, path.length, columnPath.keyPos, columnEnd);
                if (column >= 0 && column < columns.isFetched.length && columns.isFetched[column])
                    addColumnTimestamp(column, timestampOf(content, columns.isComplex[column]));
            }
        }

        private long timestampOf(Object content, boolean isComplexColumn)
        {
            if (content instanceof CellData)
                return isComplexColumn ? Long.MIN_VALUE : ((CellData<?, ?>) content).timestamp();
            if (!(content instanceof TrieTombstoneMarker))
                return Long.MIN_VALUE;

            TrieTombstoneMarker marker = (TrieTombstoneMarker) content;
            // Compacted sstables have the tombstones of cells here.
            if (PartitionDeletions.isCellDeletion(marker))
                return isComplexColumn ? Long.MIN_VALUE : marker.pointDeletion().markedForDeleteAt();
            TrieTombstoneMarker.Covering deletion = marker.applicableToPointForward();
            return isComplexColumn && deletion != null && deletion.deletionKind() == TrieTombstoneMarker.Kind.COLUMN
                   ? deletion.markedForDeleteAt()
                   : Long.MIN_VALUE;
        }
    }

    private final TableMetadata metadata;
    private final NavigableSet<Clustering<?>> clusterings;
    private final ColumnFilter columnFilter;
    private final long nowInSec;
    private final boolean needsAllColumns;
    @Nullable
    private byte[][] clusteringPaths;
    /// Created when first needed, with the static row first, which most often has nothing new.
    @Nullable
    private RowTimestamps[] rows;
    /// The number of sources examined for the liveness and deletion of the rows, and for their columns.
    private int examinedForRows;
    private int examinedForColumns;
    /// The rows before this one are known to be newer than the last timestamp asked for.
    private int next;

    RequestedRows(NavigableSet<Clustering<?>> clusterings, ColumnFilter columnFilter, long nowInSec, TableMetadata metadata, boolean needsAllColumns)
    {
        this.metadata = metadata;
        this.clusterings = clusterings;
        this.columnFilter = columnFilter;
        this.nowInSec = nowInSec;
        this.needsAllColumns = needsAllColumns;
    }

    /// Returns null if the command does not read rows by their clusterings, or reads counters.
    @Nullable
    static RequestedRows of(SinglePartitionReadCommand command, TableMetadata metadata, boolean needsAllColumns)
    {
        if (!(command.clusteringIndexFilter() instanceof ClusteringIndexNamesFilter) || metadata.isCounter())
            return null;
        NavigableSet<Clustering<?>> clusterings = ((ClusteringIndexNamesFilter) command.clusteringIndexFilter()).requestedRows();
        return clusterings.isEmpty() ? null : new RequestedRows(clusterings, command.columnFilter(), command.nowInSec(), metadata, needsAllColumns);
    }

    /// The paths of the rows without the static one, or null if the only row is all of the partition.
    @Nullable
    byte[][] paths()
    {
        return metadata.comparator.size() > 0 ? clusteringPaths() : null;
    }

    private byte[][] clusteringPaths()
    {
        if (clusteringPaths == null)
        {
            byte[][] paths = new byte[clusterings.size()][];
            int i = 0;
            for (Clustering<?> clustering : clusterings)
                paths[i++] = TrieReadMergeResolver.toOss50Bytes(metadata.comparator.asByteComparable(clustering));
            clusteringPaths = paths;
        }
        return clusteringPaths;
    }

    /// The paths of [#rows].
    private byte[][] rowPaths()
    {
        if (rows().length == clusterings.size())
            return clusteringPaths();
        byte[][] paths = new byte[rows().length][];
        for (int i = 0; i < paths.length; i++)
            paths[i] = rows()[i].path;
        return paths;
    }

    private void examineRows(List<TrieSourceCollector.PartitionSource> sources)
    {
        for (; examinedForRows < sources.size(); examinedForRows++)
        {
            TrieSourceCollector.PartitionSource source = sources.get(examinedForRows);
            if (source.mayHaveDeletionBranch())
            {
                for (RowTimestamps row : rows())
                    row.addDeletion(source.trie);
            }

            try (BranchCursor<Object> cursor = new BranchCursor<>(source.trie.cursor(Direction.FORWARD), rowPaths()))
            {
                for (int i = cursor.nextBranch(); i >= 0; i = cursor.nextBranch())
                {
                    if (cursor.content() instanceof LivenessInfo)
                        rows()[i].liveness = LivenessInfo.merge(rows()[i].liveness, (LivenessInfo) cursor.content());
                }
            }
        }
    }

    private void examineColumns(List<TrieSourceCollector.PartitionSource> sources)
    {
        for (; examinedForColumns < sources.size(); examinedForColumns++)
        {
            TrieSourceCollector.PartitionSource source = sources.get(examinedForColumns);
            if (source.mayHaveDeletionBranch())
            {
                for (RowTimestamps row : rows())
                    row.addDeletionsOfColumns(source.trie);
            }

            try (BranchCursor<Object> cursor = new BranchCursor<>(source.trie.cursor(Direction.FORWARD), rowPaths()))
            {
                for (int i = cursor.nextBranch(); i >= 0; i = cursor.nextBranch())
                    rows()[i].addColumns(cursor);
            }
        }
    }

    private RowTimestamps[] rows()
    {
        if (rows == null)
        {
            int i = columnFilter.fetchedColumns().statics.isEmpty() ? 0 : 1;
            RowTimestamps[] created = new RowTimestamps[i + clusterings.size()];
            if (i > 0)
                created[0] = new RowTimestamps(TrieReadMergeResolver.toOss50Bytes(TrieBackedPartition.STATIC_CLUSTERING_PATH),
                                               new ReadColumns(true, metadata.staticColumns(), columnFilter));
            ReadColumns regulars = new ReadColumns(false, metadata.regularColumns(), columnFilter);
            for (byte[] path : clusteringPaths())
                created[i++] = new RowTimestamps(path, regulars);
            rows = created;
        }
        return rows;
    }

    /// Whether nothing with the given timestamp or an older one matters to the read, because the sources have something newer
    /// for all of it. If this is asked again, it must be for a timestamp that is not newer, and sources can only be added.
    boolean areNewerThan(long timestamp, List<TrieSourceCollector.PartitionSource> sources)
    {
        if (sources.isEmpty())
            return false;
        while (next < rows().length && rows()[next].isNewerThan(timestamp, sources))
            next++;
        return next == rows().length;
    }

    /// Like [#areNewerThan], with only what was examined before.
    boolean areKnownToBeNewerThan(long timestamp)
    {
        if (rows == null)
            return false;
        while (next < rows.length && rows[next].completeSince > timestamp)
            next++;
        return next == rows.length;
    }

    /// The timestamp such that nothing older matters to the read, or `Long.MIN_VALUE` if older data can matter.
    long completeSince(List<TrieSourceCollector.PartitionSource> sources)
    {
        long completeSince = Long.MAX_VALUE;
        for (RowTimestamps row : rows())
        {
            completeSince = Math.min(completeSince, row.completeSince(sources));
            if (completeSince == Long.MIN_VALUE)
                break;
        }
        return completeSince;
    }
}
