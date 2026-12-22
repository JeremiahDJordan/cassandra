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
import java.util.function.ToLongFunction;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// What the sources of a partition have for a read of some of its rows by their clusterings, and of the static row if that
/// is read too. Once all that the read can return is newer than some timestamp, older data and deletions cannot change the
/// result.
///
/// Like the names reads of [SinglePartitionReadCommand], this needs the liveness of each row to know that it exists. Unlike
/// those, it needs all the fetched columns and not only the queried ones, because the cells of the others can also keep a
/// row alive, and are part of the digest.
final class RequestedRows
{
    /// The newest timestamps of a row by the index of the column.
    private static final class RowTimestamps
    {
        final byte[] path;
        final boolean[] isFetched;
        final long[] cells;
        final boolean isStatic;
        long liveness = Long.MIN_VALUE;
        long deletion = Long.MIN_VALUE;
        /// The number of sources examined for the liveness and deletion of the row, and for its cells.
        private int examinedForRow;
        private int examinedForCells;
        private long completeSince = Long.MIN_VALUE;

        RowTimestamps(byte[] path, boolean[] isFetched, boolean isStatic)
        {
            this.path = path;
            this.isStatic = isStatic;
            this.isFetched = isFetched;
            this.cells = new long[isFetched.length];
            Arrays.fill(cells, Long.MIN_VALUE);
        }

        /// Whether the sources have something newer than the timestamp for all of the row. The cells are only examined if the
        /// deletion and the liveness do not tell.
        boolean isNewerThan(long timestamp, List<TrieSourceCollector.PartitionSource> sources)
        {
            if (completeSince <= timestamp)
            {
                examineForRow(sources);
                completeSince = Math.max(completeSince, deletion);
                if (completeSince <= timestamp && (isStatic || liveness > timestamp))
                    completeSince(sources);
            }
            return completeSince > timestamp;
        }

        long completeSince(List<TrieSourceCollector.PartitionSource> sources)
        {
            examineForRow(sources);
            for (; examinedForCells < sources.size(); examinedForCells++)
                addCells(sources.get(examinedForCells));

            long since = isStatic ? Long.MAX_VALUE : liveness;
            for (int i = 0; i < cells.length; i++)
            {
                if (isFetched[i])
                    since = Math.min(since, cells[i]);
            }
            completeSince = Math.max(since, deletion);
            return completeSince;
        }

        private void examineForRow(List<TrieSourceCollector.PartitionSource> sources)
        {
            for (; examinedForRow < sources.size(); examinedForRow++)
            {
                TrieSourceCollector.PartitionSource source = sources.get(examinedForRow);
                if (source.mayHaveDeletionBranch())
                {
                    try (RangeCursor<TrieTombstoneMarker> cursor = source.trie.deletionBranchAtRoot().cursor(Direction.FORWARD))
                    {
                        TrieTombstoneMarker state = cursor.descendAlong(ByteSource.preencoded(path)) ? cursor.state() : cursor.precedingState();
                        TrieTombstoneMarker.Covering covering = state != null ? state.applicableToPointForward() : null;
                        if (covering != null)
                            deletion = Math.max(deletion, covering.markedForDeleteAt());
                    }
                }

                Object content = source.trie.get(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, path));
                if (content instanceof LivenessInfo)
                    liveness = Math.max(liveness, ((LivenessInfo) content).timestamp());
            }
        }

        private void addCells(TrieSourceCollector.PartitionSource source)
        {
            // Compacted sstables have the tombstones of cells here.
            if (source.mayHaveDeletionBranch())
            {
                try (RangeCursor<TrieTombstoneMarker> cursor = source.trie.deletionBranchAtRoot().cursor(Direction.FORWARD))
                {
                    if (cursor.descendAlong(ByteSource.preencoded(path)))
                        addCells(cursor, marker -> PartitionDeletions.isCellDeletion(marker) ? marker.pointDeletion().markedForDeleteAt()
                                                                                             : Long.MIN_VALUE);
                }
            }

            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = source.trie.cursor(Direction.FORWARD))
            {
                if (cursor.descendAlong(ByteSource.preencoded(path)))
                    addCells(cursor, cell -> cell instanceof CellData ? ((CellData<?, ?>) cell).timestamp() : Long.MIN_VALUE);
            }
        }

        /// Adds what is below the row, where the cursor is, with the timestamps that the function gives.
        private <T> void addCells(Cursor<T> cursor, ToLongFunction<T> timestamps)
        {
            TriePathReconstructor cellPath = new TriePathReconstructor();
            for (byte b : path)
                cellPath.addPathByte(b);
            int[] columnEnd = new int[1];
            long position = cursor.encodedPosition();
            while (true)
            {
                long next = cursor.advanceMultiple(cellPath);
                if (Cursor.isExhausted(next) || Cursor.depth(next) <= path.length)
                    return;
                TrieReadMergeResolver.advancePath(cellPath, position, next);
                position = next;

                T content = cursor.content();
                long timestamp = content != null ? timestamps.applyAsLong(content) : Long.MIN_VALUE;
                if (timestamp == Long.MIN_VALUE)
                    continue;
                int column = TrieSchemaNormalizer.decodeColumnIndexAndEnd(cellPath.keyBytes, path.length, cellPath.keyPos, columnEnd);
                if (column >= 0 && column < cells.length)
                    cells[column] = Math.max(cells[column], timestamp);
            }
        }
    }

    private final TableMetadata metadata;
    private final NavigableSet<Clustering<?>> clusterings;
    private final RegularAndStaticColumns fetched;
    /// Created when first needed, with the static row first, which most often has nothing new.
    @Nullable
    private RowTimestamps[] rows;
    /// The rows before this one are known to be newer than the last timestamp asked for.
    private int next;

    private RequestedRows(TableMetadata metadata, NavigableSet<Clustering<?>> clusterings, RegularAndStaticColumns fetched)
    {
        this.metadata = metadata;
        this.clusterings = clusterings;
        this.fetched = fetched;
    }

    /// Returns null if the command does not read rows by their clusterings, or reads columns whose cells are not all known.
    @Nullable
    static RequestedRows of(SinglePartitionReadCommand command, TableMetadata metadata)
    {
        if (!(command.clusteringIndexFilter() instanceof ClusteringIndexNamesFilter) || metadata.isCounter())
            return null;
        NavigableSet<Clustering<?>> clusterings = ((ClusteringIndexNamesFilter) command.clusteringIndexFilter()).requestedRows();
        RegularAndStaticColumns fetched = command.columnFilter().fetchedColumns();
        if (clusterings.isEmpty() || fetched.regulars.hasComplex() || fetched.statics.hasComplex())
            return null;
        return new RequestedRows(metadata, clusterings, fetched);
    }

    private RowTimestamps[] rows()
    {
        if (rows == null)
        {
            int i = fetched.statics.isEmpty() ? 0 : 1;
            RowTimestamps[] created = new RowTimestamps[i + clusterings.size()];
            if (i > 0)
                created[0] = new RowTimestamps(TrieReadMergeResolver.toOss50Bytes(TrieBackedPartition.STATIC_CLUSTERING_PATH),
                                               isFetched(metadata.staticColumns(), fetched.statics), true);
            boolean[] isFetched = isFetched(metadata.regularColumns(), fetched.regulars);
            for (Clustering<?> clustering : clusterings)
                created[i++] = new RowTimestamps(TrieReadMergeResolver.toOss50Bytes(metadata.comparator.asByteComparable(clustering)), isFetched, false);
            rows = created;
        }
        return rows;
    }

    private static boolean[] isFetched(Columns all, Columns fetched)
    {
        boolean[] isFetched = new boolean[all.size()];
        int i = 0;
        for (ColumnMetadata column : all)
            isFetched[i++] = fetched.contains(column);
        return isFetched;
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
