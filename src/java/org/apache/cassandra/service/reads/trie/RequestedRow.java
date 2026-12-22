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
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// What the sources of a partition have for a read of one row, and of the static row if that is read too. Once all that
/// the read can return is newer than some timestamp, older data and deletions cannot change the result.
///
/// Like the names reads of [SinglePartitionReadCommand], this needs the liveness of the row to know that it exists. Unlike
/// those, it needs all the fetched columns and not only the queried ones, because the cells of the others can also keep a
/// row alive, and are part of the digest.
final class RequestedRow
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

        RowTimestamps(byte[] path, Columns all, Columns fetched, boolean isStatic)
        {
            this.path = path;
            this.isStatic = isStatic;
            this.isFetched = new boolean[all.size()];
            this.cells = new long[isFetched.length];
            Arrays.fill(cells, Long.MIN_VALUE);
            int i = 0;
            for (ColumnMetadata column : all)
                isFetched[i++] = fetched.contains(column);
        }

        void add(TrieSourceCollector.PartitionSource source)
        {
            if (source.mayHaveDeletionBranch())
            {
                try (RangeCursor<TrieTombstoneMarker> cursor = source.trie.deletionBranchAtRoot().cursor(Direction.FORWARD))
                {
                    boolean hasPath = cursor.descendAlong(ByteSource.preencoded(path));
                    TrieTombstoneMarker state = hasPath ? cursor.state() : cursor.precedingState();
                    TrieTombstoneMarker.Covering covering = state != null ? state.applicableToPointForward() : null;
                    if (covering != null)
                        deletion = Math.max(deletion, covering.markedForDeleteAt());
                    // Compacted sstables have the tombstones of cells here.
                    if (hasPath)
                        addCells(cursor, marker -> PartitionDeletions.isCellDeletion(marker) ? marker.pointDeletion().markedForDeleteAt()
                                                                                             : Long.MIN_VALUE);
                }
            }

            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = source.trie.cursor(Direction.FORWARD))
            {
                if (!cursor.descendAlong(ByteSource.preencoded(path)))
                    return;
                Object content = cursor.content();
                if (content instanceof LivenessInfo)
                    liveness = Math.max(liveness, ((LivenessInfo) content).timestamp());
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

        long completeSince()
        {
            long since = isStatic ? Long.MAX_VALUE : liveness;
            for (int i = 0; i < cells.length; i++)
            {
                if (isFetched[i])
                    since = Math.min(since, cells[i]);
            }
            return Math.max(since, deletion);
        }
    }

    private final RowTimestamps row;
    @Nullable
    private final RowTimestamps staticRow;

    private RequestedRow(RowTimestamps row, @Nullable RowTimestamps staticRow)
    {
        this.row = row;
        this.staticRow = staticRow;
    }

    /// Returns null if the command reads something else than one row, or columns whose cells are not all known.
    @Nullable
    static RequestedRow of(SinglePartitionReadCommand command, TableMetadata metadata)
    {
        if (!(command.clusteringIndexFilter() instanceof ClusteringIndexNamesFilter) || metadata.isCounter())
            return null;
        NavigableSet<Clustering<?>> rows = ((ClusteringIndexNamesFilter) command.clusteringIndexFilter()).requestedRows();
        RegularAndStaticColumns fetched = command.columnFilter().fetchedColumns();
        if (rows.size() != 1 || fetched.regulars.hasComplex() || fetched.statics.hasComplex())
            return null;
        byte[] path = TrieReadMergeResolver.toOss50Bytes(metadata.comparator.asByteComparable(rows.first()));
        return new RequestedRow(new RowTimestamps(path, metadata.regularColumns(), fetched.regulars, false),
                                fetched.statics.isEmpty() ? null
                                                          : new RowTimestamps(TrieReadMergeResolver.toOss50Bytes(TrieBackedPartition.STATIC_CLUSTERING_PATH),
                                                                              metadata.staticColumns(), fetched.statics, true));
    }

    void add(TrieSourceCollector.PartitionSource source)
    {
        row.add(source);
        if (staticRow != null)
            staticRow.add(source);
    }

    /// The timestamp such that nothing older matters to the read, or `Long.MIN_VALUE` if older data can matter.
    long completeSince()
    {
        return staticRow == null ? row.completeSince() : Math.min(row.completeSince(), staticRow.completeSince());
    }
}
