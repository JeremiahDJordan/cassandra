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

package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.base.Predicates;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.ColumnsByIndex;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.PackedCellsBuilder;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.OnDiskNodeWriter;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/// Writes the deletion-aware trie of one partition of a [TrieTableFormat] sstable as its content arrives in ascending
/// order of paths, without holding the partition in memory.
///
/// The live content (rows, complex column markers and cells) is written by a [ForwardOnDiskTrieWriter] as it is given,
/// which keeps only the nodes on the path of the last entry. The deletions of the partition, which make the deletion
/// branch at its root, are collected in memory and written when the partition is finished, followed by its root.
///
/// Deletions of complex columns and their elements are written with the elements as [PackedCells] if the row has live content
/// and the elements are packed. Otherwise there can be any number of them, and they go to the deletion branch, where reads
/// for live data don't come across them. Deleted elements only do so in compactions, like deleted cells of simple columns, as
/// deletion branches with many of them take longer to merge.
final class TrieTablePartitionWriter implements AutoCloseable
{
    private final DataOutputPlus out;
    private final OnDiskTrieWriter.DataSerializer<Object> contentSerializer;
    private final OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker> markerSerializer;
    /// Given the live content as it is added.
    private final LiveSummary.Collector liveSummary;

    private ForwardOnDiskTrieWriter<Object> live;
    @Nullable
    private InMemoryRangeTrie<TrieTombstoneMarker> deletions;
    @Nullable
    private InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> deletionMutator;

    /// Whether deleted elements can go to the deletion branch, and whether any did.
    private boolean movesDeletedElements;
    private boolean hasMovedElements;

    private byte[] pathBuffer = new byte[64];

    private final int maxPackedCellsSize = CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE.getInt();
    /// The table that the paths given are of, and its columns by their index in them.
    private TableMetadata metadata;
    private ColumnsByIndex columns;
    /// Told what is written, unless null.
    @Nullable
    private ContentStats stats;

    /// The path of the last row, and whether that is the static one.
    private byte[] rowPath = new byte[64];
    private int rowLength;
    private boolean isStaticRow;
    /// Whether the last row has had no live content and is not written yet.
    private boolean isRowHeld;
    /// The complex columns of a row that is held.
    private final List<Column> heldColumns = new ArrayList<>();
    /// Whether something of the last row was moved to the deletion branch.
    private boolean hasRowDeletions;
    private int rowCount;

    /// The complex column that elements are added to, or null.
    @Nullable
    private Column column;
    private final Deque<Column> unusedColumns = new ArrayDeque<>();
    private final PackedCellsBuilder onlyDeletion = new PackedCellsBuilder();
    private int columnDeletionCount;
    /// The deletions of the columns in the rows that are added, or null if there are none. Those of rows in the live trie are
    /// taken.
    @Nullable
    private ColumnDeletions columnDeletions;

    /// Collects the statistics of the content of a partition as it is written.
    interface ContentStats
    {
        void addRow(byte[] path, int length, LivenessInfo liveness);

        void addSimpleCell(byte[] path, int length, CellData<?, ?> cell);

        void startColumn(DeletionTime deletion);

        /// Adds an element of the last column, without the size of its path.
        void addElement(CellData<?, ?> cell);

        /// Adds elements of the last column that have the times of their row.
        void addElements(LiveRowCopy cells);

        void addPackedCells(PackedCells cells);
    }

    /// A complex column of the last row.
    private static final class Column
    {
        ColumnMetadata metadata;
        /// The path of the column, and after it that of an element.
        final TriePathReconstructor path = new TriePathReconstructor();
        int length;
        DeletionTime deletion;
        /// The deletion with the elements, until they are above the size limit.
        final PackedCellsBuilder cells = new PackedCellsBuilder();
        /// Whether the elements are written below the column, as they are above the limit or cannot be packed.
        boolean isUnpacked;
        /// Whether the node of the column is written, which has the elements below it.
        boolean isWritten;
        /// Whether the deletion branch has the marker of the column.
        boolean isMarked;

        /// Makes [#path] that of the element with the given serialized path.
        void goToElement(ByteBuffer serializedPath)
        {
            path.resetPathLength(length);
            PackedCells.addTriePath(metadata, serializedPath, path);
        }
    }

    TrieTablePartitionWriter(DataOutputPlus out,
                             OnDiskTrieWriter.DataSerializer<Object> contentSerializer,
                             OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker> markerSerializer,
                             LiveSummary.Collector liveSummary,
                             TableMetadata metadata,
                             ColumnsByIndex columns)
    {
        this.metadata = metadata;
        this.columns = columns;
        this.liveSummary = liveSummary;
        this.out = out;
        this.contentSerializer = contentSerializer;
        this.markerSerializer = markerSerializer;
        this.live = new ForwardOnDiskTrieWriter<>(out, contentSerializer);
    }

    /// Called before the content of a partition is added that a compaction has merged.
    ///
    /// @param stats what to give the statistics of the content to, which was not walked before
    void startCompactedPartition(ContentStats stats)
    {
        this.stats = stats;
        movesDeletedElements = true;
    }

    /// Adds content of a trie. The size of the paths of elements of complex columns is given to the summary here, as it depends
    /// on whether they are packed.
    private void addLiveEntry(byte[] path, int length, Object content) throws IOException
    {
        if (content instanceof CellData && column != null && isPrefix(column.path.keyBytes, column.length, path, length))
        {
            addElement(path, length, (CellData<?, ?>) content);
            return;
        }
        if (content instanceof LivenessInfo)
        {
            startRow(path, length, (LivenessInfo) content);
            return;
        }
        completeColumn();
        addDeletedColumnsBefore(path, length);
        if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
        {
            boolean isDeleted = columnDeletions != null && columnDeletions.hasNext() && columnDeletions.compareTo(path, length) == 0;
            startColumn(path, length, isDeleted ? columnDeletions.take() : DeletionTime.LIVE);
        }
        else
        {
            addSimpleCell(path, length, (CellData<?, ?>) content);
        }
    }

    private static boolean isPrefix(byte[] prefix, int prefixLength, byte[] path, int length)
    {
        return prefixLength < length && Arrays.equals(prefix, 0, prefixLength, path, 0, prefixLength);
    }

    /// Starts a row at `path[0, length)`, which must come after the paths given so far. If it has no `liveness`, it is only
    /// written with its first element that is not moved to the deletion branch or cell of a simple column.
    void startRow(byte[] path, int length, LivenessInfo liveness) throws IOException
    {
        completeRow();
        setRowPath(path, length);
        if (liveness.isEmpty())
            isRowHeld = true;
        else
            writeRow(liveness);
    }

    private void setRowPath(byte[] path, int length)
    {
        if (rowPath.length < length)
            rowPath = new byte[Math.max(length, rowPath.length * 2)];
        System.arraycopy(path, 0, rowPath, 0, length);
        rowLength = length;
        isStaticRow = TrieBackedPartition.isExactStaticClusteringPath(path, 0, length);
        hasRowDeletions = false;
    }

    private void writeRow(LivenessInfo liveness) throws IOException
    {
        if (stats != null)
            stats.addRow(rowPath, rowLength, liveness);
        live.add(rowPath, rowLength, liveness);
        rowCount++;
    }

    /// Writes the last row and the columns of it that are held.
    private void writeHeldRow() throws IOException
    {
        if (!isRowHeld)
            return;
        isRowHeld = false;
        writeRow(LivenessInfo.EMPTY);
        for (Column held : heldColumns)
            writeColumn(held);
        heldColumns.clear();
    }

    /// Completes the last row. What is held of it goes to the deletion branch.
    void completeRow() throws IOException
    {
        completeColumn();
        addDeletedColumnsBefore(null, 0);
        if (!isRowHeld)
            return;
        if (!hasSpaceForDeletions() || heldColumns.isEmpty() && !hasRowDeletions)
        {
            writeHeldRow();
            return;
        }
        isRowHeld = false;
        for (Column held : heldColumns)
        {
            if (!held.deletion.isLive())
            {
                addDeletion(RangeTrie.branch(pathInPartition(held.path.keyBytes, held.length),
                                             TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                             TrieTombstoneMarker.covering(held.deletion, TrieTombstoneMarker.Kind.COLUMN)));
                markRowOfDeletion();
            }
            for (int i = 0; i < held.cells.count(); i++)
            {
                held.goToElement(held.cells.path(i));
                addElementDeletion(held, held.path.keyBytes, held.path.keyPos, held.cells.cell(i));
            }
            unusedColumns.add(held);
        }
        heldColumns.clear();
    }

    /// The number of rows written.
    int rowCount()
    {
        return rowCount;
    }

    /// Adds the columns of the last row that only have a deletion and come before `path[0, length)`, or all if that is null.
    private void addDeletedColumnsBefore(@Nullable byte[] path, int length) throws IOException
    {
        while (columnDeletions != null && columnDeletions.hasNext())
        {
            if (path != null && columnDeletions.compareTo(path, length) >= 0)
                return;
            if (columnDeletions.isBelow(rowPath, rowLength) && rowLength > 0)
            {
                byte[] next = columnDeletions.nextPath();
                startColumn(next, next.length, columnDeletions.take());
                completeColumn();
                continue;
            }
            if (rowLength == 0 || columnDeletions.compareTo(rowPath, rowLength) > 0)
                return;
            columnDeletions.skip();
        }
    }

    /// The number of deletions of columns written with them in this partition.
    int columnDeletionCount()
    {
        return columnDeletionCount;
    }

    /// Adds the cell of a simple column of the last row, which must come after the paths given so far.
    void addSimpleCell(byte[] path, int length, CellData<?, ?> cell) throws IOException
    {
        completeColumn();
        writeHeldRow();
        if (stats != null)
            stats.addSimpleCell(path, length, cell);
        live.addLeaf(path, length, cell);
    }

    /// Starts the complex column at `path[0, length)` in the last row, which must come after the paths given so far. Its elements
    /// are then added in the order of their paths with one of the methods below, and must be newer than `deletion`.
    void startColumn(byte[] path, int length, DeletionTime deletion) throws IOException
    {
        completeColumn();
        int index = (int) ByteSourceInverse.getVariableLengthUnsignedInteger(ByteSource.preencoded(path, rowLength, length - rowLength));
        ColumnMetadata columnMetadata = columns.complex(isStaticRow, index);
        if (columnMetadata == null)
            throw new IllegalStateException("No complex column of " + metadata + " has the index " + index);
        column = unusedColumns.isEmpty() ? new Column() : unusedColumns.poll();
        column.metadata = columnMetadata;
        column.path.resetPathLength(0);
        column.path.addPathBytes(ByteBuffer.wrap(path), 0, length);
        column.length = length;
        column.deletion = deletion;
        // Packed elements have their keys as the type reads them from the trie, which must stand for the same path.
        column.isUnpacked = !columnMetadata.hasExactCellPathOrderInTries();
        column.isWritten = false;
        column.isMarked = false;
        column.cells.clear();
        column.cells.setDeletion(deletion);
    }

    void addElement(PackedCells.Reader cell) throws IOException
    {
        if (!cell.isTombstone || !movesDeletedElements)
            writeHeldRow();
        if (canPack(cell.pathLength, cell.valueLength))
            column.cells.add(cell);
        else
            writeUnpackedElement(cell.pathSlice(), cell.cell());
    }

    /// Adds an element with a serialized path.
    void addElement(ByteBuffer path, CellData<?, ?> cell) throws IOException
    {
        if (!cell.isTombstone() || !movesDeletedElements)
            writeHeldRow();
        if (canPack(path.remaining(), cell.valueSize()))
            column.cells.add(path, cell);
        else
            writeUnpackedElement(path, cell);
    }

    /// Adds an element that is at `path[0, length)` in the trie.
    void addElement(byte[] path, int length, CellData<?, ?> cell) throws IOException
    {
        if (column.isUnpacked)
        {
            writeElement(path, length, cell);
            return;
        }
        ByteSource.Peekable serialized = ByteSource.peekable(ByteSource.preencoded(path, column.length, length - column.length));
        addElement(TrieBackedRow.cellPath(column.metadata, serialized).get(0), cell);
    }

    /// Whether the elements of the column are packed with one more.
    private boolean canPack(int pathLength, int valueLength)
    {
        return !column.isUnpacked && column.cells.sizeWith(pathLength, valueLength) <= maxPackedCellsSize;
    }

    /// Writes an element of a column that is not packed, after the ones that are held.
    private void writeUnpackedElement(ByteBuffer path, CellData<?, ?> cell) throws IOException
    {
        column.isUnpacked = true;
        for (int i = 0; i < column.cells.count(); i++)
        {
            column.goToElement(column.cells.path(i));
            writeElement(column.path.keyBytes, column.path.keyPos, column.cells.cell(i));
        }
        column.cells.clear();
        column.goToElement(path);
        writeElement(column.path.keyBytes, column.path.keyPos, cell);
    }

    /// Writes an element of a column that is not packed.
    private void writeElement(byte[] path, int length, CellData<?, ?> cell) throws IOException
    {
        if (cell.isTombstone() && movesDeletedElements && hasSpaceForDeletions())
        {
            addElementDeletion(column, path, length, cell);
            return;
        }
        writeHeldRow();
        writeNode(column);
        if (stats != null)
            stats.addElement(cell);
        liveSummary.addPathSize(length - column.length, isStaticRow);
        live.addLeaf(path, length, cell);
    }

    /// Whether the elements of the current column are written below it, so that a branch with some of them can be added.
    boolean canAddElements()
    {
        return column != null && column.isUnpacked;
    }

    /// Adds the elements that `cells` copies, which are all those below `path[0, length)` in the trie.
    void addElements(byte[] path, int length, LiveRowCopy cells) throws IOException
    {
        writeHeldRow();
        writeNode(column);
        stats.addElements(cells);
        live.addBranch(path, length, cells);
    }

    /// Writes the node of a column whose elements are below it.
    private void writeNode(Column column) throws IOException
    {
        if (column.isWritten)
            return;
        startWrittenColumn(column.deletion);
        onlyDeletion.clear();
        onlyDeletion.setDeletion(column.deletion);
        live.add(column.path.keyBytes, column.length, onlyDeletion.isEmpty() ? TrieBackedRow.COMPLEX_COLUMN_MARKER : onlyDeletion);
        column.isWritten = true;
    }

    private void startWrittenColumn(DeletionTime deletion)
    {
        if (!deletion.isLive())
            columnDeletionCount++;
        if (stats != null)
            stats.startColumn(deletion);
    }

    /// Completes the last column, if any. The summary is only complete after that.
    void completeColumn() throws IOException
    {
        if (column == null)
            return;
        Column completed = column;
        column = null;
        // elements that are not packed are written, and the node with them if there are any
        boolean hasContent = completed.isUnpacked ? !completed.isWritten && !completed.deletion.isLive() : !completed.cells.isEmpty();
        if (isRowHeld && hasContent)
        {
            heldColumns.add(completed);
            return;
        }
        if (hasContent)
            writeColumn(completed);
        else
            unusedColumns.add(completed);
    }

    /// Writes a complete column that is packed or only has a deletion.
    private void writeColumn(Column completed) throws IOException
    {
        if (completed.isUnpacked)
        {
            writeNode(completed);
        }
        else
        {
            startWrittenColumn(completed.deletion);
            for (int i = 0; stats != null && i < completed.cells.count(); i++)
                stats.addElement(completed.cells.cell(i));
            liveSummary.addPathSize(completed.cells.pathSize(), isStaticRow);
            live.addLeaf(completed.path.keyBytes, completed.length, completed.cells);
        }
        unusedColumns.add(completed);
    }

    /// Adds a complex column at `path[0, length)` with the cells as they were packed in another sstable, which must be live. It
    /// must come after the paths given so far.
    void addPackedCells(byte[] path, int length, PackedCells cells) throws IOException
    {
        completeColumn();
        writeHeldRow();
        if (!cells.deletion().isLive())
            columnDeletionCount++;
        if (stats != null)
            stats.addPackedCells(cells);
        live.addLeaf(path, length, cells);
    }

    /// Adds a row at `path[0, length)`, which must come after the paths given so far, with the cells that `cells` copies.
    void addLiveRow(byte[] path, int length, LivenessInfo liveness, LiveRowCopy cells) throws IOException
    {
        completeRow();
        columnDeletionCount += cells.columnDeletions().size();
        rowCount++;
        setRowPath(path, length);
        liveSummary.addRow(path, length, liveness, cells);
        live.addBranch(path, length, liveness, cells);
    }

    private static ByteComparable pathInPartition(byte[] path, int length)
    {
        return ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, Arrays.copyOf(path, length));
    }

    /// Adds the deletion of the element at `path[0, length)` of a column of the last row to the deletion branch.
    private void addElementDeletion(Column column, byte[] path, int length, CellData<?, ?> cell)
    {
        TrieTombstoneMarker.Covering deletion = TrieTombstoneMarker.covering(cell.timestamp(), cell.localDeletionTime(), TrieTombstoneMarker.Kind.CELL);
        addDeletion(RangeTrie.point(pathInPartition(path, length),
                                    TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                    true,
                                    TrieTombstoneMarker.point(deletion, TrieTombstoneMarker.Kind.CELL)));
        hasMovedElements = true;
        if (!column.isMarked)
            addLevelMarkers(path, column.length, TrieTombstoneMarker.LevelMarker.COLUMN);
        column.isMarked = true;
        markRowOfDeletion();
    }

    private void markRowOfDeletion()
    {
        if (!hasRowDeletions)
            addLevelMarkers(rowPath, rowLength, TrieTombstoneMarker.LevelMarker.ROW);
        hasRowDeletions = true;
    }

    private void addLevelMarkers(byte[] path, int length, TrieTombstoneMarker.LevelMarker marker)
    {
        ByteComparable key = pathInPartition(path, length);
        addDeletion(RangeTrie.point(key, TrieBackedPartition.BYTE_COMPARABLE_VERSION, false, marker));
        addDeletion(RangeTrie.point(key, TrieBackedPartition.BYTE_COMPARABLE_VERSION, true, marker));
    }

    /// Whether more deletions can be moved to the deletion branch, which is built in memory. If not, they are written as live
    /// content.
    private boolean hasSpaceForDeletions()
    {
        return deletions == null || !deletions.reachedAllocatedSizeThreshold();
    }

    /// Whether deleted elements were moved to the deletion branch.
    boolean hasMovedElements()
    {
        return hasMovedElements;
    }

    /// Adds all the content of `trie` under `prefix[0, prefixLength)`, which must come after the paths given so far, and completes
    /// its last row. If it has the root of the partition, that is left out, as it is given to [#finish]. Returns what is left of
    /// the deletion branch, or null if nothing is, without the deletions of columns that are written with the rows.
    ///
    /// @param deletionBranch the deletions of the content, with paths that start at the partition
    /// @param isSummarized   whether to give the content to the summary
    @Nullable
    RangeTrie<TrieTombstoneMarker> addLive(byte[] prefix,
                                           int prefixLength,
                                           Trie<Object> trie,
                                           @Nullable RangeTrie<TrieTombstoneMarker> deletionBranch,
                                           boolean isSummarized) throws IOException
    {
        if (deletionBranch == null)
        {
            addLive(prefix, prefixLength, trie, isSummarized);
            return null;
        }
        try (ColumnDeletions deletionsOfContent = new ColumnDeletions(deletionBranch))
        {
            columnDeletions = deletionsOfContent;
            addLive(prefix, prefixLength, trie, isSummarized);
            columnDeletions = null;
            return deletionsOfContent.remaining(metadata);
        }
    }

    private void addLive(byte[] prefix, int prefixLength, Trie<Object> trie, boolean isSummarized) throws IOException
    {
        if (pathBuffer.length < prefixLength)
            pathBuffer = Arrays.copyOf(pathBuffer, Math.max(prefixLength, pathBuffer.length * 2));
        System.arraycopy(prefix, 0, pathBuffer, 0, prefixLength);
        try (Cursor<Object> cursor = trie.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            Object content = BasicCursor.content(cursor, cursor.getPositionAndAssertFresh());
            while (true)
            {
                if (content != null && prefixLength + path.keyPos > 0)
                {
                    int length = prefixLength + path.keyPos;
                    if (pathBuffer.length < length)
                        pathBuffer = Arrays.copyOf(pathBuffer, Math.max(length, pathBuffer.length * 2));
                    System.arraycopy(path.keyBytes, 0, pathBuffer, prefixLength, path.keyPos);
                    if (isSummarized)
                        liveSummary.add(pathBuffer, length, content);
                    addLiveEntry(pathBuffer, length, content);
                }
                content = cursor.advanceToContent(path);
                if (content == null)
                    break;
            }
        }
        completeRow();
    }

    /// Sets the table and the columns that the paths given from now on are of.
    void setColumns(TableMetadata metadata, ColumnsByIndex columns)
    {
        this.metadata = metadata;
        this.columns = columns;
    }

    /// Adds deletions to the deletion branch of the partition.
    void addDeletion(RangeTrie<TrieTombstoneMarker> deletion)
    {
        try
        {
            deletionMutator().apply(deletion);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new IllegalStateException("The deletions of a partition exceed the space of an in-memory trie", e);
        }
    }

    /// What adds deletions to the deletion branch of the partition.
    InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> deletionMutator()
    {
        if (deletionMutator == null)
        {
            deletions = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            deletionMutator = deletions.mutator(TrieBackedPartition.mergeTombstoneRanges(), Predicates.alwaysFalse());
        }
        return deletionMutator;
    }

    /// The deletions added so far, or null if there are none.
    @Nullable
    RangeTrie<TrieTombstoneMarker> deletions()
    {
        return deletions;
    }

    /// The number of boundaries in the deletions added so far.
    int deletionBoundaryCount()
    {
        if (deletions == null)
            return 0;
        int count = 0;
        try (RangeCursor<TrieTombstoneMarker> cursor = deletions.cursor(Direction.FORWARD))
        {
            long position = cursor.getPositionAndAssertFresh();
            while (!Cursor.isExhausted(position))
            {
                TrieTombstoneMarker marker = BasicCursor.content(cursor, position);
                if (marker != null && marker.isBoundary())
                    ++count;
                position = cursor.advance();
            }
        }
        return count;
    }

    /// Writes the deletion branch, either the deletions added or `deletionBranch` if given, and the root of the
    /// partition with the content `rootContent`. Returns the position of the root and makes the writer ready for the
    /// next partition.
    long finish(Object rootContent, @Nullable RangeTrie<TrieTombstoneMarker> deletionBranch) throws IOException
    {
        completeRow();
        RangeTrie<TrieTombstoneMarker> branch = deletionBranch != null ? deletionBranch : deletions;
        long branchRoot = 0;
        if (branch != null)
        {
            live.completeLastEntry();
            branchRoot = OnDiskTrieWriter.write(branch, markerSerializer, out, OnDiskNodeWriter.Type.IMMEDIATE);
        }
        long root = live.finish(rootContent, branchRoot);
        startPartition();
        return root;
    }

    /// Writes the root of a partition with the content `rootContent` when what is below it was copied to the output. Returns
    /// the position of the root.
    long writeRootOfCopy(Object rootContent) throws IOException
    {
        live.addBranch(pathBuffer, 0, rootContent, o -> {});
        return live.finish();
    }

    /// Drops the partition being written; what was written of it must be truncated by the caller.
    void abort()
    {
        live.close();
        live = new ForwardOnDiskTrieWriter<>(out, contentSerializer);
        startPartition();
    }

    private void startPartition()
    {
        deletions = null;
        deletionMutator = null;
        movesDeletedElements = false;
        hasMovedElements = false;
        stats = null;
        column = null;
        heldColumns.clear();
        isRowHeld = false;
        columnDeletions = null;
        columnDeletionCount = 0;
        rowCount = 0;
        rowLength = 0;
    }

    @Override
    public void close()
    {
        live.close();
    }
}
