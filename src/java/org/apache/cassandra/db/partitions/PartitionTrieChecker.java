/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.Supplier;

import org.agrona.collections.Int2ObjectHashMap;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.marshal.AbstractCompositeType;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/// Checks, for [OnDiskDeletionAwareTrie#validate], that each content item of the trie of a partition is where the trie of a
/// partition update or an sstable can have it, and that the keys the readers of the trie decode do decode, so that they find
/// only what they expect. See [TrieBackedPartition] and [TrieBackedRow] for the layout. The partition marker is at
/// the root, which holds the only deletion branch. A row's liveness is at its clustering. Under it, a simple cell
/// is at the index of one of the header's columns of the row's kind, and a complex column has its marker at its
/// index and its cells below, at their cell paths. In an sstable it can have [PackedCells] there instead, which either
/// have all of its cells or only its deletion, with the cells below. In the deletion branch, a row has a row level marker at its
/// clustering, a complex deletion is at the column's index, and every other marker is at a bound or at the root.
/// The deletion a marker has on its left is the one the marker before it has on its right, so that every deletion
/// opened is closed, and a row leaves the deletion around it as it found it. Point deletions are those of cells, at the
/// keys of the cells. The update's builders do not write them, only compactions of sstables. Content of a header column that
/// this node has as a primary key column, a dropped column whose name such a column has taken since, is left to the rebuild
/// that leaves it out.
public class PartitionTrieChecker implements OnDiskDeletionAwareTrie.ContentChecker<Object, TrieTombstoneMarker>
{
    private final ClusteringComparator comparator;
    private final Int2ObjectHashMap<ColumnMetadata> statics;
    private final Int2ObjectHashMap<ColumnMetadata> regulars;
    private final boolean allowsCellDeletions;
    private final boolean isStrict;

    private boolean hasPartitionMarker;
    /// The key length of the row the walk of the data trie is in, or -1 if it is not in one, and the row's columns
    /// by index.
    private int rowDepth = -1;
    private Int2ObjectHashMap<ColumnMetadata> rowColumns;
    /// The same for the walk of the deletion branch.
    private int deletionRowDepth = -1;
    private Int2ObjectHashMap<ColumnMetadata> deletionRowColumns;
    /// The key length of the complex column marker the walk of the data trie is under, or -1 if none.
    private int complexColumnDepth = -1;
    /// The deletion of that column that is there with the marker.
    private DeletionTime complexColumnDeletion;
    /// The deletion on the right of the last marker of the deletion branch.
    private TrieTombstoneMarker.Covering openDeletion;
    /// The deletions on the left and the right of the row level marker of the row the walk of the deletion branch
    /// is in.
    private TrieTombstoneMarker.Covering rowOuterDeletion;
    private TrieTombstoneMarker.Covering rowDeletion;
    /// The key length at which the column index the last [#column] call read ends.
    private int columnKeyEnd;

    /// The indexes are those the keys have for the columns, in the order of the columns, or negative for one that none has.
    ///
    /// @param allowsCellDeletions whether the deletion branch can have deletions of cells
    /// @param isStrict            whether to refuse also what can be read although no writer writes it: elements that the deletion
    ///                            with their column deletes, packed cells of a column that must have them below it, paths of
    ///                            packed cells that are no values of their type, keys that are not the representation of the
    ///                            values that they are read as, and a liveness of the static row
    public PartitionTrieChecker(ClusteringComparator comparator,
                                Columns statics,
                                int[] staticIndexes,
                                Columns regulars,
                                int[] regularIndexes,
                                boolean allowsCellDeletions,
                                boolean isStrict) throws IOException
    {
        this.comparator = comparator;
        this.statics = byIndex(statics, staticIndexes);
        this.regulars = byIndex(regulars, regularIndexes);
        this.allowsCellDeletions = allowsCellDeletions;
        this.isStrict = isStrict;
    }

    /// Whether every byte-comparable representation of a value of the type is also the one of the value it is read as.
    private static boolean hasExactRepresentation(AbstractType<?> type)
    {
        // Null and empty components are both read as null.
        if (type instanceof TupleType || type instanceof AbstractCompositeType)
            return false;
        for (AbstractType<?> subType : type.subTypes())
        {
            if (!hasExactRepresentation(subType))
                return false;
        }
        return true;
    }

    /// Checks that the `size` components that `key[0, keyLength)` starts with have the byte-comparable representations of the
    /// values they are read as, if their types have only one for each of these.
    private void checkRepresentations(byte[] key, int keyLength, int size, String what) throws IOException
    {
        ByteSource.Peekable decoded = ByteSource.preencoded(key, 0, keyLength);
        ByteSource.Peekable compared = ByteSource.preencoded(key, 0, keyLength);
        for (int i = 0; i < size; i++)
        {
            int index = i;
            int separator = decoded.next();
            compared.next();
            ByteBuffer value = decodeKey(() -> readComponent(index, separator, decoded), what);
            AbstractType<?> type = comparator.subtype(i);
            if (!hasExactRepresentation(type))
            {
                decodeKey(() -> readComponent(index, separator, compared), what);
                continue;
            }
            ByteSource representation = value == null ? null : type.asComparableBytes(value, TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            int expectedSeparator = representation != null ? ByteSource.NEXT_COMPONENT
                                                           : value == null ? ByteSource.NEXT_CLUSTERING_NULL
                                                                           : type.isReversed() ? ByteSource.NEXT_COMPONENT_NULL_REVERSED
                                                                                               : ByteSource.NEXT_COMPONENT_NULL;
            boolean isSame = separator == expectedSeparator;
            if (representation != null)
            {
                for (int expected = representation.next(); isSame && expected != ByteSource.END_OF_STREAM; expected = representation.next())
                    isSame = compared.next() == expected;
            }
            if (!isSame)
                throw otherRepresentation(what);
        }
    }

    private ByteBuffer readComponent(int index, int separator, ByteSource.Peekable bytes)
    {
        return comparator.clusteringComponentFromByteComparable(ByteBufferAccessor.instance, index, separator, bytes, TrieBackedPartition.BYTE_COMPARABLE_VERSION);
    }

    private static IOException otherRepresentation(String what)
    {
        return new IOException("Another representation of a " + what + " than that of its value in a partition's trie");
    }

    /// Checks that the bytes `[start, end)` of `key` are `representation`, which is that of the value they are read as.
    private static void checkRepresentation(byte[] key, int start, int end, ByteComparable representation, String what) throws IOException
    {
        byte[] bytes = decodeKey(() -> ByteSourceInverse.readBytes(representation.asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION)), what);
        if (!Arrays.equals(key, start, end, bytes, 0, bytes.length))
            throw otherRepresentation(what);
    }

    private static Int2ObjectHashMap<ColumnMetadata> byIndex(Columns columns, int[] indexes) throws IOException
    {
        Int2ObjectHashMap<ColumnMetadata> byIndex = new Int2ObjectHashMap<>();
        int i = 0;
        for (ColumnMetadata column : columns)
        {
            int index = indexes[i++];
            if (index >= 0 && byIndex.put(index, column) != null)
                throw new IOException("Two columns of a partition with index " + index);
        }
        return byIndex;
    }

    @Override
    public void content(Object content, byte[] key, int keyLength, int sharedLength) throws IOException
    {
        if (TrieBackedPartition.isPartitionBoundary(content))
        {
            if (keyLength != 0)
                throw new IOException("Partition marker below the root of a partition's trie");
            hasPartitionMarker = true;
            return;
        }
        if (!hasPartitionMarker)
            throw new IOException("Partition's trie without a partition marker at its root");
        if (rowDepth >= 0 && (keyLength <= rowDepth || sharedLength < rowDepth))
            rowDepth = -1;
        if (complexColumnDepth >= 0 && (keyLength <= complexColumnDepth || sharedLength < complexColumnDepth))
            complexColumnDepth = -1;

        if (content instanceof LivenessInfo)
        {
            if (rowDepth >= 0)
                throw new IOException("Row liveness inside a row of a partition");
            rowColumns = rowColumns(key, keyLength);
            rowDepth = keyLength;
            if (isStrict && rowColumns == statics && !((LivenessInfo) content).isEmpty())
                throw new IOException("Static row of a partition with a liveness");
            return;
        }

        boolean isCell = content instanceof CellData;
        if (rowDepth < 0)
            throw new IOException((isCell ? "Cell" : "Complex column") + " outside a row of a partition");
        ColumnMetadata column = column(rowColumns, key, rowDepth, keyLength);
        if (column.isPrimaryKeyColumn())
            return;
        if (!isCell)
        {
            if (!column.isComplex() || columnKeyEnd != keyLength)
                throw new IOException((content instanceof PackedCells ? "Packed cells" : "Complex column marker")
                                      + " away from the key of a complex column, under column " + column.name);
            if (content instanceof PackedCells && ((PackedCells) content).count() > 0)
            {
                checkPackedCells(column, (PackedCells) content);
            }
            else
            {
                complexColumnDepth = keyLength;
                complexColumnDeletion = content instanceof PackedCells ? ((PackedCells) content).deletion() : DeletionTime.LIVE;
            }
        }
        else if (column.isComplex())
        {
            if (complexColumnDepth != columnKeyEnd)
                throw new IOException("Cell of complex column " + column.name + " without its column's marker");
            checkIsNotDeleted(column, ((CellData<?, ?>) content).timestamp(), complexColumnDeletion);
            checkCellPath(column, key, keyLength);
        }
        else if (columnKeyEnd != keyLength)
        {
            throw new IOException("Cell of simple column " + column.name + " below the column's key");
        }
    }

    /// Reads all of `cells`, which fails if the payload is malformed, and checks that they are in the order of their paths.
    private void checkPackedCells(ColumnMetadata column, PackedCells cells) throws IOException
    {
        if (isStrict && !column.hasExactCellPathOrderInTries())
            throw new IOException("Packed cells of column " + column.name + ", whose cells must be below it");
        CellPath previous = null;
        for (PackedCells.Reader cell = cells.reader(); cell.next(); )
        {
            checkIsNotDeleted(column, cell.timestamp, cells.deletion());
            CellPath path = CellPath.create(cell.pathSlice());
            CellPath before = previous;
            if (isStrict)
                decodeKey(() -> { PackedCells.pathType(column).validate(path.get(0)); return null; }, "path of a packed cell");
            if (before != null && decodeKey(() -> column.cellPathComparator().compare(before, path), "path of a packed cell") >= 0)
                throw new IOException("Packed cells of column " + column.name + " out of order");
            previous = path;
        }
    }

    private void checkIsNotDeleted(ColumnMetadata column, long timestamp, DeletionTime deletion) throws IOException
    {
        if (isStrict && !deletion.isLive() && timestamp <= deletion.markedForDeleteAt())
            throw new IOException("Cell of complex column " + column.name + " that the deletion of its column deletes");
    }

    private boolean hasDeletionBranch;

    @Override
    public void deletionBranch(byte[] key, int keyLength) throws IOException
    {
        if (keyLength != 0)
            throw new IOException("Deletion branch below the root of a partition's trie");
        hasDeletionBranch = true;
    }

    boolean hasDeletionBranch()
    {
        return hasDeletionBranch;
    }

    @Override
    public void deletion(TrieTombstoneMarker marker, byte[] key, int keyLength, int sharedLength, boolean onReturnPath) throws IOException
    {
        if (!Objects.equals(marker.leftDeletion(), openDeletion))
            throw new IOException("Deletion marker " + marker + " after the deletion " + openDeletion);
        openDeletion = marker.rightDeletion();
        boolean isCellDeletion = marker.pointDeletion() != null;
        if (isCellDeletion && !(allowsCellDeletions && deletionRowDepth >= 0))
            throw new IOException("Point deletion " + marker + " in a partition's trie");

        if (deletionRowDepth >= 0
            && (keyLength < deletionRowDepth || keyLength == deletionRowDepth && !onReturnPath || sharedLength < deletionRowDepth))
            throw new IOException("Row level marker without one on the return path of its key");

        if (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW))
        {
            if (onReturnPath)
            {
                if (deletionRowDepth != keyLength)
                    throw new IOException("Row level marker on the return path of a key that is not a row's");
                if (!Objects.equals(marker.rightDeletion(), rowOuterDeletion))
                    throw new IOException("Row deletion marker " + marker + " that leaves the deletion " + rowOuterDeletion);
                deletionRowDepth = -1;
            }
            else
            {
                if (deletionRowDepth >= 0)
                    throw new IOException("Row level marker inside a row of a partition");
                TrieTombstoneMarker.Covering right = marker.rightDeletion();
                if (right != null && right.deletionKind() != TrieTombstoneMarker.Kind.ROW && !right.equals(marker.leftDeletion()))
                    throw new IOException("Row level marker " + marker + " that starts a deletion of kind " + right.deletionKind());
                deletionRowColumns = rowColumns(key, keyLength);
                deletionRowDepth = keyLength;
                rowOuterDeletion = marker.leftDeletion();
                rowDeletion = marker.rightDeletion();
            }
            return;
        }

        if (deletionRowDepth >= 0)
        {
            ColumnMetadata column = column(deletionRowColumns, key, deletionRowDepth, keyLength);
            if (column.isPrimaryKeyColumn())
                return;
            if (isCellDeletion && column.isComplex())
                checkCellPath(column, key, keyLength);
            else if (!isCellDeletion && !column.isComplex() || columnKeyEnd != keyLength)
                throw new IOException("Deletion inside a row away from the key of a complex column or a cell, under column " + column.name);
            if (!isRowOrColumnDeletion(marker.leftDeletion()) || !isRowOrColumnDeletion(marker.rightDeletion()))
                throw new IOException("Deletion marker " + marker + " of column " + column.name + " in a row deleted by " + rowDeletion);
            return;
        }

        if (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
            throw new IOException("Column level marker " + marker + " outside a row of a partition");

        // What the update's deletion info makes of the marker, which decodes its key if it bounds a range tombstone.
        ByteSource.Peekable bytes = ByteSource.preencoded(key, 0, keyLength);
        RangeTombstoneMarker rangeMarker = decodeKey(() -> marker.toRangeTombstoneMarker(v -> bytes, TrieBackedPartition.BYTE_COMPARABLE_VERSION, comparator),
                                                     "range tombstone bound");
        if (rangeMarker != null && bytes.peek() != ByteSource.END_OF_STREAM)
            throw new IOException("Range tombstone bound followed by other bytes in a partition's trie");
        if (isStrict && rangeMarker != null)
            checkRepresentations(key, keyLength, rangeMarker.clustering().size(), "range tombstone bound");
        // Outside rows only the partition deletion, at the root, and range tombstones are in force, and a marker below
        // the root is where a range tombstone starts or ends.
        if ((rangeMarker == null) != (keyLength == 0))
            throw new IOException("Deletion marker " + marker + " outside a row, at a key that is neither the root nor a range tombstone bound");
    }

    public void checkComplete() throws IOException
    {
        if (!hasPartitionMarker)
            throw new IOException("Partition's trie without a partition marker at its root");
        if (deletionRowDepth >= 0)
            throw new IOException("Row level marker without one on the return path of its key");
        if (openDeletion != null)
            throw new IOException("Deletion " + openDeletion + " not closed in a partition's trie");
    }

    /// Whether the walk of the deletion branch is in a row.
    protected boolean isInRowOfDeletions()
    {
        return deletionRowDepth >= 0;
    }

    /// Whether a side of a deletion marker of a complex column is the row's own deletion or a column deletion.
    private boolean isRowOrColumnDeletion(TrieTombstoneMarker.Covering side)
    {
        return Objects.equals(side, rowDeletion) || side != null && side.deletionKind() == TrieTombstoneMarker.Kind.COLUMN;
    }

    /// The columns of the row at the given key, which must be a clustering or the static clustering.
    private Int2ObjectHashMap<ColumnMetadata> rowColumns(byte[] key, int keyLength) throws IOException
    {
        ByteSource.Peekable bytes = ByteSource.preencoded(key, 0, keyLength);
        Clustering<?> clustering = decodeKey(() -> comparator.clusteringFromByteComparable(ByteBufferAccessor.instance,
                                                                                           v -> bytes,
                                                                                           TrieBackedPartition.BYTE_COMPARABLE_VERSION),
                                             "clustering");
        if (bytes.peek() != ByteSource.END_OF_STREAM)
            throw new IOException("Clustering followed by other bytes in a partition's trie");
        if (isStrict)
            checkRepresentations(key, keyLength, clustering.size(), "clustering");
        if (clustering == Clustering.STATIC_CLUSTERING)
            return statics;
        if (clustering.size() != comparator.size())
            throw new IOException("Clustering of " + clustering.size() + " components in a partition's trie, of " + comparator.size());
        return regulars;
    }

    /// The column whose index starts at `start` in the key, which is a variable-length unsigned integer
    /// ([ByteSource#variableLengthUnsignedInteger]); sets [#columnKeyEnd] to where it ends.
    private ColumnMetadata column(Int2ObjectHashMap<ColumnMetadata> columns, byte[] key, int start, int keyLength) throws IOException
    {
        if (start >= keyLength)
            throw new IOException("Missing column index in a partition's trie");
        // The leading ones of the first byte count the bytes that follow; an index takes at most four bytes.
        int first = key[start] & 0xFF;
        int extraBytes = Integer.numberOfLeadingZeros(~first & 0xFF) - 24;
        columnKeyEnd = start + 1 + extraBytes;
        if (extraBytes > 3 || columnKeyEnd > keyLength)
            throw new IOException("Invalid column index in a partition's trie");
        int index = first & (0xFF >> (extraBytes + 1));
        for (int i = start + 1; i < columnKeyEnd; ++i)
            index = index << 8 | key[i] & 0xFF;
        // An index written with more bytes than it needs would be another key for the same column.
        if (extraBytes != (31 - Integer.numberOfLeadingZeros(index | 1)) / 7)
            throw new IOException("Column index " + index + " written in " + (1 + extraBytes) + " bytes in a partition's trie");
        ColumnMetadata column = columns.get(index);
        if (column == null)
            throw new IOException("Column index " + index + " in a partition's trie is not one of its header's");
        return column;
    }

    /// The rest of the key after the column index is the cell path, a single component followed by the terminator.
    /// The component is null for an empty value of a type whose empty value has no byte-comparable form, which must
    /// then decode to the empty value.
    private void checkCellPath(ColumnMetadata column, byte[] key, int keyLength) throws IOException
    {
        ByteSource.Peekable bytes = ByteSource.preencoded(key, columnKeyEnd, keyLength - columnKeyEnd);
        if (bytes.peek() != ByteSource.NEXT_COMPONENT && bytes.peek() != ByteSource.NEXT_CLUSTERING_NULL)
            throw new IOException("Cell of complex column " + column.name + " without a cell path");
        CellPath path = decodeKey(() -> TrieBackedRow.cellPath(column, bytes), "cell path");
        if (path.get(0) == null)
            throw new IOException("Null cell path of complex column " + column.name);
        if (bytes.next() != ByteSource.TERMINATOR || bytes.next() != ByteSource.END_OF_STREAM)
            throw new IOException("Cell path of complex column " + column.name + " followed by other bytes");
        if (isStrict && hasExactRepresentation(PackedCells.pathType(column)))
            checkRepresentation(key, columnKeyEnd, keyLength, v -> TrieBackedRow.cellPathKey(column, path, v), "cell path");
    }

    /// The decoders of byte-comparable keys report bytes that do not decode in several ways, some of them assertion
    /// errors whether assertions are enabled or not.
    private static <V> V decodeKey(Supplier<V> decoder, String what) throws IOException
    {
        try
        {
            return decoder.get();
        }
        catch (RuntimeException | AssertionError e)
        {
            throw new IOException("Undecodable " + what + " in a partition's trie", e);
        }
    }
}
