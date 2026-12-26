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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.dynatrace.hash4j.hashing.ByteAccess;
import com.dynatrace.hash4j.hashing.HashStream128;
import com.dynatrace.hash4j.hashing.HashValue128;
import com.dynatrace.hash4j.hashing.Hashing;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Cells;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/// Shared merge resolver, schema-version hashing, and OSS50 path utilities for local and coordinator trie reads.
public final class TrieReadMergeResolver implements DeletionAwareTrie.CollectionMergeResolver<Object, TrieTombstoneMarker>
{
    public static final TrieReadMergeResolver INSTANCE = new TrieReadMergeResolver(Direction.FORWARD);
    private static final TrieReadMergeResolver REVERSE = new TrieReadMergeResolver(Direction.REVERSE);
    public static final int UNMAPPED_COLUMN = -1;

    private static final ByteAccess<ByteBuffer> BB_BE = ByteAccess.forByteBuffer(ByteOrder.BIG_ENDIAN);
    private static final ByteAccess<ByteBuffer> BB_LE = ByteAccess.forByteBuffer(ByteOrder.LITTLE_ENDIAN);
    private static final LoadingCache<TableMetadata, UUID> SCHEMA_VERSION_CACHE =
        Caffeine.newBuilder().weakKeys().build(TrieReadMergeResolver::computeTableSchemaVersion);

    private final Direction direction;

    private TrieReadMergeResolver(Direction direction)
    {
        this.direction = direction;
    }

    /// The resolver for a merge whose rows are walked in the given direction. A marker at the position of a row has
    /// the deletion of the row on the side that comes next in that direction.
    static TrieReadMergeResolver of(Direction direction)
    {
        return direction.isForward() ? INSTANCE : REVERSE;
    }

    @Override
    public Object resolve(Object c1, Object c2)
    {
        return mergeContentPair(c1, c2);
    }

    @Override
    public Object resolve(Collection<Object> contents)
    {
        Object acc = null;
        for (Object c : contents)
            acc = acc == null ? c : mergeContentPair(acc, c);
        return acc;
    }

    @Override
    public TrieTombstoneMarker resolveMarkers(Collection<TrieTombstoneMarker> markers)
    {
        return TrieTombstoneMarker.merge(markers);
    }

    @Override
    public TrieTombstoneMarker resolveMarkers(TrieTombstoneMarker c1, TrieTombstoneMarker c2)
    {
        return c2.mergeWith(c1);
    }

    @Override
    public boolean deletionsAtFixedPoints()
    {
        return true;
    }

    public static Object mergeContentPair(Object existing, Object update)
    {
        if (update instanceof CellData && existing instanceof CellData)
            return Cells.<CellData>reconcile((CellData<?, ?>) existing, (CellData<?, ?>) update);
        if (update instanceof LivenessInfo && existing instanceof LivenessInfo)
            return LivenessInfo.merge((LivenessInfo) existing, (LivenessInfo) update);
        if (update == TrieBackedRow.COMPLEX_COLUMN_MARKER || existing == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            return TrieBackedRow.COMPLEX_COLUMN_MARKER;
        if (TrieBackedPartition.isPartitionBoundary(update) || TrieBackedPartition.isPartitionBoundary(existing))
            return TrieBackedPartition.PARTITION_MARKER;
        throw new AssertionError("Unexpected content during trie read merge: existing=" + existing + ", update=" + update);
    }

    @Nullable
    @Override
    public Object applyMarker(@Nullable TrieTombstoneMarker marker, @Nullable Object content)
    {
        if (content == null || marker == null)
            return content;
        TrieTombstoneMarker.Covering del = direction.isForward() ? marker.applicableToPointForward() : marker.applicableToPointReverse();
        if (del == null)
            return content;
        if (content instanceof CellData)
            return del.deletes((CellData<?, ?>) content) ? null : content;
        if (content instanceof LivenessInfo)
        {
            LivenessInfo info = (LivenessInfo) content;
            return (!info.isEmpty() && del.deletes(info)) ? LivenessInfo.EMPTY : info;
        }
        return content;
    }

    /// Returns a lazy [RangeTrie] view over a partition trie's root deletion branch, or `null` if none exists.
    @Nullable
    public static RangeTrie<TrieTombstoneMarker> partitionDeletionBranch(DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie)
    {
        if (partitionTrie == null || !partitionTrie.hasDeletionBranchAtRoot())
            return null;
        boolean hasBranch;
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> probe = partitionTrie.cursor(Direction.FORWARD))
        {
            long pos = probe.getPositionAndAssertFresh();
            try (RangeCursor<TrieTombstoneMarker> dc = DeletionAwareCursor.deletionBranchCursor(probe, pos))
            {
                hasBranch = dc != null && !Cursor.isExhausted(dc.encodedPosition());
            }
        }
        if (!hasBranch)
            return null;

        return dir -> {
            DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = partitionTrie.cursor(dir);
            try
            {
                long pos = cursor.getPositionAndAssertFresh();
                RangeCursor<TrieTombstoneMarker> dc = DeletionAwareCursor.deletionBranchCursor(cursor, pos);
                if (dc == null)
                {
                    cursor.close();
                    return RangeCursor.empty(dir, TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                }
                return new ClosingParentRangeCursor(dc, cursor);
            }
            catch (Throwable t)
            {
                cursor.close();
                throw t;
            }
        };
    }

    private static final class ClosingParentRangeCursor implements RangeCursor<TrieTombstoneMarker>
    {
        private final RangeCursor<TrieTombstoneMarker> delegate;
        private final DeletionAwareCursor<Object, TrieTombstoneMarker> parent;

        ClosingParentRangeCursor(RangeCursor<TrieTombstoneMarker> delegate, DeletionAwareCursor<Object, TrieTombstoneMarker> parent)
        {
            this.delegate = delegate;
            this.parent = parent;
        }

        @Override
        public TrieTombstoneMarker state()
        {
            return delegate.state();
        }

        @Override
        public RangeCursor<TrieTombstoneMarker> tailCursor(Direction direction)
        {
            return delegate.tailCursor(direction);
        }

        @Override
        public long encodedPosition()
        {
            return delegate.encodedPosition();
        }

        @Override
        public long advance()
        {
            return delegate.advance();
        }

        @Override
        public long advanceMultiple(TransitionsReceiver receiver)
        {
            return delegate.advanceMultiple(receiver);
        }

        @Override
        public long skipTo(long encodedSkipPosition)
        {
            return delegate.skipTo(encodedSkipPosition);
        }

        @Override
        public ByteComparable.Version byteComparableVersion()
        {
            return delegate.byteComparableVersion();
        }

        @Override
        public void close()
        {
            try
            {
                delegate.close();
            }
            finally
            {
                parent.close();
            }
        }
    }

    /// Computes a deterministic per-table schema UUID covering table ID, PK/clustering columns, regular/static columns
    /// and their types/indices, and dropped columns. Cached weakly per [TableMetadata] instance.
    public static UUID tableSchemaVersion(TableMetadata metadata)
    {
        return SCHEMA_VERSION_CACHE.get(metadata);
    }

    private static UUID computeTableSchemaVersion(TableMetadata metadata)
    {
        HashStream128 h = Hashing.xxh3_128().hashStream();
        h.putLong(metadata.id.asUUID().getMostSignificantBits());
        h.putLong(metadata.id.asUUID().getLeastSignificantBits());
        updateColumnsDigest(h, metadata.partitionKeyColumns());
        updateColumnsDigest(h, metadata.clusteringColumns());
        updateColumnsDigest(h, metadata.staticColumns());
        updateColumnsDigest(h, metadata.regularColumns());
        h.putByte((byte) 0xFE);
        if (!metadata.droppedColumns.isEmpty())
        {
            List<DroppedColumn> dropped = new ArrayList<>(metadata.droppedColumns.values());
            dropped.sort((a, b) -> ByteBufferUtil.compareUnsigned(a.column.name.bytes, b.column.name.bytes));
            for (int i = 0; i < dropped.size(); i++)
            {
                DroppedColumn dc = dropped.get(i);
                updateBytes(h, dc.column.name.bytes);
                // The schema tables have it in milliseconds, but the node that dropped the column can have it in microseconds
                // until it restarts. If the column was added again, that decides which of its cells are returned.
                boolean isAddedAgain = metadata.getColumn(dc.column.name) != null;
                h.putLong(isAddedAgain ? dc.droppedTime : TimeUnit.MICROSECONDS.toMillis(dc.droppedTime));
            }
        }
        HashValue128 digest = h.get();
        return new UUID(digest.getMostSignificantBits(), digest.getLeastSignificantBits());
    }

    private static void updateColumnsDigest(HashStream128 h, Iterable<ColumnMetadata> cols)
    {
        h.putByte((byte) 0xFF);
        for (ColumnMetadata col : cols)
        {
            updateBytes(h, col.name.bytes);
            byte[] typeBytes = col.type.toString().getBytes(StandardCharsets.UTF_8);
            h.putInt(typeBytes.length);
            h.putBytes(typeBytes);
        }
    }

    private static void updateBytes(HashStream128 h, ByteBuffer buf)
    {
        int len = buf.remaining();
        h.putInt(len);
        if (len > 0)
            h.putBytes(buf, buf.position(), len, buf.order() == ByteOrder.BIG_ENDIAN ? BB_BE : BB_LE);
    }

    public static ByteComparable[] slicesToBounds(TableMetadata metadata, Slices slices)
    {
        ByteComparable[] bounds = new ByteComparable[slices.size() * 2];
        int idx = 0;
        for (Slice slice : slices)
        {
            bounds[idx++] = metadata.comparator.asByteComparable(slice.start());
            bounds[idx++] = metadata.comparator.asByteComparable(slice.end());
        }
        return bounds;
    }

    public static byte[] toOss50Bytes(ByteComparable bc)
    {
        return ByteSourceInverse.readBytes(bc.asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
    }

    public static byte[] concat(byte[] prefix, byte[] suffix, int suffixLen)
    {
        byte[] out = new byte[prefix.length + suffixLen];
        System.arraycopy(prefix, 0, out, 0, prefix.length);
        System.arraycopy(suffix, 0, out, prefix.length, suffixLen);
        return out;
    }

    public static byte[] concat(byte[] prefix, int prefixLen, byte[] suffix)
    {
        byte[] out = Arrays.copyOf(prefix, prefixLen + suffix.length);
        System.arraycopy(suffix, 0, out, prefixLen, suffix.length);
        return out;
    }

    public static byte[] concat(byte[] a, byte[] b)
    {
        return concat(a, b, b.length);
    }

    public static void advancePath(TriePathReconstructor path, long prevPos, long nextPos)
    {
        int prevDepth = Cursor.depth(prevPos);
        int nextDepth = Cursor.depth(nextPos);
        if (nextDepth <= prevDepth)
        {
            path.keyPos = Math.max(0, nextDepth - 1);
            if (nextDepth > 0)
                path.addPathByte(Cursor.incomingTransition(nextPos));
        }
        else
        {
            path.addPathByte(Cursor.incomingTransition(nextPos));
        }
    }

    /// Moves a forward cursor down along `target` as far as the trie has it, or to the first position after it.
    ///
    /// @param path           the path to the cursor, which becomes that to the new position without the last transition, unless
    ///                       the cursor is exhausted
    /// @param target         the bytes that follow the first `depth` ones of `path`
    /// @param common         how many bytes of `target` are in `path`, which is less than its length. The next byte of
    ///                       `path`, if there is one, is before that of `target`.
    /// @param stopsAtContent whether to stop at a position on the way that can have content
    static long skipAlong(Cursor<?> cursor, TriePathReconstructor path, int depth, byte[] target, int common, boolean stopsAtContent)
    {
        path.resetPathLength(depth + common);
        long wanted = Cursor.encode(depth + common + 1, target[common] & 0xFF, Direction.FORWARD);
        long reached = cursor.skipTo(wanted);
        while (Cursor.compare(reached, wanted) == 0
               && ++common < target.length
               && !(stopsAtContent && (reached & Cursor.MAY_HAVE_CONTENT_BIT) != 0))
        {
            path.addPathByte(target[common - 1] & 0xFF);
            wanted = Cursor.positionForDescentWithByte(reached, target[common] & 0xFF);
            reached = cursor.skipTo(wanted);
        }
        if (!Cursor.isExhausted(reached))
            path.resetPathLength(Math.min(path.keyPos, Math.max(0, Cursor.depth(reached) - 1)));
        return reached;
    }

    /// Splits a multi-partition OSS50 key into its partition key and the within-partition suffix.
    public static SplitKey splitPartitionKey(TableMetadata metadata, byte[] fullKey)
    {
        ByteSource.Peekable peekable = ByteSource.peekable(ByteSource.preencoded(fullKey, 0, fullKey.length));
        CountingByteSource counter = new CountingByteSource(peekable);
        byte[] rawPk = DecoratedKey.keyFromByteSource(counter,
                                                      TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                      metadata.partitioner);
        DecoratedKey dk = metadata.partitioner.decorateKey(ByteBuffer.wrap(rawPk));
        int consumed = counter.consumed;
        byte[] suffix = Arrays.copyOfRange(fullKey, consumed, fullKey.length);
        return new SplitKey(dk, Arrays.copyOf(fullKey, consumed), suffix);
    }

    public static final class SplitKey
    {
        public final DecoratedKey key;
        public final byte[] pkOss50;
        public final byte[] suffix;

        SplitKey(DecoratedKey key, byte[] pkOss50, byte[] suffix)
        {
            this.key = key;
            this.pkOss50 = pkOss50;
            this.suffix = suffix;
        }
    }

    private static final class CountingByteSource implements ByteSource.Peekable
    {
        private final ByteSource.Peekable delegate;
        int consumed;

        CountingByteSource(ByteSource.Peekable delegate)
        {
            this.delegate = delegate;
        }

        @Override
        public int peek()
        {
            return delegate.peek();
        }

        @Override
        public int next()
        {
            int b = delegate.next();
            if (b != END_OF_STREAM)
                consumed++;
            return b;
        }
    }

    /// Builds a source-column-index -> target-column-index map. Returns `null` if every source column maps to the exact
    /// same index in `targetColumns` (identity fast path).
    @Nullable
    public static Int2IntHashMap buildColumnIndexRemap(ByteBuffer[] sourceNames,
                                                       int[] sourceIndexes,
                                                       Columns targetColumns)
    {
        if (haveSameIndexes(sourceNames, sourceIndexes, targetColumns))
            return null;
        Int2IntHashMap map = new Int2IntHashMap(UNMAPPED_COLUMN);
        for (int i = 0; i < sourceNames.length; i++)
        {
            int dstIdx = findColumnIndexByBytes(targetColumns, sourceNames[i]);
            if (dstIdx != UNMAPPED_COLUMN)
                map.put(sourceIndexes[i], dstIdx);
        }
        return map;
    }

    /// Whether each source column, which are in the order of their indexes, has the same index in `targetColumns`.
    private static boolean haveSameIndexes(ByteBuffer[] sourceNames, int[] sourceIndexes, Columns targetColumns)
    {
        int matched = 0;
        int index = 0;
        for (ColumnMetadata column : targetColumns)
        {
            if (matched == sourceNames.length)
                break;
            if (sourceIndexes[matched] == index)
            {
                if (!column.name.bytes.equals(sourceNames[matched]))
                    return false;
                ++matched;
            }
            ++index;
        }
        return matched == sourceNames.length;
    }

    /// Sentinel view token indicating a concurrent memtable write was in flight while capturing the snapshot.
    public static final long UNSTABLE_VIEW_TOKEN = Long.MIN_VALUE;

    /// Computes a view-and-write stability token combining `Tracker.viewGeneration()` with per-partition (or
    /// table-wide for range reads) memtable write epochs so concurrent atomic updates between read rounds trigger retry.
    /// Returns [#UNSTABLE_VIEW_TOKEN] if any relevant shard has an in-flight write.
    public static long computeViewToken(ColumnFamilyStore cfs,
                                        ColumnFamilyStore.ViewFragment view,
                                        @Nullable DecoratedKey singleKey)
    {
        long viewGen = cfs.getTrieViewGeneration();
        long writeEpoch = 0L;
        for (Memtable m : view.memtables)
        {
            if (m instanceof TrieMemtable)
            {
                TrieMemtable tm = (TrieMemtable) m;
                long e = singleKey != null ? tm.partitionWriteEpoch(singleKey) : tm.totalWriteEpoch();
                if (e == TrieMemtable.UNSTABLE_WRITE_EPOCH)
                    return UNSTABLE_VIEW_TOKEN;
                writeEpoch = writeEpoch * 31L + e;
            }
            else
            {
                writeEpoch = writeEpoch * 31L + m.operationCount();
            }
        }
        long token = viewGen ^ (writeEpoch * 0x9E3779B97F4A7C15L);
        return token == UNSTABLE_VIEW_TOKEN ? UNSTABLE_VIEW_TOKEN + 1L : token;
    }

    /// Returns true when `marker` at `pathLen` represents a clustering-level range boundary rather than a nested row,
    /// complex-column, or cell-point deletion marker.
    public static boolean isTrueRangeBoundary(TrieTombstoneMarker marker, int pathLen)
    {
        if (pathLen <= 0 || marker.pointDeletion() != null)
            return false;
        if (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW)
            || marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
            return false;
        TrieTombstoneMarker.Covering left = marker.leftDeletion();
        TrieTombstoneMarker.Covering right = marker.rightDeletion();
        if (left != null && (left.deletionKind() == TrieTombstoneMarker.Kind.ROW
                             || left.deletionKind() == TrieTombstoneMarker.Kind.COLUMN
                             || left.deletionKind() == TrieTombstoneMarker.Kind.CELL))
            return false;
        if (right != null && (right.deletionKind() == TrieTombstoneMarker.Kind.ROW
                              || right.deletionKind() == TrieTombstoneMarker.Kind.COLUMN
                              || right.deletionKind() == TrieTombstoneMarker.Kind.CELL))
            return false;
        return true;
    }

    private static int findColumnIndexByBytes(Columns targetColumns, ByteBuffer nameBytes)
    {
        int idx = 0;
        for (ColumnMetadata col : targetColumns)
        {
            if (Objects.equals(col.name.bytes, nameBytes))
                return idx;
            idx++;
        }
        return UNMAPPED_COLUMN;
    }

    /// Remaps the column-index component of a within-partition cell path (`clustering + colIdx [+ cellPath]`),
    /// returning `null` if the column does not exist in the target schema.
    @Nullable
    public static byte[] remapCellPath(byte[] relPath,
                                       TableMetadata targetMeta,
                                       @Nullable Int2IntHashMap staticMap,
                                       @Nullable Int2IntHashMap regularMap)
    {
        boolean isStatic = TrieBackedPartition.isStaticClusteringPath(relPath, 0, relPath.length);
        Int2IntHashMap map = isStatic ? staticMap : regularMap;
        if (map == null)
            return relPath;

        int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(relPath, relPath.length, targetMeta);
        if (rowEnd <= 0 || rowEnd >= relPath.length)
            return relPath;

        int[] colEnd = new int[1];
        int srcColIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(relPath, rowEnd, relPath.length, colEnd);
        if (srcColIdx < 0 || colEnd[0] <= rowEnd)
            return null;

        int dstColIdx = map.get(srcColIdx);
        if (dstColIdx == UNMAPPED_COLUMN)
            return null;
        if (dstColIdx == srcColIdx)
            return relPath;

        byte[] dstColBytes = ByteSourceInverse.readBytes(TrieBackedRow.encodeUnsignedInt(dstColIdx)
                                                                      .asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
        int tailLen = relPath.length - colEnd[0];
        byte[] out = new byte[rowEnd + dstColBytes.length + tailLen];
        System.arraycopy(relPath, 0, out, 0, rowEnd);
        System.arraycopy(dstColBytes, 0, out, rowEnd, dstColBytes.length);
        if (tailLen > 0)
            System.arraycopy(relPath, colEnd[0], out, rowEnd + dstColBytes.length, tailLen);
        return out;
    }
}
