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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import javax.annotation.Nullable;

import com.dynatrace.hash4j.hashing.ByteAccess;
import com.dynatrace.hash4j.hashing.HashStream128;
import com.dynatrace.hash4j.hashing.Hashing;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskRangeTrie;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.UUIDSerializer;
import org.apache.cassandra.utils.memory.BufferPools;
import org.apache.cassandra.utils.vint.VIntCoding;

/// Wire response for `TRIE_READ_REQ` and `TRIE_RANGE_REQ`, carrying either a [TrieDigestResponse] or a
/// [TrieDataResponse] containing canonical `liveTrieBytes` and an `EXACT` or `SUMMARIZED` deletion summary.
public abstract class TrieReadResponse
{
    public static final int FLAG_SINGLE_PARTITION = 1 << 0;
    public static final int FLAG_REVERSED = 1 << 1;
    public static final int FLAG_HAS_MORE_DATA = 1 << 2;
    public static final int FLAG_SUMMARY_IS_EXACT = 1 << 3;
    /// Data responses to SAI `ORDER BY` reads carry one `(score, scoreTimestamp)` pair per CQL result row.
    public static final int FLAG_HAS_ROW_SCORES = 1 << 4;
    public static final int KNOWN_FLAGS_MASK = 0x1F;

    public static final byte OMITTED_CELL_TOMBSTONE = 0;
    public static final byte OMITTED_EXPIRED_CELL = 1;
    public static final byte OMITTED_EXPIRED_LIVENESS = 2;

    public static final int SPAN_FLAG_STATIC_OR_PARTITION = 1 << 0;
    public static final int SPAN_FLAG_HAS_CELL_OR_EXPIRING = 1 << 1;

    private static final byte[] EMPTY_BYTES = new byte[0];

    public static final IVersionedSerializer<TrieReadResponse> serializer = new Serializer();

    public abstract boolean isDigestResponse();

    public abstract TrieSummaryMode summaryMode();

    public abstract boolean hasMoreData();

    public abstract ByteBuffer digest();

    public static final class TrieDigestResponse extends TrieReadResponse
    {
        public final TrieSummaryMode summaryMode;
        public final boolean hasMoreData;
        public final ByteBuffer digest;

        public TrieDigestResponse(TrieSummaryMode summaryMode, boolean hasMoreData, ByteBuffer digest)
        {
            this.summaryMode = summaryMode;
            this.hasMoreData = hasMoreData;
            this.digest = digest;
        }

        @Override
        public boolean isDigestResponse()
        {
            return true;
        }

        @Override
        public TrieSummaryMode summaryMode()
        {
            return summaryMode;
        }

        @Override
        public boolean hasMoreData()
        {
            return hasMoreData;
        }

        @Override
        public ByteBuffer digest()
        {
            return digest.duplicate();
        }
    }

    public static final class TruncatedPartition
    {
        public final ByteBuffer partitionKey;
        public final byte[] lastClusteringPath;

        public TruncatedPartition(ByteBuffer partitionKey, byte[] lastClusteringPath)
        {
            this.partitionKey = partitionKey;
            this.lastClusteringPath = lastClusteringPath;
        }
    }

    public static final class PotentiallyDeletedSpan
    {
        public final byte[] startKey;
        public final byte[] endKey;
        public final long maxDeletionOrExpiringTs;
        public final byte spanFlags;

        public PotentiallyDeletedSpan(byte[] startKey, byte[] endKey, long maxDeletionOrExpiringTs, byte spanFlags)
        {
            this.startKey = startKey;
            this.endKey = endKey;
            this.maxDeletionOrExpiringTs = maxDeletionOrExpiringTs;
            this.spanFlags = spanFlags;
        }

        public boolean coversStaticOrPartition()
        {
            return (spanFlags & SPAN_FLAG_STATIC_OR_PARTITION) != 0;
        }

        public boolean hasCellOrExpiring()
        {
            return (spanFlags & SPAN_FLAG_HAS_CELL_OR_EXPIRING) != 0;
        }
    }

    public static final class OmittedLiveEntry
    {
        public final byte[] keyPath;
        public final byte kind;
        public final long timestamp;
        public final long localDeletionTime;
        public final int ttl;
        @Nullable
        public final ByteBuffer valueBytes;

        public OmittedLiveEntry(byte[] keyPath, byte kind, long timestamp, long localDeletionTime, int ttl, @Nullable ByteBuffer valueBytes)
        {
            this.keyPath = keyPath;
            this.kind = kind;
            this.timestamp = timestamp;
            this.localDeletionTime = localDeletionTime;
            this.ttl = ttl;
            this.valueBytes = valueBytes;
        }

        public static byte[] encodeAll(List<OmittedLiveEntry> entries, EncodingStats stats) throws IOException
        {
            if (entries.isEmpty())
                return EMPTY_BYTES;
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                out.writeUnsignedVInt32(entries.size());
                for (int i = 0; i < entries.size(); i++)
                {
                    OmittedLiveEntry e = entries.get(i);
                    out.writeUnsignedVInt32(e.keyPath.length);
                    out.write(e.keyPath);
                    out.writeByte(e.kind);
                    out.writeUnsignedVInt(e.timestamp - stats.minTimestamp);
                    out.writeUnsignedVInt(e.localDeletionTime - stats.minLocalDeletionTime);
                    if (e.kind == OMITTED_EXPIRED_CELL || e.kind == OMITTED_EXPIRED_LIVENESS)
                        out.writeUnsignedVInt32(e.ttl - stats.minTTL);
                    if (e.kind == OMITTED_EXPIRED_CELL)
                    {
                        ByteBuffer v = e.valueBytes != null ? e.valueBytes : ByteBufferUtil.EMPTY_BYTE_BUFFER;
                        ByteBufferUtil.writeWithVIntLength(v, out);
                    }
                }
                return out.toByteArray();
            }
        }

        public static List<OmittedLiveEntry> decodeAll(byte[] encoded, EncodingStats stats) throws IOException
        {
            if (encoded == null || encoded.length == 0)
                return Collections.emptyList();
            try (DataInputBuffer in = new DataInputBuffer(encoded))
            {
                int count = in.readUnsignedVInt32();
                List<OmittedLiveEntry> list = new ArrayList<>(count);
                for (int i = 0; i < count; i++)
                {
                    int pathLen = in.readUnsignedVInt32();
                    byte[] path = new byte[pathLen];
                    in.readFully(path);
                    byte kind = in.readByte();
                    long ts = in.readUnsignedVInt() + stats.minTimestamp;
                    long ldt = in.readUnsignedVInt() + stats.minLocalDeletionTime;
                    int ttl = 0;
                    if (kind == OMITTED_EXPIRED_CELL || kind == OMITTED_EXPIRED_LIVENESS)
                        ttl = in.readUnsignedVInt32() + stats.minTTL;
                    ByteBuffer val = null;
                    if (kind == OMITTED_EXPIRED_CELL)
                        val = ByteBufferUtil.readWithVIntLength(in);
                    list.add(new OmittedLiveEntry(path, kind, ts, ldt, ttl, val));
                }
                return list;
            }
        }
    }

    public static final class DeletionSummary
    {
        public final TrieSummaryMode mode;
        @Nullable
        public final EncodingStats deletionEncodingStats;
        public final byte[] exactDeletionTrieBytes;
        public final long exactDeletionRootPos;
        public final byte[] exactOmittedLiveEntriesBytes;
        public final List<PotentiallyDeletedSpan> spans;

        private DeletionSummary(TrieSummaryMode mode,
                                @Nullable EncodingStats deletionEncodingStats,
                                byte[] exactDeletionTrieBytes,
                                long exactDeletionRootPos,
                                byte[] exactOmittedLiveEntriesBytes,
                                List<PotentiallyDeletedSpan> spans)
        {
            this.mode = mode;
            this.deletionEncodingStats = deletionEncodingStats;
            this.exactDeletionTrieBytes = exactDeletionTrieBytes;
            this.exactDeletionRootPos = exactDeletionRootPos;
            this.exactOmittedLiveEntriesBytes = exactOmittedLiveEntriesBytes;
            this.spans = spans;
        }

        public static DeletionSummary exact(EncodingStats deletionEncodingStats,
                                            byte[] exactDeletionTrieBytes,
                                            long exactDeletionRootPos,
                                            byte[] exactOmittedLiveEntriesBytes)
        {
            return new DeletionSummary(TrieSummaryMode.EXACT,
                                       deletionEncodingStats,
                                       exactDeletionTrieBytes != null ? exactDeletionTrieBytes : EMPTY_BYTES,
                                       exactDeletionRootPos,
                                       exactOmittedLiveEntriesBytes != null ? exactOmittedLiveEntriesBytes : EMPTY_BYTES,
                                       Collections.emptyList());
        }

        public static DeletionSummary summarized(List<PotentiallyDeletedSpan> spans)
        {
            return new DeletionSummary(TrieSummaryMode.SUMMARIZED,
                                       null,
                                       EMPTY_BYTES,
                                       0L,
                                       EMPTY_BYTES,
                                       spans != null ? spans : Collections.emptyList());
        }
    }

    public static final class TrieDataResponse extends TrieReadResponse
    {
        public final int flags;
        public final UUID tableSchemaVersion;
        public final long viewGeneration;
        public final long truncateGeneration;
        public final int rowCount;
        public final long logicalLiveDataSize;
        @Nullable
        public final ByteBuffer singlePartitionKey;
        @Nullable
        public final ByteBuffer lastPartitionKey;
        @Nullable
        public final byte[] lastClusteringPath;
        public final List<TruncatedPartition> truncatedPartitions;
        public final EncodingStats liveEncodingStats;
        public final ByteBuffer[] staticColumnNames;
        public final int[] staticColumnIndexes;
        public final ByteBuffer[] regularColumnNames;
        public final int[] regularColumnIndexes;
        private static final AtomicReferenceFieldUpdater<TrieDataResponse, ByteBuffer> OWNED_POOL_BUFFER_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(TrieDataResponse.class, ByteBuffer.class, "ownedPoolBuffer");

        private volatile ByteBuffer liveTrieBuffer;
        @Nullable
        private volatile ByteBuffer ownedPoolBuffer;
        public final long liveTrieRootPos;
        public final DeletionSummary deletionSummary;
        /// Exact ordering score of each CQL result row in trie order, set iff [#FLAG_HAS_ROW_SCORES] is set.
        @Nullable
        public final float[] rowScores;
        /// Write timestamp of the cell each entry of [#rowScores] was computed from.
        @Nullable
        public final long[] rowScoreTimestamps;
        private volatile ByteBuffer cachedDigest;

        public TrieDataResponse(int flags,
                                UUID tableSchemaVersion,
                                long viewGeneration,
                                long truncateGeneration,
                                int rowCount,
                                long logicalLiveDataSize,
                                @Nullable ByteBuffer singlePartitionKey,
                                @Nullable ByteBuffer lastPartitionKey,
                                @Nullable byte[] lastClusteringPath,
                                List<TruncatedPartition> truncatedPartitions,
                                EncodingStats liveEncodingStats,
                                ByteBuffer[] staticColumnNames,
                                int[] staticColumnIndexes,
                                ByteBuffer[] regularColumnNames,
                                int[] regularColumnIndexes,
                                byte[] liveTrieBytes,
                                long liveTrieRootPos,
                                DeletionSummary deletionSummary)
        {
            this(flags,
                 tableSchemaVersion,
                 viewGeneration,
                 truncateGeneration,
                 rowCount,
                 logicalLiveDataSize,
                 singlePartitionKey,
                 lastPartitionKey,
                 lastClusteringPath,
                 truncatedPartitions,
                 liveEncodingStats,
                 staticColumnNames,
                 staticColumnIndexes,
                 regularColumnNames,
                 regularColumnIndexes,
                 liveTrieBytes,
                 liveTrieRootPos,
                 deletionSummary,
                 null,
                 null);
        }

        public TrieDataResponse(int flags,
                                UUID tableSchemaVersion,
                                long viewGeneration,
                                long truncateGeneration,
                                int rowCount,
                                long logicalLiveDataSize,
                                @Nullable ByteBuffer singlePartitionKey,
                                @Nullable ByteBuffer lastPartitionKey,
                                @Nullable byte[] lastClusteringPath,
                                List<TruncatedPartition> truncatedPartitions,
                                EncodingStats liveEncodingStats,
                                ByteBuffer[] staticColumnNames,
                                int[] staticColumnIndexes,
                                ByteBuffer[] regularColumnNames,
                                int[] regularColumnIndexes,
                                byte[] liveTrieBytes,
                                long liveTrieRootPos,
                                DeletionSummary deletionSummary,
                                @Nullable float[] rowScores,
                                @Nullable long[] rowScoreTimestamps)
        {
            this(flags,
                 tableSchemaVersion,
                 viewGeneration,
                 truncateGeneration,
                 rowCount,
                 logicalLiveDataSize,
                 singlePartitionKey,
                 lastPartitionKey,
                 lastClusteringPath,
                 truncatedPartitions,
                 liveEncodingStats,
                 staticColumnNames,
                 staticColumnIndexes,
                 regularColumnNames,
                 regularColumnIndexes,
                 liveTrieBytes != null && liveTrieBytes.length > 0 ? ByteBuffer.wrap(liveTrieBytes) : ByteBufferUtil.EMPTY_BYTE_BUFFER,
                 false,
                 liveTrieRootPos,
                 deletionSummary,
                 rowScores,
                 rowScoreTimestamps);
        }

        public TrieDataResponse(int flags,
                                UUID tableSchemaVersion,
                                long viewGeneration,
                                long truncateGeneration,
                                int rowCount,
                                long logicalLiveDataSize,
                                @Nullable ByteBuffer singlePartitionKey,
                                @Nullable ByteBuffer lastPartitionKey,
                                @Nullable byte[] lastClusteringPath,
                                List<TruncatedPartition> truncatedPartitions,
                                EncodingStats liveEncodingStats,
                                ByteBuffer[] staticColumnNames,
                                int[] staticColumnIndexes,
                                ByteBuffer[] regularColumnNames,
                                int[] regularColumnIndexes,
                                @Nullable ByteBuffer liveTrieBuffer,
                                boolean ownsPooledLiveTrieBuffer,
                                long liveTrieRootPos,
                                DeletionSummary deletionSummary)
        {
            this(flags,
                 tableSchemaVersion,
                 viewGeneration,
                 truncateGeneration,
                 rowCount,
                 logicalLiveDataSize,
                 singlePartitionKey,
                 lastPartitionKey,
                 lastClusteringPath,
                 truncatedPartitions,
                 liveEncodingStats,
                 staticColumnNames,
                 staticColumnIndexes,
                 regularColumnNames,
                 regularColumnIndexes,
                 liveTrieBuffer,
                 ownsPooledLiveTrieBuffer,
                 liveTrieRootPos,
                 deletionSummary,
                 null,
                 null);
        }

        public TrieDataResponse(int flags,
                                UUID tableSchemaVersion,
                                long viewGeneration,
                                long truncateGeneration,
                                int rowCount,
                                long logicalLiveDataSize,
                                @Nullable ByteBuffer singlePartitionKey,
                                @Nullable ByteBuffer lastPartitionKey,
                                @Nullable byte[] lastClusteringPath,
                                List<TruncatedPartition> truncatedPartitions,
                                EncodingStats liveEncodingStats,
                                ByteBuffer[] staticColumnNames,
                                int[] staticColumnIndexes,
                                ByteBuffer[] regularColumnNames,
                                int[] regularColumnIndexes,
                                @Nullable ByteBuffer liveTrieBuffer,
                                boolean ownsPooledLiveTrieBuffer,
                                long liveTrieRootPos,
                                DeletionSummary deletionSummary,
                                @Nullable float[] rowScores,
                                @Nullable long[] rowScoreTimestamps)
        {
            assert ((flags & FLAG_HAS_ROW_SCORES) != 0) == (rowScores != null);
            assert (rowScores == null) == (rowScoreTimestamps == null);
            assert rowScores == null || (rowScores.length == rowCount && rowScoreTimestamps.length == rowCount);
            this.flags = flags;
            this.tableSchemaVersion = tableSchemaVersion;
            this.viewGeneration = viewGeneration;
            this.truncateGeneration = truncateGeneration;
            this.rowCount = rowCount;
            this.logicalLiveDataSize = logicalLiveDataSize;
            this.singlePartitionKey = singlePartitionKey;
            this.lastPartitionKey = lastPartitionKey;
            this.lastClusteringPath = lastClusteringPath;
            this.truncatedPartitions = truncatedPartitions != null ? truncatedPartitions : Collections.emptyList();
            this.liveEncodingStats = liveEncodingStats;
            this.staticColumnNames = staticColumnNames;
            this.staticColumnIndexes = staticColumnIndexes;
            this.regularColumnNames = regularColumnNames;
            this.regularColumnIndexes = regularColumnIndexes;
            this.liveTrieBuffer = liveTrieBuffer != null ? liveTrieBuffer : ByteBufferUtil.EMPTY_BYTE_BUFFER;
            this.ownedPoolBuffer = ownsPooledLiveTrieBuffer ? liveTrieBuffer : null;
            this.liveTrieRootPos = liveTrieRootPos;
            this.deletionSummary = deletionSummary;
            this.rowScores = rowScores;
            this.rowScoreTimestamps = rowScoreTimestamps;
        }

        public boolean hasRowScores()
        {
            return (flags & FLAG_HAS_ROW_SCORES) != 0;
        }

        private ByteBuffer requireLiveTrieBuffer()
        {
            ByteBuffer buf = liveTrieBuffer;
            if (buf == null)
                throw new IllegalStateException("TrieDataResponse liveTrieBuffer has already been released or detached");
            return buf;
        }

        public ByteBuffer liveTrieBuffer()
        {
            return requireLiveTrieBuffer().duplicate();
        }

        public int liveTrieLength()
        {
            return requireLiveTrieBuffer().remaining();
        }

        public byte[] liveTrieBytesCopy()
        {
            ByteBuffer buf = requireLiveTrieBuffer();
            int len = buf.remaining();
            if (len == 0)
                return EMPTY_BYTES;
            byte[] out = new byte[len];
            buf.duplicate().get(out);
            return out;
        }

        /// Transfers ownership of the pooled off-heap buffer backing [#liveTrieBuffer()] to the caller, or returns
        /// `null` if this response does not own a pooled buffer. Once detached, [#release()] will not free it and
        /// further reads from this response's live trie buffer are rejected.
        @Nullable
        public ByteBuffer detachOwnedPoolBuffer()
        {
            ByteBuffer owned = OWNED_POOL_BUFFER_UPDATER.getAndSet(this, null);
            if (owned != null)
                liveTrieBuffer = null;
            return owned;
        }

        /// Returns any owned pooled off-heap buffer back to [BufferPools#forNetworking()]. Idempotent.
        public void release()
        {
            ByteBuffer owned = OWNED_POOL_BUFFER_UPDATER.getAndSet(this, null);
            if (owned != null)
            {
                liveTrieBuffer = null;
                BufferPools.forNetworking().put(owned);
            }
        }

        public boolean isSinglePartition()
        {
            return (flags & FLAG_SINGLE_PARTITION) != 0;
        }

        public boolean isReversed()
        {
            return (flags & FLAG_REVERSED) != 0;
        }

        @Override
        public boolean isDigestResponse()
        {
            return false;
        }

        @Override
        public TrieSummaryMode summaryMode()
        {
            return deletionSummary.mode;
        }

        @Override
        public boolean hasMoreData()
        {
            return (flags & FLAG_HAS_MORE_DATA) != 0;
        }

        @Override
        public ByteBuffer digest()
        {
            ByteBuffer d = cachedDigest;
            if (d == null)
            {
                d = computeCanonicalDigest();
                cachedDigest = d;
            }
            return d.duplicate();
        }

        /// Reconstructs a [SerializationHeader] against `metadata` for deserializing [liveTrieBytes].
        public SerializationHeader liveHeaderFor(TableMetadata metadata)
        {
            RegularAndStaticColumns.Builder builder = RegularAndStaticColumns.builder();
            for (int i = 0; i < staticColumnNames.length; i++)
            {
                ColumnMetadata col = metadata.getColumn(staticColumnNames[i]);
                if (col != null && col.isStatic())
                    builder.add(col);
            }
            for (int i = 0; i < regularColumnNames.length; i++)
            {
                ColumnMetadata col = metadata.getColumn(regularColumnNames[i]);
                if (col != null && col.isRegular())
                    builder.add(col);
            }
            return new SerializationHeader(true,
                                           metadata,
                                           builder.build(),
                                           liveEncodingStats);
        }

        /// Computes the canonical XXH3-128 digest: the logical live entries, in key order, with absolute timestamps and
        /// TTLs (see [LiveDigestAccumulator]), then the response metadata and, in `EXACT` mode, the logical deletion
        /// markers and omitted live entries. Nothing in it depends on the encoding of [#liveTrieBuffer()], so replicas
        /// holding the same data in different sstables or memtables give the same digest.
        public ByteBuffer computeCanonicalDigest()
        {
            ByteBuffer buf = requireLiveTrieBuffer();
            LiveDigestAccumulator acc = new LiveDigestAccumulator();
            if (buf.remaining() > 0 && liveTrieRootPos > 0)
                acc.addAll(buf.duplicate(), liveTrieRootPos, liveEncodingStats);
            return acc.finish(tableSchemaVersion,
                              hasMoreData(),
                              rowCount,
                              staticColumnNames,
                              staticColumnIndexes,
                              regularColumnNames,
                              regularColumnIndexes,
                              deletionSummary);
        }

        public TrieDigestResponse toDigestResponse()
        {
            return new TrieDigestResponse(deletionSummary.mode, hasMoreData(), digest());
        }
    }

    /// Digests the live entries of a response in ascending key order using XXH3-128. A replica answering a digest query
    /// feeds them in as its read produces them; [TrieDataResponse#computeCanonicalDigest] decodes them from the
    /// serialized live trie. Each entry contributes its key and kind and, for liveness and cells, the absolute
    /// timestamp, TTL, expiration time (only when expiring) and value.
    public static final class LiveDigestAccumulator
    {
        private static final byte KIND_PARTITION_MARKER = 0;
        private static final byte KIND_COMPLEX_MARKER = 1;
        private static final byte KIND_LIVENESS = 2;
        private static final byte KIND_CELL = 3;

        private static final ByteAccess<ByteBuffer> BB_BE = ByteAccess.forByteBuffer(ByteOrder.BIG_ENDIAN);
        private static final ByteAccess<ByteBuffer> BB_LE = ByteAccess.forByteBuffer(ByteOrder.LITTLE_ENDIAN);

        private final HashStream128 h;

        public LiveDigestAccumulator()
        {
            this.h = Hashing.xxh3_128().hashStream();
        }

        /// Adds the entry with key `prefix || body[0, bodyLength)` (`prefix` may be null) and the given content, which
        /// is one of the objects of a live trie: a partition marker, a complex column marker, a [LivenessInfo] or a
        /// [CellData].
        public void add(@Nullable byte[] prefix, byte[] body, int bodyLength, Object content)
        {
            int prefixLength = prefix == null ? 0 : prefix.length;
            h.putInt(prefixLength + bodyLength);
            if (prefixLength > 0)
                h.putBytes(prefix);
            if (bodyLength > 0)
                h.putBytes(body, 0, bodyLength);

            if (content instanceof CellData)
            {
                CellData<?, ?> cell = (CellData<?, ?>) content;
                updateCellHeader(cell.isTombstone(), cell.timestamp(), cell.ttl(), cell.localDeletionTime());
                putBufferWithLength(h, cell.buffer());
            }
            else if (content instanceof LivenessInfo)
            {
                LivenessInfo info = (LivenessInfo) content;
                updateLiveness(info.isEmpty(), info.timestamp(), info.ttl(), info.localExpirationTime());
            }
            else if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                h.putByte(KIND_COMPLEX_MARKER);
            }
            else if (content == TrieBackedPartition.PARTITION_MARKER)
            {
                h.putByte(KIND_PARTITION_MARKER);
            }
            else
            {
                throw new IllegalArgumentException("Unexpected live trie content: " + content);
            }
        }

        /// Adds the entries of the serialized live trie `trieBuffer`, whose content is encoded against `stats`.
        void addAll(ByteBuffer trieBuffer, long rootPos, EncodingStats stats)
        {
            Decoder decoder = new Decoder(stats);
            OnDiskTrie<Decoder> trie = OnDiskTrie.open(trieBuffer,
                                                       decoder,
                                                       TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                       false,
                                                       rootPos);
            try (Cursor<Decoder> cursor = trie.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                while (true)
                {
                    if (BasicCursor.content(cursor, pos) != null)
                    {
                        h.putInt(path.keyPos);
                        if (path.keyPos > 0)
                            h.putBytes(path.keyBytes, 0, path.keyPos);
                        decoder.update(this);
                    }
                    long next = cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    TrieReadMergeResolver.advancePath(path, pos, next);
                    pos = next;
                }
            }
        }

        private void updateLiveness(boolean isEmpty, long timestamp, int ttl, long localExpirationTime)
        {
            h.putByte(KIND_LIVENESS);
            h.putByte((byte) (isEmpty ? 1 : 0));
            if (isEmpty)
                return;
            h.putLong(timestamp);
            h.putInt(ttl);
            if (ttl != LivenessInfo.NO_TTL)
                h.putLong(localExpirationTime);
        }

        private void updateCellHeader(boolean isTombstone, long timestamp, int ttl, long localDeletionTime)
        {
            h.putByte(KIND_CELL);
            h.putByte((byte) (isTombstone ? 1 : 0));
            h.putLong(timestamp);
            h.putInt(ttl);
            // A tombstone's localDeletionTime is left out, as in DeletionTime.digest.
            if (!isTombstone && ttl != CellData.NO_TTL)
                h.putLong(localDeletionTime);
        }

        /// Completes the digest with the response metadata and deletion summary. The accumulator cannot be used after.
        public ByteBuffer finish(UUID tableSchemaVersion,
                                 boolean hasMoreData,
                                 int rowCount,
                                 ByteBuffer[] staticColumnNames,
                                 int[] staticColumnIndexes,
                                 ByteBuffer[] regularColumnNames,
                                 int[] regularColumnIndexes,
                                 DeletionSummary deletionSummary)
        {
            h.putByte((byte) 0xFF);
            h.putLong(tableSchemaVersion.getMostSignificantBits());
            h.putLong(tableSchemaVersion.getLeastSignificantBits());
            h.putByte(deletionSummary.mode.code);
            h.putByte((byte) (hasMoreData ? 1 : 0));
            h.putInt(rowCount);
            updateColumnsDigest(h, staticColumnNames, staticColumnIndexes);
            updateColumnsDigest(h, regularColumnNames, regularColumnIndexes);
            if (deletionSummary.mode == TrieSummaryMode.EXACT)
                updateExactDeletionDigest(h, deletionSummary);
            return ByteBuffer.wrap(h.get().toByteArray());
        }

        static void putBufferWithLength(HashStream128 h, ByteBuffer buf)
        {
            int len = buf.remaining();
            h.putInt(len);
            if (len > 0)
                h.putBytes(buf, buf.position(), len, buf.order() == ByteOrder.BIG_ENDIAN ? BB_BE : BB_LE);
        }

        /// Reads the content of a live trie the way [TrieTableSerDe.ContentSerDe] does, keeping the fields of the
        /// entry last read instead of building an object for it.
        private static final class Decoder implements OnDiskCursor.DataDeserializer<Decoder>
        {
            private final EncodingStats stats;
            private int type;
            private boolean isTombstone;
            private boolean isEmptyLiveness;
            private long timestamp;
            private int ttl;
            private long localDeletionTime;
            private ByteBuffer valueSlice = ByteBufferUtil.EMPTY_BYTE_BUFFER;

            Decoder(EncodingStats stats)
            {
                this.stats = stats;
            }

            @Override
            public Decoder deserialize(DataInputPlus in, int length) throws IOException
            {
                long start = OnDiskCursor.position(in);
                type = in.readByte();
                switch (type)
                {
                    case TrieTableSerDe.TYPE_PARTITION_MARKER:
                    case TrieTableSerDe.TYPE_COMPLEX_MARKER:
                        break;
                    case TrieTableSerDe.TYPE_EMPTY_LIVENESS:
                        isEmptyLiveness = true;
                        break;
                    case TrieTableSerDe.TYPE_LIVENESS:
                        isEmptyLiveness = false;
                        boolean isExpiringLiveness = in.readBoolean();
                        timestamp = in.readUnsignedVInt() + stats.minTimestamp;
                        ttl = LivenessInfo.NO_TTL;
                        if (isExpiringLiveness)
                        {
                            ttl = in.readUnsignedVInt32() + stats.minTTL;
                            localDeletionTime = readLocalDeletionTime(in);
                        }
                        break;
                    case TrieTableSerDe.TYPE_CELL:
                        int flags = in.readUnsignedByte();
                        isTombstone = (flags & TrieTableSerDe.CELL_IS_DELETED) != 0;
                        boolean isExpiring = (flags & TrieTableSerDe.CELL_IS_EXPIRING) != 0;
                        timestamp = in.readUnsignedVInt() + stats.minTimestamp;
                        localDeletionTime = isTombstone || isExpiring ? readLocalDeletionTime(in) : CellData.NO_DELETION_TIME;
                        ttl = isExpiring ? in.readUnsignedVInt32() + stats.minTTL : CellData.NO_TTL;
                        long remaining = length - (OnDiskCursor.position(in) - start);
                        if (remaining < 0)
                            throw new IOException("Cell read " + -remaining + " bytes past the end of its payload");
                        valueSlice = OnDiskCursor.readSliceOrCopy(in, (int) remaining);
                        break;
                    default:
                        throw new IOException("Unexpected live trie content type tag: " + type);
                }
                long read = OnDiskCursor.position(in) - start;
                if (read != length)
                    throw new IOException("Read " + read + " bytes of a payload of " + length);
                return this;
            }

            private long readLocalDeletionTime(DataInputPlus in) throws IOException
            {
                long ldt = in.readUnsignedVInt32() + stats.minLocalDeletionTime;
                return ldt < 0 ? CellData.deletionTimeUnsignedIntegerToLong((int) ldt) : ldt;
            }

            void update(LiveDigestAccumulator acc)
            {
                switch (type)
                {
                    case TrieTableSerDe.TYPE_PARTITION_MARKER:
                        acc.h.putByte(KIND_PARTITION_MARKER);
                        break;
                    case TrieTableSerDe.TYPE_COMPLEX_MARKER:
                        acc.h.putByte(KIND_COMPLEX_MARKER);
                        break;
                    case TrieTableSerDe.TYPE_EMPTY_LIVENESS:
                    case TrieTableSerDe.TYPE_LIVENESS:
                        acc.updateLiveness(isEmptyLiveness, timestamp, ttl, localDeletionTime);
                        break;
                    default:
                        acc.updateCellHeader(isTombstone, timestamp, ttl, localDeletionTime);
                        putBufferWithLength(acc.h, valueSlice);
                }
            }
        }
    }

    private static void updateColumnsDigest(HashStream128 h, ByteBuffer[] names, int[] indexes)
    {
        h.putInt(names.length);
        for (int i = 0; i < names.length; i++)
        {
            LiveDigestAccumulator.putBufferWithLength(h, names[i]);
            h.putInt(indexes[i]);
        }
    }

    private static void updateExactDeletionDigest(HashStream128 h, DeletionSummary summary)
    {
        EncodingStats delStats = summary.deletionEncodingStats != null
                                 ? summary.deletionEncodingStats
                                 : EncodingStats.NO_STATS;
        if (summary.exactDeletionTrieBytes.length > 0 && summary.exactDeletionRootPos > 0)
        {
            TrieTableSerDe.MarkerSerDe markerSerDe = new TrieTableSerDe.MarkerSerDe(delStats);
            OnDiskRangeTrie<TrieTombstoneMarker> delTrie = OnDiskRangeTrie.open(ByteBuffer.wrap(summary.exactDeletionTrieBytes),
                                                                                markerSerDe,
                                                                                TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                                summary.exactDeletionRootPos);
            try (RangeCursor<TrieTombstoneMarker> cursor = delTrie.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                while (true)
                {
                    TrieTombstoneMarker marker = BasicCursor.content(cursor, pos);
                    if (marker != null)
                    {
                        h.putByte((byte) 1);
                        h.putInt(path.keyPos);
                        if (path.keyPos > 0)
                            h.putBytes(path.keyBytes, 0, path.keyPos);
                        h.putByte((byte) (Cursor.isOnReturnPath(pos) ? 1 : 0));
                        updateCoveringDigest(h, marker.leftDeletion());
                        updateCoveringDigest(h, marker.rightDeletion());
                        updateCoveringDigest(h, marker.pointDeletion());
                        h.putByte((byte) (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW) ? 1 : 0));
                        h.putByte((byte) (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN) ? 1 : 0));
                    }
                    long next = cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    if (Cursor.ascended(next, pos))
                    {
                        int depth = Cursor.depth(next);
                        if (depth > 0)
                        {
                            path.resetPathLength(depth - 1);
                            path.addPathByte(Cursor.incomingTransition(next));
                        }
                        else
                        {
                            path.resetPathLength(0);
                        }
                    }
                    else
                    {
                        path.addPathByte(Cursor.incomingTransition(next));
                    }
                    pos = next;
                }
            }
        }
        h.putByte((byte) 0xFF);

        if (summary.exactOmittedLiveEntriesBytes.length > 0)
        {
            try
            {
                List<OmittedLiveEntry> omitted = OmittedLiveEntry.decodeAll(summary.exactOmittedLiveEntriesBytes, delStats);
                h.putInt(omitted.size());
                for (int i = 0; i < omitted.size(); i++)
                {
                    OmittedLiveEntry e = omitted.get(i);
                    h.putInt(e.keyPath.length);
                    if (e.keyPath.length > 0)
                        h.putBytes(e.keyPath);
                    h.putByte(e.kind);
                    h.putLong(e.timestamp);
                    if (e.kind == OMITTED_EXPIRED_CELL || e.kind == OMITTED_EXPIRED_LIVENESS)
                    {
                        h.putInt(e.ttl);
                        h.putLong(e.localDeletionTime);
                    }
                    if (e.kind == OMITTED_EXPIRED_CELL && e.valueBytes != null)
                        LiveDigestAccumulator.putBufferWithLength(h, e.valueBytes);
                }
            }
            catch (IOException e)
            {
                throw new AssertionError("Failed decoding exact omitted live entries for digest", e);
            }
        }
    }

    private static void updateCoveringDigest(HashStream128 h, @Nullable TrieTombstoneMarker.Covering cov)
    {
        if (cov == null)
        {
            h.putByte((byte) 0);
            return;
        }
        h.putByte((byte) (cov.deletionKind().ordinal() + 1));
        // Deliberately omit localDeletionTime to match legacy DeletionTime.digest semantics.
        h.putLong(cov.markedForDeleteAt());
    }

    private static final class Serializer implements IVersionedSerializer<TrieReadResponse>
    {
        @Override
        public void serialize(TrieReadResponse response, DataOutputPlus out, int version) throws IOException
        {
            if (response.isDigestResponse())
            {
                TrieDigestResponse d = (TrieDigestResponse) response;
                out.writeByte(1);
                out.writeByte(d.summaryMode.code);
                out.writeByte(d.hasMoreData ? 1 : 0);
                ByteBufferUtil.writeWithVIntLength(d.digest, out);
                return;
            }

            TrieDataResponse data = (TrieDataResponse) response;
            out.writeByte(0);
            out.writeByte(data.flags);
            UUIDSerializer.serializer.serialize(data.tableSchemaVersion, out, version);
            out.writeVInt(data.viewGeneration);
            out.writeVInt(data.truncateGeneration);
            out.writeUnsignedVInt32(data.rowCount);
            out.writeUnsignedVInt(data.logicalLiveDataSize);

            if (data.isSinglePartition())
                ByteBufferUtil.writeWithVIntLength(data.singlePartitionKey, out);
            if (data.rowCount > 0)
            {
                if (!data.isSinglePartition())
                    ByteBufferUtil.writeWithVIntLength(data.lastPartitionKey, out);
                writeByteArray(data.lastClusteringPath, out);
            }

            out.writeUnsignedVInt32(data.truncatedPartitions.size());
            for (int i = 0; i < data.truncatedPartitions.size(); i++)
            {
                TruncatedPartition tp = data.truncatedPartitions.get(i);
                ByteBufferUtil.writeWithVIntLength(tp.partitionKey, out);
                writeByteArray(tp.lastClusteringPath, out);
            }

            EncodingStats.serializer.serialize(data.liveEncodingStats, out);
            writeColumnList(data.staticColumnNames, data.staticColumnIndexes, out);
            writeColumnList(data.regularColumnNames, data.regularColumnIndexes, out);
            ByteBuffer liveBuf = data.liveTrieBuffer();
            int liveLen = liveBuf.remaining();
            out.writeUnsignedVInt32(liveLen);
            if (liveLen > 0)
            {
                out.write(liveBuf);
                out.writeUnsignedVInt(data.liveTrieRootPos);
            }

            DeletionSummary ds = data.deletionSummary;
            if (ds.mode == TrieSummaryMode.EXACT)
            {
                EncodingStats.serializer.serialize(ds.deletionEncodingStats, out);
                writeByteArray(ds.exactDeletionTrieBytes, out);
                if (ds.exactDeletionTrieBytes.length > 0)
                    out.writeUnsignedVInt(ds.exactDeletionRootPos);
                writeByteArray(ds.exactOmittedLiveEntriesBytes, out);
            }
            else
            {
                out.writeUnsignedVInt32(ds.spans.size());
                for (int i = 0; i < ds.spans.size(); i++)
                {
                    PotentiallyDeletedSpan span = ds.spans.get(i);
                    writeByteArray(span.startKey, out);
                    writeByteArray(span.endKey, out);
                    out.writeVInt(span.maxDeletionOrExpiringTs);
                    out.writeByte(span.spanFlags);
                }
            }

            if (data.hasRowScores())
            {
                for (int i = 0; i < data.rowCount; i++)
                {
                    out.writeFloat(data.rowScores[i]);
                    out.writeLong(data.rowScoreTimestamps[i]);
                }
            }
        }

        @Override
        public TrieReadResponse deserialize(DataInputPlus in, int version) throws IOException
        {
            byte isDigest = in.readByte();
            if (isDigest != 0)
            {
                TrieSummaryMode mode = TrieSummaryMode.fromCode(in.readByte());
                boolean hasMore = in.readByte() != 0;
                ByteBuffer digest = ByteBufferUtil.readWithVIntLength(in);
                return new TrieDigestResponse(mode, hasMore, digest);
            }

            int flags = in.readByte() & 0xFF;
            if ((flags & ~KNOWN_FLAGS_MASK) != 0)
                throw new IOException(String.format("Unknown trie read response flags 0x%02x", flags));
            UUID schemaVersion = UUIDSerializer.serializer.deserialize(in, version);
            long viewGen = in.readVInt();
            long truncateGen = in.readVInt();
            int rowCount = in.readUnsignedVInt32();
            if (rowCount < 0)
                throw new IOException("Invalid trie read response row count " + rowCount);
            long logicalLiveDataSize = in.readUnsignedVInt();

            boolean singlePart = (flags & FLAG_SINGLE_PARTITION) != 0;
            ByteBuffer singlePk = singlePart ? ByteBufferUtil.readWithVIntLength(in) : null;
            ByteBuffer lastPk = null;
            byte[] lastCk = null;
            if (rowCount > 0)
            {
                if (!singlePart)
                    lastPk = ByteBufferUtil.readWithVIntLength(in);
                lastCk = readByteArray(in);
            }

            int truncCount = in.readUnsignedVInt32();
            List<TruncatedPartition> truncParts = truncCount == 0 ? Collections.emptyList() : new ArrayList<>(truncCount);
            for (int i = 0; i < truncCount; i++)
            {
                ByteBuffer pk = ByteBufferUtil.readWithVIntLength(in);
                byte[] ck = readByteArray(in);
                truncParts.add(new TruncatedPartition(pk, ck));
            }

            EncodingStats liveStats = EncodingStats.serializer.deserialize(in);
            int staticCount = in.readUnsignedVInt32();
            ByteBuffer[] staticNames = new ByteBuffer[staticCount];
            int[] staticIndexes = new int[staticCount];
            for (int i = 0; i < staticCount; i++)
            {
                staticNames[i] = ByteBufferUtil.readWithVIntLength(in);
                staticIndexes[i] = in.readVInt32();
            }
            int regularCount = in.readUnsignedVInt32();
            ByteBuffer[] regularNames = new ByteBuffer[regularCount];
            int[] regularIndexes = new int[regularCount];
            for (int i = 0; i < regularCount; i++)
            {
                regularNames[i] = ByteBufferUtil.readWithVIntLength(in);
                regularIndexes[i] = in.readVInt32();
            }

            byte[] liveTrieBytes = readByteArray(in);
            long liveTrieRootPos = liveTrieBytes.length > 0 ? in.readUnsignedVInt() : 0L;

            DeletionSummary ds;
            if ((flags & FLAG_SUMMARY_IS_EXACT) != 0)
            {
                EncodingStats delStats = EncodingStats.serializer.deserialize(in);
                byte[] delTrieBytes = readByteArray(in);
                long delRootPos = delTrieBytes.length > 0 ? in.readUnsignedVInt() : 0L;
                byte[] omittedBytes = readByteArray(in);
                ds = DeletionSummary.exact(delStats, delTrieBytes, delRootPos, omittedBytes);
            }
            else
            {
                int spanCount = in.readUnsignedVInt32();
                List<PotentiallyDeletedSpan> spans = spanCount == 0 ? Collections.emptyList() : new ArrayList<>(spanCount);
                for (int i = 0; i < spanCount; i++)
                {
                    byte[] start = readByteArray(in);
                    byte[] end = readByteArray(in);
                    long maxTs = in.readVInt();
                    byte spanFlags = in.readByte();
                    spans.add(new PotentiallyDeletedSpan(start, end, maxTs, spanFlags));
                }
                ds = DeletionSummary.summarized(spans);
            }

            float[] scores = null;
            long[] scoreTimestamps = null;
            if ((flags & FLAG_HAS_ROW_SCORES) != 0)
            {
                if (rowCount > liveTrieBytes.length)
                    throw new IOException("Trie read response row count " + rowCount + " exceeds live trie length " + liveTrieBytes.length);
                scores = new float[rowCount];
                scoreTimestamps = new long[rowCount];
                for (int i = 0; i < rowCount; i++)
                {
                    scores[i] = in.readFloat();
                    scoreTimestamps[i] = in.readLong();
                }
            }

            return new TrieDataResponse(flags,
                                        schemaVersion,
                                        viewGen,
                                        truncateGen,
                                        rowCount,
                                        logicalLiveDataSize,
                                        singlePk,
                                        lastPk,
                                        lastCk,
                                        truncParts,
                                        liveStats,
                                        staticNames,
                                        staticIndexes,
                                        regularNames,
                                        regularIndexes,
                                        liveTrieBytes,
                                        liveTrieRootPos,
                                        ds,
                                        scores,
                                        scoreTimestamps);
        }

        @Override
        public long serializedSize(TrieReadResponse response, int version)
        {
            if (response.isDigestResponse())
            {
                TrieDigestResponse d = (TrieDigestResponse) response;
                return 3L + ByteBufferUtil.serializedSizeWithVIntLength(d.digest);
            }

            TrieDataResponse data = (TrieDataResponse) response;
            long size = 2L
                        + UUIDSerializer.serializer.serializedSize(data.tableSchemaVersion, version)
                        + TypeSizes.sizeofVInt(data.viewGeneration)
                        + TypeSizes.sizeofVInt(data.truncateGeneration)
                        + VIntCoding.computeUnsignedVIntSize(data.rowCount)
                        + VIntCoding.computeUnsignedVIntSize(data.logicalLiveDataSize);

            if (data.isSinglePartition())
                size += ByteBufferUtil.serializedSizeWithVIntLength(data.singlePartitionKey);
            if (data.rowCount > 0)
            {
                if (!data.isSinglePartition())
                    size += ByteBufferUtil.serializedSizeWithVIntLength(data.lastPartitionKey);
                size += byteArraySize(data.lastClusteringPath);
            }

            size += VIntCoding.computeUnsignedVIntSize(data.truncatedPartitions.size());
            for (int i = 0; i < data.truncatedPartitions.size(); i++)
            {
                TruncatedPartition tp = data.truncatedPartitions.get(i);
                size += ByteBufferUtil.serializedSizeWithVIntLength(tp.partitionKey);
                size += byteArraySize(tp.lastClusteringPath);
            }

            size += EncodingStats.serializer.serializedSize(data.liveEncodingStats);
            size += columnListSize(data.staticColumnNames, data.staticColumnIndexes);
            size += columnListSize(data.regularColumnNames, data.regularColumnIndexes);
            int liveLen = data.liveTrieLength();
            size += VIntCoding.computeUnsignedVIntSize(liveLen) + liveLen;
            if (liveLen > 0)
                size += VIntCoding.computeUnsignedVIntSize(data.liveTrieRootPos);

            DeletionSummary ds = data.deletionSummary;
            if (ds.mode == TrieSummaryMode.EXACT)
            {
                size += EncodingStats.serializer.serializedSize(ds.deletionEncodingStats);
                size += byteArraySize(ds.exactDeletionTrieBytes);
                if (ds.exactDeletionTrieBytes.length > 0)
                    size += VIntCoding.computeUnsignedVIntSize(ds.exactDeletionRootPos);
                size += byteArraySize(ds.exactOmittedLiveEntriesBytes);
            }
            else
            {
                size += VIntCoding.computeUnsignedVIntSize(ds.spans.size());
                for (int i = 0; i < ds.spans.size(); i++)
                {
                    PotentiallyDeletedSpan span = ds.spans.get(i);
                    size += byteArraySize(span.startKey);
                    size += byteArraySize(span.endKey);
                    size += TypeSizes.sizeofVInt(span.maxDeletionOrExpiringTs);
                    size += 1L;
                }
            }
            if (data.hasRowScores())
                size += (long) data.rowCount * (TypeSizes.FLOAT_SIZE + TypeSizes.LONG_SIZE);
            return size;
        }

        private static void writeColumnList(ByteBuffer[] names, int[] indexes, DataOutputPlus out) throws IOException
        {
            out.writeUnsignedVInt32(names.length);
            for (int i = 0; i < names.length; i++)
            {
                ByteBufferUtil.writeWithVIntLength(names[i], out);
                out.writeVInt32(indexes[i]);
            }
        }

        private static long columnListSize(ByteBuffer[] names, int[] indexes)
        {
            long s = VIntCoding.computeUnsignedVIntSize(names.length);
            for (int i = 0; i < names.length; i++)
                s += ByteBufferUtil.serializedSizeWithVIntLength(names[i]) + TypeSizes.sizeofVInt(indexes[i]);
            return s;
        }

        private static void writeByteArray(@Nullable byte[] arr, DataOutputPlus out) throws IOException
        {
            if (arr == null || arr.length == 0)
            {
                out.writeUnsignedVInt32(0);
                return;
            }
            out.writeUnsignedVInt32(arr.length);
            out.write(arr);
        }

        private static byte[] readByteArray(DataInputPlus in) throws IOException
        {
            int len = in.readUnsignedVInt32();
            if (len == 0)
                return EMPTY_BYTES;
            byte[] arr = new byte[len];
            in.readFully(arr);
            return arr;
        }

        private static long byteArraySize(@Nullable byte[] arr)
        {
            int len = arr == null ? 0 : arr.length;
            return VIntCoding.computeUnsignedVIntSize(len) + len;
        }
    }
}
