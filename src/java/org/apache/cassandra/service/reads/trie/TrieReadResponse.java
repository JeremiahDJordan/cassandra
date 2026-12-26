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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.dynatrace.hash4j.hashing.ByteAccess;
import com.dynatrace.hash4j.hashing.HashStream128;
import com.dynatrace.hash4j.hashing.Hashing;
import com.google.common.base.Predicates;

import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.ColumnsByIndex;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.SharedMessagePayload;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.UUIDSerializer;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.vint.VIntCoding;

/// Wire response for `TRIE_READ_REQ` and `TRIE_RANGE_REQ`, carrying either a [TrieDigestResponse] or a
/// [TrieDataResponse] containing canonical `liveTrieBytes` and an `EXACT` or `SUMMARIZED` deletion summary.
public abstract class TrieReadResponse implements SharedMessagePayload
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
    private static final TrieTombstoneMarker.Kind[] KINDS = TrieTombstoneMarker.Kind.values();

    public static final IVersionedSerializer<TrieReadResponse> serializer = new Serializer();

    public abstract boolean isDigestResponse();

    public abstract TrieSummaryMode summaryMode();

    public abstract boolean hasMoreData();

    public abstract ByteBuffer digest();

    @Override
    public void retain()
    {
    }

    @Override
    public void release()
    {
    }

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

        private void serialize(EncodingStats stats, DataOutputPlus out) throws IOException
        {
            Serializer.writeByteArray(keyPath, out);
            out.writeByte(kind);
            out.writeUnsignedVInt(timestamp - stats.minTimestamp);
            out.writeUnsignedVInt(localDeletionTime - stats.minLocalDeletionTime);
            if (hasTtl())
                out.writeUnsignedVInt32(ttl - stats.minTTL);
            if (kind == OMITTED_EXPIRED_CELL)
                ByteBufferUtil.writeWithVIntLength(valueBytes != null ? valueBytes : ByteBufferUtil.EMPTY_BYTE_BUFFER, out);
        }

        private static OmittedLiveEntry deserialize(EncodingStats stats, DataInputPlus in) throws IOException
        {
            byte[] path = Serializer.readByteArray(in);
            byte kind = in.readByte();
            long ts = in.readUnsignedVInt() + stats.minTimestamp;
            long ldt = in.readUnsignedVInt() + stats.minLocalDeletionTime;
            int ttl = 0;
            if (kind == OMITTED_EXPIRED_CELL || kind == OMITTED_EXPIRED_LIVENESS)
                ttl = in.readUnsignedVInt32() + stats.minTTL;
            ByteBuffer val = kind == OMITTED_EXPIRED_CELL ? ByteBufferUtil.readWithVIntLength(in) : null;
            return new OmittedLiveEntry(path, kind, ts, ldt, ttl, val);
        }

        private boolean hasTtl()
        {
            return kind == OMITTED_EXPIRED_CELL || kind == OMITTED_EXPIRED_LIVENESS;
        }

        private void updateDigest(HashStream128 h)
        {
            putPath(h, keyPath);
            h.putByte(kind);
            h.putLong(timestamp);
            if (hasTtl())
            {
                h.putInt(ttl);
                h.putLong(localDeletionTime);
            }
            if (kind == OMITTED_EXPIRED_CELL && valueBytes != null)
                LiveDigestAccumulator.putBufferWithLength(h, valueBytes);
        }
    }

    /// A deletion of all that is at and below a path or of a range of rows. Deletions of cells are [OmittedLiveEntry]s.
    public static final class ExactDeletion
    {
        public final TrieTombstoneMarker.Covering deletion;
        public final byte[] path;
        /// The end of the range that starts at `path` if this deletes one, otherwise null.
        @Nullable
        public final byte[] rangeEnd;

        public ExactDeletion(TrieTombstoneMarker.Covering deletion, byte[] path, @Nullable byte[] rangeEnd)
        {
            assert deletion.deletionKind() != TrieTombstoneMarker.Kind.CELL;
            assert (rangeEnd != null) == (deletion.deletionKind() == TrieTombstoneMarker.Kind.RANGE);
            this.deletion = deletion;
            this.path = path;
            this.rangeEnd = rangeEnd;
        }

        private void serialize(EncodingStats stats, DataOutputPlus out) throws IOException
        {
            out.writeByte(deletion.deletionKind().ordinal());
            out.writeUnsignedVInt(deletion.markedForDeleteAt() - stats.minTimestamp);
            out.writeUnsignedVInt(deletion.localDeletionTime() - stats.minLocalDeletionTime);
            Serializer.writeByteArray(path, out);
            if (rangeEnd != null)
                Serializer.writeByteArray(rangeEnd, out);
        }

        private static ExactDeletion deserialize(EncodingStats stats, DataInputPlus in) throws IOException
        {
            int kindCode = in.readUnsignedByte();
            if (kindCode >= KINDS.length || KINDS[kindCode] == TrieTombstoneMarker.Kind.CELL)
                throw new IOException("Unknown kind of deletion " + kindCode);
            TrieTombstoneMarker.Kind kind = KINDS[kindCode];
            long timestamp = in.readUnsignedVInt() + stats.minTimestamp;
            long localDeletionTime = in.readUnsignedVInt() + stats.minLocalDeletionTime;
            byte[] path = Serializer.readByteArray(in);
            byte[] rangeEnd = kind == TrieTombstoneMarker.Kind.RANGE ? Serializer.readByteArray(in) : null;
            return new ExactDeletion(TrieTombstoneMarker.covering(timestamp, localDeletionTime, kind), path, rangeEnd);
        }

        private void updateDigest(HashStream128 h)
        {
            h.putByte((byte) deletion.deletionKind().ordinal());
            // Deliberately omit localDeletionTime to match legacy DeletionTime.digest semantics.
            h.putLong(deletion.markedForDeleteAt());
            putPath(h, path);
            if (rangeEnd != null)
                putPath(h, rangeEnd);
        }

        /// The given deletions as a trie, or null if there are none.
        @Nullable
        static RangeTrie<TrieTombstoneMarker> toTrie(List<ExactDeletion> deletions)
        {
            if (deletions.isEmpty())
                return null;
            InMemoryRangeTrie<TrieTombstoneMarker> trie = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> mutator =
                trie.mutator(TrieBackedPartition.mergeTombstoneRanges(), Predicates.alwaysFalse());
            try
            {
                for (int i = 0; i < deletions.size(); i++)
                    deletions.get(i).applyTo(mutator);
            }
            catch (TrieSpaceExhaustedException e)
            {
                throw new IllegalStateException("Too many deletions in a trie read response", e);
            }
            return trie;
        }

        private void applyTo(InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> mutator) throws TrieSpaceExhaustedException
        {
            ByteComparable.Version version = TrieBackedPartition.BYTE_COMPARABLE_VERSION;
            ByteComparable start = ByteComparable.preencoded(version, path);
            switch (deletion.deletionKind())
            {
                case RANGE:
                    mutator.apply(RangeTrie.range(start, true, ByteComparable.preencoded(version, rangeEnd), false, version, deletion));
                    break;
                case PARTITION:
                    mutator.apply(RangeTrie.branch(start, version, deletion));
                    break;
                case ROW:
                    mutator.apply(RangeTrie.branch(start, version, deletion));
                    TrieSchemaNormalizer.applyLevelMarkerBothSides(mutator, path, TrieTombstoneMarker.LevelMarker.ROW);
                    break;
                case COLUMN:
                    mutator.apply(RangeTrie.branch(start, version, deletion));
                    TrieSchemaNormalizer.applyLevelMarkerBothSides(mutator, path, TrieTombstoneMarker.LevelMarker.COLUMN);
                    break;
                default:
                    throw new AssertionError(deletion);
            }
        }
    }

    private static void putPath(HashStream128 h, byte[] path)
    {
        h.putInt(path.length);
        if (path.length > 0)
            h.putBytes(path);
    }

    public static final class DeletionSummary
    {
        public static final DeletionSummary NONE = exact(Collections.emptyList(), Collections.emptyList());

        public final TrieSummaryMode mode;
        public final List<ExactDeletion> exactDeletions;
        public final List<OmittedLiveEntry> exactOmittedEntries;
        public final List<PotentiallyDeletedSpan> spans;
        /// The serialized form of an exact summary.
        @Nullable
        private volatile byte[] encoded;

        private DeletionSummary(TrieSummaryMode mode,
                                List<ExactDeletion> exactDeletions,
                                List<OmittedLiveEntry> exactOmittedEntries,
                                List<PotentiallyDeletedSpan> spans)
        {
            this.mode = mode;
            this.exactDeletions = exactDeletions;
            this.exactOmittedEntries = exactOmittedEntries;
            this.spans = spans;
        }

        public static DeletionSummary exact(List<ExactDeletion> deletions, List<OmittedLiveEntry> omittedEntries)
        {
            return new DeletionSummary(TrieSummaryMode.EXACT, deletions, omittedEntries, Collections.emptyList());
        }

        public static DeletionSummary summarized(List<PotentiallyDeletedSpan> spans)
        {
            return new DeletionSummary(TrieSummaryMode.SUMMARIZED,
                                       Collections.emptyList(),
                                       Collections.emptyList(),
                                       spans != null ? spans : Collections.emptyList());
        }

        /// Whether this has no deletions at all.
        public boolean isEmpty()
        {
            return exactDeletions.isEmpty() && exactOmittedEntries.isEmpty() && spans.isEmpty();
        }

        private byte[] encoded()
        {
            assert mode == TrieSummaryMode.EXACT;
            byte[] bytes = encoded;
            if (bytes != null)
                return bytes;
            try
            {
                return encoded = isEmpty() ? EMPTY_BYTES : encode();
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private byte[] encode() throws IOException
        {
            EncodingStats.Collector collector = new EncodingStats.Collector();
            for (int i = 0; i < exactDeletions.size(); i++)
                collector.update(exactDeletions.get(i).deletion);
            for (int i = 0; i < exactOmittedEntries.size(); i++)
            {
                OmittedLiveEntry e = exactOmittedEntries.get(i);
                collector.updateTimestamp(e.timestamp);
                collector.updateLocalDeletionTime(e.localDeletionTime);
                if (e.hasTtl())
                    collector.updateTTL(e.ttl);
            }
            EncodingStats stats = collector.get();
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                EncodingStats.serializer.serialize(stats, out);
                out.writeUnsignedVInt32(exactDeletions.size());
                for (int i = 0; i < exactDeletions.size(); i++)
                    exactDeletions.get(i).serialize(stats, out);
                out.writeUnsignedVInt32(exactOmittedEntries.size());
                for (int i = 0; i < exactOmittedEntries.size(); i++)
                    exactOmittedEntries.get(i).serialize(stats, out);
                return out.toByteArray();
            }
        }

        private static DeletionSummary decode(byte[] encoded) throws IOException
        {
            if (encoded.length == 0)
                return NONE;
            try (DataInputBuffer in = new DataInputBuffer(encoded))
            {
                EncodingStats stats = EncodingStats.serializer.deserialize(in);
                int deletionCount = in.readUnsignedVInt32();
                List<ExactDeletion> deletions = new ArrayList<>();
                for (int i = 0; i < deletionCount; i++)
                    deletions.add(ExactDeletion.deserialize(stats, in));
                int omittedCount = in.readUnsignedVInt32();
                List<OmittedLiveEntry> omitted = new ArrayList<>();
                for (int i = 0; i < omittedCount; i++)
                    omitted.add(OmittedLiveEntry.deserialize(stats, in));
                return exact(deletions, omitted);
            }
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
        private final RefCountedTrieBuffer liveTrieBuffer;
        public final long liveTrieRootPos;
        public final DeletionSummary deletionSummary;
        /// Exact ordering score of each CQL result row in trie order, set iff [#FLAG_HAS_ROW_SCORES] is set.
        @Nullable
        public final float[] rowScores;
        /// Write timestamp of the cell each entry of [#rowScores] was computed from.
        @Nullable
        public final long[] rowScoreTimestamps;
        private volatile ByteBuffer cachedDigest;
        /// The table, which is not sent with the response.
        @Nullable
        private volatile TableMetadata metadata;

        private TrieDataResponse(Builder b)
        {
            assert ((b.flags & FLAG_HAS_ROW_SCORES) != 0) == (b.rowScores != null);
            assert (b.rowScores == null) == (b.rowScoreTimestamps == null);
            assert b.rowScores == null || (b.rowScores.length == b.rowCount && b.rowScoreTimestamps.length == b.rowCount);
            this.flags = b.flags;
            this.tableSchemaVersion = b.tableSchemaVersion;
            this.viewGeneration = b.viewGeneration;
            this.truncateGeneration = b.truncateGeneration;
            this.rowCount = b.rowCount;
            this.logicalLiveDataSize = b.logicalLiveDataSize;
            this.singlePartitionKey = b.singlePartitionKey;
            this.lastPartitionKey = b.lastPartitionKey;
            this.lastClusteringPath = b.lastClusteringPath;
            this.truncatedPartitions = b.truncatedPartitions != null ? b.truncatedPartitions : Collections.emptyList();
            this.liveEncodingStats = b.liveEncodingStats;
            this.staticColumnNames = b.staticColumnNames;
            this.staticColumnIndexes = b.staticColumnIndexes;
            this.regularColumnNames = b.regularColumnNames;
            this.regularColumnIndexes = b.regularColumnIndexes;
            this.liveTrieBuffer = b.liveTrieBuffer != null ? b.liveTrieBuffer : RefCountedTrieBuffer.EMPTY;
            this.liveTrieRootPos = b.liveTrieRootPos;
            this.deletionSummary = b.deletionSummary;
            this.rowScores = b.rowScores;
            this.rowScoreTimestamps = b.rowScoreTimestamps;
        }

        public static Builder builder()
        {
            return new Builder();
        }

        /// Sets the table that the response is of, which must be known to use the live trie if that has [PackedCells].
        public TrieDataResponse withMetadata(TableMetadata metadata)
        {
            this.metadata = metadata;
            return this;
        }

        private ColumnsByIndex columnsByIndex()
        {
            if (metadata == null)
                throw new IllegalStateException("The table of a trie read response with packed cells is not known");
            return ColumnsByIndex.of(metadata, staticColumnNames, staticColumnIndexes, regularColumnNames, regularColumnIndexes);
        }

        public static final class Builder
        {
            private int flags;
            private UUID tableSchemaVersion;
            private long viewGeneration;
            private long truncateGeneration;
            private int rowCount;
            private long logicalLiveDataSize;
            @Nullable
            private ByteBuffer singlePartitionKey;
            @Nullable
            private ByteBuffer lastPartitionKey;
            @Nullable
            private byte[] lastClusteringPath;
            private List<TruncatedPartition> truncatedPartitions = Collections.emptyList();
            private EncodingStats liveEncodingStats = EncodingStats.NO_STATS;
            private ByteBuffer[] staticColumnNames = new ByteBuffer[0];
            private int[] staticColumnIndexes = new int[0];
            private ByteBuffer[] regularColumnNames = new ByteBuffer[0];
            private int[] regularColumnIndexes = new int[0];
            private RefCountedTrieBuffer liveTrieBuffer = RefCountedTrieBuffer.EMPTY;
            private long liveTrieRootPos;
            private DeletionSummary deletionSummary = DeletionSummary.NONE;
            @Nullable
            private float[] rowScores;
            @Nullable
            private long[] rowScoreTimestamps;

            private Builder()
            {
            }

            public Builder flags(int flags)
            {
                this.flags = flags;
                return this;
            }

            public Builder tableSchemaVersion(UUID tableSchemaVersion)
            {
                this.tableSchemaVersion = tableSchemaVersion;
                return this;
            }

            public Builder generations(long viewGeneration, long truncateGeneration)
            {
                this.viewGeneration = viewGeneration;
                this.truncateGeneration = truncateGeneration;
                return this;
            }

            public Builder rowCount(int rowCount)
            {
                this.rowCount = rowCount;
                return this;
            }

            public Builder logicalLiveDataSize(long logicalLiveDataSize)
            {
                this.logicalLiveDataSize = logicalLiveDataSize;
                return this;
            }

            public Builder singlePartitionKey(@Nullable ByteBuffer singlePartitionKey)
            {
                this.singlePartitionKey = singlePartitionKey;
                return this;
            }

            public Builder lastRow(@Nullable ByteBuffer lastPartitionKey, @Nullable byte[] lastClusteringPath)
            {
                this.lastPartitionKey = lastPartitionKey;
                this.lastClusteringPath = lastClusteringPath;
                return this;
            }

            public Builder truncatedPartitions(List<TruncatedPartition> truncatedPartitions)
            {
                this.truncatedPartitions = truncatedPartitions;
                return this;
            }

            public Builder liveEncodingStats(EncodingStats liveEncodingStats)
            {
                this.liveEncodingStats = liveEncodingStats;
                return this;
            }

            public Builder staticColumns(ByteBuffer[] names, int[] indexes)
            {
                this.staticColumnNames = names;
                this.staticColumnIndexes = indexes;
                return this;
            }

            public Builder regularColumns(ByteBuffer[] names, int[] indexes)
            {
                this.regularColumnNames = names;
                this.regularColumnIndexes = indexes;
                return this;
            }

            public Builder liveTrie(RefCountedTrieBuffer liveTrieBuffer, long liveTrieRootPos)
            {
                this.liveTrieBuffer = liveTrieBuffer;
                this.liveTrieRootPos = liveTrieRootPos;
                return this;
            }

            public Builder liveTrie(byte[] liveTrieBytes, long liveTrieRootPos)
            {
                this.liveTrieBuffer = RefCountedTrieBuffer.wrapHeap(liveTrieBytes);
                this.liveTrieRootPos = liveTrieRootPos;
                return this;
            }

            public Builder deletionSummary(DeletionSummary deletionSummary)
            {
                this.deletionSummary = deletionSummary;
                return this;
            }

            public Builder rowScores(@Nullable float[] rowScores, @Nullable long[] rowScoreTimestamps)
            {
                this.rowScores = rowScores;
                this.rowScoreTimestamps = rowScoreTimestamps;
                return this;
            }

            public TrieDataResponse build()
            {
                return new TrieDataResponse(this);
            }
        }

        public boolean hasRowScores()
        {
            return (flags & FLAG_HAS_ROW_SCORES) != 0;
        }

        /// The path of the clustering of the last row in key order, read from the live trie, or null if there are no rows.
        /// For a response without [#lastClusteringPath].
        @Nullable
        byte[] readLastClusteringPath(IPartitioner partitioner)
        {
            if (rowCount == 0)
                return null;
            OnDiskTrie<TrieCellCodec.ReusableDecoder> trie = OnDiskTrie.open(liveTrieBuffer(),
                                                                             new TrieCellCodec.ReusableDecoder(liveEncodingStats),
                                                                             TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                             false,
                                                                             liveTrieRootPos);
            Trie<TrieCellCodec.ReusableDecoder> partition = isSinglePartition()
                                                            ? trie
                                                            : trie.tailTrie(partitioner.decorateKey(lastPartitionKey));
            try (Cursor<TrieCellCodec.ReusableDecoder> cursor = partition.cursor(Direction.REVERSE))
            {
                // The content of a row comes before its cells in either direction.
                TriePathReconstructor path = new TriePathReconstructor();
                cursor.advanceToContent(path);
                return Arrays.copyOf(path.keyBytes, path.keyPos);
            }
        }

        public ByteBuffer liveTrieBuffer()
        {
            return liveTrieBuffer.buffer();
        }

        public int liveTrieLength()
        {
            return liveTrieBuffer.length();
        }

        public byte[] liveTrieBytesCopy()
        {
            return liveTrieBuffer.copyToByteArray();
        }

        /// Retains and returns the underlying [RefCountedTrieBuffer] for shared zero-copy handoff.
        public RefCountedTrieBuffer retainLiveTrieBuffer()
        {
            return liveTrieBuffer.retain();
        }

        @Override
        public void retain()
        {
            liveTrieBuffer.retain();
        }

        @Override
        public void release()
        {
            liveTrieBuffer.release();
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
            ByteBuffer buf = liveTrieBuffer();
            LiveDigestAccumulator acc = new LiveDigestAccumulator();
            if (buf.remaining() > 0 && liveTrieRootPos > 0)
                acc.addAll(buf.duplicate(), liveTrieRootPos, liveEncodingStats, this::columnsByIndex);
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
        /// `columns` gives its columns if they are needed.
        void addAll(ByteBuffer trieBuffer, long rootPos, EncodingStats stats, Supplier<ColumnsByIndex> columns)
        {
            ColumnsByIndex columnsByIndex = null;
            int partitionLength = 0;
            int rowLength = 0;
            TrieCellCodec.ReusableDecoder decoder = new TrieCellCodec.ReusableDecoder(stats);
            OnDiskTrie<TrieCellCodec.ReusableDecoder> trie = OnDiskTrie.open(trieBuffer,
                                                                             decoder,
                                                                             TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                             false,
                                                                             rootPos);
            try (Cursor<TrieCellCodec.ReusableDecoder> cursor = trie.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                while (true)
                {
                    if (BasicCursor.content(cursor, pos) != null)
                    {
                        switch (decoder.type)
                        {
                            case TrieCellCodec.TYPE_PARTITION_MARKER:
                            case TrieCellCodec.TYPE_PARTITION_DATA:
                                partitionLength = path.keyPos;
                                break;
                            case TrieCellCodec.TYPE_LIVENESS:
                            case TrieCellCodec.TYPE_EMPTY_LIVENESS:
                                rowLength = path.keyPos;
                                break;
                        }
                        if (decoder.type == TrieCellCodec.TYPE_PACKED_CELLS)
                        {
                            if (columnsByIndex == null)
                                columnsByIndex = columns.get();
                            boolean isStatic = TrieBackedPartition.isExactStaticClusteringPath(path.keyBytes, partitionLength, rowLength - partitionLength);
                            int index = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, rowLength, path.keyPos, new int[1]);
                            addPackedCells(path.keyBytes, path.keyPos, decoder.packedCells, columnsByIndex.complex(isStatic, index));
                        }
                        else
                        {
                            h.putInt(path.keyPos);
                            if (path.keyPos > 0)
                                h.putBytes(path.keyBytes, 0, path.keyPos);
                            updateDecoded(decoder);
                        }
                    }
                    long next = cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    TrieReadMergeResolver.advancePath(path, pos, next);
                    pos = next;
                }
            }
        }

        /// Adds what a column with `cells` has as a branch.
        private void addPackedCells(byte[] path, int length, PackedCells cells, @Nullable ColumnMetadata column)
        {
            if (column == null)
                throw new IllegalStateException("Packed cells in an unknown column of a trie read response");
            add(null, path, length, TrieBackedRow.COMPLEX_COLUMN_MARKER);
            for (PackedCells.Reader cell = cells.reader(); cell.next(); )
            {
                byte[] cellPath = TrieReadMergeResolver.concat(path, length, PackedCells.triePath(column, cell.pathSlice()));
                add(null, cellPath, cellPath.length, cell.cell());
            }
        }

        private void updateDecoded(TrieCellCodec.ReusableDecoder decoder)
        {
            switch (decoder.type)
            {
                case TrieCellCodec.TYPE_PARTITION_MARKER:
                case TrieCellCodec.TYPE_PARTITION_DATA:
                    h.putByte(KIND_PARTITION_MARKER);
                    break;
                case TrieCellCodec.TYPE_COMPLEX_MARKER:
                    h.putByte(KIND_COMPLEX_MARKER);
                    break;
                case TrieCellCodec.TYPE_EMPTY_LIVENESS:
                case TrieCellCodec.TYPE_LIVENESS:
                    updateLiveness(decoder.isEmptyLiveness, decoder.timestamp, decoder.ttl, decoder.localDeletionTime);
                    break;
                default:
                    updateCellHeader(decoder.isTombstone, decoder.timestamp, decoder.ttl, decoder.localDeletionTime);
                    putBufferWithLength(h, decoder.valueSlice);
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
        h.putInt(summary.exactDeletions.size());
        for (int i = 0; i < summary.exactDeletions.size(); i++)
            summary.exactDeletions.get(i).updateDigest(h);
        h.putInt(summary.exactOmittedEntries.size());
        for (int i = 0; i < summary.exactOmittedEntries.size(); i++)
            summary.exactOmittedEntries.get(i).updateDigest(h);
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
                writeNullableByteArray(data.lastClusteringPath, out);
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
                writeByteArray(ds.encoded(), out);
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
                lastCk = readNullableByteArray(in);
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

            int liveLen = in.readUnsignedVInt32();
            RefCountedTrieBuffer liveTrieBuf = RefCountedTrieBuffer.readPooled(in, liveLen);
            boolean built = false;
            try
            {
                long liveTrieRootPos = liveLen > 0 ? in.readUnsignedVInt() : 0L;

                DeletionSummary ds;
                if ((flags & FLAG_SUMMARY_IS_EXACT) != 0)
                {
                    ds = DeletionSummary.decode(readByteArray(in));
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
                    if (rowCount > liveLen)
                        throw new IOException("Trie read response row count " + rowCount + " exceeds live trie length " + liveLen);
                    scores = new float[rowCount];
                    scoreTimestamps = new long[rowCount];
                    for (int i = 0; i < rowCount; i++)
                    {
                        scores[i] = in.readFloat();
                        scoreTimestamps[i] = in.readLong();
                    }
                }

                TrieDataResponse rsp = TrieDataResponse.builder()
                                                       .flags(flags)
                                                       .tableSchemaVersion(schemaVersion)
                                                       .generations(viewGen, truncateGen)
                                                       .rowCount(rowCount)
                                                       .logicalLiveDataSize(logicalLiveDataSize)
                                                       .singlePartitionKey(singlePk)
                                                       .lastRow(lastPk, lastCk)
                                                       .truncatedPartitions(truncParts)
                                                       .liveEncodingStats(liveStats)
                                                       .staticColumns(staticNames, staticIndexes)
                                                       .regularColumns(regularNames, regularIndexes)
                                                       .liveTrie(liveTrieBuf, liveTrieRootPos)
                                                       .deletionSummary(ds)
                                                       .rowScores(scores, scoreTimestamps)
                                                       .build();
                built = true;
                return rsp;
            }
            finally
            {
                if (!built)
                    liveTrieBuf.release();
            }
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
                size += nullableByteArraySize(data.lastClusteringPath);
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
                size += byteArraySize(ds.encoded());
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

        /// Writes the length plus one, or 0 for null.
        private static void writeNullableByteArray(@Nullable byte[] arr, DataOutputPlus out) throws IOException
        {
            out.writeUnsignedVInt32(arr == null ? 0 : arr.length + 1);
            if (arr != null)
                out.write(arr);
        }

        @Nullable
        private static byte[] readNullableByteArray(DataInputPlus in) throws IOException
        {
            int len = in.readUnsignedVInt32() - 1;
            if (len <= 0)
                return len < 0 ? null : EMPTY_BYTES;
            byte[] arr = new byte[len];
            in.readFully(arr);
            return arr;
        }

        private static long nullableByteArraySize(@Nullable byte[] arr)
        {
            return arr == null ? 1 : VIntCoding.computeUnsignedVIntSize(arr.length + 1) + arr.length;
        }
    }
}
