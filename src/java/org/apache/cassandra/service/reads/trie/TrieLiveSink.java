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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.annotation.Nullable;

import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.io.util.PooledDirectDataOutputBuffer;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.memory.HeapCloner;

/// Output sink for live trie entries emitted by [TrieLocalReadExecutor] and [TrieSaiLocalReadExecutor].
///
/// Supports three modes without building an `InMemoryTrie`:
/// - [DigestSink]: hashes forward entries directly into XXH3-128 without serializing bytes.
/// - [StreamingSink]: streams forward or single-partition reverse entries directly into [ForwardOnDiskTrieWriter]
///   over a limit-sized [PooledDirectDataOutputBuffer], writing leaf cells directly without staging copies.
/// - [SortedBatchSink]: collects out-of-order entries (reversed range reads, SAI reads, or stats-miss fallback),
///   sorts them in ascending byte-comparable order, and streams them through [ForwardOnDiskTrieWriter].
abstract class TrieLiveSink implements AutoCloseable
{
    static final class FinishedTrie
    {
        final RefCountedTrieBuffer buffer;
        final long rootPos;
        final EncodingStats encodingStats;

        FinishedTrie(RefCountedTrieBuffer buffer, long rootPos, EncodingStats encodingStats)
        {
            this.buffer = buffer;
            this.rootPos = rootPos;
            this.encodingStats = encodingStats;
        }
    }

    boolean suppressed;
    boolean hasAnyOutput;

    static int initialBufferCapacity(ReadCommand command)
    {
        int bytesLimit = command.limits().bytes();
        if (bytesLimit != DataLimits.NO_LIMIT)
            return Math.min(64 * 1024, Math.max(4096, bytesLimit));
        int rowLimit = command.limits().count();
        if (rowLimit == DataLimits.NO_LIMIT)
            return 16 * 1024;
        return Math.min(64 * 1024, Math.max(4096, rowLimit * 256));
    }

    static TrieLiveSink create(ReadCommand command,
                               TableMetadata meta,
                               boolean singlePartition,
                               boolean digestOnly,
                               boolean allowStreaming,
                               EncodingStats streamingStats)
    {
        boolean forwardStreaming = allowStreaming && !command.isReversed();
        if (digestOnly)
            return forwardStreaming ? new DigestSink() : new SortedBatchSink(command, meta);
        if (forwardStreaming)
            return new StreamingSink(command, meta, streamingStats, Direction.FORWARD);
        if (allowStreaming && singlePartition && command.isReversed())
            return new StreamingSink(command, meta, streamingStats, Direction.REVERSE);
        return new SortedBatchSink(command, meta);
    }

    static StreamingSink streaming(ReadCommand command, TableMetadata meta, EncodingStats streamingStats)
    {
        return new StreamingSink(command, meta, streamingStats, Direction.FORWARD);
    }

    /// True if cells passed to this sink are retained as objects past the cursor step and therefore need cloning
    /// when backed by a memtable or borrowed direct SSTable slice.
    abstract boolean retainsLiveObjects();

    /// True if this sink accepts raw encoded payloads from an SSTable matching [#streamingStats()].
    boolean supportsRawPassThrough()
    {
        return false;
    }

    /// True if this sink streams entries in descending key order (single-partition reversed reads).
    boolean isReverseStreaming()
    {
        return false;
    }

    @Nullable
    EncodingStats streamingStats()
    {
        return null;
    }

    abstract void put(@Nullable byte[] prefix, byte[] keyBytes, int keyLen, Object value, boolean isLeaf);

    void putRaw(@Nullable byte[] prefix, byte[] keyBytes, int keyLen, ByteBuffer raw, boolean isLeaf)
    {
        throw new UnsupportedOperationException("Raw pass-through not supported by " + getClass().getSimpleName());
    }

    abstract FinishedTrie finishData();

    abstract ByteBuffer finishDigest(UUID schemaVersion,
                                     boolean hasMoreData,
                                     int rowCount,
                                     ByteBuffer[] staticColNames,
                                     int[] staticColIndexes,
                                     ByteBuffer[] regularColNames,
                                     int[] regularColIndexes,
                                     TrieReadResponse.DeletionSummary summary);

    @Override
    public void close()
    {
    }

    static final class DigestSink extends TrieLiveSink
    {
        private final TrieReadResponse.LiveDigestAccumulator digest = new TrieReadResponse.LiveDigestAccumulator();

        @Override
        boolean retainsLiveObjects()
        {
            return false;
        }

        @Override
        void put(@Nullable byte[] prefix, byte[] keyBytes, int keyLen, Object value, boolean isLeaf)
        {
            if (suppressed)
                return;
            hasAnyOutput = true;
            digest.add(prefix, keyBytes, keyLen, value);
        }

        @Override
        FinishedTrie finishData()
        {
            throw new IllegalStateException("DigestSink cannot build a data response");
        }

        @Override
        ByteBuffer finishDigest(UUID schemaVersion,
                                boolean hasMoreData,
                                int rowCount,
                                ByteBuffer[] staticColNames,
                                int[] staticColIndexes,
                                ByteBuffer[] regularColNames,
                                int[] regularColIndexes,
                                TrieReadResponse.DeletionSummary summary)
        {
            return digest.finish(schemaVersion, hasMoreData, rowCount,
                                 staticColNames, staticColIndexes,
                                 regularColNames, regularColIndexes, summary);
        }
    }

    static final class StreamingSink extends TrieLiveSink
    {
        private final ReadCommand command;
        private final TableMetadata meta;
        private final EncodingStats streamingStats;
        private final Direction direction;
        private final TrieTableSerDe.ContentSerDe serDe;
        @Nullable
        private PooledDirectDataOutputBuffer out;
        @Nullable
        private ForwardOnDiskTrieWriter<Object> writer;
        @Nullable
        private SortedBatchSink fallback;
        private byte[] keyBuf = new byte[128];

        StreamingSink(ReadCommand command, TableMetadata meta, EncodingStats streamingStats, Direction direction)
        {
            this.command = command;
            this.meta = meta;
            this.streamingStats = streamingStats;
            this.direction = direction;
            SerializationHeader header = new SerializationHeader(false, meta, meta.regularAndStaticColumns(), streamingStats);
            this.serDe = new TrieTableSerDe.ContentSerDe(header);
            this.out = new PooledDirectDataOutputBuffer(initialBufferCapacity(command));
            try
            {
                this.writer = new ForwardOnDiskTrieWriter<>(this.out, this.serDe, direction);
            }
            catch (Throwable t)
            {
                this.out.close();
                this.out = null;
                throw t;
            }
        }

        @Override
        boolean retainsLiveObjects()
        {
            return fallback != null;
        }

        @Override
        boolean supportsRawPassThrough()
        {
            return fallback == null && direction == Direction.FORWARD;
        }

        @Override
        boolean isReverseStreaming()
        {
            return direction == Direction.REVERSE;
        }

        @Override
        EncodingStats streamingStats()
        {
            return streamingStats;
        }

        @Override
        void put(@Nullable byte[] prefix, byte[] keyBytes, int keyLen, Object value, boolean isLeaf)
        {
            if (suppressed)
                return;
            hasAnyOutput = true;
            if (fallback != null)
            {
                if (value instanceof CellData && ((CellData<?, ?>) value).buffer().isDirect())
                    value = ((CellData<?, ?>) value).clone(HeapCloner.instance);
                fallback.put(prefix, keyBytes, keyLen, value, isLeaf);
                return;
            }
            if (!fitsStreamingStats(value))
            {
                spillToSortedBatch();
                if (value instanceof CellData)
                    value = ((CellData<?, ?>) value).clone(HeapCloner.instance);
                fallback.put(prefix, keyBytes, keyLen, value, isLeaf);
                return;
            }
            byte[] key = combineKey(prefix, keyBytes, keyLen);
            int fullLen = prefix != null ? prefix.length + keyLen : keyLen;
            try
            {
                if (isLeaf)
                    writer.addLeaf(key, fullLen, value);
                else
                    writer.add(key, fullLen, value);
            }
            catch (IOException e)
            {
                throw new IllegalStateException("Failed to serialize live trie response", e);
            }
        }

        @Override
        void putRaw(@Nullable byte[] prefix, byte[] keyBytes, int keyLen, ByteBuffer raw, boolean isLeaf)
        {
            if (suppressed)
                return;
            hasAnyOutput = true;
            assert fallback == null && writer != null;
            byte[] key = combineKey(prefix, keyBytes, keyLen);
            int fullLen = prefix != null ? prefix.length + keyLen : keyLen;
            try
            {
                if (isLeaf)
                    writer.addRawLeaf(key, fullLen, raw, raw.position(), raw.remaining());
                else
                    writer.addRaw(key, fullLen, raw, raw.position(), raw.remaining());
            }
            catch (IOException e)
            {
                throw new IllegalStateException("Failed to serialize raw live trie response", e);
            }
        }

        private byte[] combineKey(@Nullable byte[] prefix, byte[] keyBytes, int keyLen)
        {
            if (prefix == null || prefix.length == 0)
                return keyBytes;
            int length = prefix.length + keyLen;
            if (keyBuf.length < length)
                keyBuf = new byte[Math.max(length, keyBuf.length * 2)];
            System.arraycopy(prefix, 0, keyBuf, 0, prefix.length);
            System.arraycopy(keyBytes, 0, keyBuf, prefix.length, keyLen);
            return keyBuf;
        }

        private boolean fitsStreamingStats(Object value)
        {
            if (value instanceof CellData)
            {
                CellData<?, ?> cell = (CellData<?, ?>) value;
                if (cell.timestamp() < streamingStats.minTimestamp)
                    return false;
                if (cell.isExpiring() && cell.ttl() < streamingStats.minTTL)
                    return false;
                if (cell.isExpiring() || cell.isTombstone())
                    return fitsDeletionTime(cell.localDeletionTime());
                return true;
            }
            if (value instanceof LivenessInfo)
            {
                LivenessInfo info = (LivenessInfo) value;
                if (info.isEmpty())
                    return true;
                if (info.timestamp() < streamingStats.minTimestamp)
                    return false;
                if (info.isExpiring() && info.ttl() < streamingStats.minTTL)
                    return false;
                return !info.isExpiring() || fitsDeletionTime(info.localExpirationTime());
            }
            return true;
        }

        private boolean fitsDeletionTime(long localDeletionTime)
        {
            long delta = localDeletionTime - streamingStats.minLocalDeletionTime;
            return delta >= 0 && delta <= Integer.MAX_VALUE;
        }

        private void spillToSortedBatch()
        {
            ForwardOnDiskTrieWriter<Object> w = writer;
            PooledDirectDataOutputBuffer o = out;
            writer = null;
            out = null;
            SortedBatchSink batch = new SortedBatchSink(command, meta);
            try (ForwardOnDiskTrieWriter<Object> cw = w; PooledDirectDataOutputBuffer co = o)
            {
                long root = cw.finish();
                if (root > 0)
                {
                    OnDiskTrie<Object> written = OnDiskTrie.open(co.buffer(), serDe, TrieBackedPartition.BYTE_COMPARABLE_VERSION, false, root);
                    for (Map.Entry<ByteComparable.Preencoded, Object> entry : written.entrySet())
                    {
                        byte[] key = entry.getKey().asByteComparableArray(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                        Object v = entry.getValue();
                        batch.put(null, key, key.length, v, v instanceof CellData);
                    }
                }
            }
            catch (IOException e)
            {
                throw new IllegalStateException("Failed to spill streamed live trie entries", e);
            }
            this.fallback = batch;
        }

        @Override
        FinishedTrie finishData()
        {
            if (fallback != null)
                return fallback.finishData();
            if (!hasAnyOutput)
                return new FinishedTrie(RefCountedTrieBuffer.EMPTY, 0L, EncodingStats.NO_STATS);
            long root;
            try
            {
                root = writer.finish();
            }
            catch (IOException e)
            {
                throw new IllegalStateException("Failed to serialize live trie response", e);
            }
            RefCountedTrieBuffer buf = out.getLength() > 0 ? RefCountedTrieBuffer.wrapPooled(out.detach()) : RefCountedTrieBuffer.EMPTY;
            return new FinishedTrie(buf, root, streamingStats);
        }

        @Override
        ByteBuffer finishDigest(UUID schemaVersion,
                                boolean hasMoreData,
                                int rowCount,
                                ByteBuffer[] staticColNames,
                                int[] staticColIndexes,
                                ByteBuffer[] regularColNames,
                                int[] regularColIndexes,
                                TrieReadResponse.DeletionSummary summary)
        {
            throw new IllegalStateException("StreamingSink is for data responses");
        }

        @Override
        public void close()
        {
            if (writer != null)
            {
                writer.close();
                writer = null;
            }
            if (out != null)
            {
                out.close();
                out = null;
            }
            if (fallback != null)
            {
                fallback.close();
                fallback = null;
            }
        }
    }

    static final class SortedBatchSink extends TrieLiveSink
    {
        private static final Comparator<Entry> BY_KEY =
            (a, b) -> FastByteOperations.compareUnsigned(a.key, 0, a.key.length, b.key, 0, b.key.length);

        private static final class Entry
        {
            final byte[] key;
            final Object value;
            final boolean isLeaf;

            Entry(byte[] key, Object value, boolean isLeaf)
            {
                this.key = key;
                this.value = value;
                this.isLeaf = isLeaf;
            }
        }

        private final ReadCommand command;
        private final TableMetadata meta;
        private final List<Entry> entries = new ArrayList<>();

        SortedBatchSink(ReadCommand command, TableMetadata meta)
        {
            this.command = command;
            this.meta = meta;
        }

        @Override
        boolean retainsLiveObjects()
        {
            return true;
        }

        @Override
        void put(@Nullable byte[] prefix, byte[] keyBytes, int keyLen, Object value, boolean isLeaf)
        {
            if (suppressed)
                return;
            hasAnyOutput = true;
            byte[] fullKey;
            if (prefix == null || prefix.length == 0)
            {
                fullKey = Arrays.copyOf(keyBytes, keyLen);
            }
            else
            {
                fullKey = new byte[prefix.length + keyLen];
                System.arraycopy(prefix, 0, fullKey, 0, prefix.length);
                System.arraycopy(keyBytes, 0, fullKey, prefix.length, keyLen);
            }
            entries.add(new Entry(fullKey, value, isLeaf));
        }

        private List<Entry> sortedDeduplicatedEntries()
        {
            entries.sort(BY_KEY);
            // Keep the last entry for duplicate keys (e.g. repeated partition markers or static rows across SAI candidates).
            int n = entries.size();
            List<Entry> dedup = new ArrayList<>(n);
            for (int i = 0; i < n; i++)
            {
                Entry e = entries.get(i);
                if (i + 1 < n && Arrays.equals(e.key, entries.get(i + 1).key))
                    continue;
                dedup.add(e);
            }
            return dedup;
        }

        @Override
        FinishedTrie finishData()
        {
            if (!hasAnyOutput || entries.isEmpty())
                return new FinishedTrie(RefCountedTrieBuffer.EMPTY, 0L, EncodingStats.NO_STATS);

            List<Entry> sorted = sortedDeduplicatedEntries();
            EncodingStats.Collector collector = new EncodingStats.Collector();
            for (int i = 0; i < sorted.size(); i++)
            {
                Object v = sorted.get(i).value;
                if (v instanceof CellData)
                    collector.update((CellData<?, ?>) v);
                else if (v instanceof LivenessInfo && !((LivenessInfo) v).isEmpty())
                    collector.update((LivenessInfo) v);
            }
            EncodingStats stats = collector.get();
            SerializationHeader header = new SerializationHeader(false, meta, meta.regularAndStaticColumns(), stats);
            TrieTableSerDe.ContentSerDe serDe = new TrieTableSerDe.ContentSerDe(header);
            try (PooledDirectDataOutputBuffer out = new PooledDirectDataOutputBuffer(initialBufferCapacity(command));
                 ForwardOnDiskTrieWriter<Object> writer = new ForwardOnDiskTrieWriter<>(out, serDe))
            {
                for (int i = 0; i < sorted.size(); i++)
                {
                    Entry e = sorted.get(i);
                    if (e.isLeaf)
                        writer.addLeaf(e.key, e.key.length, e.value);
                    else
                        writer.add(e.key, e.key.length, e.value);
                }
                long root = writer.finish();
                RefCountedTrieBuffer buf = out.getLength() > 0 ? RefCountedTrieBuffer.wrapPooled(out.detach()) : RefCountedTrieBuffer.EMPTY;
                return new FinishedTrie(buf, root, stats);
            }
            catch (IOException e)
            {
                throw new IllegalStateException("Failed to serialize sorted live trie response", e);
            }
        }

        @Override
        ByteBuffer finishDigest(UUID schemaVersion,
                                boolean hasMoreData,
                                int rowCount,
                                ByteBuffer[] staticColNames,
                                int[] staticColIndexes,
                                ByteBuffer[] regularColNames,
                                int[] regularColIndexes,
                                TrieReadResponse.DeletionSummary summary)
        {
            TrieReadResponse.LiveDigestAccumulator digest = new TrieReadResponse.LiveDigestAccumulator();
            if (hasAnyOutput && !entries.isEmpty())
            {
                List<Entry> sorted = sortedDeduplicatedEntries();
                for (int i = 0; i < sorted.size(); i++)
                {
                    Entry e = sorted.get(i);
                    digest.add(null, e.key, e.key.length, e.value);
                }
            }
            return digest.finish(schemaVersion, hasMoreData, rowCount,
                                 staticColNames, staticColIndexes,
                                 regularColNames, regularColIndexes, summary);
        }
    }
}
