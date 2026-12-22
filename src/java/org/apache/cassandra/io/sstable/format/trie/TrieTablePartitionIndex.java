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
import java.util.Arrays;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.compress.EncryptedSequentialWriter;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataPosition;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.TailOverridingRebufferer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Throwables;

/// The partition index of a [TrieTableFormat] sstable, `Partitions.db`, and the layout of the partitions it indexes in
/// `Data.db`.
///
/// `Data.db` holds the partitions in ascending key order, each a contiguous frame:
/// ```
/// int FRAME_MAGIC, unsigned short keyLength, key bytes          (header)
/// the partition's deletion-aware trie, its root last
/// long frameLength, int crc32c, int FRAME_END_MAGIC              (trailer, at the position of the root)
/// ```
/// where `frameLength` is the distance from the start of the frame to the position of the root, and the checksum covers
/// the header and the trie. All pointers of the trie are distances back from a node, so a frame stays valid wherever
/// it is placed.
///
/// `Partitions.db` starts with the trie of the partition keys, written as the partitions are finished. The entry of
/// each key stands for the root of its partition's trie in `Data.db`: the readers see the two files as a single address
/// space, in which `Data.db` takes the positions below [#PARTITIONS_BASE] and `Partitions.db` the ones from it, so the
/// index and the partitions form one deletion-aware trie of the whole sstable. Its nodes are followed by a table of
/// sampled keys (see [Samples]) and the [TrieTableFooter].
///
/// As it holds the partition keys, `Partitions.db` is encrypted if `Data.db` is, page by page like the indexes of
/// [org.apache.cassandra.io.sstable.format.bti.BtiFormat] (see [PageLayout]).
public final class TrieTablePartitionIndex
{
    /// The position `Partitions.db` starts at in the address space the readers see. `Data.db` must be shorter.
    public static final long PARTITIONS_BASE = 1L << 47;

    public static final int FRAME_MAGIC = 0x54525046;       // "TRPF"
    public static final int FRAME_END_MAGIC = 0x54525045;   // "TRPE"
    public static final int FRAME_TRAILER_SIZE = 16;

    /// The number of samples above which every other sample is dropped and the sampling interval doubled.
    static final int MAX_SAMPLES = 1 << 17;

    /// Hard ceiling on total sample key bytes so the serialized sample table fits comfortably in one Java array.
    static final long MAX_SAMPLE_KEY_BYTES = (Integer.MAX_VALUE - 8) / 2;

    /// The most bytes the keys of the samples of an sstable take: derived from `index_summary_capacity`, falling back
    /// to Cassandra's default 5% of heap when configured as zero, and capped at [#MAX_SAMPLE_KEY_BYTES].
    static long maxSampleKeyBytes()
    {
        long capacity = DatabaseDescriptor.getIndexSummaryCapacityInMiB() << 20;
        if (capacity <= 0)
            capacity = Math.max(1L, (long) (Runtime.getRuntime().totalMemory() * 0.05 / (1L << 20))) << 20;
        return Math.min(capacity, MAX_SAMPLE_KEY_BYTES);
    }

    /// Maximum serialized size of the sample table on disk, bounding allocation before CRC validation.
    static int maxSamplesSerializedBytes()
    {
        // Per sample: at most 9B ordinal + 9B position + 3B key length (plus key bytes).
        long maxBytes = MAX_SAMPLE_KEY_BYTES + (long) MAX_SAMPLES * 24L;
        return (int) Math.min(maxBytes, Integer.MAX_VALUE - 8);
    }

    private TrieTablePartitionIndex()
    {
    }

    static int frameHeaderSize(int keyLength)
    {
        return 4 + 2 + keyLength;
    }

    /// Where the content of `Partitions.db` is in the file. Each page of an encrypted file ends with bytes used for the
    /// encryption. All positions in the index are content positions, which leave those out.
    static final class PageLayout
    {
        static final PageLayout PLAIN = new PageLayout(PageAware.PAGE_SIZE);

        private final int contentPerPage;

        private PageLayout(int contentPerPage)
        {
            this.contentPerPage = contentPerPage;
        }

        static PageLayout of(SequentialWriter file)
        {
            return new PageLayout(file.maxBytesInPage());
        }

        static PageLayout of(FileHandle file)
        {
            CompressionMetadata metadata = file.compressionMetadata().orElse(null);
            if (metadata == null || !metadata.isEncryptionOnly())
                return PLAIN;
            return new PageLayout(EncryptedSequentialWriter.maxBytesInPage(metadata.compressor().encryptionOnly()));
        }

        boolean isPlain()
        {
            return contentPerPage == PageAware.PAGE_SIZE;
        }

        long contentPosition(long filePosition)
        {
            return isPlain() ? filePosition
                             : filePosition / PageAware.PAGE_SIZE * contentPerPage + filePosition % PageAware.PAGE_SIZE;
        }

        long filePosition(long contentPosition)
        {
            return isPlain() ? contentPosition
                             : contentPosition / contentPerPage * PageAware.PAGE_SIZE + contentPosition % contentPerPage;
        }

        /// The number of bytes to add after `contentPosition` to fill its page. Only pages of encrypted files are filled.
        int paddingAt(long contentPosition)
        {
            return isPlain() ? 0 : (int) ((contentPerPage - contentPosition % contentPerPage) % contentPerPage);
        }
    }

    /// The content of `Partitions.db` at its content positions (see [PageLayout]).
    static RebuffererFactory contentOf(FileHandle partitionsFile)
    {
        PageLayout layout = PageLayout.of(partitionsFile);
        RebuffererFactory file = partitionsFile.rebuffererFactory();
        return layout.isPlain() ? file : new ContentRebuffererFactory(file, layout);
    }

    /// The trie of the partition keys alone, read from `Partitions.db` without touching `Data.db`: each entry gives the
    /// position of the root of its partition.
    static OnDiskTrie<Long> indexTrie(RebuffererFactory partitions, long root)
    {
        return OnDiskTrie.open(new CombinedRebuffererFactory(null, partitions),
                               INDEX_ENTRY_DESERIALIZER,
                               TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                               false,
                               root);
    }

    /// The entries of the index trie are the roots of the partitions in `Data.db`, which [#indexTrie] reads as empty
    /// leaves. The payload of an empty leaf ends where the leaf's code byte starts, one byte before the leaf's position.
    private static final OnDiskCursor.DataDeserializer<Long> INDEX_ENTRY_DESERIALIZER = (in, length) -> {
        if (length != 0)
            throw new IOException("Unexpected content of length " + length + " in a TrieTable partition index");
        return OnDiskCursor.position(in) + 1;
    };

    /// Receives the entries of the index trie.
    interface EntryConsumer
    {
        /// Returns false to stop the walk.
        boolean accept(byte[] keyPath, int keyPathLength, long rootPosition) throws IOException;
    }

    /// Gives `consumer` the entries of `index` in the given direction, with their keys.
    static void walk(Trie<Long> index, Direction direction, EntryConsumer consumer) throws IOException
    {
        try (Cursor<Long> cursor = index.cursor(direction))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            Long rootPosition = BasicCursor.content(cursor, cursor.getPositionAndAssertFresh());
            while (true)
            {
                if (rootPosition != null && !consumer.accept(path.keyBytes, path.keyPos, rootPosition))
                    return;
                rootPosition = cursor.advanceToContent(path);
                if (rootPosition == null)
                    return;
            }
        }
    }

    /// Writes `Partitions.db`. The partitions are given as they are finished, in ascending key order.
    static final class Writer implements AutoCloseable
    {
        private final SequentialWriter file;
        private final PageLayout layout;
        private final TrieTableOutput out;
        private final ForwardOnDiskTrieWriter<Void> trie;
        private final SamplesBuilder samples;
        private long count;

        Writer(SequentialWriter file, int sampleInterval)
        {
            this.file = file;
            this.layout = PageLayout.of(file);
            this.out = new TrieTableOutput(file, layout, PARTITIONS_BASE, false);
            this.trie = new ForwardOnDiskTrieWriter<>(out, (o, v) -> { throw new AssertionError(); });
            this.samples = new SamplesBuilder(Math.max(1, sampleInterval), maxSampleKeyBytes());
        }

        void add(byte[] keyPath, int keyPathLength, long rootPosition, ByteBuffer key, long dataStart) throws IOException
        {
            samples.maybeAdd(count, key, dataStart);
            trie.addPrewritten(keyPath, keyPathLength, rootPosition);
            ++count;
        }

        long count()
        {
            return count;
        }

        /// The content position in `Partitions.db` up to which it is flushed.
        long flushedPosition()
        {
            return layout.contentPosition(file.getLastFlushOffset());
        }

        /// Writes what readers of the entries added so far need after [#flushedPosition] to `tail`: what is not flushed
        /// and the nodes that are not finished. Returns the root of the index they form.
        long writeTail(DataOutputBuffer tail) throws IOException
        {
            tail.write(file.unflushedContent());
            return trie.finishPartial(new TrieTableOutput(tail, PageLayout.PLAIN, PARTITIONS_BASE + flushedPosition(), false));
        }

        Samples samplesSoFar()
        {
            return samples.build();
        }

        Mark mark()
        {
            return new Mark(file.mark(), trie.markPath(), count);
        }

        /// Drops the entries added after `mark`.
        void resetAndTruncate(Mark mark)
        {
            file.resetAndTruncate(mark.filePosition);
            trie.restorePath(mark.path);
            samples.truncate(mark.count);
            count = mark.count;
        }

        /// Writes the rest of the index, the sample table and the footer, and returns the footer.
        TrieTableFooter complete(TrieTableFooter.Builder footer) throws IOException
        {
            long root = trie.finish();
            long samplesOffset = layout.contentPosition(file.position());
            byte[] sampleBytes = samples.serialize();
            file.write(sampleBytes);
            CRC32C crc = new CRC32C();
            crc.update(sampleBytes, 0, sampleBytes.length);
            return footer.rootPosition(root)
                         .partitionCount(count)
                         .samples(samplesOffset, sampleBytes.length, samples.count, samples.interval, (int) crc.getValue())
                         .write(file);
        }

        @Override
        public void close()
        {
            trie.close();
        }
    }

    static final class Mark
    {
        final DataPosition filePosition;
        final ForwardOnDiskTrieWriter.PathMark path;
        final long count;

        Mark(DataPosition filePosition, ForwardOnDiskTrieWriter.PathMark path, long count)
        {
            this.filePosition = filePosition;
            this.path = path;
            this.count = count;
        }
    }

    /// Collects every `interval`-th partition's key, ordinal and position, halving the samples and doubling the interval
    /// when there are more than [#MAX_SAMPLES] or their keys take more than the given number of bytes.
    static final class SamplesBuilder
    {
        private final long maxKeyBytes;
        private int interval;
        private int count;
        private long[] ordinals = new long[16];
        private long[] positions = new long[16];
        private int[] keyEnds = new int[16];
        private byte[] keys = new byte[256];

        SamplesBuilder(int interval, long maxKeyBytes)
        {
            this.interval = interval;
            this.maxKeyBytes = Math.max(maxKeyBytes, FBUtilities.MAX_UNSIGNED_SHORT);
        }

        void maybeAdd(long ordinal, ByteBuffer key, long position)
        {
            if (ordinal % interval != 0)
                return;
            int length = key.remaining();
            if (count == MAX_SAMPLES || keyBytes() + length > maxKeyBytes)
            {
                do
                {
                    downsample();
                }
                while (count > 1 && keyBytes() + length > maxKeyBytes);
                if (ordinal % interval != 0)
                    return;
            }
            if (count == ordinals.length)
            {
                ordinals = Arrays.copyOf(ordinals, count * 2);
                positions = Arrays.copyOf(positions, count * 2);
                keyEnds = Arrays.copyOf(keyEnds, count * 2);
            }
            int start = keyBytes();
            if (keys.length < start + length)
                keys = Arrays.copyOf(keys, (int) Math.min(Math.max(start + length, keys.length * 2L), Math.max(maxKeyBytes, start + length)));
            ByteBufferUtil.copyBytes(key, key.position(), keys, start, length);
            ordinals[count] = ordinal;
            positions[count] = position;
            keyEnds[count] = start + length;
            ++count;
        }

        private int keyBytes()
        {
            return count == 0 ? 0 : keyEnds[count - 1];
        }

        /// Drops the samples of the partitions from ordinal `count` on.
        void truncate(long count)
        {
            while (this.count > 0 && ordinals[this.count - 1] >= count)
                --this.count;
        }

        private void downsample()
        {
            int kept = 0;
            int keyEnd = 0;
            for (int i = 0; i < count; i += 2)
            {
                int start = i == 0 ? 0 : keyEnds[i - 1];
                int length = keyEnds[i] - start;
                System.arraycopy(keys, start, keys, keyEnd, length);
                keyEnd += length;
                ordinals[kept] = ordinals[i];
                positions[kept] = positions[i];
                keyEnds[kept] = keyEnd;
                ++kept;
            }
            count = kept;
            interval *= 2;
        }

        byte[] serialize() throws IOException
        {
            try (DataOutputBuffer buffer = new DataOutputBuffer())
            {
                for (int i = 0; i < count; ++i)
                {
                    int start = i == 0 ? 0 : keyEnds[i - 1];
                    buffer.writeUnsignedVInt(ordinals[i]);
                    buffer.writeUnsignedVInt(positions[i]);
                    buffer.writeUnsignedVInt32(keyEnds[i] - start);
                    buffer.write(keys, start, keyEnds[i] - start);
                }
                return buffer.toByteArray();
            }
        }

        Samples build()
        {
            int keyLength = count == 0 ? 0 : keyEnds[count - 1];
            return new Samples(interval,
                               Arrays.copyOf(ordinals, count),
                               Arrays.copyOf(positions, count),
                               Arrays.copyOf(keyEnds, count),
                               Arrays.copyOf(keys, keyLength));
        }
    }

    /// The sampled partitions of an sstable: every `interval`-th partition's key, its ordinal in the sstable, and the
    /// position of its frame in `Data.db`. Keys are in ascending order, and so are the ordinals and positions.
    public static final class Samples
    {
        static final Samples EMPTY = new Samples(1, new long[0], new long[0], new int[0], new byte[0]);

        final int interval;
        private final long[] ordinals;
        private final long[] positions;
        private final int[] keyEnds;
        private final byte[] keys;

        Samples(int interval, long[] ordinals, long[] positions, int[] keyEnds, byte[] keys)
        {
            this.interval = interval;
            this.ordinals = ordinals;
            this.positions = positions;
            this.keyEnds = keyEnds;
            this.keys = keys;
        }

        static Samples deserialize(byte[] bytes, int count, int interval) throws IOException
        {
            long[] ordinals = new long[count];
            long[] positions = new long[count];
            int[] keyEnds = new int[count];
            byte[] keys = new byte[bytes.length];
            int keyEnd = 0;
            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                for (int i = 0; i < count; ++i)
                {
                    ordinals[i] = in.readUnsignedVInt();
                    positions[i] = in.readUnsignedVInt();
                    int length = in.readUnsignedVInt32();
                    if (length > bytes.length - keyEnd)
                        throw new IOException("Invalid key length " + length + " in TrieTable sample " + i);
                    in.readFully(keys, keyEnd, length);
                    keyEnd += length;
                    keyEnds[i] = keyEnd;
                    if (i > 0 && (ordinals[i] <= ordinals[i - 1] || positions[i] <= positions[i - 1]))
                        throw new IOException("TrieTable samples out of order at " + i);
                }
                if (in.available() > 0)
                    throw new IOException("Unexpected bytes after TrieTable samples");
            }
            return new Samples(interval, ordinals, positions, keyEnds, Arrays.copyOf(keys, keyEnd));
        }

        public int size()
        {
            return ordinals.length;
        }

        public long ordinal(int i)
        {
            return ordinals[i];
        }

        public long position(int i)
        {
            return positions[i];
        }

        public ByteBuffer key(int i)
        {
            int start = i == 0 ? 0 : keyEnds[i - 1];
            return ByteBuffer.wrap(keys, start, keyEnds[i] - start).slice();
        }

        public DecoratedKey decoratedKey(int i, IPartitioner partitioner)
        {
            return partitioner.decorateKey(key(i));
        }

        /// The number of samples whose key is before `position`, or also equal to it if `inclusive`.
        public int countBefore(PartitionPosition position, boolean inclusive, IPartitioner partitioner)
        {
            if (position.isMinimum())
                return 0;
            int low = 0;
            int high = size();
            while (low < high)
            {
                int mid = (low + high) >>> 1;
                int cmp = decoratedKey(mid, partitioner).compareTo(position);
                if (cmp < 0 || (cmp == 0 && inclusive))
                    low = mid + 1;
                else
                    high = mid;
            }
            return low;
        }

        public long heapSize()
        {
            return 8L * (ordinals.length + positions.length) + 4L * keyEnds.length + keys.length;
        }
    }

    /// The address space of a [TrieTableFormat] sstable: `Data.db` below [#PARTITIONS_BASE] and `Partitions.db` from it.
    /// Without a data file, the positions below the base read as zeros, i.e. as empty leaf nodes, which is how
    /// [#indexTrie] reads the index without the partitions.
    static final class CombinedRebuffererFactory implements RebuffererFactory
    {
        @Nullable
        private final RebuffererFactory data;
        private final RebuffererFactory partitions;
        private final boolean bypassCache;

        CombinedRebuffererFactory(@Nullable RebuffererFactory data, RebuffererFactory partitions)
        {
            this(data, partitions, false);
        }

        CombinedRebuffererFactory(@Nullable RebuffererFactory data, RebuffererFactory partitions, boolean bypassCache)
        {
            this.data = data;
            this.partitions = partitions;
            this.bypassCache = bypassCache;
        }

        @Override
        public Rebufferer instantiateRebufferer(boolean isScan)
        {
            return new CombinedRebufferer(this, isScan, bypassCache);
        }

        @Override
        public Rebufferer instantiateUncachedRebufferer()
        {
            return new CombinedRebufferer(this, false, true);
        }

        @Override
        public boolean supportsConcurrentHolders(boolean isScan)
        {
            boolean uncached = bypassCache || isScan;
            return (data == null || data.supportsConcurrentHolders(uncached))
                   && partitions.supportsConcurrentHolders(uncached);
        }

        Rebufferer instantiateData(boolean isScan, boolean uncached)
        {
            return uncached ? data.instantiateUncachedRebufferer() : data.instantiateRebufferer(isScan);
        }

        Rebufferer instantiatePartitions(boolean isScan, boolean uncached)
        {
            return uncached ? partitions.instantiateUncachedRebufferer() : partitions.instantiateRebufferer(isScan);
        }

        long partitionsLength()
        {
            return partitions.fileLength();
        }

        @Override
        public int chunkSize()
        {
            return data != null ? data.chunkSize() : partitions.chunkSize();
        }

        @Override
        public void invalidateIfCached(long position)
        {
            if (position >= PARTITIONS_BASE)
                partitions.invalidateIfCached(position - PARTITIONS_BASE);
            else if (data != null)
                data.invalidateIfCached(position);
        }

        @Override
        public void close()
        {
            // The files belong to the reader.
        }

        @Override
        public ChannelProxy channel()
        {
            throw new UnsupportedOperationException("A TrieTable sstable is read from two files");
        }

        @Override
        public long fileLength()
        {
            return PARTITIONS_BASE + partitionsLength();
        }

        @Override
        public double getCrcCheckChance()
        {
            return data != null ? data.getCrcCheckChance() : partitions.getCrcCheckChance();
        }

        @Override
        public long adjustPosition(long position)
        {
            return position;
        }

        @Override
        public long positionForSkip(long currentPosition, int bytesToSkip)
        {
            return currentPosition + bytesToSkip;
        }

        @Override
        public long remainingBytes(long position)
        {
            return Math.max(0, fileLength() - position);
        }
    }

    /// A view of `Partitions.db` that changes what or where is read. The file belongs to the reader.
    private abstract static class PartitionsView implements RebuffererFactory
    {
        final RebuffererFactory file;

        PartitionsView(RebuffererFactory file)
        {
            this.file = file;
        }

        @Override
        public int chunkSize()
        {
            return file.chunkSize();
        }

        @Override
        public void invalidateIfCached(long position)
        {
            file.invalidateIfCached(position);
        }

        @Override
        public void close()
        {
        }

        @Override
        public ChannelProxy channel()
        {
            return file.channel();
        }

        @Override
        public double getCrcCheckChance()
        {
            return file.getCrcCheckChance();
        }

        @Override
        public long adjustPosition(long position)
        {
            return position;
        }

        @Override
        public long positionForSkip(long currentPosition, int bytesToSkip)
        {
            return currentPosition + bytesToSkip;
        }

        @Override
        public long remainingBytes(long position)
        {
            return Math.max(0, fileLength() - position);
        }
    }

    /// The content of an encrypted `Partitions.db`, at its content positions (see [PageLayout]).
    private static final class ContentRebuffererFactory extends PartitionsView
    {
        private final PageLayout layout;

        ContentRebuffererFactory(RebuffererFactory file, PageLayout layout)
        {
            super(file);
            this.layout = layout;
        }

        @Override
        public Rebufferer instantiateRebufferer(boolean isScan)
        {
            return new ContentRebufferer(file.instantiateRebufferer(isScan), layout);
        }

        @Override
        public Rebufferer instantiateUncachedRebufferer()
        {
            return new ContentRebufferer(file.instantiateUncachedRebufferer(), layout);
        }

        @Override
        public boolean supportsConcurrentHolders(boolean isScan)
        {
            return file.supportsConcurrentHolders(isScan);
        }

        @Override
        public void invalidateIfCached(long position)
        {
            file.invalidateIfCached(layout.filePosition(position));
        }

        @Override
        public long fileLength()
        {
            return layout.contentPosition(file.fileLength());
        }
    }

    private static final class ContentRebufferer implements Rebufferer
    {
        private final Rebufferer file;
        private final PageLayout layout;

        ContentRebufferer(Rebufferer file, PageLayout layout)
        {
            this.file = file;
            this.layout = layout;
        }

        @Override
        public BufferHolder rebuffer(long position)
        {
            BufferHolder holder = file.rebuffer(layout.filePosition(position));
            return new OffsetBufferHolder(holder, layout.contentPosition(holder.offset()) - holder.offset());
        }

        @Override
        public boolean supportsConcurrentHolders()
        {
            return file.supportsConcurrentHolders();
        }

        @Override
        public void closeReader()
        {
            file.closeReader();
        }

        @Override
        public void close()
        {
            file.close();
        }

        @Override
        public ChannelProxy channel()
        {
            return file.channel();
        }

        @Override
        public long fileLength()
        {
            return layout.contentPosition(file.fileLength());
        }

        @Override
        public double getCrcCheckChance()
        {
            return file.getCrcCheckChance();
        }

        @Override
        public long adjustPosition(long position)
        {
            return position;
        }

        @Override
        public long positionForSkip(long currentPosition, int bytesToSkip)
        {
            return currentPosition + bytesToSkip;
        }

        @Override
        public long remainingBytes(long position)
        {
            return Math.max(0, fileLength() - position);
        }
    }

    /// The part of `Partitions.db` that is written up to `cutoff`, followed by `tail`, what an sstable opened early
    /// needs that is not written yet.
    static final class TailRebuffererFactory extends PartitionsView
    {
        private final ByteBuffer tail;
        private final long cutoff;

        TailRebuffererFactory(RebuffererFactory file, ByteBuffer tail, long cutoff)
        {
            super(file);
            this.tail = tail;
            this.cutoff = cutoff;
        }

        @Override
        public Rebufferer instantiateRebufferer(boolean isScan)
        {
            return new TailOverridingRebufferer(file.instantiateRebufferer(isScan), cutoff, tail);
        }

        @Override
        public Rebufferer instantiateUncachedRebufferer()
        {
            return new TailOverridingRebufferer(file.instantiateUncachedRebufferer(), cutoff, tail);
        }

        @Override
        public long fileLength()
        {
            return cutoff + tail.limit();
        }
    }

    /// The index of an sstable opened without validation, as for a scrub, when it cannot be read: every read of it
    /// fails with the cause.
    static final class UnreadableRebuffererFactory extends PartitionsView
    {
        private final Throwable cause;

        UnreadableRebuffererFactory(RebuffererFactory file, Throwable cause)
        {
            super(file);
            this.cause = cause;
        }

        @Override
        public Rebufferer instantiateRebufferer(boolean isScan)
        {
            throw new CorruptSSTableException(cause, file.channel().filePath());
        }

        @Override
        public void invalidateIfCached(long position)
        {
        }

        @Override
        public long fileLength()
        {
            return 0;
        }
    }

    private static final ByteBuffer ZEROS = ByteBuffer.allocateDirect(64);

    /// Reads from the rebufferer of the file a position is in, taking each only when first needed.
    private static final class CombinedRebufferer implements Rebufferer
    {
        private final CombinedRebuffererFactory factory;
        private final boolean isScan;
        private final boolean uncached;
        private Rebufferer data;
        private Rebufferer partitions;

        CombinedRebufferer(CombinedRebuffererFactory factory, boolean isScan, boolean uncached)
        {
            this.factory = factory;
            this.isScan = isScan;
            this.uncached = uncached;
        }

        @Override
        public BufferHolder rebuffer(long position)
        {
            if (position >= PARTITIONS_BASE)
            {
                if (partitions == null)
                    partitions = factory.instantiatePartitions(isScan, uncached);
                return new OffsetBufferHolder(partitions.rebuffer(position - PARTITIONS_BASE), PARTITIONS_BASE);
            }
            if (factory.data != null)
            {
                if (data == null)
                    data = factory.instantiateData(isScan, uncached);
                return data.rebuffer(position);
            }
            return new ZeroBufferHolder(Math.max(0, position - ZEROS.capacity() + 1));
        }

        @Override
        public boolean supportsConcurrentHolders()
        {
            return factory.supportsConcurrentHolders(uncached || isScan);
        }

        @Override
        public void closeReader()
        {
            Rebufferer d = data;
            Rebufferer p = partitions;
            data = null;
            partitions = null;
            Throwable err = null;
            if (d != null)
                err = Throwables.perform(err, d::closeReader);
            if (p != null)
                err = Throwables.perform(err, p::closeReader);
            Throwables.maybeFail(err);
        }

        @Override
        public void close()
        {
            closeReader();
        }

        @Override
        public ChannelProxy channel()
        {
            return factory.channel();
        }

        @Override
        public long fileLength()
        {
            return factory.fileLength();
        }

        @Override
        public double getCrcCheckChance()
        {
            return factory.getCrcCheckChance();
        }

        @Override
        public long adjustPosition(long position)
        {
            return position;
        }

        @Override
        public long positionForSkip(long currentPosition, int bytesToSkip)
        {
            return currentPosition + bytesToSkip;
        }

        @Override
        public long remainingBytes(long position)
        {
            return factory.remainingBytes(position);
        }
    }

    private static final class OffsetBufferHolder implements Rebufferer.BufferHolder
    {
        private final Rebufferer.BufferHolder delegate;
        private final long baseOffset;

        OffsetBufferHolder(Rebufferer.BufferHolder delegate, long baseOffset)
        {
            this.delegate = delegate;
            this.baseOffset = baseOffset;
        }

        @Override
        public ByteBuffer buffer()
        {
            return delegate.buffer();
        }

        @Override
        public long offset()
        {
            return delegate.offset() + baseOffset;
        }

        @Override
        public void release()
        {
            delegate.release();
        }
    }

    private static final class ZeroBufferHolder implements Rebufferer.BufferHolder
    {
        private final long offset;

        ZeroBufferHolder(long offset)
        {
            this.offset = offset;
        }

        @Override
        public ByteBuffer buffer()
        {
            return ZEROS.duplicate();
        }

        @Override
        public long offset()
        {
            return offset;
        }

        @Override
        public void release()
        {
        }
    }

    /// Small ref-counted MRU chunk cache private to a single uncached scan so short-lived child cursors
    /// (e.g. per-row readers on [TrieTableScanner]) reuse already-read chunks without polluting [ChunkCache].
    static final class ScanChunkCache implements RebuffererFactory, AutoCloseable
    {
        private static final int CAPACITY = 8;

        private final RebuffererFactory delegate;
        private final Slot[] slots = new Slot[CAPACITY];
        private int size;
        private boolean closed;

        private final Rebufferer view = new Rebufferer()
        {
            @Override
            public BufferHolder rebuffer(long position)
            {
                return ScanChunkCache.this.rebuffer(position);
            }

            @Override
            public boolean supportsConcurrentHolders()
            {
                return true;
            }

            @Override
            public void closeReader()
            {
            }

            @Override
            public void close()
            {
            }

            @Override
            public ChannelProxy channel()
            {
                return delegate.channel();
            }

            @Override
            public long fileLength()
            {
                return delegate.fileLength();
            }

            @Override
            public double getCrcCheckChance()
            {
                return delegate.getCrcCheckChance();
            }

            @Override
            public long adjustPosition(long position)
            {
                return delegate.adjustPosition(position);
            }

            @Override
            public long positionForSkip(long currentPosition, int bytesToSkip)
            {
                return delegate.positionForSkip(currentPosition, bytesToSkip);
            }

            @Override
            public long remainingBytes(long position)
            {
                return delegate.remainingBytes(position);
            }
        };

        ScanChunkCache(RebuffererFactory delegate)
        {
            this.delegate = delegate;
        }

        @Override
        public Rebufferer instantiateRebufferer(boolean isScan)
        {
            return view;
        }

        @Override
        public Rebufferer instantiateUncachedRebufferer()
        {
            return view;
        }

        @Override
        public boolean supportsConcurrentHolders(boolean isScan)
        {
            return true;
        }

        @Override
        public int chunkSize()
        {
            return delegate.chunkSize();
        }

        @Override
        public void invalidateIfCached(long position)
        {
            delegate.invalidateIfCached(position);
        }

        @Override
        public ChannelProxy channel()
        {
            return delegate.channel();
        }

        @Override
        public long fileLength()
        {
            return delegate.fileLength();
        }

        @Override
        public double getCrcCheckChance()
        {
            return delegate.getCrcCheckChance();
        }

        @Override
        public long adjustPosition(long position)
        {
            return delegate.adjustPosition(position);
        }

        @Override
        public long positionForSkip(long currentPosition, int bytesToSkip)
        {
            return delegate.positionForSkip(currentPosition, bytesToSkip);
        }

        @Override
        public long remainingBytes(long position)
        {
            return delegate.remainingBytes(position);
        }

        Rebufferer.BufferHolder rebuffer(long position)
        {
            synchronized (this)
            {
                if (!closed)
                {
                    Slot hit = findAndPromote(position);
                    if (hit != null)
                    {
                        hit.refs++;
                        return new SlotHolder(hit);
                    }
                }
            }

            Rebufferer reb = delegate.instantiateUncachedRebufferer();
            Rebufferer.BufferHolder bh = null;
            int remaining;
            long offset;
            try
            {
                bh = reb.rebuffer(position);
                remaining = bh.buffer().remaining();
                offset = bh.offset();
            }
            catch (Throwable t)
            {
                if (bh != null)
                    Throwables.perform(t, bh::release);
                Throwables.perform(t, reb::closeReader);
                throw t;
            }

            if (remaining == 0)
                return new DirectHolder(reb, bh);

            long limit = offset + remaining;
            Slot toRelease = null;
            Rebufferer.BufferHolder result;
            synchronized (this)
            {
                if (closed)
                    return new DirectHolder(reb, bh);

                Slot existing = findAndPromote(position);
                if (existing != null)
                {
                    existing.refs++;
                    result = new SlotHolder(existing);
                    toRelease = new Slot(reb, bh, offset, limit, 0);
                }
                else
                {
                    Slot added = new Slot(reb, bh, offset, limit, 2);
                    if (size == CAPACITY)
                    {
                        Slot evicted = slots[CAPACITY - 1];
                        if (--evicted.refs == 0)
                            toRelease = evicted;
                        System.arraycopy(slots, 0, slots, 1, CAPACITY - 1);
                    }
                    else
                    {
                        if (size > 0)
                            System.arraycopy(slots, 0, slots, 1, size);
                        size++;
                    }
                    slots[0] = added;
                    result = new SlotHolder(added);
                }
            }
            if (toRelease != null)
            {
                try
                {
                    releaseSlot(toRelease);
                }
                catch (Throwable t)
                {
                    Throwables.perform(t, result::release);
                    throw t;
                }
            }
            return result;
        }

        private Slot findAndPromote(long position)
        {
            for (int i = 0; i < size; i++)
            {
                Slot s = slots[i];
                if (position >= s.offset && position < s.limit)
                {
                    if (i > 0)
                    {
                        System.arraycopy(slots, 0, slots, 1, i);
                        slots[0] = s;
                    }
                    return s;
                }
            }
            return null;
        }

        @Override
        public void close()
        {
            Slot[] toRelease;
            int count = 0;
            synchronized (this)
            {
                if (closed)
                    return;
                closed = true;
                toRelease = new Slot[size];
                for (int i = 0; i < size; i++)
                {
                    Slot s = slots[i];
                    slots[i] = null;
                    if (--s.refs == 0)
                        toRelease[count++] = s;
                }
                size = 0;
            }
            Throwable err = null;
            for (int i = 0; i < count; i++)
            {
                Slot s = toRelease[i];
                err = Throwables.perform(err, s.holder::release);
                err = Throwables.perform(err, s.rebufferer::closeReader);
            }
            Throwables.maybeFail(err);
        }

        private static void releaseSlot(Slot s)
        {
            Throwable err = null;
            err = Throwables.perform(err, s.holder::release, s.rebufferer::closeReader);
            Throwables.maybeFail(err);
        }

        private static final class Slot
        {
            final Rebufferer rebufferer;
            final Rebufferer.BufferHolder holder;
            final long offset;
            final long limit;
            int refs;

            Slot(Rebufferer rebufferer, Rebufferer.BufferHolder holder, long offset, long limit, int refs)
            {
                this.rebufferer = rebufferer;
                this.holder = holder;
                this.offset = offset;
                this.limit = limit;
                this.refs = refs;
            }
        }

        private final class SlotHolder implements Rebufferer.BufferHolder
        {
            private final Slot slot;
            private boolean released;

            SlotHolder(Slot slot)
            {
                this.slot = slot;
            }

            @Override
            public ByteBuffer buffer()
            {
                return slot.holder.buffer().duplicate();
            }

            @Override
            public long offset()
            {
                return slot.offset;
            }

            @Override
            public void release()
            {
                boolean doRelease = false;
                synchronized (ScanChunkCache.this)
                {
                    if (released)
                        return;
                    released = true;
                    if (--slot.refs == 0)
                        doRelease = true;
                }
                if (doRelease)
                    releaseSlot(slot);
            }
        }

        private static final class DirectHolder implements Rebufferer.BufferHolder
        {
            private final Rebufferer rebufferer;
            private final Rebufferer.BufferHolder delegate;
            private boolean released;

            DirectHolder(Rebufferer rebufferer, Rebufferer.BufferHolder delegate)
            {
                this.rebufferer = rebufferer;
                this.delegate = delegate;
            }

            @Override
            public ByteBuffer buffer()
            {
                return delegate.buffer();
            }

            @Override
            public long offset()
            {
                return delegate.offset();
            }

            @Override
            public void release()
            {
                if (released)
                    return;
                released = true;
                Throwable err = null;
                err = Throwables.perform(err, delegate::release, rebufferer::closeReader);
                Throwables.maybeFail(err);
            }
        }
    }
}
