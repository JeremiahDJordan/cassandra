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
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.compress.EncryptedSequentialWriter;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.DataPosition;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SizedInts;
import org.apache.cassandra.io.util.TailOverridingRebufferer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// The partition index of a [TrieTableFormat] sstable, `Partitions.db`, and the layout of the partitions it indexes in
/// `Data.db`.
///
/// `Data.db` holds the partitions in ascending key order, each a contiguous frame:
/// ```
/// the partition's deletion-aware trie, its root last
/// int crc32c                                                     (at the position of the root, if the data is not compressed)
/// short frameLength, 24 bits magic                               (after the checksum, or at the position of the root)
/// ```
/// where `frameLength` is the distance from the start of the frame to the position of the root, and the checksum covers
/// these bytes. A length that does not fit is written as `short 0, long frameLength, short 0` (see [FrameTrailer]). The
/// root's content has the partition key and what the cells are encoded against (see [TrieTablePartitionData]), and all
/// pointers of the trie are distances back from a node, so what is below the root stays valid wherever it is placed.
///
/// `Partitions.db` starts with a trie that leads to the root of each partition, written as the partitions are finished.
/// As in the index of [org.apache.cassandra.io.sstable.format.bti.BtiFormat], the entry of a partition is at the shortest
/// prefix of its key's byte-comparable form that no other key has, with some bits of the key's hash. Whoever uses an
/// entry must compare the key it needs with the one of the partition. The trie is followed by a table of sampled keys
/// (see [Samples]) and the [TrieTableFooter].
///
/// As it holds the partition keys, `Partitions.db` is encrypted if `Data.db` is, page by page like the indexes of
/// [org.apache.cassandra.io.sstable.format.bti.BtiFormat] (see [PageLayout]).
public final class TrieTablePartitionIndex
{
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

    /// What the index has for a partition.
    static final class Entry
    {
        /// The position of the root of the partition in `Data.db`.
        final long root;
        private final byte hashBits;

        private Entry(long root, byte hashBits)
        {
            this.root = root;
            this.hashBits = hashBits;
        }

        /// The payload of an entry is a byte of the key's hash and the position in as few bytes as it needs.
        private static void write(DataOutputPlus out, Entry entry) throws IOException
        {
            out.writeByte(entry.hashBits);
            SizedInts.write(out, entry.root, SizedInts.nonZeroSize(entry.root));
        }

        private static Entry read(DataInputPlus in, int length) throws IOException
        {
            if (length < 2 || length > 1 + Long.BYTES)
                throw new IOException("Invalid entry of " + length + " bytes in a TrieTable partition index");
            byte hashBits = in.readByte();
            long root = in.readByte();
            for (int i = 2; i < length; ++i)
                root = (root << 8) | in.readUnsignedByte();
            if (root <= 0)
                throw new IOException("Invalid position " + root + " in a TrieTable partition index");
            return new Entry(root, hashBits);
        }
    }

    static OnDiskTrie<Entry> openTrie(RebuffererFactory partitions, long root)
    {
        return OnDiskTrie.open(partitions, OnDiskCursor.DataDeserializer.compact(Entry::read), TrieBackedPartition.BYTE_COMPARABLE_VERSION, false, root);
    }

    /// The position of the root of the only partition that can have the given key, or -1 if none can.
    static long find(Trie<Entry> index, DecoratedKey key)
    {
        try (Cursor<Entry> cursor = index.cursor(Direction.FORWARD))
        {
            ByteSource path = key.asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            long position = cursor.getPositionAndAssertFresh();
            while (true)
            {
                Entry entry = BasicCursor.content(cursor, position);
                if (entry != null)
                    return entry.hashBits == (byte) key.filterHashLowerBits() ? entry.root : -1;
                int next = path.next();
                if (next == ByteSource.END_OF_STREAM)
                    return -1;
                long target = Cursor.positionForDescentWithByte(position, next);
                position = cursor.skipTo(target);
                if (Cursor.compare(position, target) != 0)
                    return -1;
            }
        }
    }

    /// Writes `Partitions.db`. The partitions are given as they are finished, in ascending key order.
    static final class Writer implements AutoCloseable
    {
        private final SequentialWriter file;
        private final PageLayout layout;
        private final TrieTableOutput out;
        private final ForwardOnDiskTrieWriter<Entry> trie;
        private final SamplesBuilder samples;
        private long count;

        /// The last entry added, which is written once the next key shows how much of its key it needs.
        @Nullable
        private Entry lastEntry;
        /// The byte-comparable form of the key of the last entry.
        private byte[] lastPath = new byte[64];
        private int lastPathLength;
        /// The number of bytes the last key has in common with the one before it.
        private int commonWithPrevious;
        private byte[] nextPath = new byte[64];

        Writer(SequentialWriter file, int sampleInterval)
        {
            this.file = file;
            this.layout = PageLayout.of(file);
            this.out = new TrieTableOutput(file, layout, 0, false);
            this.trie = new ForwardOnDiskTrieWriter<>(out, OnDiskTrieWriter.DataSerializer.compact(Entry::write));
            this.samples = new SamplesBuilder(Math.max(1, sampleInterval), maxSampleKeyBytes());
        }

        void add(DecoratedKey key, long rootPosition, long dataStart) throws IOException
        {
            samples.maybeAdd(count, key.getKey(), dataStart);
            int length = 0;
            ByteSource source = key.asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            for (int next = source.next(); next != ByteSource.END_OF_STREAM; next = source.next())
            {
                if (length == nextPath.length)
                    nextPath = Arrays.copyOf(nextPath, length * 2);
                nextPath[length++] = (byte) next;
            }
            int common = 0;
            if (lastEntry != null)
            {
                common = Arrays.mismatch(lastPath, 0, lastPathLength, nextPath, 0, length);
                addLast(trie, common);
            }
            byte[] path = lastPath;
            lastPath = nextPath;
            lastPathLength = length;
            nextPath = path;
            lastEntry = new Entry(rootPosition, (byte) key.filterHashLowerBits());
            commonWithPrevious = common;
            ++count;
        }

        /// Adds the last entry to `trie` at as much of its key as differs from the ones before and after it.
        private void addLast(ForwardOnDiskTrieWriter<Entry> trie, int commonWithNext) throws IOException
        {
            trie.addLeaf(lastPath, Math.max(commonWithPrevious, commonWithNext) + 1, lastEntry);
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
            return trie.finishPartial(new TrieTableOutput(tail, PageLayout.PLAIN, flushedPosition(), false),
                                      lastEntry != null ? partial -> addLast(partial, 0) : null);
        }

        Samples samplesSoFar()
        {
            return samples.build();
        }

        Mark mark()
        {
            return new Mark(file.mark(), trie.markPath(), count, lastEntry, Arrays.copyOf(lastPath, lastPathLength), commonWithPrevious);
        }

        /// Drops the entries added after `mark`.
        void resetAndTruncate(Mark mark)
        {
            file.resetAndTruncate(mark.filePosition);
            trie.restorePath(mark.path);
            samples.truncate(mark.count);
            count = mark.count;
            lastEntry = mark.lastEntry;
            lastPath = Arrays.copyOf(mark.lastPath, mark.lastPath.length);
            lastPathLength = mark.lastPath.length;
            commonWithPrevious = mark.commonWithPrevious;
        }

        /// Writes the rest of the index, the sample table and the footer, and returns the footer.
        TrieTableFooter complete(TrieTableFooter.Builder footer) throws IOException
        {
            if (lastEntry != null)
                addLast(trie, 0);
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
        @Nullable
        private final Entry lastEntry;
        private final byte[] lastPath;
        private final int commonWithPrevious;

        private Mark(DataPosition filePosition, ForwardOnDiskTrieWriter.PathMark path, long count,
                     @Nullable Entry lastEntry, byte[] lastPath, int commonWithPrevious)
        {
            this.lastEntry = lastEntry;
            this.lastPath = lastPath;
            this.commonWithPrevious = commonWithPrevious;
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
}
