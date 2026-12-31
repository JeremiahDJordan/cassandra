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
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.compress.EncryptedSequentialWriter;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.ChannelProxy;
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
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// The partition index of a [TrieTableFormat] sstable, `Partitions.db`, and the layout of the partitions it indexes in
/// `Data.db`.
///
/// `Data.db` holds the partitions in ascending key order, each a contiguous frame:
/// ```
/// the partition's deletion-aware trie, its root last
/// short frameLength, 24 bits magic                               (at the position of the root)
/// ```
/// where `frameLength` is the distance from the start of the frame to the position of the root. A length that does not fit
/// is written as `short 0, long frameLength, short 0` (see [FrameTrailer]). The root's content has the partition key and
/// what the cells are encoded against (see [TrieTablePartitionData]), and all pointers of the trie are distances back from a
/// node, so what is below the root stays valid wherever it is placed.
///
/// `Partitions.db` starts with a trie that leads to the root of each partition, written as the partitions are finished.
/// As in the index of [org.apache.cassandra.io.sstable.format.bti.BtiFormat], the entry of a partition is at the shortest
/// prefix of its key's byte-comparable form that no other key has, with some bits of the key's hash. Whoever uses an
/// entry must compare the key it needs with the one of the partition. The trie is followed by the [TrieTableFooter].
///
/// As it holds the partition keys, `Partitions.db` is encrypted if `Data.db` is, page by page like the indexes of
/// [org.apache.cassandra.io.sstable.format.bti.BtiFormat] (see [PageLayout]).
public final class TrieTablePartitionIndex
{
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

    /// Reads `length` content bytes starting at `start` into a read-only heap buffer without populating the chunk cache.
    static ByteBuffer readContentRange(FileHandle partitionsFile, long start, int length)
    {
        assert start >= 0 && length > 0;
        RebuffererFactory content = contentOf(partitionsFile);
        byte[] bytes = new byte[length];
        Rebufferer rebufferer = content.instantiateUncachedRebufferer();
        try
        {
            int copied = 0;
            while (copied < length)
            {
                long pos = start + copied;
                Rebufferer.BufferHolder holder = rebufferer.rebuffer(pos);
                try
                {
                    ByteBuffer buf = holder.buffer();
                    int offset = (int) (pos - holder.offset());
                    int available = buf.limit() - offset;
                    if (available <= 0)
                        throw new CorruptSSTableException(new IOException("Unexpected end of Partitions.db at " + pos), partitionsFile.path());
                    int toCopy = Math.min(length - copied, available);
                    buf.position(offset);
                    buf.get(bytes, copied, toCopy);
                    copied += toCopy;
                }
                finally
                {
                    holder.release();
                }
            }
        }
        finally
        {
            rebufferer.closeReader();
        }
        return ByteBuffer.wrap(bytes).asReadOnlyBuffer();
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
        private final ForwardOnDiskTrieWriter<Entry> trie;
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

        Writer(SequentialWriter file)
        {
            this.file = file;
            this.layout = PageLayout.of(file);
            this.trie = new ForwardOnDiskTrieWriter<>(layout.isPlain() ? file : new TrieTableOutput(file, layout, 0),
                                                      OnDiskTrieWriter.DataSerializer.compact(Entry::write));
        }

        void add(DecoratedKey key, long rootPosition) throws IOException
        {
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
            return trie.finishPartial(new TrieTableOutput(tail, PageLayout.PLAIN, flushedPosition()),
                                      lastEntry != null ? partial -> addLast(partial, 0) : null);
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
            count = mark.count;
            lastEntry = mark.lastEntry;
            lastPath = Arrays.copyOf(mark.lastPath, mark.lastPath.length);
            lastPathLength = mark.lastPath.length;
            commonWithPrevious = mark.commonWithPrevious;
        }

        /// Writes the rest of the index and the footer, and returns the footer.
        TrieTableFooter complete(TrieTableFooter.Builder footer) throws IOException
        {
            if (lastEntry != null)
                addLast(trie, 0);
            return footer.rootPosition(trie.finish())
                         .partitionCount(count)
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

    /// `Partitions.db` with its content from `cutoff` to the root, `rootPage`, read from memory. The file has the same
    /// bytes there.
    static final class RootPageRebuffererFactory extends PartitionsView
    {
        private final ByteBuffer rootPage;
        private final long cutoff;
        private final Rebufferer.BufferHolder rootPageHolder;
        /// Used by all readers. Null if each one needs its own rebufferer of the file.
        @Nullable
        private final Rebufferer shared;

        RootPageRebuffererFactory(RebuffererFactory file, ByteBuffer rootPage, long rootPosition)
        {
            super(file);
            this.rootPage = rootPage;
            this.cutoff = rootPosition - rootPage.limit();
            this.rootPageHolder = new Rebufferer.BufferHolder()
            {
                @Override
                public ByteBuffer buffer()
                {
                    return rootPage.duplicate();
                }

                @Override
                public long offset()
                {
                    return cutoff;
                }

                @Override
                public void release()
                {
                }
            };
            if (cutoff == 0)
                this.shared = new RootPageRebufferer(this, null);
            else
                this.shared = file.supportsConcurrentHolders(false) ? new RootPageRebufferer(this, file.instantiateRebufferer(false)) : null;
        }

        @Override
        public Rebufferer instantiateRebufferer(boolean isScan)
        {
            if (shared != null && (cutoff == 0 || !isScan))
                return shared;
            return new RootPageRebufferer(this, file.instantiateRebufferer(isScan));
        }

        @Override
        public Rebufferer instantiateUncachedRebufferer()
        {
            return cutoff == 0 ? shared : new RootPageRebufferer(this, file.instantiateUncachedRebufferer());
        }

        @Override
        public boolean supportsConcurrentHolders(boolean isScan)
        {
            return cutoff == 0 || file.supportsConcurrentHolders(isScan);
        }

        @Override
        public long fileLength()
        {
            return cutoff + rootPage.limit();
        }
    }

    private static final class RootPageRebufferer implements Rebufferer
    {
        private final RootPageRebuffererFactory factory;
        /// Reads what is before the root page. Null if there is nothing.
        @Nullable
        private final Rebufferer file;

        RootPageRebufferer(RootPageRebuffererFactory factory, @Nullable Rebufferer file)
        {
            this.factory = factory;
            this.file = file;
        }

        @Override
        public BufferHolder rebuffer(long position)
        {
            return position >= factory.cutoff ? factory.rootPageHolder : file.rebuffer(position);
        }

        @Override
        public boolean supportsConcurrentHolders()
        {
            return file == null || file.supportsConcurrentHolders();
        }

        @Override
        public void closeReader()
        {
            if (file != null)
                file.closeReader();
        }

        @Override
        public void close()
        {
            if (file != null)
                file.close();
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
            return factory.adjustPosition(position);
        }

        @Override
        public long positionForSkip(long currentPosition, int bytesToSkip)
        {
            return factory.positionForSkip(currentPosition, bytesToSkip);
        }

        @Override
        public long remainingBytes(long position)
        {
            return factory.remainingBytes(position);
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
