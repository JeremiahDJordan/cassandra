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

package org.apache.cassandra.io.sstable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.util.Collection;
import java.util.Iterator;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.AtomicBTreePartition;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.rows.SerializationHelper;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredSerializer;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.compress.NoopCompressor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.BufferedDataOutputStreamPlus;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Chooses the compression chunk length of each sstable that a flush or a compaction writes, or to write it without
 * compression, when {@link TableParams#adaptiveSSTableChunkLengthEnabled} is set. The chunk length follows the average size of
 * the rows, as reading a row decompresses all the chunks it is in, and data that compresses poorly is not compressed.
 * Both are measured on the data to write: on a sample of the memtable, or of the compacted sstables.
 * <p>
 * The compressor stays the one of the table. Tables without compression, with {@link NoopCompressor} or with an
 * encrypting compressor are written as configured.
 */
public final class AdaptiveChunkLength
{
    private static final Logger logger = LoggerFactory.getLogger(AdaptiveChunkLength.class);

    private static final int SMALL = PageAware.PAGE_SIZE;
    private static final int LARGE = CompressionParams.DEFAULT_CHUNK_LENGTH;

    /** Data is only compressed if that makes it smaller by at least this fraction. */
    private static final double MIN_SAVING = 0.125;

    private static final int FLUSH_SAMPLE_SIZE = 64 << 10;
    private static final int COMPACTION_SAMPLES = 8;

    private AdaptiveChunkLength()
    {
    }

    /**
     * @return the compression to flush the given partitions with, or null to use the compression of the table if it is
     *         not compressed or this is not enabled for it
     */
    @Nullable
    public static CompressionParams forFlush(TableMetadata metadata, Memtable.FlushablePartitionSet<?> partitions)
    {
        if (!metadata.params.adaptiveSSTableChunkLengthEnabled() || !metadata.params.compression.isEnabled())
            return null;
        CompressionParams params = metadata.params.compression.forFlush(metadata.keyspace);
        if (!isAdaptable(params))
            return params;

        // not the header of an sstable, for which every row is serialized into a buffer first
        SerializationHeader header = new SerializationHeader(false, partitions.metadata(), partitions.columns(), partitions.encodingStats());
        SerializationHelper helper = new SerializationHelper(header);
        long rows = 0;
        StartOfData start = new StartOfData();
        Iterator<? extends Partition> iterator = partitions.iterator();
        try (BufferedDataOutputStreamPlus out = new BufferedDataOutputStreamPlus(start, PageAware.PAGE_SIZE))
        {
            while (!start.isFull() && iterator.hasNext())
            {
                Partition partition = iterator.next();
                ByteBufferUtil.writeWithShortLength(partition.partitionKey().getKey(), out);
                long partitionRows = 0;
                try (UnfilteredRowIterator unfiltereds = unfilteredIterator(partition))
                {
                    if (!unfiltereds.staticRow().isEmpty())
                    {
                        UnfilteredSerializer.serializer.serializeStaticRow(unfiltereds.staticRow(), helper, out, MessagingService.VERSION_50);
                        ++partitionRows;
                    }
                    out.flush();
                    while (!start.isFull() && unfiltereds.hasNext())
                    {
                        Unfiltered unfiltered = unfiltereds.next();
                        UnfilteredSerializer.serializer.serialize(unfiltered, helper, out, MessagingService.VERSION_50);
                        out.flush();
                        if (unfiltered.isRow())
                            ++partitionRows;
                    }
                }
                // as for a compaction, a partition that only has deletions counts as a row
                rows += Math.max(1, partitionRows);
            }
        }
        catch (IOException e)
        {
            throw new AssertionError(e); // nothing is written to a file
        }
        finally
        {
            if (iterator instanceof AutoCloseable)
                FileUtils.closeQuietly((AutoCloseable) iterator);
        }

        if (rows == 0)
            return params;
        long averageRowSize = start.length / rows;
        try (Sample sample = new Sample(params.withChunkLength(chunkLengthFor(averageRowSize))))
        {
            start.data.flip();
            sample.add(start.data);
            return sample.choose(metadata, "flush", averageRowSize);
        }
    }

    private static UnfilteredRowIterator unfilteredIterator(Partition partition)
    {
        if (!(partition instanceof AtomicBTreePartition))
            return partition.unfilteredIterator();
        // the other overloads of this partition call each other, and each copies off-heap rows to the heap
        AtomicBTreePartition btreePartition = (AtomicBTreePartition) partition;
        return btreePartition.unfilteredIterator(btreePartition.unsafeGetHolder(), ColumnFilter.selection(partition.columns()), Slices.ALL, false);
    }

    /**
     * @return the compression to write the data of the given sstables with, or null to use the compression of the table
     *         if it is not compressed, this is not enabled for it or an sstable is a slice of another one
     */
    @Nullable
    public static CompressionParams forCompaction(TableMetadata metadata, Collection<SSTableReader> sstables)
    {
        if (!metadata.params.adaptiveSSTableChunkLengthEnabled() || !metadata.params.compression.isEnabled())
            return null;
        for (SSTableReader sstable : sstables)
        {
            // the statistics are those of the sstable it is a slice of
            if (sstable.getDataFileSliceDescriptor().exists())
                return null;
        }
        CompressionParams params = metadata.params.compression.forCompaction(metadata.keyspace);
        if (!isAdaptable(params))
            return params;

        long length = 0;
        long rows = 0;
        for (SSTableReader sstable : sstables)
        {
            length += sstable.uncompressedLength();
            // no rows are counted in partitions that only have deletions
            rows += Math.max(sstable.getTotalRows(), sstable.getEstimatedPartitionSize().count());
        }
        if (rows == 0)
            return params;

        long averageRowSize = length / rows;
        try (Sample sample = new Sample(params.withChunkLength(chunkLengthFor(averageRowSize))))
        {
            byte[] block = new byte[LARGE];
            long step = Math.max(block.length, length / COMPACTION_SAMPLES);
            long position = (step - block.length) / 2;
            for (SSTableReader sstable : sstables)
            {
                long end = sstable.uncompressedLength();
                if (position < end)
                {
                    try (RandomAccessReader reader = sstable.openUncachedDataReader())
                    {
                        for (; position < end; position += step)
                            addBlock(sample, sstable, reader, position, block, (int) Math.min(block.length, end - position));
                    }
                }
                position -= end;
            }
            return sample.length == 0 ? params : sample.choose(metadata, "compaction", averageRowSize);
        }
    }

    private static void addBlock(Sample sample, SSTableReader sstable, RandomAccessReader reader, long position, byte[] block, int length)
    {
        try
        {
            reader.seek(position);
            reader.readFully(block, 0, length);
        }
        catch (IOException | CorruptSSTableException e)
        {
            // the compaction or scrub that reads all the data deals with the corruption
            logger.debug("Skipping unreadable data at {} of {}", position, sstable, e);
            return;
        }
        sample.add(ByteBuffer.wrap(block, 0, length));
    }

    private static boolean isAdaptable(CompressionParams params)
    {
        ICompressor compressor = params.getSstableCompressor();
        return compressor != null && compressor.encryptionOnly() == null && !(compressor instanceof NoopCompressor);
    }

    /** Small chunks are only used for rows that are in at most two of them, as each chunk is a separate read. */
    private static int chunkLengthFor(long averageRowSize)
    {
        return averageRowSize <= SMALL ? SMALL : LARGE;
    }

    /** Keeps the start of what is written to it and only counts the rest, which bounds the memory a large row takes. */
    private static final class StartOfData implements WritableByteChannel
    {
        private final ByteBuffer data = ByteBuffer.allocate(FLUSH_SAMPLE_SIZE);
        private long length;

        private boolean isFull()
        {
            return length >= FLUSH_SAMPLE_SIZE;
        }

        @Override
        public int write(ByteBuffer source)
        {
            int written = source.remaining();
            int kept = Math.min(written, data.remaining());
            ByteBufferUtil.copyBytes(source, source.position(), data, data.position(), kept);
            data.position(data.position() + kept);
            source.position(source.limit());
            length += written;
            return written;
        }

        @Override
        public boolean isOpen()
        {
            return true;
        }

        @Override
        public void close()
        {
        }
    }

    /** Compresses data in chunks as an sstable written with {@link #params} does. */
    private static final class Sample implements AutoCloseable
    {
        private final CompressionParams params;
        private final ByteBuffer buffer;
        private final ByteBuffer chunk;
        private final ByteBuffer compressed;
        private long length;
        private long compressedLength;

        private Sample(CompressionParams params)
        {
            this.params = params;
            ICompressor compressor = params.getSstableCompressor();
            int maxCompressedLength = compressor.initialCompressedBufferLength(params.chunkLength());
            // one buffer, so that nothing is left to release if the allocation fails
            this.buffer = compressor.preferredBufferType().allocate(params.chunkLength() + maxCompressedLength);
            buffer.limit(params.chunkLength());
            this.chunk = buffer.slice();
            buffer.limit(buffer.capacity()).position(params.chunkLength());
            this.compressed = buffer.slice();
        }

        private void add(ByteBuffer data)
        {
            while (data.hasRemaining())
            {
                int chunkLength = Math.min(data.remaining(), params.chunkLength());
                chunk.clear();
                ByteBufferUtil.copyBytes(data, data.position(), chunk, 0, chunkLength);
                chunk.limit(chunkLength);
                data.position(data.position() + chunkLength);
                compressed.clear();
                try
                {
                    params.getSstableCompressor().compress(chunk, compressed);
                }
                catch (IOException e)
                {
                    throw new RuntimeException("Compression exception", e); // shouldn't happen
                }
                length += chunkLength;
                compressedLength += compressed.position() < params.maxCompressedLength() ? compressed.position() : chunkLength;
            }
        }

        private CompressionParams choose(TableMetadata metadata, String operation, long averageRowSize)
        {
            double saving = 1 - (double) compressedLength / length;
            CompressionParams choice = saving < MIN_SAVING ? CompressionParams.noCompression() : params;
            logger.debug("Chose {} for a {} of {}: rows of {} bytes on average, compression saves {}%",
                         choice.isEnabled() ? "chunks of " + choice.chunkLengthInKB() + " KiB" : "no compression",
                         operation, metadata, averageRowSize, Math.round(saving * 100));
            return choice;
        }

        @Override
        public void close()
        {
            FileUtils.clean(buffer);
        }
    }
}
