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

package org.apache.cassandra.index.sai.disk.json;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.CompressionParams;

import static org.apache.cassandra.index.sai.disk.json.RowListWriter.INT;

/**
 * Writes the blocks of keys. Without compression each starts at a multiple of the size of a block. With compression a block is a chunk of its own, right after the one
 * before:
 * <pre>
 * int      length of what follows
 * vints    the head of the block
 * vint     length of the keys as they are stored; they aren't compressed if it is their length in the head
 * bytes    the keys
 * bytes    the rows and the rest of the block, never compressed, so that a range that only needs rows has nothing to uncompress
 * </pre>
 * The place of a chunk is what the format has as the place of the block, so there is no table of the chunks.
 */
final class KeyBlockWriter implements Closeable
{
    static final int LENGTH_BYTES = Integer.BYTES;
    private static final int MAX_VINT_BYTES = 5;

    private static final byte[] PADDING = new byte[1024];

    private final IndexOutput output;
    private final int blockBytes;
    @Nullable
    private final CompressionParams compression;

    private final ByteCollector chunk = new ByteCollector(1024);
    @Nullable
    private ByteBuffer uncompressed;
    @Nullable
    private ByteBuffer compressed;
    private int maxChunkLength;

    KeyBlockWriter(IndexOutput output, int blockBytes, @Nullable CompressionParams compression) throws IOException
    {
        this.output = output;
        this.blockBytes = blockBytes;
        this.compression = compression;
        pad(blockBytes);
    }

    /**
     * @return where the next block starts
     */
    long position()
    {
        return output.getFilePointer();
    }

    /**
     * @return how many bytes a block may have, unless it has a single key
     */
    int maxBytes()
    {
        return compression == null ? blockBytes : blockBytes - LENGTH_BYTES - MAX_VINT_BYTES;
    }

    /**
     * @return the length of the longest chunk, without its own length
     */
    int maxChunkLength()
    {
        return maxChunkLength;
    }

    /**
     * @return how far the next block is from the start of this one
     */
    int write(ByteCollector head, ByteCollector keys, ByteCollector rows, ByteCollector others) throws IOException
    {
        long start = position();
        if (compression == null)
        {
            write(head);
            write(keys);
            write(rows);
            write(others);
            pad(blockBytes);
        }
        else
        {
            boolean isCompressed = compress(keys);
            chunk.length = 0;
            chunk.putFixed(0, LENGTH_BYTES);
            chunk.put(head.bytes, 0, head.length);
            chunk.putVInt(isCompressed ? compressed.remaining() : keys.length);
            if (isCompressed)
                chunk.put(compressed);
            else
                chunk.put(keys.bytes, 0, keys.length);
            chunk.put(rows.bytes, 0, rows.length);
            chunk.put(others.bytes, 0, others.length);

            int length = chunk.length - LENGTH_BYTES;
            maxChunkLength = Math.max(maxChunkLength, length);
            INT.set(chunk.bytes, 0, length);
            write(chunk);
        }
        return (int) (position() - start);
    }

    /**
     * @return whether that saves enough
     */
    private boolean compress(ByteCollector keys) throws IOException
    {
        ICompressor compressor = compression.getSstableCompressor();
        if (uncompressed == null || uncompressed.capacity() < keys.length)
        {
            close();
            int capacity = Math.max(blockBytes, keys.length);
            uncompressed = compressor.preferredBufferType().allocate(capacity);
            compressed = compressor.preferredBufferType().allocate(compressor.initialCompressedBufferLength(capacity));
        }
        uncompressed.clear();
        uncompressed.put(keys.bytes, 0, keys.length).flip();
        compressed.clear();
        compressor.compress(uncompressed, compressed);
        compressed.flip();
        // the longest that a chunk of a table may be, for the keys of this block
        long max = compression.maxCompressedLength() * (long) keys.length / compression.chunkLength();
        return compressed.remaining() < Math.min(max, keys.length);
    }

    private void write(ByteCollector bytes) throws IOException
    {
        output.writeBytes(bytes.bytes, 0, bytes.length);
    }

    private void pad(int multiple) throws IOException
    {
        int padding = (int) (SegmentWriter.roundUp(position(), multiple) - position());
        for (int left = padding; left > 0; left -= PADDING.length)
            output.writeBytes(PADDING, 0, Math.min(left, PADDING.length));
    }

    @Override
    public void close()
    {
        FileUtils.clean(uncompressed);
        FileUtils.clean(compressed);
        uncompressed = null;
        compressed = null;
    }
}
