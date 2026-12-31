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

import java.io.IOException;

import org.apache.cassandra.io.compress.CorruptBlockException;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.RandomAccessReader;

import static org.apache.cassandra.index.sai.disk.json.KeyBlockWriter.LENGTH_BYTES;
import static org.apache.cassandra.index.sai.disk.json.RowListWriter.INT;

/**
 * Reads the chunks of a {@link KeyBlockWriter} with compression, one at a time.
 */
final class KeyBlockChunk
{
    private final SegmentReader segment;
    private final RandomAccessReader input;
    private final ICompressor compressor;
    private final int maxLength;
    private final long endOfKeys;

    /** Of the cursor, which can take it back after {@link #load} made it longer. */
    byte[] chunk;
    private long start;
    /** With the length itself. */
    private int length;
    private int position;
    private int keysAt;
    private int storedKeys;
    private int restLength;

    /**
     * @param maxLength {@link KeyBlockWriter#maxChunkLength}
     */
    KeyBlockChunk(SegmentReader segment, RandomAccessReader input, ICompressor compressor, int maxLength, long endOfKeys)
    {
        this.segment = segment;
        this.input = input;
        this.compressor = compressor;
        this.maxLength = maxLength;
        this.endOfKeys = endOfKeys;
    }

    /**
     * Reads the chunk. Its head comes first.
     */
    void load(long start) throws IOException
    {
        this.start = start;
        if (start < 0 || start > endOfKeys - LENGTH_BYTES)
            throw corrupted(new CorruptBlockException(input.getFile(), start, 0));
        input.seek(start);
        int stored = input.readInt();
        length = LENGTH_BYTES + stored;
        if (stored <= 0 || stored > maxLength || start + length > endOfKeys)
            throw corrupted(new CorruptBlockException(input.getFile(), start, stored));
        if (length > chunk.length)
            chunk = new byte[length];
        INT.set(chunk, 0, stored);
        input.readFully(chunk, LENGTH_BYTES, stored);
        position = LENGTH_BYTES;
    }

    int readVInt()
    {
        byte b = chunk[position++];
        int value = b & 0x7F;
        for (int shift = 7; b < 0; shift += 7)
        {
            b = chunk[position++];
            value |= (b & 0x7F) << shift;
        }
        return value;
    }

    /**
     * As for a compressed sstable, so that the disk failure policy sees a damaged file and not a failing disk.
     */
    private CorruptSSTableException corrupted(CorruptBlockException cause)
    {
        return segment.damagedKeys(cause);
    }

    /** @return where the next chunk starts */
    long endOfBlock(int restLength)
    {
        storedKeys = readVInt();
        keysAt = position;
        this.restLength = restLength;
        return start + length;
    }

    void readRest(int keysLength, byte[] block)
    {
        System.arraycopy(chunk, keysAt + storedKeys, block, keysLength, restLength);
    }

    /**
     * Puts the keys at the start of the block, right before its rest.
     */
    void readKeys(int keysLength, byte[] block) throws IOException
    {
        if (storedKeys == keysLength)
        {
            System.arraycopy(chunk, keysAt, block, 0, keysLength + restLength);
            return;
        }
        int uncompressed;
        try
        {
            uncompressed = compressor.uncompress(chunk, keysAt, storedKeys, block, 0);
        }
        catch (IOException | RuntimeException e)
        {
            throw corrupted(new CorruptBlockException(input.getFile(), start, length, e));
        }
        if (uncompressed != keysLength)
            throw corrupted(new CorruptBlockException(input.getFile(), start, length));
        // a compressor may use all of the array that it is given
        readRest(keysLength, block);
    }
}
