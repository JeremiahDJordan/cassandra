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
import java.util.Arrays;

import org.apache.cassandra.index.sai.disk.v1.trie.TrieTermsDictionaryReader;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * The blocks of keys that can have a string that a pattern accepts, in their order. The first bytes of a block and of the next one tell that. If they
 * aren't in memory they are asked for many at a time, as each would be a read of its own that waits for the one before. Whoever reads them has to see from their keys that
 * no match is between them, as the index of the blocks can be damaged.
 */
final class BlocksOfPattern implements Closeable
{
    private static final int MAX_READ_BYTES = 1 << 18;
    /** A gap that is read as well rather than asked for in two parts. */
    private static final int MAX_GAP_BYTES = 2 * PageAware.PAGE_SIZE;

    private final SegmentReader segment;
    private final KeyPattern wanted;
    private final TrieTermsDictionaryReader separators;
    private final long first;

    /** Of the block that comes after those that were asked for. */
    private long nextStart;
    private byte[] nextSeparator;

    private long[] starts = new long[64];
    private long[] ends = new long[64];
    private byte[][] separatorOf = new byte[64][];
    private int size;
    private int current;
    private boolean isAsked;

    BlocksOfPattern(SegmentReader segment, KeyPattern wanted)
    {
        this.segment = segment;
        this.wanted = wanted;
        byte[] start = wanted.start();
        byte[] end = KeyPattern.end(start);
        first = segment.blockOf(start, start.length);
        nextStart = first;
        separators = segment.separators(start, end);
        try
        {
            readSeparator();
        }
        catch (Throwable t)
        {
            separators.close();
            throw t;
        }
    }

    /**
     * @return the block that has the first key of the pattern, if any has
     */
    long first()
    {
        return first;
    }

    /**
     * @param key where the next match can be, which is after the one before it
     * @param isSlow whether the blocks have to be read from the disk, so that the next ones are asked for
     * @return the block that has the key, or one before it
     */
    long blockOf(byte[] key, boolean isSlow)
    {
        long block = first;
        while (true)
        {
            if (current == size)
            {
                findBlocks();
                if (size == 0)
                    return block;
            }
            if (isSlow && !isAsked)
                askForBlocks();
            if (Arrays.compareUnsigned(separatorOf[current], key) > 0)
                return block;
            block = starts[current++];
        }
    }

    /**
     * Asks for the next blocks when the one that follows is read, as a match can begin like the last key.
     *
     * @param following the start of that block
     */
    void readAhead(long following)
    {
        do
        {
            while (current < size && starts[current] < following)
                current++;
            if (current < size)
            {
                if (!isAsked)
                    askForBlocks();
                return;
            }
            findBlocks();
        }
        while (size > 0);
    }

    private void readSeparator()
    {
        try
        {
            if (!separators.hasNext())
            {
                nextSeparator = null;
                return;
            }
            Pair<ByteComparable, Long> next = separators.next();
            nextSeparator = next.left.asByteComparableArray(MemorySegment.KEY_VERSION);
            if (next.right <= nextStart)
                throw segment.damagedBlocks("The block at " + next.right + " comes after that at " + nextStart);
            nextStart = next.right;
        }
        catch (CorruptSSTableException e)
        {
            throw e;
        }
        catch (RuntimeException | AssertionError e)
        {
            segment.compareBlocks(e);
            throw e;
        }
    }

    private void findBlocks()
    {
        size = 0;
        current = 0;
        isAsked = false;
        for (long bytes = 0; nextSeparator != null && bytes < MAX_READ_BYTES; )
        {
            byte[] separator = nextSeparator;
            long start = nextStart;
            readSeparator();
            if (!wanted.canMatchBetween(separator, nextSeparator))
                continue;
            if (size == starts.length)
            {
                starts = Arrays.copyOf(starts, 2 * size);
                ends = Arrays.copyOf(ends, 2 * size);
                separatorOf = Arrays.copyOf(separatorOf, 2 * size);
            }
            starts[size] = start;
            ends[size] = nextSeparator == null ? segment.endOfBlock(start) : nextStart;
            bytes += ends[size] - start;
            separatorOf[size++] = separator;
        }
    }

    private void askForBlocks()
    {
        isAsked = true;
        // one block is read at once anyway
        if (size - current < 2)
            return;
        long from = starts[current];
        long to = from;
        for (int i = current; i < size; i++)
        {
            if (starts[i] > to + MAX_GAP_BYTES)
            {
                segment.askForKeys(from, to);
                from = starts[i];
            }
            to = ends[i];
        }
        segment.askForKeys(from, to);
        segment.startAsked();
    }

    @Override
    public void close()
    {
        separators.close();
    }
}
