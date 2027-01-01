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


package org.apache.cassandra.index.sai.json;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32;

import com.carrotsearch.hppc.IntArrayList;
import com.carrotsearch.hppc.LongArrayList;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.disk.io.IndexInputReader;
import org.apache.cassandra.index.sai.disk.json.OtherVersionException;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.OutputStreamIndexOutput;

/**
 * Lists of the rows that a segment shares with another one, in a file that is written once. A list tells of each row whether all of it is older than what the other one has.
 * Nothing of a list is on the heap while it is read, however long it is.
 * <p>
 * A list is in blocks of 256 rows, each with the gaps between them in as many bits as the largest one needs. The start of a block is found by its first row or by the
 * place of a row in the list.
 */
final class SharedRowsFile implements Closeable
{
    /** The last byte is the version. */
    private static final int MAGIC = 0x53524f59;
    static final int ROWS_OF_A_BLOCK = 1 << 8;
    private static final int WORDS_OF_A_BLOCK = ROWS_OF_A_BLOCK / Long.SIZE;
    private static final int BYTES_OF_AN_ENTRY = Integer.BYTES + Long.BYTES;
    /** Which rows of a block are older. Only for some there are bits. */
    private static final byte NONE = 0;
    private static final byte ALL = 1;
    private static final byte SOME = 2;

    static final class Writer implements Closeable
    {
        /** It isn't synced to disk, as a file that isn't whole after a crash has a wrong checksum. */
        private final IndexOutput output;
        private final int[] rows = new int[ROWS_OF_A_BLOCK];
        private final long[] older = new long[WORDS_OF_A_BLOCK];
        private final long[] packed = new long[ROWS_OF_A_BLOCK / 2 + 1];
        private int size;
        private int count;
        private final IntArrayList firstRows = new IntArrayList();
        private final LongArrayList starts = new LongArrayList();
        private final List<List<String>> names = new ArrayList<>();
        private final IntArrayList counts = new IntArrayList();
        private final LongArrayList startsOfBlocks = new LongArrayList();

        Writer(File file) throws IOException
        {
            output = new OutputStreamIndexOutput(file.path(), file.name(), file.newOutputStream(File.WriteMode.OVERWRITE), 1 << 13);
        }

        /**
         * @param row greater than the last one
         * @param isOlder whether all that this segment has of the row was written before all that the other one has
         */
        void add(int row, boolean isOlder) throws IOException
        {
            if (size == ROWS_OF_A_BLOCK)
                endBlock();
            if (isOlder)
                older[size >> 6] |= 1L << size;
            rows[size++] = row;
            count++;
        }

        private void endBlock() throws IOException
        {
            firstRows.add(rows[0]);
            starts.add(output.getFilePointer());
            int gaps = 0;
            for (int i = 1; i < size; i++)
                gaps |= rows[i] - rows[i - 1] - 1;
            int bits = Integer.SIZE - Integer.numberOfLeadingZeros(gaps);
            int words = words(bits, size);
            Arrays.fill(packed, 0, words + 1, 0);
            long place = 0;
            for (int i = 1; i < size && bits > 0; i++, place += bits)
            {
                long gap = rows[i] - rows[i - 1] - 1;
                int word = (int) (place >> 6);
                packed[word] |= gap << place;
                if ((place & Long.SIZE - 1) + bits > Long.SIZE)
                    packed[word + 1] |= gap >>> -place;
            }
            int ofOlder = 0;
            for (long word : older)
                ofOlder += Long.bitCount(word);
            byte kind = ofOlder == 0 ? NONE : ofOlder == size ? ALL : SOME;
            output.writeByte((byte) bits);
            output.writeByte(kind);
            for (int word = 0; word < words; word++)
                output.writeLong(packed[word]);
            for (int word = 0; word < WORDS_OF_A_BLOCK && kind == SOME; word++)
                output.writeLong(older[word]);
            Arrays.fill(older, 0);
            size = 0;
        }

        /**
         * The next rows are of another list.
         *
         * @param of what the list is for
         */
        void endList(List<String> of) throws IOException
        {
            if (size > 0)
                endBlock();
            names.add(of);
            counts.add(count);
            startsOfBlocks.add(output.getFilePointer());
            for (int block = 0; block < starts.size(); block++)
            {
                output.writeInt(firstRows.get(block));
                output.writeLong(starts.get(block));
            }
            firstRows.clear();
            starts.clear();
            count = 0;
        }

        /**
         * To be called at the end. A file without it isn't used.
         */
        void finish() throws IOException
        {
            long start = output.getFilePointer();
            output.writeInt(names.size());
            for (int list = 0; list < names.size(); list++)
            {
                output.writeInt(names.get(list).size());
                for (String name : names.get(list))
                    output.writeString(name);
                output.writeInt(counts.get(list));
                output.writeLong(startsOfBlocks.get(list));
            }
            output.writeLong(start);
            output.writeInt(MAGIC);
            output.writeLong(output.getChecksum());
        }

        @Override
        public void close() throws IOException
        {
            output.close();
        }
    }

    private static int words(int bits, int rows)
    {
        return (bits * (rows - 1) + Long.SIZE - 1) / Long.SIZE;
    }

    /**
     * One of the lists.
     */
    final class RowsOfSegment
    {
        private final List<String> names = new ArrayList<>();
        private final int count;
        private final long startOfBlocks;

        private RowsOfSegment(IndexInput input) throws IOException
        {
            for (int i = input.readInt(); i > 0; i--)
                names.add(input.readString());
            count = input.readInt();
            startOfBlocks = input.readLong();
        }

        List<String> names()
        {
            return names;
        }

        int count()
        {
            return count;
        }

        Rows open()
        {
            return new Rows(this, IndexFileUtils.instance().openInput(file));
        }
    }

    /**
     * A walk through a list, for one thread.
     */
    static final class Rows implements SharedRows.RowList
    {
        private final int count;
        private final long startOfBlocks;
        private final IndexInputReader input;
        /** Of the current block. */
        final int[] rows = new int[ROWS_OF_A_BLOCK];
        private final long[] older = new long[WORDS_OF_A_BLOCK];
        private final long[] packed = new long[ROWS_OF_A_BLOCK / 2 + 1];
        int size;
        int position;
        private int block = -1;
        /** The first row of the block after this one. */
        private int firstOfNext;
        /** A row after which the list has no other one before the block. */
        private int lastBefore;

        private Rows(RowsOfSegment list, IndexInputReader input)
        {
            this.count = list.count;
            this.startOfBlocks = list.startOfBlocks;
            this.input = input;
        }

        @Override
        public int firstFrom(int row) throws IOException
        {
            if (count == 0)
                return DocIdSetIterator.NO_MORE_DOCS;
            if (block < 0 || row >= firstOfNext || row <= lastBefore)
                read(blockOf(row));
            else if (position > 0 && rows[position - 1] >= row)
                position = 0;
            while (position < size && rows[position] < row)
                position++;
            if (position < size)
                return rows[position];
            return read(block + 1) ? rows[0] : DocIdSetIterator.NO_MORE_DOCS;
        }

        /**
         * @return the last block that doesn't begin after the row, or the first one
         */
        private int blockOf(int row) throws IOException
        {
            int low = block < 0 || row <= lastBefore ? 0 : block;
            int step = 1;
            while (low + step < blocks() && firstRow(low + step) <= row)
            {
                low += step;
                step *= 2;
            }
            int high = Math.min(blocks(), low + step) - 1;
            while (low < high)
            {
                int middle = (low + high + 1) >>> 1;
                if (firstRow(middle) <= row)
                    low = middle;
                else
                    high = middle - 1;
            }
            return low;
        }

        private int firstRow(int ofBlock) throws IOException
        {
            input.seek(startOfBlocks + (long) ofBlock * BYTES_OF_AN_ENTRY);
            return input.readInt();
        }

        int count()
        {
            return count;
        }

        private int blocks()
        {
            return (count + ROWS_OF_A_BLOCK - 1) / ROWS_OF_A_BLOCK;
        }

        /**
         * @return the place of the current row in the list
         */
        int place()
        {
            return block * ROWS_OF_A_BLOCK + position;
        }

        /**
         * Goes to a row by its place in the list, which can be before the current one.
         *
         * @return false if the list has fewer rows
         */
        boolean goTo(int place) throws IOException
        {
            if (place >= count)
                return false;
            if (place / ROWS_OF_A_BLOCK != block && !read(place / ROWS_OF_A_BLOCK))
                return false;
            position = place % ROWS_OF_A_BLOCK;
            return true;
        }

        private boolean read(int next) throws IOException
        {
            if (next >= blocks())
            {
                position = size;
                return false;
            }
            boolean isNext = block >= 0 && next == block + 1;
            int last = isNext ? rows[size - 1] : -1;
            input.seek(startOfBlocks + (long) next * BYTES_OF_AN_ENTRY);
            rows[0] = input.readInt();
            lastBefore = isNext ? last : next == 0 ? -1 : rows[0] - 1;
            long start = input.readLong();
            firstOfNext = next + 1 < blocks() ? input.readInt() : DocIdSetIterator.NO_MORE_DOCS;
            block = next;
            position = 0;
            size = Math.min(ROWS_OF_A_BLOCK, count - next * ROWS_OF_A_BLOCK);
            input.seek(start);
            int bits = input.readByte();
            byte kind = input.readByte();
            int words = words(bits, size);
            for (int word = 0; word < words; word++)
                packed[word] = input.readLong();
            packed[words] = 0;
            unpack(bits);
            for (int word = 0; word < WORDS_OF_A_BLOCK; word++)
                older[word] = kind == SOME ? input.readLong() : kind == ALL ? -1 : 0;
            return true;
        }

        private void unpack(int bits)
        {
            int row = rows[0];
            if (bits == 0)
            {
                for (int i = 1; i < size; i++)
                    rows[i] = ++row;
                return;
            }
            long mask = -1L >>> -bits;
            int place = 0;
            for (int i = 1; i < size; i++, place += bits)
            {
                int word = place >> 6;
                long gap = packed[word] >>> place;
                if ((place & Long.SIZE - 1) + bits > Long.SIZE)
                    gap |= packed[word + 1] << -place;
                row += (int) (gap & mask) + 1;
                rows[i] = row;
            }
        }

        @Override
        public boolean isOlder()
        {
            return (older[position >> 6] & 1L << position) != 0;
        }

        @Override
        public void close()
        {
            input.close();
        }
    }

    private final FileHandle file;
    private final List<RowsOfSegment> lists = new ArrayList<>();

    /**
     * @param isChecked whether to read all of it for its checksum. A list with a row too few would hide rows from searches
     * @throws IOException also if it wasn't written to its end
     */
    SharedRowsFile(File from, boolean isChecked) throws IOException
    {
        file = new FileHandle.Builder(from).order(ByteOrder.LITTLE_ENDIAN).withChunkCache(ChunkCache.instance).complete();
        try (IndexInput input = IndexFileUtils.instance().openInput(file))
        {
            if (isChecked)
                checkContent();
            long end = input.length() - 2 * Long.BYTES - Integer.BYTES;
            if (end < 0)
                throw new IOException(from + " is too short");
            input.seek(end);
            long start = input.readLong();
            int magic = input.readInt();
            if (magic != MAGIC && magic >>> Byte.SIZE == MAGIC >>> Byte.SIZE)
                throw new OtherVersionException(from + " has another version");
            if (magic != MAGIC || start < 0 || start > end)
                throw new IOException(from + " has no end");
            input.seek(start);
            for (int i = input.readInt(); i > 0; i--)
                lists.add(new RowsOfSegment(input));
        }
        catch (IOException | RuntimeException | FSError e)
        {
            file.close();
            throw e;
        }
    }

    private void checkContent() throws IOException
    {
        try (IndexInput input = IndexFileUtils.instance().openInput(file))
        {
            if (input.length() < Long.BYTES)
                throw new IOException(file.path() + " is too short");
            CRC32 checksum = new CRC32();
            byte[] buffer = new byte[4096];
            for (long left = input.length() - Long.BYTES; left > 0; )
            {
                int size = (int) Math.min(left, buffer.length);
                input.readBytes(buffer, 0, size);
                checksum.update(buffer, 0, size);
                left -= size;
            }
            if (input.readLong() != checksum.getValue())
                throw new IOException(file.path() + " has a wrong checksum");
        }
    }

    List<RowsOfSegment> lists()
    {
        return lists;
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(file);
    }
}
