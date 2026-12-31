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
import java.util.List;
import java.util.zip.CRC32;
import javax.annotation.Nullable;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.disk.io.IndexInputReader;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.lucene.codecs.lucene90.IndexedDISI;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.OutputStreamIndexOutput;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;

/**
 * A list of the rows that a segment shares with others, in a file that is written once. Nothing of the list is on the heap while it is read, however long it is.
 */
final class SharedRowsFile implements Closeable
{
    private static final int MAGIC = 0x53524f57;
    /** Without the rank tables of Lucene, as only the rows are asked for and not their positions. */
    private static final byte NO_RANKS = -1;
    /** The list is written in sections for so many rows of the segment each, of which the writer has one in memory. */
    private static final int BITS_OF_A_SECTION = 20;
    private static final int ROWS_OF_A_SECTION = 1 << BITS_OF_A_SECTION;

    private static final class Section
    {
        private final int number;
        private final long start;
        private final long length;
        private final int jumps;
        private final int count;

        private Section(int number, long start, long length, int jumps, int count)
        {
            this.number = number;
            this.start = start;
            this.length = length;
            this.jumps = jumps;
            this.count = count;
        }
    }

    static final class Writer implements Closeable
    {
        /** It isn't synced to disk, as a file that isn't whole after a crash has a wrong checksum. */
        private final IndexOutput output;
        private final List<Section> sections = new ArrayList<>();
        @Nullable
        private FixedBitSet rows;
        private int number = -1;

        Writer(File file) throws IOException
        {
            output = new OutputStreamIndexOutput(file.path(), file.name(), file.newOutputStream(File.WriteMode.OVERWRITE), 1 << 13);
        }

        /**
         * @param row greater than the last one
         */
        void add(int row) throws IOException
        {
            if (row >>> BITS_OF_A_SECTION != number)
            {
                endSection();
                number = row >>> BITS_OF_A_SECTION;
            }
            rows.set(row & ROWS_OF_A_SECTION - 1);
        }

        private void endSection() throws IOException
        {
            if (rows == null)
            {
                rows = new FixedBitSet(ROWS_OF_A_SECTION);
                return;
            }
            int count = rows.cardinality();
            long start = output.getFilePointer();
            int jumps = Short.toUnsignedInt(IndexedDISI.writeBitSet(new BitSetIterator(rows, count), output, NO_RANKS));
            sections.add(new Section(number, start, output.getFilePointer() - start, jumps, count));
            rows.clear(0, ROWS_OF_A_SECTION);
        }

        /**
         * To be called at the end. A file without it isn't used.
         *
         * @param names what the list is for
         */
        void finish(List<String> names) throws IOException
        {
            if (rows != null)
                endSection();
            long start = output.getFilePointer();
            output.writeInt(names.size());
            for (String name : names)
                output.writeString(name);
            output.writeInt(sections.size());
            for (Section section : sections)
            {
                output.writeInt(section.number);
                output.writeLong(section.start);
                output.writeLong(section.length);
                output.writeInt(section.jumps);
                output.writeInt(section.count);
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

    /**
     * A walk through the list, for one thread.
     */
    final class Rows implements SharedRows.RowList
    {
        private final IndexInputReader input;
        private int position;
        /** {@code null} before the first row of a section is asked for. */
        @Nullable
        private IndexedDISI section;

        private Rows(IndexInputReader input)
        {
            this.input = input;
        }

        @Override
        public int firstFrom(int row) throws IOException
        {
            while (position < sections.size() && sections.get(position).number < row >>> BITS_OF_A_SECTION)
                nextSection();
            while (position < sections.size())
            {
                Section current = sections.get(position);
                if (section == null)
                    section = new IndexedDISI(input, current.start, current.length, current.jumps, NO_RANKS, current.count);
                int wanted = current.number == row >>> BITS_OF_A_SECTION ? row & ROWS_OF_A_SECTION - 1 : 0;
                int found = section.docID() >= wanted ? section.docID() : section.advance(wanted);
                if (found != DocIdSetIterator.NO_MORE_DOCS)
                    return (current.number << BITS_OF_A_SECTION) + found;
                nextSection();
            }
            return DocIdSetIterator.NO_MORE_DOCS;
        }

        private void nextSection()
        {
            position++;
            section = null;
        }

        @Override
        public void close()
        {
            input.close();
        }
    }

    private final FileHandle file;
    private final List<String> names = new ArrayList<>();
    private final List<Section> sections = new ArrayList<>();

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
            if (input.readInt() != MAGIC || start < 0 || start > end)
                throw new IOException(from + " has no end");
            input.seek(start);
            for (int i = input.readInt(); i > 0; i--)
                names.add(input.readString());
            for (int i = input.readInt(); i > 0; i--)
                sections.add(new Section(input.readInt(), input.readLong(), input.readLong(), input.readInt(), input.readInt()));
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

    List<String> names()
    {
        return names;
    }

    int count()
    {
        int count = 0;
        for (Section section : sections)
            count += section.count;
        return count;
    }

    Rows open()
    {
        return new Rows(IndexFileUtils.instance().openInput(file));
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(file);
    }
}
