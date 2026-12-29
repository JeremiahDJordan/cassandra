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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.disk.io.IndexInputReader;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.lucene.codecs.lucene90.IndexedDISI;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.ChecksumIndexInput;

/**
 * Lists of the rows that segments share with others, in one file that is written once. Nothing of a list is on the heap while it is read, however long it is.
 */
final class SharedRowsFile implements Closeable
{
    private static final int MAGIC = 0x53524f57;
    /** Without the rank tables of Lucene, as only the rows are asked for and not their positions. */
    private static final byte NO_RANKS = -1;

    private static final class Place
    {
        private final long start;
        private final long length;
        private final int jumps;
        private final int count;

        private Place(long start, long length, int jumps, int count)
        {
            this.start = start;
            this.length = length;
            this.jumps = jumps;
            this.count = count;
        }
    }

    private static final class Counter extends DocIdSetIterator
    {
        private final DocIdSetIterator rows;
        private int count;

        private Counter(DocIdSetIterator rows)
        {
            this.rows = rows;
        }

        @Override
        public int docID()
        {
            return rows.docID();
        }

        @Override
        public int nextDoc() throws IOException
        {
            int row = rows.nextDoc();
            if (row != NO_MORE_DOCS)
                count++;
            return row;
        }

        @Override
        public int advance(int target)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long cost()
        {
            return rows.cost();
        }
    }

    static final class Writer implements Closeable
    {
        private final IndexOutputWriter output;
        private final List<String> names = new ArrayList<>();
        private final List<Place> places = new ArrayList<>();

        Writer(File file) throws IOException
        {
            output = IndexFileUtils.instance().openOutput(file, ByteOrder.LITTLE_ENDIAN, false, Version.LATEST);
        }

        /**
         * @return how many rows there were
         */
        int add(String name, DocIdSetIterator rows) throws IOException
        {
            long start = output.getFilePointer();
            Counter counter = new Counter(rows);
            int jumps = Short.toUnsignedInt(IndexedDISI.writeBitSet(counter, output, NO_RANKS));
            names.add(name);
            places.add(new Place(start, output.getFilePointer() - start, jumps, counter.count));
            return counter.count;
        }

        /**
         * To be called at the end. A file without it isn't used.
         */
        void finish() throws IOException
        {
            long start = output.getFilePointer();
            output.writeInt(names.size());
            for (int i = 0; i < names.size(); i++)
            {
                Place place = places.get(i);
                output.writeString(names.get(i));
                output.writeLong(place.start);
                output.writeLong(place.length);
                output.writeInt(place.jumps);
                output.writeInt(place.count);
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
     * One list, for one thread. It is asked for ascending rows.
     */
    static final class Rows implements Closeable
    {
        private final IndexInputReader input;
        private final IndexedDISI rows;
        private final int count;

        private Rows(IndexInputReader input, Place place) throws IOException
        {
            this.input = input;
            this.count = place.count;
            this.rows = new IndexedDISI(input, place.start, place.length, place.jumps, NO_RANKS, place.count);
        }

        int count()
        {
            return count;
        }

        /**
         * @return a walk through the list, in place of the other methods
         */
        DocIdSetIterator iterator()
        {
            return rows;
        }

        /**
         * @param row not less than the last one
         */
        boolean contains(int row) throws IOException
        {
            return rows.advanceExact(row);
        }

        /**
         * @return the first row of the list that isn't less, or {@link DocIdSetIterator#NO_MORE_DOCS}
         */
        int firstFrom(int row) throws IOException
        {
            return rows.docID() >= row ? rows.docID() : rows.advance(row);
        }

        @Override
        public void close()
        {
            input.close();
        }
    }

    private final FileHandle file;
    private final Map<String, Place> places = new HashMap<>();

    /**
     * @throws IOException also if it wasn't written to its end
     */
    SharedRowsFile(File from) throws IOException
    {
        this(from, true);
    }

    /**
     * @param isChecked whether to read all of it for its checksum. A list with a row too few would hide rows from searches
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
                places.put(input.readString(), new Place(input.readLong(), input.readLong(), input.readInt(), input.readInt()));
        }
        catch (IOException | RuntimeException | FSError e)
        {
            file.close();
            throw e;
        }
    }

    private void checkContent() throws IOException
    {
        try (IndexInput input = IndexFileUtils.instance().openInput(file);
             ChecksumIndexInput checked = IndexFileUtils.getBufferedChecksumIndexInput(input, Version.LATEST))
        {
            if (input.length() < Long.BYTES)
                throw new IOException(file.path() + " is too short");
            byte[] buffer = new byte[4096];
            for (long left = input.length() - Long.BYTES; left > 0; )
            {
                int size = (int) Math.min(left, buffer.length);
                checked.readBytes(buffer, 0, size);
                left -= size;
            }
            long checksum = checked.getChecksum();
            if (input.readLong() != checksum)
                throw new IOException(file.path() + " has a wrong checksum");
        }
    }

    Set<String> names()
    {
        return places.keySet();
    }

    /**
     * @return {@code null} if the file hasn't the list
     */
    @Nullable
    Rows open(String name) throws IOException
    {
        Place place = places.get(name);
        if (place == null)
            return null;
        IndexInputReader input = IndexFileUtils.instance().openInput(file);
        try
        {
            return new Rows(input, place);
        }
        catch (IOException | RuntimeException | FSError e)
        {
            input.close();
            throw e;
        }
    }

    @Override
    public void close()
    {
        file.close();
    }
}
