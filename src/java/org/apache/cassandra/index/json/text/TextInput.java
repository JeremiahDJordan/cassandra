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
package org.apache.cassandra.index.json.text;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

import io.netty.util.concurrent.FastThreadLocal;

import org.apache.cassandra.index.sai.disk.v10.V10RebuffererPageSource;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageSource;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.RandomAccessInput;

/**
 * A file of Cassandra read through the {@link IndexInput} interface, mapped into memory or through the chunk cache, as
 * its {@link FileHandle} says. Each clone and each slice has a place of its own. Callers do not need to close clones
 * and a chunk has to be given back, so clones keep a copy of the page where they are, or hold its chunk until the end
 * of a {@link #chunksOfSearch search} or until {@link #release()} is called. If the file is mapped nothing is copied or
 * given back, and none of them may be read after the file is closed.
 */
public final class TextInput extends IndexInput implements RandomAccessInput, V10PageSource
{
    /**
     * The memory of each clone and slice of a file that isn't mapped, from its first read on, on the heap. During a
     * search it is a chunk that the cache can't free, which can be larger, see {@link #bytesOfReader}. An open external
     * posting list holds one clone for its posting blocks and lazily opens a second clone for its skip directory when
     * the directory lies on another page.
     */
    public static final int BYTES_OF_CLONE = PageAware.PAGE_SIZE;
    private static final int BYTES_OF_WHOLE = 1 << 16;

    private static final FastThreadLocal<Chunks> chunks = new FastThreadLocal<>()
    {
        @Override
        protected Chunks initialValue()
        {
            return new Chunks();
        }
    };

    /**
     * The chunks of the cache that a search of this thread reads, each until its reader goes on to another one or the search is
     * at its end.
     */
    static final class Chunks implements AutoCloseable
    {
        private List<TextInput> readers = new ArrayList<>();
        /** The open ones. */
        private final List<ListChunks> ofLists = new ArrayList<>();
        /** Those that aren't at their end, as one can be within another. */
        private int searches;
        @Nullable
        private Probe probe;
        private boolean stopsAtMissing;

        @Override
        public void close()
        {
            if (--searches > 0)
                return;
            forgetAll(readers);
            for (ListChunks list : ofLists)
                list.giveBack();
            ofLists.clear();
        }

        private static void forgetAll(List<TextInput> readers)
        {
            for (TextInput reader : readers)
                reader.forgetPage();
            readers.clear();
        }
    }

    /**
     * The chunks of a list that can be closed before the end of a search.
     */
    static final class ListChunks
    {
        private List<TextInput> readers = new ArrayList<>();
        /** Whether the search that is open gives them back at its end. */
        private boolean isInSearch;
        private boolean isReading;
        private boolean isClosed;

        /**
         * What this thread reads for the first time from now on belongs to the list, until {@link #endRead}.
         */
        void startRead()
        {
            Chunks ofThread = chunks.get();
            if (!isInSearch && ofThread.searches > 0)
            {
                isInSearch = true;
                ofThread.ofLists.add(this);
            }
            swapReaders(ofThread);
            isReading = true;
        }

        void endRead()
        {
            isReading = false;
            swapReaders(chunks.get());
            if (isClosed)
                close();
        }

        private void swapReaders(Chunks ofThread)
        {
            List<TextInput> others = ofThread.readers;
            ofThread.readers = readers;
            readers = others;
        }

        private void giveBack()
        {
            Chunks.forgetAll(readers);
            isInSearch = false;
        }

        /**
         * A list that needs more memory while it is read can be closed for that. Its chunks are given back at the end of the read then.
         */
        void close()
        {
            isClosed = true;
            if (isReading)
                return;
            if (isInSearch)
                chunks.get().ofLists.remove(this);
            giveBack();
        }
    }

    /**
     * All parts of files that this thread reads for the first time from now on read the chunks themselves.
     *
     * @return to be closed by the same thread at the end of the search. What is read after that has a copy
     */
    static Chunks chunksOfSearch()
    {
        Chunks ofThread = chunks.get();
        ofThread.searches++;
        return ofThread;
    }

    /**
     * Decides which parts of the files a thread reads.
     */
    interface Probe
    {
        /**
         * @param name of the file, as in {@link TextFiles}
         * @param isLoaded false if the read would wait for the chunk cache
         * @return whether to read the place, else the read ends with {@link MissingPart}
         */
        boolean canRead(String name, long place, boolean isLoaded);
    }

    /**
     * @param probe is asked for each chunk or page that this thread reads from now on, {@code null} for none. Readers that were used with one can't be used after it
     */
    static void setProbe(@Nullable Probe probe)
    {
        chunks.get().probe = probe;
    }

    @Nullable
    static Probe probe()
    {
        return chunks.get().probe;
    }

    /**
     * @param stops whether a read that would wait for the chunk cache ends with {@link MissingPart} from now on, in this thread
     */
    static void stopAtMissing(boolean stops)
    {
        chunks.get().stopsAtMissing = stops;
    }

    static boolean stopsAtMissing()
    {
        return chunks.get().stopsAtMissing;
    }

    private static final class OpenFile
    {
        private final String name;
        private final FileHandle handle;
        private final boolean isMapped;
        private final boolean isForMerge;
        private volatile boolean isClosed;

        private OpenFile(String name, FileHandle handle, boolean isForMerge)
        {
            this.name = name;
            this.handle = handle;
            this.isMapped = handle.rebuffererFactory().chunkSize() < 0;
            this.isForMerge = isForMerge;
        }
    }

    private final OpenFile file;
    /** Of this part, in the file. */
    private final long start;
    private final long end;
    private boolean isPart;
    /** Of a page, which is read past the cache if it is a larger one. */
    private int pageBytes;
    private long position;
    /** The copy of a page or the bytes of the chunk, {@code null} before the first read. */
    @Nullable
    private ByteBuffer page;
    @Nullable
    private ByteBuffer bigEndianPage;
    /** What gives the chunk, and the chunk, {@code null} if this has a copy. */
    @Nullable
    private Rebufferer rebufferer;
    @Nullable
    private Rebufferer.BufferHolder chunk;
    /** Of the page in the file. The limit isn't after the end of this part. */
    private long pageStart;
    private long pageLimit;

    private TextInput(String description, OpenFile file, long start, long end, boolean isPart, int pageBytes)
    {
        super(description);
        this.file = file;
        this.start = start;
        this.end = end;
        this.isPart = isPart;
        this.pageBytes = pageBytes;
        this.position = start;
    }

    /**
     * @param name as in {@link TextFiles}, which can be another one than on disk
     * @param file is closed with this input
     */
    public static TextInput open(String name, FileHandle file)
    {
        return new TextInput(file.path(), new OpenFile(name, file, false), 0, file.dataLength(), false, BYTES_OF_CLONE);
    }

    /**
     * Opens a file for sequential merge reads through its {@link Rebufferer}, verifying pages when configured on
     * the handle without touching the chunk cache.
     *
     * @param name as in {@link TextFiles}, which can be another one than on disk
     * @param file is closed with this input
     */
    public static TextInput openForMerge(String name, FileHandle file)
    {
        return openForMerge(name, file, 0, file.dataLength());
    }

    /**
     * Opens a slice of a file for sequential merge reads through its {@link Rebufferer}, closing {@code file} when
     * this input is closed.
     */
    public static TextInput openForMerge(String name, FileHandle file, long start, long length)
    {
        if (start < 0 || length < 0 || start > file.dataLength() - length)
            throw new IllegalArgumentException("slice out of bounds: start=" + start + ",length=" + length + ",fileLength=" + file.dataLength() + ": " + file.path());
        int chunkSize = file.scanBufferSize(V10RebuffererPageSource.SCAN_BUFFER_BYTES);
        int bufferBytes = chunkSize > 0 ? chunkSize : BYTES_OF_WHOLE;
        return new TextInput(file.path(), new OpenFile(name, file, true), start, start + length, false, bufferBytes);
    }

    public FileHandle handle()
    {
        return file.handle;
    }

    /**
     * @return what each clone and slice that is being read holds of the file, a chunk or a copy of one
     */
    int bytesOfReader()
    {
        return file.isMapped ? 0 : Math.max(BYTES_OF_CLONE, file.handle.rebuffererFactory().chunkSize());
    }

    /**
     * @return the smallest page size that reads can return in parts, or {@code 0} when mapped without page checks
     */
    int bytesOfPagePart()
    {
        if (!file.isMapped)
            return bytesOfReader();
        return file.handle.rebuffererFactory().pageCheck() != null ? PageAware.PAGE_SIZE : 0;
    }

    @Override
    public int pageSize()
    {
        return Math.max(PageAware.PAGE_SIZE, file.isForMerge && !file.isMapped ? pageBytes : bytesOfReader());
    }

    /**
     * @return a clone to read the file from its start to its end, which leaves the chunk cache as it is, see {@link TextFiles#openWhole}
     */
    public TextInput whole()
    {
        TextInput whole = clone();
        whole.pageBytes = BYTES_OF_WHOLE;
        return whole;
    }

    /**
     * Gets the page of a place in the file.
     */
    private void load(long place) throws IOException
    {
        if (file.isClosed)
            throw new AlreadyClosedException("Already closed: " + this);
        Chunks ofThread = chunks.get();
        boolean holds = file.isMapped || rebufferer != null || page == null && pageBytes == BYTES_OF_CLONE && ofThread.searches > 0;
        boolean stopsAtMissing = ofThread.stopsAtMissing && !file.isMapped;
        if (stopsAtMissing && !holds && !file.handle.rebuffererFactory().isLoaded(place))
            throw MissingPart.INSTANCE;
        Probe probe = ofThread.probe;
        if (probe != null && !probe.canRead(file.name, place, file.isMapped || file.handle.rebuffererFactory().isLoaded(place)))
            throw MissingPart.INSTANCE;
        if (holds)
            hold(place, stopsAtMissing);
        else
            copy(place);
        // to be asked again for the next page
        if (probe != null && file.isMapped)
            pageLimit = Math.min(pageLimit, PageAware.pageStart(place) + PageAware.PAGE_SIZE);
        if (place >= pageLimit)
            throw pastEnd();
    }

    private void hold(long place, boolean stopsAtMissing)
    {
        if (rebufferer == null)
        {
            rebufferer = file.handle.instantiateRebufferer(null, ReadPattern.RANDOM);
            if (!file.isMapped)
                chunks.get().readers.add(this);
        }
        leaveChunk();
        Rebufferer.BufferHolder next = stopsAtMissing ? rebufferer.rebufferIfLoaded(place) : rebufferer.rebuffer(place);
        if (next == null)
            throw MissingPart.INSTANCE;
        chunk = next;
        page = chunk.buffer().order(ByteOrder.LITTLE_ENDIAN);
        pageStart = chunk.offset();
        pageLimit = Math.min(end, pageStart + page.limit());
    }

    private void copy(long place) throws IOException
    {
        if (page == null)
            page = ByteBuffer.allocate(pageBytes).order(ByteOrder.LITTLE_ENDIAN);
        bigEndianPage = null;
        // nothing is there if the read fails
        pageLimit = 0;
        pageStart = place & -pageBytes;
        page.clear();
        if (pageBytes == BYTES_OF_CLONE || file.isForMerge)
            readChunk(place);
        else
            file.handle.channel.read(page, pageStart);
        pageLimit = Math.min(end, pageStart + page.position());
    }

    private void readChunk(long place)
    {
        Rebufferer rebufferer = file.isForMerge ? file.handle.instantiateScanRebufferer(V10RebuffererPageSource.SCAN_BUFFER_BYTES)
                                                : file.handle.instantiateRebufferer(null, ReadPattern.RANDOM);
        try
        {
            Rebufferer.BufferHolder chunk = rebufferer.rebuffer(place);
            try
            {
                ByteBuffer source = chunk.buffer();
                source.position((int) (pageStart - chunk.offset()));
                source.limit(Math.min(source.limit(), source.position() + pageBytes));
                page.put(source);
            }
            finally
            {
                chunk.release();
            }
        }
        finally
        {
            rebufferer.closeReader();
        }
    }

    @Override
    public int loadedOffset(long place, int length)
    {
        if (place < 0L || length <= 0)
            return -1;
        long inFile = start + place;
        if (inFile >= pageStart && inFile <= pageLimit - length)
            return (int) (inFile - pageStart);
        return -1;
    }

    /**
     * Loads the page of {@code place} if needed and returns its byte offset in {@link #bigEndianPage()} when
     * {@code length} bytes fit inside that page, or {@code -1} when they cross its end.
     */
    @Override
    public int contiguousOffset(long place, int length) throws IOException
    {
        if (place < 0)
            throw new IllegalArgumentException("Negative position: " + place + " in " + this);
        long inFile = start + place;
        if (inFile + length > end)
            throw pastEnd();
        if (inFile < pageStart || inFile >= pageLimit)
            load(inFile);
        if (inFile + length > pageLimit)
            return -1;
        return (int) (inFile - pageStart);
    }

    /**
     * @return the loaded page in big-endian byte order, limited to this slice's end
     */
    @Override
    public ByteBuffer bigEndianPage()
    {
        if (bigEndianPage == null)
        {
            bigEndianPage = page.duplicate().order(ByteOrder.BIG_ENDIAN);
            bigEndianPage.position(0).limit((int) (pageLimit - pageStart));
        }
        return bigEndianPage;
    }

    @Override
    public int pageRemaining(long place)
    {
        return (int) (pageLimit - (start + place));
    }

    @Override
    public String filePath()
    {
        return toString();
    }

    @Override
    public void readBytes(long place, byte[] dst, int dstOff, int length) throws IOException
    {
        seek(place);
        readBytes(dst, dstOff, length);
    }

    private EOFException pastEnd()
    {
        return new EOFException("read past EOF: " + this);
    }

    /**
     * @return the place in the page, or -1 if the value goes over its end
     */
    private int find(long place, int bytes) throws IOException
    {
        if (place < pageStart || place + bytes > pageLimit)
        {
            if (place + bytes > end)
                throw pastEnd();
            if (place < pageStart || place >= pageLimit)
                load(place);
            if (place + bytes > pageLimit)
                return -1;
        }
        return (int) (place - pageStart);
    }

    private byte byteAt(long place) throws IOException
    {
        int index = find(place, Byte.BYTES);
        return page.get(index);
    }

    private short shortAt(long place) throws IOException
    {
        int index = find(place, Short.BYTES);
        return index < 0 ? (short) valueOverPages(place, Short.BYTES) : page.getShort(index);
    }

    private int intAt(long place) throws IOException
    {
        int index = find(place, Integer.BYTES);
        return index < 0 ? (int) valueOverPages(place, Integer.BYTES) : page.getInt(index);
    }

    private long longAt(long place) throws IOException
    {
        int index = find(place, Long.BYTES);
        return index < 0 ? valueOverPages(place, Long.BYTES) : page.getLong(index);
    }

    private long valueOverPages(long place, int bytes) throws IOException
    {
        long value = 0;
        for (int i = 0; i < bytes; i++)
            value |= (byteAt(place + i) & 0xFFL) << i * Byte.SIZE;
        return value;
    }

    @Override
    public byte readByte() throws IOException
    {
        // most are in the page
        long index = position - pageStart;
        byte value = index >= 0 && position < pageLimit ? page.get((int) index) : byteAt(position);
        position++;
        return value;
    }

    @Override
    public short readShort() throws IOException
    {
        short value = shortAt(position);
        position += Short.BYTES;
        return value;
    }

    @Override
    public int readInt() throws IOException
    {
        int value = intAt(position);
        position += Integer.BYTES;
        return value;
    }

    @Override
    public long readLong() throws IOException
    {
        long value = longAt(position);
        position += Long.BYTES;
        return value;
    }

    @Override
    public void readBytes(byte[] target, int offset, int length) throws IOException
    {
        if (length > end - position)
            throw pastEnd();
        for (int done = 0; done < length; )
        {
            int index = find(position, Byte.BYTES);
            int bytes = (int) Math.min(length - done, pageLimit - position);
            page.clear().position(index);
            page.get(target, offset + done, bytes);
            done += bytes;
            position += bytes;
        }
    }

    @Override
    public void readLongs(long[] target, int offset, int length) throws IOException
    {
        for (int done = 0; done < length; )
        {
            int index = find(position, Long.BYTES);
            if (index < 0)
            {
                target[offset + done++] = readLong();
                continue;
            }
            int longs = (int) Math.min(length - done, (pageLimit - position) / Long.BYTES);
            page.clear().position(index);
            page.asLongBuffer().get(target, offset + done, longs);
            done += longs;
            position += (long) longs * Long.BYTES;
        }
    }

    @Override
    public byte readByte(long place) throws IOException
    {
        long inFile = start + place;
        if (place >= 0 && inFile >= pageStart && inFile < pageLimit)
            return page.get((int) (inFile - pageStart));
        return byteAt(placeInFile(place));
    }

    @Override
    public short readShort(long place) throws IOException
    {
        return shortAt(placeInFile(place));
    }

    @Override
    public int readInt(long place) throws IOException
    {
        return intAt(placeInFile(place));
    }

    @Override
    public long readLong(long place) throws IOException
    {
        return longAt(placeInFile(place));
    }

    private long placeInFile(long place) throws IOException
    {
        if (place < 0)
            throw new IllegalArgumentException("Negative position: " + place + " in " + this);
        if (place > length())
            throw pastEnd();
        return start + place;
    }

    @Override
    public long getFilePointer()
    {
        return position - start;
    }

    @Override
    public void seek(long place) throws IOException
    {
        position = placeInFile(place);
    }

    @Override
    public long length()
    {
        return end - start;
    }

    @Override
    public TextInput clone()
    {
        TextInput clone = (TextInput) super.clone();
        clone.isPart = true;
        // these are given back by this input
        clone.chunk = null;
        clone.rebufferer = null;
        clone.forgetPage();
        return clone;
    }

    /**
     * Releases any chunk held by a throwaway clone so it is not pinned until the end of a search or filter list.
     */
    @Override
    public void release()
    {
        if (rebufferer != null && !file.isMapped)
            chunks.get().readers.remove(this);
        forgetPage();
    }

    private void forgetPage()
    {
        leaveChunk();
        if (rebufferer != null)
            rebufferer.closeReader();
        rebufferer = null;
    }

    private void leaveChunk()
    {
        if (chunk != null)
            chunk.release();
        chunk = null;
        page = null;
        bigEndianPage = null;
        pageStart = 0;
        pageLimit = 0;
    }

    @Override
    public TextInput slice(String description, long offset, long length)
    {
        if (offset < 0 || length < 0 || offset > length() - length)
            throw new IllegalArgumentException("slice() " + description + " out of bounds: offset=" + offset + ",length=" + length + ",fileLength=" + length() + ": " + this);
        return new TextInput(getFullSliceDescription(description), file, start + offset, start + offset + length, true, pageBytes);
    }

    /**
     * Closes the file, if this is neither a clone nor a slice.
     */
    @Override
    public void close()
    {
        if (isPart || file.isClosed)
            return;
        file.isClosed = true;
        forgetPage();
        file.handle.close();
    }
}
