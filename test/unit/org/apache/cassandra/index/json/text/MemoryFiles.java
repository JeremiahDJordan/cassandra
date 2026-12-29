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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.SetMultimap;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageSource;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;

/**
 * The files of a segment in memory. A file can be created once, and has to be synced before the last one is there.
 */
final class MemoryFiles implements TextFiles
{
    private final ByteBuffersDirectory directory = new ByteBuffersDirectory();
    private final List<String> synced = new ArrayList<>();
    /** Pages by name of the file. */
    private final SetMultimap<String, Long> asked = HashMultimap.create();
    private final SetMultimap<String, Long> readBefore = HashMultimap.create();
    /** Whether they are as files that are read through the chunk cache, which has nothing at first. */
    private boolean isCached;
    private boolean loads;
    /** Pages by name of the file that are in the cache, and those that are being loaded. */
    private final SetMultimap<String, Long> loaded = HashMultimap.create();
    private final SetMultimap<String, Long> loading = HashMultimap.create();
    private int waits;
    private int pagesRead;
    /** Whether a wait for one page is over before the others that were asked for are there. */
    private boolean isSlow;
    /** The files of all segments of a search, whose loads go on at the same time. */
    private List<MemoryFiles> together = List.of(this);

    @Override
    public IndexOutput create(String name) throws IOException
    {
        if (!TextFiles.names().contains(name))
            throw new AssertionError(name);
        if (name.equals(META) && synced.size() != TextFiles.names().size() - 1)
            throw new AssertionError("Synced are only " + synced);
        return directory.createOutput(name, IOContext.DEFAULT);
    }

    @Override
    public IndexInput open(String name) throws IOException
    {
        return new Pages(name, directory.openInput(name, IOContext.DEFAULT), 0, true);
    }

    @Override
    public IndexInput openWhole(String name) throws IOException
    {
        return new Pages(name, directory.openInput(name, IOContext.DEFAULT), 0, false);
    }

    /**
     * Notes the pages that are read and weren't asked for.
     */
    private final class Pages extends FilterIndexInput implements V10PageSource
    {
        private final String name;
        private final long start;
        private final boolean trackPages;
        @Nullable
        private byte[] pageBytes;
        @Nullable
        private ByteBuffer pageBuf;
        private long pageStart;
        private long pageLimit;

        private Pages(String name, IndexInput in, long start, boolean trackPages)
        {
            super(name, in);
            this.name = name;
            this.start = start;
            this.trackPages = trackPages;
        }

        private void readAt(long pos, int bytes)
        {
            if (!trackPages || bytes <= 0)
                return;
            for (long page = page(start + pos); page <= page(start + pos + bytes - 1); page++)
            {
                if (!asked.containsEntry(name, page))
                    readBefore.put(name, page);
                if (!isCached)
                    continue;
                boolean isLoaded = loaded.containsEntry(name, page);
                if (TextInput.stopsAtMissing() && !isLoaded)
                    throw MissingPart.INSTANCE;
                TextInput.Probe probe = TextInput.probe();
                if (probe != null && !probe.canRead(name, Math.max(page << 12, start + pos), isLoaded))
                    throw MissingPart.INSTANCE;
                if (isLoaded)
                    continue;
                // while it is loaded all others are that were asked for, but no later parts of files with its name
                waits++;
                loaded.put(name, page);
                long last = page;
                if (isSlow)
                    continue;
                for (MemoryFiles files : together)
                {
                    files.loading.entries().removeIf(load -> {
                        if (load.getKey().equals(name) && load.getValue() > last)
                            return false;
                        files.loaded.put(load.getKey(), load.getValue());
                        return true;
                    });
                }
            }
        }

        @Override
        public int contiguousOffset(long place, int length) throws IOException
        {
            if (place < 0)
                throw new IllegalArgumentException("Negative position: " + place + " in " + this);
            if (length < 0 || place + length > length())
                throw new EOFException("read past EOF: " + this);
            readAt(place, 1);
            if (pageBuf == null || place < pageStart || place >= pageLimit)
            {
                pagesRead++;
                long inFile = start + place;
                long alignedInFile = PageAware.pageStart(inFile);
                long pStart = Math.max(0L, alignedInFile - start);
                long pEnd = Math.min(length(), alignedInFile + PageAware.PAGE_SIZE - start);
                int pLen = (int) (pEnd - pStart);
                if (pageBytes == null)
                {
                    pageBytes = new byte[PageAware.PAGE_SIZE];
                    pageBuf = ByteBuffer.wrap(pageBytes).order(ByteOrder.BIG_ENDIAN);
                }
                long saved = in.getFilePointer();
                in.seek(pStart);
                in.readBytes(pageBytes, 0, pLen);
                in.seek(saved);
                pageStart = pStart;
                pageLimit = pEnd;
                pageBuf.clear().limit(pLen);
            }
            if (place + length > pageLimit)
                return -1;
            return (int) (place - pageStart);
        }

        @Override
        public ByteBuffer bigEndianPage()
        {
            return pageBuf;
        }

        @Override
        public int pageRemaining(long place)
        {
            return (int) (pageLimit - place);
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

        @Override
        public void release()
        {
            pageStart = 0;
            pageLimit = 0;
        }

        @Override
        public byte readByte() throws IOException
        {
            readAt(getFilePointer(), 1);
            return super.readByte();
        }

        @Override
        public void readBytes(byte[] bytes, int offset, int length) throws IOException
        {
            readAt(getFilePointer(), length);
            super.readBytes(bytes, offset, length);
        }

        @Override
        public IndexInput slice(String description, long offset, long length) throws IOException
        {
            return new Pages(name, in.slice(description, offset, length), start + offset, trackPages);
        }

        @Override
        public Pages clone()
        {
            return new Pages(name, in.clone(), start, trackPages);
        }
    }

    private static long page(long position)
    {
        return position >> 12;
    }

    int pagesRead()
    {
        return pagesRead;
    }

    void forgetPages()
    {
        pagesRead = 0;
        asked.clear();
        readBefore.clear();
    }

    /**
     * @return how many pages were asked for
     */
    int asked(String name)
    {
        return asked.get(name).size();
    }

    /**
     * @return how many pages were read that weren't asked for before
     */
    int readBefore(String name)
    {
        return readBefore.get(name).size();
    }

    /**
     * Empties the cache.
     *
     * @param loads whether what is asked for is loaded
     */
    void setCached(boolean loads, List<MemoryFiles> together)
    {
        this.together = together;
        isCached = true;
        this.loads = loads;
        loaded.clear();
        loading.clear();
        waits = 0;
    }

    /**
     * They are as mapped files again, as at first.
     */
    void setMapped()
    {
        isCached = false;
    }

    void setSlow(boolean isSlow)
    {
        this.isSlow = isSlow;
    }

    /**
     * @return how often a read had to wait
     */
    int waits()
    {
        return waits;
    }

    @Override
    public Ahead openAhead(String name)
    {
        return new Ahead()
        {
            @Override
            public void ask(long from, long to)
            {
                for (long page = page(from); from < to && page <= page(to - 1); page++)
                    asked.put(name, page);
            }

            @Override
            public long length()
            {
                try
                {
                    return directory.fileLength(name);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            public boolean isCached()
            {
                return isCached;
            }

            @Override
            public long ask(Prefetches ofSearch, long from, long to)
            {
                ask(from, to);
                for (long page = page(from); loads && page <= page(to - 1); page++)
                    loading.put(name, page);
                return to;
            }
        };
    }

    @Override
    public void sync(String name)
    {
        synced.add(name);
    }

    List<String> synced()
    {
        return synced;
    }

    byte[] bytes(String name) throws IOException
    {
        try (IndexInput in = open(name))
        {
            byte[] bytes = new byte[(int) in.length()];
            in.readBytes(bytes, 0, bytes.length);
            return bytes;
        }
    }

    void delete(String name) throws IOException
    {
        directory.deleteFile(name);
    }

    void replace(String name, byte[] bytes) throws IOException
    {
        directory.deleteFile(name);
        try (IndexOutput out = directory.createOutput(name, IOContext.DEFAULT))
        {
            out.writeBytes(bytes, bytes.length);
        }
    }
}
