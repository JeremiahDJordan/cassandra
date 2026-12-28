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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Map;
import java.util.function.Consumer;
import java.util.zip.CRC32;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileOutputStreamPlus;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PageCheck;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;

/**
 * The CRC32 of each 4,096 bytes of the files of a segment, as they are in the file. They are the first part of the last file, in
 * pages of 4,096 bytes that end with the checksum of what is before it and of the number of the page. First come those of the last file itself, for the pages after this part,
 * then those of the others in the order of the head. So a page needs one that is before it in the last file, and never itself or a later one, and no two readers can wait for
 * each other.
 */
final class PageChecksums
{
    static final int PAGE_BYTES = PageAware.PAGE_SIZE;
    static final int CHECKSUMS_OF_PAGE = PAGE_BYTES / Integer.BYTES - 1;
    private static final int PLACE_OF_OWN = PAGE_BYTES - Integer.BYTES;

    private final SegmentFiles files;
    private final Consumer<CorruptSSTableException> onDamage;
    /** It is made before the head can be read. */
    private final Check ofMeta;
    private SegmentHead head;
    /** Has the checksums. */
    private FileHandle meta;

    /**
     * @param onDamage is told of each page that isn't as it was written
     */
    PageChecksums(SegmentFiles files, Consumer<CorruptSSTableException> onDamage)
    {
        this.files = files;
        this.onDamage = onDamage;
        ofMeta = new Check(files.file(SegmentFiles.Component.META), true, onDamage);
    }

    /**
     * To be called before the last file is read through its handle, and before others are opened.
     */
    void start(SegmentHead head, FileHandle meta)
    {
        this.head = head;
        this.meta = meta;
        SegmentHead.Entry checksums = head.entry(MetaWriter.CHECKSUMS);
        long end = checksums.place + checksums.length;
        ofMeta.start(checksums, meta.rebuffererFactory(), -end / PAGE_BYTES, endOfParts());
    }

    private long endOfParts()
    {
        long end = 0;
        for (SegmentHead.Entry entry : head.entries.values())
        {
            if (entry.isPart())
                end = Math.max(end, entry.place + entry.length);
        }
        return end;
    }

    /**
     * @return for one file that is opened
     */
    PageCheck of(SegmentFiles.Component component)
    {
        if (component == SegmentFiles.Component.META)
            return ofMeta;
        SegmentHead.Entry checksums = head.entry(MetaWriter.CHECKSUMS);
        long first = pages(endOfParts() - checksums.place - checksums.length);
        long length = 0;
        for (Map.Entry<String, SegmentHead.Entry> file : head.entries.entrySet())
        {
            if (!hasChecksums(file.getKey(), file.getValue()))
                continue;
            if (file.getKey().equals(component.name))
            {
                length = file.getValue().length;
                break;
            }
            first += pages(file.getValue().length);
        }
        Check check = new Check(files.file(component), false, onDamage);
        check.start(checksums, meta.rebuffererFactory(), first, length);
        // the file can be read for a while after the segment was closed
        check.meta = meta.sharedCopy();
        return check;
    }

    static boolean hasChecksums(String name, SegmentHead.Entry entry)
    {
        return !entry.isPart();
    }

    static long pages(long bytes)
    {
        return (bytes + PAGE_BYTES - 1) / PAGE_BYTES;
    }

    /**
     * @param page of checksums from its position on
     * @param number of the page
     */
    static int checksum(ByteBuffer page, int number)
    {
        CRC32 checksum = new CRC32();
        ByteBuffer bytes = page.duplicate();
        bytes.limit(bytes.position() + PLACE_OF_OWN);
        checksum.update(bytes);
        for (int shift = 0; shift < Integer.SIZE; shift += Byte.SIZE)
            checksum.update(number >>> shift);
        return (int) checksum.getValue();
    }

    private static ByteBuffer slice(ByteBuffer pages, long from, long to)
    {
        ByteBuffer slice = pages.duplicate();
        slice.limit((int) Math.min(pages.limit(), to)).position((int) from);
        return slice.slice();
    }

    /**
     * Of one open file. That has a reference to this, so there is none from here to its handle or to the segment.
     */
    private static final class Check implements PageCheck
    {
        private final File file;
        private final boolean isMeta;
        private final Consumer<CorruptSSTableException> onDamage;
        /** The part with the checksums, and what reads it. */
        private long start;
        private long end;
        private RebuffererFactory checksums;
        /** The number of the checksum for the start of the file. Below 0 there are so many pages that have none. */
        private long first;
        private long endOfData;
        /** Keeps the last file open as long as this one, {@code null} for itself. */
        @Nullable
        private FileHandle meta;

        private Check(File file, boolean isMeta, Consumer<CorruptSSTableException> onDamage)
        {
            this.file = file;
            this.isMeta = isMeta;
            this.onDamage = onDamage;
        }

        private void start(SegmentHead.Entry part, RebuffererFactory checksums, long first, long endOfData)
        {
            this.start = part.place;
            this.end = part.place + part.length;
            this.checksums = checksums;
            this.first = first;
            this.endOfData = endOfData;
        }

        private boolean isSound(ByteBuffer page, long place)
        {
            return page.duplicate().order(ByteOrder.LITTLE_ENDIAN).getInt(page.position() + PLACE_OF_OWN) == checksum(page, (int) ((place - start) / PAGE_BYTES));
        }

        @Override
        public boolean fits(long position, ByteBuffer pages)
        {
            if (isMeta)
            {
                for (long place = Math.max(start, position); place < Math.min(end, position + pages.limit()); place += PAGE_BYTES)
                {
                    if (!isSound(slice(pages, place - position, place - position + PAGE_BYTES), place))
                        return false;
                }
            }
            long page = Math.max(-first, position / PAGE_BYTES);
            long endPage = pages(Math.min(endOfData, position + pages.limit()));
            while (page < endPage)
            {
                long number = (first + page) / CHECKSUMS_OF_PAGE;
                long next = Math.min(endPage, (number + 1) * CHECKSUMS_OF_PAGE - first);
                if (!fits(position, pages, page, next, start + number * PAGE_BYTES))
                    return false;
                page = next;
            }
            return true;
        }

        /**
         * @param place of the page with the checksums of these ones
         */
        private boolean fits(long position, ByteBuffer pages, long firstPage, long endPage, long place)
        {
            int chunkBytes = checksums.chunkSize();
            if (isMeta && place >= position)
                return fits(position, pages, firstPage, endPage, slice(pages, place - position, place - position + PAGE_BYTES));
            if (isMeta && chunkBytes > 0 && (place & -chunkBytes) == (position & -chunkBytes))
            {
                // of the chunk that is being loaded here
                ByteBuffer page = ByteBuffer.allocate(PAGE_BYTES);
                checksums.channel().read(page, place);
                page.flip();
                return page.limit() == PAGE_BYTES && isSound(page, place) && fits(position, pages, firstPage, endPage, page);
            }
            Rebufferer rebufferer = checksums.instantiateRebufferer(false);
            try
            {
                Rebufferer.BufferHolder chunk = rebufferer.rebuffer(place);
                try
                {
                    return fits(position, pages, firstPage, endPage, slice(chunk.buffer(), place - chunk.offset(), place - chunk.offset() + PAGE_BYTES));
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

        private boolean fits(long position, ByteBuffer pages, long firstPage, long endPage, ByteBuffer checksums)
        {
            checksums.order(ByteOrder.LITTLE_ENDIAN);
            CRC32 checksum = new CRC32();
            for (long page = firstPage; page < endPage; page++)
            {
                long from = page * PAGE_BYTES - position;
                checksum.reset();
                checksum.update(slice(pages, from, Math.min(from + PAGE_BYTES, endOfData - position)));
                if ((int) checksum.getValue() != checksums.getInt((int) ((first + page) % CHECKSUMS_OF_PAGE) * Integer.BYTES))
                    return false;
            }
            return true;
        }

        @Override
        public CorruptSSTableException damaged(long position)
        {
            CorruptSSTableException damaged = new CorruptSSTableException(new IOException("The bytes from " + position + " on aren't as they were written"), file);
            onDamage.accept(damaged);
            return damaged;
        }

        @Override
        public void ask(@Nullable Prefetches prefetches, @Nullable FileHandle file, long from, long to)
        {
            long page = Math.max(-first, from / PAGE_BYTES);
            long endPage = pages(Math.min(endOfData, to));
            if (page >= endPage)
                return;
            long place = start + (first + page) / CHECKSUMS_OF_PAGE * PAGE_BYTES;
            long limit = start + ((first + endPage - 1) / CHECKSUMS_OF_PAGE + 1) * PAGE_BYTES;
            // the last file can be mapped when the other one isn't, and each of these does nothing for the other kind
            if (prefetches != null)
                prefetches.ask(isMeta ? file : meta, place, limit);
            checksums.willNeed(place, limit);
        }

        @Override
        public void close()
        {
            if (meta != null)
                meta.close();
        }
    }

    /**
     * Writes a file, and the checksums of its pages to a temporary one.
     */
    static final class Output extends IndexOutput
    {
        private final org.apache.lucene.store.IndexOutput output;
        private final FileOutputStreamPlus checksums;
        private final CRC32 checksum = new CRC32();
        private final byte[] page = new byte[PAGE_BYTES];
        private int length;
        /** How much of the page the output has. */
        private int written;
        private long pages;
        private boolean isClosed;

        Output(org.apache.lucene.store.IndexOutput output, File checksums) throws IOException
        {
            super("checksums of " + output, output.getName(), ByteOrder.LITTLE_ENDIAN, SegmentFiles.VERSION);
            this.output = output;
            this.checksums = new FileOutputStreamPlus(checksums);
        }

        @Override
        public void writeByte(byte b) throws IOException
        {
            page[length++] = b;
            if (length == PAGE_BYTES)
                endPage();
        }

        @Override
        public void writeBytes(byte[] bytes, int offset, int count) throws IOException
        {
            while (count > 0)
            {
                int copied = Math.min(count, PAGE_BYTES - length);
                System.arraycopy(bytes, offset, page, length, copied);
                length += copied;
                offset += copied;
                count -= copied;
                if (length == PAGE_BYTES)
                    endPage();
            }
        }

        private void writePage() throws IOException
        {
            output.writeBytes(page, written, length - written);
            written = length;
        }

        private void endPage() throws IOException
        {
            writePage();
            checksum.reset();
            checksum.update(page, 0, length);
            checksums.writeInt((int) checksum.getValue());
            pages++;
            length = 0;
            written = 0;
        }

        @Override
        public long getFilePointer()
        {
            return pages * PAGE_BYTES + length;
        }

        @Override
        public long getChecksum() throws IOException
        {
            writePage();
            return output.getChecksum();
        }

        @Override
        public void close() throws IOException
        {
            if (isClosed)
                return;
            isClosed = true;
            try (org.apache.lucene.store.IndexOutput closed = output; FileOutputStreamPlus closedChecksums = checksums)
            {
                if (length > 0)
                    endPage();
            }
        }
    }

    /**
     * Writes the part with the checksums.
     */
    static final class Writer
    {
        private final IndexOutput output;
        private final ByteBuffer page = ByteBuffer.allocate(PAGE_BYTES).order(ByteOrder.LITTLE_ENDIAN);
        private int pages;

        Writer(IndexOutput output)
        {
            this.output = output;
        }

        static long bytes(long checksums)
        {
            return (checksums + CHECKSUMS_OF_PAGE - 1) / CHECKSUMS_OF_PAGE * PAGE_BYTES;
        }

        void add(int checksum) throws IOException
        {
            page.putInt(checksum);
            if (page.position() == PLACE_OF_OWN)
                writePage();
        }

        private void writePage() throws IOException
        {
            Arrays.fill(page.array(), page.position(), PLACE_OF_OWN, (byte) 0);
            page.clear();
            page.putInt(PLACE_OF_OWN, checksum(page, pages++));
            output.writeBytes(page.array(), 0, PAGE_BYTES);
        }

        void finish() throws IOException
        {
            if (page.position() > 0)
                writePage();
        }
    }
}
