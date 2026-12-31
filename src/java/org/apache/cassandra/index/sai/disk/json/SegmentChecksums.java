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
import java.util.Map;
import java.util.function.Consumer;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageCheck;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.io.util.RebuffererFactory;

/**
 * The {@link PageChecksums} of the files of a segment. They are the first part of the last file. First come those of the last file itself, for the pages after this part,
 * then those of the others in the order of the head. So a page needs one that is before it in the last file, and never itself or a later one, and no two readers can wait for
 * each other.
 */
final class SegmentChecksums
{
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
    SegmentChecksums(SegmentFiles files, Consumer<CorruptSSTableException> onDamage)
    {
        this.files = files;
        this.onDamage = onDamage;
        ofMeta = new Check(files.file(SegmentFiles.Component.META), onDamage);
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
        ofMeta.start(checksums, meta.rebuffererFactory(), -end / PageChecksums.PAGE_BYTES, endOfParts());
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
        long first = PageChecksums.pageCount(endOfParts() - checksums.place - checksums.length);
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
            first += PageChecksums.pageCount(file.getValue().length);
        }
        // the file can be read for a while after the segment was closed
        return new Check(files.file(component), meta.sharedCopy(), checksums.place, first, length, onDamage);
    }

    static boolean hasChecksums(String name, SegmentHead.Entry entry)
    {
        return !entry.isPart();
    }

    /**
     * Of one open file. That has a reference to this, so there is none from here to its handle or to the segment.
     */
    private static final class Check extends PageChecksums
    {
        private final boolean isMeta;
        /** Of the pages with the checksums, {@code null} for the other files. */
        @Nullable
        private PageCheck ofChecksums;
        /** The last file, {@code null} for itself. */
        @Nullable
        private final FileHandle meta;

        /**
         * Of the last file, which has to be {@link #start started}.
         */
        private Check(File file, Consumer<CorruptSSTableException> onDamage)
        {
            super(file, onDamage);
            isMeta = true;
            meta = null;
        }

        /**
         * @param meta is closed with this one
         */
        private Check(File file, FileHandle meta, long start, long first, long endOfData, Consumer<CorruptSSTableException> onDamage)
        {
            super(file, meta, start, first, endOfData, onDamage);
            isMeta = false;
            this.meta = meta;
        }

        private void start(SegmentHead.Entry part, RebuffererFactory checksums, long first, long endOfData)
        {
            init(checksums, part.place, first, endOfData);
            ofChecksums = selfCheck(file, part.place, part.place + part.length, onDamage);
        }

        @Override
        public boolean fits(long position, ByteBuffer pages)
        {
            return (ofChecksums == null || ofChecksums.fits(position, pages)) && super.fits(position, pages);
        }

        @Override
        protected boolean verifyWithChecksumPage(long position, ByteBuffer pages, long firstPage, long endPage, long checksumPageOffset)
        {
            // in the chunk that is being loaded here, which the chunk cache can't give yet
            if (isMeta && checksumPageOffset >= position)
                return verifyPages(position, pages, firstPage, endPage, pages, pages.position() + (int) (checksumPageOffset - position));
            return super.verifyWithChecksumPage(position, pages, firstPage, endPage, checksumPageOffset);
        }

        @Override
        public void ask(@Nullable Prefetches prefetches, @Nullable FileHandle file, long from, long to)
        {
            long page = Math.max(-first, from / PAGE_BYTES);
            long endPage = pageCount(Math.min(endOfData, to));
            if (page >= endPage)
                return;
            long place = start + (first + page) / CHECKSUMS_PER_PAGE * PAGE_BYTES;
            long limit = start + ((first + endPage - 1) / CHECKSUMS_PER_PAGE + 1) * PAGE_BYTES;
            // the last file can be mapped when the other one isn't, and each of these does nothing for the other kind
            if (prefetches != null)
                prefetches.ask(isMeta ? file : meta, place, limit);
            checksums.willNeed(place, limit);
        }
    }

    /**
     * Writes a file with {@link PageChecksums.Output}, which keeps the checksums of its pages until {@link #discardChecksums}.
     */
    static final class Output extends IndexOutput
    {
        private final IndexOutputWriter file;
        private final PageChecksums.Output output;
        private final byte[] page = new byte[PageChecksums.PAGE_BYTES];
        private int length;
        /** How much of the page the output has. */
        private int written;
        private boolean isClosed;

        /**
         * @param spill gives a temporary file for more checksums than {@code maxInMemory}
         */
        Output(IndexOutputWriter file, PageChecksums.SpillFileSupplier spill, int maxInMemory)
        {
            super("checksums of " + file, file.getName(), ByteOrder.LITTLE_ENDIAN, SegmentFiles.VERSION);
            this.file = file;
            this.output = new PageChecksums.Output(file.asSequentialWriter(), spill, maxInMemory);
        }

        @Override
        public void writeByte(byte b) throws IOException
        {
            page[length++] = b;
            if (length == page.length)
                writePage();
        }

        @Override
        public void writeBytes(byte[] bytes, int offset, int count) throws IOException
        {
            while (count > 0)
            {
                int copied = Math.min(count, page.length - length);
                System.arraycopy(bytes, offset, page, length, copied);
                length += copied;
                offset += copied;
                count -= copied;
                if (length == page.length)
                    writePage();
            }
        }

        private void writePage() throws IOException
        {
            output.write(page, written, length - written);
            written = length;
            if (length == page.length)
            {
                length = 0;
                written = 0;
            }
        }

        @Override
        public long getFilePointer()
        {
            return output.position() + length - written;
        }

        @Override
        public long getChecksum() throws IOException
        {
            writePage();
            return file.getChecksum();
        }

        @Override
        public void close() throws IOException
        {
            if (isClosed)
                return;
            isClosed = true;
            try
            {
                writePage();
                output.finishData();
            }
            catch (Throwable t)
            {
                output.abort();
                throw t;
            }
        }

        /**
         * To be called after the file was closed.
         */
        void copyChecksumsTo(PageChecksums.Writer writer) throws IOException
        {
            output.copyChecksumsTo(writer);
        }

        /**
         * Also deletes the temporary file.
         */
        void discardChecksums() throws IOException
        {
            output.close();
        }
    }
}
