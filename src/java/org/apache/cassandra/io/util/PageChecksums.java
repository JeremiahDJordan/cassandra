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

package org.apache.cassandra.io.util;

import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import io.netty.util.concurrent.FastThreadLocal;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.memory.BufferPool;

/**
 * Out-of-line per-4-KiB-page hardware {@link CRC32C} verification and streaming writer.
 * <p>
 * Each 4 KiB data page at byte offset {@code p * 4096} is hashed over its little-endian 8-byte page index
 * {@code p} followed by its exact {@code [0, pageLen)} bytes, producing a 4-byte little-endian checksum.
 * Checksums are packed {@value #CHECKSUMS_PER_PAGE} per 4 KiB checksum page followed by a 4-byte little-endian
 * self-{@link CRC32C} seeded with the checksum page index relative to the start of the checksum slice.
 */
public class PageChecksums implements PageCheck
{
    public static final int PAGE_BYTES = PageAware.PAGE_SIZE;
    public static final int PAGE_SHIFT = Integer.numberOfTrailingZeros(PAGE_BYTES);
    public static final long PAGE_MASK = PAGE_BYTES - 1L;
    public static final int CHECKSUMS_PER_PAGE = PAGE_BYTES / Integer.BYTES - 1;
    public static final int SELF_CHECKSUM_OFFSET = PAGE_BYTES - Integer.BYTES;
    public static final int DEFAULT_MAX_IN_MEMORY_CHECKSUMS = 16_384;

    private static final class ThreadCrc
    {
        final CRC32C crc = new CRC32C();
        final byte[] indexBuf = new byte[Long.BYTES];
    }

    private static final FastThreadLocal<ThreadCrc> THREAD_CRC = new FastThreadLocal<ThreadCrc>()
    {
        @Override
        protected ThreadCrc initialValue()
        {
            return new ThreadCrc();
        }
    };

    protected final File file;
    @Nullable
    protected final Consumer<CorruptSSTableException> onDamage;
    protected RebuffererFactory checksums;
    /** Has the checksums instead of the file with them if it isn't {@code null}. */
    @Nullable
    private final Loaded loaded;
    protected long start;
    protected long first;
    protected long endOfData;

    @Nullable
    private final FileHandle checksumsHandle;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public PageChecksums(File file,
                         RebuffererFactory checksums,
                         long start,
                         long first,
                         long endOfData,
                         @Nullable Consumer<CorruptSSTableException> onDamage)
    {
        this(file, null, checksums, start, first, endOfData, onDamage);
    }

    /**
     * Takes ownership of {@code checksumsHandle} (typically a {@link FileHandle#sharedCopy()}) and closes it
     * when {@link #close()} is called.
     */
    public PageChecksums(File file,
                         FileHandle checksumsHandle,
                         long start,
                         long first,
                         long endOfData,
                         @Nullable Consumer<CorruptSSTableException> onDamage)
    {
        this(file, checksumsHandle, checksumsHandle.rebuffererFactory(), start, first, endOfData, onDamage);
    }

    public PageChecksums(File file,
                         @Nullable FileHandle checksumsHandle,
                         RebuffererFactory checksums,
                         long start,
                         long first,
                         long endOfData,
                         @Nullable Consumer<CorruptSSTableException> onDamage)
    {
        Preconditions.checkNotNull(file, "file");
        Preconditions.checkNotNull(checksums, "checksums");
        Preconditions.checkArgument(start >= 0L && (start & PAGE_MASK) == 0L, "Unaligned checksum slice start: %s", start);
        Preconditions.checkArgument(endOfData >= 0L, "Negative endOfData: %s", endOfData);
        this.file = file;
        this.checksumsHandle = checksumsHandle;
        this.loaded = null;
        this.onDamage = onDamage;
        init(checksums, start, first, endOfData);
    }

    /**
     * @param loaded the checksums of all pages of {@code file}, which start with number {@code first} in their file
     */
    public PageChecksums(File file,
                         Loaded loaded,
                         long first,
                         long endOfData,
                         @Nullable Consumer<CorruptSSTableException> onDamage)
    {
        Preconditions.checkNotNull(file, "file");
        Preconditions.checkNotNull(loaded, "loaded");
        Preconditions.checkArgument(endOfData >= 0L, "Negative endOfData: %s", endOfData);
        this.file = file;
        this.checksumsHandle = null;
        this.loaded = loaded;
        this.onDamage = onDamage;
        this.first = first;
        this.endOfData = endOfData;
    }

    /**
     * Deferred-initialization constructor for callers that must create the {@link PageCheck} before opening the
     * {@link FileHandle} holding the checksums. Call {@link #init(RebuffererFactory, long, long, long)} before
     * reading through the handle.
     */
    protected PageChecksums(File file, @Nullable Consumer<CorruptSSTableException> onDamage)
    {
        Preconditions.checkNotNull(file, "file");
        this.file = file;
        this.checksumsHandle = null;
        this.loaded = null;
        this.onDamage = onDamage;
    }

    protected void init(RebuffererFactory checksums, long start, long first, long endOfData)
    {
        Preconditions.checkNotNull(checksums, "checksums");
        Preconditions.checkArgument(start >= 0L && (start & PAGE_MASK) == 0L, "Unaligned checksum slice start: %s", start);
        Preconditions.checkArgument(endOfData >= 0L, "Negative endOfData: %s", endOfData);
        this.checksums = checksums;
        this.start = start;
        this.first = first;
        this.endOfData = endOfData;
    }

    public static long pageCount(long bytes)
    {
        if (bytes <= 0L)
            return 0L;
        return (bytes + PAGE_BYTES - 1L) >>> PAGE_SHIFT;
    }

    public static int pageChecksum(ByteBuffer buf, int offset, int length, long pageIndex)
    {
        return pageChecksum(buf, offset, length, pageIndex, THREAD_CRC.get());
    }

    public static int pageChecksum(byte[] buf, int offset, int length, long pageIndex)
    {
        ThreadCrc state = THREAD_CRC.get();
        resetCrcForPage(state.crc, state.indexBuf, pageIndex);
        state.crc.update(buf, offset, length);
        return (int) state.crc.getValue();
    }

    public static int checksumPageSelfCrc(ByteBuffer page, int offset, long checksumPageIndex)
    {
        return pageChecksum(page, offset, SELF_CHECKSUM_OFFSET, checksumPageIndex);
    }

    public static boolean isChecksumPageValid(ByteBuffer page, int offset, long checksumPageIndex)
    {
        return getLittleEndianInt(page, offset + SELF_CHECKSUM_OFFSET) == checksumPageSelfCrc(page, offset, checksumPageIndex);
    }

    /**
     * Returns a {@link PageCheck} that verifies the self-{@link CRC32C} of every 4 KiB checksum page in
     * {@code [start, end)}, seeding each checksum page with its index relative to {@code start}.
     */
    public static PageCheck selfCheck(File file,
                                      long start,
                                      long end,
                                      @Nullable Consumer<CorruptSSTableException> onDamage)
    {
        Preconditions.checkNotNull(file, "file");
        Preconditions.checkArgument(start >= 0L && (start & PAGE_MASK) == 0L, "Unaligned checksum slice start: %s", start);
        Preconditions.checkArgument(end >= start && ((end - start) & PAGE_MASK) == 0L,
                                    "Unaligned checksum slice [%s, %s)", start, end);
        return new SelfCheck(file, start, end, onDamage);
    }

    @Override
    public boolean fits(long position, ByteBuffer pages)
    {
        if (position < 0L || (position & PAGE_MASK) != 0L)
            return false;

        int savedPos = pages.position();
        int savedLim = pages.limit();
        int bufLen = savedLim - savedPos;
        if (bufLen <= 0)
            return true;

        long page = Math.max(-first, position >>> PAGE_SHIFT);
        long endPage = pageCount(Math.min(endOfData, position + bufLen));
        while (page < endPage)
        {
            long checksumPageIdx = (first + page) / CHECKSUMS_PER_PAGE;
            long next = Math.min(endPage, (checksumPageIdx + 1L) * CHECKSUMS_PER_PAGE - first);
            long checksumPageOffset = start + checksumPageIdx * PAGE_BYTES;
            if (!verifyWithChecksumPage(position, pages, page, next, checksumPageOffset))
                return false;
            page = next;
        }
        return true;
    }

    /**
     * Loads the checksum page at {@code checksumPageOffset} and verifies data pages {@code [firstPage, endPage)}
     * inside {@code pages} (whose first byte corresponds to {@code position}).
     * <p>
     * Subclasses whose checksum pages reside in the same file as the checked data may override this method to avoid
     * re-entering the chunk cache for the chunk currently being loaded.
     */
    protected boolean verifyWithChecksumPage(long position,
                                             ByteBuffer pages,
                                             long firstPage,
                                             long endPage,
                                             long checksumPageOffset)
    {
        if (loaded != null)
            return verifyPages(position, pages, firstPage, endPage, loaded.checksums, Math.toIntExact(checksumPageOffset - loaded.position));

        if (checksumPageOffset < start || checksumPageOffset + PAGE_BYTES > checksums.fileLength())
            return false;

        Rebufferer rebufferer = checksums.instantiateRebufferer(false);
        try
        {
            Rebufferer.BufferHolder chunk = rebufferer.rebuffer(checksumPageOffset);
            try
            {
                int off = (int) (checksumPageOffset - chunk.offset());
                if (off < 0 || off + PAGE_BYTES > chunk.buffer().limit())
                    return false;
                return verifyPages(position, pages, firstPage, endPage, chunk.buffer(), off);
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

    protected final boolean verifyPages(long position,
                                        ByteBuffer pages,
                                        long firstPage,
                                        long endPage,
                                        ByteBuffer checksumsBuf,
                                        int checksumsOff)
    {
        ThreadCrc state = THREAD_CRC.get();
        CRC32C crc = state.crc;
        byte[] indexBuf = state.indexBuf;
        ByteBuffer slice = pages.duplicate();
        int savedPos = pages.position();
        int savedLim = pages.limit();
        for (long page = firstPage; page < endPage; page++)
        {
            int from = savedPos + (int) ((page << PAGE_SHIFT) - position);
            int to = (int) Math.min(savedLim, Math.min((long) from + PAGE_BYTES, savedPos + (endOfData - position)));
            resetCrcForPage(crc, indexBuf, page);
            slice.clear().limit(to).position(from);
            crc.update(slice);
            int actual = (int) crc.getValue();
            int slot = (int) ((first + page) % CHECKSUMS_PER_PAGE);
            int expected = getLittleEndianInt(checksumsBuf, checksumsOff + slot * Integer.BYTES);
            if (actual != expected)
                return false;
        }
        return true;
    }

    @Override
    public CorruptSSTableException damaged(long position)
    {
        CorruptSSTableException damaged = new CorruptSSTableException(
            new IOException("Page CRC32C mismatch at offset " + position + " in " + file.path()), file);
        if (onDamage != null)
            onDamage.accept(damaged);
        return damaged;
    }

    @Override
    public void close()
    {
        if (checksumsHandle != null && closed.compareAndSet(false, true))
            checksumsHandle.close();
    }

    private static int pageChecksum(ByteBuffer buf, int offset, int length, long pageIndex, ThreadCrc state)
    {
        CRC32C crc = state.crc;
        resetCrcForPage(crc, state.indexBuf, pageIndex);
        ByteBuffer slice = buf.duplicate();
        slice.clear().limit(offset + length).position(offset);
        crc.update(slice);
        return (int) crc.getValue();
    }

    private static void resetCrcForPage(CRC32C crc, byte[] indexBuf, long pageIndex)
    {
        crc.reset();
        putLittleEndianLong(indexBuf, pageIndex);
        crc.update(indexBuf, 0, Long.BYTES);
    }

    private static void putLittleEndianLong(byte[] dst, long value)
    {
        dst[0] = (byte) value;
        dst[1] = (byte) (value >>> 8);
        dst[2] = (byte) (value >>> 16);
        dst[3] = (byte) (value >>> 24);
        dst[4] = (byte) (value >>> 32);
        dst[5] = (byte) (value >>> 40);
        dst[6] = (byte) (value >>> 48);
        dst[7] = (byte) (value >>> 56);
    }

    private static int getLittleEndianInt(ByteBuffer buf, int offset)
    {
        int value = buf.getInt(offset);
        return buf.order() == ByteOrder.LITTLE_ENDIAN ? value : Integer.reverseBytes(value);
    }

    /**
     * The checksums of consecutive pages, read into memory once so that comparing a page doesn't wait for another read.
     */
    public static final class Loaded
    {
        private static final int MAX_READ_BYTES = 4 << 20;

        private final ByteBuffer checksums;
        /** Of the first one in the file with the checksums. */
        private final long position;

        private Loaded(ByteBuffer checksums, long position)
        {
            this.checksums = checksums;
            this.position = position;
        }

        /**
         * @param file has the checksums from its start on, and compares its own pages, see {@link #selfCheck}
         * @param first number of the first checksum
         */
        public static Loaded load(FileHandle file, long first, long count) throws IOException
        {
            if (count == 0L)
                return new Loaded(ByteBuffer.allocate(0), 0L);

            long position = positionOf(first);
            byte[] bytes = new byte[Math.toIntExact(positionOf(first + count - 1L) + Integer.BYTES - position)];
            int readBytes = Math.max(BufferPool.NORMAL_CHUNK_SIZE, Integer.highestOneBit(Math.min(bytes.length, MAX_READ_BYTES / 2)) << 1);
            try (RandomAccessReader reader = file.createScanReader(readBytes))
            {
                reader.seek(position);
                reader.readFully(bytes);
            }
            return new Loaded(ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN), position);
        }

        private static long positionOf(long checksum)
        {
            return checksum / CHECKSUMS_PER_PAGE * PAGE_BYTES + checksum % CHECKSUMS_PER_PAGE * Integer.BYTES;
        }
    }

    private static final class SelfCheck implements PageCheck
    {
        private final File file;
        private final long start;
        private final long end;
        @Nullable
        private final Consumer<CorruptSSTableException> onDamage;

        private SelfCheck(File file, long start, long end, @Nullable Consumer<CorruptSSTableException> onDamage)
        {
            this.file = file;
            this.start = start;
            this.end = end;
            this.onDamage = onDamage;
        }

        @Override
        public boolean fits(long position, ByteBuffer pages)
        {
            if (position < 0L || (position & PAGE_MASK) != 0L)
                return false;
            int savedPos = pages.position();
            int savedLim = pages.limit();
            int bufLen = savedLim - savedPos;
            if (bufLen <= 0)
                return true;

            long checkStart = Math.max(start, position);
            long checkEnd = Math.min(end, position + bufLen);
            for (long place = checkStart; place < checkEnd; place += PAGE_BYTES)
            {
                int off = savedPos + (int) (place - position);
                if (off + PAGE_BYTES > savedLim)
                    return false;
                if (!isChecksumPageValid(pages, off, (place - start) >>> PAGE_SHIFT))
                    return false;
            }
            return true;
        }

        @Override
        public CorruptSSTableException damaged(long position)
        {
            CorruptSSTableException damaged = new CorruptSSTableException(
                new IOException("Checksum page CRC32C mismatch at offset " + position + " in " + file.path()), file);
            if (onDamage != null)
                onDamage.accept(damaged);
            return damaged;
        }
    }

    /**
     * Supplies a local temporary spill file for {@link Output} when in-memory page checksums exceed the bound.
     */
    @FunctionalInterface
    public interface SpillFileSupplier
    {
        File get() throws IOException;
    }

    /**
     * Streaming page-aware big-endian {@link DataOutputPlus} that writes raw bytes to an underlying output while
     * computing per-4-KiB-page {@link CRC32C} checksums into a bounded in-memory buffer, spilling to a temporary
     * file in the component's directory when the bound is exceeded.
     */
    public static final class Output extends UnbufferedDataOutputStreamPlus
    {
        private static final byte[] ZERO_PAGE = new byte[PAGE_BYTES];
        private static final int INITIAL_MEM_CAPACITY = 64;
        private static final int SPILL_IO_BUFFER_BYTES = 4096;

        private final DataOutputPlus delegate;
        @Nullable
        private final Closeable closeableDelegate;
        @Nullable
        private final SequentialWriter sequentialDelegate;
        private final SpillFileSupplier spillFileSupplier;
        private final int maxInMemoryChecksums;

        private final CRC32C crc = new CRC32C();
        private final byte[] indexBuf = new byte[Long.BYTES];
        private final byte[] smallBuf = new byte[Long.BYTES];
        private final byte[] spillIntBuf = new byte[Integer.BYTES];

        private long position;
        private long pageIndex;
        private int offsetInPage;

        private int[] memChecksums;
        private long checksumCount;
        @Nullable
        private File spillFile;
        @Nullable
        private FileOutputStreamPlus spillOut;
        @Nullable
        private FileChannel spillChannel;

        private boolean dataFinished;
        private boolean aborted;
        private boolean closed;

        public Output(SequentialWriter delegate, SpillFileSupplier spillFileSupplier)
        {
            this(delegate, spillFileSupplier, DEFAULT_MAX_IN_MEMORY_CHECKSUMS);
        }

        public Output(SequentialWriter delegate, SpillFileSupplier spillFileSupplier, int maxInMemoryChecksums)
        {
            this(delegate, delegate, delegate, spillFileSupplier, maxInMemoryChecksums, 0L);
        }

        public Output(DataOutputPlus delegate,
                      @Nullable Closeable closeableDelegate,
                      SpillFileSupplier spillFileSupplier,
                      int maxInMemoryChecksums,
                      long startPageIndex)
        {
            this(delegate, closeableDelegate,
                 delegate instanceof SequentialWriter ? (SequentialWriter) delegate : null,
                 spillFileSupplier, maxInMemoryChecksums, startPageIndex);
        }

        private Output(DataOutputPlus delegate,
                       @Nullable Closeable closeableDelegate,
                       @Nullable SequentialWriter sequentialDelegate,
                       SpillFileSupplier spillFileSupplier,
                       int maxInMemoryChecksums,
                       long startPageIndex)
        {
            Preconditions.checkNotNull(delegate, "delegate");
            Preconditions.checkNotNull(spillFileSupplier, "spillFileSupplier");
            Preconditions.checkArgument(maxInMemoryChecksums >= 0, "Negative maxInMemoryChecksums: %s", maxInMemoryChecksums);
            Preconditions.checkArgument(startPageIndex >= 0L, "Negative startPageIndex: %s", startPageIndex);
            this.delegate = delegate;
            this.closeableDelegate = closeableDelegate;
            this.sequentialDelegate = sequentialDelegate;
            this.spillFileSupplier = spillFileSupplier;
            this.maxInMemoryChecksums = maxInMemoryChecksums;
            this.position = startPageIndex << PAGE_SHIFT;
            this.pageIndex = startPageIndex;
            this.offsetInPage = 0;
            if (maxInMemoryChecksums > 0)
                this.memChecksums = new int[Math.min(INITIAL_MEM_CAPACITY, maxInMemoryChecksums)];
            resetCrcForPage(crc, indexBuf, pageIndex);
        }

        public long checksumCount()
        {
            return checksumCount;
        }

        public boolean hasSpilled()
        {
            return spillFile != null;
        }

        @Override
        public long position()
        {
            return position;
        }

        @Override
        public boolean hasPosition()
        {
            return true;
        }

        @Override
        public int maxBytesInPage()
        {
            return PAGE_BYTES;
        }

        @Override
        public long paddedPosition()
        {
            return PageAware.padded(position);
        }

        @Override
        public int bytesLeftInPage()
        {
            return PAGE_BYTES - offsetInPage;
        }

        @Override
        public void padToPageBoundary() throws IOException
        {
            if (offsetInPage > 0)
                write(ZERO_PAGE, 0, PAGE_BYTES - offsetInPage);
        }

        public void alignInPage(int align) throws IOException
        {
            int pad = (-offsetInPage) & (align - 1);
            if (offsetInPage + pad + align > PAGE_BYTES)
                padToPageBoundary();
            else if (pad > 0)
                write(ZERO_PAGE, 0, pad);
        }

        @Override
        public void write(int b) throws IOException
        {
            delegate.writeByte(b);
            crc.update(b & 0xFF);
            position++;
            if (++offsetInPage == PAGE_BYTES)
                finishPage();
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException
        {
            if (len == 0)
                return;
            int rem = len;
            int curOff = off;
            while (rem > 0)
            {
                int take = Math.min(rem, PAGE_BYTES - offsetInPage);
                delegate.write(b, curOff, take);
                crc.update(b, curOff, take);
                curOff += take;
                rem -= take;
                position += take;
                offsetInPage += take;
                if (offsetInPage == PAGE_BYTES)
                    finishPage();
            }
        }

        @Override
        public void writeShort(int v) throws IOException
        {
            smallBuf[0] = (byte) (v >>> 8);
            smallBuf[1] = (byte) v;
            write(smallBuf, 0, Short.BYTES);
        }

        @Override
        public void writeInt(int v) throws IOException
        {
            smallBuf[0] = (byte) (v >>> 24);
            smallBuf[1] = (byte) (v >>> 16);
            smallBuf[2] = (byte) (v >>> 8);
            smallBuf[3] = (byte) v;
            write(smallBuf, 0, Integer.BYTES);
        }

        @Override
        public void writeLong(long v) throws IOException
        {
            smallBuf[0] = (byte) (v >>> 56);
            smallBuf[1] = (byte) (v >>> 48);
            smallBuf[2] = (byte) (v >>> 40);
            smallBuf[3] = (byte) (v >>> 32);
            smallBuf[4] = (byte) (v >>> 24);
            smallBuf[5] = (byte) (v >>> 16);
            smallBuf[6] = (byte) (v >>> 8);
            smallBuf[7] = (byte) v;
            write(smallBuf, 0, Long.BYTES);
        }

        @Override
        public void write(ByteBuffer buffer) throws IOException
        {
            int len = buffer.remaining();
            if (len == 0)
                return;
            if (buffer.hasArray())
            {
                write(buffer.array(), buffer.arrayOffset() + buffer.position(), len);
                return;
            }
            ByteBuffer dup = buffer.duplicate();
            int dupLimit = dup.limit();
            while (dup.hasRemaining())
            {
                int take = Math.min(dup.remaining(), PAGE_BYTES - offsetInPage);
                int sliceStart = dup.position();
                dup.limit(sliceStart + take);
                crc.update(dup);
                dup.position(sliceStart);
                delegate.write(dup);
                dup.limit(dupLimit).position(sliceStart + take);
                position += take;
                offsetInPage += take;
                if (offsetInPage == PAGE_BYTES)
                    finishPage();
            }
        }

        private void finishPage() throws IOException
        {
            recordChecksum((int) crc.getValue());
            pageIndex++;
            offsetInPage = 0;
            resetCrcForPage(crc, indexBuf, pageIndex);
        }

        private void recordChecksum(int checksum) throws IOException
        {
            if (spillOut == null)
            {
                if (checksumCount < maxInMemoryChecksums)
                {
                    int idx = (int) checksumCount;
                    if (idx == memChecksums.length)
                    {
                        int nextCap = (int) Math.min(maxInMemoryChecksums, (long) memChecksums.length * 2L);
                        memChecksums = Arrays.copyOf(memChecksums, nextCap);
                    }
                    memChecksums[idx] = checksum;
                    checksumCount++;
                    return;
                }
                spillToTempFile();
            }
            writeLittleEndianInt(spillOut, checksum);
            checksumCount++;
        }

        private void spillToTempFile() throws IOException
        {
            File target = StorageProvider.instance.getLocalPath(spillFileSupplier.get());
            target.deleteIfExists();
            FileOutputStreamPlus out = new FileOutputStreamPlus(target);
            this.spillFile = target;
            this.spillOut = out;
            this.spillChannel = out.getChannel();
            if (memChecksums != null)
            {
                for (int i = 0; i < checksumCount; i++)
                    writeLittleEndianInt(out, memChecksums[i]);
                memChecksums = null;
            }
        }

        private void writeLittleEndianInt(FileOutputStreamPlus out, int value) throws IOException
        {
            spillIntBuf[0] = (byte) value;
            spillIntBuf[1] = (byte) (value >>> 8);
            spillIntBuf[2] = (byte) (value >>> 16);
            spillIntBuf[3] = (byte) (value >>> 24);
            out.write(spillIntBuf, 0, Integer.BYTES);
        }

        /**
         * Finalizes any trailing partial page, finishes or closes the underlying data writer, and flushes any spilled
         * checksums so {@link #copyChecksumsTo(Writer)} can stream them into the checksum file.
         */
        public void finishData() throws IOException
        {
            if (dataFinished)
                return;
            if (aborted || closed)
                throw new IllegalStateException("PageChecksums.Output already closed or aborted");
            Throwable fail = null;
            try
            {
                if (offsetInPage > 0)
                    finishPage();
            }
            catch (Throwable t)
            {
                fail = Throwables.merge(fail, t);
            }
            if (spillOut != null)
            {
                try
                {
                    if (fail == null)
                        spillOut.flush();
                }
                catch (Throwable t)
                {
                    fail = Throwables.merge(fail, t);
                }
                finally
                {
                    try
                    {
                        spillOut.close();
                    }
                    catch (Throwable t)
                    {
                        fail = Throwables.merge(fail, t);
                    }
                    finally
                    {
                        if (spillChannel != null && spillChannel.isOpen())
                        {
                            try
                            {
                                spillChannel.close();
                            }
                            catch (Throwable t)
                            {
                                fail = Throwables.merge(fail, t);
                            }
                        }
                        spillOut = null;
                        spillChannel = null;
                    }
                }
            }
            if (sequentialDelegate != null)
            {
                boolean finishing = (fail == null);
                try
                {
                    if (finishing)
                        sequentialDelegate.finish();
                    else
                        sequentialDelegate.abort(fail);
                }
                catch (Throwable t)
                {
                    fail = Throwables.merge(fail, t);
                    if (finishing)
                    {
                        try
                        {
                            sequentialDelegate.abort(fail);
                        }
                        catch (Throwable abortErr)
                        {
                            fail = Throwables.merge(fail, abortErr);
                        }
                    }
                }
            }
            else if (closeableDelegate != null)
            {
                try
                {
                    closeableDelegate.close();
                }
                catch (Throwable t)
                {
                    fail = Throwables.merge(fail, t);
                }
            }
            dataFinished = true;
            if (fail != null)
            {
                memChecksums = null;
                deleteSpillFile();
                Throwables.maybeFail(fail, IOException.class);
            }
        }

        /**
         * Streams all recorded page checksums in page order into {@code writer}.
         * Requires {@link #finishData()} to have completed first.
         */
        public void copyChecksumsTo(Writer writer) throws IOException
        {
            if (!dataFinished)
                throw new IllegalStateException("finishData() must be called before copyChecksumsTo()");
            if (aborted || closed)
                throw new IllegalStateException("PageChecksums.Output already closed or aborted");
            if (checksumCount == 0L)
                return;
            if (spillFile == null)
            {
                for (int i = 0; i < checksumCount; i++)
                    writer.add(memChecksums[i]);
                return;
            }
            byte[] buf = new byte[SPILL_IO_BUFFER_BYTES];
            long remaining = checksumCount;
            try (FileInputStreamPlus in = new FileInputStreamPlus(spillFile))
            {
                while (remaining > 0L)
                {
                    int batchInts = (int) Math.min(remaining, buf.length / Integer.BYTES);
                    int wantBytes = batchInts * Integer.BYTES;
                    int read = 0;
                    while (read < wantBytes)
                    {
                        int n = in.read(buf, read, wantBytes - read);
                        if (n < 0)
                            throw new EOFException("Truncated page checksum spill file " + spillFile.path());
                        read += n;
                    }
                    for (int i = 0; i < wantBytes; i += Integer.BYTES)
                    {
                        int crcVal = (buf[i] & 0xFF)
                                     | ((buf[i + 1] & 0xFF) << 8)
                                     | ((buf[i + 2] & 0xFF) << 16)
                                     | ((buf[i + 3] & 0xFF) << 24);
                        writer.add(crcVal);
                    }
                    remaining -= batchInts;
                }
            }
        }

        /**
         * Aborts the underlying writer (without syncing if sequential) and deletes any temporary spill file.
         */
        public void abort()
        {
            if (aborted && spillFile == null)
                return;
            aborted = true;
            closed = true;
            memChecksums = null;
            if (spillOut != null)
            {
                FileUtils.closeQuietly(spillOut);
                spillOut = null;
            }
            if (spillChannel != null)
            {
                FileUtils.closeQuietly(spillChannel);
                spillChannel = null;
            }
            if (!dataFinished)
            {
                dataFinished = true;
                if (sequentialDelegate != null)
                    sequentialDelegate.abort(null);
                else if (closeableDelegate != null)
                    FileUtils.closeQuietly(closeableDelegate);
            }
            deleteSpillFile();
        }

        @Override
        public void close() throws IOException
        {
            if (closed)
                return;
            Throwable fail = null;
            try
            {
                if (!dataFinished)
                    finishData();
            }
            catch (Throwable t)
            {
                fail = Throwables.merge(fail, t);
            }
            finally
            {
                closed = true;
                memChecksums = null;
                if (spillOut != null)
                {
                    FileUtils.closeQuietly(spillOut);
                    spillOut = null;
                }
                deleteSpillFile();
            }
            Throwables.maybeFail(fail, IOException.class);
        }

        private void deleteSpillFile()
        {
            File file = spillFile;
            spillFile = null;
            if (file != null)
                file.deleteIfExists();
        }
    }

    /**
     * Packs 4-byte little-endian data page checksums into 4 KiB checksum pages, each ending with its own
     * 4-byte little-endian self-{@link CRC32C} seeded with the checksum page index relative to the start of the
     * checksum stream.
     */
    public static final class Writer
    {
        private final DataOutputPlus out;
        private final ByteBuffer page = ByteBuffer.allocate(PAGE_BYTES).order(ByteOrder.LITTLE_ENDIAN);
        private long pages;

        public Writer(DataOutputPlus out)
        {
            Preconditions.checkNotNull(out, "out");
            this.out = out;
        }

        /**
         * Returns the exact byte length of the packed checksum stream for {@code dataPages} 4 KiB data pages.
         */
        public static long bytes(long dataPages)
        {
            if (dataPages <= 0L)
                return 0L;
            return ((dataPages + CHECKSUMS_PER_PAGE - 1L) / CHECKSUMS_PER_PAGE) * PAGE_BYTES;
        }

        public void add(int checksum) throws IOException
        {
            page.putInt(checksum);
            if (page.position() == SELF_CHECKSUM_OFFSET)
                writePage();
        }

        public void finish() throws IOException
        {
            if (page.position() > 0)
                writePage();
        }

        private void writePage() throws IOException
        {
            Arrays.fill(page.array(), page.position(), SELF_CHECKSUM_OFFSET, (byte) 0);
            page.clear();
            page.putInt(SELF_CHECKSUM_OFFSET, checksumPageSelfCrc(page, 0, pages++));
            out.write(page.array(), 0, PAGE_BYTES);
            page.clear();
        }
    }
}
