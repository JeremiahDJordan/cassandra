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

package org.apache.cassandra.index.sai.disk.v10;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.zip.CRC32C;

import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.InlinePageCheck;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PageCheck;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.UnbufferedDataOutputStreamPlus;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Inline end-of-page CRC32C framing helpers and streaming writer for SAI format JA
 * {@code TERMS_DATA} and {@code POSTING_LISTS} components.
 * <p>
 * Every segment begins on a 4 KiB page boundary. Its last page is only padded when the 16-byte
 * {@link SAICodecUtils} footer doesn't fit on it, otherwise the CRC32C follows the last payload byte and the footer
 * follows the CRC32C. Every full 4 KiB page reserves bytes {@code 4092..4095} for a big-endian page-index-bound
 * CRC32C verified on load by {@link InlinePageCheck} via
 * {@link org.apache.cassandra.io.util.FileHandle.Builder#comparePages(PageCheck)}.
 */
public final class V10PageChecksums
{
    public static final int PAGE_SIZE = InlinePageCheck.PAGE_SIZE;
    public static final int PAGE_SIZE_SHIFT = InlinePageCheck.PAGE_SIZE_SHIFT;
    public static final long PAGE_MASK = InlinePageCheck.PAGE_MASK;
    public static final int CRC_BYTES = InlinePageCheck.CRC_BYTES;
    public static final int USABLE_PAGE_BYTES = InlinePageCheck.USABLE_PAGE_BYTES;
    public static final int LONGS_PER_PAGE = USABLE_PAGE_BYTES / Long.BYTES;

    private static final byte[] ZERO_PAGE = new byte[USABLE_PAGE_BYTES];

    private V10PageChecksums()
    {
    }

    public static PageCheck pageCheck(File file)
    {
        return new InlinePageCheck(file,
                                   CodecUtil.footerLength(),
                                   CodecUtil.FOOTER_MAGIC,
                                   (f, pos) -> new CorruptSSTableException(
                                       new CorruptIndexException("Page CRC32C mismatch at offset " + pos, f.path()), f));
    }

    /**
     * Returns usable payload bytes remaining before byte {@code 4092} of {@code pos}'s physical 4 KiB page.
     */
    public static int usableBytesLeftInPage(long pos)
    {
        int off = (int) (pos & PAGE_MASK);
        return off < USABLE_PAGE_BYTES ? USABLE_PAGE_BYTES - off : 0;
    }

    /**
     * Advances a valid payload position {@code startPos} by {@code payloadLen} logical payload bytes,
     * transparently skipping the 4-byte inline CRC trailer at every {@code 4092..4095} boundary.
     */
    public static long advancePayloadPos(long startPos, long payloadLen)
    {
        if (payloadLen <= 0L)
            return startPos;
        int offInPage = (int) (startPos & PAGE_MASK);
        int remInPage = USABLE_PAGE_BYTES - offInPage;
        if (payloadLen < remInPage)
            return startPos + payloadLen;
        long afterFirst = payloadLen - remInPage;
        long fullPages = afterFirst / USABLE_PAGE_BYTES;
        int tail = (int) (afterFirst % USABLE_PAGE_BYTES);
        return (((startPos >>> PAGE_SIZE_SHIFT) + 1L + fullPages) << PAGE_SIZE_SHIFT) + tail;
    }

    /**
     * Aligns a payload position up to a power-of-2 boundary ({@code 4} or {@code 8}) within the current
     * usable page, advancing to the next 4 KiB page boundary if the aligned entry would cross byte {@code 4092}.
     */
    public static long alignInPage(long pos, int align)
    {
        int offInPage = (int) (pos & PAGE_MASK);
        int pad = (-offInPage) & (align - 1);
        if (offInPage + pad + align > USABLE_PAGE_BYTES)
            return PageAware.padded(pos);
        return pos + pad;
    }

    /**
     * Computes the physical file position of element {@code idx} in a page-aware 8-byte aligned {@code long}
     * array starting at {@code arrayStart} (packing {@link #LONGS_PER_PAGE} = 511 longs per full 4 KiB page).
     */
    public static long elementPos8(long arrayStart, int idx)
    {
        int offInPage = (int) (arrayStart & PAGE_MASK);
        int firstPageSlots = (USABLE_PAGE_BYTES - offInPage) >>> 3;
        if (idx < firstPageSlots)
            return arrayStart + ((long) idx << 3);
        int rem = idx - firstPageSlots;
        int fullPages = rem / LONGS_PER_PAGE;
        int slot = rem - fullPages * LONGS_PER_PAGE;
        return (((arrayStart >>> PAGE_SIZE_SHIFT) + 1L + fullPages) << PAGE_SIZE_SHIFT) + ((long) slot << 3);
    }

    /**
     * Computes the physical file position immediately after writing {@code count} entries into a page-aware
     * 8-byte aligned {@code long} array starting at {@code arrayStart}.
     */
    public static long advanceArray8(long arrayStart, int count)
    {
        if (count <= 0)
            return arrayStart;
        return elementPos8(arrayStart, count - 1) + Long.BYTES;
    }

    private static void resetCrcForPage(CRC32C crc, byte[] pageIdxBuf, long pageIdx)
    {
        crc.reset();
        ByteArrayUtil.putLong(pageIdxBuf, 0, pageIdx);
        crc.update(pageIdxBuf, 0, Long.BYTES);
    }

    /**
     * Streaming {@link SequentialWriter} wrapper that computes page-index-bound CRC32Cs on the fly
     * and emits each 4-byte trailer at byte {@code 4092} of every 4 KiB page with zero heap buffering.
     */
    public static final class Writer extends UnbufferedDataOutputStreamPlus
    {
        private final SequentialWriter delegate;
        private final long segmentStart;
        private final CRC32C crc = new CRC32C();
        private final byte[] pageIdxBuf = new byte[Long.BYTES];
        private final byte[] smallBuf = new byte[Long.BYTES];

        private long pos;
        private long currentPage;
        private int usableRem;
        private boolean finished = false;

        /**
         * Begins a new 4 KiB-aligned page-framed segment on {@code delegate}. When appending after a
         * preceding segment's 16-byte {@link SAICodecUtils} footer, completes that footer's 4 KiB page
         * with zero padding and its inline CRC32C trailer so every full 4 KiB page in the file is valid.
         */
        public Writer(SequentialWriter delegate) throws IOException
        {
            this.delegate = delegate;
            long initialPos = delegate.position();
            int offInPage = (int) (initialPos & PAGE_MASK);
            if (offInPage != 0)
            {
                if (offInPage > USABLE_PAGE_BYTES)
                    throw new IOException("Misaligned prior segment tail at offset " + initialPos + " in " + delegate.getFile().path());
                delegate.flush();
                long pageStart = initialPos & ~PAGE_MASK;
                long priorPage = pageStart >>> PAGE_SIZE_SHIFT;
                byte[] prefix = readPrefixBytes(delegate.getFile(), pageStart, offInPage);
                resetCrcForPage(crc, pageIdxBuf, priorPage);
                crc.update(prefix, 0, offInPage);
                int padLen = USABLE_PAGE_BYTES - offInPage;
                if (padLen > 0)
                {
                    delegate.write(ZERO_PAGE, 0, padLen);
                    crc.update(ZERO_PAGE, 0, padLen);
                }
                delegate.writeInt((int) crc.getValue());
                initialPos = delegate.position();
                assert (initialPos & PAGE_MASK) == 0L : "Expected 4 KiB alignment after footer pad: " + initialPos;
            }
            this.segmentStart = initialPos;
            this.pos = initialPos;
            this.currentPage = initialPos >>> PAGE_SIZE_SHIFT;
            this.usableRem = USABLE_PAGE_BYTES;
            resetCrcForPage(crc, pageIdxBuf, currentPage);
        }

        private static byte[] readPrefixBytes(File file, long pageStart, int len) throws IOException
        {
            byte[] buf = new byte[len];
            ByteBuffer dst = ByteBuffer.wrap(buf);
            try (FileChannel ch = StorageProvider.instance.writeTimeReadFileChannelFor(file))
            {
                long off = pageStart;
                while (dst.hasRemaining())
                {
                    int n = ch.read(dst, off);
                    if (n < 0)
                        throw new EOFException("Unexpected EOF reading prior segment footer at " + off + " in " + file.path());
                    off += n;
                }
            }
            return buf;
        }

        public long segmentStart()
        {
            return segmentStart;
        }

        @Override
        public long position()
        {
            return pos;
        }

        @Override
        public boolean hasPosition()
        {
            return true;
        }

        @Override
        public int maxBytesInPage()
        {
            return USABLE_PAGE_BYTES;
        }

        @Override
        public long paddedPosition()
        {
            return PageAware.padded(pos);
        }

        @Override
        public int bytesLeftInPage()
        {
            return usableRem;
        }

        @Override
        public void padToPageBoundary() throws IOException
        {
            if (usableRem < USABLE_PAGE_BYTES)
                write(ZERO_PAGE, 0, usableRem);
        }

        public void alignInPage(int align) throws IOException
        {
            int offInPage = USABLE_PAGE_BYTES - usableRem;
            int pad = (-offInPage) & (align - 1);
            if (offInPage + pad + align > USABLE_PAGE_BYTES)
                padToPageBoundary();
            else if (pad > 0)
                write(ZERO_PAGE, 0, pad);
        }

        @Override
        public void write(int b) throws IOException
        {
            delegate.writeByte(b);
            crc.update(b & 0xFF);
            pos++;
            if (--usableRem == 0)
                emitFullPageTrailer();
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
                int take = Math.min(rem, usableRem);
                delegate.write(b, curOff, take);
                crc.update(b, curOff, take);
                curOff += take;
                rem -= take;
                pos += take;
                usableRem -= take;
                if (usableRem == 0)
                    emitFullPageTrailer();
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
                buffer.position(buffer.limit());
                return;
            }
            int savedLim = buffer.limit();
            try
            {
                while (buffer.hasRemaining())
                {
                    int take = Math.min(buffer.remaining(), usableRem);
                    int sliceStart = buffer.position();
                    buffer.limit(sliceStart + take);
                    crc.update(buffer);
                    buffer.position(sliceStart);
                    delegate.write(buffer);
                    buffer.limit(savedLim).position(sliceStart + take);
                    pos += take;
                    usableRem -= take;
                    if (usableRem == 0)
                        emitFullPageTrailer();
                }
            }
            finally
            {
                buffer.limit(savedLim);
            }
        }

        private void emitFullPageTrailer() throws IOException
        {
            delegate.writeInt((int) crc.getValue());
            pos += CRC_BYTES;
            currentPage++;
            usableRem = USABLE_PAGE_BYTES;
            resetCrcForPage(crc, pageIdxBuf, currentPage);
        }

        /**
         * Emits the final CRC32C trailer and returns {@code dataEnd} immediately before
         * {@code SAICodecUtils.writeFooter}. Keeps partial final pages unpadded whenever the payload,
         * 4-byte CRC32C, and 16-byte footer fit within {@link #USABLE_PAGE_BYTES}, padding to a full
         * 4 KiB boundary only in the remaining 20-byte window.
         */
        public long finishSegment() throws IOException
        {
            if (finished)
                throw new IllegalStateException("Page-framed segment already finished");
            finished = true;
            int offInPage = USABLE_PAGE_BYTES - usableRem;
            if (offInPage > 0)
            {
                if (offInPage <= USABLE_PAGE_BYTES - CRC_BYTES - CodecUtil.footerLength())
                {
                    delegate.writeInt((int) crc.getValue());
                    pos += CRC_BYTES;
                    usableRem -= CRC_BYTES;
                }
                else
                {
                    padToPageBoundary();
                }
            }
            assert pos == delegate.position() : "Position drift in page-framed writer: " + pos + " vs " + delegate.position();
            return pos;
        }
    }
}
