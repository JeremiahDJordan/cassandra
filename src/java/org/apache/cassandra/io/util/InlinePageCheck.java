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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.function.BiFunction;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import io.netty.util.concurrent.FastThreadLocal;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.utils.ByteArrayUtil;

/**
 * {@link PageCheck} for files whose 4 KiB pages end with an inline 4-byte big-endian CRC32C seeded with the
 * big-endian 8-byte page index.
 * <p>
 * Full 4 KiB pages cover bytes {@code [0, 4092)} with the CRC32C at {@code [4092, 4096)}.
 * A trailing partial final page covers bytes {@code [0, pageLen - 4)} with the CRC32C in the last 4 bytes.
 * When {@code trailingFooterLength > 0}, the final {@code trailingFooterLength} bytes of the file carry an
 * optional compatibility footer ({@code magic} + {@code int 0}) that follows the final page's CRC32C.
 */
public final class InlinePageCheck implements PageCheck
{
    public static final int PAGE_SIZE = PageAware.PAGE_SIZE;
    public static final int PAGE_SIZE_SHIFT = Integer.numberOfTrailingZeros(PAGE_SIZE);
    public static final int PAGE_MASK = PAGE_SIZE - 1;
    public static final int CRC_BYTES = Integer.BYTES;
    public static final int USABLE_PAGE_BYTES = PAGE_SIZE - CRC_BYTES;

    private static final class ThreadCrc
    {
        final CRC32C crc = new CRC32C();
        final byte[] pageIdxBuf = new byte[Long.BYTES];
    }

    private static final FastThreadLocal<ThreadCrc> THREAD_CRC = new FastThreadLocal<ThreadCrc>()
    {
        @Override
        protected ThreadCrc initialValue()
        {
            return new ThreadCrc();
        }
    };

    private final File file;
    private final int trailingFooterLength;
    private final int trailingFooterMagic;
    @Nullable
    private final BiFunction<File, Long, CorruptSSTableException> onDamage;

    public InlinePageCheck(File file,
                           int trailingFooterLength,
                           int trailingFooterMagic,
                           @Nullable BiFunction<File, Long, CorruptSSTableException> onDamage)
    {
        Preconditions.checkArgument(trailingFooterLength == 0 || trailingFooterLength >= 2 * Integer.BYTES,
                                    "A trailing footer has a magic and an int, but its length is %s", trailingFooterLength);
        this.file = file;
        this.trailingFooterLength = trailingFooterLength;
        this.trailingFooterMagic = trailingFooterMagic;
        this.onDamage = onDamage;
    }

    @Override
    public boolean fits(long position, ByteBuffer pages)
    {
        if (position < 0L || (position & PAGE_MASK) != 0L)
            return false;

        int savedPos = pages.position();
        int savedLim = pages.limit();
        ThreadCrc state = THREAD_CRC.get();
        CRC32C crc = state.crc;
        byte[] pageIdxBuf = state.pageIdxBuf;

        try
        {
            for (int off = savedPos; off < savedLim; off += PAGE_SIZE)
            {
                int pageLen = Math.min(PAGE_SIZE, savedLim - off);
                long pageIdx = (position + (off - savedPos)) >>> PAGE_SIZE_SHIFT;
                if (pageLen == PAGE_SIZE)
                {
                    if (!verifySlice(pages, off, USABLE_PAGE_BYTES, pageIdx, crc, pageIdxBuf))
                        return false;
                }
                else
                {
                    if (off + pageLen != savedLim)
                        return false;
                    if (trailingFooterLength > 0)
                    {
                        if (pageLen == trailingFooterLength)
                        {
                            if (!verifyFooter(pages, off))
                                return false;
                        }
                        else
                        {
                            int payloadEnd = pageLen - trailingFooterLength;
                            if (payloadEnd < CRC_BYTES || !verifyFooter(pages, off + payloadEnd))
                                return false;
                            if (!verifySlice(pages, off, payloadEnd - CRC_BYTES, pageIdx, crc, pageIdxBuf))
                                return false;
                        }
                    }
                    else
                    {
                        if (pageLen < CRC_BYTES)
                            return false;
                        if (!verifySlice(pages, off, pageLen - CRC_BYTES, pageIdx, crc, pageIdxBuf))
                            return false;
                    }
                }
            }
            return true;
        }
        finally
        {
            pages.limit(savedLim).position(savedPos);
        }
    }

    private boolean verifyFooter(ByteBuffer pages, int off)
    {
        return readIntBE(pages, off) == trailingFooterMagic && readIntBE(pages, off + Integer.BYTES) == 0;
    }

    private static boolean verifySlice(ByteBuffer pages, int off, int payloadLen, long pageIdx, CRC32C crc, byte[] pageIdxBuf)
    {
        crc.reset();
        ByteArrayUtil.putLong(pageIdxBuf, 0, pageIdx);
        crc.update(pageIdxBuf, 0, Long.BYTES);
        int prevLim = pages.limit();
        pages.limit(off + payloadLen).position(off);
        crc.update(pages);
        pages.limit(prevLim);
        int expected = readIntBE(pages, off + payloadLen);
        return (int) crc.getValue() == expected;
    }

    private static int readIntBE(ByteBuffer buf, int off)
    {
        return ((buf.get(off) & 0xFF) << 24)
               | ((buf.get(off + 1) & 0xFF) << 16)
               | ((buf.get(off + 2) & 0xFF) << 8)
               | (buf.get(off + 3) & 0xFF);
    }

    @Override
    public CorruptSSTableException damaged(long position)
    {
        if (onDamage != null)
            return onDamage.apply(file, position);
        return new CorruptSSTableException(new IOException("Page CRC32C mismatch at offset " + position + " in " + file.path()), file);
    }
}
