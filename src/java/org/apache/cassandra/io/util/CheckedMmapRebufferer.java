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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import javax.annotation.Nullable;

/**
 * Compares each page of a mapped file at its first use, and keeps a bit for it. A page that the system drops and reads again isn't compared again.
 */
class CheckedMmapRebufferer extends MmapRebufferer
{
    private static final int PAGE_SHIFT = Integer.numberOfTrailingZeros(PageAware.PAGE_SIZE);
    private static final VarHandle LONG = MethodHandles.byteBufferViewVarHandle(long[].class, ByteOrder.nativeOrder());

    private final PageCheck check;
    /** One for each page that was compared, from the first use of the file on. */
    @Nullable
    private volatile ByteBuffer compared;

    CheckedMmapRebufferer(ChannelProxy channel, long fileLength, MmappedRegions regions, PageCheck check)
    {
        super(channel, fileLength, regions);
        this.check = check;
    }

    @Override
    public BufferHolder rebuffer(long position)
    {
        return new Reader(this).rebuffer(position);
    }

    @Override
    public Rebufferer instantiateRebufferer(boolean isScan)
    {
        return new Reader(this);
    }

    @Override
    public void willNeed(long from, long to)
    {
        super.willNeed(from, to);
        check.ask(null, null, from, to);
    }

    private ByteBuffer compared()
    {
        ByteBuffer bits = compared;
        return bits != null ? bits : createCompared();
    }

    private synchronized ByteBuffer createCompared()
    {
        if (compared == null)
            compared = ByteBuffer.allocateDirect(Math.toIntExact((fileLength >>> PAGE_SHIFT) / Long.SIZE + 1) * Long.BYTES);
        return compared;
    }

    /**
     * Several readers can compare the same page, as it is always the same one.
     */
    private void compare(long page, MmappedRegions.Region region, ByteBuffer bits, int word)
    {
        long position = page << PAGE_SHIFT;
        // its checksum is read first, so that there is one wait for both
        super.willNeed(position, position + PageAware.PAGE_SIZE);
        ByteBuffer bytes = region.buffer();
        bytes.position((int) (position - region.offset));
        bytes.limit(Math.min(bytes.limit(), bytes.position() + PageAware.PAGE_SIZE));
        if (!check.fits(position, bytes.slice()))
            throw check.damaged(position);
        LONG.getAndBitwiseOr(bits, word, 1L << page);
    }

    @Override
    public synchronized void close()
    {
        super.close();
        ByteBuffer bits = compared;
        if (bits != null)
            FileUtils.clean(bits);
    }

    /**
     * Gives the page and those beside it that were compared. For one thread, which has one place at a time.
     */
    private static final class Reader extends WrappingRebufferer
    {
        private final CheckedMmapRebufferer file;
        private final ByteBuffer bits;
        private MmappedRegions.Region region;
        private ByteBuffer bytes;

        private Reader(CheckedMmapRebufferer file)
        {
            super(file);
            this.file = file;
            this.bits = file.compared();
        }

        @Override
        public BufferHolder rebuffer(long position)
        {
            if (region == null || position < region.offset || position >= region.end())
            {
                region = file.regions.floor(position);
                bytes = region.buffer();
            }
            long page = position >>> PAGE_SHIFT;
            int word = (int) (page / Long.SIZE) * Long.BYTES;
            long ofWord = (long) LONG.get(bits, word);
            if ((ofWord & 1L << page) == 0)
            {
                file.compare(page, region, bits, word);
                ofWord |= 1L << page;
            }
            int bit = (int) (page % Long.SIZE);
            long first = page + 1 - Long.numberOfLeadingZeros(~(ofWord << Long.SIZE - 1 - bit));
            long end = page + Long.numberOfTrailingZeros(~(ofWord >>> bit));
            offset = Math.max(region.offset, first << PAGE_SHIFT);
            bytes.limit((int) (Math.min(region.end(), end << PAGE_SHIFT) - region.offset));
            bytes.position((int) (offset - region.offset));
            buffer = bytes.slice();
            return this;
        }

        @Override
        public ByteBuffer buffer()
        {
            return buffer;
        }

        @Override
        public long offset()
        {
            return offset;
        }

        @Override
        public void release()
        {
            // nothing is held
        }

        @Override
        public void close()
        {
            throw new UnsupportedOperationException("Only the file is closed");
        }
    }
}
