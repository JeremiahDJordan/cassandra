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
 * Compares each page of a mapped file at its first use and keeps a verification bit per page for the lifetime of the
 * mapping.
 */
class CheckedMmapRebufferer extends MmapRebufferer
{
    private static final int PAGE_SHIFT = Integer.numberOfTrailingZeros(PageAware.PAGE_SIZE);
    private static final VarHandle LONG = MethodHandles.byteBufferViewVarHandle(long[].class, ByteOrder.nativeOrder());

    private final PageCheck check;
    /** One bit for each page that was compared, allocated on first use of the file. */
    @Nullable
    private volatile ByteBuffer compared;

    CheckedMmapRebufferer(ChannelProxy channel, long fileLength, MmappedRegions regions, PageCheck check)
    {
        super(channel, fileLength, regions, null);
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
        long start = Math.max(from, 0);
        long end = Math.min(to, fileLength);
        if (start >= end)
            return;
        super.willNeed(start, end);
        check.ask(null, null, start, end);
    }

    @Override
    public PageCheck pageCheck()
    {
        return check;
    }

    @Override
    public boolean supportsConcurrentHolders()
    {
        return false;
    }

    @Override
    public boolean supportsConcurrentHolders(boolean isScan)
    {
        return false;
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
     * Several readers can compare the same page, as it is immutable.
     *
     * @return the word with the bits of the pages that were compared, including this one
     */
    private long compare(long page, MmappedRegions.Region region, ByteBuffer bits, int word)
    {
        long position = page << PAGE_SHIFT;
        ByteBuffer bytes = region.buffer();
        bytes.position((int) (position - region.offset));
        bytes.limit(Math.min(bytes.limit(), bytes.position() + PageAware.PAGE_SIZE));
        if (!check.fits(position, bytes.slice()))
            throw check.damaged(position);
        long bit = 1L << page;
        return (long) LONG.getAndBitwiseOr(bits, word, bit) | bit;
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
     * Returns the verified page and contiguous verified neighbors within the same bitmap word.
     * Single-threaded, holding one window at a time.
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
            int word = (int) (page >>> 6) * Long.BYTES;
            long ofWord = (long) LONG.get(bits, word);
            if ((ofWord & (1L << page)) == 0L)
                ofWord = file.compare(page, region, bits, word);
            int bit = (int) (page & (Long.SIZE - 1));
            long first = page + 1 - Long.numberOfLeadingZeros(~(ofWord << (Long.SIZE - 1 - bit)));
            long end = page + Long.numberOfTrailingZeros(~(ofWord >>> bit));
            offset = Math.max(region.offset, first << PAGE_SHIFT);
            bytes.limit((int) (Math.min(region.end(), end << PAGE_SHIFT) - region.offset));
            bytes.position((int) (offset - region.offset));
            buffer = bytes.slice();
            return this;
        }

        @Override
        public BufferHolder rebufferIfLoaded(long position)
        {
            // it isn't in the chunk cache
            return rebuffer(position);
        }

        @Override
        public boolean isCrcVerified()
        {
            return true;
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
