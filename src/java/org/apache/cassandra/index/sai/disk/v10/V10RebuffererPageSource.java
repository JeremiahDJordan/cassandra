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

import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageSource;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.memory.BufferPool;

/**
 * Reusable {@link Rebufferer}-backed {@link V10PageSource} over a page-checked {@link FileHandle}
 * (mapped via {@link org.apache.cassandra.io.util.CheckedMmapRebufferer} or chunk-cached via
 * {@link org.apache.cassandra.io.util.CheckedChunkReader}).
 */
@NotThreadSafe
public final class V10RebuffererPageSource implements V10PageSource, Closeable
{
    public static final int SCAN_BUFFER_BYTES = BufferPool.NORMAL_CHUNK_SIZE;
    public static final int SMALL_SCAN_BUFFER_BYTES = 32 << 10;

    /** Loads more than the missing page before the source waits for it. */
    public interface LoadsAhead
    {
        /**
         * @param position in the page that isn't in the chunk cache
         */
        void beforeWait(long position);
    }

    private final int scanBufferBytes;
    private FileHandle fileHandle;
    private Rebufferer rebufferer;
    @Nullable
    private LoadsAhead ahead;
    private long fileLength;
    private String filePath;

    private Rebufferer.BufferHolder holder = Rebufferer.EMPTY;
    private ByteBuffer buffer = Rebufferer.EMPTY.buffer();
    private long bufferStart;
    private long bufferEnd;

    /** Creates an unattached reusable source; call {@link #attach(FileHandle)} before reading. */
    public V10RebuffererPageSource()
    {
        this.scanBufferBytes = 0;
    }

    public V10RebuffererPageSource(FileHandle fileHandle)
    {
        this(fileHandle, 0);
    }

    public V10RebuffererPageSource(FileHandle fileHandle, boolean forScan)
    {
        this(fileHandle, forScan ? SCAN_BUFFER_BYTES : 0);
    }

    public V10RebuffererPageSource(FileHandle fileHandle, int scanBufferBytes)
    {
        this.scanBufferBytes = scanBufferBytes;
        attach(fileHandle);
    }

    public static V10RebuffererPageSource forScan(FileHandle fileHandle)
    {
        return new V10RebuffererPageSource(fileHandle, SCAN_BUFFER_BYTES);
    }

    public static V10RebuffererPageSource forScan(FileHandle fileHandle, int scanBufferBytes)
    {
        return new V10RebuffererPageSource(fileHandle, scanBufferBytes);
    }

    /**
     * @param rebufferer reads the file until {@link #release()}, which closes it
     */
    public V10RebuffererPageSource(FileHandle fileHandle, Rebufferer rebufferer)
    {
        this.scanBufferBytes = 0;
        attach(fileHandle);
        this.rebufferer = rebufferer;
    }

    public void attach(FileHandle fileHandle)
    {
        detach();
        this.fileHandle = fileHandle;
        this.fileLength = fileHandle.dataLength();
        this.filePath = fileHandle.path();
    }

    /**
     * @param ahead loads what the query reads next in the file
     */
    public void attach(FileHandle fileHandle, @Nullable LoadsAhead ahead)
    {
        attach(fileHandle);
        this.ahead = ahead;
    }

    public void releaseBuffer()
    {
        if (holder != Rebufferer.EMPTY)
        {
            holder.release();
            holder = Rebufferer.EMPTY;
            buffer = Rebufferer.EMPTY.buffer();
            bufferStart = 0L;
            bufferEnd = 0L;
        }
    }

    public void detach()
    {
        try
        {
            release();
        }
        finally
        {
            fileHandle = null;
            ahead = null;
            fileLength = 0L;
            filePath = null;
        }
    }

    @Override
    public void close()
    {
        detach();
    }

    @Override
    public int pageSize()
    {
        if (fileHandle == null)
            return PageAware.PAGE_SIZE;
        int size = scanBufferBytes > 0
                   ? fileHandle.scanBufferSize(scanBufferBytes)
                   : fileHandle.rebuffererFactory().chunkSize();
        return size > PageAware.PAGE_SIZE ? size : PageAware.PAGE_SIZE;
    }

    @Override
    public int loadedOffset(long place, int length)
    {
        if (place < 0L || length <= 0)
            return -1;
        if (place >= bufferStart && place <= bufferEnd - length)
            return (int) (place - bufferStart);
        return -1;
    }

    @Override
    public int contiguousOffset(long place, int length) throws IOException
    {
        if (place < 0L || length < 0 || place + length > fileLength)
            throw new EOFException("Read past EOF at " + place + " (len=" + length + ", fileLength=" + fileLength + ") in " + filePath);
        if (length == 0)
            return place >= bufferStart && place <= bufferEnd ? (int) (place - bufferStart) : -1;
        if (place < bufferStart || place >= bufferEnd)
            load(place);
        if (place + length > bufferEnd)
            return -1;
        return (int) (place - bufferStart);
    }

    @Override
    public ByteBuffer bigEndianPage()
    {
        return buffer;
    }

    @Override
    public int pageRemaining(long place)
    {
        return (int) Math.max(0L, bufferEnd - place);
    }

    @Override
    public long length()
    {
        return fileLength;
    }

    @Override
    public String filePath()
    {
        return filePath;
    }

    @Override
    public void readBytes(long place, byte[] dst, int dstOff, int length) throws IOException
    {
        if (place < 0L || length < 0 || place + length > fileLength)
            throw new EOFException("Read past EOF at " + place + " (len=" + length + ", fileLength=" + fileLength + ") in " + filePath);
        int rem = length;
        int out = dstOff;
        long pos = place;
        while (rem > 0)
        {
            if (pos < bufferStart || pos >= bufferEnd)
                load(pos);
            int rel = (int) (pos - bufferStart);
            int take = (int) Math.min(rem, bufferEnd - pos);
            FastByteOperations.copy(buffer, rel, dst, out, take);
            out += take;
            rem -= take;
            pos += take;
        }
    }

    @Override
    public V10RebuffererPageSource clone()
    {
        if (fileHandle == null)
            throw new IllegalStateException("Cannot clone an unattached V10RebuffererPageSource");
        return new V10RebuffererPageSource(fileHandle, scanBufferBytes);
    }

    @Override
    public void release()
    {
        try
        {
            releaseBuffer();
        }
        finally
        {
            if (rebufferer != null)
            {
                rebufferer.closeReader();
                rebufferer = null;
            }
        }
    }

    private void load(long targetPos) throws IOException
    {
        if (fileHandle == null)
            throw new IllegalStateException("V10RebuffererPageSource is not attached");
        releaseBuffer();
        if (rebufferer == null)
            rebufferer = scanBufferBytes > 0 ? fileHandle.instantiateScanRebufferer(scanBufferBytes)
                                             : fileHandle.instantiateRebufferer(null, false, ReadPattern.RANDOM);
        Rebufferer.BufferHolder next = ahead == null ? null : rebufferer.rebufferIfLoaded(targetPos);
        if (next == null)
        {
            if (ahead != null)
                ahead.beforeWait(targetPos);
            next = rebufferer.rebuffer(targetPos);
        }
        ByteBuffer buf = next.buffer();
        long start = next.offset();
        long end = start + buf.limit();
        if (targetPos < start || targetPos >= end)
        {
            next.release();
            throw new EOFException("Rebufferer returned invalid range [" + start + ", " + end + ") for " + targetPos + " in " + filePath);
        }
        holder = next;
        buffer = buf.order() == ByteOrder.BIG_ENDIAN ? buf : buf.duplicate().order(ByteOrder.BIG_ENDIAN);
        bufferStart = start;
        bufferEnd = end;
    }
}
