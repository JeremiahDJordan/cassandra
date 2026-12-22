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

package org.apache.cassandra.service.reads.trie;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.RebufferingInputStream;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.memory.BufferPools;

/// Reference-counted holder for trie payload bytes, backed either by a pooled direct [ByteBuffer] from
/// [BufferPools#forNetworking()] or an unpooled buffer.
///
/// Pooled instances start with a reference count of `1`, increment on [#retain()], and return their backing
/// direct buffer to the pool when [#release()] decrements the count to `0`. Unpooled instances ignore
/// [#retain()] and [#release()].
public final class RefCountedTrieBuffer
{
    public static final RefCountedTrieBuffer EMPTY = new RefCountedTrieBuffer(ByteBufferUtil.EMPTY_BYTE_BUFFER, false);

    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final AtomicLong ACTIVE_POOLED_COUNT = new AtomicLong();

    private static final AtomicIntegerFieldUpdater<RefCountedTrieBuffer> REF_COUNT_UPDATER =
        AtomicIntegerFieldUpdater.newUpdater(RefCountedTrieBuffer.class, "refCount");

    private final ByteBuffer buffer;
    private final boolean pooled;
    private volatile int refCount;

    private RefCountedTrieBuffer(ByteBuffer buffer, boolean pooled)
    {
        this.buffer = buffer;
        this.pooled = pooled;
        this.refCount = 1;
        if (pooled)
            ACTIVE_POOLED_COUNT.incrementAndGet();
    }

    /// Wraps a direct buffer previously allocated from [BufferPools#forNetworking()], taking ownership.
    /// If `directFlipped` has zero remaining bytes, it is returned to the pool immediately and [#EMPTY] is returned.
    public static RefCountedTrieBuffer wrapPooled(ByteBuffer directFlipped)
    {
        if (directFlipped == null)
            return EMPTY;
        if (!directFlipped.hasRemaining())
        {
            BufferPools.forNetworking().put(directFlipped);
            return EMPTY;
        }
        return new RefCountedTrieBuffer(directFlipped, true);
    }

    /// Wraps an unpooled heap byte array without copying.
    public static RefCountedTrieBuffer wrapHeap(byte[] bytes)
    {
        if (bytes == null || bytes.length == 0)
            return EMPTY;
        return new RefCountedTrieBuffer(ByteBuffer.wrap(bytes), false);
    }

    /// Wraps an unpooled [ByteBuffer] without taking pool ownership.
    public static RefCountedTrieBuffer wrapUnpooled(ByteBuffer buffer)
    {
        if (buffer == null || !buffer.hasRemaining())
            return EMPTY;
        return new RefCountedTrieBuffer(buffer.duplicate(), false);
    }

    /// Reads `length` bytes from `in` directly into a pooled off-heap buffer from [BufferPools#forNetworking()].
    public static RefCountedTrieBuffer readPooled(DataInputPlus in, int length) throws IOException
    {
        if (length == 0)
            return EMPTY;
        if (length < 0)
            throw new IOException("Negative trie buffer length: " + length);
        ByteBuffer direct = BufferPools.forNetworking().getAtLeast(length, BufferType.OFF_HEAP);
        boolean ok = false;
        try
        {
            direct.limit(length);
            if (in instanceof RebufferingInputStream)
            {
                // readFully(ByteBuffer) fills the buffer without moving its position.
                ((RebufferingInputStream) in).readFully(direct);
                direct.position(length);
            }
            else
            {
                byte[] scratch = new byte[Math.min(length, 8192)];
                int rem = length;
                while (rem > 0)
                {
                    int chunk = Math.min(rem, scratch.length);
                    in.readFully(scratch, 0, chunk);
                    direct.put(scratch, 0, chunk);
                    rem -= chunk;
                }
            }
            direct.flip();
            RefCountedTrieBuffer holder = new RefCountedTrieBuffer(direct, true);
            ok = true;
            return holder;
        }
        finally
        {
            if (!ok)
                BufferPools.forNetworking().put(direct);
        }
    }

    public boolean isPooled()
    {
        return pooled;
    }

    public int refCount()
    {
        return pooled ? refCount : 1;
    }

    /// Returns a position-independent duplicate view of the underlying bytes.
    public ByteBuffer buffer()
    {
        if (pooled && refCount <= 0)
            throw new IllegalStateException("RefCountedTrieBuffer has already been released");
        return buffer.duplicate();
    }

    public int length()
    {
        if (pooled && refCount <= 0)
            throw new IllegalStateException("RefCountedTrieBuffer has already been released");
        return buffer.remaining();
    }

    public byte[] copyToByteArray()
    {
        ByteBuffer dup = buffer();
        int len = dup.remaining();
        if (len == 0)
            return EMPTY_BYTES;
        byte[] out = new byte[len];
        dup.get(out);
        return out;
    }

    public RefCountedTrieBuffer retain()
    {
        if (!pooled)
            return this;
        while (true)
        {
            int cur = refCount;
            if (cur <= 0)
                throw new IllegalStateException("Cannot retain already-released RefCountedTrieBuffer");
            if (REF_COUNT_UPDATER.compareAndSet(this, cur, cur + 1))
                return this;
        }
    }

    public void release()
    {
        if (!pooled)
            return;
        while (true)
        {
            int cur = refCount;
            if (cur <= 0)
                throw new IllegalStateException("RefCountedTrieBuffer already released");
            if (REF_COUNT_UPDATER.compareAndSet(this, cur, cur - 1))
            {
                if (cur == 1)
                {
                    ACTIVE_POOLED_COUNT.decrementAndGet();
                    BufferPools.forNetworking().put(buffer);
                }
                return;
            }
        }
    }

    @VisibleForTesting
    public static long activePooledCount()
    {
        return ACTIVE_POOLED_COUNT.get();
    }
}
