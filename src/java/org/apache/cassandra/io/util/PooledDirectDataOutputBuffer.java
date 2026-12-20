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

import java.nio.ByteBuffer;

import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.utils.memory.BufferPools;

/// A growing [DataOutputBuffer] backed by off-heap direct buffers from [BufferPools#forNetworking()].
///
/// Resizing copies directly off-heap to off-heap and immediately returns the superseded buffer to the pool.
/// Callers must either call [#close()] (e.g. via try-with-resources) or transfer ownership of the final flipped
/// direct buffer via [#detach()] and later return it with `BufferPools.forNetworking().put(buf)`.
public final class PooledDirectDataOutputBuffer extends DataOutputBuffer
{
    private static final int MIN_INITIAL_CAPACITY = 128;
    private static final byte[] EMPTY_BYTES = new byte[0];

    private boolean detached;

    public PooledDirectDataOutputBuffer(int initialCapacity)
    {
        super(BufferPools.forNetworking().getAtLeast(Math.max(MIN_INITIAL_CAPACITY, initialCapacity), BufferType.OFF_HEAP));
    }

    @Override
    protected ByteBuffer allocate(int size)
    {
        return BufferPools.forNetworking().getAtLeast(size, BufferType.OFF_HEAP);
    }

    @Override
    protected void setBuffer(ByteBuffer newBuffer)
    {
        ByteBuffer old = this.buffer;
        this.buffer = newBuffer;
        if (old != null && !detached)
            BufferPools.forNetworking().put(old);
        detached = false;
    }

    /// Rewinds the write position to `position` (used for LIFO staging stacks).
    public void truncateTo(int position)
    {
        buffer.position(position);
    }

    /// Returns a read-only-position duplicate covering `[offset, offset + length)` without copying bytes.
    /// Valid only until the buffer is resized, truncated, detached, or closed.
    public ByteBuffer slice(int offset, int length)
    {
        ByteBuffer dup = buffer.duplicate();
        dup.position(offset).limit(offset + length);
        return dup;
    }

    /// Copies the written bytes `[0, position)` into a fresh tightly sized heap array.
    public byte[] copyToByteArray()
    {
        int len = buffer.position();
        if (len == 0)
            return EMPTY_BYTES;
        byte[] out = new byte[len];
        ByteBuffer dup = buffer.duplicate();
        dup.flip();
        dup.get(out);
        return out;
    }

    /// Transfers ownership of the underlying pooled direct buffer (flipped to `[0, length)`) to the caller.
    /// The caller must release the returned buffer via `BufferPools.forNetworking().put(buf)`.
    /// After detaching, [#close()] is a no-op.
    public ByteBuffer detach()
    {
        ByteBuffer buf = buffer;
        if (buf == null)
            throw new IllegalStateException("PooledDirectDataOutputBuffer already detached or closed");
        buf.flip();
        buffer = null;
        detached = true;
        return buf;
    }

    @Override
    public void close()
    {
        ByteBuffer buf = buffer;
        if (buf != null && !detached)
        {
            buffer = null;
            BufferPools.forNetworking().put(buf);
        }
    }
}
