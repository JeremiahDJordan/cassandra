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

package org.apache.cassandra.index.json.search;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.util.Arrays;

import com.sun.management.ThreadMXBean;

import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.RebufferingInputStream;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What reading an input takes of the heap.
 */
final class CheckedMemory
{
    /** Much more than a small input needs, and much less than {@link #LARGE}. */
    private static final long MAX_BYTES = 4 << 20;
    /** A length that the heap of a test has room for. */
    static final int LARGE = 32 << 20;

    private static final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    private CheckedMemory()
    {
    }

    interface Reader
    {
        void read() throws IOException;
    }

    /**
     * @return whether the input was accepted
     */
    static boolean read(String what, Reader reader)
    {
        long before = threads.getThreadAllocatedBytes(Thread.currentThread().getId());
        boolean isAccepted = true;
        try
        {
            reader.read();
        }
        catch (IOException | RuntimeException e)
        {
            isAccepted = false;
        }
        assertThat(threads.getThreadAllocatedBytes(Thread.currentThread().getId()) - before).as(what).isLessThan(MAX_BYTES);
        return isAccepted;
    }

    /**
     * @param hasRest whether what follows the number stays there
     * @return the input with another number in place of the one at an offset
     */
    static byte[] withNumber(byte[] input, int offset, long number, boolean hasRest) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.write(input, 0, offset);
            out.writeUnsignedVInt(number);
            int next = offset + 1 + (input[offset] >= 0 ? 0 : VIntCoding.numberOfExtraBytesToRead(input[offset]));
            if (hasRest && next < input.length)
                out.write(input, next, input.length - next);
            return out.toByteArray();
        }
    }

    /**
     * An input that knows only a part of what is left, as that of a message in several frames.
     */
    static final class Frames extends RebufferingInputStream
    {
        private static final int FRAME_BYTES = 16;

        private final byte[] input;
        private int next;

        Frames(byte[] input)
        {
            super(ByteBuffer.allocate(0));
            this.input = input;
        }

        @Override
        protected void reBuffer()
        {
            int end = Math.min(input.length, next + FRAME_BYTES);
            buffer = ByteBuffer.wrap(Arrays.copyOfRange(input, next, end));
            next = end;
        }
    }
}
