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

import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.io.util.RandomAccessReader;

import static org.apache.cassandra.index.sai.disk.json.RowListWriter.LONG;

/**
 * Numbers one after the other, each in as many bits as the largest one needs, from the lowest bit of a byte on.
 */
final class PackedNumbers
{
    /** Any place in a byte and so many bits are in a long. */
    static final int MAX_BITS = Long.SIZE - Byte.SIZE;

    private PackedNumbers()
    {
    }

    static int bits(long largest)
    {
        return Long.SIZE - Long.numberOfLeadingZeros(largest);
    }

    /**
     * @param start the place of the first number in a file that has the footer of an index after the last one
     */
    static long read(RandomAccessReader input, long start, long index, int bits) throws IOException
    {
        if (bits == 0)
            return 0;
        long bit = index * bits;
        input.seek(start + (bit >>> 3));
        return input.readLong() >>> (bit & 7) & (1L << bits) - 1;
    }

    /**
     * @param bytes in little endian order
     * @param place of the byte that has the first bit of the number
     */
    static long read(ByteBuffer bytes, int place, long index, int bits)
    {
        return bytes.getLong(place) >>> (index * bits & 7) & (1L << bits) - 1;
    }

    /**
     * @param place of the byte that has the first bit of the number
     */
    static long read(byte[] bytes, int place, long index, int bits)
    {
        return (long) LONG.get(bytes, place) >>> (index * bits & 7) & (1L << bits) - 1;
    }

    static final class Writer
    {
        private final IndexOutput output;
        private final byte[] buffer = new byte[4096];
        private int size;
        private long pending;
        private int pendingBits;

        Writer(IndexOutput output)
        {
            this.output = output;
        }

        void add(long number, int bits) throws IOException
        {
            pending |= number << pendingBits;
            pendingBits += bits;
            LONG.set(buffer, size, pending);
            size += pendingBits >>> 3;
            pending >>>= pendingBits & -Byte.SIZE;
            pendingBits &= Byte.SIZE - 1;
            if (size > buffer.length - Long.BYTES)
                flush();
        }

        private void flush() throws IOException
        {
            output.writeBytes(buffer, 0, size);
            size = 0;
        }

        /**
         * Fills the last byte. The next number starts with a new one.
         */
        void finish() throws IOException
        {
            if (pendingBits > 0)
                add(0, Byte.SIZE - pendingBits);
            flush();
        }
    }
}
