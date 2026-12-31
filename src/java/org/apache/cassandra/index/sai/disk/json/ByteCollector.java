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

import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * Bytes that are collected in memory before they are written.
 */
final class ByteCollector
{
    byte[] bytes;
    int length;

    ByteCollector(int size)
    {
        bytes = new byte[size];
    }

    void reserve(int more)
    {
        if (length + more > bytes.length)
            bytes = Arrays.copyOf(bytes, Math.max(length + more, bytes.length * 2));
    }

    void put(byte[] source, int offset, int count)
    {
        reserve(count);
        System.arraycopy(source, offset, bytes, length, count);
        length += count;
    }

    void put(ByteBuffer source)
    {
        int count = source.remaining();
        reserve(count);
        source.get(bytes, length, count);
        length += count;
    }

    /**
     * Copies a slice of {@code source} without changing its position.
     */
    void putSlice(ByteBuffer source, int offset, int count)
    {
        reserve(count);
        int start = source.position() + offset;
        if (source.hasArray())
        {
            System.arraycopy(source.array(), source.arrayOffset() + start, bytes, length, count);
        }
        else
        {
            for (int i = 0; i < count; i++)
                bytes[length + i] = source.get(start + i);
        }
        length += count;
    }

    /**
     * Copies {@code source} without changing its position.
     */
    void putCopy(ByteBuffer source)
    {
        putSlice(source, 0, source.remaining());
    }

    void putVInt(int value)
    {
        putVLong(Integer.toUnsignedLong(value));
    }

    /**
     * The lowest byte comes first.
     */
    void putFixed(long value, int size)
    {
        reserve(size);
        for (int i = 0; i < size; i++, value >>>= Byte.SIZE)
            bytes[length++] = (byte) value;
    }

    void putVLong(long value)
    {
        reserve(10);
        while ((value & ~0x7FL) != 0)
        {
            bytes[length++] = (byte) (value | 0x80);
            value >>>= 7;
        }
        bytes[length++] = (byte) value;
    }
}
