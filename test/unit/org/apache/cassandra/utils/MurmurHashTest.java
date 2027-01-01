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

package org.apache.cassandra.utils;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Random;

import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/**
 * Tokens, Bloom filters and indexes on disk depend on these values.
 */
public class MurmurHashTest
{
    private static final int MAX_LENGTH = 300;
    private static final int MAX_OFFSET = 9;

    @Test
    public void testKnownValues()
    {
        byte[] bytes = new byte[35];
        for (int i = 0; i < bytes.length; i++)
            bytes[i] = (byte) (i * 37 - 100);
        long[] hash = new long[2];
        MurmurHash.hash3_x64_128(ByteBuffer.wrap(bytes), 0, bytes.length, 7, hash);
        assertArrayEquals(new long[]{ 6597350172764378737L, -4578147520945847796L }, hash);
        assertEquals(-7062102217044949774L, MurmurHash.hash2_64(ByteBuffer.wrap(bytes), 0, bytes.length, 7));
    }

    @Test
    public void testRandomBytes()
    {
        byte[] bytes = new byte[MAX_OFFSET + MAX_LENGTH];
        new Random(1).nextBytes(bytes);
        assertHashes(bytes);
    }

    @Test
    public void testNegativeBytes()
    {
        byte[] bytes = new byte[MAX_OFFSET + MAX_LENGTH];
        Random random = new Random(2);
        for (int i = 0; i < bytes.length; i++)
            bytes[i] = (byte) (-1 - random.nextInt(128));
        assertHashes(bytes);
        Arrays.fill(bytes, (byte) -1);
        assertHashes(bytes);
    }

    private static void assertHashes(byte[] bytes)
    {
        ByteBuffer direct = ByteBuffer.allocateDirect(bytes.length);
        direct.put(bytes).flip();
        ByteBuffer larger = ByteBuffer.allocate(bytes.length + 3);
        larger.position(3);
        larger.put(bytes).position(3);
        ByteBuffer[] buffers = { ByteBuffer.wrap(bytes), direct, larger.slice(), ByteBuffer.wrap(bytes).asReadOnlyBuffer() };
        long[] hash = new long[2];
        for (int offset = 0; offset <= MAX_OFFSET; offset++)
        {
            for (int length = 0; length <= MAX_LENGTH; length++)
            {
                long seed = 31L * length - offset;
                long[] expected = hash3(bytes, offset, length, seed);
                long expected2 = hash2(bytes, offset, length, seed);
                for (ByteBuffer buffer : buffers)
                {
                    for (ByteOrder order : new ByteOrder[]{ ByteOrder.BIG_ENDIAN, ByteOrder.LITTLE_ENDIAN })
                    {
                        buffer.order(order);
                        String message = buffer + " " + order + ", offset " + offset + ", length " + length;
                        MurmurHash.hash3_x64_128(buffer, offset, length, seed, hash);
                        assertArrayEquals(message, expected, hash);
                        assertEquals(message, expected2, MurmurHash.hash2_64(buffer, offset, length, seed));
                    }
                }
            }
        }
    }

    /** Eight bytes one by one, the lowest first. */
    private static long block(byte[] bytes, int from)
    {
        long block = 0;
        for (int i = 7; i >= 0; i--)
            block = block << 8 | bytes[from + i] & 0xFF;
        return block;
    }

    /** The bytes of the tail keep their sign, unlike in the original algorithm. */
    private static long tail(byte[] bytes, int from, int count)
    {
        long tail = 0;
        for (int i = 0; i < count; i++)
            tail ^= (long) bytes[from + i] << 8 * i;
        return tail;
    }

    private static long hash2(byte[] bytes, int offset, int length, long seed)
    {
        long m = 0xc6a4a7935bd1e995L;
        long h = seed & 0xffffffffL ^ m * length;
        int left = length % 8;
        for (int i = offset; i < offset + length - left; i += 8)
        {
            long k = block(bytes, i) * m;
            k ^= k >>> 47;
            h = (h ^ k * m) * m;
        }
        if (left > 0)
            h = (h ^ tail(bytes, offset + length - left, left)) * m;
        h ^= h >>> 47;
        h *= m;
        return h ^ h >>> 47;
    }

    private static long[] hash3(byte[] bytes, int offset, int length, long seed)
    {
        long c1 = 0x87c37b91114253d5L;
        long c2 = 0x4cf5ad432745937fL;
        long h1 = seed;
        long h2 = seed;
        int left = length % 16;
        int end = offset + length - left;
        for (int i = offset; i < end; i += 16)
        {
            h1 ^= Long.rotateLeft(block(bytes, i) * c1, 31) * c2;
            h1 = (Long.rotateLeft(h1, 27) + h2) * 5 + 0x52dce729;
            h2 ^= Long.rotateLeft(block(bytes, i + 8) * c2, 33) * c1;
            h2 = (Long.rotateLeft(h2, 31) + h1) * 5 + 0x38495ab5;
        }
        if (left > 8)
            h2 ^= Long.rotateLeft(tail(bytes, end + 8, left - 8) * c2, 33) * c1;
        h1 ^= Long.rotateLeft(tail(bytes, end, Math.min(left, 8)) * c1, 31) * c2;
        h1 ^= length;
        h2 ^= length;
        h1 += h2;
        h2 += h1;
        h1 = mix(h1);
        h2 = mix(h2);
        h1 += h2;
        return new long[]{ h1, h2 + h1 };
    }

    private static long mix(long k)
    {
        k = (k ^ k >>> 33) * 0xff51afd7ed558ccdL;
        k = (k ^ k >>> 33) * 0xc4ceb9fe1a85ec53L;
        return k ^ k >>> 33;
    }
}
