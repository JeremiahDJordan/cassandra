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

package org.apache.cassandra.index.sai.disk.v10.simd;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Pure-Java baseline implementation of {@link V10BlockKernels} and 4-lane striped SIMD-BP128 encoder.
 */
public final class ScalarV10BlockKernels implements V10BlockKernels
{
    public static final ScalarV10BlockKernels INSTANCE = new ScalarV10BlockKernels();

    private ScalarV10BlockKernels()
    {
    }

    @Override
    public String name()
    {
        return "scalar-java";
    }

    @Override
    public boolean isNative()
    {
        return false;
    }

    /**
     * Packs 128 unsigned values (each using at most {@code bitWidth} bits) into 4-lane striped little-endian
     * format at {@code dst[dstOff .. dstOff + bitWidth * 16)}.
     */
    public static void packBp128(int[] in128, int bitWidth, byte[] dst, int dstOff)
    {
        if (bitWidth == 0)
            return;
        if (bitWidth < 0 || bitWidth > 32)
            throw new IllegalArgumentException("Invalid BP128 bitWidth: " + bitWidth);

        int totalBytes = bitWidth * 16;
        for (int i = 0; i < totalBytes; i++)
            dst[dstOff + i] = 0;

        if (bitWidth == 32)
        {
            for (int g = 0; g < 32; g++)
            {
                int base = g * 4;
                int outOff = dstOff + g * 16;
                putIntLE(dst, outOff, in128[base]);
                putIntLE(dst, outOff + 4, in128[base + 1]);
                putIntLE(dst, outOff + 8, in128[base + 2]);
                putIntLE(dst, outOff + 12, in128[base + 3]);
            }
            return;
        }

        int mask = (1 << bitWidth) - 1;
        for (int lane = 0; lane < 4; lane++)
        {
            long acc = 0L;
            int bitsInAcc = 0;
            int wordIdx = 0;
            for (int g = 0; g < 32; g++)
            {
                long v = in128[g * 4 + lane] & (mask & 0xFFFFFFFFL);
                acc |= (v << bitsInAcc);
                bitsInAcc += bitWidth;
                if (bitsInAcc >= 32)
                {
                    putIntLE(dst, dstOff + wordIdx * 16 + lane * 4, (int) acc);
                    acc >>>= 32;
                    bitsInAcc -= 32;
                    wordIdx++;
                }
            }
            assert bitsInAcc == 0 && wordIdx == bitWidth : "bitsInAcc=" + bitsInAcc + ", wordIdx=" + wordIdx;
        }
    }

    @Override
    public void unpackBp128(byte[] src, int srcOff, int bitWidth, int baseVal, int[] out128)
    {
        if (bitWidth < 0 || bitWidth > 32)
            throw new IllegalArgumentException("Invalid BP128 bitWidth: " + bitWidth);
        if (bitWidth == 0)
        {
            for (int i = 0; i < 128; i++)
                out128[i] = baseVal;
            return;
        }
        if (bitWidth == 32)
        {
            for (int g = 0; g < 32; g++)
            {
                int base = g * 4;
                int inOff = srcOff + g * 16;
                out128[base] = getIntLE(src, inOff) + baseVal;
                out128[base + 1] = getIntLE(src, inOff + 4) + baseVal;
                out128[base + 2] = getIntLE(src, inOff + 8) + baseVal;
                out128[base + 3] = getIntLE(src, inOff + 12) + baseVal;
            }
            return;
        }

        int mask = (1 << bitWidth) - 1;
        for (int lane = 0; lane < 4; lane++)
        {
            int laneOff = srcOff + lane * 4;
            long acc = 0L;
            int bitsInAcc = 0;
            int wordIdx = 0;
            for (int g = 0; g < 32; g++)
            {
                if (bitsInAcc < bitWidth)
                {
                    long nextWord = getIntLE(src, laneOff + wordIdx * 16) & 0xFFFFFFFFL;
                    acc |= (nextWord << bitsInAcc);
                    bitsInAcc += 32;
                    wordIdx++;
                }
                out128[g * 4 + lane] = ((int) acc & mask) + baseVal;
                acc >>>= bitWidth;
                bitsInAcc -= bitWidth;
            }
        }
    }

    @Override
    public void unpackBp128Direct(ByteBuffer src, int srcOff, int bitWidth, int baseVal, int[] out128)
    {
        if (bitWidth < 0 || bitWidth > 32)
            throw new IllegalArgumentException("Invalid BP128 bitWidth: " + bitWidth);
        if (bitWidth == 0)
        {
            for (int i = 0; i < 128; i++)
                out128[i] = baseVal;
            return;
        }
        boolean little = src.order() == ByteOrder.LITTLE_ENDIAN;
        if (bitWidth == 32)
        {
            for (int g = 0; g < 32; g++)
            {
                int base = g * 4;
                int inOff = srcOff + g * 16;
                out128[base] = getIntLE(src, inOff, little) + baseVal;
                out128[base + 1] = getIntLE(src, inOff + 4, little) + baseVal;
                out128[base + 2] = getIntLE(src, inOff + 8, little) + baseVal;
                out128[base + 3] = getIntLE(src, inOff + 12, little) + baseVal;
            }
            return;
        }

        int mask = (1 << bitWidth) - 1;
        for (int lane = 0; lane < 4; lane++)
        {
            int laneOff = srcOff + lane * 4;
            long acc = 0L;
            int bitsInAcc = 0;
            int wordIdx = 0;
            for (int g = 0; g < 32; g++)
            {
                if (bitsInAcc < bitWidth)
                {
                    long nextWord = getIntLE(src, laneOff + wordIdx * 16, little) & 0xFFFFFFFFL;
                    acc |= (nextWord << bitsInAcc);
                    bitsInAcc += 32;
                    wordIdx++;
                }
                out128[g * 4 + lane] = ((int) acc & mask) + baseVal;
                acc >>>= bitWidth;
                bitsInAcc -= bitWidth;
            }
        }
    }

    @Override
    public void unpackBp128Delta(byte[] src, int srcOff, int bitWidth, int firstRowId, int baseDelta, int[] out128)
    {
        if (bitWidth == 0)
        {
            int cur = firstRowId;
            out128[0] = cur;
            for (int i = 1; i < 128; i++)
            {
                cur += baseDelta;
                out128[i] = cur;
            }
            return;
        }

        unpackBp128(src, srcOff, bitWidth, baseDelta, out128);
        int cur = firstRowId;
        out128[0] = cur;
        for (int i = 1; i < 128; i++)
        {
            cur += out128[i];
            out128[i] = cur;
        }
    }

    @Override
    public void unpackBp128DeltaDirect(ByteBuffer src, int srcOff, int bitWidth, int firstRowId, int baseDelta, int[] out128)
    {
        if (bitWidth == 0)
        {
            int cur = firstRowId;
            out128[0] = cur;
            for (int i = 1; i < 128; i++)
            {
                cur += baseDelta;
                out128[i] = cur;
            }
            return;
        }

        unpackBp128Direct(src, srcOff, bitWidth, baseDelta, out128);
        int cur = firstRowId;
        out128[0] = cur;
        for (int i = 1; i < 128; i++)
        {
            cur += out128[i];
            out128[i] = cur;
        }
    }

    public static int getIntLE(byte[] buf, int off)
    {
        return (buf[off] & 0xFF)
               | ((buf[off + 1] & 0xFF) << 8)
               | ((buf[off + 2] & 0xFF) << 16)
               | ((buf[off + 3] & 0xFF) << 24);
    }

    public static void putIntLE(byte[] buf, int off, int value)
    {
        buf[off] = (byte) value;
        buf[off + 1] = (byte) (value >>> 8);
        buf[off + 2] = (byte) (value >>> 16);
        buf[off + 3] = (byte) (value >>> 24);
    }

    private static int getIntLE(ByteBuffer buf, int off, boolean little)
    {
        int v = buf.getInt(off);
        return little ? v : Integer.reverseBytes(v);
    }
}
