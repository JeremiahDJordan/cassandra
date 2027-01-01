/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.disk;

import org.apache.lucene.util.BitUtil;
import org.apache.lucene.util.ByteBlockPool;

/**
 * Allocates slices of increasing lengths from the blocks of a {@link ByteBlockPool}. A slice is filled with zeros
 * and ends with a non-zero byte that holds its level. Once a writer hits that byte, it allocates the next slice,
 * whose address goes into the last 4 bytes of the full one.
 * <p>
 * Adapted from org.apache.lucene.index.ByteSlicePool of Lucene 9.12.3, which is not public. It doesn't check the size
 * of a new slice, and {@link #allocSlice} only returns the position.
 */
final class ByteSlicePool
{
    /** The size of the slices of each level. */
    static final int[] LEVEL_SIZE_ARRAY = { 5, 14, 20, 30, 40, 40, 80, 80, 120, 200 };

    /** The level that follows each level. The last one is followed by itself. */
    static final int[] NEXT_LEVEL_ARRAY = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 9 };

    static final int FIRST_LEVEL_SIZE = LEVEL_SIZE_ARRAY[0];

    private final ByteBlockPool pool;

    ByteSlicePool(ByteBlockPool pool)
    {
        this.pool = pool;
    }

    /**
     * Allocates a new slice with the given size and level 0.
     *
     * @return the position of the slice in the current buffer of the pool
     */
    int newSlice(int size)
    {
        if (pool.byteUpto > ByteBlockPool.BYTE_BLOCK_SIZE - size)
            pool.nextBuffer();

        int upto = pool.byteUpto;
        pool.byteUpto += size;
        pool.buffer[pool.byteUpto - 1] = 16;
        return upto;
    }

    /**
     * Allocates the slice that continues the given one.
     *
     * @param slice the buffer of the full slice
     * @param upto the position of the last byte of the full slice
     * @return the position in the current buffer of the pool to write the next byte to
     */
    int allocSlice(byte[] slice, int upto)
    {
        int level = slice[upto] & 15;
        int newLevel = NEXT_LEVEL_ARRAY[level];
        int newSize = LEVEL_SIZE_ARRAY[newLevel];

        if (pool.byteUpto > ByteBlockPool.BYTE_BLOCK_SIZE - newSize)
            pool.nextBuffer();

        int newUpto = pool.byteUpto;
        int offset = newUpto + pool.byteOffset;
        pool.byteUpto += newSize;

        // Copy forward the past 3 bytes, which the forwarding address is about to overwrite. The 4th byte of the
        // new slice is 0 in any case.
        int past3Bytes = ((int) BitUtil.VH_LE_INT.get(slice, upto - 3)) & 0xFFFFFF;
        assert pool.buffer[newUpto + 3] == 0;
        BitUtil.VH_LE_INT.set(pool.buffer, newUpto, past3Bytes);

        // Write the forwarding address at the end of the last slice
        BitUtil.VH_LE_INT.set(slice, upto - 3, offset);

        pool.buffer[pool.byteUpto - 1] = (byte) (16 | newLevel);

        return newUpto + 3;
    }
}
