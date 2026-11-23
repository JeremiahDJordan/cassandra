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
 * Allocates slices of growing size from a {@link ByteBlockPool}, in the layout {@link ByteSliceReader} reads: the
 * last byte of a free slice holds its level, and a full slice ends with the 4-byte address of the next one.
 * Lucene keeps the same allocator in its package-private {@code org.apache.lucene.index.ByteSlicePool}.
 */
final class ByteSlicePool
{
    static final int[] NEXT_LEVEL_ARRAY = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 9 };
    static final int[] LEVEL_SIZE_ARRAY = { 5, 14, 20, 30, 40, 40, 80, 80, 120, 200 };
    static final int FIRST_LEVEL_SIZE = LEVEL_SIZE_ARRAY[0];

    final ByteBlockPool pool;

    ByteSlicePool(ByteBlockPool pool)
    {
        this.pool = pool;
    }

    /**
     * Allocates a new slice of the given size in the current buffer of the pool.
     *
     * @return the offset of the slice in the current buffer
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
     * Allocates the next slice after the full slice {@code slice}, whose level byte is at {@code upto}, and links
     * the full slice to it.
     *
     * @return the offset in the current buffer of the pool where writing continues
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

        // the last 3 bytes of the full slice move to the new slice, the forwarding address takes their place
        int past3Bytes = ((int) BitUtil.VH_LE_INT.get(slice, upto - 3)) & 0xFFFFFF;
        assert pool.buffer[newUpto + 3] == 0;
        BitUtil.VH_LE_INT.set(pool.buffer, newUpto, past3Bytes);
        BitUtil.VH_LE_INT.set(slice, upto - 3, offset);

        pool.buffer[pool.byteUpto - 1] = (byte) (16 | newLevel);

        return newUpto + 3;
    }
}
