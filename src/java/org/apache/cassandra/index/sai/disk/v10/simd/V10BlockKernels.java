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

/**
 * Monomorphic block-kernel SPI for SAI format JA SIMD-BP128 posting unpack operations.
 * Implementations include the pure-Java baseline and optional native Google Highway SIMD kernels.
 */
public interface V10BlockKernels
{
    int BP128_BLOCK_SIZE = 128;
    int BITSET_WINDOW_BITS = 1024;
    int BITSET_WINDOW_WORDS = BITSET_WINDOW_BITS / Long.SIZE;

    String name();

    boolean isNative();

    /**
     * Unpacks a 4-lane striped BP128 delta block from {@code src} into {@code out128}, adding
     * {@code baseDelta} to deltas 1..127 and applying the inclusive prefix sum from {@code firstRowId}.
     */
    void unpackBp128Delta(byte[] src, int srcOff, int bitWidth, int firstRowId, int baseDelta, int[] out128);

    /**
     * Unpacks a 4-lane striped BP128 delta block from a little-endian {@link ByteBuffer} into {@code out128}.
     */
    void unpackBp128DeltaDirect(ByteBuffer src, int srcOff, int bitWidth, int firstRowId, int baseDelta, int[] out128);

    /**
     * Unpacks 128 unsigned values from a 4-lane striped BP128 block and adds {@code baseVal} to each lane.
     */
    void unpackBp128(byte[] src, int srcOff, int bitWidth, int baseVal, int[] out128);

    /**
     * Unpacks 128 unsigned values from a 4-lane striped BP128 block in a {@link ByteBuffer} and adds {@code baseVal}.
     */
    void unpackBp128Direct(ByteBuffer src, int srcOff, int bitWidth, int baseVal, int[] out128);
}
