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

package org.apache.cassandra.index.sai.disk.v1;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.memory.BufferPools;

/**
 * Parser, validator, and flush/compaction policy resolver for the SAI {@code compression} index option.
 */
public final class IndexCompressionOptions
{
    public static final String OPTION = "compression";
    public static final int DEFAULT_CHUNK_LENGTH_IN_KB = 4;
    public static final int MAX_CHUNK_LENGTH_IN_KB = 32;
    public static final double DEFAULT_MIN_SAVING = 0.125;

    private static final String ENCRYPTING_MESSAGE = "The compression of an SAI index can't encrypt, as the index has keys that aren't compressed";

    private IndexCompressionOptions()
    {
    }

    /**
     * Parses and validates a JSON {@code compression} option value into {@link CompressionParams},
     * returning {@code null} when the option is absent or disables compression.
     */
    @Nullable
    public static CompressionParams parse(@Nullable String option)
    {
        if (option == null)
            return null;

        Map<String, String> tableOptions = parseJson(option);
        if (!tableOptions.isEmpty() && CompressionParams.isEnabled(tableOptions))
        {
            if (CompressionParams.isEncrypting(tableOptions))
                throw new InvalidRequestException(ENCRYPTING_MESSAGE);
            tableOptions.putIfAbsent(CompressionParams.CHUNK_LENGTH_IN_KB, Integer.toString(DEFAULT_CHUNK_LENGTH_IN_KB));
            tableOptions.putIfAbsent(CompressionParams.MIN_COMPRESS_RATIO, Double.toString(1.0 / (1.0 - DEFAULT_MIN_SAVING)));
        }

        CompressionParams params = CompressionParams.fromMap(tableOptions);
        if (!params.isEnabled())
            return null;
        if (params.getSstableCompressor().encryptionOnly() != null)
            throw new InvalidRequestException(ENCRYPTING_MESSAGE);
        if (params.chunkLength() > MAX_CHUNK_LENGTH_IN_KB * 1024)
            throw new InvalidRequestException(CompressionParams.CHUNK_LENGTH_IN_KB + " of an SAI index can't be greater than " + MAX_CHUNK_LENGTH_IN_KB);
        return params;
    }

    /**
     * Resolves the effective compressor for a flush or compaction segment, honoring {@code flush_compression}
     * and table compression overrides without throwing on flush or compaction threads.
     */
    @Nullable
    public static CompressionParams forOperation(@Nullable CompressionParams compression, String keyspace, boolean isFlush)
    {
        if (compression == null)
            return null;
        CompressionParams chosen = isFlush ? compression.forFlush(keyspace) : compression.forCompaction(keyspace);
        if (!chosen.isEnabled())
            return null;
        if (chosen.getSstableCompressor().encryptionOnly() != null)
            return compression;
        return chosen.withChunksOf(compression);
    }

    private static Map<String, String> parseJson(String option)
    {
        Map<String, String> result = new HashMap<>();
        try
        {
            Map<String, Object> json = JsonUtils.fromJsonMap(option);
            if (json != null && !json.containsValue(null))
            {
                for (Map.Entry<String, Object> entry : json.entrySet())
                    result.put(entry.getKey(), entry.getValue().toString());
                return result;
            }
        }
        catch (MarshalException e)
        {
            // treated the same as a null map
        }
        throw new InvalidRequestException("The option " + OPTION + " isn't a JSON object with values: " + option);
    }

    /**
     * Reusable key-only block compressor supporting both heap-capable (LZ4) and off-heap-only (Zstd)
     * compressors, checking the savings ratio before copying direct output.
     */
    public static final class BlockCompressor implements Closeable
    {
        private final CompressionParams compression;
        private final ICompressor compressor;
        private final boolean requiresOffHeap;
        private final int initialCapacity;
        private byte[] heapOut;
        private ByteBuffer inDirect;
        private ByteBuffer outDirect;

        public BlockCompressor(CompressionParams compression, int initialCapacity)
        {
            this.compression = compression;
            this.compressor = compression.getSstableCompressor();
            this.requiresOffHeap = !compressor.supports(BufferType.ON_HEAP);
            this.initialCapacity = Math.max(1, initialCapacity);
        }

        /**
         * Compresses {@code src[srcOff .. srcOff + srcLen)} and returns a flipped {@link ByteBuffer}
         * view of the compressed bytes when savings meet {@link CompressionParams#maxCompressedLength()},
         * or {@code null} when the block should be stored uncompressed.
         */
        @Nullable
        public ByteBuffer compress(byte[] src, int srcOff, int srcLen) throws IOException
        {
            if (srcLen <= 0)
                return null;

            int maxComp = compressor.initialCompressedBufferLength(srcLen);
            ByteBuffer outBuf;
            if (!requiresOffHeap)
            {
                if (heapOut == null || heapOut.length < maxComp)
                    heapOut = new byte[Math.max(maxComp, compressor.initialCompressedBufferLength(initialCapacity))];
                ByteBuffer inBuf = ByteBuffer.wrap(src, srcOff, srcLen);
                outBuf = ByteBuffer.wrap(heapOut, 0, maxComp);
                compressor.compress(inBuf, outBuf);
                outBuf.flip();
            }
            else
            {
                int inCap = Math.max(initialCapacity, srcLen);
                if (inDirect == null || inDirect.capacity() < srcLen)
                {
                    if (inDirect != null)
                        BufferPools.forChunkCache().put(inDirect);
                    inDirect = BufferPools.forChunkCache().getAtLeast(inCap, BufferType.OFF_HEAP);
                }
                if (outDirect == null || outDirect.capacity() < maxComp)
                {
                    if (outDirect != null)
                        BufferPools.forChunkCache().put(outDirect);
                    outDirect = BufferPools.forChunkCache().getAtLeast(Math.max(maxComp, compressor.initialCompressedBufferLength(initialCapacity)), BufferType.OFF_HEAP);
                }
                inDirect.clear();
                inDirect.put(src, srcOff, srcLen).flip();
                outDirect.clear().limit(maxComp);
                compressor.compress(inDirect, outDirect);
                outDirect.flip();
                outBuf = outDirect;
            }

            int compressedLen = outBuf.remaining();
            long scaledMax = (long) compression.maxCompressedLength() * srcLen / compression.chunkLength();
            return compressedLen > 0 && compressedLen <= Math.min(scaledMax, srcLen - 1L) ? outBuf : null;
        }

        @Override
        public void close()
        {
            if (inDirect != null)
            {
                BufferPools.forChunkCache().put(inDirect);
                inDirect = null;
            }
            if (outDirect != null)
            {
                BufferPools.forChunkCache().put(outDirect);
                outDirect = null;
            }
        }
    }
}
