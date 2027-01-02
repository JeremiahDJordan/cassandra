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

package org.apache.cassandra.index.sai.disk.v10.dict;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ref.SoftReference;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

import io.netty.util.concurrent.FastThreadLocal;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.io.tries.IncrementalTrieWriter;
import org.apache.cassandra.io.tries.SerializationNode;
import org.apache.cassandra.io.tries.TrieNode;
import org.apache.cassandra.io.tries.TrieSerializer;
import org.apache.cassandra.io.tries.Walker;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.LoadedPages;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.SizedInts;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.vint.VIntCoding;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.CompiledAutomaton;

/**
 * Page-aligned shortest-prefix separator upper trie for SAI format JA, delegating serialization
 * and page-aware layout to Cassandra's {@link IncrementalTrieWriter} and floor lookups to {@link Walker}.
 * <p>
 * Literal and non-aux numeric segments store only the leaf block's relative file offset ({@link SizedInts}).
 * Numeric segments with an auxiliary range pyramid also store the leaf block ordinal as an unsigned VInt
 * immediately following the relative offset.
 */
public final class V10UpperTrie
{
    private static final int MAX_WALK_DEPTH = 1024 + 64;
    /** How often a walk is done again after the load of missing pages. After that it waits for each page. */
    private static final int MAX_ROUNDS = 10;

    private V10UpperTrie()
    {
    }

    public static final class BlockLocation
    {
        public int blockIdx;
        public long relOffset;

        public void set(int blockIdx, long relOffset)
        {
            this.blockIdx = blockIdx;
            this.relOffset = relOffset;
        }
    }

    private static final class BlockPayload
    {
        final long relOffset;
        final int blockIdx;

        BlockPayload(long relOffset, int blockIdx)
        {
            this.relOffset = relOffset;
            this.blockIdx = blockIdx;
        }
    }

    private static final TrieSerializer<BlockPayload, DataOutputPlus> REL_OFFSET_SERIALIZER = new TrieSerializer<BlockPayload, DataOutputPlus>()
    {
        @Override
        public int sizeofNode(SerializationNode<BlockPayload> node, long nodePosition)
        {
            BlockPayload p = node.payload();
            return TrieNode.typeFor(node, nodePosition).sizeofNode(node)
                   + (p == null ? 0 : SizedInts.nonZeroSize(p.relOffset));
        }

        @Override
        public void write(DataOutputPlus dest, SerializationNode<BlockPayload> node, long nodePosition) throws IOException
        {
            TrieNode type = TrieNode.typeFor(node, nodePosition);
            BlockPayload p = node.payload();
            if (p != null)
            {
                int bits = SizedInts.nonZeroSize(p.relOffset);
                type.serialize(dest, node, bits, nodePosition);
                SizedInts.write(dest, p.relOffset, bits);
            }
            else
            {
                type.serialize(dest, node, 0, nodePosition);
            }
        }
    };

    private static final TrieSerializer<BlockPayload, DataOutputPlus> AUX_PAYLOAD_SERIALIZER = new TrieSerializer<BlockPayload, DataOutputPlus>()
    {
        @Override
        public int sizeofNode(SerializationNode<BlockPayload> node, long nodePosition)
        {
            BlockPayload p = node.payload();
            if (p == null)
                return TrieNode.typeFor(node, nodePosition).sizeofNode(node);
            return TrieNode.typeFor(node, nodePosition).sizeofNode(node)
                   + SizedInts.nonZeroSize(p.relOffset)
                   + VIntCoding.computeUnsignedVIntSize(p.blockIdx);
        }

        @Override
        public void write(DataOutputPlus dest, SerializationNode<BlockPayload> node, long nodePosition) throws IOException
        {
            TrieNode type = TrieNode.typeFor(node, nodePosition);
            BlockPayload p = node.payload();
            if (p != null)
            {
                int bits = SizedInts.nonZeroSize(p.relOffset);
                type.serialize(dest, node, bits, nodePosition);
                SizedInts.write(dest, p.relOffset, bits);
                VIntCoding.writeUnsignedVInt32(p.blockIdx, dest);
            }
            else
            {
                type.serialize(dest, node, 0, nodePosition);
            }
        }
    };

    /**
     * Writes the page-aligned shortest-prefix separator trie into a standalone Lucene {@link IndexOutput}
     * and returns the root file offset.
     */
    public static long write(IndexOutput output,
                             List<byte[]> separators,
                             long[] blockStarts,
                             int numBlocks) throws IOException
    {
        return write(new V10PageCursor.PageAwareOutput(output), separators, blockStarts, numBlocks, false);
    }

    /**
     * Writes the page-aligned shortest-prefix separator trie into {@code out} and returns the root file offset.
     */
    public static long write(DataOutputPlus out,
                             List<byte[]> separators,
                             long[] blockStartRelOffsets,
                             int numBlocks,
                             boolean includeBlockIdx) throws IOException
    {
        TrieSerializer<BlockPayload, DataOutputPlus> serializer = includeBlockIdx ? AUX_PAYLOAD_SERIALIZER : REL_OFFSET_SERIALIZER;
        try (IncrementalTrieWriter<BlockPayload> writer = IncrementalTrieWriter.open(serializer, out, ByteComparable.Version.OSS50))
        {
            for (int i = 0; i < numBlocks; i++)
                writer.add(ByteComparable.preencoded(ByteComparable.Version.OSS50, separators.get(i)),
                           new BlockPayload(blockStartRelOffsets[i], i));
            return writer.complete();
        }
    }

    private static final int NODE_TYPE_MASK = 0xF0;
    private static final int SINGLE_NOPAYLOAD_4_TYPE = 0x10;
    private static final long FOUR_UNARY_DELTA2_HDRS = 0x1200_1200_1200_1200L;

    /**
     * Finds the greatest leaf separator {@code <= key[off .. off + len)} and populates {@code out}, without allocations
     * on the caller's {@link V10PageCursor}.
     * Specializes contiguous 2-byte {@code SingleNoPayload4} unary runs (header {@code 0x12}, backward delta -2)
     * 4 bytes at a time within the current page and returns immediately at {@code PayloadOnly} leaf nodes.
     */
    public static void floor(V10PageCursor cursor,
                             long trieRoot,
                             boolean includeBlockIdx,
                             byte[] key,
                             int off,
                             int len,
                             BlockLocation out) throws IOException
    {
        String filePath = cursor.filePath();
        long pos = trieRoot;
        long lesserNode = TrieNode.NONE;
        long prefixNodePos = TrieNode.NONE;

        int p = cursor.contiguousOffset(pos, 1);
        ByteBuffer buf = cursor.currentBuffer();
        long bufStart = pos - p;
        int bufLimit = buf.limit();
        long bufEnd = bufStart + bufLimit;
        boolean bigEndian = buf.order() == ByteOrder.BIG_ENDIAN;

        int i = off;
        int end = off + len;
        while (i < end)
        {
            if (bigEndian
                && i + 4 <= end
                && p >= 8
                && (pos & PageChecksums.PAGE_MASK) >= 8L
                && p + 2 <= bufLimit)
            {
                long word = buf.getLong(p - 6);
                long expected = FOUR_UNARY_DELTA2_HDRS
                                | ((long) (key[i + 3] & 0xFF) << 48)
                                | ((long) (key[i + 2] & 0xFF) << 32)
                                | ((long) (key[i + 1] & 0xFF) << 16)
                                | (key[i] & 0xFFL);
                if (word == expected)
                {
                    pos -= 8L;
                    p -= 8;
                    i += 4;
                    continue;
                }
            }

            int header = buf.get(p) & 0xFF;
            int typeNibble = header & NODE_TYPE_MASK;
            if (typeNibble == 0)
            {
                int flags = header & 0x0F;
                if (flags != 0)
                {
                    readPayloadAt(buf, p + 1, flags, pos, includeBlockIdx, filePath, out);
                    return;
                }
                resolveFloorTarget(cursor, buf, bufStart, bufEnd, lesserNode, prefixNodePos, includeBlockIdx, filePath, out);
                return;
            }
            if (typeNibble == SINGLE_NOPAYLOAD_4_TYPE)
            {
                if (p + 1 >= bufLimit)
                    throw new CorruptIndexException("Truncated upper trie node at " + pos, filePath);
                int c = buf.get(p + 1) & 0xFF;
                int b = key[i] & 0xFF;
                long childPos = pos - (header & 0x0F);
                if (childPos < 0L || childPos >= pos)
                    throw new CorruptIndexException("Invalid upper trie child pointer " + childPos + " from " + pos, filePath);
                if (b == c)
                {
                    pos = childPos;
                    if (pos < bufStart || pos >= bufEnd)
                    {
                        p = cursor.contiguousOffset(pos, 1);
                        buf = cursor.currentBuffer();
                        bufStart = pos - p;
                        bufLimit = buf.limit();
                        bufEnd = bufStart + bufLimit;
                        bigEndian = buf.order() == ByteOrder.BIG_ENDIAN;
                    }
                    else
                    {
                        p = (int) (pos - bufStart);
                    }
                    i++;
                    continue;
                }
                if (b > c)
                    lesserNode = childPos;
                resolveFloorTarget(cursor, buf, bufStart, bufEnd, lesserNode, prefixNodePos, includeBlockIdx, filePath, out);
                return;
            }

            TrieNode node = TrieNode.at(buf, p);
            if (node.payloadFlags(buf, p) != 0)
            {
                prefixNodePos = pos;
                lesserNode = TrieNode.NONE;
            }
            int b = key[i] & 0xFF;
            int s = node.search(buf, p, b);
            long lt = node.lesserTransition(buf, p, pos, s, TrieNode.NONE);
            if (lt != TrieNode.NONE)
            {
                if (lt < 0L || lt >= pos)
                    throw new CorruptIndexException("Invalid upper trie child pointer " + lt + " from " + pos, filePath);
                lesserNode = lt;
            }
            if (s < 0)
            {
                resolveFloorTarget(cursor, buf, bufStart, bufEnd, lesserNode, prefixNodePos, includeBlockIdx, filePath, out);
                return;
            }
            long nextPos = node.transition(buf, p, pos, s);
            if (nextPos < 0L || nextPos >= pos)
                throw new CorruptIndexException("Invalid upper trie child pointer " + nextPos + " from " + pos, filePath);
            pos = nextPos;
            if (pos < bufStart || pos >= bufEnd)
            {
                p = cursor.contiguousOffset(pos, 1);
                buf = cursor.currentBuffer();
                bufStart = pos - p;
                bufLimit = buf.limit();
                bufEnd = bufStart + bufLimit;
                bigEndian = buf.order() == ByteOrder.BIG_ENDIAN;
            }
            else
            {
                p = (int) (pos - bufStart);
            }
            i++;
        }

        int header = buf.get(p) & 0xFF;
        if ((header & NODE_TYPE_MASK) == 0)
        {
            int flags = header & 0x0F;
            if (flags != 0)
            {
                readPayloadAt(buf, p + 1, flags, pos, includeBlockIdx, filePath, out);
                return;
            }
        }
        else
        {
            TrieNode node = TrieNode.at(buf, p);
            int flags = node.payloadFlags(buf, p);
            if (flags != 0)
            {
                readPayloadAt(buf, node.payloadPosition(buf, p), flags, pos, includeBlockIdx, filePath, out);
                return;
            }
        }
        resolveFloorTarget(cursor, buf, bufStart, bufEnd, lesserNode, prefixNodePos, includeBlockIdx, filePath, out);
    }

    private static void resolveFloorTarget(V10PageCursor cursor,
                                           ByteBuffer buf,
                                           long bufStart,
                                           long bufEnd,
                                           long lesserNode,
                                           long prefixNodePos,
                                           boolean includeBlockIdx,
                                           String filePath,
                                           BlockLocation out) throws IOException
    {
        if (lesserNode != TrieNode.NONE)
        {
            long pos = lesserNode;
            while (true)
            {
                int p;
                if (pos < bufStart || pos >= bufEnd)
                {
                    p = cursor.contiguousOffset(pos, 1);
                    buf = cursor.currentBuffer();
                    bufStart = pos - p;
                    bufEnd = bufStart + buf.limit();
                }
                else
                {
                    p = (int) (pos - bufStart);
                }
                int header = buf.get(p) & 0xFF;
                if ((header & NODE_TYPE_MASK) == 0)
                {
                    readPayloadAt(buf, p + 1, header & 0x0F, pos, includeBlockIdx, filePath, out);
                    return;
                }
                TrieNode node = TrieNode.at(buf, p);
                long last = node.lastTransition(buf, p, pos);
                if (last == TrieNode.NONE)
                {
                    readPayloadAt(buf, node.payloadPosition(buf, p), node.payloadFlags(buf, p), pos, includeBlockIdx, filePath, out);
                    return;
                }
                if (last < 0L || last >= pos)
                    throw new CorruptIndexException("Invalid upper trie child pointer " + last + " from " + pos, filePath);
                pos = last;
            }
        }
        if (prefixNodePos == TrieNode.NONE)
            throw new CorruptIndexException("Upper trie floor walk reached node without predecessor payload", filePath);
        int p;
        if (prefixNodePos < bufStart || prefixNodePos >= bufEnd)
        {
            p = cursor.contiguousOffset(prefixNodePos, 1);
            buf = cursor.currentBuffer();
        }
        else
        {
            p = (int) (prefixNodePos - bufStart);
        }
        TrieNode node = TrieNode.at(buf, p);
        readPayloadAt(buf, node.payloadPosition(buf, p), node.payloadFlags(buf, p), prefixNodePos, includeBlockIdx, filePath, out);
    }

    private static void readPayloadAt(ByteBuffer buf,
                                      int pPos,
                                      int flags,
                                      long nodePos,
                                      boolean includeBlockIdx,
                                      String filePath,
                                      BlockLocation out) throws CorruptIndexException
    {
        if (flags <= 0 || flags > Long.BYTES)
            throw new CorruptIndexException("Invalid upper trie payload flags " + flags, filePath);
        if (pPos < 0 || pPos + flags > buf.limit())
            throw new CorruptIndexException("Truncated upper trie payload at " + nodePos, filePath);
        long relOffset = SizedInts.read(buf, pPos, flags);
        int blockIdx = 0;
        if (includeBlockIdx)
            blockIdx = V10PageCursor.readVInt(buf, pPos + flags, buf.limit(), filePath);
        out.set(blockIdx, relOffset);
    }

    /**
     * Samples up to {@code maxSamples} distinct leaf block relative offsets by descending the upper trie
     * along evenly spaced child-index quantiles, writing them in ascending order into {@code outOffsets}
     * and returning the number of offsets written.
     */
    static int sampleLeafBlocks(V10PageCursor cursor,
                                long trieRoot,
                                long lastBlockRel,
                                long blocksSpan,
                                boolean includeBlockIdx,
                                int maxSamples,
                                long[] outOffsets,
                                @Nullable QueryContext context) throws IOException
    {
        if (maxSamples <= 0)
            return 0;
        String filePath = cursor.filePath();
        int count = 0;
        for (int s = 0; s < maxSamples; s++)
        {
            double q = (s + 0.5) / maxSamples;
            long rel = sampleLeafAtQuantile(cursor, trieRoot, blocksSpan, includeBlockIdx, q, filePath, context);
            if (!containsOffset(outOffsets, count, rel))
                outOffsets[count++] = rel;
        }
        if (count < 2 && maxSamples >= 2)
        {
            if (count < maxSamples && !containsOffset(outOffsets, count, 0L))
                outOffsets[count++] = 0L;
            if (count < maxSamples && !containsOffset(outOffsets, count, lastBlockRel))
                outOffsets[count++] = lastBlockRel;
        }
        Arrays.sort(outOffsets, 0, count);
        return count;
    }

    private static boolean containsOffset(long[] offsets, int count, long target)
    {
        for (int i = 0; i < count; i++)
        {
            if (offsets[i] == target)
                return true;
        }
        return false;
    }

    private static long sampleLeafAtQuantile(V10PageCursor cursor,
                                             long trieRoot,
                                             long blocksSpan,
                                             boolean includeBlockIdx,
                                             double q,
                                             String filePath,
                                             @Nullable QueryContext context) throws IOException
    {
        long pos = trieRoot;
        int steps = 0;
        while (true)
        {
            if (context != null)
                context.checkpointPeriodically(++steps);
            int p = cursor.contiguousOffset(pos, 1);
            ByteBuffer buf = cursor.currentBuffer();
            int header = buf.get(p) & 0xFF;
            int typeNibble = header & NODE_TYPE_MASK;
            if (typeNibble == 0)
            {
                return readRelOffsetAt(buf, p + 1, header & 0x0F, pos, blocksSpan, includeBlockIdx, filePath);
            }
            if (typeNibble == SINGLE_NOPAYLOAD_4_TYPE)
            {
                long childPos = pos - (header & 0x0F);
                if (childPos < 0L || childPos >= pos)
                    throw new CorruptIndexException("Invalid upper trie child pointer " + childPos + " from " + pos, filePath);
                pos = childPos;
                continue;
            }
            TrieNode node = TrieNode.at(buf, p);
            int range = node.transitionRange(buf, p);
            int childCount = 0;
            for (int i = 0; i < range; i++)
            {
                if (node.transition(buf, p, pos, i) != TrieNode.NONE)
                    childCount++;
            }
            if (childCount == 0)
            {
                return readRelOffsetAt(buf, node.payloadPosition(buf, p), node.payloadFlags(buf, p),
                                       pos, blocksSpan, includeBlockIdx, filePath);
            }
            int chosen = childCount == 1 ? 0 : Math.min(childCount - 1, (int) (q * childCount));
            if (childCount > 1)
                q = q * childCount - chosen;
            long nextPos = TrieNode.NONE;
            int seen = 0;
            for (int i = 0; i < range; i++)
            {
                long ch = node.transition(buf, p, pos, i);
                if (ch != TrieNode.NONE)
                {
                    if (seen == chosen)
                    {
                        nextPos = ch;
                        break;
                    }
                    seen++;
                }
            }
            if (nextPos < 0L || nextPos >= pos)
                throw new CorruptIndexException("Invalid upper trie child pointer " + nextPos + " from " + pos, filePath);
            pos = nextPos;
        }
    }

    private static long readRelOffsetAt(ByteBuffer buf,
                                        int pPos,
                                        int flags,
                                        long nodePos,
                                        long blocksSpan,
                                        boolean includeBlockIdx,
                                        String filePath) throws CorruptIndexException
    {
        if (flags <= 0 || flags > Long.BYTES)
            throw new CorruptIndexException("Invalid upper trie payload flags " + flags, filePath);
        if (pPos < 0 || pPos + flags > buf.limit())
            throw new CorruptIndexException("Truncated upper trie payload at " + nodePos, filePath);
        long relOffset = SizedInts.read(buf, pPos, flags);
        if (includeBlockIdx)
            V10PageCursor.readVInt(buf, pPos + flags, buf.limit(), filePath);
        if (relOffset < 0L || relOffset >= blocksSpan)
            throw new CorruptIndexException("Invalid upper trie block relOffset " + relOffset, filePath);
        return relOffset;
    }

    /**
     * Reusable primitive collector for sorted leaf block offsets returned by {@link #collectAutomatonBlocks}.
     */
    public static final class BlockOffsetCollector
    {
        /** After so many offsets, blocks up to {@link #endRel} are read sequentially. */
        private static final int MAX_OFFSETS = 1 << 14;

        public long[] offsets = new long[64];
        public int count = 0;
        public long startRel;
        public long endRel;
        public boolean fallbackSequential;

        // Reusable DFS frame stacks for direct trie traversal
        int[] frameBytes = new int[512];
        long[] frameChildren = new long[512];
        int[] stackState = new int[64];
        int[] stackDepth = new int[64];
        byte[] stackBounds = new byte[64];
        int[] stackFrameBase = new int[64];
        int[] stackChildCount = new int[64];
        int[] stackChildIdx = new int[64];
        byte[] stackPhase = new byte[64];

        public void reset()
        {
            count = 0;
            fallbackSequential = false;
        }

        public void add(long relOffset)
        {
            if (count == offsets.length)
                offsets = Arrays.copyOf(offsets, offsets.length * 2);
            offsets[count++] = relOffset;
        }

        void ensureFrameCapacity(int needed)
        {
            if (frameBytes.length < needed)
            {
                int next = Math.max(needed, frameBytes.length * 2);
                frameBytes = Arrays.copyOf(frameBytes, next);
                frameChildren = Arrays.copyOf(frameChildren, next);
            }
        }

        void ensureStackCapacity(int needed)
        {
            if (stackState.length < needed)
            {
                int next = Math.max(needed, stackState.length * 2);
                stackState = Arrays.copyOf(stackState, next);
                stackDepth = Arrays.copyOf(stackDepth, next);
                stackBounds = Arrays.copyOf(stackBounds, next);
                stackFrameBase = Arrays.copyOf(stackFrameBase, next);
                stackChildCount = Arrays.copyOf(stackChildCount, next);
                stackChildIdx = Arrays.copyOf(stackChildIdx, next);
                stackPhase = Arrays.copyOf(stackPhase, next);
            }
        }

        void trimIfOversized(int maxRetainedBytes)
        {
            if ((long) offsets.length * Long.BYTES > maxRetainedBytes)
                offsets = new long[64];
            if ((long) frameChildren.length * (Long.BYTES + Integer.BYTES) > maxRetainedBytes)
            {
                frameBytes = new int[512];
                frameChildren = new long[512];
            }
            if ((long) stackState.length * (Integer.BYTES * 5L + Byte.BYTES * 2L) > maxRetainedBytes)
            {
                stackState = new int[64];
                stackDepth = new int[64];
                stackBounds = new byte[64];
                stackFrameBase = new int[64];
                stackChildCount = new int[64];
                stackChildIdx = new int[64];
                stackPhase = new byte[64];
            }
        }
    }

    /**
     * Precomputed 256-bit live transition masks for a {@link ByteRunAutomaton}, cached per thread
     * by {@link CompiledAutomaton} identity so multi-segment queries pay construction once.
     */
    public static final class DfaLiveTable
    {
        private static final int MAX_CACHED_STATES = 16_384;
        private static final int CACHE_CAPACITY = 2;

        private static final FastThreadLocal<DfaCache> THREAD_CACHE = new FastThreadLocal<DfaCache>()
        {
            @Override
            protected DfaCache initialValue()
            {
                return new DfaCache();
            }
        };

        private static final class DfaCache
        {
            @SuppressWarnings("unchecked")
            final WeakReference<CompiledAutomaton>[] keys = new WeakReference[CACHE_CAPACITY];
            @SuppressWarnings("unchecked")
            final SoftReference<DfaLiveTable>[] tables = new SoftReference[CACHE_CAPACITY];
            int lastHit = 0;

            @Nullable
            DfaLiveTable get(CompiledAutomaton compiled)
            {
                DfaLiveTable found = null;
                for (int i = 0; i < CACHE_CAPACITY; i++)
                {
                    WeakReference<CompiledAutomaton> keyRef = keys[i];
                    if (keyRef == null)
                        continue;
                    CompiledAutomaton key = keyRef.get();
                    SoftReference<DfaLiveTable> tableRef = tables[i];
                    DfaLiveTable table = tableRef == null ? null : tableRef.get();
                    if (key == null || table == null)
                    {
                        keys[i] = null;
                        tables[i] = null;
                        continue;
                    }
                    if (key == compiled)
                    {
                        lastHit = i;
                        found = table;
                    }
                }
                return found;
            }

            void put(CompiledAutomaton compiled, DfaLiveTable table)
            {
                int slot = -1;
                for (int i = 0; i < CACHE_CAPACITY; i++)
                {
                    WeakReference<CompiledAutomaton> keyRef = keys[i];
                    SoftReference<DfaLiveTable> tableRef = tables[i];
                    if (keyRef == null || keyRef.get() == null || tableRef == null || tableRef.get() == null)
                    {
                        keys[i] = null;
                        tables[i] = null;
                        if (slot < 0)
                            slot = i;
                    }
                }
                if (slot < 0)
                    slot = lastHit ^ 1;
                keys[slot] = new WeakReference<>(compiled);
                tables[slot] = new SoftReference<>(table);
                lastHit = slot;
            }
        }

        private static final int MAX_ASCII_TABLE_STATES = 2048;
        private static final byte NEXT_LIVE_NON_ASCII = -2;
        // Valid UTF-8 multibyte lead bytes 0xC2..0xF4 in liveBits word 3 (bytes 0xC0..0xFF).
        private static final long UTF8_LEAD_LIVE_MASK = (-1L << 2) & (-1L >>> 11);

        final ByteRunAutomaton dfa;
        final boolean[] accept;
        @Nullable
        final boolean[] accept1;
        final boolean[] live;
        final long[] liveBits;
        final boolean allBytesLive;
        @Nullable
        final short[] asciiTrans;
        @Nullable
        final short[] asciiAbsorb;
        @Nullable
        final byte[] asciiNextLive;

        /**
         * Builds a live transition table for {@code dfa}, or returns {@code null} when the automaton exceeds
         * the state limit.
         */
        @Nullable
        public static DfaLiveTable forAutomaton(ByteRunAutomaton dfa)
        {
            int n = dfa.getSize();
            return n <= 0 || n > MAX_CACHED_STATES ? null : new DfaLiveTable(dfa, true);
        }

        @Nullable
        static DfaLiveTable forAutomaton(CompiledAutomaton compiled)
        {
            if (compiled.type != CompiledAutomaton.AUTOMATON_TYPE.NORMAL || compiled.runAutomaton == null)
                return null;
            int n = compiled.runAutomaton.getSize();
            if (n <= 0 || n > MAX_CACHED_STATES)
                return null;
            DfaCache cache = THREAD_CACHE.get();
            DfaLiveTable cached = cache.get(compiled);
            if (cached != null)
                return cached;
            DfaLiveTable created = new DfaLiveTable(compiled.runAutomaton, false);
            cache.put(compiled, created);
            return created;
        }

        private DfaLiveTable(ByteRunAutomaton dfa, boolean buildAsciiAbsorb)
        {
            this.dfa = dfa;
            int n = dfa.getSize();
            this.accept = new boolean[n];
            this.accept1 = buildAsciiAbsorb ? new boolean[n + 1] : null;
            this.live = new boolean[n];
            this.liveBits = new long[n << 2];

            int[] points = dfa.getCharIntervals();
            int numPts = points.length;
            int[] revCounts = new int[n];
            int totalEdges = 0;
            for (int s = 0; s < n; s++)
            {
                for (int j = 0; j < numPts; j++)
                {
                    int p = points[j];
                    if (p > 255)
                        break;
                    int dest = dfa.step(s, p);
                    if (dest >= 0)
                    {
                        revCounts[dest]++;
                        totalEdges++;
                    }
                }
            }
            // Flat CSR reverse-adjacency arrays avoid per-state int[] allocations on cold builds.
            int[] revOffsets = new int[n + 1];
            int[] revWritePos = new int[n];
            int sum = 0;
            for (int s = 0; s < n; s++)
            {
                revOffsets[s] = sum;
                revWritePos[s] = sum;
                sum += revCounts[s];
            }
            revOffsets[n] = sum;
            int[] revEdges = new int[totalEdges];
            for (int s = 0; s < n; s++)
            {
                for (int j = 0; j < numPts; j++)
                {
                    int p = points[j];
                    if (p > 255)
                        break;
                    int dest = dfa.step(s, p);
                    if (dest >= 0)
                        revEdges[revWritePos[dest]++] = s;
                }
            }

            int[] queue = new int[n];
            int head = 0;
            int tail = 0;
            for (int s = 0; s < n; s++)
            {
                if (dfa.isAccept(s))
                {
                    accept[s] = true;
                    if (accept1 != null)
                        accept1[s + 1] = true;
                    live[s] = true;
                    queue[tail++] = s;
                }
            }
            while (head < tail)
            {
                int cur = queue[head++];
                int start = revOffsets[cur];
                int end = revOffsets[cur + 1];
                for (int i = start; i < end; i++)
                {
                    int p = revEdges[i];
                    if (!live[p])
                    {
                        live[p] = true;
                        queue[tail++] = p;
                    }
                }
            }

            short[] ascii = n <= MAX_ASCII_TABLE_STATES ? new short[n << 7] : null;
            short[] absorb = (buildAsciiAbsorb && n <= MAX_ASCII_TABLE_STATES) ? new short[(n + 1) << 7] : null;
            byte[] nextLive = n <= MAX_ASCII_TABLE_STATES ? new byte[n << 7] : null;
            if (ascii != null)
            {
                Arrays.fill(ascii, (short) -1);
                Arrays.fill(nextLive, (byte) -1);
            }

            for (int s = 0; s < n; s++)
            {
                if (!live[s])
                    continue;
                int base = s << 2;
                int aBase = s << 7;
                int absBase = (s + 1) << 7;
                for (int j = 0; j < numPts; j++)
                {
                    int pLo = points[j];
                    if (pLo > 255)
                        break;
                    int dest = dfa.step(s, pLo);
                    if (dest < 0 || !live[dest])
                        continue;
                    int pHi = (j + 1 < numPts) ? Math.min(points[j + 1] - 1, 255) : 255;
                    int wLo = pLo >>> 6;
                    int wHi = pHi >>> 6;
                    if (wLo == wHi)
                    {
                        liveBits[base + wLo] |= (-1L << (pLo & 63)) & (-1L >>> (63 - (pHi & 63)));
                    }
                    else
                    {
                        liveBits[base + wLo] |= (-1L << (pLo & 63));
                        for (int w = wLo + 1; w < wHi; w++)
                            liveBits[base + w] = -1L;
                        liveBits[base + wHi] |= (-1L >>> (63 - (pHi & 63)));
                    }
                    if (ascii != null && pLo < 128)
                    {
                        int aEnd = Math.min(pHi, 127);
                        short dShort = (short) dest;
                        short dAbs = (short) (dest + 1);
                        for (int b = pLo; b <= aEnd; b++)
                        {
                            ascii[aBase | b] = dShort;
                            if (absorb != null)
                                absorb[absBase | b] = dAbs;
                        }
                    }
                }
                if (nextLive != null)
                {
                    int nonAscii = nextLiveByteAfter(s, 127);
                    byte curNext = nonAscii >= 0 ? NEXT_LIVE_NON_ASCII : (byte) -1;
                    for (int b = 127; b >= 0; b--)
                    {
                        nextLive[aBase | b] = curNext;
                        if (ascii[aBase | b] >= 0)
                            curNext = (byte) b;
                    }
                }
            }
            this.asciiTrans = ascii;
            this.asciiAbsorb = absorb;
            this.asciiNextLive = nextLive;
            this.allBytesLive = computeAllBytesLive();
        }

        private boolean computeAllBytesLive()
        {
            if (!isStartLive())
                return false;
            for (int s = 0; s < live.length; s++)
            {
                int base = s << 2;
                // continuation bytes are only live within a character
                if (!live[s] || liveBits[base + 2] != 0L)
                    continue;
                if (liveBits[base] != -1L || liveBits[base + 1] != -1L || (liveBits[base + 3] & UTF8_LEAD_LIVE_MASK) != UTF8_LEAD_LIVE_MASK)
                    return false;
            }
            return true;
        }

        /**
         * @return whether any character can always follow, as in a pattern that begins with '%', so that the upper trie
         * can't leave out a block. Of the longer characters it only looks at the first byte, so a pattern without some of
         * them can count as well. Then the blocks are read in turn, which only takes longer.
         */
        boolean isAllBytesLive()
        {
            return allBytesLive;
        }

        public boolean isStartLive()
        {
            return live.length > 0 && live[0];
        }

        int stepLive(int state, int b)
        {
            if (asciiTrans != null && b < 128)
                return asciiTrans[(state << 7) | b];
            if ((liveBits[(state << 2) | (b >>> 6)] & (1L << (b & 63))) == 0L)
                return -1;
            return dfa.step(state, b);
        }

        int stepLive1(int state1, int b)
        {
            if (state1 == 0)
                return 0;
            if (asciiAbsorb != null && b < 128)
                return asciiAbsorb[(state1 << 7) | b];
            int s = state1 - 1;
            if ((liveBits[(s << 2) | (b >>> 6)] & (1L << (b & 63))) == 0L)
                return 0;
            int dest = dfa.step(s, b);
            return dest >= 0 ? dest + 1 : 0;
        }

        boolean hasLiveByte(int state, int lo, int hi)
        {
            if (lo > hi)
                return false;
            if (asciiNextLive != null && lo > 0 && lo <= 128)
            {
                byte v = asciiNextLive[(state << 7) | (lo - 1)];
                if (v != NEXT_LIVE_NON_ASCII)
                    return v >= 0 && v <= hi;
            }
            int base = state << 2;
            int wLo = lo >>> 6;
            int wHi = hi >>> 6;
            if (wLo == wHi)
            {
                long mask = (-1L << (lo & 63)) & (-1L >>> (63 - (hi & 63)));
                return (liveBits[base + wLo] & mask) != 0L;
            }
            if ((liveBits[base + wLo] & (-1L << (lo & 63))) != 0L)
                return true;
            for (int w = wLo + 1; w < wHi; w++)
            {
                if (liveBits[base + w] != 0L)
                    return true;
            }
            return (liveBits[base + wHi] & (-1L >>> (63 - (hi & 63)))) != 0L;
        }

        int nextLiveByteAfterFast(int state, int b)
        {
            if (asciiNextLive != null && b < 128)
            {
                byte v = asciiNextLive[(state << 7) | b];
                if (v != NEXT_LIVE_NON_ASCII)
                    return v;
            }
            return nextLiveByteAfter(state, b);
        }

        int nextLiveByteAfter(int state, int b)
        {
            int start = b + 1;
            if (start > 255)
                return -1;
            int base = state << 2;
            int w = start >>> 6;
            long word = liveBits[base + w] & (-1L << (start & 63));
            if (word != 0L)
                return (w << 6) + Long.numberOfTrailingZeros(word);
            for (w = w + 1; w < 4; w++)
            {
                word = liveBits[base + w];
                if (word != 0L)
                    return (w << 6) + Long.numberOfTrailingZeros(word);
            }
            return -1;
        }
    }

    /**
     * Walks the upper separator trie guided directly by {@code table}, pruning dead subtrees at the
     * trie node level and collecting every leaf block relative offset in {@code [lower, upper]}
     * that can contain an accepted term in ascending offset order. Also writes the resolved
     * {@code startRel} and {@code endRel} boundary offsets into {@code out.startRel} and {@code out.endRel}.
     *
     * @param isBounded whether to stop after {@link BlockOffsetCollector#MAX_OFFSETS} offsets and set
     *                  {@code out.fallbackSequential} for a caller that reads the blocks after them one by one
     */
    static void collectAutomatonBlocks(FileHandle termsFile,
                                       long trieRoot,
                                       long lastBlockRel,
                                       long blocksSpan,
                                       @Nullable byte[] lower,
                                       @Nullable byte[] upper,
                                       DfaLiveTable table,
                                       @Nullable QueryContext context,
                                       boolean isBounded,
                                       BlockOffsetCollector out) throws IOException
    {
        out.reset();
        if (!table.isStartLive())
            return;
        // the walk leaves out what is below a missing page, and is done again after the load of these pages
        boolean loadsAhead = context != null && termsFile.rebuffererFactory().usesChunkCache();
        for (int round = 0; ; round++)
        {
            List<LoadedPages.NotLoadedException> missing = new ArrayList<>(0);
            Rebufferer source = loadsAhead && round < MAX_ROUNDS ? new LoadedPages(termsFile)
                                                                 : termsFile.instantiateRebufferer(null, ReadPattern.RANDOM);
            try (AutomatonWalker walker = new AutomatonWalker(source, trieRoot, lastBlockRel, blocksSpan,
                                                              lower, upper, table, context, isBounded, out, termsFile.path(), missing))
            {
                walker.collect();
            }
            catch (LoadedPages.NotLoadedException e)
            {
                missing.add(e);
            }
            if (missing.isEmpty())
                return;
            loadPages(missing, context);
            out.reset();
        }
    }

    /**
     * Loads as many of the pages as the query may load at once, and at least one.
     */
    private static void loadPages(List<LoadedPages.NotLoadedException> missing, QueryContext context)
    {
        try (Prefetches prefetches = context.prefetches().part())
        {
            int asked = 0;
            while (asked < missing.size() && missing.get(asked).ask(prefetches))
                asked++;
            prefetches.start();
            for (int i = 0; i < Math.max(1, asked); i++)
            {
                context.checkpoint();
                missing.get(i).load();
            }
        }
    }

    private static final class AutomatonWalker extends Walker<AutomatonWalker>
    {
        private final long lastBlockRel;
        private final long blocksSpan;
        @Nullable
        private final byte[] lower;
        @Nullable
        private final byte[] upper;
        private final DfaLiveTable table;
        @Nullable
        private final QueryContext context;
        private final boolean isBounded;
        private final BlockOffsetCollector out;
        private final String filePath;
        // the results are incomplete if there are any
        private final List<LoadedPages.NotLoadedException> missing;

        private long minRel;
        private long maxRel;
        private long lastEmitted = -1L;
        private boolean stopped = false;
        private int visitedNodes;
        // whether the last leaf below the child that the walk comes back from is among the results, or before them
        private boolean lastChildMaxEmitted;

        AutomatonWalker(Rebufferer source,
                        long root,
                        long lastBlockRel,
                        long blocksSpan,
                        @Nullable byte[] lower,
                        @Nullable byte[] upper,
                        DfaLiveTable table,
                        @Nullable QueryContext context,
                        boolean isBounded,
                        BlockOffsetCollector out,
                        String filePath,
                        List<LoadedPages.NotLoadedException> missing)
        {
            super(source, root, ByteComparable.Version.OSS50);
            this.lastBlockRel = lastBlockRel;
            this.blocksSpan = blocksSpan;
            this.lower = lower;
            this.upper = upper;
            this.table = table;
            this.context = context;
            this.isBounded = isBounded;
            this.out = out;
            this.filePath = filePath;
            this.missing = missing;
        }

        void collect() throws CorruptIndexException
        {
            try
            {
                this.minRel = lower == null ? 0L : floorRel(lower);
            }
            catch (LoadedPages.NotLoadedException e)
            {
                addMissing(e);
            }
            this.maxRel = upper == null ? lastBlockRel : floorRel(upper);
            if (!missing.isEmpty())
                return;
            out.startRel = minRel;
            out.endRel = maxRel;
            if (minRel > maxRel)
                return;
            if (minRel == maxRel)
            {
                out.add(minRel);
                return;
            }
            walkIterative();
        }

        private long floorRel(byte[] key) throws CorruptIndexException
        {
            long lesserNode = NONE;
            long prefixNodePos = NONE;
            go(root);

            for (int i = 0, len = key.length; i < len; i++)
            {
                if (hasPayload())
                {
                    prefixNodePos = position;
                    lesserNode = NONE;
                }
                int b = key[i] & 0xFF;
                int s = search(b);
                long lt = lesserTransition(s, NONE);
                if (lt != NONE)
                {
                    if (lt < 0L || lt >= position)
                        throw new CorruptIndexException("Invalid upper trie child pointer " + lt + " from " + position, filePath);
                    lesserNode = lt;
                }
                if (s < 0)
                    return resolveFloorRel(lesserNode, prefixNodePos);
                long next = transition(s);
                if (next < 0L || next >= position)
                    throw new CorruptIndexException("Invalid upper trie child pointer " + next + " from " + position, filePath);
                go(next);
            }

            if (hasPayload())
                return readCurrentRelOffset();
            return resolveFloorRel(lesserNode, prefixNodePos);
        }

        private long resolveFloorRel(long lesserNode, long prefixNodePos) throws CorruptIndexException
        {
            if (lesserNode != NONE)
            {
                go(lesserNode);
                while (true)
                {
                    long cur = position;
                    long last = lastTransition();
                    if (last == NONE)
                        return readCurrentRelOffset();
                    if (last < 0L || last >= cur)
                        throw new CorruptIndexException("Invalid upper trie child pointer " + last + " from " + cur, filePath);
                    go(last);
                }
            }
            if (prefixNodePos == NONE)
                throw new CorruptIndexException("Upper trie floor walk reached node without predecessor payload", filePath);
            go(prefixNodePos);
            return readCurrentRelOffset();
        }

        private void walkIterative() throws CorruptIndexException
        {
            int top = pushNode(root, 0, 0, lower != null, upper != null, 0, -1);
            while (top >= 0 && !stopped)
            {
                int state = out.stackState[top];
                int depth = out.stackDepth[top];
                byte bounds = out.stackBounds[top];
                boolean onLower = (bounds & 1) != 0;
                boolean onUpper = (bounds & 2) != 0;
                int frameBase = out.stackFrameBase[top];
                int k = out.stackChildCount[top];
                int i = out.stackChildIdx[top];
                int lb = (onLower && depth < lower.length) ? (lower[depth] & 0xFF) : 0;
                int ub = (onUpper && depth < upper.length) ? (upper[depth] & 0xFF) : 255;

                if (out.stackPhase[top] == 0)
                {
                    if (i >= k)
                    {
                        top--;
                        continue;
                    }
                    int c = out.frameBytes[frameBase + i];
                    lastChildMaxEmitted = false;
                    if (c > ub)
                    {
                        top--;
                        continue;
                    }
                    out.stackPhase[top] = 1;
                    // Descend into the child subtree when byte c is in bounds and DFA-live.
                    if (c >= lb)
                    {
                        int ns = table.stepLive(state, c);
                        if (ns >= 0)
                        {
                            try
                            {
                                top = pushNode(out.frameChildren[frameBase + i], ns, depth + 1,
                                               onLower && c == lb, onUpper && c == ub,
                                               frameBase + k, top);
                            }
                            catch (LoadedPages.NotLoadedException e)
                            {
                                addMissing(e);
                                lastChildMaxEmitted = true;
                            }
                        }
                    }
                }
                else
                {
                    if (!lastChildMaxEmitted)
                    {
                        int c = out.frameBytes[frameBase + i];
                        long childPos = out.frameChildren[frameBase + i];
                        boolean hasNext = i + 1 < k;
                        int nextC = hasNext ? out.frameBytes[frameBase + i + 1] : 255;

                        // The rightmost leaf of childPos can spill strictly between c and nextC, or into nextC below S_first(nextChild).
                        int gapLo = Math.max(c + 1, lb);
                        int strictHi = hasNext ? Math.min(nextC - 1, ub) : Math.min(255, ub);
                        boolean needSpill = gapLo <= strictHi && table.hasLiveByte(state, gapLo, strictHi);
                        try
                        {
                            if (!needSpill && hasNext && nextC >= lb && nextC <= ub)
                                needSpill = canSpillIntoChild(state, nextC, out.frameChildren[frameBase + i + 1]);
                            if (needSpill)
                            {
                                // also if a page is missing, so that the nodes above don't go down to it again
                                lastChildMaxEmitted = true;
                                emitMaxLeaf(childPos);
                                if (stopped)
                                    return;
                            }
                        }
                        catch (LoadedPages.NotLoadedException e)
                        {
                            addMissing(e);
                        }
                    }

                    if (i + 1 < k)
                    {
                        out.stackChildIdx[top] = i + 1;
                        out.stackPhase[top] = 0;
                    }
                    else
                    {
                        top--;
                    }
                }
            }
        }

        private int pushNode(long nodePos, int state, int depth, boolean onLower, boolean onUpper, int frameBase, int top) throws CorruptIndexException
        {
            visit(nodePos);
            lastChildMaxEmitted = false;

            boolean hasPay = hasPayload();
            long payRel = hasPay ? readCurrentRelOffset() : -1L;

            int range = transitionRange();
            int k = 0;
            if (range > 0)
            {
                out.ensureFrameCapacity(frameBase + range);
                int[] fBytes = out.frameBytes;
                long[] fChildren = out.frameChildren;
                for (int i = 0; i < range; i++)
                {
                    long child = transition(i);
                    if (child == NONE)
                        continue;
                    if (child < 0L || child >= nodePos)
                        throw new CorruptIndexException("Invalid upper trie child pointer " + child + " from " + nodePos, filePath);
                    fBytes[frameBase + k] = transitionByte(i);
                    fChildren[frameBase + k] = child;
                    k++;
                }
            }

            if (hasPay)
            {
                if (k == 0 || table.accept[state]
                    || (out.frameBytes[frameBase] > 0 && table.hasLiveByte(state, 0, out.frameBytes[frameBase] - 1))
                    || canSpillIntoChild(state, out.frameBytes[frameBase], out.frameChildren[frameBase]))
                {
                    emitRel(payRel);
                    if (stopped)
                        return top;
                }
            }

            if (k == 0 || (onUpper && depth >= upper.length))
            {
                lastChildMaxEmitted = k == 0 && hasPay;
                return top;
            }

            int nextTop = top + 1;
            out.ensureStackCapacity(nextTop + 1);
            out.stackState[nextTop] = state;
            out.stackDepth[nextTop] = depth;
            out.stackBounds[nextTop] = (byte) ((onLower ? 1 : 0) | (onUpper ? 2 : 0));
            out.stackFrameBase[nextTop] = frameBase;
            out.stackChildCount[nextTop] = k;
            out.stackChildIdx[nextTop] = 0;
            out.stackPhase[nextTop] = 0;
            return nextTop;
        }

        /**
         * Returns {@code true} iff there can exist an accepted string {@code T} starting with
         * {@code prefix || childByte} that is strictly less than {@code S_first(childPos)}.
         */
        private boolean canSpillIntoChild(int state, int childByte, long childPos) throws CorruptIndexException
        {
            int ns = table.stepLive(state, childByte);
            if (ns < 0)
                return false;
            visit(childPos);
            while (true)
            {
                if (hasPayload())
                    return false;
                if (table.accept[ns])
                    return true;
                int range = transitionRange();
                int firstByte = -1;
                long firstChild = NONE;
                for (int i = 0; i < range; i++)
                {
                    long ch = transition(i);
                    if (ch != NONE)
                    {
                        firstByte = transitionByte(i);
                        firstChild = ch;
                        break;
                    }
                }
                if (firstChild == NONE)
                    return false;
                if (firstByte > 0 && table.hasLiveByte(ns, 0, firstByte - 1))
                    return true;
                ns = table.stepLive(ns, firstByte);
                if (ns < 0)
                    return false;
                if (firstChild < 0L || firstChild >= position)
                    throw new CorruptIndexException("Invalid upper trie child pointer " + firstChild + " from " + position, filePath);
                visit(firstChild);
            }
        }

        private void addMissing(LoadedPages.NotLoadedException page)
        {
            if (missing.isEmpty() || PageAware.pageStart(missing.get(missing.size() - 1).position) != PageAware.pageStart(page.position))
                missing.add(page);
        }

        private void visit(long nodePos)
        {
            if (context != null)
                context.checkpointPeriodically(++visitedNodes);
            go(nodePos);
        }

        private void emitMaxLeaf(long startPos) throws CorruptIndexException
        {
            visit(startPos);
            while (true)
            {
                long cur = position;
                long last = lastTransition();
                if (last == NONE)
                {
                    emitRel(readCurrentRelOffset());
                    return;
                }
                if (last < 0L || last >= cur)
                    throw new CorruptIndexException("Invalid upper trie child pointer " + last + " from " + cur, filePath);
                visit(last);
            }
        }

        private void emitRel(long rel) throws CorruptIndexException
        {
            if (rel < 0L || rel >= blocksSpan)
                throw new CorruptIndexException("Invalid upper trie block relOffset " + rel, filePath);
            if (rel > maxRel)
            {
                stopped = true;
                return;
            }
            if (rel < minRel || rel <= lastEmitted)
                return;
            lastEmitted = rel;
            out.add(rel);
            if (isBounded && out.count >= BlockOffsetCollector.MAX_OFFSETS && rel < maxRel)
            {
                out.fallbackSequential = true;
                stopped = true;
            }
        }

        private long readCurrentRelOffset() throws CorruptIndexException
        {
            int flags = payloadFlags();
            if (flags <= 0 || flags > Long.BYTES)
                throw new CorruptIndexException("Invalid upper trie payload flags " + flags, filePath);
            int pPos = payloadPosition();
            if (pPos < 0 || pPos + flags > buf.limit())
                throw new CorruptIndexException("Truncated upper trie payload at " + position, filePath);
            long rel = SizedInts.read(buf, pPos, flags);
            if (rel < 0L || rel >= blocksSpan)
                throw new CorruptIndexException("Invalid upper trie block relOffset " + rel, filePath);
            return rel;
        }
    }

    /**
     * Walks the upper separator trie guided by a 2-byte big-endian {@code path} prefix and {@code table},
     * pruning dead subtrees at the trie node level and collecting candidate leaf block offsets in ascending order.
     *
     * @param spendNodes receives the number of trie nodes visited since its last call and returns whether to continue
     * @return {@code true} if the walk completed without being stopped by {@code spendNodes}
     */
    public static boolean collectAutomatonBlocks(V10PageSource treeSource,
                                                 long trieRoot,
                                                 long blocksEnd,
                                                 int numBlocks,
                                                 int path,
                                                 @Nullable byte[] patternPrefix,
                                                 DfaLiveTable table,
                                                 IntPredicate spendNodes,
                                                 BlockOffsetCollector out) throws IOException
    {
        if (path < 0 || path > 0xFFFF)
            throw new IllegalArgumentException("Path out of 16-bit unsigned range: " + path);
        out.reset();
        if (numBlocks <= 0 || !table.isStartLive())
            return true;
        int pfxLen = patternPrefix == null ? 0 : patternPrefix.length;
        byte[] lower = new byte[2 + pfxLen];
        lower[0] = (byte) (path >>> 8);
        lower[1] = (byte) path;
        if (pfxLen > 0)
            System.arraycopy(patternPrefix, 0, lower, 2, pfxLen);
        byte[] upperExclusive = nextPrefix(lower);

        try (PathAutomatonWalker walker = new PathAutomatonWalker(new V10PageCursor.InputRebufferer(treeSource),
                                                                  trieRoot, treeSource.length(), blocksEnd, numBlocks,
                                                                  (path >>> 8) & 0xFF, path & 0xFF,
                                                                  lower, upperExclusive, table, spendNodes, out, treeSource.filePath()))
        {
            return walker.collect();
        }
        catch (UncheckedIOException e)
        {
            throw e.getCause();
        }
    }

    @Nullable
    private static byte[] nextPrefix(byte[] prefix)
    {
        for (int i = prefix.length - 1; i >= 0; i--)
        {
            int b = prefix[i] & 0xFF;
            if (b < 0xFF)
            {
                byte[] next = Arrays.copyOf(prefix, i + 1);
                next[i] = (byte) (b + 1);
                return next;
            }
        }
        return null;
    }

    private static final class PathAutomatonWalker extends Walker<PathAutomatonWalker>
    {
        private static final int SEQUENTIAL_FALLBACK_MIN_BLOCKS = 24;
        private static final int NODES_BETWEEN_CHECKS = 256;

        private final long treeLength;
        private final long blocksEnd;
        private final long avgBlockBytes;
        private final int pathHi;
        private final int pathLo;
        private final byte[] lower;
        @Nullable
        private final byte[] upperKey;
        private final DfaLiveTable table;
        private final IntPredicate spendNodes;
        private final BlockOffsetCollector out;
        private final String filePath;

        private long minRel;
        private long maxRel;
        private long lastEmitted = -1L;
        private int unspentNodes;
        private boolean stopped;
        private boolean stoppedByLimit;
        private boolean lastChildMaxEmitted;

        PathAutomatonWalker(V10PageCursor.InputRebufferer source,
                            long root,
                            long treeLength,
                            long blocksEnd,
                            int numBlocks,
                            int pathHi,
                            int pathLo,
                            byte[] lower,
                            @Nullable byte[] upperKey,
                            DfaLiveTable table,
                            IntPredicate spendNodes,
                            BlockOffsetCollector out,
                            String filePath)
        {
            super(source, root, ByteComparable.Version.OSS50);
            this.treeLength = treeLength;
            this.blocksEnd = blocksEnd;
            this.avgBlockBytes = Math.max(1L, blocksEnd / Math.max(1, numBlocks));
            this.pathHi = pathHi;
            this.pathLo = pathLo;
            this.lower = lower;
            this.upperKey = upperKey;
            this.table = table;
            this.spendNodes = spendNodes;
            this.out = out;
            this.filePath = filePath;
        }

        boolean collect() throws CorruptIndexException
        {
            this.minRel = floorRel(lower);
            if (stopped)
                return false;
            this.maxRel = upperKey == null ? blocksEnd - 1L : floorRel(upperKey);
            if (stopped)
                return false;
            out.startRel = minRel;
            out.endRel = maxRel;
            if (minRel < 0L || maxRel < minRel || maxRel >= blocksEnd)
                throw new CorruptIndexException("Invalid upper trie block offsets " + minRel + " and " + maxRel, filePath);
            if (minRel == maxRel)
                out.add(minRel);
            else
                walkIterative(root);
            if (!stoppedByLimit && unspentNodes > 0)
                spend();
            return !stoppedByLimit;
        }

        private void spend()
        {
            int nodes = unspentNodes;
            unspentNodes = 0;
            if (!spendNodes.test(nodes))
            {
                stoppedByLimit = true;
                stopped = true;
            }
        }

        private boolean isAccept(int state, int depth)
        {
            return depth >= 2 && table.accept[state];
        }

        private int stepLive(int state, int depth, int b)
        {
            if (depth == 0)
                return b == pathHi ? 0 : -1;
            if (depth == 1)
                return b == pathLo ? 0 : -1;
            return table.stepLive(state, b);
        }

        private boolean hasLiveByte(int state, int depth, int lo, int hi)
        {
            if (lo > hi)
                return false;
            if (depth == 0)
                return lo <= pathHi && pathHi <= hi;
            if (depth == 1)
                return lo <= pathLo && pathLo <= hi;
            return table.hasLiveByte(state, lo, hi);
        }

        private long floorRel(byte[] key) throws CorruptIndexException
        {
            long lesserNode = NONE;
            long prefixNodePos = NONE;
            if (!goChecked(root))
                return NONE;

            for (int i = 0, len = key.length; i < len; i++)
            {
                if (hasPayload())
                {
                    prefixNodePos = position;
                    lesserNode = NONE;
                }
                int b = key[i] & 0xFF;
                int s = search(b);
                long lt = lesserTransition(s, NONE);
                if (lt != NONE)
                    lesserNode = lt;
                if (s < 0)
                    return resolveFloorRel(lesserNode, prefixNodePos);
                if (!goChecked(transition(s)))
                    return NONE;
            }

            if (hasPayload())
                return readCurrentRelOffset();
            return resolveFloorRel(lesserNode, prefixNodePos);
        }

        private long resolveFloorRel(long lesserNode, long prefixNodePos) throws CorruptIndexException
        {
            if (lesserNode != NONE)
            {
                if (!goChecked(lesserNode))
                    return NONE;
                for (int steps = 0; steps < MAX_WALK_DEPTH; steps++)
                {
                    long last = lastTransition();
                    if (last == NONE)
                        return readCurrentRelOffset();
                    if (!goChecked(last))
                        return NONE;
                }
                throw new CorruptIndexException("Upper trie descent exceeded max depth", filePath);
            }
            if (prefixNodePos == NONE)
                throw new CorruptIndexException("Upper trie floor walk reached node without predecessor payload", filePath);
            if (!goChecked(prefixNodePos))
                return NONE;
            return readCurrentRelOffset();
        }

        private void walkIterative(long rootPos) throws CorruptIndexException
        {
            int top = pushNode(rootPos, 0, 0, true, 0, -1);
            while (top >= 0 && !stopped)
            {
                int state = out.stackState[top];
                int depth = out.stackDepth[top];
                boolean onLower = (out.stackBounds[top] & 1) != 0;
                int frameBase = out.stackFrameBase[top];
                int k = out.stackChildCount[top];
                int i = out.stackChildIdx[top];
                int lb = (onLower && depth < lower.length) ? (lower[depth] & 0xFF) : 0;
                int ub = depth == 0 ? pathHi : (depth == 1 ? pathLo : 255);

                if (out.stackPhase[top] == 0)
                {
                    int c = out.frameBytes[frameBase + i];
                    if (c > ub)
                    {
                        lastChildMaxEmitted = false;
                        top--;
                        continue;
                    }
                    out.stackPhase[top] = 1;
                    lastChildMaxEmitted = false;
                    if (c >= lb)
                    {
                        int ns = stepLive(state, depth, c);
                        if (ns >= 0)
                        {
                            top = pushNode(out.frameChildren[frameBase + i], ns, depth + 1,
                                           onLower && c == lb, frameBase + k, top);
                            if (stopped)
                                return;
                        }
                    }
                }
                else
                {
                    if (!lastChildMaxEmitted)
                    {
                        int c = out.frameBytes[frameBase + i];
                        long childPos = out.frameChildren[frameBase + i];
                        boolean hasNext = i + 1 < k;
                        int nextC = hasNext ? out.frameBytes[frameBase + i + 1] : 255;

                        int gapLo = Math.max(c + 1, lb);
                        int strictHi = hasNext ? Math.min(nextC - 1, ub) : ub;
                        boolean needSpill = gapLo <= strictHi && hasLiveByte(state, depth, gapLo, strictHi);
                        if (!needSpill && hasNext && nextC >= lb && nextC <= ub)
                        {
                            needSpill = canSpillIntoChild(state, depth, nextC, out.frameChildren[frameBase + i + 1]);
                            if (stopped)
                                return;
                        }
                        if (needSpill)
                        {
                            emitMaxLeaf(childPos);
                            lastChildMaxEmitted = true;
                            if (stopped)
                                return;
                        }
                    }

                    if (i + 1 < k)
                    {
                        out.stackChildIdx[top] = i + 1;
                        out.stackPhase[top] = 0;
                    }
                    else
                    {
                        top--;
                    }
                }
            }
        }

        private int pushNode(long nodePos, int state, int depth, boolean onLower, int frameBase, int top) throws CorruptIndexException
        {
            if (depth >= MAX_WALK_DEPTH)
                throw new CorruptIndexException("Upper trie descent exceeded max depth", filePath);
            lastChildMaxEmitted = false;
            if (!goChecked(nodePos))
                return top;

            boolean hasPay = hasPayload();
            long payRel = hasPay ? readCurrentRelOffset() : -1L;

            int range = transitionRange();
            int k = 0;
            if (range > 0)
            {
                out.ensureFrameCapacity(frameBase + range);
                int[] fBytes = out.frameBytes;
                long[] fChildren = out.frameChildren;
                for (int i = 0; i < range; i++)
                {
                    long child = transition(i);
                    if (child == NONE)
                        continue;
                    if (child >= nodePos || child < 0L || child >= treeLength)
                        throw new CorruptIndexException("Invalid upper trie child pointer " + child + " from " + nodePos, filePath);
                    fBytes[frameBase + k] = transitionByte(i);
                    fChildren[frameBase + k] = child;
                    k++;
                }
            }

            boolean payEmitted = false;
            if (hasPay)
            {
                if (k == 0 || isAccept(state, depth)
                    || (out.frameBytes[frameBase] > 0 && hasLiveByte(state, depth, 0, out.frameBytes[frameBase] - 1))
                    || canSpillIntoChild(state, depth, out.frameBytes[frameBase], out.frameChildren[frameBase]))
                {
                    emitRel(payRel);
                    payEmitted = true;
                }
                if (stopped)
                    return top;
            }

            if (k == 0)
            {
                lastChildMaxEmitted = payEmitted;
                return top;
            }

            int nextTop = top + 1;
            out.ensureStackCapacity(nextTop + 1);
            out.stackState[nextTop] = state;
            out.stackDepth[nextTop] = depth;
            out.stackBounds[nextTop] = (byte) (onLower ? 1 : 0);
            out.stackFrameBase[nextTop] = frameBase;
            out.stackChildCount[nextTop] = k;
            out.stackChildIdx[nextTop] = 0;
            out.stackPhase[nextTop] = 0;
            return nextTop;
        }

        private boolean canSpillIntoChild(int state, int depth, int childByte, long childPos) throws CorruptIndexException
        {
            int ns = stepLive(state, depth, childByte);
            if (ns < 0)
                return false;
            int d = depth + 1;
            if (!goChecked(childPos))
                return false;
            for (int steps = 0; steps < MAX_WALK_DEPTH; steps++)
            {
                if (hasPayload())
                    return false;
                if (isAccept(ns, d))
                    return true;
                int range = transitionRange();
                int firstByte = -1;
                long firstChild = NONE;
                for (int i = 0; i < range; i++)
                {
                    long ch = transition(i);
                    if (ch != NONE)
                    {
                        firstByte = transitionByte(i);
                        firstChild = ch;
                        break;
                    }
                }
                if (firstChild == NONE)
                    return false;
                if (firstByte > 0 && hasLiveByte(ns, d, 0, firstByte - 1))
                    return true;
                ns = stepLive(ns, d, firstByte);
                if (ns < 0)
                    return false;
                if (firstChild >= position)
                    throw new CorruptIndexException("Invalid upper trie child pointer " + firstChild + " from " + position, filePath);
                d++;
                if (!goChecked(firstChild))
                    return false;
            }
            throw new CorruptIndexException("Upper trie descent exceeded max depth", filePath);
        }

        private void emitMaxLeaf(long startPos) throws CorruptIndexException
        {
            if (!goChecked(startPos))
                return;
            for (int steps = 0; steps < MAX_WALK_DEPTH; steps++)
            {
                long cur = position;
                long last = lastTransition();
                if (last == NONE)
                {
                    emitRel(readCurrentRelOffset());
                    return;
                }
                if (last >= cur)
                    throw new CorruptIndexException("Invalid upper trie child pointer " + last + " from " + cur, filePath);
                if (!goChecked(last))
                    return;
            }
            throw new CorruptIndexException("Upper trie descent exceeded max depth", filePath);
        }

        private void emitRel(long rel) throws CorruptIndexException
        {
            if (rel < 0L || rel >= blocksEnd)
                throw new CorruptIndexException("Invalid upper trie block offset " + rel, filePath);
            if (rel > maxRel)
            {
                stopped = true;
                return;
            }
            if (rel < minRel || rel <= lastEmitted)
                return;
            lastEmitted = rel;
            out.add(rel);
            int emitted = out.count;
            if (emitted >= BlockOffsetCollector.MAX_OFFSETS && rel < maxRel)
            {
                out.fallbackSequential = true;
                stopped = true;
                return;
            }
            if (emitted >= SEQUENTIAL_FALLBACK_MIN_BLOCKS && (emitted & 7) == 0 && rel < maxRel)
            {
                long spanSoFar = rel - minRel;
                long totalSpan = maxRel - minRel;
                if (spanSoFar >= (totalSpan >>> 3))
                {
                    long estBlocks = (spanSoFar / avgBlockBytes) + 1L;
                    if (emitted * 100L >= estBlocks * 85L)
                    {
                        out.fallbackSequential = true;
                        stopped = true;
                    }
                }
            }
        }

        private boolean goChecked(long pos) throws CorruptIndexException
        {
            if (stopped)
                return false;
            if (pos < 0L || pos >= treeLength)
                throw new CorruptIndexException("Upper trie pointer out of bounds: " + pos, filePath);
            if (++unspentNodes == NODES_BETWEEN_CHECKS)
                spend();
            if (stopped)
                return false;
            go(pos);
            return true;
        }

        private long readCurrentRelOffset() throws CorruptIndexException
        {
            int flags = payloadFlags();
            if (flags <= 0 || flags > Long.BYTES)
                throw new CorruptIndexException("Invalid upper trie payload flags " + flags, filePath);
            int pPos = payloadPosition();
            if (pPos < 0 || pPos + flags > buf.limit())
                throw new CorruptIndexException("Truncated upper trie payload at " + position, filePath);
            return SizedInts.read(buf, pPos, flags);
        }
    }
}
