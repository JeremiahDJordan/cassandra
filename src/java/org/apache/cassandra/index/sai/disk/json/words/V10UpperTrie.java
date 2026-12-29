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

package org.apache.cassandra.index.sai.disk.json.words;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageSource;
import org.apache.cassandra.io.tries.IncrementalTrieWriter;
import org.apache.cassandra.io.tries.TrieSerializer;
import org.apache.cassandra.io.tries.Walker;
import org.apache.cassandra.io.util.SizedInts;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.automaton.ByteRunAutomaton;

/**
 * Page-aligned shortest-prefix separator upper trie mapping leaf-block separators to block offsets.
 */
public final class V10UpperTrie
{
    private static final int MAX_WALK_DEPTH = 1024 + 64;

    private V10UpperTrie()
    {
    }

    /**
     * Writes the page-aligned separator trie into {@code output} and returns the root offset.
     */
    public static long write(IndexOutput output, List<byte[]> separators, long[] blockStarts, int numBlocks) throws IOException
    {
        V10PageCursor.PageAwareOutput out = new V10PageCursor.PageAwareOutput(output);
        try (IncrementalTrieWriter<Long> writer = IncrementalTrieWriter.open(TrieSerializer.LONG_SERIALIZER, out, ByteComparable.Version.OSS50))
        {
            for (int i = 0; i < numBlocks; i++)
                writer.add(ByteComparable.preencoded(ByteComparable.Version.OSS50, separators.get(i)), blockStarts[i]);
            return writer.complete();
        }
    }

    /**
     * Reusable floor walker over a page-aligned upper separator trie.
     */
    public static final class FloorWalker extends Walker<FloorWalker>
    {
        private final long treeLength;
        private final String filePath;

        public FloorWalker(V10PageCursor.InputRebufferer source, long root, long treeLength, String filePath)
        {
            super(source, root, ByteComparable.Version.OSS50);
            this.treeLength = treeLength;
            this.filePath = filePath;
        }

        public long floor(byte[] key, int off, int len) throws IOException
        {
            try
            {
                return floorUnchecked(key, off, len);
            }
            catch (UncheckedIOException e)
            {
                throw e.getCause();
            }
            finally
            {
                invalidateBuffer();
            }
        }

        private long floorUnchecked(byte[] key, int off, int len) throws CorruptIndexException
        {
            long lesserNode = NONE;
            long prefixNodePos = NONE;
            goChecked(root);

            int end = off + len;
            for (int i = off; i < end; i++)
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
                    return resolveTarget(lesserNode, prefixNodePos);
                goChecked(transition(s));
            }

            if (hasPayload())
                return readCurrentPayload();
            return resolveTarget(lesserNode, prefixNodePos);
        }

        private long resolveTarget(long lesserNode, long prefixNodePos) throws CorruptIndexException
        {
            if (lesserNode != NONE)
            {
                goChecked(lesserNode);
                for (int steps = 0; steps < MAX_WALK_DEPTH; steps++)
                {
                    long last = lastTransition();
                    if (last == NONE)
                        return readCurrentPayload();
                    goChecked(last);
                }
                throw new CorruptIndexException("Upper trie descent exceeded max depth", filePath);
            }
            if (prefixNodePos == NONE)
                throw new CorruptIndexException("Upper trie floor walk reached node without predecessor payload", filePath);
            goChecked(prefixNodePos);
            return readCurrentPayload();
        }

        private void goChecked(long pos) throws CorruptIndexException
        {
            if (pos < 0L || pos >= treeLength)
                throw new CorruptIndexException("Upper trie pointer out of bounds: " + pos, filePath);
            go(pos);
        }

        private long readCurrentPayload() throws CorruptIndexException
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

    /**
     * Reusable primitive collector for sorted leaf block offsets returned by {@link #collectAutomatonBlocks}.
     */
    public static final class BlockOffsetCollector
    {
        /** After so many the blocks up to {@link #endRel} are read one after the other. */
        private static final int MAX_OFFSETS = 1 << 14;

        public long[] offsets = new long[64];
        public int count;
        public long endRel;
        public boolean fallbackSequential;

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

        public void add(long blockStart)
        {
            if (count == offsets.length)
                offsets = Arrays.copyOf(offsets, offsets.length * 2);
            offsets[count++] = blockStart;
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
    }

    /**
     * Precomputed 256-bit live transition masks and absorbing ASCII transition tables for a {@link ByteRunAutomaton}.
     * Immutable, so all segments and threads of a query can share one.
     */
    public static final class DfaLiveTable
    {
        private static final int MAX_STATES = 16_384;
        private static final int MAX_ASCII_TABLE_STATES = 2048;
        private static final byte NEXT_LIVE_NON_ASCII = -2;

        final ByteRunAutomaton dfa;
        final boolean[] accept;
        final boolean[] accept1;
        final boolean[] live;
        final long[] liveBits;
        @Nullable
        final short[] asciiAbsorb;
        @Nullable
        final byte[] asciiNextLive;

        /**
         * @return {@code null} if the automaton has too many states
         */
        @Nullable
        public static DfaLiveTable forAutomaton(ByteRunAutomaton dfa)
        {
            int n = dfa.getSize();
            return n <= 0 || n > MAX_STATES ? null : new DfaLiveTable(dfa);
        }

        private DfaLiveTable(ByteRunAutomaton dfa)
        {
            this.dfa = dfa;
            int n = dfa.getSize();
            this.accept = new boolean[n];
            this.accept1 = new boolean[n + 1];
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

            short[] ascii = n <= MAX_ASCII_TABLE_STATES ? new short[(n + 1) << 7] : null;
            byte[] nextLive = n <= MAX_ASCII_TABLE_STATES ? new byte[n << 7] : null;
            if (nextLive != null)
                Arrays.fill(nextLive, (byte) -1);

            for (int s = 0; s < n; s++)
            {
                if (!live[s])
                    continue;
                int base = s << 2;
                int aBase = (s + 1) << 7;
                int nlBase = s << 7;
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
                        short dShort = (short) (dest + 1);
                        for (int b = pLo; b <= aEnd; b++)
                            ascii[aBase | b] = dShort;
                    }
                }
                if (nextLive != null)
                {
                    int nonAscii = nextLiveByteAfter(s, 127);
                    byte curNext = nonAscii >= 0 ? NEXT_LIVE_NON_ASCII : (byte) -1;
                    for (int b = 127; b >= 0; b--)
                    {
                        nextLive[nlBase | b] = curNext;
                        if (ascii[aBase | b] != 0)
                            curNext = (byte) b;
                    }
                }
            }
            this.asciiAbsorb = ascii;
            this.asciiNextLive = nextLive;
        }

        public boolean isStartLive()
        {
            return live.length > 0 && live[0];
        }

        int stepLive(int state, int b)
        {
            if (asciiAbsorb != null && b < 128)
                return asciiAbsorb[((state + 1) << 7) | b] - 1;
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
     * Walks the upper separator trie guided by the 2-byte big-endian {@code path} prefix and {@code table},
     * pruning dead subtrees at the trie node level and collecting candidate leaf block offsets in ascending order.
     *
     * @param spendNodes gets the number of nodes visited since its last call, and returns whether the walk can go on
     * @return whether the walk was not stopped by {@code spendNodes}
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

        try (AutomatonWalker walker = new AutomatonWalker(new V10PageCursor.InputRebufferer(treeSource),
                                                          trieRoot, treeSource.length(), blocksEnd, numBlocks,
                                                          path >>> 8 & 0xFF, path & 0xFF,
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

    private static final class AutomatonWalker extends Walker<AutomatonWalker>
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

        AutomatonWalker(V10PageCursor.InputRebufferer source,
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

        /**
         * @return any number if the limit has stopped the walk
         */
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

        /**
         * @return false if the limit has stopped the walk, which stays at its node then
         */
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
