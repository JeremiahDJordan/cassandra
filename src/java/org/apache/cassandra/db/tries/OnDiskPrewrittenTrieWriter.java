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

package org.apache.cassandra.db.tries;

import java.io.IOException;
import java.util.Arrays;

import org.apache.cassandra.io.util.DataOutputPlus;

/// Writes a page-aware on-disk index trie whose leaves are already-written subtree roots in the same output stream.
///
/// This enables ascending (forward) partition writers (such as streaming, legacy `append(UnfilteredRowIterator)`,
/// and compaction) to write each partition's deletion-aware subtree into the file as it is visited, record the
/// `(partitionKeyPath, partitionRootPosition)` pair, and then emit a single combined partition-prefix trie at the end
/// by feeding the recorded pairs in strictly descending (reverse) order.
///
/// All keys must be non-empty, prefix-free, and supplied in strictly descending unsigned lexicographical order.
/// Each prewritten position must point to a real (non-relay) node written earlier to the same `out` stream.
public final class OnDiskPrewrittenTrieWriter
{
    private static final OnDiskTrieWriter.DataSerializer<Void> NOOP_SERIALIZER = (out, data) -> {
        throw new AssertionError("Prewritten index nodes carry no payload");
    };

    private final OnDiskNodeWriterPageAware<Void> nodeWriter;
    private OnDiskNodeWriter.Node<Void>[] nodesOnPath = new OnDiskNodeWriter.Node[32];
    private int lastNodeOnPath = -1;

    private byte[] prevKey = new byte[64];
    private int prevLen = -1;
    private long prevPos = 0;

    public OnDiskPrewrittenTrieWriter(DataOutputPlus out)
    {
        this(out, true);
    }

    public OnDiskPrewrittenTrieWriter(DataOutputPlus out, boolean foldChains)
    {
        this.nodeWriter = new OnDiskNodeWriterPageAware<>(out, NOOP_SERIALIZER, foldChains);
    }

    /// Add one prewritten subtree root. Keys must be non-empty, prefix-free, and supplied in strictly descending
    /// unsigned lexicographical order.
    public void addReverse(byte[] key, int offset, int length, long prewrittenPosition) throws IOException
    {
        if (length <= 0)
            throw new IllegalArgumentException("Prewritten trie key must be non-empty");
        if (prewrittenPosition <= 0)
            throw new IllegalArgumentException("Prewritten subtree position must be positive: " + prewrittenPosition);

        if (prevLen < 0)
        {
            storePrev(key, offset, length, prewrittenPosition);
            return;
        }

        int minLen = Math.min(prevLen, length);
        int lcp = 0;
        while (lcp < minLen && prevKey[lcp] == key[offset + lcp])
            ++lcp;

        if (lcp == prevLen || lcp == length)
            throw new IllegalArgumentException("Prewritten trie keys must be distinct and prefix-free");

        int prevByte = prevKey[lcp] & 0xFF;
        int nextByte = key[offset + lcp] & 0xFF;
        if (prevByte <= nextByte)
            throw new IllegalArgumentException(String.format("Prewritten trie keys must be in strictly descending order (prevByte=0x%02x, nextByte=0x%02x at lcp=%d)",
                                                             prevByte, nextByte, lcp));

        int topDepth = lastNodeOnPath >= 0 ? nodesOnPath[lastNodeOnPath].depth : -1;
        int stopDepth = Math.max(topDepth, lcp);

        nodeWriter.completePrewritten(prevPos, prevKey, stopDepth + 1, prevLen);
        OnDiskNodeWriter.Node<Void> stopNode = ensureNodeAt(stopDepth);
        nodeWriter.attachCompleted(stopNode, prevKey[stopDepth] & 0xFF);

        while (lastNodeOnPath >= 0 && nodesOnPath[lastNodeOnPath].depth > lcp)
        {
            OnDiskNodeWriter.Node<Void> node = nodesOnPath[lastNodeOnPath--];
            int parentDepth = Math.max(lastNodeOnPath >= 0 ? nodesOnPath[lastNodeOnPath].depth : -1, lcp);
            nodeWriter.complete(node, prevKey, parentDepth + 1, node.depth);
            OnDiskNodeWriter.Node<Void> parent = ensureNodeAt(parentDepth);
            nodeWriter.attachCompleted(parent, prevKey[parentDepth] & 0xFF);
        }

        storePrev(key, offset, length, prewrittenPosition);
    }

    /// Finish writing the upper trie and return the root position (or 0 if no entries were added).
    public long finish() throws IOException
    {
        if (prevLen < 0)
            return 0L;

        int stopDepth = lastNodeOnPath >= 0 ? nodesOnPath[lastNodeOnPath].depth : -1;
        nodeWriter.completePrewritten(prevPos, prevKey, stopDepth + 1, prevLen);
        if (stopDepth < 0)
        {
            prevLen = -1;
            prevPos = 0;
            return nodeWriter.finish();
        }

        nodeWriter.attachCompleted(nodesOnPath[lastNodeOnPath], prevKey[stopDepth] & 0xFF);
        while (lastNodeOnPath >= 0)
        {
            OnDiskNodeWriter.Node<Void> node = nodesOnPath[lastNodeOnPath--];
            int parentDepth = lastNodeOnPath >= 0 ? nodesOnPath[lastNodeOnPath].depth : -1;
            nodeWriter.complete(node, prevKey, parentDepth + 1, node.depth);
            if (parentDepth < 0)
            {
                prevLen = -1;
                prevPos = 0;
                return nodeWriter.finish();
            }
            nodeWriter.attachCompleted(nodesOnPath[lastNodeOnPath], prevKey[parentDepth] & 0xFF);
        }

        throw new AssertionError("Unreachable");
    }

    /// Convenience helper that walks a [Trie] of prewritten subtree root positions in reverse order and writes the
    /// combined upper trie to `out`.
    public static long write(Trie<Long> prewrittenRoots, DataOutputPlus out) throws IOException
    {
        return write(prewrittenRoots, out, true);
    }

    public static long write(Trie<Long> prewrittenRoots, DataOutputPlus out, boolean foldChains) throws IOException
    {
        OnDiskPrewrittenTrieWriter writer = new OnDiskPrewrittenTrieWriter(out, foldChains);
        TriePathReconstructor path = new TriePathReconstructor();
        try (Cursor<Long> c = prewrittenRoots.cursor(Direction.REVERSE))
        {
            long pos = c.getPositionAndAssertFresh();
            while (true)
            {
                Long rootPos = BasicCursor.content(c, pos);
                if (rootPos != null)
                    writer.addReverse(path.keyBytes, 0, path.keyPos, rootPos);
                long next = c.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                if (Cursor.ascended(next, pos))
                {
                    int depth = Cursor.depth(next);
                    if (depth > 0)
                    {
                        path.resetPathLength(depth - 1);
                        path.addPathByte(Cursor.incomingTransition(next));
                    }
                    else
                        path.resetPathLength(0);
                }
                else
                {
                    path.addPathByte(Cursor.incomingTransition(next));
                }
                pos = next;
            }
        }
        return writer.finish();
    }

    private void storePrev(byte[] key, int offset, int length, long pos)
    {
        if (prevKey.length < length)
            prevKey = new byte[Math.max(length, prevKey.length * 2)];
        System.arraycopy(key, offset, prevKey, 0, length);
        prevLen = length;
        prevPos = pos;
    }

    private OnDiskNodeWriter.Node<Void> ensureNodeAt(int depth)
    {
        if (lastNodeOnPath >= 0)
        {
            OnDiskNodeWriter.Node<Void> existing = nodesOnPath[lastNodeOnPath];
            if (existing.depth == depth)
                return existing;
            assert existing.depth < depth;
        }
        if (++lastNodeOnPath >= nodesOnPath.length)
            nodesOnPath = Arrays.copyOf(nodesOnPath, lastNodeOnPath * 2);
        OnDiskNodeWriter.Node<Void> node = nodesOnPath[lastNodeOnPath];
        if (node == null)
            nodesOnPath[lastNodeOnPath] = node = nodeWriter.newNode();
        node.depth = depth;
        return node;
    }
}
