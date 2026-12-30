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
import java.nio.ByteBuffer;
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.PooledDirectDataOutputBuffer;

/// Writes a plain unordered trie in the on-disk trie format from entries given in strictly ascending key order,
/// without building the trie in memory first. The result reads back with `OnDiskTrie.open(buffer, deserializer,
/// version, false, root)` like the output of [OnDiskTrieWriter].
///
/// Each node is written as soon as the next key leaves its branch, so only the nodes on the path of the last key are
/// held, with their content and the positions of the children already written. The children of a node are thus written
/// in ascending order of their transitions, which puts the first child furthest from the node: a node with more than
/// one child is preceded by a relay to its first child (see [OnDiskWriteNodeType.WithRelay]), or is written as a dense
/// node, which points to all of its children.
///
/// In [Direction#REVERSE] the entries are given in strictly descending order, the children of a node come before it,
/// and every node is complete, and written, as soon as its own entry is added. The layout is then the one
/// [OnDiskTrieWriter] gives the same trie.
///
/// An entry can also stand for a branch that is written as a whole when the entry is added, with [#addBranch].
public final class ForwardOnDiskTrieWriter<T> implements AutoCloseable
{
    private static final class PathNode
    {
        int depth;
        /// Start of the node's content in [#contentBuffer], or -1 if it has none or the node was written directly.
        int contentStart = -1;
        int contentLength;
        /// The content of the node if it is serialized with the node, or null.
        @Nullable
        Object content;
        /// Whether the node was written when its entry was added; only the chain that leads to it remains to write.
        boolean written;
        /// The length of the content if the node is a compact leaf of which only that is written, or -1.
        int leafLength;
        /// Whether that content was written without its first byte.
        boolean leafOmitsByte;
        long[] childPositions = new long[4];
        byte[] childTransitions = new byte[4];
        int childCount;

        void reset(int depth)
        {
            this.depth = depth;
            contentStart = -1;
            contentLength = 0;
            content = null;
            written = false;
            leafLength = -1;
            childCount = 0;
        }

        void copyFrom(PathNode other)
        {
            depth = other.depth;
            contentStart = other.contentStart;
            contentLength = other.contentLength;
            content = other.content;
            written = other.written;
            leafLength = other.leafLength;
            leafOmitsByte = other.leafOmitsByte;
            childPositions = Arrays.copyOf(other.childPositions, other.childPositions.length);
            childTransitions = Arrays.copyOf(other.childTransitions, other.childTransitions.length);
            childCount = other.childCount;
        }

        void addChild(int transition, long position)
        {
            if (childCount == childPositions.length)
            {
                childPositions = Arrays.copyOf(childPositions, childCount * 2);
                childTransitions = Arrays.copyOf(childTransitions, childCount * 2);
            }
            childPositions[childCount] = position;
            childTransitions[childCount] = (byte) transition;
            ++childCount;
        }
    }

    private final DataOutputPlus out;
    private final OnDiskTrieWriter.DataSerializer<T> serializer;
    private final boolean reverseOrder;
    private final boolean isCompact;

    /// The key of the last entry; its first [#keyLength] bytes, or none while the latter is -1.
    private byte[] key = new byte[64];
    private int keyLength = -1;

    private PathNode[] nodes = new PathNode[16];
    private int nodeCount = 0;

    /// The serialized content of non-leaf nodes on the path, stored off-heap and completed in LIFO order. Taken from
    /// the pool on the first content to stage, which only a writer in [Direction#FORWARD] has.
    private PooledDirectDataOutputBuffer contentBuffer;
    private final OnDiskTrieWriter.DataSerializer<PathNode> contentWriter =
        (o, node) -> o.write(contentBuffer.slice(node.contentStart, node.contentLength));
    private final OnDiskTrieWriter.DataSerializer<ByteBuffer> rawSliceWriter =
        (o, buf) -> {
            if (buf.hasRemaining())
                o.write(buf);
        };

    private final OnDiskTrieWriter.DataSerializer<ByteBuffer> rawLeafWriter = new OnDiskTrieWriter.DataSerializer<>()
    {
        @Override
        public void serialize(DataOutputPlus out, ByteBuffer payload) throws IOException
        {
            rawSliceWriter.serialize(out, payload);
        }

        @Override
        public boolean serializeLeaf(DataOutputPlus out, ByteBuffer payload) throws IOException
        {
            boolean omitsByte = payload.hasRemaining() && payload.get(payload.position()) == OnDiskCompactNodes.OMITTED_BYTE;
            serialize(out, omitsByte ? slice(payload, payload.position() + 1, payload.remaining() - 1) : payload);
            return omitsByte;
        }
    };

    private long[] scratchPositions = new long[0];
    private byte[] scratchTransitions = new byte[0];

    public ForwardOnDiskTrieWriter(DataOutputPlus out, OnDiskTrieWriter.DataSerializer<T> serializer)
    {
        this(out, serializer, Direction.FORWARD);
    }

    public ForwardOnDiskTrieWriter(DataOutputPlus out, OnDiskTrieWriter.DataSerializer<T> serializer, Direction direction)
    {
        this.out = out;
        this.serializer = serializer;
        this.reverseOrder = direction == Direction.REVERSE;
        this.isCompact = serializer.isCompact();
    }

    /// Add the entry `key[0, keyLength)` with the given content, serialized directly into the off-heap staging buffer,
    /// or with its node if the serializer asks for that (see [OnDiskTrieWriter.DataSerializer#startBranch]). In
    /// [Direction#REVERSE] it is written with its node at once.
    public void add(byte[] key, int keyLength, T value) throws IOException
    {
        PathNode node = startEntry(key, keyLength);
        if (reverseOrder)
        {
            writeNow(node, serializer, value);
            return;
        }
        if (serializer.startBranch(value))
        {
            node.content = value;
            return;
        }
        int start = contentBuffer().getLength();
        serializer.serialize(contentBuffer, value);
        node.contentStart = start;
        node.contentLength = contentBuffer.getLength() - start;
    }

    /// Add a guaranteed leaf entry `key[0, keyLength)`, writing its payload directly to `out` without copying
    /// through the staging buffer.
    public void addLeaf(byte[] key, int keyLength, T value) throws IOException
    {
        PathNode node = startEntry(key, keyLength);
        if (node.childCount > 0)
            throw new IllegalStateException("Cannot write leaf payload on a node that already has children");
        writeLeaf(node, serializer, value);
        node.written = true;
    }

    /// Write a leaf. If it is a compact one, its length and code follow with the path that leads to it (see [#completeTo]).
    private <V> void writeLeaf(PathNode node, OnDiskTrieWriter.DataSerializer<V> payloadSerializer, V value) throws IOException
    {
        if (!isCompact)
        {
            OnDiskWriteNodeType.writePayload(out, payloadSerializer, value, null, 0, false);
            return;
        }
        long start = out.position();
        node.leafOmitsByte = payloadSerializer.serializeLeaf(out, value);
        node.leafLength = Math.toIntExact(out.position() - start);
    }

    /// Writes a branch to the output, its root last.
    public interface BranchWriter
    {
        void writeTo(DataOutputPlus out) throws IOException;
    }

    /// Add the entry `key[0, keyLength)` as the root of the branch that `branch` writes. The root cannot be a relay.
    /// Nothing else can be added below the entry.
    public void addBranch(byte[] key, int keyLength, BranchWriter branch) throws IOException
    {
        if (reverseOrder)
            throw new IllegalStateException("Branches can only be added in forward order");
        // The nodes of the previous entry must be complete before anything else is written.
        PathNode node = startEntry(key, keyLength);
        if (node.childCount > 0)
            throw new IllegalStateException("Cannot add a branch on a node that already has children");
        branch.writeTo(out);
        node.written = true;
    }

    /// Add the entry `key[0, keyLength)` with the given content, already in the form the serializer would give it, above
    /// the branch that `children` writes. Nothing else can be added below the entry.
    public void addBranch(byte[] key, int keyLength, ByteBuffer rawContent, BranchWriter children) throws IOException
    {
        addBranch(key, keyLength, o -> {
            children.writeTo(o);
            OnDiskWriteNodeType.writePayload(o, rawSliceWriter, rawContent, null, 0, true);
        });
    }

    /// Add the entry `key[0, keyLength)` with the given content above the branch that `children` writes. Nothing else can be
    /// added below the entry.
    public void addBranch(byte[] key, int keyLength, T content, BranchWriter children) throws IOException
    {
        addBranch(key, keyLength, o -> {
            children.writeTo(o);
            OnDiskWriteNodeType.writePayload(o, serializer, content, null, 0, true);
        });
    }

    /// Add the entry `key[0, keyLength)` with the content `raw[offset, offset + length)`, already in the form the
    /// serializer would give it.
    public void addRaw(byte[] key, int keyLength, ByteBuffer raw, int offset, int length) throws IOException
    {
        PathNode node = startEntry(key, keyLength);
        ByteBuffer payload = slice(raw, offset, length);
        if (reverseOrder)
        {
            writeNow(node, rawSliceWriter, payload);
            return;
        }
        int start = contentBuffer().getLength();
        if (length > 0)
            contentBuffer.write(payload);
        node.contentStart = start;
        node.contentLength = length;
    }

    /// Add a guaranteed leaf entry `key[0, keyLength)` with already-encoded payload `raw[offset, offset + length)`,
    /// writing it directly to `out` in a single copy without staging. In a trie with compact nodes the payload is that of a
    /// leaf whose first byte can be left out, see [OnDiskTrieWriter.DataSerializer#serializeLeaf].
    public void addRawLeaf(byte[] key, int keyLength, ByteBuffer raw, int offset, int length) throws IOException
    {
        PathNode node = startEntry(key, keyLength);
        if (node.childCount > 0)
            throw new IllegalStateException("Cannot write leaf payload on a node that already has children");
        ByteBuffer payload = slice(raw, offset, length);
        writeLeaf(node, rawLeafWriter, payload);
        node.written = true;
    }

    private static ByteBuffer slice(ByteBuffer raw, int offset, int length)
    {
        if (offset == raw.position() && length == raw.remaining())
            return raw;
        ByteBuffer slice = raw.duplicate();
        slice.position(offset).limit(offset + length);
        return slice;
    }

    /// Write the node of an entry given in [Direction#REVERSE]: its children are all written, and nothing else can come
    /// below it.
    private <V> void writeNow(PathNode node, OnDiskTrieWriter.DataSerializer<V> payloadSerializer, V value) throws IOException
    {
        if (node.childCount > 0)
        {
            writeChildren(node);
            OnDiskWriteNodeType.writePayload(out, payloadSerializer, value, null, 0, true);
        }
        else
        {
            writeLeaf(node, payloadSerializer, value);
        }
        node.written = true;
    }

    private PooledDirectDataOutputBuffer contentBuffer()
    {
        if (contentBuffer == null)
            contentBuffer = new PooledDirectDataOutputBuffer(512);
        return contentBuffer;
    }

    /// Check the order of the new key, complete the nodes the walk leaves for it, and return the node for it on the path.
    private PathNode startEntry(byte[] newKey, int newLength) throws IOException
    {
        int common = 0;
        if (keyLength >= 0)
        {
            int limit = Math.min(keyLength, newLength);
            while (common < limit && key[common] == newKey[common])
                ++common;
            if (reverseOrder)
            {
                if (common == keyLength || (common < newLength && (key[common] & 0xFF) < (newKey[common] & 0xFF)))
                    throw new IllegalArgumentException("Keys must be added in strictly descending order");
            }
            else
            {
                if (common == newLength || (common < keyLength && (key[common] & 0xFF) > (newKey[common] & 0xFF)))
                    throw new IllegalArgumentException("Keys must be added in strictly ascending order");
                if (common == keyLength && nodeCount > 0 && nodes[nodeCount - 1].written)
                    throw new IllegalStateException("Cannot add child entry under a leaf entry");
            }
            completeTo(common);
        }

        if (key.length < newLength)
            key = Arrays.copyOf(key, Math.max(newLength, key.length * 2));
        System.arraycopy(newKey, 0, key, 0, newLength);
        keyLength = newLength;
        if (reverseOrder && nodeCount > 0 && nodes[nodeCount - 1].depth == newLength)
        {
            PathNode existing = nodes[nodeCount - 1];
            if (existing.written)
                throw new IllegalArgumentException("Duplicate key in descending trie write");
            return existing;
        }
        return pushNode(newLength);
    }

    private PathNode pushNode(int depth)
    {
        if (nodeCount == nodes.length)
            nodes = Arrays.copyOf(nodes, nodeCount * 2);
        PathNode node = nodes[nodeCount];
        if (node == null)
            nodes[nodeCount] = node = new PathNode();
        node.reset(depth);
        ++nodeCount;
        return node;
    }

    /// Write every node on the path that is deeper than `depth`, deepest first, each followed by the chain of
    /// transitions that leads to it from the next node up, and attach it as a child of that node, which is created if
    /// the path has no node at that depth. With a depth of -1 this writes the root. Returns the position of the last
    /// node written.
    private long completeTo(int depth) throws IOException
    {
        long position = 0;
        while (nodeCount > 0 && nodes[nodeCount - 1].depth > depth)
        {
            PathNode node = nodes[--nodeCount];
            PathNode parent = nodeCount > 0 ? nodes[nodeCount - 1] : null;
            int stopDepth = parent != null ? Math.max(parent.depth, depth) : depth;
            int nodeDepth = node.depth;
            writeNode(node);
            if (node.leafLength >= 0)
                OnDiskCompactNodes.writeLeafEnd(out, node.leafLength, node.leafOmitsByte, key, stopDepth + 1, nodeDepth);
            else if (isCompact)
                OnDiskCompactNodes.writeChain(out, key, stopDepth + 1, nodeDepth);
            else
                OnDiskWriteNodeType.writeChain(out, key, stopDepth + 1, nodeDepth);
            position = out.position();
            if (stopDepth < 0)
                break;

            // This reuses the node just written when the path has no node at the stop depth.
            if (parent == null || parent.depth < stopDepth)
                parent = pushNode(stopDepth);
            parent.addChild(key[stopDepth] & 0xFF, position);
        }
        return position;
    }

    private void writeNode(PathNode node) throws IOException
    {
        if (node.written)
        {
            assert node.contentStart < 0;
            return;
        }
        boolean hasChildren = node.childCount > 0;
        boolean hasContent = node.contentStart >= 0;
        assert hasChildren || hasContent || node.content != null;

        if (hasChildren)
            writeChildren(node);

        if (node.content != null)
        {
            @SuppressWarnings("unchecked")
            T content = (T) node.content;
            if (hasChildren)
                OnDiskWriteNodeType.writePayload(out, serializer, content, null, 0, true);
            else
                writeLeaf(node, serializer, content);
            return;
        }

        if (hasContent)
        {
            if (hasChildren)
                OnDiskWriteNodeType.writePayload(out, contentWriter, node, null, 0, true);
            else
                writeLeaf(node, contentWriter, node);
            assert contentBuffer.getLength() == node.contentStart + node.contentLength;
            contentBuffer.truncateTo(node.contentStart);
        }
    }

    private void writeChildren(PathNode node) throws IOException
    {
        int count = node.childCount;
        long base = out.position();
        if (isCompact && count == 1)
        {
            OnDiskCompactNodes.writeOnlyChild(out, node.childPositions[0], node.childTransitions, base);
            return;
        }
        if (isCompact && OnDiskCompactNodes.writeSparse(out, node.childPositions, node.childTransitions, count, base, !reverseOrder))
            return;
        if (reverseOrder)
        {
            // Children were already written in descending transition order; the last child written is the smallest
            // transition and closest to base, and the first child written is the furthest.
            long furthest = node.childPositions[0];
            long first = node.childPositions[count - 1];
            OnDiskWriteNodeType type = selectType(base - furthest, base - first, count);
            type.writeChildren(out, node.childPositions, node.childTransitions, count, base);
            return;
        }
        if (scratchPositions.length < count)
        {
            scratchPositions = new long[Math.max(count, scratchPositions.length * 2)];
            scratchTransitions = new byte[scratchPositions.length];
        }
        // The node types take the children by descending transition, i.e. the reverse of the order they were written.
        for (int i = 0; i < count; ++i)
        {
            scratchPositions[i] = node.childPositions[count - 1 - i];
            scratchTransitions[i] = node.childTransitions[count - 1 - i];
        }
        // The first child is written first, so of the others the furthest is the second.
        long furthest = count > 1 ? scratchPositions[count - 2] : base;
        long first = scratchPositions[count - 1];
        OnDiskWriteNodeType type = selectType(base - furthest, base - first, count);
        type.writeChildren(out, scratchPositions, scratchTransitions, count, base);
    }

    private OnDiskWriteNodeType selectType(long furthestDelta, long firstDelta, int count)
    {
        return isCompact ? OnDiskWriteNodeType.selectIndexedType(furthestDelta, firstDelta, count)
                         : OnDiskWriteNodeType.selectChildrenType(furthestDelta, firstDelta, count, false);
    }

    /// Write the nodes still on the path. Returns the position of the root, which is where the output is left, or 0 if
    /// no entry was added.
    public long finish() throws IOException
    {
        if (keyLength < 0)
            return 0;
        long root = completeTo(-1);
        assert nodeCount == 0 && (contentBuffer == null || contentBuffer.getLength() == 0);
        keyLength = -1;
        return root;
    }

    /// Must be called before anything else is written to the output between the last entry and [#finish(Object, long)], like
    /// the alternate branch of the root. If the node of the last entry is already written, this writes what must follow it.
    public void completeLastEntry() throws IOException
    {
        if (nodeCount > 0 && nodes[nodeCount - 1].written)
            completeTo(0);
    }

    /// Write the nodes still on the path, giving the root, which is the node of the empty key, the content `rootContent`
    /// and the alternate branch at `alternateBranch` (0 for none), like the root of a deletion-aware trie. No entry
    /// can have been added for the empty key. Returns the position of the root, which is where the output is left.
    public long finish(T rootContent, long alternateBranch) throws IOException
    {
        if (reverseOrder)
            throw new IllegalStateException("A root with content is only written in forward order");
        if (keyLength >= 0)
            completeTo(0);
        PathNode root = nodeCount > 0 ? nodes[--nodeCount] : null;
        assert nodeCount == 0 && (root == null || root.depth == 0);
        if (root != null && (root.written || root.contentStart >= 0))
            throw new IllegalStateException("The root of a trie with root content cannot be given an entry of its own");
        boolean hasChildren = root != null && root.childCount > 0;
        if (hasChildren)
            writeChildren(root);
        if (isCompact && !hasChildren && alternateBranch <= 0)
        {
            long start = out.position();
            serializer.serialize(out, rootContent);
            OnDiskCompactNodes.writeLeafEnd(out, Math.toIntExact(out.position() - start), false, key, 0, 0);
        }
        else
        {
            OnDiskWriteNodeType.writePayload(out, serializer, rootContent, null, alternateBranch, hasChildren);
        }
        assert contentBuffer == null || contentBuffer.getLength() == 0;
        keyLength = -1;
        return out.position();
    }

    /// Write the nodes still on the path to `tailOut`, whose position must continue from where the output is, as
    /// [#finish] would, without changing this writer, which can carry on adding entries. The nodes written so far and
    /// the ones written to `tailOut` together form the trie of the entries added so far. Only for writers that hold
    /// no staged content, i.e. whose entries are all leaves or branches. `lastEntries` can add entries that only the
    /// partial trie gets. Returns the position of the root, or 0 if no entry was added.
    public long finishPartial(DataOutputPlus tailOut, @Nullable EntryAdder<T> lastEntries) throws IOException
    {
        if (reverseOrder)
            throw new IllegalStateException("A partial trie is only written in forward order");
        if (hasStagedContent())
            throw new IllegalStateException("Cannot write a partial trie while content is staged");
        try (ForwardOnDiskTrieWriter<T> copy = new ForwardOnDiskTrieWriter<>(tailOut, serializer))
        {
            copy.restorePath(markPath());
            if (lastEntries != null)
                lastEntries.addTo(copy);
            return copy.finish();
        }
    }

    private boolean hasStagedContent()
    {
        for (int i = 0; i < nodeCount; ++i)
        {
            if (nodes[i].contentStart >= 0 || nodes[i].content != null)
                return true;
        }
        return false;
    }

    /// Adds entries to a writer.
    public interface EntryAdder<T>
    {
        void addTo(ForwardOnDiskTrieWriter<T> writer) throws IOException;
    }

    /// The state of the path of a writer, to go back to with [#restorePath].
    public static final class PathMark
    {
        private final byte[] key;
        private final int keyLength;
        private final PathNode[] nodes;

        private PathMark(byte[] key, int keyLength, PathNode[] nodes)
        {
            this.key = key;
            this.keyLength = keyLength;
            this.nodes = nodes;
        }
    }

    /// Records the path of this writer, so that the entries added after it can be dropped with [#restorePath] once
    /// the output is truncated back to where it is now. Only for writers that hold no staged content.
    public PathMark markPath()
    {
        if (hasStagedContent())
            throw new IllegalStateException("Cannot mark the path of a writer while content is staged");
        PathNode[] copies = new PathNode[nodeCount];
        for (int i = 0; i < nodeCount; ++i)
        {
            copies[i] = new PathNode();
            copies[i].copyFrom(nodes[i]);
        }
        return new PathMark(Arrays.copyOf(key, key.length), keyLength, copies);
    }

    /// Goes back to the path recorded by [#markPath]. The caller must truncate the output to where it was then.
    public void restorePath(PathMark mark)
    {
        if (contentBuffer != null)
            contentBuffer.truncateTo(0);
        key = Arrays.copyOf(mark.key, mark.key.length);
        keyLength = mark.keyLength;
        if (nodes.length < Math.max(mark.nodes.length, 1))
            nodes = Arrays.copyOf(nodes, Math.max(mark.nodes.length, 1));
        for (int i = 0; i < mark.nodes.length; ++i)
        {
            if (nodes[i] == null)
                nodes[i] = new PathNode();
            nodes[i].copyFrom(mark.nodes[i]);
        }
        nodeCount = mark.nodes.length;
    }

    @Override
    public void close()
    {
        if (contentBuffer != null)
            contentBuffer.close();
    }
}
