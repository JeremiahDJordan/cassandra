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

import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;

/// Writes a plain unordered trie in the on-disk trie format from entries given in strictly ascending key order,
/// without building the trie in memory first. The result reads back with `OnDiskTrie.open(buffer, deserializer,
/// version, false, root)` like the output of [OnDiskTrieWriter].
///
/// Each node is written as soon as the next key leaves its branch, so only the nodes on the path of the last key are
/// held, with their content and the positions of the children already written. The children of a node are thus written
/// in ascending order of their transitions, which puts the first child furthest from the node: a node with more than
/// one child is preceded by a relay to its first child (see [OnDiskWriteNodeType.WithRelay]), or is written as a dense
/// node, which points to all of its children.
public final class ForwardOnDiskTrieWriter<T>
{
    private static final class PathNode
    {
        int depth;
        /// Start of the node's content in [#content], or -1 if it has none.
        int contentStart = -1;
        int contentLength;
        long[] childPositions = new long[4];
        byte[] childTransitions = new byte[4];
        int childCount;

        void reset(int depth)
        {
            this.depth = depth;
            contentStart = -1;
            contentLength = 0;
            childCount = 0;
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
    private final DataOutputBuffer serializationBuffer = new DataOutputBuffer();

    /// The key of the last entry; its first [#keyLength] bytes, or none while the latter is -1.
    private byte[] key = new byte[64];
    private int keyLength = -1;

    private PathNode[] nodes = new PathNode[16];
    private int nodeCount = 0;

    /// The serialized content of the nodes on the path, which complete in the reverse order of their creation.
    private byte[] content = new byte[256];
    private int contentEnd = 0;
    private final OnDiskTrieWriter.DataSerializer<PathNode> contentWriter = (o, node) -> o.write(content, node.contentStart, node.contentLength);

    private long[] scratchPositions = new long[16];
    private byte[] scratchTransitions = new byte[16];

    public ForwardOnDiskTrieWriter(DataOutputPlus out, OnDiskTrieWriter.DataSerializer<T> serializer)
    {
        this.out = out;
        this.serializer = serializer;
    }

    /// Add the entry `key[0, keyLength)` with the given content, serialized by this writer's serializer.
    public void add(byte[] key, int keyLength, T value) throws IOException
    {
        serializationBuffer.clear();
        serializer.serialize(serializationBuffer, value);
        add(key, keyLength, serializationBuffer.getData(), 0, serializationBuffer.getLength());
    }

    /// Add the entry `key[0, keyLength)` with the content `raw[offset, offset + length)`, already in the form the
    /// serializer would give it.
    public void addRaw(byte[] key, int keyLength, ByteBuffer raw, int offset, int length) throws IOException
    {
        startEntry(key, keyLength);
        int start = reserveContent(length);
        ByteBufferUtil.copyBytes(raw, offset, content, start, length);
    }

    private void add(byte[] key, int keyLength, byte[] serialized, int offset, int length) throws IOException
    {
        startEntry(key, keyLength);
        int start = reserveContent(length);
        System.arraycopy(serialized, offset, content, start, length);
    }

    /// Check the order of the new key, complete the nodes the walk leaves for it, and place a node for it on the path.
    private void startEntry(byte[] newKey, int newLength) throws IOException
    {
        int common = 0;
        if (keyLength >= 0)
        {
            int limit = Math.min(keyLength, newLength);
            while (common < limit && key[common] == newKey[common])
                ++common;
            if (common == newLength || (common < keyLength && (key[common] & 0xFF) > (newKey[common] & 0xFF)))
                throw new IllegalArgumentException("Keys must be added in strictly ascending order");
            completeTo(common);
        }

        if (key.length < newLength)
            key = Arrays.copyOf(key, Math.max(newLength, key.length * 2));
        System.arraycopy(newKey, 0, key, 0, newLength);
        keyLength = newLength;
        pushNode(newLength);
    }

    private int reserveContent(int length)
    {
        PathNode node = nodes[nodeCount - 1];
        int start = contentEnd;
        if (content.length < start + length)
            content = Arrays.copyOf(content, Math.max(start + length, content.length * 2));
        node.contentStart = start;
        node.contentLength = length;
        contentEnd = start + length;
        return start;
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
        boolean hasChildren = node.childCount > 0;
        boolean hasContent = node.contentStart >= 0;
        assert hasChildren || hasContent;

        if (hasChildren)
            writeChildren(node);

        if (hasContent)
        {
            OnDiskWriteNodeType.writePayload(out, contentWriter, node, null, 0, hasChildren);
            assert contentEnd == node.contentStart + node.contentLength;
            contentEnd = node.contentStart;
        }
    }

    private void writeChildren(PathNode node) throws IOException
    {
        int count = node.childCount;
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
        long base = out.position();
        // The first child is written first, so of the others the furthest is the second.
        long furthest = count > 1 ? scratchPositions[count - 2] : base;
        long first = scratchPositions[count - 1];
        OnDiskWriteNodeType type = OnDiskWriteNodeType.selectChildrenType(base - furthest, base - first, count, false);
        type.writeChildren(out, scratchPositions, scratchTransitions, count, base);
    }

    /// Write the nodes still on the path. Returns the position of the root, which is where the output is left, or 0 if
    /// no entry was added.
    public long finish() throws IOException
    {
        if (keyLength < 0)
            return 0;
        long root = completeTo(-1);
        assert nodeCount == 0 && contentEnd == 0;
        keyLength = -1;
        return root;
    }
}
