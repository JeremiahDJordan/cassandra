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

/// The leaf, chain and sparse nodes of the compact node format: what their codes mean, and how they are written. See "Compact nodes"
/// in [OnDiskTrie.md](./OnDiskTrie.md).
final class OnDiskCompactNodes
{
    /// The byte that a leaf can leave out at the start of its content.
    static final int OMITTED_BYTE = 0x48;

    // Leaves without a path have the length of their content in the code. The code of the ones with all of their content is
    // that length, so that the code can be read as a variable-length integer.
    static final int MAX_LENGTH_IN_CODE = 15;
    private static final int PLAIN_LEAF_CODES = 0;
    private static final int PLAIN_OMITTING_LEAF_CODES = PLAIN_LEAF_CODES + MAX_LENGTH_IN_CODE + 1;

    // Leaves with a path. Each kind has a range of codes for the length of the path, the last of which stands for a length in
    // the byte before the code.
    private static final int PATH_LEAF_CODES = PLAIN_OMITTING_LEAF_CODES + MAX_LENGTH_IN_CODE + 1;
    private static final int KIND_WHOLE = 0;
    private static final int KIND_OMITTING = 3;
    /// Leaves with nothing but the omitted byte as their content, which only exist with a terminator.
    private static final int KIND_EMPTY = 5;
    /// The number of codes of each kind, and the first of them.
    private static final int[] CODES_OF_KIND = { 4, 6, 8, 4, 14, 16, 12, 16 };
    private static final int[] FIRST_CODE_OF_KIND = new int[CODES_OF_KIND.length];

    static final int CHAIN_CODES = 0x70;
    static final int CHAIN_LENGTHS_IN_CODE = 15;
    static final int CHAIN_CODES_END = CHAIN_CODES + CHAIN_LENGTHS_IN_CODE + 1;

    // Sparse nodes: 10nbllll with distances of 1 or 2 bytes, 110000nb with 3 or 4, where n is set if the last child is next to
    // the node and not the first. All ones in l, or no l, stands for a length in the byte before the code.
    private static final int SPARSE_CODES = 0x80;
    static final int WIDE_SPARSE_CODES = 0xC0;
    static final int SPARSE_LENGTHS_IN_CODE = 15;
    private static final int SPARSE_CODES_END = WIDE_SPARSE_CODES + 4;
    /// The most children of a sparse node, less two like the lengths above.
    static final int MAX_SPARSE_LENGTH = 30;

    private static final int RELAY_CODES = 0xF8;

    static final int MAX_CHAIN_LENGTH = 256;
    static final int MAX_LEAF_PATH_LENGTH = 255;

    // What a leaf code stands for, in LEAVES.
    static final int LENGTH_IN_BYTE = 0xFF;
    static final int PATH_LENGTH_MASK = 0xFF;
    static final int TERMINATOR_SHIFT = 8;
    static final int TERMINATOR_MASK = 3;
    static final int OMITS_BYTE = 1 << 10;
    static final int HAS_CONTENT_LENGTH = 1 << 11;
    static final int CONTENT_LENGTH_SHIFT = 16;
    static final int[] LEAVES = new int[CHAIN_CODES];

    static
    {
        for (int length = 0; length <= MAX_LENGTH_IN_CODE; ++length)
        {
            LEAVES[PLAIN_LEAF_CODES + length] = length << CONTENT_LENGTH_SHIFT;
            LEAVES[PLAIN_OMITTING_LEAF_CODES + length] = length << CONTENT_LENGTH_SHIFT | OMITS_BYTE;
        }
        int code = PATH_LEAF_CODES;
        for (int kind = 0; kind < CODES_OF_KIND.length; ++kind)
        {
            FIRST_CODE_OF_KIND[kind] = code;
            int terminator = kind >= KIND_EMPTY + 1 ? kind - KIND_EMPTY : kind % 3;
            int info = terminator << TERMINATOR_SHIFT
                       | (kind >= KIND_OMITTING ? OMITS_BYTE : 0)
                       | (kind <= KIND_EMPTY ? HAS_CONTENT_LENGTH : 0);
            int last = CODES_OF_KIND[kind] - 1;
            for (int length = 0; length <= last; ++length)
                LEAVES[code++] = info | (length < last ? length : LENGTH_IN_BYTE);
        }
        assert code == CHAIN_CODES;
    }

    private OnDiskCompactNodes()
    {
    }

    /// Write what follows the content of a leaf, `contentLength` bytes that end at the current position and do not include the
    /// omitted byte, together with the path `path[start, end)` that leads to it. What doesn't fit the leaf is in chain nodes.
    static void writeLeafEnd(DataOutputPlus out, int contentLength, boolean omitsByte, byte[] path, int start, int end) throws IOException
    {
        int length = end - start;
        if (length == 0 && contentLength <= MAX_LENGTH_IN_CODE)
        {
            out.writeByte((omitsByte ? PLAIN_OMITTING_LEAF_CODES : PLAIN_LEAF_CODES) + contentLength);
            return;
        }

        // A multi-component byte-comparable value ends in 38, after 00 if its last component is of variable length.
        int terminator = 0;
        if (length > 0 && path[end - 1] == 0x38)
            terminator = length > 1 && path[end - 2] == 0 ? 2 : 1;
        int kind;
        // What comes before the path, if it is one byte, which is written with it.
        int before = -1;
        if (omitsByte && contentLength == 0 && terminator > 0)
        {
            kind = KIND_EMPTY + terminator;
        }
        else
        {
            kind = (omitsByte ? KIND_OMITTING : KIND_WHOLE) + terminator;
            if (contentLength < 0x80)
                before = contentLength;
            else
                OnDiskBaseTrieWriter.writeReversedVint(out, contentLength);
        }

        int stored = Math.min(length - terminator, MAX_LEAF_PATH_LENGTH);
        int storedStart = end - terminator - stored;
        writeBytesAndCode(out, before, path, storedStart, stored, FIRST_CODE_OF_KIND[kind], CODES_OF_KIND[kind] - 1, stored);
        if (storedStart > start)
            writeChain(out, path, start, storedStart);
    }

    /// Write the node that lists the only child of a node, at `childPosition`, whose transition is the first of `transitions`.
    static void writeOnlyChild(DataOutputPlus out, long childPosition, byte[] transitions, long basePos) throws IOException
    {
        writeRelay(out, childPosition, basePos);
        writeChain(out, transitions, 0, 1);
    }

    /// Write a sparse node with the given children, in the order they were written, which is that of their transitions if
    /// `isForward` or else the reverse. Returns false if there are too many of them or they are too large for one.
    static boolean writeSparse(DataOutputPlus out, long[] positions, byte[] transitions, int count, long basePos, boolean isForward) throws IOException
    {
        if (count - 2 > MAX_SPARSE_LENGTH)
            return false;
        // The last child is taken to end where the node starts, with a relay to it there if it does not.
        long largest = basePos - positions[count - 2];
        for (int i = 1; i < count - 1; ++i)
            largest = Math.max(largest, positions[i] - positions[i - 1]);
        // Eight bytes for a relay in front.
        int bytes = OnDiskBaseTrieWriter.bytesFor(largest + (positions[count - 1] == basePos ? 0 : 1 + Long.BYTES));
        if (bytes > 4)
            return false;
        writeRelay(out, positions[count - 1], basePos);
        basePos = out.position();

        int length = count - 2;
        int near = isForward ? 1 : 0;
        int size = (count - 1) * bytes + count + 1;
        if (bytes <= 2 && size <= Long.BYTES)
        {
            // The same in one write. The code of nodes this small has the length.
            long node = 0;
            for (int i = 1; i < count; ++i)
            {
                int child = isForward ? count - i : i;
                long end = child == count - 1 ? basePos : positions[child];
                long distance = end - positions[child - 1];
                node = bytes == 1 ? node << 8 | distance : node << 16 | (distance & 0xFF) << 8 | distance >> 8;
            }
            for (int i = 0; i < count; ++i)
                node = node << 8 | transitions[isForward ? count - 1 - i : i] & 0xFF;
            node = node << 8 | SPARSE_CODES | near << 5 | bytes - 1 << 4 | length;
            out.writeMostSignificantBytes(node << (Long.BYTES - size) * 8, size);
            return true;
        }

        // From the last transition to the first.
        for (int i = 1; i < count; ++i)
        {
            int child = isForward ? count - i : i;
            long end = child == count - 1 ? basePos : positions[child];
            OnDiskBaseTrieWriter.writeReversedSized(out, end - positions[child - 1], bytes);
        }
        for (int i = 0; i < count; ++i)
            out.writeByte(transitions[isForward ? count - 1 - i : i]);

        if (bytes > 2 || length >= SPARSE_LENGTHS_IN_CODE)
            out.writeByte(length);
        out.writeByte(bytes > 2 ? WIDE_SPARSE_CODES | near << 1 | bytes - 3
                                : SPARSE_CODES | near << 5 | bytes - 1 << 4 | Math.min(length, SPARSE_LENGTHS_IN_CODE));
        return true;
    }

    /// Write a relay to `position` if that is not where the output is. The alternate branch of the root of a trie can be
    /// between the root and its children.
    private static void writeRelay(DataOutputPlus out, long position, long basePos) throws IOException
    {
        if (position == basePos)
            return;
        int bytes = OnDiskBaseTrieWriter.bytesFor(basePos - position);
        OnDiskBaseTrieWriter.writeReversedSized(out, basePos - position, bytes);
        out.writeByte(RELAY_CODES + bytes - 1);
    }

    /// Write the transitions `path[start, end)` as chain nodes, the deepest first.
    static void writeChain(DataOutputPlus out, byte[] path, int start, int end) throws IOException
    {
        while (end > start)
        {
            int length = Math.min(end - start, MAX_CHAIN_LENGTH);
            end -= length;
            writeBytesAndCode(out, -1, path, end, length, CHAIN_CODES, CHAIN_LENGTHS_IN_CODE, length - 1);
        }
    }

    /// Write the byte `before` if it is not negative, `bytes[start, start + length)` and the code `firstCode + n`, or if `n` is
    /// not below `inCode`, `n` as a byte and `firstCode + inCode`.
    private static void writeBytesAndCode(DataOutputPlus out, int before, byte[] bytes, int start, int length, int firstCode, int inCode, int n) throws IOException
    {
        boolean isInCode = n < inCode;
        int size = (before >= 0 ? 1 : 0) + length + 1;
        if (size <= Long.BYTES && isInCode)
        {
            long value = Math.max(before, 0);
            for (int i = 0; i < length; ++i)
                value = value << 8 | bytes[start + i] & 0xFF;
            value = value << 8 | firstCode + n;
            out.writeMostSignificantBytes(value << (Long.BYTES - size) * 8, size);
            return;
        }
        if (before >= 0)
            out.writeByte(before);
        out.write(bytes, start, length);
        if (!isInCode)
            out.writeByte(n);
        out.writeByte(firstCode + (isInCode ? n : inCode));
    }

    /// The table of the node types of the compact format by their codes, where bitmap, dense, prefix and relay nodes are
    /// the ones in `others`.
    static OnDiskReadNodeType[] nodeTypes(OnDiskReadNodeType[] others)
    {
        OnDiskReadNodeType[] types = Arrays.copyOf(others, others.length);
        Arrays.fill(types, 0, CHAIN_CODES, OnDiskReadNodeType.PATH_LEAF);
        Arrays.fill(types, CHAIN_CODES, CHAIN_CODES_END, OnDiskReadNodeType.FORWARD_CHAIN);
        Arrays.fill(types, SPARSE_CODES, SPARSE_CODES_END, OnDiskReadNodeType.SIZED_SPARSE);
        Arrays.fill(types, SPARSE_CODES_END, 0xE0, OnDiskReadNodeType.UNUSED);
        return types;
    }
}
