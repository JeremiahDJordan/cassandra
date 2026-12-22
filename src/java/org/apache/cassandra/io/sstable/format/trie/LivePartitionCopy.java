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

package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.io.util.DataOutputPlus;

/// Copies what is below the root of a partition that has a [LiveSummary] from its frame (see [TrieTablePartitionIndex])
/// without walking it: the pointers of the trie are distances, so the bytes between the header of the frame and the content
/// of the root are the same branch wherever they are placed. The root to put above it must have the partition's
/// [org.apache.cassandra.db.rows.EncodingStats].
public final class LivePartitionCopy implements ForwardOnDiskTrieWriter.BranchWriter
{
    public interface Consumer
    {
        void accept(LivePartitionCopy copy) throws IOException;
    }

    private final TrieTableReader reader;
    private final OnDiskCursor<?> cursor;
    private final long frameStart;
    private final long trieStart;
    private final long childrenEnd;
    private final long root;
    private final int storedChecksum;

    /// The cursor must be positioned at the root of the partition. It remains owned by the caller, and must stay where it
    /// is until the copy is made.
    LivePartitionCopy(TrieTableReader reader, OnDiskCursor<?> cursor)
    {
        this.reader = reader;
        this.cursor = cursor;
        this.root = cursor.currentNodePosition();
        this.childrenEnd = cursor.currentNodeChildrenEnd();
        ByteBuffer trailer = read(root, TrieTablePartitionIndex.FRAME_TRAILER_SIZE);
        long frameLength = trailer.getLong();
        this.storedChecksum = trailer.getInt();
        this.frameStart = root - frameLength;
        this.trieStart = frameStart + TrieTablePartitionIndex.FRAME_HEADER_SIZE;
        if (trailer.getInt() != TrieTablePartitionIndex.FRAME_END_MAGIC || frameLength <= 0 || frameStart < 0 || trieStart >= childrenEnd)
            throw reader.corrupt(new IOException("Invalid TrieTable partition frame trailer at " + root));
    }

    private ByteBuffer read(long position, int length)
    {
        ByteBuffer data = cursor.dataAt(position, position + length);
        if (data.remaining() == length)
            return data;
        ByteBuffer copy = ByteBuffer.allocate(length);
        copy.put(data);
        while (copy.hasRemaining())
            copy.put(cursor.dataAt(position + copy.position(), position + length));
        copy.flip();
        return copy;
    }

    /// The number of bytes [#writeTo] writes.
    public long length()
    {
        return childrenEnd - trieStart;
    }

    /// Writes the branch. The checksum of the frame is checked once it is read, so nothing written can be used if this
    /// throws.
    @Override
    public void writeTo(DataOutputPlus out) throws IOException
    {
        CRC32C checksum = new CRC32C();
        copy(frameStart, trieStart, null, checksum);
        copy(trieStart, childrenEnd, out, checksum);
        copy(childrenEnd, root, null, checksum);
        if ((int) checksum.getValue() != storedChecksum)
            throw reader.corrupt(new IOException(String.format("TrieTable partition frame at %d has checksum 0x%08x, expected 0x%08x",
                                                               frameStart, (int) checksum.getValue(), storedChecksum)));
    }

    private void copy(long from, long to, @Nullable DataOutputPlus out, CRC32C checksum) throws IOException
    {
        long position = from;
        while (position < to)
        {
            ByteBuffer data = cursor.dataAt(position, to);
            position += data.remaining();
            if (out != null)
                out.write(data.duplicate());
            checksum.update(data);
        }
    }
}
