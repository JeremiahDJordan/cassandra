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

import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;

/// Copies what is below the root of a partition that has a [LiveSummary] from its frame (see [TrieTablePartitionIndex])
/// without walking it: the pointers of the trie are distances, so the bytes between the start of the frame and the content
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
    private final long childrenEnd;
    private final long root;

    /// The cursor must be positioned at the root of the partition. It remains owned by the caller, and must stay where it
    /// is until the copy is made.
    LivePartitionCopy(TrieTableReader reader, OnDiskCursor<?> cursor)
    {
        this.reader = reader;
        this.cursor = cursor;
        this.root = cursor.currentNodePosition();
        this.childrenEnd = cursor.currentNodeChildrenEnd();
        try
        {
            this.frameStart = FrameTrailer.readStart(trailer(), root);
            if (frameStart >= childrenEnd)
                throw new IOException("Invalid TrieTable partition frame trailer at " + root);
        }
        catch (IOException e)
        {
            throw reader.corrupt(e);
        }
    }

    /// What is after the root, as much of it as a trailer can take.
    private DataInputBuffer trailer()
    {
        int length = (int) Math.min(FrameTrailer.MAX_SIZE, reader.uncompressedLength() - root);
        return new DataInputBuffer(read(root, length), false);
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
        return childrenEnd - frameStart;
    }

    /// Writes the branch. The checksums of the chunks are checked as in other reads, by `crc_check_chance`.
    @Override
    public void writeTo(DataOutputPlus out) throws IOException
    {
        for (long position = frameStart; position < childrenEnd; )
        {
            ByteBuffer data = cursor.dataAt(position, childrenEnd);
            position += data.remaining();
            out.write(data);
        }
    }
}
