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
    private final FrameTrailer trailerFormat;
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
        this.trailerFormat = FrameTrailer.of(reader.dataFileHandle());
        try
        {
            this.frameStart = trailerFormat.readStart(trailer(), root);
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
        int length = (int) Math.min(trailerFormat.maxSize(), reader.uncompressedLength() - root);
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

    /// Writes the branch. If the frame has a checksum, that is checked once it is read, so nothing written can be used if
    /// this throws. The checksums of the chunks of compressed data are checked as in other reads, by `crc_check_chance`.
    @Override
    public void writeTo(DataOutputPlus out) throws IOException
    {
        if (!trailerFormat.hasChecksum)
        {
            copy(frameStart, childrenEnd, out, null);
            return;
        }
        CRC32C checksum = new CRC32C();
        copy(frameStart, childrenEnd, out, checksum);
        copy(childrenEnd, root, null, checksum);
        try
        {
            trailerFormat.check(trailer(), frameStart, root, checksum);
        }
        catch (IOException e)
        {
            throw reader.corrupt(e);
        }
    }

    private void copy(long from, long to, @Nullable DataOutputPlus out, @Nullable CRC32C checksum) throws IOException
    {
        long position = from;
        while (position < to)
        {
            ByteBuffer data = cursor.dataAt(position, to);
            position += data.remaining();
            if (out != null)
                out.write(data.duplicate());
            if (checksum != null)
                checksum.update(data);
        }
    }
}
