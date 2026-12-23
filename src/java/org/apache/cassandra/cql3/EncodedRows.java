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

package org.apache.cassandra.cql3;

import java.nio.ByteBuffer;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.List;

import io.netty.buffer.ByteBuf;

/// Rows of a [ResultSet] that are kept in the encoding in which [ResultSet.Codec] sends them. The values are only decoded
/// if something else reads the list.
public final class EncodedRows extends AbstractList<List<ByteBuffer>>
{
    private final int rowCount;
    private final int columnCount;
    /// The encoded rows in order. A row is not split between two buffers, which are all on the heap.
    private final List<ByteBuffer> buffers;
    private final int encodedSize;
    private final int lastRowSize;
    private List<List<ByteBuffer>> decoded;

    public EncodedRows(int rowCount, int columnCount, int lastRowSize, List<ByteBuffer> buffers)
    {
        this.rowCount = rowCount;
        this.columnCount = columnCount;
        this.lastRowSize = lastRowSize;
        this.buffers = buffers;
        int size = 0;
        for (int i = 0; i < buffers.size(); i++)
            size += buffers.get(i).remaining();
        this.encodedSize = size;
    }

    @Override
    public int size()
    {
        return rowCount;
    }

    @Override
    public List<ByteBuffer> get(int index)
    {
        if (decoded == null)
            decoded = decode();
        return decoded.get(index);
    }

    /// The size of the values.
    public long dataSize()
    {
        return encodedSize - 4L * columnCount * rowCount;
    }

    /// The size of the values in all rows but the last.
    public long dataSizeBeforeLastRow()
    {
        return rowCount == 0 ? 0 : dataSize() - (lastRowSize - 4L * columnCount);
    }

    int encodedSize()
    {
        return encodedSize;
    }

    void writeTo(ByteBuf dest)
    {
        for (int i = 0; i < buffers.size(); i++)
        {
            ByteBuffer buffer = buffers.get(i);
            dest.writeBytes(buffer.array(), buffer.arrayOffset() + buffer.position(), buffer.remaining());
        }
    }

    private List<List<ByteBuffer>> decode()
    {
        List<List<ByteBuffer>> rows = new ArrayList<>(rowCount);
        for (int i = 0; i < buffers.size(); i++)
        {
            ByteBuffer buffer = buffers.get(i).duplicate();
            while (buffer.hasRemaining())
            {
                List<ByteBuffer> row = new ArrayList<>(columnCount);
                for (int c = 0; c < columnCount; c++)
                    row.add(readValue(buffer));
                rows.add(row);
            }
        }
        return rows;
    }

    private static ByteBuffer readValue(ByteBuffer buffer)
    {
        int length = buffer.getInt();
        if (length < 0)
            return null;
        ByteBuffer value = buffer.slice();
        value.limit(length);
        buffer.position(buffer.position() + length);
        return value;
    }
}
