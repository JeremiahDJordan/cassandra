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

package org.apache.cassandra.db.rows;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;

import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;

/// The cell that a cursor over an on-disk trie is at. It is the same object for all cells, so it is only valid until the
/// cursor moves. The value is copied from the file when [#value] is called, each time.
public final class CurrentCellData extends AbstractBufferCellData
{
    private DataInputPlus in;
    private long valuePosition;
    private int valueLength;
    private long timestamp;
    private int localDeletionTimeAsUnsignedInt;
    private int ttl;

    CurrentCellData set(DataInputPlus in, int valueLength, long timestamp, int localDeletionTimeAsUnsignedInt, int ttl)
    {
        this.in = in;
        this.valuePosition = OnDiskCursor.position(in);
        this.valueLength = valueLength;
        this.timestamp = timestamp;
        this.localDeletionTimeAsUnsignedInt = localDeletionTimeAsUnsignedInt;
        this.ttl = ttl;
        return this;
    }

    /// The cell as it is now, with its value.
    public CellData<?, ?> copy()
    {
        return new BufferCellData(value(), timestamp, localDeletionTime(), ttl, false);
    }

    @Override
    public ByteBuffer value()
    {
        if (valueLength == 0)
            return ByteBufferUtil.EMPTY_BYTE_BUFFER;
        try
        {
            TrieCellCodec.checkValueLength(valueLength);
            return OnDiskCursor.readAt(in, valuePosition, valueLength);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public int valueSize()
    {
        return valueLength;
    }

    @Override
    public boolean isCounterCell()
    {
        return false;
    }

    @Override
    public long timestamp()
    {
        return timestamp;
    }

    @Override
    public int ttl()
    {
        return ttl;
    }

    @Override
    public int localDeletionTimeAsUnsignedInt()
    {
        return localDeletionTimeAsUnsignedInt;
    }

    @Override
    public long unsharedHeapSize()
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public long unsharedHeapSizeExcludingData()
    {
        throw new UnsupportedOperationException();
    }
}
