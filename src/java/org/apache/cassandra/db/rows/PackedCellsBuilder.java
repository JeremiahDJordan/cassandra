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
import java.nio.ByteBuffer;
import java.util.Arrays;

import javax.annotation.Nullable;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;

/// Collects the cells of a complex column in the order of their paths to write them as the payload of [PackedCells]. It can
/// be used for one column after the other.
public final class PackedCellsBuilder
{
    private int count;
    private boolean[] tombstones = new boolean[16];
    private long[] timestamps = new long[16];
    private long[] localDeletionTimes = new long[16];
    private int[] ttls = new int[16];
    /// Where the path and the value of each cell end in [#bytes]. The value follows the path.
    private int[] pathEnds = new int[16];
    private int[] valueEnds = new int[16];
    private byte[] bytes = new byte[512];
    private int length;
    private DeletionTime deletion = DeletionTime.LIVE;

    public void clear()
    {
        deletion = DeletionTime.LIVE;
        count = 0;
        length = 0;
    }

    public boolean isEmpty()
    {
        return count == 0 && deletion.isLive();
    }

    /// Sets the deletion of the column. The cells must be newer.
    public void setDeletion(DeletionTime deletion)
    {
        this.deletion = deletion;
    }

    public DeletionTime deletion()
    {
        return deletion;
    }

    public int count()
    {
        return count;
    }

    /// The length of the paths and values with one byte for each of their lengths, which the payload is close to. The same cells
    /// must always have the same size, whichever way they are written.
    public int size()
    {
        return length + 2 * count;
    }

    /// What [#size] would be with one more cell.
    public long sizeWith(int pathLength, int valueLength)
    {
        return (long) size() + pathLength + valueLength + 2;
    }

    /// Adds all of `cells`, and takes their deletion.
    public void addAll(PackedCells cells)
    {
        deletion = cells.deletion();
        for (PackedCells.Reader cell = cells.reader(); cell.next(); )
            add(cell);
    }

    public void add(PackedCells.Reader cell)
    {
        addTimes(cell.isTombstone, cell.timestamp, cell.localDeletionTime, cell.ttl);
        if (cell.valueStart == cell.pathStart + cell.pathLength)
        {
            addBytes(cell.data(), cell.pathStart, cell.pathLength + cell.valueLength);
            pathEnds[count] = length - cell.valueLength;
        }
        else
        {
            addBytes(cell.data(), cell.pathStart, cell.pathLength);
            pathEnds[count] = length;
            addBytes(cell.data(), cell.valueStart, cell.valueLength);
        }
        valueEnds[count++] = length;
    }

    public void add(ByteBuffer path, CellData<?, ?> cell)
    {
        addTimes(cell.isTombstone(), cell.timestamp(), cell.localDeletionTime(), cell.ttl());
        addBytes(path, path.position(), path.remaining());
        pathEnds[count] = length;
        ByteBuffer value = cell.buffer();
        addBytes(value, value.position(), value.remaining());
        valueEnds[count++] = length;
    }

    private void addTimes(boolean isTombstone, long timestamp, long localDeletionTime, int ttl)
    {
        if (count == timestamps.length)
        {
            int capacity = count * 2;
            tombstones = Arrays.copyOf(tombstones, capacity);
            timestamps = Arrays.copyOf(timestamps, capacity);
            localDeletionTimes = Arrays.copyOf(localDeletionTimes, capacity);
            ttls = Arrays.copyOf(ttls, capacity);
            pathEnds = Arrays.copyOf(pathEnds, capacity);
            valueEnds = Arrays.copyOf(valueEnds, capacity);
        }
        tombstones[count] = isTombstone;
        timestamps[count] = timestamp;
        localDeletionTimes[count] = localDeletionTime;
        ttls[count] = ttl;
    }

    private void addBytes(ByteBuffer from, int position, int count)
    {
        if (bytes.length - length < count)
            bytes = Arrays.copyOf(bytes, Math.max(length + count, bytes.length * 2));
        ByteBufferUtil.copyBytes(from, position, bytes, length, count);
        length += count;
    }

    private int start(int i)
    {
        return i == 0 ? 0 : valueEnds[i - 1];
    }

    /// The path of the cell `i`, valid until this is changed.
    public ByteBuffer path(int i)
    {
        return ByteBuffer.wrap(bytes, start(i), pathEnds[i] - start(i));
    }

    /// The cell `i`, whose value is valid until this is changed.
    public CellData<?, ?> cell(int i)
    {
        ByteBuffer value = ByteBuffer.wrap(bytes, pathEnds[i], valueEnds[i] - pathEnds[i]);
        return new BufferCellData(value, timestamps[i], localDeletionTimes[i], ttls[i], false);
    }

    public long timestamp(int i)
    {
        return timestamps[i];
    }

    public long localDeletionTime(int i)
    {
        return localDeletionTimes[i];
    }

    public int ttl(int i)
    {
        return ttls[i];
    }

    /// The length of all paths.
    public long pathSize()
    {
        long size = 0;
        for (int i = 0; i < count; i++)
            size += pathEnds[i] - start(i);
        return size;
    }

    /// The times of the first cell whose times take space, for the other cells of a row without a liveness, or null.
    @Nullable
    public LivenessInfo firstTimes(EncodingStats stats)
    {
        for (int i = 0; i < count; i++)
        {
            if (TrieCellCodec.hasTimes(tombstones[i], timestamps[i], localDeletionTimes[i], ttls[i], stats))
                return times(i);
        }
        return null;
    }

    /// The times of the cell `i` in the form of a liveness.
    public LivenessInfo times(int i)
    {
        return tombstones[i] ? LivenessInfo.create(timestamps[i], 0)
                             : LivenessInfo.withExpirationTime(timestamps[i], ttls[i], localDeletionTimes[i]);
    }

    /// Writes the payload for a row whose payload will have `rowTimes`, or null if they are not known.
    void writeTo(DataOutputPlus out, @Nullable LivenessInfo rowTimes, EncodingStats stats) throws IOException
    {
        boolean hasCommonTimes = true;
        int pathLength = count == 0 ? -1 : pathEnds[0];
        int valueLength = count == 0 ? -1 : valueEnds[0] - pathEnds[0];
        for (int i = 1; i < count; i++)
        {
            hasCommonTimes &= tombstones[i] == tombstones[0]
                              && timestamps[i] == timestamps[0]
                              && localDeletionTimes[i] == localDeletionTimes[0]
                              && ttls[i] == ttls[0];
            if (pathEnds[i] - valueEnds[i - 1] != pathLength)
                pathLength = -1;
            if (valueEnds[i] - pathEnds[i] != valueLength)
                valueLength = -1;
        }
        boolean hasOnlyRowTimes = hasCommonTimes && rowTimes != null && !rowTimes.isEmpty()
                                  && (count == 0
                                      || !tombstones[0]
                                         && timestamps[0] == rowTimes.timestamp()
                                         && ttls[0] == rowTimes.ttl()
                                         && localDeletionTimes[0] == rowTimes.localExpirationTime());
        int pathCode = PackedCells.lengthCode(pathLength);
        int valueCode = PackedCells.lengthCode(valueLength);
        out.writeByte(TrieCellCodec.TYPE_PACKED_CELLS
                      | (hasOnlyRowTimes ? PackedCells.HAS_ONLY_ROW_TIMES : 0)
                      | pathCode << PackedCells.PATH_LENGTH_SHIFT
                      | valueCode);
        out.writeUnsignedVInt32(count << 1 | (deletion.isLive() ? 0 : 1));
        if (!deletion.isLive())
            PackedCells.writeDeletion(deletion, stats, rowTimes, out);
        for (int i = 0; i < count; i++)
        {
            if (!hasOnlyRowTimes && (i == 0 || !hasCommonTimes))
                TrieCellCodec.serializeCellHeader(hasCommonTimes ? PackedCells.IS_COMMON_HEADER : 0,
                                                  tombstones[i], timestamps[i], localDeletionTimes[i], ttls[i], rowTimes, stats, out);
            int start = start(i);
            if (pathCode == 0)
                out.writeUnsignedVInt32(pathEnds[i] - start);
            if (pathCode != 0 && valueCode != 0)
            {
                out.write(bytes, start, valueEnds[i] - start);
                continue;
            }
            out.write(bytes, start, pathEnds[i] - start);
            if (valueCode == 0)
                out.writeUnsignedVInt32(valueEnds[i] - pathEnds[i]);
            out.write(bytes, pathEnds[i], valueEnds[i] - pathEnds[i]);
        }
    }
}
