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

package org.apache.cassandra.index.sai.disk.json;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.io.util.LoadedPages;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FastByteOperations;

/**
 * One page of the keys of the rows, in memory. Partitions and rows are numbered from 0 on in each page.
 * <p>
 * In a table without clustering columns each row is a partition, with no deletion time or clustering stored.
 */
final class RowKeysPage
{
    static final int BYTES = 4096;
    /**
     * The length, the number of the first row, how many rows and how many partitions there are, the smallest write time, the bytes
     * that the others have more than that, and flags with the bytes by which the oldest time of a row is less than its own.
     */
    static final int HEADER_BYTES = 2 * Integer.BYTES + 2 * Short.BYTES + Long.BYTES + 2;
    static final int PLACE_OF_LENGTH = 0;
    static final int PLACE_OF_FIRST_ROW = Integer.BYTES;
    static final int PLACE_OF_ROWS = 2 * Integer.BYTES;
    static final int PLACE_OF_PARTITIONS = PLACE_OF_ROWS + Short.BYTES;
    static final int PLACE_OF_MIN_TIMESTAMP = PLACE_OF_PARTITIONS + Short.BYTES;
    static final int PLACE_OF_TIME_BYTES = PLACE_OF_MIN_TIMESTAMP + Long.BYTES;
    static final int PLACE_OF_FLAGS = PLACE_OF_TIME_BYTES + 1;

    static final int FLAG_CONTINUED = 1;
    static final int FLAG_HAS_CLUSTERINGS = 2;
    static final int FLAG_HAS_DELETIONS = 4;
    /** Above the flags. */
    static final int SHIFT_OF_AGE_BYTES = 4;

    /** The first row in the page and the token of a partition without a deletion time. */
    static final int PARTITION_BYTES = Short.BYTES + Long.BYTES;
    /** The first row in the page, the token and the time of the deletion. */
    static final int PARTITION_WITH_DELETION_BYTES = Short.BYTES + 2 * Long.BYTES;
    static final int HASH_BYTES = 6;
    static final long HASH_MASK = 0xFFFF_FFFF_FFFFL;
    /** The clustering of each of so many rows is whole, as that of the first one of a partition. The others leave out what they share with the row before. */
    static final int ROWS_BETWEEN_WHOLE = 16;
    static final int MAX_SHARED = 255;

    private final int maxBytes;
    private final boolean expectedClusterings;
    private Rebufferer.BufferHolder holder = Rebufferer.EMPTY;
    private ByteBuffer page = ByteBufferUtil.EMPTY_BYTE_BUFFER;
    private int base;
    @Nullable
    private ByteBuffer copy;
    private int length;
    private int firstRow;
    private int rows;
    private int partitions;
    private long minTimestamp;
    private int timeBytes;
    private long timeMask;
    private int ageBytes;
    private long ageMask;
    private boolean isContinued;
    private boolean hasClusterings;
    private boolean hasDeletions;
    private int endBytes;
    private int partitionFixedBytes;
    private int partitionStride;
    private int rowStride;
    private int startOfRows;
    private int startOfKeys;
    private int startOfClusterings;

    /** Of the row that was read last. */
    private byte[] clustering = new byte[64];
    private int clusteringLength;
    private int rowOfClustering = -1;
    /** Scratch for comparing a raw key against a shortened {@link WholeKey} bound. */
    @Nullable
    private ByteCollector escaped;

    /**
     * @param maxBytes of the longest page in the file
     */
    RowKeysPage(int maxBytes, boolean expectedClusterings)
    {
        this.maxBytes = maxBytes;
        this.expectedClusterings = expectedClusterings;
    }

    /**
     * @return how many bytes the end of a key or of a clustering has in a page of this length
     */
    static int endBytes(int length)
    {
        return length <= 1 << Short.SIZE ? Short.BYTES : Integer.BYTES;
    }

    void release()
    {
        holder.release();
        holder = Rebufferer.EMPTY;
        page = ByteBufferUtil.EMPTY_BYTE_BUFFER;
        base = 0;
        length = 0;
        rowOfClustering = -1;
    }

    /**
     * @param input of the file
     * @param place of the page in the file
     * @param end of the pages in the file
     * @return whether the page is as it was written. If not, nothing else may be asked
     */
    boolean read(Rebufferer input, long place, long end)
    {
        if (place % BYTES != 0 || place < BYTES || place + BYTES > end)
        {
            release();
            return false;
        }
        Rebufferer.BufferHolder first;
        ByteBuffer buf;
        int offset;
        if (holder != Rebufferer.EMPTY && place >= holder.offset() && place + BYTES <= holder.offset() + page.limit())
        {
            first = holder;
            buf = page;
            offset = (int) (place - first.offset());
            holder = Rebufferer.EMPTY;
            page = ByteBufferUtil.EMPTY_BYTE_BUFFER;
            base = 0;
            length = 0;
            rowOfClustering = -1;
        }
        else
        {
            release();
            first = input.rebuffer(place);
            buf = first.buffer();
            offset = (int) (place - first.offset());
            if (offset < 0 || offset + BYTES > buf.limit())
            {
                first.release();
                return false;
            }
            buf.order(ByteOrder.LITTLE_ENDIAN);
        }
        int bytes = buf.getInt(offset + PLACE_OF_LENGTH);
        if (bytes < BYTES || bytes % BYTES != 0 || bytes > maxBytes || bytes > end - place)
        {
            first.release();
            return false;
        }
        if (offset + bytes <= buf.limit())
        {
            holder = first;
            page = buf;
            base = offset;
        }
        else if (!copyPage(input, first, buf, offset, place, bytes))
        {
            return false;
        }

        int parsedTimeBytes = page.get(base + PLACE_OF_TIME_BYTES);
        int flags = page.get(base + PLACE_OF_FLAGS) & 0xFF;
        boolean parsedClusterings = (flags & FLAG_HAS_CLUSTERINGS) != 0;
        int parsedAgeBytes = flags >>> SHIFT_OF_AGE_BYTES;
        if (parsedTimeBytes < 0 || parsedTimeBytes > Long.BYTES || parsedAgeBytes > Long.BYTES || parsedClusterings != expectedClusterings)
        {
            release();
            return false;
        }

        length = bytes;
        firstRow = page.getInt(base + PLACE_OF_FIRST_ROW);
        rows = page.getShort(base + PLACE_OF_ROWS) & 0xFFFF;
        partitions = page.getShort(base + PLACE_OF_PARTITIONS) & 0xFFFF;
        minTimestamp = page.getLong(base + PLACE_OF_MIN_TIMESTAMP);
        timeBytes = parsedTimeBytes;
        timeMask = maskOf(timeBytes);
        ageBytes = parsedAgeBytes;
        ageMask = maskOf(ageBytes);
        isContinued = (flags & FLAG_CONTINUED) != 0;
        hasClusterings = parsedClusterings;
        hasDeletions = (flags & FLAG_HAS_DELETIONS) != 0;
        endBytes = endBytes(length);
        if (hasClusterings)
        {
            partitionFixedBytes = hasDeletions ? PARTITION_WITH_DELETION_BYTES : PARTITION_BYTES;
            partitionStride = partitionFixedBytes + endBytes;
            rowStride = timeBytes + ageBytes + HASH_BYTES + endBytes;
            startOfRows = HEADER_BYTES + partitions * partitionStride;
            startOfKeys = startOfRows + rows * rowStride;
            startOfClusterings = keyEnd(partitions - 1);
        }
        else
        {
            partitionFixedBytes = 0;
            partitionStride = 0;
            rowStride = Long.BYTES + timeBytes + ageBytes + HASH_BYTES + endBytes;
            startOfRows = HEADER_BYTES;
            startOfKeys = HEADER_BYTES + rows * rowStride;
            startOfClusterings = length;
        }
        if (partitions <= 0 || startOfKeys > length || startOfClusterings > length)
        {
            release();
            return false;
        }
        return true;
    }

    private boolean copyPage(Rebufferer input, Rebufferer.BufferHolder first, ByteBuffer buf, int offset, long place, int bytes)
    {
        int copied = Math.min(bytes, buf.limit() - offset);
        byte[] dst;
        try
        {
            if (copy == null || copy.capacity() < bytes)
                copy = ByteBuffer.allocate(bytes).order(ByteOrder.LITTLE_ENDIAN);
            dst = copy.array();
            FastByteOperations.copy(buf, offset, dst, 0, copied);
        }
        finally
        {
            first.release();
        }
        while (copied < bytes)
        {
            Rebufferer.BufferHolder next = readNext(input, place + copied, place + bytes);
            try
            {
                ByteBuffer nextBuf = next.buffer();
                int nextOff = (int) (place + copied - next.offset());
                int take = Math.min(bytes - copied, nextBuf.limit() - nextOff);
                if (nextOff < 0 || take <= 0)
                    return false;
                FastByteOperations.copy(nextBuf, nextOff, dst, copied, take);
                copied += take;
            }
            finally
            {
                next.release();
            }
        }
        page = copy;
        base = 0;
        return true;
    }

    /**
     * @param end of the page, up to which it is asked for if this chunk is missing
     */
    private static Rebufferer.BufferHolder readNext(Rebufferer input, long position, long end)
    {
        try
        {
            return input.rebuffer(position);
        }
        catch (LoadedPages.NotLoadedException e)
        {
            throw e.upTo(end);
        }
    }

    ByteBuffer keySlice(int partition)
    {
        ByteBuffer slice = page.duplicate();
        slice.limit(base + keyEnd(partition)).position(base + keyStart(partition));
        return slice;
    }

    int length()
    {
        return length;
    }

    /**
     * @return the number of the first row in the segment
     */
    int firstRow()
    {
        return firstRow;
    }

    int rows()
    {
        return rows;
    }

    int partitions()
    {
        return partitions;
    }

    /**
     * @return whether the first partition is the last one of the page before
     */
    boolean isContinued()
    {
        return isContinued;
    }

    private int partitionOffset(int partition)
    {
        return HEADER_BYTES + partition * partitionStride;
    }

    /**
     * @return the first row of a partition in this page
     */
    int firstRow(int partition)
    {
        return hasClusterings ? page.getShort(base + partitionOffset(partition)) & 0xFFFF : partition;
    }

    /**
     * @return the row after the last one of the partition in this page
     */
    int endRow(int partition)
    {
        if (!hasClusterings)
            return partition + 1;
        return partition + 1 == partitions ? rows : firstRow(partition + 1);
    }

    long token(int partition)
    {
        return hasClusterings ? page.getLong(base + partitionOffset(partition) + Short.BYTES) : page.getLong(base + HEADER_BYTES + partition * rowStride);
    }

    long deletion(int partition)
    {
        return hasDeletions ? page.getLong(base + partitionOffset(partition) + Short.BYTES + Long.BYTES) : RowKeysReader.NO_DELETION;
    }

    private int end(int place)
    {
        return endBytes == Short.BYTES ? page.getShort(base + place) & 0xFFFF : page.getInt(base + place);
    }

    int keyStart(int partition)
    {
        return partition == 0 ? startOfKeys : keyEnd(partition - 1);
    }

    int keyEnd(int partition)
    {
        if (partition < 0)
            return startOfKeys;
        int offset = hasClusterings
                     ? partitionOffset(partition) + partitionFixedBytes
                     : placeOfTime(partition) + timeBytes + ageBytes + HASH_BYTES;
        return startOfKeys + end(offset);
    }

    ByteBuffer key(int partition)
    {
        int start = keyStart(partition);
        int len = keyEnd(partition) - start;
        byte[] bytes = new byte[len];
        FastByteOperations.copy(page, base + start, bytes, 0, len);
        return ByteBuffer.wrap(bytes);
    }

    /**
     * @return the partition that has the row
     */
    int partitionOf(int row)
    {
        if (!hasClusterings)
            return row;
        int low = 0;
        int high = partitions - 1;
        while (low < high)
        {
            int middle = (low + high + 1) >>> 1;
            // those without rows begin with the row of the next one
            if (firstRow(middle) <= row)
                low = middle;
            else
                high = middle - 1;
        }
        return low;
    }

    private int rowOffset(int row)
    {
        return startOfRows + row * rowStride;
    }

    long timestamp(int row)
    {
        return minTimestamp + (page.getLong(base + placeOfTime(row)) & timeMask);
    }

    /**
     * @return the least time of anything in the row
     */
    long oldestTimestamp(int row)
    {
        return timestamp(row) - (page.getLong(base + placeOfTime(row) + timeBytes) & ageMask);
    }

    private int placeOfTime(int row)
    {
        return hasClusterings ? rowOffset(row) : HEADER_BYTES + row * rowStride + Long.BYTES;
    }

    private static long maskOf(int bytes)
    {
        return bytes == 0 ? 0L : -1L >>> (Long.SIZE - bytes * Byte.SIZE);
    }

    long hash(int row)
    {
        return page.getLong(base + placeOfTime(row) + timeBytes + ageBytes) & HASH_MASK;
    }

    private int clusteringStart(int row)
    {
        return row == 0 ? startOfClusterings : clusteringEnd(row - 1);
    }

    private int clusteringEnd(int row)
    {
        return startOfClusterings + end(rowOffset(row) + timeBytes + ageBytes + HASH_BYTES);
    }

    ByteBuffer clustering(int row, int partition)
    {
        if (!hasClusterings)
            return ByteBufferUtil.EMPTY_BYTE_BUFFER;
        readClustering(row, firstRow(partition));
        return ByteBuffer.wrap(Arrays.copyOf(clustering, clusteringLength));
    }

    byte[] readClusteringArray(int row, int partition)
    {
        readClustering(row, firstRow(partition));
        return clustering;
    }

    int clusteringLength()
    {
        return clusteringLength;
    }

    private void readClustering(int row, int firstOfPartition)
    {
        if (rowOfClustering == row)
            return;
        int from = Math.max(firstOfPartition, row / ROWS_BETWEEN_WHOLE * ROWS_BETWEEN_WHOLE);
        if (rowOfClustering >= from && rowOfClustering < row)
            from = rowOfClustering + 1;
        for (int next = from; next <= row; next++)
        {
            int start = clusteringStart(next);
            int shared = page.get(base + start++) & 0xFF;
            int rest = clusteringEnd(next) - start;
            if (clustering.length < shared + rest)
                clustering = Arrays.copyOf(clustering, Math.max(shared + rest, 2 * clustering.length));
            FastByteOperations.copy(page, base + start, clustering, shared, rest);
            clusteringLength = shared + rest;
        }
        rowOfClustering = row;
    }

    private int compareUnsigned(int start, int len, ByteBuffer other)
    {
        if (other.hasArray())
            return FastByteOperations.compareUnsigned(page, base + start, len, other.array(), other.arrayOffset() + other.position(), other.remaining());
        ByteBuffer slice = page.duplicate();
        slice.limit(base + start + len).position(base + start);
        return FastByteOperations.compareUnsigned(slice, other);
    }

    private int comparePartitionKey(int partition, long token, ByteBuffer key)
    {
        int order = Long.compare(token(partition), token);
        if (order != 0)
            return order;
        int start = keyStart(partition);
        return compareUnsigned(start, keyEnd(partition) - start, key);
    }

    private int compareStart(int partition, long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering, boolean isAfterPartition)
    {
        if (key == null)
            return token(partition) < token ? -1 : 1;
        int order = comparePartitionKey(partition, token, key);
        if (order != 0)
            return order;
        if (isAfterPartition || clustering != null)
            return -1;
        return 0;
    }

    int compare(int row, int partition, long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering, boolean isAfterPartition)
    {
        if (key == null)
            return token(partition) < token ? -1 : 1;
        int order = comparePartitionKey(partition, token, key);
        if (order != 0)
            return order;
        if (isAfterPartition)
            return -1;
        if (!hasClusterings)
            return 0;
        if (clustering == null)
            return 1;
        readClustering(row, firstRow(partition));
        return FastByteOperations.compareUnsigned(this.clustering, 0, clusteringLength, clustering);
    }

    /**
     * @return the order of the first partition, or of the first row if the partition has others before it, and the place
     */
    int compareFirst(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering, boolean isAfterPartition)
    {
        if (!hasClusterings)
            return compare(0, 0, token, key, clustering, isAfterPartition);
        return isContinued ? compare(0, 0, token, key, clustering, isAfterPartition) : compareStart(0, token, key, clustering, isAfterPartition);
    }

    /**
     * @return the order of the last row, or of the last partition if it has none here, and the place
     */
    int compareLast(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering, boolean isAfterPartition)
    {
        if (!hasClusterings)
            return compare(rows - 1, rows - 1, token, key, clustering, isAfterPartition);
        int partition = partitions - 1;
        return firstRow(partition) == rows ? compareStart(partition, token, key, clustering, isAfterPartition) : compare(rows - 1, partition, token, key, clustering, isAfterPartition);
    }

    /**
     * @return the partition with the key, or -1
     */
    int findPartition(long token, ByteBuffer key)
    {
        int low = 0;
        int high = partitions - 1;
        while (low <= high)
        {
            int middle = (low + high) >>> 1;
            int order = comparePartitionKey(middle, token, key);
            if (order < 0)
                low = middle + 1;
            else if (order > 0)
                high = middle - 1;
            else
                return middle;
        }
        return -1;
    }

    /**
     * @return the row with the key and clustering in this page, or -1
     */
    int findRow(long token, ByteBuffer key, ByteBuffer clustering)
    {
        if (!hasClusterings)
            return findPartition(token, key);
        int partition = findPartition(token, key);
        if (partition < 0)
            return -1;
        int first = firstRow(partition);
        int end = endRow(partition);
        if (first == end)
            return -1;
        int row = firstClusteringFrom(first, end, clustering);
        if (row < end && FastByteOperations.compareUnsigned(this.clustering, 0, clusteringLength, clustering) == 0)
            return row;
        return -1;
    }

    /**
     * @return the first row in this page that isn't before the place, or the number of rows
     */
    int firstRowFrom(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering, boolean isAfterPartition)
    {
        if (!hasClusterings)
        {
            int low = 0;
            int high = rows;
            while (low < high)
            {
                int middle = (low + high) >>> 1;
                if (compare(middle, middle, token, key, clustering, isAfterPartition) < 0)
                    low = middle + 1;
                else
                    high = middle;
            }
            return low;
        }
        int low = -1;
        int high = partitions - 1;
        while (low < high)
        {
            int middle = (low + high + 1) >> 1;
            if (compareStart(middle, token, key, clustering, isAfterPartition) <= 0)
                low = middle;
            else
                high = middle - 1;
        }
        if (low < 0)
            return 0;
        int first = firstRow(low);
        int end = endRow(low);
        if (key == null || isAfterPartition || first == end || comparePartitionKey(low, token, key) != 0)
            return end;
        if (clustering == null)
            return first;
        return firstClusteringFrom(first, end, clustering);
    }

    private int firstClusteringFrom(int first, int end, ByteBuffer clustering)
    {
        // the last whole one that isn't after the place
        int low = first / ROWS_BETWEEN_WHOLE;
        int high = (end - 1) / ROWS_BETWEEN_WHOLE;
        while (low < high)
        {
            int middle = (low + high + 1) >>> 1;
            int row = middle * ROWS_BETWEEN_WHOLE;
            int start = clusteringStart(row) + 1;
            if (compareUnsigned(start, clusteringEnd(row) - start, clustering) <= 0)
                low = middle;
            else
                high = middle - 1;
        }
        for (int row = Math.max(first, low * ROWS_BETWEEN_WHOLE); row < end; row++)
        {
            readClustering(row, first);
            if (FastByteOperations.compareUnsigned(this.clustering, 0, clusteringLength, clustering) >= 0)
                return row;
        }
        return end;
    }

    /**
     * Escapes the partition key into {@link #escaped} and compares it against a {@link WholeKey} bound.
     */
    private int compareStartBound(int partition, byte[] place, int len)
    {
        int order = Long.compare(token(partition), WholeKey.token(place));
        if (order != 0)
            return order;
        if (escaped == null)
            escaped = new ByteCollector(128);
        escaped.length = 0;
        WholeKey.putKey(escaped, page, base + keyStart(partition), base + keyEnd(partition));
        return Arrays.compareUnsigned(escaped.bytes, 0, escaped.length, place, Long.BYTES, len);
    }

    private int startOfClusteringBound(int partition, byte[] place, int len)
    {
        if (token(partition) != WholeKey.token(place))
            return -1;
        if (escaped == null)
            escaped = new ByteCollector(128);
        escaped.length = 0;
        WholeKey.putKey(escaped, page, base + keyStart(partition), base + keyEnd(partition));
        if (len - Long.BYTES < escaped.length)
            return -1;
        return Arrays.equals(escaped.bytes, 0, escaped.length, place, Long.BYTES, Long.BYTES + escaped.length) ? Long.BYTES + escaped.length : -1;
    }

    private int compareRowBound(int row, int partition, byte[] place, int len)
    {
        int order = compareStartBound(partition, place, len);
        if (!hasClusterings)
            return order;
        if (order >= 0)
            return order == 0 ? 1 : order;
        int rest = startOfClusteringBound(partition, place, len);
        if (rest < 0)
            return order;
        readClustering(row, firstRow(partition));
        return Arrays.compareUnsigned(clustering, 0, clusteringLength, place, rest, len);
    }

    int compareFirstBound(byte[] place, int len)
    {
        if (!hasClusterings)
            return compareRowBound(0, 0, place, len);
        return isContinued ? compareRowBound(0, 0, place, len) : compareStartBound(0, place, len);
    }

    int compareLastBound(byte[] place, int len)
    {
        if (!hasClusterings)
            return compareRowBound(rows - 1, rows - 1, place, len);
        int partition = partitions - 1;
        return firstRow(partition) == rows ? compareStartBound(partition, place, len) : compareRowBound(rows - 1, partition, place, len);
    }

    /**
     * @return the first row in this page that isn't before a shortened {@link WholeKey} bound, or the number of rows
     */
    int firstRowFromBound(byte[] place, int len)
    {
        if (!hasClusterings)
        {
            int low = 0;
            int high = rows;
            while (low < high)
            {
                int middle = (low + high) >>> 1;
                if (compareRowBound(middle, middle, place, len) < 0)
                    low = middle + 1;
                else
                    high = middle;
            }
            return low;
        }
        int low = -1;
        int high = partitions - 1;
        while (low < high)
        {
            int middle = (low + high + 1) >> 1;
            if (compareStartBound(middle, place, len) <= 0)
                low = middle;
            else
                high = middle - 1;
        }
        if (low < 0)
            return 0;
        int first = firstRow(low);
        int end = endRow(low);
        int rest = startOfClusteringBound(low, place, len);
        if (rest < 0 || first == end)
            return end;
        return firstClusteringFrom(first, end, ByteBuffer.wrap(place, rest, len - rest));
    }
}
