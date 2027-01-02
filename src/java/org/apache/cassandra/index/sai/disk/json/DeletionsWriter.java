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

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import javax.annotation.Nullable;

/**
 * Writes the deletions of ranges of an sstable with clustering columns into the last file of its segment. As in the sstable a range is between two bounds, and one bound can end
 * a range and start the next one. Each has the place of a row in {@link RowKeysWriter}, with the write time of the range that ends there, or else of the one that starts. Without
 * ranges nothing is written but the times of the deletions of partitions, which are among the keys of the rows.
 */
public final class DeletionsWriter implements Closeable
{
    /** In place of the hash of a row. */
    static final int STARTS = 0;
    static final int ENDS = 1;

    private final SegmentFiles files;
    /** {@code null} without ranges. */
    @Nullable
    private RowKeysWriter bounds;
    private int ranges;
    private long oldest = Long.MAX_VALUE;
    private long newest = RowKeysReader.NO_DELETION;

    public DeletionsWriter(SegmentFiles files)
    {
        this.files = files;
    }

    /**
     * @param time of the deletion of a partition
     */
    public void addPartition(long time)
    {
        oldest = Math.min(oldest, time);
        newest = Math.max(newest, time);
    }

    /**
     * To be called once for each partition with deletions of ranges, in their order.
     */
    public void startPartition(long token, ByteBuffer key) throws IOException
    {
        if (bounds == null)
            bounds = RowKeysWriter.ofDeletions(files);
        bounds.startPartition(token, key, RowKeysReader.NO_DELETION);
    }

    /**
     * @param bound in its byte-comparable form
     * @param ends the write time of the range that ends there, or {@link RowKeysReader#NO_DELETION}
     * @param starts the same of the range that starts there
     */
    public void add(ByteBuffer bound, long ends, long starts) throws IOException
    {
        boolean isEnd = ends != RowKeysReader.NO_DELETION;
        boolean isStart = starts != RowKeysReader.NO_DELETION;
        assert isEnd || isStart : "The bound of no range";
        long time = isEnd ? ends : starts;
        bounds.add(bound, time, time, isEnd ? ENDS : STARTS);
        if (!isStart)
            return;
        ranges++;
        oldest = Math.min(oldest, starts);
        newest = Math.max(newest, starts);
    }

    /**
     * @return how many bounds there are
     */
    public int bounds()
    {
        return bounds == null ? 0 : bounds.rows();
    }

    /**
     * To be called before the last file of the segment is written.
     */
    public void finish() throws IOException
    {
        if (newest != RowKeysReader.NO_DELETION)
            files.metaWriter().setDeletions(new SegmentHead.Deletions(oldest, newest, ranges, bounds == null ? null : bounds.end()));
    }

    @Override
    public void close() throws IOException
    {
        if (bounds != null)
            bounds.close();
    }
}
