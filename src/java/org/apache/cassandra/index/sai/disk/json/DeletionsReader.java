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

import org.apache.cassandra.io.util.FileUtils;

/**
 * Reads what {@link DeletionsWriter} wrote. Damage is told to the segment, as the ranges are in the file with its head.
 */
public final class DeletionsReader implements Closeable
{
    private final SegmentHead.Deletions deletions;
    /** {@code null} without ranges. */
    @Nullable
    private final RowKeysReader bounds;

    /**
     * Opens the deletions of a segment, of which nothing is read.
     */
    public DeletionsReader(SegmentReader segment)
    {
        deletions = segment.head().deletions;
        bounds = deletions.ranges == 0 ? null : RowKeysReader.ofDeletions(segment);
    }

    /**
     * @return how many ranges are deleted
     */
    public int ranges()
    {
        return deletions.ranges;
    }

    /**
     * @return whether neither a range nor a partition is deleted
     */
    public boolean isEmpty()
    {
        return deletions == SegmentHead.Deletions.NONE;
    }

    /**
     * @return the least write time of the deletions of ranges and partitions, if there are some
     */
    public long oldest()
    {
        return deletions.oldest;
    }

    public long newest()
    {
        return deletions.newest;
    }

    public Cursor cursor()
    {
        return new Cursor();
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(bounds);
    }

    /**
     * Gets the ranges in the order of the table.
     */
    public interface Consumer
    {
        /**
         * @param start of the range in its byte-comparable form, as the end
         */
        void accept(long token, ByteBuffer key, ByteBuffer start, ByteBuffer end, long time) throws IOException;
    }

    public void forEach(Consumer consumer) throws IOException
    {
        if (bounds == null)
            return;
        try (RowKeysReader.Partitions partitions = bounds.partitions(); RowKeysReader.Cursor cursor = bounds.cursor())
        {
            while (partitions.advance())
            {
                long token = partitions.token();
                ByteBuffer key = partitions.key();
                ByteBuffer start = null;
                for (int bound = partitions.firstRow(), end = partitions.endRow(); bound < end; bound++)
                {
                    ByteBuffer place = cursor.clustering(bound);
                    long ends = ends(cursor, bound);
                    if (ends != RowKeysReader.NO_DELETION)
                        consumer.accept(token, key, start, place, ends);
                    start = place;
                }
            }
        }
    }

    /**
     * @return the write time of the range that ends at the bound, or {@link RowKeysReader#NO_DELETION}
     */
    private static long ends(RowKeysReader.Cursor cursor, int bound) throws IOException
    {
        return cursor.hash(bound) == DeletionsWriter.ENDS ? cursor.timestamp(bound) : RowKeysReader.NO_DELETION;
    }

    /**
     * For one thread.
     */
    public final class Cursor implements Closeable
    {
        @Nullable
        private final RowKeysReader.Cursor cursor = bounds == null ? null : bounds.cursor();

        /**
         * @param clustering in its byte-comparable form
         * @return the write time of the deletion of the range that has the row in it, or {@link RowKeysReader#NO_DELETION}
         */
        public long timeAt(long token, ByteBuffer key, ByteBuffer clustering) throws IOException
        {
            if (cursor == null)
                return RowKeysReader.NO_DELETION;
            int next = cursor.firstRowFrom(token, key, clustering);
            // the bounds of a partition end each range that they start, so one that the row is in ends at the next one
            if (next == bounds.rowCount() || cursor.token(next) != token || !cursor.key(next).equals(key))
                return RowKeysReader.NO_DELETION;
            return ends(cursor, next);
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(cursor);
        }
    }
}
