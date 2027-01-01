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

import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The rows of a segment in the order of their tokens and keys, each with what tells its document from others of the same key.
 */
public interface KeyedRows extends Closeable
{
    /** In the place of a hash, for a row with a deletion and no document. */
    long DELETION = 0;

    /**
     * @param timestamp of a row
     * @param hash of the same row
     * @return whether the document or the deletion of the row takes the place of another document with the same key
     */
    static boolean hides(long timestamp, long hash, long timestampOfOther)
    {
        return timestamp > timestampOfOther || timestamp == timestampOfOther && hash == DELETION;
    }

    /**
     * For merged documents, whose hash has all indexed values of the row with their times.
     *
     * @return whether the first part of a row can go without a loss, as the second one is newer or the same. Of two that are the same each can
     */
    static boolean isCovered(long timestamp, long oldestTimestamp, long hash, long timestampOfOther, long oldestTimestampOfOther, long hashOfOther)
    {
        return hides(oldestTimestampOfOther, hashOfOther, timestamp) || timestamp == timestampOfOther && oldestTimestamp == oldestTimestampOfOther && hash == hashOfOther;
    }

    /**
     * Goes to the first row with the token or a greater one.
     *
     * @return whether there is one
     */
    boolean seek(long token) throws IOException;

    /**
     * Goes to the next row in the order.
     */
    boolean advance() throws IOException;

    /**
     * @return the number of the current row in the segment
     */
    int row();

    long token();

    /**
     * @return the key of the partition, which must not be changed. All rows of a partition can have the same buffer
     */
    ByteBuffer key();

    /**
     * @return the clustering in its byte-comparable form, of no bytes in a table without clustering columns
     */
    default ByteBuffer clustering()
    {
        return ByteBufferUtil.EMPTY_BYTE_BUFFER;
    }

    /**
     * @return the order of the current row and another one
     */
    default int compareTo(long token, ByteBuffer key, ByteBuffer clustering)
    {
        int order = Long.compare(token(), token);
        order = order != 0 ? order : ByteBufferUtil.compareUnsigned(key(), key);
        return order != 0 ? order : ByteBufferUtil.compareUnsigned(clustering(), clustering);
    }

    /**
     * @return the write time of the document or of the deletion
     */
    long timestamp();

    /**
     * @return the least write time of anything that the row has here, also of its deletions
     */
    long oldestTimestamp();

    /**
     * @return a hash of the text of the document, or {@link #DELETION}
     */
    long hash();

    @Override
    void close();
}
