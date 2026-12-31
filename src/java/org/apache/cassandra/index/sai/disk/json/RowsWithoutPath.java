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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.utils.Pair;

/**
 * The rows of a frequent value that lack a path, if they are few. A sort by the path needs them, and it takes long to find them among all rows of the value, so a segment
 * remembers them for the pairs that searches have asked for.
 */
final class RowsWithoutPath
{
    /** If there are more of them, a page has enough soon. */
    static final int MAX_ROWS = 1024;
    private static final int MAX_PAIRS = 64;
    private static final int[] TOO_MANY = new int[MAX_ROWS + 1];

    private final SegmentReader segment;
    /** By the key of the value and that of the path. The pair that wasn't used for the longest time goes first. */
    private final Map<Pair<ByteBuffer, ByteBuffer>, int[]> rows = Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true)
    {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Pair<ByteBuffer, ByteBuffer>, int[]> eldest)
        {
            return size() > MAX_PAIRS;
        }
    });

    RowsWithoutPath(SegmentReader segment)
    {
        this.segment = segment;
    }

    /**
     * @return the rows, more than {@link #MAX_ROWS} of any if there are too many, or {@code null} if nobody has looked for them
     */
    @Nullable
    int[] get(byte[] value, byte[] path)
    {
        return rows.get(Pair.create(ByteBuffer.wrap(value), ByteBuffer.wrap(path)));
    }

    void find(byte[] value, byte[] path) throws IOException
    {
        int[] found = new int[MAX_ROWS];
        int size = 0;
        try (SegmentCursor cursor = segment.cursor();
             PostingList without = SortedSearch.Difference.of(postings(cursor, value), () -> postings(cursor, path)))
        {
            int row;
            while (size <= MAX_ROWS && (row = without.nextPosting()) != PostingList.END_OF_STREAM)
            {
                if (size < MAX_ROWS)
                    found[size] = row;
                size++;
            }
        }
        rows.put(Pair.create(ByteBuffer.wrap(value), ByteBuffer.wrap(path)), size > MAX_ROWS ? TOO_MANY : Arrays.copyOf(found, size));
    }

    private static PostingList postings(SegmentCursor cursor, byte[] key) throws IOException
    {
        return cursor.find(key, key.length) ? cursor.postingList() : PostingList.EMPTY;
    }
}
