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
import java.util.Arrays;
import javax.annotation.Nullable;

import com.google.common.hash.HashCode;
import com.google.common.hash.Hashing;

import org.apache.cassandra.index.json.text.FilterCache;
import org.apache.cassandra.index.sai.disk.PostingList;

/**
 * The rows of a frequent value that lack a path, if they are few. A sort by the path needs them, and it takes long to find them among all rows of the value, so the
 * {@link FilterCache} has them for the pairs that searches have asked for.
 */
final class RowsWithoutPath implements FilterCache.Entry
{
    /** If there are more of them, a page has enough soon. */
    static final int MAX_ROWS = 1024;
    /** Of the key, which those of conditions have the number of their kind for. */
    private static final int WITHOUT_PATH = -1;
    private static final int[] TOO_MANY = new int[MAX_ROWS + 1];

    private final int[] rows;

    private RowsWithoutPath(int[] rows)
    {
        this.rows = rows;
    }

    @Override
    public long bytes()
    {
        // that one is shared
        return rows == TOO_MANY ? 0 : (long) rows.length * Integer.BYTES;
    }

    /**
     * @return whether {@link #get} can have rows after {@link #find}
     */
    static boolean canBeKept()
    {
        return FilterCache.instance.canHold(MAX_ROWS * Integer.BYTES);
    }

    /**
     * @return the rows, more than {@link #MAX_ROWS} of any if there are too many, or {@code null} if nobody has looked for them
     */
    @Nullable
    static int[] get(SegmentReader segment, byte[] value, byte[] path)
    {
        RowsWithoutPath found = (RowsWithoutPath) FilterCache.instance.get(segment.id(), key(value, path));
        return found == null ? null : found.rows;
    }

    private static HashCode key(byte[] value, byte[] path)
    {
        return Hashing.sha256().newHasher().putInt(WITHOUT_PATH).putInt(value.length).putBytes(value).putBytes(path).hash();
    }

    static void find(SegmentReader segment, byte[] value, byte[] path) throws IOException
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
        FilterCache.instance.put(segment.id(), key(value, path), new RowsWithoutPath(size > MAX_ROWS ? TOO_MANY : Arrays.copyOf(found, size)));
    }

    private static PostingList postings(SegmentCursor cursor, byte[] key) throws IOException
    {
        return cursor.find(key, key.length) ? cursor.postingList() : PostingList.EMPTY;
    }
}
