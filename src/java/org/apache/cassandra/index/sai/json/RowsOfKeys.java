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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.util.BitSet;
import java.util.List;
import java.util.function.IntPredicate;

import com.carrotsearch.hppc.IntArrayList;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.cassandra.service.reads.sorted.RowKey;

/**
 * The rows of some keys in the segments of a view, in the order of the segments and of the keys in each. The Bloom filters rule out most pairs of them, which take no memory.
 */
final class RowsOfKeys
{
    private static final int BYTES_OF_A_PAIR = 3 * Integer.BYTES;

    private final IntArrayList segments = new IntArrayList();
    private final IntArrayList keys = new IntArrayList();
    private int[] rows;
    private final BitSet deletions = new BitSet();

    /**
     * @param isSearched whether to look into a segment
     * @param isWanted whether to look for a key
     * @param findsDeletions whether {@link #isDeletion} is asked for, which reads more of each row
     * @param owner of the memory, who releases it
     */
    static RowsOfKeys find(JsonIndexView view, List<RowKey> wanted, IntPredicate isSearched, IntPredicate isWanted, boolean findsDeletions, Object owner, SearchLimit work) throws IOException
    {
        RowsOfKeys found = new RowsOfKeys();
        for (int i = 0; i < view.segments().size(); i++)
        {
            if (!isSearched.test(i))
                continue;
            JsonIndexView.Segment segment = view.segments().get(i);
            work.spend(0);
            for (int key = 0; key < wanted.size(); key++)
            {
                if (!isWanted.test(key) || !segment.mayContain(wanted.get(key).partitionKey))
                    continue;
                found.segments.add(i);
                found.keys.add(key);
            }
            work.hold(owner, view, (long) BYTES_OF_A_PAIR * found.keys.size());
        }
        found.rows = new int[found.keys.size()];
        view.lookUp(found.rows.length, i -> {
            JsonIndexView.Segment segment = view.segments().get(found.segments.get(i));
            int row = segment.findInKeys(wanted.get(found.keys.get(i)));
            if (findsDeletions && row >= 0 && segment.hash(row) == KeyedRows.DELETION)
                found.deletions.set(i);
            found.rows[i] = row;
        }, work);
        return found;
    }

    /**
     * @return of the pairs that there can be
     */
    int size()
    {
        return rows.length;
    }

    int segment(int pair)
    {
        return segments.get(pair);
    }

    int key(int pair)
    {
        return keys.get(pair);
    }

    /**
     * @return -1 if the segment doesn't have the key
     */
    int row(int pair)
    {
        return rows[pair];
    }

    boolean isDeletion(int pair)
    {
        return deletions.get(pair);
    }
}
