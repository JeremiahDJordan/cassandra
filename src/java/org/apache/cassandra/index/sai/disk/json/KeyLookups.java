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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.cassandra.index.json.text.SearchLimit;

/**
 * Loads the blocks of the keys that a search looks up, in all of its segments at the same time.
 */
public final class KeyLookups
{
    /** So few keys are looked up in all segments at once. */
    public static final int MAX_CHEAP_LOOKUPS = 16;
    /** A condition with more is often left to the rows of the others. */
    private static final int MAX_KEYS = 1000;

    private KeyLookups()
    {
    }

    /**
     * @return how many keys are looked up for the conditions in one segment, about
     */
    public static long count(Collection<SegmentCondition> conditions)
    {
        long count = 0;
        for (SegmentCondition condition : conditions)
            count += condition.lookups();
        return count;
    }

    /**
     * Asks for the keys that a search looks up for conditions.
     */
    public static void askForConditions(List<SegmentReader> segments, Collection<SegmentCondition> conditions, SearchLimit work)
    {
        if (segments.isEmpty() || !segments.get(0).isAsking())
            return;
        List<byte[]> keys = new ArrayList<>();
        for (SegmentCondition condition : conditions)
            condition.addLookups(keys, segments);
        askFor(segments, keys, work);
    }

    /**
     * Waits for the index of the blocks, but not for the blocks. A page that is missing again
     * doesn't stay in the cache, so what needs it is left to the look-up.
     */
    static void askFor(List<SegmentReader> segments, List<byte[]> keys, SearchLimit work)
    {
        if (segments.isEmpty() || keys.isEmpty() || keys.size() > MAX_KEYS || !segments.get(0).isAsking())
            return;
        List<byte[]> inOrder = new ArrayList<>(keys);
        inOrder.sort(Arrays::compareUnsigned);
        // for each segment, its pages that this has waited for
        List<Set<Long>> read = new ArrayList<>(segments.size());
        for (int i = 0; i < segments.size(); i++)
            read.add(new HashSet<>());
        int incomplete;
        do
        {
            work.spend(0);
            incomplete = -1;
            for (int i = 0; i < segments.size(); i++)
            {
                if (!segments.get(i).askForKeys(inOrder, read.get(i)) && incomplete < 0)
                    incomplete = i;
            }
            segments.get(0).startAsked();
            // the parts that the others miss are loaded meanwhile
            if (incomplete >= 0)
                read.get(incomplete).add(segments.get(incomplete).awaitBlocks());
        }
        while (incomplete >= 0);
    }
}
