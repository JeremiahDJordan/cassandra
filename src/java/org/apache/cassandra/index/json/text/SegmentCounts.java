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

package org.apache.cassandra.index.json.text;

import com.google.common.hash.HashCode;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.Pair;

/**
 * How many rows of a segment match some conditions, beside those that a count leaves out as other segments have parts of them. To look for these among all that match takes long,
 * and a search for the beginning of a word often has the number of all rows, but not of these.
 */
public final class SegmentCounts
{
    /** Of the size of the {@link FilterCache}. These have a share of their own, as there is a new one for each word that somebody types, and large entries would go for them. */
    private static final int PART_OF_FILTERS = 100;
    private static final int BYTES_OF_ENTRY = 200;

    private static final Cache<Pair<Long, HashCode>, Long> counts = Caffeine.newBuilder()
                                                                             .maximumSize(maxCounts(DatabaseDescriptor.getJsonIndexFilterCacheSizeInMiB() << 20))
                                                                             .executor(ImmediateExecutor.INSTANCE)
                                                                             .build();

    private SegmentCounts()
    {
    }

    private static long maxCounts(long bytesOfFilters)
    {
        return bytesOfFilters / PART_OF_FILTERS / BYTES_OF_ENTRY;
    }

    /**
     * @param bytesOfFilters the limit of the {@link FilterCache}
     */
    static void setLimit(long bytesOfFilters)
    {
        counts.policy().eviction().get().setMaximum(maxCounts(bytesOfFilters));
        counts.cleanUp();
    }

    /**
     * @param segment the number of {@link FilterCache#nextSegment}
     * @param rows stands for the conditions, the rows that are searched and those that are left out
     * @return -1 if it isn't known
     */
    public static long get(long segment, HashCode rows)
    {
        Long count = counts.getIfPresent(Pair.create(segment, rows));
        return count == null ? -1 : count;
    }

    public static void put(long segment, HashCode rows, long count)
    {
        counts.put(Pair.create(segment, rows), count);
    }
}
