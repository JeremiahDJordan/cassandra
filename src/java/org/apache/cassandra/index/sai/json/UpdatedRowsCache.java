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

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.cache.CacheSize;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;
import org.apache.cassandra.metrics.CacheMetrics;
import org.apache.cassandra.metrics.CodahaleCacheMetrics;
import org.apache.cassandra.metrics.MicrometerCacheMetrics;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Limits what searches of updated rows keep for the next ones, for the JSON indexes of all tables together. Nobody may hold a lock of one of them when this is called, as it
 * takes those of the others.
 */
public final class UpdatedRowsCache implements CacheSize
{
    /** Bits for rows that SSTables share, which a search can make again from its lists. */
    interface Kept
    {
        long bytesKept();

        void forgetKept();

        /**
         * @return when a search used it, as {@link org.apache.cassandra.utils.Clock.Global#nanoTime}
         */
        long lastUsedAt();

        /**
         * @return whether a search can do without it if it has what was made from it. That goes before anything else
         */
        default boolean isSpare()
        {
            return false;
        }
    }

    /** What searches have used in this time stays, or they would only throw out what the others have made. */
    private static final long NANOS_TO_STAY = TimeUnit.MINUTES.toNanos(1);

    /** Three quarters of the limit stay, or it would be full again at once. */
    private static final double PART_TO_KEEP = 0.75;
    /** What is spare is only kept in this part of the limit. */
    private static final double PART_FOR_SPARE = 0.5;

    @VisibleForTesting
    static volatile long maxBytes = DatabaseDescriptor.getJsonIndexUpdatedRowsCacheSizeInMiB() << 20;

    private static final Set<Kept> all = Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));

    private static final UpdatedRowsCache instance = new UpdatedRowsCache();
    private static final CacheMetrics metrics = CassandraRelevantProperties.USE_MICROMETER.getBoolean() ? new MicrometerCacheMetrics("json_index_updated_rows_cache", instance)
                                                                                                        : new CodahaleCacheMetrics("JsonIndexUpdatedRowsCache", instance);
    /** When somebody has changed the limit. */
    private static volatile long changedAt = nanoTime();

    private UpdatedRowsCache()
    {
    }

    public static UpdatedRowsCache instance()
    {
        return instance;
    }

    /**
     * A hit is what a search found here, and a miss what it made.
     */
    public static CacheMetrics metrics()
    {
        return metrics;
    }

    static long changedAt()
    {
        return changedAt;
    }

    static void register(Kept kept)
    {
        all.add(kept);
    }

    /**
     * Forgets what is spare if it is in the way, and then what wasn't used for the longest time.
     *
     * @return whether there is room for so much
     */
    static boolean makesRoomFor(long bytes)
    {
        double limit = PART_TO_KEEP * maxBytes;
        if (bytes <= limit && (bytes() + bytes <= limit || forget(NANOS_TO_STAY, limit - bytes)))
            return true;
        JsonSearchMetrics.refusedUpdatedRows.inc();
        return false;
    }

    /**
     * @return whether there is room for something spare, for which nothing goes
     */
    static boolean hasSpareRoomFor(long bytes)
    {
        return bytes() + bytes <= PART_FOR_SPARE * maxBytes;
    }

    /**
     * @param age that all have which go, except those that are spare
     * @return whether no more than these bytes are left
     */
    private static boolean forget(long age, double bytes)
    {
        long now = nanoTime();
        List<Kept> unused = new ArrayList<>();
        Map<Kept, Long> ages = new IdentityHashMap<>();
        for (Kept kept : copyOfAll())
        {
            long ofKept = now - kept.lastUsedAt();
            if ((kept.isSpare() || ofKept > age) && ages.put(kept, ofKept) == null)
                unused.add(kept);
        }
        unused.sort(Comparator.comparing((Kept kept) -> !kept.isSpare()).thenComparing(ages::get, Comparator.reverseOrder()));
        for (Kept kept : unused)
        {
            if (kept.bytesKept() == 0)
                continue;
            kept.forgetKept();
            JsonSearchMetrics.evictedUpdatedRows.inc();
            if (bytes() <= bytes)
                return true;
        }
        return false;
    }

    @Override
    public long capacity()
    {
        return maxBytes;
    }

    @Override
    public void setCapacity(long capacity)
    {
        maxBytes = capacity;
        changedAt = nanoTime();
        if (bytes() > capacity)
            forget(Long.MIN_VALUE, capacity);
    }

    @Override
    public int size()
    {
        int size = 0;
        for (Kept kept : copyOfAll())
            size += kept.bytesKept() > 0 ? 1 : 0;
        return size;
    }

    @Override
    public long weightedSize()
    {
        return bytes();
    }

    public static long bytes()
    {
        long bytes = 0;
        for (Kept kept : copyOfAll())
            bytes += kept.bytesKept();
        return bytes;
    }

    private static List<Kept> copyOfAll()
    {
        synchronized (all)
        {
            return new ArrayList<>(all);
        }
    }
}
