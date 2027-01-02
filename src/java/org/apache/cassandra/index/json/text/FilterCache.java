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

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.google.common.hash.HashCode;

import org.apache.cassandra.cache.CacheSize;
import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;
import org.apache.cassandra.metrics.CacheMetrics;
import org.apache.cassandra.metrics.CodahaleCacheMetrics;
import org.apache.cassandra.metrics.MicrometerCacheMetrics;

/**
 * The rows that conditions of filters match in the segments of all JSON indexes of the node. A segment never changes, so an entry is right until the segment is closed. Rows that
 * are replaced, deleted or expired are among them, and each search leaves them out.
 * <p>
 * A condition is known by a hash of 256 bits of all that it says, so that long lists and the automata of patterns aren't kept with its rows.
 */
public final class FilterCache implements CacheSize
{
    public static final FilterCache instance = new FilterCache(DatabaseDescriptor.getJsonIndexFilterCacheSizeInMiB() << 20);

    private static final AtomicLong SEGMENTS = new AtomicLong();
    /** With the key, the objects around the rows and what the cache itself needs. */
    private static final int BYTES_OF_ENTRY = 400;
    /** One entry doesn't push out those of many other searches. */
    private static final int MIN_ENTRIES = 16;
    private static final int USES_BEFORE_KEPT = 2;
    /** When a search has ended while it looked for all rows of a condition, the next one could too. */
    private static final int USES_AFTER_FAILURE = 100;
    /** So many conditions of the last searches are remembered. */
    private static final int MAX_USED = 10_000;

    private final Cache<Key, Entry> entries;
    /** By how many searches a condition was used, less than none after a search that ended while it looked for all of its rows. */
    private final Cache<HashCode, Integer> used = Caffeine.newBuilder().maximumSize(MAX_USED).executor(ImmediateExecutor.INSTANCE).build();
    private final CacheMetrics metrics;
    private volatile long capacity;

    /**
     * What is kept, which doesn't change any more.
     */
    public interface Entry
    {
        /**
         * @return the heap that the rows and all else of a size that differs take
         */
        long bytes();
    }

    private FilterCache(long capacity)
    {
        this.capacity = capacity;
        entries = Caffeine.newBuilder()
                          .maximumWeight(capacity)
                          .weigher((Key key, Entry entry) -> (int) (BYTES_OF_ENTRY + entry.bytes()))
                          .removalListener((Key key, Entry entry, RemovalCause cause) -> {
                              // a new condition is refused until it was found as often as those that it would push out were used
                              if (cause == RemovalCause.SIZE)
                                  JsonSearchMetrics.evictedFilters.inc();
                          })
                          .executor(ImmediateExecutor.INSTANCE)
                          .build();
        metrics = CassandraRelevantProperties.USE_MICROMETER.getBoolean() ? new MicrometerCacheMetrics("json_index_filter_cache", this)
                                                                          : new CodahaleCacheMetrics("JsonIndexFilterCache", this);
    }

    /**
     * @return a number for a segment that no other one has had since the start of the process
     */
    public static long nextSegment()
    {
        return SEGMENTS.incrementAndGet();
    }

    /**
     * @param condition equal to others that match the same rows
     */
    @Nullable
    public Entry get(long segment, HashCode condition)
    {
        Entry entry = entries.getIfPresent(new Key(segment, condition));
        if (entry != null)
            metrics.recordHits(1);
        return entry;
    }

    /**
     * As {@link #get} for a search that doesn't take the rows, so it isn't a use of the entry.
     */
    @Nullable
    public Entry peek(long segment, HashCode condition)
    {
        return entries.policy().getIfPresentQuietly(new Key(segment, condition));
    }

    public boolean has(long segment, HashCode condition)
    {
        return entries.asMap().containsKey(new Key(segment, condition));
    }

    /**
     * To be called for what {@link #get} didn't have. Does nothing with an entry that is too large.
     */
    public void put(long segment, HashCode condition, Entry entry)
    {
        metrics.recordMisses(1);
        if (canHold(entry.bytes()))
            entries.put(new Key(segment, condition), entry);
    }

    public boolean canHold(long bytes)
    {
        return BYTES_OF_ENTRY + bytes <= Math.min(Integer.MAX_VALUE, capacity / MIN_ENTRIES);
    }

    /**
     * To be called when the segment is closed.
     */
    public void remove(long segment)
    {
        entries.asMap().keySet().removeIf(key -> key.segment == segment);
    }

    /**
     * To be called once by each search that has the condition.
     */
    public void use(HashCode condition)
    {
        if (capacity > 0)
            used.asMap().merge(condition, 1, (before, now) -> Math.min(USES_BEFORE_KEPT, before + now));
    }

    /**
     * Many conditions never come again, and to find all of their rows takes longer than some searches do.
     *
     * @param bytes that its rows in a segment can take
     * @return whether a search finds all rows of the condition for the next ones
     */
    public boolean isWanted(HashCode condition, long bytes)
    {
        if (!canHold(bytes))
            return false;
        Integer uses = used.getIfPresent(condition);
        return uses != null && uses >= USES_BEFORE_KEPT;
    }

    /**
     * To be called when a search can't look for all rows of a condition beside what it needs itself. The next but one tries it again, and finds those of other segments.
     */
    public void onRefusal(HashCode condition)
    {
        used.asMap().computeIfPresent(condition, (key, uses) -> Math.min(0, uses));
    }

    /**
     * To be called when a search has ended with an error while it looked for all rows of a condition.
     */
    public void onFailure(HashCode condition)
    {
        used.put(condition, USES_BEFORE_KEPT - USES_AFTER_FAILURE);
    }

    public CacheMetrics metrics()
    {
        return metrics;
    }

    @Override
    public long capacity()
    {
        return capacity;
    }

    @Override
    public void setCapacity(long capacity)
    {
        this.capacity = capacity;
        entries.policy().eviction().get().setMaximum(capacity);
        entries.cleanUp();
        SegmentCounts.setLimit(capacity);
    }

    @Override
    public int size()
    {
        return (int) Math.min(Integer.MAX_VALUE, entries.estimatedSize());
    }

    @Override
    public long weightedSize()
    {
        return entries.policy().eviction().get().weightedSize().orElse(0);
    }

    private static final class Key
    {
        private final long segment;
        private final HashCode condition;

        private Key(long segment, HashCode condition)
        {
            this.segment = segment;
            this.condition = condition;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof Key && segment == ((Key) other).segment && condition.equals(((Key) other).condition);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(segment, condition);
        }
    }
}
