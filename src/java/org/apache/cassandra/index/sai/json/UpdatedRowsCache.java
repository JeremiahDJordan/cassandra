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

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Limits what searches of updated rows keep for the next ones, for the JSON indexes of all tables together. Nobody may hold a lock of one of them when this is called, as it
 * takes those of the others.
 */
public final class UpdatedRowsCache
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
    }

    /** What searches have used in this time stays, or they would only throw out what the others have made. */
    private static final long NANOS_TO_STAY = TimeUnit.MINUTES.toNanos(1);

    /** Three quarters of the limit stay, or it would be full again at once. */
    private static final double PART_TO_KEEP = 0.75;

    @VisibleForTesting
    static volatile long maxBytes = DatabaseDescriptor.getJsonIndexUpdatedRowsCacheSizeInMiB() << 20;

    private static final Set<Kept> all = Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));

    private UpdatedRowsCache()
    {
    }

    static void register(Kept kept)
    {
        all.add(kept);
    }

    /**
     * Forgets what wasn't used for the longest time if it is in the way.
     *
     * @return whether there is room for so much
     */
    static boolean makesRoomFor(long bytes)
    {
        double limit = PART_TO_KEEP * maxBytes;
        if (bytes > limit)
            return false;
        if (bytes() + bytes <= limit)
            return true;
        long now = nanoTime();
        List<Kept> unused = new ArrayList<>();
        Map<Kept, Long> ages = new IdentityHashMap<>();
        for (Kept kept : copyOfAll())
        {
            long age = now - kept.lastUsedAt();
            if (age > NANOS_TO_STAY && ages.put(kept, age) == null)
                unused.add(kept);
        }
        unused.sort(Comparator.comparing(ages::get, Comparator.reverseOrder()));
        for (Kept kept : unused)
        {
            kept.forgetKept();
            if (bytes() + bytes <= limit)
                return true;
        }
        return false;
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
