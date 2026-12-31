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

package org.apache.cassandra.io.filesystem;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;

/**
 * What was read from a {@link NetworkFileSystem}.
 */
public final class StorageReads
{
    private final Map<String, LongAdder> counts = new ConcurrentHashMap<>();
    private volatile Recording recording;

    public static final class Read
    {
        /** As {@link NetworkFileSystem#kindOf}. */
        public final String kind;
        public final String thread;
        public final long startNanos;
        public final long endNanos;
        public final long bytes;
        /** The slowest one that had a page of it. */
        public final NetworkFileSystem.Layer layer;

        Read(String kind, String thread, long startNanos, long endNanos, long bytes, NetworkFileSystem.Layer layer)
        {
            this.kind = kind;
            this.thread = thread;
            this.startNanos = startNanos;
            this.endNanos = endNanos;
            this.bytes = bytes;
            this.layer = layer;
        }

        @Override
        public String toString()
        {
            return kind + ' ' + bytes + " bytes from " + layer + " by " + thread;
        }
    }

    /**
     * What is asked about a file without reading it.
     */
    public enum Request
    {
        EXISTS,
        /** Or another attribute. */
        LENGTH
    }

    /**
     * @param file before the numbers of its pages
     */
    void add(Read read, String file, long firstPage, long lastPage)
    {
        counts.computeIfAbsent(read.kind, k -> new LongAdder()).increment();
        Recording current = recording;
        if (current == null)
            return;
        current.reads.add(read);
        for (long page = firstPage; page <= lastPage; page++)
            current.pages.add(file + page);
    }

    void add(Request request)
    {
        Recording current = recording;
        if (current != null)
            current.requests.computeIfAbsent(request, r -> new LongAdder()).increment();
    }

    /**
     * Called when a chunk of a file is loaded into the chunk cache.
     */
    public void addLoaded(String path, long position, int bytes)
    {
        Recording current = recording;
        if (current != null)
            current.loaded.put(path + ':' + position, bytes);
    }

    /**
     * Called when somebody reads something of a chunk.
     */
    public void addUsed(String path, long position)
    {
        Recording current = recording;
        if (current != null)
            current.used.add(path + ':' + position);
    }

    /**
     * @return the number of all reads by kind of file
     */
    public Map<String, Long> counts()
    {
        Map<String, Long> all = new TreeMap<>();
        counts.forEach((kind, count) -> all.put(kind, count.sum()));
        return all;
    }

    /**
     * Keeps what is read until {@link #stop}.
     */
    public void start()
    {
        recording = new Recording();
    }

    public Recording stop()
    {
        Recording current = recording;
        recording = null;
        return current;
    }

    /**
     * What was read between two moments, by all threads.
     */
    public static final class Recording
    {
        private final Queue<Read> reads = new ConcurrentLinkedQueue<>();
        /** Each with its file and number. */
        private final Set<String> pages = ConcurrentHashMap.newKeySet();
        private final Map<Request, LongAdder> requests = new ConcurrentHashMap<>();
        /** The size of each chunk by its file and position. */
        private final Map<String, Integer> loaded = new ConcurrentHashMap<>();
        private final Set<String> used = ConcurrentHashMap.newKeySet();

        public List<Read> reads()
        {
            return new ArrayList<>(reads);
        }

        public Map<String, Integer> countBy(Function<Read, String> key)
        {
            Map<String, Integer> all = new TreeMap<>();
            for (Read read : reads)
                all.merge(key.apply(read), 1, Integer::sum);
            return all;
        }

        /**
         * Reads at the same time count once, whichever threads they are of. So for a single search on an idle table this is how many times it has waited, if a read takes
         * much longer than all else.
         *
         * @return the largest number of reads of which each has started after the end of the one before
         */
        public int inSequence()
        {
            return StorageReads.inSequence(reads);
        }

        /**
         * @return the number of different pages in which something was read
         */
        public int pages()
        {
            return pages.size();
        }

        public long requests(Request request)
        {
            LongAdder count = requests.get(request);
            return count == null ? 0 : count.sum();
        }

        public long loadedBytes()
        {
            long bytes = 0;
            for (int chunk : loaded.values())
                bytes += chunk;
            return bytes;
        }

        /**
         * @return the chunks that were loaded into the chunk cache and that nobody has read, each as its file and position
         */
        public Map<String, Integer> unused()
        {
            Map<String, Integer> unused = new TreeMap<>(loaded);
            unused.keySet().removeAll(used);
            return unused;
        }

        public long unusedBytes()
        {
            long bytes = 0;
            for (int chunk : unused().values())
                bytes += chunk;
            return bytes;
        }

        @Override
        public String toString()
        {
            return reads.size() + " reads, " + inSequence() + " in sequence, " + pages() + " pages, " + requests + " requests, " + unusedBytes() + " of " + loadedBytes() + " loaded bytes unused, " + countBy(read -> read.kind);
        }
    }

    public static int inSequence(Collection<Read> reads)
    {
        List<Read> byEnd = new ArrayList<>(reads);
        byEnd.sort(Comparator.comparingLong(read -> read.endNanos));
        int count = 0;
        long end = 0;
        for (Read read : byEnd)
        {
            if (count == 0 || read.startNanos >= end)
            {
                count++;
                end = read.endNanos;
            }
        }
        return count;
    }
}
