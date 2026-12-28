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
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.LongAdder;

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
        public final long startNanos;
        public final long endNanos;

        Read(String kind, long startNanos, long endNanos)
        {
            this.kind = kind;
            this.startNanos = startNanos;
            this.endNanos = endNanos;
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

    void add(String kind, long start)
    {
        counts.computeIfAbsent(kind, k -> new LongAdder()).increment();
        Recording current = recording;
        if (current != null)
            current.reads.add(new Read(kind, start, System.nanoTime()));
    }

    void add(Request request)
    {
        Recording current = recording;
        if (current != null)
            current.requests.computeIfAbsent(request, r -> new LongAdder()).increment();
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
        private final Map<Request, LongAdder> requests = new ConcurrentHashMap<>();

        public List<Read> reads()
        {
            return new ArrayList<>(reads);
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

        public long requests(Request request)
        {
            LongAdder count = requests.get(request);
            return count == null ? 0 : count.sum();
        }

        @Override
        public String toString()
        {
            Map<String, Integer> byKind = new TreeMap<>();
            for (Read read : reads)
                byKind.merge(read.kind, 1, Integer::sum);
            return reads.size() + " reads, " + inSequence() + " in sequence, " + requests + " requests, " + byKind;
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
