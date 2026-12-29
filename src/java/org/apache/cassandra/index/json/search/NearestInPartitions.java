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
package org.apache.cassandra.index.json.search;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;

import com.google.common.base.Throwables;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

/**
 * The rows nearest to a vector in several partitions. The index of the vectors searches one range, so there is a search for each partition, and the best rows of all of them are
 * merged. The first one of these searches is done by the thread of the request, which others help as long as the node has places for them.
 */
final class NearestInPartitions implements SortedEntries
{
    private static final Comparator<SortedPlace> ORDER = SortedPlace.comparator(false);

    interface Search
    {
        /**
         * To be called and read by one thread.
         *
         * @param after the place after which the entries go on, {@code null} for the first ones
         */
        SortedEntries open(AbstractBounds<PartitionPosition> partition, @Nullable SortedPlace after) throws IOException;
    }

    private final class Partition
    {
        private final AbstractBounds<PartitionPosition> range;
        private final AsyncPromise<Void> searched = new AsyncPromise<>();
        private final Queue<Entry> found = new ArrayDeque<>();
        /** The place of the last entry that was found, after which the next search goes on. */
        @Nullable
        private SortedPlace last;
        private boolean isOver;

        private Partition(AbstractBounds<PartitionPosition> range, @Nullable SortedPlace after)
        {
            this.range = range;
            this.last = after;
        }

        /**
         * No more rows than are wanted from all partitions can come from this one, unless some of them are rejected.
         */
        private void search() throws IOException
        {
            try (SortedEntries entries = search.open(range, last))
            {
                for (int i = 0; i < limit; i++)
                {
                    Entry next = entries.next();
                    isOver = next == null;
                    if (isOver)
                        return;
                    found.add(next);
                    last = next.place;
                }
            }
        }

        private void searchFirst()
        {
            try
            {
                // the request fails with one of them
                if (!hasFailed)
                    search();
                searched.trySuccess(null);
            }
            catch (Throwable t)
            {
                hasFailed = true;
                searched.tryFailure(t);
            }
        }
    }

    private final int limit;
    private final Search search;
    private final NodeSearches searches;
    private final List<Partition> partitions;
    private volatile boolean hasFailed;
    /** Those that have an entry that wasn't given, the nearest first. {@code null} before the first entry. */
    @Nullable
    private PriorityQueue<Partition> queue;
    @Nullable
    private Partition refill;

    /**
     * @param ranges each a partition
     * @param limit the rows that are wanted, after which there can be more entries
     */
    NearestInPartitions(List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after, int limit, NodeSearches searches, Search search)
    {
        this.limit = limit;
        this.search = search;
        this.searches = searches;
        this.partitions = new ArrayList<>(ranges.size());
        for (AbstractBounds<PartitionPosition> range : ranges)
            partitions.add(new Partition(range, after));
    }

    @Override
    @Nullable
    public Entry next() throws IOException
    {
        if (queue == null)
        {
            searchAll();
            queue = new PriorityQueue<>(partitions.size(), (left, right) -> ORDER.compare(left.found.peek().place, right.found.peek().place));
            for (Partition partition : partitions)
                add(partition);
        }
        if (refill != null)
        {
            refill.search();
            add(refill);
            refill = null;
        }
        Partition nearest = queue.poll();
        if (nearest == null)
            return null;
        Entry next = nearest.found.remove();
        // the next entry of this one can be nearer than those of the others
        if (nearest.found.isEmpty() && !nearest.isOver)
            refill = nearest;
        else
            add(nearest);
        return next;
    }

    private void add(Partition partition)
    {
        if (!partition.found.isEmpty())
            queue.add(partition);
    }

    private void searchAll() throws IOException
    {
        AtomicInteger next = new AtomicInteger();
        Runnable searchNext = () -> {
            for (int i = next.getAndIncrement(); i < partitions.size(); i = next.getAndIncrement())
                partitions.get(i).searchFirst();
        };
        // a thread that comes too late finds nothing to do
        searches.runWithHelp(partitions.size() - 1, searchNext, () -> {
            for (Partition partition : partitions)
                partition.searched.awaitUninterruptibly();
        });
        for (Partition partition : partitions)
        {
            Throwable failure = partition.searched.cause();
            if (failure == null)
                continue;
            Throwables.throwIfInstanceOf(failure, IOException.class);
            Throwables.throwIfUnchecked(failure);
            throw new RuntimeException(failure);
        }
    }

    @Override
    public void rejected(Entry entry, DeletionTime partitionDeletion, @Nullable Row row)
    {
        // a search for the nearest vectors reads the rows itself
    }

    @Override
    public void close()
    {
    }
}
