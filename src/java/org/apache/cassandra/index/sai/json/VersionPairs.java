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
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.ReentrantLock;

import javax.annotation.Nullable;

import com.carrotsearch.hppc.BitMixer;
import com.carrotsearch.hppc.IntArrayList;
import com.google.common.annotations.VisibleForTesting;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.SparseFixedBitSet;

import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.RowKeysReader;
import org.apache.cassandra.index.sai.json.JsonIndexView.Segment;
import org.apache.cassandra.index.sai.json.JsonIndexView.Shard;
import org.apache.cassandra.index.sai.json.VersionRule.Relation;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static org.apache.cassandra.index.sai.json.SSTableSegment.NO_ROWS;

/**
 * Progress of one comparison. Only the search holding its lock advances it.
 * A row is finished before advancing the restart position, also when the next read fails.
 */
final class VersionPairs
{
    /** A count can leave a pair for the next search. Stop only at a row from which the comparison can resume. */
    static final class Budget
    {
        final SearchLimit work;
        private long left;
        private final boolean wait;
        boolean busy;
        int next;
        int end;

        Budget(SearchLimit work, long steps)
        {
            this(work, steps, true);
        }

        Budget(SearchLimit work, long steps, boolean wait)
        {
            this.work = work;
            this.left = steps;
            this.wait = wait;
        }

        boolean enter(ReentrantLock lock)
        {
            if (wait)
                VersionPairs.lock(lock, work);
            else if (!lock.tryLock())
            {
                busy = true;
                return false;
            }
            return true;
        }

        /**
         * @return how many of the rows can be looked up in a segment, at least one
         */
        int rows(int most, int steps)
        {
            return (int) Math.min(most, left / steps + 1);
        }

        boolean take(int steps, int row, int end)
        {
            if (steps > left)
            {
                this.next = row;
                this.end = end;
                return false;
            }
            left -= steps;
            work.spend(steps);
            return true;
        }
    }

    static final class Side
    {
        SparseFixedBitSet replaced;
        /** At least one document on this side lost to a deletion on the other. */
        boolean deleted;
        final IntArrayList divided = new IntArrayList();

        boolean read(SSTableSegment a, SSTableSegment b, SearchLimit work)
        {
            divided.clear();
            replaced = a.saved.readSaved(a, b, this, work);
            return replaced != null;
        }

        void start(int rows)
        {
            divided.clear();
            deleted = false;
            replaced = new SparseFixedBitSet(rows);
        }

        void save(SSTableSegment a, SSTableSegment b, SearchLimit work)
        {
            int count = replaced.cardinality();
            if (count == 0)
                replaced = NO_ROWS;
            a.saved.save(a, b, replaced, count, this, work);
        }
    }

    final Side first = new Side();
    final Side second = new Side();
    private int next = -1;
    private boolean done;

    boolean compare(SSTableSegment a, SSTableSegment b, VersionRule rule, Budget budget) throws IOException
    {
        if (done)
            return true;
        SearchLimit work = budget.work;
        // Space for both masks and the cursors. The two lists of divided rows grow together.
        long bytes = 16384L + (a.keys.rowCount() + (long) b.keys.rowCount()) / 4;
        work.hold(this, this, bytes + 16L * first.divided.size());
        try
        {
            if (next < 0)
            {
                if (first.read(a, b, work) && second.read(b, a, work) && first.divided.size() == second.divided.size())
                {
                    finish(a, b);
                    return true;
                }
                first.start(a.keys.rowCount());
                second.start(b.keys.rowCount());
                try (RowKeysReader.Cursor rows = a.keys.cursor())
                {
                    next = rows.firstRowWithin(b.keys);
                }
            }
            VersionRule.Document left = new VersionRule.Document();
            VersionRule.Document right = new VersionRule.Document();
            try (RowKeysReader scan = a.keys.copyForMerge();
                 RowKeysReader.Cursor rows = scan.cursor();
                 RowKeysReader.Cursor found = b.keys.cursor())
            {
                int end = rows.endRowWithin(b.keys);
                while (next < end)
                {
                    if (!budget.take(SearchSteps.LOOKUP_IN_ORDER, next, end))
                        return false;
                    rows.seekRow(next);
                    int other = found.find(rows);
                    if (other >= 0)
                    {
                        Relation relation = rule.compare(left.set(rows.timestamp(), rows.hash()), right.set(found.timestamp(other), found.hash(other)));
                        if (relation == Relation.FIRST_REPLACES_SECOND)
                        {
                            second.replaced.set(other);
                            second.deleted |= left.isDeletion() && !right.isDeletion();
                        }
                        else if (relation == Relation.SECOND_REPLACES_FIRST)
                        {
                            first.replaced.set(next);
                            first.deleted |= right.isDeletion() && !left.isDeletion();
                        }
                        else
                        {
                            int size = first.divided.size();
                            if ((size & 255) == 0)
                                work.hold(this, this, bytes + 16L * (size + 256));
                            first.divided.add(next);
                            second.divided.add(other);
                        }
                    }
                    next++;
                }
            }
            // The two lists have the same key order. Each half can still be read by an ordinary search.
            work.hold(this, this, bytes + 24L * first.divided.size() + 12L * Math.max(first.replaced.cardinality(), second.replaced.cardinality()));
            first.save(a, b, work);
            second.save(b, a, work);
            finish(a, b);
            return true;
        }
        finally
        {
            work.release(this);
        }
    }

    private void finish(SSTableSegment a, SSTableSegment b)
    {
        a.remember(b, first.replaced);
        b.remember(a, second.replaced);
        done = true;
    }

    static void lock(ReentrantLock lock, SearchLimit work)
    {
        try
        {
            while (!lock.tryLock(1, TimeUnit.MILLISECONDS))
                work.spend(0);
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
    }

    /**
     * Each entry holds the row in the high half and the first shard row that replaced it, plus one, in the low half.
     * One writer fills empty slots and publishes a new table when half full. An earlier view can keep reading either
     * table since any marks added after its comparison lie beyond its end.
     */
    static final class Marks
    {
        private static final AtomicLongArray EMPTY = new AtomicLongArray(0);
        private volatile AtomicLongArray table = EMPTY;
        private int size;

        void mark(int row, int by, InMemory owner, SearchLimit work)
        {
            AtomicLongArray current = table;
            int place = 0;
            if (current != EMPTY)
            {
                place = find(current, row);
                if (current.get(place) != 0)
                    return;
            }
            if (size == current.length() / 2)
            {
                int length = Math.max(8, Math.multiplyExact(current.length(), 2));
                owner.reserve((long) length * Long.BYTES, work);
                AtomicLongArray larger = new AtomicLongArray(length);
                for (int i = 0; i < current.length(); i++)
                {
                    if ((i & 1023) == 0)
                        work.spend(SearchSteps.ENTRY * Math.min(1024, current.length() - i));
                    long entry = current.get(i);
                    if (entry != 0)
                        larger.set(find(larger, (int) (entry >>> 32)), entry);
                }
                owner.allocate((long) (length - current.length()) * Long.BYTES, work);
                table = current = larger;
                place = find(current, row);
            }
            current.set(place, ((long) row << 32) | (by + 1L));
            size++;
        }

        private static int find(AtomicLongArray table, int row)
        {
            int mask = table.length() - 1;
            int place = BitMixer.mix(row) & mask;
            while (true)
            {
                long entry = table.get(place);
                if (entry == 0 || (int) (entry >>> 32) == row)
                    return place;
                place = (place + 1) & mask;
            }
        }

        /** Count the marks through this end of the shard, optionally adding them to the mask. */
        int include(@Nullable BitSet rows, int end, SearchLimit work)
        {
            int count = 0;
            AtomicLongArray current = table;
            for (int i = 0; i < current.length(); i++)
            {
                if ((i & 1023) == 0)
                    work.spend(SearchSteps.ENTRY * Math.min(1024, current.length() - i));
                long entry = current.get(i);
                if (entry != 0 && (int) entry <= end)
                {
                    if (rows != null)
                        rows.set((int) (entry >>> 32));
                    count++;
                }
            }
            return count;
        }

        boolean contains(int row, int end)
        {
            AtomicLongArray current = table;
            if (current == EMPTY)
                return false;
            long entry = current.get(find(current, row));
            return entry != 0 && (int) (entry >>> 32) == row && (int) entry <= end;
        }
    }

    /**
     * What a segment has of the next rows of a shard that aren't compared with it yet.
     */
    static final class RowsInSegment
    {
        /** Of one that the Bloom filter doesn't rule out. */
        static final int BYTES_OF_A_ROW = 2 * Integer.BYTES + 2 * Long.BYTES;

        final Shard shard;
        final Segment segment;
        final InMemory pair;
        private final int first;
        private int end;
        /** Which of the rows the Bloom filter doesn't rule out, from the first one on. */
        private final IntArrayList numbers = new IntArrayList(0);
        private int[] found;
        private long[] timestamps;
        private long[] hashes;

        RowsInSegment(Shard shard, Segment segment, InMemory pair)
        {
            this.shard = shard;
            this.segment = segment;
            this.pair = pair;
            first = Math.min(pair.next, shard.end);
            end = first;
        }

        /**
         * @param mostRows how many rows to go through
         * @param mostLookUps how many of them can be looked up
         */
        void take(int mostRows, int mostLookUps)
        {
            int last = (int) Math.min(shard.end, (long) first + mostRows);
            for (; end < last && numbers.size() < mostLookUps; end++)
            {
                if (segment.mayContain(shard.documents.key(end)))
                    numbers.add(end - first);
            }
        }

        boolean isCompared()
        {
            return pair.next >= shard.end;
        }

        int rows()
        {
            return end - first;
        }

        int lookUps()
        {
            return numbers.size();
        }

        /**
         * To be called before the first {@link #find}.
         */
        void allocate()
        {
            found = new int[numbers.size()];
            timestamps = new long[numbers.size()];
            hashes = new long[numbers.size()];
        }

        void find(int lookUp) throws IOException
        {
            int row = segment.findInKeys(shard.documents.rowKey(first + numbers.get(lookUp)));
            if (row >= 0)
            {
                timestamps[lookUp] = segment.timestamp(row);
                hashes[lookUp] = segment.hash(row);
            }
            found[lookUp] = row;
        }
    }

    /** A shard against itself, an sstable, or a shard of an older memtable, of which the rows of one view or all rows count. Only ties need a list. */
    static final class InMemory
    {
        private static final int ROWS_BETWEEN_WAITERS = 1024;
        @VisibleForTesting
        static volatile int minAddedBeforeCleanUp = 4096;

        @Nullable
        private final Memtable memtable;
        private final ReentrantLock advancing = new ReentrantLock();
        private final Marks own = new Marks();
        private final Marks other = new Marks();
        /** In place of the marks for merged documents. */
        private final SharedInMemory ownShared = new SharedInMemory(true);
        private final SharedInMemory otherShared = new SharedInMemory();
        /** The rows of the shard at the last clean-up of these, how many others they had then, and how many entries came since. */
        private int cleanedAt;
        private int sharedAtCleanUp;
        private int addedSince;
        private volatile long[] divided = new long[0];
        private volatile int count;
        /** Publishes marks and divisions for all preceding rows. */
        private volatile int next;
        private volatile int firstDeleted = Integer.MAX_VALUE;
        volatile long bytes;
        private boolean forgotten;
        private long before;

        InMemory(@Nullable Memtable memtable)
        {
            this.memtable = memtable;
        }

        private void reserve(long amount, SearchLimit work)
        {
            work.hold(this, this, bytes - before + amount);
        }

        private synchronized void allocate(long amount, SearchLimit work)
        {
            reserve(amount, work);
            if (memtable != null && !forgotten)
                memtable.markExtraOnHeapUsed(amount, null);
            bytes += amount;
        }

        /**
         * What stays with the memtable isn't memory of the search that adds it.
         */
        private synchronized void allocateForMemtable(long amount)
        {
            if (memtable != null && !forgotten)
                memtable.markExtraOnHeapUsed(amount, null);
            bytes += amount;
            before += amount;
        }

        synchronized void forget()
        {
            forgotten = true;
            if (memtable != null)
                memtable.markExtraOnHeapUsed(-bytes, null);
        }

        /**
         * @param inSegment if the source is one
         */
        boolean compare(Shard shard, JsonIndexView.Source source, @Nullable RowsInSegment inSegment, VersionRule rule, Budget budget) throws IOException
        {
            int end = inSegment == null ? shard.end : inSegment.end;
            if (next >= end)
                return true;
            SearchLimit work = budget.work;
            if (!budget.enter(advancing))
                return false;
            boolean isLocked = true;
            try
            {
                before = memtable == null ? 0 : bytes;
                MemtableDocuments.Shard rows = shard.documents;
                VersionRule.Document left = new VersionRule.Document();
                VersionRule.Document right = new VersionRule.Document();
                int lookUp = 0;
                while (next < end)
                {
                    int row = next;
                    // the rows of merged documents aren't read then, only their keys
                    int cost = source == shard ? SearchSteps.ENTRY_OF_SEVERAL : source instanceof Shard ? SearchSteps.LOOKUP_IN_MEMORY : rows.areMerged() ? SearchSteps.LOOKUP_IN_ORDER : SearchSteps.LOOKUP;
                    if (!budget.take(cost, row, shard.end))
                        return false;
                    int size = count;
                    left.set(rows.timestamp(row), rows.hash(row));
                    if (inSegment != null)
                    {
                        while (lookUp < inSegment.lookUps() && inSegment.numbers.get(lookUp) < row - inSegment.first)
                            lookUp++;
                        boolean isLookedUp = lookUp < inSegment.lookUps() && inSegment.numbers.get(lookUp) == row - inSegment.first;
                        int found = isLookedUp ? inSegment.found[lookUp] : -1;
                        if (found >= 0)
                        {
                            right.set(inSegment.timestamps[lookUp], inSegment.hashes[lookUp]);
                            Relation relation = rule.compare(left, right);
                            if (relation == Relation.SECOND_REPLACES_FIRST && right.isDeletion() && !left.isDeletion())
                                firstDeleted = Math.min(firstDeleted, row);
                            size = add(row, found, relation, size, work);
                        }
                    }
                    else
                    {
                        if (rows.isFailed(row))
                            return false;
                        MemtableDocuments.Shard earlier = ((Shard) source).documents;
                        int previous;
                        if (source == shard)
                        {
                            if (left.isDeletion())
                                own.mark(row, row, this, work);
                            previous = rows.previousVersion(row);
                        }
                        else
                            previous = source.find(rows.rowKey(row));
                        if (previous >= 0)
                        {
                            long time = earlier.timestamp(previous);
                            // A later write can replace several documents tied at the newest time.
                            while (previous >= 0 && earlier.timestamp(previous) == time)
                            {
                                work.spend(SearchSteps.ROW_TESTED);
                                Relation result = rule.compare(left, right.set(time, earlier.hash(previous)));
                                size = add(row, previous, result, size, work);
                                if (result != Relation.FIRST_REPLACES_SECOND)
                                    break;
                                previous = earlier.previousVersion(previous);
                            }
                        }
                    }
                    count = size;
                    next = row + 1;
                    // a search needn't wait for all that another thread compares
                    if (next < end && (next & ROWS_BETWEEN_WAITERS - 1) == 0 && advancing.hasQueuedThreads())
                    {
                        advancing.unlock();
                        isLocked = false;
                        Thread.yield();
                        VersionPairs.lock(advancing, work);
                        isLocked = true;
                        before = memtable == null ? 0 : bytes;
                    }
                }
                return true;
            }
            finally
            {
                if (isLocked)
                    advancing.unlock();
                if (memtable != null)
                    work.release(this);
            }
        }

        private int add(int row, int found, Relation relation, int size, SearchLimit work)
        {
            if (relation == Relation.FIRST_REPLACES_SECOND)
                other.mark(found, row, this, work);
            else if (relation == Relation.SECOND_REPLACES_FIRST)
                own.mark(row, row, this, work);
            else if (relation == Relation.BOTH_PARTS)
            {
                long added = ownShared.add(row, found) + otherShared.add(found, row);
                if (++addedSince >= Math.max(minAddedBeforeCleanUp, sharedAtCleanUp))
                    added -= leaveOutReplaced(row);
                if (added != 0 && memtable == null)
                    allocate(added, work);
                else if (added != 0)
                    allocateForMemtable(added);
            }
            else
            {
                if (size == divided.length)
                {
                    int length = Math.max(8, 2 * size);
                    allocate((length - size) * (long) Long.BYTES, work);
                    divided = Arrays.copyOf(divided, length);
                }
                divided[size++] = ((long) row << 32) | found;
            }
            return size;
        }

        /**
         * A row that is updated again and again has an entry for each time. Views have the rows of the shard up to some moment and take the entries a little later, so only those
         * are left out that were replaced before the last clean-up.
         *
         * @return how many bytes are free
         */
        private long leaveOutReplaced(int row)
        {
            long before = ownShared.bytes() + otherShared.bytes();
            sharedAtCleanUp = SharedInMemory.leaveOutReplaced(ownShared, otherShared, cleanedAt);
            cleanedAt = row;
            addedSince = 0;
            return before - ownShared.bytes() - otherShared.bytes();
        }

        boolean deletedBefore(int end)
        {
            return firstDeleted < end;
        }

        /**
         * @return false if the view is so old that it has to be taken again
         */
        boolean apply(int end, ComparedRows.Part shard, ComparedRows.Part segment)
        {
            if (own.table != Marks.EMPTY)
                shard.include(own, end);
            if (other.table != Marks.EMPTY)
                segment.include(other, end);
            return ownShared.addTo(shard.shared, end) && otherShared.addTo(segment.shared, end);
        }

        boolean hasDivisions()
        {
            return count != 0;
        }

        void divide(int end, ComparedRows.Part shard, ComparedRows.Part segment, SearchLimit work)
        {
            int size = count;
            long[] pairs = divided;
            for (int i = 0; i < size; i++)
            {
                int row = (int) (pairs[i] >>> 32);
                if (row >= end)
                    break;
                work.spend(SearchSteps.ENTRY_OF_SEVERAL);
                shard.divide(row, segment, (int) pairs[i]);
            }
        }
    }
}
