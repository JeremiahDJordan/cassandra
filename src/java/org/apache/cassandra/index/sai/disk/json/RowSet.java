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

import java.io.IOException;
import java.util.Arrays;
import java.util.function.LongPredicate;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.LSBRadixSorter;

/**
 * Rows of a segment, ascending, each once. It is a list of them, or has a bit for each row of the segment as soon as that takes less.
 */
public final class RowSet
{
    private static final int ROWS_AT_ONCE = 1024;

    private final int rowCount;
    /** {@code null} if there are bits. */
    @Nullable
    private int[] list;
    @Nullable
    private FixedBitSet bits;
    private int size;

    private RowSet(int rowCount, @Nullable int[] list, @Nullable FixedBitSet bits, int size)
    {
        this.rowCount = rowCount;
        this.list = list;
        this.bits = bits;
        this.size = size;
    }

    public interface Test
    {
        boolean test(int row) throws IOException;
    }

    /**
     * Takes rows in any order, and the same ones several times.
     */
    public static final class Builder
    {
        /** Of fewer bytes nobody keeps count. */
        private static final int MIN_BYTES_HELD = 1024;
        private static final int MIN_ROWS_WITH_BITS = 4096;

        private final int rowCount;
        private final LongPredicate canHold;
        private boolean isRefused;
        @Nullable
        private int[] list = new int[16];
        private int size;
        private boolean isAscending = true;
        @Nullable
        private FixedBitSet bits;

        /**
         * @param rowCount of the segment, whose later rows are left out
         * @param segment as of {@link SearchLimit#hold}
         */
        public Builder(int rowCount, SearchLimit work, Object segment)
        {
            this(rowCount, holdIn(work, segment), 0);
        }

        /**
         * @param canHold gets the bytes of all rows before the memory for them is taken. If it refuses them there will be no set
         * @param expected how many rows there will be, about
         */
        public Builder(int rowCount, LongPredicate canHold, long expected)
        {
            this.rowCount = rowCount;
            this.canHold = canHold;
            if (expected > list.length)
                makeRoom((int) Math.min(expected, rowCount));
        }

        private static LongPredicate holdIn(SearchLimit work, Object segment)
        {
            // stands for the set, which the limit must not keep
            Object part = new Object();
            return bytes -> {
                if (bytes >= MIN_BYTES_HELD)
                    work.hold(segment, part, bytes);
                return true;
            };
        }

        boolean isRefused()
        {
            return isRefused;
        }

        public void add(int row)
        {
            if (row >= rowCount)
                return;
            if (bits == null && size == list.length)
                makeRoom(1);
            if (bits != null)
            {
                bits.set(row);
                return;
            }
            isAscending &= size == 0 || list[size - 1] < row;
            list[size++] = row;
        }

        /**
         * @param rows ascending between the two places
         */
        void add(int[] rows, int from, int to)
        {
            while (to > from && rows[to - 1] >= rowCount)
                to--;
            if (from == to)
                return;
            if (bits == null && size + to - from > list.length)
                makeRoom(to - from);
            if (isRefused)
                return;
            if (bits != null)
            {
                setAll(rows, from, to);
                return;
            }
            isAscending &= size == 0 || list[size - 1] < rows[from];
            System.arraycopy(rows, from, list, size, to - from);
            size += to - from;
        }

        void add(PostingList rows) throws IOException
        {
            for (int row = rows.nextPosting(); row != PostingList.END_OF_STREAM; row = rows.nextPosting())
                add(row);
        }

        void add(RowSet rows)
        {
            if (rows.bits == null)
            {
                add(rows.list, 0, rows.size);
                return;
            }
            if (bits == null)
                useBits();
            if (!isRefused)
                bits.or(rows.bits);
        }

        private void makeRoom(int more)
        {
            long length = Math.max(size + (long) more, 2L * list.length);
            // a row can come many times
            if (length * Integer.SIZE >= rowCount && (rowCount > MIN_ROWS_WITH_BITS || length > rowCount))
            {
                useBits();
                return;
            }
            if (canTake(length * Integer.BYTES))
                list = Arrays.copyOf(list, (int) length);
        }

        private boolean canTake(long bytes)
        {
            isRefused = isRefused || !canHold.test(bytes);
            // the rows after these don't matter then
            if (isRefused)
                size = 0;
            return !isRefused;
        }

        private void useBits()
        {
            if (!canTake(rowCount / Byte.SIZE))
                return;
            bits = new FixedBitSet(Math.max(1, rowCount));
            setAll(list, 0, size);
            list = null;
        }

        private void setAll(int[] rows, int from, int to)
        {
            // one word after the other, as most rows are neighbours
            long[] words = bits.getBits();
            int place = 0;
            long word = 0;
            for (int i = from; i < to; i++)
            {
                int row = rows[i];
                if (row >> 6 != place)
                {
                    words[place] |= word;
                    place = row >> 6;
                    word = 0;
                }
                word |= 1L << row;
            }
            words[place] |= word;
        }

        /**
         * @return how many rows have to be put in order
         */
        int unordered()
        {
            return bits != null || isAscending ? 0 : size;
        }

        /**
         * @return {@code null} if the rows were refused
         */
        public RowSet build()
        {
            if (isRefused)
                return null;
            if (bits != null)
                return new RowSet(rowCount, null, bits, bits.cardinality());
            if (!isAscending)
            {
                // faster than Arrays.sort by far
                new LSBRadixSorter().sort(Integer.SIZE - Integer.numberOfLeadingZeros(rowCount), list, size);
                int kept = 0;
                for (int i = 0; i < size; i++)
                {
                    if (kept == 0 || list[kept - 1] != list[i])
                        list[kept++] = list[i];
                }
                size = kept;
            }
            return new RowSet(rowCount, list, null, size);
        }
    }

    public static RowSet empty()
    {
        return of(new int[0]);
    }

    /**
     * @param rows ascending, which the set can change
     */
    public static RowSet of(int[] rows)
    {
        // only bits need the number of all rows
        return new RowSet(0, rows, null, rows.length);
    }

    /**
     * @param bits which the set can keep
     */
    static RowSet of(FixedBitSet bits, int rowCount)
    {
        RowSet set = new RowSet(rowCount, null, bits, bits.cardinality());
        return (long) set.size * Integer.SIZE < rowCount ? of(set.toArray()) : set;
    }

    public int size()
    {
        return size;
    }

    /**
     * @return the same rows without the room for others
     */
    RowSet compact()
    {
        return bits != null || list.length == size ? this : new RowSet(rowCount, Arrays.copyOf(list, size), null, size);
    }

    /**
     * @return about how much memory it takes
     */
    public long bytes()
    {
        return bits != null ? (long) Long.BYTES * bits.getBits().length : (long) Integer.BYTES * list.length;
    }

    public boolean isEmpty()
    {
        return size == 0;
    }

    public boolean contains(int row)
    {
        return bits != null ? row < rowCount && bits.get(row) : Arrays.binarySearch(list, 0, size, row) >= 0;
    }

    public RowIterator iterator()
    {
        return new RowIterator()
        {
            private int place;

            @Override
            public int next()
            {
                if (bits == null)
                    return place < size ? list[place++] : END;
                return advance(place);
            }

            @Override
            public int advance(int row)
            {
                if (bits == null)
                {
                    place = firstFrom(list, size, place, row);
                    return next();
                }
                int next = nextBit(row);
                place = next == END ? rowCount : next + 1;
                return next;
            }

            @Override
            public int mark(long[] marks, int first, int end, int row) throws IOException
            {
                if (bits == null)
                    return RowIterator.super.mark(marks, first, end, row);
                if (row >= end)
                    return row;
                addBits(bits.getBits(), row, marks, row - first, Math.min(end, rowCount) - row);
                return advance(end);
            }
        };
    }

    /**
     * Adds some of the bits to others, from one place on to another.
     */
    public static void addBits(long[] bits, int from, long[] target, int to, int count)
    {
        while (count > 0)
        {
            int added = Math.min(count, Long.SIZE - (to & 63));
            long word = bits[from >> 6] >>> from;
            // the rest is in the next one
            if ((from & 63) + added > Long.SIZE)
                word |= bits[(from >> 6) + 1] << -from;
            if (added < Long.SIZE)
                word &= (1L << added) - 1;
            target[to >> 6] |= word << to;
            from += added;
            to += added;
            count -= added;
        }
    }

    /**
     * @return the place in the list of the first row that isn't before this one
     */
    private static int firstFrom(int[] list, int size, int from, int row)
    {
        if (from == size || list[from] >= row)
            return from;
        int step = 1;
        while (step < size - from && list[from + step] < row)
        {
            from += step;
            step *= 2;
        }
        for (step /= 2; step > 0; step /= 2)
        {
            if (step < size - from && list[from + step] < row)
                from += step;
        }
        return from + 1;
    }

    public int[] toArray()
    {
        if (bits == null)
            return Arrays.copyOf(list, size);
        int[] rows = new int[size];
        readBits(rows, 0);
        return rows;
    }

    /**
     * @param first where to start
     * @return the number of rows that were read
     */
    private int readBits(int[] target, int first)
    {
        if (first >= rowCount)
            return 0;
        long[] words = bits.getBits();
        int read = 0;
        int place = first >> 6;
        long word = words[place] & -1L << first;
        while (true)
        {
            for (; word != 0; word &= word - 1)
            {
                if (read == target.length)
                    return read;
                target[read++] = (place << 6) + Long.numberOfTrailingZeros(word);
            }
            if (++place == words.length)
                return read;
            word = words[place];
        }
    }

    private int nextBit(int row)
    {
        return row < rowCount ? bits.nextSetBit(row) : RowIterator.END;
    }

    /**
     * Leaves out the rows that aren't in the other set.
     */
    void retainAll(RowSet other)
    {
        if (bits != null && other.bits != null)
        {
            bits.and(other.bits);
            size = bits.cardinality();
            return;
        }
        if (bits != null)
        {
            // it isn't longer than that of the other one
            int[] both = new int[other.size];
            int kept = 0;
            for (int i = 0; i < other.size; i++)
            {
                if (contains(other.list[i]))
                    both[kept++] = other.list[i];
            }
            bits = null;
            list = both;
            size = kept;
            return;
        }
        filterList(other, true);
    }

    /**
     * Leaves out the rows that are in the other set.
     */
    void removeAll(RowSet other)
    {
        if (bits != null && other.bits != null)
        {
            bits.andNot(other.bits);
            size = bits.cardinality();
        }
        else if (bits != null)
        {
            for (int i = 0; i < other.size; i++)
                bits.clear(other.list[i]);
            size = bits.cardinality();
        }
        else
            filterList(other, false);
    }

    private void filterList(RowSet other, boolean retain)
    {
        if (other.bits == null)
            size = filter(list, size, other.list, other.size, retain);
        else
        {
            int kept = 0;
            for (int i = 0; i < size; i++)
            {
                if (other.contains(list[i]) == retain)
                    list[kept++] = list[i];
            }
            size = kept;
        }
    }

    /**
     * Keeps those of the rows that the set has, in their places from the first one on.
     *
     * @param rows ascending
     * @return how many are kept
     */
    int filter(int[] rows, int size)
    {
        if (bits == null)
            return filter(rows, size, list, this.size, true);
        int kept = 0;
        for (int i = 0; i < size; i++)
        {
            if (bits.get(rows[i]))
                rows[kept++] = rows[i];
        }
        return kept;
    }

    static int filter(int[] rows, int size, int[] wanted, int count, boolean retain)
    {
        int kept = 0;
        for (int i = 0, next = 0; i < size; i++)
        {
            next = firstFrom(wanted, count, next, rows[i]);
            if ((next < count && wanted[next] == rows[i]) == retain)
                rows[kept++] = rows[i];
        }
        return kept;
    }

    void retain(Test test) throws IOException
    {
        int kept = 0;
        if (bits == null)
        {
            for (int i = 0; i < size; i++)
            {
                int row = list[i];
                if (test.test(row))
                    list[kept++] = row;
            }
        }
        else
        {
            for (int row = nextBit(0); row != RowIterator.END; row = nextBit(row + 1))
            {
                if (test.test(row))
                    kept++;
                else
                    bits.clear(row);
            }
        }
        size = kept;
    }

    /**
     * Leaves out the rows that aren't alive, see {@link TableRows#withoutDead}.
     */
    void retainLiving(TableRows tableRows)
    {
        if (bits == null)
        {
            size = tableRows.withoutDead(list, size);
            return;
        }
        int[] rows = new int[ROWS_AT_ONCE];
        int[] living = new int[ROWS_AT_ONCE];
        int kept = 0;
        for (int first = 0; ; )
        {
            int read = readBits(rows, first);
            if (read == 0)
                break;
            first = rows[read - 1] + 1;
            System.arraycopy(rows, 0, living, 0, read);
            int left = tableRows.withoutDead(living, read);
            kept += left;
            for (int i = left == read ? read : 0, next = 0; i < read; i++)
            {
                if (next < left && living[next] == rows[i])
                    next++;
                else
                    bits.clear(rows[i]);
            }
        }
        size = kept;
    }

    /**
     * @param segment as of {@link SearchLimit#hold}
     * @return a set with the same rows that can be changed
     */
    RowSet copy(SearchLimit work, Object segment)
    {
        if (size > 0)
            work.hold(segment, new Object(), bits != null ? rowCount / Byte.SIZE : (long) size * Integer.BYTES);
        return new RowSet(rowCount, list == null ? null : Arrays.copyOf(list, size), bits == null ? null : bits.clone(), size);
    }
}
