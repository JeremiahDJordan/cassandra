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

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.KeyColumns;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.service.reads.sorted.RowKey;

/**
 * The order within a segment or shard. Ranks can be compared within one segment only. The rows that leave
 * it carry the values themselves, in the same form as the place of the page.
 */
public final class SortedFields
{
    private static final byte[] MISSING = Encodings.sortKey(null, SegmentKeys.MAX_STRING_BYTES);

    public interface Documents
    {
        /** The place from the row, for strings that the index has only the start of. */
        @Nullable
        byte[] read(int input, int row) throws IOException;
    }

    public interface Keys
    {
        RowKey get(int input, int row) throws IOException;
    }

    @Nullable
    final KeyColumns keyColumns;
    @Nullable
    private final Keys keys;
    final SortOrder order;
    private final Documents documents;
    private final byte[][] prefixes;
    private final StepCounter steps;

    public SortedFields(SortOrder order, Documents documents, SearchLimit work)
    {
        this(order, documents, work, null, null);
    }

    public SortedFields(SortOrder order, Documents documents, SearchLimit work, @Nullable KeyColumns keyColumns, @Nullable Keys keys)
    {
        this.keyColumns = keyColumns;
        this.keys = keys;
        this.order = order;
        this.documents = documents;
        this.steps = new StepCounter(work);
        prefixes = new byte[order.fields().size()][];
        for (int i = 0; i < prefixes.length; i++)
            if (!isKey(i))
                prefixes[i] = SegmentKeys.prefix(order.fields().get(i).path, SegmentKeys.VALUE);
    }

    static boolean isMissing(byte[] value)
    {
        return value[0] == Encodings.SORT_MISSING || value[0] == Encodings.SORT_MISSING_LAST;
    }

    boolean byToken(@Nullable byte[] value)
    {
        return prefixes.length == 1 && !isKey(0) && (value == null || !SegmentKeys.isCut(value));
    }

    boolean isKey(int i)
    {
        return keyColumns != null && keyColumns.isKey(i);
    }

    @Nullable
    SortOrder.Missing missing()
    {
        return order.fields().get(0).missing;
    }

    /** A walk of the second field needs only the rest of each place, including when a string is cut. */
    SortedFields afterFirst(int[] positions)
    {
        SortOrder rest = order.afterFirst();
        return new SortedFields(rest, (input, row) -> {
            byte[] key = documents.read(positions[input], row);
            if (key == null)
                return null;
            byte[][] values = order.split(key);
            return rest.join(Arrays.copyOfRange(values, 1, values.length));
        }, steps.limit());
    }

    byte[] withFirst(@Nullable byte[] value, byte[][] rest)
    {
        byte[][] values = new byte[rest.length + 1][];
        values[0] = order.fields().get(0).value(value == null ? MISSING : value);
        System.arraycopy(rest, 0, values, 1, rest.length);
        return order.join(values);
    }

    public void finish()
    {
        steps.finish();
    }

    /** Each segment opens its columns only as far as its ties go. */
    final class Rows implements Closeable
    {
        private final int input;
        private final TableRows table;
        @Nullable
        private final SegmentReader disk;
        @Nullable
        private final MemorySegment memory;
        private final Column[] columns = new Column[prefixes.length];
        private final PriorityQueue<Place> best = new PriorityQueue<>(Collections.reverseOrder());
        private Place candidate = new Place();

        Rows(int input, TableRows table, @Nullable SegmentReader disk, @Nullable MemorySegment memory)
        {
            this.input = input;
            this.table = table;
            this.disk = disk;
            this.memory = memory;
        }

        @Nullable
        SortOrder.Missing missing()
        {
            return SortedFields.this.missing();
        }

        boolean byToken(@Nullable byte[] value)
        {
            return SortedFields.this.byToken(value);
        }

        boolean startsWithKey()
        {
            return isKey(0);
        }

        private Column column(int field) throws IOException
        {
            if (columns[field] == null)
            {
                Column column = new Column(field);
                columns[field] = column;
                column.open();
            }
            return columns[field];
        }

        Place candidate(int row, boolean walked, @Nullable byte[] first)
        {
            candidate.set(row, walked, first);
            return candidate;
        }

        void kept(@Nullable Place replaced)
        {
            candidate = replaced == null ? new Place() : replaced;
        }

        int askForRanks(int[] rows, int count) throws IOException
        {
            return count == 0 ? 0 : column(0).readOrAskForRanks(rows, count);
        }

        void collect(int[] rows, int count, int asked, SortedKeys range, @Nullable SortedSearch.Start start, int limit) throws IOException
        {
            if (count == 0)
                return;
            Column first = column(0);
            if (first.field.missing != null && first.missingRanks == null && range.isNarrowed() && range.unordered().isEmpty())
                first.missingRanks = new int[0];
            int[] ranks = first.ranks(rows, count, asked);
            steps.add((long) count * SearchSteps.ENTRY);
            int ties = 0;
            int worst = -1;
            for (int i = 0; i < count; i++)
            {
                int rank = ranks[i];
                if (best.size() == limit)
                {
                    if (best.peek().rank(0) != worst)
                    {
                        worst = best.peek().rank(0);
                        first.findWorseRanks(worst);
                    }
                    if (rank >= first.firstWorse && rank <= first.lastWorse)
                        continue;
                    int c = first.compare(rank, best.peek().rank(0));
                    if (first.field.isDescending ? c < 0 : c > 0)
                        continue;
                }
                // Leave ties with the boundary or the worst row for one read of the second column.
                if (prefixes.length > 1 && (!best.isEmpty() && first.compare(rank, best.peek().rank(0)) == 0 ||
                                            start != null && start.fields != null && first.compareToStart(rank, start.fields[0]) == 0))
                {
                    rows[ties] = rows[i];
                    ranks[ties++] = rank;
                    continue;
                }
                Place place = candidate(rows[i], false, null);
                place.ranks[0] = rank + 1;
                keep(place, start, limit);
            }
            tied(rows, ties, ranks, null, start, limit);
        }

        /** On a walk the first value is known, otherwise each row has its own rank. */
        void tied(int[] rows, int count, @Nullable int[] firstRanks, @Nullable byte[] first,
                  @Nullable SortedSearch.Start start, int limit) throws IOException
        {
            if (count == 0)
                return;
            int[] ranks = null;
            if (prefixes.length > 1 && isKey(1))
            {
                if (disk.isAsking())
                    RowKeyLookUps.loadTokens(List.of(table), disk.prefetches(), List.of(rows), new int[]{ count }, steps.limit());
            }
            else if (prefixes.length > 1)
            {
                Column second = column(1);
                int asked = 0;
                if (disk.isAsking())
                {
                    asked = second.readOrAskForRanks(rows, count);
                    disk.startAsked();
                }
                ranks = second.ranks(rows, count, asked);
                steps.add((long) count * SearchSteps.ENTRY);
            }
            for (int i = 0; i < count; i++)
            {
                Place place = candidate(rows[i], firstRanks == null, first);
                if (firstRanks != null)
                    place.ranks[0] = firstRanks[i] + 1;
                if (ranks != null)
                    place.ranks[1] = ranks[i] + 1;
                keep(place, start, limit);
            }
        }

        /** Within a partition the first clustering column is already in order, in one direction or the other. */
        void partition(int first, int end, SegmentFilter filter, @Nullable SortedSearch.Start start, int limit) throws IOException
        {
            boolean descending = order.fields().get(0).isDescending;
            boolean backward = keyColumns.first().type.isReversed() != descending;
            int skip = 0;
            if (start != null && start.fields != null)
            {
                // The first value can tie, so include the whole run at the page boundary.
                int high = end - first;
                while (skip < high)
                {
                    int mid = (skip + high) >>> 1;
                    int row = backward ? end - 1 - mid : first + mid;
                    byte[] value = candidate(row, false, null).value(0);
                    if (SortedKeys.compareValues(value, start.fields[0], descending) < 0)
                        skip = mid + 1;
                    else
                        high = mid;
                }
            }
            if (backward)
            {
                // Look up words in ascending order within a block so their lists needn't restart for each row.
                int[] matched = new int[SegmentMatches.ROWS_FOR_A_PAGE];
                for (int to = end - skip; to > first; to -= matched.length)
                {
                    int count = 0;
                    int from = Math.max(first, to - matched.length);
                    steps.add((long) (to - from) * SearchSteps.ENTRY);
                    for (int row = from; row < to; row++)
                        if (filter.matches(row))
                            matched[count++] = row;
                    while (count > 0)
                        if (!take(matched[--count], descending, start, limit))
                            return;
                }
            }
            else
            {
                for (int row = first + skip; row < end; row++)
                {
                    steps.add(SearchSteps.ENTRY);
                    if (filter.matches(row) && !take(row, descending, start, limit))
                        return;
                }
            }
        }

        private boolean take(int row, boolean descending, @Nullable SortedSearch.Start start, int limit) throws IOException
        {
            Place place = candidate(row, false, null);
            if (best.size() == limit && SortedKeys.compareValues(place.value(0), best.peek().value(0), descending) > 0)
                return false;
            keep(place, start, limit);
            return true;
        }

        void keep(Place place, @Nullable SortedSearch.Start start, int limit) throws IOException
        {
            if (start != null && !place.isAfter(start))
                return;
            if (best.size() == limit && place.compareTo(best.peek()) >= 0)
                return;
            kept(best.size() == limit ? best.poll() : null);
            best.add(place);
        }

        SortedSearch.Hit hit(int row, @Nullable byte[] first) throws IOException
        {
            return candidate(row, true, first).hit();
        }

        void clear()
        {
            best.clear();
        }

        /**
         * @return the best rows, from the last to the first
         */
        List<Place> takePlaces()
        {
            List<Place> places = new ArrayList<>(best.size());
            while (!best.isEmpty())
                places.add(best.poll());
            return places;
        }

        List<SortedSearch.Hit> take() throws IOException
        {
            List<SortedSearch.Hit> hits = new ArrayList<>(best.size());
            while (!best.isEmpty())
                hits.add(best.poll().hit());
            Collections.reverse(hits);
            return hits;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(columns);
        }

        final class Place implements Comparable<Place>
        {
            private int row;
            private boolean walked;
            private final byte[][] values = new byte[prefixes.length][];
            private final int[] ranks = new int[prefixes.length];
            @Nullable
            private byte[][] whole;
            private RowKey key;
            private ByteBuffer partition;

            private void set(int row, boolean walked, @Nullable byte[] first)
            {
                Arrays.fill(values, null);
                Arrays.fill(ranks, 0);
                whole = null;
                key = null;
                partition = null;
                this.row = row;
                this.walked = walked;
                if (walked && !isKey(0))
                    values[0] = first == null ? MISSING : first;
            }

            private TableRows table()
            {
                return table;
            }

            private int rank(int i) throws IOException
            {
                if (ranks[i] == 0)
                {
                    steps.add(SearchSteps.ENTRY);
                    ranks[i] = 1 + column(i).rank(row);
                }
                return ranks[i] - 1;
            }

            private ByteBuffer partition() throws IOException
            {
                if (partition == null)
                {
                    steps.add(SearchSteps.ENTRY_OF_SEVERAL);
                    partition = table.key(row);
                }
                return partition;
            }

            private byte[] value(int i) throws IOException
            {
                if (isKey(i))
                {
                    if (values[i] == null)
                    {
                        steps.add(SearchSteps.ENTRY_OF_SEVERAL);
                        if (key == null)
                            key = keys.get(input, row);
                        values[i] = keyColumns.value(i, key);
                    }
                    return values[i];
                }
                if (values[i] == null)
                {
                    Column column = column(i);
                    if (memory != null)
                    {
                        steps.add(SearchSteps.ENTRY);
                        // Another reader may still be building the column.
                        if (column.byRow == null)
                        {
                            steps.add(SearchSteps.LOOKUP_IN_MEMORY);
                            column.byRow = memory.valuesByRow(column.prefix);
                        }
                        byte[] value = column.byRow == null ? whole(i) : column.byRow.get(row);
                        values[i] = value == null ? MISSING : value;
                    }
                    else
                        values[i] = column.value(rank(i));
                }
                if (SegmentKeys.isCut(values[i]))
                {
                    byte[] value = whole(i);
                    // A newer document can have a different place. It has its own entry.
                    if (Arrays.equals(SegmentKeys.cut(value), values[i]))
                        values[i] = value;
                }
                return order.fields().get(i).value(values[i]);
            }

            private byte[] whole(int i) throws IOException
            {
                if (whole == null)
                {
                    byte[] key = documents.read(input, row);
                    whole = key == null ? new byte[prefixes.length][] : order.split(key);
                }
                return whole[i] == null ? MISSING : whole[i];
            }

            boolean isAfter(SortedSearch.Start start) throws IOException
            {
                if (start.fields == null)
                {
                    // The walk ended between groups. Even a cut string stands for the entire group here.
                    int c = column(0).compareToStart(rank(0), start.value == null ? MISSING : start.value);
                    if (c != 0)
                        return order.fields().get(0).isDescending ? c < 0 : c > 0;
                }
                else
                {
                    for (int i = 0; i < values.length; i++)
                    {
                        int c;
                        if (disk != null && (i != 0 || !walked) && !isKey(i))
                        {
                            Column column = column(i);
                            c = column.compareToStart(rank(i), start.fields[i]);
                            if (c == 0 && column.cutStart)
                                c = Arrays.compareUnsigned(value(i), start.fields[i]);
                        }
                        else
                            c = Arrays.compareUnsigned(value(i), start.fields[i]);
                        if (c != 0)
                            return order.fields().get(i).isDescending ? c < 0 : c > 0;
                    }
                }
                return start.isBefore(table.token(row), table, row);
            }

            @Override
            public int compareTo(Place other)
            {
                try
                {
                    for (int i = 0; i < values.length; i++)
                    {
                        int c;
                        if (disk != null && (i != 0 || !walked) && !isKey(i))
                        {
                            int rank = rank(i);
                            int otherRank = other.rank(i);
                            c = column(i).compare(rank, otherRank);
                            if (c == 0 && rank == otherRank && column(i).isCut(rank))
                                c = Arrays.compareUnsigned(value(i), other.value(i));
                        }
                        else
                            c = Arrays.compareUnsigned(value(i), other.value(i));
                        if (c != 0)
                            return order.fields().get(i).isDescending ? -c : c;
                    }
                    if (disk != null)
                        return Integer.compare(row, other.row);
                    TableRows otherTable = other.table();
                    int c = Long.compare(table.token(row), otherTable.token(other.row));
                    return c != 0 ? c : TableRows.compareKeys(table, row, otherTable, other.row);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            }

            private byte[] first() throws IOException
            {
                byte[] value = value(0);
                return isKey(0) ? value : isMissing(value) ? null : SegmentKeys.cut(value);
            }

            SortedSearch.Hit hit() throws IOException
            {
                for (int i = 0; i < values.length; i++)
                    values[i] = value(i);
                return new SortedSearch.Hit(input, row, first(), order.join(values));
            }
        }

        private final class Column implements Closeable
        {
            private final byte[] prefix;
            private final SortOrder.Field field;
            private SegmentReader.RankColumn column;
            private SegmentCursor cursor;
            private ValuesByRow byRow;
            private Map<Integer, Integer> few;
            private List<byte[]> values;
            private int[] fewRanks = new int[0];
            private byte[] boundary;
            private int startRank;
            private boolean atStart;
            private boolean cutStart;
            private int[] missingRanks;
            private int firstWorse;
            private int lastWorse;
            private int lastRank;
            private byte[] last;

            private Column(int i)
            {
                this.prefix = prefixes[i];
                this.field = order.fields().get(i);
            }

            private boolean isMissingRank(int rank) throws IOException
            {
                if (rank == 0)
                    return true;
                for (int missing : missingRanks())
                    if (rank == missing)
                        return true;
                return false;
            }

            /**
             * @return the ranks of the values that count as missing
             */
            private int[] missingRanks() throws IOException
            {
                if (missingRanks == null)
                {
                    int[] ranks = new int[SortedKeys.UNORDERED.length];
                    int found = 0;
                    for (int i = 0; i < ranks.length; i++)
                    {
                        byte[] value = SortedKeys.UNORDERED[i];
                        if (column == null)
                        {
                            int index = Collections.binarySearch(values, value, Arrays::compareUnsigned);
                            if (index >= 0)
                                ranks[found++] = index + 1;
                        }
                        else
                        {
                            lastRank = 0;
                            steps.add(i == 0 ? SearchSteps.LOOKUP : SearchSteps.LOOKUP_IN_ORDER);
                            if (cursor.findNext(SegmentKeys.key(prefix, value), i == 0))
                                ranks[found++] = cursor.rank();
                        }
                    }
                    missingRanks = Arrays.copyOf(ranks, found);
                }
                return missingRanks;
            }

            private int compare(int left, int right) throws IOException
            {
                if (field.missing == null || left == right)
                    return Integer.compare(left, right);
                boolean a = isMissingRank(left);
                boolean b = isMissingRank(right);
                return a || b ? compareMissing(a, b) : Integer.compare(left, right);
            }

            /**
             * Sets {@link #firstWorse} and {@link #lastWorse}, between which each rank comes after this one in the order. Others can, too.
             */
            private void findWorseRanks(int rank) throws IOException
            {
                boolean isMissing = field.missing != null && isMissingRank(rank);
                firstWorse = field.isDescending ? 0 : rank + 1;
                lastWorse = field.isDescending ? rank - 1 : Integer.MAX_VALUE;
                if (field.missing == null || field.missing == SortOrder.Missing.LAST && !isMissing)
                    return;
                firstWorse = Math.max(1, firstWorse);
                if (isMissing)
                {
                    firstWorse = 1;
                    lastWorse = Integer.MAX_VALUE;
                }
                if (field.missing == SortOrder.Missing.LAST || missingRanks().length > 0)
                    lastWorse = 0;
            }

            private int compareMissing(boolean left, boolean right)
            {
                int c = Boolean.compare(left, right);
                return (field.missing == SortOrder.Missing.FIRST) == field.isDescending ? c : -c;
            }

            private void open() throws IOException
            {
                if (memory != null)
                    return;
                steps.add(SearchSteps.LOOKUP);
                cursor = disk.cursor();
                column = disk.column(prefix, cursor);
                if (column != null)
                    return;

                // There is no column when at most MAX_ROWS_IN_BLOCK rows have the path.
                few = new HashMap<>();
                values = new ArrayList<>();
                for (boolean more = cursor.seek(prefix, prefix.length); more && cursor.hasPrefix(prefix); more = cursor.advance())
                {
                    values.add(Arrays.copyOfRange(cursor.key(), prefix.length, cursor.length()));
                    try (PostingList rows = cursor.postingList())
                    {
                        for (int row = rows.nextPosting(); row != PostingList.END_OF_STREAM; row = rows.nextPosting())
                            few.put(row, values.size());
                    }
                }
            }

            private int readOrAskForRanks(int[] rows, int count) throws IOException
            {
                return column == null ? 0 : column.readOrAskForRanks(rows, count);
            }

            private int[] ranks(int[] rows, int count, int asked) throws IOException
            {
                if (column != null)
                    return column.ranks(rows, count, asked);
                if (fewRanks.length < count)
                    fewRanks = new int[count];
                for (int i = 0; i < count; i++)
                    fewRanks[i] = rank(rows[i]);
                return fewRanks;
            }

            private int rank(int row) throws IOException
            {
                return column == null ? few.getOrDefault(row, 0) : column.rank(row);
            }

            /** Find the page boundary once, even if all rows have the same first field. */
            private int compareToStart(int rank, byte[] start) throws IOException
            {
                if (field.missing != null)
                {
                    boolean missing = isMissingRank(rank);
                    if (missing || isMissing(start))
                        return compareMissing(missing, isMissing(start));
                }
                if (boundary != start)
                {
                    boundary = start;
                    byte[] value = SegmentKeys.cut(start);
                    cutStart = SegmentKeys.isCut(value);
                    if (Arrays.equals(value, MISSING))
                    {
                        startRank = 0;
                        atStart = true;
                    }
                    else if (column == null)
                    {
                        int index = Collections.binarySearch(values, value, Arrays::compareUnsigned);
                        atStart = index >= 0;
                        startRank = atStart ? index + 1 : -index;
                    }
                    else
                    {
                        lastRank = 0;
                        steps.add(SearchSteps.LOOKUP);
                        byte[] key = SegmentKeys.key(prefix, value);
                        if (cursor.seek(key, key.length) && cursor.hasPrefix(prefix))
                        {
                            startRank = cursor.rank();
                            atStart = Arrays.equals(cursor.key(), 0, cursor.length(), key, 0, key.length);
                        }
                        else
                            startRank = column.values + 1;
                    }
                }
                return rank == startRank && !atStart ? 1 : Integer.compare(rank, startRank);
            }

            private void seek(int rank) throws IOException
            {
                if (lastRank != rank)
                {
                    steps.add(SearchSteps.JUMP);
                    column.seek(cursor, rank);
                    lastRank = rank;
                    last = null;
                }
            }

            private boolean isCut(int rank) throws IOException
            {
                if (rank == 0 || missingRanks != null && isMissingRank(rank))
                    return false;
                if (column == null)
                    return SegmentKeys.isCut(values.get(rank - 1));
                seek(rank);
                return cursor.length() == prefix.length + 1 + SegmentKeys.MAX_STRING_BYTES && cursor.key()[prefix.length] == SegmentKeys.STRING;
            }

            private byte[] value(int rank) throws IOException
            {
                if (rank == 0)
                    return MISSING;
                if (column == null)
                    return values.get(rank - 1);
                seek(rank);
                if (last == null)
                    last = Arrays.copyOfRange(cursor.key(), prefix.length, cursor.length());
                return last;
            }

            @Override
            public void close()
            {
                FileUtils.closeQuietly(column, cursor);
            }
        }
    }
}
