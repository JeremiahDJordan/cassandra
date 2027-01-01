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
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.search.FilterTooLargeException;
import org.apache.cassandra.index.json.text.RowFilter;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.sai.disk.json.SortedSearch.Way;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * Filters and sorted pages over the segments in memory of the shards of a memtable. It sees the documents that were there when it was made.
 */
public final class MemorySearch
{
    /**
     * The words of a shard whose segment doesn't have them.
     */
    public interface Texts
    {
        /**
         * @return the rows of the shard that match, which mustn't be changed
         */
        RowSet rows(TextQuery query, SearchLimit work) throws IOException;

        /**
         * @return about how many rows of the shard match
         */
        double expectedRows(TextQuery query, SearchLimit work) throws IOException;
    }

    /**
     * A segment and what only the memtable knows of its rows.
     */
    public static final class Shard
    {
        private final MemorySegment segment;
        private final TableRows tableRows;
        private final int rows;
        @Nullable
        private final Texts texts;
        /** As of {@link TableRows#fewWanted}, once it was asked for. */
        private int fewWanted;
        private boolean isFewKnown;
        @Nullable
        private int[] wanted;

        public Shard(MemorySegment segment, TableRows tableRows)
        {
            this(segment, tableRows, null);
        }

        /**
         * @param texts {@code null} if no path is analyzed
         */
        public Shard(MemorySegment segment, TableRows tableRows, @Nullable Texts texts)
        {
            this.segment = segment;
            this.tableRows = tableRows;
            this.texts = texts;
            this.rows = segment.rows();
        }

        public int rowCount()
        {
            return rows;
        }

        private boolean areFewWanted()
        {
            if (!isFewKnown)
                fewWanted = tableRows.fewWanted(rows);
            isFewKnown = true;
            return fewWanted >= 0;
        }

        private RowSet wanted()
        {
            if (wanted == null)
                wanted = tableRows.wanted(rows);
            return RowSet.of(wanted.clone());
        }

        /**
         * @return the number of rows with the key, with those of later documents
         */
        int count(byte[] key)
        {
            MemoryRows value = segment.trie().get(key(key));
            return value == null ? 0 : value.count;
        }

        double expectedRows(TextQuery query, SearchLimit work) throws IOException
        {
            return texts == null ? rows : texts.expectedRows(query, work);
        }

        /**
         * @return the number of rows in the range, more than {@code most} if there are more
         */
        long countInRange(SegmentCondition condition, long most, SearchLimit work)
        {
            if (Arrays.compareUnsigned(condition.from, condition.to) >= 0)
                return 0;
            StepCounter steps = new StepCounter(work);
            steps.add(SearchSteps.LOOKUP_IN_MEMORY);
            long count = 0;
            Iterator<MemoryRows> values = segment.trie().slice(key(condition.from), true, key(condition.to), false).valueIterator();
            while (count <= most && values.hasNext())
            {
                steps.add(SearchSteps.VALUE_IN_MEMORY);
                count += values.next().count;
            }
            steps.finish();
            return count;
        }

        /**
         * @param isExact whether every row has to match all conditions; otherwise others can be there, if it would cost less to read these
         */
        public RowSet rows(List<SegmentCondition> conditions, boolean isExact, SearchLimit work) throws IOException
        {
            RowSet rows = withoutTests(conditions, isExact, work);
            List<SegmentCondition> tests = tests(conditions);
            if (!tests.isEmpty())
                rows.retain(row -> !isLeftOut(tests, row));
            return rows;
        }

        /**
         * @return the same rows with others that {@link #isLeftOut} tells
         */
        public RowSet rowsToTest(List<SegmentCondition> conditions, boolean isExact, SearchLimit work) throws IOException
        {
            return withoutTests(conditions, isExact, work);
        }

        private RowSet withoutTests(List<SegmentCondition> conditions, boolean isExact, SearchLimit work) throws IOException
        {
            StepCounter steps = new StepCounter(work);
            try
            {
                RowSet rows = matching(conditions, null, isExact, steps);
                steps.finish();
                return rows;
            }
            finally
            {
                release(work);
            }
        }

        /**
         * @param tests the conditions of which each only tells of single rows whether they match
         */
        public boolean isLeftOut(List<SegmentCondition> tests, int row) throws IOException
        {
            for (int i = 0; i < tests.size(); i++)
            {
                if (tests.get(i).leavesOut(this, row))
                    return true;
            }
            return false;
        }

        /**
         * To be called when nobody uses the rows of a search in this shard any more.
         */
        public void release(SearchLimit work)
        {
            work.release(segment);
        }

        /**
         * @param wide gets the ranges whose rows take long to look for, which are left to the caller; {@code null} to test them here
         * @return the rows without a look at the conditions that are tests, {@code null} if all others are such ranges
         */
        @Nullable
        private RowSet matching(List<SegmentCondition> conditions, @Nullable List<ValuesInRange> wide, boolean isExact, StepCounter steps) throws IOException
        {
            List<RowSet> sets = new ArrayList<>(conditions.size() + 1);
            int fewest = Integer.MAX_VALUE;
            boolean areFewWanted = areFewWanted();
            if (areFewWanted && fewWanted == 0)
                return RowSet.empty();
            List<ValuesInRange> tested = wide == null ? new ArrayList<>() : wide;
            boolean isWantedListed = false;
            // most are few, and the others leave out more
            List<RowSet> excluded = new ArrayList<>();
            boolean hasTests = false;
            for (SegmentCondition condition : SegmentMatches.cheapestFirst(conditions))
            {
                if (condition.isTest())
                {
                    hasTests = true;
                    continue;
                }
                if (!isExact && SegmentMatches.isLeftToRows(condition, fewest))
                {
                    condition.wasSkipped = true;
                    continue;
                }
                boolean isWalk = condition.kind == SegmentCondition.Kind.PATTERN && condition.grams.isEmpty() || condition.isLongWalk();
                if (isWalk && areFewWanted && !isWantedListed && fewest > SegmentMatches.MAX_ROWS_WITHOUT_WALK)
                {
                    isWantedListed = true;
                    sets.add(wanted());
                    fewest = Math.min(fewest, sets.get(sets.size() - 1).size());
                }
                // a walk over the strings or words costs more than a look at the documents
                if (!isExact && isWalk && fewest <= SegmentMatches.MAX_ROWS_WITHOUT_WALK)
                {
                    condition.wasSkipped = true;
                    continue;
                }
                if (condition.kind == SegmentCondition.Kind.NOT)
                {
                    excluded.add(rows(condition.members.get(0), isExact, steps));
                    continue;
                }
                RowSet rows = null;
                if (condition.kind == SegmentCondition.Kind.RANGE)
                {
                    // no longer than it takes to go through the values of all rows
                    rows = rowsInRange(condition, (long) this.rows * SearchSteps.ENTRY_OF_SEVERAL, steps);
                    ValuesByRow values = rows == null ? segment.valuesByRow(condition.prefix) : null;
                    if (values != null)
                    {
                        tested.add(new ValuesInRange(values, condition));
                        continue;
                    }
                }
                if (rows == null)
                    rows = candidates(condition, isExact, steps);
                if (rows.isEmpty())
                    return rows;
                sets.add(rows);
                fewest = Math.min(fewest, rows.size());
            }
            // these have rows without a document, and no range has
            if (sets.isEmpty() && (!excluded.isEmpty() || hasTests && wide == null && tested.isEmpty()))
            {
                sets.add(documents(steps));
                fewest = sets.get(0).size();
            }
            // one that asks for a filter can do without the list if there is no other one
            boolean isNeeded = sets.isEmpty() ? wide == null : fewest > Math.max(MAX_ROWS_WITHOUT_WANTED, this.rows / ROWS_LOOKED_AT_FOR_ONE);
            if (areFewWanted && !isWantedListed && isNeeded)
                sets.add(wanted());
            if (sets.isEmpty() && wide == null && !tested.isEmpty())
                sets.add(documents(steps));
            if (sets.isEmpty())
                return null;
            sets.sort(Comparator.comparingInt(RowSet::size));
            RowSet matching = sets.get(0);
            for (int i = 1; i < sets.size(); i++)
                matching.retainAll(sets.get(i));
            for (RowSet rows : excluded)
                matching.removeAll(rows);
            // without a condition nothing has left out the rows without a document, which are none most of the time
            if (conditions.isEmpty() && count(SegmentKeys.prefix("", SegmentKeys.PATH)) < this.rows)
                matching.retainAll(documents(steps));
            if (wide == null && !tested.isEmpty())
            {
                matching.retain(row -> {
                    steps.add((long) SearchSteps.ROW_TESTED * tested.size());
                    return areInRanges(tested, row);
                });
            }
            matching.retainLiving(tableRows);
            return isExact ? withStrings(conditions, matching, steps) : matching;
        }

        private static boolean areInRanges(List<ValuesInRange> ranges, int row)
        {
            for (int i = 0; i < ranges.size(); i++)
            {
                if (!ranges.get(i).has(row))
                    return false;
            }
            return true;
        }

        /**
         * @param conditions none to take all rows
         * @param isWanted another condition on the rows
         * @param work as of {@link #rows(List, SearchLimit)}
         * @return the rows that match, for a search in another index of the same rows, which has to call {@link #release} at its end
         */
        public RowFilter filter(List<SegmentCondition> conditions, IntPredicate isWanted, SearchLimit work) throws IOException
        {
            List<ValuesInRange> wide = new ArrayList<>();
            StepCounter steps = new StepCounter(work);
            RowSet matching = matching(conditions, wide, false, steps);
            steps.finish();
            // those of the matching rows that aren't wanted are tested
            List<SegmentCondition> tests = tests(conditions);
            return new Filter(matching, wide, tests.isEmpty() ? isWanted : row -> {
                try
                {
                    return isWanted.test(row) && !isLeftOut(tests, row);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            });
        }

        private final class Filter implements RowFilter
        {
            /** {@code null} for all rows. */
            @Nullable
            private final RowSet matching;
            private final List<ValuesInRange> wide;
            private final IntPredicate isWanted;
            private final int[] tested = new int[1];

            private Filter(@Nullable RowSet matching, List<ValuesInRange> wide, IntPredicate isWanted)
            {
                this.matching = matching;
                this.wide = wide;
                this.isWanted = isWanted;
            }

            @Override
            public int firstRow()
            {
                return 0;
            }

            @Override
            public int endRow()
            {
                return rows;
            }

            @Override
            public long costOfRows()
            {
                if (matching != null)
                    return matching.size();
                return areFewWanted() ? fewWanted + rows / ROWS_LOOKED_AT_FOR_ONE : Long.MAX_VALUE;
            }

            @Override
            public RowIterator rows()
            {
                // the search tests each of them
                return (matching == null ? wanted() : matching).iterator();
            }

            @Override
            public boolean matches(int row)
            {
                if (matching != null)
                    return matching.contains(row) && areInRanges(wide, row) && isWanted.test(row);
                tested[0] = row;
                return isWanted.test(row) && areInRanges(wide, row) && tableRows.withoutDead(tested, 1) > 0;
            }
        }

        /**
         * @return the rows that match, and for a pattern with {@link SegmentCondition#grams} others too, which {@link #withStrings} leaves out when the other
         * conditions have been tested
         */
        private RowSet candidates(SegmentCondition condition, boolean isExact, StepCounter steps) throws IOException
        {
            return condition.grams.isEmpty() ? rows(condition, isExact, steps) : withGrams(condition);
        }

        /**
         * @param isExact whether the strings of a pattern are tested if its {@link SegmentCondition#grams} give the rows
         */
        private RowSet rows(SegmentCondition condition, boolean isExact, StepCounter steps) throws IOException
        {
            switch (condition.kind)
            {
                case INTERSECTION:
                    RowSet ofAll = candidates(condition.members.get(0), isExact, steps);
                    for (int i = 1; i < condition.members.size() && !ofAll.isEmpty(); i++)
                        ofAll = intersect(ofAll, candidates(condition.members.get(i), isExact, steps));
                    return isExact ? withStrings(condition.members, ofAll, steps) : ofAll;
                case TEXT:
                    return texts.rows(condition.text, condition.work).copy(condition.work, segment);
                case NOT:
                    RowSet documents = documents(steps);
                    documents.removeAll(rows(condition.members.get(0), isExact, steps));
                    return documents;
                case PATTERN:
                    if (!condition.grams.isEmpty())
                        return isExact ? withStrings(List.of(condition), withGrams(condition), steps) : withGrams(condition);
                default:
                    RowSet.Builder found = builder(steps.limit());
                    addRows(condition, isExact, found, steps);
                    return ordered(found, steps);
            }
        }

        /**
         * The rows of an alternative needn't be a set of their own, unless they are made of several.
         */
        private void addRows(SegmentCondition condition, boolean isExact, RowSet.Builder found, StepCounter steps) throws IOException
        {
            switch (condition.kind)
            {
                case EXISTS:
                    addRows(key(SegmentMatches.withKind(condition.prefix, SegmentKeys.PATH)), found, steps);
                    break;
                case UNION:
                    for (SegmentCondition member : condition.members)
                        addRows(member, isExact, found, steps);
                    break;
                case ANY_OF:
                    for (byte[] key : condition.keys)
                        addRows(key(key), found, steps);
                    break;
                case RANGE:
                case ELEMENT_IN_RANGE:
                    addRowsInRange(condition, Long.MAX_VALUE, found, steps);
                    break;
                case PATTERN:
                    if (condition.grams.isEmpty())
                    {
                        addMatching(condition, condition.prefix, found);
                        addMatching(condition, SegmentMatches.withKind(condition.prefix, SegmentKeys.ELEMENT), found);
                        break;
                    }
                case INTERSECTION:
                case TEXT:
                case NOT:
                    found.add(rows(condition, isExact, steps));
                    break;
                case ROWS:
                    found.add(condition.in(this));
                    break;
                default:
                    throw new IllegalStateException("Unknown kind of condition: " + condition.kind);
            }
        }

        private RowSet.Builder builder(SearchLimit work)
        {
            return new RowSet.Builder(rows, work, segment);
        }

        private static RowSet ordered(RowSet.Builder found, StepCounter steps)
        {
            // to put them in order takes longer than to read them
            steps.add((long) SearchSteps.ENTRY_OF_SEVERAL * found.unordered());
            return found.build();
        }

        private static RowSet intersect(RowSet a, RowSet b)
        {
            RowSet few = a.size() <= b.size() ? a : b;
            few.retainAll(few == a ? b : a);
            return few;
        }

        /**
         * @return {@code null} if there are more than so many
         */
        @Nullable
        private RowSet rowsInRange(SegmentCondition condition, long most, StepCounter steps)
        {
            RowSet.Builder found = builder(steps.limit());
            return addRowsInRange(condition, most, found, steps) ? ordered(found, steps) : null;
        }

        /**
         * @return whether there aren't more than so many
         */
        private boolean addRowsInRange(SegmentCondition condition, long most, RowSet.Builder found, StepCounter steps)
        {
            if (Arrays.compareUnsigned(condition.from, condition.to) >= 0)
                return true;
            long left = most;
            steps.add(SearchSteps.LOOKUP_IN_MEMORY);
            Iterator<MemoryRows> values = segment.trie().slice(key(condition.from), true, key(condition.to), false).valueIterator();
            while (values.hasNext())
            {
                MemoryRows value = values.next();
                long stepsOfValue = SearchSteps.VALUE_IN_MEMORY + (long) SearchSteps.ENTRY * value.count;
                left -= stepsOfValue;
                if (left < 0)
                    return false;
                steps.add(stepsOfValue);
                value.addTo(found, segment.slices());
            }
            return true;
        }

        /**
         * @return the rows with all of the keys, whose strings may not match
         */
        private RowSet withGrams(SegmentCondition condition)
        {
            StepCounter steps = new StepCounter(condition.work);
            RowSet rows = null;
            for (byte[] gram : condition.grams)
            {
                RowSet ofGram = rows(key(gram), steps);
                rows = rows == null ? ofGram : intersect(rows, ofGram);
                if (rows.isEmpty())
                    break;
            }
            steps.finish();
            return rows;
        }

        /**
         * @param rows with the {@link SegmentCondition#grams} of all patterns among the conditions
         * @return those whose strings match these patterns
         */
        private RowSet withStrings(List<SegmentCondition> conditions, RowSet rows, StepCounter steps) throws IOException
        {
            for (SegmentCondition condition : conditions)
            {
                if (condition.grams.isEmpty() || rows.isEmpty())
                    continue;
                // a row can have several strings at a path through arrays
                ValuesByRow values = SegmentKeys.isOfAny(condition.prefix) ? null : segment.valuesByRow(condition.prefix);
                if (values != null)
                {
                    rows.retain(new StringTest(condition, values, steps));
                    continue;
                }
                // or another thread is making them
                RowSet.Builder ofStrings = builder(condition.work);
                addMatching(condition, condition.prefix, ofStrings);
                addMatching(condition, SegmentMatches.withKind(condition.prefix, SegmentKeys.ELEMENT), ofStrings);
                rows.retainAll(ordered(ofStrings, steps));
            }
            return rows;
        }

        private final class StringTest implements RowSet.Test
        {
            private final SegmentCondition condition;
            private final ValuesByRow values;
            private final StepCounter steps;
            private final KeyPattern keys;
            private byte[] key;
            @Nullable
            private RowSet ofElements;

            private StringTest(SegmentCondition condition, ValuesByRow values, StepCounter steps)
            {
                this.condition = condition;
                this.values = values;
                this.steps = steps;
                this.keys = new KeyPattern(condition.pattern, condition.prefix, steps, false);
                this.key = condition.prefix;
            }

            @Override
            public boolean test(int row) throws IOException
            {
                steps.add(SearchSteps.ROW_TESTED);
                byte[] value = values.get(row);
                if (value == null)
                    return false;
                if (value[0] == SegmentKeys.ARRAY)
                {
                    if (ofElements == null)
                    {
                        RowSet.Builder found = builder(condition.work);
                        addMatching(condition, SegmentMatches.withKind(condition.prefix, SegmentKeys.ELEMENT), found);
                        ofElements = ordered(found, steps);
                    }
                    return ofElements.contains(row);
                }
                int length = condition.prefix.length + value.length;
                if (key.length < length)
                    key = Arrays.copyOf(condition.prefix, 2 * length);
                System.arraycopy(value, 0, key, condition.prefix.length, value.length);
                return keys.test(key, 0, 0, length);
            }
        }

        /**
         * @param prefix of the values or the elements at a path
         */
        private void addMatching(SegmentCondition condition, byte[] prefix, RowSet.Builder found) throws IOException
        {
            StepCounter steps = new StepCounter(condition.work);
            KeyPattern keys = new KeyPattern(condition.pattern, prefix, steps, false);
            byte[] end = KeyPattern.end(keys.start());
            byte[] from = keys.start();
            while (from != null)
            {
                MemorySegment.Source source = segment.source(from, end);
                from = null;
                int others = 0;
                while (from == null && source.advance())
                {
                    if (keys.test(source.key(), source.shared(), source.shared(), source.length()))
                    {
                        others = 0;
                        steps.add(SearchSteps.ENTRY * source.count());
                        source.addRows(found);
                    }
                    else if (++others % KEYS_BEFORE_JUMP == 0)
                    {
                        from = keys.next();
                        if (keys.isOver())
                            break;
                    }
                }
            }
            steps.finish();
        }

        private RowSet documents(StepCounter steps)
        {
            return rows(key(SegmentKeys.prefix("", SegmentKeys.PATH)), steps);
        }

        private RowSet rows(ByteComparable key, StepCounter steps)
        {
            RowSet.Builder found = builder(steps.limit());
            addRows(key, found, steps);
            return found.build();
        }

        private void addRows(ByteComparable key, RowSet.Builder found, StepCounter steps)
        {
            steps.add(SearchSteps.LOOKUP_IN_MEMORY);
            MemoryRows value = segment.trie().get(key);
            if (value == null)
                return;
            steps.add(SearchSteps.ENTRY * value.count);
            value.addTo(found, segment.slices());
        }

        /**
         * @return the number of rows, without those of later documents
         */
        private int read(MemoryRows value, int[] target, @Nullable RowSlices.Reader reader)
        {
            int size;
            if (reader == null)
            {
                value.copyTo(target, 0, segment.slices());
                size = value.count;
            }
            else
                size = reader.next(target);
            while (size > 0 && target[size - 1] >= rows)
                size--;
            return size;
        }
    }

    /**
     * Tests single rows by their values at a path.
     */
    private static final class ValuesInRange
    {
        private final ValuesByRow values;
        private final byte[] from;
        private final byte[] to;

        private ValuesInRange(ValuesByRow values, SegmentCondition range)
        {
            this.values = values;
            this.from = withoutPrefix(range.from, range.prefix);
            this.to = withoutPrefix(range.to, range.prefix);
        }

        private static byte[] withoutPrefix(byte[] key, byte[] prefix)
        {
            return Arrays.copyOfRange(key, prefix.length, key.length);
        }

        private boolean has(int row)
        {
            byte[] value = values.get(row);
            return value != null && Arrays.compareUnsigned(value, from) >= 0 && Arrays.compareUnsigned(value, to) < 0;
        }
    }

    private static final class Walk
    {
        private final int position;
        private final Shard shard;
        @Nullable
        private final RowSet matching;
        private final Iterator<Map.Entry<ByteComparable.Preencoded, MemoryRows>> entries;
        private byte[] key;
        private MemoryRows rows;

        private Walk(int position, Shard shard, @Nullable RowSet matching, Iterator<Map.Entry<ByteComparable.Preencoded, MemoryRows>> entries)
        {
            this.position = position;
            this.shard = shard;
            this.matching = matching;
            this.entries = entries;
        }

        private boolean next(int prefixLength, boolean skipUnordered)
        {
            while (entries.hasNext())
            {
                Map.Entry<ByteComparable.Preencoded, MemoryRows> entry = entries.next();
                key = entry.getKey().asByteComparableArray(MemorySegment.KEY_VERSION);
                if (skipUnordered && Encodings.hasNoOrder(key[prefixLength]))
                    continue;
                rows = entry.getValue();
                return true;
            }
            return false;
        }
    }

    /** The rows that a search can want are looked for if the conditions leave more than so many, and more than one in so many of all rows. */
    private static final int MAX_ROWS_WITHOUT_WANTED = 1024;
    private static final int ROWS_LOOKED_AT_FOR_ONE = 256;
    /** After so many strings that don't match, a pattern looks for the next one that can. */
    private static final int KEYS_BEFORE_JUMP = 32;

    private final List<Shard> shards;
    @Nullable
    private final SortedFields.Rows[] fields;
    private Place candidate;
    /** Of the page, for the rows that would be in it. */
    private List<SegmentCondition> tests = List.of();

    public MemorySearch(List<Shard> shards)
    {
        this(shards, null);
    }

    private MemorySearch(List<Shard> shards, @Nullable SortedFields.Rows[] fields)
    {
        this.shards = shards;
        this.fields = fields;
    }

    public MemorySearch withFields(SortedFields order)
    {
        SortedFields.Rows[] fields = new SortedFields.Rows[shards.size()];
        for (int i = 0; i < fields.length; i++)
        {
            Shard shard = shards.get(i);
            fields[i] = order.new Rows(i, shard.tableRows, null, shard.segment);
        }
        return new MemorySearch(shards, fields);
    }

    /**
     * @return those that only tell of single rows whether they match
     */
    public static List<SegmentCondition> tests(List<SegmentCondition> conditions)
    {
        List<SegmentCondition> tests = new ArrayList<>(conditions);
        tests.removeIf(condition -> !condition.isTest());
        return tests;
    }

    private static ByteComparable key(byte[] key)
    {
        return ByteComparable.preencoded(MemorySegment.KEY_VERSION, key);
    }

    /**
     * A page as {@link SortedSearch} gives it, and in the same two ways, a walk through the values of the path or a look at the value of each
     * matching row.
     */
    public List<SortedSearch.Hit> page(String path, boolean isDescending, List<SegmentCondition> conditions, @Nullable SortedSearch.Start start, int limit,
                                       SearchLimit work)
    throws IOException
    {
        return page(path, isDescending, conditions, start, limit, Way.CHOOSE, work);
    }

    List<SortedSearch.Hit> page(String path, boolean isDescending, List<SegmentCondition> conditions, @Nullable SortedSearch.Start start, int limit, Way way,
                                SearchLimit work)
    throws IOException
    {
        if (shards.isEmpty())
            return Collections.emptyList();

        StepCounter steps = new StepCounter(work);
        try
        {
            List<SortedSearch.Hit> hits = page(path, isDescending, conditions, start, limit, way, steps);
            steps.finish();
            return hits;
        }
        finally
        {
            for (Shard shard : shards)
                shard.release(work);
        }
    }

    private List<SortedSearch.Hit> page(String path, boolean isDescending, List<SegmentCondition> conditions, @Nullable SortedSearch.Start start, int limit, Way way,
                                        StepCounter steps)
    throws IOException
    {
        tests = tests(conditions);
        conditions = new ArrayList<>(conditions);
        conditions.removeIf(SegmentCondition::isTest);
        if (fields != null && fields[0].startsWithKey())
            return byKey(conditions, start, limit, steps);
        byte[] prefix = SegmentKeys.prefix(path, SegmentKeys.VALUE);
        conditions.replaceAll(condition -> withoutElements(condition, steps));
        SortedKeys keys = SortedKeys.of(prefix, conditions);
        if (keys.isEmpty())
            return Collections.emptyList();
        // the ranges at the path say where to walk, so their rows aren't looked for
        List<SegmentCondition> others = new ArrayList<>(conditions);
        others.removeIf(condition -> condition.isRangeAt(prefix));
        List<RowSet> matching = new ArrayList<>(shards.size());
        // of all shards
        boolean areKnown = true;
        for (Shard shard : shards)
        {
            boolean isKnown = !others.isEmpty() || shard.areFewWanted();
            areKnown &= isKnown;
            matching.add(isKnown ? shard.matching(others, null, false, steps) : null);
        }

        long budget = Long.MAX_VALUE;
        if (areKnown && way != Way.WALK)
        {
            long rowsMatching = 0;
            for (RowSet ofShard : matching)
                rowsMatching += ofShard.size();
            if (rowsMatching == 0)
                return Collections.emptyList();
            long rows = 0;
            for (Shard shard : shards)
                rows += shard.rows;
            long testsOfCollecting = rowsMatching * SearchSteps.ENTRY_OF_SEVERAL / SearchSteps.ROW_TESTED;
            boolean isWalkLonger = (double) limit * rows / rowsMatching > testsOfCollecting;
            // collecting makes a list of the values by row, which the page isn't worth if so few tests can be enough
            budget = way == Way.COLUMN ? 0 : Math.max(Math.min(limit, rowsMatching), isWalkLonger ? 0 : testsOfCollecting);
        }
        if (budget > 0)
        {
            try
            {
                List<SortedSearch.Hit> hits = walk(prefix, keys, isDescending, matching, start, limit, budget, steps);
                if (hits != null)
                    return hits;
            }
            catch (FilterTooLargeException e)
            {
                // no other way was wanted, or the rows of the filter aren't known
                if (budget == Long.MAX_VALUE)
                    throw e;
            }
        }
        List<SortedSearch.Hit> hits = collect(prefix, keys, isDescending, matching, start, limit, steps);
        return hits != null ? hits : walk(prefix, keys, isDescending, matching, start, limit, Long.MAX_VALUE, steps);
    }

    /**
     * @return the range of values of a union if no array has an element in the other range, otherwise the union
     */
    private SegmentCondition withoutElements(SegmentCondition union, StepCounter steps)
    {
        if (union.kind != SegmentCondition.Kind.UNION || union.members.size() != 2)
            return union;
        for (int i = 0; i < 2; i++)
        {
            SegmentCondition other = union.members.get(1 - i);
            if (union.members.get(i).kind == SegmentCondition.Kind.ELEMENT_IN_RANGE && other.kind == SegmentCondition.Kind.RANGE && !isAnyIn(union.members.get(i), steps))
                return other;
        }
        return union;
    }

    private boolean isAnyIn(SegmentCondition range, StepCounter steps)
    {
        for (Shard shard : shards)
        {
            if (shard.countInRange(range, 0, steps.limit()) > 0)
                return true;
        }
        return false;
    }

    /**
     * @return {@code null} if it needs more tests than the budget
     */
    @Nullable
    private List<SortedSearch.Hit> walk(byte[] prefix, SortedKeys keys, boolean isDescending, List<RowSet> matching, @Nullable SortedSearch.Start start, int limit,
                                        long budget, StepCounter steps)
    throws IOException
    {
        boolean startsAtMissing = start != null && start.value == null;
        SortOrder.Missing missing = fields == null ? null : fields[0].missing();
        boolean first = missing == null ? !isDescending : missing == SortOrder.Missing.FIRST;
        List<byte[]> unordered = missing == null ? List.of() : keys.unordered();
        List<SortedSearch.Hit> hits = new ArrayList<>(limit);
        if (first && (start == null || startsAtMissing))
            addMissing(hits, prefix, matching, start, limit, steps, !keys.isNarrowed(), unordered);
        if (hits.size() < limit && (first || !startsAtMissing)
            && !walkValues(hits, prefix, keys, isDescending, matching, startsAtMissing ? null : start, limit, budget, steps))
            return null;
        if (hits.size() < limit && !first)
            addMissing(hits, prefix, matching, startsAtMissing ? start : null, limit, steps, !keys.isNarrowed(), unordered);
        return hits;
    }

    /**
     * Looks at the values of all matching rows.
     *
     * @return {@code null} if another thread is making the values by row
     */
    @Nullable
    private List<SortedSearch.Hit> collect(byte[] prefix, SortedKeys keys, boolean isDescending, List<RowSet> matching, @Nullable SortedSearch.Start start, int limit,
                                           StepCounter steps)
    throws IOException
    {
        Comparator<Place> order = (a, b) -> {
            if (fields != null)
                return a.compareTo(b);
            int byValue = SortedKeys.compareValues(a.hit.value, b.hit.value, isDescending);
            return byValue != 0 ? byValue : a.compareTo(b);
        };
        SortOrder.Missing missing = fields == null ? null : fields[0].missing();
        // the worst one first
        PriorityQueue<Place> best = new PriorityQueue<>(order.reversed());
        for (int i = 0; i < shards.size(); i++)
        {
            if (matching.get(i).isEmpty())
                continue;
            Shard shard = shards.get(i);
            ValuesByRow values = shard.segment.valuesByRow(prefix);
            if (values == null)
                return null;
            RowIterator rows = matching.get(i).iterator();
            for (int row = rows.next(); row != RowIterator.END; row = rows.next())
            {
                steps.add(SearchSteps.ENTRY_OF_SEVERAL);
                byte[] value = values.get(row);
                if (keys.isNarrowed() && (value == null || !keys.hasValue(value)))
                    continue;
                if (missing != null && value != null && Encodings.hasNoOrder(value[0]))
                    value = null;
                if (best.size() == limit && SortedKeys.compareValues(value, best.peek().hit.value, isDescending, missing) > 0)
                    continue;
                int afterStart = start == null ? 1 : SortedKeys.compareValues(value, start.value, isDescending, missing);
                if (afterStart < 0)
                    continue;
                keep(best, new SortedSearch.Hit(i, row, value), afterStart == 0 ? start : null, limit);
            }
        }

        List<SortedSearch.Hit> hits = new ArrayList<>(best.size());
        addInOrder(hits, best);
        return hits;
    }

    private List<SortedSearch.Hit> byKey(List<SegmentCondition> conditions, @Nullable SortedSearch.Start start, int limit, StepCounter steps) throws IOException
    {
        PriorityQueue<Place> best = new PriorityQueue<>(Comparator.reverseOrder());
        List<SegmentCondition> filter = conditions.isEmpty() ? List.of(SegmentCondition.isDocument()) : conditions;
        for (int i = 0; i < shards.size(); i++)
        {
            RowIterator rows = shards.get(i).matching(filter, null, false, steps).iterator();
            for (int row = rows.next(); row != RowIterator.END; row = rows.next())
                keep(best, new SortedSearch.Hit(i, row, null), start, limit);
        }
        List<SortedSearch.Hit> hits = new ArrayList<>(best.size());
        addInOrder(hits, best);
        return hits;
    }

    /**
     * @return whether the page was done within the budget of tests
     */
    private boolean walkValues(List<SortedSearch.Hit> hits, byte[] prefix, SortedKeys keys, boolean isDescending, List<RowSet> matching,
                               @Nullable SortedSearch.Start start, int limit, long budget, StepCounter steps)
    throws IOException
    {
        boolean skipUnordered = fields != null && fields[0].missing() != null;
        byte[] first = keys.from;
        byte[] end = keys.end;
        byte[] startKey = null;
        if (start != null)
        {
            startKey = SegmentKeys.key(prefix, start.value);
            if (!isDescending)
                first = SortedKeys.greater(first, startKey);
            else
                end = SortedKeys.lesser(end, Arrays.copyOf(startKey, startKey.length + 1));
            if (Arrays.compareUnsigned(first, end) >= 0)
                return true;
        }

        Comparator<Walk> order = (a, b) -> Arrays.compareUnsigned(a.key, b.key);
        PriorityQueue<Walk> queue = new PriorityQueue<>(shards.size(), isDescending ? order.reversed() : order);
        for (int i = 0; i < shards.size(); i++)
        {
            if (matching.get(i) != null && matching.get(i).isEmpty())
                continue;
            Trie<MemoryRows> values = shards.get(i).segment.trie().slice(key(first), true, key(end), false);
            Walk walk = new Walk(i, shards.get(i), matching.get(i), values.entryIterator(isDescending ? Direction.REVERSE : Direction.FORWARD));
            if (walk.next(prefix.length, skipUnordered))
                queue.add(walk);
        }

        PriorityQueue<Place> group = new PriorityQueue<>(Comparator.reverseOrder());
        int[] rows = new int[0];
        long tested = 0;
        while (!queue.isEmpty() && hits.size() < limit)
        {
            byte[] key = queue.peek().key;
            boolean isStart = Arrays.equals(key, startKey);
            byte[] value = null;
            SortedSearch.Hit firstHit = null;
            while (!queue.isEmpty() && Arrays.equals(queue.peek().key, key))
            {
                Walk walk = queue.poll();
                if (tested + walk.rows.count > budget)
                    return false;
                // each row is looked for among those of the filter
                steps.add(SearchSteps.walked(key.length) + (long) (walk.matching == null ? SearchSteps.ENTRY : SearchSteps.ROW_TESTED) * walk.rows.count);
                int count = fields == null ? walk.rows.count : Math.min(walk.rows.count, RowSlices.LONGEST);
                if (rows.length < count)
                    rows = new int[count];
                RowSlices.Reader reader = count == walk.rows.count ? null : walk.shard.segment.slices().new Reader(walk.rows.start, walk.rows.count);
                do
                {
                    int size = walk.shard.read(walk.rows, rows, reader);
                    tested += size;
                    if (walk.matching == null)
                        size = walk.shard.tableRows.withoutDead(rows, size);
                    for (int i = 0; i < size; i++)
                    {
                        if (walk.matching != null && !walk.matching.contains(rows[i]))
                            continue;
                        // the others are tested if they are better than those that are kept
                        if (fields == null && !isStart && firstHit == null && group.isEmpty() && walk.shard.isLeftOut(tests, rows[i]))
                            continue;
                        if (value == null)
                            value = Arrays.copyOfRange(key, prefix.length, key.length);
                        SortedSearch.Hit hit = new SortedSearch.Hit(walk.position, rows[i], value);
                        if (fields == null && !isStart && firstHit == null && group.isEmpty())
                        {
                            firstHit = hit;
                            continue;
                        }
                        if (firstHit != null)
                        {
                            keep(group, firstHit, null, limit - hits.size());
                            firstHit = null;
                        }
                        keep(group, hit, isStart ? start : null, limit - hits.size(), true);
                    }
                }
                while (reader != null && reader.hasNext());
                if (walk.next(prefix.length, skipUnordered))
                    queue.add(walk);
            }
            if (firstHit != null)
                hits.add(firstHit);
            else
                addInOrder(hits, group);
        }
        return true;
    }

    private void keep(PriorityQueue<Place> best, SortedSearch.Hit hit, @Nullable SortedSearch.Start start, int limit) throws IOException
    {
        keep(best, hit, start, limit, false);
    }

    private void keep(PriorityQueue<Place> best, SortedSearch.Hit hit, @Nullable SortedSearch.Start start, int limit, boolean inGroup) throws IOException
    {
        SortedFields.Rows.Place full = fields == null || inGroup && fields[hit.input].byToken(hit.value)
                                       ? null : fields[hit.input].candidate(hit.row, true, hit.value);
        if (fields != null && candidate == null)
            candidate = new Place();
        Place place = fields == null ? new Place() : candidate;
        place.set(hit, shards.get(hit.input).tableRows, full);
        if (start != null && !(full == null ? start.isBefore(place.token, place.tableRows, hit.row) : full.isAfter(start)))
            return;
        if (best.size() == limit && best.comparator().compare(place, best.peek()) <= 0)
            return;
        if (shards.get(hit.input).isLeftOut(tests, hit.row))
            return;
        Place replaced = best.size() == limit ? best.poll() : null;
        if (full != null)
            fields[hit.input].kept(replaced != null && replaced.hit.input == hit.input ? replaced.full : null);
        if (fields != null)
            candidate = replaced;
        best.add(place);
    }

    private void addInOrder(List<SortedSearch.Hit> hits, PriorityQueue<Place> best) throws IOException
    {
        int first = hits.size();
        while (!best.isEmpty())
        {
            Place place = best.poll();
            SortedSearch.Hit hit = place.hit;
            if (place.full != null)
                hit = place.full.hit();
            else if (fields != null)
                hit = fields[hit.input].hit(hit.row, hit.value);
            hits.add(hit);
        }
        Collections.reverse(hits.subList(first, hits.size()));
    }

    private void addMissing(List<SortedSearch.Hit> hits, byte[] prefix, List<RowSet> matching, @Nullable SortedSearch.Start start, int limit,
                            StepCounter steps, boolean withoutPath, List<byte[]> unordered)
    throws IOException
    {
        if (!withoutPath && unordered.isEmpty())
            return;
        PriorityQueue<Place> group = new PriorityQueue<>(Comparator.reverseOrder());
        for (int i = 0; i < shards.size(); i++)
        {
            Shard shard = shards.get(i);
            // the walk goes on with those of the filter
            RowSet missing = matching.get(i) != null ? matching.get(i).copy(steps.limit(), shard.segment)
                                                     : shard.matching(Collections.singletonList(SegmentCondition.isDocument()), null, false, steps);
            if (withoutPath)
            {
                RowSet present = shard.rows(key(SegmentMatches.withKind(prefix, SegmentKeys.PATH)), steps);
                for (byte[] key : unordered)
                    present.removeAll(shard.rows(key(key), steps));
                missing.removeAll(present);
            }
            else
            {
                RowSet.Builder found = shard.builder(steps.limit());
                for (byte[] key : unordered)
                    shard.addRows(key(key), found, steps);
                missing.retainAll(Shard.ordered(found, steps));
            }
            RowIterator rows = missing.iterator();
            for (int row = rows.next(); row != RowIterator.END; row = rows.next())
                keep(group, new SortedSearch.Hit(i, row, null), start, limit - hits.size(), true);
        }
        addInOrder(hits, group);
    }

    /**
     * A hit by its place among those with the same value.
     */
    private static final class Place implements Comparable<Place>
    {
        private SortedSearch.Hit hit;
        private TableRows tableRows;
        private long token;

        @Nullable
        private SortedFields.Rows.Place full;

        private void set(SortedSearch.Hit hit, TableRows tableRows, @Nullable SortedFields.Rows.Place full) throws IOException
        {
            this.full = full;
            this.hit = hit;
            this.tableRows = tableRows;
            if (full == null)
                token = tableRows.token(hit.row);
        }

        @Override
        public int compareTo(Place other)
        {
            if (full != null)
                return full.compareTo(other.full);
            if (token != other.token)
                return Long.compare(token, other.token);
            try
            {
                return TableRows.compareKeys(tableRows, hit.row, other.tableRows, other.hit.row);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
    }
}
