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

import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.apache.commons.lang3.ArrayUtils;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.json.KeyLookups;
import org.apache.cassandra.index.sai.disk.json.ListedRows;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.FixedBitSet;

/**
 * The rows of a view that a count has marked, for the search of a page with the same filter. Those about which only the documents tell are among them.
 */
final class MarkedMatches implements RowSearch.RowMarks
{
    private final SearchLimit work;
    private final Map<SegmentReader, FixedBitSet> bySegment = new IdentityHashMap<>();
    private final Map<MemorySearch.Shard, Supplier<int[]>> byShard = new IdentityHashMap<>();
    /** Whether the keys of the filter cost so much that they are to be looked up once only. */
    private final boolean areKeysDear;
    private boolean isAnyMissing;
    private OptionalLong count = OptionalLong.empty();
    @Nullable
    private SegmentCondition condition;

    private MarkedMatches(boolean areKeysDear, SearchLimit work)
    {
        this.areKeysDear = areKeysDear;
        this.work = work;
    }

    /**
     * Counts the rows that match a filter before a page of them is searched. To count them most filters have to be gone through to the end, and the page has their rows then.
     *
     * @param ofCount work of the count alone
     * @param filter of the page
     * @param work of the search of the page, which holds the marks to its end
     * @return {@code null} if the page can't take its rows from a count
     */
    @Nullable
    static MarkedMatches countFirst(JsonIndexGroup group, PartitionRangeReadCommand query, JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges,
                                    PageLimit ofCount, JsonIndexView view, FilterConditions filter, SearchLimit work)
    {
        // the candidates among the divided rows aren't marked
        if (!group.index.documents().areMerged() || filter.divided() != null || filter.conditions.isEmpty())
            return null;
        MarkedMatches marked = new MarkedMatches(view.lookups(filter.conditions) > KeyLookups.MAX_CHEAP_LOOKUPS, work);
        marked.count = JsonCount.countRanges(group, query.withUpdatedLimit(DataLimits.NONE), expression, ranges, ofCount, view, marked);
        // a condition that is only a list of rows stands for the ranges themselves
        if (marked.count.isPresent() && !marked.isAnyMissing)
        {
            Map<SegmentReader, Supplier<ListedRows>> bySegment = new IdentityHashMap<>();
            marked.bySegment.forEach((segment, marks) -> bySegment.put(segment, () -> new Marks(marks)));
            marked.condition = SegmentCondition.union(List.of(SegmentCondition.rows(bySegment, marked.byShard)));
        }
        else
        {
            work.release(marked);
        }
        return marked;
    }

    /**
     * @return the exact number, empty if only all rows tell
     */
    OptionalLong count()
    {
        return count;
    }

    /**
     * @return that a row is marked, {@code null} if not all marks are there
     */
    @Nullable
    SegmentCondition condition()
    {
        return condition;
    }

    /**
     * If the lengths of the lists tell the number, a page often ends long before all rows are marked.
     */
    @Override
    public boolean areNeeded()
    {
        return areKeysDear;
    }

    @Override
    public void leaveOut()
    {
        isAnyMissing = true;
    }

    @Override
    @Nullable
    public long[] marksOf(SegmentReader segment)
    {
        FixedBitSet marks = bySegment.get(segment);
        if (marks != null)
            return marks.getBits();
        if (!canHold(segment, FixedBitSet.bits2words(segment.rowCount()) * (long) Long.BYTES))
            return null;
        marks = new FixedBitSet(segment.rowCount());
        bySegment.put(segment, marks);
        return marks.getBits();
    }

    /**
     * @param others that match, none of them among the first ones
     */
    void add(MemorySearch.Shard shard, RowSet matches, RowSet others)
    {
        if (!canHold(shard, (long) (matches.size() + others.size()) * Integer.BYTES))
            return;
        int[] rows = ArrayUtils.addAll(matches.toArray(), others.toArray());
        Arrays.sort(rows);
        byShard.put(shard, () -> rows);
    }

    private boolean canHold(Object source, long bytes)
    {
        isAnyMissing = isAnyMissing || !work.tryHold(this, source, bytes);
        return !isAnyMissing;
    }

    private static final class Marks implements ListedRows
    {
        private final FixedBitSet marks;
        private final int count;

        private Marks(FixedBitSet marks)
        {
            this.marks = marks;
            this.count = marks.cardinality();
        }

        @Override
        public int count()
        {
            return count;
        }

        @Override
        public int firstFrom(int row)
        {
            int next = row >= marks.length() ? DocIdSetIterator.NO_MORE_DOCS : marks.nextSetBit(row);
            return next == DocIdSetIterator.NO_MORE_DOCS ? PostingList.END_OF_STREAM : next;
        }

        @Override
        public int filter(int[] rows, int size)
        {
            int kept = 0;
            for (int i = 0; i < size; i++)
            {
                if (marks.get(rows[i]))
                    rows[kept++] = rows[i];
            }
            return kept;
        }
    }
}
