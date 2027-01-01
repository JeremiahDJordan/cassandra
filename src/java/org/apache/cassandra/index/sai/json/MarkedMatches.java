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

import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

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
import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.FixedBitSet;

/**
 * The rows of a view that a count has marked, for the search of a page with the same filter. Those about which only the documents tell are among them.
 */
final class MarkedMatches
{
    /** A filter with so many keys is counted before the page is searched, if the number is wanted. */
    @VisibleForTesting
    static volatile int minKeysToCountFirst = KeyLookups.MAX_CHEAP_LOOKUPS + 1;

    private final SearchLimit work;
    private final Map<SegmentReader, Supplier<ListedRows>> bySegment = new IdentityHashMap<>();
    private final Map<MemorySearch.Shard, Supplier<int[]>> byShard = new IdentityHashMap<>();
    private boolean areTooMany;
    private OptionalLong count = OptionalLong.empty();
    @Nullable
    private SegmentCondition condition;

    private MarkedMatches(SearchLimit work)
    {
        this.work = work;
    }

    /**
     * Counts the rows if a filter has a long list of values, which is looked up once then for the number and the page. The other filters cost less, and a page of them often
     * ends before all rows are found.
     *
     * @param ofCount work of the count alone
     * @param filter of the page
     * @param work of the search of the page, which holds the marks to its end
     * @return {@code null} if the page is to be searched first
     */
    @Nullable
    static MarkedMatches countFirst(JsonIndexGroup group, PartitionRangeReadCommand query, JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges,
                                    PageLimit ofCount, JsonIndexView view, FilterConditions filter, SearchLimit work)
    {
        // the candidates among the divided rows aren't marked
        if (!group.index.documents().areMerged() || filter.divided() != null || KeyLookups.count(filter.conditions) < minKeysToCountFirst)
            return null;
        MarkedMatches marked = new MarkedMatches(work);
        marked.count = JsonCount.countRanges(group, query.withUpdatedLimit(DataLimits.NONE), expression, ranges, ofCount, view, marked);
        // a condition that is only a list of rows stands for the ranges themselves
        if (marked.count.isPresent() && !marked.areTooMany)
            marked.condition = SegmentCondition.union(List.of(SegmentCondition.rows(marked.bySegment, marked.byShard)));
        else
            work.release(marked);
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
     * @return where to mark the rows, {@code null} if the filter can't hold the marks of all segments
     */
    @Nullable
    long[] marksOf(SegmentReader segment)
    {
        if (!canHold(segment, FixedBitSet.bits2words(segment.rowCount()) * (long) Long.BYTES))
            return null;
        FixedBitSet marks = new FixedBitSet(segment.rowCount());
        bySegment.put(segment, () -> new Marks(marks));
        return marks.getBits();
    }

    void add(MemorySearch.Shard shard, RowSet matches)
    {
        if (!canHold(shard, (long) matches.size() * Integer.BYTES))
            return;
        int[] rows = matches.toArray();
        byShard.put(shard, () -> rows);
    }

    private boolean canHold(Object source, long bytes)
    {
        areTooMany = areTooMany || !work.tryHold(this, source, bytes);
        return !areTooMany;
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
