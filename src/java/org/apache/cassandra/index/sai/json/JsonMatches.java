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
import java.util.List;
import java.util.OptionalLong;
import javax.annotation.Nullable;

import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.UnorderedSearch;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.sai.disk.json.KeyLookups;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.service.reads.sorted.RowKey;

/**
 * The rows that match a filter in a view, which can be that of a sorted search.
 */
final class JsonMatches implements UnorderedSearch
{
    private final JsonIndexGroup group;
    private final PartitionRangeReadCommand query;
    private final JsonExpression expression;
    private final List<AbstractBounds<PartitionPosition>> ranges;
    @Nullable
    private final RowKey after;
    private final JsonIndexView view;
    private final boolean closesView;
    private final ReadExecutionController controller;
    private final PageLimit work;
    @Nullable
    private UnfilteredPartitionIterator rows;
    /** {@code null} until they are counted, empty if only all rows tell how many match. */
    @Nullable
    private OptionalLong count;

    /**
     * @param expression of the query, or one that finds the same rows
     * @param ranges those of the view
     * @param after the key that the rows come after, {@code null} for all in the ranges
     * @param count the number if they were counted, empty if that has shown that only all rows tell, {@code null} if they weren't
     */
    JsonMatches(JsonIndexGroup group, PartitionRangeReadCommand query, JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, @Nullable RowKey after,
                JsonIndexView view, boolean closesView, @Nullable OptionalLong count, ReadExecutionController controller, PageLimit work)
    {
        this.group = group;
        this.query = query;
        this.expression = expression;
        this.ranges = ranges;
        this.after = after;
        this.view = view;
        this.closesView = closesView;
        this.count = count;
        this.controller = controller;
        this.work = work;
        work.countSSTables(view.segments().size());
    }

    private boolean isOfNothing()
    {
        return expression.query().filter().kind() == Filter.Kind.NOTHING;
    }

    @Override
    public UnfilteredPartitionIterator rows(@Nullable PageLimit ofCount) throws IOException
    {
        rows = isOfNothing() ? EmptyIterators.unfilteredPartition(query.metadata())
                             : new JsonIndexSearcher(group.cfs, group, query, expression).searchIn(view, ranges, after, work, controller, filter -> conditions(filter, ofCount));
        return rows;
    }

    /**
     * @return the conditions of the filter, or those of its rows if they were counted first
     */
    private List<SegmentCondition> conditions(FilterConditions filter, @Nullable PageLimit ofCount)
    {
        // a page of few rows is often all of them, and its rows are found in the order of the page
        boolean isPageFirst = ofCount == null || count != null || KeyLookups.count(filter.conditions) <= KeyLookups.MAX_CHEAP_LOOKUPS;
        MarkedMatches marked = isPageFirst ? null : MarkedMatches.countFirst(group, query, expression, ranges, ofCount, view, filter, work);
        if (marked == null)
            return filter.conditions;
        count = marked.count();
        return marked.condition() == null ? filter.conditions : List.of(marked.condition());
    }

    @Override
    public OptionalLong count(PageLimit work)
    {
        if (isOfNothing())
            return OptionalLong.of(0);
        if (count == null)
            count = JsonCount.countRanges(group, query.withUpdatedLimit(DataLimits.NONE), expression, ranges, work, view, null);
        return count;
    }

    @Override
    public void close()
    {
        try
        {
            if (rows != null)
                rows.close();
        }
        finally
        {
            if (closesView)
                view.close();
        }
    }
}
