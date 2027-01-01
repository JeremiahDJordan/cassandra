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
    private boolean canCount;
    private final ReadExecutionController controller;
    private final PageLimit work;
    @Nullable
    private UnfilteredPartitionIterator rows;
    private OptionalLong countedFirst = OptionalLong.empty();

    /**
     * @param expression of the query, or one that finds the same rows
     * @param ranges those of the view
     * @param after the key that the rows come after, {@code null} for all in the ranges
     * @param canCount false if a count has shown that only all rows tell how many match
     */
    JsonMatches(JsonIndexGroup group, PartitionRangeReadCommand query, JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, @Nullable RowKey after,
                JsonIndexView view, boolean closesView, boolean canCount, ReadExecutionController controller, PageLimit work)
    {
        this.group = group;
        this.query = query;
        this.expression = expression;
        this.ranges = ranges;
        this.after = after;
        this.view = view;
        this.closesView = closesView;
        this.canCount = canCount;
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
        MarkedMatches marked = ofCount == null || !canCount ? null : MarkedMatches.countFirst(group, query, expression, ranges, ofCount, view, filter, work);
        if (marked == null)
            return filter.conditions;
        countedFirst = marked.count();
        canCount = countedFirst.isPresent();
        return marked.condition() == null ? filter.conditions : List.of(marked.condition());
    }

    @Override
    public OptionalLong count(PageLimit work)
    {
        if (isOfNothing())
            return OptionalLong.of(0);
        if (countedFirst.isPresent())
            return countedFirst;
        OptionalLong count = canCount ? JsonCount.countRanges(group, query.withUpdatedLimit(DataLimits.NONE), expression, ranges, work, view, null) : OptionalLong.empty();
        canCount = count.isPresent();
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
