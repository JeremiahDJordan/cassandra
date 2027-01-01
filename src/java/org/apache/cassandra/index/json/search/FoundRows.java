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
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.UnorderedSearch;
import org.apache.cassandra.service.reads.sorted.RowKey;

/**
 * The rows that match a search without an order, one by one in the order of their keys, and the number of all.
 */
final class FoundRows implements AutoCloseable
{
    private final SortedReadCommand command;
    private final JsonExpression expression;
    private final UnorderedSearch search;
    private final PageLimit work;
    @Nullable
    private final PageLimit ofLists;
    @Nullable
    private UnfilteredPartitionIterator partitions;
    /** With {@link #row}. */
    @Nullable
    UnfilteredRowIterator partition;
    Row row;
    /** For each partition that the command names, or for its token ranges together. */
    private final Counter given;

    /**
     * @param query of the search
     * @param work of the search
     * @param ofLists for the count from the lists, {@code null} if nobody asks for {@link #totals}
     */
    FoundRows(SortedReadCommand command, PartitionRangeReadCommand query, UnorderedSearch search, PageLimit work, @Nullable PageLimit ofLists)
    {
        this.command = command;
        this.expression = AbstractJsonIndex.expression(query);
        this.search = search;
        this.work = work;
        this.given = new Counter(command);
        // the lists have one number for all ranges
        this.ofLists = given.counts.length == 1 ? ofLists : null;
    }

    /**
     * Counts rows for the answer of a sorted read, which has one number for token ranges or one for each named partition.
     */
    static final class Counter
    {
        private final List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>();
        final long[] counts;

        Counter(SortedReadCommand command)
        {
            for (DataRange range : command.ranges())
                ranges.add(range.keyRange());
            counts = new long[ranges.size()];
        }

        void add(DecoratedKey key)
        {
            counts[counts.length == 1 ? 0 : RowKey.rangeOf(ranges, key)]++;
        }
    }

    /**
     * @return the query that finds the rows of a sorted read as count(*) does. The index refuses conditions on clusterings, and the ranges go with the search
     */
    static PartitionRangeReadCommand query(AbstractJsonIndex index, SortedReadCommand command)
    {
        RowFilter filter = command.rowFilter().withoutOrder();
        return PartitionRangeReadCommand.create(command.metadata(), command.nowInSec(), command.columnFilter(), filter, DataLimits.cqlLimits(command.rowLimit()),
                                                DataRange.allData(command.metadata().partitioner), index.queryPlanFor(filter), command.isTrackingWarnings());
    }

    /**
     * @return whether there is another row, which is in {@link #row} then
     */
    boolean next() throws IOException
    {
        if (partitions == null)
            partitions = search.rows(ofLists);
        while (true)
        {
            while (partition != null && partition.hasNext())
            {
                Unfiltered next = partition.next();
                if (next.isRow() && matches((Row) next))
                {
                    row = (Row) next;
                    given.add(partition.partitionKey());
                    return true;
                }
            }
            closePartition();
            if (!partitions.hasNext())
                return false;
            partition = partitions.next();
        }
    }

    private boolean matches(Row candidate)
    {
        return candidate.hasLiveData(command.nowInSec(), command.metadata().enforceStrictLiveness())
               && expression.isSatisfiedBy(partition.partitionKey(), candidate, command.nowInSec(), null, work);
    }

    /**
     * Counts from the lists of the index, or reads the rows that {@link #next} hasn't given yet.
     *
     * @return the number of all rows, as {@link Counter} has them
     */
    long[] totals() throws IOException
    {
        OptionalLong count = ofLists != null ? search.count(ofLists) : OptionalLong.empty();
        if (count.isPresent())
            return new long[]{ count.getAsLong() };
        while (next())
            work.spendOnRows(0);
        return given.counts;
    }

    /**
     * @return the number of the rows that {@link #next} has given
     */
    long[] given()
    {
        return given.counts;
    }

    private void closePartition()
    {
        if (partition != null)
            partition.close();
        partition = null;
    }

    @Override
    public void close()
    {
        try
        {
            closePartition();
        }
        finally
        {
            search.close();
        }
    }
}
