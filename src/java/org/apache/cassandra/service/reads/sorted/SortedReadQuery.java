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
package org.apache.cassandra.service.reads.sorted;

import javax.annotation.Nullable;

import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.statements.SelectOptions;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;

/**
 * A query whose rows an index orders, and that {@link SortedRead} reads at the level that the client asks for. It is paged
 * as queries without an order are.
 */
public final class SortedReadQuery implements ReadQuery
{
    /** A {@link PartitionRangeReadCommand}, or a {@link SinglePartitionReadCommand.Group}, limited to the rows that are read at once. */
    final ReadQuery query;
    private final DataLimits limits;
    /** Whether the client can't get a paging state, and has all rows in one page instead. */
    final boolean hasOnePage;

    /**
     * @param limits those of the client
     */
    public SortedReadQuery(ReadQuery query, DataLimits limits, boolean hasOnePage)
    {
        this.query = query;
        this.limits = limits;
        this.hasOnePage = hasOnePage;
    }

    /**
     * @return whether the query reads token ranges or named partitions, which also an index can't change for a virtual table
     */
    public static boolean isPossible(ReadQuery query)
    {
        return query instanceof PartitionRangeReadCommand || query instanceof SinglePartitionReadCommand.Group;
    }

    @Override
    public PartitionIterator execute(ConsistencyLevel consistency, ClientState state, Dispatcher.RequestTime requestTime)
    {
        return new SortedReadPager(this, null).fetchPage(PageSize.NONE, consistency, state, requestTime);
    }

    @Override
    public PartitionIterator executeInternal(ReadExecutionController controller)
    {
        return new SortedReadPager(this, null).fetchPageInternal(PageSize.NONE, controller);
    }

    @Override
    public QueryPager getPager(@Nullable PagingState pagingState, ProtocolVersion protocolVersion)
    {
        return new SortedReadPager(this, pagingState);
    }

    @Override
    public DataLimits limits()
    {
        return limits;
    }

    @Override
    public TableMetadata metadata()
    {
        return query.metadata();
    }

    @Override
    public DataRange dataRange()
    {
        return query.dataRange();
    }

    @Override
    public ReadExecutionController executionController()
    {
        return query.executionController();
    }

    @Override
    public UnfilteredPartitionIterator executeLocally(ReadExecutionController executionController)
    {
        return query.executeLocally(executionController);
    }

    @Override
    public boolean selectsKey(DecoratedKey key)
    {
        return query.selectsKey(key);
    }

    @Override
    public boolean selectsClustering(DecoratedKey key, Clustering<?> clustering)
    {
        return query.selectsClustering(key, clustering);
    }

    @Override
    public long nowInSec()
    {
        return query.nowInSec();
    }

    @Override
    public boolean selectsFullPartition()
    {
        return query.selectsFullPartition();
    }

    @Override
    public RowFilter rowFilter()
    {
        return query.rowFilter();
    }

    @Override
    public ColumnFilter columnFilter()
    {
        return query.columnFilter();
    }

    @Override
    public void maybeValidateIndexes()
    {
        query.maybeValidateIndexes();
    }

    @Override
    public void trackWarnings()
    {
        query.trackWarnings();
    }

    @Override
    public void validateSelectOptions(SelectOptions selectOptions, ClientState state, ConsistencyLevel consistency)
    {
        query.validateSelectOptions(selectOptions, state, consistency);
    }

    @Override
    @Nullable
    public Index.QueryPlan indexQueryPlan()
    {
        return query.indexQueryPlan();
    }
}
