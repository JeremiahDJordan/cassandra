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
package org.apache.cassandra.index.sai.plan;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.facets.FacetValueCounter;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.rows.RowPurger;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v10.V10CountingSearcher;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.lucene.util.SparseFixedBitSet;

/**
 * Counts the values of facets from the dictionaries of JA indexes, without reading rows. It needs what
 * {@link StorageAttachedIndexQueryPlan#tryCount} needs, for the indexes of all the restricted and counted columns.
 */
public final class FacetIndexCount extends StorageAttachedIndexQueryPlan.IndexCount
{
    private static final class Column
    {
        private final IndexContext context;
        /** The restriction of the column, {@code null} if it is only counted. */
        @Nullable
        private Expression filter;
        private final List<FacetValueCounter> counters = new ArrayList<>(1);
        /** The indexes of the SSTables, in the same order for each column. */
        private List<SSTableIndex> indexes;

        private Column(IndexContext context)
        {
            this.context = context;
        }
    }

    private final List<Column> columns;
    private final int sstables;

    private FacetIndexCount(List<Column> columns)
    {
        this.columns = columns;
        this.sstables = columns.get(0).indexes.size();
    }

    /**
     * Counts all the rows that the command selects, or none of them.
     *
     * @param indexHints the hints of the query, as the filter of a query without restrictions has none
     * @param consistency the consistency level, {@code null} for an internal execution, which reads only local data
     * @return whether the rows are counted
     */
    public static boolean tryCount(PartitionRangeReadCommand command, IndexHints indexHints, List<FacetValueCounter> counters,
                                   @Nullable ConsistencyLevel consistency, Dispatcher.RequestTime requestTime)
    {
        TableMetadata table = command.metadata();
        // a row that only has cells of dropped columns isn't live, but the indexes have it
        if (!CassandraRelevantProperties.SAI_ENABLE_COUNT_PUSHDOWN.getBoolean() || !command.limits().isUnlimited()
            || command.dataRange().isPaging() || !command.dataRange().isUnrestricted(table)
            || table.hasStaticColumns() || table.rowPurger() != RowPurger.PURGE_EMPTY_ROWS || !table.droppedColumns.isEmpty())
            return false;

        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(table.id);
        List<Column> columns = cfs == null ? null : columns(cfs, command.rowFilter(), indexHints, counters);
        if (columns == null || (consistency != null && !StorageAttachedIndexQueryPlan.readsOnlyLocalData(command, consistency)))
            return false;

        try (ReadExecutionController controller = StorageAttachedIndexQueryPlan.executionController(command, consistency))
        {
            return countLocal(cfs, columns, command, consistency, requestTime);
        }
    }

    /**
     * Returns the restricted and counted columns, or {@code null} if one of them has no index that can count it.
     */
    @Nullable
    private static List<Column> columns(ColumnFamilyStore cfs, RowFilter rowFilter, IndexHints indexHints, List<FacetValueCounter> counters)
    {
        RowFilter.FilterElement filter = rowFilter.root();
        if ((filter.isDisjunction() && !filter.isEmpty()) || !filter.children().isEmpty())
            return null;

        Map<ColumnMetadata, List<RowFilter.Expression>> restrictions = new HashMap<>();
        for (RowFilter.Expression expression : filter.expressions())
            restrictions.computeIfAbsent(expression.column(), c -> new ArrayList<>(2)).add(expression);

        Map<ColumnMetadata, Column> columns = new HashMap<>();
        for (Map.Entry<ColumnMetadata, List<RowFilter.Expression>> restriction : restrictions.entrySet())
        {
            Column column = column(cfs, indexHints, restriction.getKey());
            if (column == null)
                return null;
            column.filter = StorageAttachedIndexQueryPlan.countExpression(restriction.getValue(), column.context);
            if (column.filter == null)
                return null;
            columns.put(restriction.getKey(), column);
        }

        for (FacetValueCounter counter : counters)
        {
            Column column = columns.get(counter.column());
            if (column == null)
            {
                column = column(cfs, indexHints, counter.column());
                if (column == null)
                    return null;
                columns.put(counter.column(), column);
            }
            column.counters.add(counter);
        }
        return new ArrayList<>(columns.values());
    }

    @Nullable
    private static Column column(ColumnFamilyStore cfs, IndexHints indexHints, ColumnMetadata column)
    {
        for (Index index : cfs.indexManager.listIndexes())
        {
            if (!(index instanceof StorageAttachedIndex) || indexHints.excludes(index) || !cfs.indexManager.isIndexQueryable(index))
                continue;

            IndexContext context = ((StorageAttachedIndex) index).getIndexContext();
            if (context.getDefinition().compareTo(column) == 0 && V10OnDiskFormat.supportsCount(context))
                return new Column(context);
        }
        return null;
    }

    private static boolean countLocal(ColumnFamilyStore cfs, List<Column> columns, PartitionRangeReadCommand command,
                                      @Nullable ConsistencyLevel consistency, Dispatcher.RequestTime requestTime)
    {
        View view = cfs.getTracker().getView();
        if (!StorageAttachedIndexQueryPlan.hasOnlySSTables(view))
            return false;

        List<org.apache.cassandra.index.sai.view.View> referenced = new ArrayList<>(columns.size());
        try
        {
            for (Column column : columns)
            {
                org.apache.cassandra.index.sai.view.View indexView = column.context.getView();
                if (!indexView.reference())
                    return false;
                referenced.add(indexView);
                column.indexes = StorageAttachedIndexQueryPlan.exactIndexes(view, indexView);
                if (column.indexes == null)
                    return false;
            }

            FacetIndexCount count = new FacetIndexCount(columns);
            for (SSTableIndex index : columns.get(0).indexes)
            {
                // the matching rows are a bit set
                if (index.getSSTableContext().primaryKeyMapFactory().count() >= Integer.MAX_VALUE)
                    return false;
            }
            StorageAttachedIndexQueryPlan.runCount(count, cfs, StorageAttachedIndexGroup.getIndexGroup(cfs).queryMetrics(),
                                                   command, consistency, requestTime);
            return true;
        }
        finally
        {
            for (org.apache.cassandra.index.sai.view.View indexView : referenced)
                indexView.release();
        }
    }

    @Override
    protected void run(QueryContext context) throws IOException
    {
        for (int i = 0; i < sstables; i++)
        {
            context.addSstablesHit(1);
            current = columns.get(0).indexes.get(i);
            int rows = (int) current.getSSTableContext().primaryKeyMapFactory().count();
            SparseFixedBitSet matching = null;
            for (Column column : columns)
            {
                if (column.filter != null)
                    matching = matchingRows(column, i, matching, rows, context);
            }

            long count = matching == null ? rows : matching.cardinality();
            if (count == 0)
                continue;
            for (Column column : columns)
            {
                if (!column.counters.isEmpty())
                    countValues(column, i, matching, count, context);
            }
        }
    }

    /**
     * Returns the SSTable row IDs that match the restriction of the column, and are in the given ones if there are any.
     */
    private SparseFixedBitSet matchingRows(Column column, int sstable, @Nullable SparseFixedBitSet others, int rows, QueryContext context)
    throws IOException
    {
        current = column.indexes.get(sstable);
        SparseFixedBitSet matching = new SparseFixedBitSet(rows);
        for (Segment segment : current.getSegments())
        {
            context.addSegmentsHit(1);
            int offset = (int) segment.metadata.segmentRowIdOffset;
            int visited = 0;
            try (PostingList postings = ((V10CountingSearcher) segment.getIndexSearcher()).postings(column.filter, context))
            {
                for (int row = postings.nextPosting(); row != PostingList.END_OF_STREAM; row = postings.nextPosting())
                {
                    context.checkpointPeriodically(++visited);
                    if (others == null || others.get(offset + row))
                        matching.set(offset + row);
                }
            }
        }
        return matching;
    }

    private void countValues(Column column, int sstable, @Nullable SparseFixedBitSet matching, long matchingRows, QueryContext context)
    throws IOException
    {
        current = column.indexes.get(sstable);
        ValueCounter counter = new ValueCounter(column.counters, matching, context);
        for (Segment segment : current.getSegments())
        {
            context.addSegmentsHit(1);
            counter.offset = (int) segment.metadata.segmentRowIdOffset;
            ((V10CountingSearcher) segment.getIndexSearcher()).visitValues(counter, context);
        }
        // a row has at most one value
        for (FacetValueCounter facet : column.counters)
            facet.addNulls(matchingRows - counter.rowsWithValue);
    }

    private static final class ValueCounter implements V10CountingSearcher.ValueVisitor
    {
        private final List<FacetValueCounter> counters;
        @Nullable
        private final SparseFixedBitSet matching;
        private final QueryContext context;
        private int offset;
        private int visited;
        private long rowsWithValue;

        private ValueCounter(List<FacetValueCounter> counters, @Nullable SparseFixedBitSet matching, QueryContext context)
        {
            this.counters = counters;
            this.matching = matching;
            this.context = context;
        }

        @Override
        public void visit(ByteBuffer value, PostingList postings) throws IOException
        {
            long rows = 0;
            if (matching == null)
            {
                rows = postings.size();
            }
            else
            {
                for (int row = postings.nextPosting(); row != PostingList.END_OF_STREAM; row = postings.nextPosting())
                {
                    context.checkpointPeriodically(++visited);
                    if (matching.get(offset + row))
                        rows++;
                }
            }
            if (rows == 0)
                return;
            rowsWithValue += rows;
            for (FacetValueCounter counter : counters)
                counter.addRows(value, rows);
        }
    }
}
