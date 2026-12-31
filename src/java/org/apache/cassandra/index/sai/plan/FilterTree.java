/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.sai.plan;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;

import com.google.common.collect.ListMultimap;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.ColumnMetadata.Kind;

import static org.apache.cassandra.index.sai.plan.Operation.OperationType;

/**
 * Tree-like structure to filter base table data using indexed expressions and non-user-defined filters.
 *
 * This is needed because:
 * 1. SAI doesn't index tombstones, base data may have been shadowed.
 * 2. SAI indexes partition offset, not all rows in partition match index condition.
 * 3. Replica filter protecting may fetch data that doesn't match index expressions.
 */
public class FilterTree
{
    protected final OperationType op;
    protected final ListMultimap<ColumnMetadata, Expression> expressions;
    protected final List<FilterTree> children = new ArrayList<>();
    private final long nowInSec;

    FilterTree(OperationType operation, ListMultimap<ColumnMetadata, Expression> expressions, long nowInSec)
    {
        this.op = operation;
        this.expressions = expressions;
        this.nowInSec = nowInSec;
    }

    void addChild(FilterTree child)
    {
        children.add(child);
    }

    public boolean isAlwaysSatisfied()
    {
        return op == OperationType.AND && expressions.isEmpty() && children.isEmpty();
    }

    /// Returns true if this filter tree contains at most `ORDER_BY` existence checks on `sortColumn`.
    public boolean hasOnlyOrderingFor(ColumnMetadata sortColumn)
    {
        if (op != OperationType.AND || !children.isEmpty())
            return false;
        for (Map.Entry<ColumnMetadata, Expression> entry : expressions.entries())
        {
            if (entry.getKey().compareTo(sortColumn) != 0 || entry.getValue().getOp() != Expression.Op.ORDER_BY)
                return false;
        }
        return true;
    }

    public boolean isSatisfiedBy(DecoratedKey key, Unfiltered currentCluster, Row staticRow)
    {
        return isSatisfiedBy(key, currentCluster, staticRow, false);
    }

    /**
     * Whether the static row of a partition without other matching rows satisfies this tree, as the only row of the
     * partition: an expression on a regular or clustering column is never satisfied, since that row has no value for
     * them. Evaluated on the static row, a negation on such a column, like {@code l NOT CONTAINS 1} on a collection,
     * would be satisfied by the missing value, and the partition would be returned for its static row although none of
     * its rows matches.
     */
    public boolean isSatisfiedByStaticRow(DecoratedKey key, Row staticRow)
    {
        return isSatisfiedBy(key, staticRow, staticRow, true);
    }

    boolean isSatisfiedBy(DecoratedKey key, Unfiltered currentCluster, Row staticRow, boolean staticRowOnly)
    {
        boolean result = localSatisfiedBy(key, currentCluster, staticRow, staticRowOnly);

        if (shouldReturnNow(op, result))
            return result;

        for (FilterTree child : children)
        {
            result = op.apply(result, child.isSatisfiedBy(key, currentCluster, staticRow, staticRowOnly));
            if (shouldReturnNow(op, result))
                return result;
        }

        return result;
    }

    private boolean localSatisfiedBy(DecoratedKey key, Unfiltered currentCluster, Row staticRow, boolean staticRowOnly)
    {
        if (currentCluster == null || !currentCluster.isRow())
            return false;

        boolean result = op == OperationType.AND;

        Iterator<ColumnMetadata> columnIterator = expressions.keySet().iterator();
        while(columnIterator.hasNext())
        {
            ColumnMetadata column = columnIterator.next();
            Row row = column.kind == Kind.STATIC ? staticRow : (Row)currentCluster;

            // If there is a column with multiple expressions that can mean an OR or (in the case of map
            // collections) it can mean different map indexes.
            List<Expression> filters = expressions.get(column);

            // We do a reverse iteration over the filters because NOT_EQ operations will be at the end
            // of the filter list and we want to check them first.
            ListIterator<Expression> filterIterator = filters.listIterator(filters.size());
            while(filterIterator.hasPrevious())
            {
                Expression filter = filterIterator.previous();
                result = op.apply(result, !neverSatisfied(column, staticRowOnly) && isSatisfiedBy(key, row, column, filter, nowInSec));

                if (shouldReturnNow(op, result))
                    return result;
            }
        }
        return result;
    }

    private static boolean neverSatisfied(ColumnMetadata column, boolean staticRowOnly)
    {
        return staticRowOnly && (column.kind == Kind.REGULAR || column.kind == Kind.CLUSTERING);
    }

    private static boolean isSatisfiedBy(DecoratedKey key, Row row, ColumnMetadata column, Expression filter, long now)
    {
        if (filter.getOp().isNullPredicate())
            return RowFilter.SimpleExpression.hasLiveValue(row, column, now) == (filter.getOp() == Expression.Op.IS_NOT_NULL);
        if (filter.unindexed != null)
        {
            if (row == null)
                return filter.unindexed.operator().selectsNulls();
            return filter.unindexed.isSatisfiedBy(filter.context.columnFamilyStore().metadata(), key, row, now);
        }
        else if (TypeUtil.isNonFrozenCollection(column.type))
        {
            Iterator<ByteBuffer> valueIterator = filter.context.getValuesOf(row, now);
            return filter.isSatisfiedBy(valueIterator);
        }
        else if (filter.context.isFrozenCollectionElements())
        {
            return filter.isSatisfiedBy(filter.context.getFrozenCollectionElementsOf(key, row, now));
        }
        else
        {
            ByteBuffer value = filter.context.getValueOf(key, row, now);
            return filter.isSatisfiedBy(value);
        }
    }

    /**
     * When evaluating an AND expression, if the current result is false, we can return immediately.
     * When evaluating an OR expression, if the current result is true, we can return immediately.
     * @param operator the operation being evaluated
     * @param result the current result
     * @return true if it is valid to return the current result
     */
    private static boolean shouldReturnNow(OperationType operator, boolean result)
    {
        return (operator == OperationType.AND && !result) || (operator == OperationType.OR && result);
    }

    /**
     * Returns the highest number of SSTable indexes that a single indexed expression of this filter tree searches: those
     * whose key range overlaps the key range of the query, which {@link QueryView.Builder} puts in the query view of
     * the column and {@link org.apache.cassandra.index.sai.iterators.KeyRangeTermIterator} searches. This includes the
     * expressions that order the results (ANN, BM25, ORDER BY), which search every index in the key range.
     * <p>
     * This is what the {@code sai_sstable_indexes_per_query} guardrail limits: how many SSTable indexes a single
     * column search touches, not how many indexed columns the query has.
     *
     * @param controller the controller of the query, which tells whether an index is in the key range of the query
     * @return the highest number of SSTable indexes searched for an expression of this tree, or 0 if there are none
     */
    public int maxSSTableIndexesPerExpression(QueryController controller)
    {
        int max = 0;
        for (Expression expression : expressions.values())
        {
            if (!expression.context.isIndexed())
                continue;

            int count = 0;
            for (SSTableIndex index : expression.context.getView().getIndexes())
            {
                if (controller.indexInRange(index))
                    count++;
            }
            max = Math.max(max, count);
        }
        for (FilterTree child : children)
            max = Math.max(max, child.maxSSTableIndexesPerExpression(controller));
        return max;
    }
}
