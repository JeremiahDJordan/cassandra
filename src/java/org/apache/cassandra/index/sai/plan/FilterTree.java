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
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import com.google.common.collect.ListMultimap;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.ColumnMetadata.Kind;
import org.apache.cassandra.utils.FBUtilities;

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

    // The expressions by column, each column's in reverse order, so that checking a row allocates nothing
    private final ColumnMetadata[] columns;
    private final Expression[][] columnExpressions;

    FilterTree(OperationType operation,
               ListMultimap<ColumnMetadata, Expression> expressions)
    {
        this.op = operation;
        this.expressions = expressions;
        this.columns = expressions.keySet().toArray(new ColumnMetadata[0]);
        this.columnExpressions = new Expression[columns.length][];
        for (int i = 0; i < columns.length; i++)
        {
            List<Expression> filters = expressions.get(columns[i]);
            columnExpressions[i] = new Expression[filters.size()];
            for (int j = 0; j < filters.size(); j++)
                columnExpressions[i][j] = filters.get(filters.size() - 1 - j);
        }
    }

    void addChild(FilterTree child)
    {
        children.add(child);
    }

    public boolean isSatisfiedBy(DecoratedKey key, Unfiltered currentCluster, Row staticRow)
    {
        return isSatisfiedBy(key, currentCluster, staticRow, false);
    }

    /**
     * Whether the static row of a partition without other matching rows satisfies this tree, as the only row of the
     * partition: an expression on a regular or clustering column is never satisfied, since that row has no value for
     * them. Evaluated on the static row, a negation on such a column, like {@code v != 2}, would be satisfied by the
     * missing value, and the partition would be returned for its static row although none of its rows matches.
     */
    public boolean isSatisfiedByStaticRow(DecoratedKey key, Row staticRow)
    {
        return isSatisfiedBy(key, staticRow, staticRow, true);
    }

    private boolean isSatisfiedBy(DecoratedKey key, Unfiltered currentCluster, Row staticRow, boolean staticRowOnly)
    {
        boolean result = localSatisfiedBy(key, currentCluster, staticRow, staticRowOnly);

        if (shouldReturnNow(result))
            return result;

        for (FilterTree child : children)
        {
            result = op.apply(result, child.isSatisfiedBy(key, currentCluster, staticRow, staticRowOnly));
            if (shouldReturnNow(result))
                return result;
        }

        return result;
    }

    private boolean localSatisfiedBy(DecoratedKey key, Unfiltered currentCluster, Row staticRow, boolean staticRowOnly)
    {
        if (currentCluster == null || !currentCluster.isRow())
            return false;

        final long now = FBUtilities.nowInSeconds();
        boolean result = op == OperationType.AND;

        for (int i = 0; i < columns.length; i++)
        {
            ColumnMetadata column = columns[i];
            Row row = column.kind == Kind.STATIC ? staticRow : (Row)currentCluster;

            // If there is a column with multiple expressions that can mean an OR or (in the case of map
            // collections) it can mean different map indexes.
            // The filters are stored in reverse order because NOT_EQ operations will be at the end
            // of the filter list and we want to check them first.
            for (Expression filter : columnExpressions[i])
            {
                result = op.apply(result, !neverSatisfied(column, staticRowOnly) && isSatisfiedBy(key, row, column, filter, now));

                if (shouldReturnNow(result))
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
        if (TypeUtil.isNonFrozenCollection(column.type))
        {
            Iterator<ByteBuffer> valueIterator = filter.context.getValuesOf(row, now);
            return filter.isSatisfiedBy(valueIterator);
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
     * @param result the current result
     * @return true if it is valid to return the current result
     */
    private boolean shouldReturnNow(boolean result) {
        return (op == OperationType.AND && !result) || (op == OperationType.OR && result);
    }

    /**
     * @return the number of unique SSTable indexes that are referenced by the expressions in this filter tree.
     */
    public int numSSTableIndexes()
    {
        Set<SSTableIndex> referencedIndexes = new HashSet<>();
        sstableIndexes(referencedIndexes);
        return referencedIndexes.size();
    }

    private void sstableIndexes(Set<SSTableIndex> indexes)
    {
        for (Expression expression : expressions.values())
            indexes.addAll(expression.context.getView().getIndexes());
        for (FilterTree child : children)
            child.sstableIndexes(indexes);
    }
}
