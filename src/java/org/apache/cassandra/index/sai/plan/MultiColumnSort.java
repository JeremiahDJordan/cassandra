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

import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Ordering.NullPlacement;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * An {@code ORDER BY} on several scalar columns: reads the sort values of a row and compares those of two rows.
 */
class MultiColumnSort implements Comparator<ByteBuffer[]>
{
    private final TableMetadata table;
    private final long nowInSec;
    private final RowFilter.Expression[] orderings;
    // The index whose analyzer normalizes the values of each column, or null
    private final IndexContext[] normalizers;
    private final AbstractType<?>[] types;
    private final Comparator<ByteBuffer>[] comparators;

    /**
     * @param ordering the ordering by the first column, which has the others
     */
    @SuppressWarnings("unchecked")
    MultiColumnSort(ReadCommand command, RowFilter.Expression ordering, SecondaryIndexManager indexManager)
    {
        List<RowFilter.Expression> tieBreakers = ordering.tieBreakers();
        int size = tieBreakers.size() + 1;
        this.table = command.metadata();
        this.nowInSec = command.nowInSec();
        this.orderings = new RowFilter.Expression[size];
        this.normalizers = new IndexContext[size];
        this.types = new AbstractType<?>[size];
        this.comparators = new Comparator[size];

        for (int i = 0; i < size; i++)
        {
            RowFilter.Expression expression = i == 0 ? ordering : tieBreakers.get(i - 1);
            orderings[i] = expression;
            types[i] = expression.column().type.unwrap();
            comparators[i] = comparator(expression, types[i]);
            if (expression.operator().isNormalized())
                normalizers[i] = indexManager.getBestIndexFor(expression, command.rowFilter().indexHints, StorageAttachedIndex.class)
                                             .orElseThrow(() -> invalidRequest(TopKProcessor.INDEX_MAY_HAVE_BEEN_DROPPED))
                                             .getIndexContext();
        }
    }

    /**
     * The order of the values of a column. The rows without a value come last if the query doesn't place them.
     */
    static Comparator<ByteBuffer> comparator(RowFilter.Expression ordering, AbstractType<?> type)
    {
        Comparator<ByteBuffer> values = type;
        if (ordering.operator().termOperator() == Operator.ORDER_BY_DESC)
            values = values.reversed();
        boolean nullsFirst = NullPlacement.decode(ordering.getIndexValue()) == NullPlacement.FIRST;
        return nullsFirst ? Comparator.nullsFirst(values) : Comparator.nullsLast(values);
    }

    /**
     * Reads the values that a row is sorted by, in the order of the columns. The value of a column is null if the row has
     * no live value for it, or an empty one that SAI doesn't index, such as an empty int. The row is an empty static one
     * if the partition only has static content.
     */
    ByteBuffer[] read(DecoratedKey key, Row staticRow, Row row)
    {
        ByteBuffer[] values = new ByteBuffer[orderings.length];
        for (int i = 0; i < values.length; i++)
            values[i] = read(i, key, staticRow, row);
        return values;
    }

    @Nullable
    private ByteBuffer read(int i, DecoratedKey key, Row staticRow, Row row)
    {
        ColumnMetadata column = orderings[i].column();
        if (column.isClusteringColumn() && row.isStatic())
            return null;
        ByteBuffer value = orderings[i].getValue(table, key, column.isStatic() ? staticRow : row, nowInSec);
        if (!TypeUtil.indexesValue(value, types[i]))
            return null;
        return normalizers[i] == null ? value : normalizers[i].sortKey(value);
    }

    @Override
    public int compare(ByteBuffer[] left, ByteBuffer[] right)
    {
        for (int i = 0; i < comparators.length; i++)
        {
            int cmp = comparators[i].compare(left[i], right[i]);
            if (cmp != 0)
                return cmp;
        }
        return 0;
    }

    /**
     * Compares two values of the first column, whose index gives the rows in this order.
     */
    int compareFirst(@Nullable ByteBuffer left, @Nullable ByteBuffer right)
    {
        return comparators[0].compare(left, right);
    }
}
