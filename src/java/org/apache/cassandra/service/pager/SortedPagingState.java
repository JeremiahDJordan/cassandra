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

package org.apache.cassandra.service.pager;

import java.nio.ByteBuffer;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

/** The exclusive lower bound in result order for a page of an SAI ordered read. */
public final class SortedPagingState
{
    // The low byte identifies the ordering. The value is that of the column in its CQL encoding, also with NORMALIZED.
    private static final int COLUMN_ASC = 0x53410101;
    private static final int COLUMN_DESC = 0x53410102;
    private static final int NORMALIZED_ASC = 0x53410103;
    private static final int NORMALIZED_DESC = 0x53410104;

    public final ByteBuffer value;
    public final DecoratedKey partition;
    public final Clustering<?> clustering;

    private SortedPagingState(ByteBuffer value, DecoratedKey partition, Clustering<?> clustering)
    {
        this.value = value;
        this.partition = partition;
        this.clustering = clustering;
    }

    private static int tag(Operator operator)
    {
        switch (operator)
        {
            case ORDER_BY_ASC: return COLUMN_ASC;
            case ORDER_BY_DESC: return COLUMN_DESC;
            case NORMALIZED_ASC: return NORMALIZED_ASC;
            case NORMALIZED_DESC: return NORMALIZED_DESC;
            default: throw new IllegalArgumentException("Not an ordering by a column: " + operator);
        }
    }

    public static SortedPagingState decode(ByteBuffer cursor, TableMetadata table, RowFilter.Expression ordering)
    {
        ByteBuffer input = cursor.duplicate();
        try
        {
            if (input.getInt() != tag(ordering.operator()))
                throw new InvalidRequestException("Invalid sorted paging state");
            ByteBuffer value = readComponent(input);
            // The index has no empty values of these types, whose cursor would have no term.
            if (!value.hasRemaining() && TypeUtil.skipsEmptyValue(ordering.column().type))
                throw new InvalidRequestException("Invalid sorted paging state");
            ordering.column().type.validate(value);
            ByteBuffer key = readComponent(input);
            QueryProcessor.validateKey(key);
            table.partitionKeyType.validate(key);
            ByteBuffer[] components = new ByteBuffer[table.comparator.size()];
            for (int i = 0; i < components.length; i++)
                components[i] = readComponent(input);
            if (input.hasRemaining())
                throw new InvalidRequestException("Invalid sorted paging state");
            Clustering<?> clustering = Clustering.make(components);
            table.comparator.validate(clustering);
            return new SortedPagingState(value, table.partitioner.decorateKey(key), clustering);
        }
        catch (RuntimeException e)
        {
            throw new InvalidRequestException("Invalid sorted paging state", e);
        }
    }

    private static ByteBuffer readComponent(ByteBuffer input)
    {
        int size = input.getInt();
        if (size < 0 || size > input.remaining())
            throw new InvalidRequestException("Invalid sorted paging state");
        return ByteBufferUtil.readBytes(input, size);
    }

    /** Capture the last row before projection, even when the SELECT omits the sort column or primary key. */
    public static final class LastRow extends Transformation<RowIterator>
    {
        private DecoratedKey currentPartition;
        private DecoratedKey lastPartition;
        private Row last;

        @Override
        protected RowIterator applyToPartition(RowIterator rows)
        {
            currentPartition = rows.partitionKey();
            return apply(rows, this);
        }

        @Override
        protected Row applyToRow(Row row)
        {
            lastPartition = currentPartition;
            last = row;
            return row;
        }

        public PagingState state(RowFilter.Expression ordering, TableMetadata table, long nowInSec, int remaining)
        {
            ByteBuffer value = ordering.getValue(table, lastPartition, last, nowInSec);
            ByteBuffer key = lastPartition.getKey();
            Clustering<?> clustering = last.clustering();
            int size = 3 * Integer.BYTES + value.remaining() + key.remaining();
            for (int i = 0; i < clustering.size(); i++)
                size += Integer.BYTES + clustering.bufferAt(i).remaining();

            ByteBuffer cursor = ByteBuffer.allocate(size);
            cursor.putInt(tag(ordering.operator()));
            cursor.putInt(value.remaining()).put(value.duplicate());
            cursor.putInt(key.remaining()).put(key.duplicate());
            for (int i = 0; i < clustering.size(); i++)
            {
                ByteBuffer component = clustering.bufferAt(i);
                cursor.putInt(component.remaining()).put(component.duplicate());
            }
            return new PagingState(cursor.flip(), null, remaining, 0);
        }
    }
}
