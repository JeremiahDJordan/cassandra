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
package org.apache.cassandra.cql3.facets;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.guardrails.Threshold;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkNotNull;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;

/**
 * Counts the rows of each distinct value of a column.
 */
public final class FieldFacet extends ColumnFacet
{
    /** The heap that a bucket takes besides the bytes of its value: the map entry, the buffer, its array and the count. */
    private static final int BUCKET_OVERHEAD = 128;

    @Nullable
    private final Term top;

    private FieldFacet(String name, ColumnMetadata column, @Nullable Term top)
    {
        super(name, column);
        this.top = top;
    }

    @Override
    void addFunctionsTo(List<Function> functions)
    {
        if (top != null)
            top.addFunctionsTo(functions);
    }

    @Override
    Counter newCounter(QueryOptions options, Threshold.GuardedCounter size)
    {
        return new FieldCounter(column, top(options), size);
    }

    private int top(QueryOptions options)
    {
        if (top == null)
            return DataLimits.NO_LIMIT;

        ByteBuffer value = checkNotNull(top.bindAndGet(options), "Invalid null value of TOP");
        // treat UNSET as all values, as LIMIT does
        if (value == ByteBufferUtil.UNSET_BYTE_BUFFER)
            return DataLimits.NO_LIMIT;

        try
        {
            Int32Type.instance.validate(value);
        }
        catch (MarshalException e)
        {
            throw new InvalidRequestException("Invalid TOP value");
        }
        checkTrue(value.hasRemaining() && Int32Type.instance.compose(value) > 0, "TOP must be strictly positive");
        return Int32Type.instance.compose(value);
    }

    private static final class Rows
    {
        private long count;
        private long lastRow;
    }

    private static final class FieldCounter extends ColumnCounter
    {
        private final TreeMap<ByteBuffer, Rows> rowsByValue;
        private final int top;
        private final Threshold.GuardedCounter size;

        private FieldCounter(ColumnMetadata column, int top, Threshold.GuardedCounter size)
        {
            super(column);
            // values that are equal in CQL are one bucket, even if their bytes differ
            this.rowsByValue = new TreeMap<>(valueType);
            this.top = top;
            this.size = size;
        }

        private Rows rows(ByteBuffer value)
        {
            Rows rows = rowsByValue.get(value);
            if (rows == null)
            {
                size.add(BUCKET_OVERHEAD + value.remaining());
                rows = new Rows();
                rowsByValue.put(ByteBufferUtil.clone(value), rows);
            }
            return rows;
        }

        @Override
        void addValue(ByteBuffer value)
        {
            Rows rows = rows(value);
            if (rows.lastRow == currentRow)
                return;
            rows.lastRow = currentRow;
            rows.count++;
        }

        @Override
        public void addRows(ByteBuffer value, long rows)
        {
            rows(value).count += rows;
        }

        @Override
        List<Bucket> buckets()
        {
            List<Map.Entry<ByteBuffer, Rows>> entries = new ArrayList<>(rowsByValue.entrySet());
            // the sort is stable, so that equal counts stay in the order of the values
            entries.sort((a, b) -> Long.compare(b.getValue().count, a.getValue().count));

            int size = Math.min(entries.size(), top);
            List<Bucket> buckets = new ArrayList<>(size + 1);
            for (Map.Entry<ByteBuffer, Rows> entry : entries.subList(0, size))
                buckets.add(Bucket.ofValue(valueType, entry.getKey(), entry.getValue().count));
            if (nullRows > 0)
                buckets.add(Bucket.ofNull(nullRows));
            return buckets;
        }
    }

    public static final class Raw extends Facet.Raw
    {
        private final ColumnIdentifier column;
        @Nullable
        private final Term.Raw top;

        public Raw(ColumnIdentifier column, @Nullable Term.Raw top)
        {
            this.column = column;
            this.top = top;
        }

        @Override
        Facet prepare(TableMetadata table, VariableSpecifications boundNames, IndexHints indexHints)
        {
            ColumnMetadata definition = table.getExistingColumn(column);
            validateColumn(definition);
            Term preparedTop = null;
            if (top != null)
            {
                preparedTop = top.prepare(table.keyspace,
                                          new ColumnSpecification(table.keyspace, table.name, new ColumnIdentifier("[top]", true), Int32Type.instance));
                preparedTop.collectMarkerSpecification(boundNames);
            }
            return new FieldFacet(name(definition.name.toString()), definition, preparedTop);
        }
    }
}
