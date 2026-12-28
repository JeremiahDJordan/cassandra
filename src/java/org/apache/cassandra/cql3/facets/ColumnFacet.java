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
import java.util.Iterator;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;

/**
 * A facet on the values of a column. The values of a collection are its elements, or those of the entries of a map.
 */
abstract class ColumnFacet extends Facet
{
    final ColumnMetadata column;

    ColumnFacet(String name, ColumnMetadata column)
    {
        super(name);
        this.column = column;
    }

    static void validateColumn(ColumnMetadata column) throws InvalidRequestException
    {
        AbstractType<?> type = column.type.unwrap();
        checkFalse(type.isCounter(), "Facets are not supported on counter column %s", column.name);
        checkFalse(type.isVector(), "Facets are not supported on vector column %s", column.name);
        checkFalse(column.isComplex() && !type.isCollection(), "Facets are not supported on non-frozen column %s of a user-defined type", column.name);
    }

    @Override
    void addColumnsTo(Set<ColumnMetadata> columns)
    {
        columns.add(column);
    }

    /**
     * Counts rows by the values of the column.
     */
    static abstract class ColumnCounter extends Facet.Counter implements FacetValueCounter
    {
        private final ColumnMetadata column;
        private final AbstractType<?> type;
        final AbstractType<?> valueType;
        long nullRows;
        /** The number of the row that is being counted, as a row can have a value more than once. */
        long currentRow;

        ColumnCounter(ColumnMetadata column)
        {
            this.column = column;
            this.type = column.type.unwrap();
            this.valueType = valueType(type);
        }

        private static AbstractType<?> valueType(AbstractType<?> type)
        {
            if (!type.isCollection())
                return type;
            CollectionType<?> collection = (CollectionType<?>) type;
            return collection.kind == CollectionType.Kind.SET ? collection.nameComparator() : collection.valueComparator();
        }

        /**
         * Counts the current row for the given value, once if the row has it several times.
         */
        abstract void addValue(ByteBuffer value);

        @Override
        public ColumnMetadata column()
        {
            return column;
        }

        @Override
        public void addNulls(long rows)
        {
            nullRows += rows;
        }

        @Override
        void add(DecoratedKey key, ByteBuffer[] keyComponents, Row staticRow, @Nullable Row row, long nowInSec)
        {
            currentRow++;
            boolean hasValue = false;
            if (column.isComplex())
            {
                Row source = column.isStatic() ? staticRow : row;
                ComplexColumnData data = source == null ? null : source.getComplexColumnData(column);
                if (data != null)
                {
                    boolean isSet = ((CollectionType<?>) type).kind == CollectionType.Kind.SET;
                    for (Cell<?> cell : data)
                    {
                        if (cell.isLive(nowInSec))
                            hasValue |= addIfPresent(isSet ? cell.path().get(0) : cell.buffer());
                    }
                }
            }
            else
            {
                ByteBuffer value = value(keyComponents, staticRow, row, nowInSec);
                if (value != null && type.isCollection())
                {
                    Iterator<ByteBuffer> elements = TypeUtil.frozenCollectionIterator(type, value, IndexTarget.Type.VALUES);
                    while (elements.hasNext())
                        hasValue |= addIfPresent(elements.next());
                }
                else
                {
                    hasValue = addIfPresent(value);
                }
            }
            if (!hasValue)
                nullRows++;
        }

        private boolean addIfPresent(@Nullable ByteBuffer value)
        {
            if (value == null || (!value.hasRemaining() && valueType.isEmptyValueMeaningless()))
                return false;
            addValue(value);
            return true;
        }

        @Nullable
        private ByteBuffer value(ByteBuffer[] keyComponents, Row staticRow, @Nullable Row row, long nowInSec)
        {
            switch (column.kind)
            {
                case PARTITION_KEY:
                    return keyComponents[column.position()];
                case CLUSTERING:
                    return row == null ? null : row.clustering().bufferAt(column.position());
                default:
                    Row source = column.isStatic() ? staticRow : row;
                    Cell<?> cell = source == null ? null : source.getCell(column);
                    return cell == null || !cell.isLive(nowInSec) ? null : cell.buffer();
            }
        }
    }
}
