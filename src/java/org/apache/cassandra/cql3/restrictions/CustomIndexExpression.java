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
package org.apache.cassandra.cql3.restrictions;

import java.util.List;
import java.util.Objects;

import org.apache.cassandra.cql3.*;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;

public class CustomIndexExpression implements ExternalRestriction
{
    private final ColumnIdentifier valueColId = new ColumnIdentifier("custom index expression", false);

    public final QualifiedName targetIndex;
    public final Term.Raw valueRaw;

    private Term value;
    /** Whether it is a filter in the plan of another index, which orders the rows. */
    private final boolean isFilterOfOrdering;

    public CustomIndexExpression(QualifiedName targetIndex, Term.Raw value)
    {
        this(targetIndex, value, false);
    }

    CustomIndexExpression(QualifiedName targetIndex, Term.Raw value, boolean isFilterOfOrdering)
    {
        this.isFilterOfOrdering = isFilterOfOrdering;
        this.targetIndex = targetIndex;
        this.valueRaw = value;
    }

    /**
     * @param isFilterOfOrdering whether it is a filter in the plan of another index
     * @return a copy to prepare, as the parsed statement can be prepared again
     */
    CustomIndexExpression copy(boolean isFilterOfOrdering)
    {
        return new CustomIndexExpression(targetIndex, valueRaw, isFilterOfOrdering);
    }

    public void prepareValue(TableMetadata table, AbstractType<?> expressionType, VariableSpecifications boundNames)
    {
        ColumnSpecification spec = new ColumnSpecification(table.keyspace, table.keyspace, valueColId, expressionType);
        value = valueRaw.prepare(table.keyspace, spec);
        value.collectMarkerSpecification(boundNames);
    }

    boolean isFilterOfOrdering()
    {
        return isFilterOfOrdering;
    }

    @Override
    public void addToRowFilter(RowFilter.Builder filter, TableMetadata table, QueryOptions options)
    {
        IndexMetadata index = table.indexes
                                   .get(targetIndex.getName())
                                   .orElseThrow(() -> IndexRestrictions.indexNotFound(targetIndex, table));
        filter.addCustomIndexExpression(table, index, value.bindAndGet(options));
    }

    @Override
    public void addFunctionsTo(List<Function> functions)
    {
        value.addFunctionsTo(functions);
    }

    /**
     * Returns whether this expression would need filtering if the specified index group were used.
     *
     * @param indexGroup an index group
     * @return {@code true} if this would need filtering if {@code indexGroup} were used, {@code false} otherwise
     */
    public boolean needsFiltering(Index.Group indexGroup)
    {
        if (isFilterOfOrdering)
            return false;
        String indexName = targetIndex.getName();
        for (Index index : indexGroup.getIndexes())
        {
            if (index.getIndexMetadata().name.equals(indexName))
                return false;
        }
        return true;
    }

    public String toCQLString()
    {
        return String.format("expr(%s,%s)", targetIndex.toCQLString(), valueRaw.getText());
    }

    @Override
    public String toString()
    {
        return toCQLString();
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(targetIndex, valueRaw);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;

        if (!(o instanceof CustomIndexExpression))
            return false;

        CustomIndexExpression cie = (CustomIndexExpression) o;
        return targetIndex.equals(cie.targetIndex) && valueRaw.equals(cie.valueRaw);
    }
}
