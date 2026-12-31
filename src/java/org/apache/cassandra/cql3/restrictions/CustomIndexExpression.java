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

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.*;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.query.SearchParser;
import org.apache.cassandra.index.json.vector.VectorColumn;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

public class CustomIndexExpression implements ExternalRestriction
{
    private final ColumnIdentifier valueColId = new ColumnIdentifier("custom index expression", false);

    public final QualifiedName targetIndex;
    public final Term.Raw valueRaw;

    private Term value;
    /** Whether it is a filter in the plan of another index, which orders the rows. */
    private final boolean isFilterOfOrdering;
    /** A search supplied by RawStatement.withSearch, already in the form the index reads. */
    final boolean internal;

    public CustomIndexExpression(QualifiedName targetIndex, Term.Raw value)
    {
        this(targetIndex, value, false, false);
    }

    public static CustomIndexExpression search(String index, ByteBuffer expression)
    {
        return new CustomIndexExpression(new QualifiedName(null, index), Constants.Literal.string(UTF8Type.instance.compose(expression)), false, true);
    }

    /**
     * @return a {@link #search} as slow queries show it, with its paths and operators but no values, as the server can't know whether a client has bound them. It can't end a
     * comment. {@code null} without the index.
     */
    @Nullable
    public String toRedactedComment(TableMetadata table)
    {
        IndexMetadata metadata = table.indexes.get(targetIndex.getName()).orElse(null);
        Index index = metadata == null ? null : IndexRegistry.obtain(table).getIndex(metadata);
        if (!(index instanceof AbstractJsonIndex))
            return null;
        try
        {
            ByteBuffer json = UTF8Type.instance.decompose(((Constants.Literal) valueRaw).getRawText());
            return "/* " + index.customExpressionFor(table, json).toCQLString(Redaction.REDACT).replace("*/", "* /") + " */";
        }
        catch (InvalidRequestException e)
        {
            // the execution fails with it
            return "/* expr(" + ColumnIdentifier.maybeQuote(metadata.name) + ", ?) */";
        }
    }

    CustomIndexExpression(QualifiedName targetIndex, Term.Raw value, boolean isFilterOfOrdering, boolean internal)
    {
        this.internal = internal;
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
        return new CustomIndexExpression(targetIndex, valueRaw, isFilterOfOrdering, internal);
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
        ByteBuffer input = value.bindAndGet(options);
        Index target = IndexRegistry.obtain(table).getIndex(index);
        if (!(target instanceof AbstractJsonIndex) || !addSearch(filter, table, (AbstractJsonIndex) target, input, List.of(), 0, null))
            filter.addCustomIndexExpression(table, index, input);
    }

    boolean addSearch(RowFilter.Builder filter, TableMetadata table, AbstractJsonIndex target, ByteBuffer input,
                      List<String> conditions, int count, String order)
    {
        if (internal || input == null || input == ByteBufferUtil.UNSET_BYTE_BUFFER)
            return false;
        IndexMetadata index = target.getIndexMetadata();
        ByteBuffer translated = SearchParser.translate(input, target.textPaths(), () -> VectorColumn.target(table, index.options.get(AbstractJsonIndex.VECTOR_COLUMN_OPTION)),
                                                       filter.documentLimit(), filter.countsDocuments(), conditions, count, order, isFilterOfOrdering);
        addTranslated(filter, table, index, translated);
        return true;
    }

    /**
     * An error of the index would name operators and places that the client hasn't written.
     */
    static void addTranslated(RowFilter.Builder filter, TableMetadata table, IndexMetadata index, ByteBuffer translated)
    {
        try
        {
            filter.addCustomIndexExpression(table, index, translated);
        }
        catch (InvalidRequestException e)
        {
            String message = e.getMessage();
            int position = message.indexOf(", at path ");
            if (position >= 0)
                message = message.substring(0, position);
            throw new InvalidRequestException("Can't search with the index " + index.name + ". " + (message.contains("$") ? "Invalid query or sort" : message));
        }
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
        return Objects.hash(targetIndex, valueRaw, internal);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;

        if (!(o instanceof CustomIndexExpression))
            return false;

        CustomIndexExpression cie = (CustomIndexExpression) o;
        return internal == cie.internal && targetIndex.equals(cie.targetIndex) && valueRaw.equals(cie.valueRaw);
    }
}
