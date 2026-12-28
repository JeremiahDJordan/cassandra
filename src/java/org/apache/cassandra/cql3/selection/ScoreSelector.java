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

package org.apache.cassandra.cql3.selection;

import java.nio.ByteBuffer;

import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.transport.ProtocolVersion;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkNotNull;

/**
 * Selects the score of the rows of a query ordered by {@code BM25 OF} or {@code ANN OF}, from their synthetic score column.
 */
final class ScoreSelector extends Selector
{
    private final ColumnMetadata column;
    private final int idx;
    private ByteBuffer current;

    private ScoreSelector(ColumnMetadata column, int idx)
    {
        super(Kind.SIMPLE_SELECTOR);
        this.column = column;
        this.idx = idx;
    }

    static Factory newFactory(ColumnMetadata column, int idx)
    {
        return new Factory()
        {
            @Override
            protected String getColumnName()
            {
                return Selectable.WithScore.NAME + "()";
            }

            @Override
            protected AbstractType<?> getReturnType()
            {
                return column.type;
            }

            @Override
            protected void addColumnMapping(SelectionColumnMapping mapping, ColumnSpecification resultsColumn)
            {
                mapping.addMapping(resultsColumn, column);
            }

            @Override
            public Selector newInstance(QueryOptions options)
            {
                return new ScoreSelector(column, idx);
            }

            @Override
            boolean areAllFetchedColumnsKnown()
            {
                return true;
            }

            @Override
            void addFetchedColumns(ColumnFilter.Builder builder)
            {
            }
        };
    }

    @Override
    public void addFetchedColumns(ColumnFilter.Builder builder)
    {
        // The ordering fetches the score if the replicas compute it. Otherwise the coordinator adds it to the rows.
    }

    @Override
    public void addInput(InputRow input)
    {
        current = checkNotNull(input.getValue(idx), "The index that orders the query doesn't provide a score for %s()", Selectable.WithScore.NAME);
    }

    @Override
    public ByteBuffer getOutput(ProtocolVersion protocolVersion)
    {
        return current;
    }

    @Override
    public AbstractType<?> getType()
    {
        return column.type;
    }

    @Override
    public void reset()
    {
        current = null;
    }

    @Override
    public String toString()
    {
        return Selectable.WithScore.NAME + "()";
    }

    // Selectors are only serialized for GROUP BY, which score() is refused with

    @Override
    protected int serializedSize(int version)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    protected void serialize(DataOutputPlus out, int version)
    {
        throw new UnsupportedOperationException();
    }
}
