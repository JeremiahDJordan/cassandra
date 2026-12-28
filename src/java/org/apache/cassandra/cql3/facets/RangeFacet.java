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
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.guardrails.Threshold;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkBindValueSet;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkNotNull;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;

/**
 * Counts the rows that have a value of a column in each of the given ranges, which may overlap.
 */
public final class RangeFacet extends ColumnFacet
{
    private final List<Range> ranges;

    private RangeFacet(String name, ColumnMetadata column, List<Range> ranges)
    {
        super(name, column);
        this.ranges = ranges;
    }

    @Override
    void addFunctionsTo(List<Function> functions)
    {
        for (Range range : ranges)
        {
            for (Bound bound : range.bounds)
                bound.term.addFunctionsTo(functions);
        }
    }

    @Override
    Counter newCounter(QueryOptions options, Threshold.GuardedCounter size)
    {
        List<BoundRange> bound = new ArrayList<>(ranges.size());
        for (Range range : ranges)
            bound.add(new BoundRange(column, range, options));
        return new RangeCounter(column, bound);
    }

    private static final class Bound
    {
        private final Operator operator;
        private final Term term;

        private Bound(Operator operator, Term term)
        {
            this.operator = operator;
            this.term = term;
        }
    }

    private static final class Range
    {
        private final List<Bound> bounds;
        @Nullable
        private final String alias;

        private Range(List<Bound> bounds, @Nullable String alias)
        {
            this.bounds = bounds;
            this.alias = alias;
        }
    }

    /**
     * A range with the values of a request.
     */
    private static final class BoundRange
    {
        private final Operator[] operators;
        private final ByteBuffer[] values;
        private final String text;
        private long rows;

        private BoundRange(ColumnMetadata column, Range range, QueryOptions options)
        {
            int size = range.bounds.size();
            this.operators = new Operator[size];
            this.values = new ByteBuffer[size];
            StringBuilder builder = new StringBuilder();
            for (int i = 0; i < size; i++)
            {
                Bound bound = range.bounds.get(i);
                operators[i] = bound.operator;
                values[i] = checkNotNull(bound.term.bindAndGet(options), "Invalid null value in a range of column %s", column.name);
                checkBindValueSet(values[i], "Invalid unset value in a range of column %s", column.name);
                builder.append(i == 0 ? "" : " AND ").append(operators[i]).append(' ').append(column.type.unwrap().toCQLString(values[i]));
            }
            this.text = range.alias == null ? builder.toString() : range.alias;
        }

        private boolean contains(AbstractType<?> type, ByteBuffer value)
        {
            for (int i = 0; i < values.length; i++)
            {
                if (!operators[i].isSatisfiedBy(type, value, values[i]))
                    return false;
            }
            return true;
        }
    }

    private static final class RangeCounter extends ColumnCounter
    {
        private final List<BoundRange> ranges;

        private RangeCounter(ColumnMetadata column, List<BoundRange> ranges)
        {
            super(column);
            this.ranges = ranges;
        }

        @Override
        void addValue(ByteBuffer value)
        {
            addRows(value, 1);
        }

        @Override
        public void addRows(ByteBuffer value, long rows)
        {
            for (BoundRange range : ranges)
            {
                if (range.contains(valueType, value))
                    range.rows += rows;
            }
        }

        @Override
        List<Bucket> buckets()
        {
            List<BoundRange> sorted = new ArrayList<>(ranges);
            sorted.sort((a, b) -> Long.compare(b.rows, a.rows));
            List<Bucket> buckets = new ArrayList<>(sorted.size() + 1);
            for (BoundRange range : sorted)
                buckets.add(Bucket.ofText(range.text, range.rows));
            if (nullRows > 0)
                buckets.add(Bucket.ofNull(nullRows));
            return buckets;
        }
    }

    /**
     * The bounds and alias of a range, as parsed.
     */
    public static final class RawRange
    {
        private final List<Operator> operators = new ArrayList<>(2);
        private final List<Term.Raw> values = new ArrayList<>(2);
        @Nullable
        private ColumnIdentifier alias;

        public void add(Operator operator, Term.Raw value)
        {
            operators.add(operator);
            values.add(value);
        }

        public void setAlias(ColumnIdentifier alias)
        {
            this.alias = alias;
        }

        private Range prepare(TableMetadata table, ColumnMetadata column, VariableSpecifications boundNames)
        {
            List<Bound> bounds = new ArrayList<>(values.size());
            boolean hasLower = false;
            boolean hasUpper = false;
            for (int i = 0; i < values.size(); i++)
            {
                Operator operator = operators.get(i);
                checkTrue(operator.isSlice(), "Ranges of column %s can only have the operators <, <=, > and >=, got %s", column.name, operator);
                boolean isLower = operator == Operator.GT || operator == Operator.GTE;
                checkFalse(isLower ? hasLower : hasUpper, "More than one %s bound in a range of column %s", isLower ? "lower" : "upper", column.name);
                hasLower |= isLower;
                hasUpper |= !isLower;

                Term term = values.get(i).prepare(table.keyspace, column);
                term.collectMarkerSpecification(boundNames);
                bounds.add(new Bound(operator, term));
            }
            return new Range(bounds, alias == null ? null : alias.toString());
        }
    }

    public static final class Raw extends Facet.Raw
    {
        private final ColumnIdentifier column;
        private final List<RawRange> ranges;

        public Raw(ColumnIdentifier column, List<RawRange> ranges)
        {
            this.column = column;
            this.ranges = ranges;
        }

        @Override
        Facet prepare(TableMetadata table, VariableSpecifications boundNames, IndexHints indexHints)
        {
            ColumnMetadata definition = table.getExistingColumn(column);
            validateColumn(definition);
            checkFalse(definition.type.unwrap().isCollection(), "Ranges are not supported on collection column %s", definition.name);
            checkFalse(definition.type.referencesDuration(), "Ranges are not supported on duration column %s", definition.name);
            List<Range> prepared = new ArrayList<>(ranges.size());
            for (RawRange range : ranges)
                prepared.add(range.prepare(table, definition, boundNames));
            return new RangeFacet(name(definition.name.toString()), definition, prepared);
        }
    }
}
