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

package org.apache.cassandra.cql3.restrictions;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.db.MultiClusteringBuilder;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.LineStringType;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.PolygonType;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.sai.geo.GeoPredicate;
import org.apache.cassandra.index.sai.geo.GeoText;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * The geo functions that restrict a {@link PointType}, {@link LineStringType} or {@link PolygonType} column, and the one
 * it is ordered by. A row has to match all of them.
 */
public final class GeoRestriction extends SingleColumnRestriction
{
    public enum Kind
    {
        DISTANCE_LT(GeoPredicate.GEO_DISTANCE, List.of(PointType.instance), new String[]{ "point", "radius" }, PointType.instance, DoubleType.instance),
        DISTANCE_LTE(GeoPredicate.GEO_DISTANCE, List.of(PointType.instance), new String[]{ "point", "radius" }, PointType.instance, DoubleType.instance),
        WITHIN_POLYGON(GeoPredicate.GEO_WITHIN, List.of(PointType.instance, LineStringType.instance, PolygonType.instance), new String[]{ "polygon" }, PolygonType.instance),
        WITHIN_BOX(GeoPredicate.GEO_WITHIN_BOX, List.of(PointType.instance, LineStringType.instance, PolygonType.instance), new String[]{ "southwest", "northeast" }, PointType.instance, PointType.instance),
        INTERSECTS(GeoPredicate.GEO_INTERSECTS, List.of(LineStringType.instance, PolygonType.instance), new String[]{ "polygon" }, PolygonType.instance),
        CONTAINS(GeoPredicate.GEO_CONTAINS, List.of(PolygonType.instance), new String[]{ "point" }, PointType.instance),
        NEAREST(GeoPredicate.GEO_DISTANCE, List.of(PointType.instance), new String[]{ "point" }, PointType.instance);

        public final String function;
        private final List<AbstractType<?>> columnTypes;
        private final String[] names;
        private final AbstractType<?>[] types;

        Kind(String function, List<AbstractType<?>> columnTypes, String[] names, AbstractType<?>... types)
        {
            this.function = function;
            this.columnTypes = columnTypes;
            this.names = names;
            this.types = types;
        }

        public boolean isSupportedOn(AbstractType<?> type)
        {
            return columnTypes.contains(type);
        }

        /**
         * Whether the function is supported on the places of a text column, see {@link GeoText}.
         */
        public boolean isSupportedOnText()
        {
            return this == DISTANCE_LT || this == DISTANCE_LTE || this == WITHIN_BOX || this == NEAREST;
        }

        /**
         * @return the types of {@link #isSupportedOn} for an error, such as "'LineStringType' and 'PolygonType'"
         */
        public String columnTypes()
        {
            StringBuilder builder = new StringBuilder();
            for (int i = 0; i < columnTypes.size(); i++)
                builder.append(i == 0 ? "" : i == columnTypes.size() - 1 ? " and " : ", ")
                       .append('\'').append(columnTypes.get(i).getClass().getSimpleName()).append('\'');
            return builder.toString();
        }

        public ColumnSpecification argument(ColumnMetadata column, int index)
        {
            return new ColumnSpecification(column.ksName, column.cfName, new ColumnIdentifier(names[index], true), types[index]);
        }

        String argumentName(int index)
        {
            return names[index];
        }

        AbstractType<?> argumentType(int index)
        {
            return types[index];
        }

        private GeoPredicate predicate(List<ByteBuffer> arguments)
        {
            switch (this)
            {
                case DISTANCE_LT:
                case DISTANCE_LTE:
                    return GeoPredicate.distance(arguments.get(0), arguments.get(1), this == DISTANCE_LTE);
                case WITHIN_POLYGON:
                    return GeoPredicate.withinPolygon(arguments.get(0));
                case WITHIN_BOX:
                    return GeoPredicate.withinBox(arguments.get(0), arguments.get(1));
                case INTERSECTS:
                    return GeoPredicate.intersects(arguments.get(0));
                case CONTAINS:
                    return GeoPredicate.contains(arguments.get(0));
                case NEAREST:
                    return GeoPredicate.nearest(arguments.get(0));
                default:
                    throw new AssertionError(this);
            }
        }
    }

    private final Kind kind;
    private final List<Term> arguments;
    private final boolean isNegated;
    private final List<GeoRestriction> others;

    public GeoRestriction(ColumnMetadata column, Kind kind, List<Term> arguments, boolean isNegated)
    {
        this(column, kind, arguments, isNegated, List.of());
    }

    private GeoRestriction(ColumnMetadata column, Kind kind, List<Term> arguments, boolean isNegated, List<GeoRestriction> others)
    {
        super(column);
        this.kind = kind;
        this.arguments = arguments;
        this.isNegated = isNegated;
        this.others = others;
    }

    @Override
    public void addFunctionsTo(List<Function> functions)
    {
        for (Term argument : arguments)
            argument.addFunctionsTo(functions);
        for (GeoRestriction other : others)
            other.addFunctionsTo(functions);
    }

    @Override
    MultiColumnRestriction toMultiColumnRestriction()
    {
        // only used by partition and clustering restrictions
        throw new UnsupportedOperationException();
    }

    @Override
    public void addToRowFilter(RowFilter.Builder filter,
                               IndexRegistry indexRegistry,
                               QueryOptions options,
                               ANNOptions annOptions,
                               IndexHints indexHints)
    {
        filter.addGeoExpression(columnDef, bind(options), isNegated);
        for (GeoRestriction other : others)
            other.addToRowFilter(filter, indexRegistry, options, annOptions, indexHints);
    }

    private GeoPredicate bind(QueryOptions options)
    {
        List<ByteBuffer> values = new ArrayList<>(arguments.size());
        for (int i = 0; i < arguments.size(); i++)
        {
            ByteBuffer value = arguments.get(i).bindAndGet(options);
            if (value == null || value == ByteBufferUtil.UNSET_BYTE_BUFFER || !value.hasRemaining())
                throw invalidRequest("Invalid %s value for the %s of %s on column %s",
                                     value == null ? "null" : value == ByteBufferUtil.UNSET_BYTE_BUFFER ? "unset" : "empty",
                                     kind.names[i], kind.function, columnDef.name);
            values.add(value);
        }
        return kind.predicate(values);
    }

    @Override
    public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public String toString()
    {
        return String.format(isNegated ? "NOT (%s(%s))" : "%s(%s)", kind.function, arguments);
    }

    @Override
    public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
    {
        if (!(otherRestriction instanceof GeoRestriction))
            throw invalidRequest("%s cannot be restricted by both %s and another operator", columnDef.name, kind.function);

        List<GeoRestriction> merged = new ArrayList<>(others);
        merged.add((GeoRestriction) otherRestriction);
        return new GeoRestriction(columnDef, kind, arguments, isNegated, merged);
    }

    @Override
    protected boolean isSupportedBy(Index index)
    {
        return index.supportsExpression(columnDef, isIndexBasedOrdering() ? Operator.GEO_ORDER : Operator.GEO);
    }

    @Override
    public boolean isIndexBasedOrdering()
    {
        if (kind == Kind.NEAREST)
            return true;
        for (GeoRestriction other : others)
        {
            if (other.isIndexBasedOrdering())
                return true;
        }
        return false;
    }
}
