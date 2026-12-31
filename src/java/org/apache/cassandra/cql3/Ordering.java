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

package org.apache.cassandra.cql3;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.restrictions.GeoRestriction;
import org.apache.cassandra.cql3.restrictions.MultiColumnBm25Restriction;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.cql3.restrictions.SingleRestriction;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.geo.GeoPredicate;
import org.apache.cassandra.index.sai.geo.GeoText;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * A single element of an ORDER BY clause.
 * <code>ORDER BY ordering1 [, ordering2 [, ...]] </code>
 * <p>
 * An ordering comprises an expression that produces the values to compare against each other
 * and a sorting direction (ASC, DESC).
 */
public class Ordering
{
    public final Expression expression;
    public final Direction direction;

    public Ordering(Expression expression, Direction direction)
    {
        this.expression = expression;
        this.direction = direction;
    }

    public interface Expression
    {
        boolean hasNonClusteredOrdering();

        SingleRestriction toRestriction();

        ColumnMetadata getColumn();

        /**
         * @return whether the replicas send the score of each row in a synthetic column
         */
        default boolean isScored()
        {
            return false;
        }

        /**
         * @return whether the rows have a score, which the coordinator computes if {@link #isScored()} is false
         */
        default boolean hasScore()
        {
            return isScored();
        }
    }

    /**
     * Represents a single column in
     * <code>ORDER BY column</code>
     */
    public static class SingleColumn implements Expression
    {
        public final ColumnMetadata column;
        private final Ordering.Direction direction;
        private final boolean normalized;
        private final NullPlacement nulls;

        public SingleColumn(ColumnMetadata column, Ordering.Direction direction)
        {
            this(column, direction, false, NullPlacement.DEFAULT);
        }

        private SingleColumn(ColumnMetadata column, Ordering.Direction direction, boolean normalized, NullPlacement nulls)
        {
            this.normalized = normalized;
            this.column = column;
            this.direction = direction;
            this.nulls = nulls;
            if (nulls != NullPlacement.DEFAULT && column.isPrimaryKeyColumn())
                throw new InvalidRequestException(String.format("NULLS FIRST and NULLS LAST are not supported on PRIMARY KEY column %s", column));
        }

        @Override
        public boolean hasNonClusteredOrdering()
        {
            return normalized || !column.isClusteringColumn();
        }

        @Override
        public SingleRestriction toRestriction()
        {
            return toRestriction(List.of());
        }

        /**
         * @param tieBreakers the orderings that follow this one in the {@code ORDER BY} clause
         */
        public SingleColumnRestriction.OrderRestriction toRestriction(List<Ordering> tieBreakers)
        {
            if (nulls != NullPlacement.DEFAULT && !column.isRegular())
                throw new InvalidRequestException("NULLS FIRST and NULLS LAST require an indexed regular column");

            List<SingleColumnRestriction.OrderRestriction> restrictions = new ArrayList<>(tieBreakers.size());
            for (Ordering tieBreaker : tieBreakers)
                restrictions.add(((SingleColumn) tieBreaker.expression).orderRestriction(List.of()));
            return orderRestriction(restrictions);
        }

        private SingleColumnRestriction.OrderRestriction orderRestriction(List<SingleColumnRestriction.OrderRestriction> tieBreakers)
        {
            Operator operator = normalized ? (direction == Direction.DESC ? Operator.NORMALIZED_DESC : Operator.NORMALIZED_ASC)
                                           : (direction == Direction.DESC ? Operator.ORDER_BY_DESC : Operator.ORDER_BY_ASC);
            return new SingleColumnRestriction.OrderRestriction(column, operator, nulls, tieBreakers);
        }

        @Override
        public ColumnMetadata getColumn()
        {
            return column;
        }
    }

    /**
     * An expression used in Approximate Nearest Neighbor ordering.
     * <code>ORDER BY column ANN OF value</code>
     */
    public static class Ann implements Expression
    {
        final ColumnMetadata column;
        final Term vectorValue;
        final Direction direction;
        // TODO: remove this when we no longer need to downgrade to replicas on version lower than ED SAI that don't
        //  know about synthetic columns, and the related code in
        //  - StatementRestrictions.addOrderingRestrictions
        //  - StorageAttachedIndexSearcher.PrimaryKeyIterator constructor
        final boolean useSyntheticScore;

        public Ann(ColumnMetadata column, Term vectorValue, Direction direction)
        {
            this.column = column;
            this.vectorValue = vectorValue;
            this.direction = direction;
            // a replica scores a row from the vector cell of the row, so the coordinator scores key and static vectors
            useSyntheticScore = column.isRegular() && useSyntheticScore(Version.current(column.ksName));
        }

        public static boolean useSyntheticScore(Version version)
        {
            boolean defaultValue = version.onOrAfter(Version.ED);
            return CassandraRelevantProperties.SAI_ANN_USE_SYNTHETIC_SCORE.getBoolean(defaultValue);
        }

        /**
         * @param vectors a regular column
         * @return the column by which the coordinator sorts the rows of the replicas
         */
        public static ColumnMetadata sortedColumn(ColumnMetadata vectors)
        {
            return useSyntheticScore(Version.current(vectors.ksName)) ? ColumnMetadata.syntheticScoreColumn(vectors, FloatType.instance) : vectors;
        }

        @Override
        public boolean hasNonClusteredOrdering()
        {
            return true;
        }

        @Override
        public SingleRestriction toRestriction()
        {
            return new SingleColumnRestriction.AnnRestriction(column, vectorValue);
        }

        @Override
        public ColumnMetadata getColumn()
        {
            return column;
        }

        @Override
        public boolean isScored()
        {
            return useSyntheticScore;
        }

        @Override
        public boolean hasScore()
        {
            return true;
        }
    }

    /**
     * An expression used in BM25 ordering.
     * <code>ORDER BY column BM25 OF value</code>
     */
    public static class Bm25 implements Expression
    {
        final ColumnMetadata column;
        final Term queryValue;
        final Direction direction;

        public Bm25(ColumnMetadata column, Term queryValue, Direction direction)
        {
            this.column = column;
            this.queryValue = queryValue;
            this.direction = direction;
        }

        @Override
        public boolean hasNonClusteredOrdering()
        {
            return true;
        }

        @Override
        public SingleRestriction toRestriction()
        {
            return new SingleColumnRestriction.Bm25Restriction(column, queryValue);
        }

        @Override
        public ColumnMetadata getColumn()
        {
            return column;
        }

        @Override
        public boolean isScored()
        {
            return true;
        }
    }

    /**
     * An expression used in multi-column weighted BM25 ordering.
     * <code>ORDER BY (col1 ^ w1, col2 ^ w2, ...) BM25 OF value</code>
     */
    public static class MultiColumnBm25 implements Expression
    {
        public static final int MAX_COLUMNS = 16;

        final List<ColumnMetadata> columns;
        final List<Term> weights;
        final Term queryValue;
        final Direction direction;

        public MultiColumnBm25(List<ColumnMetadata> columns, List<Term> weights, Term queryValue, Direction direction)
        {
            this.columns = columns;
            this.weights = weights;
            this.queryValue = queryValue;
            this.direction = direction;
        }

        public List<ColumnMetadata> getColumns()
        {
            return columns;
        }

        @Override
        public boolean hasNonClusteredOrdering()
        {
            return true;
        }

        @Override
        public SingleRestriction toRestriction()
        {
            return new MultiColumnBm25Restriction(columns, weights, queryValue);
        }

        @Override
        public ColumnMetadata getColumn()
        {
            return columns.get(0);
        }

        @Override
        public boolean isScored()
        {
            return true;
        }
    }

    public enum NullPlacement
    {
        DEFAULT, FIRST, LAST;

        public ByteBuffer encode()
        {
            return this == DEFAULT ? ByteBufferUtil.EMPTY_BYTE_BUFFER : ByteBufferUtil.bytes((byte) (this == FIRST ? 1 : 0));
        }

        public static NullPlacement decode(ByteBuffer value)
        {
            if (value == null || !value.hasRemaining())
                return DEFAULT;
            return value.get(value.position()) == 1 ? FIRST : LAST;
        }

        public String suffix()
        {
            return this == DEFAULT ? "" : " NULLS " + name();
        }
    }

    /**
     * An expression used in ordering by the distance to a place.
     * <code>ORDER BY GEO_DISTANCE(column, point)</code>
     */
    public static class GeoDistance implements Expression
    {
        final ColumnMetadata column;
        final Term point;

        public GeoDistance(ColumnMetadata column, Term point)
        {
            this.column = column;
            this.point = point;
        }

        @Override
        public boolean hasNonClusteredOrdering()
        {
            return true;
        }

        @Override
        public SingleRestriction toRestriction()
        {
            return new GeoRestriction(column, GeoRestriction.Kind.NEAREST, List.of(point), false);
        }

        @Override
        public ColumnMetadata getColumn()
        {
            return column;
        }
    }

    public enum Direction
    {ASC, DESC}


    /**
     * Represents the AST of a single element in the ORDER BY clause.
     * This comes directly out of CQL parser.
     */
    public static class Raw
    {

        final Expression expression;
        final Ordering.Direction direction;

        public Raw(Expression expression, Ordering.Direction direction)
        {
            this.expression = expression;
            this.direction = direction;
        }

        /**
         * Resolves column identifiers against the table schema.
         * Binds markers (?) to columns.
         */
        public Ordering bind(TableMetadata table, VariableSpecifications boundNames)
        {
            return new Ordering(expression.bind(table, boundNames, direction), direction);
        }

        /**
         * Returns the relation that selects the rows that this ordering does, or {@code null} if it selects none by
         * itself. A query ordered by BM25 only returns the rows with all the terms that it searches.
         */
        @Nullable
        public Relation selectingRelation()
        {
            return expression.selectingRelation();
        }

        public Expression expression()
        {
            return expression;
        }

        public boolean isDescending()
        {
            return direction == Direction.DESC;
        }

        public boolean isMultiColumnBm25()
        {
            return expression instanceof MultiColumnBm25;
        }

        public interface Expression
        {
            Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Ordering.Direction direction);

            @Nullable
            default Relation selectingRelation()
            {
                return null;
            }
        }

        public static class SingleColumn implements Expression
        {
            final ColumnIdentifier column;

            private final boolean normalized;
            private final NullPlacement nulls;

            SingleColumn(ColumnIdentifier column, boolean normalized, NullPlacement nulls)
            {
                this.normalized = normalized;
                this.column = column;
                this.nulls = nulls;
            }

            public ColumnIdentifier column()
            {
                return column;
            }

            /**
             * @return whether it has nothing beside the column and its direction
             */
            public boolean isPlain()
            {
                return !normalized && nulls == NullPlacement.DEFAULT;
            }

            @Override
            public Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Ordering.Direction direction)
            {
                return new Ordering.SingleColumn(table.getExistingColumn(column), direction, normalized, nulls);
            }
        }

        /**
         * The value at a place in the document of a column.
         */
        public static class DocumentField implements Expression
        {
            public final DocumentPath path;
            public final NullPlacement nulls;

            DocumentField(DocumentPath path, NullPlacement nulls)
            {
                this.path = path;
                this.nulls = nulls;
            }

            @Override
            public Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Ordering.Direction direction)
            {
                path.checkIsInDocument(table);
                throw invalidRequest(PathRelation.PATHS_NOT_SUPPORTED, path);
            }
        }

        /**
         * The score of the words at places in the document of a column.
         */
        public static class DocumentWords implements Expression
        {
            public final List<DocumentPath> paths;
            /** With a {@code null} for each path without one. */
            public final List<Term.Raw> weights;
            public final Term.Raw query;

            DocumentWords(List<DocumentPath> paths, List<Term.Raw> weights, Term.Raw query)
            {
                this.paths = paths;
                this.weights = weights;
                this.query = query;
            }

            @Override
            public Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Ordering.Direction direction)
            {
                paths.get(0).checkIsInDocument(table);
                throw invalidRequest(PathRelation.PATHS_NOT_SUPPORTED, paths.get(0));
            }
        }

        /**
         * {@code ORDER BY GEO_DISTANCE(doc.place, point)}, parsed to give a clear error.
         */
        public static class DocumentGeoDistance implements Expression
        {
            public final DocumentPath path;

            DocumentGeoDistance(DocumentPath path)
            {
                this.path = path;
            }

            @Override
            public Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Ordering.Direction direction)
            {
                path.checkIsInDocument(table);
                throw invalidRequest("ORDER BY %s is not supported on document paths", GeoPredicate.GEO_DISTANCE);
            }
        }

        public static class Ann implements Expression
        {
            final ColumnIdentifier columnId;
            final Term.Raw vectorValue;

            Ann(ColumnIdentifier column, Term.Raw vectorValue)
            {
                this.columnId = column;
                this.vectorValue = vectorValue;
            }

            @Override
            public Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Direction direction)
            {
                ColumnMetadata column = table.getExistingColumn(columnId);
                // The marker isn't the value of the column, so it must not be reported as a partition key bind index.
                ColumnSpecification receiver = new ColumnSpecification(column.ksName, column.cfName, column.name, column.type);
                Term value = vectorValue.prepare(table.keyspace, receiver);
                value.collectMarkerSpecification(boundNames);
                return new Ordering.Ann(column, value, direction);
            }
        }

        public static class GeoDistance implements Expression
        {
            final ColumnIdentifier columnId;
            final Term.Raw point;

            GeoDistance(ColumnIdentifier column, Term.Raw point)
            {
                this.columnId = column;
                this.point = point;
            }

            @Override
            public Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Direction direction)
            {
                ColumnMetadata column = table.getExistingColumn(columnId);
                boolean isText = GeoText.isText(column.type.unwrap());
                if (!isText && !(column.type.unwrap() instanceof PointType))
                    throw invalidRequest("ORDER BY %s is only supported on 'PointType' columns, and %s has type %s",
                                         GeoPredicate.GEO_DISTANCE, column.name, column.type.asCQL3Type());
                if (!column.isRegular())
                    throw invalidRequest("ORDER BY %s is only supported on regular columns, and %s is not one", GeoPredicate.GEO_DISTANCE, column.name);
                if (isText && !GeoText.hasPlaces(table, column))
                    throw invalidRequest(GeoRelation.TEXT_REQUIRES_INDEX_MESSAGE, GeoPredicate.GEO_DISTANCE, column.name);
                Term value = point.prepare(table.keyspace, GeoRestriction.Kind.NEAREST.argument(column, 0));
                value.collectMarkerSpecification(boundNames);
                return new Ordering.GeoDistance(column, value);
            }
        }

        public static class Bm25 implements Expression
        {
            final ColumnIdentifier columnId;
            final Term.Raw queryValue;

            Bm25(ColumnIdentifier column, Term.Raw queryValue)
            {
                this.columnId = column;
                this.queryValue = queryValue;
            }

            @Override
            public Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Direction direction)
            {
                ColumnMetadata column = table.getExistingColumn(columnId);
                if (column.type.unwrap().isCollection())
                    throw invalidRequest(StatementRestrictions.BM25_ORDERING_ON_COLLECTION_MESSAGE, column);
                Term value = queryValue.prepare(table.keyspace, column);
                value.collectMarkerSpecification(boundNames);
                return new Ordering.Bm25(column, value, direction);
            }

            @Override
            public Relation selectingRelation()
            {
                return new SingleColumnRelation(columnId, Operator.ANALYZER_MATCHES, queryValue);
            }
        }

        public static class WeightedColumn
        {
            final ColumnIdentifier columnId;
            @Nullable
            final Term.Raw weight;

            WeightedColumn(ColumnIdentifier columnId, @Nullable Term.Raw weight)
            {
                this.columnId = columnId;
                this.weight = weight;
            }
        }

        public static class MultiColumnBm25 implements Expression
        {
            final List<WeightedColumn> columns;
            final Term.Raw queryValue;

            MultiColumnBm25(List<WeightedColumn> columns, Term.Raw queryValue)
            {
                this.columns = columns;
                this.queryValue = queryValue;
            }

            @Override
            public Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Direction direction)
            {
                if (columns.size() < 2)
                    throw invalidRequest("Multi-column BM25 ordering requires at least two columns");
                if (columns.size() > Ordering.MultiColumnBm25.MAX_COLUMNS)
                    throw invalidRequest("Multi-column BM25 ordering supports at most %d columns", Ordering.MultiColumnBm25.MAX_COLUMNS);

                List<ColumnMetadata> resolved = new ArrayList<>(columns.size());
                List<Term> boundWeights = new ArrayList<>(columns.size());
                Set<ColumnMetadata> seen = new HashSet<>(columns.size() * 2);
                for (WeightedColumn wc : columns)
                {
                    ColumnMetadata column = table.getExistingColumn(wc.columnId);
                    if (!seen.add(column))
                        throw invalidRequest("Duplicate column %s in BM25 ordering", column.name);
                    resolved.add(column);
                    if (wc.weight == null)
                    {
                        boundWeights.add(null);
                    }
                    else
                    {
                        ColumnSpecification weightSpec = new ColumnSpecification(table.keyspace, table.name, column.name, FloatType.instance);
                        Term weight = wc.weight.prepare(table.keyspace, weightSpec);
                        weight.collectMarkerSpecification(boundNames);
                        boundWeights.add(weight);
                    }
                }

                ColumnMetadata first = resolved.get(0);
                ColumnSpecification querySpec = new ColumnSpecification(table.keyspace, table.name, first.name, UTF8Type.instance);
                Term value = queryValue.prepare(table.keyspace, querySpec);
                value.collectMarkerSpecification(boundNames);
                return new Ordering.MultiColumnBm25(Collections.unmodifiableList(resolved),
                                                    Collections.unmodifiableList(boundWeights),
                                                    value,
                                                    direction);
            }
        }
    }
}
