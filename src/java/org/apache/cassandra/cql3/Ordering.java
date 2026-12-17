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

import java.util.Collections;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.restrictions.SimpleRestriction;
import org.apache.cassandra.cql3.restrictions.SingleRestriction;
import org.apache.cassandra.cql3.terms.Term;
import org.apache.cassandra.cql3.terms.Terms;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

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

    public static abstract class Expression
    {
        protected final ColumnMetadata columnMetadata;
        protected final TableMetadata tableMetadata;

        public Expression(ColumnMetadata columnMetadata, TableMetadata tableMetadata)
        {
            this.columnMetadata = columnMetadata;
            this.tableMetadata = tableMetadata;
        }

        public boolean hasNonClusteredOrdering()
        {
            return false;
        }

        public SingleRestriction toRestriction()
        {
            throw new UnsupportedOperationException();
        }

        public ColumnMetadata getColumn()
        {
            return columnMetadata;
        }

        public boolean isScored()
        {
            return false;
        }
    }

    /**
     * Represents a single column in <code>ORDER BY column</code>
     */
    public static class SingleColumn extends Expression
    {
        private final Direction direction;

        public SingleColumn(ColumnMetadata columnMetadata, TableMetadata tableMetadata, Direction direction)
        {
            super(columnMetadata, tableMetadata);
            this.direction = direction;
        }

        @Override
        public boolean hasNonClusteredOrdering()
        {
            return !columnMetadata.isClusteringColumn();
        }

        @Override
        public SingleRestriction toRestriction()
        {
            return new SimpleRestriction(ColumnsExpression.singleColumn(columnMetadata, tableMetadata),
                                         direction == Direction.DESC ? Operator.ORDER_BY_DESC : Operator.ORDER_BY_ASC,
                                         Terms.of(Collections.emptyList()),
                                         false);
        }
    }

    /**
     * An expression used in Approximate Nearest Neighbor ordering. <code>ORDER BY column ANN OF value</code>
     */
    public static class Ann extends Expression
    {
        final Term vectorValue;
        final Direction direction;
        // TODO: remove this when we no longer need to downgrade to replicas on version lower than ED SAI that don't
        //  know about synthetic columns, and the related code in
        //  - StatementRestrictions.addOrderingRestrictions
        //  - StorageAttachedIndexSearcher.PrimaryKeyIterator constructor
        final boolean useSyntheticScore;

        public Ann(ColumnMetadata columnMetadata, TableMetadata tableMetadata, Term vectorValue, Direction direction)
        {
            super(columnMetadata, tableMetadata);
            this.vectorValue = vectorValue;
            this.direction = direction;
            // a replica scores a row from the vector cell of the row, so the coordinator scores key and static vectors
            useSyntheticScore = columnMetadata.isRegular() && useSyntheticScore(Version.current(columnMetadata.ksName));
        }

        public static boolean useSyntheticScore(Version version)
        {
            boolean defaultValue = version.onOrAfter(Version.ED);
            return CassandraRelevantProperties.SAI_ANN_USE_SYNTHETIC_SCORE.getBoolean(defaultValue);
        }

        @Override
        public boolean hasNonClusteredOrdering()
        {
            return true;
        }

        @Override
        public SingleRestriction toRestriction()
        {
            return new SimpleRestriction(ColumnsExpression.singleColumn(columnMetadata, tableMetadata),
                                         Operator.ANN,
                                         Terms.of(vectorValue), 
                                         false);
        }

        @Override
        public boolean isScored()
        {
            return useSyntheticScore;
        }
    }

    /**
     * An expression used in BM25 ordering. <code>ORDER BY column BM25 OF value</code>
     */
    public static class Bm25 extends Expression
    {
        final Term queryValue;
        final Direction direction;

        public Bm25(ColumnMetadata columnMetadata, TableMetadata tableMetadata, Term queryValue, Direction direction)
        {
            super(columnMetadata, tableMetadata);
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
            return new SimpleRestriction(ColumnsExpression.singleColumn(columnMetadata, tableMetadata),
                                         Operator.BM25,
                                         Terms.of(queryValue),
                                         false);
        }

        @Override
        public boolean isScored()
        {
            return true;
        }
    }

    public enum Direction
    {ASC, DESC}


    /**
     * Represents ANTLR's abstract syntax tree of a single element in the {@code ORDER BY} clause.
     * This comes directly out of CQL parser.
     */
    public static class Raw
    {

        final Expression expression;
        final Direction direction;

        public Raw(Expression expression, Direction direction)
        {
            this.expression = expression;
            this.direction = direction;
        }

        /**
         * Resolves column identifiers against the table schema.
         * Binds markers (?) to columns.
         */
        public Ordering bind(TableMetadata table, VariableSpecifications boundNames, Object owner)
        {
            return new Ordering(expression.bind(table, boundNames, owner, direction), direction);
        }

        public interface Expression
        {
            Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Object owner, Direction direction);
        }

        public static class SingleColumn implements Expression
        {
            final ColumnIdentifier column;

            SingleColumn(ColumnIdentifier column)
            {
                this.column = column;
            }

            @Override
            public Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Object owner, Direction direction)
            {
                return new Ordering.SingleColumn(table.getExistingColumn(column), table, direction);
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
            public Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Object owner, Direction direction)
            {
                ColumnMetadata column = table.getExistingColumn(columnId);
                Term value = vectorValue.prepare(table.keyspace, column);
                value.collectMarkerSpecification(boundNames, owner);
                return new Ordering.Ann(column, table, value, direction);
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
            public Ordering.Expression bind(TableMetadata table, VariableSpecifications boundNames, Object owner, Direction direction)
            {
                ColumnMetadata column = table.getExistingColumn(columnId);
                Term value = queryValue.prepare(table.keyspace, column);
                value.collectMarkerSpecification(boundNames, owner);
                return new Ordering.Bm25(column, table, value, direction);
            }
        }
    }
}
