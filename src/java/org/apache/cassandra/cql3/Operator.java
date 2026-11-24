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

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.collect.RangeSet;

import org.apache.cassandra.cql3.restrictions.ClusteringElements;
import org.apache.cassandra.cql3.terms.Terms;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.MultiElementType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.serializers.ListSerializer;
import org.apache.cassandra.utils.ByteBufferUtil;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;
import static org.apache.cassandra.db.TypeSizes.sizeofUnsignedVInt;

public enum Operator
{
    EQ(0)
    {
        @Override
        public String toString()
        {
            return "=";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            // Legacy behavior of LWT conditions
            if (leftOperand == null || rightOperand == null)
                return leftOperand == rightOperand;

            return type.compareForCQL(leftOperand, rightOperand) == 0;
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            // Legacy behavior of LWT conditions
            if (rightOperand == null)
                return leftOperand == null;

            List<ByteBuffer> elements = type.unpack(rightOperand);

            if (elements.isEmpty())
                return leftOperand == null;

            return leftOperand != null && type.compareCQL(leftOperand, elements) == 0;
        }

        @Override
        public boolean requiresFilteringOrIndexingFor(ColumnMetadata.Kind columnKind)
        {
            return !columnKind.isPrimaryKeyKind();
        }

        @Override
        public void restrict(RangeSet<ClusteringElements> rangeSet, List<ClusteringElements> args, IPartitioner partitioner)
        {
            assert args.size() == 1 : this + " accept only one single value";
            ClusteringElements arg = args.get(0);
            rangeSet.removeAll(ClusteringElements.lessThan(arg, partitioner));
            rangeSet.removeAll(ClusteringElements.greaterThan(arg, partitioner));
        }

        @Override
        public Operator negate()
        {
            return NEQ;
        }

        @Override
        public boolean isSupportedByRestrictionsOn(ColumnsExpression expression)
        {
            return true;
        }

        @Override
        public boolean isSatisfiedByAnalyzed(AbstractType<?> type, List<ByteBuffer> leftTokens, List<ByteBuffer> rightTokens)
        {
            return ANALYZER_MATCHES.isSatisfiedByAnalyzed(type, leftTokens, rightTokens);
        }
    },
    LT(4)
    {
        @Override
        public String toString()
        {
            return "<";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", this);
            return leftOperand != null && type.compareForCQL(leftOperand, rightOperand) < 0;
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            List<ByteBuffer> elements = unpackMultiCellElements(type, rightOperand);
            return leftOperand != null && type.compareCQL(leftOperand, elements) < 0;
        }

        @Override
        public boolean requiresFilteringOrIndexingFor(ColumnMetadata.Kind columnKind)
        {
            return columnKind != ColumnMetadata.Kind.CLUSTERING;
        }

        @Override
        public void restrict(RangeSet<ClusteringElements> rangeSet, List<ClusteringElements> args, IPartitioner partitioner)
        {
            assert args.size() == 1 : this + " accept only one single value";
            rangeSet.removeAll(ClusteringElements.atLeast(args.get(0), partitioner));
        }

        @Override
        public Operator negate()
        {
            return GTE;
        }

        @Override
        public boolean isSlice()
        {
            return true;
        }

        @Override
        public boolean isSupportedByRestrictionsOn(ColumnsExpression expression)
        {
            // this method is used only in restrictions, not in conditions where different rules apply for now
            return expression.kind() != ColumnsExpression.Kind.ELEMENT || expression.isMapElementExpression();
        }
    },
    LTE(3)
    {
        @Override
        public String toString()
        {
            return "<=";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", this);
            return leftOperand != null && type.compareForCQL(leftOperand, rightOperand) <= 0;
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            List<ByteBuffer> elements = unpackMultiCellElements(type, rightOperand);
            return leftOperand != null && type.compareCQL(leftOperand, elements) <= 0;
        }

        @Override
        public boolean requiresFilteringOrIndexingFor(ColumnMetadata.Kind columnKind)
        {
            return columnKind != ColumnMetadata.Kind.CLUSTERING;
        }

        @Override
        public void restrict(RangeSet<ClusteringElements> rangeSet, List<ClusteringElements> args, IPartitioner partitioner)
        {
            assert args.size() == 1 : this + " accept only one single value";
            rangeSet.removeAll(ClusteringElements.greaterThan(args.get(0), partitioner));
        }

        @Override
        public Operator negate()
        {
            return GT;
        }

        @Override
        public boolean isSlice()
        {
            return true;
        }

        @Override
        public boolean isSupportedByRestrictionsOn(ColumnsExpression expression)
        {
            return expression.kind() != ColumnsExpression.Kind.ELEMENT || expression.isMapElementExpression();
        }

    },
    GTE(1)
    {
        @Override
        public String toString()
        {
            return ">=";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", this);
            return leftOperand != null && type.compareForCQL(leftOperand, rightOperand) >= 0;
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            List<ByteBuffer> elements = unpackMultiCellElements(type, rightOperand);
            return leftOperand != null && type.compareCQL(leftOperand, elements) >= 0;
        }

        @Override
        public boolean requiresFilteringOrIndexingFor(ColumnMetadata.Kind columnKind)
        {
            return columnKind != ColumnMetadata.Kind.CLUSTERING;
        }

        @Override
        public void restrict(RangeSet<ClusteringElements> rangeSet, List<ClusteringElements> args, IPartitioner partitioner)
        {
            assert args.size() == 1 : this + " accept only one single value";
            rangeSet.removeAll(ClusteringElements.lessThan(args.get(0), partitioner));
        }

        @Override
        public Operator negate()
        {
            return LT;
        }

        @Override
        public boolean isSlice()
        {
            return true;
        }

        @Override
        public boolean isSupportedByRestrictionsOn(ColumnsExpression expression)
        {
            return expression.kind() != ColumnsExpression.Kind.ELEMENT || expression.isMapElementExpression();
        }
    },
    GT(2)
    {
        @Override
        public String toString()
        {
            return ">";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", this);
            return leftOperand != null && type.compareForCQL(leftOperand, rightOperand) > 0;
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            List<ByteBuffer> elements = unpackMultiCellElements(type, rightOperand);
            return leftOperand != null && type.compareCQL(leftOperand, elements) > 0;
        }

        @Override
        public boolean requiresFilteringOrIndexingFor(ColumnMetadata.Kind columnKind)
        {
            return columnKind != ColumnMetadata.Kind.CLUSTERING;
        }

        @Override
        public void restrict(RangeSet<ClusteringElements> rangeSet, List<ClusteringElements> args, IPartitioner partitioner)
        {
            assert args.size() == 1 : this + " accept only one single value";
            rangeSet.removeAll(ClusteringElements.atMost(args.get(0), partitioner));
        }

        @Override
        public Operator negate()
        {
            return LTE;
        }

        @Override
        public boolean isSlice()
        {
            return true;
        }

        @Override
        public boolean isSupportedByRestrictionsOn(ColumnsExpression expression)
        {
            return expression.kind() != ColumnsExpression.Kind.ELEMENT || expression.isMapElementExpression();
        }
    },
    IN(7)
    {
        @Override
        public Kind kind()
        {
            return Kind.MULTI_VALUE;
        }

        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", this);
            ListSerializer<?> serializer = ListType.getInstance(type.freeze(), false).getSerializer();

            if (leftOperand == null)
                return serializer.anyMatch(rightOperand, Objects::isNull);

            return serializer.anyMatch(rightOperand, r -> r != null && type.compareForCQL(leftOperand, r) == 0);
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", this);
            ListSerializer<?> serializer = ListType.getInstance(type.freeze(), false).getSerializer();

            if (leftOperand == null)
                return serializer.anyMatch(rightOperand, Objects::isNull);

            return serializer.anyMatch(rightOperand, r -> r != null && type.compareCQL(leftOperand, type.unpack(r)) == 0);
        }

        @Override
        public boolean requiresFilteringOrIndexingFor(ColumnMetadata.Kind columnKind)
        {
            return !columnKind.isPrimaryKeyKind();
        }

        @Override
        public boolean isSupportedByRestrictionsOn(ColumnsExpression expression)
        {
            return expression.kind() == ColumnsExpression.Kind.SINGLE_COLUMN || expression.kind() == ColumnsExpression.Kind.MULTI_COLUMN;
        }
    },
    CONTAINS(5)
    {
        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", this);

            if (leftOperand == null)
                return false;

            CollectionType<?> collectionType = (CollectionType<?>) type.unwrap();
            return collectionType.contains(leftOperand, rightOperand);
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", this);
            return leftOperand != null && ((CollectionType<?>) type).contains(leftOperand, rightOperand);
        }

        @Override
        public boolean appliesToColumnValues()
        {
            return false;
        }

        @Override
        public boolean appliesToCollectionElements()
        {
            return true;
        }

        @Override
        public Operator negate()
        {
            return NOT_CONTAINS;
        }
    },
    CONTAINS_KEY(6)
    {
        @Override
        public String toString()
        {
            return "CONTAINS KEY";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", this);
            MapType<?, ?> mapType = (MapType<?, ?>) type.unwrap();
            return leftOperand != null && mapType.containsKey(leftOperand, rightOperand);
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", this);
            return leftOperand != null && leftOperand.getCell(CellPath.create(rightOperand)) != null;
        }

        @Override
        public boolean appliesToColumnValues()
        {
            return false;
        }

        @Override
        public boolean appliesToMapKeys()
        {
            return true;
        }

        @Override
        public Operator negate()
        {
            return NOT_CONTAINS_KEY;
        }
    },
    NEQ(8)
    {
        @Override
        public String toString()
        {
            return "!=";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            // Legacy behavior of LWT conditions
            if (leftOperand == null || rightOperand == null)
            {
                return leftOperand != rightOperand;
            }

            return type.compareForCQL(leftOperand, rightOperand) != 0;
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            // Legacy behavior of LWT conditions
            if (rightOperand == null)
                return leftOperand != null;

            List<ByteBuffer> elements = type.unpack(rightOperand);

            if (elements.isEmpty())
                return leftOperand != null;

            return leftOperand == null || type.compareCQL(leftOperand, elements) != 0;
        }

        @Override
        public void restrict(RangeSet<ClusteringElements> rangeSet, List<ClusteringElements> args, IPartitioner partitioner)
        {
            assert args.size() == 1;
            rangeSet.remove(ClusteringElements.notEqualTo(args.get(0)));
        }

        @Override
        public boolean requiresFilteringOrIndexingFor(ColumnMetadata.Kind columnKind)
        {
            return columnKind != ColumnMetadata.Kind.CLUSTERING;
        }

        @Override
        public Operator negate()
        {
            return EQ;
        }

        @Override
        public boolean isSupportedByRestrictionsOn(ColumnsExpression expression)
        {
            return true;
        }

        @Override
        protected boolean isSupportedByReadPath()
        {
            return false;
        }

        @Override
        public boolean isSlice()
        {
            return true;
        }

        @Override
        public boolean isSatisfiedByAnalyzed(AbstractType<?> type, List<ByteBuffer> leftTokens, List<ByteBuffer> rightTokens)
        {
            return !EQ.isSatisfiedByAnalyzed(type, leftTokens, rightTokens);
        }
    },
    IS_NOT(9)
    {
        @Override
        public String toString()
        {
            return "IS NOT";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        protected boolean isSupportedByReadPath()
        {
            return false;
        }
    },
    LIKE_PREFIX(10)
    {
        @Override
        public String toString()
        {
            return "LIKE '<term>%'";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", LIKE);
            return leftOperand != null && ByteBufferUtil.startsWith(leftOperand, rightOperand);
        }
    },
    LIKE_SUFFIX(11)
    {
        @Override
        public String toString()
        {
            return "LIKE '%<term>'";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", LIKE);
            return leftOperand != null && ByteBufferUtil.endsWith(leftOperand, rightOperand);
        }
    },
    LIKE_CONTAINS(12)
    {
        @Override
        public String toString()
        {
            return "LIKE '%<term>%'";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            checkTrue(rightOperand != null, "Invalid comparison with null for operator \"%s\"", LIKE);
            return leftOperand != null && ByteBufferUtil.contains(leftOperand, rightOperand);
        }
    },
    LIKE_MATCHES(13)
    {
        @Override
        public String toString()
        {
            return "LIKE '<term>'";
        }

        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            // The value is a literal or a whole LIKE pattern, in the internal form of LikePatterns#ESCAPE (see
            // LikeRestriction#makeSpecific). The column isn't known here: an InvalidPatternException for a
            // pattern that can't be compiled is completed with it by the caller (RowFilter).
            return leftOperand != null && LikePatterns.accepts(LikePatterns.forPatternOperator(this, rightOperand, null), leftOperand);
        }
    },
    LIKE(14)
    {
        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException();
        }
    },
    ANN(15)
    {
        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            // The ANN operator is only supported by the vector index so, normally, should never be called directly.
            // In networked queries (non-local) the coordinator will end up calling the row filter directly. So, this
            // needs to return true so that the returned values are allowed through to the VectorTopKProcessor
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean requiresIndexing()
        {
            return true;
        }
    },
    NOT_IN(16)
    {
        @Override
        public Kind kind()
        {
            return Kind.MULTI_VALUE;
        }

        @Override
        public String toString()
        {
            return "NOT IN";
        }
        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return !IN.isSatisfiedBy(type, leftOperand, rightOperand);
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            return !IN.isSatisfiedBy(type, leftOperand, rightOperand);
        }

        @Override
        public boolean requiresFilteringOrIndexingFor(ColumnMetadata.Kind columnKind)
        {
            return columnKind != ColumnMetadata.Kind.CLUSTERING;
        }

        @Override
        public void restrict(RangeSet<ClusteringElements> rangeSet, List<ClusteringElements> args, IPartitioner partitioner)
        {
            for (ClusteringElements clustering : args)
                rangeSet.remove(ClusteringElements.notEqualTo(clustering));
        }

        @Override
        public Operator negate()
        {
            return IN;
        }

        @Override
        public boolean isSlice()
        {
            return true;
        }

        @Override
        public boolean isSupportedByRestrictionsOn(ColumnsExpression expression)
        {
            return expression.kind() == ColumnsExpression.Kind.SINGLE_COLUMN || expression.kind() == ColumnsExpression.Kind.MULTI_COLUMN;
        }
    },
    NOT_CONTAINS(17)
    {
        @Override
        public String toString()
        {
            return "NOT CONTAINS";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return !CONTAINS.isSatisfiedBy(type, leftOperand, rightOperand);
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            return !CONTAINS.isSatisfiedBy(type, leftOperand, rightOperand);
        }

        @Override
        public boolean appliesToColumnValues()
        {
            return false;
        }

        @Override
        public boolean appliesToCollectionElements()
        {
            return true;
        }

        @Override
        public Operator negate()
        {
            return CONTAINS;
        }
    },
    NOT_CONTAINS_KEY(18)
    {
        @Override
        public String toString()
        {
            return "NOT CONTAINS KEY";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return !CONTAINS_KEY.isSatisfiedBy(type, leftOperand, rightOperand);
        }

        @Override
        public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
        {
            return !CONTAINS_KEY.isSatisfiedBy(type, leftOperand, rightOperand);
        }

        @Override
        public boolean appliesToColumnValues()
        {
            return false;
        }

        @Override
        public boolean appliesToMapKeys()
        {
            return true;
        }

        @Override
        public Operator negate()
        {
            return CONTAINS_KEY;
        }
    },
    BETWEEN(19)
    {
        @Override
        public Kind kind()
        {
            return Kind.TERNARY;
        }

        @Override
        public String toString()
        {
            return "BETWEEN";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            List<ByteBuffer> buffers = ListType.getInstance(type, false).unpack(rightOperand);
            AbstractType<?> unwrapped = type.unwrap();
            return unwrapped.compare(leftOperand, buffers.get(0)) >= 0 && unwrapped.compare(leftOperand, buffers.get(1)) <= 0;
        }

        @Override
        public boolean requiresFilteringOrIndexingFor(ColumnMetadata.Kind columnKind)
        {
            return columnKind != ColumnMetadata.Kind.CLUSTERING;
        }

        @Override
        public void restrict(RangeSet<ClusteringElements> rangeSet, List<ClusteringElements> args, IPartitioner partitioner)
        {
            assert args.size() == 2 : this + " accepts exactly two values";
            rangeSet.removeAll(ClusteringElements.lessThan(args.get(0), partitioner));
            rangeSet.removeAll(ClusteringElements.greaterThan(args.get(1), partitioner));
        }

        @Override
        public boolean isSlice()
        {
            return true;
        }

        @Override
        public boolean isSupportedByRestrictionsOn(ColumnsExpression expression)
        {
            return expression.kind() != ColumnsExpression.Kind.ELEMENT;
        }
    },
    NOT_LIKE_PREFIX(105)
    {
        @Override
        public String toString()
        {
            return "NOT LIKE '<term>%'";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return !LIKE_PREFIX.isSatisfiedBy(type, leftOperand, rightOperand);
        }
    },
    NOT_LIKE_SUFFIX(106)
    {
        @Override
        public String toString()
        {
            return "NOT LIKE '%<term>'";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return !LIKE_SUFFIX.isSatisfiedBy(type, leftOperand, rightOperand);
        }
    },
    NOT_LIKE_CONTAINS(107)
    {
        @Override
        public String toString()
        {
            return "NOT LIKE '%<term>%'";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return !LIKE_CONTAINS.isSatisfiedBy(type, leftOperand, rightOperand);
        }
    },
    NOT_LIKE_MATCHES(108)
    {
        @Override
        public String toString()
        {
            return "NOT LIKE '<term>'";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return !LIKE_MATCHES.isSatisfiedBy(type, leftOperand, rightOperand);
        }
    },
    NOT_LIKE(109)
    {
        @Override
        public String toString()
        {
            return "NOT LIKE";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return !LIKE.isSatisfiedBy(type, leftOperand, rightOperand);
        }
    },
    /**
     * An operator that only performs matching against analyzed columns.
     */
    ANALYZER_MATCHES(100)
    {
        @Override
        public String toString()
        {
            return ":";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException(": operation can only be computed by an indexed column with a configured analyzer");
        }

        @Override
        public boolean isSatisfiedByAnalyzed(AbstractType<?> type, List<ByteBuffer> leftTokens, List<ByteBuffer> rightTokens)
        {
            // a value the analyzer makes no terms of, such as stop words, matches no row, as with the index
            if (rightTokens.isEmpty())
                return false;

            Iterator<ByteBuffer> it = rightTokens.iterator();

            do
            {
                if (!it.hasNext())
                    return true;
            }
            while (hasToken(type, leftTokens, it.next()));

            return false;
        }

        private boolean hasToken(AbstractType<?> type, List<ByteBuffer> tokens, ByteBuffer token)
        {
            for (ByteBuffer t : tokens)
            {
                if (type.compareForCQL(t, token) == 0)
                    return true;
            }
            return false;
        }
    },

    /**
     * An operator that performs a distance bounded approximate nearest neighbor search against a vector column such
     * that all result vectors are within a given distance of the query vector. The notable difference between this
     * operator and {@link #ANN} is that it does not introduce an arbitrary limit on the number of results returned,
     * and as a consequence, it can be logically combined with other predicates and even unioned with other
     * {@code #BOUNDED_ANN} predicates.
     */
    BOUNDED_ANN(101)
    {
        @Override
        public String toString()
        {
            return "BOUNDED_ANN";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException();
        }
    },
    // VSTODO find a way to break this out, but for now, we're doing this to get the poc running
    ORDER_BY_ASC(102)
    {
        @Override
        public String toString()
        {
            return "ASC";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException();
        }
    },
    ORDER_BY_DESC(103)
    {
        @Override
        public String toString()
        {
            return "DESC";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException();
        }
    },
    BM25(104)
    {
        @Override
        public String toString()
        {
            return "BM25";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException();
        }
    };

    /**
     * The different kinds of operators
     */
    public enum Kind
    {
        BINARY, TERNARY, MULTI_VALUE;
    };

    private static final Operator[] idToOperatorMapping;

    /**
     * The NOT LIKE operators, which DataStax 5.0-based nodes serialize with the ids from {@link #DS_50_NOT_LIKE_FIRST_ID}
     * on, where Apache Cassandra 6.0 has {@link #BETWEEN} and its later operators.
     */
    private static final List<Operator> DS_50_NOT_LIKE_OPERATORS = List.of(NOT_LIKE_PREFIX, NOT_LIKE_SUFFIX, NOT_LIKE_CONTAINS, NOT_LIKE_MATCHES, NOT_LIKE);
    private static final int DS_50_NOT_LIKE_FIRST_ID = 19;

    /** The first id of the operators that only exist in DataStax's Cassandra. */
    private static final int DATASTAX_ONLY_FIRST_ID = 100;

    static
    {
        Operator[] operators = values();
        int maxId = Stream.of(operators)
                .map(Operator::getValue)
                .max(Integer::compareTo)
                .get();

        idToOperatorMapping = new Operator[maxId + 1];
        for (Operator operator : operators)
        {
            if (null != idToOperatorMapping[operator.b])
                throw new IllegalStateException("Duplicate Operator id " + operator.b);
            idToOperatorMapping[operator.b] = operator;
        }
    }

    /**
     * The binary representation of this <code>Enum</code> value.
     */
    private final int b;

    /**
     * Creates a new {@code Operator} with the specified binary representation.
     * @param b the binary representation of this {@code Enum} value
     */
    Operator(int b)
    {
        this.b = b;
    }

    /**
     * Write the serialized version of this <code>Operator</code> to the specified output.
     *
     * @param output the output to write to
     * @throws IOException if an I/O problem occurs while writing to the specified output
     */
    public void writeTo(DataOutput output) throws IOException
    {
        output.writeInt(getValue());
    }

    /**
     * Write the serialized version of this <code>Operator</code> to the specified output.
     *
     * @param output the output to write to
     * @throws IOException if an I/O problem occurs while writing to the specified output
     */
    public void writeToUnsignedVInt(DataOutputPlus output) throws IOException
    {
        output.writeUnsignedVInt32(b);
    }

    /**
     * Write the serialized version of this <code>Operator</code> for the specified messaging version.
     *
     * @param output the output to write to
     * @param version the messaging version of the node that reads it
     * @throws IOException if an I/O problem occurs while writing to the specified output
     */
    public void writeTo(DataOutput output, int version) throws IOException
    {
        output.writeInt(getValue(version));
    }

    public int getValue()
    {
        return b;
    }

    /**
     * The id of this operator for the specified messaging version: nodes on a DataStax 5.0-based version use other
     * ids for the NOT LIKE operators, and don't know the operators that Apache Cassandra 6.0 gave those ids.
     *
     * @throws IllegalArgumentException if nodes on the specified version don't know this operator
     */
    public int getValue(int version)
    {
        if (!usesDataStax50Ids(version))
            return b;

        int index = DS_50_NOT_LIKE_OPERATORS.indexOf(this);
        if (index >= 0)
            return DS_50_NOT_LIKE_FIRST_ID + index;

        checkArgument(isSerializableFor(version), "Operator %s can't be serialized for messaging version %s", this, version);
        return b;
    }

    /**
     * Whether nodes on the specified messaging version know this operator: nodes below
     * {@link MessagingService#VERSION_60}, such as Apache Cassandra 5.0 nodes, know the operators up to {@link #ANN},
     * Apache Cassandra 6.0 nodes those with an id below {@link #DATASTAX_ONLY_FIRST_ID}, and nodes on a DataStax
     * 5.0-based version all but the operators that Apache Cassandra 6.0 gave the ids of their NOT LIKE operators.
     */
    public boolean isSerializableFor(int version)
    {
        if (version < MessagingService.VERSION_60)
            return b <= ANN.b;

        if (version < MessagingService.VERSION_DS_10)
            return b < DATASTAX_ONLY_FIRST_ID;

        return !usesDataStax50Ids(version)
               || DS_50_NOT_LIKE_OPERATORS.contains(this)
               || b < DS_50_NOT_LIKE_FIRST_ID
               || b >= DS_50_NOT_LIKE_FIRST_ID + DS_50_NOT_LIKE_OPERATORS.size();
    }

    private static boolean usesDataStax50Ids(int version)
    {
        return version >= MessagingService.VERSION_DS_10 && version <= MessagingService.VERSION_DS_21;
    }

    /**
     * Returns the kind of this operator.
     * @return the kind of this operator
     */
    public Kind kind()
    {
        return Kind.BINARY;
    }

    /**
     * Checks if this operator is a ternary operator.
     * @return {@code true} if this operator is a ternary operator, {@code false} otherwise.
     */
    public boolean isTernary()
    {
        return kind() == Kind.TERNARY;
    }

    /**
     * Deserializes a <code>Operator</code> instance from the specified input.
     *
     * @param input the input to read from
     * @return the <code>Operator</code> instance deserialized
     * @throws IOException if a problem occurs while deserializing the <code>Type</code> instance.
     */
    public static Operator readFrom(DataInput input) throws IOException
    {
        return fromBinary(input.readInt());
    }

    /**
     * Deserializes a <code>Operator</code> instance written for the specified messaging version.
     *
     * @param input the input to read from
     * @param version the messaging version it was written with
     * @return the <code>Operator</code> instance deserialized
     * @throws IOException if a problem occurs while deserializing the <code>Type</code> instance.
     */
    public static Operator readFrom(DataInput input, int version) throws IOException
    {
        int b = input.readInt();
        if (usesDataStax50Ids(version) && b >= DS_50_NOT_LIKE_FIRST_ID && b < DS_50_NOT_LIKE_FIRST_ID + DS_50_NOT_LIKE_OPERATORS.size())
            return DS_50_NOT_LIKE_OPERATORS.get(b - DS_50_NOT_LIKE_FIRST_ID);
        return fromBinary(b);
    }

    /**
     * Deserializes a <code>Operator</code> instance from the specified input.
     *
     * @param input the input to read from
     * @return the <code>Operator</code> instance deserialized
     * @throws IOException if a problem occurs while deserializing the <code>Type</code> instance.
     */
    public static Operator readFromUnsignedVInt(DataInputPlus input) throws IOException
    {
        return fromBinary(input.readUnsignedVInt32());
    }

    private static Operator fromBinary(int b) throws IOException
    {
        checkArgument(b > -1, "b must be > -1 to be a valid Operator id");
        if (b >= idToOperatorMapping.length || idToOperatorMapping[b] == null)
            throw new IOException(String.format("Cannot resolve Operator from binary representation: %s", b));
        return idToOperatorMapping[b];
    }


    /**
     * Whether 2 values satisfy this operator (given the type they should be compared with).
     */
    public abstract boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand);


    public boolean isSatisfiedBy(MultiElementType<?> type, ComplexColumnData leftOperand, ByteBuffer rightOperand)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Unpack multi-cell elements checking for null value and empty collections
     *
     * @param type the {@code MultiElementType}
     * @param value the value to unpack
     * @return the multi-cell elements
     * @throws org.apache.cassandra.exceptions.InvalidRequestException if the value is null or an empty collection
     */
    List<ByteBuffer> unpackMultiCellElements(MultiElementType<?> type, ByteBuffer value)
    {
        checkTrue(value != null, "Invalid comparison with null for operator \"%s\"", this);
        List<ByteBuffer> elements = type.unpack(value);
        if (type.isCollection() && elements.isEmpty())
            throw  invalidRequest("Invalid comparison with an empty %s for operator \"%s\"", ((CollectionType<?>) type).kind, this);
        return elements;
    }

    /**
     * Whether 2 index-analyzed values satisfy this operator (given the type they should be compared with).
     *
     * @param type the type of the index-analyzed tokens to compare.
     * @param leftTokens the left operand of the comparison, decomposed as index-analyzed tokens.
     * @param rightTokens the right operand of the comparison, decomposed as index-analyzed tokens.
     */
    public boolean isSatisfiedByAnalyzed(AbstractType<?> type, List<ByteBuffer> leftTokens, List<ByteBuffer> rightTokens)
    {
        throw new UnsupportedOperationException(this + " operation does not support analyzers");
    }

    public static int serializedSize()
    {
        return 4;
    }

    public void validateFor(ColumnsExpression expression)
    {
        // this method is used only in restrictions, not in conditions where different rules apply for now
        if (!isSupportedByRestrictionsOn(expression))
            throw invalidRequest("%s cannot be used with %s relations", this, expression);

        switch (expression.kind())
        {
            case SINGLE_COLUMN:
                ColumnMetadata firstColumn = expression.firstColumn();
                AbstractType<?> columnType = firstColumn.type;
                if (isSlice() && this != Operator.NEQ)
                {
                    if (columnType.referencesDuration())
                    {
                        checkFalse(columnType.isCollection(), "Slice restrictions are not supported on collections containing durations");
                        checkFalse(columnType.isTuple(), "Slice restrictions are not supported on tuples containing durations");
                        checkFalse(columnType.isUDT(), "Slice restrictions are not supported on UDTs containing durations");
                        throw invalidRequest("Slice restrictions are not supported on duration columns");
                    }
                }
                else
                {
                    AbstractType<?> baseType = columnType.unwrap();
                    checkFalse(appliesToMapKeys() && !(baseType instanceof MapType), "Cannot use %s on non-map column %s", this, firstColumn.name);
                    checkFalse(appliesToCollectionElements() && !baseType.isCollection(), "Cannot use %s on non-collection column %s", this, firstColumn.name);
                }

            // intentional fallthrough - missing break statement
            case ELEMENT:
                ColumnMetadata column = expression.firstColumn();
                AbstractType<?> type = column.type;
                checkFalse(isSlice() && this != Operator.NEQ && expression.isMapElementExpression() && type.referencesDuration(),
                           "Slice restrictions are not supported on collections containing durations");
                // ranges on map entries are supported on non-frozen maps only
                checkFalse(isSlice() && this != Operator.NEQ && expression.isMapElementExpression() && !type.isMultiCell(),
                           Relation.FROZEN_MAP_ENTRY_PREDICATES_NOT_SUPPORTED, column.name);
                if (type.isMultiCell())
                {
                    // Non-frozen UDTs don't support any operator
                    checkFalse(type.isUDT(),
                               "Non-frozen UDT column '%s' (%s) cannot be restricted by any relation",
                               column.name,
                               type.asCQL3Type());

                    // We don't support relations against entire collections (unless they're frozen), like "numbers = {1, 2, 3}"
                    checkFalse(type.isCollection()
                               && !this.appliesToMapKeys()
                               && !this.appliesToCollectionElements()
                               && !expression.isCollectionElementExpression(),
                               "Collection column '%s' (%s) cannot be restricted by a '%s' relation",
                               column.name,
                               type.asCQL3Type(),
                               this);
                }
            break;
        }
    }

    /**
     * Checks if the specified expression kind can be used with this operator in relation.
     * @param expression the column expression
     * @return {@code true} if the specified expression kind can be used with this operator in a relation, {@code false} otherwise.
     */
    public boolean isSupportedByRestrictionsOn(ColumnsExpression expression)
    {
        // All operators support single columns
        return expression.kind() == ColumnsExpression.Kind.SINGLE_COLUMN;
    }

    /**
     * Checks if this operator applies to non-multicell column values.
     * @return {@code true} if this operator applies to column values, {@code false} otherwise.
     */
    public boolean appliesToColumnValues()
    {
        return true;
    }

    /**
     * Checks if this operator applies to collection elements (from frozen and non-frozen collections).
     * @return {@code true} if this operator applies to collection elements, {@code false} otherwise.
     */
    public boolean appliesToCollectionElements()
    {
        return false;
    }

    /**
     * Checks if this operator applies to map keys.
     * @return {@code true} if this operator applies to map keys, {@code false} otherwise.
     */
    public boolean appliesToMapKeys()
    {
        return false;
    }

    /**
     * Restricts the specified range set based on the operator arguments (optional operation).
     * @param rangeSet the range set to restrict
     * @param args the operator arguments
     */
    public void restrict(RangeSet<ClusteringElements> rangeSet, List<ClusteringElements> args, IPartitioner partitioner)
    {
        throw new UnsupportedOperationException(this + " is not a range operator");
    }

    /**
     * Checks if this operator <b>requires</b> either filtering or indexing for the specified columns kinds.
     * <p>An operator requires filtering or indexing only if it cannot be executed by other means.
     * An equal operator on a clustering column for example will return {@code false} even if filtering might be used
     * because the previous clustering column is not restricted.</p>
     *
     * @param columnKind the kind of column being restricted by the operator
     * @return {@code true} if this operator requires either filtering or indexing, {@code false} otherwise.
     */
    public boolean requiresFilteringOrIndexingFor(ColumnMetadata.Kind columnKind)
    {
        return true;
    }

    /**
     * Checks if this operator requires a secondary index.
     * @return {@code true} if this operator requires a secondary index, {@code false} otherwise.
     */
    public boolean requiresIndexing()
    {
        return false;
    }

    /**
     * Checks if this operator is a like operator.
     * @return {@code true} if this operator is a like operator, {@code false} otherwise.
     */
    public boolean isLike()
    {
        return this == LIKE || this == LIKE_PREFIX || this == LIKE_CONTAINS || this == LIKE_SUFFIX || this == LIKE_MATCHES;
    }

    /**
     * Checks if this operator returning a slice of the data.
     * @return {@code true} if this operator is a slice operator, {@code false} otherwise.
     */
    public boolean isSlice()
    {
        return false;
    }

    @Override
    public String toString()
    {
         return this.name();
    }

    /**
     * Checks if this operator is an IN operator.
     * @return {@code true} if this operator is an IN operator, {@code false} otherwise.
     */
    public boolean isIN()
    {
        return this == IN;
    }

    /**
     * Checks if this operator is any of the variations of contains ({@code [NOT] CONTAINS [KEY]}).
     *
     * @return {@code true} if this operator is any kind of contains operator, {@code false} otherwise.
     */
    public boolean isAnyContains()
    {
        return this == CONTAINS || this == CONTAINS_KEY || this == NOT_CONTAINS || this == NOT_CONTAINS_KEY;
    }

    /**
     * Checks if this operator is any of the variations of ORDER BY, such as ANN, BM25 and generic ORDER BY.
     *
     * @return {@code true} if this operator is any kind of ORDER BY, {@code false} otherwise.
     */
    public boolean isOrderBy()
    {
        return this == ANN || this == BM25 || this == ORDER_BY_ASC || this == ORDER_BY_DESC;
    }

    /**
     * Checks if this operator is any of the variations of contains ({@code [NOT] CONTAINS [KEY]}).
     *
     * @return {@code true} if this operator is any kind of contains operator, {@code false} otherwise.
     */
    public boolean isContains()
    {
        return this == CONTAINS || this == CONTAINS_KEY || this == NOT_CONTAINS || this == NOT_CONTAINS_KEY;
    }

    /**
     * Checks if this operator is CONTAINS KEY operator.
     * @return {@code true} if this operator is a CONTAINS KEY operator, {@code false} otherwise.
     */
    public boolean isContainsKey()
    {
        return this == CONTAINS_KEY;
    }

    /**
     * Checks if only an index can evaluate this operator: ANN, BM25, ORDER BY and the analyzer match operator, whose
     * {@link #isSatisfiedBy} throws.
     * @return {@code true} if a filter with this operator can't be applied without an index, {@code false} otherwise.
     */
    public boolean requiresIndex()
    {
        return this == ANN || this == BM25 || this == ORDER_BY_ASC || this == ORDER_BY_DESC || this == ANALYZER_MATCHES;
    }

    /**
     * Reverse this operator.
     * @return the reverse operator from this operator.
     */
    public Operator negate()
    {
        throw new UnsupportedOperationException(this + " does not support negation");
    }

    /**
     * Some operators are not supported by the read path because we never fully implemented support for them.
     * It is the case for {@code IS_NOT} and {@code !=}
     * @return {@code true} for the operators supported by the read path, {@code false} otherwise.
     */
    protected boolean isSupportedByReadPath()
    {
        return true;
    }

    /**
     * The "LIKE_" operators are not real CQL operators and are simply an internal hack that should be removed at some point.
     * Therefore, we want to ignore them in the error messages returned to the users.
     * @return {@code true} for the "LIKE_" operators
     */
    private boolean isLikeVariant()
    {
        return this == LIKE_CONTAINS || this == LIKE_PREFIX || this == LIKE_MATCHES || this == LIKE_SUFFIX;
    }

    /**
     * Returns the operators that require an index or filtering for the specified column kind
     * @param columnKind the column kind
     * @return the operators that require an index or filtering for the specified column kind
     */
    public static List<Operator> operatorsRequiringFilteringOrIndexingFor(ColumnMetadata.Kind columnKind)
    {
        return Arrays.stream(values())
                     .filter(o -> o.isSupportedByReadPath() && !o.isLikeVariant() && o.requiresFilteringOrIndexingFor(columnKind))
                     .collect(Collectors.toList());
    }

    /**
     * Builds the CQL String representing the operation between the 2 specified operands.
     *
     * @param leftOperand the left operand
     * @param rightOperand the right operand
     * @return the CQL String representing the operation between the 2 specified operands.
     */
    public String buildCQLString(ColumnsExpression leftOperand, Terms rightOperand)
    {
        return buildCQLString(leftOperand.toCQLString(), rightOperand, Terms::asList);
    }

    /**
     * Builds the CQL String representing the operation between the 2 specified operands.
     *
     * @param leftOperand the left operand
     * @param rightOperand the right operand
     * @return the CQL String representing the operation between the 2 specified operands.
     */
    public String buildCQLString(ColumnsExpression.Raw leftOperand, Terms.Raw rightOperand)
    {
        return buildCQLString(leftOperand.toCQLString(), rightOperand, Terms.Raw::asList);
    }

    private <T> String buildCQLString(String leftOperand, T rightOperand, Function<T, List<?>> asList)
    {
        if (isTernary())
        {
            List<?> terms = asList.apply(rightOperand);
            return String.format("%s %s %s AND %s", leftOperand, this, terms.get(0), terms.get(1));
        }
        return String.format("%s %s %s", leftOperand, this, rightOperand);
    }

    public long sizeAsUnsignedVInt()
    {
        return sizeofUnsignedVInt(b);
    }
}
