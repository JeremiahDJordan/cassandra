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
import java.util.Iterator;
import java.util.List;

import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.serializers.ListSerializer;

import org.apache.cassandra.db.marshal.*;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.lucene.util.automaton.CompiledAutomaton;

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
            return type.compareForCQL(leftOperand, rightOperand) == 0;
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
            return type.compareForCQL(leftOperand, rightOperand) < 0;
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
            return type.compareForCQL(leftOperand, rightOperand) <= 0;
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
            return type.compareForCQL(leftOperand, rightOperand) >= 0;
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
            return type.compareForCQL(leftOperand, rightOperand) > 0;
        }
    },
    IN(7)
    {
        @Override
        public String toString()
        {
            return "IN";
        }

        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            ListSerializer<?> serializer = ListType.getInstance(type.freeze(), false).getSerializer();
            return serializer.anyMatch(rightOperand, r -> type.compareForCQL(leftOperand, r) == 0);
        }
    },
    CONTAINS(5)
    {
        @Override
        public String toString()
        {
            return "CONTAINS";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            CollectionType<?> collectionType = (CollectionType<?>) type.unwrap();
            return collectionType.contains(leftOperand, rightOperand);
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
            MapType<?, ?> mapType = (MapType<?, ?>) type.unwrap();
            return mapType.containsKey(leftOperand, rightOperand);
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
            return type.compareForCQL(leftOperand, rightOperand) != 0;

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
            return leftOperand != null;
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
            return ByteBufferUtil.startsWith(leftOperand, rightOperand);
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
            return ByteBufferUtil.endsWith(leftOperand, rightOperand);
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
            return ByteBufferUtil.contains(leftOperand, rightOperand);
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
            return LikePatterns.accepts(LikePatterns.forPatternOperator(this, rightOperand, null), leftOperand);
        }
    },
    LIKE(14)
    {
        @Override
        public String toString()
        {
            return "LIKE";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException();
        }
    },
    ANN(15)
    {
        @Override
        public String toString()
        {
            return "ANN";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException();
        }
    },
    NOT_IN(16)
    {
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
    },
    NOT_LIKE_PREFIX(19)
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
    NOT_LIKE_SUFFIX(20)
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
    NOT_LIKE_CONTAINS(21)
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
    NOT_LIKE_MATCHES(22)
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
    NOT_LIKE(23)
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
    IS_NULL(105)
    {
        @Override
        public String toString()
        {
            return "IS";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return leftOperand == null;
        }
    },
    NOT_ANALYZER_MATCHES(106)
    {
        @Override
        public String toString()
        {
            return "NOT :";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException("NOT (column : term) requires an analyzed index");
        }

        @Override
        public boolean isSatisfiedByAnalyzed(AbstractType<?> type, List<ByteBuffer> leftTokens, List<ByteBuffer> rightTokens)
        {
            return !ANALYZER_MATCHES.isSatisfiedByAnalyzed(type, leftTokens, rightTokens);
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
    },
    TOKEN_LIKE(107, LIKE_MATCHES),
    NORMALIZED_LT(108, LT),
    NORMALIZED_LTE(109, LTE),
    NORMALIZED_GT(110, GT),
    NORMALIZED_GTE(111, GTE),
    NORMALIZED_ASC(112, ORDER_BY_ASC),
    NORMALIZED_DESC(113, ORDER_BY_DESC),
    /**
     * A function of a place, such as GEO_WITHIN.
     */
    GEO(114)
    {
        @Override
        public String toString()
        {
            return "GEO";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException();
        }
    },

    /**
     * An ORDER BY of the distance to a place.
     */
    GEO_ORDER(115)
    {
        @Override
        public String toString()
        {
            return "GEO_DISTANCE";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException();
        }
    },

    // Whether an element of a collection, or a key of a map, matches a LIKE pattern, in the internal form of
    // LikePatterns#ESCAPE once the restriction is bound, or is in a range
    CONTAINS_LIKE(116, CONTAINS, LIKE_MATCHES),
    CONTAINS_KEY_LIKE(117, CONTAINS_KEY, LIKE_MATCHES),
    CONTAINS_LT(118, CONTAINS, LT),
    CONTAINS_LTE(119, CONTAINS, LTE),
    CONTAINS_GT(120, CONTAINS, GT),
    CONTAINS_GTE(121, CONTAINS, GTE),
    CONTAINS_KEY_LT(122, CONTAINS_KEY, LT),
    CONTAINS_KEY_LTE(123, CONTAINS_KEY, LTE),
    CONTAINS_KEY_GT(124, CONTAINS_KEY, GT),
    CONTAINS_KEY_GTE(125, CONTAINS_KEY, GTE),

    REGEX(126)
    {
        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return LikePatterns.accepts(LikePatterns.forPatternOperator(this, rightOperand, null), leftOperand);
        }
    },
    FUZZY(127)
    {
        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return LikePatterns.accepts(LikePatterns.forPatternOperator(this, rightOperand, null), leftOperand);
        }

        @Override
        public boolean isSatisfiedByAnalyzed(AbstractType<?> type, List<ByteBuffer> leftTokens, List<ByteBuffer> rightTokens)
        {
            if (rightTokens.isEmpty())
                return false;

            CompiledAutomaton automaton = LikePatterns.forPatternOperator(this, rightTokens.get(0), null);
            for (ByteBuffer token : leftTokens)
            {
                if (LikePatterns.accepts(automaton, token))
                    return true;
            }
            return false;
        }
    },
    NOT_TOKEN_LIKE(128)
    {
        @Override
        public String toString()
        {
            return "NOT TOKEN_LIKE";
        }

        @Override
        public boolean isSatisfiedByAnalyzed(AbstractType<?> type, List<ByteBuffer> leftTokens, List<ByteBuffer> rightTokens)
        {
            return !TOKEN_LIKE.isSatisfiedByAnalyzed(type, leftTokens, rightTokens);
        }
    },
    NOT_REGEX(129)
    {
        @Override
        public String toString()
        {
            return "NOT REGEX";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return !REGEX.isSatisfiedBy(type, leftOperand, rightOperand);
        }
    },
    NOT_FUZZY(130)
    {
        @Override
        public String toString()
        {
            return "NOT FUZZY";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            return !FUZZY.isSatisfiedBy(type, leftOperand, rightOperand);
        }

        @Override
        public boolean isSatisfiedByAnalyzed(AbstractType<?> type, List<ByteBuffer> leftTokens, List<ByteBuffer> rightTokens)
        {
            return !FUZZY.isSatisfiedByAnalyzed(type, leftTokens, rightTokens);
        }
    },

    /**
     * The negation of a function of a place.
     */
    NOT_GEO(131)
    {
        @Override
        public String toString()
        {
            return "NOT GEO";
        }

        @Override
        public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
        {
            throw new UnsupportedOperationException();
        }
    },
    TOKEN_REGEX(132, REGEX),
    TOKEN_FUZZY(133, FUZZY),
    NOT_TOKEN_REGEX(134)
    {
        @Override
        public String toString()
        {
            return "NOT TOKEN_REGEX";
        }

        @Override
        public boolean isSatisfiedByAnalyzed(AbstractType<?> type, List<ByteBuffer> leftTokens, List<ByteBuffer> rightTokens)
        {
            return !TOKEN_REGEX.isSatisfiedByAnalyzed(type, leftTokens, rightTokens);
        }
    },
    NOT_TOKEN_FUZZY(135)
    {
        @Override
        public String toString()
        {
            return "NOT TOKEN_FUZZY";
        }

        @Override
        public boolean isSatisfiedByAnalyzed(AbstractType<?> type, List<ByteBuffer> leftTokens, List<ByteBuffer> rightTokens)
        {
            return !TOKEN_FUZZY.isSatisfiedByAnalyzed(type, leftTokens, rightTokens);
        }
    };

    /**
     * The binary representation of this <code>Enum</code> value.
     */
    private final int b;
    private final Operator termOperator;

    // CONTAINS or CONTAINS_KEY, and the operator applied to each element or key, null for the other operators
    private final Operator containsOperator;
    private final Operator elementOperator;

    /**
     * Creates a new <code>Operator</code> with the specified binary representation.
     * @param b the binary representation of this <code>Enum</code> value
     */
    Operator(int b)
    {
        this(b, null, null, null);
    }

    Operator(int b, Operator termOperator)
    {
        this(b, termOperator, null, null);
    }

    Operator(int b, Operator containsOperator, Operator elementOperator)
    {
        this(b, null, containsOperator, elementOperator);
    }

    Operator(int b, Operator termOperator, Operator containsOperator, Operator elementOperator)
    {
        this.b = b;
        this.termOperator = termOperator;
        this.containsOperator = containsOperator;
        this.elementOperator = elementOperator;
    }

    /** The operator applied to index terms after normalization. */
    public Operator termOperator()
    {
        return termOperator == null ? this : termOperator;
    }

    public boolean isTokenPattern()
    {
        return this == TOKEN_LIKE || this == TOKEN_REGEX || this == TOKEN_FUZZY;
    }

    public boolean isNormalized()
    {
        return termOperator != null && !isTokenPattern();
    }

    public Operator normalizedSlice()
    {
        switch (this)
        {
            case LT: return NORMALIZED_LT;
            case LTE: return NORMALIZED_LTE;
            case GT: return NORMALIZED_GT;
            case GTE: return NORMALIZED_GTE;
            default: throw new IllegalArgumentException("Expected a slice, got " + this);
        }
    }

    /**
     * Returns the operator that this one negates if it is the negation of a pattern or of a function of a place, or this one otherwise.
     */
    public Operator withoutNegation()
    {
        switch (this)
        {
            case NOT_LIKE: return LIKE;
            case NOT_LIKE_PREFIX: return LIKE_PREFIX;
            case NOT_LIKE_SUFFIX: return LIKE_SUFFIX;
            case NOT_LIKE_CONTAINS: return LIKE_CONTAINS;
            case NOT_LIKE_MATCHES: return LIKE_MATCHES;
            case NOT_TOKEN_LIKE: return TOKEN_LIKE;
            case NOT_TOKEN_REGEX: return TOKEN_REGEX;
            case NOT_TOKEN_FUZZY: return TOKEN_FUZZY;
            case NOT_REGEX: return REGEX;
            case NOT_FUZZY: return FUZZY;
            case NOT_GEO: return GEO;
            default: return this;
        }
    }

    /**
     * Returns the negation of this pattern operator.
     */
    public Operator negatedPattern()
    {
        switch (this)
        {
            case LIKE: return NOT_LIKE;
            case LIKE_PREFIX: return NOT_LIKE_PREFIX;
            case LIKE_SUFFIX: return NOT_LIKE_SUFFIX;
            case LIKE_CONTAINS: return NOT_LIKE_CONTAINS;
            case LIKE_MATCHES: return NOT_LIKE_MATCHES;
            case TOKEN_LIKE: return NOT_TOKEN_LIKE;
            case TOKEN_REGEX: return NOT_TOKEN_REGEX;
            case TOKEN_FUZZY: return NOT_TOKEN_FUZZY;
            case REGEX: return NOT_REGEX;
            case FUZZY: return NOT_FUZZY;
            default: throw new IllegalArgumentException("Expected a pattern operator, got " + this);
        }
    }

    /**
     * Whether this operator is the negation of {@code LIKE}, {@code TOKEN_LIKE}, {@code REGEX}, {@code TOKEN_REGEX},
     * {@code FUZZY}, {@code TOKEN_FUZZY} or a function of a place.
     */
    public boolean isNegatedPattern()
    {
        return withoutNegation() != this;
    }

    /**
     * Write the serialized version of this <code>Operator</code> to the specified output.
     *
     * @param output the output to write to
     * @throws IOException if an I/O problem occurs while writing to the specified output
     */
    public void writeTo(DataOutput output) throws IOException
    {
        output.writeInt(b);
    }

    public int getValue()
    {
        return b;
    }

    /**
     * Whether this operator only exists in DataStax's Cassandra, so that only nodes on a DataStax messaging version
     * ({@code MessagingService.VERSION_DS_10} or later) can deserialize it. Apache Cassandra 5.0 nodes only know
     * the operators up to {@link #ANN}, and fail to deserialize a read command carrying any other one.
     *
     * @return {@code true} if this operator can't be sent to nodes on a messaging version below DS 10
     */
    public boolean isDataStaxOnly()
    {
        return b > ANN.b;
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
          int b = input.readInt();
          for (Operator operator : values())
              if (operator.b == b)
                  return operator;

          throw new IOException(String.format("Cannot resolve Relation.Type from binary representation: %s", b));
    }

    /**
     * Whether 2 values satisfy this operator (given the type they should be compared with).
     *
     * @param type the type of the values to compare.
     * @param leftOperand the left operand of the comparison.
     * @param rightOperand the right operand of the comparison.
     */
    public boolean isSatisfiedBy(AbstractType<?> type, ByteBuffer leftOperand, ByteBuffer rightOperand)
    {
        if (!isContainsElement())
            throw new UnsupportedOperationException(this + " requires an index with an analyzer");

        CollectionType<?> collectionType = (CollectionType<?>) type.unwrap();
        AbstractType<?> elementType = isContainsKeyElement() || collectionType.kind == CollectionType.Kind.SET
                                      ? collectionType.nameComparator()
                                      : collectionType.valueComparator();
        Iterator<ByteBuffer> elements = TypeUtil.frozenCollectionIterator(collectionType, leftOperand,
                                                                          isContainsKeyElement() ? IndexTarget.Type.KEYS
                                                                                                 : IndexTarget.Type.VALUES);
        while (elements.hasNext())
        {
            if (elementOperator.isSatisfiedBy(elementType, elements.next(), rightOperand))
                return true;
        }
        return false;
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
        if (this == TOKEN_REGEX || this == TOKEN_FUZZY)
        {
            if (rightTokens.isEmpty())
                return false;

            CompiledAutomaton automaton = LikePatterns.forPatternOperator(this, rightTokens.get(0), null);
            for (ByteBuffer token : leftTokens)
                if (LikePatterns.accepts(automaton, token))
                    return true;
            return false;
        }
        if (termOperator != null && !isOrderBy())
        {
            for (ByteBuffer term : leftTokens)
                if (termOperator.isSatisfiedBy(type, term, rightTokens.get(0)))
                    return true;
            return false;
        }
        throw new UnsupportedOperationException(this + " operation does not support analyzers");
    }

    public int serializedSize()
    {
        return 4;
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
     * Checks if this operator is a slice operator.
     * @return {@code true} if this operator is a slice operator, {@code false} otherwise.
     */
    public boolean isSlice()
    {
        return this == LT || this == LTE || this == GT || this == GTE;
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

    public boolean prefersUnanalyzedIndex()
    {
        return isAnyContains() || withoutNegation() == FUZZY;
    }

    /**
     * Checks if this operator applies {@link #elementOperator()} to the elements of a collection, or the keys of a map:
     * {@code CONTAINS [KEY] LIKE} and {@code CONTAINS [KEY]} with {@code <}, {@code <=}, {@code >} or {@code >=}. Such
     * a condition holds if one of them satisfies it, so two conditions on a collection can hold for different ones.
     */
    public boolean isContainsElement()
    {
        return elementOperator != null;
    }

    /**
     * Checks if this operator is a {@link #isContainsElement()} on the keys of a map.
     */
    public boolean isContainsKeyElement()
    {
        return containsOperator == CONTAINS_KEY;
    }

    /**
     * @return the operator that a {@link #isContainsElement()} applies to each element or key, {@code null} for others
     */
    public Operator elementOperator()
    {
        return elementOperator;
    }

    /**
     * Returns the {@code CONTAINS [KEY]} operator that applies the given one, {@link #LIKE} or a slice, to each element.
     */
    public static Operator containsElement(boolean isKey, Operator operator)
    {
        switch (operator)
        {
            case LIKE: return isKey ? CONTAINS_KEY_LIKE : CONTAINS_LIKE;
            case LT: return isKey ? CONTAINS_KEY_LT : CONTAINS_LT;
            case LTE: return isKey ? CONTAINS_KEY_LTE : CONTAINS_LTE;
            case GT: return isKey ? CONTAINS_KEY_GT : CONTAINS_GT;
            case GTE: return isKey ? CONTAINS_KEY_GTE : CONTAINS_GTE;
            default: throw new IllegalArgumentException("Not an operator on the elements of a collection: " + operator);
        }
    }

    /**
     * Checks if this operator is any of the variations of ORDER BY, such as ANN, BM25 and generic ORDER BY.
     *
     * @return {@code true} if this operator is any kind of ORDER BY, {@code false} otherwise.
     */
    public boolean isOrderBy()
    {
        return this == ANN || this == BM25 || this == GEO_ORDER || termOperator() == ORDER_BY_ASC || termOperator() == ORDER_BY_DESC;
    }

    @Override
    public String toString()
    {
        if (isContainsElement())
            return containsOperator + " " + (elementOperator.isLike() ? "LIKE" : elementOperator);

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
    public boolean isContains()
    {
        return this == CONTAINS || this == CONTAINS_KEY || this == NOT_CONTAINS || this == NOT_CONTAINS_KEY;
    }

    /**
     * Checks if this operator is CONTAINS KEY operator.
     * @return {@code true} if this operator is a CONTAINS operator, {@code false} otherwise.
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
        return isOrderBy() || isAnalyzerMatch() || withoutNegation().isTokenPattern() || isNormalized();
    }

    public boolean isNullPredicate()
    {
        return this == IS_NOT || this == IS_NULL;
    }

    /**
     * Whether a restriction with this operator selects rows without a value for its column.
     */
    public boolean selectsNulls()
    {
        return this == IS_NULL || this == NOT_ANALYZER_MATCHES || isNegatedPattern();
    }

    /**
     * Whether this operator is a match of the terms of an analyzed column, or the negation of one.
     */
    public boolean isAnalyzerMatch()
    {
        return this == ANALYZER_MATCHES || this == NOT_ANALYZER_MATCHES;
    }
}
