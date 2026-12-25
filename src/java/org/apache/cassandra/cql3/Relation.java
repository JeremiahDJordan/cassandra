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

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.cql3.restrictions.LikeRestriction;
import org.apache.cassandra.cql3.restrictions.SimpleRestriction;
import org.apache.cassandra.cql3.restrictions.SingleRestriction;
import org.apache.cassandra.cql3.terms.Term;
import org.apache.cassandra.cql3.terms.Terms;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.sai.analyzer.AnalyzerEqOperatorSupport;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientWarn;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * The parsed version of a {@code SimpleRestriction} as outputed by the CQL parser.
 * {@code Relation.prepare} will be called upon schema binding to create a {@code SimpleRestriction}.
 */
public final class Relation
{
    public static final String FROZEN_MAP_ENTRY_PREDICATES_NOT_SUPPORTED = "Map-entry predicates on frozen map column %s are not supported";

    public static final String ANALYZER_MATCHES_ON_CLUSTERING_ERROR =
    "Cannot restrict column '%s' by analyzer match (:) because it is a clustering column. Equals (=) can be used " +
    "instead of match, but it will produce incomplete results due to clustering column post filtering.";

    /**
     * The raw columns'expression.
     */
    private final ColumnsExpression.Raw rawExpressions;

    /**
     * The relation operator
     */
    private final Operator operator;

    /**
     * The raw terms.
     */
    private final Terms.Raw rawTerms;

    /**
     * The comparison of the distance of a {@code GEO_DISTANCE} relation, {@code null} for other relations.
     */
    @Nullable
    private final Operator distanceOperator;

    private Relation(ColumnsExpression.Raw rawExpressions, Operator operator, Terms.Raw rawTerms)
    {
        this(rawExpressions, operator, rawTerms, null);
    }

    private Relation(ColumnsExpression.Raw rawExpressions, Operator operator, Terms.Raw rawTerms, @Nullable Operator distanceOperator)
    {
        this.rawExpressions = rawExpressions;
        this.operator = operator;
        this.rawTerms = rawTerms;
        this.distanceOperator = distanceOperator;
    }

    public Operator operator()
    {
        return operator;
    }

    /**
     * Creates a relation for a single column (e.g. {@code columnA = ?} ).
     *
     * @param identifier the column identifier to which the relation applies
     * @param operator the relation operator
     * @param rawTerm the term to which the column values must be compared
     * @return a relation for a single column.
     */
    public static Relation singleColumn(ColumnIdentifier identifier, Operator operator, Term.Raw rawTerm)
    {
        assert operator.kind() == Operator.Kind.BINARY;
        return new Relation(ColumnsExpression.Raw.singleColumn(identifier), operator, Terms.Raw.of(rawTerm));
    }

    /**
     * Creates a relation for a single column (e.g. {@code columnA IN ?} ).
     *
     * @param identifier the column identifier to which the relation applies
     * @param operator the relation operator
     * @param rawTerms the terms to which the column values must be compared
     * @return a relation for a single column.
     */
    public static Relation singleColumn(ColumnIdentifier identifier, Operator operator, Terms.Raw rawTerms)
    {
        assert operator.kind() != Operator.Kind.BINARY;
        return new Relation(ColumnsExpression.Raw.singleColumn(identifier), operator, rawTerms);
    }

    /**
     * Creates a {@code LIKE} relation (e.g. {@code columnA LIKE ?}).
     *
     * @param identifier the column identifier to which the relation applies
     * @param pattern the LIKE pattern
     * @param escape the escape character of the pattern, {@code null} if there is no {@code ESCAPE} clause
     * @return a {@code LIKE} relation
     */
    public static Relation like(ColumnIdentifier identifier, Term.Raw pattern, @Nullable Term.Raw escape)
    {
        Terms.Raw rawTerms = escape == null ? Terms.Raw.of(pattern) : Terms.Raw.of(List.of(pattern, escape));
        return new Relation(ColumnsExpression.Raw.singleColumn(identifier), Operator.LIKE, rawTerms);
    }

    /**
     * Creates a relation on the distance between the values of a {@code vector<float, 2>} column and a point (e.g.
     * {@code GEO_DISTANCE(columnA, ?) < ?}).
     *
     * @param identifier the vector column identifier
     * @param point the point
     * @param distanceOperator the comparison of the distance, {@link Operator#LT} or {@link Operator#LTE}
     * @param distance the distance
     * @return a {@code GEO_DISTANCE} relation
     */
    public static Relation geoDistance(ColumnIdentifier identifier, Term.Raw point, Operator distanceOperator, Term.Raw distance)
    {
        if (distanceOperator != Operator.LT && distanceOperator != Operator.LTE)
            throw invalidRequest("%s cannot be used with the GEO_DISTANCE function", distanceOperator);
        return new Relation(ColumnsExpression.Raw.singleColumn(identifier), Operator.BOUNDED_ANN, Terms.Raw.of(List.of(point, distance)), distanceOperator);
    }

    /**
     * Creates a relation for a map element (e.g. {@code columnA[?] = ?}).
     *
     * @param identifier the map column identifier
     * @param rawKey the map element key (we do not support list elements in relations yet)
     * @param operator the relation operator
     * @param rawTerm the term to which the map element must be compared
     * @return a relation for a map element.
     */
    @VisibleForTesting
    static Relation mapElement(ColumnIdentifier identifier, Term.Raw rawKey, Operator operator, Term.Raw rawTerm)
    {
        assert operator.kind() == Operator.Kind.BINARY;
        return new Relation(ColumnsExpression.Raw.collectionElement(identifier, rawKey), operator, Terms.Raw.of(rawTerm));
    }

    /**
     * Creates a relation for multiple columns (e.g. {@code (columnA, columnB) = (?, ?)}).
     *
     * @param identifiers the columns identifiers
     * @param operator the relation operator
     * @param rawTerm the term (tuple) to which the multiple columns must be compared
     * @return a relation for multiple columns.
     */
    public static Relation multiColumn(List<ColumnIdentifier> identifiers, Operator operator, Term.Raw rawTerm)
    {
        assert operator.kind() == Operator.Kind.BINARY;
        return new Relation(ColumnsExpression.Raw.multiColumn(identifiers), operator, Terms.Raw.of(rawTerm));
    }

    /**
     * Creates a relation for multiple columns (e.g. {@code (columnA, columnB) = (?, ?)}).
     *
     * @param identifiers the columns identifiers
     * @param operator the relation operator
     * @param rawTerms the terms (tuples) to which the multiple columns must be compared
     * @return a relation for multiple columns.
     */
    public static Relation multiColumn(List<ColumnIdentifier> identifiers, Operator operator, Terms.Raw rawTerms)
    {
        assert operator.kind() != Operator.Kind.BINARY;
        return new Relation(ColumnsExpression.Raw.multiColumn(identifiers), operator, rawTerms);
    }

    /**
     * Creates a relation for token expression (e.g. {@code token(columnA, columnB) = ?} ).
     *
     * @param identifiers the column identifiers for the partition columns
     * @param operator the relation operator
     * @param rawTerm the terms to which the token value must be compared
     * @return a relation for a token expression.
     */
    public static Relation token(List<ColumnIdentifier> identifiers, Operator operator, Term.Raw rawTerm)
    {
        assert operator.kind() == Operator.Kind.BINARY;
        return new Relation(ColumnsExpression.Raw.token(identifiers), operator, Terms.Raw.of(rawTerm));
    }

    /**
     * Creates a relation for token expression (e.g. {@code token(columnA, columnB) = ?} ).
     *
     * @param identifiers the column identifiers for the partition columns
     * @param operator the relation operator
     * @param rawTerms the terms to which the token value must be compared
     * @return a relation for a token expression.
     */
    public static Relation token(List<ColumnIdentifier> identifiers, Operator operator, Terms.Raw rawTerms)
    {
        assert operator.kind() == Operator.Kind.TERNARY;
        return new Relation(ColumnsExpression.Raw.token(identifiers), operator, rawTerms);
    }

    /**
     * Checks if this relation is a token relation (e.g. <pre>token(a) = token(1)</pre>).
     *
     * @return <code>true</code> if this relation is a token relation, <code>false</code> otherwise.
     */
    public boolean onToken()
    {
        return rawExpressions.kind() == ColumnsExpression.Kind.TOKEN;
    }

    /**
     * Checks if this relation is on an element of a collection (e.g. {@code m[k] = v}).
     */
    public boolean onElement()
    {
        return rawExpressions.kind() == ColumnsExpression.Kind.ELEMENT;
    }

    /**
     * Checks if the operator of this relation is a <code>CONTAINS</code>.
     * @return <code>true</code>  if the operator of this relation is a <code>CONTAINS</code>, <code>false</code>
     * otherwise.
     */
    public final boolean isContains()
    {
        return operator == Operator.CONTAINS;
    }

    /**
     * Checks if the operator of this relation is a <code>CONTAINS_KEY</code>.
     * @return <code>true</code>  if the operator of this relation is a <code>CONTAINS_KEY</code>, <code>false</code>
     * otherwise.
     */
    public final boolean isContainsKey()
    {
        return operator == Operator.CONTAINS_KEY;
    }

    /**
     * Checks if the operator of this relation is a <code>NOT_CONTAINS</code>.
     * @return <code>true</code>  if the operator of this relation is a <code>NOT_CONTAINS</code>, <code>false</code>
     * otherwise.
     */
    public final boolean isNotContains()
    {
        return operator == Operator.NOT_CONTAINS;
    }

    /**
     * Checks if the operator of this relation is a <code>NOT_CONTAINS_KEY</code>.
     * @return <code>true</code>  if the operator of this relation is a <code>NOT_CONTAINS_KEY</code>, <code>false</code>
     * otherwise.
     */
    public final boolean isNotContainsKey()
    {
        return operator == Operator.NOT_CONTAINS_KEY;
    }

    /**
     * Checks if the operator of this relation is a <code>IN</code>.
     * @return <code>true</code>  if the operator of this relation is a <code>IN</code>, <code>false</code>
     * otherwise.
     */
    public final boolean isIN()
    {
        return operator == Operator.IN;
    }

    /**
     * Checks if the operator of this relation is a <code>EQ</code>.
     * @return <code>true</code>  if the operator of this relation is a <code>EQ</code>, <code>false</code>
     * otherwise.
     */
    public final boolean isEQ()
    {
        return operator == Operator.EQ;
    }

    /**
     * Checks if the operator of this relation is a <code>NEQ</code>.
     * @return <code>true</code>  if the operator of this relation is a <code>NEQ</code>, <code>false</code>
     * otherwise.
     */
    public final boolean isNEQ()
    {
        return operator == Operator.NEQ;
    }

    public final boolean isLIKE()
    {
        return operator == Operator.LIKE_PREFIX
                || operator == Operator.LIKE_SUFFIX
                || operator == Operator.LIKE_CONTAINS
                || operator == Operator.LIKE_MATCHES
                || operator == Operator.LIKE;
    }

    public final boolean isNotLIKE()
    {
        return operator == Operator.NOT_LIKE_PREFIX
               || operator == Operator.NOT_LIKE_SUFFIX
               || operator == Operator.NOT_LIKE_CONTAINS
               || operator == Operator.NOT_LIKE_MATCHES
               || operator == Operator.NOT_LIKE;
    }

    /**
     * Checks if the operator of this relation is a <code>Slice</code> (GT, GTE, LTE, LT).
     *
     * @return <code>true</code> if the operator of this relation is a <code>Slice</code>, <code>false</code> otherwise.
     */
    public final boolean isSlice()
    {
        return operator == Operator.GT
                || operator == Operator.GTE
                || operator == Operator.LTE
                || operator == Operator.LT;
    }

    /**
     * Converts this <code>Relation</code> into a <code>Restriction</code>.
     *
     * @param table the table metadata
     * @param boundNames the variables specification where to collect the bind variables
     * @return the <code>Restriction</code> corresponding to this <code>Relation</code>
     * @throws InvalidRequestException if this <code>Relation</code> is not valid
     */
    public SingleRestriction toRestriction(TableMetadata table, VariableSpecifications boundNames, Object owner, boolean allowFiltering)
    {
        return toRestriction(table, boundNames, owner, allowFiltering, IndexRegistry.obtain(table), IndexHints.NONE);
    }

    /**
     * Converts this <code>Relation</code> into a <code>Restriction</code>. An equality on a column with an analyzed
     * index that treats equality as an analyzer match becomes an analyzer match.
     *
     * @param table the table metadata
     * @param boundNames the variables specification where to collect the bind variables
     * @param indexRegistry the indexes the statement can use, or {@code null} if it uses none, as a view's filter
     * @param indexHints the user-provided index hints, which select the index of an equality
     * @return the <code>Restriction</code> corresponding to this <code>Relation</code>
     * @throws InvalidRequestException if this <code>Relation</code> is not valid
     */
    public SingleRestriction toRestriction(TableMetadata table,
                                           VariableSpecifications boundNames,
                                           Object owner,
                                           boolean allowFiltering,
                                           @Nullable IndexRegistry indexRegistry,
                                           IndexHints indexHints)
    {
        ColumnsExpression columnsExpression = rawExpressions.prepare(table);

        if (operator == Operator.BOUNDED_ANN)
            return toGeoDistanceRestriction(table, columnsExpression, boundNames, owner);

        if ((operator == Operator.ANALYZER_MATCHES || operator.isLike()) && columnsExpression.isCollectionElementExpression())
            throw invalidRequest("%s can't be used with collections.", operator);

        if (operator == Operator.LIKE)
            return toLikeRestriction(table, columnsExpression, boundNames, owner, allowFiltering);

        if (operator == Operator.NEQ && columnsExpression.kind() == ColumnsExpression.Kind.TOKEN)
            throw invalidRequest("Unsupported '!=' relation: %s", this);

        // TODO support restrictions on list elements as we do in conditions, then we can probably move below validations
        //  to ElementExpression prepare/validateColumns
        if (columnsExpression.isCollectionElementExpression())
        {
            ColumnMetadata column = columnsExpression.firstColumn();
            AbstractType<?> baseType = column.type.unwrap();
            checkFalse(baseType instanceof ListType, "Indexes on list entries (%s[index] = value) are not supported.", column.name);
            checkTrue(baseType instanceof MapType, "Column %s cannot be used as a map", column.name);

            if (column.isClusteringColumn() && baseType.isCollection() && !column.type.isMultiCell())
                throw invalidRequest(FROZEN_MAP_ENTRY_PREDICATES_NOT_SUPPORTED, column.name);

            columnsExpression.collectMarkerSpecification(boundNames, owner);
        }

        operator.validateFor(columnsExpression);

        if (operator == Operator.ANALYZER_MATCHES && columnsExpression.firstColumn().isClusteringColumn())
            throw invalidRequest(ANALYZER_MATCHES_ON_CLUSTERING_ERROR, columnsExpression.firstColumn().name);

        ColumnSpecification receiver = columnsExpression.columnSpecification();
        if (!operator.appliesToColumnValues())
            receiver = ((CollectionType<?>) receiver.type.unwrap()).makeCollectionReceiver(receiver, operator.appliesToMapKeys());
        else if (receiver instanceof ColumnMetadata && operator != Operator.EQ && !operator.isIN())
            // Only EQ and IN bind markers identify a value the column must equal, so only those are safe
            // to report as partition-key bind indexes for token-aware routing (see getPartitionKeyBindVariableIndexes).
            // Every other operator (slices, NOT_IN, NEQ, LIKE, ...) binds a value that is excluded, a range bound,
            // or a pattern - not a value identifying the restricted column - so we must not let VariableSpecifications
            // treat it as one by handing it the real ColumnMetadata.
            receiver = new ColumnSpecification(receiver.ksName, receiver.cfName, receiver.name, receiver.type);

        Terms terms = rawTerms.prepare(table.keyspace, receiver);
        terms.collectMarkerSpecification(boundNames, owner);

        boolean singleColumn = columnsExpression.kind() == ColumnsExpression.Kind.SINGLE_COLUMN;

        // An IN restriction with only one element is the same as an EQ restriction
        if (operator.isIN() && terms.containsSingleTerm())
        {
            Operator eqOperator = singleColumn ? equalityOperator(indexRegistry, columnsExpression.firstColumn(), indexHints) : Operator.EQ;
            return new SimpleRestriction(columnsExpression, eqOperator, terms, allowFiltering);
        }

        if (operator == Operator.EQ && singleColumn)
            return new SimpleRestriction(columnsExpression, equalityOperator(indexRegistry, columnsExpression.firstColumn(), indexHints), terms, allowFiltering);

        // IN is a disjunction of EQs, served by the indexes as EQ is
        if (operator.isIN() && singleColumn && equalityOperator(indexRegistry, columnsExpression.firstColumn(), indexHints) == Operator.ANALYZER_MATCHES)
            return SimpleRestriction.analyzerMatchesIn(columnsExpression, terms, allowFiltering);

        return new SimpleRestriction(columnsExpression, operator, terms, allowFiltering);
    }

    /**
     * The operator of an equality on the given column: {@link Operator#ANALYZER_MATCHES} if an analyzed index
     * configured to match on equality serves it, {@link Operator#EQ} otherwise, and if the statement uses no index.
     */
    private static Operator equalityOperator(@Nullable IndexRegistry indexRegistry, ColumnMetadata column, IndexHints indexHints)
    {
        // The primary key always has ambiguous EQ behavior and we have to defer to later logic to decide
        // whether the EQ is analayzed or not. This is a legacy behavior that "does the right thing" when
        // there is a fully restricted partition key or not.
        if (column.isPrimaryKeyColumn() || indexRegistry == null)
            return Operator.EQ;

        IndexRegistry.EqBehaviorIndexes ebi = indexRegistry.getEqBehavior(column, indexHints);
        if (ebi.behavior == IndexRegistry.EqBehavior.EQ)
            return Operator.EQ;

        // the index is configured to transform EQ into MATCH for backwards compatibility
        if (ebi.behavior == IndexRegistry.EqBehavior.MATCH)
        {
            ClientWarn.instance.warn(String.format(AnalyzerEqOperatorSupport.EQ_RESTRICTION_ON_ANALYZED_WARNING,
                                                   column.toString(),
                                                   Index.joinNames(ebi.matchIndexes)),
                                     column);
            return Operator.ANALYZER_MATCHES;
        }

        // multiple indexes support EQ, this is unsupported
        assert ebi.behavior == IndexRegistry.EqBehavior.AMBIGUOUS;
        throw invalidRequest(AnalyzerEqOperatorSupport.EQ_AMBIGUOUS_ERROR,
                             column.toString(),
                             Index.joinNames(ebi.matchIndexes),
                             Index.joinNames(ebi.eqIndexes),
                             ebi.matchIndexes.iterator().next().getIndexMetadata().name);
    }

    private SingleRestriction toLikeRestriction(TableMetadata table,
                                                ColumnsExpression columnsExpression,
                                                VariableSpecifications boundNames,
                                                Object owner,
                                                boolean allowFiltering)
    {
        operator.validateFor(columnsExpression);

        ColumnMetadata column = columnsExpression.firstColumn();
        List<? extends Term.Raw> raws = rawTerms.asList();
        List<Term> terms = new ArrayList<>(raws.size());
        terms.add(raws.get(0).prepare(table.keyspace, new ColumnSpecification(column.ksName, column.cfName, column.name, column.type)));
        if (raws.size() > 1)
            terms.add(raws.get(1).prepare(table.keyspace, LikeRestriction.escapeReceiver(column)));

        Terms preparedTerms = Terms.of(terms);
        preparedTerms.collectMarkerSpecification(boundNames, owner);
        return new SimpleRestriction(columnsExpression, operator, preparedTerms, allowFiltering);
    }

    private SingleRestriction toGeoDistanceRestriction(TableMetadata table,
                                                       ColumnsExpression columnsExpression,
                                                       VariableSpecifications boundNames,
                                                       Object owner)
    {
        ColumnMetadata column = columnsExpression.firstColumn();
        if (!(column.type instanceof VectorType) || ((VectorType<?>) column.type).dimension != 2)
            throw invalidRequest("GEO_DISTANCE is only supported against vector<float, 2> columns");

        List<? extends Term.Raw> raws = rawTerms.asList();
        ColumnSpecification radius = new ColumnSpecification(column.ksName, column.cfName, new ColumnIdentifier("radius", true), FloatType.instance);
        Terms pointAndDistance = Terms.of(List.of(raws.get(0).prepare(table.keyspace, column),
                                                  raws.get(1).prepare(table.keyspace, radius)));
        pointAndDistance.collectMarkerSpecification(boundNames, owner);
        return SimpleRestriction.geoDistance(columnsExpression, pointAndDistance, distanceOperator);
    }

    public ColumnIdentifier column()
    {
        return rawExpressions.identifiers().get(0);
    }

    @VisibleForTesting
    public Terms.Raw rawTerms()
    {
        return rawTerms;
    }

    /**
     * Renames an identifier in this Relation, if applicable.
     * @param from the old identifier
     * @param to the new identifier
     * @return this object, if the old identifier is not in the set of entities that this relation covers; otherwise
     *         a new Relation with "from" replaced by "to" is returned.
     */
    public Relation renameIdentifier(ColumnIdentifier from, ColumnIdentifier to)
    {
        return new Relation(rawExpressions.renameIdentifier(from, to), operator, rawTerms, distanceOperator);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;

        if (o == null || getClass() != o.getClass())
            return false;

        Relation relation = (Relation) o;
        return Objects.equals(rawExpressions, relation.rawExpressions)
            && operator == relation.operator
            && Objects.equals(rawTerms, relation.rawTerms)
            && distanceOperator == relation.distanceOperator;
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(rawExpressions, operator, rawTerms, distanceOperator);
    }

    /**
     * Returns a CQL representation of this relation.
     *
     * @return a CQL representation of this relation
     */
    public String toCQLString()
    {
        if (operator == Operator.BOUNDED_ANN)
        {
            List<? extends Term.Raw> pointAndDistance = rawTerms.asList();
            return String.format("GEO_DISTANCE(%s, %s) %s %s",
                                 rawExpressions.toCQLString(),
                                 pointAndDistance.get(0).getText(),
                                 distanceOperator,
                                 pointAndDistance.get(1).getText());
        }

        if (operator == Operator.LIKE)
        {
            List<? extends Term.Raw> patternAndEscape = rawTerms.asList();
            String like = String.format("%s LIKE %s", rawExpressions.toCQLString(), patternAndEscape.get(0).getText());
            return patternAndEscape.size() == 1 ? like : like + " ESCAPE " + patternAndEscape.get(1).getText();
        }

        return operator.buildCQLString(rawExpressions, rawTerms);
    }

    @Override
    public String toString()
    {
        return toCQLString();
    }
}
