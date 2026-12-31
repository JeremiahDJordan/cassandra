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
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import javax.annotation.Nullable;

import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.StringType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.sai.analyzer.AnalyzerEqOperatorSupport;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.cql3.Term.Raw;
import org.apache.cassandra.cql3.restrictions.Restriction;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.cql3.statements.Bound;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.service.ClientWarn;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * Relations encapsulate the relationship between an entity of some kind, and
 * a value (term). For example, {@code <key> > "start" or "colname1" = "somevalue"}.
 *
 */
public final class SingleColumnRelation extends Relation
{
    static final String MAP_ENTRY_OPERATORS = "Only EQ, NEQ, SLICE and analyzer match (:) relations are supported on map entries";

    private final ColumnIdentifier entity;
    private final Term.Raw mapKey;
    private final Term.Raw value;
    private final List<Term.Raw> inValues;
    /** Optional LIKE escape character or FUZZY edit limit. */
    private final Term.Raw modifier;
    /**
     * Whether this is the lower bound of a BETWEEN. Not part of the equality, as the text of a view's WHERE clause
     * has the two bounds as {@code >=} and {@code <=}.
     */
    private final boolean betweenStart;

    private SingleColumnRelation(ColumnIdentifier entity, Term.Raw mapKey, Operator type, Term.Raw value, List<Term.Raw> inValues)
    {
        this(entity, mapKey, type, value, inValues, null, false);
    }

    private SingleColumnRelation(ColumnIdentifier entity, Term.Raw mapKey, Operator type, Term.Raw value,
                                 List<Term.Raw> inValues, Term.Raw modifier, boolean betweenStart)
    {
        this.entity = entity;
        this.mapKey = mapKey;
        this.relationType = type;
        this.value = value;
        this.inValues = inValues;
        this.modifier = modifier;
        this.betweenStart = betweenStart;

        if (type.isNullPredicate())
            assert value == Constants.NULL_LITERAL;
    }

    /**
     * Creates a new relation.
     *
     * @param entity the kind of relation this is; what the term is being compared to.
     * @param mapKey the key into the entity identifying the value the term is being compared to.
     * @param type the type that describes how this entity relates to the value.
     * @param value the value being compared.
     */
    public SingleColumnRelation(ColumnIdentifier entity, Term.Raw mapKey, Operator type, Term.Raw value)
    {
        this(entity, mapKey, type, value, null);
    }

    /**
     * Creates a new relation.
     *
     * @param entity the kind of relation this is; what the term is being compared to.
     * @param type the type that describes how this entity relates to the value.
     * @param value the value being compared.
     */
    public SingleColumnRelation(ColumnIdentifier entity, Operator type, Term.Raw value)
    {
        this(entity, null, type, value);
    }

    public Term.Raw getValue()
    {
        return value;
    }

    public List<? extends Term.Raw> getInValues()
    {
        return inValues;
    }

    public static SingleColumnRelation createInRelation(ColumnIdentifier entity, List<Term.Raw> inValues)
    {
        return new SingleColumnRelation(entity, null, Operator.IN, null, inValues);
    }

    /**
     * Creates a {@code LIKE} relation.
     *
     * @param entity the restricted column
     * @param pattern the LIKE pattern
     * @param escape the escape character of the pattern, {@code null} if there is no {@code ESCAPE} clause
     */
    public static SingleColumnRelation createLikeRelation(ColumnIdentifier entity, Term.Raw pattern, Term.Raw escape)
    {
        return new SingleColumnRelation(entity, null, Operator.LIKE, pattern, null, escape, false);
    }

    public static SingleColumnRelation createFuzzyRelation(ColumnIdentifier entity, Term.Raw term, Term.Raw edits)
    {
        return new SingleColumnRelation(entity, null, Operator.FUZZY, term, null, edits, false);
    }

    public static SingleColumnRelation createTokenFuzzyRelation(ColumnIdentifier entity, Term.Raw term, Term.Raw edits)
    {
        return new SingleColumnRelation(entity, null, Operator.TOKEN_FUZZY, term, null, edits, false);
    }

    /**
     * Returns the negation of this {@code LIKE}, {@code TOKEN_LIKE}, {@code REGEX}, {@code TOKEN_REGEX},
     * {@code FUZZY} or {@code TOKEN_FUZZY} relation.
     */
    public SingleColumnRelation negatedPattern()
    {
        return new SingleColumnRelation(entity, mapKey, relationType.negatedPattern(), value, inValues, modifier, betweenStart);
    }

    public static SingleColumnRelation createBetweenStart(ColumnIdentifier entity, Term.Raw low)
    {
        return new SingleColumnRelation(entity, null, Operator.GTE, low, null, null, true);
    }

    public boolean isBetweenStart()
    {
        return betweenStart;
    }

    public static SingleColumnRelation createTokenLikeRelation(ColumnIdentifier entity, Term.Raw pattern, Term.Raw escape)
    {
        return new SingleColumnRelation(entity, null, Operator.TOKEN_LIKE, pattern, null, escape, false);
    }

    /**
     * Creates a {@code CONTAINS [KEY] LIKE} relation.
     *
     * @param entity the restricted collection column
     * @param isKey whether the pattern applies to the keys of a map
     * @param pattern the LIKE pattern
     * @param escape the escape character of the pattern, {@code null} if there is no {@code ESCAPE} clause
     */
    public static SingleColumnRelation createContainsLikeRelation(ColumnIdentifier entity, boolean isKey, Term.Raw pattern, Term.Raw escape)
    {
        return new SingleColumnRelation(entity, null, Operator.containsElement(isKey, Operator.LIKE), pattern, null, escape, false);
    }

    public static SingleColumnRelation createNotInRelation(ColumnIdentifier entity, List<Term.Raw> inValues)
    {
        return new SingleColumnRelation(entity, null, Operator.NOT_IN, null, inValues);
    }

    public ColumnIdentifier getEntity()
    {
        return entity;
    }

    public Term.Raw getMapKey()
    {
        return mapKey;
    }

    @Override
    protected Term toTerm(List<? extends ColumnSpecification> receivers,
                          Raw raw,
                          String keyspace,
                          VariableSpecifications boundNames)
                          throws InvalidRequestException
    {
        assert receivers.size() == 1;

        Term term = raw.prepare(keyspace, receivers.get(0));
        term.collectMarkerSpecification(boundNames);
        return term;
    }

    public SingleColumnRelation withNonStrictOperator()
    {
        switch (relationType)
        {
            case GT: return new SingleColumnRelation(entity, Operator.GTE, value);
            case LT: return new SingleColumnRelation(entity, Operator.LTE, value);
            default: return this;
        }
    }

    public Relation renameIdentifier(ColumnIdentifier from, ColumnIdentifier to)
    {
        return entity.equals(from)
               ? new SingleColumnRelation(to, mapKey, operator(), value, inValues, modifier, betweenStart)
               : this;
    }

    @Override
    public String toCQLString()
    {
        String entityAsString = entity.toCQLString();
        if (mapKey != null)
            entityAsString = String.format("%s[%s]", entityAsString, mapKey);

        if (isIN() || relationType == Operator.NOT_IN)
            return String.format("%s %s %s", entityAsString, relationType, inValues == null ? value : Tuples.tupleToString(inValues));

        if (relationType.isNormalized())
            return String.format("NORMALIZED(%s) %s %s", entityAsString, relationType.termOperator(), value);

        if (relationType == Operator.NOT_ANALYZER_MATCHES)
            return String.format("NOT (%s : %s)", entityAsString, value);

        if (relationType.isNegatedPattern())
            return String.format("NOT (%s)", new SingleColumnRelation(entity, mapKey, relationType.withoutNegation(), value,
                                                                      inValues, modifier, betweenStart).toCQLString());

        if (modifier != null)
            return String.format(relationType == Operator.FUZZY || relationType == Operator.TOKEN_FUZZY
                                 ? "%s %s %s~%s" : "%s %s %s ESCAPE %s",
                                 entityAsString, relationType, value, modifier);

        return String.format("%s %s %s", entityAsString, relationType, value);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(relationType, entity, mapKey, value, inValues, modifier);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;

        if (!(o instanceof SingleColumnRelation))
            return false;

        SingleColumnRelation scr = (SingleColumnRelation) o;
        return Objects.equals(entity, scr.entity)
            && Objects.equals(relationType, scr.relationType)
            && Objects.equals(mapKey, scr.mapKey)
            && Objects.equals(value, scr.value)
            && Objects.equals(inValues, scr.inValues)
            && Objects.equals(modifier, scr.modifier);
    }

    @Override
    protected Restriction newEQRestriction(TableMetadata table, VariableSpecifications boundNames, IndexRegistry indexRegistry, IndexHints indexHints)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        if (mapKey == null)
        {
            Term term = toTerm(toReceivers(columnDef), value, table.keyspace, boundNames);
            return newEQRestriction(columnDef, term, indexRegistry, indexHints);
        }
        List<? extends ColumnSpecification> receivers = toReceivers(columnDef);
        Term entryKey = toTerm(Collections.singletonList(receivers.get(0)), mapKey, table.keyspace, boundNames);
        Term entryValue = toTerm(Collections.singletonList(receivers.get(1)), value, table.keyspace, boundNames);
        // the index is configured to transform EQ into MATCH, as for the columns that aren't collections
        if (eqBehavior(indexRegistry, columnDef, indexHints) == IndexRegistry.EqBehavior.MATCH)
            return SingleColumnRestriction.ContainsRestriction.entryMatch(columnDef, entryKey, entryValue);
        return new SingleColumnRestriction.ContainsRestriction(columnDef, entryKey, entryValue, false);
    }

    private static Restriction newEQRestriction(ColumnMetadata columnDef, Term term, @Nullable IndexRegistry indexRegistry, IndexHints indexHints)
    {
        // The primary key always has ambiguous EQ behavior and we have to defer to later logic to decide
        // whether the EQ is analayzed or not. This is a legacy behavior that "does the right thing" when
        // there is a fully restricted partition key or not.
        if (columnDef.isPrimaryKeyColumn() || eqBehavior(indexRegistry, columnDef, indexHints) == IndexRegistry.EqBehavior.EQ)
            return new SingleColumnRestriction.EQRestriction(columnDef, term);

        // the index is configured to transform EQ into MATCH for backwards compatibility
        return new SingleColumnRestriction.AnalyzerMatchesRestriction(columnDef, term);
    }

    /**
     * Returns whether the indexes of the given non-primary-key column serve EQ as EQ or as MATCH, warning about MATCH,
     * and rejecting the query if they are ambiguous; EQ if the statement uses no index.
     */
    private static IndexRegistry.EqBehavior eqBehavior(@Nullable IndexRegistry indexRegistry, ColumnMetadata columnDef, IndexHints indexHints)
    {
        // a statement without indexes, as a view's filter, compares raw values
        if (indexRegistry == null)
            return IndexRegistry.EqBehavior.EQ;

        // Leave the restriction as EQ if no analyzed index in backwards compatibility mode is present
        IndexRegistry.EqBehaviorIndexes ebi = indexRegistry.getEqBehavior(columnDef, indexHints);
        if (ebi.behavior == IndexRegistry.EqBehavior.EQ)
            return ebi.behavior;

        if (ebi.behavior == IndexRegistry.EqBehavior.MATCH)
        {
            ClientWarn.instance.warn(String.format(AnalyzerEqOperatorSupport.EQ_RESTRICTION_ON_ANALYZED_WARNING,
                                                   columnDef.toString(),
                                                   Index.joinNames(ebi.matchIndexes)),
                                     columnDef);
            return ebi.behavior;
        }

        // multiple indexes support EQ, this is unsupported
        assert ebi.behavior == IndexRegistry.EqBehavior.AMBIGUOUS;
        throw invalidRequest(AnalyzerEqOperatorSupport.EQ_AMBIGUOUS_ERROR,
                             columnDef.toString(),
                             Index.joinNames(ebi.matchIndexes),
                             Index.joinNames(ebi.eqIndexes),
                             ebi.matchIndexes.iterator().next().getIndexMetadata().name);
    }

    @Override
    protected Restriction newNEQRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        if (mapKey == null)
        {
            Term term = toTerm(toReceivers(columnDef), value, table.keyspace, boundNames);
            MarkerOrTerms skippedValues = new MarkerOrTerms.Terms(Collections.singletonList(term));
            return SingleColumnRestriction.SliceRestriction.fromSkippedValues(columnDef, skippedValues);
        }

        List<? extends ColumnSpecification> receivers = toReceivers(columnDef);
        Term entryKey = toTerm(Collections.singletonList(receivers.get(0)), mapKey, table.keyspace, boundNames);
        Term entryValue = toTerm(Collections.singletonList(receivers.get(1)), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.ContainsRestriction(columnDef, entryKey, entryValue, true);
    }

    @Override
    protected Restriction newINRestriction(TableMetadata table, VariableSpecifications boundNames, IndexRegistry indexRegistry, IndexHints indexHints)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        List<? extends ColumnSpecification> receivers = toReceivers(columnDef);
        List<Term> terms = toTerms(receivers, inValues, table.keyspace, boundNames);

        // An IN restrictions with only one element is the same than an EQ restriction
        if (terms != null && terms.size() == 1)
            return newEQRestriction(columnDef, terms.get(0), indexRegistry, indexHints);

        MarkerOrTerms values = terms == null
                               ? new MarkerOrTerms.Marker((Lists.Marker) toTerm(receivers, value, table.keyspace, boundNames))
                               : new MarkerOrTerms.Terms(terms);

        // IN is a disjunction of EQs, served by the indexes as EQ is
        if (!columnDef.isPrimaryKeyColumn() && eqBehavior(indexRegistry, columnDef, indexHints) == IndexRegistry.EqBehavior.MATCH)
            return new SingleColumnRestriction.AnalyzerMatchesINRestriction(columnDef, values);

        return new SingleColumnRestriction.INRestriction(columnDef, values);
    }

    @Override
    protected Restriction newNotINRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        List<? extends ColumnSpecification> receivers = toReceivers(columnDef);
        List<Term> terms = toTerms(receivers, inValues, table.keyspace, boundNames);
        MarkerOrTerms values;
        if (terms == null)
        {
            Term term = toTerm(receivers, value, table.keyspace, boundNames);
            values = new MarkerOrTerms.Marker((Lists.Marker) term);
        }
        else
        {
            values = new MarkerOrTerms.Terms(terms);
        }
        return SingleColumnRestriction.SliceRestriction.fromSkippedValues(columnDef, values);
    }

    @Override
    protected Restriction newSliceRestriction(TableMetadata table,
                                              VariableSpecifications boundNames,
                                              Bound bound,
                                              boolean inclusive)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);

        if (betweenStart)
            checkFalse(columnDef.type.unwrap() instanceof BytesType || columnDef.type.unwrap().isCollection(),
                       "BETWEEN is not supported on %s columns", columnDef.type.asCQL3Type());

        if (columnDef.type.referencesDuration())
        {
            checkFalse(columnDef.type.isCollection(), "Slice restrictions are not supported on collections containing durations");
            checkFalse(columnDef.type.isTuple(), "Slice restrictions are not supported on tuples containing durations");
            checkFalse(columnDef.type.isUDT(), "Slice restrictions are not supported on UDTs containing durations");
            throw invalidRequest("Slice restrictions are not supported on duration columns");
        }

        if (mapKey == null)
        {
            Term term = toTerm(toReceivers(columnDef), value, table.keyspace, boundNames);
            return SingleColumnRestriction.SliceRestriction.fromBound(columnDef, bound, inclusive, term, relationType.isNormalized());
        }
        List<? extends ColumnSpecification> receivers = toReceivers(columnDef);
        Term entryKey = toTerm(Collections.singletonList(receivers.get(0)), mapKey, table.keyspace, boundNames);
        Term entryValue = toTerm(Collections.singletonList(receivers.get(1)), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.MapSliceRestriction(columnDef, bound, inclusive, entryKey, entryValue);
    }

    @Override
    protected Restriction newContainsRestriction(TableMetadata table,
                                                 VariableSpecifications boundNames,
                                                 boolean isKey) throws InvalidRequestException
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        Term term = toTerm(toReceivers(columnDef), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.ContainsRestriction(columnDef, term, isKey, false);
    }

    @Override
    protected Restriction newNotContainsRestriction(TableMetadata table,
                                                 VariableSpecifications boundNames,
                                                 boolean isKey) throws InvalidRequestException
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        Term term = toTerm(toReceivers(columnDef), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.ContainsRestriction(columnDef, term, isKey, true);
    }

    @Override
    protected Restriction newContainsElementRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        List<? extends ColumnSpecification> receivers = toReceivers(columnDef);
        checkFalse(!relationType.elementOperator().isLike() && receivers.get(0).type.referencesDuration(),
                   "Slice restrictions are not supported on collections containing durations");

        Term term = toTerm(receivers, value, table.keyspace, boundNames);
        return SingleColumnRestriction.ContainsRestriction.element(columnDef, relationType, term, toModifierTerm(columnDef, table, boundNames));
    }

    @Override
    protected Restriction newIsNotRestriction(TableMetadata table,
                                              VariableSpecifications boundNames) throws InvalidRequestException
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        // currently enforced by the grammar
        assert value == Constants.NULL_LITERAL : "Expected null literal for IS NOT relation: " + this.toString();
        return new SingleColumnRestriction.NullRestriction(columnDef, operator());
    }

    @Override
    protected Restriction newLikeRestriction(TableMetadata table, VariableSpecifications boundNames, Operator operator)
    {
        if (mapKey != null)
            throw invalidRequest("%s can't be used with collections.", operator());

        ColumnMetadata columnDef = table.getExistingColumn(entity);
        Operator pattern = operator.withoutNegation();
        checkFalse((operator.isNegatedPattern() || pattern.isTokenPattern()) && columnDef.isPrimaryKeyColumn(),
                   "%s is not supported on primary key column %s", operator, columnDef.name);
        if (pattern == Operator.REGEX || pattern == Operator.FUZZY || pattern.isTokenPattern())
            checkTrue(columnDef.type.unwrap() instanceof StringType, "%s requires a text or ascii column", operator);

        Term term = toTerm(toReceivers(columnDef), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.LikeRestriction(columnDef, operator, term, toModifierTerm(columnDef, table, boundNames));
    }

    private Term toModifierTerm(ColumnMetadata columnDef, TableMetadata table, VariableSpecifications boundNames)
    {
        if (modifier == null)
            return null;

        Operator pattern = relationType.withoutNegation();
        ColumnSpecification receiver = pattern == Operator.FUZZY || pattern == Operator.TOKEN_FUZZY
                                       ? new ColumnSpecification(columnDef.ksName, columnDef.cfName,
                                                                 new ColumnIdentifier("max_edits(" + columnDef.name + ')', true),
                                                                 Int32Type.instance)
                                       : SingleColumnRestriction.LikeRestriction.escapeReceiver(columnDef);
        return toTerm(Collections.singletonList(receiver), modifier, table.keyspace, boundNames);
    }

    @Override
    protected Restriction newAnnRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        if (!(columnDef.type instanceof VectorType))
            throw invalidRequest("ANN is only supported against DENSE FLOAT32 columns");
        Term term = toTerm(toReceivers(columnDef), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.AnnRestriction(columnDef, term);
    }

    @Override
    protected Restriction newBm25Restriction(TableMetadata table, VariableSpecifications boundNames)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        Term term = toTerm(toReceivers(columnDef), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.Bm25Restriction(columnDef, term);
    }

    @Override
    protected Restriction newAnalyzerMatchesRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        List<? extends ColumnSpecification> receivers = toReceivers(columnDef);
        if (mapKey != null)
        {
            Term entryKey = toTerm(Collections.singletonList(receivers.get(0)), mapKey, table.keyspace, boundNames);
            Term entryValue = toTerm(Collections.singletonList(receivers.get(1)), value, table.keyspace, boundNames);
            return SingleColumnRestriction.ContainsRestriction.entryMatch(columnDef, entryKey, entryValue);
        }

        Term term = toTerm(receivers, value, table.keyspace, boundNames);
        return new SingleColumnRestriction.AnalyzerMatchesRestriction(columnDef, term, operator());
    }

    /**
     * Returns the receivers for this relation.
     * @param columnDef the column definition
     * @return the receivers for the specified relation.
     * @throws InvalidRequestException if the relation is invalid
     */
    private List<? extends ColumnSpecification> toReceivers(ColumnMetadata columnDef) throws InvalidRequestException
    {
        ColumnSpecification receiver = columnDef;

        checkFalse(isContainsKey() && !(receiver.type.unwrap() instanceof MapType), "Cannot use CONTAINS KEY on non-map column %s", receiver.name);
        checkFalse(isContains() && !(receiver.type.unwrap().isCollection()), "Cannot use CONTAINS on non-collection column %s", receiver.name);
        checkFalse(isNotContainsKey() && !(receiver.type.unwrap() instanceof MapType), "Cannot use NOT CONTAINS KEY on non-map column %s", receiver.name);
        checkFalse(isNotContains() && !(receiver.type.unwrap().isCollection()), "Cannot use NOT CONTAINS on non-collection column %s", receiver.name);
        if (isContainsElement())
        {
            boolean isKey = relationType.isContainsKeyElement();
            checkFalse(isKey && !(receiver.type.unwrap() instanceof MapType), "Cannot use %s on non-map column %s", relationType, receiver.name);
            checkFalse(!receiver.type.unwrap().isCollection(), "Cannot use %s on non-collection column %s", relationType, receiver.name);
        }

        if (mapKey != null)
        {
            checkFalse(receiver.type instanceof ListType, "Indexes on list entries (%s[index] = value) are not currently supported.", receiver.name);
            checkTrue(receiver.type instanceof MapType, "Column %s cannot be used as a map", receiver.name);
            checkTrue(receiver.type.isMultiCell(), "Map-entry equality predicates on frozen map column %s are not supported", receiver.name);
            checkTrue(isMapEntryComparison(), MAP_ENTRY_OPERATORS);
        }

        // Non-frozen UDTs don't support any operator
        checkFalse(receiver.type.isUDT() && receiver.type.isMultiCell(),
                   "Non-frozen UDT column '%s' (%s) cannot be restricted by any relation",
                   receiver.name,
                   receiver.type.asCQL3Type());

        if (receiver.type.unwrap().isCollection())
        {
            // We don't support relations against entire collections (unless they're frozen), like "numbers = {1, 2, 3}"
            checkFalse(receiver.type.isMultiCell() && !isLegalRelationForNonFrozenCollection(),
                       "Collection column '%s' (%s) cannot be restricted by a '%s' relation",
                       receiver.name,
                       receiver.type.asCQL3Type(),
                       operator());

            if (isContainsKey() || isContains() || isNotContains() || isNotContainsKey())
            {
                receiver = makeCollectionReceiver(receiver, isContainsKey() || isNotContainsKey());
            }
            else if (isContainsElement())
            {
                receiver = makeCollectionReceiver(receiver, relationType.isContainsKeyElement());
            }
            else if (receiver.type.isMultiCell() && isMapEntryComparison())
            {
                List<ColumnSpecification> receivers = new ArrayList<>(2);
                receivers.add(makeCollectionReceiver(receiver, true));
                receivers.add(makeCollectionReceiver(receiver, false));
                return receivers;
            }
        }

        // Only EQ and IN bind markers identify a value the column must equal, so only those are safe to report as
        // partition-key bind indexes for token-aware routing (see VariableSpecifications#getPartitionKeyBindVariableIndexes).
        // Every other operator (slices, LIKE, ...) binds a range bound or a pattern, not a value identifying the
        // restricted column, so we must not hand it the real ColumnMetadata.
        if (receiver instanceof ColumnMetadata && !isEQ() && !isIN())
            receiver = new ColumnSpecification(receiver.ksName, receiver.cfName, receiver.name, receiver.type);

        return Collections.singletonList(receiver);
    }

    private static ColumnSpecification makeCollectionReceiver(ColumnSpecification receiver, boolean forKey)
    {
        return ((CollectionType<?>) receiver.type.unwrap()).makeCollectionReceiver(receiver, forKey);
    }

    private boolean isLegalRelationForNonFrozenCollection()
    {
        return isContainsKey() || isContains() || isNotContains() || isNotContainsKey() || isContainsElement() || isMapEntryComparison();
    }

    private boolean isMapEntryComparison()
    {
        return mapKey != null && (isEQ() || isNEQ() || isSlice() || relationType == Operator.ANALYZER_MATCHES);
    }

    private boolean canHaveOnlyOneValue()
    {
        return isEQ() || isLIKE() || (isIN() && inValues != null && inValues.size() == 1);
    }
}
