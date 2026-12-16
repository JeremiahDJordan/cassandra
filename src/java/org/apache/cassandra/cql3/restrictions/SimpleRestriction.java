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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import javax.annotation.Nullable;

import com.google.common.collect.RangeSet;

import org.apache.cassandra.cql3.ColumnsExpression;
import org.apache.cassandra.cql3.FunctionContext;
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.terms.Term;
import org.apache.cassandra.cql3.terms.Terms;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * A simple predicate on a columns expression (e.g. columnA = X).
 */
public final class SimpleRestriction implements SingleRestriction
{
    public static final String MULTIPLE_INDEXES_WARNING = "Multiple indexes found for CONTAINS restriction on %s. " +
                                                          "Using not-analyzed index %s. You can use index hints to " +
                                                          "specify which index to use, as in SELECT ... WITH included_indexes={...}.";

    /**
     * The columns expression to which the restriction applies.
     */
    private final ColumnsExpression columnsExpression;

    /**
     * The operator
     */
    private final Operator operator;

    /**
     * The values
     */
    private final Terms values;

    /**
     * Indicates if the query has allow filtering
     */
    private final boolean allowFiltering;

    /**
     * The comparison of the distance for a {@code GEO_DISTANCE} restriction ({@link Operator#BOUNDED_ANN}, whose values
     * are the point and the distance), {@code null} for other restrictions.
     */
    @Nullable
    private final Operator distanceOperator;

    /**
     * Whether this is the IN of a column whose analyzed index serves equality as an analyzer match (see
     * {@link #analyzerMatchesIn}).
     */
    private final boolean analyzerMatchesIn;

    public SimpleRestriction(ColumnsExpression columnsExpression, Operator operator, Terms values, boolean allowFiltering)
    {
        this(columnsExpression, operator, values, allowFiltering, null, false);
    }

    private SimpleRestriction(ColumnsExpression columnsExpression,
                              Operator operator,
                              Terms values,
                              boolean allowFiltering,
                              @Nullable Operator distanceOperator,
                              boolean analyzerMatchesIn)
    {
        this.columnsExpression = columnsExpression;
        this.operator = operator;
        this.values = values;
        this.allowFiltering = allowFiltering;
        this.distanceOperator = distanceOperator;
        this.analyzerMatchesIn = analyzerMatchesIn;
    }

    /**
     * Creates a {@code GEO_DISTANCE(column, point) < distance} restriction.
     *
     * @param columnsExpression the vector column
     * @param pointAndDistance the point and the distance
     * @param distanceOperator {@link Operator#LT} or {@link Operator#LTE}
     */
    public static SimpleRestriction geoDistance(ColumnsExpression columnsExpression, Terms pointAndDistance, Operator distanceOperator)
    {
        assert distanceOperator == Operator.LT || distanceOperator == Operator.LTE : distanceOperator;
        return new SimpleRestriction(columnsExpression, Operator.BOUNDED_ANN, pointAndDistance, false, distanceOperator, false);
    }

    /**
     * Creates the IN restriction of a non-primary-key column whose analyzed index serves equality as an analyzer
     * match, as the equality is: the row filter gets the disjunction of the analyzer matches of its values, which, as
     * for the equality, a node without the analyzer can't evaluate.
     */
    public static SimpleRestriction analyzerMatchesIn(ColumnsExpression columnsExpression, Terms values, boolean allowFiltering)
    {
        return new SimpleRestriction(columnsExpression, Operator.IN, values, allowFiltering, null, true);
    }

    /**
     * Returns this restriction with the specified operator.
     */
    SimpleRestriction withOperator(Operator newOperator)
    {
        return new SimpleRestriction(columnsExpression, newOperator, values, allowFiltering, distanceOperator,
                                     analyzerMatchesIn && newOperator == Operator.IN);
    }

    @Override
    public boolean isOnToken()
    {
        return columnsExpression.kind() == ColumnsExpression.Kind.TOKEN;
    }

    @Override
    public ColumnMetadata firstColumn()
    {
        return columnsExpression.firstColumn();
    }

    @Override
    public ColumnMetadata lastColumn()
    {
        return columnsExpression.lastColumn();
    }

    @Override
    public List<ColumnMetadata> columns()
    {
        return columnsExpression.columns();
    }

    @Override
    public boolean isMultiColumn()
    {
        return columnsExpression.kind() == ColumnsExpression.Kind.MULTI_COLUMN;
    }

    @Override
    public boolean isColumnLevel()
    {
        return columnsExpression.isColumnLevelExpression();
    }

    public Operator operator()
    {
        return operator;
    }

    @Override
    public boolean isANN()
    {
        return operator == Operator.ANN;
    }

    @Override
    public boolean isEQ()
    {
        return operator == Operator.EQ;
    }

    @Override
    public boolean isSlice()
    {
        return operator.isSlice();
    }

    @Override
    public boolean isIN()
    {
        return operator == Operator.IN;
    }

    /**
     * Checks if this restriction operator is a CONTAINS, CONTAINS_KEY, NOT_CONTAINS, NOT_CONTAINS_KEY or is an equality on a map element.
     * @return {@code true} if the restriction operator is one of the contains operations, {@code false} otherwise.
     */
    public boolean isContains()
    {
        return operator == Operator.CONTAINS
                || operator == Operator.CONTAINS_KEY
                || operator == Operator.NOT_CONTAINS
                || operator == Operator.NOT_CONTAINS_KEY
                // TODO only map elements supported for now in restrictions
                || columnsExpression.isMapElementExpression();
    }

    /**
     * Checks if this restriction is a map element expression (e.g., map['key'] = value).
     */
    public boolean isMapElementExpression()
    {
        return columnsExpression.isMapElementExpression();
    }

    @Override
    public boolean isAnalyzerMatches()
    {
        return operator == Operator.ANALYZER_MATCHES;
    }

    @Override
    public boolean isLIKE()
    {
        return operator.isLike();
    }

    @Override
    public boolean isIndexBasedOrdering()
    {
        return operator.isOrderBy();
    }

    /**
     * Checks if this restriction is an {@code ORDER BY} on a non-clustering column.
     */
    boolean isOrderingOnColumn()
    {
        return operator == Operator.ORDER_BY_ASC || operator == Operator.ORDER_BY_DESC;
    }

    @Override
    public boolean isBoundedAnn()
    {
        return operator == Operator.BOUNDED_ANN;
    }

    @Override
    public boolean shouldMerge(SingleRestriction other)
    {
        // an analyzer match, or an IN of them, isn't merged into an ORDER BY BM25 on the same column; ORDER BY comes
        // before the WHERE clause, so only BM25 needs the check
        return operator != Operator.BM25 || !(other.isAnalyzerMatches() || isAnalyzerMatchesIn(other));
    }

    private static boolean isAnalyzerMatchesIn(SingleRestriction restriction)
    {
        return restriction instanceof SimpleRestriction && ((SimpleRestriction) restriction).analyzerMatchesIn;
    }

    @Override
    public boolean needsFilteringOrIndexing()
    {
        // The need for filtering or indexing is a combination of columns expression type and operator
        // Therefore, we have to take both into account.
        // TODO only map elements supported for now in restrictions
        return (columnsExpression.isMapElementExpression())
               || operator.requiresFilteringOrIndexingFor(columnsExpression.columnsKind());
    }

    @Override
    public void addFunctionsTo(List<Function> functions)
    {
        if (columnsExpression.isMapElementExpression())
            columnsExpression.addFunctionsTo(functions);
        values.addFunctionsTo(functions);
    }

    @Override
    public boolean needsFiltering(Index.Group indexGroup, IndexHints indexHints)
    {
        Iterable<? extends Index> nonExcluded = indexHints.nonExcluded(indexGroup.getIndexes());
        for (ColumnMetadata column : columns())
        {
            if (!isSupportedBy(nonExcluded, column))
                return true;
        }
        return false;
    }

    private boolean isSupportedBy(Iterable<? extends Index> indexes, ColumnMetadata column)
    {
        if (isOnToken() || isMultiColumnIn())
            return false;

        boolean isMapElement = columnsExpression.isMapElementExpression();
        for (Index index : indexes)
        {
            // an index filtering map entries doesn't serve them, and one on the entries of a frozen map serves only
            // them (see #isSupportedBy(Index))
            if (isMapElement ? index.supportsFilteringOnMapElementExpression() : index.supportsMapElementExpression())
                continue;
            if (index.supportsExpression(column, indexedOperator()))
                return true;
        }
        return false;
    }

    /**
     * Whether this is an IN on several columns, which no index serves: {@link #addToRowFilter} adds only a one-column IN.
     */
    private boolean isMultiColumnIn()
    {
        return operator == Operator.IN && columnsExpression.kind() == ColumnsExpression.Kind.MULTI_COLUMN && columns().size() > 1;
    }

    /**
     * Returns the operator an index must support to serve this restriction: a NOT IN on a single column is added to
     * the row filter as one != per element.
     */
    private Operator indexedOperator()
    {
        return operator == Operator.NOT_IN && columnsExpression.kind() == ColumnsExpression.Kind.SINGLE_COLUMN
               ? Operator.NEQ
               : operator;
    }

    @Override
    public Index findSupportingIndex(Iterable<Index> indexes, IndexHints indexHints)
    {
        if (isOnToken())
            return null;

        List<Index> candidates = new ArrayList<>();
        indexes.forEach(candidates::add);
        Index bestIndex = indexHints.getBestIndexFor(candidates, this::isSupportedBy, isContains()).orElse(null);

        if (bestIndex != null && isContains() && !indexHints.includes(bestIndex))
            maybeWarnAboutMultipleIndexes(candidates, indexHints, bestIndex);

        return bestIndex;
    }

    /**
     * Warns the client if both analyzed and not-analyzed indexes support this CONTAINS restriction, since the
     * not-analyzed one is chosen (see CNDB-13925).
     */
    private void maybeWarnAboutMultipleIndexes(List<Index> indexes, IndexHints indexHints, Index bestIndex)
    {
        boolean hasNotAnalyzedIndex = false;
        boolean hasAnalyzedIndex = false;
        for (Index index : indexes)
        {
            if (!indexHints.excludes(index) && isSupportedBy(index))
            {
                if (index.isAnalyzed())
                    hasAnalyzedIndex = true;
                else
                    hasNotAnalyzedIndex = true;
            }
        }

        // The warning key makes the warning appear once per query.
        if (hasNotAnalyzedIndex && hasAnalyzedIndex)
        {
            ColumnMetadata column = firstColumn();
            String msg = String.format(MULTIPLE_INDEXES_WARNING, column.name, bestIndex.getIndexMetadata().name);
            ClientWarn.instance.warn(msg, "multiple_indexes_for_contains_on_" + column.name);
        }
    }

    @Override
    public boolean isSupportedBy(Index index)
    {
        if (isOnToken() || isMultiColumnIn())
            return false;

        // For map element expressions, check if the index explicitly supports them.
        if (columnsExpression.isMapElementExpression())
        {
            // If the index directly supports map element expressions, return true
            if (index.supportsMapElementExpression())
                return true;

            // Supports post-filtering only and require ALLOW FILTERING
            if (index.supportsFilteringOnMapElementExpression())
                return false;
        }
        else if (index.supportsMapElementExpression())
        {
            // an index on the entries of a frozen map doesn't serve the map as a whole
            return false;
        }

        for (ColumnMetadata column : columns())
        {
            if (index.supportsExpression(column, indexedOperator()))
                return true;
        }
        return false;
    }

    @Override
    public List<ClusteringElements> values(FunctionContext context)
    {
        assert operator == Operator.EQ ||
               operator == Operator.IN ||
               operator == Operator.ANN : String.format("Unexpected operator: %s", operator);
        return bindAndGetClusteringElements(context);
    }

    @Override
    public void restrict(RangeSet<ClusteringElements> rangeSet, FunctionContext context, IPartitioner partitioner)
    {
        assert operator.isSlice() || operator == Operator.EQ;
        operator.restrict(rangeSet, bindAndGetClusteringElements(context), partitioner);
    }

    private List<ClusteringElements> bindAndGetClusteringElements(FunctionContext context)
    {
        switch (columnsExpression.kind())
        {
            case SINGLE_COLUMN:
            case TOKEN:
                return bindAndGetSingleTermClusteringElements(context);
            case MULTI_COLUMN:
                return bindAndGetMultiTermClusteringElements(context);
            default:
                throw new UnsupportedOperationException();
        }
    }

    private List<ClusteringElements> bindAndGetSingleTermClusteringElements(FunctionContext context)
    {
        if (values.isSingleTerm(context))
        {
            ByteBuffer value = bindAndGetSingle(context);
            return Collections.singletonList(ClusteringElements.of(columnsExpression.columnSpecification(), value, isOnToken()));
        }

        List<ByteBuffer> values = bindAndGet(context);
        if (values.isEmpty())
            return Collections.emptyList();

        if (values.size() == 1)
        {
            ClusteringElements value = ClusteringElements.of(columnsExpression.columnSpecification(), values.get(0), isOnToken());
            return Collections.singletonList(value);
        }

        List<ClusteringElements> elements = new ArrayList<>(values.size());
        for (int i = 0; i < values.size(); i++)
            elements.add(ClusteringElements.of(columnsExpression.columnSpecification(), values.get(i), isOnToken()));
        return elements;
    }

    private List<ClusteringElements> bindAndGetMultiTermClusteringElements(FunctionContext context)
    {
        List<List<ByteBuffer>> values = operator == Operator.NOT_IN ? bindAndGetExcludedElements(context) : bindAndGetElements(context);
        if (values.isEmpty())
            return Collections.emptyList();

        List<ClusteringElements> elements = new ArrayList<>(values.size());
        for (int i = 0; i < values.size(); i++)
            elements.add(ClusteringElements.of(columnsExpression.columns(), values.get(i)));
        return elements;
    }

    private List<ByteBuffer> bindAndGet(FunctionContext context)
    {
        List<ByteBuffer> buffers = values.bindAndGet(context);
        validate(buffers);
        buffers.forEach(this::validate);
        return buffers;
    }

    /**
     * Binds the values of an IN that is added to a row filter, leaving out its null elements, which match no value: an
     * IN with only null elements matches nothing. A primary key column whose IN selects the partitions or the
     * clustering still rejects a null element (see {@link #bindAndGetClusteringElements}).
     */
    private List<ByteBuffer> bindAndGetFilteredIn(FunctionContext context)
    {
        List<ByteBuffer> buffers = values.bindAndGet(context);
        validate(buffers);
        List<ByteBuffer> nonNullBuffers = new ArrayList<>(buffers.size());
        for (ByteBuffer buffer : buffers)
        {
            if (buffer == ByteBufferUtil.UNSET_BYTE_BUFFER)
                throw invalidRequest("Invalid unset value for %s", columnsExpression);
            if (buffer != null)
                nonNullBuffers.add(buffer);
        }
        return nonNullBuffers;
    }

    private ByteBuffer bindAndGetSingle(FunctionContext context)
    {
        ByteBuffer buffer = values.bindAndGetSingleTermValue(context);
        validate(buffer);
        return buffer;
    }

    private List<List<ByteBuffer>> bindAndGetElements(FunctionContext context)
    {
        List<List<ByteBuffer>> elementsList = values.bindAndGetElements(context);
        validate(elementsList);
        elementsList.forEach(this::validateElements);
        return elementsList;
    }

    /**
     * Binds the tuples of a multi-column NOT IN, leaving out the null tuples and the tuples with a null element, which
     * match no row, so they exclude no row, as in DataStax 5.0.
     */
    private List<List<ByteBuffer>> bindAndGetExcludedElements(FunctionContext context)
    {
        List<List<ByteBuffer>> elementsList = values.bindAndGetElements(context);
        validate(elementsList);
        List<List<ByteBuffer>> excluded = new ArrayList<>(elementsList.size());
        for (List<ByteBuffer> elements : elementsList)
        {
            if (elements == Term.UNSET_LIST)
                throw invalidRequest("Invalid unset value for %s", columnsExpression);
            if (elements == null)
                continue;

            boolean hasNull = false;
            List<ColumnMetadata> columns = columns();
            for (int i = 0, m = columns.size(); i < m; i++)
            {
                ByteBuffer element = element(elements, i);
                if (element == ByteBufferUtil.UNSET_BYTE_BUFFER)
                    throw invalidRequest("Invalid unset value for %s in %s",
                                         columns.get(i).name.toCQLString(), columnsExpression);
                hasNull |= element == null;
            }

            if (!hasNull)
                excluded.add(elements);
        }
        return excluded;
    }

    private void validate(List<?> list)
    {
        if (list == null)
            throw invalidRequest("Invalid null value for %s", columnsExpression);
        if (list == Term.UNSET_LIST)
            throw invalidRequest("Invalid unset value for %s", columnsExpression);
    }

    private void validate(ByteBuffer buffer)
    {
        if (buffer == null)
            throw invalidRequest("Invalid null value for %s", columnsExpression);
        if (buffer == ByteBufferUtil.UNSET_BYTE_BUFFER)
            throw invalidRequest("Invalid unset value for %s", columnsExpression);
    }

    private void validateElements(List<ByteBuffer> elements)
    {
        validate(elements);

        List<ColumnMetadata> columns = columns();
        for (int i = 0, m = columns.size(); i < m; i++)
        {
            ColumnMetadata column = columns.get(i);
            ByteBuffer element = element(elements, i);
            if (element == null)
                throw invalidRequest("Invalid null value for %s in %s",
                                     column.name.toCQLString(), columnsExpression);
            if (element == ByteBufferUtil.UNSET_BYTE_BUFFER)
                throw invalidRequest("Invalid unset value for %s in %s",
                                     column.name.toCQLString(), columnsExpression);
        }
    }

    /**
     * Returns the element at the given position of a tuple value, the elements missing from a null or shorter tuple
     * being null.
     */
    private static ByteBuffer element(List<ByteBuffer> elements, int position)
    {
        return elements != null && position < elements.size() ? elements.get(position) : null;
    }

    @Override
    public void addToRowFilter(RowFilter.Builder filter,
                               IndexRegistry indexRegistry,
                               QueryOptions options,
                               ANNOptions annOptions,
                               IndexHints indexHints)
    {
        if (isOnToken())
            throw new UnsupportedOperationException();

        ColumnMetadata column = firstColumn();
        switch (columnsExpression.kind())
        {
            case SINGLE_COLUMN:
                if (isOrderingOnColumn())
                {
                    filter.add(column, operator, ByteBufferUtil.EMPTY_BYTE_BUFFER);
                    break;
                }

                if (operator == Operator.LIKE)
                {
                    addLikeToRowFilter(filter, indexRegistry, options, indexHints);
                    break;
                }

                List<ByteBuffer> buffers = operator == Operator.IN ? bindAndGetFilteredIn(options) : bindAndGet(options);

                // a != expression doesn't compare a counter by its total, so a NOT IN on a counter with values stays
                // one expression
                if (operator == Operator.NOT_IN && (!column.type.isCounter() || buffers.isEmpty()))
                {
                    filter.addAllAsConjunction(b -> buffers.forEach(value -> b.add(column, Operator.NEQ, value)));
                    break;
                }

                if (operator == Operator.ANN)
                {
                    filter.addANNExpression(column, buffers.get(0), annOptions);
                }
                else if (operator == Operator.BOUNDED_ANN)
                {
                    filter.addGeoDistanceExpression(column, buffers.get(0), distanceOperator, buffers.get(1));
                }
                else if (operator == Operator.BM25)
                {
                    Index index = findSupportingIndex(indexRegistry, indexHints);
                    if (index.getAnalyzer(buffers.get(0)).get().queriedTokens().isEmpty())
                        throw invalidRequest("BM25 query must contain at least one term (perhaps your analyzer is discarding tokens you didn't expect)");
                    filter.add(column, operator, buffers.get(0));
                }
                else if (analyzerMatchesIn && !buffers.isEmpty())
                {
                    // an IN without values matches no row, as the plain IN does
                    filter.addDisjunction(column, Operator.ANALYZER_MATCHES, buffers);
                }
                else if (operator.kind() != Operator.Kind.BINARY)
                {
                    if (operator == Operator.IN && !column.type.isCounter())
                        buffers.sort(column.type);
                    filter.add(column, operator, multiInputOperatorValues(column, buffers));
                }
                else
                {
                    filter.add(column, operator, buffers.get(0));
                }
                break;
            case MULTI_COLUMN:
                checkFalse(isSlice(), "Multi-column slice restrictions cannot be used for filtering.");

                if (isEQ())
                {
                    List<ByteBuffer> elements = bindAndGetElements(options).get(0);

                    for (int i = 0, m = columns().size(); i < m; i++)
                    {
                        ColumnMetadata columnDef = columns().get(i);
                        filter.add(columnDef, Operator.EQ, elements.get(i));
                    }
                }
                else if (isIN())
                {
                    // If the relation is of the type (c) IN ((x),(y),(z)) then it is equivalent to
                    // c IN (x, y, z) and we can perform filtering
                    if (columns().size() == 1)
                    {
                        List<List<ByteBuffer>> elementsList = values.bindAndGetElements(options);
                        validate(elementsList);
                        List<ByteBuffer> nonNullValues = new ArrayList<>(elementsList.size());
                        for (List<ByteBuffer> elements : elementsList)
                        {
                            if (elements == Term.UNSET_LIST)
                                throw invalidRequest("Invalid unset value for %s", columnsExpression);
                            ByteBuffer element = element(elements, 0);
                            if (element == ByteBufferUtil.UNSET_BYTE_BUFFER)
                                throw invalidRequest("Invalid unset value for %s in %s",
                                                     firstColumn().name.toCQLString(), columnsExpression);
                            // a null element matches no row, so it is left out of the filter
                            if (element != null)
                                nonNullValues.add(element);
                        }

                        filter.add(firstColumn(), Operator.IN, multiInputOperatorValues(firstColumn(), nonNullValues));
                    }
                    else
                    {
                        throw invalidRequest("Multicolumn IN filters are not supported");
                    }
                }
                break;
            case ELEMENT:
                // TODO only map elements supported for now
                if (columnsExpression.isMapElementExpression())
                {
                    // For frozen maps, check if any index on the column can support map entry predicates
                    // either directly or via filtering. If not, throw an error.
                    if (column.type.isFrozenCollection())
                    {
                        for (Index index : indexRegistry.listIndexes())
                        {
                            if (index.dependsOn(column)
                                && !index.supportsMapElementExpression()
                                && !index.supportsFilteringOnMapElementExpression())
                            {
                                throw invalidRequest(Relation.FROZEN_MAP_ENTRY_PREDICATES_NOT_SUPPORTED, column.name);
                            }
                        }
                    }

                    ByteBuffer key = columnsExpression.element(options);
                    if (key == null)
                        throw invalidRequest("Invalid null map key for column %s", column.name.toCQLString());
                    if (key == ByteBufferUtil.UNSET_BYTE_BUFFER)
                        throw invalidRequest("Invalid unset map key for column %s", column.name.toCQLString());
                    List<ByteBuffer> values = bindAndGet(options);
                    filter.addMapComparison(column, key, operator, values.get(0));
                }
                break;
            default: throw new UnsupportedOperationException();
        }
    }

    /**
     * Adds a LIKE restriction, whose values are the pattern and, with an {@code ESCAPE} clause, the escape character,
     * as the specific LIKE operator that the pattern selects (see {@link LikeRestriction#makeSpecific}).
     */
    private void addLikeToRowFilter(RowFilter.Builder filter, IndexRegistry indexRegistry, QueryOptions options, IndexHints indexHints)
    {
        ColumnMetadata column = firstColumn();
        List<ByteBuffer> buffers = values.bindAndGet(options);
        ByteBuffer pattern = buffers.get(0);
        if (pattern == null || pattern == ByteBufferUtil.UNSET_BYTE_BUFFER)
            throw invalidRequest("Invalid null or unset value for LIKE on column %s", column.name);

        ByteBuffer escape = buffers.size() > 1 ? LikeRestriction.validateEscape(buffers.get(1), column) : null;
        Pair<Operator, ByteBuffer> operation = LikeRestriction.makeSpecific(pattern, escape);

        RowFilter.SimpleExpression expression = filter.add(column, operation.left, operation.right);

        // Without a suitable index, the rows are filtered with the pattern (CASSANDRA-17198). StatementRestrictions
        // only lets that happen with ALLOW FILTERING, on string columns.
        if (!indexRegistry.getBestIndexFor(expression, indexHints).isPresent())
            checkTrue(LikeRestriction.supportsFiltering(column, indexRegistry), "%s is only supported on properly indexed columns", expression);

        // whether an index serves it or not, the replicas filter the rows with the pattern
        LikeRestriction.checkReplicasSupportLike(column, options.getConsistency());

        // the rows are filtered with the automaton of a LIKE_MATCHES pattern: reject one that can't be compiled here
        // rather than on the replicas (an index searching with the automaton of a suffix or contains literal is
        // checked by its query plan, see StorageAttachedIndexQueryPlan#validate)
        if (operation.left == Operator.LIKE_MATCHES)
            LikePatterns.forPatternOperator(operation.left, operation.right, column.name);
    }

    private static ByteBuffer multiInputOperatorValues(ColumnMetadata column, List<ByteBuffer> values)
    {
        return ListType.getInstance(column.type, false).pack(values);
    }

    @Override
    public String toString()
    {
        if (operator == Operator.BOUNDED_ANN)
        {
            List<? extends Term> pointAndDistance = values.asList();
            return String.format("GEO_DISTANCE(%s, %s) %s %s", columnsExpression.toCQLString(), pointAndDistance.get(0), distanceOperator, pointAndDistance.get(1));
        }
        return operator.buildCQLString(columnsExpression, values);
    }
}
