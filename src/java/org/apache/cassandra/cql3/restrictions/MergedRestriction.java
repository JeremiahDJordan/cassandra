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
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.RangeSet;

import org.apache.cassandra.cql3.FunctionContext;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * A {@link SingleRestriction} which is the result of merging multiple {@link SimpleRestriction} applying to
 * the same set of columns.
 * <p>For multi-columns restrictions it is possible to merge restrictions applying to different
 * sets of columns as long as one is a superset of the other and both start with the same set of columns.</p>
 */
public final class MergedRestriction implements SingleRestriction
{
    public static final String ANALYZER_MATCHES_CANNOT_BE_MERGED_ERROR = "%s cannot be restricted by other operators if it includes analyzer match (:)";

    /**
     * The columns to which the restrictions apply.
     */
    private final List<ColumnMetadata> columns;

    /**
     * The restrictions composing this restriction
     */
    private final List<SimpleRestriction> restrictions;

    private final boolean isOnToken;

    private final boolean isSlice;

    private final boolean isMultiColumn;

    /**
     * The number of restrictions that require {@code CONTAINS}, {@code CONTAINS_KEY}, {@code NOT_CONTAINS}, {@code NOT_CONTAINS_KEY} and Map equality restrictions.
     */
    private final int containsCount;

    public MergedRestriction(SingleRestriction restriction,
                             SimpleRestriction other)
    {
        assert restriction.isOnToken() == other.isOnToken();

        this.columns = restriction.columns().size() < other.columns().size()
                     ? other.columns()
                     : restriction.columns();

        ImmutableList.Builder<SimpleRestriction> builder = ImmutableList.builder();
        int containsCount = 0;
        if (restriction instanceof MergedRestriction)
        {
            MergedRestriction composite = (MergedRestriction) restriction;

            // a GEO_DISTANCE merged with an ANN ordering rejects the other relations first
            for (SimpleRestriction r : composite.restrictions)
            {
                if (r.isBoundedAnn())
                    validate(r, other);
            }
            for (SimpleRestriction r : composite.restrictions)
            {
                if (!r.isBoundedAnn())
                    validate(r, other);
            }

            builder.addAll(composite.restrictions);
            containsCount = composite.containsCount;
        }
        else
        {
            SimpleRestriction r = (SimpleRestriction) restriction;
            validate(r, other);
            builder.add(r);
            if (isContains(r))
                containsCount++;
        }
        builder.add(other);
        if (isContains(restriction))
            containsCount++;

        this.restrictions = builder.build();
        this.isOnToken = restriction.isOnToken();
        // an equality merged with a multi-column != or NOT IN is a slice of the clustering columns
        this.isSlice = restriction.isSlice() && other.isSlice() || isEqualityWithExclusion(restrictions);
        this.isMultiColumn = restriction.isMultiColumn() || other.isMultiColumn();
        this.containsCount = containsCount;
    }

    @Override
    public boolean isOnToken()
    {
        return isOnToken;
    }

    @Override
    public boolean isMultiColumn()
    {
        return isMultiColumn;
    }

    private static void validate(SimpleRestriction restriction, SimpleRestriction other)
    {
        // an ORDER BY on a regular column combines with the other restrictions on it, and ANN with GEO_DISTANCE
        if (restriction.isOrderingOnColumn() || other.isOrderingOnColumn()
            || (restriction.isANN() && other.isBoundedAnn())
            || (restriction.isBoundedAnn() && other.isANN()))
            return;

        if (restriction.isAnalyzerMatches() != other.isAnalyzerMatches())
            throw invalidRequest(ANALYZER_MATCHES_CANNOT_BE_MERGED_ERROR, restriction.firstColumn().name);

        if (restriction.isLIKE() || other.isLIKE())
            throw invalidRequest("%s cannot be restricted by more than one relation if it includes a %s",
                                 restriction.firstColumn().name,
                                 restriction.isLIKE() ? restriction.operator() : other.operator());

        if (isEqualityWithExclusion(restriction, other))
        {
            checkSameFirstColumn(restriction, other);
            return;
        }

        if (restriction.isBoundedAnn() || other.isBoundedAnn())
            throw invalidRequest("%s cannot be restricted by both BOUNDED_ANN and %s",
                                 restriction.firstColumn().name,
                                 (restriction.isBoundedAnn() ? other : restriction).operator().name());

        checkOperator(restriction);
        checkOperator(other);

        // a map entry slice only merges with other map entry slices, whose bounds are checked per entry once the keys
        // are bound (see checkMapEntryBounds); a map entry != is not a slice
        boolean isMapEntrySlice = isMapEntrySlice(restriction);
        if (isMapEntrySlice && !isMapEntrySlice(other))
            throw invalidRequest("Column \"%s\" cannot be restricted by both an inequality relation and \"%s\"",
                                 restriction.firstColumn().name, other);

        if (restriction.isContains() != other.isContains() || isMapEntrySlice != isMapEntrySlice(other))
        {
            SimpleRestriction mapEntryRestriction = restriction.isContains() ? restriction : other;
            if (mapEntryRestriction.isMapElementExpression())
            {
                ColumnMetadata column = mapEntryRestriction.firstColumn();
                if (column.type.isFrozenCollection())
                {
                    throw invalidRequest(Relation.FROZEN_MAP_ENTRY_PREDICATES_NOT_SUPPORTED, column.name);
                }
            }

            throw invalidRequest("Collection column %s can only be restricted by CONTAINS, CONTAINS KEY, NOT_CONTAINS, NOT_CONTAINS_KEY" +
                                 " or map-entry equality if it already restricted by one of those",
                                 restriction.firstColumn().name);
        }

        if (restriction.isSlice() && other.isSlice() && !isMapEntrySlice)
        {
            checkSameFirstColumn(restriction, other);

            if ((restriction.operator() == Operator.GT || restriction.operator() == Operator.GTE || restriction.operator() == Operator.BETWEEN) &&
                    (other.operator() == Operator.GT || other.operator() == Operator.GTE || other.operator() == Operator.BETWEEN))
            {
                throw invalidRequest("More than one restriction was found for the start bound on %s",
                                     toCQLString(getColumnsInCommons(restriction, other)));
            }

            if ((restriction.operator() == Operator.LT || restriction.operator() == Operator.LTE || restriction.operator() == Operator.BETWEEN) &&
                    (other.operator() == Operator.LT || other.operator() == Operator.LTE || other.operator() == Operator.BETWEEN))
            {
                throw invalidRequest("More than one restriction was found for the end bound on %s",
                                     toCQLString(getColumnsInCommons(restriction, other)));
            }
        }
    }

    private static boolean isMapEntrySlice(SimpleRestriction restriction)
    {
        return restriction.isMapElementExpression() && restriction.isSlice() && restriction.operator() != Operator.NEQ;
    }

    /**
     * Rejects two start bounds, or two end bounds, on the same entry of a map. This can only be checked once the map
     * keys, which may be bind markers, are bound; bounds on different entries are accepted.
     */
    private void checkMapEntryBounds(QueryOptions options)
    {
        Set<ByteBuffer> startKeys = new HashSet<>();
        Set<ByteBuffer> endKeys = new HashSet<>();
        for (SimpleRestriction restriction : restrictions)
        {
            if (!isMapEntrySlice(restriction))
                continue;

            ByteBuffer key = restriction.mapElementKey(options);
            if (key == null || key == ByteBufferUtil.UNSET_BYTE_BUFFER)
                continue; // rejected when the restriction is added to the filter

            Operator operator = restriction.operator();
            if ((operator == Operator.GT || operator == Operator.GTE || operator == Operator.BETWEEN) && !startKeys.add(key))
                throw invalidRequest("More than one restriction was found for the start bound on %s", toCQLString(columns));
            if ((operator == Operator.LT || operator == Operator.LTE || operator == Operator.BETWEEN) && !endKeys.add(key))
                throw invalidRequest("More than one restriction was found for the end bound on %s", toCQLString(columns));
        }
    }

    private static boolean isEqualityWithExclusion(SimpleRestriction restriction, SimpleRestriction other)
    {
        return isMultiColumnExclusion(restriction) && other.isEQ() || restriction.isEQ() && isMultiColumnExclusion(other);
    }

    private static boolean isEqualityWithExclusion(List<SimpleRestriction> restrictions)
    {
        boolean hasEquality = false;
        boolean hasExclusion = false;
        for (SimpleRestriction restriction : restrictions)
        {
            hasEquality |= restriction.isEQ();
            hasExclusion |= isMultiColumnExclusion(restriction);
        }
        return hasEquality && hasExclusion;
    }

    private static boolean isMultiColumnExclusion(SimpleRestriction restriction)
    {
        return (restriction.operator() == Operator.NEQ || restriction.operator() == Operator.NOT_IN) && restriction.columns().size() > 1;
    }

    private static void checkSameFirstColumn(SimpleRestriction restriction, SimpleRestriction other)
    {
        ColumnMetadata firstColumn = restriction.firstColumn();
        ColumnMetadata otherFirstColumn = other.firstColumn();
        if (!firstColumn.equals(otherFirstColumn))
        {
            ColumnMetadata column = firstColumn.position() > otherFirstColumn.position() ? firstColumn
                                                                                         : otherFirstColumn;

            throw invalidRequest("Column \"%s\" cannot be restricted by two inequalities not starting with the same column",
                                 column.name);
        }
    }

    private static void checkOperator(SimpleRestriction restriction)
    {
        if (restriction.isColumnLevel() || restriction.isOnToken())
        {
            if (restriction.isEQ())
                throw invalidRequest("%s cannot be restricted by more than one relation if it includes an Equal",
                                      toCQLString(restriction.columns()));

            if (restriction.isIN())
                throw invalidRequest("%s cannot be restricted by more than one relation if it includes a IN",
                                     toCQLString(restriction.columns()));
            if (restriction.isANN())
                throw invalidRequest("%s cannot be restricted by more than one relation in an ANN ordering",
                                     toCQLString(restriction.columns()));
            if (restriction.operator() == Operator.BM25)
                throw invalidRequest("%s cannot be restricted by both BM25 and another relation",
                                     toCQLString(restriction.columns()));
        }
    }

    /**
     * Returns the columns that are specified within the 2 {@code Restrictions}.
     *
     * @param restriction the first restriction
     * @param other the other restriction
     * @return the columns that are specified within the 2 {@code Restrictions}.
     */
    private static Set<ColumnMetadata> getColumnsInCommons(Restriction restriction, Restriction other)
    {
        Set<ColumnMetadata> commons = new HashSet<>(restriction.columns());
        commons.retainAll(other.columns());
        return commons;
    }

    private static String toCQLString(Iterable<ColumnMetadata> columns)
    {
        StringBuilder builder = new StringBuilder();
        for (ColumnMetadata columnMetadata : columns)
        {
            if (builder.length() != 0)
                builder.append(" ,");
            builder.append(columnMetadata.name.toCQLString());
        }
        return builder.toString();
    }

    /**
     * Checks if the restriction operator is a CONTAINS, CONTAINS_KEY, NOT_CONTAINS, NOT_CONTAINS_KEY or is an equality on a map element.
     * @param restriction the restriction to check
     * @return {@code true} if the restriction operator is one of the contains operations, {@code false} otherwise.
     */
    private boolean isContains(SingleRestriction restriction)
    {
        return restriction instanceof SimpleRestriction && ((SimpleRestriction) restriction).isContains();
    }

    /**
     * Returns the number of {@code CONTAINS}, {@code CONTAINS_KEY}, {@code NOT_CONTAINS}, {@code NOT_CONTAINS_KEY}
     * and map equality restrictions composing this restriction.
     */
    int containsCount()
    {
        return containsCount;
    }

    @Override
    public boolean isContains()
    {
        return containsCount > 0;
    }

    @Override
    public boolean isAnalyzerMatches()
    {
        return restrictions.get(0).isAnalyzerMatches();
    }

    @Override
    public boolean isIndexBasedOrdering()
    {
        for (SimpleRestriction restriction : restrictions)
        {
            if (restriction.isIndexBasedOrdering())
                return true;
        }
        return false;
    }

    @Override
    public boolean isBoundedAnn()
    {
        for (SimpleRestriction restriction : restrictions)
        {
            if (restriction.isBoundedAnn())
                return true;
        }
        return false;
    }

    @Override
    public boolean isEQ() {
        return false; // For the moment we do not support merging EQ restriction with anything else.
    }

    @Override
    public boolean isIN()
    {
        return false; // For the moment we do not support merging IN restriction with anything else.
    }

    @Override
    public boolean isANN() {
        return false; // For the moment we do not support merging ANN restriction with anything else.
    }

    @Override
    public boolean isSlice()
    {
        return isSlice;
    }

    @Override
    public boolean isColumnLevel() {
        return false;
    }

    @Override
    public ColumnMetadata firstColumn()
    {
        return columns.get(0);
    }

    @Override
    public ColumnMetadata lastColumn()
    {
        return columns.get(columns.size() - 1);
    }

    @Override
    public List<ColumnMetadata> columns()
    {
        return columns;
    }

    @Override
    public void addFunctionsTo(List<Function> functions)
    {
        for (int i = 0, m = restrictions.size(); i < m; i++)
        {
            restrictions.get(i).addFunctionsTo(functions);
        }
    }

    @Override
    public boolean needsFilteringOrIndexing()
    {
        for (int i = 0, m = restrictions.size(); i < m; i++)
        {
            if (restrictions.get(i).needsFilteringOrIndexing())
                return true;
        }
        return false;
    }

    @Override
    public boolean needsFiltering(Index.Group indexGroup, IndexHints indexHints)
    {
        // multiple contains might require filtering on some indexes, since that is equivalent to a disjunction (or)
        boolean hasMultipleContains = containsCount > 1;

        for (Index index : indexGroup.getIndexes())
        {
            if (indexHints.excludes(index))
                continue;

            if (isSupportedBy(index) && !(hasMultipleContains && index.filtersMultipleContains()))
                return false;
        }

        return true;
    }

    /**
     * Checks if one of the merged restrictions is a multi-column slice, which no index can filter.
     */
    private boolean hasMultiColumnSlice()
    {
        for (SimpleRestriction restriction : restrictions)
        {
            if (restriction.isMultiColumn() && restriction.isSlice())
                return true;
        }
        return false;
    }

    @Override
    public Index findSupportingIndex(Iterable<Index> indexes, IndexHints indexHints)
    {
        if (hasMultiColumnSlice())
            return null;

        if (isIndexBasedOrdering())
        {
            List<Index> candidates = new ArrayList<>();
            indexes.forEach(candidates::add);
            return indexHints.getBestIndexFor(candidates, this::isSupportedBy, false).orElse(null);
        }

        for (int i = 0, m = restrictions.size(); i < m; i++)
        {
            Index index = restrictions.get(i).findSupportingIndex(indexes, indexHints);
            if (index != null)
                return index;
        }
        return null;
    }

    @Override
    public boolean isSupportedBy(Index index)
    {
        if (hasMultiColumnSlice())
            return false;

        // an index-based ordering needs an index that also supports the other restrictions on its column
        if (isIndexBasedOrdering())
        {
            for (SingleRestriction restriction : restrictions)
            {
                if (!restriction.isSupportedBy(index))
                    return false;
            }
            return true;
        }

        for (SingleRestriction restriction : restrictions)
        {
            if (restriction.isSupportedBy(index))
                return true;
        }
        return false;
    }

    @Override
    public List<ClusteringElements> values(FunctionContext context)
    {
        List<ClusteringElements> values = restrictions.get(0).values(context);
        for (int i = 1, m = restrictions.size(); i < m; i++)
        {
            values.retainAll(restrictions.get(i).values(context));
        }
        return values;
    }

    @Override
    public void restrict(RangeSet<ClusteringElements> rangeSet, FunctionContext context, IPartitioner partitioner)
    {
        for (int i = 0, m = restrictions.size(); i < m; i++)
        {
            restrictions.get(i).restrict(rangeSet, context, partitioner);
        }
    }

    @Override
    public void addToRowFilter(RowFilter.Builder filter,
                               IndexRegistry indexRegistry,
                               QueryOptions options,
                               ANNOptions annOptions,
                               IndexHints indexHints)
    {
        checkMapEntryBounds(options);
        for (int i = 0, m = restrictions.size(); i < m; i++)
        {
            restrictions.get(i).addToRowFilter(filter, indexRegistry, options, annOptions, indexHints);
        }
    }
}
