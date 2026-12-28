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
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.cql3.MarkerOrTerms;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Ordering.NullPlacement;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.Terms;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.statements.Bound;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.MultiClusteringBuilder;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.StringType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.serializers.ListSerializer;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkBindValueSet;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkNotNull;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

public abstract class SingleColumnRestriction implements SingleRestriction
{
    public static final String BM25_WITHOUT_TERMS_MESSAGE =
    "BM25 query must contain at least one term (perhaps your analyzer is discarding tokens you didn't expect)";
    public static final String INVALID_BM25_WEIGHT_MESSAGE = "The weight of column %s in ORDER BY BM25 must be a positive finite number";

    /**
     * The definition of the column to which apply the restriction.
     */
    protected final ColumnMetadata columnDef;

    public SingleColumnRestriction(ColumnMetadata columnDef)
    {
        this.columnDef = columnDef;
    }

    @Override
    public List<ColumnMetadata> getColumnDefs()
    {
        return Collections.singletonList(columnDef);
    }

    @Override
    public ColumnMetadata getFirstColumn()
    {
        return columnDef;
    }

    @Override
    public ColumnMetadata getLastColumn()
    {
        return columnDef;
    }

    @Override
    public boolean hasSupportingIndex(IndexRegistry indexRegistry, IndexHints indexHints)
    {
        return findSupportingIndex(indexRegistry, indexHints) != null;
    }

    @Nullable
    public Index findSupportingIndex(IndexRegistry indexRegistry, IndexHints indexHints)
    {
        return indexHints.getBestIndexFor(indexRegistry.listIndexes(), this::isSupportedBy, isContains()).orElse(null);
    }

    @Override
    public boolean needsFiltering(Index.Group indexGroup, IndexHints indexHints)
    {
        for (Index index : indexGroup.getIndexes())
        {
            if (indexHints.excludes(index))
                continue;

            if (isSupportedBy(index))
                return false;
        }

        return true;
    }

    @Override
    public final SingleRestriction mergeWith(SingleRestriction otherRestriction)
    {
        // We want to allow query like: b > ? AND (b,c) < (?, ?)
        if (otherRestriction.isMultiColumn() && canBeConvertedToMultiColumnRestriction())
        {
            return toMultiColumnRestriction().mergeWith(otherRestriction);
        }

        return doMergeWith(otherRestriction);
    }

    protected abstract SingleRestriction doMergeWith(SingleRestriction otherRestriction);

    /**
     * Converts this <code>SingleColumnRestriction</code> into a {@link MultiColumnRestriction}
     *
     * @return the <code>MultiColumnRestriction</code> corresponding to this
     */
    abstract MultiColumnRestriction toMultiColumnRestriction();

    /**
     * Checks if this <code>Restriction</code> can be converted into a {@link MultiColumnRestriction}
     *
     * @return <code>true</code> if this <code>Restriction</code> can be converted into a
     * {@link MultiColumnRestriction}, <code>false</code> otherwise.
     */
    boolean canBeConvertedToMultiColumnRestriction()
    {
        return true;
    }

    /**
     * Check if this type of restriction is supported by the specified index.
     *
     * @param index the secondary index
     * @return <code>true</code> this type of restriction is supported by the specified index,
     * <code>false</code> otherwise.
     */
    protected abstract boolean isSupportedBy(Index index);

    public static final class EQRestriction extends SingleColumnRestriction
    {
        public static final String CANNOT_BE_MERGED_ERROR = "%s cannot be restricted by more than one relation if it includes an Equal";

        private final Term term;

        public EQRestriction(ColumnMetadata columnDef, Term term)
        {
            super(columnDef);
            this.term = term;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            term.addFunctionsTo(functions);
        }

        @Override
        public boolean isEQ()
        {
            return true;
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            return new MultiColumnRestriction.EQRestriction(Collections.singletonList(columnDef), term);
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            filter.add(columnDef, Operator.EQ, term.bindAndGet(options));
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            List<MultiClusteringBuilder.ClusteringElements> element = Collections.singletonList(MultiClusteringBuilder.ClusteringElements.point(term.bindAndGet(options)));
            builder.extend(element, getColumnDefs());
            checkFalse(builder.containsNull(), "Invalid null value in condition for column %s", columnDef.name);
            checkFalse(builder.containsUnset(), "Invalid unset value for column %s", columnDef.name);
            return builder;
        }

        /**
         * The value of the column, as {@link #appendTo} would append it.
         */
        ByteBuffer value(QueryOptions options)
        {
            ByteBuffer value = term.bindAndGet(options);
            checkFalse(value == null, "Invalid null value in condition for column %s", columnDef.name);
            checkFalse(value == ByteBufferUtil.UNSET_BYTE_BUFFER, "Invalid unset value for column %s", columnDef.name);
            return value;
        }

        @Override
        public String toString()
        {
            return String.format("EQ(%s)", term);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            throw invalidRequest(CANNOT_BE_MERGED_ERROR, columnDef.name);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.EQ);
        }
    }

    public static class INRestriction extends SingleColumnRestriction
    {
        public static final String CANNOT_BE_MERGED_ERROR = "%s cannot be restricted by more than one relation if it includes a IN";
        protected final MarkerOrTerms terms;

        public INRestriction(ColumnMetadata columnDef, MarkerOrTerms terms)
        {
            super(columnDef);
            this.terms = terms;
        }

        @Override
        public final boolean isIN()
        {
            return true;
        }

        @Override
        public final SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            throw invalidRequest(CANNOT_BE_MERGED_ERROR, columnDef.name);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException("Cannot convert to multicolumn restriction");
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            List<ByteBuffer> values = this.terms.bindAndGet(options, columnDef.name);
            List<MultiClusteringBuilder.ClusteringElements> elements = new ArrayList<>(values.size());
            for (ByteBuffer value: values)
                elements.add(MultiClusteringBuilder.ClusteringElements.point(value));
            builder.extend(elements, getColumnDefs());
            checkFalse(builder.containsNull(), "Invalid null value in condition for column %s", columnDef.name);
            checkFalse(builder.containsUnset(), "Invalid unset value for column %s", columnDef.name);
            return builder;
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            List<ByteBuffer> values = this.terms.bindAndGet(options, columnDef.name);
            // A null element of a filtered IN matches no value, so it is left out, and an IN with only null elements
            // matches nothing. This includes a primary key column that is filtered rather than used to select the
            // partitions or the clustering, which rejects a null element (see appendTo).
            List<ByteBuffer> nonNullValues = new ArrayList<>(values.size());
            for (ByteBuffer v : values)
            {
                checkBindValueSet(v, "Invalid unset value for column %s", columnDef.name);
                if (v != null)
                    nonNullValues.add(v);
            }
            addToRowFilter(filter, nonNullValues);
        }

        /**
         * Adds the given bound values of this IN to the row filter.
         */
        protected void addToRowFilter(RowFilter.Builder filter, List<ByteBuffer> values)
        {
            filter.add(columnDef, Operator.IN, ListSerializer.pack(values, values.size()));
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            terms.addFunctionsTo(functions);
        }

        @Override
        public boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.IN);
        }

        /**
         * Returns this IN on a partition key column for a disjunction, where it compares whole values, so an index with
         * an analyzer doesn't serve it.
         */
        INRestriction comparingWholeKeys()
        {
            return new INRestriction(columnDef, terms)
            {
                @Override
                public boolean isSupportedBy(Index index)
                {
                    return !index.isAnalyzed() && super.isSupportedBy(index);
                }
            };
        }

        @Override
        public String toString()
        {
            return String.format("IN(%s)", terms);
        }
    }

    /**
     * The IN of a non-primary-key column whose analyzed index serves EQ as MATCH, as {@link AnalyzerMatchesRestriction}
     * is the EQ: the row filter gets the disjunction of the {@code :} of its values, which, as for EQ, a node without
     * the analyzer can't evaluate.
     */
    public static class AnalyzerMatchesINRestriction extends INRestriction
    {
        public AnalyzerMatchesINRestriction(ColumnMetadata columnDef, MarkerOrTerms terms)
        {
            super(columnDef, terms);
        }

        @Override
        public boolean shouldMerge(SingleRestriction other)
        {
            return !(other instanceof AnalyzerMatchesRestriction);
        }

        @Override
        protected void addToRowFilter(RowFilter.Builder filter, List<ByteBuffer> values)
        {
            // an IN without values matches no row, as the plain IN does
            if (values.isEmpty())
                super.addToRowFilter(filter, values);
            else
                filter.addDisjunction(columnDef, Operator.ANALYZER_MATCHES, values);
        }

        @Override
        public String toString()
        {
            return String.format("ANALYZER_MATCHES_IN(%s)", terms);
        }
    }

    public static class SliceRestriction extends SingleColumnRestriction
    {
        private final TermSlice slice;
        private final List<MarkerOrTerms> skippedValues; // values passed in NOT IN
        private final boolean normalized; // whether the bounds apply to NORMALIZED(column)

        private SliceRestriction(ColumnMetadata columnDef, TermSlice slice, List<MarkerOrTerms> skippedValues, boolean normalized)
        {
            super(columnDef);
            assert slice != null;
            assert skippedValues != null;
            this.slice = slice;
            this.skippedValues = skippedValues;
            this.normalized = normalized;
        }

        public static SliceRestriction fromBound(ColumnMetadata columnDef, Bound bound, boolean inclusive, Term term)
        {
            return fromBound(columnDef, bound, inclusive, term, false);
        }

        public static SliceRestriction fromBound(ColumnMetadata columnDef, Bound bound, boolean inclusive, Term term, boolean normalized)
        {
            TermSlice slice = TermSlice.newInstance(bound, inclusive, term);
            return new SliceRestriction(columnDef, slice, Collections.emptyList(), normalized);
        }

        public static SliceRestriction fromSkippedValues(ColumnMetadata columnDef, MarkerOrTerms skippedValues)
        {
            return new SliceRestriction(columnDef, TermSlice.UNBOUNDED, Collections.singletonList(skippedValues), false);
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            slice.addFunctionsTo(functions);
            for (MarkerOrTerms values : skippedValues)
                values.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            return new MultiColumnRestriction.SliceRestriction(Collections.singletonList(columnDef), slice, skippedValues);
        }

        @Override
        public boolean isSlice()
        {
            return true;
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean hasBound(Bound b)
        {
            return slice.hasBound(b);
        }

        @Override
        public MultiClusteringBuilder appendBoundTo(MultiClusteringBuilder builder, Bound bound, QueryOptions options)
        {
            Bound b = bound.reverseIfNeeded(getFirstColumn());

            List<MultiClusteringBuilder.ClusteringElements> toAdd = new ArrayList<>(skippedValues.size() + 1);
            if (hasBound(b))
            {
                ByteBuffer value = slice.bound(b).bindAndGet(options);
                checkBindValueSet(value, "Invalid unset value for column %s", columnDef.name);
                toAdd.add(MultiClusteringBuilder.ClusteringElements.bound(value, bound, slice.isInclusive(b)));
            }
            else
            {
                toAdd.add(bound.isStart() ? MultiClusteringBuilder.ClusteringElements.BOTTOM : MultiClusteringBuilder.ClusteringElements.TOP);
            }

            for (MarkerOrTerms markerOrTerms : skippedValues)
            {
                for (ByteBuffer value: markerOrTerms.bindAndGet(options, columnDef.name))
                {
                    checkBindValueSet(value, "Invalid unset value for column %s", columnDef.name);
                    toAdd.add(MultiClusteringBuilder.ClusteringElements.bound(value, bound, false));
                }
            }
            return builder.extend(toAdd, getColumnDefs());
        }

        @Override
        public boolean isInclusive(Bound b)
        {
            return slice.isInclusive(b);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            checkTrue(otherRestriction.isSlice(),
                      "Column \"%s\" cannot be restricted by both an equality and an inequality relation",
                      columnDef.name);

            SingleColumnRestriction.SliceRestriction otherSlice = (SingleColumnRestriction.SliceRestriction) otherRestriction;

            checkTrue(!hasAnyBound() || !otherSlice.hasAnyBound() || normalized == otherSlice.normalized,
                      "Cannot mix raw and NORMALIZED bounds on %s", columnDef.name);
            checkFalse(hasBound(Bound.START) && otherSlice.hasBound(Bound.START),
                       "More than one restriction was found for the start bound on %s", columnDef.name);

            checkFalse(hasBound(Bound.END) && otherSlice.hasBound(Bound.END),
                       "More than one restriction was found for the end bound on %s", columnDef.name);

            List<MarkerOrTerms> newSkippedValues = new ArrayList<>(skippedValues.size() + otherSlice.skippedValues.size());
            newSkippedValues.addAll(skippedValues);
            newSkippedValues.addAll(otherSlice.skippedValues);
            return new SliceRestriction(columnDef, slice.merge(otherSlice.slice), newSkippedValues, normalized || otherSlice.normalized);
        }

        private boolean hasAnyBound()
        {
            return hasBound(Bound.START) || hasBound(Bound.END);
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            for (Bound b : Bound.values())
                if (hasBound(b))
                {
                    Operator operator = slice.getIndexOperator(b);
                    filter.add(columnDef, normalized ? operator.normalizedSlice() : operator, slice.bound(b).bindAndGet(options));
                }

            for (MarkerOrTerms markerOrTerms : skippedValues)
            {
                for (ByteBuffer value : markerOrTerms.bindAndGet(options, columnDef.name))
                   filter.add(columnDef, Operator.NEQ, value);
            }
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            if (normalized)
            {
                for (Bound bound : Bound.values())
                    if (hasBound(bound) && !index.supportsExpression(columnDef, slice.getIndexOperator(bound).normalizedSlice()))
                        return false;
                return skippedValues.isEmpty() || index.supportsExpression(columnDef, Operator.NEQ);
            }
            boolean supportsSlice = slice.isSupportedBy(columnDef, index);
            boolean supportsNeq = index.supportsExpression(columnDef, Operator.NEQ);
            return  supportsSlice || !skippedValues.isEmpty() && supportsNeq;
        }

        @Override
        public String toString()
        {
            return String.format("SLICE{%s, NOT IN %s}", slice, skippedValues);
        }

    }

    /**
     * One or more slice restrictions on a column's map entries.
     * For a map column of type map&lt;text,int&gt; with name m, here are some examples of valid restrictions:
     * One restriction:                m['a'] > 1
     * Restrictions on different keys: m['a'] > 1 AND m['b'] < 2
     * Restrictions on same key:       m['a'] > 0 AND m['a'] < 2
     */
    public static class MapSliceRestriction extends SingleColumnRestriction
    {
        // Left is the map's key and right is the slice on the map's value.
        private final List<Pair<Term, TermSlice>> slices;

        public MapSliceRestriction(ColumnMetadata columnDef, Bound bound, boolean inclusive, Term key, Term value)
        {
            super(columnDef);
            slices = new ArrayList<>();
            slices.add(Pair.create(key, TermSlice.newInstance(bound, inclusive, value)));
        }

        private MapSliceRestriction(ColumnMetadata columnDef, List<Pair<Term, TermSlice>> slices)
        {
            super(columnDef);
            this.slices = slices;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            slices.forEach(slice -> {
                slice.left.addFunctionsTo(functions);
                slice.right.addFunctionsTo(functions);
            });
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            // MapSliceRestrictions are not supported on clustering columns.
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean hasBound(Bound b)
        {
            // Because a MapSliceRestriction can have multiple slices, we cannot implement this method.
            throw new UnsupportedOperationException("Bounds not well defined for map slice restrictions");
        }

        @Override
        public boolean isInclusive(Bound b)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            checkTrue(otherRestriction instanceof SingleColumnRestriction.MapSliceRestriction,
                      "Column \"%s\" cannot be restricted by both an inequality relation and \"%s\"",
                      columnDef.name, otherRestriction);

            MapSliceRestriction otherMapSlice = ((SingleColumnRestriction.MapSliceRestriction) otherRestriction);
            // Because the keys are not necessarily bound, we defer on making assertions about boundary violations
            // until we create the row filter.
            ArrayList<Pair<Term, TermSlice>> newSlices = new ArrayList<>(slices);
            newSlices.addAll(otherMapSlice.slices);
            return new MapSliceRestriction(columnDef, newSlices);
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            HashMap<ByteBuffer, TermSlice> map = new HashMap<ByteBuffer, TermSlice>();
            // First, we iterate through to verify that none of the slices create invalid ranges.
            // We can only do this now because this is the point when we can bind the map's key and
            // correctly compare them.
            for (Pair<Term, TermSlice> pair : slices)
            {
                final ByteBuffer key = pair.left.bindAndGet(options);
                final TermSlice otherSlice = pair.right();
                map.compute(key, (k, slice) -> {
                    if (slice == null)
                        return otherSlice;

                    // Validate that the bounds do not conflict
                    checkFalse(slice.hasBound(Bound.START) && otherSlice.hasBound(Bound.START),
                               "More than one restriction was found for the start bound on %s", columnDef.name);
                    checkFalse(slice.hasBound(Bound.END) && otherSlice.hasBound(Bound.END),
                               "More than one restriction was found for the end bound on %s", columnDef.name);
                    return slice.merge(otherSlice);
                });
            }
            // Now we can add the filters.
            for (Map.Entry<ByteBuffer, TermSlice> entry : map.entrySet())
            {
                TermSlice slice = entry.getValue();
                Term start = slice.bound(Bound.START);
                if (start != null)
                    filter.addMapComparison(columnDef,
                                            entry.getKey(),
                                            slice.isInclusive(Bound.START) ? Operator.GTE : Operator.GT,
                                            start.bindAndGet(options));
                Term end = slice.bound(Bound.END);
                if (end != null)
                    filter.addMapComparison(columnDef,
                                            entry.getKey(),
                                            slice.isInclusive(Bound.END) ? Operator.LTE : Operator.LT,
                                            end.bindAndGet(options));
            }
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            for (Pair<Term, TermSlice> slice : slices)
                if (!slice.right().isSupportedBy(columnDef, index))
                    return false;
            return true;
        }

        @Override
        public String toString()
        {
            return String.format("MAP_SLICE %s", slices);
        }
    }

    // This holds CONTAINS, CONTAINS_KEY, NOT CONTAINS, NOT CONTAINS KEY, map[key] = value, map[key] : value and
    // CONTAINS [KEY] LIKE or slice restrictions because we might want to have any combination of them.
    public static final class ContainsRestriction extends SingleColumnRestriction
    {
        public static final String MULTIPLE_INDEXES_WARNING = "Multiple indexes found for CONTAINS restriction on %s. " +
                                                              "Using not-analyzed index %s. You can use index hints to " +
                                                              "specify which index to use, as in SELECT ... WITH included_indexes={...}.";

        private final List<Term> values = new ArrayList<>(); // for CONTAINS
        private final List<Term> negativeValues = new ArrayList<>(); // for NOT_CONTAINS
        private final List<Term> keys = new ArrayList<>(); // for CONTAINS_KEY
        private final List<Term> negativeKeys = new ArrayList<>(); // for NOT_CONTAINS_KEY
        private final List<Term> entryKeys = new ArrayList<>(); // for map[key] = value
        private final List<Term> entryValues = new ArrayList<>(); // for map[key] = value
        private final List<Term> negativeEntryKeys = new ArrayList<>(); // for map[key] != value
        private final List<Term> negativeEntryValues = new ArrayList<>(); // for map[key] != value
        private final List<Term> entryMatchKeys = new ArrayList<>(); // for map[key] : value
        private final List<Term> entryMatchValues = new ArrayList<>(); // for map[key] : value
        private final List<ElementCondition> elementConditions = new ArrayList<>(); // for CONTAINS [KEY] LIKE and slices

        public ContainsRestriction(ColumnMetadata columnDef, Term t, boolean isKey, boolean isNot)
        {
            super(columnDef);
            if (isNot)
            {
                if (isKey)
                    negativeKeys.add(t);
                else
                    negativeValues.add(t);
            }
            else
            {
                if (isKey)
                    keys.add(t);
                else
                    values.add(t);
            }
        }

        public ContainsRestriction(ColumnMetadata columnDef, Term mapKey, Term mapValue, boolean isNot)
        {
            super(columnDef);
            if (isNot)
            {
                negativeEntryKeys.add(mapKey);
                negativeEntryValues.add(mapValue);
            }
            else
            {
                entryKeys.add(mapKey);
                entryValues.add(mapValue);
            }
        }

        private ContainsRestriction(ColumnMetadata columnDef)
        {
            super(columnDef);
        }

        /**
         * Returns a restriction of a map entry by an analyzer match: {@code map[key] : value}.
         */
        public static ContainsRestriction entryMatch(ColumnMetadata columnDef, Term mapKey, Term mapValue)
        {
            ContainsRestriction restriction = new ContainsRestriction(columnDef);
            restriction.entryMatchKeys.add(mapKey);
            restriction.entryMatchValues.add(mapValue);
            return restriction;
        }

        /**
         * Returns a restriction by a condition on the elements of the collection, or the keys of the map.
         *
         * @param operator an operator that is a {@link Operator#isContainsElement()}
         * @param escape the escape character of a LIKE pattern, {@code null} if there is none
         */
        public static ContainsRestriction element(ColumnMetadata columnDef, Operator operator, Term value, @Nullable Term escape)
        {
            ContainsRestriction restriction = new ContainsRestriction(columnDef);
            restriction.elementConditions.add(new ElementCondition(operator, value, escape));
            return restriction;
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        boolean canBeConvertedToMultiColumnRestriction()
        {
            return false;
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isContains()
        {
            return true;
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            checkTrue(otherRestriction.isContains(),
                      "Collection column %s can only be restricted by CONTAINS, CONTAINS KEY, or map-entry equality or match",
                      columnDef.name);

            SingleColumnRestriction.ContainsRestriction newContains = new ContainsRestriction(columnDef);
            copyKeysAndValues(this, newContains);
            copyKeysAndValues((ContainsRestriction) otherRestriction, newContains);

            return newContains;
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            for (ByteBuffer value : bindAndGet(values, options))
                filter.add(columnDef, Operator.CONTAINS, value);
            for (ByteBuffer key : bindAndGet(keys, options))
                filter.add(columnDef, Operator.CONTAINS_KEY, key);
            for (ByteBuffer value : bindAndGet(negativeValues, options))
                filter.add(columnDef, Operator.NOT_CONTAINS, value);
            for (ByteBuffer key : bindAndGet(negativeKeys, options))
                filter.add(columnDef, Operator.NOT_CONTAINS_KEY, key);

            List<ByteBuffer> eks = bindAndGet(entryKeys, options);
            List<ByteBuffer> evs = bindAndGet(entryValues, options);
            assert eks.size() == evs.size();
            for (int i = 0; i < eks.size(); i++)
                filter.addMapComparison(columnDef, eks.get(i), Operator.EQ, evs.get(i));

            List<ByteBuffer> neks = bindAndGet(negativeEntryKeys, options);
            List<ByteBuffer> nevs = bindAndGet(negativeEntryValues, options);
            assert neks.size() == nevs.size();
            for (int i = 0; i < neks.size(); i++)
                filter.addMapComparison(columnDef, neks.get(i), Operator.NEQ, nevs.get(i));

            List<ByteBuffer> emks = bindAndGet(entryMatchKeys, options);
            List<ByteBuffer> emvs = bindAndGet(entryMatchValues, options);
            assert emks.size() == emvs.size();
            for (int i = 0; i < emks.size(); i++)
                filter.addMapComparison(columnDef, emks.get(i), Operator.ANALYZER_MATCHES, emvs.get(i));

            for (ElementCondition condition : elementConditions)
            {
                if (condition.operator.elementOperator().isLike())
                {
                    // StatementRestrictions checks this for the WHERE clause, but not for the conditions of facets
                    if (!indexRegistry.getBestIndexFor(columnDef, condition.operator, indexHints).isPresent()
                        && !LikeRestriction.supportsElementFiltering(columnDef, condition.operator, indexRegistry))
                        throw invalidRequest(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_CONTAINS_LIKE_MESSAGE, condition.operator, columnDef);

                    ByteBuffer pattern = LikeRestriction.bindPattern(columnDef, Operator.LIKE, condition.value, condition.escape, options);
                    // the replicas filter the rows with the automaton of the pattern, so it must compile
                    LikePatterns.forPatternOperator(Operator.LIKE_MATCHES, pattern, columnDef.name);
                    filter.add(columnDef, condition.operator, pattern);
                }
                else
                {
                    filter.add(columnDef, condition.operator, condition.value.bindAndGet(options));
                }
            }
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            for (Operator operator : operators())
            {
                if (index.supportsExpression(columnDef, operator))
                    return true;
            }
            return false;
        }

        /**
         * With an analyzer match of a map entry, or a condition on the elements or keys, every condition must have an index
         * that serves it.
         */
        @Override
        public boolean needsFiltering(Index.Group indexGroup, IndexHints indexHints)
        {
            if (numberOfElementConditions() == 0)
                return super.needsFiltering(indexGroup, indexHints);

            for (Operator operator : operators())
            {
                boolean supported = false;
                for (Index index : indexGroup.getIndexes())
                    supported |= !indexHints.excludes(index) && index.supportsExpression(columnDef, operator);

                if (!supported)
                    return true;
            }
            return false;
        }

        private Set<Operator> operators()
        {
            Set<Operator> operators = EnumSet.noneOf(Operator.class);
            if (numberOfValues() > 0)
                operators.add(Operator.CONTAINS);
            if (numberOfKeys() > 0)
                operators.add(Operator.CONTAINS_KEY);
            if (numberOfNegativeValues() > 0)
                operators.add(Operator.NOT_CONTAINS);
            if (numberOfNegativeKeys() > 0)
                operators.add(Operator.NOT_CONTAINS_KEY);
            if (numberOfEntries() > 0)
                operators.add(Operator.EQ);
            if (numberOfNegativeEntries() > 0)
                operators.add(Operator.NEQ);
            if (!entryMatchKeys.isEmpty())
                operators.add(Operator.ANALYZER_MATCHES);
            for (ElementCondition condition : elementConditions)
                operators.add(condition.operator);
            return operators;
        }

        public boolean needsFiltering(Index.Group indexGroup)
        {
            // multiple contains might require filtering on some indexes, since that is equivalent to a disjunction (or)
            boolean hasMultipleContains = (numberOfValues() + numberOfKeys() + numberOfEntries()) > 1;

            for (Index index : indexGroup.getIndexes())
            {
                if (isSupportedBy(index) && !(hasMultipleContains && index.filtersMultipleContains()))
                    return false;
            }

            return true;
        }

        public int numberOfValues()
        {
            return values.size();
        }

        public int numberOfNegativeValues()
        {
            return negativeValues.size();
        }

        public int numberOfKeys()
        {
            return keys.size();
        }

        public int numberOfNegativeKeys()
        {
            return negativeKeys.size();
        }

        public int numberOfEntries()
        {
            return entryKeys.size();
        }

        public int numberOfNegativeEntries()
        {
            return negativeEntryKeys.size();
        }

        /**
         * @return the number of analyzer matches of map entries, and of conditions on the elements or keys
         */
        public int numberOfElementConditions()
        {
            return entryMatchKeys.size() + elementConditions.size();
        }

        @Override
        public Index findSupportingIndex(IndexRegistry indexRegistry, IndexHints indexHints)
        {
            Index bestIndex = super.findSupportingIndex(indexRegistry, indexHints);

            // If there is no index, or the best index is explicitly included by the user-provided hints,
            // we don't need to do anything but return the best index.
            if (bestIndex == null || indexHints.includes(bestIndex))
                return bestIndex;

            // If there are multiple supporting indexes, we prefer those without an analyzer (see CNDB-13925).
            // This is done by the call to findSupportingIndex() above, but we also check it here to throw a client warning.
            boolean hasNotAnalyzedIndex = false;
            boolean hasAnalyzedIndex = false;
            for (Index index : indexRegistry.listNotExcludedIndexes(indexHints))
            {
                if (isSupportedBy(index))
                {
                    if (index.isAnalyzed())
                        hasAnalyzedIndex = true;
                    else
                        hasNotAnalyzedIndex = true;
                }
            }

            // We use a client warning key so the warning is emitted just once per query.
            if (hasNotAnalyzedIndex && hasAnalyzedIndex)
            {
                String msg = String.format(MULTIPLE_INDEXES_WARNING, columnDef.name, bestIndex.getIndexMetadata().name);
                ClientWarn.instance.warn(msg, "multiple_indexes_for_contains_on_" + columnDef.name);
            }

            return bestIndex;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            Terms.addFunctions(values, functions);
            Terms.addFunctions(keys, functions);
            Terms.addFunctions(entryKeys, functions);
            Terms.addFunctions(entryValues, functions);

            Terms.addFunctions(negativeValues, functions);
            Terms.addFunctions(negativeKeys, functions);
            Terms.addFunctions(negativeEntryKeys, functions);
            Terms.addFunctions(negativeEntryValues, functions);

            Terms.addFunctions(entryMatchKeys, functions);
            Terms.addFunctions(entryMatchValues, functions);
            for (ElementCondition condition : elementConditions)
            {
                condition.value.addFunctionsTo(functions);
                if (condition.escape != null)
                    condition.escape.addFunctionsTo(functions);
            }
        }

        @Override
        public String toString()
        {
            String matches = entryMatchKeys.isEmpty() ? "" : String.format(", entryMatchKeys=%s, entryMatchValues=%s", entryMatchKeys, entryMatchValues);
            String elements = elementConditions.isEmpty() ? "" : String.format(", elements=%s", elementConditions);
            return String.format("CONTAINS(values=%s, keys=%s, entryKeys=%s, entryValues=%s%s%s)",
                                 values, keys, entryKeys, entryValues, matches, elements);
        }

        @Override
        public boolean hasBound(Bound b)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public MultiClusteringBuilder appendBoundTo(MultiClusteringBuilder builder, Bound bound, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isInclusive(Bound b)
        {
            throw new UnsupportedOperationException();
        }

        /**
         * Binds the query options to the specified terms and returns the resulting values.
         *
         * @param terms the terms
         * @param options the query options
         * @return the value resulting from binding the query options to the specified terms
         */
        private static List<ByteBuffer> bindAndGet(List<Term> terms, QueryOptions options)
        {
            List<ByteBuffer> buffers = new ArrayList<>(terms.size());
            for (Term value : terms)
                buffers.add(value.bindAndGet(options));
            return buffers;
        }

        /**
         * Copies the keys and value from the first <code>Contains</code> to the second one.
         *
         * @param from the <code>Contains</code> to copy from
         * @param to the <code>Contains</code> to copy to
         */
        private static void copyKeysAndValues(ContainsRestriction from, ContainsRestriction to)
        {
            to.values.addAll(from.values);
            to.negativeValues.addAll(from.negativeValues);
            to.keys.addAll(from.keys);
            to.negativeKeys.addAll(from.negativeKeys);
            to.entryKeys.addAll(from.entryKeys);
            to.entryValues.addAll(from.entryValues);
            to.negativeEntryKeys.addAll(from.negativeEntryKeys);
            to.negativeEntryValues.addAll(from.negativeEntryValues);
            to.entryMatchKeys.addAll(from.entryMatchKeys);
            to.entryMatchValues.addAll(from.entryMatchValues);
            to.elementConditions.addAll(from.elementConditions);
        }

        private static final class ElementCondition
        {
            private final Operator operator;
            private final Term value;
            @Nullable
            private final Term escape;

            private ElementCondition(Operator operator, Term value, @Nullable Term escape)
            {
                this.operator = operator;
                this.value = value;
                this.escape = escape;
            }

            @Override
            public String toString()
            {
                return operator + " " + value;
            }
        }

        public Index findSupportingIndex(IndexRegistry indexRegistry)
        {
            // if there are multiple supporting indexes, we prefer those without an analyzer (see CNDB-13925)
            Index notAnalyzedIndex = null;
            Index analyzedIndex = null;
            for (Index index : indexRegistry.listIndexes())
            {
                if (isSupportedBy(index))
                {
                    if (index.getAnalyzer(null).isPresent())
                        analyzedIndex = index;
                    else
                        notAnalyzedIndex = index;
                }
            }

            if (notAnalyzedIndex != null)
            {
                // We prefer the not analyzed index, but if there was also an analyzed index, we warn the user.
                // We use a client warning key so the warning is emitted just once per query.
                if (analyzedIndex != null)
                {
                    String msg = String.format(MULTIPLE_INDEXES_WARNING, columnDef.name, notAnalyzedIndex.getIndexMetadata().name);
                    ClientWarn.instance.warn(msg, "multiple_indexes_for_contains_on_" + columnDef.name);
                }
                return notAnalyzedIndex;
            }

            return analyzedIndex;
        }
    }


    public static final class NullRestriction extends SingleColumnRestriction
    {
        private final Operator operator;

        public NullRestriction(ColumnMetadata columnDef, Operator operator)
        {
            super(columnDef);
            this.operator = operator;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
        }

        @Override
        public boolean isNotNull()
        {
            return operator == Operator.IS_NOT;
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            return new MultiColumnRestriction.NotNullRestriction(Collections.singletonList(columnDef));
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            filter.add(columnDef, operator, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException("Cannot use IS NOT NULL restriction for slicing");
        }

        @Override
        public String toString()
        {
            return operator + " NULL";
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            throw invalidRequest("%s cannot be restricted by a relation if it includes an IS NOT NULL", columnDef.name);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, operator);
        }
    }

    public static final class LikeRestriction extends SingleColumnRestriction
    {
        public static final String LIKE_UNSUPPORTED_BY_NODES_MESSAGE =
        "LIKE restriction on column %s isn't supported while the query can contact nodes on a messaging version " +
        "below DS 22 (5.0.10): nodes %s may evaluate it with other LIKE semantics";

        /** The token of a {@code '%'} wildcard in {@link #tokenize}. */
        @VisibleForTesting
        static final int ANY_STRING = -1;
        /** The token of a {@code '_'} wildcard in {@link #tokenize}. */
        @VisibleForTesting
        static final int ANY_CHAR = -2;

        private final Operator operator;
        private final Term value;
        @Nullable
        private final Term modifier;

        public LikeRestriction(ColumnMetadata columnDef, Operator operator, Term value, @Nullable Term modifier)
        {
            super(columnDef);
            this.operator = operator;
            this.value = value;
            this.modifier = modifier;
        }

        /**
         * The receiver of the {@code ESCAPE} operand of a LIKE restriction on the given column.
         */
        public static ColumnSpecification escapeReceiver(ColumnMetadata columnDef)
        {
            return new ColumnSpecification(columnDef.ksName,
                                           columnDef.cfName,
                                           new ColumnIdentifier("escape(" + columnDef.name + ')', true),
                                           UTF8Type.instance);
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            value.addFunctionsTo(functions);
            if (modifier != null)
                modifier.addFunctionsTo(functions);
        }

        @Override
        public boolean isLIKE()
        {
            return operator.withoutNegation() != Operator.TOKEN_LIKE;
        }

        boolean isNegated()
        {
            return operator.isNegatedPattern();
        }

        @Override
        public boolean canBeConvertedToMultiColumnRestriction()
        {
            return false;
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            Operator patternOperator = operator.withoutNegation();
            if (patternOperator == Operator.TOKEN_LIKE)
            {
                RowFilter.SimpleExpression expression = filter.add(columnDef, operator, bindPattern(columnDef, operator, value, modifier, options));
                checkTrue(expression.analyzer() != null, "%s requires an analyzed index on %s", operator, columnDef.name);
                ByteBuffer normalized = expression.analyzer().queriedTokens().get(0);
                checkNotAnyString(operator, normalized);
                LikePatterns.forPatternOperator(patternOperator, normalized, columnDef.name);
                return;
            }

            if (patternOperator == Operator.REGEX || patternOperator == Operator.FUZZY)
            {
                if (!indexRegistry.getBestIndexFor(columnDef, operator, indexHints).isPresent() && !supportsFiltering(columnDef, indexRegistry))
                    throw invalidRequest("%s is not supported on column %s", operator, columnDef);

                ByteBuffer pattern = bindValue(columnDef, operator, value, options);
                if (patternOperator == Operator.FUZZY)
                    pattern = LikePatterns.fuzzyValue(pattern, bindMaxEdits(options), columnDef.name);

                RowFilter.SimpleExpression expression = filter.add(columnDef, operator, pattern);
                if (expression.analyzer() != null)
                    pattern = expression.analyzer().queriedTokens().get(0);
                LikePatterns.forPatternOperator(patternOperator, pattern, columnDef.name);
                return;
            }

            Pair<Operator, ByteBuffer> operation = makeSpecific(bindValue(columnDef, operator, value, options),
                                                                bindEscape(columnDef, operator, modifier, options));

            RowFilter.SimpleExpression expression = filter.add(columnDef,
                                                               isNegated() ? operation.left.negatedPattern() : operation.left,
                                                               operation.right);

            // Without a suitable index, the rows are filtered with the pattern (CASSANDRA-17198). StatementRestrictions
            // only lets that happen with ALLOW FILTERING, on string columns.
            if (!indexRegistry.getBestIndexFor(expression, indexHints).isPresent())
                checkTrue(supportsFiltering(columnDef, indexRegistry), "%s is only supported on properly indexed columns", expression);

            // whether an index serves it or not, the replicas filter the rows with the pattern; the nodes that don't
            // support a negation are checked with the whole filter (see RowFilter#validateForPeers)
            if (!isNegated())
                checkReplicasSupportLike(columnDef, options.getConsistency());

            // the rows are filtered with the automaton of a LIKE_MATCHES pattern: reject one that can't be compiled here
            // rather than on the replicas (an index searching with the automaton of a suffix or contains literal is
            // checked by its query plan, see StorageAttachedIndexQueryPlan#validate)
            if (operation.left == Operator.LIKE_MATCHES)
                LikePatterns.forPatternOperator(operation.left, operation.right, columnDef.name);
        }

        /**
         * Whether a LIKE restriction on the given column can be evaluated by filtering: string columns, as LIKE
         * patterns are matched against UTF-8 bytes, without an index with an analyzer, whose terms aren't the values.
         */
        public static boolean supportsFiltering(ColumnMetadata columnDef, IndexRegistry indexRegistry)
        {
            if (!(columnDef.type.unwrap() instanceof StringType))
                return false;
            for (Index index : indexRegistry.listIndexes())
            {
                if (index.isAnalyzed() && index.dependsOn(columnDef))
                    return false;
            }
            return true;
        }

        /**
         * Whether a {@code CONTAINS [KEY] LIKE} restriction on the given column can be evaluated by filtering: string
         * elements or keys, without an index with an analyzer on them.
         *
         * @param operator {@link Operator#CONTAINS_LIKE} or {@link Operator#CONTAINS_KEY_LIKE}
         */
        public static boolean supportsElementFiltering(ColumnMetadata columnDef, Operator operator, IndexRegistry indexRegistry)
        {
            boolean isKey = operator.isContainsKeyElement();
            CollectionType<?> type = (CollectionType<?>) columnDef.type.unwrap();
            AbstractType<?> elementType = isKey || type.kind == CollectionType.Kind.SET ? type.nameComparator() : type.valueComparator();
            if (!(elementType.unwrap() instanceof StringType))
                return false;
            for (Index index : indexRegistry.listIndexes())
            {
                if (index.isAnalyzed() && index.supportsExpression(columnDef, isKey ? Operator.CONTAINS_KEY : Operator.CONTAINS))
                    return false;
            }
            return true;
        }

        /**
         * Rejects a LIKE restriction on the given column while the read can contact a node below DS 22 (see
         * {@link DataStaxFeatureSupport#nodesNotSupporting}): such a node may evaluate the pattern with other
         * semantics, and return wrong rows.
         */
        private static void checkReplicasSupportLike(ColumnMetadata columnDef, ConsistencyLevel consistency)
        {
            Set<InetAddressAndPort> unsupported =
                DataStaxFeatureSupport.nodesNotSupporting(columnDef.ksName, consistency, MessagingService::isDataStax22OrLater);
            if (!unsupported.isEmpty())
                throw invalidRequest(LIKE_UNSUPPORTED_BY_NODES_MESSAGE, columnDef.name, unsupported);
        }

        private static ByteBuffer bindValue(ColumnMetadata columnDef, Operator operator, Term value, QueryOptions options)
        {
            ByteBuffer pattern = value.bindAndGet(options);
            if (pattern == null || pattern == ByteBufferUtil.UNSET_BYTE_BUFFER)
                throw invalidRequest("Invalid null or unset value for %s on column %s", operator, columnDef.name);
            return pattern;
        }

        /**
         * Returns the bound LIKE pattern in internal form (see {@link LikePatterns#ESCAPE}), whatever its wildcards.
         */
        static ByteBuffer bindPattern(ColumnMetadata columnDef, Operator operator, Term value, @Nullable Term escape, QueryOptions options)
        {
            int[] tokens = tokenize(operator, bindValue(columnDef, operator, value, options), bindEscape(columnDef, operator, escape, options));
            ByteBuffer pattern = toPattern(tokens, 0, tokens.length);
            checkNotAnyString(operator, pattern);
            return pattern;
        }

        private static void checkNotAnyString(Operator operator, ByteBuffer pattern)
        {
            checkFalse(!pattern.hasRemaining() || (pattern.remaining() == 1 && pattern.get(pattern.position()) == '%'),
                       "%s value can't be empty.", operator);
        }

        /**
         * Returns the operator that an index serves the given pattern in internal form with, and its value. A pattern
         * that is a literal and a trailing {@code '%'} is a prefix, and the others stay whole.
         */
        public static Pair<Operator, ByteBuffer> toIndexedPattern(ByteBuffer pattern)
        {
            Pair<Operator, ByteBuffer> specific = makeSpecific(pattern, ByteBufferUtil.bytes(String.valueOf(LikePatterns.ESCAPE)));
            return specific.left == Operator.LIKE_PREFIX ? specific : Pair.create(Operator.LIKE_MATCHES, pattern);
        }

        private int bindMaxEdits(QueryOptions options)
        {
            if (modifier == null)
                return LikePatterns.MAX_EDITS;

            ByteBuffer bound = modifier.bindAndGet(options);
            if (bound == null || bound == ByteBufferUtil.UNSET_BYTE_BUFFER || !bound.hasRemaining())
                throw invalidRequest("Invalid null, empty or unset edit limit for FUZZY on column %s", columnDef.name);
            return Int32Type.instance.compose(bound);
        }

        /**
         * Returns the UTF-8 bytes of the bound escape character, {@code null} if there is no {@code ESCAPE} clause.
         */
        @Nullable
        private static ByteBuffer bindEscape(ColumnMetadata columnDef, Operator operator, @Nullable Term escape, QueryOptions options)
        {
            if (escape == null)
                return null;

            ByteBuffer bound = escape.bindAndGet(options);
            if (bound == null || bound == ByteBufferUtil.UNSET_BYTE_BUFFER)
                throw invalidRequest("Invalid null or unset ESCAPE for %s on column %s", operator, columnDef.name);
            String escapeChar = UTF8Type.instance.compose(bound);
            if (escapeChar.codePointCount(0, escapeChar.length()) != 1)
                throw invalidRequest("ESCAPE for %s on column %s must be a single character, got '%s'",
                                     operator, columnDef.name, escapeChar);
            return bound;
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            // LIKE can be used with clustering columns, but as it doesn't
            // represent an actual clustering value, it can't be used in a
            // clustering filter.
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return operator.toString();
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            throw invalidRequest("%s cannot be restricted by more than one relation if it includes a %s", columnDef.name, operator);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, operator);
        }

        /**
         * Whether the restriction is a pattern that a single term of an analyzed value can match, so that several of them,
         * and matches of the column, can hold for different terms.
         */
        private static boolean isTermPattern(SingleRestriction restriction)
        {
            return restriction instanceof LikeRestriction && ((LikeRestriction) restriction).isTermPattern();
        }

        private boolean isTermPattern()
        {
            return operator == Operator.TOKEN_LIKE || operator == Operator.FUZZY;
        }

        @Override
        public boolean shouldMerge(SingleRestriction other)
        {
            // Each pattern may match a different token of the same value.
            return !isTermPattern() || !(isTermPattern(other) || other.isAnalyzerMatches());
        }

        @VisibleForTesting
        public static Pair<Operator, ByteBuffer> makeSpecific(ByteBuffer value)
        {
            return makeSpecific(value, null);
        }

        /**
         * As the specific subtype of LIKE (LIKE_PREFIX, LIKE_SUFFIX, LIKE_CONTAINS, LIKE_MATCHES) can only be
         * determined by examining the value, which in turn can only be known after binding, all LIKE restrictions
         * are initially created with the generic LIKE operator. This function takes the bound value and returns a
         * tuple of the inferred operator subtype and the value it applies to.
         * <p>
         * In a LIKE pattern, {@code '%'} matches any (possibly empty) character sequence and {@code '_'} matches
         * any single character. With an {@code ESCAPE} clause, the escape character followed by {@code '%'},
         * {@code '_'} or itself stands for that character literally; it can't be followed by anything else. Without
         * one, there is no escape character. Runs of leading and trailing {@code '%'} are trimmed, and the rest of
         * the pattern selects the operator:
         * <ul>
         *   <li>a rest that still contains a wildcard (e.g. {@code 'a%b'}, {@code 'a%b%'}, {@code '%a%b'},
         *   {@code 'a_'} or {@code '%a_b%'}) is a generic pattern: {@link Operator#LIKE_MATCHES} with the whole,
         *   untrimmed pattern in its internal form (see {@link LikePatterns#ESCAPE}), whose runs of {@code '%'} are
         *   collapsed into one (a run matches what a single wildcard does);</li>
         *   <li>otherwise the rest is a literal, which is unescaped, and leading/trailing wildcards select
         *   {@link Operator#LIKE_CONTAINS} ({@code '%a%'}), {@link Operator#LIKE_PREFIX} ({@code 'a%'}),
         *   {@link Operator#LIKE_SUFFIX} ({@code '%a'}) or, without wildcards, the exact match
         *   {@link Operator#LIKE_MATCHES} ({@code 'a'}, in its internal form too).</li>
         * </ul>
         * A pattern made only of {@code '%'} (or empty) is rejected.
         *
         * @param value the bound value for the LIKE operation
         * @param escape the UTF-8 bytes of the escape character, {@code null} if there is none
         * @return Pair containing the inferred LIKE subtype and the value it applies to
         */
        @VisibleForTesting
        public static Pair<Operator, ByteBuffer> makeSpecific(ByteBuffer value, @Nullable ByteBuffer escape)
        {
            int[] tokens = tokenize(Operator.LIKE, value, escape);
            int end = tokens.length;
            int beginIndex = 0;
            while (beginIndex < end && tokens[beginIndex] == ANY_STRING)
                beginIndex++;
            if (beginIndex == end)
                throw invalidRequest("LIKE value can't be empty.");
            int endIndex = end;
            while (tokens[endIndex - 1] == ANY_STRING)
                endIndex--;

            boolean leadingWildcard = beginIndex > 0;
            boolean trailingWildcard = endIndex < end;
            boolean innerWildcard = false;
            for (int i = beginIndex; i < endIndex && !innerWildcard; i++)
                innerWildcard |= tokens[i] < 0;

            // a generic pattern: the operator applies to the whole pattern
            if (innerWildcard)
                return Pair.create(Operator.LIKE_MATCHES, toPattern(tokens, 0, end));

            if (leadingWildcard && trailingWildcard)
                return Pair.create(Operator.LIKE_CONTAINS, toLiteral(tokens, beginIndex, endIndex));
            if (trailingWildcard)
                return Pair.create(Operator.LIKE_PREFIX, toLiteral(tokens, beginIndex, endIndex));
            if (leadingWildcard)
                return Pair.create(Operator.LIKE_SUFFIX, toLiteral(tokens, beginIndex, endIndex));
            return Pair.create(Operator.LIKE_MATCHES, toPattern(tokens, beginIndex, endIndex));
        }

        /**
         * Splits a LIKE pattern into its wildcards ({@link #ANY_STRING}, {@link #ANY_CHAR}) and literal bytes
         * (0 to 255), resolving the escapes. {@code '%'}, {@code '_'} and the escape character are whole UTF-8
         * characters, so comparing bytes never matches part of a multibyte character. The operator is only used in
         * error messages.
         */
        @VisibleForTesting
        static int[] tokenize(Operator operator, ByteBuffer value, @Nullable ByteBuffer escape)
        {
            int[] tokens = new int[value.remaining()];
            int count = 0;
            int i = value.position();
            while (i < value.limit())
            {
                if (escape != null && startsWith(value, i, escape))
                {
                    i += escape.remaining();
                    if (i >= value.limit())
                        throw invalidRequest("%s pattern can't end with its escape character", operator);
                    if (value.get(i) == '%' || value.get(i) == '_')
                    {
                        tokens[count++] = value.get(i++);
                    }
                    else if (startsWith(value, i, escape))
                    {
                        for (int j = escape.position(); j < escape.limit(); j++)
                            tokens[count++] = escape.get(j) & 0xFF;
                        i += escape.remaining();
                    }
                    else
                    {
                        throw invalidRequest("The escape character of a %s pattern must be followed by '%%', '_' or itself", operator);
                    }
                    continue;
                }

                byte b = value.get(i++);
                switch (b)
                {
                    case '%':
                        tokens[count++] = ANY_STRING;
                        break;
                    case '_':
                        tokens[count++] = ANY_CHAR;
                        break;
                    default:
                        tokens[count++] = b & 0xFF;
                }
            }
            return Arrays.copyOf(tokens, count);
        }

        private static boolean startsWith(ByteBuffer value, int index, ByteBuffer prefix)
        {
            if (value.limit() - index < prefix.remaining())
                return false;
            for (int j = 0; j < prefix.remaining(); j++)
            {
                if (value.get(index + j) != prefix.get(prefix.position() + j))
                    return false;
            }
            return true;
        }

        /**
         * Returns the literal bytes of the given wildcard-free tokens.
         */
        private static ByteBuffer toLiteral(int[] tokens, int from, int to)
        {
            ByteBuffer literal = ByteBuffer.allocate(to - from);
            for (int i = from; i < to; i++)
                literal.put((byte) tokens[i]);
            literal.flip();
            return literal;
        }

        /**
         * Returns the given tokens as a pattern in internal form: {@code '%'} and {@code '_'} are the wildcards,
         * {@link LikePatterns#ESCAPE} escapes their literal occurrences and its own, and runs of {@code '%'} are
         * collapsed into one.
         */
        private static ByteBuffer toPattern(int[] tokens, int from, int to)
        {
            ByteBuffer pattern = ByteBuffer.allocate(2 * (to - from));
            for (int i = from; i < to; i++)
            {
                int token = tokens[i];
                if (token == ANY_STRING)
                {
                    if (i == from || tokens[i - 1] != ANY_STRING)
                        pattern.put((byte) '%');
                }
                else if (token == ANY_CHAR)
                {
                    pattern.put((byte) '_');
                }
                else
                {
                    if (token == '%' || token == '_' || token == LikePatterns.ESCAPE)
                        pattern.put((byte) LikePatterns.ESCAPE);
                    pattern.put((byte) token);
                }
            }
            pattern.flip();
            return pattern;
        }
    }

    /**
     * For now, index based ordering is represented as a restriction.
     */
    public static final class OrderRestriction extends SingleColumnRestriction
    {
        private final SingleColumnRestriction otherRestriction;
        private final Operator direction;

        private final NullPlacement nulls;

        // The orderings of the columns that follow this one in the ORDER BY clause, which don't need an index
        private final List<OrderRestriction> tieBreakers;

        public OrderRestriction(ColumnMetadata columnDef, Operator direction, NullPlacement nulls, List<OrderRestriction> tieBreakers)
        {
            this(columnDef, null, direction, nulls, tieBreakers);
        }

        private OrderRestriction(ColumnMetadata columnDef,
                                 SingleColumnRestriction otherRestriction,
                                 Operator direction,
                                 NullPlacement nulls,
                                 List<OrderRestriction> tieBreakers)
        {
            super(columnDef);
            this.nulls = nulls;
            this.tieBreakers = tieBreakers;
            this.otherRestriction = otherRestriction;
            this.direction = direction;

            if (direction.termOperator() != Operator.ORDER_BY_ASC && direction.termOperator() != Operator.ORDER_BY_DESC)
                throw new IllegalArgumentException("Ordering restriction must be ASC or DESC");
        }

        public Operator getDirection()
        {
            return direction;
        }

        public List<OrderRestriction> getTieBreakers()
        {
            return tieBreakers;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            if (otherRestriction != null)
                otherRestriction.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            List<RowFilter.Expression> expressions = new ArrayList<>(tieBreakers.size());
            for (OrderRestriction tieBreaker : tieBreakers)
                expressions.add(new RowFilter.SimpleExpression(tieBreaker.columnDef, tieBreaker.direction, tieBreaker.nulls.encode(), null, null));
            filter.addOrdering(columnDef, direction, nulls.encode(), expressions);
            if (otherRestriction != null)
                otherRestriction.addToRowFilter(filter, indexRegistry, options, annOptions, indexHints);
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            StringBuilder sb = new StringBuilder("ORDER BY ").append(orderingToString());
            for (OrderRestriction tieBreaker : tieBreakers)
                sb.append(", ").append(tieBreaker.orderingToString());
            return sb.toString();
        }

        private String orderingToString()
        {
            return String.format("%s %s%s", columnDef.name, direction, nulls.suffix());
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            if (!(otherRestriction instanceof SingleColumnRestriction))
                throw invalidRequest("%s cannot be restricted by both ORDER BY and %s",
                                     columnDef.name,
                                     otherRestriction.toString());
            var otherSingleColumnRestriction = (SingleColumnRestriction) otherRestriction;
            if (this.otherRestriction == null)
                return new OrderRestriction(columnDef, otherSingleColumnRestriction, direction, nulls, tieBreakers);
            var mergedOtherRestriction = this.otherRestriction.doMergeWith(otherSingleColumnRestriction);
            return new OrderRestriction(columnDef, (SingleColumnRestriction) mergedOtherRestriction, direction, nulls, tieBreakers);
        }

        @Override
        public boolean shouldMerge(SingleRestriction other)
        {
            return otherRestriction == null || otherRestriction.shouldMerge(other);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, direction)
                   && (otherRestriction == null || otherRestriction.isSupportedBy(index));
        }

        @Override
        public boolean isIndexBasedOrdering()
        {
            return true;
        }
    }

    public static final class AnnRestriction extends SingleColumnRestriction
    {
        private final Term value;
        // This is the only kind of restriction that can be merged into an AnnRestriction because all Ann
        // are on vector columns, and the only other valid restriction on vector columns is BOUNDED_ANN.
        private final BoundedAnnRestriction boundedAnnRestriction;

        public AnnRestriction(ColumnMetadata columnDef, Term value)
        {
            this(columnDef, value, null);
        }

        private AnnRestriction(ColumnMetadata columnDef, Term value, BoundedAnnRestriction boundedAnnRestriction)
        {
            super(columnDef);
            this.value = value;
            this.boundedAnnRestriction = boundedAnnRestriction;
        }

        public ByteBuffer value(QueryOptions options)
        {
            return value.bindAndGet(options);
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            value.addFunctionsTo(functions);
            if (boundedAnnRestriction != null)
                boundedAnnRestriction.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            filter.addANNExpression(columnDef, value.bindAndGet(options), annOptions);
            if (boundedAnnRestriction != null)
                boundedAnnRestriction.addToRowFilter(filter, indexRegistry, options, annOptions, indexHints);
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format("ANN(%s)", value);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            if (otherRestriction.isIndexBasedOrdering())
                throw invalidRequest("%s cannot be restricted by multiple ANN restrictions", columnDef.name);

            if (!otherRestriction.isBoundedAnn())
                throw invalidRequest("%s cannot be restricted by both BOUNDED_ANN and %s", columnDef.name, otherRestriction.toString());

            if (boundedAnnRestriction == null)
                return new AnnRestriction(columnDef, value, (BoundedAnnRestriction) otherRestriction);

            var mergedAnnRestriction = boundedAnnRestriction.doMergeWith(otherRestriction);
            return new AnnRestriction(columnDef, value, (BoundedAnnRestriction) mergedAnnRestriction);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.ANN) && (boundedAnnRestriction == null || boundedAnnRestriction.isSupportedBy(index));
        }

        @Override
        public boolean isIndexBasedOrdering()
        {
            return true;
        }

        @Override
        public boolean isBoundedAnn()
        {
            return boundedAnnRestriction != null;
        }
    }

    public static final class Bm25Restriction extends SingleColumnRestriction
    {
        private final Term value;

        public Bm25Restriction(ColumnMetadata columnDef, Term value)
        {
            super(columnDef);
            this.value = value;
        }

        public ByteBuffer value(QueryOptions options)
        {
            return value.bindAndGet(options);
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            value.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            var index = findSupportingIndex(indexRegistry, indexHints);
            var valueBytes = value.bindAndGet(options);
            var terms = index.getAnalyzer(valueBytes).get().queriedTokens();
            if (terms.isEmpty())
                throw invalidRequest(BM25_WITHOUT_TERMS_MESSAGE);
            filter.add(columnDef, Operator.BM25, valueBytes);
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format("BM25(%s)", value);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            throw invalidRequest("%s cannot be restricted by both BM25 and %s", columnDef.name, otherRestriction.toString());
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.BM25);
        }

        @Override
        public boolean isIndexBasedOrdering()
        {
            return true;
        }

        @Override
        public boolean shouldMerge(SingleRestriction other)
        {
            // we don't want to merge MATCH restrictions, nor an IN of them, nor TOKEN_LIKE and FUZZY, with ORDER BY BM25
            // so shouldMerge = false for that scenario, and true for others
            // (because even though we can't meaningfully merge with others, we want doMergeWith to be called to throw)
            //
            // (Note that because ORDER BY is processed before WHERE, we only need this check in the BM25 class)
            return !other.isAnalyzerMatches() && !(other instanceof AnalyzerMatchesINRestriction) && !LikeRestriction.isTermPattern(other);
        }
    }

    /**
     * The BM25 ordering by several columns. It is a restriction of the first one, and separate from those that the WHERE
     * clause has on any of them.
     */
    public static final class MultiColumnBm25Restriction extends SingleColumnRestriction
    {
        private final List<ColumnMetadata> columns;
        // Null for the columns without a weight
        private final List<Term> weights;
        private final Term value;

        public MultiColumnBm25Restriction(List<ColumnMetadata> columns, List<Term> weights, Term value)
        {
            super(columns.get(0));
            this.columns = columns;
            this.weights = weights;
            this.value = value;
        }

        public List<ColumnMetadata> getOrderingColumns()
        {
            return columns;
        }

        /**
         * Returns a column that no index can order by BM25, or {@code null} if there is none.
         */
        @Nullable
        public ColumnMetadata findUnsupportedColumn(IndexRegistry indexRegistry, IndexHints indexHints)
        {
            for (ColumnMetadata column : columns)
                if (indexRegistry.getBestIndexFor(column, Operator.BM25, indexHints).isEmpty())
                    return column;
            return null;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            for (Term weight : weights)
                if (weight != null)
                    weight.addFunctionsTo(functions);
            value.addFunctionsTo(functions);
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            ByteBuffer query = value.bindAndGet(options);
            checkNotNull(query, "Unsupported null value for column %s", columnDef.name);
            checkBindValueSet(query, "Unsupported unset value for column %s", columnDef.name);

            float[] bound = new float[columns.size()];
            List<RowFilter.Expression> expressions = new ArrayList<>(bound.length);
            boolean hasTerms = false;
            for (int i = 0; i < bound.length; i++)
            {
                ColumnMetadata column = columns.get(i);
                bound[i] = bindWeight(column, weights.get(i), options);
                validateQuery(column, query);
                Index index = indexRegistry.getBestIndexFor(column, Operator.BM25, indexHints)
                                           .orElseThrow(() -> invalidRequest(StatementRestrictions.BM25_ORDERING_REQUIRES_ANALYZED_INDEX_MESSAGE, column));
                Index.Analyzer analyzer = index.getAnalyzer(query).get();
                hasTerms |= !analyzer.queriedTokens().isEmpty();
                expressions.add(new RowFilter.SimpleExpression(column, Operator.BM25, query, analyzer, null));
            }
            checkTrue(hasTerms, BM25_WITHOUT_TERMS_MESSAGE);
            filter.add(new RowFilter.MultiColumnBm25Expression(expressions, bound));
        }

        // The query is bound as text, which isn't always valid for an ascii column.
        private static void validateQuery(ColumnMetadata column, ByteBuffer query)
        {
            try
            {
                column.type.validate(query);
            }
            catch (MarshalException e)
            {
                throw new InvalidRequestException(e.getMessage());
            }
        }

        private static float bindWeight(ColumnMetadata column, @Nullable Term term, QueryOptions options)
        {
            if (term == null)
                return RowFilter.MultiColumnBm25Expression.DEFAULT_WEIGHT;

            ByteBuffer bytes = term.bindAndGet(options);
            checkTrue(bytes != null && bytes != ByteBufferUtil.UNSET_BYTE_BUFFER && bytes.hasRemaining(), INVALID_BM25_WEIGHT_MESSAGE, column);
            float weight = FloatType.instance.compose(bytes);
            checkTrue(weight > 0 && Float.isFinite(weight), INVALID_BM25_WEIGHT_MESSAGE, column);
            return weight;
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format("BM25(%s, %s)", columns, value);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.BM25);
        }

        @Override
        public boolean isIndexBasedOrdering()
        {
            return true;
        }

        @Override
        public boolean shouldMerge(SingleRestriction other)
        {
            return false;
        }
    }

    /**
     * A Bounded ANN Restriction is one that uses a similarity score as the limiting factor for ANN instead of a number
     * of results.
     */
    public static final class BoundedAnnRestriction extends SingleColumnRestriction
    {
        private final Term value;
        private final Term distance;
        private final boolean isInclusive;

        public BoundedAnnRestriction(ColumnMetadata columnDef, Term value, Term distance, boolean isInclusive)
        {
            super(columnDef);
            this.value = value;
            this.distance = distance;
            this.isInclusive = isInclusive;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            value.addFunctionsTo(functions);
            distance.addFunctionsTo(functions);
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
            filter.addGeoDistanceExpression(columnDef, value.bindAndGet(options), isInclusive ? Operator.LTE : Operator.LT, distance.bindAndGet(options));
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format("BOUNDED_ANN(%s)", value);
        }

        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            if (!otherRestriction.isBoundedAnn())
                throw invalidRequest("%s cannot be restricted by both BOUNDED_ANN and %s", columnDef.name, otherRestriction.toString());
            throw invalidRequest("%s cannot be restricted by multiple BOUNDED_ANN restrictions", columnDef.name, otherRestriction.toString());
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, Operator.BOUNDED_ANN);
        }

        @Override
        public boolean isBoundedAnn()
        {
            return true;
        }
    }

    public static final class AnalyzerMatchesRestriction extends SingleColumnRestriction
    {
        public static final String CANNOT_BE_MERGED_ERROR = "%s cannot be restricted by other operators if it includes analyzer match (:)";
        public static final String CANNOT_BE_RESTRICTED_BY_CLUSTERING_ERROR =
        "Cannot restrict column '%s' by analyzer match (:) because it is a clustering column. Equals (=) can be used " +
        "instead of match, but it will produce incomplete results due to clustering column post filtering.";

        private final List<Term> values;

        private final Operator operator;

        public AnalyzerMatchesRestriction(ColumnMetadata columnDef, Term value)
        {
            this(columnDef, value, Operator.ANALYZER_MATCHES);
        }

        public AnalyzerMatchesRestriction(ColumnMetadata columnDef, Term value, Operator operator)
        {
            this(columnDef, Collections.singletonList(value), operator);
        }

        private AnalyzerMatchesRestriction(ColumnMetadata columnDef, List<Term> values, Operator operator)
        {
            super(columnDef);
            this.operator = operator;
            // If we don't fail here, we would alternatively fail with the call to this::appendTo, which produces
            // an unhelpful error message.
            if (columnDef.isClusteringColumn())
                throw invalidRequest(CANNOT_BE_RESTRICTED_BY_CLUSTERING_ERROR, columnDef.name);
            this.values = values;
        }

        @Override
        public boolean isAnalyzerMatches()
        {
            return true;
        }

        @Override
        public boolean shouldMerge(SingleRestriction other)
        {
            // an IN is a disjunction of matches, so it stays a restriction of its own
            return !(other instanceof AnalyzerMatchesINRestriction) && !LikeRestriction.isTermPattern(other);
        }

        boolean isNegated()
        {
            return operator == Operator.NOT_ANALYZER_MATCHES;
        }

        List<Term> getValues()
        {
            return values;
        }

        @Override
        public void addFunctionsTo(List<Function> functions)
        {
            for (Term value : values)
            {
                value.addFunctionsTo(functions);
            }
        }

        @Override
        MultiColumnRestriction toMultiColumnRestriction()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addToRowFilter(RowFilter.Builder filter,
                                   IndexRegistry indexRegistry,
                                   QueryOptions options,
                                   ANNOptions annOptions,
                                   IndexHints indexHints)
        {
            for (Term value : values)
            {
                filter.add(columnDef, operator, value.bindAndGet(options));
            }
        }

        @Override
        public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString()
        {
            return String.format(isNegated() ? "NOT ANALYZER_MATCHES(%s)" : "ANALYZER_MATCHES(%s)", values);
        }

        /**
         * Merges this restriction with another restriction. Only called for conjuctive restrictions.
         */
        @Override
        public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
        {
            if (!otherRestriction.isAnalyzerMatches())
                throw invalidRequest(CANNOT_BE_MERGED_ERROR, columnDef.name);

            List<Term> otherValues = otherRestriction instanceof AnalyzerMatchesRestriction
                                   ? ((AnalyzerMatchesRestriction) otherRestriction).getValues()
                                   : List.of(((EQRestriction) otherRestriction).term);
            List<Term> newValues = new ArrayList<>(values.size() + otherValues.size());
            newValues.addAll(values);
            newValues.addAll(otherValues);
            return new AnalyzerMatchesRestriction(columnDef, newValues, operator);
        }

        @Override
        protected boolean isSupportedBy(Index index)
        {
            return index.supportsExpression(columnDef, operator);
        }
    }
}
