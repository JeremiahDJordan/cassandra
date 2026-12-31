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
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.db.MultiClusteringBuilder;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.plan.TopKProcessor;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * Ordering restriction for multi-column weighted BM25 queries:
 * {@code ORDER BY (col1 ^ w1, col2 ^ w2, ...) BM25 OF value}.
 */
public final class MultiColumnBm25Restriction extends SingleColumnRestriction
{
    private final List<ColumnMetadata> columns;
    private final List<Term> weights;
    private final Term queryValue;

    public MultiColumnBm25Restriction(List<ColumnMetadata> columns, List<Term> weights, Term queryValue)
    {
        super(columns.get(0));
        this.columns = columns;
        this.weights = weights;
        this.queryValue = queryValue;
    }

    @Override
    public List<ColumnMetadata> getColumnDefs()
    {
        return columns;
    }

    @Override
    public ColumnMetadata getFirstColumn()
    {
        return columns.get(0);
    }

    @Override
    public ColumnMetadata getLastColumn()
    {
        return columns.get(columns.size() - 1);
    }

    @Override
    public void addFunctionsTo(List<Function> functions)
    {
        queryValue.addFunctionsTo(functions);
        for (Term weight : weights)
        {
            if (weight != null)
                weight.addFunctionsTo(functions);
        }
    }

    @Override
    MultiColumnRestriction toMultiColumnRestriction()
    {
        throw new UnsupportedOperationException();
    }

    @Nullable
    public ColumnMetadata firstUnsupportedColumn(IndexRegistry indexRegistry, IndexHints indexHints)
    {
        for (ColumnMetadata column : columns)
        {
            if (findSupportingIndex(column, indexRegistry, indexHints) == null)
                return column;
        }
        return null;
    }

    @Nullable
    private static Index findSupportingIndex(ColumnMetadata column, IndexRegistry indexRegistry, IndexHints indexHints)
    {
        return indexHints.getBestIndexFor(indexRegistry.listIndexes(),
                                          index -> index.supportsExpression(column, Operator.BM25),
                                          false)
                         .orElse(null);
    }

    @Override
    public boolean hasSupportingIndex(IndexRegistry indexRegistry, IndexHints indexHints)
    {
        return firstUnsupportedColumn(indexRegistry, indexHints) == null;
    }

    @Override
    public boolean needsFiltering(Index.Group indexGroup, IndexHints indexHints)
    {
        for (ColumnMetadata column : columns)
        {
            boolean supported = indexHints.getBestIndexFor(indexGroup.getIndexes(),
                                                           index -> index.supportsExpression(column, Operator.BM25),
                                                           false)
                                          .isPresent();
            if (!supported)
                return true;
        }
        return false;
    }

    @Override
    public void addToRowFilter(RowFilter.Builder filter,
                               IndexRegistry indexRegistry,
                               QueryOptions options,
                               ANNOptions annOptions,
                               IndexHints indexHints)
    {
        ByteBuffer valueBytes = queryValue.bindAndGet(options);
        if (valueBytes == null)
            throw invalidRequest("Unsupported null value for BM25 ordering");
        if (valueBytes == ByteBufferUtil.UNSET_BYTE_BUFFER)
            throw invalidRequest("Unsupported unset value for BM25 ordering");
        if (valueBytes.remaining() > FBUtilities.MAX_UNSIGNED_SHORT)
            throw invalidRequest(StorageAttachedIndex.QUERY_VALUE_TOO_LARGE_ERROR_MESSAGE,
                                 "Query value",
                                 columns.get(0).name,
                                 valueBytes.remaining(),
                                 FBUtilities.MAX_UNSIGNED_SHORT);

        float[] boundWeights = new float[columns.size()];
        int analyzedTermCount = 0;
        for (int i = 0; i < columns.size(); i++)
        {
            ColumnMetadata column = columns.get(i);
            Term weightTerm = weights.get(i);
            if (weightTerm == null)
            {
                boundWeights[i] = 1.0f;
            }
            else
            {
                ByteBuffer weightBytes = weightTerm.bindAndGet(options);
                if (weightBytes == null)
                    throw invalidRequest("BM25 column weight for %s cannot be null", column.name);
                if (weightBytes == ByteBufferUtil.UNSET_BYTE_BUFFER)
                    throw invalidRequest("BM25 column weight for %s cannot be unset", column.name);
                float weight = FloatType.instance.compose(weightBytes);
                if (!(weight >= TextQuery.MIN_WEIGHT && weight <= TextQuery.MAX_WEIGHT))
                    throw invalidRequest("BM25 column weight for %s must be between %s and %s, got %s",
                                         column.name, TextQuery.MIN_WEIGHT, TextQuery.MAX_WEIGHT, weight);
                boundWeights[i] = weight;
            }

            Index index = findSupportingIndex(column, indexRegistry, indexHints);
            if (index == null)
                throw invalidRequest(TopKProcessor.INDEX_MAY_HAVE_BEEN_DROPPED);
            analyzedTermCount += index.getAnalyzer(valueBytes).get().queriedTokens().size();
        }

        if (analyzedTermCount == 0)
            throw invalidRequest("BM25 query must contain at least one term (perhaps your analyzer is discarding tokens you didn't expect)");

        filter.addMultiColumnBm25(columns, boundWeights, valueBytes, analyzedTermCount);
    }

    @Override
    public MultiClusteringBuilder appendTo(MultiClusteringBuilder builder, QueryOptions options)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public String toString()
    {
        return String.format("BM25(%s, %s)", columns, queryValue);
    }

    @Override
    public SingleRestriction doMergeWith(SingleRestriction otherRestriction)
    {
        throw invalidRequest("BM25 ordering cannot be combined with %s", otherRestriction.toString());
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
        return !other.isAnalyzerMatches()
               && !(other instanceof AnalyzerMatchesINRestriction)
               && !LikeRestriction.isTermPattern(other);
    }
}
