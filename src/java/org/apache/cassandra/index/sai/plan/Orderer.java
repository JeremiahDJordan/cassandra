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

package org.apache.cassandra.index.sai.plan;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Ordering.NullPlacement;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.RedactionUtil;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.index.sai.utils.DocBm25Stats;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.IndexMetadata;

import static org.apache.cassandra.index.sai.disk.v3.V3OnDiskFormat.JVECTOR_USE_PRUNING_DEFAULT;

/**
 * An SAI Orderer represents an index based order by clause.
 */
public class Orderer
{
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();

    public final IndexContext context;
    public final Operator operator;
    public final ByteBuffer term;
    private final NullPlacement nulls;
    // The orderings by the columns after the first one of a multi-column ORDER BY
    private final List<RowFilter.Expression> tieBreakers;

    // Vector search parameters
    private float[] rawVector;
    private VectorFloat<?> vector;
    private final ANNOptions annOptions;

    // BM25 search parameter
    private List<ByteBuffer> queryTerms;

    // BM25 aggregated statistics
    public final DocBm25Stats bm25stats = new DocBm25Stats();

    /**
     * Create an orderer for the given index context, operator, and term.
     * @param context the index context, used to build the view of memtables and sstables for query execution.
     * @param operator the operator for the order by clause.
     * @param term the term to order by (not always relevant)
     * @param annOptions optional options for ANN queries
     */
    public Orderer(IndexContext context, Operator operator, ByteBuffer term, ANNOptions annOptions)
    {
        this(context, operator, term, annOptions, List.of());
    }

    private Orderer(IndexContext context, Operator operator, ByteBuffer term, ANNOptions annOptions, List<RowFilter.Expression> tieBreakers)
    {
        this.context = context;
        this.tieBreakers = tieBreakers;
        assert operator.isOrderBy() : "Invalid operator for order by clause " + operator;
        this.operator = operator;
        this.annOptions = annOptions;
        this.term = term;
        this.nulls = isANN() || isBM25() ? NullPlacement.DEFAULT : NullPlacement.decode(term);
    }

    public String getIndexName()
    {
        return context.getIndexName();
    }

    public boolean includesNulls()
    {
        return nulls != NullPlacement.DEFAULT;
    }

    public boolean nullsFirst()
    {
        return nulls == NullPlacement.FIRST;
    }

    /**
     * Whether other columns order the rows with the same value of the column of this orderer.
     */
    public boolean hasTieBreakers()
    {
        return !tieBreakers.isEmpty();
    }

    public boolean isAscending()
    {
        // Note: ANN is always descending.
        return operator.termOperator() == Operator.ORDER_BY_ASC;
    }

    public Comparator<? super PrimaryKeyWithSortKey> getComparator()
    {
        // ANN/BM25's PrimaryKeyWithSortKey is always descending, so we use the natural order for the priority queue
        return (isAscending() || isANN() || isBM25()) ? Comparator.naturalOrder() : Comparator.reverseOrder();
    }

    public boolean isLiteral()
    {
        return context.isLiteral();
    }

    public boolean isANN()
    {
        return operator == Operator.ANN;
    }

    /**
     * Provide rerankK for ANN queries. Use the user provided rerankK if available, a positive one raised to the search
     * limit when that is larger, otherwise use the model's default based on the limit and compression type.
     *
     * @param limit the number of rows the search asks for, used when calculating a reasonable rerankK default value
     *              and as the minimum for a positive user provided rerankK
     * @param vc the compression type of the vectors in the index
     * @return the rerankK value to use in ANN search
     */
    public int rerankKFor(int limit, VectorCompression vc)
    {
        assert isANN() : "rerankK is only valid for ANN queries";
        if (annOptions.rerankK == null)
            return context.getIndexWriterConfig().getSourceModel().rerankKFor(limit, vc);
        // rerank_k is validated against the query LIMIT, but a search under a filter asks for more rows than LIMIT
        return annOptions.rerankK > 0 ? Math.max(annOptions.rerankK, limit) : annOptions.rerankK;
    }

    /**
     * @return the rerank_k given in the ANN options of the query, or null if there is none
     */
    @Nullable
    public Integer explicitRerankK()
    {
        assert isANN() : "rerankK is only valid for ANN queries";
        return annOptions.rerankK;
    }

    /**
     * Whether to use pruning to speed up the ANN search. If the AnnOption does not specify a value for usePruning,
     * we use the default value, which is currently configured as an environment variable.
     *
     * @return the usePruning value to use in ANN search
     */
    public boolean usePruning()
    {
        assert isANN() : "usePruning is only valid for ANN queries";
        return annOptions.usePruning != null ? annOptions.usePruning : JVECTOR_USE_PRUNING_DEFAULT;
    }

    public boolean isBM25()
    {
        return operator == Operator.BM25;
    }

    @Nullable
    public static Orderer from(SecondaryIndexManager indexManager, RowFilter filter)
    {
        var expressions = filter.root.expressions().stream().filter(Orderer::isFilterExpressionOrderer).collect(Collectors.toList());
        if (expressions.isEmpty())
            return null;
        var orderExpression = expressions.get(0);
        var index = indexManager.getBestIndexFor(orderExpression, filter.indexHints, StorageAttachedIndex.class)
                                .orElseThrow(() -> new IllegalStateException("No index found for order by clause"));

        return new Orderer(index.getIndexContext(), orderExpression.operator(), orderExpression.getIndexValue(), filter.annOptions(), orderExpression.tieBreakers());
    }

    /**
     * The indexes whose analyzers normalize the values of the {@code NORMALIZED} columns after the first one of the
     * given ordering. The query doesn't search them.
     */
    public static Set<IndexMetadata> normalizingIndexes(SecondaryIndexManager indexManager, RowFilter.Expression ordering, IndexHints hints)
    {
        Set<IndexMetadata> indexes = null;
        for (RowFilter.Expression tieBreaker : ordering.tieBreakers())
        {
            if (!tieBreaker.operator().isNormalized())
                continue;

            Optional<StorageAttachedIndex> index = indexManager.getBestIndexFor(tieBreaker, hints, StorageAttachedIndex.class);
            if (index.isEmpty())
                continue;

            if (indexes == null)
                indexes = new HashSet<>();
            indexes.add(index.get().getIndexMetadata());
        }
        return indexes == null ? Collections.emptySet() : indexes;
    }

    public static boolean isFilterExpressionOrderer(RowFilter.Expression expression)
    {
        return expression.isOrderingExpression();
    }

    @Override
    public String toString()
    {
        return toString(Redaction.NONE);
    }

    public String toString(Redaction redaction)
    {
        String direction = isAscending() ? "ASC" : "DESC";
        String annOptionsString = annOptions != null ? annOptions.toCQLString() : "";
        if (isANN())
            return context.getColumnName() + " ANN OF " + getVectorTermAsString(redaction) + ' ' + direction + annOptionsString;
        if (isBM25())
            return context.getColumnName() + " BM25 OF " + context.getValidator().toCQLString(term, redaction) + ' ' + direction;
        StringBuilder sb = new StringBuilder();
        sb.append(operator.isNormalized() ? "NORMALIZED(" + context.getColumnName() + ')' : context.getColumnName())
          .append(' ').append(direction).append(nulls.suffix());
        for (RowFilter.Expression tieBreaker : tieBreakers)
            sb.append(", ").append(tieBreaker.orderingToCQLString());
        return sb.toString();
    }

    public String getVectorTermAsString(Redaction redaction)
    {
        return redaction.shouldRedact()
               ? RedactionUtil.redact(0)
               : Arrays.toString(getRawVectorTerm());
    }

    public VectorFloat<?> getVectorTerm()
    {
        if (vector == null)
            vector = vts.createFloatVector(getRawVectorTerm());
        return vector;
    }

    private float[] getRawVectorTerm()
    {
        if (rawVector == null)
            rawVector = TypeUtil.decomposeVector(context.getValidator(), term);
        return rawVector;
    }

    public float score(ByteBuffer otherVector)
    {
        if (!context.isVector())
            throw new IllegalStateException("Cannot score non-vector index");
        var floatVector = vts.createFloatVector(TypeUtil.decomposeVector(context.getValidator(), otherVector));
        return context.getIndexWriterConfig().getSimilarityFunction().compare(getVectorTerm(), floatVector);
    }

    public List<ByteBuffer> getQueryTerms()
    {
        if (queryTerms != null)
            return queryTerms;

        var queryAnalyzer = context.getQueryAnalyzerFactory().create();
        // Split query into terms
        var uniqueTerms = new HashSet<ByteBuffer>();
        queryAnalyzer.reset(term);
        try
        {
            queryAnalyzer.forEachRemaining(uniqueTerms::add);
        }
        finally
        {
            queryAnalyzer.end();
        }
        queryTerms = new ArrayList<>(uniqueTerms);
        return queryTerms;
    }
}
