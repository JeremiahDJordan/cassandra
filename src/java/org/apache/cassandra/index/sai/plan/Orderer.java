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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import javax.annotation.Nullable;

import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Ordering.NullPlacement;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.BM25Options;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.RedactionUtil;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.index.sai.geo.GeoOrder;
import org.apache.cassandra.index.sai.geo.GeoPredicate;
import org.apache.cassandra.index.sai.utils.DocBm25Stats;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.MultiColumnBM25Query;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithByteComparable;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.pager.SortedPagingState;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

import static org.apache.cassandra.index.sai.disk.v3.V3OnDiskFormat.JVECTOR_USE_PRUNING_DEFAULT;

/**
 * An SAI Orderer represents an index based order by clause.
 */
public class Orderer
{
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();

    // Descending score order, breaking equal-score ties by primary key ascending to match TopKProcessor
    private static final Comparator<PrimaryKeyWithSortKey> BM25_COMPARATOR = (a, b) -> {
        int cmp = Float.compare(((PrimaryKeyWithScore) b).indexScore, ((PrimaryKeyWithScore) a).indexScore);
        return cmp != 0 ? cmp : a.primaryKey().compareTo(b.primaryKey());
    };

    public final IndexContext context;
    public final Operator operator;
    public final ByteBuffer term;
    private final NullPlacement nulls;
    // Whether this orders a page of a sorted read, and the last row of the previous page, which is null on the first page.
    // The value and term are those that the index orders the row by.
    public final boolean paged;
    public final ByteBuffer resumeValue;
    public final byte[] resumeTerm;
    public final PrimaryKey resumeKey;
    // The orderings by the columns after the first one of a multi-column ORDER BY
    private final List<RowFilter.Expression> tieBreakers;

    // Vector search parameters, volatile as the commands of several partitions share the orderer
    private volatile float[] rawVector;
    private volatile VectorFloat<?> vector;
    private final ANNOptions annOptions;

    // The distance, if the rows are ordered by one
    @Nullable
    private final GeoOrder geoOrder;

    // BM25 search parameter
    public final BM25Options bm25Options;
    @Nullable
    private final List<IndexContext> bm25Contexts;
    @Nullable
    private final float[] bm25Weights;
    private volatile List<ByteBuffer> queryTerms;
    private volatile MultiColumnBM25Query multiColumnBM25Query;

    // BM25 aggregated statistics of the latest search, as a command can be executed more than once
    public volatile DocBm25Stats bm25stats = new DocBm25Stats();

    /**
     * Create an orderer for the given index context, operator, and term.
     * @param context the index context, used to build the view of memtables and sstables for query execution.
     * @param operator the operator for the order by clause.
     * @param term the term to order by (not always relevant)
     * @param annOptions optional options for ANN queries
     */
    public Orderer(IndexContext context, Operator operator, ByteBuffer term, ANNOptions annOptions)
    {
        this(context, operator, term, annOptions, BM25Options.NONE);
    }

    public Orderer(IndexContext context, Operator operator, ByteBuffer term, ANNOptions annOptions, BM25Options bm25Options)
    {
        this(context, operator, term, annOptions, bm25Options, false, null, null, List.of());
    }

    private Orderer(IndexContext context, Operator operator, ByteBuffer term, ANNOptions annOptions, BM25Options bm25Options,
                    boolean paged, @Nullable PrimaryKey resumeKey, @Nullable ByteBuffer resumeValue, List<RowFilter.Expression> tieBreakers)
    {
        this(context, operator, term, annOptions, bm25Options, paged, resumeKey, resumeValue, tieBreakers, null, null);
    }

    private Orderer(IndexContext context, Operator operator, ByteBuffer term, ANNOptions annOptions, BM25Options bm25Options,
                    boolean paged, @Nullable PrimaryKey resumeKey, @Nullable ByteBuffer resumeValue, List<RowFilter.Expression> tieBreakers,
                    @Nullable List<IndexContext> bm25Contexts, @Nullable float[] bm25Weights)
    {
        this.bm25Options = bm25Options;
        this.bm25Contexts = bm25Contexts;
        this.bm25Weights = bm25Weights;
        if (operator == Operator.BM25)
            bm25Options.validateForColumns(bm25Contexts != null);
        this.paged = paged;
        this.resumeKey = resumeKey;
        this.resumeValue = resumeValue;
        if (resumeValue == null)
            resumeTerm = null;
        else if (context.isLiteral())
            resumeTerm = ByteBufferUtil.getArray(resumeValue);
        else
        {
            resumeTerm = new byte[TypeUtil.fixedSizeOf(context.getValidator())];
            TypeUtil.toComparableBytes(resumeValue, context.getValidator(), resumeTerm);
        }
        this.context = context;
        this.tieBreakers = tieBreakers;
        assert operator.isOrderBy() : "Invalid operator for order by clause " + operator;
        this.operator = operator;
        this.annOptions = annOptions;
        this.term = term;
        this.nulls = isANN() || isBM25() || isGeo() ? NullPlacement.DEFAULT : NullPlacement.decode(term);
        this.geoOrder = operator == Operator.GEO_ORDER ? GeoPredicate.deserialize(term).order() : null;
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

    /**
     * Whether the order of the rows with the same value of the column of this orderer matters, because other columns
     * order them, or because a paged read returns them in primary key order and resumes after the last one.
     */
    public boolean ordersEqualValues()
    {
        return paged || hasTieBreakers();
    }

    public boolean isAscending()
    {
        // Note: ANN is always descending.
        return operator.termOperator() == Operator.ORDER_BY_ASC || isGeo();
    }

    public Comparator<? super PrimaryKeyWithSortKey> getComparator()
    {
        if (paged)
        {
            Comparator<PrimaryKeyWithSortKey> byValue = (a, b) -> compareTerms(((PrimaryKeyWithByteComparable) a).term(),
                                                                               ((PrimaryKeyWithByteComparable) b).term());
            return (isAscending() ? byValue : byValue.reversed()).thenComparing(PrimaryKeyWithSortKey::primaryKey);
        }
        if (isBM25())
            return BM25_COMPARATOR;
        // ANN's PrimaryKeyWithSortKey is always descending, so we use the natural order for the priority queue
        return (isAscending() || isANN()) ? Comparator.naturalOrder() : Comparator.reverseOrder();
    }

    /**
     * @param place {@code null} for the start
     * @return the orderer that gives the rows after the place, those with equal values by their keys
     */
    Orderer after(@Nullable SortedPlace place)
    {
        PrimaryKey key = place == null ? null
                                       : context.keyFactory().create(place.key.partitionKey, place.key.clustering(context.columnFamilyStore().metadata().comparator));
        return new Orderer(context, operator, term, annOptions, bm25Options, true, key, place == null ? null : columnOrder().value(place), tieBreakers);
    }

    /**
     * @return the order that a sorted read by the values of the column has on each node
     * @throws UnsupportedOperationException for another order than that of the values of one column
     */
    public ColumnOrder columnOrder()
    {
        if (isANN() || isBM25() || isGeo() || includesNulls() || hasTieBreakers())
            throw new UnsupportedOperationException("A sorted read can't have the order of the index " + getIndexName());
        return new ColumnOrder(context, !isAscending());
    }

    /**
     * Compares two terms of the ordered column. The numeric terms of an sstable index are padded with zeros to the
     * width of its tree, those of a memtable or a cell aren't, so numeric terms compare without their padding.
     */
    public int compareTerms(ByteComparable left, ByteComparable right)
    {
        ByteSource a = TypeUtil.termBytes(left);
        ByteSource b = TypeUtil.termBytes(right);
        if (isLiteral())
            return ByteSource.compare(a, b);

        while (true)
        {
            int x = a.next();
            int y = b.next();
            if (x == ByteSource.END_OF_STREAM && y == ByteSource.END_OF_STREAM)
                return 0;
            int cmp = Integer.compare(Math.max(x, 0), Math.max(y, 0));
            if (cmp != 0)
                return cmp;
        }
    }

    public boolean isResumeTerm(ByteComparable term)
    {
        return resumeTerm != null && compareToResumeTerm(term) == 0;
    }

    private int compareToResumeTerm(ByteComparable term)
    {
        return compareTerms(term, ByteComparable.preencoded(TypeUtil.BYTE_COMPARABLE_VERSION, resumeTerm));
    }

    public boolean isAfterCursor(PrimaryKeyWithSortKey key)
    {
        if (resumeKey == null)
            return true;
        int cmp = compareToResumeTerm(((PrimaryKeyWithByteComparable) key).term());
        if (cmp == 0)
            return key.primaryKey().compareTo(resumeKey) > 0;
        return isAscending() ? cmp > 0 : cmp < 0;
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

    public boolean isGeo()
    {
        return operator == Operator.GEO_ORDER;
    }

    /**
     * @return the distance the rows are ordered by, null if this isn't {@link #isGeo}
     */
    @Nullable
    public GeoOrder geoOrder()
    {
        return geoOrder;
    }

    public boolean isBM25()
    {
        return operator == Operator.BM25;
    }

    public boolean isMultiColumnBM25()
    {
        return bm25Contexts != null;
    }

    /**
     * @return whether this is a BM25 query with fuzziness or prefix
     */
    public boolean isPatternBM25()
    {
        return isBM25() && bm25Options.hasPatternOptions();
    }

    public boolean usesMultiColumnBM25Engine()
    {
        return isMultiColumnBM25() || isPatternBM25();
    }

    /**
     * @return whether this is a BM25 query for whole words of one column that also finds rows without all of the terms
     */
    public boolean isDisjunctiveBM25()
    {
        return isBM25() && !usesMultiColumnBM25Engine() && bm25Options.isDisjunctive() && !getMultiColumnBM25Query().needsAllTerms();
    }

    /**
     * @return the earliest version that an index needs for a BM25 query with these options
     */
    public static Version minimumBM25Version(BM25Options options, boolean isMultiColumn)
    {
        if (options.hasPatternOptions())
            return Version.JA;
        return isMultiColumn ? Version.ED : Version.BM25_EARLIEST;
    }

    public List<IndexContext> bm25Contexts()
    {
        return bm25Contexts != null ? bm25Contexts : Collections.singletonList(context);
    }

    public MultiColumnBM25Query getMultiColumnBM25Query()
    {
        if (multiColumnBM25Query != null)
            return multiColumnBM25Query;
        float[] weights = bm25Weights != null ? bm25Weights : new float[]{ 1.0f };
        MultiColumnBM25Query analyzed = MultiColumnBM25Query.analyze(bm25Contexts(), weights, term, bm25Options);
        multiColumnBM25Query = analyzed;
        return analyzed;
    }

    public int queryTermCount()
    {
        return usesMultiColumnBM25Engine() ? getMultiColumnBM25Query().wordCount() : getQueryTerms().size();
    }

    @Nullable
    public static Orderer from(SecondaryIndexManager indexManager, RowFilter filter)
    {
        List<RowFilter.Expression> expressions = new ArrayList<>();
        for (RowFilter.Expression expr : filter.root.expressions())
        {
            if (isFilterExpressionOrderer(expr))
                expressions.add(expr);
        }
        if (expressions.isEmpty())
            return null;
        RowFilter.Expression orderExpression = expressions.get(0);
        if (orderExpression instanceof RowFilter.MultiColumnBm25Expression)
        {
            RowFilter.MultiColumnBm25Expression multi = (RowFilter.MultiColumnBm25Expression) orderExpression;
            List<ColumnMetadata> cols = multi.columns();
            List<IndexContext> contexts = new ArrayList<>(cols.size());
            for (int i = 0; i < cols.size(); i++)
            {
                ColumnMetadata col = cols.get(i);
                StorageAttachedIndex idx = indexManager.getBestIndexFor(col, Operator.BM25, filter.indexHints)
                                                       .filter(StorageAttachedIndex.class::isInstance)
                                                       .map(StorageAttachedIndex.class::cast)
                                                       .orElseThrow(() -> new IllegalStateException("No index found for order by clause on column " + col.name));
                contexts.add(idx.getIndexContext());
            }
            return new Orderer(contexts.get(0), Operator.BM25, multi.getIndexValue(), filter.annOptions(), filter.bm25Options,
                               false, null, null, List.of(), Collections.unmodifiableList(contexts), multi.weights());
        }
        StorageAttachedIndex index = indexManager.getBestIndexFor(orderExpression, filter.indexHints, StorageAttachedIndex.class)
                                                 .orElseThrow(() -> new IllegalStateException("No index found for order by clause"));

        IndexContext context = index.getIndexContext();
        ByteBuffer cursor = filter.orderingCursor;
        SortedPagingState state = cursor == null || !cursor.hasRemaining()
                                  ? null
                                  : SortedPagingState.decode(cursor, context.columnFamilyStore().metadata(), orderExpression);
        return new Orderer(context, orderExpression.operator(), orderExpression.getIndexValue(), filter.annOptions(), filter.bm25Options,
                           cursor != null,
                           state == null ? null : context.keyFactory().create(state.partition, state.clustering),
                           state == null ? null : context.sortKey(state.value),
                           orderExpression.tieBreakers());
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
        {
            if (isMultiColumnBM25())
            {
                StringBuilder sb = new StringBuilder("(");
                for (int i = 0; i < bm25Contexts.size(); i++)
                {
                    if (i > 0)
                        sb.append(", ");
                    sb.append(bm25Contexts.get(i).getColumnName());
                    if (bm25Weights[i] != 1.0f)
                        sb.append(" ^ ").append(bm25Weights[i]);
                }
                sb.append(") BM25 OF ").append(context.getValidator().toCQLString(term, redaction))
                  .append(' ').append(direction).append(bm25Options.toCQLString());
                return sb.toString();
            }
            return context.getColumnName() + " BM25 OF " + context.getValidator().toCQLString(term, redaction) + ' ' + direction + bm25Options.toCQLString();
        }
        if (isGeo())
            return GeoPredicate.deserialize(term).toCQLString(context.getDefinition().name, redaction);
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

    /**
     * @return how many of the query terms a row has at least, in a search of one column for whole words
     */
    public int minimumTerms()
    {
        return isDisjunctiveBM25() ? 1 : getQueryTerms().size();
    }

    /**
     * @return whether a document has enough of the words of a search of one column for whole words
     */
    public boolean matches(BM25Utils.DocTF document)
    {
        if (isDisjunctiveBM25())
            return getMultiColumnBM25Query().matches(document);
        List<ByteBuffer> terms = getQueryTerms();
        for (int i = 0; i < terms.size(); i++)
        {
            if (document.getTermFrequency(terms.get(i)) == 0)
                return false;
        }
        return true;
    }

    public List<ByteBuffer> getQueryTerms()
    {
        if (queryTerms != null)
            return queryTerms;

        // the terms of the words that the minimum counts
        if (isBM25() && !usesMultiColumnBM25Engine() && bm25Options.isDisjunctive())
        {
            queryTerms = new ArrayList<>(getMultiColumnBM25Query().fieldTerms(0));
            return queryTerms;
        }

        var queryAnalyzer = context.getQueryAnalyzerFactory().create();
        // Split query into unique terms in query order
        Set<ByteBuffer> uniqueTerms = new LinkedHashSet<>();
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
