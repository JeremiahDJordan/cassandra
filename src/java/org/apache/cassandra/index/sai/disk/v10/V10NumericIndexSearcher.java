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

package org.apache.cassandra.index.sai.disk.v10;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.google.common.base.MoreObjects;
import io.netty.util.concurrent.FastThreadLocal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.KDTreeIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.MulticastQueryEventListeners;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.Plan;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/**
 * Executes 1D numeric {@link Expression} and {@link Orderer} queries against a SAI format JA
 * {@link V10DictionaryReader} with columnar 128-element leaf blocks and auxiliary postings pyramid.
 */
public final class V10NumericIndexSearcher extends IndexSearcher implements V10CountingSearcher
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
    private static final FastThreadLocal<byte[]> EQ_BOUND_SCRATCH = new FastThreadLocal<byte[]>()
    {
        @Override
        protected byte[] initialValue()
        {
            return new byte[32];
        }
    };

    private final SSTableReader sstable;
    private final V10DictionaryReader reader;
    private final QueryEventListener.BKDIndexEventListener perColumnEventListener;
    private final ByteComparable.Version encodingVersion;
    private final int fixedValueLength;
    private final int expectedWidth;

    public V10NumericIndexSearcher(SSTableContext sstableContext,
                                   PerIndexFiles perIndexFiles,
                                   SegmentMetadata segmentMetadata,
                                   IndexContext indexContext) throws IOException
    {
        super(sstableContext.primaryKeyMapFactory(), perIndexFiles, segmentMetadata, indexContext);
        this.sstable = sstableContext.sstable;
        this.reader = V10OnDiskFormat.openDictionaryReader(indexContext, perIndexFiles, segmentMetadata);
        this.encodingVersion = perIndexFiles.usedPerIndexComponents().byteComparableVersionFor(IndexComponentType.TERMS_DATA);
        this.fixedValueLength = reader.meta().fixedValueLength;
        this.expectedWidth = TypeUtil.fixedSizeOf(indexContext.getValidator());
        this.perColumnEventListener = (QueryEventListener.BKDIndexEventListener) indexContext.getColumnQueryMetrics();
    }

    @Override
    public long indexFileCacheSize()
    {
        return reader.memoryUsage();
    }

    @Override
    public boolean supportsPostingSearch()
    {
        return true;
    }

    @Override
    @SuppressWarnings("resource")
    public KeyRangeIterator search(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context, boolean defer) throws IOException
    {
        PostingList postingList = searchPosting(exp, keyRange, context);
        return toPrimaryKeyIterator(postingList, context);
    }

    @Override
    public long count(Expression expression, QueryContext context) throws IOException
    {
        checkTermsWidth();
        return reader.count(encodeBound(expression.lower), expression.lower == null || expression.lower.inclusive,
                            encodeBound(expression.upper), expression.upper == null || expression.upper.inclusive, context);
    }

    @Override
    public PostingList postings(Expression expression, QueryContext context) throws IOException
    {
        return searchPosting(expression, null, context);
    }

    @Override
    public void visitValues(ValueVisitor visitor, QueryContext context) throws IOException
    {
        checkTermsWidth();
        AbstractType<?> type = indexContext.getValidator();
        reader.visitTerms((term, postings) -> visitor.visit(TypeUtil.fromComparableBytes(ByteSource.preencoded(term), type, encodingVersion),
                                                            postings), context);
    }

    @Override
    public PostingList searchSegmentPosting(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context) throws IOException
    {
        return searchPosting(exp, keyRange, context);
    }

    private PostingList searchPosting(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context) throws IOException
    {
        if (logger.isTraceEnabled())
            logger.trace(indexContext.logMessage("Searching JA numeric segment on expression '{}'..."), exp);

        if (!exp.getOp().isEqualityOrRange())
            throw new IllegalArgumentException(indexContext.logMessage("Unsupported expression during index query: " + exp));

        checkTermsWidth();
        QueryEventListener.BKDIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        if (isOutsideSegment(exp))
        {
            listener.onIntersectionEarlyExit();
            return PostingList.EMPTY;
        }
        listener.onSegmentHit();
        long startNanos = Clock.Global.nanoTime();

        PostingList result;
        if (exp.getOp().isEquality()
            || (exp.lower != null && exp.upper != null && exp.lower.inclusive && exp.upper.inclusive
                && exp.lower.value.encoded.equals(exp.upper.value.encoded)))
        {
            byte[] key = borrowEqScratch();
            TypeUtil.toComparableBytes(exp.lower.value.encoded, indexContext.getValidator(), key);
            result = exactMatch(key, listener);
        }
        else
        {
            byte[] lower = encodeBound(exp.lower);
            boolean lowerInc = exp.lower == null || exp.lower.inclusive;
            byte[] upper = encodeBound(exp.upper);
            boolean upperInc = exp.upper == null || exp.upper.inclusive;

            if (lower != null && upper != null && lowerInc && upperInc && Arrays.equals(lower, upper))
                result = exactMatch(lower, listener);
            else
                result = reader.numericRangeMatch(lower, lowerInc, upper, upperInc, context, new SegmentRows(keyRange), listener);
        }

        long elapsed = Clock.Global.nanoTime() - startNanos;
        listener.onIntersectionComplete(elapsed, TimeUnit.NANOSECONDS);
        return result;
    }

    private PostingList exactMatch(byte[] key, QueryEventListener.BKDIndexEventListener listener) throws IOException
    {
        PostingList postings = reader.exactMatch(key, 0, fixedValueLength, false, listener.postingListEventListener());
        listener.postingListsHit(postings == null ? 0 : 1);
        return postings == null ? PostingList.EMPTY : postings;
    }

    private boolean isOutsideSegment(Expression exp)
    {
        return exp.lower != null && isBefore(metadata.maxTerm, exp.lower)
               || exp.upper != null && isAfter(metadata.minTerm, exp.upper);
    }

    private boolean isBefore(ByteBuffer term, Expression.Bound lower)
    {
        int cmp = TypeUtil.compare(term, lower.value.encoded, indexContext.getValidator(), metadata.version);
        return cmp < 0 || cmp == 0 && !lower.inclusive;
    }

    private boolean isAfter(ByteBuffer term, Expression.Bound upper)
    {
        int cmp = TypeUtil.compare(term, upper.value.encoded, indexContext.getValidator(), metadata.version);
        return cmp > 0 || cmp == 0 && !upper.inclusive;
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderBy(Orderer orderer, Expression slice, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, int limit) throws IOException
    {
        checkTermsWidth();
        byte[] lower = null;
        boolean lowerInc = true;
        byte[] upper = null;
        boolean upperInc = true;
        if (slice != null && slice.getOp().isEqualityOrRange())
        {
            lower = encodeBound(slice.lower);
            lowerInc = slice.lower == null || slice.lower.inclusive;
            upper = encodeBound(slice.upper);
            upperInc = slice.upper == null || slice.upper.inclusive;
        }
        return toMetaSortedIterator(reader.orderedPostings(lower, lowerInc, upper, upperInc, null, orderer.isAscending(),
                                                            queryContext, orderer.resumeTerm, resumeRow(orderer)), queryContext);
    }

    /**
     * Orders candidate rows by scalar value without reading their table cells when walking the
     * segment index with a matching-row bitset is cheaper.
     */
    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderResultsBy(SSTableReader sstable, QueryContext context, List<PrimaryKey> keys, Orderer orderer, int limit) throws IOException
    {
        if (keys.isEmpty() || reader.meta().postingCount == 0)
            return CloseableIterator.emptyIterator();

        checkTermsWidth();
        if (!isOrderedWalkCheaper(keys.size(), limit))
            return super.orderResultsBy(sstable, context, keys, orderer, limit);

        SegmentCandidates candidates = SegmentCandidates.of(keys, primaryKeyMapFactory, metadata, context, rows -> isOrderedWalkCheaper(rows, limit));
        if (candidates == null)
            return super.orderResultsBy(sstable, context, keys, orderer, limit);
        if (candidates.keys.isEmpty())
            return CloseableIterator.emptyIterator();

        if (!isOrderedWalkCheaper(candidates.keys.size(), limit))
            return super.orderResultsBy(sstable, context, candidates.keys, orderer, limit);

        return V10FilteredOrderIterator.open(indexContext,
                                             metadata,
                                             primaryKeyMapFactory,
                                             reader,
                                             context,
                                             orderer,
                                             resumeRow(orderer),
                                             candidates,
                                             remainingKeys -> super.orderResultsBy(sstable, context, remainingKeys, orderer, limit));
    }

    private boolean isOrderedWalkCheaper(int rows, int limit)
    {
        return Plan.CostCoefficients.v10OrderedWalkCost(rows, limit, reader.meta().postingCount, 1)
               < Plan.CostCoefficients.orderedReadCost(rows);
    }

    private byte[] borrowEqScratch()
    {
        byte[] buf = EQ_BOUND_SCRATCH.get();
        if (buf.length < fixedValueLength)
        {
            buf = new byte[fixedValueLength];
            EQ_BOUND_SCRATCH.set(buf);
        }
        // the terms of the types with values shorter than the terms are padded with zeros
        Arrays.fill(buf, 0, fixedValueLength, (byte) 0);
        return buf;
    }

    private byte[] encodeBound(Expression.Bound bound)
    {
        if (bound == null)
            return null;
        byte[] out = new byte[fixedValueLength];
        TypeUtil.toComparableBytes(bound.value.encoded, indexContext.getValidator(), out);
        return out;
    }

    private void checkTermsWidth()
    {
        if (fixedValueLength != expectedWidth)
            throw new FeatureNeedsIndexRebuildException(String.format(KDTreeIndexSearcher.INDEX_TERMS_HAVE_OTHER_WIDTH, indexContext.getIndexName(), fixedValueLength, expectedWidth));
        int minWidth = metadata.minTerm.remaining();
        int maxWidth = metadata.maxTerm.remaining();
        if (indexContext.getValidator().unwrap() instanceof DecimalType && (minWidth != expectedWidth || maxWidth != expectedWidth))
            throw new FeatureNeedsIndexRebuildException(String.format(KDTreeIndexSearcher.INDEX_MIN_MAX_TERMS_HAVE_OTHER_WIDTH, indexContext.getIndexName(), minWidth, maxWidth, expectedWidth));
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("indexContext", indexContext)
                          .add("count", reader.meta().postingCount)
                          .add("fixedValueLength", fixedValueLength)
                          .add("blocks", reader.meta().numBlocks)
                          .toString();
    }

    @Override
    public void close()
    {
        reader.close();
    }
}
