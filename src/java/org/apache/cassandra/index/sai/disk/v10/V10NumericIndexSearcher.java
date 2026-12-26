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
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.google.common.base.MoreObjects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.InvertedIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.KDTreeIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.MulticastQueryEventListeners;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * Executes 1D numeric {@link Expression} and {@link Orderer} queries against a SAI format JA
 * {@link V10DictionaryReader} with columnar 128-element leaf blocks and auxiliary postings pyramid.
 */
public final class V10NumericIndexSearcher extends IndexSearcher
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    private final V10DictionaryReader reader;
    private final QueryEventListener.BKDIndexEventListener perColumnEventListener;
    private final int fixedValueLength;

    public V10NumericIndexSearcher(PrimaryKeyMap.Factory primaryKeyMapFactory,
                                   PerIndexFiles perIndexFiles,
                                   SegmentMetadata segmentMetadata,
                                   IndexContext indexContext) throws IOException
    {
        super(primaryKeyMapFactory, perIndexFiles, segmentMetadata, indexContext);

        IndexComponents.ForRead perIndexComponents = perIndexFiles.usedPerIndexComponents();
        ByteComparable.Version encodingVersion = perIndexComponents.byteComparableVersionFor(IndexComponentType.TERMS_DATA);

        SegmentMetadata.ComponentMetadata termsMeta = metadata.componentMetadatas.get(IndexComponentType.TERMS_DATA);
        long footerStart = termsMeta.root;
        assert footerStart >= 0;
        Map<String, String> attrs = termsMeta.attributes;
        String footerPointerStr = attrs.get(SAICodecUtils.FOOTER_POINTER);
        long footerPointer = footerPointerStr == null ? -1L : Long.parseLong(footerPointerStr);

        this.reader = new V10DictionaryReader(indexContext,
                                              perIndexFiles.termsData(),
                                              perIndexFiles.postingLists(),
                                              footerStart,
                                              footerPointer,
                                              encodingVersion);
        this.fixedValueLength = reader.footer().fixedValueLength;
        this.perColumnEventListener = (QueryEventListener.BKDIndexEventListener) indexContext.getColumnQueryMetrics();
    }

    @Override
    public long indexFileCacheSize()
    {
        return reader.memoryUsage();
    }

    @Override
    @SuppressWarnings("resource")
    public KeyRangeIterator search(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context, boolean defer) throws IOException
    {
        PostingList postingList = searchPosting(exp, keyRange, context);
        return toPrimaryKeyIterator(postingList, context);
    }

    private PostingList searchPosting(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context) throws IOException
    {
        if (logger.isTraceEnabled())
            logger.trace(indexContext.logMessage("Searching JA numeric segment on expression '{}'..."), exp);

        if (!exp.getOp().isEqualityOrRange())
            throw new IllegalArgumentException(indexContext.logMessage("Unsupported expression during index query: " + exp));

        checkTermsWidth();
        QueryEventListener.BKDIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        listener.onSegmentHit();
        long startNanos = Clock.Global.nanoTime();

        byte[] lower = encodeBound(exp.lower);
        boolean lowerInc = exp.lower == null || exp.lower.inclusive;
        byte[] upper = encodeBound(exp.upper);
        boolean upperInc = exp.upper == null || exp.upper.inclusive;

        PostingList result;
        if (lower != null && upper != null && lowerInc && upperInc && Arrays.equals(lower, upper))
        {
            result = reader.exactMatch(lower, 0, fixedValueLength, false, listener.postingListEventListener());
        }
        else
        {
            result = reader.rangeMatch(lower, lowerInc, upper, upperInc, null, context, new SegmentRows(keyRange), null, listener.postingListEventListener());
        }

        long elapsed = Clock.Global.nanoTime() - startNanos;
        listener.onIntersectionComplete(elapsed, TimeUnit.NANOSECONDS);
        if (result == null || result.isEmpty())
            listener.onIntersectionEarlyExit();
        else
            listener.postingListsHit(1);
        return result;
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
        TermsIterator terms = reader.termsIterator(lower, lowerInc, upper, upperInc, null, orderer.isAscending(), false);
        InvertedIndexSearcher.RowIdWithTermsIterator iter = new InvertedIndexSearcher.RowIdWithTermsIterator(terms);
        return toMetaSortedIterator(iter, queryContext);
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
        int expected = TypeUtil.fixedSizeOf(indexContext.getValidator());
        if (fixedValueLength != expected)
            throw new FeatureNeedsIndexRebuildException(String.format(KDTreeIndexSearcher.INDEX_TERMS_HAVE_OTHER_WIDTH, indexContext.getIndexName(), fixedValueLength, expected));
        int minWidth = metadata.minTerm.remaining();
        int maxWidth = metadata.maxTerm.remaining();
        if (indexContext.getValidator().unwrap() instanceof DecimalType && (minWidth != expected || maxWidth != expected))
            throw new FeatureNeedsIndexRebuildException(String.format(KDTreeIndexSearcher.INDEX_MIN_MAX_TERMS_HAVE_OTHER_WIDTH, indexContext.getIndexName(), minWidth, maxWidth, expected));
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("indexContext", indexContext)
                          .add("count", reader.footer().postingCount)
                          .add("fixedValueLength", fixedValueLength)
                          .add("blocks", reader.footer().numBlocks)
                          .toString();
    }

    @Override
    public void close()
    {
        reader.close();
    }
}
