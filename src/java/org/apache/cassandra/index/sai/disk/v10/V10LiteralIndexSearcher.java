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
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.base.MoreObjects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.InvertedIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.postings.IntersectingPostingList;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.MulticastQueryEventListeners;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.lucene.util.automaton.CompiledAutomaton;

import static org.apache.cassandra.index.sai.disk.v1.SegmentMetadata.INVALID_TOTAL_TERM_COUNT;

/**
 * Executes literal (string, bytes, composite, frozen) {@link Expression} and {@link Orderer} queries
 * against a SAI format JA {@link V10DictionaryReader}.
 */
public final class V10LiteralIndexSearcher extends IndexSearcher
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    private final V10DictionaryReader reader;
    private final QueryEventListener.TrieIndexEventListener perColumnEventListener;
    private final Version version;
    private final ByteComparable.Version encodingVersion;
    private final SSTableReader sstable;
    private final SegmentMetadata.ComponentMetadata docLengthsMeta;
    private final FileHandle docLengths;
    private final long segmentRowIdOffset;

    public V10LiteralIndexSearcher(SSTableContext sstableContext,
                                   PerIndexFiles perIndexFiles,
                                   SegmentMetadata segmentMetadata,
                                   IndexContext indexContext) throws IOException
    {
        super(sstableContext.primaryKeyMapFactory(), perIndexFiles, segmentMetadata, indexContext);
        this.sstable = sstableContext.sstable;
        this.version = segmentMetadata.version;
        this.perColumnEventListener = (QueryEventListener.TrieIndexEventListener) indexContext.getColumnQueryMetrics();
        this.segmentRowIdOffset = segmentMetadata.segmentRowIdOffset;
        this.docLengthsMeta = segmentMetadata.componentMetadatas.getOptional(IndexComponentType.DOC_LENGTHS);
        this.docLengths = docLengthsMeta == null ? null : perIndexFiles.docLengths();

        IndexComponents.ForRead perIndexComponents = perIndexFiles.usedPerIndexComponents();
        this.encodingVersion = perIndexComponents.byteComparableVersionFor(IndexComponentType.TERMS_DATA);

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
            logger.trace(indexContext.logMessage("Searching JA literal segment on expression '{}'..."), exp);

        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        listener.onSegmentHit();
        long startNanos = Clock.Global.nanoTime();

        PostingList result;
        if (exp.getOp().isEquality() || exp.getOp() == Expression.Op.MATCH)
        {
            byte[] termBytes = encodeTerm(exp.lower.value.encoded);
            result = reader.exactMatch(termBytes, 0, termBytes.length, false, listener.postingListEventListener());
        }
        else if (exp.isLiteralTermRange())
        {
            byte[] lower = exp.lower == null ? null : ByteBufferUtil.getArray(exp.lower.value.encoded);
            boolean lowerInc = exp.lower == null || exp.lower.inclusive;
            byte[] upper = exp.upper == null ? null : ByteBufferUtil.getArray(exp.upper.value.encoded);
            boolean upperInc = exp.upper == null || exp.upper.inclusive;
            result = reader.rangeMatch(lower, lowerInc, upper, upperInc, null, context, new SegmentRows(keyRange), listener, listener.postingListEventListener());
        }
        else if (exp.getOp() == Expression.Op.RANGE)
        {
            ByteComparable lowerBc = exp.getEncodedLowerBoundByteComparable(version);
            ByteComparable upperBc = exp.getEncodedUpperBoundByteComparable(version);
            byte[] lower = lowerBc == null ? null : ByteSourceInverse.readBytes(lowerBc.asComparableBytes(encodingVersion));
            byte[] upper = upperBc == null ? null : ByteSourceInverse.readBytes(upperBc.asComparableBytes(encodingVersion));
            result = reader.rangeMatch(lower, true, upper, true, null, context, new SegmentRows(keyRange), listener, listener.postingListEventListener());
        }
        else if (exp.getOp() == Expression.Op.PREFIX)
        {
            byte[] lower = ByteBufferUtil.getArray(exp.lower.value.encoded);
            byte[] upper = AutomatonQueries.prefixUpperBound(lower);
            result = reader.rangeMatch(lower, true, upper, false, null, context, new SegmentRows(keyRange), listener, listener.postingListEventListener());
        }
        else if (exp.getOp() == Expression.Op.AUTOMATON)
        {
            if (!indexContext.isLiteral() || TypeUtil.isComposite(indexContext.getValidator()))
                throw new IllegalStateException(indexContext.logMessage("Automaton matching is only supported on non-composite literal indexes"));

            byte[] commonPrefix = exp.getAutomatonCommonPrefix();
            byte[] lower = commonPrefix.length == 0 ? null : commonPrefix;
            byte[] upper = AutomatonQueries.prefixUpperBound(commonPrefix);
            result = reader.rangeMatch(lower, true, upper, false, exp.getAutomaton(), context, new SegmentRows(keyRange), listener, listener.postingListEventListener());
        }
        else
        {
            throw new IllegalArgumentException(indexContext.logMessage("Unsupported expression: " + exp));
        }

        listener.onTraversalComplete(Clock.Global.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
        return result;
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderBy(Orderer orderer, Expression slice, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, int limit) throws IOException
    {
        if (!orderer.isBM25())
        {
            TermsIterator terms = openTermsForOrderBy(slice, orderer.isAscending());
            InvertedIndexSearcher.RowIdWithTermsIterator iter = new InvertedIndexSearcher.RowIdWithTermsIterator(terms);
            return toMetaSortedIterator(iter, queryContext);
        }

        if (docLengthsMeta == null)
        {
            throw new FeatureNeedsIndexRebuildException(String.format(QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25,
                                                                      indexContext.getIndexName()));
        }

        return orderByBm25(orderer, queryContext);
    }

    private TermsIterator openTermsForOrderBy(@Nullable Expression slice, boolean ascending) throws IOException
    {
        if (slice != null && (slice.getOp() == Expression.Op.PREFIX || slice.getOp() == Expression.Op.AUTOMATON))
        {
            byte[] prefix;
            CompiledAutomaton automaton;
            if (slice.getOp() == Expression.Op.PREFIX)
            {
                prefix = ByteBufferUtil.getArray(slice.lower.value.encoded);
                automaton = null;
            }
            else
            {
                prefix = slice.getAutomatonCommonPrefix();
                automaton = slice.getAutomaton();
            }
            byte[] lower = prefix.length == 0 ? null : prefix;
            byte[] upper = AutomatonQueries.prefixUpperBound(prefix);
            return reader.termsIterator(lower, true, upper, false, automaton, ascending, false);
        }

        if (slice != null && slice.isLiteralTermRange())
        {
            byte[] lower = slice.lower == null ? null : ByteBufferUtil.getArray(slice.lower.value.encoded);
            boolean lowerInc = slice.lower == null || slice.lower.inclusive;
            byte[] upper = slice.upper == null ? null : ByteBufferUtil.getArray(slice.upper.value.encoded);
            boolean upperInc = slice.upper == null || slice.upper.inclusive;
            return reader.termsIterator(lower, lowerInc, upper, upperInc, null, ascending, false);
        }

        return reader.termsIterator(null, true, null, true, null, ascending, false);
    }

    private CloseableIterator<PrimaryKeyWithSortKey> orderByBm25(Orderer orderer, QueryContext queryContext) throws IOException
    {
        List<ByteBuffer> queryTerms = orderer.getQueryTerms();
        if (queryTerms.isEmpty())
            return CloseableIterator.emptyIterator();
        Map<ByteBuffer, PostingList> postingLists = new LinkedHashMap<>();
        DocLengthsReader docLengthsReader = null;
        PrimaryKeyMap pkm = null;
        CloseableIterator<PrimaryKeyWithSortKey> result = null;
        try
        {
            QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(queryContext, perColumnEventListener);
            for (int i = 0; i < queryTerms.size(); i++)
            {
                ByteBuffer term = queryTerms.get(i);
                if (postingLists.containsKey(term))
                    continue;
                listener.onSegmentHit();
                long start = Clock.Global.nanoTime();
                byte[] termBytes = encodeTerm(term);
                PostingList postings = reader.exactMatch(termBytes, 0, termBytes.length, true, listener.postingListEventListener());
                listener.onTraversalComplete(Clock.Global.nanoTime() - start, TimeUnit.NANOSECONDS);
                if (postings == null || postings.isEmpty())
                {
                    FileUtils.closeQuietly(postings);
                    return CloseableIterator.emptyIterator();
                }
                postingLists.put(term, postings);
            }

            docLengthsReader = new DocLengthsReader(docLengths, docLengthsMeta, version);
            pkm = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap();
            boolean isOldFormat = metadata.totalTermCount == INVALID_TOTAL_TERM_COUNT || orderer.bm25stats.hasOldFormatIndex();
            Iterator<BM25Utils.DocTF> documents = createDocumentsIterator(postingLists, pkm, docLengthsReader, queryContext);
            CloseableIterator<PrimaryKeyWithSortKey> scores = BM25Utils.computeScores(queryContext,
                                                                                      documents,
                                                                                      queryTerms,
                                                                                      orderer.bm25stats,
                                                                                      indexContext,
                                                                                      sstable.descriptor.id,
                                                                                      isOldFormat);
            if (!scores.hasNext())
                return CloseableIterator.emptyIterator();
            result = CloseableIterator.withOnClose(scores, pkm);
            return result;
        }
        finally
        {
            FileUtils.closeQuietly(postingLists.values());
            FileUtils.closeQuietly(docLengthsReader);
            if (result == null)
                FileUtils.closeQuietly(pkm);
        }
    }

    private Iterator<BM25Utils.DocTF> createDocumentsIterator(Map<ByteBuffer, PostingList> postingLists,
                                                              PrimaryKeyMap pkm,
                                                              DocLengthsReader docLengthsReader,
                                                              QueryContext queryContext)
    {
        if (postingLists.size() == 1)
        {
            Map.Entry<ByteBuffer, PostingList> singleEntry = postingLists.entrySet().iterator().next();
            ByteBuffer singleTerm = singleEntry.getKey();
            PostingList singleList = singleEntry.getValue();
            return new AbstractIterator<BM25Utils.DocTF>()
            {
                @Override
                protected BM25Utils.DocTF computeNext()
                {
                    queryContext.checkpoint();
                    try
                    {
                        int rowId = singleList.nextPosting();
                        if (rowId == PostingList.END_OF_STREAM)
                            return endOfData();
                        int docLength = docLengthsReader.get(rowId);
                        return new BM25Utils.LazyDocTF(pkm, segmentRowIdOffset + rowId, docLength, Collections.singletonMap(singleTerm, singleList.frequency()));
                    }
                    catch (IOException e)
                    {
                        throw new UncheckedIOException(e);
                    }
                }
            };
        }

        IntersectingPostingList merged = IntersectingPostingList.intersect(postingLists, queryContext);
        return new AbstractIterator<BM25Utils.DocTF>()
        {
            @Override
            protected BM25Utils.DocTF computeNext()
            {
                queryContext.checkpoint();
                try
                {
                    int rowId = merged.nextPosting();
                    if (rowId == PostingList.END_OF_STREAM)
                        return endOfData();
                    int docLength = docLengthsReader.get(rowId);
                    return new BM25Utils.LazyDocTF(pkm, segmentRowIdOffset + rowId, docLength, merged.frequencies());
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            }
        };
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderResultsBy(SSTableReader sstableReader, QueryContext queryContext, List<PrimaryKey> keys, Orderer orderer, int limit) throws IOException
    {
        if (!orderer.isBM25())
            return super.orderResultsBy(sstableReader, queryContext, keys, orderer, limit);
        return InvertedIndexSearcher.orderResultsByBM25(sstable, indexContext, metadata, docLengthsMeta, queryContext, keys, orderer);
    }

    private byte[] encodeTerm(ByteBuffer encoded)
    {
        ByteComparable bc = version.onDiskFormat().encodeForTrie(encoded, indexContext.getValidator());
        return ByteSourceInverse.readBytes(bc.asComparableBytes(encodingVersion));
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("indexContext", indexContext)
                          .add("terms", reader.footer().termCount)
                          .add("blocks", reader.footer().numBlocks)
                          .toString();
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(reader, docLengths);
    }
}
