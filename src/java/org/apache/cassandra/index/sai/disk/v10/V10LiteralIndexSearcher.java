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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.base.MoreObjects;
import io.netty.util.concurrent.FastThreadLocal;
import org.agrona.collections.IntArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.PhraseQuery;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.InvertedIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.postings.MergePostingList;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentMeta;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.disk.v2.PrimaryKeyWithSource;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.MulticastQueryEventListeners;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.Plan;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithByteComparable;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RowIdWithByteComparable;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.CellReader;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.SparseFixedBitSet;
import org.apache.lucene.util.automaton.CompiledAutomaton;

import static org.apache.cassandra.index.sai.disk.v1.SegmentMetadata.INVALID_TOTAL_TERM_COUNT;

/**
 * Executes literal (string, bytes, composite, frozen) {@link Expression} and {@link Orderer} queries
 * against a SAI format JA {@link V10DictionaryReader}.
 */
public final class V10LiteralIndexSearcher extends IndexSearcher implements V10CountingSearcher
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
    private static final int SCRATCH_TERM_LIMIT = 4096;
    private static final int SMALL_CANDIDATE_KEYS_LIMIT = 4 * V10PostingsWriter.BP128_SIZE;
    private static final FastThreadLocal<byte[]> DIRECT_TERM_SCRATCH = new FastThreadLocal<byte[]>()
    {
        @Override
        protected byte[] initialValue()
        {
            return new byte[256];
        }
    };

    private final V10DictionaryReader reader;
    private final QueryEventListener.TrieIndexEventListener perColumnEventListener;
    private final Version version;
    private final ByteComparable.Version encodingVersion;
    private final boolean isRawLiteral;
    private final int truncatedPrefixBytes;
    private final boolean hasCompletePostings;
    private final boolean noShadowedRows;
    private final SSTableReader sstable;
    @Nullable
    private final SegmentMetadata.ComponentMetadata docLengthsMeta;
    @Nullable
    private final FileHandle docLengths;

    public V10LiteralIndexSearcher(SSTableContext sstableContext,
                                   PerIndexFiles perIndexFiles,
                                   SegmentMetadata segmentMetadata,
                                   IndexContext indexContext) throws IOException
    {
        super(sstableContext.primaryKeyMapFactory(), perIndexFiles, segmentMetadata, indexContext);
        this.sstable = sstableContext.sstable;
        this.version = segmentMetadata.version;
        this.perColumnEventListener = (QueryEventListener.TrieIndexEventListener) indexContext.getColumnQueryMetrics();
        this.docLengthsMeta = segmentMetadata.componentMetadatas.getOptional(IndexComponentType.DOC_LENGTHS);
        IndexComponents.ForRead perIndexComponents = perIndexFiles.usedPerIndexComponents();
        this.encodingVersion = perIndexComponents.byteComparableVersionFor(IndexComponentType.TERMS_DATA);
        this.isRawLiteral = !TypeUtil.isComposite(indexContext.getValidator());

        V10DictionaryReader openedReader = null;
        FileHandle openedDocLengths = null;
        try
        {
            openedReader = V10OnDiskFormat.openDictionaryReader(indexContext, perIndexFiles, segmentMetadata);
            openedDocLengths = docLengthsMeta == null ? null : perIndexFiles.docLengths();
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(openedDocLengths, openedReader);
            throw t;
        }
        this.reader = openedReader;
        this.docLengths = openedDocLengths;
        this.truncatedPrefixBytes = openedReader.meta().truncatedPrefixBytes;
        this.hasCompletePostings = hasCompletePostings(indexContext, segmentMetadata)
                                   && !hasTruncatedTerms()
                                   && openedReader.meta().postingCount >= segmentMetadata.numRows;
        SegmentMetadata.ComponentMetadata termsMeta = segmentMetadata.componentMetadatas.getOptional(IndexComponentType.TERMS_DATA);
        this.noShadowedRows = termsMeta != null
                              && termsMeta.attributes != null
                              && "1".equals(termsMeta.attributes.get(V10OnDiskFormat.NO_SHADOWED_ROWS));
    }

    public boolean hasTruncatedTerms()
    {
        return truncatedPrefixBytes > 0;
    }

    public boolean hasCompletePostings()
    {
        return hasCompletePostings;
    }

    public boolean hasNoShadowedRows()
    {
        return noShadowedRows;
    }

    /**
     * Returns whether every non-null value in the segment is present in the dictionary postings.
     * Single-valued non-tokenizing literal columns count every non-null cell in {@code numRows}
     * and only indexed terms in {@code totalTermCount}, so equal counts guarantee no oversized
     * or otherwise unindexed term was dropped.
     */
    public static boolean hasCompletePostings(IndexContext indexContext, SegmentMetadata segmentMetadata)
    {
        if (segmentMetadata.numRows < 0 || segmentMetadata.totalTermCount != segmentMetadata.numRows)
            return false;
        if (segmentMetadata.version.onOrAfter(Version.JA)
            && V10SegmentMeta.hasTruncatedTerms(segmentMetadata.componentMetadatas.getOptional(IndexComponentType.TERMS_DATA)))
            return false;
        if (TypeUtil.skipsEmptyValue(indexContext.getValidator()))
            return false;
        return indexContext.supports(Operator.ORDER_BY_ASC) || indexContext.supports(Operator.NORMALIZED_ASC);
    }

    @Override
    public long indexFileCacheSize()
    {
        return reader.memoryUsage();
    }

    public long dictionaryBytes()
    {
        return reader.dictionaryBytes();
    }

    public long sampleAutomatonSelectivity(Expression exp, QueryContext context) throws IOException
    {
        byte[] needle = literalContainsNeedle(exp);
        long estimate = reader.sampleAutomatonSelectivity(needle == null ? exp.getAutomaton() : null,
                                                          needle,
                                                          metadata.numRows,
                                                          context);
        return hasTruncatedTerms() ? Math.min(metadata.numRows, estimate + reader.meta().truncatedRowsCount) : estimate;
    }

    @Nullable
    private byte[] literalContainsNeedle(Expression exp)
    {
        if (!isRawLiteral
            || indexContext.isAnalyzed()
            || exp.getOp() != Expression.Op.AUTOMATON
            || exp.getPatternOperator() != Operator.LIKE_CONTAINS
            || exp.lower == null
            || exp.lower.value.encoded.remaining() < 2)
            return null;
        return ByteBufferUtil.getArray(exp.lower.value.encoded);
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

    public static boolean isBatchablePointExpression(Expression exp)
    {
        return exp.phrase() == null
               && exp.lower != null
               && (exp.getOp().isEquality() || exp.getOp() == Expression.Op.MATCH);
    }

    /**
     * Batched point-predicate lookup returning all non-empty segment {@link PostingList}s.
     */
    public List<PostingList> searchPostingsBatch(List<Expression> expressions, QueryContext context) throws IOException
    {
        if (expressions.isEmpty())
            return Collections.emptyList();

        List<byte[]> terms = new ArrayList<>(expressions.size());
        for (int i = 0; i < expressions.size(); i++)
            terms.add(encodeTermBytes(expressions.get(i)));
        terms.sort(Arrays::compareUnsigned);
        if (hasTruncatedTerms() && terms.size() > 1)
        {
            List<byte[]> unique = new ArrayList<>(terms.size());
            byte[] prev = null;
            for (int i = 0; i < terms.size(); i++)
            {
                byte[] cur = terms.get(i);
                if (prev == null || !Arrays.equals(prev, cur))
                {
                    unique.add(cur);
                    prev = cur;
                }
            }
            terms = unique;
        }

        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        listener.onSegmentHit();
        long startNanos = Clock.Global.nanoTime();
        List<PostingList> result = reader.exactMatchMany(terms, context, listener.postingListEventListener());
        listener.onTraversalComplete(Clock.Global.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
        return result;
    }

    /**
     * Batched point-predicate document frequency lookup returning counts aligned with {@code expressions}.
     */
    public long[] countBatch(List<Expression> expressions, QueryContext context) throws IOException
    {
        int count = expressions.size();
        if (count == 0)
            return new long[0];

        IndexedTerm[] indexed = new IndexedTerm[count];
        for (int i = 0; i < count; i++)
            indexed[i] = new IndexedTerm(i, encodeTermBytes(expressions.get(i)));
        Arrays.sort(indexed, Comparator.comparing(t -> t.bytes, Arrays::compareUnsigned));

        List<byte[]> sortedTerms = new ArrayList<>(count);
        for (int i = 0; i < count; i++)
            sortedTerms.add(indexed[i].bytes);

        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        listener.onSegmentHit();
        long startNanos = Clock.Global.nanoTime();
        long[] sortedCounts = reader.exactCountMany(sortedTerms, context);
        listener.onTraversalComplete(Clock.Global.nanoTime() - startNanos, TimeUnit.NANOSECONDS);

        long[] result = new long[count];
        for (int i = 0; i < count; i++)
            result[indexed[i].index] = sortedCounts[i];
        return result;
    }

    private byte[] encodeTermBytes(Expression exp)
    {
        ByteBuffer encoded = exp.lower.value.encoded;
        if (isRawLiteral)
        {
            if (hasTruncatedTerms() && encoded.remaining() > truncatedPrefixBytes)
                encoded = IndexContext.truncateUtf8Prefix(encoded, truncatedPrefixBytes);
            return ByteBufferUtil.getArray(encoded);
        }
        ByteComparable bc = version.onDiskFormat().encodeForTrie(encoded, indexContext.getValidator());
        return ByteSourceInverse.readBytes(bc.asComparableBytes(encodingVersion));
    }

    private static final class IndexedTerm
    {
        final int index;
        final byte[] bytes;

        IndexedTerm(int index, byte[] bytes)
        {
            this.index = index;
            this.bytes = bytes;
        }
    }

    @Override
    public long count(Expression expression, QueryContext context) throws IOException
    {
        if (expression.lower == null)
            return 0L;
        return exactCountEncoded(expression.lower.value.encoded, context);
    }

    @Override
    public long getMatchingRowsCount(Expression expression, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext) throws IOException
    {
        if (expression.phrase() == null
            && expression.lower != null
            && (expression.getOp().isEquality() || expression.getOp() == Expression.Op.MATCH))
        {
            QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(queryContext, perColumnEventListener);
            listener.onSegmentHit();
            long startNanos = Clock.Global.nanoTime();
            long count = count(expression, queryContext);
            listener.onTraversalComplete(Clock.Global.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
            return count;
        }
        return super.getMatchingRowsCount(expression, keyRange, queryContext);
    }

    private long exactCountEncoded(ByteBuffer encoded, QueryContext context) throws IOException
    {
        if (isRawLiteral)
        {
            if (hasTruncatedTerms() && encoded.remaining() > truncatedPrefixBytes)
                encoded = IndexContext.truncateUtf8Prefix(encoded, truncatedPrefixBytes);
            int len = encoded.remaining();
            if (encoded.hasArray())
                return reader.exactCount(encoded.array(), encoded.arrayOffset() + encoded.position(), len, context);
            if (len <= SCRATCH_TERM_LIMIT)
            {
                byte[] scratch = DIRECT_TERM_SCRATCH.get();
                if (scratch.length < len)
                {
                    scratch = new byte[Math.max(len, scratch.length * 2)];
                    DIRECT_TERM_SCRATCH.set(scratch);
                }
                FastByteOperations.copy(encoded, encoded.position(), scratch, 0, len);
                return reader.exactCount(scratch, 0, len, context);
            }
            byte[] bytes = ByteBufferUtil.getArray(encoded);
            return reader.exactCount(bytes, 0, bytes.length, context);
        }
        ByteComparable bc = version.onDiskFormat().encodeForTrie(encoded, indexContext.getValidator());
        byte[] termBytes = ByteSourceInverse.readBytes(bc.asComparableBytes(encodingVersion));
        return reader.exactCount(termBytes, 0, termBytes.length, context);
    }

    @Override
    public PostingList postings(Expression expression, QueryContext context) throws IOException
    {
        PostingList postings = searchPosting(expression, null, context);
        return postings == null ? PostingList.EMPTY : postings;
    }

    @Override
    public void visitValues(ValueVisitor visitor, QueryContext context) throws IOException
    {
        // the terms of the types that support counts are the values
        reader.visitTerms((term, postings) -> visitor.visit(ByteBuffer.wrap(term), postings), context);
    }

    @Override
    public PostingList searchSegmentPosting(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context) throws IOException
    {
        return searchPosting(exp, keyRange, context);
    }

    private PostingList searchPosting(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context) throws IOException
    {
        if (logger.isTraceEnabled())
            logger.trace(indexContext.logMessage("Searching JA literal segment on expression '{}'..."), exp);

        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        listener.onSegmentHit();
        long startNanos = Clock.Global.nanoTime();

        PostingList result;
        if (exp.phrase() != null)
        {
            result = phraseMatch(exp.phrase(), context, listener.postingListEventListener());
        }
        else if (exp.getOp().isEquality() || exp.getOp() == Expression.Op.MATCH)
        {
            result = exactMatchEncoded(exp.lower.value.encoded, false, listener.postingListEventListener());
        }
        else
        {
            if (exp.isLiteralTermRange())
            {
                byte[] lower = exp.lower == null ? null : ByteBufferUtil.getArray(exp.lower.value.encoded);
                boolean lowerInc = exp.lower == null || exp.lower.inclusive;
                byte[] upper = exp.upper == null ? null : ByteBufferUtil.getArray(exp.upper.value.encoded);
                boolean upperInc = exp.upper == null || exp.upper.inclusive;
                if (hasTruncatedTerms())
                {
                    int lowerPrefixLen = Math.max(0, truncatedPrefixBytes - 3);
                    if (lower != null && lower.length >= lowerPrefixLen)
                    {
                        lower = IndexContext.rawPrefix(lower, lowerPrefixLen);
                        lowerInc = true;
                    }
                    if (upper != null && upper.length > truncatedPrefixBytes)
                    {
                        upper = IndexContext.rawPrefix(upper, truncatedPrefixBytes);
                        upperInc = true;
                    }
                }
                result = reader.rangeMatch(lower, lowerInc, upper, upperInc, null, context,
                                           new SegmentRows(keyRange), listener, listener.postingListEventListener());
            }
            else if (exp.getOp() == Expression.Op.RANGE)
            {
                ByteComparable lowerBc = exp.getEncodedLowerBoundByteComparable(version);
                ByteComparable upperBc = exp.getEncodedUpperBoundByteComparable(version);
                byte[] lower = lowerBc == null ? null : ByteSourceInverse.readBytes(lowerBc.asComparableBytes(encodingVersion));
                byte[] upper = upperBc == null ? null : ByteSourceInverse.readBytes(upperBc.asComparableBytes(encodingVersion));
                result = reader.rangeMatch(lower, true, upper, true, null, context,
                                           new SegmentRows(keyRange), listener, listener.postingListEventListener());
            }
            else if (exp.getOp() == Expression.Op.PREFIX)
            {
                byte[] lower = ByteBufferUtil.getArray(exp.lower.value.encoded);
                if (hasTruncatedTerms() && lower.length > truncatedPrefixBytes)
                {
                    byte[] trunc = IndexContext.truncateUtf8Prefix(lower, truncatedPrefixBytes);
                    result = reader.exactMatch(trunc, 0, trunc.length, false, listener.postingListEventListener());
                }
                else
                {
                    byte[] upper = AutomatonQueries.prefixUpperBound(lower);
                    result = reader.rangeMatch(lower, true, upper, false, null, context,
                                               new SegmentRows(keyRange), listener, listener.postingListEventListener());
                }
            }
            else if (exp.getOp() == Expression.Op.AUTOMATON)
            {
                if (!indexContext.isLiteral() || TypeUtil.isComposite(indexContext.getValidator()))
                    throw new IllegalStateException(indexContext.logMessage("Automaton matching is only supported on non-composite literal indexes"));

                byte[] needle = literalContainsNeedle(exp);
                if (needle != null)
                {
                    result = reader.containsLiteralMatch(needle, context, new SegmentRows(keyRange),
                                                         listener, listener.postingListEventListener());
                }
                else
                {
                    byte[] commonPrefix = exp.getAutomatonCommonPrefix();
                    byte[] lower = commonPrefix.length == 0 ? null : commonPrefix;
                    byte[] upper = AutomatonQueries.prefixUpperBound(commonPrefix);
                    result = reader.rangeMatch(lower, true, upper, false, exp.getAutomaton(), context,
                                               new SegmentRows(keyRange), listener, listener.postingListEventListener());
                }
                if (hasTruncatedTerms())
                    result = unionWithTruncatedRows(result, context, listener.postingListEventListener());
            }
            else
            {
                throw new IllegalArgumentException(indexContext.logMessage("Unsupported expression: " + exp));
            }
        }

        listener.onTraversalComplete(Clock.Global.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
        return result;
    }

    private PostingList phraseMatch(PhraseQuery phrase, QueryContext context,
                                    QueryEventListener.PostingListEventListener listener) throws IOException
    {
        PostingList[] lists = new PostingList[phrase.terms().size()];
        Prefetches prefetches = null;
        try
        {
            int smallest = Integer.MAX_VALUE;
            boolean hasExternal = false;
            for (int i = 0; i < lists.length; i++)
            {
                context.checkpoint();
                byte[] term = ByteBufferUtil.getArray(phrase.terms().get(i));
                lists[i] = reader.exactMatch(term, 0, term.length, true, true, listener);
                if (lists[i] == null)
                {
                    FileUtils.closeQuietly(lists);
                    return null;
                }
                if (lists[i] instanceof V10PostingList)
                {
                    V10PostingList pl = (V10PostingList) lists[i];
                    pl.setQueryContext(context);
                    if (pl.blocksStart() >= 0L || pl.positionsFile() != null)
                        hasExternal = true;
                }
                smallest = Math.min(smallest, lists[i].size());
            }
            if (hasExternal && context != null && reader.loadsAhead())
            {
                prefetches = context.prefetches().part();
                boolean asked = false;
                for (int i = 0; i < lists.length; i++)
                {
                    if (lists[i] instanceof V10PostingList)
                    {
                        V10PostingList pl = (V10PostingList) lists[i];
                        if (pl.blocksStart() >= 0L && pl.postingsFile() != null)
                        {
                            pl.prefetchDirectory(prefetches);
                            long block0End = Math.min(pl.footerOffset(), pl.blocksStart() + PageAware.PAGE_SIZE);
                            if (block0End > pl.blocksStart())
                                prefetches.ask(pl.postingsFile(), pl.blocksStart(), block0End);
                            asked = true;
                        }
                    }
                }
                if (asked)
                    prefetches.start();
            }
            return new PhrasePostingList(phrase, context, lists, smallest, prefetches);
        }
        catch (Throwable t)
        {
            Throwables.closeNonNullAndAddSuppressed(t, prefetches);
            Throwables.closeNonNullAndAddSuppressed(t, lists);
            throw t;
        }
    }

    /** Intersect row IDs before reading any external position deltas. */
    private static final class PhrasePostingList implements PostingList
    {
        private final PhraseQuery phrase;
        private final QueryContext context;
        private final PostingList[] lists;
        private final int size;
        @Nullable
        private final Prefetches prefetches;
        private final int[] rows;
        private final int[][] positions;
        private final int[] posCounts;
        private final long[] posRange = new long[2];
        private final long[] lastPrefetchedPosStart;

        PhrasePostingList(PhraseQuery phrase,
                          QueryContext context,
                          PostingList[] lists,
                          int size,
                          @Nullable Prefetches prefetches)
        {
            this.phrase = phrase;
            this.context = context;
            this.lists = lists;
            this.size = size;
            this.prefetches = prefetches;
            this.rows = new int[lists.length];
            Arrays.fill(rows, -1);
            this.positions = new int[lists.length][];
            this.posCounts = new int[lists.length];
            this.lastPrefetchedPosStart = new long[lists.length];
            Arrays.fill(lastPrefetchedPosStart, -1L);
        }

        @Override
        public int nextPosting() throws IOException
        {
            return findMatch(lists[0].nextPosting());
        }

        @Override
        public int advance(int targetRowID) throws IOException
        {
            return findMatch(lists[0].advance(targetRowID));
        }

        private int findMatch(int row) throws IOException
        {
            outer:
            while (row != END_OF_STREAM)
            {
                context.checkpoint();
                for (int i = 1; i < lists.length; i++)
                {
                    if (rows[i] < row)
                        rows[i] = lists[i].advance(row);
                    if (rows[i] == END_OF_STREAM)
                        return END_OF_STREAM;
                    if (rows[i] > row)
                    {
                        row = lists[0].advance(rows[i]);
                        continue outer;
                    }
                }

                if (prefetches != null)
                {
                    boolean asked = false;
                    for (int i = 0; i < lists.length; i++)
                    {
                        if (lists[i] instanceof V10PostingList)
                        {
                            V10PostingList pl = (V10PostingList) lists[i];
                            if (pl.positionBlockRange(posRange) && pl.positionsFile() != null && posRange[0] != lastPrefetchedPosStart[i])
                            {
                                lastPrefetchedPosStart[i] = posRange[0];
                                prefetches.ask(pl.positionsFile(), posRange[0], posRange[1]);
                                asked = true;
                            }
                        }
                    }
                    if (asked)
                        prefetches.start();
                }

                for (int i = 0; i < lists.length; i++)
                {
                    int freq = lists[i].frequency();
                    int[] buf = positions[i];
                    if (buf == null || buf.length < freq)
                    {
                        buf = new int[Math.max(freq, 16)];
                        positions[i] = buf;
                    }
                    posCounts[i] = lists[i].readPositions(buf);
                }
                if (phrase.matches(positions, posCounts))
                    return row;
                row = lists[0].nextPosting();
            }
            return END_OF_STREAM;
        }

        @Override
        public int size()
        {
            return size;
        }

        @Override
        public void close() throws IOException
        {
            Throwable fail = Throwables.close(null, prefetches);
            fail = Throwables.close(fail, lists);
            Throwables.maybeFail(fail, IOException.class);
        }
    }

    private PostingList exactMatchEncoded(ByteBuffer encoded,
                                          boolean readFrequencies,
                                          @Nullable QueryEventListener.PostingListEventListener postingListener) throws IOException
    {
        if (isRawLiteral)
        {
            if (hasTruncatedTerms() && encoded.remaining() > truncatedPrefixBytes)
                encoded = IndexContext.truncateUtf8Prefix(encoded, truncatedPrefixBytes);
            int len = encoded.remaining();
            if (encoded.hasArray())
                return reader.exactMatch(encoded.array(), encoded.arrayOffset() + encoded.position(), len, readFrequencies, postingListener);
            if (len <= SCRATCH_TERM_LIMIT)
            {
                byte[] scratch = DIRECT_TERM_SCRATCH.get();
                if (scratch.length < len)
                {
                    scratch = new byte[Math.max(len, scratch.length * 2)];
                    DIRECT_TERM_SCRATCH.set(scratch);
                }
                FastByteOperations.copy(encoded, encoded.position(), scratch, 0, len);
                return reader.exactMatch(scratch, 0, len, readFrequencies, postingListener);
            }
            byte[] bytes = ByteBufferUtil.getArray(encoded);
            return reader.exactMatch(bytes, 0, bytes.length, readFrequencies, postingListener);
        }
        ByteComparable bc = version.onDiskFormat().encodeForTrie(encoded, indexContext.getValidator());
        byte[] termBytes = ByteSourceInverse.readBytes(bc.asComparableBytes(encodingVersion));
        return reader.exactMatch(termBytes, 0, termBytes.length, readFrequencies, postingListener);
    }

    @Nullable
    private PostingList unionWithTruncatedRows(@Nullable PostingList base,
                                               @Nullable QueryContext context,
                                               @Nullable QueryEventListener.PostingListEventListener postingListener) throws IOException
    {
        PostingList truncated = null;
        try
        {
            truncated = reader.openTruncatedRows(context, postingListener);
            if (truncated == null)
                return base;
            if (base == null)
                return truncated;
            return MergePostingList.merge(List.of(base, truncated));
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(base);
            FileUtils.closeQuietly(truncated);
            throw t;
        }
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderBy(Orderer orderer, Expression slice, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, int limit) throws IOException
    {
        if (!orderer.isBM25())
        {
            if (!hasTruncatedTerms())
                return toMetaSortedIterator(openOrderedPostings(slice, orderer, queryContext), queryContext);
            return orderByWithTruncatedRows(orderer, slice, keyRange, queryContext, limit);
        }

        return orderByBM25(orderer, queryContext, limit, null);
    }

    /**
     * Lazily walks the ordered dictionary in {@code truncatedPrefixBytes - 3} prefix groups. Terms shorter than
     * {@code truncatedPrefixBytes - 3} cannot collide with any truncated value and are emitted directly with zero
     * cell reads. Only terms of length {@code >= truncatedPrefixBytes - 3} sharing a group prefix are sorted with
     * full cell values for truncated rows, using a bounded top-K heap with refill so large collision groups stay
     * bounded in heap.
     */
    private CloseableIterator<PrimaryKeyWithSortKey> orderByWithTruncatedRows(Orderer orderer,
                                                                              @Nullable Expression slice,
                                                                              @Nullable AbstractBounds<PartitionPosition> keyRange,
                                                                              QueryContext queryContext,
                                                                              int limit) throws IOException
    {
        SparseFixedBitSet truncatedSet = new SparseFixedBitSet(1 + metadata.toSegmentRowId(metadata.maxSSTableRowId));
        int truncatedCount = 0;
        try (PostingList truncatedPostings = reader.openTruncatedRows(queryContext, null))
        {
            if (truncatedPostings != null)
            {
                for (int row = truncatedPostings.nextPosting(); row != PostingList.END_OF_STREAM; row = truncatedPostings.nextPosting())
                {
                    queryContext.checkpointPeriodically(truncatedCount++);
                    truncatedSet.set(row);
                }
            }
        }
        if (truncatedCount == 0)
            return toMetaSortedIterator(openOrderedPostings(slice, orderer, queryContext), queryContext);

        int groupPrefixLen = Math.max(1, truncatedPrefixBytes - 3);
        byte[] lower = null;
        boolean lowerInc = true;
        byte[] upper = null;
        boolean upperInc = true;
        CompiledAutomaton automaton = null;
        if (slice != null)
        {
            if (slice.getOp() == Expression.Op.PREFIX)
            {
                byte[] prefix = ByteBufferUtil.getArray(slice.lower.value.encoded);
                if (prefix.length >= groupPrefixLen)
                    prefix = Arrays.copyOf(prefix, groupPrefixLen);
                lower = prefix.length == 0 ? null : prefix;
                upper = AutomatonQueries.prefixUpperBound(prefix);
                upperInc = false;
            }
            else if (slice.getOp() == Expression.Op.AUTOMATON)
            {
                byte[] prefix = slice.getAutomatonCommonPrefix();
                if (prefix.length >= groupPrefixLen)
                    prefix = Arrays.copyOf(prefix, groupPrefixLen);
                lower = prefix.length == 0 ? null : prefix;
                upper = AutomatonQueries.prefixUpperBound(prefix);
                upperInc = false;
                automaton = slice.getAutomaton();
            }
            else if (slice.isLiteralTermRange())
            {
                lower = slice.lower == null ? null : ByteBufferUtil.getArray(slice.lower.value.encoded);
                lowerInc = slice.lower == null || slice.lower.inclusive;
                upper = slice.upper == null ? null : ByteBufferUtil.getArray(slice.upper.value.encoded);
                upperInc = slice.upper == null || slice.upper.inclusive;
                if (lower != null && lower.length >= groupPrefixLen)
                {
                    lower = Arrays.copyOf(lower, groupPrefixLen);
                    lowerInc = true;
                }
                if (upper != null && upper.length > truncatedPrefixBytes)
                {
                    upper = Arrays.copyOf(upper, truncatedPrefixBytes);
                    upperInc = true;
                }
            }
        }

        byte[] scanResumeTerm = orderer.resumeTerm;
        int scanResumeRow = resumeRow(orderer);
        if (scanResumeTerm != null && scanResumeTerm.length >= groupPrefixLen)
        {
            byte[] resumeGroup = Arrays.copyOf(scanResumeTerm, groupPrefixLen);
            if (orderer.isAscending())
            {
                scanResumeTerm = resumeGroup;
                scanResumeRow = 0;
            }
            else
            {
                byte[] groupUpper = AutomatonQueries.prefixUpperBound(resumeGroup);
                if (groupUpper != null && (upper == null || Arrays.compareUnsigned(groupUpper, 0, groupUpper.length, upper, 0, upper.length) <= 0))
                {
                    upper = groupUpper;
                    upperInc = false;
                }
                scanResumeTerm = null;
                scanResumeRow = 0;
            }
        }

        if (isEmptyByteRange(lower, lowerInc, upper, upperInc))
            return CloseableIterator.emptyIterator();

        CloseableIterator<RowIdWithByteComparable> walk = null;
        PrimaryKeyMap pkm = null;
        try
        {
            walk = reader.orderedPostings(lower, lowerInc, upper, upperInc, null, orderer.isAscending(), queryContext,
                                          scanResumeTerm, scanResumeRow);
            pkm = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap();
            return new LazyTruncatedOrderByIterator(walk, pkm, truncatedSet, groupPrefixLen,
                                                    orderer, slice, automaton, keyRange, queryContext, limit);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(walk);
            FileUtils.closeQuietly(pkm);
            throw t;
        }
    }

    private static boolean isEmptyByteRange(@Nullable byte[] lower, boolean lowerInc,
                                            @Nullable byte[] upper, boolean upperInc)
    {
        if (lower == null || upper == null)
            return false;
        int cmp = Arrays.compareUnsigned(lower, 0, lower.length, upper, 0, upper.length);
        return cmp > 0 || (cmp == 0 && !(lowerInc && upperInc));
    }

    private static boolean hasPrefix(byte[] term, byte[] prefix)
    {
        return term.length >= prefix.length && Arrays.equals(term, 0, prefix.length, prefix, 0, prefix.length);
    }

    private static final long MAX_GROUP_WINDOW_BYTES = 4L * 1024 * 1024;

    private static final class SizedEntry
    {
        final PrimaryKeyWithByteComparable entry;
        final int bytes;

        SizedEntry(PrimaryKeyWithByteComparable entry, int bytes)
        {
            this.entry = entry;
            this.bytes = bytes;
        }
    }

    private final class LazyTruncatedOrderByIterator extends AbstractIterator<PrimaryKeyWithSortKey>
    {
        private final CloseableIterator<RowIdWithByteComparable> walk;
        private final PrimaryKeyMap pkm;
        private final SparseFixedBitSet truncatedSet;
        private final int groupPrefixLen;
        private final Orderer orderer;
        private final Comparator<PrimaryKeyWithByteComparable> groupComparator;
        private final Comparator<SizedEntry> heapComparator;
        @Nullable
        private final Expression slice;
        @Nullable
        private final CompiledAutomaton automaton;
        @Nullable
        private final AbstractBounds<PartitionPosition> keyRange;
        private final QueryContext queryContext;
        private final ColumnMetadata column;
        @Nullable
        private final ColumnFilter staticFilter;
        private int windowSize;
        private long activeHeapBytes;
        @Nullable
        private PrimaryKeyWithByteComparable overflowCutoff;

        @Nullable
        private CellReader cells;
        @Nullable
        private RowIdWithByteComparable peekedItem;
        @Nullable
        private byte[] peekedTermBytes;

        @Nullable
        private PrimaryKeyWithByteComparable[] groupBatch;
        private int groupBatchIdx;
        private int groupBatchLen;
        @Nullable
        private byte[] activeGroupPrefix;
        private boolean activeGroupOverflow;
        @Nullable
        private PrimaryKeyWithByteComparable lastEmittedInGroup;

        LazyTruncatedOrderByIterator(CloseableIterator<RowIdWithByteComparable> walk,
                                     PrimaryKeyMap pkm,
                                     SparseFixedBitSet truncatedSet,
                                     int groupPrefixLen,
                                     Orderer orderer,
                                     @Nullable Expression slice,
                                     @Nullable CompiledAutomaton automaton,
                                     @Nullable AbstractBounds<PartitionPosition> keyRange,
                                     QueryContext queryContext,
                                     int limit)
        {
            this.walk = walk;
            this.pkm = pkm;
            this.truncatedSet = truncatedSet;
            this.groupPrefixLen = groupPrefixLen;
            this.orderer = orderer;
            this.groupComparator = (a, b) -> {
                int cmp = orderer.compareTerms(a.term(), b.term());
                if (cmp != 0)
                    return orderer.isAscending() ? cmp : -cmp;
                return PrimaryKey.STATIC_BEFORE_ROWS.compare(a.primaryKey(), b.primaryKey());
            };
            this.heapComparator = (a, b) -> groupComparator.compare(b.entry, a.entry);
            this.slice = slice;
            this.automaton = automaton;
            this.keyRange = keyRange;
            this.queryContext = queryContext;
            this.column = indexContext.getDefinition();
            this.staticFilter = column.isStatic() ? ColumnFilter.selection(RegularAndStaticColumns.of(column)) : null;
            this.windowSize = Math.max(64, Math.min(limit <= 0 ? 1024 : limit, 4096));
        }

        @Override
        protected PrimaryKeyWithSortKey computeNext()
        {
            try
            {
                while (true)
                {
                    if (groupBatch != null && groupBatchIdx < groupBatchLen)
                    {
                        PrimaryKeyWithByteComparable next = groupBatch[groupBatchIdx++];
                        lastEmittedInGroup = next;
                        return next;
                    }

                    if (activeGroupPrefix != null && activeGroupOverflow)
                    {
                        refillActiveGroup();
                        if (groupBatch != null && groupBatchIdx < groupBatchLen)
                            continue;
                    }

                    activeGroupPrefix = null;
                    activeGroupOverflow = false;
                    lastEmittedInGroup = null;
                    groupBatch = null;
                    groupBatchIdx = 0;
                    groupBatchLen = 0;

                    RowIdWithByteComparable item;
                    byte[] termBytes;
                    if (peekedItem != null)
                    {
                        item = peekedItem;
                        termBytes = peekedTermBytes;
                        peekedItem = null;
                        peekedTermBytes = null;
                    }
                    else
                    {
                        if (!walk.hasNext())
                            return endOfData();
                        item = walk.next();
                        termBytes = ByteSourceInverse.readBytes(TypeUtil.termBytes(item.term()));
                    }

                    queryContext.checkpoint();

                    if (termBytes.length < groupPrefixLen)
                    {
                        if (automaton != null && !LikePatterns.accepts(automaton, termBytes))
                            continue;
                        PrimaryKey pk = pkm.primaryKeyFromRowId(metadata.segmentRowIdOffset + item.getSegmentRowId());
                        if (keyRange != null && !keyRange.contains(pk.partitionKey()))
                            continue;
                        PrimaryKeyWithByteComparable entry = new PrimaryKeyWithByteComparable(indexContext, sstable.descriptor.id, pk, item.term());
                        if (!orderer.isAfterCursor(entry))
                            continue;
                        return entry;
                    }

                    loadPrefixGroup(item, termBytes);
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private void loadPrefixGroup(RowIdWithByteComparable firstItem, byte[] firstTermBytes)
        {
            byte[] groupPrefix = Arrays.copyOf(firstTermBytes, groupPrefixLen);
            PriorityQueue<SizedEntry> heap = new PriorityQueue<>(Math.min(windowSize, 64), heapComparator);
            activeHeapBytes = 0L;
            overflowCutoff = null;
            offerGroupItem(firstItem.getSegmentRowId(), firstTermBytes, firstItem.term(), null, heap);

            while (walk.hasNext())
            {
                RowIdWithByteComparable next = walk.next();
                byte[] nextTermBytes = ByteSourceInverse.readBytes(TypeUtil.termBytes(next.term()));
                if (!hasPrefix(nextTermBytes, groupPrefix))
                {
                    peekedItem = next;
                    peekedTermBytes = nextTermBytes;
                    break;
                }
                queryContext.checkpoint();
                offerGroupItem(next.getSegmentRowId(), nextTermBytes, next.term(), null, heap);
            }

            installGroupBatch(heap, groupPrefix, overflowCutoff != null);
        }

        private void refillActiveGroup() throws IOException
        {
            windowSize = Math.min(windowSize * 2, 4096);
            PriorityQueue<SizedEntry> heap = new PriorityQueue<>(Math.min(windowSize, 64), heapComparator);
            activeHeapBytes = 0L;
            overflowCutoff = null;
            byte[] groupUpper = AutomatonQueries.prefixUpperBound(activeGroupPrefix);
            try (CloseableIterator<RowIdWithByteComparable> scoped = reader.orderedPostings(activeGroupPrefix, true, groupUpper, false,
                                                                                            null, orderer.isAscending(), queryContext))
            {
                while (scoped.hasNext())
                {
                    queryContext.checkpoint();
                    RowIdWithByteComparable item = scoped.next();
                    byte[] termBytes = ByteSourceInverse.readBytes(TypeUtil.termBytes(item.term()));
                    offerGroupItem(item.getSegmentRowId(), termBytes, item.term(), lastEmittedInGroup, heap);
                }
            }
            installGroupBatch(heap, activeGroupPrefix, overflowCutoff != null);
        }

        private void offerGroupItem(int rowId,
                                    byte[] termBytes,
                                    ByteComparable termComparable,
                                    @Nullable PrimaryKeyWithByteComparable afterEntry,
                                    PriorityQueue<SizedEntry> heap)
        {
            boolean isTruncated = rowId >= 0 && rowId < truncatedSet.length() && truncatedSet.get(rowId);
            PrimaryKeyWithByteComparable entry;
            int entryBytes;
            if (!isTruncated)
            {
                if (automaton != null && !LikePatterns.accepts(automaton, termBytes))
                    return;
                PrimaryKey pk = pkm.primaryKeyFromRowId(metadata.segmentRowIdOffset + rowId);
                if (keyRange != null && !keyRange.contains(pk.partitionKey()))
                    return;
                if (slice != null && automaton == null && !slice.isIndexedLiteralTermSatisfiedBy(termBytes))
                    return;
                entry = new PrimaryKeyWithByteComparable(indexContext, sstable.descriptor.id, pk, termComparable);
                entryBytes = termBytes.length;
            }
            else
            {
                PrimaryKey pk = pkm.primaryKeyFromRowId(metadata.segmentRowIdOffset + rowId);
                if (keyRange != null && !keyRange.contains(pk.partitionKey()))
                    return;
                ByteBuffer raw = readFullColumnValueLazy(pk);
                if (raw == null)
                    return;
                if (slice != null && !slice.isSatisfiedBy(raw))
                    return;
                ByteBuffer sortKey = indexContext.sortKey(raw);
                if (sortKey == null)
                    return;
                ByteComparable encoded = v -> ByteSource.preencoded(sortKey);
                entry = new PrimaryKeyWithByteComparable(indexContext, sstable.descriptor.id, pk, encoded);
                entryBytes = sortKey.remaining();
            }

            if (!orderer.isAfterCursor(entry))
                return;
            if (afterEntry != null && groupComparator.compare(entry, afterEntry) <= 0)
                return;
            if (overflowCutoff != null && groupComparator.compare(entry, overflowCutoff) >= 0)
                return;

            if (!heap.isEmpty()
                && (heap.size() >= windowSize || activeHeapBytes + entryBytes > MAX_GROUP_WINDOW_BYTES)
                && groupComparator.compare(entry, heap.peek().entry) >= 0)
            {
                updateOverflowCutoff(entry);
                return;
            }
            heap.add(new SizedEntry(entry, entryBytes));
            activeHeapBytes += entryBytes;
            while (heap.size() > 1 && (heap.size() > windowSize || activeHeapBytes > MAX_GROUP_WINDOW_BYTES))
            {
                SizedEntry evicted = heap.poll();
                activeHeapBytes -= evicted.bytes;
                updateOverflowCutoff(evicted.entry);
            }
        }

        private void updateOverflowCutoff(PrimaryKeyWithByteComparable candidate)
        {
            if (overflowCutoff == null || groupComparator.compare(candidate, overflowCutoff) < 0)
                overflowCutoff = candidate;
        }

        private void installGroupBatch(PriorityQueue<SizedEntry> heap, byte[] groupPrefix, boolean overflow)
        {
            int count = heap.size();
            if (count == 0)
            {
                groupBatch = null;
                groupBatchIdx = 0;
                groupBatchLen = 0;
                activeGroupPrefix = null;
                activeGroupOverflow = false;
                return;
            }
            PrimaryKeyWithByteComparable[] sorted = new PrimaryKeyWithByteComparable[count];
            for (int i = count - 1; i >= 0; i--)
                sorted[i] = heap.poll().entry;
            groupBatch = sorted;
            groupBatchIdx = 0;
            groupBatchLen = count;
            activeGroupPrefix = overflow ? groupPrefix : null;
            activeGroupOverflow = overflow;
        }

        @Nullable
        private ByteBuffer readFullColumnValueLazy(PrimaryKey pk)
        {
            if (column.isRegular() && cells == null)
                cells = sstable.cellReader(column);
            return readFullColumnValue(pk, column, cells, staticFilter);
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(walk);
            FileUtils.closeQuietly(cells);
            FileUtils.closeQuietly(pkm);
        }
    }

    @Nullable
    private ByteBuffer readFullColumnValue(PrimaryKey pk,
                                           ColumnMetadata column,
                                           @Nullable CellReader cells,
                                           @Nullable ColumnFilter staticFilter)
    {
        if (column.isPrimaryKeyColumn())
            return indexContext.primaryKeyValue(pk);
        if (column.isStatic())
        {
            try (UnfilteredRowIterator rows = sstable.rowIterator(pk.partitionKey(), Slices.NONE, staticFilter, false, SSTableReadsListener.NOOP_LISTENER))
            {
                Cell<?> cell = rows.staticRow().getCell(column);
                return cell == null || cell.isTombstone() ? null : cell.buffer();
            }
        }
        Cell<?> cell = cells.read(pk.partitionKey(), pk.clustering());
        return cell == null || cell.isTombstone() ? null : cell.buffer();
    }

    /**
     * Executes a BM25 top-K query against this format JA segment, recording optional block-skipping
     * statistics when {@code stats} is non-null.
     */
    public CloseableIterator<PrimaryKeyWithSortKey> orderByBM25(Orderer orderer,
                                                                QueryContext queryContext,
                                                                int limit,
                                                                @Nullable V10Bm25Scorer.Stats stats) throws IOException
    {
        return orderByBM25(orderer, queryContext, limit, null, stats);
    }

    CloseableIterator<PrimaryKeyWithSortKey> orderByBM25(Orderer orderer,
                                                         QueryContext queryContext,
                                                         int limit,
                                                         @Nullable List<PrimaryKey> keys,
                                                         @Nullable V10Bm25Scorer.Stats stats) throws IOException
    {
        if (docLengthsMeta == null || docLengths == null)
        {
            throw new FeatureNeedsIndexRebuildException(String.format(QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25,
                                                                      indexContext.getIndexName()));
        }

        List<ByteBuffer> queryTerms = orderer.getQueryTerms();
        int minimum = orderer.minimumShouldMatch();
        if (queryTerms.isEmpty() || minimum > queryTerms.size())
            return CloseableIterator.emptyIterator();

        if (hasTruncatedTerms())
            return orderTruncatedBM25(orderer, queryContext, limit, keys, queryTerms, minimum);

        boolean isOldFormat = metadata.totalTermCount == INVALID_TOTAL_TERM_COUNT
                              || orderer.bm25stats.hasOldFormatIndex();
        double avgDocLength = orderer.bm25stats.getAvgDocLength();
        if (isOldFormat || limit <= 0 || limit == Integer.MAX_VALUE || avgDocLength <= 0.0 || !Double.isFinite(avgDocLength))
        {
            if (keys != null)
                return InvertedIndexSearcher.orderResultsByBM25(sstable, indexContext, metadata, docLengthsMeta, queryContext, keys, orderer);

            return InvertedIndexSearcher.orderByBM25(sstable,
                                                     primaryKeyMapFactory,
                                                     indexContext,
                                                     metadata,
                                                     docLengthsMeta,
                                                     docLengths,
                                                     perColumnEventListener,
                                                     queryContext,
                                                     orderer,
                                                     (term, listener) -> lookupBM25Term(term, listener),
                                                     true);
        }

        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(queryContext, perColumnEventListener);
        int termCount = queryTerms.size();
        PostingList[] postingLists = new PostingList[termCount];
        DocLengthsReader docLengthsReader = null;
        PrimaryKeyMap pkm = null;
        boolean handedOff = false;
        try
        {
            boolean anyBlockImpacts = false;
            List<ByteBuffer> presentTerms = minimum < termCount ? new ArrayList<>(termCount) : null;
            int opened = 0;
            for (int i = 0; i < termCount; i++)
            {
                queryContext.checkpointPeriodically(i);
                PostingList postings = lookupBM25Term(queryTerms.get(i), listener);
                if (postings == null || postings.isEmpty())
                {
                    FileUtils.closeQuietly(postings);
                    if (opened + termCount - i - 1 < minimum)
                        return CloseableIterator.emptyIterator();
                    continue;
                }
                postingLists[opened++] = postings;
                if (presentTerms != null)
                    presentTerms.add(queryTerms.get(i));
                if (postings instanceof V10PostingList && ((V10PostingList) postings).hasBlockImpacts())
                    anyBlockImpacts = true;
            }

            if (opened < termCount)
            {
                postingLists = Arrays.copyOf(postingLists, opened);
                queryTerms = presentTerms;
            }

            if (!anyBlockImpacts && keys == null)
            {
                // All posting lists fit inline or in a single block; score the already-opened lists directly.
                CloseableIterator<PrimaryKeyWithSortKey> scored = InvertedIndexSearcher.scoreOpenedBM25Postings(sstable,
                                                                                                                primaryKeyMapFactory,
                                                                                                                indexContext,
                                                                                                                metadata,
                                                                                                                docLengthsMeta,
                                                                                                                docLengths,
                                                                                                                queryContext,
                                                                                                                orderer,
                                                                                                                queryTerms,
                                                                                                                postingLists);
                handedOff = true;
                return scored;
            }

            pkm = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap();
            SparseFixedBitSet filter = null;
            if (keys != null)
            {
                filter = matchingRows(keys, pkm, queryContext);
                if (filter == null)
                    return CloseableIterator.emptyIterator();
                limit = Math.min(limit, keys.size());
            }

            docLengthsReader = new DocLengthsReader(docLengths, docLengthsMeta, metadata.version);
            CloseableIterator<PrimaryKeyWithSortKey> result = V10Bm25Scorer.score(sstable.descriptor.id,
                                                                                  pkm,
                                                                                  indexContext,
                                                                                  metadata.segmentRowIdOffset,
                                                                                  docLengthsReader,
                                                                                  postingLists,
                                                                                  queryTerms,
                                                                                  minimum,
                                                                                  orderer.bm25stats,
                                                                                  queryContext,
                                                                                  limit,
                                                                                  filter,
                                                                                  stats);
            handedOff = true;
            return result;
        }
        finally
        {
            if (!handedOff)
            {
                for (PostingList postings : postingLists)
                    FileUtils.closeQuietly(postings);
                FileUtils.closeQuietly(docLengthsReader);
                FileUtils.closeQuietly(pkm);
            }
        }
    }

    @Nullable
    public PostingList openBM25TermPostings(ByteBuffer term, QueryContext queryContext) throws IOException
    {
        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(queryContext, perColumnEventListener);
        return lookupBM25Term(term, listener);
    }

    public V10DictionaryReader.CloseableWords wordList(@Nullable QueryContext queryContext)
    {
        if (!isRawLiteral)
            throw new IllegalStateException(indexContext.logMessage("Word list iteration is only supported on non-composite literal indexes"));
        return reader.wordList(queryContext);
    }

    /**
     * Scores candidate rows on a truncated format JA segment against their live cells while keeping the
     * {@link PrimaryKeyMap} and {@link CellReader} open until exhausted or closed, streaming merged postings
     * in row-ID order and refilling bounded top-K batches lazily if downstream filtering consumes past the
     * initial batch.
     */
    private CloseableIterator<PrimaryKeyWithSortKey> orderTruncatedBM25(Orderer orderer,
                                                                        QueryContext queryContext,
                                                                        int limit,
                                                                        @Nullable List<PrimaryKey> keys,
                                                                        List<ByteBuffer> queryTerms,
                                                                        int minimum) throws IOException
    {
        boolean isOldFormat = metadata.totalTermCount == INVALID_TOTAL_TERM_COUNT
                              || orderer.bm25stats.hasOldFormatIndex();
        double avgDocLength = orderer.bm25stats.getAvgDocLength();
        boolean quantizeDocLength = metadata.version.onOrAfter(Version.JA);
        boolean canBatchRefill = !isOldFormat && avgDocLength > 0.0 && Double.isFinite(avgDocLength);

        if (!canBatchRefill)
        {
            AbstractAnalyzer analyzer = indexContext.getAnalyzerFactory().create();
            PrimaryKey.Factory pkFactory = indexContext.keyFactory();
            QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(queryContext, perColumnEventListener);
            try (PrimaryKeyMap pkm = keys == null ? primaryKeyMapFactory.newPerSSTablePrimaryKeyMap() : null;
                 CellReader cells = sstable.cellReader(indexContext.getDefinition());
                 CloseableIterator<PrimaryKey> keyStream = openTruncatedBM25KeyStream(keys, queryTerms, minimum, listener, pkm, pkFactory, queryContext))
            {
                Iterator<BM25Utils.DocTF> documents = new AbstractIterator<BM25Utils.DocTF>()
                {
                    @Override
                    protected BM25Utils.DocTF computeNext()
                    {
                        while (keyStream.hasNext())
                        {
                            queryContext.checkpoint();
                            PrimaryKey pk = keyStream.next();
                            Cell<?> cell = cells.read(pk.partitionKey(), pk.clustering());
                            BM25Utils.DocTF doc = BM25Utils.EagerDocTF.createFromDocument(pk, cell, analyzer, queryTerms, minimum);
                            if (doc != null)
                                return doc;
                        }
                        return endOfData();
                    }
                };
                return BM25Utils.computeScores(queryContext,
                                               documents,
                                               queryTerms,
                                               orderer.bm25stats,
                                               indexContext,
                                               sstable.descriptor.id,
                                               isOldFormat,
                                               quantizeDocLength);
            }
        }

        PrimaryKeyMap pkm = null;
        CellReader cells = null;
        try
        {
            pkm = keys == null ? primaryKeyMapFactory.newPerSSTablePrimaryKeyMap() : null;
            cells = sstable.cellReader(indexContext.getDefinition());
            return new LazyTruncatedBM25Iterator(pkm, cells, keys, queryTerms, minimum, orderer,
                                                 avgDocLength, quantizeDocLength, queryContext, limit);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(cells);
            FileUtils.closeQuietly(pkm);
            throw t;
        }
    }

    private CloseableIterator<PrimaryKey> openTruncatedBM25KeyStream(@Nullable List<PrimaryKey> keys,
                                                                     List<ByteBuffer> queryTerms,
                                                                     int minimum,
                                                                     QueryEventListener.TrieIndexEventListener listener,
                                                                     @Nullable PrimaryKeyMap pkm,
                                                                     PrimaryKey.Factory pkFactory,
                                                                     QueryContext queryContext) throws IOException
    {
        if (keys != null)
            return CloseableIterator.wrap(keys.iterator());

        int termCount = queryTerms.size();
        PostingList[] opened = new PostingList[termCount];
        int count = 0;
        try
        {
            for (int i = 0; i < termCount; i++)
            {
                queryContext.checkpointPeriodically(i);
                PostingList postings = lookupBM25Term(queryTerms.get(i), listener);
                if (postings == null || postings.isEmpty())
                {
                    FileUtils.closeQuietly(postings);
                    if (count + termCount - i - 1 < minimum)
                    {
                        for (int j = 0; j < count; j++)
                            FileUtils.closeQuietly(opened[j]);
                        return CloseableIterator.emptyIterator();
                    }
                    continue;
                }
                opened[count++] = postings;
            }
            if (count < minimum)
            {
                for (int j = 0; j < count; j++)
                    FileUtils.closeQuietly(opened[j]);
                return CloseableIterator.emptyIterator();
            }
            PostingList[] active = count == termCount ? opened : Arrays.copyOf(opened, count);
            return new MergedPostingKeyIterator(active, minimum, pkm, pkFactory, queryContext);
        }
        catch (Throwable t)
        {
            for (int j = 0; j < count; j++)
                FileUtils.closeQuietly(opened[j]);
            throw t;
        }
    }

    /**
     * Streams materialized {@link PrimaryKey}s in ascending segment row-ID order for rows appearing in at
     * least {@code minimum} posting lists using O(termCount) memory.
     */
    private final class MergedPostingKeyIterator extends AbstractIterator<PrimaryKey>
    {
        private final PostingList[] lists;
        private final int[] currentRows;
        private final int minimum;
        private final PrimaryKeyMap pkm;
        private final PrimaryKey.Factory pkFactory;
        private final QueryContext queryContext;
        private int scanSteps;

        MergedPostingKeyIterator(PostingList[] lists,
                                 int minimum,
                                 PrimaryKeyMap pkm,
                                 PrimaryKey.Factory pkFactory,
                                 QueryContext queryContext) throws IOException
        {
            this.lists = lists;
            this.currentRows = new int[lists.length];
            this.minimum = minimum;
            this.pkm = pkm;
            this.pkFactory = pkFactory;
            this.queryContext = queryContext;
            for (int i = 0; i < lists.length; i++)
            {
                queryContext.checkpointPeriodically(i);
                currentRows[i] = lists[i].nextPosting();
            }
        }

        @Override
        protected PrimaryKey computeNext()
        {
            try
            {
                if (lists.length == 1)
                {
                    queryContext.checkpointPeriodically(scanSteps++);
                    int row = currentRows[0];
                    if (row == PostingList.END_OF_STREAM)
                        return endOfData();
                    currentRows[0] = lists[0].nextPosting();
                    PrimaryKey deferred = pkm.primaryKeyFromRowId(metadata.segmentRowIdOffset + row);
                    return pkFactory.create(deferred.partitionKey(), deferred.clustering());
                }

                while (true)
                {
                    queryContext.checkpointPeriodically(scanSteps++);
                    int minRow = Integer.MAX_VALUE;
                    int activeLists = 0;
                    for (int i = 0; i < lists.length; i++)
                    {
                        int r = currentRows[i];
                        if (r != PostingList.END_OF_STREAM)
                        {
                            activeLists++;
                            if (r < minRow)
                                minRow = r;
                        }
                    }
                    if (activeLists < minimum || minRow == Integer.MAX_VALUE)
                        return endOfData();

                    int hits = 0;
                    for (int i = 0; i < lists.length; i++)
                    {
                        if (currentRows[i] == minRow)
                        {
                            hits++;
                            currentRows[i] = lists[i].nextPosting();
                        }
                    }
                    if (hits >= minimum)
                    {
                        PrimaryKey deferred = pkm.primaryKeyFromRowId(metadata.segmentRowIdOffset + minRow);
                        return pkFactory.create(deferred.partitionKey(), deferred.clustering());
                    }
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public void close()
        {
            for (int i = 0; i < lists.length; i++)
                FileUtils.closeQuietly(lists[i]);
        }
    }

    private final class LazyTruncatedBM25Iterator extends AbstractIterator<PrimaryKeyWithSortKey>
    {
        private static final int MIN_BM25_BATCH_SIZE = 256;
        private static final int MAX_BM25_BATCH_SIZE = 4096;

        @Nullable
        private PrimaryKeyMap pkm;
        @Nullable
        private CellReader cells;
        @Nullable
        private final List<PrimaryKey> fixedKeys;
        private final List<ByteBuffer> queryTerms;
        private final int minimum;
        private final Orderer orderer;
        private final Comparator<? super PrimaryKeyWithSortKey> orderCmp;
        private final double avgDocLength;
        private final boolean quantizeDocLength;
        private final QueryContext queryContext;
        private final QueryEventListener.TrieIndexEventListener listener;
        private final AbstractAnalyzer analyzer;
        private final PrimaryKey.Factory pkFactory;

        private int batchSize;
        @Nullable
        private PrimaryKeyWithScore[] batch;
        private int batchIdx;
        private int batchLen;
        @Nullable
        private PrimaryKeyWithScore lastEmitted;
        private boolean exhausted;

        LazyTruncatedBM25Iterator(@Nullable PrimaryKeyMap pkm,
                                  CellReader cells,
                                  @Nullable List<PrimaryKey> fixedKeys,
                                  List<ByteBuffer> queryTerms,
                                  int minimum,
                                  Orderer orderer,
                                  double avgDocLength,
                                  boolean quantizeDocLength,
                                  QueryContext queryContext,
                                  int limit)
        {
            this.pkm = pkm;
            this.cells = cells;
            this.fixedKeys = fixedKeys;
            this.queryTerms = queryTerms;
            this.minimum = minimum;
            this.orderer = orderer;
            this.orderCmp = orderer.getComparator();
            this.avgDocLength = avgDocLength;
            this.quantizeDocLength = quantizeDocLength;
            this.queryContext = queryContext;
            this.listener = MulticastQueryEventListeners.of(queryContext, perColumnEventListener);
            this.analyzer = indexContext.getAnalyzerFactory().create();
            this.pkFactory = indexContext.keyFactory();
            int initial = limit <= 0 || limit == Integer.MAX_VALUE ? MIN_BM25_BATCH_SIZE : Math.max(limit, MIN_BM25_BATCH_SIZE);
            this.batchSize = Math.min(initial, MAX_BM25_BATCH_SIZE);
        }

        @Override
        protected PrimaryKeyWithSortKey computeNext()
        {
            try
            {
                while (true)
                {
                    if (batch != null && batchIdx < batchLen)
                    {
                        PrimaryKeyWithScore next = batch[batchIdx++];
                        lastEmitted = next;
                        return next;
                    }
                    if (exhausted)
                        return endOfData();
                    fillBatch();
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private void fillBatch() throws IOException
        {
            if (batch != null)
                batchSize = Math.min(batchSize * 2, MAX_BM25_BATCH_SIZE);

            PriorityQueue<PrimaryKeyWithScore> topK = new PriorityQueue<>(Math.min(batchSize, 64), orderCmp.reversed());
            boolean overflow = false;
            try (CloseableIterator<PrimaryKey> keyStream = openTruncatedBM25KeyStream(fixedKeys, queryTerms, minimum, listener, pkm, pkFactory, queryContext))
            {
                while (keyStream.hasNext())
                {
                    queryContext.checkpoint();
                    PrimaryKey pk = keyStream.next();
                    Cell<?> cell = cells.read(pk.partitionKey(), pk.clustering());
                    BM25Utils.DocTF doc = BM25Utils.EagerDocTF.createFromDocument(pk, cell, analyzer, queryTerms, minimum);
                    if (doc == null)
                        continue;
                    float score = BM25Utils.scoreDoc(doc,
                                                     orderer.bm25stats.getFrequencies(),
                                                     orderer.bm25stats.getDocCount(),
                                                     avgDocLength,
                                                     queryTerms,
                                                     quantizeDocLength);
                    PrimaryKeyWithScore scored = new PrimaryKeyWithScore(indexContext, sstable.descriptor.id, pk, score, false);
                    if (lastEmitted != null && orderCmp.compare(scored, lastEmitted) <= 0)
                        continue;

                    if (topK.size() < batchSize)
                    {
                        topK.add(scored);
                    }
                    else if (orderCmp.compare(scored, topK.peek()) < 0)
                    {
                        topK.poll();
                        topK.add(scored);
                        overflow = true;
                    }
                    else
                    {
                        overflow = true;
                    }
                }
            }

            int count = topK.size();
            if (count == 0)
            {
                batch = null;
                batchIdx = 0;
                batchLen = 0;
                exhausted = true;
                closeResources();
                return;
            }
            PrimaryKeyWithScore[] sorted = new PrimaryKeyWithScore[count];
            for (int i = count - 1; i >= 0; i--)
                sorted[i] = topK.poll();
            batch = sorted;
            batchIdx = 0;
            batchLen = count;
            if (!overflow)
            {
                exhausted = true;
                closeResources();
            }
        }

        private void closeResources()
        {
            FileUtils.closeQuietly(cells);
            cells = null;
            FileUtils.closeQuietly(pkm);
            pkm = null;
        }

        @Override
        public void close()
        {
            closeResources();
        }
    }

    public DocLengthsReader openDocLengthsReader() throws IOException
    {
        if (docLengthsMeta == null || docLengths == null)
        {
            throw new FeatureNeedsIndexRebuildException(String.format(QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25,
                                                                      indexContext.getIndexName()));
        }
        return new DocLengthsReader(docLengths, docLengthsMeta, metadata.version);
    }

    @Nullable
    private PostingList lookupBM25Term(ByteBuffer term, QueryEventListener.TrieIndexEventListener listener) throws IOException
    {
        listener.onSegmentHit();
        long start = Clock.Global.nanoTime();
        PostingList postings = exactMatchEncoded(term, true, listener.postingListEventListener());
        listener.onTraversalComplete(Clock.Global.nanoTime() - start, TimeUnit.NANOSECONDS);
        return postings;
    }

    private CloseableIterator<RowIdWithByteComparable> openOrderedPostings(@Nullable Expression slice,
                                                                           Orderer orderer,
                                                                           QueryContext queryContext) throws IOException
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
            return reader.orderedPostings(lower, true, upper, false, automaton, orderer.isAscending(), queryContext,
                                          orderer.resumeTerm, resumeRow(orderer));
        }

        if (slice != null && slice.isLiteralTermRange())
        {
            byte[] lower = slice.lower == null ? null : ByteBufferUtil.getArray(slice.lower.value.encoded);
            boolean lowerInc = slice.lower == null || slice.lower.inclusive;
            byte[] upper = slice.upper == null ? null : ByteBufferUtil.getArray(slice.upper.value.encoded);
            boolean upperInc = slice.upper == null || slice.upper.inclusive;
            return reader.orderedPostings(lower, lowerInc, upper, upperInc, null, orderer.isAscending(), queryContext,
                                          orderer.resumeTerm, resumeRow(orderer));
        }

        return reader.orderedPostings(null, true, null, true, null, orderer.isAscending(), queryContext,
                                      orderer.resumeTerm, resumeRow(orderer));
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderResultsBy(SSTableReader sstableReader, QueryContext queryContext, List<PrimaryKey> keys, Orderer orderer, int limit) throws IOException
    {
        if (keys.isEmpty())
            return CloseableIterator.emptyIterator();
        if (orderer.isBM25())
            return orderByBM25(orderer, queryContext, limit, keys, null);
        if (!hasCompletePostings)
            return super.orderResultsBy(sstableReader, queryContext, keys, orderer, limit);
        if (reader.meta().postingCount == 0)
            return CloseableIterator.emptyIterator();
        if (!isOrderedWalkCheaper(keys.size(), limit))
            return super.orderResultsBy(sstableReader, queryContext, keys, orderer, limit);

        Object rowIdSpace = primaryKeyMapFactory.rowIdSpace();
        int ownSegmentCount = 0;
        int foreignSourceCount = 0;
        int nonSourceCount = 0;
        if (rowIdSpace != null)
        {
            for (int i = 0; i < keys.size(); i++)
            {
                queryContext.checkpointPeriodically(i);
                PrimaryKey key = keys.get(i);
                if (key instanceof PrimaryKeyWithSource)
                {
                    PrimaryKeyWithSource pkws = (PrimaryKeyWithSource) key;
                    if (pkws.hasRowIdsOf(rowIdSpace))
                    {
                        long row = pkws.getSourceRowId();
                        if (row >= metadata.minSSTableRowId && row <= metadata.maxSSTableRowId)
                            ownSegmentCount++;
                    }
                    else
                    {
                        foreignSourceCount++;
                    }
                }
                else
                {
                    nonSourceCount++;
                }
            }
            if (foreignSourceCount == 0 && nonSourceCount == 0 && ownSegmentCount == 0)
                return CloseableIterator.emptyIterator();
            // Keys from other SSTables are excluded from this small-list pre-check, bounding cross-SSTable partial updates to at most SMALL_CANDIDATE_KEYS_LIMIT cell reads.
            if (keys.size() <= SMALL_CANDIDATE_KEYS_LIMIT && !isOrderedWalkCheaper(ownSegmentCount + nonSourceCount, limit))
                return super.orderResultsBy(sstableReader, queryContext, keys, orderer, limit);
        }

        IntArrayList rowsOfSegment = new IntArrayList();
        List<PrimaryKey> keysOfSegment = new ArrayList<>(rowIdSpace != null && foreignSourceCount == 0 && nonSourceCount == 0 ? ownSegmentCount : keys.size());
        if (rowIdSpace != null && foreignSourceCount == 0 && nonSourceCount == 0)
        {
            for (int i = 0; i < keys.size(); i++)
            {
                queryContext.checkpointPeriodically(i);
                PrimaryKeyWithSource pkws = (PrimaryKeyWithSource) keys.get(i);
                long row = pkws.getSourceRowId();
                if (row >= metadata.minSSTableRowId && row <= metadata.maxSSTableRowId)
                {
                    rowsOfSegment.addInt(metadata.toSegmentRowId(row));
                    keysOfSegment.add(pkws);
                }
            }
        }
        else
        {
            try (PrimaryKeyMap primaryKeyMap = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap())
            {
                for (int i = 0; i < keys.size(); i++)
                {
                    queryContext.checkpoint();
                    PrimaryKey key = keys.get(i);
                    long row = primaryKeyMap.exactRowIdOrInvertedCeiling(key);
                    if (row >= metadata.minSSTableRowId && row <= metadata.maxSSTableRowId)
                    {
                        rowsOfSegment.addInt(metadata.toSegmentRowId(row));
                        keysOfSegment.add(key);
                    }
                }
            }
        }
        if (keysOfSegment.isEmpty())
            return CloseableIterator.emptyIterator();
        if (!isOrderedWalkCheaper(keysOfSegment.size(), limit))
            return super.orderResultsBy(sstableReader, queryContext, keysOfSegment, orderer, limit);

        BitSet rows = new SparseFixedBitSet(1 + metadata.toSegmentRowId(metadata.maxSSTableRowId));
        for (int i = 0; i < rowsOfSegment.size(); i++)
            rows.set(rowsOfSegment.getInt(i));
        long maxWalked = V10FilteredOrderIterator.maxWalkedPostings(keysOfSegment.size());
        V10DictionaryReader.OrderedPostings walkIterator = null;
        PrimaryKeyMap pkm = null;
        try
        {
            walkIterator = reader.orderedPostings(null, true, null, true, null, orderer.isAscending(),
                                                  queryContext, orderer.resumeTerm, resumeRow(orderer), rows, maxWalked);
            pkm = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap();
            return new V10FilteredOrderIterator(indexContext,
                                                pkm.getSSTableId(),
                                                metadata.segmentRowIdOffset,
                                                queryContext,
                                                orderer,
                                                keysOfSegment,
                                                rowsOfSegment,
                                                rows,
                                                pkm,
                                                walkIterator,
                                                remainingKeys -> super.orderResultsBy(sstableReader, queryContext, remainingKeys, orderer, limit));
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(walkIterator);
            FileUtils.closeQuietly(pkm);
            throw t;
        }
    }

    private boolean isOrderedWalkCheaper(int rows, int limit)
    {
        return Plan.CostCoefficients.v10OrderedWalkCost(rows, limit, reader.meta().postingCount, 1)
               < Plan.CostCoefficients.orderedReadCost(rows);
    }

    // The filter and the indexed text can come from different sources. Map the merged candidate keys
    // to this segment and leave stale matches to the row filter after reconciliation.
    @Nullable
    private SparseFixedBitSet matchingRows(List<PrimaryKey> keys, PrimaryKeyMap pkm, QueryContext context)
    {
        SparseFixedBitSet rows = null;
        for (int i = 0; i < keys.size(); i++)
        {
            context.checkpointPeriodically(i);
            long rowId = pkm.exactRowIdOrInvertedCeiling(keys.get(i));
            if (rowId < metadata.minSSTableRowId || rowId > metadata.maxSSTableRowId)
                continue;

            if (rows == null)
                rows = new SparseFixedBitSet(metadata.toSegmentRowId(metadata.maxSSTableRowId) + 1);
            rows.set(metadata.toSegmentRowId(rowId));
        }
        return rows;
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("indexContext", indexContext)
                          .add("terms", reader.meta().termCount)
                          .add("blocks", reader.meta().numBlocks)
                          .toString();
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(reader, docLengths);
    }
}
