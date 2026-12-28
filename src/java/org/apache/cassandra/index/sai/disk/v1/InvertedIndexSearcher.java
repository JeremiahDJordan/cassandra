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

package org.apache.cassandra.index.sai.disk.v1;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import com.google.common.base.MoreObjects;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.disk.Bm25Postings;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.postings.IntersectingPostingList;
import org.apache.cassandra.index.sai.disk.v1.postings.LazyMergePostingList;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.MulticastQueryEventListeners;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.BM25Utils.EagerDocTF;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RowIdWithByteComparable;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.CellReader;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.lucene.util.automaton.CompiledAutomaton;

import static org.apache.cassandra.index.sai.disk.PostingList.END_OF_STREAM;
import static org.apache.cassandra.index.sai.disk.v1.SegmentMetadata.INVALID_TOTAL_TERM_COUNT;

/**
 * Executes {@link Expression}s against the trie-based terms dictionary for an individual index segment.
 */
public class InvertedIndexSearcher extends IndexSearcher implements Bm25Postings
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    private final TermsReader reader;
    private final QueryEventListener.TrieIndexEventListener perColumnEventListener;
    private final Version version;
    private final boolean filterRangeResults;
    private final SSTableReader sstable;
    private final SegmentMetadata.ComponentMetadata docLengthsMeta;
    private final FileHandle docLengths;
    private final long segmentRowIdOffset;

    protected InvertedIndexSearcher(SSTableContext sstableContext,
                                    PerIndexFiles perIndexFiles,
                                    SegmentMetadata segmentMetadata,
                                    IndexContext indexContext,
                                    Version version,
                                    boolean filterRangeResults) throws IOException
    {
        super(sstableContext.primaryKeyMapFactory(), perIndexFiles, segmentMetadata, indexContext);
        this.sstable = sstableContext.sstable;

        long root = metadata.getIndexRoot(IndexComponentType.TERMS_DATA);
        assert root >= 0;

        this.version = version;
        this.filterRangeResults = filterRangeResults;
        perColumnEventListener = (QueryEventListener.TrieIndexEventListener)indexContext.getColumnQueryMetrics();
        this.segmentRowIdOffset = segmentMetadata.segmentRowIdOffset;
        this.docLengthsMeta = segmentMetadata.componentMetadatas.getOptional(IndexComponentType.DOC_LENGTHS);
        this.docLengths = docLengthsMeta == null ? null : indexFiles.docLengths();

        Map<String,String> map = metadata.componentMetadatas.get(IndexComponentType.TERMS_DATA).attributes;
        String footerPointerString = map.get(SAICodecUtils.FOOTER_POINTER);
        long footerPointer = footerPointerString == null ? -1 : Long.parseLong(footerPointerString);

        var perIndexComponents = perIndexFiles.usedPerIndexComponents();
        reader = new TermsReader(indexContext,
                                 indexFiles.termsData(),
                                 perIndexComponents.byteComparableVersionFor(IndexComponentType.TERMS_DATA),
                                 indexFiles.postingLists(),
                                 root,
                                 footerPointer,
                                 version);
    }

    @Override
    public long indexFileCacheSize()
    {
        // trie has no pre-allocated memory.
        // TODO: Is this still the case now the trie isn't using the chunk cache?
        return 0;
    }

    @SuppressWarnings("resource")
    public KeyRangeIterator search(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context, boolean defer) throws IOException
    {
        PostingList postingList = searchPosting(exp, keyRange, context);
        return toPrimaryKeyIterator(postingList, context);
    }

    private PostingList searchPosting(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context)
    {
        if (logger.isTraceEnabled())
            logger.trace(indexContext.logMessage("Searching on expression '{}'..."), exp);

        // We use the version to encode the search boundaries for the trie to ensure we use version appropriate bounds.
        if (exp.getOp().isEquality() || exp.getOp() == Expression.Op.MATCH)
        {
            // Value is encoded in non-byte-comparable-version-specific fixed-length format.
            final ByteComparable term = version.onDiskFormat().encodeForTrie(exp.lower.value.encoded, indexContext.getValidator());
            QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
            return reader.exactMatch(term, listener, context);
        }

        if (exp.isLiteralTermRange())
        {
            QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
            // The terms are the raw value bytes, which have no terminator to adjust for an exclusive bound. The
            // start of the scan encodes an exclusive lower bound as the term that follows it, and the scan stops
            // before the term equal to an exclusive upper bound.
            var start = exp.getLiteralRangeScanStart(version);
            var end = exp.getEncodedUpperBoundByteComparable(version);
            return reader.rangeMatch(start, end, exp.upper == null || exp.upper.inclusive, listener, context, new SegmentRows(keyRange));
        }
        else if (exp.getOp() == Expression.Op.RANGE)
        {
            QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
            var lower = exp.getEncodedLowerBoundByteComparable(version);
            var upper = exp.getEncodedUpperBoundByteComparable(version);
            return reader.rangeMatch(filterRangeResults ? exp : null, lower, upper, listener, context, new SegmentRows(keyRange));
        }
        else if (exp.getOp() == Expression.Op.PREFIX)
        {
            QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
            // A prefix query is a scan over the trie from enc(prefix), included, to nextOf(enc(prefix)), excluded,
            // computed on the unterminated byte-comparable. Prefix queries are only supported on non-composite
            // literal indexes, whose terms are stored as their raw, order-preserving bytes at every index version
            // (only composite terms are stored in a non-order-preserving encoding before DB, which is what
            // filterRangeResults is about), so the scan bounds delimit exactly the terms starting with the prefix.
            var lower = version.onDiskFormat().encodeForTrie(exp.lower.value.encoded, indexContext.getValidator());
            var upper = exp.getPrefixUpperBoundByteComparable(version);
            return reader.rangeMatch(lower, upper, false, listener, context, new SegmentRows(keyRange));
        }
        else if (exp.getOp() == Expression.Op.AUTOMATON)
        {
            // Automaton-served pattern matching (non-prefix LIKE variants): intersect the segment's terms
            // dictionary with the expression's compiled automaton and union the posting lists of the accepted
            // terms. Only supported on non-composite literal indexes (guarded by IndexContext#supports at the
            // CQL layer).
            return searchAutomatonPostings(exp.getAutomaton(), exp.getAutomatonCommonPrefix(), context, new SegmentRows(keyRange));
        }
        throw new IllegalArgumentException(indexContext.logMessage("Unsupported expression: " + exp));
    }

    /**
     * Returns the union of the posting lists of all terms in this segment matching the automaton (consistent with
     * what {@code searchPosting} returns for {@code Expression.Op.RANGE}).
     */
    private PostingList searchAutomatonPostings(CompiledAutomaton automaton, byte[] commonPrefix, QueryContext context, LazyMergePostingList.Rows rows)
    {
        // Automaton intersection runs directly over the stored term bytes, which only line up with the raw value
        // bytes for non-composite literal types (see OnDiskFormat#encodeForTrie).
        if (!indexContext.isLiteral() || TypeUtil.isComposite(indexContext.getValidator()))
            throw new IllegalStateException(indexContext.logMessage("Automaton matching is only supported on non-composite literal indexes"));

        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        return reader.intersect(automaton, commonPrefix, listener, context, rows);
    }

    private static Cell<?> readColumn(CellReader cells, PrimaryKey key)
    {
        return cells.read(key.partitionKey(), key.clustering());
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderBy(Orderer orderer, Expression slice, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, int limit) throws IOException
    {
        if (!orderer.isBM25())
        {
            // A LIKE or literal range restriction on the ordering column only scans the terms it can match;
            // otherwise the whole terms dictionary is scanned, and the ordered rows are post-filtered by the query.
            int resumeRow = resumeRow(orderer);
            TermsIterator terms;
            if (orderer.resumeTerm != null)
                terms = reader.resumeTerms(slice, orderer.resumeTerm, orderer.isAscending());
            else if (slice != null && (slice.getOp() == Expression.Op.PREFIX || slice.getOp() == Expression.Op.AUTOMATON))
                terms = reader.patternTerms(slice, orderer.isAscending());
            else if (slice != null && slice.isLiteralTermRange())
                terms = reader.rangeTerms(slice, orderer.isAscending());
            else
                terms = reader.allTerms(orderer.isAscending());
            return toMetaSortedIterator(terms == null ? null : new RowIdWithTermsIterator(terms, orderer, resumeRow), queryContext);
        }
        return orderByBM25(sstable,
                           primaryKeyMapFactory,
                           indexContext,
                           metadata,
                           docLengthsMeta,
                           docLengths,
                           perColumnEventListener,
                           queryContext,
                           orderer,
                           (term, listener) -> lookupTerm(term, listener, queryContext),
                           false);
    }

    @Nullable
    private PostingList lookupTerm(ByteBuffer term, QueryEventListener.TrieIndexEventListener listener, QueryContext queryContext)
    {
        ByteComparable encodedTerm = version.onDiskFormat().encodeForTrie(term, indexContext.getValidator());
        return reader.exactMatch(encodedTerm, listener, queryContext);
    }

    @Override
    @Nullable
    public PostingList bm25Postings(ByteBuffer term, QueryContext queryContext)
    {
        return lookupTerm(term, MulticastQueryEventListeners.of(queryContext, perColumnEventListener), queryContext);
    }

    @Override
    public DocLengthsReader docLengths()
    {
        return new DocLengthsReader(docLengths, docLengthsMeta, metadata.version);
    }

    @FunctionalInterface
    public interface TermLookup
    {
        @Nullable
        PostingList lookup(ByteBuffer term, QueryEventListener.TrieIndexEventListener listener) throws IOException;
    }

    public static CloseableIterator<PrimaryKeyWithSortKey> orderByBM25(SSTableReader sstable,
                                                                       PrimaryKeyMap.Factory primaryKeyMapFactory,
                                                                       IndexContext indexContext,
                                                                       SegmentMetadata metadata,
                                                                       @Nullable SegmentMetadata.ComponentMetadata docLengthsMeta,
                                                                       @Nullable FileHandle docLengths,
                                                                       QueryEventListener.TrieIndexEventListener perColumnEventListener,
                                                                       QueryContext queryContext,
                                                                       Orderer orderer,
                                                                       TermLookup termLookup,
                                                                       boolean earlyExitOnMiss) throws IOException
    {
        if (docLengthsMeta == null || docLengths == null)
        {
            throw new FeatureNeedsIndexRebuildException(String.format(QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25,
                                                                      indexContext.getIndexName()));
        }

        List<ByteBuffer> queryTerms = orderer.getQueryTerms();
        if (queryTerms.isEmpty() || orderer.minimumShouldMatch() > queryTerms.size())
            return CloseableIterator.emptyIterator();

        QueryEventListener.TrieIndexEventListener listener = MulticastQueryEventListeners.of(queryContext, perColumnEventListener);
        Map<ByteBuffer, PostingList> postingLists = new LinkedHashMap<>(queryTerms.size() * 2);
        try
        {
            // find documents that match each term
            for (int i = 0; i < queryTerms.size(); i++)
            {
                ByteBuffer term = queryTerms.get(i);
                PostingList postings = termLookup.lookup(term, listener);
                if (earlyExitOnMiss && orderer.minimumShouldMatch() == queryTerms.size() && (postings == null || postings.isEmpty()))
                {
                    FileUtils.closeQuietly(postings);
                    return CloseableIterator.emptyIterator();
                }
                postingLists.put(term, postings == null ? PostingList.EMPTY : postings);
            }

            return scoreOpenedBM25Postings(sstable,
                                           primaryKeyMapFactory,
                                           indexContext,
                                           metadata,
                                           docLengthsMeta,
                                           docLengths,
                                           queryContext,
                                           orderer,
                                           queryTerms,
                                           postingLists);
        }
        finally
        {
            FileUtils.closeQuietly(postingLists.values());
        }
    }

    /**
     * Scores already-opened BM25 posting lists, closing them before returning.
     */
    public static CloseableIterator<PrimaryKeyWithSortKey> scoreOpenedBM25Postings(SSTableReader sstable,
                                                                                   PrimaryKeyMap.Factory primaryKeyMapFactory,
                                                                                   IndexContext indexContext,
                                                                                   SegmentMetadata metadata,
                                                                                   SegmentMetadata.ComponentMetadata docLengthsMeta,
                                                                                   FileHandle docLengths,
                                                                                   QueryContext queryContext,
                                                                                   Orderer orderer,
                                                                                   List<ByteBuffer> queryTerms,
                                                                                   PostingList[] openedPostings) throws IOException
    {
        Map<ByteBuffer, PostingList> postingLists = new LinkedHashMap<>(openedPostings.length * 2);
        try
        {
            for (int i = 0; i < openedPostings.length; i++)
                postingLists.put(queryTerms.get(i), openedPostings[i]);
            return scoreOpenedBM25Postings(sstable,
                                           primaryKeyMapFactory,
                                           indexContext,
                                           metadata,
                                           docLengthsMeta,
                                           docLengths,
                                           queryContext,
                                           orderer,
                                           queryTerms,
                                           postingLists);
        }
        finally
        {
            for (int i = 0; i < openedPostings.length; i++)
                FileUtils.closeQuietly(openedPostings[i]);
        }
    }

    private static CloseableIterator<PrimaryKeyWithSortKey> scoreOpenedBM25Postings(SSTableReader sstable,
                                                                                    PrimaryKeyMap.Factory primaryKeyMapFactory,
                                                                                    IndexContext indexContext,
                                                                                    SegmentMetadata metadata,
                                                                                    SegmentMetadata.ComponentMetadata docLengthsMeta,
                                                                                    FileHandle docLengths,
                                                                                    QueryContext queryContext,
                                                                                    Orderer orderer,
                                                                                    List<ByteBuffer> queryTerms,
                                                                                    Map<ByteBuffer, PostingList> postingLists) throws IOException
    {
        DocLengthsReader docLengthsReader = null;
        PrimaryKeyMap pkm = null;
        CloseableIterator<PrimaryKeyWithSortKey> result = null;
        try
        {
            docLengthsReader = new DocLengthsReader(docLengths, docLengthsMeta, metadata.version);
            pkm = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap();
            boolean isOldFormat = metadata.totalTermCount == INVALID_TOTAL_TERM_COUNT
                                  || orderer.bm25stats.hasOldFormatIndex();
            long rowIdOffset = metadata.segmentRowIdOffset;

            Iterator<BM25Utils.DocTF> documents;
            int termCount = postingLists.size();
            if (orderer.minimumShouldMatch() > termCount)
                return CloseableIterator.emptyIterator();
            if (termCount == 1)
            {
                Map.Entry<ByteBuffer, PostingList> single = postingLists.entrySet().iterator().next();
                documents = singleTermDocumentsIterator(single.getKey(), single.getValue(), pkm, rowIdOffset, docLengthsReader, queryContext);
            }
            else
            {
                Map<ByteBuffer, Integer> termSlots = new HashMap<>(termCount * 2);
                PostingList[] orderedLists = new PostingList[termCount];
                int slot = 0;
                for (Map.Entry<ByteBuffer, PostingList> entry : postingLists.entrySet())
                {
                    termSlots.put(entry.getKey(), Integer.valueOf(slot));
                    orderedLists[slot++] = entry.getValue();
                }
                if (orderer.minimumShouldMatch() < termCount)
                {
                    documents = unionDocumentsIterator(orderer.minimumShouldMatch(), termSlots, orderedLists, pkm,
                                                       rowIdOffset, docLengthsReader, queryContext);
                }
                else
                {
                    IntersectingPostingList merged = IntersectingPostingList.intersect(postingLists, queryContext);
                    documents = multiTermDocumentsIterator(merged, termSlots, orderedLists, pkm, rowIdOffset, docLengthsReader, queryContext);
                }
            }

            CloseableIterator<PrimaryKeyWithSortKey> scores = BM25Utils.computeScores(queryContext,
                                                                                      documents,
                                                                                      queryTerms,
                                                                                      orderer.bm25stats,
                                                                                      indexContext,
                                                                                      sstable.descriptor.id,
                                                                                      isOldFormat);
            if (!scores.hasNext())
                return CloseableIterator.emptyIterator();
            // the scores read the keys of the top rows from the primary key map
            result = CloseableIterator.withOnClose(scores, pkm);
            return result;
        }
        finally
        {
            // the documents have been read
            FileUtils.closeQuietly(docLengthsReader);
            if (result == null)
                FileUtils.closeQuietly(pkm);
        }
    }

    private static Iterator<BM25Utils.DocTF> singleTermDocumentsIterator(ByteBuffer term,
                                                                         PostingList postings,
                                                                         PrimaryKeyMap pkm,
                                                                         long segmentRowIdOffset,
                                                                         DocLengthsReader docLengthsReader,
                                                                         QueryContext queryContext)
    {
        return new AbstractIterator<BM25Utils.DocTF>()
        {
            @Override
            protected BM25Utils.DocTF computeNext()
            {
                queryContext.checkpoint();
                try
                {
                    int rowId = postings.nextPosting();
                    if (rowId == PostingList.END_OF_STREAM)
                        return endOfData();
                    int freq = postings.frequency();
                    int docLength = docLengthsReader.get(rowId);
                    return new SingleTermDocTF(pkm, segmentRowIdOffset + rowId, docLength, term, freq);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            }
        };
    }

    private static Iterator<BM25Utils.DocTF> unionDocumentsIterator(int minimum,
                                                                    Map<ByteBuffer, Integer> termSlots,
                                                                    PostingList[] lists,
                                                                    PrimaryKeyMap pkm,
                                                                    long segmentRowIdOffset,
                                                                    DocLengthsReader docLengthsReader,
                                                                    QueryContext queryContext) throws IOException
    {
        int[] rows = new int[lists.length];
        for (int i = 0; i < lists.length; i++)
            rows[i] = lists[i].nextPosting();

        return new AbstractIterator<BM25Utils.DocTF>()
        {
            @Override
            protected BM25Utils.DocTF computeNext()
            {
                try
                {
                    while (true)
                    {
                        queryContext.checkpoint();
                        int rowId = PostingList.END_OF_STREAM;
                        int matches = 0;
                        for (int row : rows)
                        {
                            if (row < rowId)
                            {
                                rowId = row;
                                matches = 1;
                            }
                            else if (row == rowId)
                                matches++;
                        }
                        if (rowId == PostingList.END_OF_STREAM)
                            return endOfData();

                        int[] frequencies = matches >= minimum ? new int[lists.length] : null;
                        for (int i = 0; i < lists.length; i++)
                        {
                            if (rows[i] != rowId)
                                continue;
                            if (frequencies != null)
                                frequencies[i] = lists[i].frequency();
                            rows[i] = lists[i].nextPosting();
                        }
                        if (frequencies != null)
                            return new IndexedDocTF(pkm, segmentRowIdOffset + rowId, docLengthsReader.get(rowId), termSlots, frequencies);
                    }
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            }
        };
    }

    private static Iterator<BM25Utils.DocTF> multiTermDocumentsIterator(IntersectingPostingList merged,
                                                                        Map<ByteBuffer, Integer> termSlots,
                                                                        PostingList[] orderedLists,
                                                                        PrimaryKeyMap pkm,
                                                                        long segmentRowIdOffset,
                                                                        DocLengthsReader docLengthsReader,
                                                                        QueryContext queryContext)
    {
        final int termCount = orderedLists.length;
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
                    // Reads from disk.
                    int docLength = docLengthsReader.get(rowId); // segment-local rowid
                    int[] freqs = new int[termCount];
                    for (int i = 0; i < termCount; i++)
                        freqs[i] = orderedLists[i].frequency();
                    // We defer creating the primary key because it reads the token from disk, which is only needed
                    // for the top rows just before they are materialized from disk, so we wait until after scoring
                    // and sorting to read the token.
                    return new IndexedDocTF(pkm, segmentRowIdOffset + rowId, docLength, termSlots, freqs);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            }
        };
    }

    public static CloseableIterator<PrimaryKeyWithSortKey> orderResultsByBM25(SSTableReader sstable,
                                                                              IndexContext indexContext,
                                                                              SegmentMetadata metadata,
                                                                              @Nullable SegmentMetadata.ComponentMetadata docLengthsMeta,
                                                                              QueryContext queryContext,
                                                                              List<PrimaryKey> keys,
                                                                              Orderer orderer) throws IOException
    {
        if (docLengthsMeta == null)
        {
            throw new InvalidRequestException(String.format(QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25,
                                                            indexContext.getIndexName()));
        }

        List<ByteBuffer> queryTerms = orderer.getQueryTerms();
        int minimum = orderer.minimumShouldMatch();
        AbstractAnalyzer analyzer = indexContext.getAnalyzerFactory().create();
        Iterator<PrimaryKey> keysIterator = keys.iterator();
        try (CellReader cells = sstable.cellReader(indexContext.getDefinition()))
        {
            Iterator<BM25Utils.DocTF> documents = new AbstractIterator<BM25Utils.DocTF>()
            {
                @Override
                protected BM25Utils.DocTF computeNext()
                {
                    while (keysIterator.hasNext())
                    {
                        PrimaryKey key = keysIterator.next();
                        queryContext.checkpoint();
                        Cell<?> cell = readColumn(cells, key);
                        BM25Utils.DocTF document = EagerDocTF.createFromDocument(key, cell, analyzer, queryTerms, minimum);
                        if (document != null)
                            return document;
                    }
                    return endOfData();
                }
            };
            // This reads all the documents.
            return BM25Utils.computeScores(queryContext,
                                           documents,
                                           queryTerms,
                                           orderer.bm25stats,
                                           indexContext,
                                           sstable.descriptor.id,
                                           metadata.totalTermCount == INVALID_TOTAL_TERM_COUNT || orderer.bm25stats.hasOldFormatIndex());
        }
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderResultsBy(SSTableReader reader, QueryContext queryContext, List<PrimaryKey> keys, Orderer orderer, int limit) throws IOException
    {
        if (!orderer.isBM25())
            return super.orderResultsBy(reader, queryContext, keys, orderer, limit);
        return orderResultsByBM25(sstable, indexContext, metadata, docLengthsMeta, queryContext, keys, orderer);
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("indexContext", indexContext)
                          .toString();
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(reader, docLengths);
    }

    /**
     * An iterator over the row ids of the postings of each term of a source, with their term.
     */
    public static class RowIdWithTermsIterator extends AbstractIterator<RowIdWithByteComparable>
    {
        private final TermsIterator source;
        private final Orderer orderer;
        private final int resumeRow;
        private PostingList currentPostingList = PostingList.EMPTY;
        private ByteComparable currentTerm = null;

        public RowIdWithTermsIterator(TermsIterator source)
        {
            this(source, null, 0);
        }

        /**
         * @param resumeRow the first row to return of the term that a page resumes from, zero for all its rows; if it
         *                  isn't zero, the postings of that term must support skipping
         */
        public RowIdWithTermsIterator(TermsIterator source, @Nullable Orderer orderer, int resumeRow)
        {
            this.source = source;
            this.orderer = orderer;
            this.resumeRow = resumeRow;
        }

        @Override
        protected RowIdWithByteComparable computeNext()
        {
            try
            {
                while (true)
                {
                    long nextPosting = currentPostingList.nextPosting();
                    if (nextPosting != END_OF_STREAM)
                        return new RowIdWithByteComparable(Math.toIntExact(nextPosting), currentTerm);

                    if (!source.hasNext())
                        return endOfData();

                    currentTerm = source.next();
                    FileUtils.closeQuietly(currentPostingList);
                    currentPostingList = source.postings();
                    if (resumeRow > 0 && orderer.isResumeTerm(currentTerm))
                    {
                        int row = currentPostingList.advance(resumeRow);
                        if (row != END_OF_STREAM)
                            return new RowIdWithByteComparable(row, currentTerm);
                        FileUtils.closeQuietly(currentPostingList);
                        currentPostingList = PostingList.EMPTY;
                    }
                }
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(source, currentPostingList);
        }
    }

    /**
     * A {@link BM25Utils.DocTF} that is lazy in that it does not create the {@link PrimaryKey} until it is required.
     */
    private static final class SingleTermDocTF implements BM25Utils.DocTF
    {
        private final PrimaryKeyMap pkm;
        private final long sstableRowId;
        private final int docLength;
        private final ByteBuffer term;
        private final int frequency;

        SingleTermDocTF(PrimaryKeyMap pkm, long sstableRowId, int docLength, ByteBuffer term, int frequency)
        {
            this.pkm = pkm;
            this.sstableRowId = sstableRowId;
            this.docLength = docLength;
            this.term = term;
            this.frequency = frequency;
        }

        @Override
        public int getTermFrequency(ByteBuffer queryTerm)
        {
            return term.equals(queryTerm) ? frequency : 0;
        }

        @Override
        public int termCount()
        {
            return docLength;
        }

        @Override
        public PrimaryKeyWithSortKey primaryKey(IndexContext context, Memtable source, float score)
        {
            // Only sstables use this class, so this should never be called
            throw new UnsupportedOperationException();
        }

        @Override
        public PrimaryKeyWithSortKey primaryKey(IndexContext context, SSTableId<?> source, float score)
        {
            // We can eagerly get the token now, even though it might not technically be required until we know
            // we have the best score. (Perhaps this should be lazy too?)
            // BM25 scores are exact.
            return new PrimaryKeyWithScore(context, source, pkm.primaryKeyFromRowId(sstableRowId), score, false);
        }
    }

    /**
     * A {@link SingleTermDocTF} for several terms.
     */
    private static final class IndexedDocTF implements BM25Utils.DocTF
    {
        private final PrimaryKeyMap pkm;
        private final long sstableRowId;
        private final int docLength;
        private final Map<ByteBuffer, Integer> termSlots;
        private final int[] frequencies;

        IndexedDocTF(PrimaryKeyMap pkm, long sstableRowId, int docLength, Map<ByteBuffer, Integer> termSlots, int[] frequencies)
        {
            this.pkm = pkm;
            this.sstableRowId = sstableRowId;
            this.docLength = docLength;
            this.termSlots = termSlots;
            this.frequencies = frequencies;
        }

        @Override
        public int getTermFrequency(ByteBuffer queryTerm)
        {
            Integer slot = termSlots.get(queryTerm);
            return slot == null ? 0 : frequencies[slot.intValue()];
        }

        @Override
        public int termCount()
        {
            return docLength;
        }

        @Override
        public PrimaryKeyWithSortKey primaryKey(IndexContext context, Memtable source, float score)
        {
            // Only sstables use this class, so this should never be called
            throw new UnsupportedOperationException();
        }

        @Override
        public PrimaryKeyWithSortKey primaryKey(IndexContext context, SSTableId<?> source, float score)
        {
            // We can eagerly get the token now, even though it might not technically be required until we know
            // we have the best score. (Perhaps this should be lazy too?)
            // BM25 scores are exact.
            return new PrimaryKeyWithScore(context, source, pkm.primaryKeyFromRowId(sstableRowId), score, false);
        }
    }
}
