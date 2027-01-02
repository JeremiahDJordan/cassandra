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

package org.apache.cassandra.index.sai.disk.v10.dict;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntPredicate;
import java.util.function.LongPredicate;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.base.Preconditions;
import io.netty.util.concurrent.FastThreadLocal;
import org.agrona.collections.LongArrayList;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.TermsReader;
import org.apache.cassandra.index.sai.disk.v1.postings.LazyMergePostingList;
import org.apache.cassandra.index.sai.disk.v1.postings.MergePostingList;
import org.apache.cassandra.index.sai.disk.v10.TermsAhead;
import org.apache.cassandra.index.sai.disk.v10.V10RebuffererPageSource;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.geo.GeoKeyRanges;
import org.apache.cassandra.index.sai.geo.GeoNearest;
import org.apache.cassandra.index.sai.geo.GeoOrder;
import org.apache.cassandra.index.sai.geo.GeoPredicate;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.index.sai.utils.RowIdWithByteComparable;
import org.apache.cassandra.index.sai.utils.RowIdWithDistance;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.LoadedPages;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.automaton.CompiledAutomaton;

/**
 * Unified SAI format JA dictionary reader serving both literal (string/composite) and 1D numeric segments.
 * Reads self-framing leaf blocks, upper trie, and segment filter through {@link FileHandle}'s checked
 * {@link org.apache.cassandra.io.util.Rebufferer} ({@link org.apache.cassandra.io.util.PageChecksums}).
 */
public final class V10DictionaryReader implements Closeable
{
    private static final int MAX_RETAINED_BLOCK_VIEW_BYTES = 65536;
    private static final int MAX_RETAINED_SCAN_ARRAY_BYTES = 16384;
    private static final int BITSET_SPILL_THRESHOLD = 65_536;
    private static final int MAX_SPILL_BITSET_BYTES = 4 * 1024 * 1024;
    private static final int MAX_SAMPLE_BLOCKS = 4;

    private static final class ExactMatchState
    {
        final V10RebuffererPageSource source = new V10RebuffererPageSource();
        final V10UpperTrie.BlockLocation loc = new V10UpperTrie.BlockLocation();
        final V10BlockCodec.BlockView view = new V10BlockCodec.BlockView();
        final V10SectionB.BlockCursor secBCursor = new V10SectionB.BlockCursor();
        final V10SectionB.EntryDescriptor entry = new V10SectionB.EntryDescriptor();
    }

    private static final FastThreadLocal<ExactMatchState> EXACT_MATCH_STATE = new FastThreadLocal<ExactMatchState>()
    {
        @Override
        protected ExactMatchState initialValue()
        {
            return new ExactMatchState();
        }
    };

    private final FileHandle termsFile;
    // whether searches of several ranges load the pages they need next, which only the chunk cache can keep
    private final boolean loadsAhead;
    private final FileHandle postingsFile;
    @Nullable
    private final FileHandle positionsFile;
    private final String termsPath;
    private final String expectedPositionsPath;
    private final V10SegmentMeta meta;
    private final ByteComparable.Version encodingVersion;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    // Compact aux pyramid directory loaded only when numeric segment has reachable aux groups
    private final int auxBaseGroup;
    private final int auxFanout;
    @Nullable
    private final long[] auxGroupEndOffsets;
    @Nullable
    private final long[][] auxLevelStarts;
    @Nullable
    private final long[][] auxLevelFooters;
    @Nullable
    private final int[][] auxLevelCounts;
    @Nullable
    private final int[][] auxLevelDirLens;

    public V10DictionaryReader(IndexContext indexContext,
                               FileHandle termsFile,
                               FileHandle postingsFile,
                               SegmentMetadata.ComponentMetadata termsMeta,
                               ByteComparable.Version encodingVersion) throws IOException
    {
        this(indexContext, termsFile, postingsFile, null, termsMeta, termsFile.path(), encodingVersion);
    }

    public V10DictionaryReader(IndexContext indexContext,
                               FileHandle termsFile,
                               FileHandle postingsFile,
                               @Nullable FileHandle positionsFile,
                               SegmentMetadata.ComponentMetadata termsMeta,
                               String expectedPositionsPath,
                               ByteComparable.Version encodingVersion) throws IOException
    {
        this.termsFile = termsFile;
        this.loadsAhead = termsFile.rebuffererFactory().usesChunkCache();
        this.postingsFile = postingsFile;
        this.positionsFile = positionsFile;
        this.termsPath = termsFile.path();
        this.expectedPositionsPath = expectedPositionsPath;
        this.encodingVersion = encodingVersion;

        try
        {
            long fileLen = termsFile.dataLength();
            this.meta = V10SegmentMeta.fromComponentMetadata(termsMeta, indexContext.getKeyspace(), indexContext.getTable(), fileLen, termsPath);
            if (meta.hasExternalPositions && positionsFile == null)
                throw new CorruptIndexException("Segment metadata requires POSTING_POSITIONS component but file is missing", expectedPositionsPath);

            if (meta.hasAuxPyramid())
            {
                try (V10RebuffererPageSource source = new V10RebuffererPageSource(termsFile))
                {
                    V10PageCursor cursor = new V10PageCursor(source);
                    if (meta.auxDirStart + 8L > meta.dataEnd)
                        throw new CorruptIndexException("Invalid aux pyramid directory offset " + meta.auxDirStart, termsPath);
                    cursor.seek(meta.auxDirStart);
                    int levelCount = cursor.readUnsignedByte();
                    this.auxBaseGroup = cursor.readUnsignedShort();
                    this.auxFanout = cursor.readUnsignedByte();
                    int groupEndCount = cursor.readInt();
                    if (levelCount <= 0 || levelCount > 32 || auxBaseGroup <= 0 || auxFanout < 2
                        || groupEndCount < 0 || (long) groupEndCount * Long.BYTES > meta.dataEnd - cursor.position())
                    {
                        throw new CorruptIndexException("Invalid aux pyramid header: levels=" + levelCount
                                                        + ", baseGroup=" + auxBaseGroup + ", fanout=" + auxFanout, termsPath);
                    }
                    cursor.seek((cursor.position() + 7L) & ~7L);
                    this.auxGroupEndOffsets = new long[groupEndCount];
                    for (int i = 0; i < groupEndCount; i++)
                    {
                        long endOff = cursor.readLong();
                        if (endOff < meta.blocksStart || endOff > meta.blocksEnd)
                            throw new CorruptIndexException("Invalid aux group end offset " + endOff, termsPath);
                        this.auxGroupEndOffsets[i] = endOff;
                    }
                    this.auxLevelStarts = new long[levelCount][];
                    this.auxLevelFooters = new long[levelCount][];
                    this.auxLevelCounts = new int[levelCount][];
                    this.auxLevelDirLens = new int[levelCount][];
                    for (int l = 0; l < levelCount; l++)
                    {
                        cursor.seek((cursor.position() + 3L) & ~3L);
                        int nodeCount = cursor.readInt();
                        if (nodeCount < 0 || (long) nodeCount * V10SectionB.EXT_ENTRY_BYTES > meta.dataEnd - cursor.position())
                            throw new CorruptIndexException("Invalid aux pyramid level " + l + " nodeCount=" + nodeCount, termsPath);
                        long[] starts = new long[nodeCount];
                        long[] footers = new long[nodeCount];
                        int[] counts = new int[nodeCount];
                        int[] dirLens = new int[nodeCount];
                        for (int i = 0; i < nodeCount; i++)
                        {
                            starts[i] = cursor.readLong();
                            footers[i] = cursor.readLong();
                            counts[i] = cursor.readInt();
                            dirLens[i] = cursor.readInt();
                            if (dirLens[i] < 0)
                                throw new CorruptIndexException("Negative aux pyramid directory length " + dirLens[i], termsPath);
                        }
                        this.auxLevelStarts[l] = starts;
                        this.auxLevelFooters[l] = footers;
                        this.auxLevelCounts[l] = counts;
                        this.auxLevelDirLens[l] = dirLens;
                    }
                }
            }
            else
            {
                this.auxBaseGroup = 0;
                this.auxFanout = 0;
                this.auxGroupEndOffsets = null;
                this.auxLevelStarts = null;
                this.auxLevelFooters = null;
                this.auxLevelCounts = null;
                this.auxLevelDirLens = null;
            }
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(termsFile, postingsFile, positionsFile);
            throw t;
        }
    }

    public boolean loadsAhead()
    {
        return loadsAhead;
    }

    public V10SegmentMeta meta()
    {
        return meta;
    }

    /**
     * Opens the segment's posting list of prefix-truncated row IDs, or {@code null} if no term was truncated.
     */
    @Nullable
    public PostingList openTruncatedRows(@Nullable QueryContext context,
                                         @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        return openTruncatedRows(context, false, listener);
    }

    /**
     * Opens the segment's posting list of prefix-truncated row IDs for sequential scan, or {@code null} if no term was truncated.
     */
    @Nullable
    public PostingList openTruncatedRowsForScan() throws IOException
    {
        return openTruncatedRows(null, true, null);
    }

    @Nullable
    private PostingList openTruncatedRows(@Nullable QueryContext context,
                                          boolean forScan,
                                          @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        if (!meta.hasTruncatedTerms())
            return null;
        V10PostingList postings = V10PostingList.openExternal(postingsFile, null, null,
                                                              meta.truncatedRowsStart, meta.truncatedRowsFooter,
                                                              meta.truncatedRowsCount, meta.truncatedRowsDirLen,
                                                              meta.truncatedRowsHasFreqs, false, false, forScan, listener);
        if (context != null)
            postings.setQueryContext(context);
        return postings;
    }

    public long dictionaryBytes()
    {
        return meta.blocksEnd - meta.blocksStart;
    }

    public long memoryUsage()
    {
        long bytes = auxGroupEndOffsets == null ? 0L : (long) auxGroupEndOffsets.length * Long.BYTES;
        if (auxLevelStarts != null)
        {
            for (int i = 0; i < auxLevelStarts.length; i++)
                bytes += (long) auxLevelStarts[i].length * V10SectionB.EXT_ENTRY_BYTES;
        }
        return bytes;
    }

    private void floorBlock(V10PageCursor cursor, byte[] key, int off, int len, V10UpperTrie.BlockLocation loc) throws IOException
    {
        if (meta.numBlocks == 1)
        {
            loc.set(0, 0L);
            return;
        }
        boolean hasAux = auxLevelStarts != null;
        V10UpperTrie.floor(cursor, meta.trieRoot, hasAux, key, off, len, loc);
        if (loc.relOffset < 0L || loc.relOffset >= meta.blocksEnd - meta.blocksStart
            || (hasAux && (loc.blockIdx < 0 || loc.blockIdx >= meta.numBlocks)))
        {
            throw new CorruptIndexException("Invalid trie block payload: idx=" + loc.blockIdx
                                            + ", relOffset=" + loc.relOffset, termsPath);
        }
    }

    /**
     * Exact point lookup returning a {@link PostingList}, or {@code null} if the term is absent.
     */
    @Nullable
    public PostingList exactMatch(byte[] term,
                                  int termOff,
                                  int termLen,
                                  boolean readFrequencies,
                                  @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        return exactMatch(term, termOff, termLen, readFrequencies, false, listener);
    }

    @Nullable
    public PostingList exactMatch(byte[] term, int termOff, int termLen, boolean readFrequencies, boolean readPositions,
                                  @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        return exactMatch(term, termOff, termLen, readFrequencies, readPositions, null, listener);
    }

    /**
     * @param context of the query that has announced this look-up with others, see {@link TermsAhead}, or null
     */
    @Nullable
    public PostingList exactMatch(byte[] term, int termOff, int termLen, boolean readFrequencies, boolean readPositions,
                                  @Nullable QueryContext context,
                                  @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        TermsAhead ahead = termsAhead(context);
        boolean checkFilter = !meta.isNumeric && meta.hasFilter();
        long termHash = checkFilter ? V10SegmentFilter.hash64(term, termOff, termLen) : 0L;

        ExactMatchState state = EXACT_MATCH_STATE.get();
        V10RebuffererPageSource source = state.source;
        V10BlockCodec.BlockView view = state.view;
        source.attach(termsFile, ahead);
        try
        {
            V10PageCursor cursor = new V10PageCursor(source);
            if (checkFilter && !V10SegmentFilter.mightContain(cursor, meta.filterStart, meta.filterBlockCount, termHash))
                return null;

            long bStart;
            if (meta.numBlocks == 1)
            {
                bStart = meta.blocksStart;
            }
            else
            {
                floorBlock(cursor, term, termOff, termLen, state.loc);
                bStart = meta.blocksStart + state.loc.relOffset;
            }

            return loadedAhead(exactMatchInBlock(cursor, view, bStart, term, termOff, termLen, readFrequencies, readPositions, listener), ahead);
        }
        finally
        {
            view.clearBuffers();
            view.releaseDirectDecomp();
            view.trimIfOversized(MAX_RETAINED_BLOCK_VIEW_BYTES);
            source.detach();
        }
    }

    /**
     * Exact point lookup returning the document frequency of {@code term}, or {@code 0} if absent.
     */
    public long exactCount(byte[] term, int termOff, int termLen, @Nullable QueryContext context) throws IOException
    {
        if (context != null)
            context.checkpoint();

        boolean checkFilter = !meta.isNumeric && meta.hasFilter();
        long termHash = checkFilter ? V10SegmentFilter.hash64(term, termOff, termLen) : 0L;

        ExactMatchState state = EXACT_MATCH_STATE.get();
        V10RebuffererPageSource source = state.source;
        V10BlockCodec.BlockView view = state.view;
        source.attach(termsFile, termsAhead(context));
        try
        {
            V10PageCursor cursor = new V10PageCursor(source);
            if (checkFilter && !V10SegmentFilter.mightContain(cursor, meta.filterStart, meta.filterBlockCount, termHash))
                return 0L;

            long bStart;
            if (meta.numBlocks == 1)
            {
                bStart = meta.blocksStart;
            }
            else
            {
                floorBlock(cursor, term, termOff, termLen, state.loc);
                bStart = meta.blocksStart + state.loc.relOffset;
            }

            V10BlockCodec.readBlock(cursor, bStart, meta.blocksEnd, meta.compression, view);
            int entryIdx = meta.isNumeric
                           ? V10NumericLeafBlock.findExact(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                                           meta.fixedValueLength, term, termOff, termsPath)
                           : V10StringLeafBlock.findExact(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                          term, termOff, termLen, termsPath);
            if (entryIdx < 0)
                return 0L;

            state.secBCursor.reset(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, termsPath);
            if ((view.flags & V10BlockCodec.FLAG_ALL_SINGLETONS) != 0)
                return 1L;
            state.secBCursor.readEntry(entryIdx, state.entry);
            return state.entry.docFreq();
        }
        finally
        {
            state.entry.clear();
            state.secBCursor.clear();
            view.clearBuffers();
            view.releaseDirectDecomp();
            view.trimIfOversized(MAX_RETAINED_BLOCK_VIEW_BYTES);
            source.detach();
        }
    }

    @Nullable
    private TermsAhead termsAhead(@Nullable QueryContext context)
    {
        return loadsAhead && context != null ? context.termsAhead() : null;
    }

    /**
     * Loads the first rows of the next look-ups, too, if those of the given postings aren't in the cache.
     */
    @Nullable
    private static PostingList loadedAhead(@Nullable PostingList postings, @Nullable TermsAhead ahead)
    {
        if (ahead == null || !(postings instanceof V10PostingList) || ((V10PostingList) postings).isStartLoaded())
            return postings;
        try
        {
            ahead.load();
            return postings;
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(postings);
            throw t;
        }
    }

    /**
     * @param withPostings whether the start of the postings is needed, too, and not just their number
     * @return the next page that {@link #exactMatch} needs and that isn't in the chunk cache, or null if it has all
     */
    @Nullable
    public LoadedPages.NotLoadedException nextMissingPage(byte[] term, boolean withPostings, V10BlockCodec.BlockView view) throws IOException
    {
        try (V10RebuffererPageSource source = new V10RebuffererPageSource(termsFile, new LoadedPages(termsFile));
             LoadedPages postingsPages = new LoadedPages(postingsFile))
        {
            V10PageCursor cursor = new V10PageCursor(source);
            if (!meta.isNumeric && meta.hasFilter()
                && !V10SegmentFilter.mightContain(cursor, meta.filterStart, meta.filterBlockCount, V10SegmentFilter.hash64(term, 0, term.length)))
                return null;

            V10UpperTrie.BlockLocation location = new V10UpperTrie.BlockLocation();
            floorBlock(cursor, term, 0, term.length, location);
            try (PostingList postings = exactMatchInBlock(cursor, view, meta.blocksStart + location.relOffset, term, 0, term.length, false, false, null))
            {
                if (withPostings && postings instanceof V10PostingList && !((V10PostingList) postings).isStartLoaded())
                    postingsPages.rebuffer(((V10PostingList) postings).blocksStart()).release();
            }
            return null;
        }
        catch (LoadedPages.NotLoadedException e)
        {
            return e;
        }
    }

    private static final class BatchPlan
    {
        final int[] survivorIdx;
        final long[] blockStarts;
        final int survivorCount;

        BatchPlan(int[] survivorIdx, long[] blockStarts, int survivorCount)
        {
            this.survivorIdx = survivorIdx;
            this.blockStarts = blockStarts;
            this.survivorCount = survivorCount;
        }
    }

    @Nullable
    private BatchPlan prepareBatchBlocks(V10PageCursor cursor,
                                         List<byte[]> sortedTerms,
                                         V10UpperTrie.BlockLocation loc,
                                         @Nullable QueryContext context) throws IOException
    {
        int termCount = sortedTerms.size();
        boolean checkFilter = meta.hasFilter();
        long[] hashes = null;
        if (checkFilter)
        {
            hashes = new long[termCount];
            for (int i = 0; i < termCount; i++)
            {
                byte[] term = sortedTerms.get(i);
                hashes[i] = V10SegmentFilter.hash64(term, 0, term.length);
            }
        }

        int[] survivorIdx = new int[termCount];
        int survivorCount = 0;
        byte[] prev = null;
        for (int i = 0; i < termCount; i++)
        {
            byte[] term = sortedTerms.get(i);
            if (prev != null && Arrays.equals(term, prev))
                continue;
            prev = term;
            if (context != null)
            {
                if (checkFilter)
                    context.checkpoint();
                else
                    context.checkpointPeriodically(i);
            }
            if (checkFilter && !V10SegmentFilter.mightContain(cursor, meta.filterStart, meta.filterBlockCount, hashes[i]))
                continue;
            survivorIdx[survivorCount++] = i;
        }
        if (survivorCount == 0)
            return null;

        long[] blockStarts = new long[survivorCount];
        if (meta.numBlocks == 1)
        {
            Arrays.fill(blockStarts, meta.blocksStart);
        }
        else
        {
            for (int s = 0; s < survivorCount; s++)
            {
                if (context != null)
                    context.checkpoint();
                byte[] term = sortedTerms.get(survivorIdx[s]);
                floorBlock(cursor, term, 0, term.length, loc);
                blockStarts[s] = meta.blocksStart + loc.relOffset;
            }
        }
        return new BatchPlan(survivorIdx, blockStarts, survivorCount);
    }

    /**
     * Batched exact point lookup for literal terms sorted in unsigned byte order.
     */
    public List<PostingList> exactMatchMany(List<byte[]> sortedTerms,
                                            @Nullable QueryContext context,
                                            @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        if (meta.isNumeric)
            throw new UnsupportedOperationException("Batched exact match is only supported on literal dictionaries");
        if (sortedTerms.isEmpty())
            return Collections.emptyList();

        TermsAhead ahead = termsAhead(context);
        List<PostingList> results = new ArrayList<>();
        ExactMatchState state = EXACT_MATCH_STATE.get();
        V10RebuffererPageSource source = state.source;
        V10BlockCodec.BlockView view = state.view;
        source.attach(termsFile, ahead);
        try
        {
            V10PageCursor cursor = new V10PageCursor(source);
            BatchPlan plan = prepareBatchBlocks(cursor, sortedTerms, state.loc, context);
            if (plan == null)
                return Collections.emptyList();

            long loadedBlockStart = -1L;
            for (int s = 0; s < plan.survivorCount; s++)
            {
                if (context != null)
                    context.checkpointPeriodically(s);
                byte[] term = sortedTerms.get(plan.survivorIdx[s]);
                long bStart = plan.blockStarts[s];
                if (bStart != loadedBlockStart)
                {
                    if (context != null)
                        context.checkpoint();
                    V10BlockCodec.readBlock(cursor, bStart, meta.blocksEnd, meta.compression, view);
                    loadedBlockStart = bStart;
                }
                int entryIdx = V10StringLeafBlock.findExact(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                            term, 0, term.length, termsPath);
                if (entryIdx < 0)
                    continue;

                PostingList postings = readPostings(view, entryIdx, false, false, listener);
                if (postings.isEmpty())
                    FileUtils.closeQuietly(postings);
                else
                    results.add(loadedAhead(postings, ahead));
            }
            return results;
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(results);
            throw t;
        }
        finally
        {
            view.clearBuffers();
            view.releaseDirectDecomp();
            view.trimIfOversized(MAX_RETAINED_BLOCK_VIEW_BYTES);
            source.detach();
        }
    }

    /**
     * Batched exact document-frequency lookup for literal terms sorted in unsigned byte order.
     */
    public long[] exactCountMany(List<byte[]> sortedTerms, @Nullable QueryContext context) throws IOException
    {
        if (meta.isNumeric)
            throw new UnsupportedOperationException("Batched exact count is only supported on literal dictionaries");
        int termCount = sortedTerms.size();
        long[] counts = new long[termCount];
        if (termCount == 0)
            return counts;

        ExactMatchState state = EXACT_MATCH_STATE.get();
        V10RebuffererPageSource source = state.source;
        V10BlockCodec.BlockView view = state.view;
        source.attach(termsFile, termsAhead(context));
        try
        {
            V10PageCursor cursor = new V10PageCursor(source);
            BatchPlan plan = prepareBatchBlocks(cursor, sortedTerms, state.loc, context);
            if (plan == null)
                return counts;

            long loadedBlockStart = -1L;
            boolean secBReady = false;
            for (int s = 0; s < plan.survivorCount; s++)
            {
                if (context != null)
                    context.checkpointPeriodically(s);
                int idx = plan.survivorIdx[s];
                byte[] term = sortedTerms.get(idx);
                long bStart = plan.blockStarts[s];
                if (bStart != loadedBlockStart)
                {
                    if (context != null)
                        context.checkpoint();
                    V10BlockCodec.readBlock(cursor, bStart, meta.blocksEnd, meta.compression, view);
                    loadedBlockStart = bStart;
                    secBReady = false;
                }
                int entryIdx = V10StringLeafBlock.findExact(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                            term, 0, term.length, termsPath);
                if (entryIdx < 0)
                    continue;

                if ((view.flags & V10BlockCodec.FLAG_ALL_SINGLETONS) != 0)
                {
                    counts[idx] = 1L;
                    continue;
                }
                if (!secBReady)
                {
                    state.secBCursor.reset(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, termsPath);
                    secBReady = true;
                }
                state.secBCursor.readEntry(entryIdx, state.entry);
                counts[idx] = state.entry.docFreq();
            }

            for (int i = 1; i < termCount; i++)
            {
                if (Arrays.equals(sortedTerms.get(i), sortedTerms.get(i - 1)))
                    counts[i] = counts[i - 1];
            }
            return counts;
        }
        finally
        {
            state.entry.clear();
            state.secBCursor.clear();
            view.clearBuffers();
            view.releaseDirectDecomp();
            view.trimIfOversized(MAX_RETAINED_BLOCK_VIEW_BYTES);
            source.detach();
        }
    }

    @Nullable
    private PostingList exactMatchInBlock(V10PageCursor cursor,
                                          V10BlockCodec.BlockView view,
                                          long bStart,
                                          byte[] term,
                                          int termOff,
                                          int termLen,
                                          boolean readFrequencies,
                                          boolean readPositions,
                                          @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        V10BlockCodec.readBlock(cursor, bStart, meta.blocksEnd, meta.compression, view);
        int entryIdx = meta.isNumeric
                       ? V10NumericLeafBlock.findExact(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                                       meta.fixedValueLength, term, termOff, termsPath)
                       : V10StringLeafBlock.findExact(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                      term, termOff, termLen, termsPath);
        return entryIdx < 0 ? null : readPostings(view, entryIdx, readFrequencies, readPositions, listener);
    }

    private PostingList readPostings(V10BlockCodec.BlockView view,
                                     int entryIdx,
                                     boolean readFrequencies,
                                     boolean readPositions,
                                     @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        PostingList postings = V10SectionB.readPostingAt(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags,
                                                         entryIdx, readFrequencies, readPositions, postingsFile, positionsFile,
                                                         expectedPositionsPath, listener, termsPath);
        // an external posting list reports what it has decoded when it is closed
        if (listener != null && !(postings instanceof V10PostingList))
            listener.postingDecoded(postings.size());
        return postings;
    }

    private static final class PooledLeafVisitor implements V10StringLeafBlock.EntryIndexVisitor
    {
        private V10PageCursor cursor;
        private V10BlockCodec.BlockView view;
        private V10SectionB.BlockCursor secBCursor;
        private V10SectionB.EntryDescriptor entry;
        private V10SectionB.RowCollector collector;
        private String termsPath;
        private long curBlockPos;
        private boolean secBReady;

        void init(V10PageCursor cursor,
                  V10BlockCodec.BlockView view,
                  V10SectionB.BlockCursor secBCursor,
                  V10SectionB.EntryDescriptor entry,
                  V10SectionB.RowCollector collector,
                  String termsPath)
        {
            this.cursor = cursor;
            this.view = view;
            this.secBCursor = secBCursor;
            this.entry = entry;
            this.collector = collector;
            this.termsPath = termsPath;
        }

        void beginBlock(long blockPos)
        {
            this.curBlockPos = blockPos;
            this.secBReady = false;
        }

        void clear()
        {
            this.cursor = null;
            this.view = null;
            this.secBCursor = null;
            this.entry = null;
            this.collector = null;
            this.termsPath = null;
        }

        @Override
        public void visit(int entryIdx) throws IOException
        {
            if (!secBReady)
            {
                V10BlockCodec.ensureSectionBLoaded(cursor, curBlockPos, view);
                secBCursor.reset(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, termsPath);
                secBReady = true;
            }
            secBCursor.readEntry(entryIdx, entry);
            entry.collectInto(collector);
        }
    }

    private static final class AutomatonScanPool
    {
        final V10StringLeafBlock.ScanState scanState = new V10StringLeafBlock.ScanState();
        final V10SectionB.BlockCursor secBCursor = new V10SectionB.BlockCursor();
        final V10SectionB.EntryDescriptor entry = new V10SectionB.EntryDescriptor();
        final V10UpperTrie.BlockOffsetCollector collector = new V10UpperTrie.BlockOffsetCollector();
        final V10UpperTrie.BlockLocation loc = new V10UpperTrie.BlockLocation();
        final V10RebuffererPageSource source = new V10RebuffererPageSource();
        final V10BlockCodec.BlockView view = new V10BlockCodec.BlockView();
        final PooledLeafVisitor leafVisitor = new PooledLeafVisitor();
        boolean inUse;

        void release()
        {
            leafVisitor.clear();
            secBCursor.clear();
            entry.clear();
            view.clearBuffers();
            view.releaseDirectDecomp();
            view.trimIfOversized(MAX_RETAINED_BLOCK_VIEW_BYTES);
            scanState.trimIfOversized(MAX_RETAINED_SCAN_ARRAY_BYTES, MAX_RETAINED_BLOCK_VIEW_BYTES);
            collector.reset();
            collector.trimIfOversized(MAX_RETAINED_SCAN_ARRAY_BYTES);
            source.detach();
        }
    }

    private static final FastThreadLocal<AutomatonScanPool> AUTOMATON_SCAN_POOL = new FastThreadLocal<AutomatonScanPool>()
    {
        @Override
        protected AutomatonScanPool initialValue()
        {
            return new AutomatonScanPool();
        }
    };

    /**
     * Collects the postings of every string term in {@code [lower, upper]} accepted by {@code automaton}.
     */
    private void collectAutomaton(@Nullable byte[] lower,
                                  boolean lowerInclusive,
                                  @Nullable byte[] upper,
                                  boolean upperInclusive,
                                  CompiledAutomaton automaton,
                                  QueryContext context,
                                  V10SectionB.RowCollector collector) throws IOException
    {
        V10UpperTrie.DfaLiveTable dfaTable = meta.numBlocks > 1 ? V10UpperTrie.DfaLiveTable.forAutomaton(automaton) : null;
        if (dfaTable != null && !dfaTable.isStartLive())
            return;

        AutomatonScanPool pooled = AUTOMATON_SCAN_POOL.get();
        boolean acquiredPool = !pooled.inUse;
        AutomatonScanPool state = acquiredPool ? pooled : new AutomatonScanPool();
        if (acquiredPool)
            pooled.inUse = true;

        try
        {
            if (dfaTable != null && !(lower == null && upper == null && dfaTable.isAllBytesLive()))
                collectAutomatonDfa(lower, lowerInclusive, upper, upperInclusive, automaton, dfaTable, context, collector, state);
            else
                collectAutomatonSequential(lower, lowerInclusive, upper, upperInclusive, automaton, dfaTable, context, collector, state);
        }
        finally
        {
            state.release();
            if (acquiredPool)
                pooled.inUse = false;
            else
                FileUtils.closeQuietly(state.view, state.source);
        }
    }

    private void collectAutomatonDfa(@Nullable byte[] lower,
                                     boolean lowerInclusive,
                                     @Nullable byte[] upper,
                                     boolean upperInclusive,
                                     CompiledAutomaton automaton,
                                     V10UpperTrie.DfaLiveTable dfaTable,
                                     QueryContext context,
                                     V10SectionB.RowCollector rowCollector,
                                     AutomatonScanPool state) throws IOException
    {
        context.checkpoint();
        V10UpperTrie.BlockOffsetCollector collector = state.collector;
        V10UpperTrie.collectAutomatonBlocks(termsFile, meta.trieRoot,
                                            meta.lastBlockStart - meta.blocksStart,
                                            meta.blocksEnd - meta.blocksStart,
                                            lower, upper, dfaTable, context, false, collector);
        int count = collector.count;
        if (count == 0)
            return;

        long startPos = meta.blocksStart + collector.startRel;
        long endPos = meta.blocksStart + collector.endRel;
        long[] rels = collector.offsets;
        V10BlockCodec.BlockView view = state.view;
        V10StringLeafBlock.ScanState scanState = state.scanState;
        PooledLeafVisitor leafVisitor = state.leafVisitor;

        try (RangesAhead ahead = loadsAhead ? new RangesAhead(meta.blocksStart, rels, rels, count, context) : null)
        {
            state.source.attach(termsFile, ahead);
            V10PageCursor cursor = new V10PageCursor(state.source);
            leafVisitor.init(cursor, view, state.secBCursor, state.entry, rowCollector, termsPath);
            for (int i = 0; i < count; i++)
            {
                context.checkpoint();
                long curPos = meta.blocksStart + rels[i];
                if (ahead != null)
                    ahead.beforeRead(i, curPos);
                V10BlockCodec.readSectionAOnly(cursor, curPos, meta.blocksEnd, meta.compression, view);
                int fromIdx = (curPos == startPos && lower != null)
                              ? V10StringLeafBlock.findLowerBound(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                                  lower, 0, lower.length, lowerInclusive, termsPath)
                              : 0;
                int toIdx = (curPos == endPos && upper != null)
                            ? V10StringLeafBlock.findUpperBound(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                                upper, 0, upper.length, upperInclusive, termsPath)
                            : view.entryCount;
                if (fromIdx < toIdx)
                {
                    leafVisitor.beginBlock(curPos);
                    V10StringLeafBlock.scanAutomatonTerms(view.secABuf, view.secAOff, view.secALen,
                                                          view.entryCount, view.flags,
                                                          fromIdx, toIdx, automaton, dfaTable,
                                                          scanState, leafVisitor, termsPath);
                }
            }
        }
    }

    private void collectAutomatonSequential(@Nullable byte[] lower,
                                            boolean lowerInclusive,
                                            @Nullable byte[] upper,
                                            boolean upperInclusive,
                                            CompiledAutomaton automaton,
                                            @Nullable V10UpperTrie.DfaLiveTable dfaTable,
                                            QueryContext context,
                                            V10SectionB.RowCollector rowCollector,
                                            AutomatonScanPool state) throws IOException
    {
        V10UpperTrie.BlockLocation loc = state.loc;
        V10BlockCodec.BlockView view = state.view;
        V10StringLeafBlock.ScanState scanState = state.scanState;
        PooledLeafVisitor leafVisitor = state.leafVisitor;

        state.source.attach(termsFile);
        V10PageCursor trieCursor = new V10PageCursor(state.source);
        long startRel;
        if (lower == null)
        {
            startRel = 0L;
        }
        else
        {
            floorBlock(trieCursor, lower, 0, lower.length, loc);
            startRel = loc.relOffset;
        }

        long endRel;
        if (upper == null)
        {
            endRel = meta.lastBlockStart - meta.blocksStart;
        }
        else
        {
            floorBlock(trieCursor, upper, 0, upper.length, loc);
            endRel = loc.relOffset;
        }
        if (startRel > endRel)
            return;

        long startPos = meta.blocksStart + startRel;
        long endPos = meta.blocksStart + endRel;

        try (RangesAhead ahead = loadsAhead ? new RangesAhead(startPos, endPos, context) : null)
        {
            state.source.attach(termsFile, ahead);
            V10PageCursor cursor = new V10PageCursor(state.source);
            leafVisitor.init(cursor, view, state.secBCursor, state.entry, rowCollector, termsPath);
            long curPos = startPos;
            while (curPos <= endPos && curPos < meta.blocksEnd)
            {
                context.checkpoint();
                if (ahead != null)
                    ahead.beforeRead(0, curPos);
                V10BlockCodec.readSectionAOnly(cursor, curPos, meta.blocksEnd, meta.compression, view);
                int fromIdx = (curPos == startPos && lower != null)
                              ? V10StringLeafBlock.findLowerBound(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                                  lower, 0, lower.length, lowerInclusive, termsPath)
                              : 0;
                int toIdx = (curPos == endPos && upper != null)
                            ? V10StringLeafBlock.findUpperBound(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                                upper, 0, upper.length, upperInclusive, termsPath)
                            : view.entryCount;
                if (fromIdx < toIdx)
                {
                    leafVisitor.beginBlock(curPos);
                    V10StringLeafBlock.scanAutomatonTerms(view.secABuf, view.secAOff, view.secALen,
                                                          view.entryCount, view.flags,
                                                          fromIdx, toIdx, automaton, dfaTable,
                                                          scanState, leafVisitor, termsPath);
                }
                if (curPos == endPos || view.nextBlockStart >= meta.blocksEnd)
                    break;
                curPos = view.nextBlockStart;
            }
        }
    }

    /**
     * Scans all string leaf blocks sequentially and returns a merged {@link PostingList} for every term
     * whose raw bytes contain {@code needle}.
     */
    public PostingList containsLiteralMatch(byte[] needle,
                                            QueryContext context,
                                            LazyMergePostingList.Rows rows,
                                            @Nullable QueryEventListener.TrieIndexEventListener trieListener,
                                            @Nullable QueryEventListener.PostingListEventListener postingListener) throws IOException
    {
        RangeCollector rowCollector = new RangeCollector(rows);
        AutomatonScanPool pooled = AUTOMATON_SCAN_POOL.get();
        boolean acquiredPool = !pooled.inUse;
        AutomatonScanPool state = acquiredPool ? pooled : new AutomatonScanPool();
        if (acquiredPool)
            pooled.inUse = true;

        try (RangesAhead ahead = loadsAhead ? new RangesAhead(meta.blocksStart, meta.lastBlockStart, context) : null)
        {
            V10BlockCodec.BlockView view = state.view;
            V10StringLeafBlock.ScanState scanState = state.scanState;
            PooledLeafVisitor leafVisitor = state.leafVisitor;

            state.source.attach(termsFile, ahead);
            V10PageCursor cursor = new V10PageCursor(state.source);
            leafVisitor.init(cursor, view, state.secBCursor, state.entry, rowCollector, termsPath);

            long curPos = meta.blocksStart;
            while (curPos < meta.blocksEnd)
            {
                context.checkpoint();
                if (ahead != null)
                    ahead.beforeRead(0, curPos);
                V10BlockCodec.readSectionAOnly(cursor, curPos, meta.blocksEnd, meta.compression, view);
                if (view.entryCount > 0)
                {
                    leafVisitor.beginBlock(curPos);
                    V10StringLeafBlock.scanLiteralContains(view.secABuf, view.secAOff, view.secALen,
                                                           view.entryCount, view.flags,
                                                           0, view.entryCount, needle,
                                                           scanState, leafVisitor, termsPath);
                }
                if (curPos == meta.lastBlockStart || view.nextBlockStart >= meta.blocksEnd)
                    break;
                curPos = view.nextBlockStart;
            }
        }
        finally
        {
            state.release();
            if (acquiredPool)
                pooled.inUse = false;
            else
                FileUtils.closeQuietly(state.view, state.source);
        }
        return rowCollector.buildPostingList(postingsFile, positionsFile, expectedPositionsPath, context, trieListener, postingListener);
    }

    /**
     * Estimates the number of matching rows in this string segment for a prefixless automaton or literal
     * substring predicate by scanning all leaf blocks when there are at most {@value #MAX_SAMPLE_BLOCKS}
     * blocks or up to {@value #MAX_SAMPLE_BLOCKS} leaf blocks chosen by upper-trie child-quantile descent.
     */
    public long sampleAutomatonSelectivity(@Nullable CompiledAutomaton automaton,
                                           @Nullable byte[] literalContainsNeedle,
                                           long segmentNumRows,
                                           QueryContext context) throws IOException
    {
        if (segmentNumRows <= 0L || meta.postingCount == 0L)
            return 0L;

        V10UpperTrie.DfaLiveTable dfaTable = null;
        if (literalContainsNeedle == null)
        {
            if (automaton == null || automaton.type == CompiledAutomaton.AUTOMATON_TYPE.NONE)
                return 0L;
            if (automaton.type == CompiledAutomaton.AUTOMATON_TYPE.ALL)
                return segmentNumRows;
            if (automaton.type == CompiledAutomaton.AUTOMATON_TYPE.SINGLE)
            {
                long exact = exactCount(automaton.term.bytes, automaton.term.offset, automaton.term.length, context);
                return Math.min(segmentNumRows, exact);
            }
            dfaTable = V10UpperTrie.DfaLiveTable.forAutomaton(automaton);
            if (dfaTable != null && !dfaTable.isStartLive())
                return 0L;
        }

        AutomatonScanPool pooled = AUTOMATON_SCAN_POOL.get();
        boolean acquiredPool = !pooled.inUse;
        AutomatonScanPool state = acquiredPool ? pooled : new AutomatonScanPool();
        if (acquiredPool)
            pooled.inUse = true;

        long totalSampledPostings = 0L;
        long[] matchedHolder = new long[1];
        boolean fullScan = meta.numBlocks <= MAX_SAMPLE_BLOCKS;
        try
        {
            V10BlockCodec.BlockView view = state.view;
            V10StringLeafBlock.ScanState scanState = state.scanState;
            V10SectionB.BlockCursor secBCursor = state.secBCursor;
            V10SectionB.EntryDescriptor entry = state.entry;

            state.source.attach(termsFile);
            V10PageCursor cursor = new V10PageCursor(state.source);

            long[] sampleOffsets = null;
            int sampleCount = 0;
            if (!fullScan)
            {
                sampleOffsets = new long[MAX_SAMPLE_BLOCKS];
                sampleCount = V10UpperTrie.sampleLeafBlocks(cursor, meta.trieRoot,
                                                            meta.lastBlockStart - meta.blocksStart,
                                                            meta.blocksEnd - meta.blocksStart,
                                                            auxLevelStarts != null,
                                                            MAX_SAMPLE_BLOCKS,
                                                            sampleOffsets,
                                                            context);
            }

            long curPos = meta.blocksStart;
            int sampleIdx = 0;
            while (true)
            {
                if (fullScan)
                {
                    if (curPos >= meta.blocksEnd)
                        break;
                }
                else
                {
                    if (sampleIdx >= sampleCount)
                        break;
                    curPos = meta.blocksStart + sampleOffsets[sampleIdx++];
                }

                context.checkpoint();
                V10BlockCodec.readSectionAOnly(cursor, curPos, meta.blocksEnd, meta.compression, view);
                if (view.entryCount > 0)
                {
                    boolean allSingletons = (view.flags & V10BlockCodec.FLAG_ALL_SINGLETONS) != 0;
                    if (allSingletons)
                    {
                        totalSampledPostings += view.entryCount;
                    }
                    else
                    {
                        V10BlockCodec.ensureSectionBLoaded(cursor, curPos, view);
                        secBCursor.reset(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, termsPath);
                        for (int e = 0; e < view.entryCount; e++)
                        {
                            secBCursor.readEntry(e, entry);
                            totalSampledPostings += entry.docFreq();
                        }
                    }

                    V10StringLeafBlock.EntryIndexVisitor counter = entryIdx -> {
                        if (allSingletons)
                        {
                            matchedHolder[0]++;
                        }
                        else
                        {
                            secBCursor.readEntry(entryIdx, entry);
                            matchedHolder[0] += entry.docFreq();
                        }
                    };

                    if (literalContainsNeedle != null)
                    {
                        V10StringLeafBlock.scanLiteralContains(view.secABuf, view.secAOff, view.secALen,
                                                               view.entryCount, view.flags,
                                                               0, view.entryCount, literalContainsNeedle,
                                                               scanState, counter, termsPath);
                    }
                    else
                    {
                        V10StringLeafBlock.scanAutomatonTerms(view.secABuf, view.secAOff, view.secALen,
                                                              view.entryCount, view.flags,
                                                              0, view.entryCount, automaton, dfaTable,
                                                              scanState, counter, termsPath);
                    }
                }

                if (fullScan)
                {
                    if (curPos == meta.lastBlockStart || view.nextBlockStart >= meta.blocksEnd)
                        break;
                    curPos = view.nextBlockStart;
                }
            }
        }
        finally
        {
            state.release();
            if (acquiredPool)
                pooled.inUse = false;
            else
                FileUtils.closeQuietly(state.view, state.source);
        }

        long matchedPostings = matchedHolder[0];
        if (fullScan)
            return Math.min(segmentNumRows, matchedPostings);
        if (totalSampledPostings <= 0L)
            return segmentNumRows;
        if (matchedPostings == 0L)
            return Math.min(segmentNumRows, Math.max(1L, Math.round((double) meta.postingCount / (totalSampledPostings + 1L))));
        return Math.min(segmentNumRows, Math.max(matchedPostings, Math.round((double) matchedPostings * meta.postingCount / totalSampledPostings)));
    }

    /**
     * Range / prefix / automaton query returning a merged {@link PostingList} of all matching segment row IDs,
     * evaluating {@code rows} only on bitset spill or when a lazy merge runs.
     */
    public PostingList rangeMatch(@Nullable byte[] lower,
                                  boolean lowerInclusive,
                                  @Nullable byte[] upper,
                                  boolean upperInclusive,
                                  @Nullable CompiledAutomaton automaton,
                                  QueryContext context,
                                  LazyMergePostingList.Rows rows,
                                  @Nullable QueryEventListener.TrieIndexEventListener trieListener,
                                  @Nullable QueryEventListener.PostingListEventListener postingListener) throws IOException
    {
        if (isEmptyRange(lower, lowerInclusive, upper, upperInclusive))
            return PostingList.EMPTY;

        if (automaton != null && !meta.isNumeric)
        {
            if (automaton.type == CompiledAutomaton.AUTOMATON_TYPE.NONE)
                return PostingList.EMPTY;
            if (automaton.type == CompiledAutomaton.AUTOMATON_TYPE.SINGLE)
                return singleAutomatonMatch(lower, lowerInclusive, upper, upperInclusive, automaton, postingListener);
            if (automaton.type == CompiledAutomaton.AUTOMATON_TYPE.NORMAL)
            {
                RangeCollector collector = new RangeCollector(rows);
                collectAutomaton(lower, lowerInclusive, upper, upperInclusive, automaton, context, collector);
                return collector.buildPostingList(postingsFile, positionsFile, expectedPositionsPath, context, trieListener, postingListener);
            }
        }

        RangeCollector collector = new RangeCollector(rows);
        collectRange(lower, lowerInclusive, upper, upperInclusive, context, collector);
        return collector.buildPostingList(postingsFile, positionsFile, expectedPositionsPath, context, trieListener, postingListener);
    }

    /**
     * Range query on a numeric segment, see {@link #rangeMatch}.
     */
    public PostingList numericRangeMatch(@Nullable byte[] lower,
                                         boolean lowerInclusive,
                                         @Nullable byte[] upper,
                                         boolean upperInclusive,
                                         QueryContext context,
                                         LazyMergePostingList.Rows rows,
                                         QueryEventListener.BKDIndexEventListener listener) throws IOException
    {
        RangeCollector collector = new RangeCollector(rows);
        if (!isEmptyRange(lower, lowerInclusive, upper, upperInclusive))
            collectRange(lower, lowerInclusive, upper, upperInclusive, context, collector);
        listener.postingListsHit(collector.postingListCount());
        return collector.buildPostingList(postingsFile, positionsFile, expectedPositionsPath, context, null, listener.postingListEventListener());
    }

    /**
     * The rows of the keys in the given ranges of a segment with 8-byte keys, where {@code edge} accepts the keys of the
     * ranges that aren't {@link GeoKeyRanges#isInside}.
     */
    public PostingList numericRangesMatch(GeoKeyRanges ranges,
                                          LongPredicate edge,
                                          QueryContext context,
                                          LazyMergePostingList.Rows rows,
                                          QueryEventListener.BKDIndexEventListener listener) throws IOException
    {
        RangeCollector collector = new RangeCollector(rows);
        collectRanges(ranges, edge, context, collector);
        listener.postingListsHit(collector.postingListCount());
        return collector.buildPostingList(postingsFile, positionsFile, expectedPositionsPath, context, null, listener.postingListEventListener());
    }

    /** Counts the rows of {@link #numericRangesMatch}, when each row contributes at most one key. */
    public long numericRangesCount(GeoKeyRanges ranges, LongPredicate edge, QueryContext context) throws IOException
    {
        CountCollector collector = new CountCollector();
        collectRanges(ranges, edge, context, collector);
        return collector.count;
    }

    private void collectRanges(GeoKeyRanges ranges, LongPredicate edge, QueryContext context, RangeVisitor collector) throws IOException
    {
        assert meta.fixedValueLength == Long.BYTES;
        byte[] lower = new byte[Long.BYTES];
        byte[] upper = new byte[Long.BYTES];
        V10NumericLeafBlock.TermCursor terms = new V10NumericLeafBlock.TermCursor();
        long[] startPositions;
        long[] endPositions;
        try (BlockPositions positions = new BlockPositions(context))
        {
            startPositions = positions.of(ranges.first());
            endPositions = positions.of(ranges.last());
        }

        try (RangesAhead ahead = loadsAhead ? new RangesAhead(0, startPositions, endPositions, startPositions.length, context) : null;
             V10RebuffererPageSource source = new V10RebuffererPageSource();
             V10BlockCodec.BlockView view = new V10BlockCodec.BlockView())
        {
            source.attach(termsFile, ahead);
            V10PageCursor cursor = new V10PageCursor(source);
            // several ranges can be in the same block
            long loadedPos = -1;
            for (int range = 0; range < ranges.size(); range++)
            {
                ByteArrayUtil.putLong(lower, 0, ranges.first(range));
                ByteArrayUtil.putLong(upper, 0, ranges.last(range));
                long startPos = startPositions[range];
                long endPos = endPositions[range];
                if (startPos > endPos)
                    throw new CorruptIndexException("Unexpected order of the leaf blocks at " + startPos + " and " + endPos, termsPath);
                long pos = startPos;
                while (true)
                {
                    context.checkpoint();
                    if (ahead != null)
                        ahead.beforeRead(range, pos);
                    boolean isStart = pos == startPos;
                    boolean isEnd = pos == endPos;
                    if (ranges.isInside(range) && !isStart && !isEnd)
                    {
                        V10BlockCodec.readSectionBOnly(cursor, pos, meta.blocksEnd, view);
                        loadedPos = -1;
                        collector.collectBlock(view, 0, view.entryCount, termsPath);
                    }
                    else
                    {
                        if (pos != loadedPos)
                        {
                            V10BlockCodec.readBlock(cursor, pos, meta.blocksEnd, meta.compression, view);
                            loadedPos = pos;
                        }
                        int from = isStart
                                   ? V10NumericLeafBlock.findLowerBound(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                                                        meta.fixedValueLength, lower, 0, true, termsPath)
                                   : 0;
                        int to = isEnd
                                 ? V10NumericLeafBlock.findUpperBound(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                                                      meta.fixedValueLength, upper, 0, true, termsPath)
                                 : view.entryCount;
                        if (ranges.isInside(range))
                            collector.collectBlock(view, from, to, termsPath);
                        else if (from < to)
                            collectAccepted(view, from, to, terms, edge, collector);
                    }
                    if (isEnd)
                        break;
                    pos = view.nextBlockStart;
                    if (pos > endPos)
                        throw new CorruptIndexException("Unexpected start of a leaf block: " + pos, termsPath);
                }
            }
        }
    }

    private void collectAccepted(V10BlockCodec.BlockView view, int from, int to, V10NumericLeafBlock.TermCursor terms,
                                 LongPredicate edge, RangeVisitor collector) throws IOException
    {
        terms.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, meta.fixedValueLength, termsPath);
        byte[] key = new byte[Long.BYTES];
        int acceptedFrom = from;
        for (int entry = from; entry < to; entry++)
        {
            terms.decodeAt(entry, key);
            if (!edge.test(ByteArrayUtil.getLong(key, 0)))
            {
                collector.collectBlock(view, acceptedFrom, entry, termsPath);
                acceptedFrom = entry + 1;
            }
        }
        collector.collectBlock(view, acceptedFrom, to, termsPath);
    }

    /**
     * Loads ranges of blocks into the chunk cache while the ones before them are read. Does nothing until the first page is
     * missing. Then it goes on in steps of half of what a search may load at once, and asks for the next step when the reader
     * begins with the last one, so that the cache doesn't lose pages before they are read.
     * <p>
     * For a reader that can stop early the steps begin with two pages and double. Until they have their full size, the next one
     * is asked for after the last one is read, so that at most about as much is read in vain as was needed.
     */
    private final class RangesAhead implements V10RebuffererPageSource.LoadsAhead, Closeable
    {
        private final long base;
        // null if there is one range
        @Nullable
        private final long[] starts;
        @Nullable
        private final long[] ends;
        private final long end;
        private final int count;
        private final boolean canStopEarly;
        private final boolean ascending;
        private final QueryContext context;
        private final long chunkSize = termsFile.rebuffererFactory().chunkSize();
        // null until a page is missing
        @Nullable
        private Prefetches prefetches;
        private long stepSize = chunkSize;
        private boolean isLastStepAccepted = true;
        // the next step is asked for when the reader comes to this position, or before it if it goes backwards
        private long nextStepAt;
        private int range;
        // where the next step begins, or ends if the reader goes backwards
        private long nextPosition;

        /**
         * @param starts of the first block of each range, from the given base
         * @param ends the same for the start of the last block of each range
         */
        private RangesAhead(long base, long[] starts, long[] ends, int count, QueryContext context)
        {
            this(base, starts, ends, 0, count, false, true, context);
        }

        /**
         * @param start of the first block
         * @param end the start of the last block
         */
        private RangesAhead(long start, long end, QueryContext context)
        {
            this(start, null, null, end, 1, false, true, context);
        }

        private RangesAhead(long base, @Nullable long[] starts, @Nullable long[] ends, long end, int count,
                            boolean canStopEarly, boolean ascending, QueryContext context)
        {
            this.base = base;
            this.starts = starts;
            this.ends = ends;
            this.end = end;
            this.count = count;
            this.canStopEarly = canStopEarly;
            this.ascending = ascending;
            this.context = context;
            this.range = ascending ? 0 : count - 1;
            this.nextPosition = ascending ? 0 : Long.MAX_VALUE;
        }

        /**
         * Called before a block is read.
         */
        private void beforeRead(int range, long position)
        {
            this.range = ascending ? Math.max(this.range, range) : Math.min(this.range, range);
            if (prefetches != null)
                loadNextStep(position);
        }

        /**
         * Called for the first missing page, and later for those in the middle of a block.
         */
        @Override
        public void beforeWait(long position)
        {
            if (prefetches != null)
            {
                loadNextStep(position);
                return;
            }
            prefetches = context.prefetches().part();
            if (canStopEarly)
                nextStepAt = afterChunkOf(position);
            else
                loadStep(position);
        }

        private void loadNextStep(long position)
        {
            if (isAnyLeft() && (ascending ? position >= nextStepAt : position < nextStepAt))
                loadStep(position);
        }

        private boolean isAnyLeft()
        {
            return range >= 0 && range < count;
        }

        /**
         * The reader loads the chunk of its block itself.
         */
        private long afterChunkOf(long position)
        {
            long chunk = position & -chunkSize;
            return ascending ? chunk + chunkSize : chunk;
        }

        private void loadStep(long position)
        {
            // less is available while the last step or something else is loading
            long fullSize = Math.max(stepSize, prefetches.available() / 2 & -chunkSize);
            if (!canStopEarly)
                stepSize = fullSize;
            else if (isLastStepAccepted)
                stepSize = Math.min(stepSize * 2, fullSize);
            isLastStepAccepted = true;
            nextPosition = ascending ? Math.max(nextPosition, afterChunkOf(position)) : Math.min(nextPosition, afterChunkOf(position));
            long stepStart = nextPosition;
            boolean isFirst = true;
            long left = stepSize;
            while (isAnyLeft() && left > 0)
            {
                context.checkpoint();
                long from = (starts == null ? base : base + starts[range]) & -chunkSize;
                long to = endOfRange();
                if (ascending)
                    from = Math.max(from, nextPosition);
                else
                    to = Math.min(to, nextPosition);
                if (from < to)
                {
                    if (isFirst)
                        stepStart = ascending ? from : to;
                    isFirst = false;
                    // pages are asked for in ascending order, and a reader that goes backwards needs the last ones first
                    long size = ascending ? left : Math.min(left, Math.max(chunkSize, prefetches.available()));
                    boolean isWholeRange = to - from <= size;
                    if (!isWholeRange && ascending)
                        to = from + size;
                    else if (!isWholeRange)
                        from = to - size & -chunkSize;
                    left -= to - from;
                    long asked = prefetches.ask(termsFile, from, to);
                    isLastStepAccepted = asked >= to && (isWholeRange || left <= 0);
                    nextPosition = ascending ? asked : asked > from ? from : to;
                    if (asked < to || !isWholeRange)
                        break;
                }
                range += ascending ? 1 : -1;
            }
            prefetches.start();
            nextStepAt = stepSize < fullSize ? nextPosition : stepStart;
        }

        /**
         * The end of the last block isn't known. Most end in the page they start in. Compressed ones aren't aligned, and have
         * up to a chunk of the compression.
         */
        private long endOfRange()
        {
            long limit = PageAware.pageLimit(ends == null ? end : base + ends[range]);
            return Math.min(meta.blocksEnd, meta.compression == null ? limit : limit + PageAware.padded(meta.compression.chunkLength()));
        }

        @Override
        public void close()
        {
            if (prefetches != null)
                prefetches.close();
        }
    }

    /**
     * Finds the leaf blocks of 8-byte keys. The keys of a range are in the blocks from that of its first key to that of
     * its last key. Loads the pages of the trie that several keys need at the same time.
     */
    public final class BlockPositions implements Closeable
    {
        /** Key ranges up to this size on disk are read instead of divided. */
        public static final int SMALL_KEY_RANGE_BYTES = 4096;

        // the trie has fewer pages on the way to most keys, and the others are found without loading ahead
        private static final int MAX_ROUNDS = 8;

        private final QueryContext context;
        private final long chunkSize = termsFile.rebuffererFactory().chunkSize();
        @Nullable
        private final LoadedPages pages = loadsAhead ? new LoadedPages(termsFile) : null;
        private final V10RebuffererPageSource source = loadsAhead ? new V10RebuffererPageSource(termsFile, pages) : new V10RebuffererPageSource(termsFile);
        private final V10PageCursor cursor = new V10PageCursor(source);
        private final V10UpperTrie.BlockLocation location = new V10UpperTrie.BlockLocation();
        private final byte[] keyBytes = new byte[Long.BYTES];
        // made when more than one page isn't in the cache
        @Nullable
        private Prefetches prefetches;

        public BlockPositions(QueryContext context)
        {
            this.context = context;
        }

        /**
         * @param keys in order
         * @return the position in the file of the block that has the key, if any has, for each of the keys
         */
        public long[] of(long[] keys) throws IOException
        {
            long[] positions = new long[keys.length];
            if (!loadsAhead)
            {
                for (int i = 0; i < keys.length; i++)
                {
                    context.checkpoint();
                    positions[i] = find(keys[i]);
                }
                return positions;
            }

            Arrays.fill(positions, -1);
            for (int next = 0; next < keys.length; )
                next = find(keys, positions, next);
            return positions;
        }

        /**
         * Finds the blocks of the keys from the given one on, of as many as their missing pages may be loaded for at once.
         *
         * @return the first key that is left
         */
        private int find(long[] keys, long[] positions, int from) throws IOException
        {
            int to = keys.length;
            boolean isAnyMissing = true;
            for (int round = 0; round < MAX_ROUNDS && isAnyMissing; round++)
            {
                LongArrayList missing = null;
                pages.setWaiting(false);
                for (int i = from; i < to; i++)
                {
                    context.checkpointPeriodically(i - from);
                    if (positions[i] >= 0)
                        continue;
                    try
                    {
                        positions[i] = find(keys[i]);
                    }
                    catch (LoadedPages.NotLoadedException e)
                    {
                        long chunk = e.position & -chunkSize;
                        if (missing == null)
                            missing = new LongArrayList(); // this thread loads the first one
                        else if (missing.getLong(missing.size() - 1) == chunk)
                            continue;
                        else if (!ask(chunk))
                        {
                            to = i;
                            continue;
                        }
                        missing.addLong(chunk);
                    }
                }

                pages.setWaiting(true);
                isAnyMissing = missing != null;
                context.checkpoint();
                if (isAnyMissing && missing.size() > 1)
                    prefetches.start();
                for (int i = 0; isAnyMissing && i < missing.size(); i++)
                {
                    context.checkpoint();
                    source.contiguousOffset(missing.getLong(i), 1);
                }
            }

            for (int i = from; i < to; i++)
            {
                if (positions[i] >= 0)
                    continue;
                context.checkpoint();
                positions[i] = find(keys[i]);
            }
            return to;
        }

        /**
         * @return for each of the ranges, bounds included, whether its blocks are few enough to read it instead of
         * dividing it
         */
        public boolean[] areSmall(long[] first, long[] last)
        {
            try
            {
                long[] firstBlocks = of(first);
                long[] lastBlocks = of(last);
                boolean[] small = new boolean[first.length];
                for (int i = 0; i < small.length; i++)
                    small[i] = lastBlocks[i] - firstBlocks[i] <= SMALL_KEY_RANGE_BYTES;
                return small;
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private boolean ask(long chunk)
        {
            if (prefetches == null)
                prefetches = context.prefetches().part();
            return prefetches.ask(termsFile, chunk, chunk + 1) > chunk;
        }

        private long find(long key) throws IOException
        {
            ByteArrayUtil.putLong(keyBytes, 0, key);
            floorBlock(cursor, keyBytes, 0, Long.BYTES, location);
            return meta.blocksStart + location.relOffset;
        }

        @Override
        public void close()
        {
            source.close();
            if (prefetches != null)
                prefetches.close();
        }
    }

    /**
     * The rows of a segment of {@link org.apache.cassandra.index.sai.geo.GeoKeys} by their distance, those at the same
     * distance in the order of their ids.
     *
     * @param slice what the places have to match too, or null
     * @param accepted which rows to return, or null for all
     * @param segmentRows those that the read selects, no others are returned
     */
    public CloseableIterator<RowIdWithDistance> nearest(GeoOrder order,
                                                        @Nullable GeoPredicate slice,
                                                        @Nullable BitSet accepted,
                                                        LazyMergePostingList.Rows segmentRows,
                                                        QueryContext context)
    {
        return new NearestIterator(order, slice, accepted, segmentRows, context);
    }

    private final class NearestIterator extends AbstractIterator<RowIdWithDistance> implements GeoNearest.Keys<EntryRows>
    {
        private final GeoOrder order;
        @Nullable
        private final BitSet accepted;
        private final LazyMergePostingList.Rows segmentRows;
        private final int firstRow;
        private final int lastRow;
        private final QueryContext context;
        private final GeoNearest<EntryRows> places;
        private final BlockPositions positions;
        private final V10RebuffererPageSource source = new V10RebuffererPageSource(termsFile);
        private final V10PageCursor cursor = new V10PageCursor(source);
        private final V10BlockCodec.BlockView view = new V10BlockCodec.BlockView();
        private final V10NumericLeafBlock.TermCursor terms = new V10NumericLeafBlock.TermCursor();
        private final V10SectionB.BlockCursor entries = new V10SectionB.BlockCursor();
        private final V10SectionB.EntryDescriptor entry = new V10SectionB.EntryDescriptor();
        private long loadedPos = -1;
        private PostingList rows = PostingList.EMPTY;
        private double distance;
        private int skipped;

        private NearestIterator(GeoOrder order,
                                @Nullable GeoPredicate slice,
                                @Nullable BitSet accepted,
                                LazyMergePostingList.Rows segmentRows,
                                QueryContext context)
        {
            this.order = order;
            this.accepted = accepted;
            this.segmentRows = segmentRows;
            this.firstRow = segmentRows.firstRow();
            this.lastRow = segmentRows.lastRow();
            this.context = context;
            this.positions = new BlockPositions(context);
            this.places = new GeoNearest<>(order, slice, this);
        }

        @Override
        protected RowIdWithDistance computeNext()
        {
            try
            {
                while (true)
                {
                    int rowId = nextRow();
                    if (rowId != PostingList.END_OF_STREAM)
                        return new RowIdWithDistance(rowId, order, distance);

                    FileUtils.closeQuietly(rows);
                    rows = PostingList.EMPTY;
                    if (!places.hasNext())
                        return endOfData();

                    GeoNearest.Place<EntryRows> place = places.next();
                    distance = place.distance;
                    rows = open(place.rows);
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private int nextRow() throws IOException
        {
            int rowId = rows.nextPosting();
            while (rowId != PostingList.END_OF_STREAM && !isSelected(rowId))
            {
                context.checkpointPeriodically(++skipped);
                int next = Math.max(rowId, firstRow);
                if (accepted != null && next <= lastRow)
                    next = accepted.nextSetBit(next);
                if (next > lastRow)
                    return PostingList.END_OF_STREAM;
                rowId = rows.advance(next);
            }
            return rowId;
        }

        private boolean isSelected(int rowId)
        {
            return rowId >= firstRow && rowId <= lastRow && (accepted == null || accepted.get(rowId));
        }

        private PostingList open(List<EntryRows> places) throws IOException
        {
            if (places.size() == 1)
                return places.get(0).open(postingsFile, positionsFile, expectedPositionsPath);

            RangeCollector collector = new RangeCollector(segmentRows);
            for (EntryRows place : places)
                place.collectInto(collector);
            return collector.buildPostingList(postingsFile, positionsFile, expectedPositionsPath, context, null, null);
        }

        @Override
        public boolean[] areSmall(long[] first, long[] last)
        {
            return positions.areSmall(first, last);
        }

        @Override
        public void read(long first, long last, GeoNearest.Visitor<EntryRows> places)
        {
            byte[] bound = new byte[Long.BYTES];
            byte[] key = new byte[Long.BYTES];
            try
            {
                long[] blocks = positions.of(new long[]{ first, last });
                long pos = blocks[0];
                while (true)
                {
                    context.checkpoint();
                    if (pos != loadedPos)
                    {
                        loadedPos = -1;
                        V10BlockCodec.readBlock(cursor, pos, meta.blocksEnd, meta.compression, view);
                        loadedPos = pos;
                    }
                    int from = 0;
                    int to = view.entryCount;
                    if (pos == blocks[0])
                    {
                        ByteArrayUtil.putLong(bound, 0, first);
                        from = V10NumericLeafBlock.findLowerBound(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                                                  meta.fixedValueLength, bound, 0, true, termsPath);
                    }
                    if (pos == blocks[1])
                    {
                        ByteArrayUtil.putLong(bound, 0, last);
                        to = V10NumericLeafBlock.findUpperBound(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                                                meta.fixedValueLength, bound, 0, true, termsPath);
                    }
                    if (from < to)
                    {
                        terms.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, meta.fixedValueLength, termsPath);
                        entries.reset(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, termsPath);
                    }
                    for (int i = from; i < to; i++)
                    {
                        terms.decodeAt(i, key);
                        entries.readEntry(i, entry);
                        EntryRows rows = new EntryRows(this::isSelected);
                        entry.collectInto(rows);
                        if (rows.count > 0)
                            places.visit(ByteArrayUtil.getLong(key, 0), rows);
                    }
                    if (pos == blocks[1])
                        return;
                    pos = view.nextBlockStart;
                    if (pos > blocks[1])
                        throw new CorruptIndexException("Unexpected start of a leaf block: " + pos, termsPath);
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public void checkpoint()
        {
            context.checkpoint();
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(rows, view, source, positions);
        }
    }

    /**
     * The rows of an entry, kept until they are needed: their ids if they are in its block, otherwise where they are.
     */
    private static final class EntryRows implements V10SectionB.RowCollector
    {
        private final IntPredicate isSelected;
        private int[] rowIds = EMPTY;
        private int count;
        private int dirLen;
        private long blocksStart;
        private long footerOffset;
        private boolean isExternal;
        private boolean hasFrequencies;
        private boolean hasPositions;

        private static final int[] EMPTY = new int[0];

        private EntryRows(IntPredicate isSelected)
        {
            this.isSelected = isSelected;
        }

        @Override
        public void addRowId(int rowId)
        {
            if (!isSelected.test(rowId))
                return;
            if (count == rowIds.length)
                rowIds = Arrays.copyOf(rowIds, Math.max(1, 2 * count));
            rowIds[count++] = rowId;
        }

        @Override
        public void addExternalList(long blocksStart, long footerOffset, int totalCount, int dirLen,
                                    boolean hasFrequencies, boolean hasPositions)
        {
            this.isExternal = true;
            this.blocksStart = blocksStart;
            this.footerOffset = footerOffset;
            this.count = totalCount;
            this.dirLen = dirLen;
            this.hasFrequencies = hasFrequencies;
            this.hasPositions = hasPositions;
        }

        private void collectInto(RangeCollector collector)
        {
            if (isExternal)
                collector.addExternalList(blocksStart, footerOffset, count, dirLen, hasFrequencies, hasPositions);
            else
                for (int i = 0; i < count; i++)
                    collector.addRowId(rowIds[i]);
        }

        private PostingList open(FileHandle postingsFile, @Nullable FileHandle positionsFile, String expectedPositionsPath) throws IOException
        {
            return isExternal
                   ? V10PostingList.openExternal(postingsFile, positionsFile, expectedPositionsPath, blocksStart, footerOffset, count, dirLen,
                                                 hasFrequencies, hasPositions, false, null)
                   : V10PostingList.ofArray(rowIds, count);
        }
    }

    private static boolean isEmptyRange(@Nullable byte[] lower, boolean lowerInclusive, @Nullable byte[] upper, boolean upperInclusive)
    {
        if (lower == null || upper == null)
            return false;
        int cmp = FastByteOperations.compareUnsigned(lower, 0, lower.length, upper, 0, upper.length);
        return cmp > 0 || (cmp == 0 && (!lowerInclusive || !upperInclusive));
    }

    /** Counts rows only when each row contributes at most one term. */
    public long count(@Nullable byte[] lower, boolean lowerInclusive, @Nullable byte[] upper, boolean upperInclusive,
                      QueryContext context) throws IOException
    {
        if (isEmptyRange(lower, lowerInclusive, upper, upperInclusive))
            return 0L;
        if (lower != null && lowerInclusive && upperInclusive && (lower == upper || (upper != null && Arrays.equals(lower, upper))))
            return exactCount(lower, 0, lower.length, context);
        CountCollector collector = new CountCollector();
        collectRange(lower, lowerInclusive, upper, upperInclusive, context, collector);
        return collector.count;
    }

    public interface TermVisitor
    {
        /**
         * @param postings the postings of the term, which are closed after the visit
         */
        void visit(byte[] term, PostingList postings) throws IOException;
    }

    /** Visits each term in order. */
    public void visitTerms(TermVisitor visitor, QueryContext context) throws IOException
    {
        try (OrderedPostingsIterator terms = new OrderedPostingsIterator(null, true, null, true, null, true, context, null, 0, null, Long.MAX_VALUE))
        {
            while (terms.advanceToNextTerm())
                visitor.visit(terms.currentTermBytes, terms.currentPostings);
        }
    }

    /** All terms of a literal segment in order, for a merge. */
    public TermsCursor terms()
    {
        assert !meta.isNumeric;
        return new TermsCursor();
    }

    @NotThreadSafe
    public final class TermsCursor implements Closeable
    {
        private final V10RebuffererPageSource source = V10RebuffererPageSource.forScan(termsFile);
        private final V10PageCursor cursor = new V10PageCursor(source);
        private final V10BlockCodec.BlockView view = new V10BlockCodec.BlockView();
        private final V10StringLeafBlock.TermCursor terms = new V10StringLeafBlock.TermCursor();
        private final V10SectionB.BlockCursor secBCursor = new V10SectionB.BlockCursor();
        @Nullable
        private V10RebuffererPageSource sharedPostingsSource;
        @Nullable
        private V10PageCursor sharedPostingsCursor;
        @Nullable
        private V10RebuffererPageSource sharedInlinePositionsSource;
        @Nullable
        private V10PageCursor sharedInlinePositionsCursor;
        @Nullable
        private V10RebuffererPageSource sharedExtPositionsSource;
        @Nullable
        private V10PageCursor sharedExtPositionsCursor;
        private long nextBlock = meta.blocksStart;
        private PostingList postings = PostingList.EMPTY;

        private TermsCursor()
        {
        }

        public boolean next() throws IOException
        {
            closePostings();
            while (!terms.nextTerm())
            {
                if (nextBlock < 0L)
                    return false;
                V10BlockCodec.readBlock(cursor, nextBlock, meta.blocksEnd, meta.compression, view);
                terms.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                            0, view.entryCount, true, termsPath);
                secBCursor.reset(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, termsPath);
                nextBlock = nextBlock == meta.lastBlockStart ? -1L : view.nextBlockStart;
            }
            return true;
        }

        public byte[] term()
        {
            return terms.currentTerm();
        }

        /**
         * @return the postings of the current term, which the cursor closes
         */
        public PostingList postings(boolean readFrequencies) throws IOException
        {
            return postings(readFrequencies, false);
        }

        /**
         * Opens the postings of the current term, decoding each leaf's positions trailer at most once
         * and reusing shared postings and positions cursors across the segment.
         */
        public PostingList postings(boolean readFrequencies, boolean readPositions) throws IOException
        {
            closePostings();
            if (sharedPostingsCursor == null && postingsFile != null)
            {
                sharedPostingsSource = V10RebuffererPageSource.forScan(postingsFile);
                sharedPostingsCursor = new V10PageCursor(sharedPostingsSource);
            }
            if (readPositions && sharedInlinePositionsCursor == null && positionsFile != null)
            {
                sharedInlinePositionsSource = V10RebuffererPageSource.forScan(positionsFile);
                sharedInlinePositionsCursor = new V10PageCursor(sharedInlinePositionsSource);
                sharedExtPositionsSource = V10RebuffererPageSource.forScan(positionsFile);
                sharedExtPositionsCursor = new V10PageCursor(sharedExtPositionsSource);
            }
            postings = secBCursor.openPostingAt(terms.currentEntryIdx(), readFrequencies, readPositions,
                                                postingsFile, sharedPostingsCursor,
                                                positionsFile, sharedInlinePositionsCursor, sharedExtPositionsCursor,
                                                expectedPositionsPath, null, true);
            return postings;
        }

        private void closePostings()
        {
            FileUtils.closeQuietly(postings);
            postings = PostingList.EMPTY;
        }

        @Override
        public void close()
        {
            closePostings();
            secBCursor.clear();
            FileUtils.closeQuietly(view, source, sharedPostingsSource, sharedInlinePositionsSource, sharedExtPositionsSource);
        }
    }

    private void collectRange(@Nullable byte[] lower,
                              boolean lowerInclusive,
                              @Nullable byte[] upper,
                              boolean upperInclusive,
                              QueryContext context,
                              RangeVisitor collector) throws IOException
    {
        try (V10RebuffererPageSource source = new V10RebuffererPageSource(termsFile);
             V10BlockCodec.BlockView view = new V10BlockCodec.BlockView())
        {
            V10PageCursor cursor = new V10PageCursor(source);
            V10UpperTrie.BlockLocation loc = new V10UpperTrie.BlockLocation();
            int startBlock;
            long startPos;
            if (lower == null)
            {
                startBlock = 0;
                startPos = meta.blocksStart;
            }
            else
            {
                floorBlock(cursor, lower, 0, lower.length, loc);
                startBlock = loc.blockIdx;
                startPos = meta.blocksStart + loc.relOffset;
            }

            int endBlock;
            long endPos;
            if (upper == null)
            {
                endBlock = meta.numBlocks - 1;
                endPos = meta.lastBlockStart;
            }
            else
            {
                floorBlock(cursor, upper, 0, upper.length, loc);
                endBlock = loc.blockIdx;
                endPos = meta.blocksStart + loc.relOffset;
            }

            if (startPos > endPos)
                return;

            if (startPos == endPos)
            {
                context.checkpoint();
                collectBoundedBlock(cursor, startPos, lower, lowerInclusive, upper, upperInclusive, view, collector);
            }
            else
            {
                context.checkpoint();
                collectBoundedBlock(cursor, startPos, lower, lowerInclusive, null, true, view, collector);
                long curPos = view.nextBlockStart;

                if (curPos < endPos)
                {
                    if (auxLevelStarts != null)
                    {
                        collectInteriorWithAuxPyramid(cursor, startBlock + 1, endBlock, curPos, view, context, collector);
                    }
                    else
                    {
                        while (curPos < endPos)
                        {
                            context.checkpoint();
                            V10BlockCodec.readSectionBOnly(cursor, curPos, meta.blocksEnd, view);
                            collector.collectBlock(view, 0, view.entryCount, termsPath);
                            curPos = view.nextBlockStart;
                        }
                    }
                }

                context.checkpoint();
                collectBoundedBlock(cursor, endPos, null, true, upper, upperInclusive, view, collector);
            }
        }
    }

    private PostingList singleAutomatonMatch(@Nullable byte[] lower,
                                             boolean lowerInclusive,
                                             @Nullable byte[] upper,
                                             boolean upperInclusive,
                                             CompiledAutomaton automaton,
                                             @Nullable QueryEventListener.PostingListEventListener postingListener) throws IOException
    {
        byte[] single = automaton.term.bytes;
        int off = automaton.term.offset;
        int len = automaton.term.length;
        if (lower != null)
        {
            int cmp = FastByteOperations.compareUnsigned(single, off, len, lower, 0, lower.length);
            if (cmp < 0 || (cmp == 0 && !lowerInclusive))
                return PostingList.EMPTY;
        }
        if (upper != null)
        {
            int cmp = FastByteOperations.compareUnsigned(single, off, len, upper, 0, upper.length);
            if (cmp > 0 || (cmp == 0 && !upperInclusive))
                return PostingList.EMPTY;
        }
        PostingList result = exactMatch(single, off, len, false, postingListener);
        return result == null ? PostingList.EMPTY : result;
    }

    private void collectInteriorWithAuxPyramid(V10PageCursor cursor,
                                               int fromBlock,
                                               int toBlockExclusive,
                                               long curPos,
                                               V10BlockCodec.BlockView view,
                                               QueryContext context,
                                               RangeVisitor collector) throws IOException
    {
        int cur = fromBlock;
        int end = toBlockExclusive;

        while (cur < end)
        {
            context.checkpoint();
            boolean matchedPyramid = false;
            long span = auxBaseGroup;
            for (int l = 1; l < auxLevelStarts.length; l++)
                span *= auxFanout;

            for (int l = auxLevelStarts.length - 1; l >= 0; l--)
            {
                if (cur >= span && cur % span == 0 && cur + span <= end)
                {
                    int nodeIdx = (int) (cur / span) - 1;
                    if (nodeIdx >= 0 && nodeIdx < auxLevelStarts[l].length)
                    {
                        long start = auxLevelStarts[l][nodeIdx];
                        if (start >= 0L)
                            collector.addExternalList(start, auxLevelFooters[l][nodeIdx], auxLevelCounts[l][nodeIdx],
                                                      auxLevelDirLens[l][nodeIdx], false, false);
                        cur += (int) span;
                        if (cur < end)
                        {
                            int endGroupIdx = (cur / auxBaseGroup) - 1;
                            if (endGroupIdx < 0 || endGroupIdx >= auxGroupEndOffsets.length)
                                throw new CorruptIndexException("Missing aux group end offset for block " + cur, termsPath);
                            curPos = auxGroupEndOffsets[endGroupIdx];
                        }
                        matchedPyramid = true;
                        break;
                    }
                }
                span /= auxFanout;
            }

            if (!matchedPyramid)
            {
                V10BlockCodec.readSectionBOnly(cursor, curPos, meta.blocksEnd, view);
                collector.collectBlock(view, 0, view.entryCount, termsPath);
                curPos = view.nextBlockStart;
                cur++;
            }
        }
    }

    private void collectBoundedBlock(V10PageCursor cursor,
                                     long blockPos,
                                     @Nullable byte[] lower,
                                     boolean lowerInclusive,
                                     @Nullable byte[] upper,
                                     boolean upperInclusive,
                                     V10BlockCodec.BlockView view,
                                     RangeVisitor collector) throws IOException
    {
        V10BlockCodec.readBlock(cursor, blockPos, meta.blocksEnd, meta.compression, view);

        int fromIdx;
        int toIdx;
        if (meta.isNumeric)
        {
            fromIdx = lower == null
                      ? 0
                      : V10NumericLeafBlock.findLowerBound(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                                           meta.fixedValueLength, lower, 0, lowerInclusive, termsPath);
            toIdx = upper == null
                    ? view.entryCount
                    : V10NumericLeafBlock.findUpperBound(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                                         meta.fixedValueLength, upper, 0, upperInclusive, termsPath);
        }
        else
        {
            fromIdx = lower == null
                      ? 0
                      : V10StringLeafBlock.findLowerBound(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                          lower, 0, lower.length, lowerInclusive, termsPath);
            toIdx = upper == null
                    ? view.entryCount
                    : V10StringLeafBlock.findUpperBound(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                        upper, 0, upper.length, upperInclusive, termsPath);
        }

        if (fromIdx >= toIdx)
            return;

        collector.collectBlock(view, fromIdx, toIdx, termsPath);
    }

    /**
     * Returns an ordered stream of {@link RowIdWithByteComparable} over {@code [lower, upper]} (ASC or DESC),
     * walking self-framing leaf blocks directly with a single {@link V10BlockCodec.BlockView}.
     */
    public CloseableIterator<RowIdWithByteComparable> orderedPostings(@Nullable byte[] lower,
                                                                      boolean lowerInclusive,
                                                                      @Nullable byte[] upper,
                                                                      boolean upperInclusive,
                                                                      @Nullable CompiledAutomaton automaton,
                                                                      boolean ascending,
                                                                      @Nullable QueryContext context) throws IOException
    {
        return orderedPostings(lower, lowerInclusive, upper, upperInclusive, automaton, ascending, context, null, 0);
    }

    public CloseableIterator<RowIdWithByteComparable> orderedPostings(@Nullable byte[] lower,
                                                                      boolean lowerInclusive,
                                                                      @Nullable byte[] upper,
                                                                      boolean upperInclusive,
                                                                      @Nullable CompiledAutomaton automaton,
                                                                      boolean ascending,
                                                                      @Nullable QueryContext context,
                                                                      @Nullable byte[] resumeTerm,
                                                                      int resumeRow) throws IOException
    {
        return orderedPostings(lower, lowerInclusive, upper, upperInclusive, automaton, ascending, context, resumeTerm, resumeRow, null);
    }

    /**
     * Ordered stream of segment row IDs and sort terms with an optional walk-budget stop indicator.
     */
    public interface OrderedPostings extends CloseableIterator<RowIdWithByteComparable>
    {
        boolean isBudgetExceeded();
    }

    /**
     * Returns an ordered stream of {@link RowIdWithByteComparable} over {@code [lower, upper]} (ASC or DESC),
     * restricting emitted segment row IDs to {@code matchingRows} when non-null.
     *
     * @param matchingRows optional bitset of accepted segment row IDs, or {@code null} for all rows and with an automaton
     */
    public OrderedPostings orderedPostings(@Nullable byte[] lower,
                                           boolean lowerInclusive,
                                           @Nullable byte[] upper,
                                           boolean upperInclusive,
                                           @Nullable CompiledAutomaton automaton,
                                           boolean ascending,
                                           @Nullable QueryContext context,
                                           @Nullable byte[] resumeTerm,
                                           int resumeRow,
                                           @Nullable BitSet matchingRows) throws IOException
    {
        return orderedPostings(lower, lowerInclusive, upper, upperInclusive, automaton, ascending, context,
                               resumeTerm, resumeRow, matchingRows, Long.MAX_VALUE);
    }

    /**
     * Returns an ordered stream of {@link RowIdWithByteComparable} over {@code [lower, upper]} (ASC or DESC),
     * restricting emitted segment row IDs to {@code matchingRows} when non-null and stopping with
     * {@link OrderedPostings#isBudgetExceeded()} once walked postings reach {@code maxWalkedPostings}.
     */
    public OrderedPostings orderedPostings(@Nullable byte[] lower,
                                           boolean lowerInclusive,
                                           @Nullable byte[] upper,
                                           boolean upperInclusive,
                                           @Nullable CompiledAutomaton automaton,
                                           boolean ascending,
                                           @Nullable QueryContext context,
                                           @Nullable byte[] resumeTerm,
                                           int resumeRow,
                                           @Nullable BitSet matchingRows,
                                           long maxWalkedPostings) throws IOException
    {
        Preconditions.checkArgument(matchingRows != null || maxWalkedPostings == Long.MAX_VALUE,
                                    "maxWalkedPostings requires matchingRows");
        Preconditions.checkArgument(matchingRows == null || automaton == null, "matchingRows can't be used with an automaton");
        if (resumeTerm != null)
        {
            if (ascending && (lower == null || Arrays.compareUnsigned(resumeTerm, lower) > 0))
            {
                lower = resumeTerm;
                lowerInclusive = true;
            }
            else if (!ascending && (upper == null || Arrays.compareUnsigned(resumeTerm, upper) < 0))
            {
                upper = resumeTerm;
                upperInclusive = true;
            }
        }
        return new OrderedPostingsIterator(lower, lowerInclusive, upper, upperInclusive, automaton, ascending, context,
                                           resumeTerm, resumeRow, matchingRows, maxWalkedPostings);
    }

    /**
     * Read-only {@link Words} cursor backed by chunk-cached dictionary reads; must be closed after use.
     */
    public interface CloseableWords extends Words, Closeable
    {
        @Override
        void close();
    }

    /**
     * Returns a read-only seekable and pattern-walkable word list over this literal dictionary, reading
     * document frequencies from Section B without decoding posting lists.
     */
    public CloseableWords wordList(@Nullable QueryContext context)
    {
        if (meta.isNumeric)
            throw new UnsupportedOperationException("Word list iteration is only supported on literal dictionaries");
        return new DictionaryWordList(context);
    }

    private final class DictionaryWordList implements CloseableWords
    {
        @Nullable
        private final QueryContext queryContext;
        private final V10RebuffererPageSource source = new V10RebuffererPageSource();
        private final V10PageCursor cursor;
        private final V10UpperTrie.BlockLocation loc = new V10UpperTrie.BlockLocation();
        private final V10BlockCodec.BlockView view = new V10BlockCodec.BlockView();
        private final V10StringLeafBlock.TermCursor termCursor = new V10StringLeafBlock.TermCursor();
        private final V10SectionB.BlockCursor secBCursor = new V10SectionB.BlockCursor();
        private final V10SectionB.EntryDescriptor entry = new V10SectionB.EntryDescriptor();
        private final V10UpperTrie.BlockOffsetCollector patternBlocks = new V10UpperTrie.BlockOffsetCollector();

        private byte[] keyBuf = new byte[128];
        private long currentBlockStart = -1L;
        private boolean secBReady;
        private boolean valid;
        private boolean inPatternWalk;
        private StringPattern walkPattern;
        private int nextBlockIdx;
        private int[] matchEntries = new int[64];
        private int[] matchStarts = new int[64];
        private int[] matchLens = new int[64];
        private byte[] matchWords = new byte[512];
        private int matchWordsLen;
        private int matchCount;
        private int matchPos;
        private int steps;
        private boolean closed;

        private DictionaryWordList(@Nullable QueryContext queryContext)
        {
            this.queryContext = queryContext;
            this.source.attach(termsFile);
            this.cursor = new V10PageCursor(source);
        }

        @Override
        public boolean seek(ByteBuffer from) throws IOException
        {
            inPatternWalk = false;
            valid = false;
            secBReady = false;
            if (meta.numBlocks == 0)
                return false;
            if (queryContext != null)
                queryContext.checkpoint();

            int len = from.remaining();
            if (keyBuf.length < len)
                keyBuf = new byte[Math.max(len, keyBuf.length * 2)];
            if (len > 0)
                from.duplicate().get(keyBuf, 0, len);

            long blockStart;
            if (meta.numBlocks == 1)
            {
                blockStart = meta.blocksStart;
            }
            else
            {
                floorBlock(cursor, keyBuf, 0, len, loc);
                blockStart = meta.blocksStart + loc.relOffset;
            }

            V10BlockCodec.readSectionAOnly(cursor, blockStart, meta.blocksEnd, meta.compression, view);
            int res = V10StringLeafBlock.search(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                keyBuf, 0, len, termsPath);
            int idx = res >= 0 ? res : ~res;
            if (idx >= view.entryCount)
            {
                if (view.nextBlockStart >= meta.blocksEnd)
                {
                    termCursor.clear();
                    view.clearBuffers();
                    return false;
                }
                blockStart = view.nextBlockStart;
                V10BlockCodec.readSectionAOnly(cursor, blockStart, meta.blocksEnd, meta.compression, view);
                idx = 0;
            }
            currentBlockStart = blockStart;
            termCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags, idx, termsPath);
            valid = termCursor.hasCurrent();
            return valid;
        }

        @Override
        public boolean next() throws IOException
        {
            inPatternWalk = false;
            if (!valid)
                return false;
            if (queryContext != null)
                queryContext.checkpointPeriodically(++steps);
            if (termCursor.next())
                return true;
            if (view.nextBlockStart >= meta.blocksEnd)
            {
                valid = false;
                termCursor.clear();
                view.clearBuffers();
                return false;
            }
            currentBlockStart = view.nextBlockStart;
            secBReady = false;
            if (queryContext != null)
                queryContext.checkpoint();
            V10BlockCodec.readSectionAOnly(cursor, currentBlockStart, meta.blocksEnd, meta.compression, view);
            termCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags, 0, termsPath);
            valid = termCursor.hasCurrent();
            return valid;
        }

        @Override
        public boolean supportsPatternWalk(StringPattern pattern)
        {
            return !pattern.isOneString() && pattern.liveTable() != null;
        }

        @Override
        public boolean startMatching(StringPattern pattern, IntPredicate spendSteps) throws IOException
        {
            inPatternWalk = true;
            valid = false;
            secBReady = false;
            walkPattern = pattern;
            nextBlockIdx = 0;
            matchCount = 0;
            matchPos = 0;

            V10UpperTrie.DfaLiveTable dfaTable = pattern.liveTable();
            if (meta.numBlocks == 0 || dfaTable == null || !dfaTable.isStartLive())
                return false;

            if (queryContext != null)
                queryContext.checkpoint();

            if (meta.numBlocks == 1)
            {
                patternBlocks.reset();
                patternBlocks.add(0L);
            }
            else
            {
                byte[] prefix = pattern.prefix();
                byte[] lower = prefix.length == 0 ? null : prefix;
                byte[] upper = prefix.length == 0 ? null : AutomatonQueries.prefixUpperBound(prefix);
                V10UpperTrie.collectAutomatonBlocks(termsFile,
                                                    meta.trieRoot,
                                                    meta.lastBlockStart - meta.blocksStart,
                                                    meta.blocksEnd - meta.blocksStart,
                                                    lower,
                                                    upper,
                                                    dfaTable,
                                                    queryContext,
                                                    true,
                                                    patternBlocks);
            }
            return advanceMatchBlock();
        }

        @Override
        public boolean nextMatch(IntPredicate spendSteps) throws IOException
        {
            if (!inPatternWalk || !valid)
                return false;
            if (++matchPos < matchCount)
                return true;
            return advanceMatchBlock();
        }

        private boolean advanceMatchBlock() throws IOException
        {
            valid = false;
            for (long blockStart = nextPatternBlock(); blockStart >= 0L; blockStart = nextPatternBlock())
            {
                if (queryContext != null)
                    queryContext.checkpoint();
                currentBlockStart = blockStart;
                secBReady = false;
                V10BlockCodec.readSectionAOnly(cursor, blockStart, meta.blocksEnd, meta.compression, view);
                termCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags, 0, termsPath);
                matchWordsLen = 0;
                matchCount = 0;
                matchPos = 0;
                while (termCursor.hasCurrent())
                {
                    byte[] buf = termCursor.currentBuffer();
                    int len = termCursor.currentLength();
                    if (walkPattern.matches(buf, 0, len))
                        appendMatch(buf, len, termCursor.currentEntryIdx());
                    if (!termCursor.next())
                        break;
                }
                if (matchCount > 0)
                {
                    valid = true;
                    return true;
                }
            }
            termCursor.clear();
            view.clearBuffers();
            return false;
        }

        /**
         * @return -1 after the last one
         */
        private long nextPatternBlock()
        {
            if (nextBlockIdx < patternBlocks.count)
                return meta.blocksStart + patternBlocks.offsets[nextBlockIdx++];
            boolean hasNext = patternBlocks.fallbackSequential && view.nextBlockStart <= meta.blocksStart + patternBlocks.endRel;
            return hasNext ? view.nextBlockStart : -1L;
        }

        private void appendMatch(byte[] buf, int len, int entryIdx)
        {
            if (matchCount == matchEntries.length)
            {
                int nextCap = matchEntries.length * 2;
                matchEntries = Arrays.copyOf(matchEntries, nextCap);
                matchStarts = Arrays.copyOf(matchStarts, nextCap);
                matchLens = Arrays.copyOf(matchLens, nextCap);
            }
            if (matchWords.length < matchWordsLen + len)
                matchWords = Arrays.copyOf(matchWords, Math.max(matchWordsLen + len, matchWords.length * 2));
            System.arraycopy(buf, 0, matchWords, matchWordsLen, len);
            matchEntries[matchCount] = entryIdx;
            matchStarts[matchCount] = matchWordsLen;
            matchLens[matchCount] = len;
            matchWordsLen += len;
            matchCount++;
        }

        @Override
        public ByteBuffer word()
        {
            if (inPatternWalk)
                return ByteBuffer.wrap(matchWords, matchStarts[matchPos], matchLens[matchPos]).slice();
            return ByteBuffer.wrap(termCursor.currentBuffer(), 0, termCursor.currentLength()).slice();
        }

        @Override
        public long documents() throws IOException
        {
            if ((view.flags & V10BlockCodec.FLAG_ALL_SINGLETONS) != 0)
                return 1L;
            if (!secBReady)
            {
                V10BlockCodec.ensureSectionBLoaded(cursor, currentBlockStart, view);
                secBCursor.reset(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, termsPath);
                secBReady = true;
            }
            int entryIdx = inPatternWalk ? matchEntries[matchPos] : termCursor.currentEntryIdx();
            secBCursor.readEntry(entryIdx, entry);
            return entry.docFreq();
        }

        @Override
        public void close()
        {
            if (closed)
                return;
            closed = true;
            entry.clear();
            secBCursor.clear();
            termCursor.clear();
            FileUtils.closeQuietly(view, source);
        }
    }

    @Override
    public void close()
    {
        if (!closed.compareAndSet(false, true))
            return;
        try
        {
            termsFile.close();
        }
        finally
        {
            try
            {
                postingsFile.close();
            }
            finally
            {
                if (positionsFile != null)
                    positionsFile.close();
            }
        }
    }

    private interface RangeVisitor extends V10SectionB.RowCollector
    {
        default void collectBlock(V10BlockCodec.BlockView view, int from, int to, String path) throws IOException
        {
            V10SectionB.collectRange(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags,
                                     from, to, this, path);
        }
    }

    private static final class CountCollector implements RangeVisitor
    {
        private final V10SectionB.BlockCursor cursor = new V10SectionB.BlockCursor();
        private final V10SectionB.EntryDescriptor entry = new V10SectionB.EntryDescriptor();
        private long count;

        @Override
        public void collectBlock(V10BlockCodec.BlockView view, int from, int to, String path) throws IOException
        {
            cursor.reset(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, path);
            if ((view.flags & V10BlockCodec.FLAG_ALL_SINGLETONS) != 0)
            {
                count += to - from;
                return;
            }
            for (int i = from; i < to; i++)
            {
                cursor.readEntry(i, entry);
                count += entry.docFreq();
            }
        }

        @Override
        public void addRowId(int rowId)
        {
            count++;
        }

        @Override
        public void addExternalList(long blocksStart, long footerOffset, int totalCount, int dirLen,
                                    boolean hasFrequencies, boolean hasPositions)
        {
            count += totalCount;
        }
    }

    /**
     * Range collector that accumulates inline rows in {@link V10RowIdSet} and external descriptors in
     * primitive arrays, freezing directly as the {@link LazyMergePostingList.Source} when a lazy merge runs.
     */
    private static final class RangeCollector implements RangeVisitor, LazyMergePostingList.Source
    {
        private final LazyMergePostingList.Rows rows;
        private final V10RowIdSet inlineSet = new V10RowIdSet(false);
        private boolean hasFrequenciesOnDisk;

        private long[] extStarts;
        private long[] extFooters;
        private int[] extCounts;
        private int[] extDirLens;
        private boolean[] extHasPositions;
        private int extCount = 0;
        private long inlineRowCount;

        // Bound only when passed to LazyMergePostingList.merge
        private FileHandle postingsFile;
        @Nullable
        private FileHandle positionsFile;
        private String expectedPositionsPath;
        private QueryContext context;
        @Nullable
        private QueryEventListener.TrieIndexEventListener trieListener;
        @Nullable
        private QueryEventListener.PostingListEventListener postingListener;
        private boolean emitInline;
        private int nextExtIdx;
        private int opened;

        RangeCollector(LazyMergePostingList.Rows rows)
        {
            this.rows = rows;
        }

        @Override
        public void addRowId(int rowId)
        {
            inlineRowCount++;
            inlineSet.addForRange(rowId, rows, BITSET_SPILL_THRESHOLD, MAX_SPILL_BITSET_BYTES);
        }

        @Override
        public void addExternalList(long blocksStart, long footerOffset, int totalCount, int dirLen,
                                    boolean hasFrequencies, boolean hasPositions)
        {
            if (hasFrequencies)
                hasFrequenciesOnDisk = true;
            if (extStarts == null)
            {
                extStarts = new long[16];
                extFooters = new long[16];
                extCounts = new int[16];
                extDirLens = new int[16];
                extHasPositions = new boolean[16];
            }
            else if (extCount == extStarts.length)
            {
                int next = extStarts.length * 2;
                extStarts = Arrays.copyOf(extStarts, next);
                extFooters = Arrays.copyOf(extFooters, next);
                extCounts = Arrays.copyOf(extCounts, next);
                extDirLens = Arrays.copyOf(extDirLens, next);
                extHasPositions = Arrays.copyOf(extHasPositions, next);
            }
            extStarts[extCount] = blocksStart;
            extFooters[extCount] = footerOffset;
            extCounts[extCount] = totalCount;
            extDirLens[extCount] = dirLen;
            extHasPositions[extCount] = hasPositions;
            extCount++;
        }

        /**
         * @return how many posting lists are merged, with the inline ones as a single list
         */
        int postingListCount()
        {
            return extCount + (inlineSet.isEmpty() ? 0 : 1);
        }

        PostingList buildPostingList(FileHandle postingsFile,
                                     @Nullable FileHandle positionsFile,
                                     String expectedPositionsPath,
                                     QueryContext context,
                                     @Nullable QueryEventListener.TrieIndexEventListener trieListener,
                                     @Nullable QueryEventListener.PostingListEventListener postingListener) throws IOException
        {
            if (postingListener != null && inlineRowCount > 0)
                postingListener.postingDecoded(inlineRowCount);
            boolean hasInline = !inlineSet.isEmpty();
            if (!hasInline && extCount == 0)
                return PostingList.EMPTY;

            if (hasInline)
                inlineSet.compactSparse();

            if (extCount == 0)
                return inlineSet.openPostingList();

            int maxLazy = TermsReader.getMaxLazyPostingLists();
            int totalLists = postingListCount();
            if (totalLists > maxLazy)
            {
                this.postingsFile = postingsFile;
                this.positionsFile = positionsFile;
                this.expectedPositionsPath = expectedPositionsPath;
                this.context = context;
                this.trieListener = trieListener;
                this.postingListener = postingListener;
                this.emitInline = hasInline;
                this.nextExtIdx = 0;
                this.opened = 0;
                return LazyMergePostingList.merge(this, maxLazy);
            }

            List<PostingList> lists = new ArrayList<>(totalLists);
            if (hasInline)
                lists.add(inlineSet.openPostingList());
            try
            {
                for (int i = 0; i < extCount; i++)
                {
                    context.checkpointPeriodically(i);
                    lists.add(V10PostingList.openExternal(postingsFile, positionsFile, expectedPositionsPath, extStarts[i], extFooters[i],
                                                          extCounts[i], extDirLens[i], hasFrequenciesOnDisk,
                                                          extHasPositions[i], false, postingListener));
                }
                if (trieListener != null)
                    trieListener.onPostingListsMerged(lists.size());
                return lists.size() == 1 ? lists.get(0) : MergePostingList.merge(lists);
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(lists);
                throw t;
            }
        }

        @Override
        public long nextPostingListId()
        {
            context.checkpoint();
            if (emitInline)
            {
                emitInline = false;
                return 0L;
            }
            if (nextExtIdx < extCount)
                return 1L + (nextExtIdx++);
            return -1L;
        }

        @Override
        public PostingList open(long id) throws IOException
        {
            context.checkpoint();
            opened++;
            if (id == 0L)
                return inlineSet.openPostingList();
            int idx = (int) (id - 1L);
            return V10PostingList.openExternal(postingsFile, positionsFile, expectedPositionsPath, extStarts[idx], extFooters[idx],
                                               extCounts[idx], extDirLens[idx], hasFrequenciesOnDisk,
                                               extHasPositions[idx], false, postingListener);
        }

        @Override
        public int firstRow()
        {
            return rows.firstRow();
        }

        @Override
        public int lastRow()
        {
            return rows.lastRow();
        }

        @Override
        public int lastSegmentRow()
        {
            return rows.lastSegmentRow();
        }

        @Override
        public void checkpoint()
        {
            context.checkpoint();
        }

        @Override
        public void close()
        {
            if (trieListener != null)
                trieListener.onPostingListsMerged(opened);
        }
    }

    /**
     * The entries of a block whose strings an automaton accepts, in either direction.
     */
    private final class MatchingEntries implements V10StringLeafBlock.EntryIndexVisitor
    {
        private final CompiledAutomaton automaton;
        private final boolean ascending;
        @Nullable
        private final V10UpperTrie.DfaLiveTable dfaTable;
        private final V10StringLeafBlock.ScanState scanState = new V10StringLeafBlock.ScanState();
        private int[] entries = new int[16];
        private int count;
        private int position;

        private MatchingEntries(CompiledAutomaton automaton, @Nullable V10UpperTrie.DfaLiveTable dfaTable, boolean ascending)
        {
            this.automaton = automaton;
            this.dfaTable = dfaTable;
            this.ascending = ascending;
        }

        private void reset(V10BlockCodec.BlockView view, int fromIdx, int toIdx) throws IOException
        {
            count = 0;
            V10StringLeafBlock.scanAutomatonTerms(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                  fromIdx, toIdx, automaton, dfaTable, scanState, this, termsPath);
            position = ascending ? -1 : count;
        }

        @Override
        public void visit(int entryIdx)
        {
            if (count == entries.length)
                entries = Arrays.copyOf(entries, count * 2);
            entries[count++] = entryIdx;
        }

        private boolean next()
        {
            position += ascending ? 1 : -1;
            return position >= 0 && position < count;
        }

        private int current()
        {
            return entries[position];
        }
    }

    private final class OrderedPostingsIterator extends AbstractIterator<RowIdWithByteComparable> implements OrderedPostings
    {
        @Nullable
        private final byte[] lower;
        private final boolean lowerInclusive;
        @Nullable
        private final byte[] upper;
        private final boolean upperInclusive;
        @Nullable
        private final CompiledAutomaton automaton;
        private final boolean ascending;
        @Nullable
        private final QueryContext context;

        @Nullable
        private final V10RebuffererPageSource termsSource;
        @Nullable
        private final V10PageCursor termsCursor;
        private final V10BlockCodec.BlockView view = new V10BlockCodec.BlockView();
        @Nullable
        private final V10StringLeafBlock.TermCursor stringCursor;
        // the entries of the block that the automaton accepts, null without one
        @Nullable
        private final MatchingEntries matchingEntries;
        @Nullable
        private final V10NumericLeafBlock.TermCursor numericCursor;

        private final long firstBlockPos;
        private final long lastBlockPos;
        @Nullable
        private final long[] candidateOffsets;
        private int candidateIdx;
        @Nullable
        private RangesAhead ahead;
        private long nextBlockPos;
        private long currentBlockPos = -1L;
        private boolean blockLoaded = false;
        private boolean exhausted;
        private boolean iterClosed;

        private int numCursorIdx;
        private int numEndIdx;

        private final byte[] resumeTerm;
        private final int resumeRow;
        @Nullable
        private final BitSet matchingRows;
        private final int minMatchingRow;
        private final int maxMatchingRow;
        private final long maxWalkedPostings;
        @Nullable
        private final V10SectionB.BlockCursor secBCursor;
        @Nullable
        private final V10SectionB.EntryDescriptor secBEntry;
        @Nullable
        private final int[] inlineMatchedRows;

        private boolean resumePending;
        private boolean secALoaded;
        private int inlinePos;
        private int inlineLimit;
        private int pendingRowId = -1;
        private int lastExternalRowId = -1;
        private int skipped;
        private long walkedPostings;
        private boolean budgetExceeded;

        private int skipTo;
        private byte[] currentTermBytes;
        private ByteComparable currentTerm;
        private PostingList currentPostings = PostingList.EMPTY;

        OrderedPostingsIterator(@Nullable byte[] lower,
                                boolean lowerInclusive,
                                @Nullable byte[] upper,
                                boolean upperInclusive,
                                @Nullable CompiledAutomaton automaton,
                                boolean ascending,
                                @Nullable QueryContext context,
                                @Nullable byte[] resumeTerm,
                                int resumeRow,
                                @Nullable BitSet matchingRows,
                                long maxWalkedPostings) throws IOException
        {
            this.resumeTerm = resumeTerm;
            this.resumeRow = resumeRow;
            this.resumePending = resumeTerm != null && resumeRow > 0;
            this.maxWalkedPostings = maxWalkedPostings;
            this.lower = lower;
            this.lowerInclusive = lowerInclusive;
            this.upper = upper;
            this.upperInclusive = upperInclusive;
            CompiledAutomaton effectiveAutomaton = (!meta.isNumeric && automaton != null && automaton.type == CompiledAutomaton.AUTOMATON_TYPE.ALL)
                                                   ? null
                                                   : automaton;
            this.automaton = effectiveAutomaton;
            this.ascending = ascending;
            this.context = context;
            this.stringCursor = meta.isNumeric ? null : new V10StringLeafBlock.TermCursor();
            V10UpperTrie.DfaLiveTable dfaTable = !meta.isNumeric && effectiveAutomaton != null && meta.numBlocks > 1
                                                 ? V10UpperTrie.DfaLiveTable.forAutomaton(effectiveAutomaton)
                                                 : null;
            this.matchingEntries = meta.isNumeric || effectiveAutomaton == null ? null : new MatchingEntries(effectiveAutomaton, dfaTable, ascending);
            this.numericCursor = meta.isNumeric ? new V10NumericLeafBlock.TermCursor() : null;
            this.matchingRows = matchingRows;

            if (matchingRows != null)
            {
                int len = matchingRows.length();
                int minRow = len > 0 ? matchingRows.nextSetBit(0) : DocIdSetIterator.NO_MORE_DOCS;
                if (minRow == DocIdSetIterator.NO_MORE_DOCS)
                {
                    this.minMatchingRow = 0;
                    this.maxMatchingRow = -1;
                    this.secBCursor = null;
                    this.secBEntry = null;
                    this.inlineMatchedRows = null;
                    this.firstBlockPos = -1L;
                    this.lastBlockPos = -1L;
                    this.candidateOffsets = null;
                    this.nextBlockPos = -1L;
                    this.exhausted = true;
                    this.termsSource = null;
                    this.termsCursor = null;
                    return;
                }
                this.minMatchingRow = minRow;
                this.maxMatchingRow = matchingRows.prevSetBit(len - 1);
                this.secBCursor = new V10SectionB.BlockCursor();
                this.secBEntry = new V10SectionB.EntryDescriptor();
                this.inlineMatchedRows = new int[V10PostingsWriter.MAX_INLINE_ROWS];
            }
            else
            {
                this.minMatchingRow = 0;
                this.maxMatchingRow = Integer.MAX_VALUE;
                this.secBCursor = null;
                this.secBEntry = null;
                this.inlineMatchedRows = null;
            }

            if (!meta.isNumeric && effectiveAutomaton != null && effectiveAutomaton.type == CompiledAutomaton.AUTOMATON_TYPE.NONE)
            {
                this.firstBlockPos = -1L;
                this.lastBlockPos = -1L;
                this.candidateOffsets = null;
                this.nextBlockPos = -1L;
                this.exhausted = true;
                this.termsSource = null;
                this.termsCursor = null;
                return;
            }

            if (lower != null && upper != null)
            {
                int cmp = FastByteOperations.compareUnsigned(lower, 0, lower.length, upper, 0, upper.length);
                if (cmp > 0 || (cmp == 0 && (!lowerInclusive || !upperInclusive)))
                {
                    this.firstBlockPos = -1L;
                    this.lastBlockPos = -1L;
                    this.candidateOffsets = null;
                    this.nextBlockPos = -1L;
                    this.exhausted = true;
                    this.termsSource = null;
                    this.termsCursor = null;
                    return;
                }
            }

            if (dfaTable != null)
            {
                if (!dfaTable.isStartLive())
                {
                    this.firstBlockPos = -1L;
                    this.lastBlockPos = -1L;
                    this.candidateOffsets = null;
                    this.nextBlockPos = -1L;
                    this.exhausted = true;
                    this.termsSource = null;
                    this.termsCursor = null;
                    return;
                }
                if (!(lower == null && upper == null && dfaTable.isAllBytesLive()))
                {
                    V10UpperTrie.BlockOffsetCollector collector = new V10UpperTrie.BlockOffsetCollector();
                    V10UpperTrie.collectAutomatonBlocks(termsFile, meta.trieRoot,
                                                        meta.lastBlockStart - meta.blocksStart,
                                                        meta.blocksEnd - meta.blocksStart,
                                                        lower, upper, dfaTable, context, false, collector);
                    if (collector.count == 0)
                    {
                        this.firstBlockPos = -1L;
                        this.lastBlockPos = -1L;
                        this.candidateOffsets = null;
                        this.nextBlockPos = -1L;
                        this.exhausted = true;
                        this.termsSource = null;
                        this.termsCursor = null;
                        return;
                    }
                    this.firstBlockPos = meta.blocksStart + collector.startRel;
                    this.lastBlockPos = meta.blocksStart + collector.endRel;
                    this.candidateOffsets = Arrays.copyOf(collector.offsets, collector.count);
                    this.candidateIdx = ascending ? 0 : collector.count - 1;
                    this.nextBlockPos = -1L;
                    this.exhausted = false;
                    if (loadsAhead && context != null)
                        this.ahead = new RangesAhead(meta.blocksStart, candidateOffsets, candidateOffsets, 0, candidateOffsets.length, true, ascending, context);
                    this.termsSource = new V10RebuffererPageSource();
                    this.termsSource.attach(termsFile, ahead);
                    this.termsCursor = new V10PageCursor(this.termsSource);
                    return;
                }
            }

            this.candidateOffsets = null;
            V10RebuffererPageSource initSource = new V10RebuffererPageSource(termsFile);
            V10PageCursor initCursor = new V10PageCursor(initSource);
            long fPos;
            long lPos;
            try
            {
                V10UpperTrie.BlockLocation loc = new V10UpperTrie.BlockLocation();
                if (lower == null)
                {
                    fPos = meta.blocksStart;
                }
                else
                {
                    floorBlock(initCursor, lower, 0, lower.length, loc);
                    fPos = meta.blocksStart + loc.relOffset;
                }

                if (upper == null)
                {
                    lPos = meta.lastBlockStart;
                }
                else
                {
                    floorBlock(initCursor, upper, 0, upper.length, loc);
                    lPos = meta.blocksStart + loc.relOffset;
                }
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(initSource);
                throw t;
            }

            this.firstBlockPos = fPos;
            this.lastBlockPos = lPos;
            this.exhausted = fPos > lPos;
            if (exhausted)
            {
                initSource.close();
                this.nextBlockPos = -1L;
                this.termsSource = null;
                this.termsCursor = null;
            }
            else
            {
                this.nextBlockPos = ascending ? fPos : lPos;
                this.termsSource = initSource;
                if (loadsAhead && context != null)
                {
                    this.ahead = new RangesAhead(fPos, null, null, lPos, 1, true, ascending, context);
                    initSource.attach(termsFile, ahead);
                    this.termsCursor = new V10PageCursor(initSource);
                }
                else
                {
                    this.termsCursor = initCursor;
                }
            }
        }

        @Override
        protected RowIdWithByteComparable computeNext()
        {
            try
            {
                if (matchingRows != null)
                    return computeNextFiltered();

                while (true)
                {
                    int rowId = skipTo > 0 ? currentPostings.advance(skipTo) : currentPostings.nextPosting();
                    skipTo = 0;
                    if (rowId != PostingList.END_OF_STREAM)
                        return new RowIdWithByteComparable(rowId, currentTerm);

                    if (exhausted)
                        return endOfData();

                    if (!advanceToNextTerm())
                    {
                        exhausted = true;
                        FileUtils.closeQuietly(currentPostings);
                        currentPostings = PostingList.EMPTY;
                        return endOfData();
                    }
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private RowIdWithByteComparable computeNextFiltered() throws IOException
        {
            while (true)
            {
                if (pendingRowId >= 0)
                {
                    int rowId = pendingRowId;
                    pendingRowId = -1;
                    lastExternalRowId = rowId;
                    return new RowIdWithByteComparable(rowId, currentTerm);
                }
                if (inlinePos < inlineLimit)
                    return new RowIdWithByteComparable(inlineMatchedRows[inlinePos++], currentTerm);
                if (currentPostings != PostingList.EMPTY)
                {
                    int rowId = nextMatchingExternalRow(currentPostings, lastExternalRowId + 1);
                    if (rowId != PostingList.END_OF_STREAM)
                    {
                        lastExternalRowId = rowId;
                        return new RowIdWithByteComparable(rowId, currentTerm);
                    }
                    FileUtils.closeQuietly(currentPostings);
                    currentPostings = PostingList.EMPTY;
                    if (budgetExceeded)
                    {
                        exhausted = true;
                        return endOfData();
                    }
                }
                if (exhausted)
                    return endOfData();
                if (!advanceToNextMatchedTerm())
                {
                    exhausted = true;
                    return endOfData();
                }
            }
        }

        private boolean advanceToNextMatchedTerm() throws IOException
        {
            while (true)
            {
                if (walkedPostings >= maxWalkedPostings)
                {
                    budgetExceeded = true;
                    return false;
                }
                if (blockLoaded)
                {
                    while (ascending ? numCursorIdx < numEndIdx : numCursorIdx >= numEndIdx)
                    {
                        int idx = numCursorIdx;
                        numCursorIdx = ascending ? numCursorIdx + 1 : numCursorIdx - 1;
                        if (context != null)
                            context.checkpointPeriodically(++skipped);
                        if (matchEntry(idx))
                            return true;
                        if (walkedPostings >= maxWalkedPostings)
                        {
                            budgetExceeded = true;
                            return false;
                        }
                    }
                    blockLoaded = false;
                }
                if (!loadNextBlock())
                    return false;
            }
        }

        private boolean matchEntry(int idx) throws IOException
        {
            boolean checkResume = resumePending;
            resumePending = false;
            secBCursor.readEntry(idx, secBEntry);
            int tag = secBEntry.tag;

            if (tag == V10SectionB.TAG_SINGLETON_FREQ1)
            {
                walkedPostings++;
                int rowId = secBEntry.singletonRowId;
                if (rowId < minMatchingRow || rowId > maxMatchingRow || !matchingRows.get(rowId))
                    return false;
                byte[] term = decodeEntryTerm(idx);
                if (checkResume && rowId < resumeRow && Arrays.equals(term, resumeTerm))
                    return false;
                currentTermBytes = term;
                currentTerm = ByteComparable.preencoded(encodingVersion, term);
                pendingRowId = rowId;
                return true;
            }

            if (tag == V10SectionB.TAG_INLINE_LIST)
            {
                walkedPostings += secBEntry.docFreq();
                int count = secBEntry.collectInlineFiltered(minMatchingRow, maxMatchingRow, matchingRows, inlineMatchedRows);
                if (count == 0)
                    return false;
                byte[] term = decodeEntryTerm(idx);
                int start = 0;
                if (checkResume && Arrays.equals(term, resumeTerm))
                {
                    while (start < count && inlineMatchedRows[start] < resumeRow)
                        start++;
                    if (start >= count)
                        return false;
                }
                currentTermBytes = term;
                currentTerm = ByteComparable.preencoded(encodingVersion, term);
                inlinePos = start;
                inlineLimit = count;
                return true;
            }

            if (tag == V10SectionB.TAG_EXTERNAL_LIST)
            {
                walkedPostings++;
                int startTarget = minMatchingRow;
                byte[] term = null;
                if (checkResume)
                {
                    term = decodeEntryTerm(idx);
                    if (Arrays.equals(term, resumeTerm))
                    {
                        if (resumeRow > maxMatchingRow)
                            return false;
                        startTarget = Math.max(minMatchingRow, resumeRow);
                    }
                }
                if (context != null)
                    context.checkpoint();
                V10PostingList ext = V10PostingList.openExternal(postingsFile, positionsFile, expectedPositionsPath, secBEntry.blocksStart,
                                                                 secBEntry.footerOffset, secBEntry.totalCount, secBEntry.dirLen,
                                                                 secBEntry.hasFrequencies, secBEntry.hasPositions, false, null);
                try
                {
                    int firstRow = nextMatchingExternalRow(ext, startTarget);
                    if (firstRow == PostingList.END_OF_STREAM)
                    {
                        FileUtils.closeQuietly(ext);
                        return false;
                    }
                    if (term == null)
                        term = decodeEntryTerm(idx);
                    currentTermBytes = term;
                    currentTerm = ByteComparable.preencoded(encodingVersion, term);
                    currentPostings = ext;
                    pendingRowId = firstRow;
                    return true;
                }
                catch (Throwable t)
                {
                    FileUtils.closeQuietly(ext);
                    throw t;
                }
            }

            throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + idx, termsPath);
        }

        private byte[] decodeEntryTerm(int idx) throws IOException
        {
            if (!secALoaded)
            {
                if (context != null)
                    context.checkpoint();
                V10BlockCodec.readBlock(termsCursor, currentBlockPos, meta.blocksEnd, meta.compression, view);
                secBCursor.reset(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, termsPath);
                if (meta.isNumeric)
                    numericCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, meta.fixedValueLength, termsPath);
                else
                    stringCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags, 0, view.entryCount, ascending, termsPath);
                secALoaded = true;
            }
            if (meta.isNumeric)
            {
                byte[] term = new byte[meta.fixedValueLength];
                numericCursor.decodeAt(idx, term);
                return term;
            }
            return stringCursor.decodeAt(idx);
        }

        private int nextMatchingExternalRow(PostingList postings, int startTarget) throws IOException
        {
            if (startTarget > maxMatchingRow)
                return PostingList.END_OF_STREAM;
            int target = startTarget <= minMatchingRow ? minMatchingRow : matchingRows.nextSetBit(startTarget);
            if (target > maxMatchingRow)
                return PostingList.END_OF_STREAM;
            if (walkedPostings >= maxWalkedPostings)
            {
                budgetExceeded = true;
                return PostingList.END_OF_STREAM;
            }
            if (context != null)
                context.checkpoint();
            walkedPostings++;
            int rowId = postings.advance(target);
            while (rowId != PostingList.END_OF_STREAM)
            {
                if (rowId > maxMatchingRow)
                    return PostingList.END_OF_STREAM;
                if (matchingRows.get(rowId))
                    return rowId;
                int next = rowId + 1;
                if (next > maxMatchingRow)
                    return PostingList.END_OF_STREAM;
                target = matchingRows.nextSetBit(next);
                if (target > maxMatchingRow)
                    return PostingList.END_OF_STREAM;
                if (walkedPostings >= maxWalkedPostings)
                {
                    budgetExceeded = true;
                    return PostingList.END_OF_STREAM;
                }
                if (context != null)
                    context.checkpoint();
                walkedPostings++;
                rowId = postings.advance(target);
            }
            return PostingList.END_OF_STREAM;
        }

        @Override
        public boolean isBudgetExceeded()
        {
            return budgetExceeded;
        }

        private boolean advanceToNextTerm() throws IOException
        {
            while (true)
            {
                if (blockLoaded)
                {
                    if (meta.isNumeric)
                    {
                        if (ascending ? numCursorIdx < numEndIdx : numCursorIdx >= numEndIdx)
                        {
                            int idx = numCursorIdx;
                            numCursorIdx = ascending ? numCursorIdx + 1 : numCursorIdx - 1;
                            byte[] term = new byte[meta.fixedValueLength];
                            numericCursor.decodeAt(idx, term);
                            openTermPostings(term, idx);
                            return true;
                        }
                    }
                    else if (matchingEntries != null)
                    {
                        if (matchingEntries.next())
                        {
                            openTermPostings(stringCursor.decodeAt(matchingEntries.current()), matchingEntries.current());
                            return true;
                        }
                    }
                    else if (stringCursor.nextTerm())
                    {
                        openTermPostings(stringCursor.currentTerm(), stringCursor.currentEntryIdx());
                        return true;
                    }
                    blockLoaded = false;
                }
                if (!loadNextBlock())
                    return false;
            }
        }

        private void openTermPostings(byte[] termBytes, int entryIdx) throws IOException
        {
            FileUtils.closeQuietly(currentPostings);
            currentPostings = PostingList.EMPTY;
            V10BlockCodec.ensureSectionBLoaded(termsCursor, currentBlockPos, view);
            currentTermBytes = termBytes;
            currentTerm = ByteComparable.preencoded(encodingVersion, termBytes);
            if (resumeRow > 0 && Arrays.equals(termBytes, resumeTerm))
                skipTo = resumeRow;
            currentPostings = V10SectionB.readPostingAt(view.secBBuf, view.secBOff, view.secBLen,
                                                        view.entryCount, view.flags, entryIdx,
                                                        false, false, postingsFile, positionsFile,
                                                        expectedPositionsPath, null, termsPath);
        }

        private boolean loadNextBlock() throws IOException
        {
            while (candidateOffsets != null
                   ? (ascending ? candidateIdx < candidateOffsets.length : candidateIdx >= 0)
                   : (nextBlockPos >= 0L && (ascending ? nextBlockPos <= lastBlockPos : nextBlockPos >= firstBlockPos)))
            {
                if (context != null)
                    context.checkpoint();
                long blkPos;
                if (candidateOffsets != null)
                {
                    blkPos = meta.blocksStart + candidateOffsets[candidateIdx];
                    if (ahead != null)
                        ahead.beforeRead(candidateIdx, blkPos);
                    candidateIdx = ascending ? candidateIdx + 1 : candidateIdx - 1;
                }
                else
                {
                    blkPos = nextBlockPos;
                    if (ahead != null)
                        ahead.beforeRead(0, blkPos);
                }
                currentBlockPos = blkPos;
                boolean sectionBFirst = matchingRows != null
                                        && !(blkPos == firstBlockPos && lower != null)
                                        && !(blkPos == lastBlockPos && upper != null);
                if (sectionBFirst)
                {
                    V10BlockCodec.readSectionBOnly(termsCursor, blkPos, meta.blocksEnd, view);
                    secALoaded = false;
                }
                else if (!meta.isNumeric && automaton != null)
                {
                    V10BlockCodec.readSectionAOnly(termsCursor, blkPos, meta.blocksEnd, meta.compression, view);
                    secALoaded = true;
                }
                else
                {
                    V10BlockCodec.readBlock(termsCursor, blkPos, meta.blocksEnd, meta.compression, view);
                    secALoaded = true;
                }

                if (candidateOffsets == null)
                {
                    if (ascending)
                    {
                        nextBlockPos = blkPos == lastBlockPos ? -1L : view.nextBlockStart;
                    }
                    else
                    {
                        if (blkPos == firstBlockPos)
                        {
                            nextBlockPos = -1L;
                        }
                        else
                        {
                            if (view.prevBlockDelta <= 0 || blkPos - view.prevBlockDelta < meta.blocksStart)
                                throw new CorruptIndexException("Invalid prevBlockDelta " + view.prevBlockDelta + " at " + blkPos, termsPath);
                            nextBlockPos = blkPos - view.prevBlockDelta;
                        }
                    }
                }

                int fromIdx;
                int toIdx;
                if (sectionBFirst)
                {
                    fromIdx = 0;
                    toIdx = view.entryCount;
                }
                else if (meta.isNumeric)
                {
                    fromIdx = (blkPos == firstBlockPos && lower != null)
                              ? V10NumericLeafBlock.findLowerBound(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                                                   meta.fixedValueLength, lower, 0, lowerInclusive, termsPath)
                              : 0;
                    toIdx = (blkPos == lastBlockPos && upper != null)
                            ? V10NumericLeafBlock.findUpperBound(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                                                 meta.fixedValueLength, upper, 0, upperInclusive, termsPath)
                            : view.entryCount;
                }
                else
                {
                    fromIdx = (blkPos == firstBlockPos && lower != null)
                              ? V10StringLeafBlock.findLowerBound(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                                  lower, 0, lower.length, lowerInclusive, termsPath)
                              : 0;
                    toIdx = (blkPos == lastBlockPos && upper != null)
                            ? V10StringLeafBlock.findUpperBound(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                                upper, 0, upper.length, upperInclusive, termsPath)
                            : view.entryCount;
                }

                if (fromIdx >= toIdx)
                    continue;

                if (matchingRows != null)
                {
                    if (secALoaded)
                    {
                        if (meta.isNumeric)
                            numericCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, meta.fixedValueLength, termsPath);
                        else
                            stringCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                               view.flags, fromIdx, toIdx, ascending, termsPath);
                    }
                    secBCursor.reset(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, termsPath);
                    numCursorIdx = ascending ? fromIdx : toIdx - 1;
                    numEndIdx = ascending ? toIdx : fromIdx;
                }
                else if (meta.isNumeric)
                {
                    numericCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, meta.fixedValueLength, termsPath);
                    numCursorIdx = ascending ? fromIdx : toIdx - 1;
                    numEndIdx = ascending ? toIdx : fromIdx;
                }
                else
                {
                    stringCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount,
                                       view.flags, fromIdx, toIdx, ascending, termsPath);
                    if (matchingEntries != null)
                        matchingEntries.reset(view, fromIdx, toIdx);
                }
                blockLoaded = true;
                return true;
            }
            return false;
        }

        @Override
        public void close()
        {
            if (iterClosed)
                return;
            iterClosed = true;
            if (secBCursor != null)
                secBCursor.clear();
            if (secBEntry != null)
                secBEntry.clear();
            FileUtils.closeQuietly(currentPostings, view, termsSource, ahead);
        }
    }
}
