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
import java.util.ArrayList;
import java.util.List;

import org.agrona.collections.IntArrayList;

import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.Plan;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithByteComparable;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RowIdWithByteComparable;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.lucene.util.BitSet;

/**
 * Streams filtered format JA ordered postings for one segment and falls back to reading
 * the remaining candidate cells if the dictionary walk exceeds its posting budget.
 */
final class V10FilteredOrderIterator extends AbstractIterator<PrimaryKeyWithSortKey>
{
    @FunctionalInterface
    interface FallbackOpener
    {
        CloseableIterator<PrimaryKeyWithSortKey> open(List<PrimaryKey> remainingKeys) throws IOException;
    }

    private final IndexContext indexContext;
    private final SSTableId<?> sstableId;
    private final long segmentRowIdOffset;
    private final QueryContext context;
    private final Orderer orderer;
    private final List<PrimaryKey> keysOfSegment;
    private final IntArrayList rowsOfSegment;
    private final BitSet remainingRows;
    private final FallbackOpener fallbackOpener;

    private PrimaryKeyMap primaryKeyMap;
    private V10DictionaryReader.OrderedPostings walkIterator;
    private CloseableIterator<PrimaryKeyWithSortKey> fallbackIterator;
    private PrimaryKeyWithSortKey lastEmitted;
    private int remainingCount;

    private V10FilteredOrderIterator(IndexContext indexContext,
                                     long segmentRowIdOffset,
                                     QueryContext context,
                                     Orderer orderer,
                                     SegmentCandidates candidates,
                                     BitSet remainingRows,
                                     PrimaryKeyMap primaryKeyMap,
                                     V10DictionaryReader.OrderedPostings walkIterator,
                                     FallbackOpener fallbackOpener)
    {
        this.indexContext = indexContext;
        this.sstableId = primaryKeyMap.getSSTableId();
        this.segmentRowIdOffset = segmentRowIdOffset;
        this.context = context;
        this.orderer = orderer;
        this.keysOfSegment = candidates.keys;
        this.rowsOfSegment = candidates.rows;
        this.remainingRows = remainingRows;
        this.remainingCount = remainingRows.cardinality();
        this.primaryKeyMap = primaryKeyMap;
        this.walkIterator = walkIterator;
        this.fallbackOpener = fallbackOpener;
    }

    static V10FilteredOrderIterator open(IndexContext indexContext,
                                         SegmentMetadata metadata,
                                         PrimaryKeyMap.Factory primaryKeyMapFactory,
                                         V10DictionaryReader reader,
                                         QueryContext context,
                                         Orderer orderer,
                                         int resumeRow,
                                         SegmentCandidates candidates,
                                         FallbackOpener fallbackOpener) throws IOException
    {
        BitSet rows = candidates.toBitSet();
        long maxWalked = maxWalkedPostings(candidates.keys.size());
        V10DictionaryReader.OrderedPostings walkIterator = null;
        PrimaryKeyMap pkm = null;
        try
        {
            walkIterator = reader.orderedPostings(null, true, null, true, null, orderer.isAscending(),
                                                  context, orderer.resumeTerm, resumeRow, rows, maxWalked);
            pkm = primaryKeyMapFactory.newPerSSTablePrimaryKeyMapForRanking(context, metadata.minKey, metadata.maxKey);
            return new V10FilteredOrderIterator(indexContext,
                                                metadata.segmentRowIdOffset,
                                                context,
                                                orderer,
                                                candidates,
                                                rows,
                                                pkm,
                                                walkIterator,
                                                fallbackOpener);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(walkIterator);
            FileUtils.closeQuietly(pkm);
            throw t;
        }
    }

    /**
     * Maximum dictionary postings to walk before falling back to reading the candidate cells directly.
     * {@code SAI_OPEN_COST} is omitted because the walk is already open when this budget is checked.
     */
    private static long maxWalkedPostings(int candidateRows)
    {
        double readCost = Plan.CostCoefficients.orderedReadCost(candidateRows);
        double keyCost = candidateRows * Plan.CostCoefficients.ORDERED_SORT_KEY_COST;
        double budget = (readCost - keyCost) / Plan.CostCoefficients.ORDERED_POSTING_COST;
        return Math.max(1L, (long) Math.ceil(budget));
    }

    @Override
    protected PrimaryKeyWithSortKey computeNext()
    {
        try
        {
            if (fallbackIterator == null)
            {
                if (remainingCount == 0)
                {
                    closeWalkIterator();
                    return endOfData();
                }
                if (walkIterator != null && walkIterator.hasNext())
                {
                    RowIdWithByteComparable next = walkIterator.next();
                    int rowId = next.getSegmentRowId();
                    if (remainingRows.get(rowId))
                    {
                        remainingRows.clear(rowId);
                        remainingCount--;
                    }
                    PrimaryKeyWithSortKey key = next.buildPrimaryKeyWithSortKey(indexContext, sstableId, primaryKeyMap, segmentRowIdOffset);
                    lastEmitted = key;
                    if (remainingCount == 0)
                        closeWalkIterator();
                    return key;
                }

                boolean budgetExceeded = walkIterator != null && walkIterator.isBudgetExceeded();
                closeWalkIterator();
                if (!budgetExceeded)
                    return endOfData();

                List<PrimaryKey> remainingKeys = collectRemainingKeys();
                if (remainingKeys.isEmpty())
                    return endOfData();
                if (Tracing.isTracing())
                    Tracing.trace("Filtered format JA ordered walk on {} exceeded posting budget, falling back to cell reads for {} remaining keys",
                                  indexContext.getIndexName(), remainingKeys.size());
                fallbackIterator = fallbackOpener.open(remainingKeys);
            }

            int skipped = 0;
            while (fallbackIterator.hasNext())
            {
                PrimaryKeyWithSortKey next = fallbackIterator.next();
                if (shouldEmitFallback(next))
                    return next;
                context.checkpointPeriodically(++skipped);
            }
            return endOfData();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private List<PrimaryKey> collectRemainingKeys()
    {
        List<PrimaryKey> remainingKeys = new ArrayList<>();
        for (int i = 0; i < keysOfSegment.size(); i++)
        {
            context.checkpointPeriodically(i);
            if (remainingRows.get(rowsOfSegment.getInt(i)))
                remainingKeys.add(keysOfSegment.get(i));
        }
        return remainingKeys;
    }

    private boolean shouldEmitFallback(PrimaryKeyWithSortKey candidate)
    {
        if (orderer.resumeTerm != null && !orderer.isAfterCursor(candidate))
            return false;
        if (lastEmitted == null)
            return true;
        int termCmp = orderer.compareTerms(((PrimaryKeyWithByteComparable) candidate).term(),
                                           ((PrimaryKeyWithByteComparable) lastEmitted).term());
        int dirCmp = orderer.isAscending() ? termCmp : -termCmp;
        if (dirCmp != 0)
            return dirCmp > 0;
        return candidate.primaryKey().compareTo(lastEmitted.primaryKey()) > 0;
    }

    private void closeWalkIterator()
    {
        FileUtils.closeQuietly(walkIterator);
        walkIterator = null;
    }

    @Override
    public void close()
    {
        closeWalkIterator();
        FileUtils.closeQuietly(fallbackIterator);
        fallbackIterator = null;
        FileUtils.closeQuietly(primaryKeyMap);
        primaryKeyMap = null;
    }
}
