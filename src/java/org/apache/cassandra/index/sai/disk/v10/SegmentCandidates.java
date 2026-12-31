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
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

import org.agrona.collections.IntArrayList;

import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.disk.v2.PrimaryKeyWithSource;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.SparseFixedBitSet;

/**
 * The keys of a filter that are in one format JA segment, with their segment row IDs in the same order.
 */
final class SegmentCandidates
{
    private static final int SMALL_CANDIDATE_KEYS_LIMIT = 4 * V10PostingsWriter.BP128_SIZE;

    final List<PrimaryKey> keys;
    final IntArrayList rows = new IntArrayList();
    private final SegmentMetadata metadata;

    private SegmentCandidates(SegmentMetadata metadata, int expectedKeys)
    {
        this.metadata = metadata;
        this.keys = new ArrayList<>(expectedKeys);
    }

    /**
     * @param isWalkCheaper whether walking the index is cheaper than reading the cells of that many keys, or null
     *                      to always look for the rows
     * @return null if a small list of keys is better read without looking for the rows
     */
    @Nullable
    static SegmentCandidates of(List<PrimaryKey> keys,
                                PrimaryKeyMap.Factory primaryKeyMapFactory,
                                SegmentMetadata metadata,
                                QueryContext context,
                                @Nullable IntPredicate isWalkCheaper) throws IOException
    {
        Object rowIdSpace = primaryKeyMapFactory.rowIdSpace();
        int ownSegmentCount = 0;
        int foreignSourceCount = 0;
        int nonSourceCount = 0;
        if (rowIdSpace == null)
        {
            nonSourceCount = keys.size();
        }
        else
        {
            for (int i = 0; i < keys.size(); i++)
            {
                context.checkpointPeriodically(i);
                PrimaryKey key = keys.get(i);
                if (!(key instanceof PrimaryKeyWithSource))
                    nonSourceCount++;
                else if (!((PrimaryKeyWithSource) key).hasRowIdsOf(rowIdSpace))
                    foreignSourceCount++;
                else if (isInSegment(((PrimaryKeyWithSource) key).getSourceRowId(), metadata))
                    ownSegmentCount++;
            }
        }

        boolean hasAllRows = foreignSourceCount == 0 && nonSourceCount == 0;
        SegmentCandidates candidates = new SegmentCandidates(metadata, hasAllRows ? ownSegmentCount : keys.size());
        if (hasAllRows && ownSegmentCount == 0)
            return candidates;

        // Keys from other SSTables are excluded from this small-list pre-check, bounding cross-SSTable partial updates to at most SMALL_CANDIDATE_KEYS_LIMIT cell reads.
        if (isWalkCheaper != null && rowIdSpace != null && keys.size() <= SMALL_CANDIDATE_KEYS_LIMIT && !isWalkCheaper.test(ownSegmentCount + nonSourceCount))
            return null;

        if (hasAllRows)
        {
            for (int i = 0; i < keys.size(); i++)
            {
                context.checkpointPeriodically(i);
                PrimaryKey key = keys.get(i);
                candidates.addIfInSegment(key, ((PrimaryKeyWithSource) key).getSourceRowId());
            }
        }
        else
        {
            try (PrimaryKeyMap primaryKeyMap = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap())
            {
                for (int i = 0; i < keys.size(); i++)
                {
                    context.checkpoint();
                    PrimaryKey key = keys.get(i);
                    candidates.addIfInSegment(key, primaryKeyMap.exactRowIdOrInvertedCeiling(key));
                }
            }
        }
        return candidates;
    }

    private static boolean isInSegment(long row, SegmentMetadata metadata)
    {
        return row >= metadata.minSSTableRowId && row <= metadata.maxSSTableRowId;
    }

    private void addIfInSegment(PrimaryKey key, long row)
    {
        if (!isInSegment(row, metadata))
            return;
        rows.addInt(metadata.toSegmentRowId(row));
        keys.add(key);
    }

    BitSet toBitSet()
    {
        BitSet bits = new SparseFixedBitSet(1 + metadata.toSegmentRowId(metadata.maxSSTableRowId));
        for (int i = 0; i < rows.size(); i++)
            bits.set(rows.getInt(i));
        return bits;
    }
}
