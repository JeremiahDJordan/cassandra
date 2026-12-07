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

package com.datastax.bdp.cassandra.db.tiered;

import java.io.IOException;
import java.util.function.IntFunction;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.compaction.writers.SSTableDataSink;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.RangeTombstoneBoundaryMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.format.SSTableWriter;

/**
 * Splits each partition between the writers of the tiers, putting each row, range tombstone and partition deletion in
 * the tier the storage strategy picks for it. A range tombstone boundary whose two sides are in different tiers is
 * split into a close and an open bound.
 */
public class TieredRowWriter
{
    private final TieredStorageStrategy strategy;
    private final long now;
    private final IntFunction<SSTableDataSink> sinks;
    private final boolean[] started;
    private DecoratedKey key;

    /**
     * @param sinks the writer of each tier, created when it gets its first partition
     */
    public TieredRowWriter(TieredStorageStrategy strategy, IntFunction<SSTableDataSink> sinks)
    {
        this.strategy = strategy;
        this.now = strategy.now();
        this.sinks = sinks;
        this.started = new boolean[strategy.getTiers().size()];
    }

    /**
     * @return the index entry of the partition in the last tier it was written to, or null if nothing was written
     */
    public AbstractRowIndexEntry append(UnfilteredRowIterator partition)
    {
        if (partition.isEmpty())
            return null;

        key = partition.partitionKey();
        try
        {
            DeletionTime deletion = partition.partitionLevelDeletion();
            if (!deletion.isLive() && !start(strategy.getTierForDeletion(deletion, now), deletion))
                return null;

            Row staticRow = partition.staticRow();
            if (!staticRow.isEmpty() && !add(strategy.getTierForRow(staticRow, now), staticRow))
                return null;

            while (partition.hasNext())
            {
                Unfiltered unfiltered = partition.next();
                if (unfiltered.isRow())
                {
                    if (!add(strategy.getTierForRow((Row) unfiltered, now), unfiltered))
                        return null;
                }
                else if (unfiltered instanceof RangeTombstoneBoundaryMarker)
                {
                    RangeTombstoneBoundaryMarker boundary = (RangeTombstoneBoundaryMarker) unfiltered;
                    int closeTier = strategy.getTierForDeletion(boundary.endDeletionTime(), now);
                    int openTier = strategy.getTierForDeletion(boundary.startDeletionTime(), now);
                    if (closeTier == openTier)
                    {
                        if (!add(closeTier, boundary))
                            return null;
                    }
                    else if (!add(closeTier, new RangeTombstoneBoundMarker(boundary.closeBound(false), boundary.endDeletionTime()))
                             || !add(openTier, new RangeTombstoneBoundMarker(boundary.openBound(false), boundary.startDeletionTime())))
                    {
                        return null;
                    }
                }
                else
                {
                    RangeTombstoneBoundMarker bound = (RangeTombstoneBoundMarker) unfiltered;
                    if (!add(strategy.getTierForDeletion(bound.deletionTime(), now), bound))
                        return null;
                }
            }

            AbstractRowIndexEntry indexEntry = null;
            for (int tier = 0; tier < started.length; tier++)
            {
                if (started[tier])
                {
                    indexEntry = sinks.apply(tier).endPartition();
                    started[tier] = false;
                }
            }
            return indexEntry;
        }
        catch (IOException e)
        {
            throw new FSWriteError(e);
        }
    }

    // the writers refuse a partition whose key is too long, and then refuse it in every tier
    private boolean start(int tier, DeletionTime deletion)
    {
        SSTableDataSink sink = sinks.apply(tier);
        try
        {
            started[tier] = sink.startPartition(key, deletion);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, sink instanceof SSTableWriter ? ((SSTableWriter) sink).getFilename() : "");
        }
        return started[tier];
    }

    private boolean add(int tier, Unfiltered unfiltered) throws IOException
    {
        if (!started[tier] && !start(tier, DeletionTime.LIVE))
            return false;
        sinks.apply(tier).addUnfiltered(unfiltered);
        return true;
    }
}
