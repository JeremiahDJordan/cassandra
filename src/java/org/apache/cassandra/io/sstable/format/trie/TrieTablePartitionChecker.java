/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOException;
import javax.annotation.Nullable;

import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.partitions.PartitionTrieChecker;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;

/// Checks the content of a partition of a [TrieTableFormat] sstable, and what the partition data at its root and the statistics of
/// the sstable say of it.
///
/// The numbers of tombstones and of deletion markers are not compared. They are estimates that each way of writing makes in its
/// own way, and no result of a read relies on them. What the deletion branch deletes of the live content is not checked either.
final class TrieTablePartitionChecker extends PartitionTrieChecker
{
    @Nullable
    private final StatsMetadata stats;
    private final LiveSummary.Collector content = new LiveSummary.Collector();
    private TrieTablePartitionData partitionData;
    @Nullable
    private TrieTombstoneMarker.Covering partitionDeletion;

    private long minTimestamp = Long.MAX_VALUE;
    private long maxTimestamp = Long.MIN_VALUE;
    private long minLocalDeletionTime = Long.MAX_VALUE;
    private long maxLocalDeletionTime = Long.MIN_VALUE;
    private boolean hasDeletionOrExpiring;
    private long maxDeletionOrExpiringTimestamp = Long.MIN_VALUE;
    private boolean hasPartitionOrStaticDeletion;
    private boolean hasColumnDeletions;

    /// @param stats the statistics of the sstable, to check all that they and the partition data say and that a writer has written
    ///              the partition. Null to only check that the partition can be read, for a scrub, which writes all of that anew.
    TrieTablePartitionChecker(ClusteringComparator comparator,
                              RegularAndStaticColumns columns,
                              TrieTableFooter footer,
                              @Nullable StatsMetadata stats) throws IOException
    {
        super(comparator, columns.statics, footer.staticIndexes, columns.regulars, footer.regularIndexes, true, stats != null);
        this.stats = stats;
        content.start();
    }

    @Override
    public void content(Object item, byte[] key, int keyLength, int sharedLength) throws IOException
    {
        super.content(item, key, keyLength, sharedLength);
        if (keyLength > 0)
            addContent(item, key, keyLength);
        else if (item instanceof TrieTablePartitionData)
            partitionData = (TrieTablePartitionData) item;
        else
            throw new IOException("TrieTable partition without partition data at its root");
    }

    private void addContent(Object item, byte[] key, int keyLength)
    {
        content.addWritten(key, keyLength, item);
        boolean isStatic = TrieBackedPartition.isStaticClusteringPath(key, 0, keyLength);
        if (item instanceof LivenessInfo)
        {
            LivenessInfo liveness = (LivenessInfo) item;
            if (!liveness.isEmpty())
                addTimes(liveness, isStatic);
        }
        else if (item instanceof CellData)
        {
            CellData<?, ?> cell = (CellData<?, ?>) item;
            addTimes(cell.timestamp(), cell.localDeletionTime(), cell.isTombstone() || cell.isExpiring(), isStatic);
        }
        else if (item instanceof PackedCells)
        {
            addPackedCells((PackedCells) item, isStatic);
        }
    }

    private void addPackedCells(PackedCells cells, boolean isStatic)
    {
        DeletionTime deletion = cells.deletion();
        if (!deletion.isLive())
        {
            hasColumnDeletions = true;
            addTimes(deletion.markedForDeleteAt(), deletion.localDeletionTime(), true, isStatic);
        }
        LivenessInfo times = cells.onlyRowTimes();
        if (times != null)
        {
            if (cells.count() > 0)
                addTimes(times, isStatic);
            return;
        }
        for (PackedCells.Reader cell = cells.reader(); cell.next(); )
            addTimes(cell.timestamp, cell.localDeletionTime, cell.isTombstone || cell.ttl != CellData.NO_TTL, isStatic);
    }

    private void addTimes(LivenessInfo times, boolean isStatic)
    {
        addTimes(times.timestamp(), times.localExpirationTime(), times.isExpiring(), isStatic);
    }

    private void addTimes(long timestamp, long localDeletionTime, boolean isDeletedOrExpiring, boolean isPartitionOrStatic)
    {
        minTimestamp = Math.min(minTimestamp, timestamp);
        maxTimestamp = Math.max(maxTimestamp, timestamp);
        minLocalDeletionTime = Math.min(minLocalDeletionTime, localDeletionTime);
        maxLocalDeletionTime = Math.max(maxLocalDeletionTime, localDeletionTime);
        if (!isDeletedOrExpiring)
            return;
        hasDeletionOrExpiring = true;
        maxDeletionOrExpiringTimestamp = Math.max(maxDeletionOrExpiringTimestamp, timestamp);
        hasPartitionOrStaticDeletion |= isPartitionOrStatic;
    }

    @Override
    public void deletionBranch(byte[] key, int keyLength) throws IOException
    {
        super.deletionBranch(key, keyLength);
        if (partitionData == null || !partitionData.hasDeletionBranch())
            throw new IOException("TrieTable partition with deletions that its partition data does not have");
        content.addDeletions();
    }

    @Override
    public void deletion(TrieTombstoneMarker marker, byte[] key, int keyLength, int sharedLength, boolean onReturnPath) throws IOException
    {
        boolean isLeftInRow = isInRowOfDeletions();
        super.deletion(marker, key, keyLength, sharedLength, onReturnPath);
        if (keyLength == 0 && !onReturnPath)
            partitionDeletion = marker.rightDeletion();
        boolean isStatic = TrieBackedPartition.isStaticClusteringPath(key, 0, keyLength);
        addDeletion(marker.leftDeletion(), isLeftInRow, isStatic, keyLength);
        addDeletion(marker.rightDeletion(), isInRowOfDeletions(), isStatic, keyLength);
        TrieTombstoneMarker.Covering cellDeletion = marker.pointDeletion();
        if (cellDeletion == null)
            return;
        if (cellDeletion.deletionKind() != TrieTombstoneMarker.Kind.CELL)
            throw new IOException("Point deletion of kind " + cellDeletion.deletionKind() + " in a TrieTable partition");
        addTimes(cellDeletion.markedForDeleteAt(), cellDeletion.localDeletionTime(), true, isStatic);
    }

    /// Adds a deletion on one side of a marker, and checks that it is of a kind that can be in force there.
    private void addDeletion(@Nullable TrieTombstoneMarker.Covering deletion, boolean isInRow, boolean isStatic, int keyLength) throws IOException
    {
        if (deletion == null)
            return;
        TrieTombstoneMarker.Kind kind = deletion.deletionKind();
        addTimes(deletion.markedForDeleteAt(), deletion.localDeletionTime(), true, isStatic || kind == TrieTombstoneMarker.Kind.PARTITION);
        TrieTombstoneMarker.Kind narrowest = isInRow ? TrieTombstoneMarker.Kind.COLUMN
                                                     : keyLength > 0 ? TrieTombstoneMarker.Kind.RANGE
                                                                     : TrieTombstoneMarker.Kind.PARTITION;
        if (kind.compareTo(narrowest) > 0)
            throw new IOException("Deletion " + deletion + (isInRow ? " in" : " outside") + " a row of a TrieTable partition");
        if (kind == TrieTombstoneMarker.Kind.PARTITION && !deletion.equals(partitionDeletion))
            throw new IOException("Deletion " + deletion + " in a TrieTable partition with the partition deletion " + partitionDeletion);
    }

    @Override
    public void checkComplete() throws IOException
    {
        super.checkComplete();
        // Reads only look for the deletions of columns that are with their cells if there are any.
        if (hasColumnDeletions != partitionData.hasColumnDeletions())
            throw new IOException("TrieTable partition " + (hasColumnDeletions ? "with" : "without") + " deletions of columns with the partition data " + partitionData);
        if (stats == null)
            return;
        checkPartitionData();
        checkStats();
    }

    private void checkPartitionData() throws IOException
    {
        LiveSummary summary = content.finish(partitionData.encodingStats);
        if (content.rowCountIncludingStatic() != partitionData.rowCountIncludingStatic)
            throw new IOException("TrieTable partition of " + content.rowCountIncludingStatic() + " rows with the partition data " + partitionData);
        if (partitionData.liveSummary != null && !partitionData.liveSummary.equals(summary))
            throw new IOException("TrieTable partition with " + partitionData.liveSummary + ", but its content has " + summary);
        // Reads return a partition as it is if it has nothing that is deleted or expires, and drop its deletions if the maximum is
        // below another deletion. One that is too high is safe, and that of a memtable can be.
        if (hasDeletionOrExpiring
            && (!partitionData.hasMaxDeletionOrExpiringTimestamp() || partitionData.maxDeletionOrExpiringTimestamp < maxDeletionOrExpiringTimestamp))
            throw new IOException("TrieTable partition with a deletion or expiring data at " + maxDeletionOrExpiringTimestamp + ", after the maximum of the partition data " + partitionData);
        // Summaries of deletions leave out that there is one for the static row.
        if (hasPartitionOrStaticDeletion && !partitionData.hasPartitionOrStaticDeletion())
            throw new IOException("TrieTable partition with a deletion of the partition or in the static row that is not in the partition data " + partitionData);
    }

    /// Reads and compactions leave out sstables by these, for which they only have to be bounds.
    private void checkStats() throws IOException
    {
        if (partitionDeletion != null && !stats.hasPartitionLevelDeletions)
            throw new IOException("TrieTable partition with a deletion in an sstable without any according to its statistics");
        // There are no times in a partition that only has empty rows.
        if (minTimestamp > maxTimestamp)
            return;
        checkRange("Timestamps", minTimestamp, maxTimestamp, stats.minTimestamp, stats.maxTimestamp);
        checkRange("Local deletion times", minLocalDeletionTime, maxLocalDeletionTime, stats.minLocalDeletionTime, stats.maxLocalDeletionTime);
    }

    private static void checkRange(String what, long min, long max, long statsMin, long statsMax) throws IOException
    {
        if (min < statsMin || max > statsMax)
            throw new IOException(what + " of a TrieTable partition from " + min + " to " + max + ", outside of those of the statistics from " + statsMin + " to " + statsMax);
    }
}
