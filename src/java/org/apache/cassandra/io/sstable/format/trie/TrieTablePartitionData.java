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

package org.apache.cassandra.io.sstable.format.trie;

import java.nio.ByteBuffer;
import java.util.Objects;
import javax.annotation.Nullable;

import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.EncodingStats;

/// What the root of a partition in a [TrieTableFormat] SSTable has in its payload, see [TrieTableSerDe].
///
/// The numbers of rows, tombstones and deletion markers are exact, so reads don't have to walk the deletion branch of the
/// partition for them.
public final class TrieTablePartitionData implements TrieBackedPartition.PartitionMarker
{
    /// Set besides the flags of [TrieMemtable.PartitionData] if complex columns have deletions at their nodes, and not in the
    /// deletion branch.
    public static final int PARTITION_FLAG_HAS_COLUMN_DELETIONS = 1 << 7;

    /// The partition key, if this was read from an sstable.
    @Nullable
    public final ByteBuffer key;
    public final int flags;
    public final int rowCountIncludingStatic;
    public final int tombstoneCount;
    public final int totalDeletionBranchMarkers;
    public final long maxDeletionOrExpiringTimestamp;
    /// Set if the partition has no deletions and no tombstone cells, see [LiveSummary].
    @Nullable
    public final LiveSummary liveSummary;
    /// What the live content of the partition is encoded against, if this was read from an sstable.
    @Nullable
    public final EncodingStats encodingStats;

    public TrieTablePartitionData(int flags,
                                  int rowCountIncludingStatic,
                                  int tombstoneCount,
                                  int totalDeletionBranchMarkers,
                                  long maxDeletionOrExpiringTimestamp)
    {
        this(null, flags, rowCountIncludingStatic, tombstoneCount, totalDeletionBranchMarkers, maxDeletionOrExpiringTimestamp, null, null);
    }

    TrieTablePartitionData(@Nullable ByteBuffer key,
                           int flags,
                           int rowCountIncludingStatic,
                           int tombstoneCount,
                           int totalDeletionBranchMarkers,
                           long maxDeletionOrExpiringTimestamp,
                           @Nullable LiveSummary liveSummary,
                           @Nullable EncodingStats encodingStats)
    {
        this.key = key;
        this.flags = flags;
        this.rowCountIncludingStatic = rowCountIncludingStatic;
        this.tombstoneCount = tombstoneCount;
        this.totalDeletionBranchMarkers = totalDeletionBranchMarkers;
        this.maxDeletionOrExpiringTimestamp = (flags & TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS) != 0
                                              ? maxDeletionOrExpiringTimestamp
                                              : Long.MIN_VALUE;
        this.liveSummary = liveSummary;
        this.encodingStats = encodingStats;
    }

    TrieTablePartitionData withLiveSummary(@Nullable LiveSummary summary)
    {
        return new TrieTablePartitionData(key,
                                          flags,
                                          summary != null ? summary.rowCountIncludingStatic() : rowCountIncludingStatic,
                                          tombstoneCount,
                                          totalDeletionBranchMarkers,
                                          maxDeletionOrExpiringTimestamp,
                                          summary,
                                          encodingStats);
    }

    /// This with what the writer of the content has found.
    ///
    /// @param hasColumnDeletions whether complex columns have deletions at their nodes
    /// @param hasDeletionBranch  whether the partition has a deletion branch
    /// @param addedMarkers       the number of markers of deletions that this has not counted
    TrieTablePartitionData withContent(int rowCountIncludingStatic, boolean hasColumnDeletions, boolean hasDeletionBranch, int addedMarkers)
    {
        int contentFlags = flags & ~(PARTITION_FLAG_HAS_COLUMN_DELETIONS | TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH);
        if (hasColumnDeletions)
            contentFlags |= PARTITION_FLAG_HAS_COLUMN_DELETIONS;
        if (hasDeletionBranch)
            contentFlags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH;
        return new TrieTablePartitionData(key,
                                          contentFlags,
                                          rowCountIncludingStatic,
                                          tombstoneCount,
                                          totalDeletionBranchMarkers + addedMarkers,
                                          maxDeletionOrExpiringTimestamp,
                                          liveSummary,
                                          encodingStats);
    }

    public static TrieTablePartitionData fromMemtable(TrieMemtable.PartitionData pd)
    {
        int flags = pd.deletionFlags();
        long maxTs = (flags & TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS) != 0
                     ? pd.maxDeletionOrExpiringTimestamp()
                     : Long.MIN_VALUE;
        return new TrieTablePartitionData(flags,
                                          pd.rowCountIncludingStatic(),
                                          pd.tombstoneCount(),
                                          pd.totalDeletionBranchMarkers(),
                                          maxTs);
    }

    /// The partition data of the root content of a partition trie, as written to a [TrieTableFormat] sstable.
    public static TrieTablePartitionData of(Object rootContent)
    {
        if (rootContent instanceof TrieTablePartitionData)
            return (TrieTablePartitionData) rootContent;
        if (rootContent instanceof TrieMemtable.PartitionData)
            return fromMemtable((TrieMemtable.PartitionData) rootContent);
        return new TrieTablePartitionData(0, 0, 0, 0, Long.MIN_VALUE);
    }

    public boolean hasDeletionBranch()
    {
        return (flags & TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH) != 0;
    }

    @Override
    public boolean hasColumnDeletions()
    {
        return (flags & PARTITION_FLAG_HAS_COLUMN_DELETIONS) != 0;
    }

    public boolean hasCellOrExpiring()
    {
        return (flags & TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING) != 0;
    }

    public boolean hasMaxDeletionOrExpiringTimestamp()
    {
        return (flags & TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS) != 0;
    }

    public boolean hasPartitionOrStaticDeletion()
    {
        return (flags & TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION) != 0;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;
        if (!(o instanceof TrieTablePartitionData))
            return false;
        TrieTablePartitionData that = (TrieTablePartitionData) o;
        return flags == that.flags
               && rowCountIncludingStatic == that.rowCountIncludingStatic
               && tombstoneCount == that.tombstoneCount
               && totalDeletionBranchMarkers == that.totalDeletionBranchMarkers
               && maxDeletionOrExpiringTimestamp == that.maxDeletionOrExpiringTimestamp
               && Objects.equals(liveSummary, that.liveSummary);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(flags, rowCountIncludingStatic, tombstoneCount, totalDeletionBranchMarkers, maxDeletionOrExpiringTimestamp, liveSummary);
    }

    @Override
    public String toString()
    {
        return String.format("TrieTablePartitionData{flags=0x%x, rows=%d, tombstones=%d, delMarkers=%d, maxDelTs=%s}",
                             flags,
                             rowCountIncludingStatic,
                             tombstoneCount,
                             totalDeletionBranchMarkers,
                             hasMaxDeletionOrExpiringTimestamp() ? Long.toString(maxDeletionOrExpiringTimestamp) : "none");
    }
}
