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

import java.util.Objects;

import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;

/// On-disk partition root payload stored at each partition key path in a [TrieTableFormat] SSTable (`TYPE_PARTITION_DATA`).
///
/// Carries the exact row, tombstone, and deletion-branch metadata needed by both legacy [TrieBackedPartition] reads
/// and tombstone-independent reads without walking the partition's deletion branch.
public final class TrieTablePartitionData implements TrieBackedPartition.PartitionMarker
{
    public final int flags;
    public final int rowCountIncludingStatic;
    public final int tombstoneCount;
    public final int totalDeletionBranchMarkers;
    public final long maxDeletionOrExpiringTimestamp;

    public TrieTablePartitionData(int flags,
                                  int rowCountIncludingStatic,
                                  int tombstoneCount,
                                  int totalDeletionBranchMarkers,
                                  long maxDeletionOrExpiringTimestamp)
    {
        this.flags = flags;
        this.rowCountIncludingStatic = rowCountIncludingStatic;
        this.tombstoneCount = tombstoneCount;
        this.totalDeletionBranchMarkers = totalDeletionBranchMarkers;
        this.maxDeletionOrExpiringTimestamp = (flags & TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS) != 0
                                              ? maxDeletionOrExpiringTimestamp
                                              : Long.MIN_VALUE;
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
               && maxDeletionOrExpiringTimestamp == that.maxDeletionOrExpiringTimestamp;
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(flags, rowCountIncludingStatic, tombstoneCount, totalDeletionBranchMarkers, maxDeletionOrExpiringTimestamp);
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
