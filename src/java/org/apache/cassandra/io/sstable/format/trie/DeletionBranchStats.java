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

import javax.annotation.Nullable;

import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.TriePathReconstructor;

/// Collects what [TrieTablePartitionData] has about the deletion branch of a partition from the markers in it.
final class DeletionBranchStats
{
    int boundaryCount;
    /// The number of deletions of the partition, ranges and rows.
    int tombstoneCount;
    int flags;
    long maxTimestamp = Long.MIN_VALUE;
    boolean hasRangeTombstone;

    /// Adds the marker at `path`.
    void add(TrieTombstoneMarker marker, TriePathReconstructor path, boolean onReturnPath)
    {
        flags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH;
        if (marker.isBoundary())
            ++boundaryCount;
        if (!onReturnPath && startsDeletionOfRowOrMore(marker, path.keyPos == 0))
            ++tombstoneCount;
        if (TrieBackedPartition.isStaticClusteringPath(path.keyBytes, 0, path.keyPos)
            || isOfPartition(marker.leftDeletion())
            || isOfPartition(marker.rightDeletion()))
            flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
        hasRangeTombstone |= isOfRange(marker);
        addTimestamp(marker.leftDeletion());
        addTimestamp(marker.rightDeletion());
        addTimestamp(marker.pointDeletion());
    }

    private void addTimestamp(@Nullable TrieTombstoneMarker.Covering deletion)
    {
        if (deletion == null)
            return;
        maxTimestamp = Math.max(maxTimestamp, deletion.markedForDeleteAt());
        flags |= TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
    }

    private static boolean isOfPartition(@Nullable TrieTombstoneMarker.Covering deletion)
    {
        return deletion != null && deletion.deletionKind() == TrieTombstoneMarker.Kind.PARTITION;
    }

    /// Whether the marker is of a range tombstone.
    static boolean isOfRange(TrieTombstoneMarker marker)
    {
        return isOfRange(marker.leftDeletion())
               || isOfRange(marker.rightDeletion())
               || isOfRange(marker.pointDeletion());
    }

    private static boolean isOfRange(@Nullable TrieTombstoneMarker.Covering deletion)
    {
        return deletion != null && deletion.deletionKind() == TrieTombstoneMarker.Kind.RANGE;
    }

    private static boolean startsDeletionOfRowOrMore(TrieTombstoneMarker marker, boolean isRoot)
    {
        TrieTombstoneMarker.Covering point = marker.pointDeletion();
        if (point != null && point.deletionKind() == TrieTombstoneMarker.Kind.ROW)
            return true;
        TrieTombstoneMarker.Covering right = marker.rightDeletion();
        if (right == null || right.equals(marker.leftDeletion()))
            return false;
        switch (right.deletionKind())
        {
            case PARTITION:
                // after a range the partition deletion goes on
                return isRoot;
            case RANGE:
            case ROW:
                return true;
            default:
                return false;
        }
    }
}
