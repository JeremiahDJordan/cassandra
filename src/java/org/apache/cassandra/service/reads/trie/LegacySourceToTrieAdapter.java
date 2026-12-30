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

package org.apache.cassandra.service.reads.trie;

import javax.annotation.Nullable;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.schema.TableMetadata;

/// Compatibility adapter that converts a single partition's [UnfilteredRowIterator] (from a legacy BTI/Big SSTable
/// or non-trie memtable) into a bounded [DeletionAwareTrie] while computing exact deletion metadata for the trie
/// read path. Always consumes the iterator in forward order so [TrieBackedPartition.ContentBuilder] builds a valid
/// deletion-aware trie regardless of query direction.
public final class LegacySourceToTrieAdapter
{
    private LegacySourceToTrieAdapter()
    {
    }

    public static final class ConvertedPartition
    {
        public final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
        public final boolean hasDeletionOrExpiring;
        public final long maxDeletionOrExpiringTs;
        public final int estimatedDeletionBranchMarkers;
        public final int deletionFlags;

        ConvertedPartition(DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                           boolean hasDeletionOrExpiring,
                           long maxDeletionOrExpiringTs,
                           int estimatedDeletionBranchMarkers,
                           int deletionFlags)
        {
            this.trie = trie;
            this.hasDeletionOrExpiring = hasDeletionOrExpiring;
            this.maxDeletionOrExpiringTs = maxDeletionOrExpiringTs;
            this.estimatedDeletionBranchMarkers = estimatedDeletionBranchMarkers;
            this.deletionFlags = deletionFlags;
        }
    }

    /// Converts a forward-ordered [UnfilteredRowIterator] into a [ConvertedPartition]. Closes `iterator`.
    @Nullable
    public static ConvertedPartition convertSinglePartition(@Nullable UnfilteredRowIterator iterator,
                                                            TableMetadata targetMetadata)
    {
        if (iterator == null)
            return null;

        try (UnfilteredRowIterator it = iterator)
        {
            assert !it.isReverseOrder() : "LegacySourceToTrieAdapter requires a forward-ordered iterator";

            boolean hasDel = false;
            long maxDelTs = Long.MIN_VALUE;
            int delMarkers = 0;
            int flags = 0;

            DeletionTime pDel = it.partitionLevelDeletion();
            if (!pDel.isLive())
            {
                hasDel = true;
                maxDelTs = pDel.markedForDeleteAt();
                delMarkers += 2;
                flags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH
                         | TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS
                         | TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
            }

            TrieBackedPartition.ContentBuilder builder =
                new TrieBackedPartition.ContentBuilder(targetMetadata, pDel, false, false);

            Row staticRow = it.staticRow();
            boolean hasAnyContent = !pDel.isLive();
            if (staticRow != null && !staticRow.isEmpty())
            {
                hasAnyContent = true;
                long[] track = new long[]{ hasDel ? 1L : 0L, maxDelTs, delMarkers, flags };
                inspectRowDeletions(staticRow, true, track);
                hasDel = track[0] != 0L;
                maxDelTs = track[1];
                delMarkers = (int) Math.min(Integer.MAX_VALUE, track[2]);
                flags = (int) track[3];
                builder.addStatic(staticRow);
            }

            while (it.hasNext())
            {
                Unfiltered u = it.next();
                hasAnyContent = true;
                if (u.isRow())
                {
                    Row row = (Row) u;
                    long[] track = new long[]{ hasDel ? 1L : 0L, maxDelTs, delMarkers, flags };
                    inspectRowDeletions(row, false, track);
                    hasDel = track[0] != 0L;
                    maxDelTs = track[1];
                    delMarkers = (int) Math.min(Integer.MAX_VALUE, track[2]);
                    flags = (int) track[3];
                }
                else
                {
                    RangeTombstoneMarker rtm = (RangeTombstoneMarker) u;
                    if (rtm.isOpen(false))
                    {
                        DeletionTime dt = rtm.openDeletionTime(false);
                        if (!dt.isLive())
                        {
                            if (!hasDel || dt.markedForDeleteAt() > maxDelTs)
                                maxDelTs = dt.markedForDeleteAt();
                            hasDel = true;
                            delMarkers += 2;
                            flags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH
                                     | TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
                        }
                    }
                }
                builder.addUnfiltered(u);
            }

            if (!hasAnyContent)
                return null;

            builder.complete();
            return new ConvertedPartition(builder.trie(), hasDel, maxDelTs, delMarkers, flags);
        }
    }

    private static void inspectRowDeletions(Row row, boolean isStatic, long[] track)
    {
        if (!row.deletion().isLive())
        {
            long ts = row.deletion().time().markedForDeleteAt();
            recordDel(track, ts, TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH
                                 | (isStatic ? TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION : 0));
            track[2] += 2;
        }
        LivenessInfo liveness = row.primaryKeyLivenessInfo();
        if (!liveness.isEmpty() && liveness.isExpiring())
        {
            recordDel(track, liveness.timestamp(), TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING
                                                   | (isStatic ? TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION : 0));
        }
        for (ColumnData cd : row)
        {
            if (cd.column().isSimple())
            {
                Cell<?> cell = (Cell<?>) cd;
                if (cell.isTombstone() || cell.isExpiring())
                {
                    recordDel(track, cell.timestamp(), TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING
                                                       | (isStatic ? TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION : 0));
                }
            }
            else
            {
                ComplexColumnData ccd = (ComplexColumnData) cd;
                if (!ccd.complexDeletion().isLive())
                {
                    recordDel(track, ccd.complexDeletion().markedForDeleteAt(),
                              TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH
                              | (isStatic ? TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION : 0));
                    track[2] += 2;
                }
                for (Cell<?> cell : ccd)
                {
                    if (cell.isTombstone() || cell.isExpiring())
                    {
                        recordDel(track, cell.timestamp(), TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING
                                                           | (isStatic ? TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION : 0));
                    }
                }
            }
        }
    }

    private static void recordDel(long[] track, long ts, int extraFlags)
    {
        if (track[0] == 0L || ts > track[1])
            track[1] = ts;
        track[0] = 1L;
        track[3] |= extraFlags | TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
    }
}
