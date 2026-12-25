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

import java.util.Arrays;
import java.util.Objects;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.TrieBackedRow;

/// What a read needs to know about the live trie of a partition to return it whole without walking it. A partition has
/// one if it has no deletions and no tombstone cells, and all its rows have live content until something expires.
public final class LiveSummary
{
    /// The number of rows, without the static one.
    public final int rowCount;
    public final boolean hasStaticRow;
    public final long cellCount;
    /// The number of columns set in each row, over all rows. A complex column with cells counts as one.
    public final long columnCount;
    /// The size of the rows as reads account for it: the paths of the clusterings and cells, and the data. The path of an
    /// element of a complex column counts as it is written, which is serialized in packed cells.
    public final long dataSize;
    public final long staticDataSize;
    public final long maxTimestamp;
    /// When the first cell or row expires, or [CellData#NO_DELETION_TIME] if none does.
    public final long minLocalExpirationTime;

    LiveSummary(int rowCount,
                boolean hasStaticRow,
                long cellCount,
                long columnCount,
                long dataSize,
                long staticDataSize,
                long maxTimestamp,
                long minLocalExpirationTime)
    {
        this.rowCount = rowCount;
        this.hasStaticRow = hasStaticRow;
        this.cellCount = cellCount;
        this.columnCount = columnCount;
        this.dataSize = dataSize;
        this.staticDataSize = staticDataSize;
        this.maxTimestamp = maxTimestamp;
        this.minLocalExpirationTime = minLocalExpirationTime;
    }

    int rowCountIncludingStatic()
    {
        return hasStaticRow ? rowCount + 1 : rowCount;
    }

    public boolean hasExpiring()
    {
        return minLocalExpirationTime != CellData.NO_DELETION_TIME;
    }

    public boolean isAllLiveAt(long nowInSec)
    {
        return nowInSec < minLocalExpirationTime;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;
        if (!(o instanceof LiveSummary))
            return false;
        LiveSummary that = (LiveSummary) o;
        return rowCount == that.rowCount
               && hasStaticRow == that.hasStaticRow
               && cellCount == that.cellCount
               && columnCount == that.columnCount
               && dataSize == that.dataSize
               && staticDataSize == that.staticDataSize
               && maxTimestamp == that.maxTimestamp
               && minLocalExpirationTime == that.minLocalExpirationTime;
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(rowCount, hasStaticRow, cellCount, columnCount, dataSize, staticDataSize, maxTimestamp, minLocalExpirationTime);
    }

    @Override
    public String toString()
    {
        return String.format("LiveSummary{rows=%d, static=%s, cells=%d, columns=%d, dataSize=%d, staticDataSize=%d, maxTimestamp=%d, minLocalExpirationTime=%d}",
                             rowCount, hasStaticRow, cellCount, columnCount, dataSize, staticDataSize, maxTimestamp, minLocalExpirationTime);
    }

    /// Whether a row can have `liveness` where only live data is expected. Neither the expired liveness of a view row nor one
    /// with an invalid expiration time can be.
    public static boolean isLiveOrExpiring(LivenessInfo liveness)
    {
        return !liveness.isExpiring()
               || (liveness.ttl() > 0
                   && liveness.ttl() != LivenessInfo.EXPIRED_LIVENESS_TTL
                   && liveness.localExpirationTime() >= 0
                   && liveness.localExpirationTime() <= CellData.MAX_DELETION_TIME);
    }

    /// Makes the summary of a partition from its live content, given in ascending order of paths, and the stats to encode
    /// that content against.
    static final class Collector
    {
        private EncodingStats.Collector encodingStats;
        private boolean summarizable;
        private int rowCount;
        private boolean hasStaticRow;
        private long cellCount;
        private long columnCount;
        private long maxTimestamp;
        private long dataSize;
        private long staticDataSize;
        private long minLocalExpirationTime;

        private boolean inRow;
        private boolean inStaticRow;
        private boolean rowHasLiveContent;
        private long rowDataSize;
        /// The path of the last complex column marker of the row, below which its cells are. The length is -1 if there is none.
        private byte[] complexPath = new byte[32];
        private int complexPathLength;
        /// Whether the column started with [#startColumn] has any.
        private boolean hasElement;

        void start()
        {
            encodingStats = new EncodingStats.Collector();
            summarizable = true;
            rowCount = 0;
            hasStaticRow = false;
            cellCount = 0;
            columnCount = 0;
            maxTimestamp = Long.MIN_VALUE;
            dataSize = 0;
            staticDataSize = 0;
            minLocalExpirationTime = CellData.NO_DELETION_TIME;
            inRow = false;
        }

        /// The partition has deletions.
        void addDeletions()
        {
            summarizable = false;
        }

        /// Adds content without the size of the paths of the elements of complex columns, for which [#addPathSize] is called.
        void add(byte[] path, int length, Object content)
        {
            if (content instanceof LivenessInfo)
            {
                finishRow();
                LivenessInfo liveness = (LivenessInfo) content;
                encodingStats.update(liveness);
                maxTimestamp = Math.max(maxTimestamp, liveness.timestamp());
                inRow = true;
                inStaticRow = TrieBackedPartition.isExactStaticClusteringPath(path, 0, length);
                rowHasLiveContent = !liveness.isEmpty();
                rowDataSize = inStaticRow ? 0 : length + liveness.dataSize();
                complexPathLength = -1;
                if (!isLiveOrExpiring(liveness))
                    summarizable = false;
                if (liveness.isExpiring())
                    minLocalExpirationTime = Math.min(minLocalExpirationTime, liveness.localExpirationTime());
            }
            else if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                if (complexPath.length < length)
                    complexPath = new byte[Math.max(length, complexPath.length * 2)];
                System.arraycopy(path, 0, complexPath, 0, length);
                complexPathLength = length;
                ++columnCount;
            }
            else if (content instanceof CellData)
            {
                addCell((CellData<?, ?>) content);
                if (!isInComplexColumn(path, length))
                    ++columnCount;
            }
        }

        private boolean isInComplexColumn(byte[] path, int length)
        {
            return complexPathLength >= 0 && length > complexPathLength
                   && Arrays.equals(path, 0, complexPathLength, complexPath, 0, complexPathLength);
        }

        /// Adds content of an sstable, with the size of the paths of the elements of complex columns.
        void addWritten(byte[] path, int length, Object content)
        {
            if (content instanceof PackedCells)
            {
                addPackedCells((PackedCells) content);
                return;
            }
            add(path, length, content);
            if (content instanceof CellData && isInComplexColumn(path, length))
                rowDataSize += length - complexPathLength;
        }

        /// Adds the size of paths of elements in a row, which can be one before the current row.
        void addPathSize(long size, boolean isStaticRow)
        {
            if (isStaticRow)
                staticDataSize += size;
            else
                dataSize += size;
        }

        /// Adds the content of the node of a complex column of the current row, with the size of the serialized paths of its cells.
        void addPackedCells(PackedCells cells)
        {
            complexPathLength = -1;
            startColumn(cells.deletion());
            LivenessInfo times = cells.onlyRowTimes();
            if (times != null && cells.count() > 0)
            {
                hasElement = true;
                ++columnCount;
                cellCount += cells.count();
                rowHasLiveContent = true;
                addTimes(times);
            }
            for (PackedCells.Reader cell = cells.reader(); cell.next(); )
            {
                if (times == null)
                {
                    addElement(cell.cell());
                    rowDataSize += cell.pathLength;
                }
                else
                {
                    rowDataSize += cell.dataSize();
                }
            }
        }

        private void addTimes(LivenessInfo times)
        {
            encodingStats.update(times);
            maxTimestamp = Math.max(maxTimestamp, times.timestamp());
            if (!isLiveOrExpiring(times))
                summarizable = false;
            if (times.isExpiring())
                minLocalExpirationTime = Math.min(minLocalExpirationTime, times.localExpirationTime());
        }

        /// Starts a complex column of the current row, whose elements are given to [#addElement].
        void startColumn(DeletionTime deletion)
        {
            hasElement = false;
            if (!deletion.isLive())
                summarizable = false;
        }

        /// Adds an element without the size of its path, for which [#addPathSize] is called.
        void addElement(CellData<?, ?> cell)
        {
            if (!hasElement)
                ++columnCount;
            hasElement = true;
            addCell(cell);
        }

        /// Adds elements that have the times of their row, with the size of their paths.
        void addElements(LiveRowCopy cells)
        {
            if (!hasElement)
                ++columnCount;
            hasElement = true;
            cellCount += cells.cellCount();
            rowDataSize += cells.cellDataSize();
        }

        private void addCell(CellData<?, ?> cell)
        {
            encodingStats.update(cell);
            maxTimestamp = Math.max(maxTimestamp, cell.timestamp());
            ++cellCount;
            if (!inRow || cell.isTombstone() || cell.isCounterCell() || cell.hasInvalidDeletions())
                summarizable = false;
            rowHasLiveContent = true;
            rowDataSize += cell.dataSizeWithoutPath();
            if (cell.isExpiring())
                minLocalExpirationTime = Math.min(minLocalExpirationTime, cell.localDeletionTime());
        }

        /// Adds a regular row with cells that have its times.
        void addRow(byte[] path, int length, LivenessInfo liveness, LiveRowCopy cells)
        {
            add(path, length, liveness);
            cellCount += cells.cellCount();
            columnCount += cells.columnCount();
            rowDataSize += cells.cellDataSize();
            if (!cells.columnDeletions().isEmpty())
                summarizable = false;
        }

        private void finishRow()
        {
            if (!inRow)
                return;
            inRow = false;
            if (!rowHasLiveContent)
                summarizable = false;
            if (inStaticRow)
            {
                hasStaticRow = true;
                staticDataSize += rowDataSize;
            }
            else
            {
                ++rowCount;
                dataSize += rowDataSize;
            }
        }

        /// The summary of the content added since [#start], or null if the partition cannot have one.
        /// `encodedAgainst` is what the partition is encoded against. As compactions that copy the partition take the minimum
        /// timestamp from it, there is no summary if it is above the timestamp of some of the content.
        @Nullable
        LiveSummary finish(EncodingStats encodedAgainst)
        {
            finishRow();
            if (!summarizable || rowCount == 0 || encodedAgainst.minTimestamp > encodingStats.get().minTimestamp)
                return null;
            return new LiveSummary(rowCount, hasStaticRow, cellCount, columnCount, dataSize, staticDataSize, maxTimestamp, minLocalExpirationTime);
        }

        /// The number of rows added since [#start], after [#finish].
        int rowCountIncludingStatic()
        {
            return hasStaticRow ? rowCount + 1 : rowCount;
        }

        /// The stats of the content added since [#start].
        EncodingStats encodingStats()
        {
            return encodingStats.get();
        }
    }
}
