/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.db.compaction;

import java.util.Arrays;

import org.apache.cassandra.utils.TimeUUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/**
 * The statistics one compaction reports, read when the compaction finishes.  The differential tests
 * compare them between the iterator and the cursor path, because a statistic can differ when the
 * output bytes do not.
 */
public final class CompactionStatistics
{
    /** Partitions merged from 1, 2, ... sources; feeds {@code compaction_history.rows_merged}. */
    public long[] mergedRowCounts;
    public long totalSourceCQLRows;
    public long totalBytesScanned;
    public long totalKeysWritten;
    /** The progress that {@code nodetool compactionstats} shows at the end. */
    public long progressCompleted;
    public long progressTotal;

    private CompactionProgress progress;

    /**
     * An observer that records the statistics of the compaction it is added to.  It reads them in
     * {@code onCompleted}, after the last partition, so they hold their final values.
     */
    public CompactionObserver observer()
    {
        return new CompactionObserver()
        {
            public void onInProgress(CompactionProgress progress)
            {
                CompactionStatistics.this.progress = progress;
            }

            public void onCompleted(TimeUUID id, Throwable error)
            {
                if (progress == null)
                    return;
                mergedRowCounts = progress.partitionsHistogram();
                totalSourceCQLRows = progress.rowsRead();
                totalBytesScanned = progress.uncompressedBytesRead();
                totalKeysWritten = ((CompactionTask.CompactionOperation) progress).totalKeysWritten;
                progressCompleted = progress.completed();
                progressTotal = progress.total();
            }
        };
    }

    /** True once a compaction has finished under {@link #observer()}. */
    public boolean recorded()
    {
        return mergedRowCounts != null;
    }

    /** Asserts that the compaction ran by cursors, or by iterators, as requested. */
    public void assertPathRan(boolean cursor)
    {
        assertNotNull("the compaction did not start", progress);
        assertEquals("the compaction ran the other path, so this scenario asserts nothing about the requested one",
                     cursor ? CompactionTask.CompactionOperationCursor.class : CompactionTask.CompactionOperationIterator.class,
                     progress.getClass());
    }

    /** Drops the zero entries after the last non-zero one, so histograms of different lengths compare. */
    public static long[] withoutTrailingZeros(long[] counts)
    {
        if (counts == null)
            return null;
        return Arrays.copyOf(counts, lastNonZero(counts) + 1);
    }

    private static int lastNonZero(long[] counts)
    {
        int last = -1;
        for (int i = 0; i < counts.length; i++)
            if (counts[i] != 0)
                last = i;
        return last;
    }

    @Override
    public String toString()
    {
        return "mergedRowCounts=" + Arrays.toString(mergedRowCounts) +
               " totalSourceCQLRows=" + totalSourceCQLRows +
               " totalBytesScanned=" + totalBytesScanned +
               " totalKeysWritten=" + totalKeysWritten +
               " progress=" + progressCompleted + '/' + progressTotal;
    }
}
