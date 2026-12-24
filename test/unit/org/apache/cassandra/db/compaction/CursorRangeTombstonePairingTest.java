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

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The cursor checks that every range tombstone close matches its open, and that none is left open when
 * the next partition starts.
 * <p>
 * A range never spans a partition, so the pairing state is per partition. If it were carried across
 * a partition boundary, a well-formed sstable would be reported as corrupt: the first close of the
 * next partition would look unmatched, or its first open would look like a double open. These tests
 * hold the well-formed cases clean, which is the direction a mistake in that reset would break.
 */
public class CursorRangeTombstonePairingTest extends CQLTester
{
    /** Reads the whole sstable, checks it against the iterator read, and counts the markers. */
    private static long readCountingMarkers(SSTableReader sstable) throws Exception
    {
        return CursorReadRecords.cursorRecordsMatchingIterator(sstable).stream().filter(r -> r.startsWith("TM ")).count();
    }

    private SSTableReader theOnlySSTable(ColumnFamilyStore cfs)
    {
        assertEquals("expected exactly one sstable", 1, cfs.getLiveSSTables().size());
        return cfs.getLiveSSTables().iterator().next();
    }

    /**
     * Several partitions, each with its own complete range. The pairing state has to be clean at
     * each partition header, or the second partition's open looks like a double open.
     */
    @Test
    public void aRangePerPartitionReadsClean() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        for (int pk = 1; pk <= 4; pk++)
        {
            for (int ck = 1; ck <= 6; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", (long) pk, (long) ck, "v" + ck);
            execute("DELETE FROM %s WHERE pk = ? AND ck > ? AND ck < ?", (long) pk, 2L, 5L);
        }
        flush();

        SSTableReader sstable = theOnlySSTable(cfs);
        long markers = readCountingMarkers(sstable);

        assertTrue("expected each of the four partitions to carry an open and a close, got " + markers,
                   markers >= 8);
        assertFalse("a well-formed sstable must not be marked suspect by the pairing check",
                    sstable.isMarkedSuspect());
    }

    /**
     * A partition whose range runs to the end of the partition, followed by another partition. This
     * is the shape that a stale pairing flag would misreport: the range closes at the partition's
     * last clustering, and the next partition opens its own.
     */
    @Test
    public void aRangeEndingAtThePartitionEndReadsClean() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        for (int pk = 1; pk <= 3; pk++)
        {
            for (int ck = 1; ck <= 4; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", (long) pk, (long) ck, "v" + ck);
            // open-ended: the range has no upper bound within the partition
            execute("DELETE FROM %s WHERE pk = ? AND ck > ?", (long) pk, 2L);
        }
        flush();

        SSTableReader sstable = theOnlySSTable(cfs);
        assertTrue("no marker read", readCountingMarkers(sstable) > 0);
        assertFalse("an open-ended range that the partition closes must not be reported as unclosed",
                    sstable.isMarkedSuspect());
    }

    /**
     * Adjacent ranges that the writer folds into a boundary marker, which both closes and opens.
     * The pairing check treats a boundary as leaving a range open, so this pins that a boundary
     * followed by a real close still ends the partition clean.
     */
    @Test
    public void adjacentRangesFormingABoundaryReadClean() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        for (int ck = 1; ck <= 12; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", (long) ck, "v" + ck);
        execute("DELETE FROM %s WHERE pk = 1 AND ck > 2 AND ck < 7");
        execute("DELETE FROM %s WHERE pk = 1 AND ck > 5 AND ck < 10");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 'other')");
        flush();

        SSTableReader sstable = theOnlySSTable(cfs);
        assertTrue("no marker read", readCountingMarkers(sstable) > 0);
        assertFalse("overlapping ranges folded into a boundary must read clean",
                    sstable.isMarkedSuspect());
    }
}
