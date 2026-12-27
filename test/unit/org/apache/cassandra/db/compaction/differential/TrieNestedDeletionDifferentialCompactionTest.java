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

package org.apache.cassandra.db.compaction.differential;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.io.sstable.format.SSTableReader;

/**
 * Deletions of an element in deletions of its collection, row, a range and the partition, with all combinations of being
 * older than, newer than or of the same timestamp as each other and as the cells they are in.
 */
public class TrieNestedDeletionDifferentialCompactionTest extends DifferentialCompactionTester
{
    private static final int LEVELS = 5;
    /** Every level of a partition has no deletion, one with timestamp 10 or one with timestamp 20. */
    private static final int PARTITIONS = 243;

    @Override
    protected boolean comparesTries()
    {
        return true;
    }

    private interface Deletion
    {
        void execute(int pk, long timestamp) throws Throwable;
    }

    private void createTableAndLiveCells() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b text)");
        createTable("CREATE TABLE %s (pk int, c1 int, c2 int, sm map<text, int> static, m map<text, int>, s set<text>, l list<int>, u " + type +
                    ", v int, PRIMARY KEY (pk, c1, c2)) WITH gc_grace_seconds = 0");
        getCurrentColumnFamilyStore().disableAutoCompaction();
        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (long timestamp : new long[]{ 5, 10, 15, 20, 25 })
            {
                execute("UPDATE %s USING TIMESTAMP ? SET m = m + ?, s = s + ?, l = l + ?, v = ? WHERE pk = ? AND c1 = 1 AND c2 = 1", timestamp,
                        map("a" + timestamp, 1, "k" + timestamp, 2), set("e" + timestamp), list((int) timestamp), 1, pk);
                execute("UPDATE %s USING TIMESTAMP ? SET sm = sm + ? WHERE pk = ?", timestamp, map("a" + timestamp, 1), pk);
            }
            execute("INSERT INTO %s (pk, c1, c2, u, v) VALUES (?, 1, 2, {a: 1, b: 'x'}, 2) USING TIMESTAMP 15", pk);
        }
        flush();
    }

    /** Runs each deletion with the timestamps that its digit of the partition key has in base 3. */
    private void writeDeletions(boolean inSeparateSSTables, Deletion... deletions) throws Throwable
    {
        for (int level = 0, divisor = 1; level < deletions.length; level++, divisor *= 3)
        {
            for (int pk = 0; pk < PARTITIONS; pk++)
            {
                int digit = pk / divisor % 3;
                if (digit > 0)
                    deletions[level].execute(pk, digit * 10L);
            }
            if (inSeparateSSTables)
                flush();
        }
        if (!inSeparateSSTables)
            flush();
    }

    private Deletion[] deletions()
    {
        Deletion[] deletions = new Deletion[LEVELS];
        deletions[0] = (pk, timestamp) -> {
            // both elements that exist and ones that don't
            execute("DELETE m['a10'], m['a25'], m['zz'], v FROM %s USING TIMESTAMP ? WHERE pk = ? AND c1 = 1 AND c2 = 1", timestamp, pk);
            execute("UPDATE %s USING TIMESTAMP ? SET s = s - ? WHERE pk = ? AND c1 = 1 AND c2 = 1", timestamp, set("e5", "e20", "zz"), pk);
            execute("DELETE sm['a15'], sm['zz'] FROM %s USING TIMESTAMP ? WHERE pk = ?", timestamp, pk);
        };
        deletions[1] = (pk, timestamp) -> {
            execute("DELETE m, s, l FROM %s USING TIMESTAMP ? WHERE pk = ? AND c1 = 1 AND c2 = 1", timestamp, pk);
            execute("DELETE u FROM %s USING TIMESTAMP ? WHERE pk = ? AND c1 = 1 AND c2 = 2", timestamp, pk);
            execute("DELETE sm FROM %s USING TIMESTAMP ? WHERE pk = ?", timestamp, pk);
        };
        deletions[2] = (pk, timestamp) -> execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND c1 = 1 AND c2 = 1", timestamp, pk);
        deletions[3] = (pk, timestamp) -> execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND c1 = 1", timestamp, pk);
        deletions[4] = (pk, timestamp) -> execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ?", timestamp, pk);
        return deletions;
    }

    private void assertCompactionsMatch() throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = cfs.getLiveSSTables();
        long latest = latestLocalDeletionTime(sstables);
        for (long gcBefore : new long[]{ 0, latest + 1 })
        {
            assertCursorMatchesIterator(cfs, sstables, DEFAULT_TASK, gcBefore);
            for (SSTableReader sstable : sstables)
            {
                assertCursorMatchesIterator(cfs, Collections.singleton(sstable), DEFAULT_TASK, gcBefore);
                // What is left out keeps the deletions of its cells from being purged.
                Set<SSTableReader> others = new HashSet<>(sstables);
                others.remove(sstable);
                if (!others.isEmpty())
                    assertCursorMatchesIterator(cfs, others, DEFAULT_TASK, gcBefore);
            }
        }
    }

    /** Leaves an sstable that keeps the deletions with timestamp 20 but not the ones with timestamp 10 from being purged. */
    private void assertPurgeOfOlderDeletionsMatches() throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = new HashSet<>(cfs.getLiveSSTables());
        long gcBefore = latestLocalDeletionTime(sstables) + 1;
        for (int pk = 0; pk < PARTITIONS; pk++)
            execute("UPDATE %s USING TIMESTAMP 15 SET m = m + {'later' : 1} WHERE pk = ? AND c1 = 1 AND c2 = 1", pk);
        flush();
        assertCursorMatchesIterator(cfs, sstables, DEFAULT_TASK, gcBefore);
    }

    @Test
    public void nestedDeletionsInSeparateSSTables() throws Throwable
    {
        createTableAndLiveCells();
        writeDeletions(true, deletions());
        assertCompactionsMatch();
        assertPurgeOfOlderDeletionsMatches();
    }

    @Test
    public void nestedDeletionsInOneSSTable() throws Throwable
    {
        createTableAndLiveCells();
        writeDeletions(false, deletions());
        assertCompactionsMatch();
        assertPurgeOfOlderDeletionsMatches();
    }

    /** The deletions that a compaction has written are the input of the next one. */
    @Test
    public void nestedDeletionsAcrossGenerations() throws Throwable
    {
        createTableAndLiveCells();
        Deletion[] deletions = deletions();
        for (int level = 0, divisor = 1; level < LEVELS; level++, divisor *= 3)
        {
            for (int pk = 0; pk < PARTITIONS; pk++)
            {
                int digit = pk / divisor % 3;
                if (digit > 0)
                    deletions[level].execute(pk, digit * 10L);
            }
            flush();
            assertCursorMatchesIteratorAcrossGenerations(getCurrentColumnFamilyStore());
        }
        assertPurgeOfOlderDeletionsMatches();
    }
}
