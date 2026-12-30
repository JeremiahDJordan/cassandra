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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.schema.TableMetadata;

/**
 * Deletions of an element in deletions of its collection, row, a range and the partition, with all combinations of being
 * older than, newer than or of the same timestamp as each other and as the cells they are in.
 */
public class TrieNestedDeletionDifferentialCompactionTest extends DifferentialCompactionTester
{
    private static final int LEVELS = 5;
    /** Every level of a partition has no deletion, one with timestamp 10 or one with timestamp 20. */
    private static final int PARTITIONS = 243;

    private SSTableFormat<?, ?> savedFormat;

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

    /** The local deletion time before which the deletions of the tests below can be purged. */
    private static final long RANDOM_GC_BEFORE = 105;

    /** A deletion of a collection that is purged covers an older one in an sstable whose row has nothing else. */
    @Test
    public void purgedDeletionOfCollectionCoversOlderOne() throws Throwable
    {
        for (String format : new String[]{ BtiFormat.NAME, TrieTableFormat.NAME })
            purgedDeletionOfCollectionCoversOlderOne(format);
    }

    private void purgedDeletionOfCollectionCoversOlderOne(String format) throws Throwable
    {
        ColumnFamilyStore cfs = createTableForUpdates(format);
        PartitionUpdate.SimpleBuilder older = PartitionUpdate.simpleBuilder(cfs.metadata(), 1).timestamp(2).nowInSec(109);
        older.row(1).delete("m");
        older.buildAsMutation().apply();
        flush();
        PartitionUpdate.SimpleBuilder newer = PartitionUpdate.simpleBuilder(cfs.metadata(), 1).timestamp(8).nowInSec(103);
        newer.row(1).add("v", 1).add("m", Collections.singletonMap(1, 1));
        newer.buildAsMutation().apply();
        flush();
        assertCursorMatchesIterator(cfs, cfs.getLiveSSTables(), DEFAULT_TASK, RANDOM_GC_BEFORE);
    }

    /**
     * Writes and deletions whose local deletion times are not in the order of their timestamps. Half of the partitions are
     * also in an sstable that is not compacted, with data that only the older deletions shadow.
     */
    @Test
    public void randomDeletions() throws Throwable
    {
        for (String format : new String[]{ BtiFormat.NAME, TrieTableFormat.NAME })
            randomDeletions(format);
    }

    private void randomDeletions(String format) throws Throwable
    {
        int partitions = 500;
        Random random = new Random(1);
        ColumnFamilyStore cfs = createTableForUpdates(format);
        for (int sstable = 0; sstable < 3; sstable++)
        {
            for (int pk = 0; pk < partitions; pk++)
                for (int i = random.nextInt(4); i >= 0; i--)
                    applyRandomUpdate(cfs.metadata(), pk, random);
            flush();
        }
        Set<SSTableReader> compacted = cfs.getLiveSSTables();
        for (int pk = 0; pk < partitions; pk += 2)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 0, 0) USING TIMESTAMP 5", pk);
        flush();
        Config.CorruptedTombstoneStrategy saved = DatabaseDescriptor.getCorruptedTombstoneStrategy();
        try
        {
            for (Config.CorruptedTombstoneStrategy strategy : new Config.CorruptedTombstoneStrategy[]{ Config.CorruptedTombstoneStrategy.exception,
                                                                                                       Config.CorruptedTombstoneStrategy.disabled })
            {
                DatabaseDescriptor.setCorruptedTombstoneStrategy(strategy);
                assertCursorMatchesIterator(cfs, compacted, DEFAULT_TASK, RANDOM_GC_BEFORE);
            }
        }
        finally
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(saved);
        }
    }

    /**
     * Ranges that overlap or are adjacent, no two of which have the same timestamp. The deletions of a partition are recorded
     * when they are merged, but only up to a number of them.
     */
    @Test
    public void randomRanges() throws Throwable
    {
        for (String format : new String[]{ BtiFormat.NAME, TrieTableFormat.NAME })
            randomRanges(format);
    }

    private void randomRanges(String format) throws Throwable
    {
        for (int ranges : new int[]{ 10, 500, 5000 })
        {
            Random random = new Random(ranges);
            ColumnFamilyStore cfs = createTableForUpdates(format);
            List<Integer> timestamps = new ArrayList<>();
            for (int i = 0; i < ranges; i++)
                timestamps.add(1 + i);
            Collections.shuffle(timestamps, random);
            for (int i = 0; i < ranges; i++)
            {
                int start = random.nextInt(ranges);
                PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(cfs.metadata(), 0)
                                                                       .timestamp(timestamps.get(i))
                                                                       .nowInSec(100 + random.nextInt(10));
                builder.addRangeTombstone().start(start).end(start + random.nextInt(4));
                builder.row(random.nextInt(ranges)).add("v", i);
                builder.buildAsMutation().apply();
                if (i == ranges / 2)
                    flush();
            }
            flush();
            assertCursorMatchesIterator(cfs, cfs.getLiveSSTables(), DEFAULT_TASK, RANDOM_GC_BEFORE);
        }
    }

    @Before
    public void saveFormat()
    {
        savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
    }

    @After
    public void restoreFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
    }

    /** What is written to the table is flushed to sstables of the format. */
    private ColumnFamilyStore createTableForUpdates(String format)
    {
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(format));
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, m map<int, int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        return cfs;
    }

    private static void applyRandomUpdate(TableMetadata metadata, int pk, Random random)
    {
        int kind = random.nextInt(10);
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, pk)
                                                               .timestamp(1 + random.nextInt(10))
                                                               .nowInSec(100 + random.nextInt(10));
        int ck = random.nextInt(4);
        switch (kind)
        {
            case 0:
                builder.delete();
                break;
            case 1:
            case 2:
                builder.addRangeTombstone().start(ck).end(ck + random.nextInt(3));
                break;
            case 3:
            case 4:
                builder.row(ck).delete();
                break;
            case 5:
                builder.row(ck).delete("m");
                break;
            case 6:
                builder.row(ck).delete("v");
                break;
            case 7:
                builder.row(ck).appendAll("m", Collections.singletonMap(random.nextInt(2), 1));
                break;
            case 8:
                builder.row(ck).add("v", 1).add("m", Collections.singletonMap(random.nextInt(2), 2));
                break;
            default:
                if (random.nextBoolean())
                    builder.row().noPrimaryKeyLivenessInfo().add("s", 1);
                else
                    builder.ttl(1 + random.nextInt(5)).row(ck).add("v", 2);
        }
        builder.buildAsMutation().apply();
    }
}
