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
package org.apache.cassandra.index.sai.cql;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.AtomicBTreePartition;
import org.apache.cassandra.db.partitions.BTreePartitionUpdate;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.memory.MemoryIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.memory.TrieMemoryIndex;
import org.apache.cassandra.index.sai.memory.TrieMemtableIndex;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The SAI memtable indexes of a skip-list memtable must stay exact when writes to a partition race. The skip-list
 * memtables merge an update into a partition in a CAS loop, and a merge that loses the CAS to another writer is
 * retried. SAI removes the old values of a row on update and counts the occurrences of a value in the row, so the
 * events of a lost merge attempt, or of a retried one, would remove values the row still holds. SAI therefore requires
 * atomic updates, and the skip-list memtables apply its updates under the partition's lock, delivering SAI's events
 * for the merge they applied only.
 */
@RunWith(Parameterized.class)
public class SkipListAtomicUpdatesTest extends SAITester
{
    private static final long TIMEOUT_SECONDS = 60;

    /** The timestamp of the write to pause before its CAS, or Long.MIN_VALUE for none. */
    private static volatile long pausedTimestamp = Long.MIN_VALUE;
    private static volatile CountDownLatch paused = new CountDownLatch(1);
    private static volatile CountDownLatch resume = new CountDownLatch(1);

    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> parameters()
    {
        // skiplist_sharded_locking serializes the writes of a shard anyway, so the race can't happen there; the stress
        // test runs it.
        return Arrays.asList(new Object[]{ "skiplist" }, new Object[]{ "skiplist_sharded" });
    }

    @BeforeClass
    public static void allowShardedMemtables()
    {
        // The sharded memtable configurations cannot be written to the schema in the CC4-compatible storage
        // compatibility modes (HCD_1, the test default, and CASSANDRA_4), see MemtableParams.asSchemaValueMap
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    /**
     * Called by the injected rule before AtomicBTreePartition tries the CAS that applies a merged update. Pauses the
     * first merge of the write to pause (writes run on the mutation stage, so it is told apart by its timestamp).
     */
    public static void beforeCas(BTreePartitionUpdate update)
    {
        long timestamp = pausedTimestamp;
        // a collection set to null has a deletion at the timestamp minus one, and no cell
        if (timestamp == Long.MIN_VALUE || (update.maxTimestamp() != timestamp && update.maxTimestamp() != timestamp - 1))
            return;
        pausedTimestamp = Long.MIN_VALUE;
        paused.countDown();
        try
        {
            resume.await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
    }

    @Before
    public void injectPause() throws Throwable
    {
        Injection pause = Injections.newCustom("pause_before_cas")
                                    .add(InvokePointBuilder.newInvokePoint()
                                                           .onClass(AtomicBTreePartition.class, "Updater")
                                                           .onMethod("tryUpdateData")
                                                           .atInvoke("compareAndSet"))
                                    .add(ActionBuilder.newActionBuilder()
                                                      .actions()
                                                      .doAction(SkipListAtomicUpdatesTest.class.getName() + ".beforeCas($1)"))
                                    .build();
        Injections.inject(pause);
    }

    /**
     * Runs the first write, whose timestamp must be the given one, until it pauses before its CAS, then the second
     * write, and resumes the first once the second has either completed or is waiting for the partition's lock.
     *
     * @return true if the second write completed while the first was paused, false if it waited for the lock
     */
    private boolean racePausedWrite(long timestamp, String pausedWrite, String otherWrite, Object... otherArgs)
    throws Throwable
    {
        paused = new CountDownLatch(1);
        resume = new CountDownLatch(1);
        pausedTimestamp = timestamp;
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread first = new Thread(() -> run(pausedWrite, new Object[0], failure), "skiplist-paused-writer");
        Thread second = new Thread(() -> run(otherWrite, otherArgs, failure), "skiplist-other-writer");
        try
        {
            first.start();
            assertTrue("the first write didn't reach its CAS", paused.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            second.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (second.isAlive() && !aWriteWaitsForAPartitionLock())
            {
                if (System.nanoTime() > deadline)
                    fail("the second write neither completed nor waited for the partition's lock");
                Thread.yield();
            }
            return !second.isAlive();
        }
        finally
        {
            pausedTimestamp = Long.MIN_VALUE;
            resume.countDown();
            first.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
            second.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
            assertNull(failure.get());
        }
    }

    private void run(String query, Object[] args, AtomicReference<Throwable> failure)
    {
        try
        {
            execute(query, args);
        }
        catch (Throwable t)
        {
            failure.compareAndSet(null, t);
        }
    }

    private static boolean aWriteWaitsForAPartitionLock()
    {
        for (Map.Entry<Thread, StackTraceElement[]> thread : Thread.getAllStackTraces().entrySet())
        {
            StackTraceElement[] stack = thread.getValue();
            if (thread.getKey().getState() == Thread.State.BLOCKED
                && stack.length > 0
                && stack[0].getClassName().startsWith(AtomicBTreePartition.class.getName()))
                return true;
        }
        return false;
    }

    private Set<Integer> cks(String query, Object... args)
    {
        Set<Integer> cks = new TreeSet<>();
        for (UntypedResultSet.Row row : execute(query, args))
            cks.add(row.getInt("ck"));
        return cks;
    }

    /**
     * A single value: v = 1 at 10, the first writer sets 2 at 20, the second sets 1 again at 30. The first writer's
     * lost merge would remove 1 from the index, and its retry makes no change. A legacy index on another column of the
     * same writes must keep working: it still gets the events of every merge attempt.
     */
    @Test
    public void testSingleValue() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, w int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + "'");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        createIndex("CREATE INDEX ON %s(w) USING 'legacy_local_table'");
        execute("UPDATE %s USING TIMESTAMP 10 SET v = 1, w = 1 WHERE pk = 0 AND ck = 0");

        racePausedWrite(20, "UPDATE %s USING TIMESTAMP 20 SET v = 2, w = 2 WHERE pk = 0 AND ck = 0",
                        "UPDATE %s USING TIMESTAMP 30 SET v = 1, w = 1 WHERE pk = 0 AND ck = 0");

        assertRows(execute("SELECT v, w FROM %s WHERE pk = 0 AND ck = 0"), row(1, 1));
        for (String source : new String[]{ "memtable", "sstable" })
        {
            if (source.equals("sstable"))
                flush();
            assertEquals(source, Set.of(0), cks("SELECT ck FROM %s WHERE v = 1"));
            assertEquals(source, Set.of(), cks("SELECT ck FROM %s WHERE v = 2"));
            assertEquals(source, Set.of(0), cks("SELECT ck FROM %s WHERE w = 1"));
            assertEquals(source, Set.of(), cks("SELECT ck FROM %s WHERE w = 2"));
        }
    }

    /**
     * A set of a row written by UPDATE (no row marker): the first writer deletes it at 20, which reaches the index as
     * Indexer#removeRowData, and the second adds the same element at 30. The row ends with the element.
     */
    @Test
    public void testCollectionDeletionRacingAddition() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, s set<int>, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + "'");
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");
        execute("UPDATE %s USING TIMESTAMP 10 SET v = 7, s = {1} WHERE pk = 0 AND ck = 0");

        racePausedWrite(20, "UPDATE %s USING TIMESTAMP 20 SET s = null WHERE pk = 0 AND ck = 0",
                        "UPDATE %s USING TIMESTAMP 30 SET s = s + {1} WHERE pk = 0 AND ck = 0");

        assertRows(execute("SELECT s FROM %s WHERE pk = 0 AND ck = 0"), row(Set.of(1)));
        for (String source : new String[]{ "memtable", "sstable" })
        {
            if (source.equals("sstable"))
                flush();
            assertEquals(source, Set.of(0), cks("SELECT ck FROM %s WHERE s CONTAINS 1"));
            assertEquals(source, Set.of(), cks("SELECT ck FROM %s WHERE s NOT CONTAINS 1"));
        }
    }

    /**
     * A list with the same element twice, l = ['a'@10, 'a'@30], counted twice in the index. The first writer deletes
     * the list at 20, which removes the first element only, and the second writes another row of the partition, so
     * that the first writer merges its update again. A retried merge would release the element a second time.
     */
    @Test
    public void testRetriedRemovalOfRepeatedElement() throws Throwable
    {
        for (String insert : new String[]{ "UPDATE %s USING TIMESTAMP 10 SET v = 7, l = ['a'] WHERE pk = 0 AND ck = 0",
                                           "INSERT INTO %s (pk, ck, v, l) VALUES (0, 0, 7, ['a']) USING TIMESTAMP 10" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, v int, l list<text>, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + "'");
            createIndex("CREATE INDEX ON %s(l) USING 'sai'");
            execute(insert);
            execute("UPDATE %s USING TIMESTAMP 30 SET l = l + ['a'] WHERE pk = 0 AND ck = 0");

            racePausedWrite(20, "UPDATE %s USING TIMESTAMP 20 SET l = null WHERE pk = 0 AND ck = 0",
                            "UPDATE %s USING TIMESTAMP 40 SET v = 8 WHERE pk = 0 AND ck = 1");

            assertRows(execute("SELECT l FROM %s WHERE pk = 0 AND ck = 0"), row(List.of("a")));
            for (String source : new String[]{ "memtable", "sstable" })
            {
                if (source.equals("sstable"))
                    flush();
                assertEquals(insert + ", " + source, Set.of(0), cks("SELECT ck FROM %s WHERE l CONTAINS 'a'"));
            }
        }
    }

    /**
     * An analyzed text, for BM25: 'apple pie crust' at 10, the first writer sets 'cherry' at 20, the second sets
     * 'apple pie crust' again at 30. The first writer's lost merge would remove the terms of the row's text, and its
     * document length.
     */
    @Test
    public void testAnalyzedTextAndDocumentLengths() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, t text, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + "'");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("UPDATE %s USING TIMESTAMP 10 SET t = 'apple pie crust' WHERE pk = 0 AND ck = 0");
        execute("UPDATE %s USING TIMESTAMP 10 SET t = 'apple' WHERE pk = 0 AND ck = 1");

        racePausedWrite(20, "UPDATE %s USING TIMESTAMP 20 SET t = 'cherry' WHERE pk = 0 AND ck = 0",
                        "UPDATE %s USING TIMESTAMP 30 SET t = 'apple pie crust' WHERE pk = 0 AND ck = 0");

        assertRows(execute("SELECT t FROM %s WHERE pk = 0 AND ck = 0"), row("apple pie crust"));
        Map<Integer, Integer> expected = new TreeMap<>(Map.of(0, 3, 1, 1));
        assertEquals(expected, memtableDocLengths(getIndexContext(index)));
        for (String source : new String[]{ "memtable", "sstable" })
        {
            if (source.equals("sstable"))
                flush();
            List<Integer> order = new ArrayList<>();
            for (UntypedResultSet.Row row : execute("SELECT ck FROM %s ORDER BY t BM25 OF 'apple' LIMIT 10"))
                order.add(row.getInt("ck"));
            assertEquals(source, List.of(1, 0), order);
            assertEquals(source, Set.of(0), cks("SELECT ck FROM %s WHERE t : 'pie'"));
            assertEquals(source, Set.of(), cks("SELECT ck FROM %s WHERE t : 'cherry'"));
        }
    }

    private static Map<Integer, Integer> memtableDocLengths(IndexContext context)
    {
        Map<Integer, Integer> lengths = new TreeMap<>();
        for (MemtableIndex memtableIndex : context.getLiveMemtables().values())
            for (MemoryIndex memoryIndex : ((TrieMemtableIndex) memtableIndex).getRangeIndexes())
                ((TrieMemoryIndex) memoryIndex).getDocLengths()
                                               .forEach((pk, length) -> lengths.put(Int32Type.instance.compose(pk.clustering().bufferAt(0)), length));
        return lengths;
    }
}
