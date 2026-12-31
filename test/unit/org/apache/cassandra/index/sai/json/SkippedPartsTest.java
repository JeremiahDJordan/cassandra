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

package org.apache.cassandra.index.sai.json;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.AbstractShardedMemtable;
import org.apache.cassandra.db.memtable.ShardBoundaries;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.search.ExpensiveSearch;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The lists of parts that sorts and filters of a JSON index of rows skip, beside writes, flushes and compactions.
 */
public class SkippedPartsTest extends JsonIndexTester
{
    private static final int ROWS = 10;
    private static final int MANY_ROWS = 4000;
    private static final String SORT = "{\"sort\": {\"a\": 1}}";
    private static final PartsWithoutPlace.Sort BY_A = new PartsWithoutPlace.Sort(List.of("a"), false);

    private ColumnFamilyStore table;
    private JsonIndexGroup group;

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @Before
    public void createRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int) WITH gc_grace_seconds = 0");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        table = getCurrentColumnFamilyStore();
        group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
        for (int id = 0; id < ROWS; id++)
            execute("UPDATE %s USING TIMESTAMP 1 SET a = ? WHERE id = ?", id, id);
        flush();
    }

    @After
    public void release()
    {
        Injections.Hold.releaseAll();
        Injections.deleteAll();
    }

    private void updateB()
    {
        for (int id = 0; id < ROWS; id++)
            execute("UPDATE %s USING TIMESTAMP 100 SET b = 1 WHERE id = ?", id);
    }

    private void makeLists()
    {
        group.withoutPlace.get(BY_A).want();
        group.findSkippedParts();
        Util.spinAssertEquals(true, this::isEachListed, 30);
    }

    private PartsWithoutPlace.Lists lists()
    {
        return group.withoutPlace.get(BY_A).lists();
    }

    private boolean isEachListed()
    {
        PartsWithoutPlace.Lists lists = lists();
        if (lists == null)
            return false;
        SSTableSegments.Snapshot snapshot = group.segments.takeSnapshot();
        try
        {
            for (SSTableSegment segment : snapshot.all())
            {
                if (lists.of(segment) == null)
                    return false;
            }
            return true;
        }
        finally
        {
            snapshot.release();
        }
    }

    private Set<Descriptor> live()
    {
        Set<Descriptor> live = new HashSet<>();
        for (SSTableReader sstable : table.getLiveSSTables())
            live.add(sstable.descriptor);
        return live;
    }

    private Future<?> compactAndPurge(Collection<Descriptor> sstables)
    {
        return CompactionManager.instance.submitUserDefined(table, new ArrayList<>(sstables), FBUtilities.nowInSeconds() + 100);
    }

    private UntypedResultSet firstByA() throws Throwable
    {
        return execute("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 3", SORT);
    }

    private static Injections.Hold holdAfterLists(String name) throws Throwable
    {
        Injections.Hold hold = Injections.newHold(name)
                                         .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class.getName()).onMethod("listSkippedParts").atExit())
                                         .build();
        Injections.inject(hold);
        return hold;
    }

    /**
     * The deletion is flushed while the result of a compaction has its list and isn't in the table yet.
     */
    @Test
    public void testDeletionBesideResultOfCompaction() throws Throwable
    {
        Set<Descriptor> ofA = live();
        updateB();
        flush();
        makeLists();
        Set<Descriptor> ofB = live();
        ofB.removeAll(ofA);

        Injections.Hold hold = holdAfterLists("result_of_compaction");
        Future<?> compaction = CompactionManager.instance.submitUserDefined(table, new ArrayList<>(ofB), CompactionManager.NO_GC);
        hold.awaitHeld();
        execute("DELETE a FROM %s USING TIMESTAMP 50 WHERE id = 1");
        Set<Descriptor> before = live();
        flush();
        Set<Descriptor> purged = live();
        purged.removeAll(before);
        assertThat(purged).hasSize(1);
        hold.release();
        FBUtilities.waitOnFuture(compaction);

        assertPurged(ofA, purged);
    }

    /**
     * Two memtables are flushed at the same time, the later one with the deletion.
     */
    @Test
    public void testDeletionBesideOtherFlush() throws Throwable
    {
        Set<Descriptor> ofA = live();
        makeLists();
        updateB();
        Injections.Hold hold = holdAfterLists("first_flush");
        Future<?> first = table.forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        hold.awaitHeld();
        execute("DELETE a FROM %s USING TIMESTAMP 50 WHERE id = 1");
        Future<?> second = table.forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        // it comes into the table first
        Util.spinAssertEquals(2, () -> live().size(), 15);
        hold.release();
        FBUtilities.waitOnFuture(first);
        FBUtilities.waitOnFuture(second);

        Set<Descriptor> purged = new HashSet<>();
        for (SSTableReader sstable : table.getLiveSSTables())
        {
            if (sstable.getMinTimestamp() == 50)
                purged.add(sstable.descriptor);
        }
        assertPurged(ofA, purged);
    }

    /**
     * All rows of the compacted sstables are purged, so there is none in their place.
     */
    @Test
    public void testCompactionWithoutResult() throws Throwable
    {
        Set<Descriptor> purged = live();
        updateB();
        flush();
        makeLists();
        assertRows(firstByA(), row(0), row(1), row(2));
        Set<Descriptor> before = live();
        for (int id = 0; id < ROWS; id++)
            execute("DELETE a FROM %s USING TIMESTAMP 50 WHERE id = ?", id);
        flush();
        for (Descriptor sstable : live())
        {
            if (!before.contains(sstable))
                purged.add(sstable);
        }
        FBUtilities.waitOnFuture(compactAndPurge(purged));
        assertThat(live()).hasSize(1);
        assertThat(firstByA()).hasSize(3);
        assertRows(execute("SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": {\"$exists\": false}}}')"), row((long) ROWS));
    }

    /**
     * @return the sstables with the values. Two others have parts of the same rows, so that these are divided without it, too
     */
    private Set<Descriptor> listValues() throws Throwable
    {
        Set<Descriptor> ofA = live();
        updateB();
        flush();
        updateB();
        flush();
        makeLists();
        assertRows(firstByA(), row(0), row(1), row(2));
        return ofA;
    }

    private void assertAllWithoutValue() throws Throwable
    {
        assertThat(live()).hasSize(2);
        assertThat(firstByA()).hasSize(3);
        assertRows(execute("SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": {\"$exists\": false}}}')"), row((long) ROWS));
    }

    /**
     * The sstable with the values has left the table, and the index doesn't know it yet.
     */
    @Test
    public void testSearchWhileSSTableIsDropped() throws Throwable
    {
        Set<Descriptor> ofA = listValues();
        Injections.Hold hold = Injections.newHold("dropped_sstable")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class.getName()).onMethod("handleNotification").atEntry())
                                         .build();
        Injections.inject(hold);
        CompletableFuture<Void> dropped = CompletableFuture.runAsync(() -> table.discardSSTables(table.getLiveSSTables(), sstable -> ofA.contains(sstable.descriptor), OperationType.TRUNCATE_TABLE));
        hold.awaitHeld();
        assertAllWithoutValue();
        hold.release();
        dropped.join();
        assertAllWithoutValue();
    }

    /**
     * The compaction reads the rows of such an sstable from the table.
     */
    @Test
    public void testCompactionOfSSTableWithoutSegment() throws Throwable
    {
        Set<Descriptor> purged = listValues();
        Set<Descriptor> before = live();
        int maxRows = SSTableSegmentWriter.maxRows;
        SSTableSegmentWriter.maxRows = 0;
        try
        {
            for (int id = 0; id < ROWS; id++)
                execute("DELETE a FROM %s USING TIMESTAMP 50 WHERE id = ?", id);
            flush();
        }
        finally
        {
            SSTableSegmentWriter.maxRows = maxRows;
        }
        for (Descriptor sstable : live())
        {
            if (!before.contains(sstable))
                purged.add(sstable);
        }
        assertThat(purged).hasSize(2);
        FBUtilities.waitOnFuture(compactAndPurge(purged));
        assertAllWithoutValue();
    }

    private Descriptor writeOfOtherNode(String column)
    {
        Set<Descriptor> before = live();
        for (int id = 0; id < 100; id++)
        {
            if (tokenOf(id) > 0)
                execute("UPDATE %s SET " + column + " = 1 WHERE id = ?", id);
        }
        flush();
        Set<Descriptor> written = live();
        written.removeAll(before);
        assertThat(written).hasSize(1);
        return written.iterator().next();
    }

    /**
     * These have no part of a row in the lists.
     */
    @Test
    public void testCompactionsOfSSTablesOfOtherNode() throws Throwable
    {
        setTokens(0, Long.MAX_VALUE);
        execute("TRUNCATE %s");
        for (String column : new String[]{ "a", "b" })
        {
            for (int id = 0; id < 100; id++)
            {
                if (tokenOf(id) <= 0)
                    execute("UPDATE %s SET " + column + " = 1 WHERE id = ?", id);
            }
            flush();
        }
        Descriptor first = writeOfOtherNode("a");
        Descriptor second = writeOfOtherNode("b");
        Injections.Hold hold = Injections.newHold("made_lists")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(DividedRows.class.getName()).onMethod("findWithoutPlaceOnDisk").atExit())
                                         .build();
        Injections.Counter walks = Injections.newCounter("walks")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(DividedRows.class.getName()).onMethod("findWithoutPlaceOnDisk").atEntry())
                                             .build();
        Injections.inject(hold, walks);
        group.withoutPlace.get(BY_A).want();
        group.findSkippedParts();
        hold.awaitHeld();
        FBUtilities.waitOnFuture(compactAndPurge(List.of(first, second)));
        hold.release();
        Util.spinAssertEquals(true, () -> lists() != null, 30);
        assertThat(walks.get()).isEqualTo(1);

        Set<Descriptor> ofOtherNode = new HashSet<>();
        ofOtherNode.add(writeOfOtherNode("b"));
        ofOtherNode.add(writeOfOtherNode("b"));
        FBUtilities.waitOnFuture(compactAndPurge(ofOtherNode));
        assertThat(lists()).isNotNull();
        assertThat(walks.get()).isEqualTo(1);
    }

    /**
     * Only the other node has the row, but the sstables with the other parts of it are in the lists.
     */
    @Test
    public void testPurgedDeletionOfOtherNode() throws Throwable
    {
        assertThat(tokenOf(1)).isNegative();
        assertThat(tokenOf(3)).isPositive();
        setTokens(0, Long.MAX_VALUE);
        Set<Descriptor> compacted = live();
        updateB();
        flush();
        makeLists();
        Set<Descriptor> before = live();
        execute("DELETE a FROM %s USING TIMESTAMP 50 WHERE id = 3");
        flush();
        for (Descriptor sstable : live())
        {
            if (!before.contains(sstable))
                compacted.add(sstable);
        }
        assertThat(compacted).hasSize(2);
        assertRows(firstByA(), row(3), row(0), row(1));
        FBUtilities.waitOnFuture(compactAndPurge(compacted));
        assertThat(live()).hasSize(2);
        assertRows(firstByA(), row(3), row(0), row(1));
    }

    /**
     * A search has the lists of a sort from before they were dropped, and asks for new ones.
     */
    @Test
    public void testDroppedListsStayDropped()
    {
        makeLists();
        PartsWithoutPlace held = group.withoutPlace.get(BY_A);
        group.withoutPlace.clear();
        held.want();
        assertThat(lists()).isNull();
    }

    /**
     * More than fits is forgotten, and searches go on with the lists.
     */
    @Test
    public void testFullMemoryOfSearches() throws Throwable
    {
        long before = PartsWithoutPlace.Cache.maxBytesFound;
        PartsWithoutPlace.Cache.maxBytesFound = 0;
        try
        {
            makeLists();
            long bytes = lists().bytes();
            updateB();
            assertRows(firstByA(), row(0), row(1), row(2));
            assertThat(group.withoutPlace.bytes()).isGreaterThan(bytes);
            assertThat(lists()).isNotNull();
            assertThat(lists().bytes()).isEqualTo(bytes);
            assertRows(firstByA(), row(0), row(1), row(2));
        }
        finally
        {
            PartsWithoutPlace.Cache.maxBytesFound = before;
        }
    }

    /**
     * A search for one key doesn't see the sstable with the deletion of another one, whose row is in the same shard.
     */
    @Test
    public void testSearchOfOneKeyBeforeOthers() throws Throwable
    {
        int minMatches = DividedRows.minMatches;
        // all divided rows can match then, so the search looks at the others of the shard
        DividedRows.minMatches = 0;
        try
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
            ShardBoundaries boundaries = table.localRangeSplits(AbstractShardedMemtable.getDefaultShardCount());
            int other = 2;
            while (boundaries.getShardForKey(table.decorateKey(Int32Type.instance.decompose(other))) != boundaries.getShardForKey(table.decorateKey(Int32Type.instance.decompose(1))))
                other++;
            execute("UPDATE %s USING TIMESTAMP 100 SET a = 1 WHERE id = 1");
            execute("UPDATE %s USING TIMESTAMP 100 SET a = 2 WHERE id = ?", other);
            flush();
            execute("DELETE a FROM %s USING TIMESTAMP 200 WHERE id = ?", other);
            flush();
            execute("UPDATE %s USING TIMESTAMP 300 SET b = 1 WHERE id = 1");
            flush();
            PartsWithoutPlace.Sort missing = PartsWithoutPlace.Sort.missing("a");
            group.withoutPlace.get(missing).want();
            group.findSkippedParts();
            Util.spinAssertEquals(true, () -> group.withoutPlace.get(missing).lists() != null, 30);

            execute("UPDATE %s USING TIMESTAMP 400 SET b = 1 WHERE id = 1");
            execute("UPDATE %s USING TIMESTAMP 400 SET b = 1 WHERE id = ?", other);
            String search = "{\"filter\": {\"a\": {\"$exists\": false}, \"b\": 1}}";
            assertRows(execute("SELECT id FROM %s WHERE id = 1 AND expr(" + index + ", ?)", search));
            assertRows(execute("SELECT id FROM %s WHERE expr(" + index + ", ?)", search), row(other));
        }
        finally
        {
            DividedRows.minMatches = minMatches;
        }
    }

    @Test
    public void testFlushDoesNotWaitForSearch() throws Throwable
    {
        makeLists();
        updateB();
        Injections.Hold hold = Injections.newHold("search_with_lists")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(DividedRows.class.getName()).onMethod("keepListed").atEntry())
                                         .build();
        Injections.inject(hold);
        String search = formatQuery("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 3");
        CompletableFuture<Void> searched = CompletableFuture.runAsync(() -> executeFormattedQuery(search, SORT));
        hold.awaitHeld();
        Future<?> flush = table.forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        Util.spinAssertEquals(2, () -> live().size(), 15);
        hold.release();
        searched.join();
        FBUtilities.waitOnFuture(flush);
    }

    private void assertPurged(Set<Descriptor> ofA, Set<Descriptor> ofDeletion) throws Throwable
    {
        assertThat(live()).hasSize(3);
        // the lists know the sstable with the deletion before it is compacted
        Util.spinAssertEquals(true, this::isEachListed, 15);
        assertRows(firstByA(), row(1), row(0), row(2));
        Set<Descriptor> compacted = new HashSet<>(ofA);
        compacted.addAll(ofDeletion);
        FBUtilities.waitOnFuture(compactAndPurge(compacted));
        assertThat(live()).hasSize(2);
        assertRows(execute("SELECT id, a FROM %s WHERE id = 1"), row(1, null));
        assertRows(firstByA(), row(1), row(0), row(2));
    }

    private boolean isAnswered(String search)
    {
        try
        {
            execute("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 3", search);
            return true;
        }
        catch (Throwable t)
        {
            assertThat(t).isInstanceOfAny(SearchTooExpensiveException.class, ExpensiveSearch.class);
            return false;
        }
    }

    private void checkSelective(String search, PartsWithoutPlace.Sort sort) throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < MANY_ROWS; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, ?)", id, id);
        flush();
        for (int id = 0; id < MANY_ROWS; id++)
            execute("INSERT INTO %s (id, b) VALUES (?, ?)", id, id);
        flush();
        for (int id = 0; id < MANY_ROWS; id++)
            execute("UPDATE %s SET c = 1 WHERE id = ?", id);
        // compares the rows in memory
        assertThat(isAnswered("{\"filter\": {\"b\": 7}}")).isTrue();
        JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 400_000))
        {
            assertThat(group.withoutPlace.get(sort).lists()).isNull();
            assertThat(isAnswered(search)).as("without lists").isTrue();
            group.withoutPlace.get(sort).want();
            group.findSkippedParts();
            Util.spinAssertEquals(true, () -> group.withoutPlace.get(sort).lists() != null, 30);
            boolean isAnswered = false;
            for (int i = 0; i < 5; i++)
                isAnswered |= isAnswered(search);
            assertThat(isAnswered).as("one of five searches with lists").isTrue();
        }
    }

    /**
     * A search that reads few rows doesn't look up all rows in memory first.
     */
    @Test
    public void testSelectiveFilterWithRowsInMemory() throws Throwable
    {
        checkSelective("{\"filter\": {\"a\": {\"$exists\": false}, \"b\": 7}}", PartsWithoutPlace.Sort.missing("a"));
    }

    @Test
    public void testSelectiveSortWithRowsInMemory() throws Throwable
    {
        checkSelective("{\"filter\": {\"b\": 7}, \"sort\": {\"a\": 1}}", new PartsWithoutPlace.Sort(List.of("a"), false));
    }

    @Test
    public void testFiltersBesideWritesAndFlushes() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int part = 0; part < 12; part++)
        {
            for (int id = 0; id < 100; id++)
                execute(part == 0 ? "UPDATE %s SET a = 1 WHERE id = ?" : "UPDATE %s SET b = 1 WHERE id = ?", id);
            flush();
        }
        JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
        PartsWithoutPlace.Sort missing = PartsWithoutPlace.Sort.missing("a");
        group.withoutPlace.get(missing).want();
        group.findSkippedParts();
        Util.spinAssertEquals(true, () -> group.withoutPlace.get(missing).lists() != null, 30);

        String search = formatQuery("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": {\"$exists\": false}}}') LIMIT 3");
        String update = formatQuery("DELETE a FROM %s WHERE id = 5");
        AtomicBoolean isOver = new AtomicBoolean();
        AtomicInteger searches = new AtomicInteger();
        Map<String, Integer> failures = new ConcurrentHashMap<>();
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 8; i++)
        {
            Thread thread = new Thread(() -> {
                while (!isOver.get())
                {
                    try
                    {
                        executeFormattedQuery(search);
                        searches.incrementAndGet();
                    }
                    catch (Throwable t)
                    {
                        Throwable cause = t;
                        while (cause.getCause() != null)
                            cause = cause.getCause();
                        StackTraceElement[] trace = cause.getStackTrace();
                        failures.merge(cause.getClass().getSimpleName() + (trace.length > 3 ? " at " + trace[1] + ", " + trace[2] + ", " + trace[3] : ""), 1, Integer::sum);
                    }
                }
            });
            thread.setDaemon(true);
            threads.add(thread);
            thread.start();
        }
        long end = System.nanoTime() + 10_000_000_000L;
        while (System.nanoTime() < end)
        {
            executeFormattedQuery(update);
            for (int id = 0; id < 20; id++)
                execute("UPDATE %s SET b = 2 WHERE id = ?", id);
            flush();
        }
        isOver.set(true);
        for (Thread thread : threads)
            thread.join(10_000);
        assertThat(failures).isEmpty();
        assertThat(searches.get()).isPositive();
    }
}
