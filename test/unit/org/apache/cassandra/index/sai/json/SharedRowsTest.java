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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.search.RowsNotComparedException;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.RowKeysReader;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.json.search.ExpensiveSearch;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Which rows the SSTables of a JSON index of rows share, and what searches do while that isn't known.
 */
public class SharedRowsTest extends JsonIndexTester
{
    private static final int PAGE = 4096;
    private static final String BOTH = "{\"filter\": {\"a\": 1, \"b\": 1}}";

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @Before
    public void waitForComparisons()
    {
        Util.spinAssertEquals(0, () -> SharedRows.comparer.getActiveTaskCount() + SharedRows.comparer.getPendingTaskCount(), 60);
    }

    @After
    public void restore()
    {
        Injections.Hold.releaseAll();
        Injections.deleteAll();
        SharedRows.rowsOfAPart = 1 << 18;
    }

    private void createTableOfRows()
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
    }

    private void createRowIndex()
    {
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
    }

    /** Each SSTable has one of the columns. */
    private void write(String column, int start, int end, int step) throws Throwable
    {
        for (int id = start; id < end; id += step)
            execute("UPDATE %s SET " + column + " = 1 WHERE id = ?", id);
        flush();
    }

    private int find(String expression) throws Throwable
    {
        return execute("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "')").size();
    }

    private static InvokePointBuilder in(Class<?> type, String method, Class<?>... arguments)
    {
        InvokePointBuilder point = InvokePointBuilder.newInvokePoint().onClass(type.getName());
        String[] names = new String[arguments.length];
        for (int i = 0; i < names.length; i++)
            names[i] = arguments[i].getName();
        return (names.length == 0 ? point.onMethod(method) : point.onMethod(method, names)).atEntry();
    }

    /** As with SSTables that take so long. */
    private static void slowDownBackground(long millis) throws Throwable
    {
        Injection pause = Injections.newPause("slow_comparison_" + UUID.randomUUID(), millis).add(in(SharedRows.class, "compareAll", List.class, SearchLimit.class)).build();
        Injections.inject(pause);
    }

    private static Injections.Counter countBuilds() throws Throwable
    {
        Injections.Counter builds = Injections.newCounter("builds_" + UUID.randomUUID()).add(in(JsonIndexBuilder.class, "build", SSTableReader.class, long.class)).build();
        Injections.inject(builds);
        return builds;
    }

    private static void waitForBuilds()
    {
        Util.spinAssertEquals(0, () -> CompactionManager.instance.getPendingTasks() + CompactionManager.instance.active.getTableOperations().size(), 60);
    }

    /**
     * Those that are done are compared while the first build goes on with the others.
     */
    @Test
    public void testFirstBuildReadsEachSSTableOnce() throws Throwable
    {
        for (int sstables : new int[]{ 1, 2, 5 })
        {
            createTableOfRows();
            for (int i = 0; i < sstables; i++)
                write(i % 2 == 0 ? "a" : "b", 0, 2000, 1 + i / 2);
            Injections.Counter builds = countBuilds();
            // long enough for the comparison to come
            Injections.inject(Injections.newPause("slow_build_" + UUID.randomUUID(), 500).add(in(JsonIndexBuilder.class, "scan", SSTableReader.class, SSTableSegmentWriter.class, long.class)).build());
            createRowIndex();
            waitForBuilds();
            assertThat(builds.get()).isEqualTo(sstables);
            assertThat(find(BOTH)).isEqualTo(sstables == 1 ? 0 : 2000);
            Injections.deleteAll();
        }
    }

    @Test
    public void testBuildAfterAStoppedFirstBuild() throws Throwable
    {
        createTableOfRows();
        write("a", 0, 1000, 1);
        write("b", 0, 1000, 2);
        Injections.inject(stopBuilds());
        index = createIndexAsync("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        waitForAssert(() -> assertThat(table.indexManager.isIndexBuilding(index)).isFalse());
        waitForBuilds();
        assertThatThrownBy(() -> find(BOTH)).isInstanceOf(IndexNotAvailableException.class);
        Injections.deleteAll();

        slowDownBuildsOfMoreRowsThan(500);
        Injections.Counter builds = countBuilds();
        table.indexManager.rebuildIndexesBlocking(Set.of(index));
        assertThat(find(BOTH)).isEqualTo(500);
        waitForBuilds();
        assertThat(builds.get()).isEqualTo(2);
    }

    @Test
    public void testInParts() throws Throwable
    {
        SharedRows.rowsOfAPart = 50;
        Random random = new Random(11);
        createTableOfRows();
        createRowIndex();
        Set<Integer> withA = new HashSet<>();
        Set<Integer> withB = new HashSet<>();
        for (int i = 0; i < 4; i++)
        {
            Set<Integer> written = i % 2 == 0 ? withA : withB;
            for (int row = 0; row < 300 * (i + 1); row++)
            {
                int id = random.nextInt(3000);
                written.add(id);
                execute("UPDATE %s SET " + (i % 2 == 0 ? "a" : "b") + " = 1 WHERE id = ?", id);
            }
            flush();
        }
        withA.retainAll(withB);
        // each part of a row counts
        long parts = (Long) CassandraMetricsRegistry.Metrics.getGauges((name, metric) -> name.contains("SSTableRowsInParts") && name.contains(currentTable())).values().iterator().next().getValue();
        assertThat(parts).isGreaterThanOrEqualTo(2L * withA.size());
        assertThat(find(BOTH)).isEqualTo(withA.size());
        ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        assertThat(find(BOTH)).isEqualTo(withA.size());
        deleteLists();
        ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        assertThat(find(BOTH)).isEqualTo(withA.size());
    }

    /**
     * The bloom filter of the larger SSTable tells that it doesn't have the rows.
     */
    @Test
    public void testLookupsWithoutSharedRows() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        write("a", 0, 5000, 1);
        Injections.Counter lookups = Injections.newCounter("lookups").add(in(RowKeysReader.Cursor.class, "find", RowKeysReader.Cursor.class)).build();
        Injections.inject(lookups);
        write("b", 5000, 7000, 1);
        assertThat(find(BOTH)).isZero();
        assertThat(lookups.get()).isLessThan(200);
        write("b", 0, 10, 1);
        assertThat(find(BOTH)).isEqualTo(10);
        // one for the first SSTable, which was alone
        assertThat(lists().length).isLessThanOrEqualTo(4);
    }

    @Test
    public void testSearchAfterCreateIndex() throws Throwable
    {
        createTableOfRows();
        write("a", 0, 100, 1);
        write("b", 0, 50, 1);
        slowDownBackground(3000);
        createRowIndex();
        assertThat(find(BOTH)).isEqualTo(50);
    }

    @Test
    public void testSearchAfterImport() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        write("a", 0, 100, 1);
        write("b", 0, 50, 1);
        assertThat(find(BOTH)).isEqualTo(50);
        slowDownBackground(3000);
        importCopies(getCurrentColumnFamilyStore());
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(4);
        assertThat(find(BOTH)).isEqualTo(50);
    }

    /**
     * Adds a copy of each SSTable to the table.
     */
    static void importCopies(ColumnFamilyStore table)
    {
        String name = "copies" + UUID.randomUUID();
        table.snapshotWithoutMemtable(name);
        Set<String> directories = new HashSet<>();
        for (File directory : table.getDirectories().getCFDirectories())
        {
            File snapshot = Directories.getSnapshotDirectory(directory, name);
            if (snapshot.exists())
                directories.add(snapshot.absolutePath());
        }
        assertThat(table.importNewSSTables(directories, false, false, false, false, false, false, true)).isEmpty();
        table.clearSnapshot(name);
    }

    /**
     * Streamed sstables are added while no truncation can begin.
     */
    @Test
    public void testTruncationDoesNotWaitForComparison() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        write("a", 0, 100, 1);
        write("b", 0, 50, 1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Injections.Hold comparison = Injections.newHold("comparison_beside_truncation").add(in(SharedRows.class, "compare", SharedRows.Source.class, Collection.class, SearchLimit.class)).build();
        Injections.inject(comparison);
        AtomicReference<CompletableFuture<Void>> truncation = new AtomicReference<>();
        table.runUnlessTruncated(System.nanoTime(), () -> {
            truncation.set(CompletableFuture.runAsync(table::truncateBlocking));
            Util.spinAssertEquals(true, table::isTruncationWaiting, 30);
            // fails if this waits until the hold gives up
            importCopies(table);
            try
            {
                // the truncation removes the SSTables after this
                comparison.awaitHeld();
            }
            catch (InterruptedException e)
            {
                throw new AssertionError(e);
            }
        });
        comparison.release();
        truncation.get().get(1, TimeUnit.MINUTES);
        assertThat(table.getLiveSSTables()).isEmpty();
        Injections.deleteAll();
        write("a", 0, 100, 1);
        write("b", 0, 50, 1);
        assertThat(find(BOTH)).isEqualTo(50);
    }

    /**
     * A node that starts opens its indexes before the others can ask it.
     */
    @Test
    public void testSearchAfterStartWithoutLists() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        write("a", 0, 100, 1);
        write("b", 0, 50, 1);
        assertThat(find(BOTH)).isEqualTo(50);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        String id = table.metadata().id.toHexString();
        for (boolean hasLists : new boolean[]{ true, false })
        {
            if (!hasLists)
            {
                for (File list : DatabaseDescriptor.getSavedCachesLocation().tryList((dir, name) -> name.startsWith(id) && name.contains("SharedRows")))
                    list.delete();
                slowDownBackground(3000);
            }
            StorageService.instance.setStartingModeUnsafe();
            try
            {
                ReplacedJsonDocumentsTest.openAgain(table, index);
            }
            finally
            {
                StorageService.instance.setNormalModeUnsafe();
            }
            assertThat(find(BOTH)).isEqualTo(50);
        }
    }

    @Test
    public void testFailedImport() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        write("a", 0, 100, 1);
        write("b", 0, 50, 1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableSegments segments = ((JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next()).segments;
        Injections.inject(Injections.newCustom("not_added").add(InvokePointBuilder.newInvokePoint().onClass("org.apache.cassandra.db.lifecycle.Helpers").onMethod("setupOnline").atEntry()).add(ActionBuilder.newActionBuilder().actions().doThrow(RuntimeException.class, "\"not added\"")).build());
        assertThatThrownBy(() -> importCopies(table));
        Injections.deleteAll();
        assertThat(segments.preparedCount()).isEqualTo(0);
        assertThat(find(BOTH)).isEqualTo(50);
    }

    /**
     * Neither of the results is in the table when the other one is compared.
     */
    @Test
    public void testSearchAfterCompactionsThatEndTogether() throws Throwable
    {
        CompactionManager.instance.setConcurrentCompactors(4);
        createTableOfRows();
        createRowIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<List<Descriptor>> compactions = new ArrayList<>();
        Set<Descriptor> before = new HashSet<>();
        for (String column : new String[]{ "a", "b" })
        {
            write(column, 0, 1000, 2);
            write(column, 1, 1000, 2);
            List<Descriptor> inputs = new ArrayList<>();
            for (SSTableReader sstable : table.getLiveSSTables())
            {
                if (before.add(sstable.descriptor))
                    inputs.add(sstable.descriptor);
            }
            compactions.add(inputs);
        }
        assertThat(find(BOTH)).isEqualTo(1000);
        slowDownBackground(3000);
        Injections.inject(Injections.newBarrier("together", 2, false).add(in(SharedRows.class, "compare", SharedRows.Source.class, Collection.class, SearchLimit.class)).build());
        List<Future<?>> ends = new ArrayList<>();
        for (List<Descriptor> inputs : compactions)
            ends.add(CompactionManager.instance.submitUserDefined(table, inputs, CompactionManager.NO_GC));
        FBUtilities.waitOnFutures(ends);
        assertThat(table.getLiveSSTables()).hasSize(2);
        assertThat(find(BOTH)).isEqualTo(1000);
    }

    /**
     * The sort columns of the rows are in two memtables.
     */
    @Test
    public void testSortDuringFlush() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        for (int id = 0; id < 20; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?)", id, id % 2, id);
        Injections.inject(Injections.newPause("slow_flush", 5000).add(in(SSTableSegments.class, "prepare")).build());
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        CompletableFuture<Void> flushed = CompletableFuture.runAsync(this::flush);
        Util.spinAssertEquals(1, () -> table.getTracker().getView().flushingMemtables.size(), 10);
        execute("UPDATE %s SET b = 30 WHERE id = 0");
        execute("UPDATE %s SET b = -1 WHERE id = 7");
        String sorted = "SELECT id FROM %s WHERE expr(" + index + ", '{\"sort\": {\"a\": 1, \"b\": 1}}') LIMIT 12";
        assertRows(execute(sorted), row(2), row(4), row(6), row(8), row(10), row(12), row(14), row(16), row(18), row(0), row(7), row(1));
        assertThat(table.getTracker().getView().flushingMemtables).hasSize(1);
        assertThat(flushed).isNotDone();
        flushed.join();
    }

    /**
     * As when SSTables come in a way that the index hears of too late.
     */
    @Test
    public void testSearchesDuringLongComparison() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        // a comparison that a search waits for can have begun with any of the flushes
        long start = System.nanoTime();
        write("a", 0, 100, 1);
        write("a", 1000, 1001, 1);
        slowDownBackground(5000);
        Injections.inject(Injections.newCustom("not_prepared").add(in(SSTableSegments.class, "compareShared")).add(ActionBuilder.newActionBuilder().actions().doReturn("")).build());
        Injections.Counter looks = Injections.newCounter("looks").add(in(JsonIndexGroup.class, "waitForComparison")).build();
        Injections.inject(looks);
        write("b", 0, 100, 2);
        assertRefused();
        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)).isGreaterThan(800);
        // the others don't keep their threads for as long again
        looks.reset();
        assertRefused();
        assertThat(looks.get()).isOne();
        // its SSTable shares no rows with others that have the partition
        assertRows(execute("SELECT id FROM %s WHERE id = 1000 AND expr(" + index + ", '{\"filter\": {\"a\": 1}}')"), row(1000));
        Util.spinAssertEquals(50, () -> {
            try
            {
                return find(BOTH);
            }
            catch (Throwable t)
            {
                return -1;
            }
        }, 30);
    }

    /**
     * That the rows of the memtable are compared ahead only saves time, so a search doesn't fail for it.
     */
    @Test
    public void testSearchDuringComparisonOfTheMemtable() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        write("a", 0, 100, 1);
        assertThat(find("{\"filter\": {\"a\": 1}}")).isEqualTo(100);
        Injections.Hold memtable = Injections.newHold("comparison_of_memtable").add(in(JsonIndexGroup.class, "compareMemtablesNow")).build();
        Injections.inject(memtable, Injections.newCustom("not_prepared").add(in(SSTableSegments.class, "compareShared")).add(ActionBuilder.newActionBuilder().actions().doReturn("")).build());
        for (int id = 0; id < 4200; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        memtable.awaitHeld();
        // longer than a search waits
        Thread.sleep(1200);
        flush();
        assertThat(find(BOTH)).isEqualTo(100);
        memtable.release();
    }

    /**
     * The threads that compare SSTables are busy with another table, but nothing is left to compare in this one when the last SSTable comes.
     */
    @Test
    public void testSearchAfterFlushesWhileThreadsAreBusy() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        CountDownLatch end = new CountDownLatch(1);
        int threads = SharedRows.comparer.getMaximumPoolSize();
        for (int i = 0; i < threads; i++)
            SharedRows.comparer.execute(() -> Uninterruptibles.awaitUninterruptibly(end));
        try
        {
            Util.spinAssertEquals(threads, () -> SharedRows.comparer.getActiveTaskCount(), 10);
            write("a", 0, 100, 1);
            write("b", 0, 50, 1);
            assertThat(SharedRows.comparer.getPendingTaskCount()).isZero();
            assertThat(find(BOTH)).isEqualTo(50);
        }
        finally
        {
            end.countDown();
        }
    }

    /**
     * Some of the SSTables have only rows of another node, as when all nodes share them. They are compared when a search looks into them.
     */
    @Test
    public void testSSTablesOfAnotherNode() throws Throwable
    {
        // this node has the tokens up to 0
        setTokens(0, Long.MAX_VALUE);
        createTableOfRows();
        createRowIndex();
        int[] ofNode = { 0, 0 };
        for (String column : new String[]{ "a", "b" })
        {
            for (boolean isOwn : new boolean[]{ true, false })
            {
                for (int id = 0; id < 100; id++)
                {
                    if (tokenOf(id) <= 0 != isOwn)
                        continue;
                    execute("UPDATE %s SET " + column + " = 1 WHERE id = ?", id);
                    ofNode[isOwn ? 0 : 1]++;
                }
                flush();
            }
        }
        String select = "SELECT id FROM %s WHERE expr(" + index + ", '" + BOTH + "')";
        assertThat(execute(select + " AND token(id) <= 0").size()).isEqualTo(ofNode[0] / 2);
        assertThat(areCompared(true)).isTrue();
        assertThat(areCompared(false)).isFalse();

        // the node gets the other range
        setTokens(0);
        assertThat(execute(select + " AND token(id) > 0").size()).isEqualTo(ofNode[1] / 2);
        assertThat(areCompared(false)).isTrue();
        assertThat(execute(select).size()).isEqualTo(100);
    }

    /**
     * A node with many tokens has an SSTable in its ranges if one of them overlaps it.
     */
    @Test
    public void testSSTablesInManyRanges() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        for (int id = 0; id < 20; id++)
            write("a", id, id + 1 + id % 3, 1);
        JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
        Random random = new Random(1);
        int[] counts = new int[2];
        for (int i = 0; i < 500; i++)
        {
            List<Range<Token>> some = new ArrayList<>();
            for (int count = 1 + random.nextInt(8); count > 0; count--)
            {
                long left = random.nextLong();
                some.add(new Range<>(new Murmur3Partitioner.LongToken(left), new Murmur3Partitioner.LongToken(left + (random.nextLong() >>> 4))));
            }
            List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>();
            for (Range<Token> range : Range.normalize(some))
                ranges.add(Range.makeRowRange(range));
            for (SSTableSegment segment : group.segments.open())
            {
                boolean overlaps = ranges.stream().anyMatch(segment::overlaps);
                assertThat(segment.overlapsAny(ranges)).isEqualTo(overlaps);
                counts[overlaps ? 1 : 0]++;
            }
        }
        assertThat(counts[0]).isPositive();
        assertThat(counts[1]).isPositive();
    }

    /**
     * A search of all that is on the node gets the rows of the other one, too.
     */
    @Test
    public void testSearchOfSSTablesOfAnotherNode() throws Throwable
    {
        setTokens(Long.MIN_VALUE + 1, Long.MAX_VALUE);
        createTableOfRows();
        createRowIndex();
        write("a", 0, 100, 1);
        write("b", 0, 50, 1);
        assertThat(areCompared(false)).isFalse();
        assertThat(find(BOTH)).isEqualTo(50);
        // and again with a new one
        write("b", 50, 100, 1);
        assertThat(find(BOTH)).isEqualTo(100);
    }

    /**
     * The background looks at all rows of an SSTable, also if the node has only some of the tokens, as it gets others without another look.
     */
    @Test
    public void testSortAfterNodeGetsMoreTokens() throws Throwable
    {
        setTokens(0, Long.MAX_VALUE);
        createTableOfRows();
        createRowIndex();
        for (String column : new String[]{ "a", "b" })
        {
            for (int id = 0; id < 4000; id++)
                execute("INSERT INTO %s (id, " + column + ") VALUES (?, ?)", id, id);
            flush();
        }
        // not enough to look up which rows have their place in the other SSTable
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 200_000))
        {
            Util.spinAssertEquals(true, () -> isAnswered("AND token(id) <= 0"), 15);
            setTokens(0);
            Util.spinAssertEquals(true, () -> isAnswered(""), 15);
        }
    }

    private boolean isAnswered(String range)
    {
        try
        {
            return executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) " + range + " LIMIT 3", "{\"sort\": {\"a\": 1}}").size() == 3;
        }
        catch (ExpensiveSearch | SearchTooExpensiveException e)
        {
            return false;
        }
    }

    /**
     * @return whether the SSTables with tokens up to 0, or the others, are compared with each other
     */
    private boolean areCompared(boolean isUpToZero)
    {
        JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
        List<SSTableSegment> segments = new ArrayList<>();
        for (SSTableSegment segment : group.segments.open())
        {
            if (segment.lastToken() <= 0 == isUpToZero)
                segments.add(segment);
        }
        assertThat(segments).hasSizeGreaterThan(1);
        return group.segments.sharedRows.areCompared(segments);
    }

    /**
     * The same with an SSTable that has to be compared. That others had the threads for longer than a search waits doesn't count.
     */
    @Test
    public void testSearchAfterComparisonHasWaitedForThreads() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        write("a", 0, 100, 1);
        CountDownLatch end = new CountDownLatch(1);
        int threads = SharedRows.comparer.getMaximumPoolSize();
        for (int i = 0; i < threads; i++)
            SharedRows.comparer.execute(() -> Uninterruptibles.awaitUninterruptibly(end));
        try
        {
            Util.spinAssertEquals(threads, () -> SharedRows.comparer.getActiveTaskCount(), 10);
            Injections.Counter looks = Injections.newCounter("looks").add(in(JsonIndexGroup.class, "waitForComparison")).build();
            Injections.inject(looks, Injections.newCustom("not_prepared").add(in(SSTableSegments.class, "compareShared")).add(ActionBuilder.newActionBuilder().actions().doReturn("")).build());
            write("b", 0, 50, 1);
            assertThat(SharedRows.comparer.getPendingTaskCount()).isOne();
            Thread.sleep(1500);
            CompletableFuture<Void> ended = CompletableFuture.runAsync(() -> {
                Util.spinAssertEquals(true, () -> looks.get() > 1, 10);
                end.countDown();
            });
            assertThat(find(BOTH)).isEqualTo(50);
            ended.join();
        }
        finally
        {
            end.countDown();
        }
    }

    /**
     * The SSTables from before the start are compared already, also if the writes of the commit log are flushed before the index has opened them.
     */
    @Test
    public void testFlushBeforeSavedListsAreLoaded() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        write("a", 0, 100, 1);
        write("b", 0, 50, 1);
        assertThat(find(BOTH)).isEqualTo(50);
        waitForComparisons();
        for (int id = 50; id < 60; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        Injections.Counter comparisons = Injections.newCounter("comparisons").add(in(SSTableSegment.class, "overlapRowRange", SSTableSegment.class)).build();
        Injections.inject(comparisons);
        ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        assertThat(find(BOTH)).isEqualTo(60);
        waitForComparisons();
        // of the new one with each of the others
        assertThat(comparisons.get()).isEqualTo(2);
    }

    private void assertRefused()
    {
        assertThatThrownBy(() -> find(BOTH)).isInstanceOf(RowsNotComparedException.class);
    }

    /**
     * Only the comparison reads all row keys of an SSTable.
     */
    @Test
    public void testDamageFoundByComparison() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        write("a", 0, 5000, 1);
        write("b", 0, 5000, 10);
        assertThat(find(BOTH)).isEqualTo(500);
        deleteLists();
        damageRowKeys(true, false);
        Injections.Counter builds = countBuilds();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        ReplacedJsonDocumentsTest.openAgain(table, index);
        assertFoundInTheEnd(500);
        waitForBuilds();
        // the first build can find out about the first damage at the same time, and then builds that SSTable as well
        assertThat(builds.get()).isBetween(2L, 3L);
        assertThat(table.indexManager.validateSSTableAttachedIndexes(table.getLiveSSTables(), false, true)).isTrue();
    }

    /**
     * The comparison looks up first which rows of one SSTable can be in the other one.
     */
    @Test
    public void testDamageFoundBeforeAnyRowIsCompared() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        List<Integer> byToken = new ArrayList<>();
        for (int id = 0; id < 4000; id++)
            byToken.add(id);
        byToken.sort(Comparator.comparing(id -> getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(id))));
        for (int i = 0; i < byToken.size(); i += 2)
            execute("UPDATE %s SET a = 1 WHERE id = ?", byToken.get(i));
        flush();
        // more rows within the tokens of the others
        for (int i = 700; i < 3300; i++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", byToken.get(i));
        flush();
        assertThat(find(BOTH)).isEqualTo(1300);
        deleteLists();
        damageRowKeys(true, true);
        ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        // a comparison that fails isn't tried again for some time, but these are built again
        List<String> refusals = new CopyOnWriteArrayList<>();
        Util.spinAssertEquals(1300, () -> {
            try
            {
                return find(BOTH);
            }
            catch (Throwable t)
            {
                refusals.add(String.valueOf(t.getMessage()));
                return -1;
            }
        }, 60);
        assertThat(refusals).noneMatch(message -> message.contains("can't compare its SSTables"));
    }

    /**
     * Whatever is compared meanwhile, the next search starts the builds again. No other one comes, as the other replicas answer them.
     */
    @Test
    public void testSearchAfterStoppedBuildsOfDamagedSegments() throws Throwable
    {
        schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        try
        {
            createTableOfRows();
            createRowIndex();
            write("a", 0, 5000, 1);
            write("b", 0, 5000, 10);
            assertThat(find(BOTH)).isEqualTo(500);
            damageAndStopBuilds();
            Injections.Counter builds = countBuilds();
            write("a", 5000, 5010, 1);
            Util.spinAssertEquals(0, () -> SharedRows.comparer.getActiveTaskCount() + SharedRows.comparer.getPendingTaskCount(), 60);
            waitForBuilds();
            assertThat(builds.get()).isZero();
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            assertThat(table.indexManager.isIndexQueryable(index)).isTrue();
            assertThatThrownBy(() -> find(BOTH)).isInstanceOf(IndexNotAvailableException.class);
            Util.spinAssertEquals(true, () -> table.indexManager.isIndexQueryable(index), 60);
            assertThat(find(BOTH)).isEqualTo(500);
        }
        finally
        {
            schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        }
    }

    /**
     * The lists are brought up to date after the comparison, by another thread.
     */
    @Test
    public void testRebuildOfAnIndexWithListsForSorts() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        write("a", 0, 1000, 1);
        write("b", 0, 1000, 2);
        assertThat(find(BOTH)).isEqualTo(500);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        damageAndStopBuilds();

        slowDownBuildsOfMoreRowsThan(500);
        Injections.Counter builds = countBuilds();
        table.indexManager.rebuildIndexesBlocking(Set.of(index));
        assertThat(find(BOTH)).isEqualTo(500);
        waitForBuilds();
        assertThat(builds.get()).isEqualTo(2);
    }

    private void damageAndStopBuilds() throws Throwable
    {
        damageRowKeys(false, false);
        Injections.inject(stopBuilds());
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        assertThat(table.indexManager.validateSSTableAttachedIndexes(table.getLiveSSTables(), false, true)).isFalse();
        waitForBuilds();
        Injections.deleteAll();
    }

    /** So that the segments of the others are compared before. */
    private static void slowDownBuildsOfMoreRowsThan(int rows) throws Throwable
    {
        Injections.inject(Injections.newCustom("slow_build_" + UUID.randomUUID()).add(in(JsonIndexBuilder.class, "scan", SSTableReader.class, SSTableSegmentWriter.class, long.class))
                                    .add(ActionBuilder.newActionBuilder().conditions().when(Expression.expr("$1.getTotalRows").args().append(" > " + rows + "L"))
                                                      .actions().doAction(Expression.expr("Thread.sleep").args("1000L"))).build());
    }

    private static Injection stopBuilds()
    {
        return Injections.newCustom("stop_" + UUID.randomUUID()).add(in(JsonIndexBuilder.class, "build", SSTableReader.class, long.class))
                         .add(ActionBuilder.newActionBuilder().actions().doThrow(IllegalStateException.class, Expression.quote("stopped"))).build();
    }

    /**
     * @param isReplaced whether only those that open the files again meet the damage
     * @param isEachPage whether only the first page is left
     */
    private void damageRowKeys(boolean isReplaced, boolean isEachPage) throws IOException
    {
        int damaged = 0;
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        for (File file : sstables.iterator().next().descriptor.directory.tryList((dir, name) -> name.endsWith("RowKeys.db")))
        {
            byte[] content = Files.readAllBytes(file.toPath());
            for (int i = isEachPage ? PAGE + 100 : content.length / 2; i < content.length; i += PAGE)
                content[i] ^= 0x55;
            // the old one can be mapped into memory, so it isn't cut
            if (isReplaced)
                Files.delete(file.toPath());
            Files.write(file.toPath(), content, isReplaced ? StandardOpenOption.CREATE_NEW : StandardOpenOption.WRITE);
            damaged++;
        }
        assertThat(damaged).isEqualTo(sstables.size());
    }

    private void assertFoundInTheEnd(int rows)
    {
        Util.spinAssertEquals(rows, () -> {
            try
            {
                return find(BOTH);
            }
            catch (Throwable t)
            {
                return -1;
            }
        }, 60);
    }

    @Test
    public void testListsOfOtherIndexes() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        write("a", 0, 10, 1);
        write("b", 0, 10, 1);
        File directory = DatabaseDescriptor.getSavedCachesLocation();
        String table = getCurrentColumnFamilyStore().metadata().id.toHexString();
        File ofDroppedTable = new File(directory, UUID.randomUUID().toString().replace("-", "") + "-idx-SharedRows-1.rows");
        File ofDroppedIndex = new File(directory, table + "-idx-SharedRows-1.rows");
        assertThat(ofDroppedTable.createFileIfNotExists()).isTrue();
        assertThat(ofDroppedIndex.createFileIfNotExists()).isTrue();
        int before = lists().length;
        ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        assertThat(find(BOTH)).isEqualTo(10);
        assertThat(ofDroppedTable.exists()).isFalse();
        assertThat(ofDroppedIndex.exists()).isFalse();
        assertThat(lists()).hasSize(before - 1);
    }

    /**
     * Each SSTable has rows in all others, so there are many more pairs than SSTables.
     */
    @Test
    public void testFilesOfManySSTables() throws Throwable
    {
        createTableOfRows();
        createRowIndex();
        for (int i = 0; i < 20; i++)
            write(i % 2 == 0 ? "a" : "b", 0, 50, 1);
        assertThat(find(BOTH)).isEqualTo(50);
        assertThat(lists().length).isBetween(1, 20);
        ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        assertThat(find(BOTH)).isEqualTo(50);
        assertThat(lists().length).isBetween(1, 20);
        compact();
        assertThat(find(BOTH)).isEqualTo(50);
        Util.spinAssertEquals(0, () -> lists().length, 30);
    }

    private File[] lists()
    {
        return DatabaseDescriptor.getSavedCachesLocation().tryList((dir, name) -> name.startsWith(getCurrentColumnFamilyStore().metadata().id.toHexString()) && name.contains("SharedRows"));
    }

    private void deleteLists() throws IOException
    {
        for (File file : lists())
            Files.delete(file.toPath());
    }
}
