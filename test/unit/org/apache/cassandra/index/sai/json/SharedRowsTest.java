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
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.index.json.search.RowsNotComparedException;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.RowKeysReader;
import org.apache.cassandra.index.IndexNotAvailableException;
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
    private static final String BOTH = "{\"filter\": {\"a\": 1, \"b\": 1}}";

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @After
    public void restore()
    {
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
     * The comparison of the segments asks for those that are missing, while the first build goes on.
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
        Injection stop = Injections.newCustom("stop_" + UUID.randomUUID()).add(in(JsonIndexBuilder.class, "build", SSTableReader.class, long.class))
                                   .add(ActionBuilder.newActionBuilder().actions().doThrow(IllegalStateException.class, Expression.quote("stopped"))).build();
        Injections.inject(stop);
        index = createIndexAsync("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        waitForAssert(() -> assertThat(table.indexManager.isIndexBuilding(index)).isFalse());
        waitForBuilds();
        assertThatThrownBy(() -> find(BOTH)).isInstanceOf(IndexNotAvailableException.class);
        Injections.deleteAll();

        table.indexManager.rebuildIndexesBlocking(Set.of(index));
        assertThat(find(BOTH)).isEqualTo(500);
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
        long pause = TimeUnit.SECONDS.toMillis(10);
        Injections.inject(Injections.newPause("slow", pause).add(in(SharedRows.class, "compare", SSTableSegment.class, Collection.class, SearchLimit.class)).build());
        AtomicLong nanosToAdd = new AtomicLong();
        AtomicReference<CompletableFuture<Void>> truncation = new AtomicReference<>();
        table.runUnlessTruncated(System.nanoTime(), () -> {
            truncation.set(CompletableFuture.runAsync(table::truncateBlocking));
            Util.spinAssertEquals(true, table::isTruncationWaiting, 30);
            long start = System.nanoTime();
            importCopies(table);
            nanosToAdd.set(System.nanoTime() - start);
        });
        truncation.get().get(1, TimeUnit.MINUTES);
        assertThat(TimeUnit.NANOSECONDS.toMillis(nanosToAdd.get())).isLessThan(pause);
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
        Injections.inject(Injections.newBarrier("together", 2, false).add(in(SharedRows.class, "compare", SSTableSegment.class, Collection.class, SearchLimit.class)).build());
        List<Future<?>> ends = new ArrayList<>();
        for (List<Descriptor> inputs : compactions)
            ends.add(CompactionManager.instance.submitUserDefined(table, inputs, CompactionManager.NO_GC));
        FBUtilities.waitOnFutures(ends);
        assertThat(table.getLiveSSTables()).hasSize(2);
        assertThat(find(BOTH)).isEqualTo(1000);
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
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            for (File file : sstable.descriptor.directory.tryList((dir, name) -> name.endsWith("RowKeys.db")))
            {
                byte[] content = Files.readAllBytes(file.toPath());
                content[content.length / 2] ^= 0x55;
                // the old one can be mapped into memory
                Files.delete(file.toPath());
                Files.write(file.toPath(), content);
            }
        }
        ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        Util.spinAssertEquals(500, () -> {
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
