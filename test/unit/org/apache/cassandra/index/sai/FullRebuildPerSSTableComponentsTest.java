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

package org.apache.cassandra.index.sai;

import java.nio.file.Files;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Without immutable components, a full rebuild of an index deletes the per-SSTable components of its SSTables before it
 * writes them again. The other indexes of the table must not stay queryable without an SSTable they can't load.
 */
public class FullRebuildPerSSTableComponentsTest extends SAITester
{
    private static final int SSTABLES = 8;
    private static final int ROWS_PER_SSTABLE = 100;

    private static volatile boolean holdBuilders;
    private static volatile boolean failFirstBuilder;
    private static final AtomicInteger buildersHeld = new AtomicInteger();

    /**
     * Called by the injected code: holds a builder there while {@link #holdBuilders} is set. With
     * {@link #failFirstBuilder}, only the first builder is held, and it fails once released.
     */
    public static void holdBuilder() throws InterruptedException
    {
        if (!holdBuilders)
            return;
        boolean first = buildersHeld.incrementAndGet() == 1;
        if (failFirstBuilder && !first)
            return;
        while (holdBuilders)
            Thread.sleep(20);
        if (failFirstBuilder)
            throw new RuntimeException("Injected index writer failure");
    }

    @After
    public void release()
    {
        holdBuilders = false;
        failFirstBuilder = false;
        Injections.deleteAll();
    }

    /**
     * While a full rebuild of v has deleted the per-SSTable components of its SSTables, a load of the SSTables (here by
     * the initial build of a new index) can't load them, but w still has them in its view and stays queryable.
     */
    @Test
    public void testOtherIndexStaysQueryableWhenSSTablesAreLoadedDuringAFullRebuild() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int, x int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String v = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String w = createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
        writeSSTables();

        holdBuilders();
        CompletableFuture<Throwable> rebuild = rebuildAsync(cfs, v);
        waitForBuildersHeld();

        // the initial build of x loads the SSTables of the table, and is held once it has
        Injections.Barrier holdSelection = Injections.newBarrier("hold_initial_build_selection", 2, false)
                                                     .add(InvokePointBuilder.newInvokePoint()
                                                                            .onClass(StorageAttachedIndex.class)
                                                                            .onMethod("findNonIndexedSSTables")
                                                                            .atExit())
                                                     .build();
        Injections.inject(holdSelection);
        String x = createIndexAsync("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        waitForAssert(() -> assertEquals(1, holdSelection.getCount()), 60, TimeUnit.SECONDS);
        assertTrue("w serves all its SSTables, and must stay queryable", cfs.indexManager.isIndexQueryable(w));
        assertEquals(SSTABLES * ROWS_PER_SSTABLE, rows("w"));
        holdSelection.countDown();
        holdSelection.disable();

        holdBuilders = false;
        assertNull(rebuild.get(180, TimeUnit.SECONDS));
        Injections.deleteAll();
        waitForAssert(() -> assertTrue(cfs.indexManager.isIndexQueryable(x)), 120, TimeUnit.SECONDS);
        waitForIndexBuildsToSettle();
        assertTrue(cfs.indexManager.isIndexQueryable(v));
        assertTrue("w must still be queryable", cfs.indexManager.isIndexQueryable(w));
        assertEquals(SSTABLES * ROWS_PER_SSTABLE, rows("v"));
        assertEquals(SSTABLES * ROWS_PER_SSTABLE, rows("w"));
    }

    /**
     * Rebuilds of v and w overlap on one SSTable, and the rebuild of v fails in its writer. The rebuild of w waits for
     * the SSTable, which the full rebuild of v holds exclusively, and then builds the per-SSTable components itself.
     */
    @Test
    public void testOverlappingRebuildWhenThePerSSTableComponentsFail() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String v = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String w = createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, v, w) VALUES (0, 0, 0)");
        flush();

        failFirstBuilder = true;
        holdBuilders();
        CompletableFuture<Throwable> rebuildV = rebuildAsync(cfs, v);
        waitForBuildersHeld();
        CompletableFuture<Throwable> rebuildW = rebuildAsync(cfs, w);
        waitForAssert(() -> assertTrue(isBuilderIn("lockForBuild")), 60, TimeUnit.SECONDS);
        holdBuilders = false;

        assertNotNull("the rebuild of v must fail", rebuildV.get(60, TimeUnit.SECONDS));
        assertNull(rebuildW.get(60, TimeUnit.SECONDS));
        assertTrue(cfs.indexManager.isIndexQueryable(w));
        assertEquals(1, rows("w"));
        Injections.deleteAll();
        waitForIndexBuildsToSettle();

        cfs.indexManager.rebuildIndexesBlocking(Set.of(v, w));
        assertTrue(cfs.indexManager.isIndexQueryable(w));
        assertEquals(1, rows("w"));
    }

    private static boolean isBuilderIn(String method)
    {
        for (StackTraceElement[] frames : Thread.getAllStackTraces().values())
            for (StackTraceElement frame : frames)
                if (frame.getClassName().equals(StorageAttachedIndexBuilder.class.getName()) && frame.getMethodName().equals(method))
                    return true;
        return false;
    }

    /**
     * The rebuild of w has built its SSTable, and before the rebuild completes, a rebuild of v deletes the per-SSTable
     * components and fails, and the SSTable is loaded again. w keeps the SSTable.
     */
    @Test
    public void testRebuildCompletingAfterItsSSTableIsLoadedAgain() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String v = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String w = createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, v, w) VALUES (0, 0, 0)");
        flush();

        // Hold the rebuild of w once its builder is done
        Injections.Barrier holdW = holdEndOfBuild();
        CompletableFuture<Throwable> rebuildW = rebuildAsync(cfs, w);
        waitForAssert(() -> assertEquals(1, holdW.getCount()), 60, TimeUnit.SECONDS);
        holdW.disable();

        // A rebuild of v deletes the per-SSTable components and fails
        failFirstBuilder = true;
        holdBuilders();
        CompletableFuture<Throwable> rebuildV = rebuildAsync(cfs, v);
        waitForBuildersHeld();
        holdBuilders = false;
        assertNotNull("the rebuild of v must fail", rebuildV.get(60, TimeUnit.SECONDS));

        // An operation that has taken the SSTable out of the live set aborts, which loads it again
        LifecycleTransaction compaction = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION);
        assertNotNull(compaction);
        compaction.originals().forEach(compaction::obsolete);
        compaction.checkpoint();
        compaction.abort();
        assertFalse(rebuildW.isDone());

        holdW.countDown();
        assertNull(rebuildW.get(60, TimeUnit.SECONDS));
        assertTrue(cfs.indexManager.isIndexQueryable(w));
        assertEquals(1, rows("w"));
    }

    /**
     * A truncate stops a full rebuild of v inside its writer: the rebuild ends quietly and v stays queryable.
     */
    @Test
    public void testRebuildStoppedByTruncate() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String v = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        writeSSTables();

        holdBuilders();
        CompletableFuture<Throwable> rebuild = rebuildAsync(cfs, v);
        waitForBuildersHeld();
        CompletableFuture<Void> truncate = CompletableFuture.runAsync(cfs::truncateBlocking);
        waitForAssert(() -> assertTrue(CompactionManager.instance.active.getTableOperations()
                                                                       .stream()
                                                                       .anyMatch(op -> op.getProgress().operationType() == OperationType.INDEX_BUILD
                                                                                       && op.isStopRequested())),
                      60, TimeUnit.SECONDS);
        holdBuilders = false;

        truncate.get(60, TimeUnit.SECONDS);
        assertNull(rebuild.get(60, TimeUnit.SECONDS));
        assertTrue(cfs.indexManager.isIndexQueryable(v));
        assertFalse(cfs.indexManager.needsFullRebuild(v));
        execute("INSERT INTO %s (k, v, w) VALUES (0, 0, 0)");
        assertEquals(1, rows("v"));
    }

    /**
     * The initial build of a new index finds the per-SSTable components of an SSTable corrupt as it loads the SSTables,
     * and builds them again: that doesn't fail the build.
     */
    @Test
    public void testInitialBuildRepairingCorruptPerSSTableComponents() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, x int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, v, x) VALUES (0, 0, 0)");
        flush();
        corruptIndexComponent(IndexComponentType.GROUP_META, CorruptionType.TRUNCATED_HEADER);
        StorageAttachedIndexGroup.getIndexGroup(cfs).reset();

        String x = createIndexAsync("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        waitForAssert(() -> assertFalse(cfs.indexManager.isIndexBuilding(x)), 60, TimeUnit.SECONDS);
        assertTrue(cfs.indexManager.isIndexQueryable(x));
        assertEquals(1, execute("SELECT k FROM %s WHERE x = 0").size());
    }

    private static CompletableFuture<Throwable> rebuildAsync(ColumnFamilyStore cfs, String index)
    {
        return CompletableFuture.supplyAsync(() -> {
            try
            {
                cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(index));
                return null;
            }
            catch (Throwable t)
            {
                return t;
            }
        });
    }

    /**
     * The index of an SSTable that is flushed during a rebuild fails to load. The rebuild doesn't have the SSTable, and must
     * not make the index queryable without it.
     */
    @Test
    public void testRebuildDuringWhichAFlushedSSTableFailsToLoad() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String v = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();

        Injections.Barrier holdBuild = holdEndOfBuild();
        CompletableFuture<Throwable> rebuild = rebuildAsync(cfs, v);
        waitForAssert(() -> assertEquals(1, holdBuild.getCount()), 60, TimeUnit.SECONDS);
        holdBuild.disable();
        flushWithFailure(SSTableIndex.class, "createSearchableIndex");
        holdBuild.countDown();

        assertNotNull(rebuild.get(60, TimeUnit.SECONDS));
        assertFalse(cfs.indexManager.isIndexQueryable(v));

        Injections.deleteAll();
        cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(v));
        assertEquals(2, rows("v"));
    }

    /**
     * As above, for the initial build of an index.
     */
    @Test
    public void testInitialBuildDuringWhichAFlushedSSTableFailsToLoad() throws Throwable
    {
        testInitialBuildDuringWhichAFlushFails(SSTableIndex.class, "createSearchableIndex");
    }

    /**
     * As above, for an SSTable that loses its per-SSTable components, as they can't be opened.
     */
    @Test
    public void testInitialBuildDuringWhichAFlushedSSTableLosesItsComponents() throws Throwable
    {
        testInitialBuildDuringWhichAFlushFails(SSTableContext.class, "create");
    }

    private void testInitialBuildDuringWhichAFlushFails(Class<?> clazz, String method) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();

        Injections.Barrier holdBuild = holdEndOfBuild();
        String v = createIndexAsync("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        waitForAssert(() -> assertEquals(1, holdBuild.getCount()), 60, TimeUnit.SECONDS);
        holdBuild.disable();
        flushWithFailure(clazz, method);
        holdBuild.countDown();

        waitForIndexBuilds(v);
        assertFalse(cfs.indexManager.isIndexQueryable(v));

        Injections.deleteAll();
        cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(v));
        assertEquals(2, rows("v"));
    }

    /**
     * The build of the index of an imported SSTable fails during the initial build of the index.
     */
    @Test
    public void testInitialBuildDuringWhichTheBuildOfAnImportedSSTableFails() throws Throwable
    {
        File saved = createTableWithSavedSSTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Injections.Barrier holdBuild = holdEndOfBuild();
        String v = createIndexAsync("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        waitForAssert(() -> assertEquals(1, holdBuild.getCount()), 60, TimeUnit.SECONDS);
        holdBuild.disable();
        Injections.inject(newFailureOnEntry("fail_build", StorageAttachedIndexWriter.class, "startPartition", RuntimeException.class));
        assertThatThrownBy(() -> importSSTable(cfs, saved)).hasStackTraceContaining("Injected failure!");
        holdBuild.countDown();

        waitForIndexBuilds(v);
        assertFalse(cfs.indexManager.isIndexQueryable(v));

        Injections.deleteAll();
        cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(v));
        assertEquals(2, rows("v"));
    }

    /**
     * An SSTable is imported, and its index is still being built when the initial build looks for a flushed SSTable that
     * failed to load at first.
     */
    @Test
    public void testInitialBuildDuringImport() throws Throwable
    {
        File saved = createTableWithSavedSSTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Injections.Barrier holdBuild = holdEndOfBuild();
        String v = createIndexAsync("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        waitForAssert(() -> assertEquals(1, holdBuild.getCount()), 60, TimeUnit.SECONDS);
        holdBuild.disable();
        Injection failure = newFailureOnEntry("fail_load", SSTableIndex.class, "createSearchableIndex", RuntimeException.class);
        Injections.inject(failure);
        execute("INSERT INTO %s (k, v) VALUES (2, 0)");
        flush();
        failure.disable();

        holdBuilders();
        CompletableFuture<Void> load = CompletableFuture.runAsync(() -> importSSTable(cfs, saved));
        waitForBuildersHeld();
        holdBuild.countDown();
        Thread.sleep(3000);
        assertTrue(cfs.indexManager.isIndexBuilding(v));
        assertFalse(cfs.indexManager.isIndexQueryable(v));
        holdBuilders = false;
        load.get(60, TimeUnit.SECONDS);

        waitForIndexQueryable(v);
        assertEquals(3, rows("v"));
    }

    /** Creates a table with one SSTable, and returns the directory of the files of another one. */
    private File createTableWithSavedSSTable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        execute("INSERT INTO %s (k, v) VALUES (1, 0)");
        flush();
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        File saved = new File(Files.createTempDirectory("saved"));
        saved.deleteRecursiveOnExit();
        for (Component component : sstable.components())
            Files.copy(sstable.descriptor.fileFor(component).toPath(), saved.toPath().resolve(sstable.descriptor.fileFor(component).name()));
        truncate(false);
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();
        return saved;
    }

    private static void importSSTable(ColumnFamilyStore cfs, File saved)
    {
        for (File file : saved.tryList())
            FileUtils.copyToDirectoryWithConfirm(file, cfs.getDirectories().getDirectoryForNewSSTables());
        cfs.loadNewSSTables();
    }

    /** Holds an index build once its builder is done. */
    private static Injections.Barrier holdEndOfBuild() throws Throwable
    {
        Injections.Barrier barrier = Injections.newBarrier("hold_end_of_build", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint()
                                                                      .onClass(StorageAttachedIndexBuilder.class)
                                                                      .onMethod("build")
                                                                      .atExit())
                                               .build();
        Injections.inject(barrier);
        return barrier;
    }

    private void flushWithFailure(Class<?> clazz, String method) throws Throwable
    {
        Injections.inject(newFailureOnEntry("fail_load", clazz, method, RuntimeException.class));
        execute("INSERT INTO %s (k, v) VALUES (1, 0)");
        flush();
    }

    /** Holds the index builders inside their writer, once they have deleted the components they rebuild. */
    private void holdBuilders() throws Throwable
    {
        buildersHeld.set(0);
        holdBuilders = true;
        Injections.inject(Injections.newCustom("hold_builders_" + System.nanoTime())
                                    .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexWriter.class).onMethod("startPartition"))
                                    .add(ActionBuilder.newActionBuilder()
                                                      .actions()
                                                      .doAction(Expression.expr(FullRebuildPerSSTableComponentsTest.class.getName())
                                                                          .method("holdBuilder")
                                                                          .args()))
                                    .build());
    }

    private void waitForBuildersHeld()
    {
        waitForAssert(() -> assertThat(buildersHeld.get()).isGreaterThan(0), 120, TimeUnit.SECONDS);
    }

    private void waitForIndexBuildsToSettle()
    {
        waitForAssert(() -> assertThat(CompactionManager.instance.active.getTableOperations()
                                                                       .stream()
                                                                       .filter(op -> op.getProgress().operationType() == OperationType.INDEX_BUILD)
                                                                       .count()).isZero(),
                      120, TimeUnit.SECONDS);
    }

    private void writeSSTables()
    {
        for (int s = 0; s < SSTABLES; s++)
        {
            for (int k = s * ROWS_PER_SSTABLE; k < (s + 1) * ROWS_PER_SSTABLE; k++)
                execute("INSERT INTO %s (k, v, w) VALUES (?, ?, ?)", k, k % 2, k % 2);
            flush();
        }
    }

    private int rows(String column)
    {
        return execute("SELECT k FROM %s WHERE " + column + " = 0").size() + execute("SELECT k FROM %s WHERE " + column + " = 1").size();
    }
}
