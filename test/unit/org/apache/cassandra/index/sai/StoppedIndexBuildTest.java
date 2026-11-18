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

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import com.google.common.base.Predicates;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * A stopped index build must fail, whatever point the stop reaches it at: in particular before the build of an SSTable
 * has a writer (before its first key, between two SSTables, or while it waits for the other builds of the SSTable).
 * A full rebuild has removed its SSTables from the index's view, so a stopped rebuild that ended as a success would
 * leave the index queryable without the SSTables it hadn't rebuilt yet.
 */
public class StoppedIndexBuildTest extends SAITester
{
    private static final int SSTABLES = 8;
    private static final int ROWS_PER_SSTABLE = 100;
    /**
     * A build splits its SSTables by size between at most concurrent_compactors builders. The tests that hold a builder
     * between two SSTables need two or more SSTables per builder.
     */
    private static final int CONCURRENT_COMPACTORS = 2;

    private static int concurrentCompactors;

    private static volatile boolean holdBuilders;
    private static volatile boolean holdFirstBuilderOnly;
    private static final AtomicInteger buildersHeld = new AtomicInteger();

    /** called by the injected code: holds a builder there while {@link #holdBuilders} is set */
    public static void holdBuilder() throws InterruptedException
    {
        if (!holdBuilders)
            return;
        if (buildersHeld.getAndIncrement() > 0 && holdFirstBuilderOnly)
            return;
        while (holdBuilders)
            Thread.sleep(20);
    }

    @BeforeClass
    public static void setConcurrentCompactors()
    {
        concurrentCompactors = DatabaseDescriptor.getConcurrentCompactors();
        DatabaseDescriptor.setConcurrentCompactors(CONCURRENT_COMPACTORS);
    }

    @AfterClass
    public static void restoreConcurrentCompactors()
    {
        if (concurrentCompactors > 0)
            DatabaseDescriptor.setConcurrentCompactors(concurrentCompactors);
    }

    @After
    public void release() throws Throwable
    {
        holdBuilders = false;
        holdFirstBuilderOnly = false;
        Injections.deleteAll();
    }

    @Test
    public void testFullRebuildStoppedBeforeTheWriterOfItsFirstSSTable() throws Throwable
    {
        testFullRebuildStopped("indexSSTable", true);
        testFullRebuildStopped("indexSSTable", false);
    }

    @Test
    public void testFullRebuildStoppedBetweenTwoSSTables() throws Throwable
    {
        // the stop is seen at the start of the next SSTable
        testFullRebuildStopped("completeSSTable", true);
        testFullRebuildStopped("completeSSTable", false);
    }

    /**
     * @param holdAt the method of StorageAttachedIndexBuilder at the start of which the builders are held when the stop
     *               comes
     * @param nodetoolStop nodetool stop INDEX_BUILD, or the interrupt of the operations of the table that a cleanup (or
     *                     a scrub, nodetool compact...) issues
     */
    private void testFullRebuildStopped(String holdAt, boolean nodetoolStop) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String v = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
        writeSSTables();
        assertEquals(SSTABLES * ROWS_PER_SSTABLE, rows("v"));

        holdBuilders(holdAt);
        CompletableFuture<Throwable> rebuild = rebuildAsync(cfs, v);
        waitForBuildersHeld();
        stop(cfs, nodetoolStop);
        holdBuilders = false;

        Throwable failure = rebuild.get(180, TimeUnit.SECONDS);
        String label = "held at " + holdAt + ", " + (nodetoolStop ? "nodetool stop" : "interrupted");
        assertNotNull(label + ": the stopped rebuild must fail", failure);
        assertFalse(label + ": the index must not be queryable without the SSTables the rebuild didn't reach",
                    cfs.indexManager.isIndexQueryable(v));
        Injections.deleteAll();

        // a rebuild brings it back, once the other builders of the stopped one are done
        waitForIndexBuildsToSettle();
        cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(v));
        assertTrue(cfs.indexManager.isIndexQueryable(v));
        assertEquals(SSTABLES * ROWS_PER_SSTABLE, rows("v"));
    }

    /**
     * A full rebuild that waits for the build lock of an SSTable (here held by the initial build of another index) and
     * is stopped meanwhile must fail too.
     */
    @Test
    public void testFullRebuildStoppedWhileWaitingForTheBuildLock() throws Throwable
    {
        for (boolean nodetoolStop : new boolean[]{ true, false })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
            disableCompaction();
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            String v = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            writeSSTables();

            // the initial build of w holds the (shared) build lock of an SSTable (only one builder of it is held, so
            // that the index build executor has threads left for the rebuild)
            holdFirstBuilderOnly = true;
            holdBuilders("completeSSTable");
            String w = createIndexAsync("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
            waitForBuildersHeld();

            // the full rebuild of v waits for it (it takes the lock exclusively)
            CompletableFuture<Throwable> rebuild = rebuildAsync(cfs, v);
            Thread.sleep(3000);
            stop(cfs, nodetoolStop);
            Throwable failure = rebuild.get(180, TimeUnit.SECONDS);
            holdBuilders = false;
            waitForIndexBuilds(KEYSPACE, w);

            String label = nodetoolStop ? "nodetool stop" : "interrupted";
            assertNotNull(label + ": the stopped rebuild must fail", failure);
            assertFalse(label + ": v must not be queryable without the SSTables its rebuild didn't reach",
                        cfs.indexManager.isIndexQueryable(v));
            Injections.deleteAll();
            holdFirstBuilderOnly = false;

            waitForIndexBuildsToSettle();
            cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(v));
            assertTrue(cfs.indexManager.isIndexQueryable(v));
            assertEquals(SSTABLES * ROWS_PER_SSTABLE, rows("v"));
        }
    }

    /**
     * A truncate stops a full rebuild: the rebuild fails, as any stop, and a new rebuild makes the index right.
     */
    @Test
    public void testFullRebuildStoppedByATruncate() throws Throwable
    {
        // before the writer of an SSTable, between two SSTables, and while writing (the writer aborts)
        for (String holdAt : new String[]{ "indexSSTable", "completeSSTable", "indexPartitions" })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
            disableCompaction();
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            String v = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
            writeSSTables();

            holdBuilders(holdAt);
            CompletableFuture<Throwable> rebuild = rebuildAsync(cfs, v);
            waitForBuildersHeld();
            truncateWhileBuildersAreHeld(cfs);

            assertNotNull("held at " + holdAt + ": the rebuild stopped by the truncate must fail", rebuild.get(180, TimeUnit.SECONDS));
            Injections.deleteAll();
            waitForIndexBuildsToSettle();
            cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(v));
            assertTrue("held at " + holdAt + ": v must be queryable", cfs.indexManager.isIndexQueryable(v));
            assertEquals(0, rows("v"));
            assertIndexesWorkAfterTheTruncate(cfs);
        }
    }

    /**
     * A truncate stops a full rebuild that started before a schema change of the table.
     */
    @Test
    public void testFullRebuildStoppedByATruncateAfterASchemaChange() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String v = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
        writeSSTables();

        holdBuilders("indexPartitions");
        CompletableFuture<Throwable> rebuild = rebuildAsync(cfs, v);
        waitForBuildersHeld();
        alterTable("ALTER TABLE %s WITH comment = 'altered'");
        truncateWhileBuildersAreHeld(cfs);

        assertNotNull("the rebuild stopped by the truncate must fail", rebuild.get(180, TimeUnit.SECONDS));
        Injections.deleteAll();
        waitForIndexBuildsToSettle();
        cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(v));
        assertEquals(0, rows("v"));
        assertIndexesWorkAfterTheTruncate(cfs);
    }

    /**
     * A full rebuild of v stopped inside its writer leaves its SSTables without per-SSTable components; when they are
     * loaded again, w can't load them and doesn't stay queryable without them.
     */
    @Test
    public void testSSTablesLoadedAgainAfterAStoppedFullRebuild() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String v = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String w = createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
        writeSSTables();

        holdBuilders("indexPartitions");
        CompletableFuture<Throwable> rebuild = rebuildAsync(cfs, v);
        waitForBuildersHeld();
        stop(cfs, true);
        holdBuilders = false;
        assertNotNull("the stopped rebuild must fail", rebuild.get(180, TimeUnit.SECONDS));
        Injections.deleteAll();
        waitForIndexBuildsToSettle();
        assertFalse(cfs.indexManager.isIndexQueryable(v));

        // an operation that has read all of the SSTables (and so taken them out of the live set) aborts
        LifecycleTransaction compaction = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION);
        assertNotNull(compaction);
        compaction.originals().forEach(compaction::obsolete);
        compaction.checkpoint();
        compaction.abort();
        assertThat(cfs.getLiveSSTables()).hasSize(SSTABLES);

        assertTrue("w must not be queryable without some of its SSTables",
                   !cfs.indexManager.isIndexQueryable(w) || rows("w") == SSTABLES * ROWS_PER_SSTABLE);

        // rebuilding them brings them back
        cfs.indexManager.rebuildIndexesBlocking(Set.of(v, w));
        assertTrue(cfs.indexManager.isIndexQueryable(v));
        assertTrue(cfs.indexManager.isIndexQueryable(w));
        assertEquals(SSTABLES * ROWS_PER_SSTABLE, rows("v"));
        assertEquals(SSTABLES * ROWS_PER_SSTABLE, rows("w"));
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

        holdBuilders("indexPartitions");
        CompletableFuture<Throwable> rebuild = rebuildAsync(cfs, v);
        waitForBuildersHeld();

        // the initial build of x loads the SSTables of the table, and then waits for the index build threads
        String x = createIndexAsync("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        waitForAssert(() -> assertTrue(cfs.indexManager.isIndexBuilding(x)), 120, TimeUnit.SECONDS);
        Thread.sleep(1000);
        assertTrue("w serves all its SSTables, and must stay queryable", cfs.indexManager.isIndexQueryable(w));
        assertEquals(SSTABLES * ROWS_PER_SSTABLE, rows("w"));

        holdBuilders = false;
        assertThat(rebuild.get(180, TimeUnit.SECONDS)).isNull();
        Injections.deleteAll();
        waitForAssert(() -> assertTrue(cfs.indexManager.isIndexQueryable(x)), 120, TimeUnit.SECONDS);
        waitForIndexBuildsToSettle();
        assertTrue(cfs.indexManager.isIndexQueryable(v));
        assertTrue("w must still be queryable", cfs.indexManager.isIndexQueryable(w));
        assertEquals(SSTABLES * ROWS_PER_SSTABLE, rows("v"));
        assertEquals(SSTABLES * ROWS_PER_SSTABLE, rows("w"));
    }

    private void truncateWhileBuildersAreHeld(ColumnFamilyStore cfs) throws Exception
    {
        CompletableFuture<Void> truncate = CompletableFuture.runAsync(cfs::truncateBlockingWithoutSnapshot);
        // the truncate waits for the index builds it stops, so they are released once it has stopped them
        waitForAssert(() -> assertThat(indexBuilds()).isNotEmpty().allMatch(TableOperation::isStopRequested), 120, TimeUnit.SECONDS);
        holdBuilders = false;
        truncate.get(180, TimeUnit.SECONDS);
        assertThat(indexBuilds()).isEmpty();
        assertThat(cfs.getLiveSSTables()).isEmpty();
    }

    private static List<TableOperation> indexBuilds()
    {
        return CompactionManager.instance.active.getTableOperations()
                                                .stream()
                                                .filter(op -> op.getProgress().operationType() == OperationType.INDEX_BUILD)
                                                .collect(Collectors.toList());
    }

    private void assertIndexesWorkAfterTheTruncate(ColumnFamilyStore cfs)
    {
        for (int k = 0; k < ROWS_PER_SSTABLE; k++)
            execute("INSERT INTO %s (k, v, w) VALUES (?, ?, ?)", k, k % 2, k % 2);
        flush();
        assertEquals(ROWS_PER_SSTABLE, rows("v"));
        assertEquals(ROWS_PER_SSTABLE, rows("w"));
    }

    private void waitForIndexBuildsToSettle()
    {
        waitForAssert(() -> assertThat(indexBuilds()).isEmpty(), 120, TimeUnit.SECONDS);
    }

    private void holdBuilders(String method) throws Throwable
    {
        holdBuilders(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexBuilder.class).onMethod(method));
    }

    private void holdBuilders(InvokePointBuilder at) throws Throwable
    {
        buildersHeld.set(0);
        holdBuilders = true;
        Injections.inject(Injections.newCustom("hold_builders_" + System.nanoTime())
                                    .add(at)
                                    .add(ActionBuilder.newActionBuilder()
                                                      .actions()
                                                      .doAction(Expression.expr(StoppedIndexBuildTest.class.getName())
                                                                          .method("holdBuilder")
                                                                          .args()))
                                    .build());
    }

    private void waitForBuildersHeld()
    {
        waitForAssert(() -> assertThat(buildersHeld.get()).isGreaterThan(0), 120, TimeUnit.SECONDS);
    }

    private static void stop(ColumnFamilyStore cfs, boolean nodetoolStop)
    {
        if (nodetoolStop)
            CompactionManager.instance.stopCompaction("INDEX_BUILD");
        else
            CompactionManager.instance.interruptCompactionFor(Collections.singleton(cfs.metadata()),
                                                              Predicates.alwaysTrue(),
                                                              Predicates.alwaysTrue(),
                                                              false,
                                                              TableOperation.StopTrigger.CLEANUP);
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
