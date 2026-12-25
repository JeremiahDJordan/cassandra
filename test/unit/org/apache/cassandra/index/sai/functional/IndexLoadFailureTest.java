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

package org.apache.cassandra.index.sai.functional;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.memory.RowMapping;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.inject.Expression.expr;
import static org.apache.cassandra.inject.Expression.quote;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A failure to load an SSTable's index that isn't corruption (e.g. too many open files) must neither delete the
 * index components, which are fine, nor leave the SSTable out of the index once the index is queryable. A failure to
 * load an SSTable's per-SSTable components must only get that SSTable rebuilt.
 */
public class IndexLoadFailureTest extends SAITester
{
    // The SSTable for which loading the index fails (every SSTable if null), and how many more times it fails
    private static volatile String failingSSTable;
    private static final AtomicInteger failuresLeft = new AtomicInteger();

    // The build that completes the components of an SSTable during the initial build
    private static final AtomicReference<Thread> otherBuild = new AtomicReference<>();
    private static volatile CountDownLatch componentsCompleted;
    private static volatile CountDownLatch addToView;

    // Counts the SSTables the index builder builds
    private static final Injections.Counter SSTABLE_BUILDS =
        Injections.newCounter("SSTableIndexBuilds")
                  .add(InvokePointBuilder.newInvokePoint()
                                         .onClass(StorageAttachedIndexBuilder.class)
                                         .onMethod("indexSSTable"))
                  .build();

    @BeforeClass
    public static void setNormalMode()
    {
        // No startup fast path, as these tests are about the initial build
        StorageService.instance.unsafeSetInitialized();
    }

    @After
    public void removeInjections()
    {
        Injections.deleteAll();
        failuresLeft.set(0);
    }

    /** Called by the injection to decide whether creating the per-SSTable context of the given SSTable fails. */
    public static boolean shouldFailContext(SSTableReader sstable)
    {
        return sstable.descriptor.id.toString().equals(failingSSTable)
               && failuresLeft.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0;
    }

    /** Called by the injection to decide whether loading the index of the SSTable of the given context fails. */
    public static boolean shouldFailLoad(SSTableContext context)
    {
        return context != null
               && (failingSSTable == null || context.sstable.descriptor.id.toString().equals(failingSSTable))
               && failuresLeft.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0;
    }

    /** Called by the injection to run the other build until its components are complete. */
    public static void startOtherBuild()
    {
        Thread thread = otherBuild.getAndSet(null);
        if (thread == null)
            return;
        thread.start();
        assertTrue(Uninterruptibles.awaitUninterruptibly(componentsCompleted, 1, TimeUnit.MINUTES));
    }

    /** Called by the injection to pause the other build before it adds the SSTable to the view. */
    public static void pauseOtherBuild()
    {
        componentsCompleted.countDown();
        assertTrue(Uninterruptibles.awaitUninterruptibly(addToView, 1, TimeUnit.MINUTES));
    }

    @Test
    public void testTransientLoadFailureOnFlushKeepsComponents() throws Throwable
    {
        createTable(CREATE_TABLE_TEMPLATE);
        disableCompaction(KEYSPACE);
        StorageAttachedIndex index = index(createIndex(String.format(CREATE_INDEX_TEMPLATE, "v1")));
        IndexContext context = index.getIndexContext();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        execute("INSERT INTO %s (id1, v1, v2) VALUES ('1', 1, '1')");
        flush();

        // Fail loading the index of every new SSTable
        failingSSTable = null;
        failuresLeft.set(Integer.MAX_VALUE);
        Injections.inject(loadFailure());
        execute("INSERT INTO %s (id1, v1, v2) VALUES ('2', 2, '2')");
        flush();

        // The index can't use the new SSTable, but its components are fine, so they must still be there
        assertFalse(cfs.indexManager.isIndexQueryable(index));
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertTrue(sstable.descriptor.toString(), IndexDescriptor.isIndexBuildCompleteOnDisk(sstable, context));

        Injections.deleteAll();
        restart(cfs, index);
        assertEquals(2, context.getView().getIndexes().size());
        assertEquals(2, execute("SELECT id1 FROM %s WHERE v1 >= 0").size());
    }

    @Test
    public void testLoadFailureOnStartupFailsBuildAndKeepsComponents() throws Throwable
    {
        createTable(CREATE_TABLE_TEMPLATE);
        disableCompaction(KEYSPACE);
        StorageAttachedIndex index = index(createIndex(String.format(CREATE_INDEX_TEMPLATE, "v1")));
        IndexContext context = index.getIndexContext();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        for (int i = 0; i < 2; i++)
        {
            execute("INSERT INTO %s (id1, v1, v2) VALUES (?, ?, '0')", Integer.toString(i), i);
            flush();
        }

        // Loading the index of one of the SSTables fails during the first restart
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
        assertEquals(2, sstables.size());
        SSTableReader failing = sstables.get(0);
        failingSSTable = failing.descriptor.id.toString();
        failuresLeft.set(Integer.MAX_VALUE);
        Injections.inject(loadFailure(), SSTABLE_BUILDS);
        SSTABLE_BUILDS.reset();

        // The SSTable's components are complete, and the failure isn't corruption, so the build must fail rather
        // than rebuild the SSTable (and replace its components), and the index must not be queryable
        assertThatThrownBy(() -> restart(cfs, index))
                .hasMessageContaining("Failed to load the index of 1 SSTable(s) whose index components are complete");
        assertFalse(cfs.indexManager.isIndexQueryable(index));
        assertTrue(IndexDescriptor.isIndexBuildCompleteOnDisk(failing, context));
        assertEquals(0, SSTABLE_BUILDS.get());

        // Once the cause is gone, a restart loads the components without rebuilding anything
        failuresLeft.set(0);
        restart(cfs, index);
        assertTrue(cfs.indexManager.isIndexQueryable(index));
        assertEquals(2, context.getView().getIndexes().size());
        assertEquals(2, execute("SELECT id1 FROM %s WHERE v1 >= 0").size());
        assertEquals(0, SSTABLE_BUILDS.get());
    }

    @Test
    public void testPerSSTableLoadFailureOnStartupRebuildsOnlyThatSSTable() throws Throwable
    {
        createTable(CREATE_TABLE_TEMPLATE);
        disableCompaction(KEYSPACE);
        StorageAttachedIndex index = index(createIndex(String.format(CREATE_INDEX_TEMPLATE, "v1")));
        IndexContext context = index.getIndexContext();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        for (int i = 0; i < 3; i++)
        {
            execute("INSERT INTO %s (id1, v1, v2) VALUES (?, ?, '0')", Integer.toString(i), i);
            flush();
        }

        // Creating the per-SSTable context of one SSTable fails once. That invalidates its per-SSTable components,
        // and fails the whole load, so none of the SSTables is added to the view by the first load
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
        assertEquals(3, sstables.size());
        failingSSTable = sstables.get(1).descriptor.id.toString();
        failuresLeft.set(1);
        Injections.inject(contextFailure(), SSTABLE_BUILDS);
        SSTABLE_BUILDS.reset();

        restart(cfs, index);

        // Only the SSTable whose components were invalidated must be rebuilt, as the second load adds the others
        assertEquals(0, failuresLeft.get());
        assertEquals(1, SSTABLE_BUILDS.get());
        assertTrue(cfs.indexManager.isIndexQueryable(index));
        assertEquals(3, context.getView().getIndexes().size());
        assertEquals(3, execute("SELECT id1 FROM %s WHERE v1 >= 0").size());
    }

    /**
     * Another build of an SSTable completes its components after the initial build has loaded the SSTables, and adds
     * the SSTable to the view after the initial build.
     */
    @Test
    public void testComponentsCompletedDuringInitialBuildAreLoaded() throws Throwable
    {
        createTable(CREATE_TABLE_TEMPLATE);
        disableCompaction(KEYSPACE);
        StorageAttachedIndex index = index(createIndex(String.format(CREATE_INDEX_TEMPLATE, "v1")));
        IndexContext context = index.getIndexContext();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        for (int i = 0; i < 2; i++)
        {
            execute("INSERT INTO %s (id1, v1, v2) VALUES (?, ?, '0')", Integer.toString(i), i);
            flush();
        }

        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        IndexDescriptor.load(sstable, Set.of(context)).perIndexComponents(context).invalidate(sstable, cfs.getTracker());

        FutureTask<?> build = new FutureTask<>(() -> index.getBuildTaskSupport().getIndexBuildTask(cfs, Set.of(index), List.of(sstable), false).build(), null);
        componentsCompleted = new CountDownLatch(1);
        addToView = new CountDownLatch(1);
        otherBuild.set(new Thread(build));
        Injections.inject(call("startOtherBuild", InvokePointBuilder.newInvokePoint().onClass(IndexDescriptor.class).onMethod("isIndexBuildCompleteOnDisk")),
                          call("pauseOtherBuild", InvokePointBuilder.newInvokePoint().onClass(LifecycleTransaction.class).onMethod("trackNewAttachedIndexFiles")));
        try
        {
            restart(cfs, index);
            assertEquals(1, addToView.getCount());
            assertTrue(cfs.indexManager.isIndexQueryable(index));
            assertEquals(2, execute("SELECT id1 FROM %s WHERE v1 >= 0").size());
        }
        finally
        {
            addToView.countDown();
        }
        build.get(1, TimeUnit.MINUTES);
        assertEquals(2, execute("SELECT id1 FROM %s WHERE v1 >= 0").size());
    }

    /**
     * The index writer of a compaction can't be created, and a rebuild starts and ends before the result is added.
     */
    @Test
    public void testCompactionWithoutIndexWriterDuringRebuild() throws Throwable
    {
        createTableWithOneSSTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String v = createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        waitForIndexQueryable(v);
        execute("INSERT INTO %s (k, v) VALUES (1, 0)");
        flush();

        testCompactionWithoutIndexWriter(v, () -> cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(v)));
    }

    /**
     * An SSTable without index files is added while the rebuild of two indexes marks them as not built, and is rebuilt too.
     */
    @Test
    public void testFlushWithoutIndexWriterAddedWhenRebuildStarts() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String v = createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        String w = createIndex(String.format(CREATE_INDEX_TEMPLATE, "w"));
        waitForTableIndexesQueryable();
        execute("INSERT INTO %s (k, v, w) VALUES (0, 0, 0)");
        flush();

        Injections.Barrier holdRebuild = Injections.newBarrier("hold_rebuild", 2, false)
                                                   .add(InvokePointBuilder.newInvokePoint().onClass(SystemKeyspace.class).onMethod("setIndexRemoved"))
                                                   .build();
        Injections.Counter writerFailures = failure("failed_writers", InvokePointBuilder.newInvokePoint().onClass(RowMapping.class).onMethod("create"));
        Injections.inject(holdRebuild, writerFailures);
        CompletableFuture<Void> rebuild = CompletableFuture.runAsync(() -> cfs.indexManager.rebuildIndexesBlocking(Set.of(v, w)));
        waitForAssert(() -> assertEquals(1, holdRebuild.getCount()), 1, TimeUnit.MINUTES);
        execute("INSERT INTO %s (k, v, w) VALUES (1, 0, 0)");
        flush();
        assertTrue(writerFailures.get() > 0);
        writerFailures.disable();
        holdRebuild.countDown();

        rebuild.get(1, TimeUnit.MINUTES);
        assertEquals(2, execute("SELECT k FROM %s WHERE v = 0").size());
        assertEquals(2, execute("SELECT k FROM %s WHERE w = 0").size());
    }

    /**
     * The index writer of a compaction that started after the initial build has selected its SSTables can't be created, and
     * the build ends before the result is added.
     */
    @Test
    public void testCompactionWithoutIndexWriterDuringInitialBuild() throws Throwable
    {
        createTableWithOneSSTable();
        execute("INSERT INTO %s (k, v) VALUES (1, 0)");
        flush();
        Injections.Barrier holdBuild = hold(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndex.class).onMethod("groupBySize"));
        String v = createIndexAsync(String.format(CREATE_INDEX_TEMPLATE, "v"));
        waitForAssert(() -> assertEquals(1, holdBuild.getCount()), 1, TimeUnit.MINUTES);

        testCompactionWithoutIndexWriter(v, () -> {
            holdBuild.countDown();
            waitForIndexBuilds(v);
        });
    }

    private void testCompactionWithoutIndexWriter(String index, Runnable build) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Injections.Counter writerFailures = failure("failed_writers", InvokePointBuilder.newInvokePoint().onClass(RowMapping.class).onMethod("create"));
        Injections.Barrier holdCompaction = Injections.newBarrier("hold_compaction", 2, false)
                                                      .add(InvokePointBuilder.newInvokePoint().onClass(SSTableRewriter.class).onMethod("doPrepare"))
                                                      .build();
        Injections.inject(writerFailures, holdCompaction);
        CompletableFuture<Void> compaction = CompletableFuture.runAsync(this::compact);
        waitForAssert(() -> assertEquals(1, holdCompaction.getCount()), 1, TimeUnit.MINUTES);
        assertTrue(writerFailures.get() > 0);
        writerFailures.disable();

        build.run();
        // the rows are still in the sources of the compaction
        assertEquals(2, execute("SELECT k FROM %s WHERE v = 0").size());

        holdCompaction.countDown();
        compaction.get(1, TimeUnit.MINUTES);
        assertFalse(cfs.indexManager.isIndexQueryable(index));

        holdCompaction.disable();
        cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(index));
        assertEquals(2, execute("SELECT k FROM %s WHERE v = 0").size());
    }

    // One SSTable, so that a build of the index has a single builder
    private void createTableWithOneSSTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();
    }

    private static Injections.Counter failure(String name, InvokePointBuilder invokePoint)
    {
        return Injections.newCounter(name)
                         .add(invokePoint)
                         .withLastActionBuilder(action -> action.actions().doThrow(RuntimeException.class, quote("Injected failure")))
                         .build();
    }

    private static Injections.Barrier hold(InvokePointBuilder invokePoint) throws Throwable
    {
        Injections.Barrier barrier = Injections.newBarrier("hold_build", 2, false).add(invokePoint).build();
        Injections.inject(barrier);
        return barrier;
    }

    private StorageAttachedIndex index(String name)
    {
        return (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
    }

    /** Like a restart, forgets everything the index group has loaded, and runs the initial build. */
    private static void restart(ColumnFamilyStore cfs, StorageAttachedIndex index) throws Exception
    {
        StorageAttachedIndexGroup.getIndexGroup(cfs).reset();
        cfs.indexManager.buildIndex(index).get();
    }

    private static Injection call(String method, InvokePointBuilder invokePoint)
    {
        ActionBuilder action = ActionBuilder.newActionBuilder();
        action.actions().doAction(expr(IndexLoadFailureTest.class.getName()).method(method).args());
        return Injections.newCustom(method).add(invokePoint).add(action).build();
    }

    /**
     * Fails creating the per-SSTable context of {@link #failingSSTable}, while {@link #failuresLeft} is positive.
     */
    private static Injection contextFailure()
    {
        ActionBuilder action = ActionBuilder.newActionBuilder();
        action.conditions().when(expr(IndexLoadFailureTest.class.getName()).method("shouldFailContext").args("$1"));
        action.actions().doThrow(RuntimeException.class, quote("Injected context failure"));
        return Injections.newCustom("sstable_context_failure")
                         .add(InvokePointBuilder.newInvokePoint()
                                                .onClass(SSTableContext.class)
                                                .onMethod("create", SSTableReader.class, IndexComponents.ForRead.class))
                         .add(action)
                         .build();
    }

    /**
     * Fails loading the index of {@link #failingSSTable}, while {@link #failuresLeft} is positive.
     */
    private static Injection loadFailure()
    {
        ActionBuilder action = ActionBuilder.newActionBuilder();
        action.conditions().when(expr(IndexLoadFailureTest.class.getName()).method("shouldFailLoad").args("$3"));
        action.actions().doThrow(RuntimeException.class, quote("Injected load failure"));
        return Injections.newCustom("index_load_failure")
                         .add(InvokePointBuilder.newInvokePoint()
                                                .onClass(SegmentMetadata.class)
                                                .onMethod("load", MetadataSource.class, IndexContext.class, SSTableContext.class))
                         .add(action)
                         .build();
    }
}
