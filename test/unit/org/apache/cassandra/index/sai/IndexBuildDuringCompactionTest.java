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

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.base.Predicates;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A compaction result is opened early, and put in the live set of sstables, before the compaction has finished writing
 * its index components. Index builds and the index group must not use that early reader, because its components are
 * incomplete, and the final reader that the compaction adds when it completes is equal to it.
 */
public class IndexBuildDuringCompactionTest extends SAITester
{
    private static final int SSTABLES = 4;
    private static final int ROWS_PER_SSTABLE = 10;
    // enough for a compaction of them to open its result early, with a preemptive open interval of 1 MiB
    private static final int LARGE_ROWS_PER_SSTABLE = 2000;
    private static final int LARGE_ROW_PAD = 2048;

    private int preemptiveOpenInterval;
    private int concurrentCompactors;

    // The state of the injected hold of a compaction once it has moved the starts of its sources
    private static volatile ColumnFamilyStore holdTable;
    private static volatile boolean hold;
    private static volatile boolean holding;
    private static final AtomicBoolean holdBuilder = new AtomicBoolean();
    private static volatile CountDownLatch builderHeld;
    private static volatile CountDownLatch releaseBuilder;

    @Before
    public void saveConfig()
    {
        preemptiveOpenInterval = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMB();
        concurrentCompactors = DatabaseDescriptor.getConcurrentCompactors();
    }

    @After
    public void cleanUp()
    {
        hold = false;
        holdTable = null;
        if (releaseBuilder != null)
            releaseBuilder.countDown();
        Injections.deleteAll();
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMB(preemptiveOpenInterval);
        DatabaseDescriptor.setConcurrentCompactors(concurrentCompactors);
    }

    /**
     * Called by the injected rule after each partition a compaction writes. Holds it, while {@link #hold} is set, once
     * it has moved the start of one of its sources, i.e. opened early a part of its result.
     */
    @SuppressWarnings("unused")
    public static void holdOnceStartsAreMoved() throws InterruptedException
    {
        ColumnFamilyStore cfs = holdTable;
        if (cfs == null || !hold)
            return;
        if (cfs.getLiveSSTables().stream().noneMatch(sstable -> sstable.openReason == SSTableReader.OpenReason.MOVED_START))
            return;
        holding = true;
        while (hold)
            Thread.sleep(20);
        holding = false;
    }

    /**
     * Scanning the live sstables while a compaction result is opened early, as an initial build does to select the
     * sstables to build, must not leave the index group with the result's incomplete descriptor, because the result
     * would then be missing from every index once the compaction completes.
     */
    @Test
    public void testLiveSSTablesScannedWhileCompactionResultIsOpenedEarly() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String index = createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        waitForTableIndexesQueryable();
        writeSSTables();

        Injections.Barrier holdCompaction = holdCompactionBeforeItCompletesItsResult();
        CompletableFuture<Void> compaction = CompletableFuture.runAsync(cfs::forceMajorCompaction);
        waitForAssert(() -> assertThat(holdCompaction.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);
        assertThat(cfs.getLiveSSTables()).anyMatch(sstable -> sstable.openReason == SSTableReader.OpenReason.EARLY);

        // What an initial build does to select the sstables it builds
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        group.onSSTableChanged(Collections.emptyList(), cfs.getLiveSSTables(), group.getIndexes(), false);

        holdCompaction.countDown();
        holdCompaction.disable();
        compaction.get(60, TimeUnit.SECONDS);

        assertThat(cfs.getLiveSSTables()).hasSize(1);
        assertThat(cfs.indexManager.isIndexQueryable(index)).isTrue();
        assertAllRowsFound("v", SSTABLES * ROWS_PER_SSTABLE);
    }

    /**
     * The version check of the vector indexes of a table (when the table definition is validated, e.g. for ALTER TABLE
     * ADD or CREATE INDEX) reads the descriptors of the sstables of the table. While a compaction result is opened
     * early, that must not leave the index group with the result's incomplete descriptor.
     */
    @Test
    public void testTableWithVectorIndexAlteredWhileCompactionResultIsOpenedEarly() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int, vec vector<float, 3>)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String index = createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        String vectorIndex = createIndex(String.format(CREATE_INDEX_TEMPLATE, "vec"));
        waitForTableIndexesQueryable();
        for (int s = 0; s < SSTABLES; s++)
        {
            for (int k = s * ROWS_PER_SSTABLE; k < (s + 1) * ROWS_PER_SSTABLE; k++)
                execute("INSERT INTO %s (k, v, w, vec) VALUES (?, ?, ?, ?)", k, k % 2, k % 2, vector(1.0f + k, 2.0f, 3.0f));
            flush();
        }

        Injections.Barrier holdCompaction = holdCompactionBeforeItCompletesItsResult();
        CompletableFuture<Void> compaction = CompletableFuture.runAsync(cfs::forceMajorCompaction);
        waitForAssert(() -> assertThat(holdCompaction.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);
        assertThat(cfs.getLiveSSTables()).anyMatch(sstable -> sstable.openReason == SSTableReader.OpenReason.EARLY);

        alterTable("ALTER TABLE %s ADD extra int");

        holdCompaction.countDown();
        holdCompaction.disable();
        compaction.get(60, TimeUnit.SECONDS);

        assertThat(cfs.getLiveSSTables()).hasSize(1);
        assertThat(cfs.indexManager.isIndexQueryable(index)).isTrue();
        assertThat(cfs.indexManager.isIndexQueryable(vectorIndex)).isTrue();
        assertAllRowsFound("v", SSTABLES * ROWS_PER_SSTABLE);
        assertThat(execute("SELECT k FROM %s ORDER BY vec ANN OF [1.0, 2.0, 3.0] LIMIT 100")).hasSize(SSTABLES * ROWS_PER_SSTABLE);
    }

    /**
     * The initial build of an index selects its sstables while a compaction that started after its wait for compactions
     * has moved the starts of its sources. It builds the sources as they are in the canonical set.
     */
    @Test
    public void testInitialBuildWhileCompactionHasMovedStarts() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int, pad blob)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        waitForTableIndexesQueryable();
        writeLargeSSTables();
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMB(1);

        // Hold the initial build of a new index after its wait for compactions, before it selects its sstables
        Injections.Barrier holdSelection = Injections.newBarrier("hold_initial_build_selection", 2, false)
                                                     .add(InvokePointBuilder.newInvokePoint()
                                                                            .onClass(StorageAttachedIndex.class)
                                                                            .onMethod("findNonIndexedSSTables"))
                                                     .build();
        Injections.inject(holdSelection);
        String index = createIndexAsync(String.format(CREATE_INDEX_TEMPLATE, "w"));
        waitForAssert(() -> assertThat(holdSelection.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);

        // Start a compaction, and hold it once it has moved the starts of its sources
        CompletableFuture<Void> compaction = startCompactionHeldOnceStartsAreMoved(cfs);

        // Let the initial build go on, then stop the compaction
        holdSelection.countDown();
        holdSelection.disable();
        waitForAssert(() -> assertThat(cfs.indexManager.isIndexBuilding(index)).isFalse(), 120, TimeUnit.SECONDS);
        assertThat(cfs.indexManager.isIndexQueryable(index)).isTrue();

        stopCompactions(cfs, compaction);
        assertAllRowsFound("v", SSTABLES * LARGE_ROWS_PER_SSTABLE);
        assertAllRowsFound("w", SSTABLES * LARGE_ROWS_PER_SSTABLE);
    }

    /**
     * The initial build of an index has selected its sstables when a compaction replaces them and is stopped (as a
     * cleanup would), restoring them as other readers that the builders can't reference. The build still builds them.
     */
    @Test
    public void testInitialBuildWhenCompactionReplacingItsSSTablesIsStopped() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int, pad blob)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        waitForTableIndexesQueryable();
        writeLargeSSTables();
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMB(1);

        // Hold the initial build of a new index once it has selected its sstables
        Injections.Barrier holdBuild = Injections.newBarrier("hold_initial_build_after_selection", 2, false)
                                                 .add(InvokePointBuilder.newInvokePoint()
                                                                        .onClass(StorageAttachedIndex.class)
                                                                        .onMethod("findNonIndexedSSTables")
                                                                        .atExit())
                                                 .build();
        Injections.inject(holdBuild);
        String index = createIndexAsync(String.format(CREATE_INDEX_TEMPLATE, "w"));
        waitForAssert(() -> assertThat(holdBuild.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);

        // Start a compaction, hold it once it has moved the starts of its sources, and stop it
        CompletableFuture<Void> compaction = startCompactionHeldOnceStartsAreMoved(cfs);
        stopCompactions(cfs, compaction);

        // Let the initial build go on
        holdBuild.countDown();
        holdBuild.disable();
        waitForAssert(() -> assertThat(cfs.indexManager.isIndexBuilding(index)).isFalse(), 120, TimeUnit.SECONDS);

        assertThat(cfs.indexManager.isIndexQueryable(index)).isTrue();
        assertAllRowsFound("v", SSTABLES * LARGE_ROWS_PER_SSTABLE);
        assertAllRowsFound("w", SSTABLES * LARGE_ROWS_PER_SSTABLE);
    }

    /**
     * The initial build of an index has read an sstable, but not completed its components, when a compaction that has
     * moved the start of the sstable is stopped, and the index group loads the restored reader.
     */
    @Test
    public void testInitialBuildWhenCompactionOfSSTableItBuildsIsStopped() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int, pad blob)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        waitForTableIndexesQueryable();
        writeLargeSSTables();
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMB(1);

        injectHoldOfFirstBuilder();
        String index = createIndexAsync(String.format(CREATE_INDEX_TEMPLATE, "w"));
        assertThat(builderHeld.await(60, TimeUnit.SECONDS)).isTrue();

        stopCompactions(cfs, startCompactionHeldOnceStartsAreMoved(cfs));

        releaseBuilder.countDown();
        waitForAssert(() -> assertThat(cfs.indexManager.isIndexBuilding(index)).isFalse(), 120, TimeUnit.SECONDS);
        assertThat(cfs.indexManager.isIndexQueryable(index)).isTrue();
        assertAllRowsFound("v", SSTABLES * LARGE_ROWS_PER_SSTABLE);
        assertAllRowsFound("w", SSTABLES * LARGE_ROWS_PER_SSTABLE);
    }

    /**
     * The rebuild of an index also replaces the per-sstable components, which the other index of the table uses. A
     * compaction of an sstable that the rebuild has read is stopped before the components are complete again.
     */
    @Test
    public void testRebuildWhenCompactionOfSSTableItBuildsIsStopped() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int, pad blob)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String otherIndex = createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        String index = createIndex(String.format(CREATE_INDEX_TEMPLATE, "w"));
        waitForTableIndexesQueryable();
        writeLargeSSTables();
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMB(1);

        // One builder, as another one could delete the per-SSTable components while the compaction restores the sstable
        DatabaseDescriptor.setConcurrentCompactors(1);
        injectHoldOfFirstBuilder();
        CompletableFuture<Void> rebuild = CompletableFuture.runAsync(() -> cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(index)));
        assertThat(builderHeld.await(60, TimeUnit.SECONDS)).isTrue();

        stopCompactions(cfs, startCompactionHeldOnceStartsAreMoved(cfs));
        assertAllRowsFound("v", SSTABLES * LARGE_ROWS_PER_SSTABLE);

        releaseBuilder.countDown();
        rebuild.get(120, TimeUnit.SECONDS);
        assertAllRowsFound("v", SSTABLES * LARGE_ROWS_PER_SSTABLE);
        assertAllRowsFound("w", SSTABLES * LARGE_ROWS_PER_SSTABLE);

        // The list of files of an sstable doesn't keep those of dropped indexes
        dropIndex("DROP INDEX %s." + otherIndex);
        dropIndex("DROP INDEX %s." + index);
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertThat(SSTable.readTOC(sstable.descriptor, false)).noneMatch(component -> component.name.startsWith(Version.SAI_DESCRIPTOR));

        // A new index registers its files, which have the same names
        createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        loadSSTablesAgain(cfs);
        assertAllRowsFound("v", SSTABLES * LARGE_ROWS_PER_SSTABLE);
    }

    /**
     * A compaction that started after the initial build has stopped the others marks its sources compacted before it
     * adds its result to the index. The index must not become queryable in between, without the rows of the compaction.
     */
    @Test
    public void testInitialBuildWhileCompactionIsCommitted() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        waitForTableIndexesQueryable();
        writeSSTables();

        // Hold the initial build of a new index before it selects its sstables
        Injections.Barrier holdBuild = Injections.newBarrier("hold_initial_build_before_selection", 2, false)
                                                 .add(InvokePointBuilder.newInvokePoint()
                                                                        .onClass(StorageAttachedIndex.class)
                                                                        .onMethod("findNonIndexedSSTables"))
                                                 .build();
        Injections.inject(holdBuild);
        String index = createIndexAsync(String.format(CREATE_INDEX_TEMPLATE, "w"));
        waitForAssert(() -> assertThat(holdBuild.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);

        Injections.Barrier holdCommit = Injections.newBarrier("hold_commit", 2, false)
                                                  .add(InvokePointBuilder.newInvokePoint()
                                                                         .onClass(LifecycleTransaction.class)
                                                                         .onMethod("doCommit")
                                                                         .atInvoke("notifySSTablesChanged"))
                                                  .build();
        Injections.inject(holdCommit);
        CompletableFuture<Void> compaction = CompletableFuture.runAsync(cfs::forceMajorCompaction);
        waitForAssert(() -> assertThat(holdCommit.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);

        holdBuild.countDown();
        holdBuild.disable();
        Uninterruptibles.sleepUninterruptibly(3, TimeUnit.SECONDS);
        assertThat(cfs.indexManager.isIndexQueryable(index)).isFalse();

        holdCommit.countDown();
        holdCommit.disable();
        compaction.get(60, TimeUnit.SECONDS);
        waitForAssert(() -> assertThat(cfs.indexManager.isIndexBuilding(index)).isFalse(), 60, TimeUnit.SECONDS);
        assertThat(cfs.indexManager.isIndexQueryable(index)).isTrue();
        assertAllRowsFound("w", SSTABLES * ROWS_PER_SSTABLE);
    }

    /**
     * Two indexes are rebuilt at the same time, and the rebuild that writes the per-sstable components for both is stopped.
     */
    @Test
    public void testRebuildWhileRebuildOfOtherIndexIsStopped() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String v = createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        String w = createIndex(String.format(CREATE_INDEX_TEMPLATE, "w"));
        waitForTableIndexesQueryable();
        for (int k = 0; k < ROWS_PER_SSTABLE; k++)
            execute("INSERT INTO %s (k, v, w) VALUES (?, ?, ?)", k, k % 2, k % 2);
        flush();

        injectHoldOfFirstBuilder(StorageAttachedIndexWriter.class, "startPartition");
        CompletableFuture<Void> rebuildOfV = CompletableFuture.runAsync(() -> cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(v)));
        assertThat(builderHeld.await(60, TimeUnit.SECONDS)).isTrue();

        // The other rebuild has read the sstable, and waits for its per-sstable components
        Injections.Counter completing = Injections.newCounter("completing_builds")
                                                  .add(InvokePointBuilder.newInvokePoint()
                                                                         .onClass(StorageAttachedIndexBuilder.class)
                                                                         .onMethod("completeSSTable"))
                                                  .build();
        Injections.inject(completing);
        CompletableFuture<Void> rebuildOfW = CompletableFuture.runAsync(() -> cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(w)));
        waitForAssert(() -> assertThat(completing.get() > 0 || rebuildOfW.isDone()).isTrue(), 60, TimeUnit.SECONDS);

        CompactionManager.instance.stopCompaction("INDEX_BUILD");
        releaseBuilder.countDown();
        assertThatThrownBy(() -> rebuildOfV.get(60, TimeUnit.SECONDS)).hasRootCauseInstanceOf(CompactionInterruptedException.class);
        assertThatThrownBy(() -> rebuildOfW.get(60, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
        assertThat(cfs.indexManager.isIndexQueryable(w)).isFalse();

        cfs.indexManager.rebuildIndexesBlocking(Set.of(v, w));
        assertAllRowsFound("v", ROWS_PER_SSTABLE);
        assertAllRowsFound("w", ROWS_PER_SSTABLE);
    }

    /**
     * A rebuild of an index that is stopped while it writes leaves its sstables without per-sstable components, which the
     * other index uses too. The other index keeps the sstables when they are loaded again.
     */
    @Test
    public void testSSTablesLoadedAgainAfterStoppedRebuildOfOtherIndex() throws Throwable
    {
        ColumnFamilyStore cfs = createTableAndStopRebuildOfW();

        loadSSTablesAgain(cfs);
        assertAllRowsFound("v", SSTABLES * ROWS_PER_SSTABLE);

        cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(currentTable() + "_w"));
        assertAllRowsFound("v", SSTABLES * ROWS_PER_SSTABLE);
        assertAllRowsFound("w", SSTABLES * ROWS_PER_SSTABLE);

        compact();
        StorageAttachedIndex v = (StorageAttachedIndex) cfs.indexManager.getIndexByName(currentTable() + "_v");
        assertThat(v.getIndexContext().getView().getIndexes()).hasSize(1);
        assertAllRowsFound("v", SSTABLES * ROWS_PER_SSTABLE);
    }

    /**
     * An index that keeps an older reader of the sstables is dropped after another index was built on them.
     */
    @Test
    public void testDropIndexThatKeptSSTablesLoadedAgain() throws Throwable
    {
        ColumnFamilyStore cfs = createTableAndStopRebuildOfW();
        loadSSTablesAgain(cfs);

        cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(currentTable() + "_w"));
        createIndex(String.format(CREATE_INDEX_TEMPLATE, "x"));
        dropIndex("DROP INDEX %s." + currentTable() + "_v");
        loadSSTablesAgain(cfs);
        assertAllRowsFound("x", SSTABLES * ROWS_PER_SSTABLE);
    }

    /**
     * An index is built after a compaction has moved the starts of its sources, and another one is dropped after that
     * compaction was stopped, which restores the sources from the readers with the moved starts.
     */
    @Test
    public void testDropIndexAfterStoppedCompactionDuringBuildOfOtherIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String index = createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        for (int s = 0; s < SSTABLES; s++)
        {
            for (int k = s * ROWS_PER_SSTABLE; k < (s + 1) * ROWS_PER_SSTABLE; k++)
                execute("INSERT INTO %s (k, v, w) VALUES (?, ?, ?)", k, k % 2, k % 2);
            flush();
        }

        try (LifecycleTransaction txn = moveStarts(cfs))
        {
            createIndex(String.format(CREATE_INDEX_TEMPLATE, "w"));
        }

        dropIndex("DROP INDEX %s." + index);
        loadSSTablesAgain(cfs);
        assertAllRowsFound("w", SSTABLES * ROWS_PER_SSTABLE);
    }

    /**
     * As above, for an index that is dropped before the compaction is stopped, and created again after that.
     */
    @Test
    public void testRecreateIndexDroppedDuringStoppedCompaction() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String index = createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        for (int s = 0; s < SSTABLES; s++)
        {
            for (int k = s * ROWS_PER_SSTABLE; k < (s + 1) * ROWS_PER_SSTABLE; k++)
                execute("INSERT INTO %s (k, v, w) VALUES (?, ?, ?)", k, k % 2, k % 2);
            flush();
        }

        try (LifecycleTransaction txn = moveStarts(cfs))
        {
            dropIndex("DROP INDEX %s." + index);
        }

        assertThat(createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"))).isEqualTo(index);
        loadSSTablesAgain(cfs);
        assertAllRowsFound("v", SSTABLES * ROWS_PER_SSTABLE);
    }

    /** Moves the starts of all sstables, as a compaction does when it opens its result early. */
    private static LifecycleTransaction moveStarts(ColumnFamilyStore cfs)
    {
        LifecycleTransaction txn = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION);
        for (SSTableReader sstable : txn.originals())
            txn.update(sstable.cloneWithNewStart(sstable.last, null), true);
        txn.checkpoint();
        return txn;
    }

    /**
     * An index that has lost the sstables from its view can't load them without their per-sstable components.
     */
    @Test
    public void testIndexIsNotQueryableWithoutSSTablesItCannotLoad() throws Throwable
    {
        ColumnFamilyStore cfs = createTableAndStopRebuildOfW();

        StorageAttachedIndexGroup.getIndexGroup(cfs).unsafeReload();
        assertThat(cfs.indexManager.isIndexQueryable(currentTable() + "_v")).isFalse();

        cfs.indexManager.rebuildIndexesBlocking(Set.of(currentTable() + "_v", currentTable() + "_w"));
        assertAllRowsFound("v", SSTABLES * ROWS_PER_SSTABLE);
        assertAllRowsFound("w", SSTABLES * ROWS_PER_SSTABLE);
    }

    private ColumnFamilyStore createTableAndStopRebuildOfW() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int, x int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        createIndex("CREATE CUSTOM INDEX " + currentTable() + "_v ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX " + currentTable() + "_w ON %s(w) USING 'StorageAttachedIndex'");
        for (int s = 0; s < SSTABLES; s++)
        {
            for (int k = s * ROWS_PER_SSTABLE; k < (s + 1) * ROWS_PER_SSTABLE; k++)
                execute("INSERT INTO %s (k, v, w, x) VALUES (?, ?, ?, ?)", k, k % 2, k % 2, k % 2);
            flush();
        }

        // One builder for all sstables, as another one could still be queued when they are stopped, and run after that
        DatabaseDescriptor.setConcurrentCompactors(1);
        injectHoldOfFirstBuilder(StorageAttachedIndexWriter.class, "startPartition");
        String w = currentTable() + "_w";
        CompletableFuture<Void> rebuild = CompletableFuture.runAsync(() -> cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(w)));
        assertThat(builderHeld.await(60, TimeUnit.SECONDS)).isTrue();
        CompactionManager.instance.stopCompaction("INDEX_BUILD");
        releaseBuilder.countDown();
        assertThatThrownBy(() -> rebuild.get(60, TimeUnit.SECONDS)).hasRootCauseInstanceOf(CompactionInterruptedException.class);
        assertThat(cfs.indexManager.isIndexQueryable(w)).isFalse();
        return cfs;
    }

    /** An operation that has read all sstables to the end is stopped. */
    private static void loadSSTablesAgain(ColumnFamilyStore cfs)
    {
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION))
        {
            txn.originals().forEach(txn::obsolete);
            txn.checkpoint();
        }
        assertThat(cfs.getLiveSSTables()).hasSize(SSTABLES);
    }

    /** Holds one builder, so that a compaction still gets a thread. */
    private static void injectHoldOfFirstBuilder() throws Throwable
    {
        injectHoldOfFirstBuilder(StorageAttachedIndexBuilder.class, "completeSSTable");
    }

    private static void injectHoldOfFirstBuilder(Class<?> clazz, String method) throws Throwable
    {
        builderHeld = new CountDownLatch(1);
        releaseBuilder = new CountDownLatch(1);
        holdBuilder.set(true);
        Injections.inject(Injections.newCustom("hold_builder")
                                    .add(InvokePointBuilder.newInvokePoint()
                                                           .onClass(clazz)
                                                           .onMethod(method))
                                    .add(ActionBuilder.newActionBuilder()
                                                      .actions()
                                                      .doAction(Expression.expr(IndexBuildDuringCompactionTest.class.getName())
                                                                          .method("holdBuilder")
                                                                          .args()))
                                    .build());
    }

    /** Called by the injected rule in a builder. Holds the first one. */
    public static void holdBuilder()
    {
        if (!holdBuilder.compareAndSet(true, false))
            return;
        builderHeld.countDown();
        assertThat(Uninterruptibles.awaitUninterruptibly(releaseBuilder, 2, TimeUnit.MINUTES)).isTrue();
    }

    private CompletableFuture<Void> startCompactionHeldOnceStartsAreMoved(ColumnFamilyStore cfs) throws Throwable
    {
        holdTable = cfs;
        holding = false;
        hold = true;
        Injections.inject(Injections.newCustom("hold_compaction_once_starts_are_moved")
                                    .add(InvokePointBuilder.newInvokePoint()
                                                           .onClass(SSTableRewriter.class)
                                                           .onMethod("append")
                                                           .atExit())
                                    .add(ActionBuilder.newActionBuilder()
                                                      .actions()
                                                      .doAction(Expression.expr(IndexBuildDuringCompactionTest.class.getName())
                                                                          .method("holdOnceStartsAreMoved")
                                                                          .args()))
                                    .build());
        CompletableFuture<Void> compaction = CompletableFuture.runAsync(cfs::forceMajorCompaction);
        waitForAssert(() -> assertThat(holding).describedAs("compaction held once it has moved starts").isTrue(), 120, TimeUnit.SECONDS);
        return compaction;
    }

    /**
     * Stops the held compaction, as a cleanup or an anticompaction would. It aborts and restores its sources.
     */
    private static void stopCompactions(ColumnFamilyStore cfs, CompletableFuture<Void> compaction)
    {
        CompactionManager.instance.interruptCompactionFor(Collections.singleton(cfs.metadata()), OperationType.REWRITES_SSTABLES, Predicates.alwaysTrue(),
                                                          false, TableOperation.StopTrigger.CLEANUP);
        hold = false;
        assertThatThrownBy(() -> compaction.get(120, TimeUnit.SECONDS)).hasRootCauseInstanceOf(CompactionInterruptedException.class);
    }

    private void writeLargeSSTables()
    {
        Random random = new Random(1);
        byte[] pad = new byte[LARGE_ROW_PAD];
        for (int s = 0; s < SSTABLES; s++)
        {
            for (int k = s * LARGE_ROWS_PER_SSTABLE; k < (s + 1) * LARGE_ROWS_PER_SSTABLE; k++)
            {
                random.nextBytes(pad);
                execute("INSERT INTO %s (k, v, w, pad) VALUES (?, ?, ?, ?)", k, k % 2, k % 2, ByteBuffer.wrap(pad));
            }
            flush();
        }
    }

    /**
     * Holds compactions once their final result is opened early (and in the live set), before its writer completes
     * the result, with its index components.
     */
    private static Injections.Barrier holdCompactionBeforeItCompletesItsResult() throws Throwable
    {
        Injections.Barrier barrier = Injections.newBarrier("hold_compaction_result", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint()
                                                                      .onClass(SSTableRewriter.class)
                                                                      .onMethod("doPrepare")
                                                                      .atInvoke("prepareToCommit"))
                                               .build();
        Injections.inject(barrier);
        return barrier;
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

    private void assertAllRowsFound(String column, int expected)
    {
        int found = execute("SELECT k FROM %s WHERE " + column + " = 0").size() + execute("SELECT k FROM %s WHERE " + column + " = 1").size();
        assertThat(found).describedAs("rows found through the index on %s", column).isEqualTo(expected);
    }
}
