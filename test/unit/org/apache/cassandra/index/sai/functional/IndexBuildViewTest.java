/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.functional;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.base.Throwables;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.SSTableWriterTestBase;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.indexsummary.IndexSummaryManager;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;

/**
 * An index build is successful only if the SSTables it built are in the view of the index.
 */
public class IndexBuildViewTest extends SAITester
{
    private static final int ROWS = 6000;
    // keeps the result of a query below the read size thresholds
    private static final int VALUES = 10;
    // makes the files large enough for a compaction to open its result early
    private static final int KEY_SIZE = 512;
    private static final int EARLY_OPEN_INTERVAL = 200 * KEY_SIZE;
    private static final String INDEX = "idx";
    private static final String OTHER_INDEX = "other_idx";
    private static final String CREATE_INDEX = "CREATE INDEX " + INDEX + " ON %s(v) USING 'sai'";
    private static final String CREATE_OTHER_INDEX = "CREATE INDEX " + OTHER_INDEX + " ON %s(w) USING 'sai'";

    private static final Injections.Barrier BEFORE_INITIAL_BUILD = Injections.newBarrier("before_initial_build", 2, false)
                                                                             .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndex.class).onMethod("startInitialBuild").atEntry())
                                                                             .build();
    // once an initial build has selected its SSTables
    private static final Injections.Barrier BEFORE_BUILD = Injections.newBarrier("before_build", 2, false)
                                                                     .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexBuilder.class).onMethod("build").atEntry())
                                                                     .build();
    private static final Injections.Barrier BEFORE_VIEW_UPDATE = Injections.newBarrier("before_view_update", 2, false)
                                                                           .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexBuilder.class).onMethod("completeSSTable").after("INVOKE complete"))
                                                                           .build();

    private final SSTableFormat<?, ?> format = DatabaseDescriptor.getSelectedSSTableFormat();
    private ColumnFamilyStore cfs;

    @Before
    public void createTableWithSSTable()
    {
        createTable("CREATE TABLE %s (k blob PRIMARY KEY, v int, w int)");
        disableCompaction();
        cfs = getCurrentColumnFamilyStore();
        insertAndFlush();
    }

    @After
    public void restoreFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(format);
    }

    @Test
    public void testMissingColumnMarkerFailsInitialBuild() throws Throwable
    {
        buildMeanwhile(BEFORE_VIEW_UPDATE, () -> corruptIndexComponent(IndexComponent.COLUMN_COMPLETION_MARKER, createIndexIdentifier(INDEX), CorruptionType.REMOVED));
        assertBuildFailedUntilRebuild();
    }

    @Test
    public void testMissingGroupMarkerFailsInitialBuild() throws Throwable
    {
        buildMeanwhile(BEFORE_VIEW_UPDATE, () -> corruptIndexComponent(IndexComponent.GROUP_COMPLETION_MARKER, CorruptionType.REMOVED));
        assertBuildFailedUntilRebuild();
    }

    @Test
    public void testMissingColumnMarkerFailsRebuild() throws Throwable
    {
        createIndex(CREATE_INDEX);
        createIndex(CREATE_OTHER_INDEX);
        inject(BEFORE_VIEW_UPDATE);
        CompletableFuture<Void> rebuild = CompletableFuture.runAsync(() -> rebuildIndexes(INDEX, OTHER_INDEX));
        runWhileHeld(BEFORE_VIEW_UPDATE, () -> corruptIndexComponent(IndexComponent.COLUMN_COMPLETION_MARKER, createIndexIdentifier(INDEX), CorruptionType.REMOVED));

        // the other index of the build has to be rebuilt too
        assertThatThrownBy(() -> rebuild.get(1, TimeUnit.MINUTES))
        .hasStackTraceContaining("to the views of indexes " + INDEX + ", so")
        .satisfies(failure -> assertThat(rebuiltByCommandIn(failure)).containsExactlyInAnyOrder(INDEX, OTHER_INDEX));
        assertThat(getNotQueryableIndexes()).containsExactlyInAnyOrder(INDEX, OTHER_INDEX);
        for (String index : new String[]{ INDEX, OTHER_INDEX })
            assertEquals(Index.Status.BUILD_FAILED, IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, index));

        rebuildIndexes(INDEX, OTHER_INDEX);
        assertBuilt();
        assertAllRowsFound("w");
    }

    @Test
    public void testReaderReplacedByStoppedCompaction() throws Throwable
    {
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        buildMeanwhile(BEFORE_BUILD, () -> {
            try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstable, OperationType.COMPACTION))
            {
                txn.update(sstable.cloneWithNewStart(sstable.getLast()), true);
                txn.checkpoint();
            }
            assertNotSame(sstable, cfs.getLiveSSTables().iterator().next());
        });
        assertBuilt();
    }

    @Test
    public void testCompactionWithoutIndexAddsResult() throws Throwable
    {
        try (HeldCompaction compaction = new HeldCompaction(Long.MAX_VALUE))
        {
            createIndexMeanwhile(compaction::finish);
        }
        assertBuilt();
    }

    @Test
    public void testPreparedCompactionWithoutIndexAddsResult() throws Throwable
    {
        writeAgainAsBig();
        try (HeldCompaction compaction = new HeldCompaction(EARLY_OPEN_INTERVAL))
        {
            compaction.prepare();
            createIndexMeanwhile(compaction.rewriter::commit);
        }
        assertBuilt();
    }

    @Test
    public void testPreparedCompactionIsStopped() throws Throwable
    {
        writeAgainAsBig();
        try (HeldCompaction compaction = new HeldCompaction(EARLY_OPEN_INTERVAL))
        {
            compaction.prepare();
            createIndexMeanwhile(compaction.rewriter::abort);
        }
        assertBuilt();
    }

    @Test
    public void testPreJoinTaskDuringCompaction() throws Throwable
    {
        buildMeanwhile(BEFORE_INITIAL_BUILD, () -> {
            // the result has the index
            cfs.forceMajorCompaction();
            try (LifecycleTransaction txn = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION))
            {
                cfs.indexManager.executePreJoinTasksBlocking(false);
                assertEquals(Collections.singleton(INDEX), getNotQueryableIndexes());
            }
            cfs.indexManager.executePreJoinTasksBlocking(false);
            assertThat(getNotQueryableIndexes()).isEmpty();
        });
        assertBuilt();
    }

    @Test
    public void testReaderReplacedByIndexSummaryRedistribution() throws Throwable
    {
        // only big has an index summary
        writeAgainAsBig();
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        buildMeanwhile(BEFORE_BUILD, () -> {
            execute("ALTER TABLE %s WITH min_index_interval = 256");
            IndexSummaryManager.instance.redistributeSummaries();
            assertNotSame(sstable, cfs.getLiveSSTables().iterator().next());
        });
        assertBuilt();
    }

    @Test
    public void testImportDuringInitialBuild() throws Throwable
    {
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        // the import expects a directory of the table
        File tableDirectory = sstable.descriptor.directory;
        File keyspaceDirectory = tableDirectory.parent();
        File directory = new File(keyspaceDirectory.parent().parent(), "import/" + keyspaceDirectory.name() + '/' + tableDirectory.name());
        directory.tryCreateDirectories();
        sstable.createLinks(directory.path());
        truncate(false);
        execute("INSERT INTO %s (k, v, w) VALUES (?, ?, ?)", SSTableWriterTestBase.random(ROWS, KEY_SIZE), VALUES, VALUES);
        flush();

        inject(BEFORE_BUILD);
        AtomicReference<CompletableFuture<Void>> importing = new AtomicReference<>();
        // the import waits in its index build until the initial build has selected the SSTable of the table and builds it
        buildMeanwhile(BEFORE_INITIAL_BUILD, () -> {
            importing.set(CompletableFuture.runAsync(() -> cfs.importNewSSTables(Collections.singleton(directory.path()), false, false, false, false, false, false, false)));
            waitForAssert(() -> assertEquals(1, BEFORE_BUILD.getCount()), 1, TimeUnit.MINUTES);
        });
        importing.get().get(1, TimeUnit.MINUTES);
        assertBuilt();
    }

    private void insertAndFlush()
    {
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, v, w) VALUES (?, ?, ?)", SSTableWriterTestBase.random(k, KEY_SIZE), k % VALUES, k % VALUES);
        flush();
    }

    private void writeAgainAsBig()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(BigFormat.NAME));
        truncate(false);
        insertAndFlush();
    }

    private String[] rebuiltByCommandIn(Throwable failure)
    {
        String command = "nodetool rebuild_index " + KEYSPACE + ' ' + currentTable() + ' ';
        String message = Throwables.getRootCause(failure).getMessage();
        assertThat(message).contains(command);
        return message.substring(message.indexOf(command) + command.length()).split(" ");
    }

    /** Creates the index, and runs the change while the barrier holds the initial build. */
    private void buildMeanwhile(Injections.Barrier barrier, Change change) throws Throwable
    {
        inject(barrier);
        createIndexAsync(CREATE_INDEX);
        runWhileHeld(barrier, change);
    }

    private static void inject(Injections.Barrier barrier) throws Throwable
    {
        Injections.inject(barrier);
        barrier.reset();
        barrier.enable();
    }

    private void runWhileHeld(Injections.Barrier barrier, Change change) throws Throwable
    {
        waitForAssert(() -> assertEquals(1, barrier.getCount()), 1, TimeUnit.MINUTES);
        try
        {
            change.run();
        }
        finally
        {
            barrier.countDown();
            barrier.disable();
        }
        waitForIndexBuilds(INDEX);
    }

    /** Creates the index, and runs the change once the initial build waits for the running compaction. */
    private void createIndexMeanwhile(Change change) throws Throwable
    {
        createIndexAsync(CREATE_INDEX);
        waitForAssert(() -> assertFalse(cfs.getCompactionStrategyManager().isActive() && cfs.indexManager.isIndexBuilding(INDEX)), 1, TimeUnit.MINUTES);
        assertEquals(Collections.singleton(INDEX), getNotQueryableIndexes());
        change.run();
        waitForIndexBuilds(INDEX);
    }

    private void assertBuilt()
    {
        assertTrue(SystemKeyspace.isIndexBuilt(KEYSPACE, INDEX));
        assertAllRowsFound("v");
    }

    private void assertAllRowsFound(String column)
    {
        int rows = 0;
        for (int value = 0; value < VALUES; value++)
            rows += execute("SELECT k FROM %s WHERE " + column + " = ?", value).size();
        assertEquals(ROWS, rows);
    }

    private void assertBuildFailedUntilRebuild()
    {
        assertFalse(SystemKeyspace.isIndexBuilt(KEYSPACE, INDEX));
        assertEquals(Collections.singleton(INDEX), getNotQueryableIndexes());
        rebuildIndexes(INDEX);
        assertBuilt();
    }

    /** A compaction of the SSTable with a writer made before the index is created. */
    private class HeldCompaction implements AutoCloseable
    {
        private final SSTableReader source = cfs.getLiveSSTables().iterator().next();
        private final LifecycleTransaction txn = cfs.getTracker().tryModify(source, OperationType.COMPACTION);
        private final Ref<SSTableReader> ref = source.ref();
        private final ISSTableScanner scanner = source.getScanner();
        private final SSTableRewriter rewriter;

        @SuppressWarnings("deprecation")
        private HeldCompaction(long earlyOpenInterval)
        {
            rewriter = new SSTableRewriter(txn, 1000, earlyOpenInterval, false);
            rewriter.switchWriter(SSTableWriterTestBase.getWriter(cfs, source.descriptor.directory, txn));
        }

        private void prepare()
        {
            while (scanner.hasNext())
                rewriter.append(scanner.next());
            rewriter.prepareToCommit();
        }

        private void finish()
        {
            prepare();
            rewriter.commit();
        }

        @Override
        public void close()
        {
            rewriter.close();
            scanner.close();
            ref.release();
        }
    }

    private interface Change
    {
        void run() throws Throwable;
    }
}
