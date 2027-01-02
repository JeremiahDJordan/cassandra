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
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Assume;
import org.junit.Test;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.datastax.driver.core.exceptions.DriverException;
import com.datastax.driver.core.exceptions.ReadFailureException;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.compaction.CompactionController;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.CompactionIterator;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.writers.CompactionAwareWriter;
import org.apache.cassandra.db.compaction.writers.DefaultCompactionWriter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.ComponentsBuildId;
import org.apache.cassandra.index.sai.disk.json.SegmentFiles;
import org.apache.cassandra.index.sai.disk.json.SegmentHeads;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.index.sai.disk.json.SegmentWriter;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ScannerList;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Ref;
import org.slf4j.LoggerFactory;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The segments of the sstables of a table while they are built again, dropped, damaged or compacted.
 */
public class SegmentsOfSSTablesTest extends SegmentsOfSSTablesTester
{
    private static final int LARGER_CHUNK = 16384;

    /**
     * The build ends after the drop, before or after a new index with the same name is there. That is on another column, but its files have the same names.
     */
    @Test
    public void testDropDuringABuild() throws Throwable
    {
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try
        {
            for (boolean isCreatedDuringTheBuild : new boolean[]{ false, true })
            {
                createTableWithSegments(1);
                Injections.Barrier barrier = hold(SegmentWriter.class, "finish");
                Future<?> build = thread.submit(this::rebuild);
                await(barrier);
                dropIndex("DROP INDEX %s." + index);
                String create = "CREATE CUSTOM INDEX " + index + " ON %s (other) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " + indexOptions();
                if (isCreatedDuringTheBuild)
                    createIndex(create);
                barrier.countDown();
                try
                {
                    build.get();
                }
                catch (Exception e)
                {
                    // it may fail, as its index is gone
                }
                if (!isCreatedDuringTheBuild)
                {
                    assertThat(files()).isEmpty();
                    createIndex(create);
                }
                for (int i = 0; i < 2; i++)
                {
                    assertThat(ids("{\"filter\": {\"kind\": 7}}")).hasSize(ROWS);
                    assertThat(ids("{\"filter\": {\"kind\": 1}}")).isEmpty();
                    startIndex(stopIndex());
                }
                dropIndex("DROP INDEX %s." + index);
                assertThat(files()).isEmpty();
            }
        }
        finally
        {
            thread.shutdownNow();
        }
    }

    /**
     * Each build would read the whole sstable to find that out again.
     */
    @Test
    public void testNoBuildsOfAnSSTableWithTooManyRows() throws Throwable
    {
        withReplicas(() -> {
            createTableWithSegments(2);
            Injections.Counter builds = countScans();
            int limit = SSTableSegmentWriter.maxRows;
            SSTableSegmentWriter.maxRows = ROWS - 1;
            try
            {
                compact();
                for (int i = 0; i < 3; i++)
                {
                    assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
                    waitUntilNothingIsBuilt();
                    assertThat(isQueryable()).isFalse();
                }
                assertThat(builds.get()).isZero();
            }
            finally
            {
                SSTableSegmentWriter.maxRows = limit;
            }
            rebuild();
            assertThat(isQueryable()).isTrue();
            assertThat(sorted()).isEqualTo(expected());
        });
    }

    /**
     * The truncate removes the sstables of the build, or keeps one that was written after it has picked its time.
     */
    @Test
    public void testTruncateDuringTheFirstBuild() throws Throwable
    {
        // one builder, as a second one would let the first go on
        int compactors = DatabaseDescriptor.getConcurrentCompactors();
        DatabaseDescriptor.setConcurrentCompactors(1);
        try
        {
            truncateDuringTheFirstBuild(false);
            truncateDuringTheFirstBuild(true);
        }
        finally
        {
            DatabaseDescriptor.setConcurrentCompactors(compactors);
        }
    }

    private void truncateDuringTheFirstBuild(boolean keepsOne) throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, other text)");
        disableCompaction();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        write(0, 2);
        flush();
        Injections.Barrier beforeTheEnd = hold(ColumnFamilyStore.class, "runWithCompactionsDisabled");
        CompletableFuture<Void> truncate = CompletableFuture.runAsync(table::truncateBlockingWithoutSnapshot);
        await(beforeTheEnd);
        Injections.Barrier build = hold(SSTableSegmentWriter.class, "startPartition");
        index = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " + indexOptions());
        await(build);
        beforeTheEnd.countDown();
        waitForAssert(() -> assertThat(CompactionManager.instance.active.getTableOperations())
                            .anyMatch(operation -> operation.getProgress().operationType() == OperationType.INDEX_BUILD && operation.isStopRequested()),
                      60, TimeUnit.SECONDS);
        if (keepsOne)
        {
            Injections.Barrier afterItsTime = hold(ColumnFamilyStore.class, "runTruncate");
            build.countDown();
            await(afterItsTime);
            write(1, 2);
            flush();
            afterItsTime.countDown();
        }
        else
        {
            build.countDown();
        }
        truncate.get(1, TimeUnit.MINUTES);
        waitForIndexBuilds(index);

        assertThat(table.getLiveSSTables()).hasSize(keepsOne ? 1 : 0);
        assertThat(table.indexManager.isIndexQueryable(index)).isTrue();
        assertThat(ids("{\"filter\": {\"price\": {\"$gte\": 0}}}")).hasSize(keepsOne ? ROWS / 2 : 0);
        write(0, 2);
        assertThat(ids("{\"filter\": {\"price\": {\"$gte\": 0}}}")).hasSize(keepsOne ? ROWS : ROWS / 2);
    }

    /**
     * An operation that is stopped gives the sstables back as other readers, after the first build has chosen what it builds.
     */
    @Test
    public void testReaderIsReplacedDuringTheFirstBuild() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, other text)");
        disableCompaction();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        write(0, 1);
        flush();
        Injections.Barrier afterTheChoice = hold(JsonIndexGroup.class, "builders");
        index = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " + indexOptions());
        await(afterTheChoice);
        // the build that the change starts in the background
        Injections.Barrier inBackground = hold(SSTableSegmentWriter.class, "startPartition");
        SSTableReader before = table.getLiveSSTables().iterator().next();
        try (LifecycleTransaction transaction = table.getTracker().tryModify(before, OperationType.INDEX_SUMMARY))
        {
            transaction.update(before.cloneWithRestoredStart(before.getFirst()), true);
            transaction.finish();
        }
        await(inBackground);
        try
        {
            afterTheChoice.countDown();
            waitForIndexBuilds(index);
            assertThat(table.indexManager.isIndexQueryable(index)).isTrue();
            assertThat(sorted()).isEqualTo(expected());
        }
        finally
        {
            inBackground.countDown();
        }
        assertAnswersInTheEnd("after both builds");
    }

    /**
     * Other nodes ask this one as soon as gossip has started, which is after the tables are open.
     */
    @Test
    public void testIndexIsQueryableWhenTheTableIsOpen() throws Throwable
    {
        createTableWithSegments(3);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        for (boolean isComplete : new boolean[]{ true, false })
        {
            Index stopped = stopIndex();
            if (!isComplete)
                damage("ColumnComplete.db", Damage.DELETED);
            Injections.Barrier task = hold(JsonIndexGroup.class, "buildInitially");
            Index started = new JsonIndex(table, stopped.getIndexMetadata());
            started.register(table.indexManager);
            table.indexManager.markIndexesBuilding(Collections.singleton(started), true, false);
            Future<Void> end;
            StorageService.instance.setStartingModeUnsafe();
            try
            {
                end = table.indexManager.buildIndex(started);
                assertThat(table.indexManager.isIndexQueryable(index)).isEqualTo(isComplete);
            }
            finally
            {
                StorageService.instance.setNormalModeUnsafe();
                task.countDown();
                task.disable();
            }
            if (isComplete)
                assertThat(sorted()).isEqualTo(expected());
            end.get(1, TimeUnit.MINUTES);
            assertThat(sorted()).isEqualTo(expected());
        }
    }

    @Test
    public void testDropDuringACompaction() throws Throwable
    {
        createTableWithSegments(2);
        Injections.Barrier barrier = hold(SegmentWriter.class, "finish");
        Thread compaction = new Thread(this::compact);
        compaction.start();
        await(barrier);
        dropIndex("DROP INDEX %s." + index);
        barrier.countDown();
        compaction.join();
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
        assertThat(files()).isEmpty();
    }

    /**
     * The start of a node compares the files of the sstables that a compaction has replaced with what the log of the compaction says, and refuses to go on if one is newer.
     * It can be stopped before or after the build hands its files over, which it can do when the log has the sstable already.
     */
    @Test
    public void testNodeStartsAfterACompactionDuringABuild() throws Throwable
    {
        for (boolean isHandedOver : new boolean[]{ false, true })
        {
            createTableWithSegments(1);
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            // nothing of it is deleted meanwhile
            Ref<SSTableReader> source = table.getLiveSSTables().iterator().next().ref();
            Thread compaction = new Thread(() -> FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(table, Collections.singleton(source.get().descriptor), 0)));
            Thread rebuild = new Thread(this::rebuild);
            if (isHandedOver)
            {
                // the log has the sstable, but it isn't marked yet
                Injections.Barrier commit = hold(LifecycleTransaction.class, "doCommit");
                compaction.start();
                await(commit);
                sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
                rebuild.start();
                rebuild.join();
                commit.countDown();
                compaction.join();
                assertThat(LifecycleTransaction.removeUnfinishedLeftovers(table)).isTrue();
            }
            else
            {
                Injections.Barrier writing = hold(SegmentWriter.class, "finish");
                Injections.Barrier written = hold(SSTableSegments.class, "publish");
                rebuild.start();
                await(writing);
                compaction.start();
                compaction.join();
                sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
                writing.countDown();
                await(written);
                assertThat(LifecycleTransaction.removeUnfinishedLeftovers(table)).isTrue();
                written.countDown();
                rebuild.join();
            }
            source.release();
            assertThat(sorted()).isEqualTo(expected());
        }
    }

    /**
     * The sstable leaves the table after a rebuild has chosen it and before it begins to write.
     */
    @Test
    public void testCompactionBeforeARebuildWrites() throws Throwable
    {
        createTableWithSegments(1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Injections.Barrier barrier = hold(JsonIndexGroup.class, "writer", "SSTableReader", "SearchLimit");
        Future<?> rebuild = CompletableFuture.runAsync(this::rebuild);
        await(barrier);
        // which doesn't stop the build
        FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(table, Collections.singleton(table.getLiveSSTables().iterator().next().descriptor), 0));
        barrier.countDown();
        rebuild.get(1, TimeUnit.MINUTES);
        LifecycleTransaction.waitForDeletions();
        assertThat(sorted()).isEqualTo(expected());
        String sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next().descriptor.filenamePart();
        assertThat(files()).allMatch(file -> file.name().startsWith(sstable));
    }

    /**
     * The drop comes when the segment of the result is complete and the result isn't in the table yet.
     */
    @Test
    public void testDropWhenACompactionHasWrittenItsSegment() throws Throwable
    {
        createTableWithSegments(2);
        Injections.Barrier barrier = hold(JsonIndexGroup.class, "end");
        Thread compaction = new Thread(this::compact);
        compaction.start();
        await(barrier);
        dropIndex("DROP INDEX %s." + index);
        barrier.countDown();
        compaction.join();
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
        assertThat(files()).isEmpty();
    }

    /**
     * The sources of the compaction are still among the canonical sstables, and the result isn't, though it is complete.
     */
    @Test
    public void testSearchAndDropBeforeACompactionHasCleanedUp() throws Throwable
    {
        for (int interval : new int[]{ -1, 50 })
        {
            int before = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(interval);
            try
            {
                createTableWithSegments(2);
                Injections.Barrier barrier = hold(LifecycleTransaction.class, "doPostCleanup");
                Thread compaction = new Thread(this::compact);
                compaction.start();
                await(barrier);
                assertThat(sorted()).as("interval " + interval).isEqualTo(expected());
                dropIndex("DROP INDEX %s." + index);
                barrier.countDown();
                compaction.join();
                assertThat(files()).as("interval " + interval).isEmpty();
            }
            finally
            {
                DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(before);
            }
        }
    }

    /**
     * The search that has found the damage still has the segment open.
     */
    @Test
    public void testDropWhenASearchHasFoundDamage() throws Exception
    {
        createTableWithSegments(3);
        damageBlocks("RowKeys.db");
        try (JsonIndexView view = group().view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
        {
            for (JsonIndexView.Segment segment : view.segments())
            {
                assertThatThrownBy(() -> {
                    for (int row = 0; row < segment.rowCount(); row++)
                        segment.key(row);
                }).isInstanceOf(CorruptSSTableException.class);
            }
            dropIndex("DROP INDEX %s." + index);
        }
        assertThat(files()).isEmpty();
    }

    /**
     * The first build has ended before its flush, and an operator starts another one.
     */
    @Test
    public void testDamageAfterAFirstBuildThatFailedAndARebuild() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, other text)");
        disableCompaction();
        write(0, 1);
        flush();
        Injections.inject(Injections.newCustom("no_flush")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndex.class).onMethod("stopCompactionsAndFlush"))
                                    .add(ActionBuilder.newActionBuilder().actions().doThrow(IllegalStateException.class, Expression.quote("no flush")))
                                    .build());
        try
        {
            index = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " + indexOptions());
            waitForAssert(() -> assertThat(getCurrentColumnFamilyStore().indexManager.isIndexBuilding(index)).isFalse());
        }
        finally
        {
            Injections.deleteAll();
        }
        getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Set.of(index));
        assertThat(sorted()).isEqualTo(expected());
        damageBlocks("Keys.db");
        assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
        assertAnswersInTheEnd("after the build");
    }

    @Test
    public void testComparisonAfterARebuild() throws Throwable
    {
        createTableWithSegments(1);
        write(0, ROWS);
        DataRange range = DataRange.allData(getCurrentColumnFamilyStore().getPartitioner());
        // A lookup on the damaged segment missed the older version of k0.
        Injections.inject(Injections.newCustom("missed_old_document")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexView.Segment.class).onMethod("find"))
                                    .add(ActionBuilder.newActionBuilder().actions().doReturn("-1"))
                                    .build());
        try (JsonIndexView view = group().view(range.keyRange()))
        {
            assertThat(view.compare(steps -> {})).isNotNull();
        }
        finally
        {
            Injections.deleteAll();
        }
        damageBlocks("RowKeys.db");
        assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
        assertAnswersInTheEnd("after the build");
        try (JsonIndexView view = group().view(range.keyRange()))
        {
            ComparedRows compared = view.compare(steps -> {});
            JsonIndexView.Segment segment = view.segments().get(0);
            int replaced = 0;
            for (int row = 0; row < segment.rowCount(); row++)
                if (compared.replaced(segment, row))
                    replaced++;
            assertThat(replaced).isOne();
        }
    }

    /**
     * The files of a damaged segment stay until the next one is there, so a node that stops before that finds the damage again.
     */
    @Test
    public void testRestartBeforeADamagedSegmentIsBuiltAgain() throws Throwable
    {
        createTableWithSegments(2);
        damageBlocks("RowKeys.db");
        Injections.Barrier build = hold(JsonIndexBuilder.class, "build", "SSTableReader", "long");
        Index stopped;
        try
        {
            assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
            await(build);
            stopped = stopIndex();
        }
        finally
        {
            build.countDown();
        }
        startIndex(stopped);
        assertAnswersInTheEnd("after the restart");
    }

    private interface Action
    {
        void run() throws Throwable;
    }

    /**
     * With other replicas of the table, which this test doesn't have.
     */
    private void withReplicas(Action test) throws Throwable
    {
        schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        try
        {
            test.run();
        }
        finally
        {
            schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        }
    }

    private boolean isQueryable()
    {
        Index.Status status = IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, index);
        boolean isQueryable = getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index);
        assertThat(status).isEqualTo(isQueryable ? Index.Status.BUILD_SUCCEEDED : Index.Status.BUILD_FAILED);
        return isQueryable;
    }

    /**
     * The other replicas answer until all segments can be used again.
     */
    @Test
    public void testIndexIsNotQueryableWithADamagedSegment() throws Throwable
    {
        withReplicas(() -> {
            createTableWithSegments(1);
            Injections.Barrier build = hold(JsonIndexBuilder.class, "build", "SSTableReader", "long");
            try
            {
                assertThat(isQueryable()).isTrue();
                damageBlocks("RowKeys.db");
                assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
                assertThat(isQueryable()).isFalse();
                await(build);
                assertThat(isQueryable()).isFalse();
            }
            finally
            {
                build.countDown();
            }
            assertAnswersInTheEnd("after the build");
            assertThat(isQueryable()).isTrue();
        });
    }

    /**
     * No search comes while the index isn't queryable, and only a search starts the next build.
     */
    @Test
    public void testStoppedBuildOfADamagedSegment() throws Throwable
    {
        withReplicas(() -> {
            createTableWithSegments(1);
            Injections.Barrier build = hold(JsonIndexBuilder.class, "build", "SSTableReader", "long");
            try
            {
                damageBlocks("RowKeys.db");
                assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
                await(build);
                assertThat(isQueryable()).isFalse();
                CompactionManager.instance.stopCompaction(OperationType.INDEX_BUILD.name());
            }
            finally
            {
                build.countDown();
            }
            waitForAssert(() -> assertThat(isQueryable()).isTrue());
            assertAnswersInTheEnd("after another build");
            assertThat(isQueryable()).isTrue();
        });
    }

    /**
     * Only one search comes before the other replicas answer, and it ends at the first of the segments.
     */
    @Test
    public void testStoppedBuildsOfTwoDamagedSegments() throws Throwable
    {
        withReplicas(() -> {
            createTableWithSegments(2);
            damageBlocks("Keys.db");
            Injections.inject(Injections.newCustom("stop")
                                        .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexBuilder.class).onMethod("build", "SSTableReader", "long"))
                                        .add(ActionBuilder.newActionBuilder().actions().doThrow(IllegalStateException.class, Expression.quote("stopped")))
                                        .build());
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            assertThat(table.indexManager.validateSSTableAttachedIndexes(table.getLiveSSTables(), false, true)).isFalse();
            waitUntilNothingIsBuilt();
            Injections.deleteAll();
            assertThat(isQueryable()).isTrue();
            assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
            waitForAssert(() -> assertThat(isQueryable()).isTrue(), 60, TimeUnit.SECONDS);
            assertThat(sorted()).isEqualTo(expected());
        });
    }

    /**
     * A verification opens both of them, and the index is hidden for the first one already when it comes to the second.
     */
    @Test
    public void testTwoDamagedSegmentsThatAreNotOpen() throws Throwable
    {
        withReplicas(() -> {
            createTableWithSegments(2);
            Index stopped = stopIndex();
            for (File file : files())
            {
                if (!file.name().endsWith("+JsonMeta.db"))
                    continue;
                byte[] bytes = Files.readAllBytes(file.toPath());
                // so that it can't be opened
                for (int at = 0; at < bytes.length; at++)
                    bytes[at] ^= 0x55;
                Files.write(file.toPath(), bytes);
            }
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            Index started = new JsonIndex(table, stopped.getIndexMetadata());
            started.register(table.indexManager);
            table.indexManager.makeIndexQueryable(started, Index.Status.BUILD_SUCCEEDED);
            assertThat(table.indexManager.validateSSTableAttachedIndexes(table.getLiveSSTables(), false, true)).isFalse();
            waitForAssert(() -> assertThat(isQueryable()).isTrue(), 60, TimeUnit.SECONDS);
            assertThat(sorted()).isEqualTo(expected());
        });
    }

    /**
     * Nothing else would start the build.
     */
    @Test
    public void testVerificationStartsTheBuild() throws Throwable
    {
        withReplicas(() -> {
            createTableWithSegments(4);
            damageBlocks("Keys.db");
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            Injections.Barrier build = hold(JsonIndexBuilder.class, "build", "SSTableReader", "long");
            try
            {
                assertThat(table.indexManager.validateSSTableAttachedIndexes(table.getLiveSSTables(), false, true)).isFalse();
                assertThat(isQueryable()).isFalse();
                await(build);
            }
            finally
            {
                build.countDown();
            }
            waitForAssert(() -> assertThat(isQueryable()).isTrue(), 60, TimeUnit.SECONDS);
            assertThat(sorted()).isEqualTo(expected());
        });
    }

    /**
     * The damaged segments of all sstables are found at once, as an import stops after a few builds.
     */
    @Test
    public void testImportOfManyDamagedSegments() throws Throwable
    {
        createTableWithSegments(6);
        damageBlocks("Keys.db");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.snapshotWithoutMemtable("damaged");
        String source = Directories.getSnapshotDirectory(table.getDirectories().getCFDirectories().get(0), "damaged").absolutePath();
        table.truncateBlockingWithoutSnapshot();
        assertThat(sorted()).isEmpty();
        assertThat(table.importNewSSTables(Set.of(source), true, true, false, false, true, false, true, false, true)).isEmpty();
        assertThat(sorted()).isEqualTo(expected());
    }

    @Test
    public void testImportOfAnotherVersion() throws Throwable
    {
        createTableWithSegments(2);
        for (File meta : files("JsonMeta.db"))
            SegmentHeads.setVersion(meta.toPath(), 3);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.snapshotWithoutMemtable("other_version");
        String source = Directories.getSnapshotDirectory(table.getDirectories().getCFDirectories().get(0), "other_version").absolutePath();
        table.truncateBlockingWithoutSnapshot();
        assertThat(table.importNewSSTables(Set.of(source), true, true, false, false, true, false, true)).isEmpty();
        waitForAssert(() -> assertThat(isQueryable()).isTrue(), 60, TimeUnit.SECONDS);
        assertThat(sorted()).isEqualTo(expected());
    }

    @Test
    public void testDropWhileTheIndexIsNotQueryable() throws Throwable
    {
        withReplicas(() -> {
            for (int round = 0; round < 5; round++)
            {
                createTableWithSegments(1);
                Injections.Barrier build = hold(JsonIndexBuilder.class, "build", "SSTableReader", "long");
                damageBlocks("RowKeys.db");
                assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
                await(build);
                Thread drop = new Thread(() -> dropIndex("DROP INDEX %s." + index));
                drop.start();
                build.countDown();
                drop.join(TimeUnit.MINUTES.toMillis(1));
                assertThat(drop.isAlive()).isFalse();
                waitForAssert(() -> assertThat(files()).isEmpty());
            }
        });
    }

    /**
     * The only replica goes on with the searches that don't need the sstable.
     */
    @Test
    public void testDamagedSegmentOfTheOnlyReplica() throws Throwable
    {
        createTableWithSegments(1);
        Injections.Barrier build = hold(JsonIndexBuilder.class, "build", "SSTableReader", "long");
        try
        {
            damageBlocks("RowKeys.db");
            assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
            await(build);
            assertThat(isQueryable()).isTrue();
        }
        finally
        {
            build.countDown();
        }
        assertAnswersInTheEnd("after the build");
    }

    /**
     * A wait for the storage that took too long, or an error of it, says nothing of the files.
     */
    @Test
    public void testReadsThatFailWithoutDamage() throws Throwable
    {
        withReplicas(() -> {
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false))
            {
                createTableWithSegments(2);
                Collection<File> files = files();
                for (String failure : List.of("RuntimeException(\"No chunk in time\")", "org.apache.cassandra.io.FSReadError(\"No answer\", new java.io.IOException(\"No answer\"))"))
                {
                    ChunkCache.instance.clear();
                    Injections.inject(Injections.newCustom("no_answer_" + barriers++)
                                                .add(InvokePointBuilder.newInvokePoint().onClass(ChunkCache.class).onMethod("load"))
                                                .add(ActionBuilder.newActionBuilder().actions().doThrow((Object) ("new " + failure)))
                                                .build());
                    try
                    {
                        assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
                    }
                    finally
                    {
                        Injections.deleteAll();
                    }
                    assertThat(isQueryable()).isTrue();
                    assertThat(sorted()).isEqualTo(expected());
                    assertThat(files()).containsExactlyInAnyOrderElementsOf(files);
                }
            }
        });
    }

    /**
     * The storage fails while the segments are opened. Only the search fails, and the next one finds them as they were.
     */
    @Test
    public void testSegmentsThatCantBeOpenedForAWhile() throws Throwable
    {
        withReplicas(() -> {
            createTableWithSegments(2);
            Index stopped = stopIndex();
            Collection<File> files = files();
            Injections.inject(Injections.newCustom("no_answer_" + barriers++)
                                        .add(InvokePointBuilder.newInvokePoint().onClass("org.apache.cassandra.index.sai.disk.json.SegmentHead").onMethod("read"))
                                        .add(ActionBuilder.newActionBuilder().actions().doThrow((Object) "new org.apache.cassandra.io.FSReadError(\"No answer\", new java.io.IOException(\"No answer\"))"))
                                        .build());
            try
            {
                startIndex(stopped);
                assertThat(isQueryable()).isTrue();
                assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
                assertThat(isQueryable()).isTrue();
                getCurrentColumnFamilyStore().indexManager.buildMissingSSTableAttachedIndexes(getCurrentColumnFamilyStore().getLiveSSTables());
                assertThat(files()).containsExactlyInAnyOrderElementsOf(files);

                write(0, 3);
                flush();
                compact();
                assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
                assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
                assertThat(isQueryable()).isTrue();
                waitForAssert(() -> assertThat(files("Keys.db")).hasSize(1));
                files = files();
            }
            finally
            {
                Injections.deleteAll();
            }
            assertThat(sorted()).isEqualTo(expected());
            assertThat(files()).containsExactlyInAnyOrderElementsOf(files);
        });
    }

    /**
     * A provider of the storage chooses how large the chunks of the cache are.
     */
    private void withLargerChunks(Action test) throws Throwable
    {
        Config.DiskAccessMode accessMode = DatabaseDescriptor.getIndexAccessMode();
        Injections.inject(Injections.newCustom("larger_chunks_" + barriers++)
                                    .add(InvokePointBuilder.newInvokePoint().onClass("org.apache.cassandra.index.sai.disk.json.SegmentFiles").onMethod("builder").atExit())
                                    .add(ActionBuilder.newActionBuilder().actions().doAction("$!.bufferSize(" + LARGER_CHUNK + ')'))
                                    .build());
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false))
        {
            // the files of the words follow it
            DatabaseDescriptor.setIndexAccessMode(Config.DiskAccessMode.standard);
            test.run();
        }
        finally
        {
            DatabaseDescriptor.setIndexAccessMode(accessMode);
            Injections.deleteAll();
        }
    }

    @Test
    public void testSearchesWithLargerChunks() throws Throwable
    {
        withLargerChunks(() -> {
            createTableWithSegments(2);
            ChunkCache.instance.clear();
            assertThat(sorted()).isEqualTo(expected());
            assertThat(ids("{\"query\":{\"bool\":{\"filter\":" + filter() + "}}}")).containsExactlyInAnyOrderElementsOf(expected());
            assertThat(ids("{\"sort\": {\"price\": 1}}")).isEqualTo(byPrice(Set.of(0, 1, 2, 3, 4)));
            assertThat(ids("{\"query\":{\"wildcard\":{\"name\":\"*99*\"}}}")).hasSize(38);
        });
    }

    /**
     * Any page of a chunk can be the damaged one, also one that the search doesn't need. The first one of the last file is read only when the segment is opened.
     */
    @Test
    public void testDamagedPageOfALargerChunk() throws Throwable
    {
        withLargerChunks(() -> {
            for (String name : List.of("JsonMeta.db", "Rows.db"))
            {
                createTableWithSegments(1);
                long length = files(name).get(0).length();
                // the last chunk of the last file has the index of the blocks, which each key is looked up in
                long first = Math.max(name.equals("JsonMeta.db") ? PageAware.PAGE_SIZE : 0, (length - 1) / LARGER_CHUNK * LARGER_CHUNK);
                for (long page = first; page < length; page += PageAware.PAGE_SIZE)
                {
                    createTableWithSegments(1);
                    File file = files(name).get(0);
                    byte[] bytes = Files.readAllBytes(file.toPath());
                    bytes[(int) page] ^= 0x55;
                    Files.write(file.toPath(), bytes);
                    ChunkCache.instance.clear();
                    // a search without an end would be a timeout
                    assertThatThrownBy(() -> ids("{\"filter\": {\"kind\": {\"$in\": [1, 3]}}}"), "%s, page at %d of %d", name, page, length).isInstanceOf(ReadFailureException.class);
                    assertAnswersInTheEnd(name + ", page at " + page);
                }
            }
        });
    }

    @Test
    public void testRestartWithDamagedKeys() throws Exception
    {
        assertRestartsWithDamage("Keys.db");
    }

    @Test
    public void testRestartWithDamagedRows() throws Exception
    {
        assertRestartsWithDamage("Rows.db");
    }

    @Test
    public void testRestartWithDamagedRanks() throws Exception
    {
        assertRestartsWithDamage("Ranks.db");
    }

    /**
     * A verification finds a changed byte, and the node stops before the segment is built again. The start compares only the head of the files, so it is up to the searches
     * to find it again.
     */
    private void assertRestartsWithDamage(String name) throws Exception
    {
        createTableWithSegments(1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        int places = 12;
        for (int i = 0; i < places; i++)
        {
            // those of the build before are deleted when nobody uses them
            waitForAssert(() -> assertThat(files(name)).hasSize(1));
            Path file = files(name).get(0).toPath();
            byte[] bytes = Files.readAllBytes(file);
            int place = (int) ((2L * i + 1) * bytes.length / (2 * places));
            bytes[place] ^= 0x55;
            String message = name + " with another byte at " + place + " of " + bytes.length;
            Files.write(file, bytes);
            assertThat(table.indexManager.validateSSTableAttachedIndexes(table.getLiveSSTables(), false, true)).as(message).isFalse();
            Index stopped = stopIndex();
            assertThat(Files.readAllBytes(file)).as(message).isEqualTo(bytes);
            startIndex(stopped);
            try
            {
                assertThat(ids("{\"filter\": {\"kind\": {\"$in\": [0, 1, 2, 3, 4]}}, \"sort\": {\"price\": 1}}")).as(message).isEqualTo(byPrice(Set.of(0, 1, 2, 3, 4)));
            }
            catch (DriverException e)
            {
                // an error is right
            }
            assertAnswersInTheEnd(message);
        }
    }

    /**
     * To forget the replaced rows of an sstable can take as long as the file of all of them is written again.
     */
    @Test
    public void testSearchWhileReplacedRowsAreForgotten() throws Throwable
    {
        createTableWithSegments(2);
        Injections.Barrier barrier = hold(SavedDeadRows.class, "forget");
        Thread compaction = new Thread(this::compact);
        compaction.start();
        await(barrier);
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try
        {
            assertThat(thread.submit(this::sorted).get(5, TimeUnit.SECONDS)).isEqualTo(expected());
        }
        finally
        {
            barrier.countDown();
            thread.shutdownNow();
            compaction.join();
        }
    }

    /**
     * To open a segment can take several reads of a disk.
     */
    @Test
    public void testSearchWhileTheSegmentOfABuildIsOpened() throws Throwable
    {
        createTableWithSegments(1);
        Injections.Barrier barrier = hold(SegmentReader.class, "notWhole");
        Thread build = new Thread(this::rebuild);
        build.start();
        await(barrier);
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try
        {
            int rows = thread.submit(() -> {
                try (JsonIndexView view = group().view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
                {
                    return view.segments().get(0).rowCount();
                }
            }).get(5, TimeUnit.SECONDS);
            assertThat(rows).isEqualTo(ROWS);
        }
        finally
        {
            barrier.countDown();
            thread.shutdownNow();
            build.join();
        }
        assertThat(sorted()).isEqualTo(expected());
    }

    /**
     * A search opens the segment that a flush has written while a rebuild puts another one in its place and deletes its files.
     */
    @Test
    public void testSegmentReplacedWhileASearchOpensIt() throws Throwable
    {
        createTableWithSegments(0);
        write(0, 1);
        ExecutorService threads = Executors.newFixedThreadPool(2);
        Injections.Barrier added = hold(JsonIndexGroup.class, "openAll");
        Injections.Barrier opened = null;
        try
        {
            Future<?> flush = threads.submit(() -> flush());
            await(added);
            opened = hold(SegmentFiles.class, "openMeta");
            Future<List<String>> search = threads.submit(this::sorted);
            await(opened);
            added.countDown();
            flush.get();
            rebuild();
            waitForAssert(() -> assertThat(files("Keys.db")).hasSize(1).allMatch(file -> !file.name().contains("+1+")));
            opened.countDown();
            assertThat(search.get()).isEqualTo(expected());
        }
        finally
        {
            added.countDown();
            if (opened != null)
                opened.countDown();
            threads.shutdownNow();
        }
    }

    @Test
    public void testRebuildOfUnknownVersionAtStartup() throws Throwable
    {
        createTableWithSegments(3);
        Index stopped = stopIndex();
        List<File> heads = files("JsonMeta.db");
        for (File meta : heads)
            SegmentHeads.setVersion(meta.toPath(), 100);
        // several threads build
        Injections.Hold build = Injections.newHold("first_build_at_startup")
                                          .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexBuilder.class).onMethod("build", "SSTableReader", "long"))
                                          .build();
        Injections.inject(build);
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        Logger logger = (Logger) LoggerFactory.getLogger(SSTableSegments.class);
        logger.addAppender(log);
        try
        {
            CompletableFuture<Void> start = CompletableFuture.runAsync(() -> {
                try
                {
                    startIndex(stopped);
                }
                catch (Exception e)
                {
                    throw new RuntimeException(e);
                }
            });
            build.awaitHeld();
            assertThatThrownBy(this::sorted).isInstanceOf(DriverException.class);
            build.release();
            start.get(1, TimeUnit.MINUTES);
            assertThat(sorted()).isEqualTo(expected());
        }
        finally
        {
            logger.detachAppender(log);
        }
        // nothing is damaged
        assertThat(log.list).extracting(ILoggingEvent::getLevel).doesNotContain(Level.ERROR, Level.WARN);
        assertThat(log.list).extracting(ILoggingEvent::getFormattedMessage).filteredOn(message -> message.contains("version 100")).hasSize(1).first().asString().contains(index);
        waitForAssert(() -> assertThat(files("JsonMeta.db")).hasSize(3).doesNotContainAnyElementsOf(heads));
    }

    /**
     * Those of builds that no TOC lists, one that is complete and one that isn't, by a process that is gone.
     */
    @Test
    public void testFilesThatAreLeftAtTheStart() throws Exception
    {
        createTableWithSegments(2);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<File> complete = new HashSet<>(files());
        Index stopped = stopIndex();
        for (File file : complete)
        {
            Files.copy(file.toPath(), new File(file.parent(), file.name().replace("+1+", "+7+")).toPath());
            if (!file.name().endsWith("+ColumnComplete.db"))
                Files.copy(file.toPath(), new File(file.parent(), file.name().replace("+1+", "+8+")).toPath());
        }
        // as a start finds them
        for (SSTableReader sstable : table.getLiveSSTables())
        {
            Set<Component> left = new HashSet<>();
            for (Component component : sstable.components())
                left.add(new Component(component.type, component.name.replace("+1+", "+7+")));
            byte[] toc = Files.readAllBytes(sstable.descriptor.fileFor(SSTableFormat.Components.TOC).toPath());
            sstable.registerComponents(left, table.getTracker());
            Files.write(sstable.descriptor.fileFor(SSTableFormat.Components.TOC).toPath(), toc);
        }
        startIndex(stopped);
        assertThat(sorted()).isEqualTo(expected());
        for (SSTableReader sstable : table.getLiveSSTables())
            assertThat(sstable.components()).noneMatch(component -> component.name.contains("+7+")).anyMatch(component -> component.name.contains("+1+"));

        rebuild();
        assertThat(sorted()).isEqualTo(expected());
        for (SSTableReader sstable : table.getLiveSSTables())
            assertThat(sstable.components()).noneMatch(component -> component.name.contains("+1+")).anyMatch(component -> component.name.contains("+9+"));
    }

    private JsonIndexGroup group()
    {
        return (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
    }

    /**
     * The table never hears what becomes of such sstables, so the compaction has to close their segments itself.
     */
    @Test
    public void testCompactionOfSSTablesThatArentInTheTable() throws Exception
    {
        Path openFiles = Path.of("/proc/self/fd");
        Assume.assumeTrue(Files.isDirectory(openFiles));
        createTableWithSegments(2);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        File source = table.getDirectories().getCFDirectories().get(0);
        File copy = new File(Files.createTempDirectory("compaction"), source.parent().name() + '/' + source.name());
        copy.tryCreateDirectories();
        List<SSTableReader> sstables = new ArrayList<>();
        for (SSTableReader sstable : table.getLiveSSTables())
        {
            for (Component component : sstable.components())
                Files.copy(sstable.descriptor.fileFor(component).toPath(), copy.resolve(sstable.descriptor.fileFor(component).name()).toPath());
            sstables.add(SSTableReader.open(table, Descriptor.fromFile(copy.resolve(sstable.getDataFile().name()))));
        }
        Set<File> before = new HashSet<>(files());

        try (LifecycleTransaction transaction = LifecycleTransaction.offline(OperationType.COMPACTION, table.metadata, sstables))
        {
            long now = FBUtilities.nowInSeconds();
            Set<SSTableReader> inputs = new HashSet<>(sstables);
            Collection<SSTableReader> outputs;
            try (CompactionAwareWriter writer = new DefaultCompactionWriter(table, table.getDirectories(), transaction, inputs);
                 ScannerList scanners = table.getCompactionStrategy().getScanners(inputs);
                 CompactionController controller = new CompactionController(table, inputs, table.gcBefore(now));
                 CompactionIterator rows = new CompactionIterator(OperationType.COMPACTION, scanners.scanners, controller, now, nextTimeUUID()))
            {
                while (rows.hasNext())
                    writer.append(rows.next());
                outputs = writer.finish();
            }
            for (SSTableReader output : outputs)
                output.selfRef().release();
        }
        LifecycleTransaction.waitForDeletions();

        Set<File> written = new HashSet<>(files());
        written.removeAll(before);
        assertThat(written).anyMatch(file -> file.name().endsWith("+JsonMeta.db"));
        Set<String> names = new HashSet<>();
        for (File file : written)
            names.add(file.absolutePath());
        assertNoOpenFiles(openFiles, copy, names);
    }

    @Test
    public void testFailedOpenForMerge() throws Throwable
    {
        Path openFiles = Path.of("/proc/self/fd");
        Assume.assumeTrue(Files.isDirectory(openFiles));
        createTableWithSegments(1);
        File directory = getCurrentColumnFamilyStore().getDirectories().getCFDirectories().get(0);
        try (JsonIndexView view = group().view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
        {
            SSTableSegment segment = view.segments().get(0).segment;
            Injections.inject(Injections.newCustom("no_row_keys")
                                        .add(InvokePointBuilder.newInvokePoint().onClass(ChannelProxy.class).onMethod("sharedCopy"))
                                        .add(ActionBuilder.newActionBuilder().conditions().when("$0.filePath().endsWith(\"+RowKeys.db\")")
                                                          .actions().doThrow(RuntimeException.class, "\"No row keys\""))
                                        .build());
            try
            {
                assertThatThrownBy(segment::source).hasMessage("No row keys");
            }
            finally
            {
                Injections.deleteAll();
            }
            dropIndex("DROP INDEX %s." + index);
        }
        assertNoOpenFiles(openFiles, directory, Collections.emptySet());
    }

    private static void assertNoOpenFiles(Path openFiles, File copy, Set<String> names) throws IOException
    {
        List<String> open = new ArrayList<>();
        try (DirectoryStream<Path> all = Files.newDirectoryStream(openFiles))
        {
            for (Path file : all)
            {
                String name;
                try
                {
                    name = Files.readSymbolicLink(file).toString();
                }
                catch (IOException e)
                {
                    // closed meanwhile
                    continue;
                }
                if (name.contains("SAI+") && (name.startsWith(copy.absolutePath()) || names.contains(name)))
                    open.add(name);
            }
        }
        assertThat(open).isEmpty();
    }

    /**
     * Without memory for a build each document is a part of its own. Some rows have none.
     */
    @Test
    public void testBuildWithManyParts() throws Throwable
    {
        createTableWithSegments(0);
        write(0, 1);
        for (int i = 0; i < ROWS; i += 7)
            execute("INSERT INTO %s (id, other) VALUES (?, '{}')", "without" + i);
        flush();
        int bufferSpace = DatabaseDescriptor.getSAISegmentWriteBufferSpace();
        DatabaseDescriptor.setSAISegmentWriteBufferSpace(0);
        try
        {
            rebuild();
        }
        finally
        {
            DatabaseDescriptor.setSAISegmentWriteBufferSpace(bufferSpace);
        }
        assertThat(sorted()).isEqualTo(expected());
        assertThat(ids("{\"filter\": {\"name\": {\"$gte\": \"n19\", \"$lt\": \"n1901\"}}}")).containsExactlyInAnyOrder("k19", "k190", "k1900");
        for (File file : files())
            assertThat(file.name()).doesNotContainPattern("_part\\d+_");
    }

    /**
     * The segments of different sstables are built at the same time, when an index is created and when it is built again.
     */
    @Test
    public void testBuildOfSeveralSSTablesAtOnce() throws Throwable
    {
        createTableWithSegments(4);
        String create = "CREATE CUSTOM INDEX " + index + " ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " + indexOptions();
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try
        {
            for (boolean isNew : new boolean[]{ true, false })
            {
                if (isNew)
                    dropIndex("DROP INDEX %s." + index);
                // it goes on when two builds have come to it
                Injections.Barrier barrier = Injections.newBarrier("two_builds" + barriers++, 2, false)
                                                       .add(InvokePointBuilder.newInvokePoint().onClass(SegmentWriter.class).onMethod("finish"))
                                                       .build();
                Injections.inject(barrier);
                thread.submit(() -> {
                    if (isNew)
                        createIndex(create);
                    else
                        rebuild();
                }).get(15, TimeUnit.SECONDS);
                barrier.disable();
                assertThat(sorted()).isEqualTo(expected());
            }
        }
        finally
        {
            thread.shutdownNow();
        }
    }

    /**
     * No search misses a row, and a drop leaves nothing. The index can't be asked while all of it is built again.
     */
    @Test
    public void testRebuildsAndCompactionsTogether() throws Exception
    {
        createTableWithSegments(3);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        AtomicBoolean isOver = new AtomicBoolean();
        ExecutorService threads = Executors.newFixedThreadPool(4);
        try
        {
            List<Future<?>> others = new ArrayList<>();
            others.add(threads.submit(() -> {
                while (!isOver.get())
                {
                    try
                    {
                        assertThat(sorted()).isEqualTo(expected());
                    }
                    catch (DriverException e)
                    {
                        // the index isn't available
                    }
                }
            }));
            others.add(threads.submit(() -> {
                while (!isOver.get())
                {
                    try
                    {
                        rebuild();
                    }
                    catch (RuntimeException e)
                    {
                        // a major compaction stops it
                        if (!Throwables.isCausedBy(e, CompactionInterruptedException.class))
                            throw e;
                    }
                }
            }));
            others.add(threads.submit(() -> {
                while (!isOver.get())
                    table.indexManager.buildMissingSSTableAttachedIndexes(table.getLiveSSTables());
            }));
            others.add(threads.submit(() -> {
                while (!isOver.get())
                    table.indexManager.validateSSTableAttachedIndexes(table.getLiveSSTables(), false, true);
            }));
            for (int i = 0; i < 20; i++)
            {
                write(i % 3, 3);
                flush();
                if (i % 2 == 1)
                    compact();
            }
            isOver.set(true);
            for (Future<?> other : others)
                other.get();
        }
        finally
        {
            isOver.set(true);
            threads.shutdownNow();
        }
        rebuild();
        assertAnswersInTheEnd("at the end");
        dropIndex("DROP INDEX %s." + index);
        // those of SSTables that were compacted go a little later
        waitForAssert(() -> assertThat(files()).isEmpty());
    }

    /**
     * Opening many overlapping sstables at startup publishes one snapshot rather than one per sstable.
     */
    @Test
    public void testStartWithManyOverlappingSSTablesComparesPairsOnce() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
        int tables = 50;
        for (int i = 0; i < tables; i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES ('a', ?)", "{\"price\": " + i + '}');
            execute("INSERT INTO %s (id, doc) VALUES ('z', ?)", "{\"price\": " + (tables + i) + '}');
            flush();
        }
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(tables);
        Index stopped = stopIndex();
        Injections.Counter comparisons = Injections.newCounter("can_be_replaced_by")
                                                   .add(InvokePointBuilder.newInvokePoint().onClass(SSTableSegment.class).onMethod("canBeReplacedBy", "SSTableSegment"))
                                                   .build();
        Injections.inject(comparisons);
        try
        {
            startIndex(stopped);
        }
        finally
        {
            Injections.deleteAll();
        }
        assertThat(comparisons.get()).isPositive().isLessThanOrEqualTo(2L * tables * (tables - 1));
        assertThat(ids("{\"sort\": {\"price\": 1}}")).containsExactly("a", "z");
    }

    private static final AtomicInteger openings = new AtomicInteger();

    public static boolean isLastOpening()
    {
        if (openings.incrementAndGet() < 8)
            return false;
        // the others are open then
        sleepUninterruptibly(300, TimeUnit.MILLISECONDS);
        return true;
    }

    /**
     * Several threads open the segments at a start. An error of one of them leaves none open.
     */
    @Test
    public void testErrorWhileManySegmentsAreOpened() throws Throwable
    {
        createTableWithSegments(8);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Index stopped = stopIndex();
        new JsonIndex(table, stopped.getIndexMetadata()).register(table.indexManager);
        openings.set(0);
        Injections.inject(Injections.newCustom("one_error")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(SegmentFiles.class).onMethod("openMeta"))
                                    .add(ActionBuilder.newActionBuilder().conditions().when("org.apache.cassandra.index.sai.json.SegmentsOfSSTablesTest.isLastOpening()").actions().doThrow((Object) "new java.lang.AssertionError()"))
                                    .build());
        try
        {
            assertThatThrownBy(() -> group().segments.openAllIfPossible(table.getLiveSSTables())).isInstanceOf(AssertionError.class);
            assertThat(openIndexFiles(table.name)).isEmpty();
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    private static List<String> openIndexFiles(String table) throws IOException
    {
        List<String> open = new ArrayList<>();
        for (File descriptor : new File("/proc/self/fd").tryList())
        {
            try
            {
                String file = Files.readSymbolicLink(descriptor.toPath()).toString();
                if (file.contains(table) && file.endsWith("JsonMeta.db"))
                    open.add(file);
            }
            catch (NoSuchFileException e)
            {
                // closed meanwhile
            }
        }
        return open;
    }

    private static final AtomicInteger readsOfBatch = new AtomicInteger();

    public static boolean isSecondReadOfBatch()
    {
        return Thread.currentThread().getName().equals("open-batch") && readsOfBatch.incrementAndGet() == 2;
    }

    /**
     * A segment that was read before another thread has found it damaged isn't used. The new one that is built in the background can be there at any time.
     */
    @Test
    public void testSegmentDamagedBetweenReadAndInstallIsNotInstalled() throws Throwable
    {
        createTableWithSegments(2);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<SSTableReader> sstables = new ArrayList<>(table.getLiveSSTables());
        SSTableReader first = sstables.get(0);
        SSTableReader second = sstables.get(1);
        Index stopped = stopIndex();

        Index started = new JsonIndex(table, stopped.getIndexMetadata());
        started.register(table.indexManager);
        SSTableSegments segments = group().segments;
        ComponentsBuildId damaged = segments.build(first).buildId();

        readsOfBatch.set(0);
        Injections.Hold hold = Injections.newHold("hold_second_read")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(SSTableSegments.class).onMethod("read"))
                                         .withLastActionBuilder(action -> action.conditions().when("org.apache.cassandra.index.sai.json.SegmentsOfSSTablesTest.isSecondReadOfBatch()"))
                                         .build();
        Injections.inject(hold);
        AtomicReference<List<SSTableReader>> missing = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread opener = new Thread(() -> {
            try
            {
                missing.set(segments.openAllIfPossible(List.of(first, second)));
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        }, "open-batch");
        opener.start();
        try
        {
            hold.awaitHeld();
            // Damage first's JsonMeta.db after open-batch has already read first, then mark first damaged
            for (File file : files("JsonMeta.db"))
            {
                if (file.name().contains(first.descriptor.id.toString()))
                    Damage.WRONG_FOOTER.apply(file.toPath());
            }
            assertThat(segments.isUsable(first, true)).isFalse();
        }
        finally
        {
            hold.release();
            opener.join(TimeUnit.SECONDS.toMillis(30));
            Injections.deleteAll();
        }
        assertThat(opener.isAlive()).isFalse();
        assertThat(failure.get()).isNull();
        assertThat(missing.get()).isSubsetOf(first);
        SSTableSegment openedFirst = segments.reference(first);
        if (openedFirst != null)
        {
            assertThat(openedFirst.files.indexComponents().buildId()).isNotEqualTo(damaged);
            openedFirst.release();
        }
        SSTableSegment openedSecond = segments.reference(second);
        assertThat(openedSecond).isNotNull();
        openedSecond.release();
    }

    /**
     * Whoever stops a build doesn't wait for the end of a large partition.
     */
    @Test
    public void testStopWithinAPartition() throws Throwable
    {
        createTable("CREATE TABLE %s (tenant int, id int, doc text, PRIMARY KEY (tenant, id))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "'");
        for (int i = 0; i < 2 * SSTableSegment.ROWS_BETWEEN_CHECKS; i++)
            execute("INSERT INTO %s (tenant, id, doc) VALUES (1, ?, '{\"n\": 1}')", i);
        flush();

        Injections.Barrier barrier = hold(SSTableSegmentWriter.class, "startPartition");
        Future<?> rebuild = CompletableFuture.runAsync(this::rebuild);
        await(barrier);
        CompactionManager.instance.stopCompaction(OperationType.INDEX_BUILD.name());
        barrier.countDown();
        var stopped = assertThatThrownBy(() -> rebuild.get(1, TimeUnit.MINUTES)).hasRootCauseInstanceOf(CompactionInterruptedException.class).rootCause();
        // a scan of a trie table tells its position at the start of each partition
        stopped.hasMessageNotContaining(", 0 / ");
    }
}
