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

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.FileUtils;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDefinitionDigest;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SSTableIndexWriter;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.IndexMetadata;

import static org.apache.cassandra.config.CassandraRelevantProperties.IMMUTABLE_SAI_COMPONENTS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An index created on an existing table is built from the data, never from components of an index of the same name
 * already on disk. The stale components are those of an index "stale_idx" on column {@code t}; the new index of that
 * name is on column {@code a}, where 14 of the 100 rows have {@code a = 'a3'}.
 */
public class StaleSameNameIndexComponentsTest extends SAITester
{
    private static final String SCHEMA = "CREATE TABLE %s (pk int PRIMARY KEY, t text, a ascii, o int, n text)";
    private static final String INDEX = "stale_idx";
    private static final String NGRAM_INDEX = "CREATE CUSTOM INDEX text_index ON %s(text_value) USING 'StorageAttachedIndex' WITH OPTIONS = " +
                                              "{'index_analyzer': '{\"tokenizer\":{\"name\":\"ngram\", " +
                                              "\"args\":{\"minGramSize\":\"1\", \"maxGramSize\":\"1\"}}}'}";

    private static final AtomicInteger writerPauses = new AtomicInteger();

    private static volatile boolean writerArmed;
    private static volatile String pausedIndex = INDEX;
    private static volatile boolean buildArmed;

    private static volatile CountDownLatch buildDone;

    // the armed holds, which pauseIndexWriter and pauseInitialBuild take
    private static volatile Injections.Hold armedWriterHold;
    private static volatile Injections.Hold armedInitialBuildHold;

    private static final AtomicInteger tocFailures = new AtomicInteger();

    private boolean defaultImmutableSetting;

    // called by Byteman, in a method of SSTableIndexWriter
    public static void pauseIndexWriter(Object writer) throws Exception
    {
        if (!writerArmed)
            return;
        Field field = SSTableIndexWriter.class.getDeclaredField("indexContext");
        field.setAccessible(true);
        if (!pausedIndex.equals(((IndexContext) field.get(writer)).getIndexName()))
            return;
        writerArmed = false;
        armedWriterHold.arrive();
    }

    // called by Byteman, in StorageAttachedIndex#startInitialBuild
    public static void pauseInitialBuild() throws InterruptedException
    {
        if (!buildArmed)
            return;
        buildArmed = false;
        armedInitialBuildHold.arrive();
    }

    @Before
    public void saveImmutableSetting()
    {
        defaultImmutableSetting = IMMUTABLE_SAI_COMPONENTS.getBoolean();
    }

    @After
    public void restoreImmutableSettingAndInjections()
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(defaultImmutableSetting);
        Injections.deleteAll();
        Injections.Hold.releaseAll();
        tocFailures.set(0);
        pausedIndex = INDEX;
    }

    /**
     * SSTables carrying the components of an index of the same name (in another table) are imported into a table
     * without indexes, then the index is created.
     */
    @Test
    public void testImportedComponents() throws Throwable
    {
        testImportedComponents(false);
    }

    @Test
    public void testImportedComponentsWithImmutableComponents() throws Throwable
    {
        testImportedComponents(true);
    }

    private void testImportedComponents(boolean immutable) throws Throwable
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(immutable);
        createTableWithStaleIndex();
        importInto(saveSSTableFiles());

        createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        assertBuiltFromData();
    }

    /**
     * SSTables carrying the components of an index of the same definition (in another table) are imported into a table
     * without indexes, then the index is created: it uses them, without building the SSTables again.
     */
    @Test
    public void testImportedComponentsOfSameDefinition() throws Throwable
    {
        createTable(SCHEMA);
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX other_idx ON %s(o) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        insertRows();
        flush();
        importInto(saveSSTableFiles());
        SSTableReader sstable = sstable();
        Map<String, Object> imported = indexFileKeys(sstable);
        assertThat(imported).isNotEmpty();

        createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        assertThat(indexFileKeys(sstable)).isEqualTo(imported);
        assertBuiltFromData();
    }

    /**
     * A flush has written the files of the index when it is dropped and created again with the same definition: the new
     * index uses them, and builds only the SSTable flushed before, whose files the drop deleted; it returns every row.
     * When the flush hasn't written the files of the index yet, it writes none, and the new index builds both SSTables.
     */
    @Test
    public void testIdenticalIndexCreatedAcrossFlush() throws Throwable
    {
        testIdenticalIndexCreatedAcrossFlush(true);
        // index names are unique in the keyspace
        schemaChange("DROP TABLE " + KEYSPACE + '.' + currentTable());
        testIdenticalIndexCreatedAcrossFlush(false);
    }

    private void testIdenticalIndexCreatedAcrossFlush(boolean indexWritersCompleted) throws Throwable
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(false);
        createTable(SCHEMA);
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX other_idx ON %s(o) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        insertRows(0, 100);
        flush();
        insertRows(100, 200);

        InvokePointBuilder complete = InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexWriter.class).onMethod("complete");
        Injections.Hold flushHold = injectFlushPause(indexWritersCompleted ? complete.atExit() : complete.atEntry());
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        CompletableFuture<Void> flush = CompletableFuture.runAsync(() -> cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS));
        Injections.Counter built;
        try
        {
            flushHold.awaitHeld();
            dropIndex("DROP INDEX %s." + INDEX);
            built = countBuiltSSTables();
            createIndexAsync("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
            flushHold.release();
            flush.get(60, TimeUnit.SECONDS);
        }
        finally
        {
            Injections.Hold.releaseAll();
        }
        waitForTableIndexesQueryable();
        assertThat(execute("SELECT pk FROM %s WHERE a = 'a3'")).hasSize(29);
        assertThat(built.get()).isEqualTo(indexWritersCompleted ? 1 : 2);
        simulateNodeRestart();
        assertThat(execute("SELECT pk FROM %s WHERE a = 'a3'")).hasSize(29);
        assertThat(built.get()).isEqualTo(indexWritersCompleted ? 1 : 2);
        Injections.deleteAll();
    }

    // called by Byteman
    public static void buildDone()
    {
        buildDone.countDown();
    }

    /** The file keys (inodes) of the files of {@link #INDEX} on the provided SSTable, by name. */
    private static Map<String, Object> indexFileKeys(SSTableReader sstable) throws IOException
    {
        Map<String, Object> keys = new TreeMap<>();
        for (String name : indexFileSizes(sstable).keySet())
            keys.put(name, Files.readAttributes(sstable.descriptor.directory.toPath().resolve(name), BasicFileAttributes.class).fileKey());
        return keys;
    }

    /**
     * A DROP INDEX whose removal of the components didn't reach the disk (e.g. the node stopped right after the schema
     * change): the TOC still lists them, and their files are there, when an index of the same name is created. CREATE
     * INDEX unlists and deletes them before the initial build, so that, without immutable components, the build of the
     * new index writes files of the same names anew rather than append to them.
     */
    @Test
    public void testComponentsOfAnInterruptedDrop() throws Throwable
    {
        testComponentsOfAnInterruptedDrop(false);
    }

    private void testComponentsOfAnInterruptedDrop(boolean immutable) throws Throwable
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(immutable);
        createTableWithStaleIndex();
        SSTableReader sstable = sstable();
        Set<Component> components = indexComponents(sstable);
        Path saved = saveSSTableFiles();
        dropIndex("DROP INDEX %s." + INDEX);
        awaitDeleted(sstable, components);
        // as if the drop hadn't removed them
        restoreFiles(sstable, saved, components);
        sstable.registerComponents(components, getCurrentColumnFamilyStore().getTracker());
        assertThat(components).allMatch(c -> sstable.descriptor.fileFor(c).exists());
        assertThat(SSTable.readTOC(sstable.descriptor, false)).containsAll(components);

        Injections.Hold buildHold = Injections.newHold("build")
                                              .add(InvokePointBuilder.newInvokePoint()
                                                                     .onClass(StorageAttachedIndex.class)
                                                                     .onMethod("startInitialBuild")
                                                                     .atEntry())
                                              .build();
        Injections.inject(buildHold);
        createIndexAsync("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
        buildHold.awaitHeld();
        assertThat(components).noneMatch(c -> sstable.descriptor.fileFor(c).exists());
        assertThat(indexComponents(sstable)).isEmpty();
        assertThat(SSTable.readTOC(sstable.descriptor, false)).doesNotContainAnyElementsOf(components);
        buildHold.release();
        waitForTableIndexesQueryable();
        assertBuiltFromData();
        if (!immutable)
            assertSameFilesAsAfterARebuild(sstable);
    }

    /**
     * An SSTable written by DSE 6.8 (format bb), whose TOC doesn't list its SAI files, carries the files of an index
     * "text_index" on whole values: the ngram index of the name is built from the data.
     */
    @Test
    public void testDSE68SSTable() throws Throwable
    {
        SSTableReader sstable = loadDse68SSTable();
        int matching = 0;
        for (UntypedResultSet.Row row : execute("SELECT text_value FROM %s"))
            if (row.getString("text_value").contains("1"))
                matching++;
        assertThat(matching).isEqualTo(19);

        createNgramIndex();
        waitForTableIndexesQueryable();
        assertThat(execute("SELECT pk FROM %s WHERE text_value : '1'")).hasSize(matching);
    }

    /**
     * A compaction's output is live (opened early) before its index writers complete. The compaction is paused before
     * it writes the completion marker of the stale index, which is dropped and created again on a, its initial build
     * held until the compaction commits: the new index builds the compacted SSTable.
     */
    @Test
    public void testCompactionOutputOpenedEarlyAcrossDropAndCreate() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithTwoSSTablesOfStaleIndexOnN();
        Injections.inject(indexWriterPause(),
                          initialBuildPause(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndex.class).onMethod("startInitialBuild").atEntry()));
        writerArmed = true;
        CompletableFuture<Void> compaction = CompletableFuture.runAsync(cfs::forceMajorCompaction);
        try
        {
            armedWriterHold.awaitHeld();
            buildArmed = true;
            dropIndex("DROP INDEX %s." + INDEX);
            createIndexAsync("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
            armedWriterHold.release();
            armedInitialBuildHold.awaitHeld();
            compaction.get(60, TimeUnit.SECONDS);
            armedInitialBuildHold.release();
        }
        finally
        {
            writerArmed = false;
            buildArmed = false;
            Injections.Hold.releaseAll();
            Injections.deleteAll();
        }
        waitForTableIndexesQueryable();
        assertThat(execute("SELECT pk FROM %s WHERE a = 'a3'")).hasSize(29);
    }

    /**
     * Table with an index {@link #INDEX} on column n, which has no values, another one on column o, and two SSTables of
     * 100 rows each.
     */
    private ColumnFamilyStore createTableWithTwoSSTablesOfStaleIndexOnN() throws Throwable
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(false);
        createTable(SCHEMA);
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(n) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX other_idx ON %s(o) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        insertRows(0, 100);
        flush();
        insertRows(100, 200);
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThat(cfs.getLiveSSTables()).hasSize(2);
        return cfs;
    }

    /**
     * The initial build of the index is held while it writes the files of an SSTable, and the index is dropped: CREATE
     * INDEX of the same name is rejected until that build has stopped, then builds the new index from the data.
     */
    @Test
    public void testCreateRejectedWhileBuildOfDroppedIndexRuns() throws Throwable
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(false);
        createTable(SCHEMA);
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX other_idx ON %s(o) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        insertRows();
        flush();

        Injections.inject(indexWriterPause());
        try
        {
            writerArmed = true;
            createIndexAsync("CREATE CUSTOM INDEX " + INDEX + " ON %s(t) USING 'StorageAttachedIndex'");
            armedWriterHold.awaitHeld();
            dropIndex("DROP INDEX %s." + INDEX);
            assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(String.format(StorageAttachedIndex.DROPPED_INDEX_STILL_BUILDING_MESSAGE, INDEX));
            armedWriterHold.release();
        }
        finally
        {
            Injections.Hold.releaseAll();
            Injections.deleteAll();
        }
        // until the build of the dropped index has stopped
        waitForAssert(() -> assertThatCode(() -> createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'")).doesNotThrowAnyException(),
                      30, TimeUnit.SECONDS);
        waitForTableIndexesQueryable();
        assertBuiltFromData();
    }

    /**
     * A compaction's index writer of the stale index has checked that its index isn't dropped and is about to write its
     * completion marker when the index is dropped: the compaction output keeps no file of the dropped index.
     */
    @Test
    public void testIndexDroppedAsCompactionWritesCompletionMarker() throws Throwable
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(false);
        createTable(SCHEMA);
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX other_idx ON %s(o) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        insertRows(0, 50);
        flush();
        insertRows(50, 100);
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        Injections.inject(indexWriterPause(writerPoint("complete").atInvoke("markComplete")));
        writerArmed = true;
        CompletableFuture<Void> compaction = CompletableFuture.runAsync(cfs::forceMajorCompaction);
        try
        {
            armedWriterHold.awaitHeld();
            dropIndex("DROP INDEX %s." + INDEX);
            armedWriterHold.release();
            compaction.get(60, TimeUnit.SECONDS);
        }
        finally
        {
            Injections.Hold.releaseAll();
            Injections.deleteAll();
        }
        SSTableReader output = sstable();
        assertThat(indexFilesOnDisk(output)).isEmpty();
        assertThat(indexComponents(output)).isEmpty();
    }

    /** Pauses an SSTable index writer of {@link #pausedIndex} before it writes its metadata, once armed. */
    private static Injection indexWriterPause()
    {
        return indexWriterPause(writerPoint("writeSegmentsMetadata").atEntry());
    }

    /** Pauses an SSTable index writer of {@link #pausedIndex} at the provided point, once armed. */
    private static Injection indexWriterPause(InvokePointBuilder at)
    {
        armedWriterHold = Injections.newHold("writer").build();
        return Injections.newCustom("pause_index_writer_" + writerPauses.incrementAndGet())
                         .add(at)
                         .add(ActionBuilder.newActionBuilder()
                                           .actions()
                                           .doAction(StaleSameNameIndexComponentsTest.class.getName() + ".pauseIndexWriter($0)"))
                         .build();
    }

    /** Pauses the initial build at the provided point, once armed. */
    private static Injection initialBuildPause(InvokePointBuilder at)
    {
        armedInitialBuildHold = Injections.newHold("initial_build").build();
        return Injections.newCustom("pause_initial_build")
                         .add(at)
                         .add(ActionBuilder.newActionBuilder()
                                           .actions()
                                           .doAction(StaleSameNameIndexComponentsTest.class.getName() + ".pauseInitialBuild()"))
                         .build();
    }

    private static Injections.Hold injectFlushPause(InvokePointBuilder at) throws Throwable
    {
        Injections.Hold flush = Injections.newHold("flush")
                                          .add(at)
                                          .build();
        Injections.inject(flush);
        return flush;
    }

    /**
     * A flush has its index writers, not completed, when the index is dropped and one of the same name is created on
     * another column: the flush writes nothing for the dropped index.
     */
    @Test
    public void testFlushInFlightAcrossDropAndCreate() throws Throwable
    {
        testFlushInFlightAcrossDrop(false, true);
    }

    /**
     * Same, when the flush has completed its index writers, and the SSTable is not yet added: their completion markers
     * hold the definition of the dropped index, and the new index builds the SSTable once it is added.
     */
    @Test
    public void testFlushedSSTableAddedAfterDropAndCreate() throws Throwable
    {
        testFlushInFlightAcrossDrop(true, true);
    }

    private void testFlushInFlightAcrossDrop(boolean indexWritersCompleted, boolean create) throws Throwable
    {
        createTable(SCHEMA);
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(t) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX other_idx ON %s(o) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        insertRows();

        InvokePointBuilder complete = InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexWriter.class).onMethod("complete");
        Injections.Hold flushHold = injectFlushPause(indexWritersCompleted ? complete.atExit() : complete.atEntry());
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        CompletableFuture<Void> flush = CompletableFuture.runAsync(() -> cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS));
        try
        {
            flushHold.awaitHeld();
            dropIndex("DROP INDEX %s." + INDEX);
            if (create)
                createIndexAsync("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
            assertThat(flush).isNotDone();
            flushHold.release();
            flush.get(60, TimeUnit.SECONDS);
        }
        finally
        {
            Injections.Hold.releaseAll();
            Injections.deleteAll();
        }
        if (create)
        {
            waitForTableIndexesQueryable();
            assertBuiltFromData();
        }
        else
        {
            SSTableReader sstable = sstable();
            assertThat(indexComponents(sstable)).isEmpty();
            assertThat(indexFilesOnDisk(sstable)).isEmpty();
        }
    }

    private static Injection failUnregister()
    {
        return failUnregister("onAddedToExistingTable");
    }

    // called by Byteman
    public static void recordTocFailure()
    {
        tocFailures.incrementAndGet();
    }

    /** Fails to unregister components from the TOC, when called by the provided method. */
    private static Injection failUnregister(String caller)
    {
        return Injections.newCustom("fail_unregister")
                         .add(InvokePointBuilder.newInvokePoint().onClass(SSTable.class).onMethod("unregisterComponents").atEntry())
                         .add(ActionBuilder.newActionBuilder()
                                           .conditions()
                                           .when(StaleSameNameIndexComponentsTest.class.getName() + ".calledBy(\"" + caller + "\")")
                                           .actions()
                                           .doAction(StaleSameNameIndexComponentsTest.class.getName() + ".recordTocFailure()")
                                           .doThrow(RuntimeException.class, Expression.quote("Failed to write the TOC (injected)")))
                         .build();
    }

    // called by Byteman
    public static boolean calledBy(String method)
    {
        for (StackTraceElement element : Thread.currentThread().getStackTrace())
            if (element.getMethodName().equals(method))
                return true;
        return false;
    }

    /**
     * A query holds an SSTable index of the stale index across its drop, the creation of an index of the same name
     * and its build: the release of the dropped index's reader must not delete the files of the new one, which have
     * the same names.
     */
    @Test
    public void testReaderOfDroppedIndexReleasedAfterCreate() throws Throwable
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(false);
        createTableWithStaleIndex();
        SSTableReader sstable = sstable();
        SSTableIndex held = getIndexContext(INDEX).getView().getIndexes().iterator().next();
        assertThat(held.reference()).isTrue();
        Set<String> filesOfNewIndex;
        try
        {
            dropIndex("DROP INDEX %s." + INDEX);
            createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
            waitForTableIndexesQueryable();
            filesOfNewIndex = indexFilesOnDisk(sstable);
            assertThat(filesOfNewIndex).isNotEmpty();
        }
        finally
        {
            held.release();
        }
        assertThat(indexFilesOnDisk(sstable)).isEqualTo(filesOfNewIndex);
        assertBuiltFromData();
        simulateNodeRestart();
        assertBuiltFromData();
    }

    /**
     * The completion marker of the per-index components written by a flush, a compaction, an initial build and a
     * rebuild, also of an index without values and of a vector index, carries the definition of its index.
     */
    @Test
    public void testCompletionMarkerOfEachWriter() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, t text, a ascii, o int, n text, v vector<float, 2>)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX other_idx ON %s(o) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX empty_idx ON %s(n) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX vector_idx ON %s(v) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, t, a, o, v) VALUES (?, ?, ?, ?, [" + pk + ", 1])", pk, "t" + pk, "a" + pk % 7, pk);
        flush();
        assertCompletionMarkersCarryDefinitions();

        for (int pk = 100; pk < 200; pk++)
            execute("INSERT INTO %s (pk, t, a, o, v) VALUES (?, ?, ?, ?, [" + pk + ", 1])", pk, "t" + pk, "a" + pk % 7, pk);
        flush();
        compact();
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
        assertCompletionMarkersCarryDefinitions();

        createIndex("CREATE CUSTOM INDEX built_idx ON %s(t) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        assertCompletionMarkersCarryDefinitions();

        rebuildIndexes("built_idx", "empty_idx");
        waitForTableIndexesQueryable();
        assertCompletionMarkersCarryDefinitions();
    }

    /**
     * Components whose completion marker is empty, as written before the marker carried the definition of the index,
     * are used after a restart.
     */
    @Test
    public void testEmptyCompletionMarkerUsed() throws Throwable
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(false);
        createTable(SCHEMA);
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        insertRows();
        flush();
        SSTableReader sstable = sstable();
        File marker = completionMarker(sstable, INDEX);
        Files.write(marker.toPath(), new byte[0]);
        Map<String, Long> legacy = indexFileSizes(sstable);

        simulateNodeRestart();
        assertBuiltFromData();
        assertThat(indexFileSizes(sstable)).isEqualTo(legacy);
    }

    /**
     * A query holds the reader of the index across its drop and the creation of an index of the same definition, which
     * uses its files: the TOC lists them again, and a restart doesn't build the SSTable again.
     */
    @Test
    public void testReaderHeldAcrossDropAndCreateOfIdenticalIndex() throws Throwable
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(false);
        createTableWithStaleIndex("a", "o");
        SSTableReader sstable = sstable();
        Set<Component> listed = indexComponents(sstable);
        SSTableIndex held = getIndexContext(INDEX).getView().getIndexes().iterator().next();
        assertThat(held.reference()).isTrue();
        try
        {
            dropIndex("DROP INDEX %s." + INDEX);
            createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(a) USING 'StorageAttachedIndex'");
            waitForTableIndexesQueryable();
        }
        finally
        {
            held.release();
        }
        assertBuiltFromData();
        assertThat(indexComponents(sstable)).isEqualTo(listed);

        Injections.Counter builds = countBuilds();
        simulateNodeRestart();
        assertBuiltFromData();
        assertThat(builds.get()).isZero();
    }

    private static InvokePointBuilder writerPoint(String method)
    {
        return InvokePointBuilder.newInvokePoint().onClass(SSTableIndexWriter.class).onMethod(method);
    }

    private void assertBuiltFromData(String column)
    {
        if (column.equals("a"))
            assertBuiltFromData();
        else
            assertThat(execute("SELECT pk FROM %s WHERE t = ?", "t3" + "x".repeat(300))).hasSize(1);
    }

    /** Counts SSTables built by SAI. */
    private static Injections.Counter countBuiltSSTables() throws Throwable
    {
        Injections.Counter built = Injections.newCounter("built_sstables")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexBuilder.class).onMethod("indexSSTable"))
                                             .build();
        Injections.inject(built);
        return built;
    }

    /** Counts the index builds of SSTables from now on. */
    private static Injections.Counter countBuilds() throws Throwable
    {
        Injections.Counter builds = Injections.newCounter("builds")
                                              .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexBuilder.class).onMethod("build"))
                                              .build();
        Injections.inject(builds);
        return builds;
    }

    /** The completion marker of the per-index components of each index on each live SSTable has its definition. */
    private void assertCompletionMarkersCarryDefinitions() throws IOException
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            for (IndexMetadata index : cfs.metadata().indexes)
                assertThat(Files.readAllBytes(completionMarker(sstable, index.name).toPath()))
                .as("completion marker of %s on %s", index.name, sstable.descriptor)
                .isEqualTo(IndexDefinitionDigest.markerContent(index));
        }
    }

    private File completionMarker(SSTableReader sstable, String index)
    {
        return StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                        .descriptorFor(sstable)
                                        .perIndexComponents(getIndexContext(index))
                                        .get(IndexComponentType.COLUMN_COMPLETION_MARKER)
                                        .file();
    }

    /**
     * Table with an index {@link #INDEX} on column t, another one on column o, and one sstable of 100 rows with long
     * values of t.
     */
    private void createTableWithStaleIndex() throws Throwable
    {
        createTableWithStaleIndex("t", "o");
        String padding = "x".repeat(300);
        assertThat(execute("SELECT pk FROM %s WHERE t = ?", "t3" + padding)).hasSize(1);
    }

    /**
     * Table with an index {@link #INDEX} on the provided column, another index on the other provided column (so that
     * the per-SSTable components stay when the stale index is dropped), and one sstable of 100 rows.
     */
    private void createTableWithStaleIndex(String staleColumn, String otherColumn) throws Throwable
    {
        createTable(SCHEMA);
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX " + INDEX + " ON %s(" + staleColumn + ") USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX other_idx ON %s(" + otherColumn + ") USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable();
        insertRows();
        flush();
    }

    private void insertRows() throws Throwable
    {
        insertRows(0, 100);
    }

    private void insertRows(int from, int to) throws Throwable
    {
        String padding = "x".repeat(300);
        for (int pk = from; pk < to; pk++)
            execute("INSERT INTO %s (pk, t, a, o) VALUES (?, ?, ?, ?)", pk, "t" + pk + padding, "a" + pk % 7, pk);
    }

    /**
     * Creates a new table without indexes, and imports the sstable saved from another table into it, with the components
     * of its indexes.
     */
    private void importInto(Path saved) throws Throwable
    {
        importInto(saved, null);
    }

    /**
     * Same, with the provided index created on the new table before the import.
     */
    private void importInto(Path saved, @Nullable String index) throws Throwable
    {
        // index names are unique in a keyspace
        dropIndex("DROP INDEX %s." + INDEX);
        dropIndex("DROP INDEX %s.other_idx");
        createTable(SCHEMA);
        disableCompaction();
        if (index != null)
        {
            createIndex(index);
            waitForTableIndexesQueryable();
        }
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        File dir = cfs.getDirectories().getDirectoryForNewSSTables();
        for (String name : saved.toFile().list())
            Files.copy(saved.resolve(name), dir.toPath().resolve(name));
        cfs.loadNewSSTables();
        assertThat(sstable().components()).anyMatch(c -> c.name.contains('+' + INDEX + '+'));
    }

    private void assertSameFilesAsAfterARebuild(SSTableReader sstable)
    {
        Map<String, Long> built = indexFileSizes(sstable);
        rebuildIndexes(INDEX);
        waitForTableIndexesQueryable();
        assertThat(built).isEqualTo(indexFileSizes(sstable));
    }

    private static Set<String> indexFilesOnDisk(SSTableReader sstable)
    {
        return indexFileSizes(sstable).keySet();
    }

    private static Map<String, Long> indexFileSizes(SSTableReader sstable)
    {
        String prefix = sstable.descriptor.filenamePart() + '-';
        Map<String, Long> sizes = new TreeMap<>();
        for (File file : sstable.descriptor.directory.tryList())
            if (file.isFile() && file.name().startsWith(prefix) && file.name().contains('+' + INDEX + '+'))
                sizes.put(file.name(), file.length());
        return sizes;
    }

    private void assertBuiltFromData()
    {
        assertThat(execute("SELECT pk FROM %s WHERE a = 'a3'")).hasSize(14);
        assertThat(execute("SELECT pk FROM %s WHERE a = 'a0'")).hasSize(15);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            IndexComponents.ForRead components = group.descriptorFor(sstable).perIndexComponents(getIndexContext(INDEX));
            assertThat(components.isComplete()).isTrue();
            assertThat(components.isValid(true)).isTrue();
        }
    }

    private void awaitDeleted(SSTableReader sstable, Set<Component> components)
    {
        waitForAssert(() -> assertThat(components).noneMatch(c -> sstable.descriptor.fileFor(c).exists()), 30, TimeUnit.SECONDS);
    }

    private SSTableReader sstable()
    {
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        assertThat(sstables).hasSize(1);
        return sstables.iterator().next();
    }

    private static Set<Component> indexComponents(SSTableReader sstable)
    {
        return sstable.components().stream().filter(c -> c.name.contains('+' + INDEX + '+')).collect(Collectors.toSet());
    }

    private static Set<Component> indexComponents(SSTableReader sstable, Path saved)
    {
        String prefix = sstable.descriptor.filenamePart() + '-';
        return Arrays.stream(saved.toFile().list())
                               .filter(n -> n.startsWith(prefix) && n.contains('+' + INDEX + '+'))
                               .map(n -> new Component(Component.Type.CUSTOM, n.substring(prefix.length())))
                               .collect(Collectors.toSet());
    }

    private Path saveSSTableFiles() throws Exception
    {
        SSTableReader sstable = sstable();
        Path saved = Files.createTempDirectory("stale-components");
        for (File file : sstable.descriptor.directory.tryList())
            if (file.isFile() && file.name().startsWith(sstable.descriptor.filenamePart() + '-'))
                Files.copy(file.toPath(), saved.resolve(file.name()));
        return saved;
    }

    private static void restoreFiles(SSTableReader sstable, Path saved, Set<Component> components) throws IOException
    {
        for (Component component : components)
            Files.copy(saved.resolve(sstable.descriptor.fileFor(component).name()),
                       sstable.descriptor.fileFor(component).toPath(),
                       StandardCopyOption.REPLACE_EXISTING);
    }

    private SSTableReader loadDse68SSTable() throws IOException
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, int_value int, text_value text)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        FileUtils.copySSTablesAndIndexes(cfs.getDirectories().getDirectoryForNewSSTables().toJavaIOFile(), "aa");
        cfs.loadNewSSTables();
        SSTableReader sstable = sstable();
        assertThat(sstable.descriptor.version.getVersion()).isEqualTo("bb");
        return sstable;
    }

    private void createNgramIndex()
    {
        createIndex(NGRAM_INDEX);
    }
}
