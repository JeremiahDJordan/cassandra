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
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.Iterables;
import org.junit.Test;

import com.datastax.driver.core.exceptions.DriverException;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.ComponentsBuildId;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableStreamRebuildState;
import org.apache.cassandra.io.sstable.format.TOCComponent;
import org.apache.cassandra.io.util.File;

import static org.apache.cassandra.config.CassandraRelevantProperties.IMMUTABLE_SAI_COMPONENTS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The files of a JSON index as those who ask for them see them: by the state of an sstable, its TOC, its list of components and the directory.
 */
public class JsonComponentsTest extends JsonSAITester
{
    private static final Set<IndexComponentType> FILES = Set.of(IndexComponentType.JSON_KEYS, IndexComponentType.JSON_ROWS,
                                                                IndexComponentType.JSON_RANKS, IndexComponentType.JSON_ROW_KEYS, IndexComponentType.JSON_META,
                                                                IndexComponentType.COLUMN_COMPLETION_MARKER);

    private int documents;

    private void createTableWithOrdinaryIndex()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, other text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s (other) USING 'StorageAttachedIndex'");
        documents = 0;
    }

    private String createJsonIndex(String name)
    {
        return createIndex("CREATE CUSTOM INDEX " + name + " ON %s (doc) USING '" + JsonIndex.class.getName() + "'");
    }

    private void write(int count)
    {
        for (int i = 0; i < count; i++, documents++)
            execute("INSERT INTO %s (id, doc, other) VALUES (?, ?, ?)", "id" + documents, "{\"n\": " + documents + '}', "x");
    }

    private int found(String index)
    {
        return executeNet("SELECT id FROM %s WHERE expr(\"" + index + "\", '{\"filter\": {\"n\": {\"$gte\": 0}}}')").all().size();
    }

    private void rebuild(String index)
    {
        getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Collections.singleton(index));
    }

    /**
     * @return the files of the index, by their builds
     */
    private static Map<ComponentsBuildId, Set<IndexComponentType>> builds(String index, Iterable<String> names)
    {
        Map<ComponentsBuildId, Set<IndexComponentType>> builds = new HashMap<>();
        for (String name : names)
        {
            Version.tryParseFileName(name).ifPresent(parsed -> {
                if (index.equals(parsed.indexName))
                    builds.computeIfAbsent(parsed.buildId, build -> new HashSet<>()).add(parsed.component);
            });
        }
        return builds;
    }

    private static Map<ComponentsBuildId, Set<IndexComponentType>> listed(String index, SSTableReader sstable) throws Exception
    {
        return builds(index, Iterables.transform(TOCComponent.loadTOC(sstable.descriptor, false), component -> component.name));
    }

    private static Map<ComponentsBuildId, Set<IndexComponentType>> onDisk(String index, SSTableReader sstable) throws Exception
    {
        Set<String> names = new HashSet<>();
        String prefix = sstable.descriptor.filenamePart() + '-';
        for (String name : sstable.descriptor.directory.tryListNames((directory, name) -> name.startsWith(prefix)))
            names.add(name.substring(prefix.length()));
        return builds(index, names);
    }

    private static ComponentsBuildId state(String index, SSTableReader sstable)
    {
        return SSTableIndexComponentsState.of(sstable).perIndexBuild(index);
    }

    /**
     * @return the build of an sstable that all agree on
     */
    private static ComponentsBuildId build(String index, SSTableReader sstable) throws Exception
    {
        ComponentsBuildId build = state(index, sstable);
        assertThat(build).isNotNull();
        assertThat(listed(index, sstable)).isEqualTo(Map.of(build, FILES));
        assertThat(builds(index, Iterables.transform(sstable.components(), Component::name))).isEqualTo(Map.of(build, FILES));
        assertThat(onDisk(index, sstable)).isEqualTo(Map.of(build, FILES));
        return build;
    }

    private void assertGeneration(String index, int generation) throws Exception
    {
        LifecycleTransaction.waitForDeletions();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            // another thread deletes those of the last build
            waitForAssert(() -> assertThat(filesOnDisk(index, sstable)).isEqualTo(FILES.size()));
            assertThat(build(index, sstable).generation()).isEqualTo(generation);
        }
    }

    private void assertNoFiles(String index) throws Exception
    {
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            assertThat(state(index, sstable)).isNull();
            assertThat(listed(index, sstable)).isEmpty();
            assertThat(onDisk(index, sstable)).isEmpty();
        }
    }

    private SSTableReader sstable()
    {
        return Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
    }

    @Test
    public void testAfterEachOperation() throws Exception
    {
        createTableWithOrdinaryIndex();
        String ordinary = currentIndex();
        String index = createJsonIndex("docs_" + currentTable());
        write(10);
        flush();
        assertGeneration(index, 1);
        execute("INSERT INTO %s (id, other) VALUES ('without', 'x')");
        flush();
        assertGeneration(index, 1);
        rebuild(index);
        assertGeneration(index, 2);
        compact();
        assertGeneration(index, 1);
        assertThat(found(index)).isEqualTo(10);

        rebuild(ordinary);
        assertGeneration(index, 1);
        ComponentsBuildId ofOrdinary = state(ordinary, sstable());
        rebuild(index);
        assertGeneration(index, 2);
        assertThat(state(ordinary, sstable())).isEqualTo(ofOrdinary);
        dropIndex("DROP INDEX %s." + ordinary);
        assertGeneration(index, 2);
        assertThat(found(index)).isEqualTo(10);

        dropIndex("DROP INDEX %s." + index);
        assertNoFiles(index);
        // on a table with data, and no name comes twice
        createJsonIndex(index);
        assertGeneration(index, 3);
        assertThat(found(index)).isEqualTo(10);
    }

    /**
     * The chunk cache can still have the files of the dropped index, by their names.
     */
    @Test
    public void testNoNameComesAgain() throws Exception
    {
        createTableWithOrdinaryIndex();
        String index = createJsonIndex("docs_" + currentTable());
        write(10);
        flush();
        assertGeneration(index, 1);
        dropIndex("DROP INDEX %s." + index);
        createJsonIndex(index);
        assertGeneration(index, 2);

        // others have built it
        SSTableReader sstable = sstable();
        for (Component component : sstable.components())
        {
            if (component.name.contains("+2+" + index))
                Files.copy(sstable.descriptor.fileFor(component).toPath(), sstable.descriptor.fileFor(new Component(component.type, component.name.replace("+2+", "+5+"))).toPath());
        }
        Path toc = sstable.descriptor.fileFor(SSTableFormat.Components.TOC).toPath();
        Files.writeString(toc, Files.readString(toc).replace("+2+" + index, "+5+" + index));
        sstable.reloadComponentsFromTOC(getCurrentColumnFamilyStore().getTracker());
        for (Index.Group group : getCurrentColumnFamilyStore().indexManager.listIndexGroups())
        {
            if (group instanceof JsonIndexGroup)
                ((JsonIndexGroup) group).onComponentsChanged(Collections.singleton(sstable));
        }
        assertGeneration(index, 5);
        dropIndex("DROP INDEX %s." + index);
        createJsonIndex(index);
        assertGeneration(index, 6);
        assertThat(found(index)).isEqualTo(10);
    }

    /**
     * As a later release would have written them. They don't stop the index from being built and go with the SSTable.
     */
    @Test
    public void testFilesOfUnknownVersion() throws Exception
    {
        createTableWithOrdinaryIndex();
        String index = createJsonIndex("docs_" + currentTable());
        write(10);
        flush();
        SSTableReader sstable = sstable();
        String version = "SAI+" + build(index, sstable).version() + '+';
        for (Component component : sstable.components())
        {
            if (component.name.startsWith(version) && component.name.contains('+' + index + '+'))
                Files.move(sstable.descriptor.fileFor(component).toPath(), sstable.descriptor.fileFor(new Component(component.type, component.name.replace(version, "SAI+zz+"))).toPath());
        }
        Path toc = sstable.descriptor.fileFor(SSTableFormat.Components.TOC).toPath();
        List<String> lines = new ArrayList<>(Files.readAllLines(toc));
        lines.replaceAll(line -> line.contains('+' + index + '+') ? line.replace(version, "SAI+zz+") : line);
        Files.write(toc, lines);
        sstable.reloadComponentsFromTOC(getCurrentColumnFamilyStore().getTracker());
        rebuild(index);
        assertThat(found(index)).isEqualTo(10);
        compact();
        LifecycleTransaction.waitForDeletions();
        assertThat(found(index)).isEqualTo(10);
        waitForAssert(() -> assertThat(sstable.descriptor.directory.tryListNames((directory, name) -> name.contains("SAI+zz+"))).isEmpty());
    }

    @Test
    public void testNameThatIsANumber() throws Exception
    {
        createTableWithOrdinaryIndex();
        createJsonIndex("\"123\"");
        write(10);
        flush();
        assertGeneration("123", 1);
        rebuild("123");
        assertGeneration("123", 2);
        assertThat(found("123")).isEqualTo(10);
    }

    /**
     * An ordinary index and one of JSON documents take turns with a name.
     */
    @Test
    public void testDropAndCreateWithTheSameName() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, other text)");
        disableCompaction();
        String name = "same_" + currentTable();
        String ordinary = "CREATE CUSTOM INDEX " + name + " ON %s (other) USING 'StorageAttachedIndex'";
        write(10);
        flush();
        for (int round = 0; round < 2; round++)
        {
            createIndex(ordinary);
            assertThat(executeNet("SELECT id FROM %s WHERE other = 'x'").all()).hasSize(10);
            dropIndex("DROP INDEX %s." + name);
            createJsonIndex(name);
            assertThat(found(name)).isEqualTo(10);
            build(name, sstable());
            dropIndex("DROP INDEX %s." + name);
            assertNoFiles(name);
        }
    }

    /**
     * The files of a build stay until the last search has closed it.
     */
    @Test
    public void testSearchDuringARebuild() throws Exception
    {
        createTableWithOrdinaryIndex();
        String index = createJsonIndex("docs_" + currentTable());
        write(10);
        flush();
        ComponentsBuildId before = build(index, sstable());
        try (JsonIndexView view = view())
        {
            rebuild(index);
            ComponentsBuildId after = state(index, sstable());
            assertThat(after.generation()).isEqualTo(2);
            assertThat(listed(index, sstable())).isEqualTo(Map.of(after, FILES));
            assertThat(onDisk(index, sstable())).isEqualTo(Map.of(before, FILES, after, FILES));
            assertThat(view.segments().iterator().next().rowCount()).isEqualTo(10);
        }
        assertGeneration(index, 2);

        try (JsonIndexView view = view())
        {
            dropIndex("DROP INDEX %s." + index);
            assertThat(listed(index, sstable())).isEmpty();
            assertThat(onDisk(index, sstable()).keySet()).hasSize(1);
        }
        assertNoFiles(index);
    }

    /**
     * One search finds damage, and the segment is built again while another one still has the files open.
     */
    @Test
    public void testDamageWhileAnotherSearchIsOpen() throws Exception
    {
        createTableWithOrdinaryIndex();
        String index = createJsonIndex("docs_" + currentTable());
        write(500);
        flush();
        SSTableReader sstable = sstable();
        ComponentsBuildId before = build(index, sstable);
        try (JsonIndexView view = view())
        {
            for (Component component : sstable.components())
            {
                if (component.name.endsWith("+RowKeys.db"))
                    damage(sstable.descriptor.fileFor(component));
            }
            assertThatThrownBy(() -> found(index)).isInstanceOf(DriverException.class);
            // the index can't be queried while the segment is built
            waitForAssert(() -> assertThatCode(() -> assertThat(found(index)).isEqualTo(500)).doesNotThrowAnyException());
            assertThat(state(index, sstable).generation()).isEqualTo(2);
            assertThat(onDisk(index, sstable)).isEqualTo(Map.of(before, FILES, state(index, sstable), FILES));
        }
        assertGeneration(index, 2);
    }

    private static void damage(File file) throws IOException
    {
        // changed in place, as it is open
        try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.WRITE))
        {
            for (int position = 100; position < channel.size() - 100; position += 10)
                channel.write(ByteBuffer.wrap(new byte[]{ 0x55 }), position);
        }
    }

    @Test
    public void testImmutableComponents() throws Exception
    {
        IMMUTABLE_SAI_COMPONENTS.setBoolean(true);
        try
        {
            createTableWithOrdinaryIndex();
            String index = createJsonIndex("docs_" + currentTable());
            write(10);
            flush();
            ComponentsBuildId before = build(index, sstable());
            rebuild(index);
            ComponentsBuildId after = state(index, sstable());
            assertThat(after.generation()).isEqualTo(2);
            assertThat(listed(index, sstable())).isEqualTo(Map.of(after, FILES));
            assertThat(onDisk(index, sstable())).isEqualTo(Map.of(before, FILES, after, FILES));
            assertThat(found(index)).isEqualTo(10);
        }
        finally
        {
            IMMUTABLE_SAI_COMPONENTS.setBoolean(false);
        }
    }

    /**
     * A stream sends the files that it has found at its start.
     */
    @Test
    public void testStreamDuringARebuildAndADrop() throws Exception
    {
        createTableWithOrdinaryIndex();
        String index = createJsonIndex("docs_" + currentTable());
        write(10);
        flush();
        SSTableReader sstable = sstable();
        ComponentsBuildId before = build(index, sstable);
        assertThat(sstable.streamRebuildState().tryBeginStreaming()).isTrue();
        try
        {
            // it doesn't wait for the stream, but what it has built isn't used yet
            rebuild(index);
            assertThat(filesOnDisk(index, sstable)).isEqualTo(2 * FILES.size());
            assertThat(state(index, sstable)).isEqualTo(before);
            assertThat(listed(index, sstable)).isEqualTo(Map.of(before, FILES));
            assertThat(found(index)).isEqualTo(10);
        }
        finally
        {
            sstable.streamRebuildState().endStreaming();
        }
        waitForAssert(() -> assertThat(filesOnDisk(index, sstable)).isEqualTo(FILES.size()));
        assertGeneration(index, 2);

        assertThat(sstable.streamRebuildState().tryBeginStreaming()).isTrue();
        try
        {
            dropIndex("DROP INDEX %s." + index);
            assertThat(filesOnDisk(index, sstable)).isEqualTo(FILES.size());
        }
        finally
        {
            sstable.streamRebuildState().endStreaming();
        }
        waitForAssert(() -> assertThat(filesOnDisk(index, sstable)).isEqualTo(0));
        assertNoFiles(index);
    }

    /**
     * The end of the stream comes after an ordinary index with the name of the dropped one was built.
     */
    @Test
    public void testDropAndCreateWithTheSameNameDuringAStream() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, other text)");
        disableCompaction();
        String name = "same_" + currentTable();
        createJsonIndex(name);
        write(10);
        flush();
        SSTableReader sstable = sstable();
        Map<ComponentsBuildId, Set<IndexComponentType>> ordinary;
        assertThat(sstable.streamRebuildState().tryBeginStreaming()).isTrue();
        try
        {
            dropIndex("DROP INDEX %s." + name);
            createIndex("CREATE CUSTOM INDEX " + name + " ON %s (other) USING 'StorageAttachedIndex'");
            ordinary = listed(name, sstable);
        }
        finally
        {
            sstable.streamRebuildState().endStreaming();
        }
        CompletableFuture.runAsync(() -> {}, ScheduledExecutors.optionalTasks).get(1, TimeUnit.MINUTES);
        assertThat(ordinary).isNotEmpty();
        assertThat(listed(name, sstable)).isEqualTo(ordinary);
        assertThat(onDisk(name, sstable)).isEqualTo(ordinary);
        assertThat(executeNet("SELECT id FROM %s WHERE other = 'x'").all()).hasSize(10);
    }

    /**
     * The files of both would have the same name of an index.
     */
    @Test
    public void testCreateDuringTheBuildOfADroppedOrdinaryIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, other text)");
        disableCompaction();
        String name = "same_" + currentTable();
        write(10);
        flush();
        Injections.Barrier barrier = Injections.newBarrier("hold_ordinary_build", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexWriter.class).onMethod("startPartition"))
                                               .build();
        Injections.inject(barrier);
        try
        {
            createIndexAsync("CREATE CUSTOM INDEX " + name + " ON %s (other) USING 'StorageAttachedIndex'");
            waitForAssert(() -> assertThat(barrier.getCount()).isEqualTo(1));
            dropIndex("DROP INDEX %s." + name);
            assertThatThrownBy(() -> createJsonIndex(name)).hasMessage(String.format(StorageAttachedIndex.DROPPED_INDEX_STILL_BUILDING_MESSAGE, name));
        }
        finally
        {
            barrier.countDown();
            barrier.disable();
        }
        waitForAssert(() -> assertThatCode(() -> createJsonIndex(name)).doesNotThrowAnyException(), 30, TimeUnit.SECONDS);
        assertThat(found(name)).isEqualTo(10);
        build(name, sstable());
    }

    /**
     * Another reader takes the place of that of the sstable, which happens when the summary of its keys gets another size or a compaction is stopped.
     */
    @Test
    public void testReaderIsReplacedDuringARebuild() throws Exception
    {
        for (boolean isBeforeTheEnd : new boolean[]{ true, false })
        {
            createTableWithOrdinaryIndex();
            String ordinary = currentIndex();
            String index = createJsonIndex("docs_" + currentTable());
            write(10);
            flush();
            SSTableReader before = sstable();
            SSTableStreamRebuildState streams = before.streamRebuildState();
            assertThat(streams.tryBeginStreaming()).isTrue();
            // its end waits for the stream
            rebuild(index);
            SSTableReader after = before.cloneWithRestoredStart(before.getFirst());
            if (isBeforeTheEnd)
                replace(before, after);
            streams.endStreaming();
            waitForAssert(() -> assertThat(state(index, before).generation()).isEqualTo(2));
            if (!isBeforeTheEnd)
                replace(before, after);

            assertThat(sstable()).isSameAs(after);
            assertGeneration(index, 2);
            // the reader writes all names that it has
            dropIndex("DROP INDEX %s." + ordinary);
            assertGeneration(index, 2);
            assertThat(found(index)).isEqualTo(10);
        }
    }

    private void replace(SSTableReader before, SSTableReader after)
    {
        try (LifecycleTransaction transaction = getCurrentColumnFamilyStore().getTracker().tryModify(before, OperationType.INDEX_SUMMARY))
        {
            transaction.update(after, true);
            transaction.finish();
        }
    }

    /**
     * What a drop has left for the end of a stream must not make files for an sstable that is gone by then.
     */
    @Test
    public void testCompactionWhileADropWaitsForAStream() throws Exception
    {
        createTableWithOrdinaryIndex();
        String index = createJsonIndex("docs_" + currentTable());
        write(10);
        flush();
        SSTableReader sstable = sstable();
        assertThat(sstable.streamRebuildState().tryBeginStreaming()).isTrue();
        dropIndex("DROP INDEX %s." + index);
        compact();
        LifecycleTransaction.waitForDeletions();
        sstable.streamRebuildState().endStreaming();
        CompletableFuture.runAsync(() -> {}, ScheduledExecutors.optionalTasks).get(1, TimeUnit.MINUTES);
        String prefix = sstable.descriptor.filenamePart() + '-';
        assertThat(sstable.descriptor.directory.tryListNames((directory, name) -> name.startsWith(prefix))).isEmpty();
    }

    /**
     * Missing and damaged files are built again. With {@code --require-index-components} the sstable is refused instead.
     */
    @Test
    public void testImportWithoutUsableFiles() throws Exception
    {
        for (boolean isRequired : new boolean[]{ true, false })
        {
            // the last one has no file of the index
            for (String change : new String[]{ "none", "damaged", "Keys.db", "ColumnComplete.db", "" })
            {
                createTableWithOrdinaryIndex();
                String index = createJsonIndex("docs_" + currentTable());
                write(10);
                flush();
                SSTableReader sstable = sstable();
                Path source = Files.createDirectories(Files.createTempDirectory("import").resolve(KEYSPACE).resolve(currentTable()));
                String prefix = sstable.descriptor.filenamePart() + '-';
                for (File file : sstable.descriptor.directory.tryList(file -> file.name().startsWith(prefix)))
                {
                    byte[] bytes = Files.readAllBytes(file.toPath());
                    if (file.name().contains(index))
                    {
                        if (file.name().endsWith(change))
                            continue;
                        if (change.equals("damaged") && file.name().endsWith("+Keys.db"))
                            bytes[bytes.length / 2] ^= 0x55;
                    }
                    Files.write(source.resolve(file.name()), bytes);
                }
                ColumnFamilyStore table = getCurrentColumnFamilyStore();
                table.truncateBlockingWithoutSnapshot();
                List<String> refused = table.importNewSSTables(Set.of(source.toString()), true, true, true, false, true, false, true, isRequired, true);
                boolean isImported = !isRequired || change.equals("none");
                assertThat(refused.isEmpty()).as("%s, %s", change, isRequired).isEqualTo(isImported);
                assertThat(found(index)).as("%s, %s", change, isRequired).isEqualTo(isImported ? 10 : 0);
            }
        }
    }

    @Test
    public void testImportOfACopyWithoutOrdinaryIndexes() throws Exception
    {
        createTableWithOrdinaryIndex();
        String ordinary = currentIndex();
        String index = createJsonIndex("docs_" + currentTable());
        write(10);
        flush();
        Map<ComponentsBuildId, Set<IndexComponentType>> builds = onDisk(index, sstable());
        assertThat(onDisk(ordinary, sstable())).isNotEmpty();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.snapshotWithoutMemtable("copied");
        String source = Directories.getSnapshotDirectory(table.getDirectories().getCFDirectories().get(0), "copied").absolutePath();
        table.truncateBlockingWithoutSnapshot();
        dropIndex("DROP INDEX %s." + ordinary);

        assertThat(table.importNewSSTables(Set.of(source), true, true, true, false, true, false, true, true, true)).isEmpty();
        // a new build would have another generation
        assertThat(onDisk(index, sstable())).isEqualTo(builds);
        assertThat(onDisk(ordinary, sstable())).isEmpty();
        assertThat(found(index)).isEqualTo(10);
    }

    private static int filesOnDisk(String index, SSTableReader sstable)
    {
        try
        {
            return onDisk(index, sstable).values().stream().mapToInt(Set::size).sum();
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
    }

    /**
     * The table has no other JSON index that could be told of the end of the SSTable.
     */
    @Test
    public void testNothingIsLeftOfACompactedSSTableAfterADrop() throws Exception
    {
        createTableWithOrdinaryIndex();
        String index = createJsonIndex("docs_" + currentTable());
        write(10);
        flush();
        rebuild(index);
        dropIndex("DROP INDEX %s." + index);
        WeakReference<Descriptor> compacted = new WeakReference<>(sstable().descriptor);
        compact();
        // the table keeps its last compaction
        write(10);
        flush();
        compact();
        LifecycleTransaction.waitForDeletions();
        waitForAssert(() -> {
            System.gc();
            assertThat(compacted.get()).isNull();
        }, 60, TimeUnit.SECONDS);
    }

    /**
     * What nobody was told of isn't used.
     */
    @Test
    public void testFailedReport() throws Throwable
    {
        createTableWithOrdinaryIndex();
        String index = createJsonIndex("docs_" + currentTable());
        write(10);
        flush();
        ComponentsBuildId before = build(index, sstable());
        Injection failure = Injections.newCustom("fail_report")
                                      .add(InvokePointBuilder.newInvokePoint().onClass(LifecycleTransaction.class).onMethod("trackNewAttachedIndexFiles"))
                                      .add(ActionBuilder.newActionBuilder().actions().doThrow(RuntimeException.class, Expression.quote("no report")))
                                      .build();
        Injections.inject(failure);
        try
        {
            assertThatThrownBy(() -> rebuild(index)).hasStackTraceContaining("no report");
        }
        finally
        {
            failure.disable();
        }
        assertThat(build(index, sstable())).isEqualTo(before);

        rebuild(index);
        assertGeneration(index, 3);
        assertThat(found(index)).isEqualTo(10);
    }

    /**
     * The index is dropped before the build lists the files of the one before again.
     */
    @Test
    public void testDropDuringAFailedReport() throws Throwable
    {
        createTableWithOrdinaryIndex();
        String index = createJsonIndex("docs_" + currentTable());
        write(10);
        flush();
        Injection failure = Injections.newCustom("fail_report_before_drop")
                                      .add(InvokePointBuilder.newInvokePoint().onClass(LifecycleTransaction.class).onMethod("trackNewAttachedIndexFiles"))
                                      .add(ActionBuilder.newActionBuilder().actions().doThrow(RuntimeException.class, Expression.quote("no report")))
                                      .build();
        Injections.Barrier barrier = Injections.newBarrier("hold_failed_report", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(SSTableSegments.class).onMethod("giveBack"))
                                               .build();
        Injections.inject(failure, barrier);
        try
        {
            CompletableFuture<Void> rebuild = CompletableFuture.runAsync(() -> rebuild(index));
            waitForAssert(() -> assertThat(barrier.getCount()).isEqualTo(1));
            dropIndex("DROP INDEX %s." + index);
            barrier.countDown();
            assertThatThrownBy(() -> rebuild.get(1, TimeUnit.MINUTES)).isInstanceOf(ExecutionException.class);
        }
        finally
        {
            failure.disable();
            barrier.disable();
        }
        waitForAssert(() -> assertThat(filesOnDisk(index, sstable())).isZero());
        assertNoFiles(index);
    }

    private JsonIndexView view()
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        for (Object group : table.indexManager.listIndexGroups())
        {
            if (group instanceof JsonIndexGroup)
                return ((JsonIndexGroup) group).view(DataRange.allData(table.getPartitioner()).keyRange());
        }
        throw new AssertionError();
    }
}
