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
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import com.google.common.collect.Iterables;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.exceptions.ReadFailureException;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexBuildDecider;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_INDEX_BUILD_DECIDER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An index whose builds are left to others.
 */
public class JsonIndexBuildDeciderTest extends JsonCQLTester
{
    private static final int ROWS = 500;

    public static class Decider implements IndexBuildDecider
    {
        @Override
        public Decision onInitialBuild()
        {
            return Decision.NONE;
        }
    }

    @BeforeClass
    public static void setUpClass()
    {
        // it is chosen when the class is loaded
        CUSTOM_INDEX_BUILD_DECIDER.setString(Decider.class.getName());
        JsonCQLTester.setUpClass();
    }

    @AfterClass
    public static void forgetDecider()
    {
        CUSTOM_INDEX_BUILD_DECIDER.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
    }

    private String createJsonIndex()
    {
        return createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "'");
    }

    private int found(String index)
    {
        return executeNet("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"n\": {\"$gte\": 0}}}')").all().size();
    }

    @Test
    public void testDocumentsInTheMemtableBeforeTheIndex()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"n\": 1}')");
        String index = createJsonIndex();
        assertThat(found(index)).isEqualTo(1);
        execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"n\": 2}')");
        assertThat(found(index)).isEqualTo(2);
        flush();
        assertThat(found(index)).isEqualTo(2);
    }

    /**
     * The flush of these documents takes a while, and a search must not leave them out meanwhile.
     */
    @Test
    public void testSearchDuringTheFlushOfDocumentsBeforeTheIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"n\": 1}')");
        Injections.Barrier holdFlush = Injections.newBarrier("hold_flush", 2, false)
                                                 .add(InvokePointBuilder.newInvokePoint()
                                                                        .onClass(JsonIndexGroup.class)
                                                                        .onMethod("getFlushObserver"))
                                                 .build();
        Injections.inject(holdFlush);
        String index = null;
        try
        {
            index = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "'");
            waitForAssert(() -> assertThat(holdFlush.getCount()).isEqualTo(1));
            String created = index;
            assertThatThrownBy(() -> found(created)).isInstanceOf(ReadFailureException.class);
        }
        finally
        {
            holdFlush.countDown();
            holdFlush.disable();
        }
        waitForIndexQueryable(index);
        assertThat(found(index)).isEqualTo(1);
    }

    /**
     * The node is asked to build the index of an sstable before it has flushed the documents from before the index.
     */
    @Test
    public void testSSTableAddedDuringTheFlushOfDocumentsBeforeTheIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"n\": 1}')");
        flush();
        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"n\": 2}')");
        Injections.Barrier holdFlush = Injections.newBarrier("hold_flush_" + UUID.randomUUID(), 2, false)
                                                 .add(InvokePointBuilder.newInvokePoint()
                                                                        .onClass(JsonIndexGroup.class)
                                                                        .onMethod("getFlushObserver"))
                                                 .build();
        Injections.inject(holdFlush);
        String index;
        try
        {
            index = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "'");
            waitForAssert(() -> assertThat(holdFlush.getCount()).isEqualTo(1));
            getCurrentColumnFamilyStore().getTracker().notifyAdded(Set.of(sstable), OperationType.STREAM, false);
        }
        finally
        {
            holdFlush.countDown();
            holdFlush.disable();
        }
        waitForIndexQueryable(index);
        waitForAssert(() -> assertThat(found(index)).isEqualTo(2));
    }

    /**
     * A search must not leave out the documents of an sstable that nobody has built.
     */
    @Test
    public void testSSTableBeforeTheIndex()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"n\": 1}')");
        flush();
        String index = createJsonIndex();
        assertNothingIsBuiltBy(index);
        assertThat(files("")).isEmpty();
    }

    /**
     * The files of a damaged segment stay for those who build it again. Searches of other tokens don't need it.
     */
    @Test
    public void testDamageFoundByASearch() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        String index = createJsonIndex();
        List<String> ids = idsByToken();
        write(ids.subList(0, ROWS / 2));
        flush();
        File ofLowTokens = Iterables.getOnlyElement(files("+RowKeys.db"));
        write(ids.subList(ROWS / 2, ROWS));
        flush();
        assertThat(found(index)).isEqualTo(ROWS);
        File keys = Iterables.getOnlyElement(Iterables.filter(files("+RowKeys.db"), file -> !file.equals(ofLowTokens)));
        damage(keys);
        List<File> files = files("");
        byte[] damaged = Files.readAllBytes(keys.toPath());

        assertNothingIsBuiltBy(index);
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)).isTrue();
        String query = "SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"n\": {\"$gte\": 0}}}') AND token(id) >= token(?) AND token(id) <= token(?)";
        assertThat(executeNet(query, ids.get(10), ids.get(10)).all()).hasSize(1);
        assertThatThrownBy(() -> executeNet(query, ids.get(ROWS - 10), ids.get(ROWS - 10))).isInstanceOf(ReadFailureException.class);
        assertThat(files("")).containsExactlyInAnyOrderElementsOf(files);
        assertThat(Files.readAllBytes(keys.toPath())).isEqualTo(damaged);

        // a restart doesn't read all of the files
        startIndex(stopIndex(index)).get();
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)).isTrue();
        assertThat(executeNet(query, ids.get(10), ids.get(10)).all()).hasSize(1);
        assertThatThrownBy(() -> executeNet(query, ids.get(ROWS - 10), ids.get(ROWS - 10))).isInstanceOf(ReadFailureException.class);
        assertThat(files("")).containsExactlyInAnyOrderElementsOf(files);

        // the sstable is gone after a compaction, whose result has a segment
        compact();
        assertThat(found(index)).isEqualTo(ROWS);
    }

    /**
     * The other replicas answer until others have built the segment.
     */
    @Test
    public void testDamageFoundAtTheStart() throws Exception
    {
        schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        try
        {
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
            disableCompaction();
            String index = createJsonIndex();
            write(idsByToken());
            flush();
            SecondaryIndexManager indexes = getCurrentColumnFamilyStore().indexManager;
            IndexMetadata stopped = stopIndex(index);
            File keys = Iterables.getOnlyElement(files("+Keys.db"));
            byte[] damaged = Arrays.copyOf(Files.readAllBytes(keys.toPath()), 1000);
            Files.write(keys.toPath(), damaged);

            assertThatThrownBy(() -> startIndex(stopped).get()).isInstanceOf(ExecutionException.class);
            assertThat(indexes.isIndexQueryable(index)).isFalse();
            assertNothingIsBuiltBy(index);
            assertThat(Files.readAllBytes(keys.toPath())).isEqualTo(damaged);

            // the sstable is gone after a compaction, whose result has a segment
            compact();
            assertThat(indexes.isIndexQueryable(index)).isTrue();
            assertThat(found(index)).isEqualTo(ROWS);

            // the same if a search finds it
            damage(Iterables.getOnlyElement(files("+RowKeys.db")));
            assertThatThrownBy(() -> found(index)).isInstanceOf(ReadFailureException.class);
            assertThat(indexes.isIndexQueryable(index)).isFalse();
            compact();
            assertThat(indexes.isIndexQueryable(index)).isTrue();
            assertThat(found(index)).isEqualTo(ROWS);
        }
        finally
        {
            schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        }
    }

    /**
     * Others have built the index again for an sstable that is open, and its TOC lists their files. The table is told by a new reader, or its index group directly.
     */
    @Test
    public void testFilesFromElsewhere() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        String index = createJsonIndex();
        write(idsByToken());
        flush();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader sstable = Iterables.getOnlyElement(table.getLiveSSTables());
        for (int generation = 2; generation < 4; generation++)
        {
            String before = "+" + (generation - 1) + '+';
            copyBuild(sstable, generation);
            damage(Iterables.getOnlyElement(Iterables.filter(files("+RowKeys.db"), file -> file.name().contains(before))));
            assertNothingIsBuiltBy(index);

            listBuild(sstable, generation);
            if (generation == 2)
                tellGroup(sstable);
            else
                tellTable(sstable, OperationType.REMOTE_RELOAD);
            assertThat(found(index)).isEqualTo(ROWS);
            assertThat(SSTableIndexComponentsState.of(sstable).perIndexBuild(index).generation()).isEqualTo(generation);
            waitForAssert(() -> assertThat(files("")).noneMatch(file -> file.name().contains(before)));
        }
    }

    /**
     * Nobody has told of the files when somebody asks for a build.
     */
    @Test
    public void testBuildOfMissingFilesThatOthersHaveBuilt() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        String index = createJsonIndex();
        write(idsByToken());
        flush();
        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        copyBuild(sstable, 2);
        damage(Iterables.getOnlyElement(Iterables.filter(files("+RowKeys.db"), file -> file.name().contains("+1+"))));
        assertNothingIsBuiltBy(index);

        listBuild(sstable, 2);
        getCurrentColumnFamilyStore().indexManager.buildSSTableAttachedIndexesBlocking(Set.of(sstable));
        assertThat(SSTableIndexComponentsState.of(sstable).perIndexBuild(index).generation()).isEqualTo(2);
        assertThat(found(index)).isEqualTo(ROWS);
    }

    /**
     * The table is told of a new reader, but its index is the same.
     */
    @Test
    public void testNewReaderOfADamagedSegment() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        String index = createJsonIndex();
        write(idsByToken());
        flush();
        assertThat(found(index)).isEqualTo(ROWS);
        damage(Iterables.getOnlyElement(files("+RowKeys.db")));
        List<File> files = files("");
        assertNothingIsBuiltBy(index);

        // nobody builds after an operation of this type
        tellTable(Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables()), OperationType.COMPACTION);
        assertThat(files("")).containsExactlyInAnyOrderElementsOf(files);
        assertThatThrownBy(() -> found(index)).isInstanceOf(ReadFailureException.class);
    }

    /**
     * To open the new files of an sstable can take longer than to change over to those of another one.
     */
    @Test
    public void testFilesOfTwoSSTablesFromElsewhere() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        String index = createJsonIndex();
        List<String> ids = idsByToken();
        write(ids.subList(0, ROWS / 2));
        flush();
        write(ids.subList(ROWS / 2, ROWS));
        flush();
        assertThat(found(index)).isEqualTo(ROWS);
        List<SSTableReader> sstables = new ArrayList<>(getCurrentColumnFamilyStore().getLiveSSTables());
        for (SSTableReader sstable : sstables)
        {
            copyBuild(sstable, 2);
            listBuild(sstable, 2);
        }

        Injections.Barrier opening = Injections.newBarrier("open_other_files", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(SegmentReader.class).onMethod("notWhole"))
                                               .build();
        Injections.inject(opening);
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try
        {
            Future<?> first = thread.submit(() -> tellGroup(sstables.get(0)));
            waitForAssert(() -> assertThat(opening.getCount()).isEqualTo(1));
            opening.disable();
            tellGroup(sstables.get(1));
            opening.countDown();
            first.get();
        }
        finally
        {
            opening.countDown();
            opening.disable();
            thread.shutdownNow();
        }
        for (SSTableReader sstable : sstables)
            assertThat(SSTableIndexComponentsState.of(sstable).perIndexBuild(index).generation()).isEqualTo(2);
        assertThat(found(index)).isEqualTo(ROWS);
    }

    /**
     * Writes the files that a build elsewhere would.
     */
    private void copyBuild(SSTableReader sstable, int generation) throws IOException
    {
        String before = "+" + (generation - 1) + '+';
        for (File file : files(""))
        {
            if (file.name().startsWith(sstable.descriptor.filenamePart()) && file.name().contains(before))
                Files.copy(file.toPath(), new File(file.parent(), file.name().replace(before, "+" + generation + '+')).toPath());
        }
    }

    private void listBuild(SSTableReader sstable, int generation) throws IOException
    {
        Path toc = sstable.descriptor.fileFor(SSTableFormat.Components.TOC).toPath();
        Files.writeString(toc, Files.readString(toc).replace("+" + (generation - 1) + '+', "+" + generation + '+'));
        sstable.reloadComponentsFromTOC(getCurrentColumnFamilyStore().getTracker());
    }

    private void tellGroup(SSTableReader sstable)
    {
        ((SSTableIndexComponentsState.ComponentsOwner) Iterables.getOnlyElement(getCurrentColumnFamilyStore().indexManager.listIndexGroups())).onComponentsChanged(List.of(sstable));
    }

    private void tellTable(SSTableReader sstable, OperationType type)
    {
        getCurrentColumnFamilyStore().getTracker().notifySSTablesChanged(Set.of(sstable), Set.of(sstable), type, Optional.empty(), null);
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

    private IndexMetadata stopIndex(String index)
    {
        SecondaryIndexManager indexes = getCurrentColumnFamilyStore().indexManager;
        Index stopped = indexes.getIndexByName(index);
        indexes.unloadAllIndexes();
        stopped.unregister(indexes);
        return stopped.getIndexMetadata();
    }

    private Future<?> startIndex(IndexMetadata stopped)
    {
        SecondaryIndexManager indexes = getCurrentColumnFamilyStore().indexManager;
        Index started = new JsonIndex(getCurrentColumnFamilyStore(), stopped);
        started.register(indexes);
        indexes.markIndexesBuilding(Collections.singleton(started), true, false);
        return indexes.buildIndex(started);
    }

    private List<String> idsByToken()
    {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < ROWS; i++)
            ids.add("id" + i);
        IPartitioner partitioner = getCurrentColumnFamilyStore().getPartitioner();
        ids.sort(Comparator.comparing(id -> partitioner.getToken(ByteBufferUtil.bytes(id))));
        return ids;
    }

    private void write(List<String> ids)
    {
        for (String id : ids)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, "{\"n\": " + id.substring(2) + '}');
    }

    private void assertNothingIsBuiltBy(String index)
    {
        assertThatThrownBy(() -> found(index)).isInstanceOf(ReadFailureException.class);
        waitForAssert(() -> assertThat(CompactionManager.instance.getPendingTasks() + CompactionManager.instance.getActiveCompactions()).isEqualTo(0));
        assertThatThrownBy(() -> found(index)).isInstanceOf(ReadFailureException.class);
    }

    private List<File> files(String end)
    {
        return Arrays.asList(getCurrentColumnFamilyStore().getDirectories().getCFDirectories().get(0).tryList(file -> file.name().contains("SAI+") && file.name().endsWith(end)));
    }
}
