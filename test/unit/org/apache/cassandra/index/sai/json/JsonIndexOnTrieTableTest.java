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

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A segment also has the deletions of rows and partitions, which hide the rows of older segments. It has to be the same whatever the format of its SSTable is.
 */
public class JsonIndexOnTrieTableTest extends JsonIndexTester
{
    private static final int KEYS = 60;

    private SSTableFormat<?, ?> previousFormat;

    @Before
    public void keepFormat()
    {
        previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
    }

    @After
    public void restoreFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
    }

    @Override
    protected String indexOptions()
    {
        return "{'text_paths': 'title'}";
    }

    @Test
    public void testSegmentsOfRowsWithoutClusterings() throws Throwable
    {
        assertSameSegmentsInBothFormats(false);
    }

    @Test
    public void testSegmentsOfRowsWithClusterings() throws Throwable
    {
        assertSameSegmentsInBothFormats(true);
    }

    private void assertSameSegmentsInBothFormats(boolean hasClusterings) throws Throwable
    {
        List<List<TreeMap<String, byte[]>>> states = new ArrayList<>();
        for (SSTableFormat<?, ?> format : List.of(BtiFormat.getInstance(), TrieTableFormat.getInstance()))
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);
            createTable("CREATE TABLE %s (id text, " + (hasClusterings ? "c int, " : "") + "doc text, note text, PRIMARY KEY (id" + (hasClusterings ? ", c" : "") + ")) WITH memtable = 'trie'");
            disableCompaction();
            createJsonIndex();

            List<TreeMap<String, byte[]>> ofFormat = new ArrayList<>();
            write(hasClusterings, 10);
            flush();
            change(hasClusterings, 20);
            flush();
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).allMatch(sstable -> sstable.descriptor.getFormat() == format);
            assertRowsOfTheIndex(hasClusterings);
            ofFormat.add(contents());
            rebuild();
            assertRowsOfTheIndex(hasClusterings);
            ofFormat.add(contents());
            compact();
            assertRowsOfTheIndex(hasClusterings);
            ofFormat.add(contents());
            states.add(ofFormat);
        }
        String[] names = { "flushed", "rebuilt", "compacted" };
        for (int state = 0; state < names.length; state++)
        {
            TreeMap<String, byte[]> expected = states.get(0).get(state);
            TreeMap<String, byte[]> actual = states.get(1).get(state);
            assertThat(actual.keySet()).as(names[state]).isEqualTo(expected.keySet());
            for (String file : expected.keySet())
                assertThat(actual.get(file)).as(names[state] + ", " + file).isEqualTo(expected.get(file));
        }
    }

    /**
     * Without deletions a flush to a trie SSTable gives the index only the keys of the rows.
     */
    @Test
    public void testFlushOfOverwrittenDocuments() throws Throwable
    {
        List<TreeMap<String, byte[]>> ofFormats = new ArrayList<>();
        for (SSTableFormat<?, ?> format : List.of(BtiFormat.getInstance(), TrieTableFormat.getInstance()))
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, note text) WITH memtable = 'trie'");
            disableCompaction();
            createJsonIndex();
            write(false, 10);
            for (int i = 0; i < KEYS; i += 4)
            {
                insert(false, i, "{\"title\":\"blue shoes\",\"price\":" + (1000 + i) + '}', 20);
                insert(false, i + 1, "{\"title\":\"green shoes\",\"price\":" + (2000 + i) + '}', 5);
                execute("UPDATE %s SET note = 'new' WHERE id = ?", "k" + (i + 2));
                execute("INSERT INTO %s (id, note) VALUES (?, 'without a document')", "n" + i);
            }
            flush();
            assertRowsOfTheIndex(false);
            ofFormats.add(contents());
        }
        assertThat(ofFormats.get(0)).isNotEmpty();
        assertThat(ofFormats.get(1).keySet()).isEqualTo(ofFormats.get(0).keySet());
        ofFormats.get(0).forEach((file, bytes) -> assertThat(ofFormats.get(1).get(file)).as(file).isEqualTo(bytes));
    }

    /**
     * The memtable has documents from before the index, and gets one that is written to the index as well.
     */
    @Test
    public void testWriteDuringTheCreationOfTheIndex() throws Throwable
    {
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, note text) WITH memtable = 'trie'");
        disableCompaction();
        write(false, 10);
        Injections.Barrier barrier = Injections.newBarrier("hold_creation", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndex.class).onMethod("getInitializationTask"))
                                               .build();
        Injections.inject(barrier);
        CompletableFuture<Void> creation = CompletableFuture.runAsync(this::createJsonIndex);
        try
        {
            waitForAssert(() -> assertThat(barrier.getCount()).isEqualTo(1));
            insert(false, 1, "{\"title\":\"blue shoes\"}", 20);
        }
        finally
        {
            barrier.countDown();
            barrier.disable();
        }
        creation.get(1, TimeUnit.MINUTES);
        assertRowsOfTheIndex(false);
    }

    @Test
    public void testBuildForRowsWithoutClusterings() throws Throwable
    {
        assertSameBuildInBothFormats(false);
    }

    @Test
    public void testBuildForRowsWithClusterings() throws Throwable
    {
        assertSameBuildInBothFormats(true);
    }

    /**
     * The sstables are older than the index.
     */
    private void assertSameBuildInBothFormats(boolean hasClusterings) throws Throwable
    {
        List<TreeMap<String, byte[]>> ofFormats = new ArrayList<>();
        for (SSTableFormat<?, ?> format : List.of(BtiFormat.getInstance(), TrieTableFormat.getInstance()))
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);
            createTable("CREATE TABLE %s (id text, " + (hasClusterings ? "c int, " : "") + "doc text, note text, PRIMARY KEY (id" + (hasClusterings ? ", c" : "") + ")) WITH memtable = 'trie'");
            disableCompaction();
            write(hasClusterings, 10);
            flush();
            change(hasClusterings, 20);
            if (hasClusterings)
                execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'k8' AND c >= 1 AND c < 3");
            flush();
            createJsonIndex();
            Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
            assertThat(sstables).hasSize(2).allMatch(sstable -> sstable.descriptor.getFormat() == format).noneMatch(SSTableReader::isMarkedSuspect);
            assertRowsOfTheIndex(hasClusterings);
            ofFormats.add(contents());
        }
        assertThat(ofFormats.get(0)).isNotEmpty();
        assertThat(ofFormats.get(1).keySet()).isEqualTo(ofFormats.get(0).keySet());
        ofFormats.get(0).forEach((file, bytes) -> assertThat(ofFormats.get(1).get(file)).as(file).isEqualTo(bytes));
    }

    /**
     * The TOC tells which build counts, not the highest generation on the disk.
     */
    @Test
    public void testFilesOfABuildThatIsNotInTheTOC() throws Throwable
    {
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, note text) WITH memtable = 'trie'");
        disableCompaction();
        createJsonIndex();
        write(false, 10);
        flush();
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        String name = getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next().getIndexMetadata().name;
        int generation = SSTableIndexComponentsState.of(sstable).perIndexBuild(name).generation();
        int copied = 0;
        for (Component component : sstable.components())
        {
            String copy = component.name.replace("+" + generation + "+" + name + "+", "+" + (generation + 5) + "+" + name + "+");
            if (copy.equals(component.name))
                continue;
            Files.copy(sstable.descriptor.fileFor(component).toPath(), sstable.descriptor.fileFor(new Component(component.type, copy)).toPath());
            copied++;
        }
        assertThat(copied).isPositive();
        assertThat(SSTableIndexComponentsState.of(sstable).perIndexBuild(name).generation()).isEqualTo(generation);
    }

    private void write(boolean hasClusterings, long timestamp)
    {
        for (int i = 0; i < KEYS; i++)
            insert(hasClusterings, i, "{\"title\":\"red shoes\",\"price\":" + i + '}', timestamp);
    }

    private void insert(boolean hasClusterings, int i, String document, long timestamp)
    {
        if (hasClusterings)
            execute("INSERT INTO %s (id, c, doc) VALUES (?, ?, ?) USING TIMESTAMP ?", "k" + i / 6, i % 6, document, timestamp);
        else
            execute("INSERT INTO %s (id, doc) VALUES (?, ?) USING TIMESTAMP ?", "k" + i, document, timestamp);
    }

    /**
     * Of six rows each: one stays, and the others get another document, another column, or lose the document, the row or all of their partition.
     */
    private void change(boolean hasClusterings, long timestamp)
    {
        String row = hasClusterings ? " WHERE id = ? AND c = ?" : " WHERE id = ?";
        for (int i = 0; i < KEYS; i++)
        {
            Object[] key = hasClusterings ? new Object[]{ "k" + i / 6, i % 6 } : new Object[]{ "k" + i };
            switch (i % 6)
            {
                case 1:
                    insert(hasClusterings, i, "{\"title\":\"blue shoes\",\"price\":" + (1000 + i) + '}', timestamp);
                    break;
                case 2:
                    execute("UPDATE %s USING TIMESTAMP " + timestamp + " SET note = 'new'" + row, key);
                    break;
                case 3:
                    execute("DELETE doc FROM %s USING TIMESTAMP " + timestamp + row, key);
                    break;
                case 4:
                    execute("DELETE FROM %s USING TIMESTAMP " + timestamp + row, key);
                    break;
                case 5:
                    // the partition with nothing else, and one that gets a new row
                    if (hasClusterings && i / 6 % 3 == 0)
                    {
                        execute("DELETE FROM %s USING TIMESTAMP " + (timestamp - 1) + " WHERE id = ?", "k" + i / 6);
                        if (i / 6 % 2 == 0)
                            insert(true, i, "{\"title\":\"green shoes\",\"price\":" + (2000 + i) + '}', timestamp);
                    }
                    break;
                default:
            }
        }
        if (hasClusterings)
            execute("DELETE FROM %s USING TIMESTAMP " + timestamp + " WHERE id = ?", "k9");
    }

    private void assertRowsOfTheIndex(boolean hasClusterings) throws Throwable
    {
        for (String title : new String[]{ "red", "blue", "green" })
        {
            List<String> expected = new ArrayList<>();
            List<String> actual = new ArrayList<>();
            for (int key = 0; key < (hasClusterings ? KEYS / 6 : 1); key++)
            {
                String columns = hasClusterings ? "id, c, doc" : "id, doc";
                String partition = hasClusterings ? " WHERE id = 'k" + key + '\'' : "";
                execute("SELECT " + columns + " FROM %s" + partition).forEach(row -> {
                    if (row.has("doc") && row.getString("doc").contains(title))
                        expected.add(row.getString("id") + (hasClusterings ? row.getInt("c") : ""));
                });
                executeSearch("SELECT " + columns + " FROM %s" + (hasClusterings ? partition + " AND " : " WHERE ") + "expr(" + index + ", '{\"filter\":{\"title\":{\"$match\":\"" + title + "\"}}}')")
                    .forEach(row -> actual.add(row.getString("id") + (hasClusterings ? row.getInt("c") : "")));
            }
            Collections.sort(expected);
            Collections.sort(actual);
            assertThat(actual).as(title).isEqualTo(expected);
        }
    }

    private void rebuild()
    {
        String name = getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next().getIndexMetadata().name;
        getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Collections.singleton(name));
    }

    /**
     * @return the files of the index, which have the generation of their SSTable in front
     */
    private TreeMap<String, byte[]> contents()
    {
        TreeMap<String, byte[]> contents = new TreeMap<>();
        List<String> generations = new ArrayList<>();
        segments().forEach((name, bytes) -> {
            String generation = name.substring(0, name.lastIndexOf('+'));
            if (!generations.contains(generation))
                generations.add(generation);
            contents.put(generations.indexOf(generation) + name.substring(name.lastIndexOf('+')), bytes);
        });
        return contents;
    }
}
