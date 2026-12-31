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
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The files with the words are read through the chunk cache, as with {@code disk_access_mode: standard}.
 */
public class ReadTextSegmentsOfSSTablesTest extends SegmentsOfSSTablesTester
{
    private static Config.DiskAccessMode before;

    @BeforeClass
    public static void readFiles()
    {
        before = DatabaseDescriptor.getIndexAccessMode();
        DatabaseDescriptor.setIndexAccessMode(Config.DiskAccessMode.standard);
    }

    @AfterClass
    public static void restoreMode()
    {
        DatabaseDescriptor.setIndexAccessMode(before);
    }

    @Override
    protected String indexOptions()
    {
        return "{'text_paths': 'text'}";
    }

    @Override
    protected String filter()
    {
        return "{\"match\":{\"text\":\"kind3 kind1\"}}";
    }

    @Test
    public void testFilesAreUnmapped()
    {
        createTableWithSegments(2);
        String table = '/' + currentTable() + '-';
        assertThat(ids("{\"query\":{\"bool\":{\"filter\":" + filter() + "}}}")).isNotEmpty();
        assertThat(TextSegmentsOfSSTablesTest.mappedFiles(table)).isEmpty();
        assertThat(TextSegmentsOfSSTablesTest.openFiles(table)).isNotEmpty();
        compact();
        execute("DROP INDEX " + KEYSPACE + '.' + currentIndex());
        waitForAssert(() -> assertThat(TextSegmentsOfSSTablesTest.openFiles(table)).isEmpty());
    }

    /**
     * The first search asks for the ends of the files and the small parts of all segments before it opens the words of the first one.
     */
    @Test
    public void testWordsOpenedTogether() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false))
        {
            createTableWithSegments(4);
            JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
            try (JsonIndexView view = group.view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
            {
                AtomicInteger opened = new AtomicInteger();
                assertThatThrownBy(() -> view.openTexts(steps -> {
                    // The search has asked for all segments and hasn't opened the first one yet.
                    if (opened.incrementAndGet() > view.segments().size())
                        throw new AbortedOperationException();
                })).isInstanceOf(AbortedOperationException.class);
                List<File> words = files().stream().filter(file -> file.name().endsWith("TextWords.db")).map(File::toCanonical).collect(java.util.stream.Collectors.toList());
                assertThat(words).hasSize(4);
                waitForAssert(() -> assertThat(words).allMatch(file -> ChunkCache.instance.sizeOfFile(file) > 0));
                assertThat(view.openTexts(steps -> {})).hasSize(4).doesNotContainNull();
            }
            assertThat(ids("{\"query\":{\"bool\":{\"filter\":" + filter() + "}}}")).isNotEmpty();
        }
    }

    /**
     * The chunk cache knows files by their names.
     */
    @Test
    public void testIndexMadeAgainUnderItsName()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        createIndexOf("first");
        int rows = 5000;
        for (int row = 0; row < rows; row++)
        {
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + row, "{\"first\": \"a" + row % 10 + " b" + row % 4 + " c" + row + "\", \"second\": \"d a" + row % 7 + " b" + row % 5 + "\"}");
            if (row == rows / 2)
                flush();
        }
        flush();
        assertCounts("first", rows);
        dropIndex("DROP INDEX %s.again");

        for (String path : List.of("second", "first", "second"))
        {
            createIndexOf(path);
            assertCounts(path, rows);
            getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Set.of("again"));
            assertCounts(path, rows);
            dropIndex("DROP INDEX %s.again");
        }
    }

    /**
     * Others don't know the names that this node has used for an index that was dropped since.
     */
    @Test
    public void testFilesFromElsewhereWithAnOldName() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        int rows = 1000;
        for (int row = 0; row < rows; row++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + row, "{\"first\": \"a" + row % 10 + " b" + row % 4 + "\", \"second\": \"a" + row % 7 + " b" + row % 5 + "\"}");
        flush();
        createIndexOf("first");
        assertCounts("first", rows);
        dropIndex("DROP INDEX %s.again");
        createIndexOf("second");

        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        for (Component component : sstable.components())
        {
            if (component.name.contains("+3+again+"))
                Files.copy(sstable.descriptor.fileFor(component).toPath(), sstable.descriptor.fileFor(new Component(component.type, component.name.replace("+3+", "+2+"))).toPath());
        }
        Path toc = sstable.descriptor.fileFor(SSTableFormat.Components.TOC).toPath();
        Files.writeString(toc, Files.readString(toc).replace("+3+again+", "+2+again+"));
        sstable.reloadComponentsFromTOC(getCurrentColumnFamilyStore().getTracker());
        ((JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next()).onComponentsChanged(Set.of(sstable));
        assertThat(SSTableIndexComponentsState.of(sstable).perIndexBuild("again").generation()).isEqualTo(2);
        assertCounts("second", rows);
    }

    private void createIndexOf(String path)
    {
        createIndex("CREATE CUSTOM INDEX again ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': '" + path + "'}");
    }

    private void assertCounts(String path, int rows)
    {
        int as = path.equals("first") ? 10 : 7;
        int bs = path.equals("first") ? 4 : 5;
        for (int a = 0; a < 10; a++)
        {
            for (int b = 0; b < 5; b++)
            {
                int expected = 0;
                for (int row = 0; row < rows; row++)
                {
                    if (row % as == a && row % bs == b)
                        expected++;
                }
                String expression = "{\"filter\": {\"" + path + "\": {\"$match\": {\"query\": \"a" + a + " b" + b + "\", \"matchCriteria\": \"all\"}}}}";
                assertThat(executeSearch("SELECT id FROM %s WHERE expr(again, '" + expression + "')").size()).as(path + ' ' + expression).isEqualTo(expected);
            }
        }
    }
}
