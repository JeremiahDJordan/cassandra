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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import com.datastax.driver.core.exceptions.DriverException;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PageAware;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shared helpers for tests of SSTable JSON index segments, their lifecycle and damage handling.
 */
abstract class SegmentsOfSSTablesTester extends JsonSAITester
{
    protected static final int ROWS = 2000;

    protected enum Damage
    {
        DELETED, EMPTY, HALF, WITHOUT_A_PAGE, WITHOUT_THE_END, WRONG_FOOTER;

        void apply(Path file) throws IOException
        {
            byte[] bytes = Files.readAllBytes(file);
            // not written over, as the old one can be mapped into memory
            Files.delete(file);
            if (this == EMPTY)
                bytes = new byte[0];
            else if (this == HALF)
                bytes = Arrays.copyOf(bytes, bytes.length / 2);
            else if (this == WITHOUT_A_PAGE)
                bytes = Arrays.copyOf(bytes, Math.max(0, bytes.length - PageAware.PAGE_SIZE));
            else if (this == WITHOUT_THE_END)
                bytes = Arrays.copyOf(bytes, Math.max(0, bytes.length - Long.BYTES));
            else if (this == WRONG_FOOTER)
            {
                // a file without a footer can be shorter than one
                for (int i = Math.min(17, bytes.length); i <= Math.min(32, bytes.length); i++)
                    bytes[bytes.length - i] ^= 0x55;
            }
            if (this != DELETED)
                Files.write(file, bytes);
        }
    }

    protected String index;
    protected int barriers;

    /**
     * @return the names of the files of a segment that are damaged
     */
    protected String[] damagedFiles()
    {
        return new String[]{ "Keys.db", "Rows.db", "Ranks.db", "RowKeys.db", "JsonMeta.db" };
    }

    /**
     * @return those of the files that a merge compares with their checksums
     */
    protected String[] filesOfMerges()
    {
        return new String[]{ "Keys.db", "Rows.db", "RowKeys.db" };
    }

    /**
     * @return whether a file that is gone or too short is found before anything is read
     */
    protected boolean isLengthCompared(String file)
    {
        return true;
    }

    protected String indexOptions()
    {
        return "{}";
    }

    /**
     * @return a condition for the documents whose kind is 1 or 3
     */
    protected String filter()
    {
        return "{\"terms\":{\"kind\":[1,3]}}";
    }

    protected void createTableWithSegments(int sstables)
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, other text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " + indexOptions());
        for (int sstable = 0; sstable < sstables; sstable++)
        {
            write(sstable, sstables);
            flush();
        }
    }

    protected void write(int first, int step)
    {
        for (int i = first; i < ROWS; i += step)
            execute("INSERT INTO %s (id, doc, other) VALUES (?, ?, ?)", "k" + i,
                    "{\"price\": " + i * 7919 % 2003 + ", \"kind\": " + i % 5 + ", \"name\": \"n" + i + "\", \"text\": \"every kind" + i % 5 + " of word" + i + " more".repeat(i * 7919 % 2003 % 3) + "\"}", "{\"kind\": 7}");
    }

    protected List<String> ids(String expression)
    {
        List<String> ids = new ArrayList<>();
        for (com.datastax.driver.core.Row row : executeNetWithPaging("SELECT id FROM %s WHERE expr(" + index + ", '" + expression.replace("%", "%%") + "')", 1000))
            ids.add(row.getString(0));
        return ids;
    }

    /**
     * The filter and the sort need all files of a segment.
     */
    protected List<String> sorted()
    {
        return ids(sortedExpression());
    }

    protected String sortedExpression()
    {
        return "{\"query\":{\"bool\":{\"filter\":" + filter() + "}},\"sort\":{\"price\":\"asc\"}}";
    }

    protected static List<String> expected()
    {
        return byPrice(Set.of(1, 3));
    }

    protected static List<String> byPrice(Set<Integer> kinds)
    {
        List<Integer> rows = new ArrayList<>();
        for (int i = 0; i < ROWS; i++)
        {
            if (kinds.contains(i % 5))
                rows.add(i);
        }
        rows.sort((left, right) -> Integer.compare(left * 7919 % 2003, right * 7919 % 2003));
        List<String> ids = new ArrayList<>();
        for (int row : rows)
            ids.add("k" + row);
        return ids;
    }

    /**
     * Waits until the segments that can't be used are built again.
     */
    protected void assertAnswersInTheEnd(String message)
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        AtomicBoolean isAnswered = new AtomicBoolean();
        waitForAssert(() -> {
            try
            {
                assertThat(sorted()).as(message).isEqualTo(expected());
            }
            catch (DriverException e)
            {
                throw new AssertionError(message, e);
            }
            catch (AssertionError e)
            {
                // a wrong answer is worse than none
                isAnswered.set(true);
                throw e;
            }
            assertThat(table.indexManager.validateSSTableAttachedIndexes(table.getLiveSSTables(), false, true)).as(message).isTrue();
        }, 60, TimeUnit.SECONDS);
        assertThat(isAnswered.get()).as(message + ", a wrong answer").isFalse();
    }

    /**
     * @return the files of all JSON indexes of the table
     */
    protected Collection<File> files()
    {
        return Arrays.asList(getCurrentColumnFamilyStore().getDirectories().getCFDirectories().get(0).tryList(file -> file.name().contains("SAI+")));
    }

    protected List<File> files(String name)
    {
        return files().stream().filter(file -> file.name().endsWith('+' + name)).collect(Collectors.toList());
    }

    protected void damage(String name, Damage damage) throws IOException
    {
        int damaged = 0;
        for (File file : files())
        {
            if (!file.name().endsWith('+' + name))
                continue;
            damage.apply(file.toPath());
            damaged++;
        }
        assertThat(damaged).isEqualTo(getCurrentColumnFamilyStore().getLiveSSTables().size());
    }

    /**
     * Changes the open files, a byte in each block.
     */
    protected void damageBlocks(String name) throws IOException
    {
        int damaged = 0;
        for (File file : files())
        {
            if (!file.name().endsWith('+' + name))
                continue;
            byte[] bytes = Files.readAllBytes(file.toPath());
            for (int i = 100; i < bytes.length - 100; i += 1024)
                bytes[i] ^= 0x55;
            Files.write(file.toPath(), bytes);
            damaged++;
        }
        assertThat(damaged).isEqualTo(getCurrentColumnFamilyStore().getLiveSSTables().size());
    }

    protected Index stopIndex()
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Index stopped = table.indexManager.getIndexByName(index);
        table.indexManager.unloadAllIndexes();
        stopped.unregister(table.indexManager);
        return stopped;
    }

    protected void startIndex(Index stopped) throws Exception
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Index started = new JsonIndex(table, stopped.getIndexMetadata());
        started.register(table.indexManager);
        table.indexManager.markIndexesBuilding(Collections.singleton(started), true, false);
        table.indexManager.buildIndex(started).get();
    }

    protected void rebuild()
    {
        getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Collections.singleton(index));
    }

    protected Injections.Barrier hold(Class<?> type, String method, String... parameters) throws Throwable
    {
        Injections.Barrier barrier = Injections.newBarrier("hold_" + method + barriers++, 2, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(type).onMethod(method, parameters))
                                               .build();
        Injections.inject(barrier);
        return barrier;
    }

    /**
     * @return a counter of the sstables that builds read
     */
    protected static Injections.Counter countScans() throws Throwable
    {
        Injections.Counter scans = Injections.newCounter("scans_of_builds")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexBuilder.class).onMethod("scanPartitions"))
                                             .build();
        Injections.inject(scans);
        scans.reset();
        return scans;
    }

    protected void waitUntilNothingIsBuilt()
    {
        waitForAssert(() -> assertThat(CompactionManager.instance.getPendingTasks() + CompactionManager.instance.active.getTableOperations().size()).isZero());
    }

    protected static void await(Injections.Barrier barrier)
    {
        while (barrier.getCount() == 2)
            sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
        // others go through
        barrier.disable();
    }
}
