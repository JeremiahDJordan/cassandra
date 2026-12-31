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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.dht.Bounds;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.cassandra.index.sai.disk.json.SegmentWriter;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.service.reads.sorted.RowKey;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ComparedRowsTest extends JsonSAITester
{
    private static final SearchLimit UNLIMITED = steps -> {};
    private static final int[] NONE = new int[0];
    private String index;

    private void createDocuments()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
    }

    private JsonIndexView view()
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
        return group.view(DataRange.allData(table.getPartitioner()).keyRange());
    }

    private void write(String id, long timestamp, int value)
    {
        execute("INSERT INTO %s (id, doc) VALUES (?, ?) USING TIMESTAMP ?", id, "{\"title\": \"one\", \"n\": " + value + '}', timestamp);
    }

    private static String id(RowKey key)
    {
        return UTF8Type.instance.compose(key.partitionKey.getKey());
    }

    /** Each live document comes from the lists once or has its key read once. */
    private static Map<String, Long> documents(JsonIndexView view, SearchLimit work) throws IOException
    {
        ComparedRows compared = view.compare(work);
        assertThat(compared).isNotNull();
        ComparedRows.RowsToRead read = compared.forCount(source -> NONE, work);
        Map<String, Long> found = new HashMap<>();
        for (JsonIndexView.Segment segment : view.segments())
        {
            for (int row = 0; row < segment.rowCount(); row++)
            {
                if (segment.hash(row) != KeyedRows.DELETION && !read.excludes(segment, row))
                    assertThat(found.put(id(segment.rowKey(row)), segment.timestamp(row))).isNull();
            }
        }
        for (JsonIndexView.Shard shard : view.shards())
        {
            for (int row = 0; row < shard.end; row++)
            {
                if (!read.excludes(shard, row))
                    assertThat(found.put(id(shard.documents.rowKey(row)), shard.documents.timestamp(row))).isNull();
            }
        }
        read.keys().forEachRemaining(key -> assertThat(found.put(id(key), -1L)).isNull());
        return found;
    }

    private Map<String, Long> documents()
    {
        try (JsonIndexView view = view())
        {
            return documents(view, UNLIMITED);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    public void testDeletionsBeforeAndAfterFlush() throws Exception
    {
        createDocuments();
        write("cell", 10, 1);
        write("partition", 10, 1);
        write("kept", 10, 1);
        flush();
        try (JsonIndexView earlier = view())
        {
            execute("DELETE doc FROM %s USING TIMESTAMP 20 WHERE id = 'cell'");
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'partition'");
            assertThat(documents()).isEqualTo(Map.of("kept", 10L));
            write("cell", 20, 2);
            write("partition", 15, 2);
            assertThat(documents()).isEqualTo(Map.of("kept", 10L));
            assertThat(documents(earlier, UNLIMITED)).isEqualTo(Map.of("kept", 10L, "cell", 10L, "partition", 10L));
        }
        flush();
        assertThat(documents()).isEqualTo(Map.of("kept", 10L));
        write("partition", 21, 3);
        assertThat(documents()).isEqualTo(Map.of("kept", 10L, "partition", 21L));
        flush();
        compact();
        assertThat(documents()).isEqualTo(Map.of("kept", 10L, "partition", 21L));
    }

    @Test
    public void testDividedRowsAndExtraKeys() throws Exception
    {
        createDocuments();
        for (int i = 0; i < 3; i++)
        {
            write("same", 10, 1);
            write("different", 20, i);
            write("newer", 30 + i, i);
            flush();
        }
        for (int restart = 0; restart < 2; restart++)
        {
            if (restart > 0)
                ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
            try (JsonIndexView view = view())
            {
                ComparedRows compared = view.compare(UNLIMITED);
                Map<String, Integer> numbers = new HashMap<>();
                for (JsonIndexView.Segment segment : view.segments())
                {
                    int[] rows = compared.dividedRows(segment);
                    assertThat(rows).isSorted().hasSize(2);
                    for (int i = 0; i < rows.length; i++)
                    {
                        String id = id(segment.rowKey(rows[i]));
                        int group = compared.groups(segment)[i];
                        assertThat(numbers.computeIfAbsent(id, k -> group)).isEqualTo(group);
                    }
                }
                assertThat(numbers.keySet()).containsExactlyInAnyOrder("same", "different");
                assertThat(numbers.get("same")).isNotEqualTo(numbers.get("different"));
                JsonIndexView.Segment first = view.segments().get(0);
                ComparedRows.RowsToRead read = compared.forCount(source -> source == first ? new int[]{ 0, 1, 2 } : NONE, UNLIMITED);
                List<RowKey> keys = new ArrayList<>();
                read.keys().forEachRemaining(keys::add);
                assertThat(keys).isSorted().hasSize(3);
                for (JsonIndexView.Segment segment : view.segments())
                    for (int row = 0; row < segment.rowCount(); row++)
                        assertThat(read.excludes(segment, row)).isTrue();
            }
        }
        try (JsonIndexView earlier = view())
        {
            write("same", 11, 2);
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'different'");
            assertThat(documents()).isEqualTo(Map.of("same", 11L, "newer", 32L));
            assertThat(documents(earlier, UNLIMITED)).isEqualTo(Map.of("same", -1L, "different", -1L, "newer", 32L));
        }
    }

    @Test
    public void testDamagedSavedComparison() throws Exception
    {
        createDocuments();
        for (int i = 1; i <= 2; i++)
        {
            write("tie", 10, i);
            write("newer", i, i);
            flush();
        }
        Map<String, Long> expected = Map.of("tie", -1L, "newer", 2L);
        assertThat(documents()).isEqualTo(expected);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Path path = DatabaseDescriptor.getSavedCachesLocation().toPath().resolve(table.metadata().id.toHexString() + '-' + index + "-DeadRows.db");
        byte[] bytes = Files.readAllBytes(path);
        bytes[bytes.length - 1] ^= 1;
        Files.write(path, bytes);
        ReplacedJsonDocumentsTest.openAgain(table, index);
        assertThat(documents()).isEqualTo(expected);
        assertThat(Files.size(path)).isGreaterThan(bytes.length);
    }

    @Test
    public void testViewWhileTheOldVersionIsBeingMarked() throws Throwable
    {
        createDocuments();
        write("a", 10, 1);
        Injections.Hold hold = Injections.newHold("before_marking_old_document")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(MemtableDocuments.Shard.class).onMethod("markReplaced"))
                                         .build();
        Injections.inject(hold);
        try (JsonIndexView earlier = view())
        {
            CompletableFuture<?> write = CompletableFuture.runAsync(() -> write("a", 20, 2));
            try
            {
                hold.awaitHeld();
                assertThat(documents()).isEqualTo(Map.of("a", 20L));
            }
            finally
            {
                hold.release();
                write.get(1, TimeUnit.MINUTES);
            }
            assertThat(documents(earlier, UNLIMITED)).isEqualTo(Map.of("a", 10L));
        }
        assertThat(documents()).isEqualTo(Map.of("a", 20L));
    }

    @Test
    public void testTwoMemtablesAndTheirSSTables() throws Throwable
    {
        createDocuments();
        write("a", 10, 1);
        write("b", 10, 1);
        write("c", 10, 1);
        Injections.Hold hold = Injections.newHold("before_flushing_compared_rows")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(SegmentWriter.class).onMethod("finish"))
                                         .build();
        Injections.inject(hold);
        CompletableFuture<?> flush = CompletableFuture.runAsync(this::flush);
        try
        {
            hold.awaitHeld();
            write("a", 10, 2);
            write("b", 20, 2);
            execute("DELETE FROM %s USING TIMESTAMP 10 WHERE id = 'c'");
            assertThat(documents()).isEqualTo(Map.of("a", -1L, "b", 20L));
        }
        finally
        {
            hold.release();
            flush.get(1, TimeUnit.MINUTES);
        }
        assertThat(documents()).isEqualTo(Map.of("a", -1L, "b", 20L));
        flush();
        assertThat(documents()).isEqualTo(Map.of("a", -1L, "b", 20L));
    }

    @Test
    public void testSearchDuringAMemtableSwitch() throws Throwable
    {
        createDocuments();
        write("a", 10, 1);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
        DataRange range = DataRange.allData(table.getPartitioner());
        Injections.Hold hold = Injections.newHold("last_write_to_old_memtable")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(MemtableDocuments.Shard.class).onMethod("markReplaced"))
                                         .build();
        Injections.inject(hold);
        CompletableFuture<?> writer = CompletableFuture.runAsync(() -> write("a", 20, 2));
        hold.awaitHeld();
        Future<?> flush = table.switchMemtable(ColumnFamilyStore.FlushReason.USER_FORCED);
        CompletableFuture<Map<String, Long>> waiting;
        try
        {
            write("a", 15, 3);
            CountDownLatch started = new CountDownLatch(1);
            waiting = CompletableFuture.supplyAsync(() -> {
                try (JsonIndexView view = group.viewForComparison(List.of(range.keyRange()), true, cost -> started.countDown()))
                {
                    return documents(view, UNLIMITED);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            });
            assertThat(started.await(30, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> group.viewForComparison(List.of(range.keyRange()), true, cost -> { throw new IllegalStateException("deadline"); }))
            .hasMessage("deadline");
            assertThat(group.viewForComparison(List.of(range.keyRange()), true, UNLIMITED, 0)).isNull();
            assertThat(waiting.isDone()).isFalse();
        }
        finally
        {
            hold.release();
            writer.get(1, TimeUnit.MINUTES);
            flush.get(1, TimeUnit.MINUTES);
        }
        assertThat(waiting.get(1, TimeUnit.MINUTES)).isEqualTo(Map.of("a", 20L));
    }

    @Test
    public void testEarlierViewDoesNotWaitForLaterUpdates() throws Throwable
    {
        createDocuments();
        write("a", 10, 1);
        flush();
        write("a", 20, 2);
        try (JsonIndexView earlier = view())
        {
            assertThat(documents(earlier, UNLIMITED)).isEqualTo(Map.of("a", 20L));
            write("a", 30, 3);
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            CompletableFuture<Map<String, Long>> later = CompletableFuture.supplyAsync(() -> {
                try (JsonIndexView view = view())
                {
                    return documents(view, cost -> {
                        if (cost > 0)
                        {
                            started.countDown();
                            try
                            {
                                assertThat(resume.await(30, TimeUnit.SECONDS)).isTrue();
                            }
                            catch (InterruptedException e)
                            {
                                throw new AssertionError(e);
                            }
                        }
                    });
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            });
            try
            {
                assertThat(started.await(30, TimeUnit.SECONDS)).isTrue();
                assertThat(documents(earlier, UNLIMITED)).isEqualTo(Map.of("a", 20L));
            }
            finally
            {
                resume.countDown();
            }
            assertThat(later.get(1, TimeUnit.MINUTES)).isEqualTo(Map.of("a", 30L));
            assertThat(documents(earlier, UNLIMITED)).isEqualTo(Map.of("a", 20L));
        }
    }

    @Test
    public void testAnotherSearchContinuesAfterAStop() throws Exception
    {
        createDocuments();
        for (int i = 1; i <= 2; i++)
        {
            for (int key = 0; key < 500; key++)
                write("k" + key, i, i);
            flush();
        }
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicInteger steps = new AtomicInteger();
        CompletableFuture<?> first = CompletableFuture.runAsync(() -> {
            try (JsonIndexView view = view())
            {
                assertThatThrownBy(() -> view.compare(cost -> {
                    if (steps.addAndGet(cost) > 60000)
                    {
                        started.countDown();
                        try
                        {
                            assertThat(resume.await(30, TimeUnit.SECONDS)).isTrue();
                        }
                        catch (InterruptedException e)
                        {
                            throw new AssertionError(e);
                        }
                        throw new IllegalStateException("stopped");
                    }
                })).hasMessage("stopped");
            }
        });
        try (JsonIndexView view = view())
        {
            try
            {
                assertThat(started.await(30, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> view.compare(cost -> { throw new IllegalStateException("deadline"); })).hasMessage("deadline");
            }
            finally
            {
                resume.countDown();
            }
            Map<String, Long> found = documents(view, UNLIMITED);
            assertThat(found).hasSize(500);
            assertThat(found.values()).containsOnly(2L);
        }
        first.get(1, TimeUnit.MINUTES);
    }

    @Test
    public void testFlushDuringCompaction()
    {
        createDocuments();
        write("a", 10, 1);
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'b'");
        flush();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        try (LifecycleTransaction compaction = table.getTracker().tryModify(table.getLiveSSTables(), OperationType.COMPACTION))
        {
            assertThat(compaction).isNotNull();
            write("a", 20, 2);
            write("b", 30, 3);
            assertThat(documents()).isEqualTo(Map.of("a", 20L, "b", 30L));
            flush();
            assertThat(documents()).isEqualTo(Map.of("a", 20L, "b", 30L));
        }
    }

    @Test
    public void testCompactionCanDropADeletion() throws IOException
    {
        createDocuments();
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'a'");
        flush();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        try (LifecycleTransaction compaction = table.getTracker().tryModify(table.getLiveSSTables(), OperationType.COMPACTION))
        {
            assertThat(compaction).isNotNull();
            write("a", 10, 1);
            try (JsonIndexView view = view())
            {
                assertThat(view.compare(UNLIMITED)).isNull();
            }
            flush();
            try (JsonIndexView view = view())
            {
                assertThat(view.compare(UNLIMITED)).isNull();
            }
        }
    }

    @Test
    public void testOnlyTiesInTheRangeAreRead() throws IOException
    {
        createDocuments();
        for (int version = 0; version < 2; version++)
        {
            write("a", 10, version);
            write("b", 10, version);
            flush();
        }
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
        for (String wanted : List.of("a", "b"))
        {
            DecoratedKey key = table.decorateKey(UTF8Type.instance.decompose(wanted));
            try (JsonIndexView view = group.view(new Bounds<PartitionPosition>(key, key)))
            {
                ComparedRows compared = view.compare(UNLIMITED);
                List<String> read = new ArrayList<>();
                compared.forCount(source -> NONE, UNLIMITED).keys().forEachRemaining(row -> read.add(id(row)));
                assertThat(read).containsExactly(wanted);
            }
        }
    }

    @Test
    public void testSparseReplacements()
    {
        VersionPairs.InMemory pair = new VersionPairs.InMemory(null);
        VersionPairs.Marks marks = new VersionPairs.Marks();
        SearchLimit limit = new SearchLimit()
        {
            public void spend(int steps)
            {
            }

            public void hold(Object segment, Object part, long bytes)
            {
                assertThat(bytes).isLessThanOrEqualTo(4L << 20);
            }
        };
        // One update in each thousand rows of a segment of a hundred million rows.
        Random random = new Random(817);
        int[] rows = new int[100_000];
        for (int i = 0; i < rows.length; i++)
        {
            rows[i] = i * 1000 + random.nextInt(1000);
            marks.mark(rows[i], i, pair, limit);
        }
        for (int i = 0; i < rows.length; i++)
        {
            marks.mark(rows[i], rows.length + i, pair, limit);
            assertThat(marks.contains(rows[i], i)).isFalse();
            assertThat(marks.contains(rows[i], i + 1)).isTrue();
        }
    }

    @Test
    public void testMemoryAfterDiscard() throws IOException
    {
        createDocuments();
        write("a", 10, 1);
        flush();
        write("a", 20, 2);
        try (JsonIndexView first = view())
        {
            MemtableDocuments.Shard shard = first.shards().stream().filter(s -> s.end > 0).findFirst().get().documents;
            assertThat(first.compare(UNLIMITED)).isNotNull();
            assertThat(shard.comparisons.values()).anyMatch(pair -> pair.bytes > 0);
            flush();
            assertThat(shard.comparisons).isEmpty();
            assertThat(documents(first, UNLIMITED)).isEqualTo(Map.of("a", 20L));
            assertThat(shard.comparisons).isEmpty();
        }
    }

    @Test
    public void testReplacementsWithoutPostings() throws IOException
    {
        createDocuments();
        write("invalid", 10, 1);
        write("partial", 10, 1);
        flush();
        new RowUpdateBuilder(currentTableMetadata(), 20, "invalid").add("doc", "invalid").build().applyUnsafe();
        new RowUpdateBuilder(currentTableMetadata(), 20, "partial").add("doc", DocumentsOverLimits.notWhole().get("path")).build().applyUnsafe();
        for (int pass = 0; pass < 2; pass++)
        {
            try (JsonIndexView view = view())
            {
                ComparedRows compared = view.compare(UNLIMITED);
                ComparedRows.RowsToRead read = compared.forCount(source -> source instanceof JsonIndexView.Segment
                                                                          ? ((JsonIndexView.Segment) source).notWhole()
                                                                          : ((JsonIndexView.Shard) source).notWhole(), UNLIMITED);
                List<String> keys = new ArrayList<>();
                read.keys().forEachRemaining(key -> keys.add(id(key)));
                assertThat(keys).containsExactly("partial");
                for (JsonIndexView.Segment segment : view.segments())
                    for (int row = 0; row < segment.rowCount(); row++)
                        if (segment.timestamp(row) == 10)
                            assertThat(compared.replaced(segment, row)).isTrue();
            }
            flush();
        }
    }

    @Test
    public void testClusteringColumns() throws IOException
    {
        createTable("CREATE TABLE %s (id text, c int, doc text, PRIMARY KEY (id, c))");
        createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, c, doc) VALUES ('a', 1, '{}')");
        try (JsonIndexView view = view())
        {
            assertThat(view.compare(UNLIMITED)).isNull();
        }
    }

    @Test
    public void testRandomVersions() throws Exception
    {
        createDocuments();
        Random random = new Random(873);
        for (int step = 0; step < 140; step++)
        {
            String key = "k" + random.nextInt(10);
            long time = 1L + random.nextInt(8);
            switch (random.nextInt(12))
            {
                case 0:
                    flush();
                    break;
                case 1:
                    flush();
                    compact();
                    break;
                case 2:
                    execute("DELETE FROM %s USING TIMESTAMP ? WHERE id = ?", time, key);
                    break;
                case 3:
                    execute("DELETE doc FROM %s USING TIMESTAMP ? WHERE id = ?", time, key);
                    break;
                case 4:
                    execute("UPDATE %s USING TIMESTAMP ? SET doc = null WHERE id = ?", time, key);
                    break;
                default:
                    write(key, time, step);
            }
            Map<String, Long> found = documents();
            Map<String, Long> expected = new HashMap<>();
            for (UntypedResultSet.Row row : execute("SELECT id, writetime(doc) AS written FROM %s"))
            {
                String id = row.getString("id");
                if (row.has("written"))
                    expected.put(id, row.getLong("written"));
            }
            for (String id : expected.keySet())
                found.replace(id, -1L, expected.get(id));
            assertThat(found).as("step %s", step).isEqualTo(expected);
        }
    }
}
