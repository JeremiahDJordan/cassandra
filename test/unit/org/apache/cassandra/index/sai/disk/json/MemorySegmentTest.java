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

package org.apache.cassandra.index.sai.disk.json;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.search.FilterTooLargeException;
import org.apache.cassandra.index.json.text.RowFilter;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.lucene.util.StringHelper;

import static org.apache.cassandra.index.sai.disk.json.SegmentTest.anyCondition;
import static org.apache.cassandra.index.sai.disk.json.SegmentTest.assertCounted;
import static org.apache.cassandra.index.sai.disk.json.SegmentTest.boxed;
import static org.apache.cassandra.index.sai.disk.json.SegmentTest.number;
import static org.apache.cassandra.index.sai.disk.json.SegmentTest.rows;
import static org.apache.cassandra.index.sai.disk.json.SegmentTest.rowsOf;
import static org.apache.cassandra.index.sai.disk.json.SegmentTest.value;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * In-memory segment tests that do not vary by disk format or compression, plus a single NoopCompressor check.
 */
public class MemorySegmentTest
{
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.clientInitialization();
        DatabaseDescriptor.enableChunkCache(64);
    }

    @After
    public void assertNoChunksInUse()
    {
        ChunksInUse.assertNone();
    }

    /**
     * As for a search that wants a narrow range of tokens. What it finds beside these rows is left out by the caller.
     */
    @Test
    public void testFewWantedRowsInMemory() throws Exception
    {
        Random random = new Random(7);
        int count = 6000;
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (int row = 0; row < count; row++)
        {
            String document = "{\"id\":" + row * 7919 % count + (random.nextInt(4) == 0 ? "" : ",\"few\":" + random.nextInt(20)) + ",\"group\":" + random.nextInt(200) +
                              ",\"tags\":[\"t" + random.nextInt(30) + "\"],\"name\":\"n" + random.nextInt(1000) + '-' + random.nextInt(100) + "x\"}";
            memory.add(random.nextInt(50) == 0 ? null : ByteBufferUtil.bytes(random.nextInt(50) == 0 ? "not json" : document));
        }
        TableRows tableRows = rows(count);
        for (int i = 0; i < 600; i++)
        {
            int wantedCount = new int[]{ 0, 1, 40, 700 }[random.nextInt(4)];
            int[] wanted = random.ints(wantedCount, 0, count).distinct().sorted().toArray();
            Predicate<Integer> isWanted = row -> Arrays.binarySearch(wanted, row) >= 0;
            MemorySearch.Shard all = new MemorySearch.Shard(memory, tableRows);
            MemorySearch.Shard few = new MemorySearch.Shard(memory, new TableRows()
            {
                @Override
                public long token(int row) throws IOException
                {
                    return tableRows.token(row);
                }

                @Override
                public ByteBuffer key(int row) throws IOException
                {
                    return tableRows.key(row);
                }

                @Override
                public int firstRowAfter(long token, ByteBuffer key)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public int fewWanted(int rowCount)
                {
                    return wantedCount;
                }

                @Override
                public int[] wanted(int rowCount)
                {
                    return wanted;
                }
            });
            List<SegmentCondition> conditions = new ArrayList<>();
            for (int j = random.nextInt(4); j > 0; j--)
                conditions.add(anyCondition(random, count, false));
            String message = "search " + i + ", " + wanted.length + " rows, conditions " + conditions.stream().map(condition -> condition.kind).collect(Collectors.toList());

            if (!conditions.isEmpty())
            {
                List<Integer> expected = boxed(all.rows(conditions, true, steps -> {}).toArray()).stream().filter(isWanted).collect(Collectors.toList());
                assertThat(boxed(few.rows(conditions, true, steps -> {}).toArray()).stream().filter(isWanted).collect(Collectors.toList())).as(message).isEqualTo(expected);
                RowFilter filter = few.filter(conditions, isWanted::test, steps -> {});
                if (filter.costOfRows() < Long.MAX_VALUE)
                {
                    List<Integer> found = new ArrayList<>();
                    RowIterator rows = filter.rows();
                    for (int row = rows.next(); row != RowIterator.END; row = rows.next())
                    {
                        if (filter.matches(row))
                            found.add(row);
                    }
                    assertThat(found).as(message).containsAll(expected);
                }
            }

            // a pattern can be left to the test of the documents
            int[] matching = conditions.isEmpty() ? null : all.rows(conditions, true, steps -> {}).toArray();
            Predicate<Integer> isFound = row -> isWanted.test(row) && (matching == null || Arrays.binarySearch(matching, row) >= 0);
            String path = new String[]{ "id", "few", "group", "name", "tags" }[random.nextInt(5)];
            boolean isDescending = random.nextBoolean();
            List<Integer> sorted = wantedHits(all, path, isDescending, conditions, count, SortedSearch.Way.WALK, isFound);
            for (SortedSearch.Way way : SortedSearch.Way.values())
            {
                assertThat(wantedHits(few, path, isDescending, conditions, count, way, isFound)).as(message + ", " + path + ' ' + way).isEqualTo(sorted);
                List<Integer> page = wantedHits(few, path, isDescending, conditions, 1 + random.nextInt(50), way, isFound);
                assertThat(sorted.subList(0, Math.min(sorted.size(), page.size()))).as(message + ", " + path + ' ' + way).isEqualTo(page);
            }
        }
    }

    private static List<Integer> wantedHits(MemorySearch.Shard shard, String path, boolean isDescending, List<SegmentCondition> conditions, int limit, SortedSearch.Way way, Predicate<Integer> isWanted) throws IOException
    {
        return rowsOf(new MemorySearch(List.of(shard)).page(path, isDescending, conditions, null, limit, way, steps -> {})).stream().filter(isWanted).collect(Collectors.toList());
    }

    /**
     * No other document gets the number of one that has failed, and readers are told to leave it out.
     */
    @Test
    public void testDocumentWithoutSpaceForItsTexts() throws Exception
    {
        TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("title", null, null)));
        MemorySegment memory = new MemorySegment(new OpOrder(), BufferType.OFF_HEAP, Set.of(), paths, (document, row) -> {
            if (document != null && document.length() > 2)
                throw new IllegalStateException("no space");
        });
        assertEquals(0, memory.add(ByteBufferUtil.bytes("{\"a\": 1, \"title\": \"red\"}")));
        assertThrows(IllegalStateException.class, () -> memory.add(ByteBufferUtil.bytes("{\"a\": 2, \"title\": \"red blue green\"}")));
        assertEquals(1, memory.rows());
        assertEquals(2, memory.add(ByteBufferUtil.bytes("{\"a\": 3, \"title\": \"blue\"}")));
        assertEquals(3, memory.add(ByteBufferUtil.bytes("{\"a\": 2}")));
        for (int row = 0; row < 4; row++)
            assertEquals(row == 1, memory.isFailed(row));
        MemorySearch.Shard shard = new MemorySearch.Shard(memory, rows(4));
        assertArrayEquals(new int[]{ 3 }, shard.rows(List.of(SegmentCondition.anyOf("a", number(2))), false, steps -> {}).toArray());
        assertArrayEquals(new int[]{ 2 }, shard.rows(List.of(SegmentCondition.anyOf("a", number(3))), false, steps -> {}).toArray());
    }

    /**
     * The pieces of a string for patterns are there once, also those of several elements of an array.
     */
    @Test
    public void testRepeatedPiecesTakeNoMemory()
    {
        int once = keys("{\"s\": [\"abcabcabc\"]}").size();
        String repeated = "abc".repeat(100_000);
        // the string itself is a key as well, whose length has a limit
        assertThat(keys("{\"s\": [\"" + repeated + "\", \"" + repeated + "\"]}").size()).isLessThan(once + 10);
    }

    @Test
    public void testDifferentPiecesWithTheSameHash()
    {
        byte[] prefix = SegmentKeys.prefix("s", SegmentKeys.GRAM);
        Map<Integer, String> byHash = new HashMap<>();
        String[] same = null;
        for (int i = 0; same == null; i++)
        {
            String piece = "" + (char) ('\u4e00' + i % 20_000) + (char) ('\u4e00' + i / 20_000) + 'x';
            byte[] key = key(prefix, piece);
            String other = byHash.put(StringHelper.murmurhash3_x86_32(key, 0, key.length, 0), piece);
            if (other != null)
                same = new String[]{ other, piece };
        }
        assertThat(keys("{\"s\": [\"" + same[0] + "\", \"" + same[1] + "\"]}")).contains(ByteBuffer.wrap(key(prefix, same[0])), ByteBuffer.wrap(key(prefix, same[1])));
    }

    /**
     * Their keys take more than an array has.
     */
    @Test
    public void testDocumentWithManyKeys()
    {
        StringBuilder values = new StringBuilder();
        for (int i = 0; i < 30_000; i++)
            values.append(i == 0 ? "\"" : ", \"").append("piece ").append(i % 20_000).append('"');
        List<ByteBuffer> keys = keys("{\"s\": [" + values + "]}");
        byte[] pieces = SegmentKeys.prefix("s", SegmentKeys.GRAM);
        Set<ByteBuffer> different = new HashSet<>();
        for (ByteBuffer key : keys)
        {
            if (ByteBufferUtil.startsWith(key, ByteBuffer.wrap(pieces)))
                assertTrue(different.add(key));
        }
        for (int i = 0; i < 20_000; i++)
        {
            String value = "piece " + i;
            for (int j = 0; j + 3 <= value.length(); j++)
                assertTrue(value, different.contains(ByteBuffer.wrap(key(pieces, value.substring(j, j + 3)))));
        }
    }

    private static List<ByteBuffer> keys(String json)
    {
        List<ByteBuffer> keys = new ArrayList<>();
        new PreparedDocument(ByteBufferUtil.bytes(json), Set.of("s"), null).forEachKey((bytes, start, end) -> keys.add(ByteBuffer.wrap(bytes, start, end - start)));
        return keys;
    }

    private static byte[] key(byte[] prefix, String piece)
    {
        byte[] bytes = piece.getBytes(StandardCharsets.UTF_8);
        byte[] key = Arrays.copyOf(prefix, prefix.length + bytes.length);
        System.arraycopy(bytes, 0, key, prefix.length, bytes.length);
        return key;
    }

    /**
     * All entries that a search in memory reads count, also if no row is left of them.
     */
    @Test
    public void testStepsInMemory() throws Exception
    {
        int count = 5000;
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (int row = 0; row < count; row++)
            memory.add(ByteBufferUtil.bytes("{\"a\": " + row % 5 + ", \"b\": " + row + '}'));
        JsonValue[] values = { number(0), number(1), number(2), number(3), number(4) };
        SegmentCondition all = SegmentCondition.anyOf("a", values);
        SegmentCondition inUnion = SegmentCondition.union(List.of(SegmentCondition.anyOf("a", number(0), number(1)), SegmentCondition.anyOf("a", number(2), number(3), number(4))));
        MemorySearch.Shard shard = new MemorySearch.Shard(memory, rows(count));
        for (SegmentCondition condition : List.of(all, inUnion, SegmentCondition.range("b", number(0), true, number(count), true)))
        {
            for (SegmentCondition searched : List.of(condition, SegmentCondition.not(condition)))
            {
                List<SegmentCondition> conditions = List.of(searched);
                int expected = searched == condition ? count : 0;
                // a sort by the path of the range doesn't look for its rows
                String sorted = condition.kind == SegmentCondition.Kind.RANGE ? "a" : "b";
                assertCounted(count, work -> assertEquals(expected, shard.rows(conditions, false, work).size()));
                assertCounted(count, work -> assertEquals(Math.min(3, expected), new MemorySearch(List.of(shard)).page(sorted, true, conditions, null, 3, work).size()));
                // a wide range is tested by the values of the rows
                if (searched != condition || condition.kind != SegmentCondition.Kind.RANGE)
                    assertCounted(count, work -> assertEquals(expected, shard.filter(conditions, row -> true, work).costOfRows()));
            }
        }
    }

    /**
     * The values by row take as much memory for the rows from before they were made as for those that come later.
     */
    @Test
    public void testBytesOfValuesByRow()
    {
        byte[] prefix = SegmentKeys.prefix("a", SegmentKeys.VALUE);
        long[] bytes = new long[2];
        for (int i = 0; i < 2; i++)
        {
            MemorySegment memory = new MemorySegment(new OpOrder());
            if (i == 0)
                memory.valuesByRow(prefix);
            for (int row = 0; row < 1000; row++)
                memory.add(ByteBufferUtil.bytes("{\"a\": \"" + (1000 + row) + "\"}"));
            long before = memory.usedBytesOnHeap();
            bytes[i] = memory.valuesByRow(prefix).usedBytes();
            if (i == 1)
                assertEquals(bytes[i], memory.usedBytesOnHeap() - before);
        }
        assertEquals(bytes[0], bytes[1]);
        assertTrue(bytes[1] > 1000 * (16 + 4));
    }

    /**
     * A set has a bit for each row of the memtable then, and not a list of them.
     */
    @Test
    public void testConditionsThatAllRowsMatch() throws Exception
    {
        int count = 40_000;
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (int row = 0; row < count; row++)
            memory.add(ByteBufferUtil.bytes(row == 7 ? "{\"a\":1}" : "{\"a\":1,\"b\":1,\"c\":1,\"d\":1}"));
        List<SegmentCondition> conditions = new ArrayList<>();
        for (String path : List.of("a", "b", "c", "d"))
            conditions.add(SegmentCondition.anyOf(path, number(1)));
        MemorySearch.Shard shard = new MemorySearch.Shard(memory, rows(count));
        int most = conditions.size() * count / Byte.SIZE;

        SegmentTest.HeldBytes enough = new SegmentTest.HeldBytes(most);
        assertEquals(count - 1, shard.rows(conditions, false, enough).size());
        assertEquals(0, enough.sum());
        assertEquals(20, new MemorySearch(List.of(shard)).page("a", true, conditions, null, 20, enough).size());
        assertEquals(0, enough.sum());
        RowFilter filter = shard.filter(conditions, row -> true, enough);
        assertTrue(filter.matches(6));
        assertFalse(filter.matches(7));
        assertThat(enough.sum()).isBetween(1L, (long) most);
        shard.release(enough);
        assertEquals(0, enough.sum());

        SegmentTest.HeldBytes tooLittle = new SegmentTest.HeldBytes(most - 1);
        assertThrows(FilterTooLargeException.class, () -> shard.rows(conditions, false, tooLittle));
        assertEquals(0, tooLittle.sum());
    }

    /**
     * Each value of a range takes a walk to it, which costs far more than its rows. With many values the rows are tested, and only those that other conditions leave.
     */
    @Test
    public void testStepsOfARangeInMemory() throws Exception
    {
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (int row = 0; row < 3000; row++)
            memory.add(ByteBufferUtil.bytes("{\"id\":" + row + ",\"group\":" + row % 10 + '}'));
        MemorySearch.Shard shard = new MemorySearch.Shard(memory, rows(3000));
        long[] steps = { 0 };
        assertEquals(100, shard.rows(List.of(SegmentCondition.range("id", value("0"), true, value("100"), false)), false, spent -> steps[0] += spent).size());
        assertThat(steps[0]).isBetween(100 * 50L, 10_000L);
        SegmentCondition wide = SegmentCondition.range("id", value("0"), true, value("2000"), false);
        assertArrayEquals(IntStream.range(0, 2000).toArray(), shard.rows(List.of(wide), false, spent -> {}).toArray());
        steps[0] = 0;
        assertArrayEquals(new int[]{ 5 }, shard.rows(List.of(wide, SegmentCondition.anyOf("id", number(5), number(2500))), false, spent -> steps[0] += spent).toArray());
        assertThat(steps[0]).isLessThan(20_000);
        steps[0] = 0;
        assertEquals(1500, shard.rows(List.of(SegmentCondition.range("group", value("0"), true, value("5"), false)), false, spent -> steps[0] += spent).size());
        assertThat(steps[0]).isBetween(1500L, 10_000L);
    }

    @Test
    public void testCutValuesOutsideThePage() throws Exception
    {
        MemorySegment memory = new MemorySegment(new OpOrder());
        memory.add(ByteBufferUtil.bytes("{\"name\":\"c\",\"id\":1}"));
        for (int i = 0; i < 100; i++)
            memory.add(ByteBufferUtil.bytes("{\"name\":\"" + (i % 2 == 0 ? "a" : "z").repeat(150) + "\"}"));
        memory.add(ByteBufferUtil.bytes("{\"name\":null}"));
        memory.add(ByteBufferUtil.bytes("{}"));
        MemorySearch.Shard shard = new MemorySearch.Shard(memory, rows(103));
        byte[] name = SegmentKeys.typedValue(value("\"b\""));
        SortedSearch.Start start = SortedSearch.Start.afterFields(name, new byte[][]{ name, SegmentKeys.typedValue(number(1)) }, 0, ByteBufferUtil.bytes(0), null);
        SortedFields fields = new SortedFields(JsonTableModel.byFields("\"name\":{\"missing\":\"_last\"},\"id\":1"), (input, row) -> {
            throw new AssertionError("Read row " + row + " outside the page");
        }, steps -> {});
        MemorySearch search = new MemorySearch(List.of(shard)).withFields(fields);
        assertThat(rowsOf(search.page("name", false, List.of(SegmentCondition.isDocument()), start, 1, SortedSearch.Way.COLUMN, steps -> {}))).containsExactly(0);
        fields.finish();
    }

    @Test
    public void testMemoryFindsADocumentAtOnce() throws Exception
    {
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (int row = 0; row < 3000; row++)
        {
            memory.add(ByteBufferUtil.bytes("{\"id\":" + row + ",\"even\":" + (row % 2 == 0) + '}'));
            MemorySearch.Shard shard = new MemorySearch.Shard(memory, rows(3000));
            assertArrayEquals(new int[]{ row }, shard.rows(List.of(SegmentCondition.anyOf("id", value(Integer.toString(row)))), false, steps -> {}).toArray());
            List<SortedSearch.Hit> page = new MemorySearch(List.of(shard)).page("id", true, List.of(SegmentCondition.anyOf("even", value("true"))), null, 1, steps -> {});
            assertEquals(row / 2 * 2, page.get(0).row);
        }
    }

    /**
     * Several searches need the values by row of a path for the first time while documents are added.
     */
    @Test
    public void testSearchesAndWritesAtTheSameTime() throws Exception
    {
        int threads = 4;
        int paths = 12;
        CyclicBarrier barrier = new CyclicBarrier(threads + 1);
        ExecutorService executor = Executors.newFixedThreadPool(threads + 1);
        try
        {
            for (int round = 0; round < 1000; round++)
            {
                MemorySegment memory = new MemorySegment(new OpOrder());
                for (int row = 0; row < 20; row++)
                    memory.add(sortedOnEachPath(paths, row));
                List<Future<?>> futures = new ArrayList<>();
                futures.add(executor.submit(() -> {
                    barrier.await();
                    for (int row = 20; row < 60; row++)
                        memory.add(sortedOnEachPath(paths, row));
                    return null;
                }));
                for (int thread = 0; thread < threads; thread++)
                {
                    // each needs a new path while the others make theirs
                    int first = thread * paths / threads;
                    futures.add(executor.submit(() -> {
                        barrier.await();
                        for (int i = 0; i < paths; i++)
                        {
                            int path = (first + i) % paths;
                            int before = memory.rows();
                            MemorySearch search = new MemorySearch(List.of(new MemorySearch.Shard(memory, rows(60))));
                            List<SortedSearch.Hit> page = search.page("p" + path, true, List.of(SegmentCondition.exists("even")), null, 5, SortedSearch.Way.COLUMN, steps -> {});
                            assertEquals(5, page.size());
                            assertTrue(page.get(0).row >= (before - 1) / 2 * 2);
                            for (int hit = 1; hit < 5; hit++)
                                assertEquals(page.get(0).row - 2 * hit, page.get(hit).row);
                        }
                        return null;
                    }));
                }
                for (Future<?> future : futures)
                    future.get();
            }
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    private static ByteBuffer sortedOnEachPath(int paths, int row)
    {
        StringBuilder json = new StringBuilder(row % 2 == 0 ? "{\"even\":1" : "{\"odd\":1");
        for (int path = 0; path < paths; path++)
            json.append(",\"p").append(path).append("\":").append(row);
        return ByteBufferUtil.bytes(json.append('}').toString());
    }

    /**
     * A segment written with NoopCompressor stores blocks uncompressed and supports filters, ranges, sorts and merges.
     */
    @Test
    public void testNoopCompression() throws Exception
    {
        CompressionParams noop = new CompressionParams("NoopCompressor", 1024, Integer.MAX_VALUE, Map.of());
        int count = 400;
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (int row = 0; row < count; row++)
            memory.add(ByteBufferUtil.bytes("{\"kind\":" + row % 5 + ",\"price\":" + (count - row) + ",\"name\":\"item-" + row + "\"}"));
        SegmentFiles files = new SegmentFiles(new File(folder.newFolder()));
        try (KeySource source = memory.source();
             SegmentWriter writer = new SegmentWriter(files, count, noop))
        {
            int[] map = new int[count];
            for (int row = 0; row < count; row++)
                map[row] = row;
            new SegmentMerge(List.of(source), List.of(map), List.of(writer), new int[]{ 0, count }).write();
        }
        try (SegmentReader segment = new SegmentReader(files.forSearches()))
        {
            assertEquals(count, segment.documents());
            try (RowSearch search = RowSearch.open(segment, rows(count), List.of(SegmentCondition.anyOf("kind", number(2)),
                                                                                 SegmentCondition.range("price", number(100), true, number(200), false)),
                                                   new int[]{ 0, count }, true, steps -> {}))
            {
                List<Integer> found = new ArrayList<>();
                int[] batch = new int[64];
                for (int size = search.next(batch); size > 0; size = search.next(batch))
                {
                    for (int i = 0; i < size; i++)
                        found.add(batch[i]);
                }
                assertThat(found).hasSize(20).allMatch(r -> r % 5 == 2 && (count - r) >= 100 && (count - r) < 200);
            }
            List<SortedSearch.Hit> hits = new SortedSearch(List.of(new SortedSearch.Input(segment, rows(count), 0)), "price", false,
                                                           List.of(SegmentCondition.anyOf("kind", number(0))), null, 5).search();
            assertEquals(List.of(395, 390, 385, 380, 375), rowsOf(hits));

            SegmentFiles merged = new SegmentFiles(new File(folder.newFolder()));
            try (KeySource source = segment.source();
                 SegmentWriter writer = new SegmentWriter(merged, count, noop))
            {
                int[] map = new int[count];
                for (int row = 0; row < count; row++)
                    map[row] = row;
                new SegmentMerge(List.of(source), List.of(map), List.of(writer), new int[]{ 0, count }).write();
            }
            try (SegmentReader reread = new SegmentReader(merged.forSearches()))
            {
                assertEquals(count, reread.documents());
            }
        }
    }
}
