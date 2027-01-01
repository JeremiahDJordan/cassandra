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
import java.io.UncheckedIOException;
import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import javax.annotation.Nullable;

import com.google.common.hash.HashCode;
import com.google.common.primitives.Ints;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.search.FilterTooLargeException;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.json.text.RowFilter;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.io.util.PrefetchesTest;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.memory.BufferPools;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.lucene.codecs.CodecUtil;
import org.assertj.core.api.ThrowableAssert;
import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;

@RunWith(Parameterized.class)
public class SegmentTest
{
    private static final long MAX_ROWS_WITH_UNKNOWN_PATH = SortedSearch.maxRowsWithUnknownPath;
    private static final long SLOW_READ_NANOS = SegmentReader.slowReadNanos;

    @Parameterized.Parameter
    public CompressionParams compression;
    /** Whether the files are read through the chunk cache, and not mapped. */
    @Parameterized.Parameter(1)
    public boolean isCached;

    @Parameterized.Parameters(name = "{0}, cached: {1}")
    public static List<Object[]> parameters()
    {
        return Arrays.asList(new Object[]{ null, false },
                             new Object[]{ CompressionParams.lz4(4096, 3584), false },
                             new Object[]{ CompressionParams.zstd(16384), true });
    }

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Random random;
    private final List<Prefetches> prefetches = new ArrayList<>();

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.clientInitialization();
        DatabaseDescriptor.enableChunkCache(64);
    }

    @Before
    public void setup()
    {
        random = new Random(7);
        // one of the two mapped ones asks ahead for what it reads, as if it weren't in memory
        SegmentReader.slowReadNanos = compression == null ? SLOW_READ_NANOS : -1;
    }

    @After
    public void forgetLimits()
    {
        prefetches.forEach(Prefetches::close);
        SegmentReader.slowReadNanos = SLOW_READ_NANOS;
        SortedSearch.maxRowsWithUnknownPath = MAX_ROWS_WITH_UNKNOWN_PATH;
        ChunksInUse.assertNone();
    }

    @Test
    public void testValuesOfAnyType() throws Exception
    {
        try (SegmentReader segment = segment("{\"a\":1}", "{\"a\":\"1\"}", "{\"a\":[1,2]}", null, "{\"a\":null}", "{\"a\":{\"b\":1}}", "not json"))
        {
            assertEquals(5, segment.documents());
            assertRows(segment, SegmentCondition.anyOf("a", value("1")), 0, 2);
            assertRows(segment, SegmentCondition.anyOf("a", value("\"1\""), value("null")), 1, 4);
            assertRows(segment, SegmentCondition.anyOf("a.b", value("1")), 5);
            assertRows(segment, SegmentCondition.anyOf("c", value("1")));
            assertRows(segment, SegmentCondition.exists("a"), 0, 1, 2, 4, 5);
            assertRows(segment, SegmentCondition.exists("a.b"), 5);
            assertRows(segment, SegmentCondition.hasLength("a", 2), 2);
            assertRows(segment, SegmentCondition.not(SegmentCondition.anyOf("a", value("1"))), 1, 4, 5);
            assertRows(segment, SegmentCondition.not(SegmentCondition.exists("a.b")), 0, 1, 2, 4);
            assertRows(segment, SegmentCondition.union(List.of(SegmentCondition.exists("a.b"), SegmentCondition.anyOf("a", value("1")))), 0, 2, 5);
        }
    }

    @Test
    public void testWholeObjectsAndArrays() throws Exception
    {
        try (SegmentReader segment = segment("{\"a\":{\"b\":1,\"c\":[2]}}", "{\"a\":{\"b\":1}}", "{\"a\":{}}", "{\"a\":[]}", "{\"a\":[{\"b\":1},3]}", "{\"a\":[3]}", "{\"a\":[{}]}"))
        {
            assertRows(segment, SegmentCondition.isContainer("a", value("{\"b\":1,\"c\":[2]}")), 0);
            // the document of row 0 has all of this too
            assertRows(segment, SegmentCondition.isContainer("a", value("{\"b\":1}")), 0, 1);
            assertRows(segment, SegmentCondition.isContainer("a", value("{}")), 2);
            assertRows(segment, SegmentCondition.isContainer("a", value("[]")), 3);
            assertRows(segment, SegmentCondition.isContainer("a", value("[{\"b\":1},3]")), 4);
            assertRows(segment, SegmentCondition.isContainer("a", value("[{}]")), 6);
            assertRows(segment, SegmentCondition.contains("a", value("{\"b\":1}"), steps -> {}), 0, 1, 4);
            assertRows(segment, SegmentCondition.contains("a", value("{}"), steps -> {}), 2, 6);
        }
    }

    @Test
    public void testNarrowRangeWithALongerList() throws Exception
    {
        String[] documents = new String[5000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"id\":" + row * 7 % documents.length + ",\"even\":" + (row % 2 == 0) + ",\"few\":" + row % 100 + '}';
        try (SegmentReader segment = segment(documents))
        {
            for (int width : new int[]{ 1, 10, 1000, 4000 })
            {
                SegmentCondition range = SegmentCondition.range("id", value("100"), true, value(Integer.toString(100 + width)), false);
                for (String other : new String[]{ "even", "few" })
                {
                    JsonValue wanted = value(other.equals("even") ? "true" : "40");
                    List<Integer> expected = new ArrayList<>();
                    for (int row = 0; row < documents.length; row++)
                    {
                        int id = row * 7 % documents.length;
                        if (id >= 100 && id < 100 + width && (other.equals("even") ? row % 2 == 0 : row % 100 == 40))
                            expected.add(row);
                    }
                    assertRows(segment, List.of(range, SegmentCondition.anyOf(other, wanted)), expected.stream().mapToInt(row -> row).toArray());
                }
            }
        }
    }

    @Test
    public void testListsOfRows() throws Exception
    {
        for (int round = 0; round < 200; round++)
        {
            // runs of rows, and gaps of many sizes
            int gap = 1 << random.nextInt(12);
            int[] rows = new int[1 + random.nextInt(round % 10 == 0 ? 4_000_000 / gap / 4 + 1 : 3000)];
            int row = random.nextInt(gap);
            for (int i = 0; i < rows.length; i++)
            {
                rows[i] = row;
                row += 1 + (random.nextInt(4) == 0 ? random.nextInt(gap) : 0);
            }
            int rowCount = row;
            File directory = directory();
            byte[] key = SegmentKeys.key("a", SegmentKeys.ELEMENT, new byte[]{ 1 });
            try (SegmentWriter writer = writer(compression, new SegmentFiles(directory), rowCount, 4096))
            {
                writer.add(key, key.length, 0, rows, 0, rows.length);
                writer.finish();
            }
            try (SegmentReader segment = new SegmentReader(forSearchesOrNot(new SegmentFiles(directory)));
                 SegmentCursor cursor = segment.cursor())
            {
                assertTrue(cursor.find(key, key.length));
                int[] read = new int[rows.length];
                cursor.rows(read, 0);
                assertArrayEquals(rows, read);
                if (rows.length <= SegmentWriter.MAX_ROWS_IN_BLOCK || rows.length == rowCount)
                    continue;
                try (RowList list = (RowList) cursor.postingList(); RowList again = list.copy())
                {
                    for (int i = 0; i < 200; i++)
                    {
                        int any = random.nextInt(rowCount);
                        assertEquals(Arrays.binarySearch(rows, any) >= 0, list.contains(any));
                    }
                    for (int any = random.nextInt(rowCount), i = 0; any < rowCount && i < 2000; any++, i++)
                        assertEquals(Arrays.binarySearch(rows, any) >= 0, list.contains(any));
                    int step = 1 + random.nextInt(rowCount / 20 + 1);
                    int last = -1;
                    while (last != PostingList.END_OF_STREAM)
                    {
                        int target = last + 1 + random.nextInt(step);
                        int place = Arrays.binarySearch(rows, target);
                        place = place < 0 ? -place - 1 : place;
                        last = random.nextBoolean() ? again.advance(target) : advanceStepByStep(again, target);
                        assertEquals(place == rows.length ? PostingList.END_OF_STREAM : rows[place], last);
                    }
                }
            }
        }
    }

    @Test
    public void testRowsOfManyLists() throws Exception
    {
        for (int round = 0; round < 40; round++)
        {
            int rowCount = 1 + random.nextInt(round % 10 == 0 ? 3_000_000 : 20_000);
            int listCount = 2 + random.nextInt(30);
            BitSet expected = new BitSet();
            File directory = directory();
            try (SegmentWriter writer = writer(compression, new SegmentFiles(directory), rowCount, 4096))
            {
                for (int i = 0; i < listCount; i++)
                {
                    // from all rows to a few, some of them close together
                    int gap = random.nextInt(8) == 0 ? 1 : 1 + random.nextInt(1 << random.nextInt(16));
                    int[] rows = new int[rowCount];
                    int size = 0;
                    for (int row = gap == 1 ? 0 : random.nextInt(rowCount); row < rowCount; row += 1 + random.nextInt(gap))
                        rows[size++] = row;
                    for (int j = 0; j < size; j++)
                        expected.set(rows[j]);
                    byte[] key = SegmentKeys.key("a", SegmentKeys.ELEMENT, new byte[]{ (byte) i });
                    writer.add(key, key.length, 0, rows, 0, size);
                }
                writer.finish();
            }
            try (SegmentReader segment = new SegmentReader(forSearchesOrNot(new SegmentFiles(directory)));
                 SegmentCursor cursor = segment.cursor())
            {
                for (int maxStep : new int[]{ 1, 100, rowCount })
                {
                    try (RowsOfLists rows = rowsOfLists(cursor, listCount, rowCount))
                    {
                        for (int row = expected.nextSetBit(0); row >= 0; )
                        {
                            boolean isNext = random.nextBoolean();
                            row = isNext ? row : expected.nextSetBit(row + random.nextInt(maxStep));
                            int found = isNext ? rows.nextPosting() : rows.advance(row < 0 ? rowCount : row);
                            assertEquals(row < 0 ? PostingList.END_OF_STREAM : row, found);
                            row = row < 0 ? row : expected.nextSetBit(row + 1);
                        }
                        assertEquals(PostingList.END_OF_STREAM, rows.nextPosting());
                    }
                    try (RowsOfLists rows = rowsOfLists(cursor, listCount, rowCount))
                    {
                        for (int row = random.nextInt(maxStep); row < rowCount; row += random.nextInt(maxStep + 1))
                        {
                            assertTrue(rows.knows(row));
                            assertEquals(expected.get(row), rows.contains(row));
                        }
                    }
                    try (RowsOfLists rows = rowsOfLists(cursor, listCount, rowCount))
                    {
                        rows.markAll();
                        for (int i = 0; i < 1000; i++)
                        {
                            int row = random.nextInt(rowCount);
                            assertTrue(rows.knows(row));
                            assertEquals(expected.get(row), rows.contains(row));
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testRowsAgainstManyLists() throws Exception
    {
        String[] documents = new String[30_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\": [" + random.nextInt(500) + ", " + random.nextInt(500) + "], \"b\": " + random.nextInt(100) + '}';
        JsonValue[] values = new JsonValue[60];
        for (int i = 0; i < values.length; i++)
            values[i] = number(7 * i);
        SegmentCondition condition = SegmentCondition.anyOf("a", values);
        try (SegmentReader segment = segment(documents); SegmentCursor cursor = segment.cursor())
        {
            BitSet expected = new BitSet();
            try (SegmentMatches matches = new SegmentMatches(segment, condition, cursor); PostingList rows = matches.rows(true))
            {
                for (int row = rows.nextPosting(); row != PostingList.END_OF_STREAM; row = rows.nextPosting())
                    expected.set(row);
            }
            for (int row = 0; row < documents.length; row++)
            {
                String[] numbers = documents[row].substring(7, documents[row].indexOf(']')).split(", ");
                assertEquals(Arrays.stream(numbers).mapToInt(Integer::parseInt).anyMatch(n -> n % 7 == 0 && n < 7 * values.length), expected.get(row));
            }
            for (int batch : new int[]{ 1, 10, 3000 })
            {
                try (SegmentMatches single = new SegmentMatches(segment, condition, cursor); SegmentMatches many = new SegmentMatches(segment, condition, cursor))
                {
                    for (int i = 0; i < 100; i++)
                    {
                        int[] rows = random.ints(batch, 0, documents.length).sorted().distinct().toArray();
                        int[] wanted = Arrays.stream(rows).filter(expected::get).toArray();
                        for (int row : rows)
                            assertEquals(expected.get(row), single.matches(row));
                        assertArrayEquals(wanted, Arrays.copyOf(rows, many.filter(rows, rows.length, rows.length)));
                    }
                }
            }
        }
    }

    /**
     * The other lists are asked for before they are read if the first ones come from the disk, and not if they are in memory.
     */
    @Test
    public void testManyListsAreAskedFor() throws Throwable
    {
        // a search through the chunk cache has no clock
        assumeFalse(isCached);
        String[] documents = new String[20_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + row % 200 + '}';
        JsonValue[] values = new JsonValue[100];
        for (int i = 0; i < values.length; i++)
            values[i] = number(i);
        Injections.Counter asked = Injections.newCounter("asked_for_rows")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(SegmentReader.class).onMethod("askForRows"))
                                             .build();
        Injections.inject(asked);
        try (SegmentReader segment = segment(documents))
        {
            for (boolean isSlow : new boolean[]{ false, true })
            {
                SegmentReader.slowReadNanos = isSlow ? -1 : Long.MAX_VALUE;
                asked.reset();
                assertRows(segment, SegmentCondition.anyOf("a", values), IntStream.range(0, documents.length).filter(row -> row % 200 < 100).toArray());
                if (isSlow)
                    assertThat(asked.get()).isGreaterThan(90);
                else
                    assertThat(asked.get()).isZero();
            }
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    /**
     * Few rows are left, whose ranks are in many pages. The other pages are asked for before they are read if the first one comes from the disk.
     */
    @Test
    public void testManyRanksAreAskedFor() throws Throwable
    {
        // a search through the chunk cache has no clock
        assumeFalse(isCached);
        String[] documents = new String[60_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"n\":" + row * 7919L % documents.length + (row % 1000 == 0 ? ",\"few\":1}" : "}");
        List<Integer> expected = IntStream.range(0, 60).mapToObj(i -> i * 1000).sorted(Comparator.comparing(row -> row * 7919L % documents.length)).collect(Collectors.toList());
        Injections.Counter asked = Injections.newCounter("asked_for_ranks")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(SegmentReader.class).onMethod("askForRanks"))
                                             .build();
        Injections.inject(asked);
        try (SegmentReader segment = segment(documents))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            for (boolean isSlow : new boolean[]{ false, true })
            {
                SegmentReader.slowReadNanos = isSlow ? -1 : Long.MAX_VALUE;
                asked.reset();
                SortedSearch search = new SortedSearch(inputs, "n", false, List.of(SegmentCondition.exists("few")), null, 100, SortedSearch.Way.COLUMN);
                assertEquals(expected, search.search().stream().map(hit -> hit.row).collect(Collectors.toList()));
                if (isSlow)
                    assertThat(asked.get()).isPositive();
                else
                    assertThat(asked.get()).isZero();
            }
            // all rows with the path have one value, so there are no ranks
            asked.reset();
            assertEquals(60, new SortedSearch(inputs, "few", false, List.of(SegmentCondition.exists("few")), null, 100, SortedSearch.Way.COLUMN).search().size());
            assertThat(asked.get()).isZero();
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    @Test
    public void testMissingOptionWithinOneValue() throws Exception
    {
        String[] documents = new String[10000];
        Arrays.fill(documents, "{\"price\":1}");
        try (SegmentReader segment = segment(documents))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            for (String path : List.of("price", "absent"))
            {
                long[] steps = new long[2];
                for (int i = 0; i < 2; i++)
                {
                    int j = i;
                    SearchLimit work = count -> steps[j] += count;
                    String sort = "\"" + path + "\": {\"missing\": \"_last\"}";
                    SortedFields fields = i == 0 ? null : new SortedFields(JsonTableModel.byFields(sort), (input, row) -> null, work);
                    List<SortedSearch.Hit> page = new SortedSearch(inputs, path, false, List.of(), null, 10, work).search(fields);
                    if (fields != null)
                        fields.finish();
                    assertThat(rowsOf(page)).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
                }
                assertThat(steps[1]).isLessThanOrEqualTo(steps[0] + SearchSteps.LOOKUP);
            }
        }
    }

    @Test
    public void testAlternatingContainersInSecondPath() throws Exception
    {
        String[] documents = new String[10_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = row % 2 == 0 ? "{\"g\":1,\"p\":{}}" : "{\"g\":1,\"p\":[]}";
        try (SegmentReader segment = segment(documents))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            long[] steps = { 0 };
            SearchLimit work = count -> steps[0] += count;
            SortOrder sort = JsonTableModel.byFields("\"g\":1,\"p\":{\"missing\":\"_last\"}");
            SortedFields fields = new SortedFields(sort, (input, row) -> null, work);
            List<SortedSearch.Hit> page = new SortedSearch(inputs, "g", false, List.of(), null, 10, work).search(fields);
            fields.finish();
            assertThat(rowsOf(page)).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
            assertThat(steps[0]).isLessThan((long) documents.length * SearchSteps.ROW_TESTED);
        }
    }

    @Test
    public void testSingleRowsWithContainersBetweenScalars() throws Exception
    {
        try (SegmentReader segment = segment("{\"p\":\"a\"}", "{\"p\":{}}", "{\"p\":[]}", "{\"p\":true}"))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(4), 0));
            for (String direction : List.of("asc", "desc"))
            {
                SortOrder sort = JsonTableModel.byFields("\"p\":{\"order\":\"" + direction + "\",\"missing\":\"_last\"}");
                boolean descending = direction.equals("desc");
                SortedFields fields = new SortedFields(sort, (input, row) -> null, steps -> {});
                List<SortedSearch.Hit> page = new SortedSearch(inputs, "p", descending, List.of(), null, 5).search(fields);
                assertThat(rowsOf(page)).containsExactly(descending ? 3 : 0, descending ? 0 : 3, 1, 2);
                SortedSearch.Hit first = page.get(0);
                SortedSearch.Start start = SortedSearch.Start.afterFields(first.value, sort.split(first.sortKey), first.row, ByteBufferUtil.bytes(first.row), null);
                page = new SortedSearch(inputs, "p", descending, List.of(), start, 5).search(fields);
                fields.finish();
                assertThat(rowsOf(page)).containsExactly(descending ? 0 : 3, 1, 2);
            }
        }
    }

    @Test
    public void testSecondPathWithinALargeTie() throws Exception
    {
        String[] first = { "", "null", "1", "{}", "[1, null]" };
        String[] other = { "", "null", "1.0", "{\"x\": 1}", "[]" };
        String[] documents = new String[30_000];
        for (int row = 0; row < documents.length; row++)
        {
            String group = (row % 2 == 0 ? first : other)[row % first.length];
            documents[row] = "{\"n\":" + row + (group.isEmpty() ? "" : ",\"group\":" + group) + '}';
        }
        try (SegmentReader segment = segment(documents))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            for (int i = 0; i < first.length; i++)
            {
                for (int direction : new int[]{ 1, -1 })
                {
                    SortOrder sort = JsonTableModel.byFields("\"group\": 1, \"n\": " + direction);
                    byte[] value = first[i].isEmpty() ? null : SegmentKeys.typedValue(value(first[i]));
                    byte[] place = value == null ? Encodings.sortKey(null, SegmentKeys.MAX_STRING_BYTES) : value;
                    int boundary = 10000 + i;
                    SortedSearch.Start start = SortedSearch.Start.afterFields(value, new byte[][]{ place, SegmentKeys.typedValue(number(boundary)) },
                                                                             boundary, ByteBufferUtil.bytes(boundary), null);
                    long[] steps = { 0 };
                    SearchLimit work = count -> steps[0] += count;
                    SortedFields fields = new SortedFields(sort, (input, row) -> null, work);
                    SortedSearch search = new SortedSearch(inputs, "group", false, List.of(), start, 10, work);
                    List<SortedSearch.Hit> page = search.search(fields);
                    fields.finish();
                    assertEquals(10, page.size());
                    for (int j = 0; j < page.size(); j++)
                        assertEquals(boundary + direction * (j + 1) * first.length, page.get(j).row);
                    assertThat(steps[0]).isLessThan((long) documents.length / first.length * SearchSteps.ENTRY_OF_SEVERAL);
                }
            }
        }
    }

    @Test
    public void testSecondPathWithFewValuesInAnotherSegment() throws Exception
    {
        String[] documents = new String[10_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"status\":1,\"created\":" + row + '}';
        // as of an SSTable that has only deletions
        try (SegmentReader empty = segment();
             SegmentReader large = segment(documents);
             SegmentReader few = segment("{\"status\":1}", "{\"status\":1,\"created\":10000}");
             SegmentReader absent = segment("{\"status\":1}"))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(empty, rows(0), 0),
                                                      new SortedSearch.Input(large, rows(documents.length), 0),
                                                      new SortedSearch.Input(few, rows(2), 0),
                                                      new SortedSearch.Input(absent, rows(1), 0));
            SortOrder sort = JsonTableModel.byFields("\"status\": 1, \"created\": -1");
            for (int skip : new int[]{ 0, 90 })
            {
                byte[] status = SegmentKeys.typedValue(number(1));
                int boundary = documents.length - skip + 1;
                SortedSearch.Start start = skip == 0 ? null : SortedSearch.Start.afterFields(status, new byte[][]{ status, SegmentKeys.typedValue(number(boundary)) },
                                                                                             boundary, ByteBufferUtil.bytes(boundary), null);
                long[] steps = { 0 };
                SearchLimit work = count -> steps[0] += count;
                SortedFields fields = new SortedFields(sort, (input, row) -> null, work);
                List<SortedSearch.Hit> page = new SortedSearch(inputs, "status", false, List.of(), start, 10, work).search(fields);
                fields.finish();
                assertEquals(10, page.size());
                for (int i = 0; i < page.size(); i++)
                {
                    boolean newest = skip + i == 0;
                    assertEquals(newest ? 2 : 1, page.get(i).input);
                    assertEquals(newest ? 1 : documents.length - skip - i, page.get(i).row);
                }
                assertThat(steps[0]).isLessThan((long) documents.length * SearchSteps.ENTRY_OF_SEVERAL);
            }
        }
    }

    @Test
    public void testCutSecondPathAmongMissingValues() throws Exception
    {
        String prefix = "a".repeat(150);
        String[] documents = new String[10_000];
        for (int row = 0; row < documents.length; row++)
        {
            String name = row < 3 ? prefix + (row == 2 ? "a" : "b") : "z" + row;
            String status = row % 4 == 0 ? "[]" : row % 4 == 1 ? "{}" : row % 4 == 2 ? "null" : null;
            documents[row] = "{\"name\":\"" + name + "\",\"n\":" + row + (status == null ? "}" : ",\"status\":" + status + '}');
        }
        try (SegmentReader other = segment("{\"status\":1}");
             SegmentReader segment = segment(documents))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(other, rows(1), 0),
                                                      new SortedSearch.Input(segment, rows(documents.length), 0));
            for (String missing : List.of("_first", "_last"))
            {
                SortOrder sort = JsonTableModel.byFields("\"status\":{\"missing\":\"" + missing + "\"},\"name\":1,\"n\":-1");
                byte[] status = sort.fields().get(0).value(Encodings.sortKey(null, SegmentKeys.MAX_STRING_BYTES));
                byte[] first = Encodings.sortKey(value("\"" + prefix + "a\""), 256);
                byte[] next = Encodings.sortKey(value("\"" + prefix + "b\""), 256);
                SortedSearch.Start start = SortedSearch.Start.afterFields(null, new byte[][]{ status, first, SegmentKeys.typedValue(number(2)) },
                                                                         2, ByteBufferUtil.bytes(2), null);
                long[] steps = { 0 };
                SearchLimit work = count -> steps[0] += count;
                SortedFields fields = new SortedFields(sort, (input, row) -> {
                    assertEquals(1, input);
                    return sort.join(new byte[][]{ status, row == 2 ? first : next, SegmentKeys.typedValue(number(row)) });
                }, work);
                List<SortedSearch.Hit> page = new SortedSearch(inputs, "status", false, List.of(), start, 2, work).search(fields);
                fields.finish();
                assertThat(rowsOf(page)).containsExactly(1, 0);
                assertThat(page).allMatch(hit -> hit.input == 1);
                assertThat(steps[0]).isLessThan((long) documents.length * SearchSteps.ENTRY_OF_SEVERAL);
            }
        }
    }

    @Test
    public void testSecondPathWithTheRestOfTheTieAtTheEnd() throws Exception
    {
        String[] documents = new String[10_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"status\":" + (row == 0 || row >= 5000 ? 0 : 1) + ",\"created\":" + row + '}';
        try (SegmentReader segment = segment(documents))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            SortedFields fields = new SortedFields(JsonTableModel.byFields("\"status\":1,\"created\":1"), (input, row) -> null, steps -> {});
            List<SortedSearch.Hit> page = new SortedSearch(inputs, "status", false, List.of(), null, 3).search(fields);
            fields.finish();
            assertThat(rowsOf(page)).containsExactly(0, 5000, 5001);
        }
    }

    @Test
    public void testColdRanksOfTiedRows() throws Exception
    {
        assumeTrue(isCached);
        String[] documents = new String[60_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"n\":" + row + ",\"same\":1" + (row % 1000 == 0 || row == documents.length - 1 ? ",\"few\":1}" : "}");
        SegmentFiles files = new SegmentFiles(write(documents));
        File ranks = files.file(SegmentFiles.Component.RANKS).toCanonical();
        // Run the reads on the calling thread so that a slow prefetch can't count as a miss.
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false);
             Prefetches request = PrefetchesTest.limitedTo(32L * PageAware.PAGE_SIZE);
             SegmentReader segment = new SegmentReader(files.forSearches()).forSearch(request))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            List<SegmentCondition> conditions = List.of(SegmentCondition.exists("few"));
            long[] cold = new long[3];
            for (int i = 0; i < cold.length; i++)
            {
                String path = i == 0 ? "n" : "same";
                SortedSearch.Way way = i == 2 ? SortedSearch.Way.WALK : SortedSearch.Way.COLUMN;
                SortedFields fields = i == 0 ? null : new SortedFields(JsonTableModel.byFields("\"same\": 1, \"n\": 1"), (input, row) -> null, steps -> {});
                // Only rank pages are cold. A read of a page already asked for doesn't count as a miss.
                new SortedSearch(inputs, path, false, conditions, null, 10, way).search(fields);
                ChunkCache.instance.invalidateFileNow(ranks);
                long misses = ChunkCache.instance.metrics.misses();
                List<SortedSearch.Hit> hits = new SortedSearch(inputs, path, false, conditions, null, 10, way).search(fields);
                assertThat(hits).extracting(hit -> hit.row).containsExactly(0, 1000, 2000, 3000, 4000, 5000, 6000, 7000, 8000, 9000);
                assertThat(ChunkCache.instance.sizeOfFile(ranks)).isGreaterThan(10);
                cold[i] = ChunkCache.instance.metrics.misses() - misses;
            }
            assertThat(cold[0]).as("one column").isLessThanOrEqualTo(1);
            assertThat(cold[1]).as("two columns").isLessThanOrEqualTo(cold[0]);
            assertThat(cold[2]).as("walk over a tie").isLessThanOrEqualTo(cold[0]);
        }
    }

    /**
     * The first value of the range is rare, so its list has more bytes for each row than the others.
     */
    @Test
    public void testColdListsOfARange() throws Exception
    {
        assumeTrue(isCached);
        int[] numbers = random.ints(100_000, 0, 100).map(value -> value == 20 && random.nextInt(10) > 0 ? 21 : value).toArray();
        SegmentFiles files = new SegmentFiles(write(Arrays.stream(numbers).mapToObj(value -> "{\"n\":" + value + '}').toArray(String[]::new)));
        File lists = files.file(SegmentFiles.Component.ROWS).toCanonical();
        int[] chunks = new int[2];
        long[] misses = new long[2];
        for (int i = 0; i < 2; i++)
        {
            // Nothing can be asked for first. Then run the reads on the calling thread so that a slow prefetch can't count as a miss.
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false);
                 Prefetches request = PrefetchesTest.limitedTo(i * 64L * PageAware.PAGE_SIZE);
                 SegmentReader segment = new SegmentReader(files.forSearches()).forSearch(request);
                 SegmentCursor cursor = segment.cursor();
                 SegmentMatches range = new SegmentMatches(segment, SegmentCondition.range("n", number(20), true, number(60), false), cursor))
            {
                ChunkCache.instance.invalidateFileNow(lists);
                long before = ChunkCache.instance.metrics.misses();
                try (PostingList rows = range.rows(true))
                {
                    for (int row = 0; row < numbers.length; row++)
                    {
                        if (numbers[row] >= 20 && numbers[row] < 60)
                            assertEquals(row, rows.nextPosting());
                    }
                    assertEquals(PostingList.END_OF_STREAM, rows.nextPosting());
                }
                misses[i] = ChunkCache.instance.metrics.misses() - before;
                chunks[i] = ChunkCache.instance.sizeOfFile(lists);
            }
        }
        assertThat(chunks[0]).isGreaterThan(5);
        // no more than the lists take
        assertThat(chunks[1]).isLessThanOrEqualTo(chunks[0]);
        // the first list, and a page for the checksums
        assertThat(misses[1]).isLessThanOrEqualTo(3);
    }

    @Test
    public void testReadAheadOfRanksBesideRows() throws Exception
    {
        assumeTrue(isCached);
        String[] documents = new String[200_000];
        Arrays.setAll(documents, row -> row % 2 == 0 ? "{\"n\":" + row + '}' : "{}");
        SegmentFiles files = new SegmentFiles(write(documents));
        File lists = files.file(SegmentFiles.Component.ROWS).toCanonical();
        // About three pages between tests. A block can straddle two pages.
        int[] tested = IntStream.range(0, 16).map(i -> i * 10_000).toArray();
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false);
             Prefetches request = PrefetchesTest.limitedTo(6L * PageAware.PAGE_SIZE);
             SegmentReader segment = new SegmentReader(files.forSearches()).forSearch(request);
             SegmentReader.RankColumn column = segment.column(SegmentKeys.prefix("n", SegmentKeys.VALUE)))
        {
            // Keep the checksum page in memory so that only misses on the list count.
            segment.askForRows(0, PageAware.PAGE_SIZE);
            segment.startAsked();
            for (boolean askFirst : new boolean[]{ false, true })
            {
                ChunkCache.instance.invalidateFileNow(lists);
                long misses = ChunkCache.instance.metrics.misses();
                int asked = 0;
                if (askFirst)
                {
                    asked = column.askForRanks(tested, 0, tested.length);
                    assertThat(asked).isBetween(2, 6);
                    segment.startAsked();
                }
                int[] ranks = column.ranks(tested, tested.length, asked);
                for (int i = 0; i < tested.length; i++)
                    assertEquals(tested[i] / 2 + 1, ranks[i]);
                assertThat(ChunkCache.instance.metrics.misses()).isEqualTo(misses);
                assertThat(ChunkCache.instance.sizeOfFile(lists)).isBetween(tested.length, 2 * tested.length);
            }

            // A walk through the first two pages also asks for those that follow.
            ChunkCache.instance.invalidateFileNow(lists);
            for (int row = 0; row < 6000; row += 2)
                assertEquals(row, column.nextRow(row));
            assertThat(ChunkCache.instance.sizeOfFile(lists)).isGreaterThan(2);
        }
    }

    /**
     * Ranks are read from the pages that are in memory, none, some or all, and only the other pages are asked for.
     */
    @Test
    public void testRanksOfPagesInMemory() throws Throwable
    {
        assumeTrue(isCached);
        String[] documents = new String[60_000];
        Arrays.setAll(documents, row -> "{\"n\":" + row * 7919L % documents.length + '}');
        SegmentFiles files = new SegmentFiles(write(documents));
        File ranksFile = files.file(SegmentFiles.Component.RANKS).toCanonical();
        int[] tested = IntStream.range(0, documents.length).filter(row -> row % 300 < 2).toArray();
        Injections.Counter asked = Injections.newCounter("asked_for_pages_of_ranks")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(SegmentReader.class).onMethod("askForRanks"))
                                             .build();
        Injections.inject(asked);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false);
             Prefetches request = new Prefetches();
             SegmentReader segment = new SegmentReader(files.forSearches()).forSearch(request))
        {
            // what one round has asked for can still be loaded during the next one
            for (int rowsInMemory : new int[]{ documents.length, 25_000, 0 })
            {
                ChunkCache.instance.invalidateFileNow(ranksFile);
                try (SegmentReader.RankColumn column = segment.column(SegmentKeys.prefix("n", SegmentKeys.VALUE)))
                {
                    for (int row = 0; row < rowsInMemory; row++)
                        column.rank(row);
                    asked.reset();
                    int count = column.readOrAskForRanks(tested, tested.length);
                    assertThat(asked.get() > 0).as("%d rows in memory", rowsInMemory).isEqualTo(rowsInMemory < documents.length);
                    segment.startAsked();
                    int[] ranks = column.ranks(tested, tested.length, count);
                    for (int i = 0; i < tested.length; i++)
                        assertEquals(tested[i] * 7919L % documents.length + 1, ranks[i]);
                }
            }
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    private static RowsOfLists rowsOfLists(SegmentCursor cursor, int listCount, int rowCount) throws IOException
    {
        List<PostingList> lists = new ArrayList<>();
        for (int i = 0; i < listCount; i++)
        {
            byte[] key = SegmentKeys.key("a", SegmentKeys.ELEMENT, new byte[]{ (byte) i });
            assertTrue(cursor.find(key, key.length));
            try (KeyRows rows = new KeyRows(cursor, rowCount))
            {
                lists.add(rows.postings());
            }
        }
        return new RowsOfLists(lists, rowCount, null, bytes -> true);
    }

    @Test
    public void testListsOfRowsWithNumbers() throws Exception
    {
        for (int round = 0; round < 100; round++)
        {
            int bits = random.nextInt(32);
            int gap = 1 << random.nextInt(8);
            int[] rows = new int[1 + random.nextInt(round % 10 == 0 ? 500_000 : 20_000)];
            int[] numbers = new int[rows.length];
            for (int i = 0, row = random.nextInt(gap); i < rows.length; i++, row += 1 + random.nextInt(gap))
            {
                rows[i] = row;
                numbers[i] = random.nextInt() & (1 << bits) - 1;
            }
            int rowCount = rows[rows.length - 1] + 1;
            // a segment for the list to belong to
            SegmentFiles others = new SegmentFiles(directory());
            try (SegmentWriter writer = writer(compression, others, rowCount, 4096))
            {
                writer.finish();
            }
            SegmentFiles files = new SegmentFiles(directory());
            long start;
            int bytes;
            int[] marks;
            try (RowListWriter writer = new RowListWriter(files.create(SegmentFiles.Component.ROWS)))
            {
                writer.setNumberBits(bits);
                for (int i = 0; i < rows.length; i++)
                    writer.add(rows[i], numbers[i]);
                start = writer.finishList();
                bytes = (int) (writer.position() - start);
                marks = writer.marks(bytes);
                writer.finish();
            }
            finishWithout(SegmentFiles.Component.ROWS, others, files);
            try (SegmentReader segment = new SegmentReader(forSearchesOrNot(files));
                 RowList list = segment.rowList().open(start, bytes, rows.length, bits, marks);
                 RowList all = list.copy())
            {
                int[] read = new int[rows.length];
                assertEquals(rows.length, all.next(read, 0, rows.length));
                assertArrayEquals(rows, read);
                for (int i = 0; i < 1000; i++)
                {
                    int target = i < 500 ? random.nextInt(rowCount) : Math.min(rowCount - 1, i);
                    int place = Arrays.binarySearch(rows, target);
                    assertEquals(rows[place < 0 ? -place - 1 : place], list.seek(target));
                    if (place >= 0)
                        assertEquals(numbers[place], list.number());
                }
                assertEquals(PostingList.END_OF_STREAM, list.seek(rowCount));
            }
        }
    }

    /**
     * Finishes a segment that has one file already and gets the others from a second one.
     */
    private static void finishWithout(SegmentFiles.Component written, SegmentFiles others, SegmentFiles files) throws IOException
    {
        SegmentHead head;
        try (FileHandle meta = others.open(SegmentFiles.Component.META))
        {
            head = SegmentHead.read(meta);
        }
        for (SegmentFiles.Component component : List.of(SegmentFiles.Component.KEYS, SegmentFiles.Component.ROWS, SegmentFiles.Component.RANKS))
        {
            if (component == written)
                continue;
            byte[] bytes = Files.readAllBytes(others.file(component).toPath());
            try (IndexOutput output = files.create(component))
            {
                output.writeBytes(bytes, 0, bytes.length);
            }
        }
        SegmentHead.Entry blocks = head.entry(MetaWriter.BLOCKS);
        byte[] meta = Files.readAllBytes(others.file(SegmentFiles.Component.META).toPath());
        Files.write(files.metaWriter().create(MetaWriter.BLOCKS).toPath(), Arrays.copyOfRange(meta, (int) blocks.place, (int) (blocks.place + blocks.length)));
        files.metaWriter().finish(head);
    }

    @Test
    public void testUnknownVersion() throws Exception
    {
        SegmentFiles files = new SegmentFiles(write("{\"a\":1}"));
        for (int version : new int[]{ 0, 100 })
        {
            SegmentHeads.setVersion(files.file(SegmentFiles.Component.META).toPath(), version);
            assertThatThrownBy(() -> new SegmentReader(files.forSearches())).as("version %d", version)
                                                                    .isInstanceOf(CorruptSSTableException.class)
                                                                    .hasStackTraceContaining("Unknown version " + version);
        }
    }

    /**
     * The names of the paths can need more than the page that is read first.
     */
    @Test
    public void testLongHead() throws Exception
    {
        Set<String> paths = new TreeSet<>();
        for (int i = 0; i < 300; i++)
            paths.add("a_path_with_a_long_name_" + i);
        File directory = directory();
        SegmentFiles files = new SegmentFiles(name -> new File(directory, name), "doc", paths);
        byte[] key = SegmentKeys.key("a", SegmentKeys.ELEMENT, new byte[]{ 1 });
        try (SegmentWriter writer = writer(compression, files, 100, 4096))
        {
            writer.add(key, key.length, 0, new int[]{ 1, 2, 3 }, 0, 3);
            writer.finish();
        }
        assertThat(SegmentHeads.length(Files.readAllBytes(files.file(SegmentFiles.Component.META).toPath()))).isGreaterThan(8192);
        try (SegmentReader segment = new SegmentReader(files.forSearches()); SegmentCursor cursor = segment.cursor())
        {
            segment.compareChecksums();
            assertTrue(cursor.find(key, key.length));
        }
    }

    /**
     * A segment is complete when all of its files are, so that one that a crash cut off isn't taken for one.
     */
    @Test
    public void testCompleteWhenAllFilesAre() throws Exception
    {
        SegmentFiles files = new SegmentFiles(directory());
        byte[] key = SegmentKeys.key("a", SegmentKeys.ELEMENT, new byte[]{ 1 });
        try (SegmentWriter writer = writer(compression, files, 100, 4096))
        {
            writer.add(key, key.length, 0, new int[]{ 1, 2, 3 }, 0, 3);
            assertFalse(files.isComplete());
            writer.finish();
            assertTrue(files.isComplete());
        }
        try (SegmentReader segment = open(files))
        {
            segment.compareChecksums();
        }
        // nothing but these files
        files.delete();
        assertEquals(0, files.file(SegmentFiles.Component.META).parent().tryList().length);
    }

    /**
     * The head is compared when the segment is opened, and the parts behind it with all of the file.
     */
    @Test
    public void testDamagedMeta() throws Exception
    {
        SegmentFiles files = new SegmentFiles(write("{\"a\":1}", "{\"a\":2}", null));
        Path meta = files.file(SegmentFiles.Component.META).toPath();
        byte[] bytes = Files.readAllBytes(meta);
        int bitsOfHead = SegmentHeads.length(bytes) * Byte.SIZE;
        for (int bit = 0; bit < bytes.length * Byte.SIZE; bit += bit < bitsOfHead ? 1 : 97)
        {
            byte[] damaged = bytes.clone();
            damaged[bit / Byte.SIZE] ^= 1 << bit % Byte.SIZE;
            Files.write(meta, damaged);
            boolean isInHead = bit < bitsOfHead;
            assertThatThrownBy(() -> {
                try (SegmentReader segment = new SegmentReader(files.forSearches()))
                {
                    assertFalse(isInHead);
                    segment.compareChecksums();
                }
            }).as("bit %d", bit).isInstanceOf(CorruptSSTableException.class);
        }
    }

    @Test
    public void testCutFiles() throws Exception
    {
        String[] documents = new String[3000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + row + ",\"b\":" + row % 5 + (row % 3 == 0 ? ",\"c\":" + row + '}' : "}");
        SegmentFiles files = new SegmentFiles(write(documents));
        for (SegmentFiles.Component component : SegmentFiles.Component.values())
        {
            // which these documents and readers don't have
            if (component == SegmentFiles.Component.ROW_KEYS || component.isOfText)
                continue;
            Path file = files.file(component).toPath();
            byte[] bytes = Files.readAllBytes(file);
            Files.write(file, Arrays.copyOf(bytes, bytes.length - 1 - random.nextInt(bytes.length - 1)));
            assertThatThrownBy(() -> new SegmentReader(files.forSearches())).as(component.name).isInstanceOf(CorruptSSTableException.class);
            Files.write(file, bytes);
        }

        // the last block of the keys is gone, but the footer is there
        Path keys = files.file(SegmentFiles.Component.KEYS).toPath();
        byte[] bytes = Files.readAllBytes(keys);
        int footer = CodecUtil.footerLength();
        int end = bytes.length - footer - 4096;
        byte[] cut = Arrays.copyOf(bytes, end + footer);
        System.arraycopy(bytes, bytes.length - footer, cut, end, footer);
        Files.write(keys, cut);
        assertThatThrownBy(() -> new SegmentReader(files.forSearches())).isInstanceOf(CorruptSSTableException.class);
    }

    /**
     * A search in damaged files finds the same as before or fails with the name of the file.
     */
    @Test(timeout = 120_000)
    public void testSearchesInDamagedFiles() throws Exception
    {
        String[] documents = new String[2000];
        for (int row = 0; row < documents.length; row++)
        {
            String few = row % 5 == 0 ? ",\"c\":" + random.nextInt(300) : "";
            documents[row] = "{\"a\":" + random.nextInt(1000) + ",\"b\":\"" + "x".repeat(random.nextInt(60)) + row % 100 + '"' + few + '}';
        }
        SegmentFiles files = new SegmentFiles(write(128, documents));
        List<Object> expected = search(files);
        // of the last one what comes after the head
        for (SegmentFiles.Component component : List.of(SegmentFiles.Component.META, SegmentFiles.Component.KEYS, SegmentFiles.Component.ROWS, SegmentFiles.Component.RANKS))
        {
            Path file = files.file(component).toPath();
            byte[] bytes = Files.readAllBytes(file);
            int from = component == SegmentFiles.Component.META ? (int) part(files, MetaWriter.CHECKSUMS).place : 0;
            int failed = 0;
            for (int i = 0; i < 150; i++)
            {
                byte[] damaged = bytes.clone();
                damaged[from + random.nextInt(bytes.length - from)] ^= 1 << random.nextInt(Byte.SIZE);
                Files.write(file, damaged);
                try
                {
                    assertEquals(component.name, expected, search(files));
                }
                catch (CorruptSSTableException e)
                {
                    assertThat(e.getMessage()).contains(files.file(component).name());
                    failed++;
                }
            }
            assertThat(failed).as(component.name).isPositive();
            Files.write(file, bytes);
        }
        assertEquals(expected, search(files));
    }

    /**
     * Which files are mapped and which go through the chunk cache can differ within a segment.
     */
    @Test
    public void testFilesReadInDifferentWays() throws Exception
    {
        String[] documents = new String[5000];
        for (int row = 0; row < documents.length; row++)
        {
            String few = row % 5 == 0 ? ",\"c\":" + random.nextInt(300) : "";
            documents[row] = "{\"a\":" + random.nextInt(1000) + ",\"b\":\"" + "x".repeat(random.nextInt(60)) + row % 100 + '"' + few + '}';
        }
        File directory = write(128, documents);
        List<Object> expected = search(new SegmentFiles(directory));
        ChunksInUse.assertNone();
        for (SegmentFiles.Component other : List.of(SegmentFiles.Component.KEYS, SegmentFiles.Component.ROWS, SegmentFiles.Component.RANKS, SegmentFiles.Component.META))
        {
            int[] steps = new int[1];
            try (SegmentReader segment = openWith(directory, other))
            {
                assertEquals(other.name, expected, search(segment, more -> steps[0] += more));
                ChunksInUse.assertNone();
            }
            for (int i = 0; i < 20; i++)
            {
                int[] left = { random.nextInt(steps[0]) };
                try (SegmentReader segment = openWith(directory, other))
                {
                    assertThatThrownBy(() -> search(segment, more -> {
                        if ((left[0] -= more) < 0)
                            throw new IllegalStateException("stopped");
                    })).hasMessage("stopped");
                }
            }
            prefetches.forEach(Prefetches::close);
            ChunksInUse.assertNone();
        }
    }

    /**
     * @param other the file that is mapped if those beside it are read through the chunk cache, or the other way round
     */
    private SegmentReader openWith(File directory, SegmentFiles.Component other) throws IOException
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, true))
        {
            // each file is named right before the switch is read for it
            SegmentFiles files = new SegmentFiles(name -> {
                CassandraRelevantProperties.JSON_INDEX_MAPPED.setBoolean(name.equals(other.name + ".db") == isCached);
                return new File(directory, name);
            }, "", Collections.emptySet());
            SegmentReader segment = new SegmentReader(files.forSearches());
            if (!segment.isInChunks())
                return segment.forSearch(null);
            Prefetches ofSearch = new Prefetches();
            prefetches.add(ofSearch);
            return segment.forSearch(ofSearch);
        }
    }

    /**
     * The patterns leave out most blocks, and a damaged trie of the blocks never makes them leave out one with a match.
     */
    @Test(timeout = 120_000)
    public void testPatternsWithDamagedBlocks() throws Exception
    {
        String[] documents = new String[3000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = String.format("{\"s\":\"%04d-%d\"}", row * 7919 % 10_000, row);
        SegmentFiles files = new SegmentFiles(write(128, documents));
        List<StringPattern> patterns = List.of(StringPattern.like("_71%", null), StringPattern.like("__34-%", null), StringPattern.like("3_0%", null), StringPattern.fuzzy("7919-1", 1, 0));
        List<List<Integer>> expected = new ArrayList<>();
        for (StringPattern pattern : patterns)
            expected.add(rowsWith(files, pattern));
        assertThat(expected).noneMatch(List::isEmpty);

        Path file = files.file(SegmentFiles.Component.META).toPath();
        byte[] bytes = Files.readAllBytes(file);
        SegmentHead.Entry blocks = part(files, MetaWriter.BLOCKS);
        for (int at = (int) blocks.place; at < blocks.place + blocks.length; at += 1 + random.nextInt(20))
        {
            byte[] damaged = bytes.clone();
            damaged[at] ^= 1 << random.nextInt(Byte.SIZE);
            Files.write(file, damaged);
            for (int i = 0; i < patterns.size(); i++)
            {
                try
                {
                    assertEquals("byte " + at, expected.get(i), rowsWith(files, patterns.get(i)));
                }
                catch (CorruptSSTableException e)
                {
                    // what a search should say
                }
            }
        }
    }

    /**
     * A wait for a chunk can end without it, which is no reason to write the segment again.
     */
    @Test
    public void testChunksThatAreNotLoaded() throws Throwable
    {
        assumeTrue(isCached);
        String[] documents = new String[20_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = String.format("{\"s\":\"%05d-%d\"}", row * 7919 % 20_000, row);
        SegmentFiles files = new SegmentFiles(write(128, documents));
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false);
             SegmentReader segment = new SegmentReader(files.forSearches()))
        {
            byte[] first = keyOf("s", "\"\"");
            assertNoChunk(segment, () -> segment.blockOf(first, first.length));
            assertNoChunk(segment, () -> rowsWith(segment, StringPattern.like("_711%", null)));
            // the start is found, and not all blocks after it
            segment.blockOf(first, first.length);
            assertNoChunk(segment, () -> rowsWith(segment, StringPattern.like("_711%", null)));
            assertThat(rowsWith(segment, StringPattern.like("_711%", null))).hasSize(20);
        }
    }

    /**
     * The look-ups need several pages of the index of the blocks, and none stays in the cache until the next one is there.
     */
    @Test(timeout = 60_000)
    public void testKeysAreAskedForInACacheThatKeepsNothing() throws Exception
    {
        assumeTrue(isCached);
        String[] documents = new String[20_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"n\":" + row + '}';
        List<SegmentCondition> conditions = new ArrayList<>();
        for (int value = 0; value < documents.length; value += 1000)
            conditions.add(SegmentCondition.anyOf("n", number(value)));
        // loads nothing by itself
        Prefetches closed = new Prefetches();
        closed.close();
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false);
             SegmentReader first = new SegmentReader(new SegmentFiles(write(128, documents)).forSearches()).forSearch(closed);
             SegmentReader second = new SegmentReader(new SegmentFiles(write(128, documents)).forSearches()).forSearch(closed))
        {
            KeyLookups.askForConditions(List.of(first, second), conditions, steps -> ChunkCache.instance.clear());
            assertRows(second, conditions.get(7), 7000);
            assertThatThrownBy(() -> KeyLookups.askForConditions(List.of(first, second), conditions, steps -> { throw new AbortedOperationException(); }))
                .isInstanceOf(AbortedOperationException.class);
        }
    }

    private static void assertNoChunk(SegmentReader segment, ThrowableAssert.ThrowingCallable read) throws Throwable
    {
        Injections.inject(Injections.newCustom("no_chunk")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(ChunkCache.class).onMethod("load"))
                                    .add(ActionBuilder.newActionBuilder().actions().doThrow(RuntimeException.class, Expression.quote("No chunk")))
                                    .build());
        try
        {
            assertThatThrownBy(read).isNotInstanceOf(CorruptSSTableException.class).hasMessage("No chunk");
        }
        finally
        {
            Injections.deleteAll();
        }
        assertNull(segment.damage());
    }

    private static SegmentHead.Entry part(SegmentFiles files, String name) throws IOException
    {
        try (SegmentReader segment = new SegmentReader(files))
        {
            return segment.head().entry(name);
        }
    }

    private List<Integer> rowsWith(SegmentFiles files, StringPattern pattern) throws IOException
    {
        try (SegmentReader segment = open(files))
        {
            return rowsWith(segment, pattern);
        }
    }

    private static List<Integer> rowsWith(SegmentReader segment, StringPattern pattern) throws IOException
    {
        List<Integer> all = new ArrayList<>();
        int[] found = new int[100];
        try (RowSearch search = RowSearch.open(segment, rows(segment.rowCount()), List.of(SegmentCondition.matching("s", pattern, false, PatternSearchTest.NO_LIMIT)), new int[]{ 0, segment.rowCount() }, true, steps -> {}))
        {
            for (int count = search.next(found); count > 0; count = search.next(found))
            {
                for (int i = 0; i < count; i++)
                    all.add(found[i]);
            }
        }
        return all;
    }

    private static final AtomicBoolean changedRow = new AtomicBoolean();

    public static void changeRow(ByteBuffer bytes, int offset)
    {
        if (changedRow.compareAndSet(false, true))
            bytes.put(offset, (byte) (bytes.get(offset) ^ 1));
    }

    @Test
    public void testMergeAfterOneDamagedRead() throws Throwable
    {
        assumeTrue(compression == null && !isCached);
        File original = write("{\"a\":1}", "{\"b\":2}");
        SegmentFiles files = new SegmentFiles(original);
        File keys = files.file(SegmentFiles.Component.KEYS);
        // The first different byte when the two rows trade places is an inline row number.
        File other = new SegmentFiles(write("{\"b\":2}", "{\"a\":1}")).file(SegmentFiles.Component.KEYS);
        int offset = Arrays.mismatch(Files.readAllBytes(keys.toPath()), Files.readAllBytes(other.toPath()));
        File output = directory();
        Injections.inject(Injections.newCustom("change_row")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(ChannelProxy.class).onMethod("read").atExit())
                                    .add(ActionBuilder.newActionBuilder().conditions().when("$0.filePath().equals(" + Expression.quote(keys.path()) + ")")
                                                      .actions().doAction(SegmentTest.class.getName() + ".changeRow($1, " + offset + ")"))
                                    .build());
        try
        {
            rewrite(files, new SegmentFiles(output));
            assertTrue(changedRow.get());
            assertSameFiles(original, output);
        }
        finally
        {
            Injections.deleteAll();
            changedRow.set(false);
        }
    }

    /**
     * A merge reads the files that were there when it began, and compares these with their checksums.
     */
    @Test
    public void testMergeWhenTheFilesAreReplaced() throws Exception
    {
        String[] documents = new String[3000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + random.nextInt(1000) + ",\"b\":\"" + row % 20 + "\"}";
        SegmentFiles output = new SegmentFiles(directory());
        for (boolean isDamaged : new boolean[]{ false, true })
        {
            SegmentFiles files = new SegmentFiles(write(documents));
            Path keys = files.file(SegmentFiles.Component.KEYS).toPath();
            byte[] bytes = Files.readAllBytes(keys);
            byte[] damaged = bytes.clone();
            damaged[bytes.length / 2] ^= 1;
            Files.write(keys, isDamaged ? damaged : bytes);
            SegmentReader merged;
            try (SegmentReader segment = open(files))
            {
                merged = segment.copyForMerge();
            }
            Files.delete(keys);
            Files.write(keys, isDamaged ? bytes : damaged);
            try (SegmentReader segment = merged)
            {
                if (isDamaged)
                {
                    assertThatThrownBy(() -> rewrite(segment, output)).isNotInstanceOf(OutOfMemoryError.class);
                    assertThatThrownBy(segment::compareChecksums).isInstanceOf(CorruptSSTableException.class);
                }
                else
                {
                    rewrite(segment, output);
                    segment.compareChecksums();
                }
            }
            assertEquals(!isDamaged, output.isComplete());
            output.delete();
        }
    }

    /**
     * What a merge makes of a damaged segment never counts as complete.
     */
    @Test(timeout = 120_000)
    public void testMergesOfDamagedFiles() throws Exception
    {
        String[] documents = new String[3000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + random.nextInt(1000) + ",\"b\":\"" + row % 20 + "\"}";
        SegmentFiles files = new SegmentFiles(write(documents));
        SegmentFiles output = new SegmentFiles(directory());
        for (SegmentFiles.Component component : List.of(SegmentFiles.Component.KEYS, SegmentFiles.Component.ROWS))
        {
            Path file = files.file(component).toPath();
            byte[] bytes = Files.readAllBytes(file);
            for (int i = 0; i < 100; i++)
            {
                byte[] damaged = bytes.clone();
                damaged[random.nextInt(bytes.length)] ^= 1 << random.nextInt(Byte.SIZE);
                Files.write(file, damaged);
                assertThatThrownBy(() -> rewrite(files, output)).as("%s, flip %d", component.name, i).isNotInstanceOf(OutOfMemoryError.class);
                assertFalse(output.isComplete());
            }
            Files.write(file, bytes);
        }
        rewrite(files, output);
        assertTrue(output.isComplete());
    }

    private static void rewrite(SegmentFiles files, SegmentFiles output) throws IOException
    {
        try (SegmentReader segment = SegmentReader.openForMerge(files))
        {
            rewrite(segment, output);
        }
    }

    private static void rewrite(SegmentReader segment, SegmentFiles output) throws IOException
    {
        try (KeySource source = segment.source();
             SegmentWriter writer = new SegmentWriter(output, segment.rowCount(), 4096))
        {
            int[] rows = new int[segment.rowCount()];
            for (int row = 0; row < rows.length; row++)
                rows[row] = row;
            new SegmentMerge(List.of(source), List.of(rows), List.of(writer), new int[]{ 0, rows.length }).write();
        }
    }

    private SegmentCondition anyCondition(int rows, boolean isMember) throws Exception
    {
        return anyCondition(random, rows, isMember);
    }

    static SegmentCondition anyCondition(Random random, int rows, boolean isMember) throws Exception
    {
        switch (random.nextInt(isMember ? 9 : 12))
        {
            case 0:
                return SegmentCondition.anyOf("id", value(Integer.toString(random.nextInt(rows))));
            case 1:
                return SegmentCondition.anyOf("few", value(Integer.toString(random.nextInt(20))));
            case 2:
                JsonValue[] groups = new JsonValue[1 + random.nextInt(8)];
                for (int i = 0; i < groups.length; i++)
                    groups[i] = value(Integer.toString(random.nextInt(200)));
                return SegmentCondition.anyOf("group", groups);
            case 3:
                int from = random.nextInt(rows);
                return SegmentCondition.range("id", value(Integer.toString(from)), true, value(Integer.toString(from + random.nextInt(random.nextBoolean() ? 50 : rows))), false);
            case 4:
                return SegmentCondition.range("group", value(Integer.toString(random.nextInt(200))), false, null, false);
            case 5:
                return SegmentCondition.exists("few");
            case 6:
                return SegmentCondition.contains("tags", value("\"t" + random.nextInt(30) + '"'), steps -> {});
            case 7:
                return SegmentCondition.range("name", value("\"n" + random.nextInt(10) + '"'), true, value("\"n" + random.nextInt(100) + '"'), true);
            case 8:
                return SegmentCondition.not(random.nextBoolean() ? SegmentCondition.anyOf("few", value("3")) : SegmentCondition.range("id", null, false, value(Integer.toString(random.nextInt(rows))), true));
            case 9:
                String pattern = new String[]{ "%-7%", "n" + random.nextInt(100) + '%', "%" + random.nextInt(10) + "_x", "n_" + random.nextInt(100) + "-%" }[random.nextInt(4)];
                return SegmentCondition.matching("name", StringPattern.like(pattern, null), false, PatternSearchTest.NO_LIMIT);
            case 10:
                return SegmentCondition.union(List.of(anyCondition(random, rows, true), anyCondition(random, rows, true)));
            default:
                return SegmentCondition.intersection(List.of(anyCondition(random, rows, true), anyCondition(random, rows, true)), PatternSearchTest.NO_LIMIT);
        }
    }

    private int[] anyRuns(int rows)
    {
        int first = random.nextInt(rows);
        switch (random.nextInt(6))
        {
            case 0:
                return new int[0];
            case 1:
                return new int[]{ first, first + 1 };
            case 2:
                return new int[]{ first, Math.min(rows, first + 1000) };
            case 3:
                return new int[]{ random.nextInt(10), rows - random.nextInt(10) };
            case 4:
                return new int[]{ 0, rows };
            default:
                return random.ints(2 * (1 + random.nextInt(20)), 0, rows + 1).distinct().sorted().toArray();
        }
    }

    /**
     * The rows of the shorter list come in ascending order, so of the other one only its start is needed.
     */
    @Test
    public void testFirstRowsOfTwoLongLists() throws Exception
    {
        String[] documents = new String[30_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + row % 3 + ",\"b\":" + row % 2 + '}';
        long[] steps = new long[1];
        SearchLimit counted = more -> steps[0] += more;
        List<SegmentCondition> conditions = List.of(SegmentCondition.anyOf("a", List.of(number(1)), counted), SegmentCondition.anyOf("b", List.of(number(1)), counted));
        try (SegmentReader segment = segment(documents);
             RowSearch search = RowSearch.open(segment, rows(documents.length), conditions, new int[]{ 0, documents.length }, true, counted))
        {
            int[] found = new int[10];
            assertThat(search.next(found)).isPositive();
            assertThat(found[0]).isEqualTo(1);
            // the keys of both conditions are looked up as well
            assertThat(steps[0]).isLessThan(2 * SearchSteps.LOOKUP + 1000);
        }
    }

    /**
     * The rows with a path are marked for a walk that tests many of them, which counts as work of the search, but not if all rows have the path.
     */
    @Test
    public void testSortOfRowsWithAPath() throws Exception
    {
        String[] documents = new String[20_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + row * 7919L % documents.length + ",\"all\":1" + (row % 2 == 0 ? ",\"half\":1" : "") + '}';
        try (SegmentReader segment = segment(documents))
        {
            for (String path : new String[]{ "all", "half" })
            {
                long[] steps = new long[1];
                List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
                List<SortedSearch.Hit> page = new SortedSearch(inputs, "a", false, List.of(SegmentCondition.exists(path)), null, 400, SortedSearch.Way.WALK, more -> steps[0] += more).search();
                int step = path.equals("all") ? 1 : 2;
                assertThat(rowsOf(page)).isEqualTo(IntStream.range(0, documents.length).boxed().filter(row -> row % step == 0)
                                                            .sorted(Comparator.comparingLong(row -> row * 7919L % documents.length)).limit(400).collect(Collectors.toList()));
                if (path.equals("all"))
                    assertThat(steps[0]).isLessThan(documents.length / 2);
                else if (!segment.isAsking())
                    assertThat(steps[0]).isGreaterThan(documents.length / 2);
            }
        }
    }

    /**
     * The searches of some runs of rows find what the same ones find there in the whole segment.
     */
    @Test
    public void testRunsOfRows() throws Exception
    {
        String[] documents = new String[6000];
        for (int row = 0; row < documents.length; row++)
        {
            if (random.nextInt(30) == 0)
                continue;
            documents[row] = "{\"id\":" + (row * 7919 + 5) % documents.length + (random.nextInt(4) == 0 ? "" : ",\"few\":" + random.nextInt(20)) +
                             ",\"group\":" + (random.nextInt(20) == 0 ? "\"none\"" : random.nextInt(200)) + ",\"tags\":[\"t" + random.nextInt(30) + "\",\"t" + random.nextInt(30) + "\"]" +
                             ",\"name\":\"n" + random.nextInt(1000) + '-' + random.nextInt(100) + (random.nextBoolean() ? "x" : "") + "\"}";
        }
        TableRows tableRows = rows(documents.length);
        try (SegmentReader segment = segment(documents))
        {
            for (int i = 0; i < 600; i++)
            {
                List<SegmentCondition> conditions = new ArrayList<>();
                for (int j = random.nextInt(4); j > 0; j--)
                    conditions.add(anyCondition(documents.length, false));
                int[] bounds = anyRuns(documents.length);
                int[] runs = bounds.length % 2 == 0 ? bounds : Arrays.copyOf(bounds, bounds.length - 1);
                IntPredicate isInRuns = row -> IntStream.range(0, runs.length / 2).anyMatch(run -> runs[2 * run] <= row && row < runs[2 * run + 1]);
                String message = "search " + i + ", runs " + Arrays.toString(runs) + ", conditions " + conditions.stream().map(condition -> condition.kind).collect(Collectors.toList());

                if (!conditions.isEmpty())
                {
                    int[] expected = Arrays.stream(foundRows(segment, tableRows, conditions, 0, documents.length)).filter(isInRuns).toArray();
                    if (runs.length > 0)
                        assertFilter(segment, conditions, runs, expected);
                    List<Integer> found = new ArrayList<>();
                    for (int run = 0; run < runs.length; run += 2)
                        Arrays.stream(foundRows(segment, tableRows, conditions, runs[run], runs[run + 1])).forEach(found::add);
                    assertThat(found).as(message).isEqualTo(boxed(expected));
                    int[] rows = IntStream.range(0, documents.length).filter(row -> documents[row] != null && isInRuns.test(row)).toArray();
                    try (RowTests tests = new RowTests(segment, tableRows, conditions, runs, steps -> {}))
                    {
                        assertAccepted(boxed(Arrays.copyOf(rows, tests.filter(rows, rows.length))), expected, conditions);
                    }
                }

                String path = new String[]{ "id", "few", "group", "name", "tags" }[random.nextInt(5)];
                boolean isDescending = random.nextBoolean();
                List<SortedSearch.Hit> sorted = new SortedSearch(List.of(new SortedSearch.Input(segment, tableRows, 0)), path, isDescending, conditions, null, documents.length, SortedSearch.Way.WALK).search();
                SortedSearch.Start start = null;
                if (!sorted.isEmpty() && random.nextBoolean())
                {
                    int last = random.nextInt(sorted.size());
                    start = SortedSearch.Start.after(sorted.get(last).value, sorted.get(last).row, null, null);
                    sorted = sorted.subList(last + 1, sorted.size());
                }
                int limit = random.nextInt(4) == 0 ? documents.length : 1 + random.nextInt(50);
                List<Integer> page = sorted.stream().map(hit -> hit.row).filter(isInRuns::test).limit(limit).collect(Collectors.toList());
                for (SortedSearch.Way way : SortedSearch.Way.values())
                {
                    SortedSearch search = new SortedSearch(List.of(new SortedSearch.Input(segment, tableRows, 0, runs)), path, isDescending, conditions, start, limit, way);
                    List<Integer> hits = rowsOf(search.search());
                    if (canBeLeftToDocuments(conditions))
                        hits.removeIf(row -> !page.contains(row));
                    if (!canBeLeftToDocuments(conditions) || limit == documents.length)
                        assertThat(hits).as(message + ", " + path + ' ' + isDescending + ' ' + way).isEqualTo(page);
                }
            }
        }
    }

    /**
     * Other searches choose their way by this number.
     */
    @Test
    public void testCountInRuns() throws Exception
    {
        String[] documents = new String[20_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + random.nextInt(1000) + ",\"half\":" + row % 2 + '}';
        List<SegmentCondition> conditions = List.of(SegmentCondition.range("a", value("100"), true, value("130"), false), SegmentCondition.anyOf("half", value("1")));
        try (SegmentReader segment = segment(documents))
        {
            for (int length : new int[]{ 100, 5000, documents.length })
            {
                try (RowTests tests = new RowTests(segment, rows(documents.length), conditions, new int[]{ documents.length - length, documents.length }, steps -> {}))
                {
                    assertThat(tests.count()).as("run of " + length).isBetween(length * 0.005, length * 0.2);
                }
            }
        }
    }

    /**
     * Whatever way is chosen, a pattern in some rows takes no more than in all.
     */
    @Test
    public void testPatternsInShortRuns() throws Exception
    {
        String[] documents = new String[50_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"s\":\"" + (1000 + random.nextInt(9000)) + '-' + (1000 + random.nextInt(9000)) + "\"}";
        SegmentFiles files = new SegmentFiles(write(documents));
        TableRows tableRows = rows(documents.length);
        for (StringPattern pattern : List.of(StringPattern.fuzzy("5837-8794", 1, 0), StringPattern.fuzzy("5837-8794", 1, 2), StringPattern.like("%-4711%", null), StringPattern.like("58%1", null)))
        {
            long all = 0;
            for (int length : new int[]{ documents.length, 10, 50, 200, 1000, 10_000 })
            {
                int first = length == documents.length ? 0 : 20_000;
                long[] spent = new long[1];
                SearchLimit counted = more -> spent[0] += more;
                try (SegmentReader segment = open(files);
                     RowSearch search = RowSearch.open(segment, tableRows, List.of(SegmentCondition.matching("s", pattern, false, counted)), new int[]{ first, first + length }, true, counted))
                {
                    int[] found = new int[100];
                    while (search.next(found) > 0) {}
                }
                if (first == 0)
                    all = spent[0];
                else
                    assertThat(spent[0]).as(pattern + " in " + length).isLessThanOrEqualTo(all * 11 / 10);
            }
        }
    }

    static List<Integer> boxed(int[] rows)
    {
        return Arrays.stream(rows).boxed().collect(Collectors.toList());
    }

    private static int[] foundRows(SegmentReader segment, TableRows tableRows, List<SegmentCondition> conditions, int first, int end) throws IOException
    {
        return foundRows(segment, tableRows, conditions, first, end, steps -> {});
    }

    private static int[] foundRows(SegmentReader segment, TableRows tableRows, List<SegmentCondition> conditions, int first, int end, SearchLimit work) throws IOException
    {
        IntStream.Builder all = IntStream.builder();
        int[] found = new int[100];
        try (RowSearch search = RowSearch.open(segment, tableRows, conditions, new int[]{ first, end }, true, work))
        {
            for (int count = search.next(found); count > 0; count = search.next(found))
                Arrays.stream(found, 0, count).forEach(all::add);
        }
        return all.build().toArray();
    }

    /**
     * The places of the lists where each run of rows starts are loaded before the first row is read.
     */
    @Test
    public void testListsAreAskedForAtAllRuns() throws Exception
    {
        assumeTrue(isCached);
        int[] numbers = random.ints(300_000, 0, 3).toArray();
        String[] documents = Arrays.stream(numbers).mapToObj(value -> "{\"a\":" + value + '}').toArray(String[]::new);
        int[] runs = IntStream.range(0, 10).flatMap(run -> IntStream.of(run * 30_000 + 10_000, run * 30_000 + 15_000)).toArray();
        SegmentFiles files = new SegmentFiles(write(null, 4096, documents));
        for (JsonValue[] values : new JsonValue[][]{ { number(0) }, { number(0), number(1) } })
        {
            try (SegmentReader segment = open(files))
            {
                ChunkCache.instance.clear();
                try (RowSearch search = RowSearch.open(segment, rows(documents.length), List.of(SegmentCondition.anyOf("a", values)), runs, true, steps -> {}))
                {
                    search.askForRows(16);
                    segment.startAsked();
                    File lists = files.file(SegmentFiles.Component.ROWS).toCanonical();
                    Awaitility.await().untilAsserted(() -> assertThat(ChunkCache.instance.sizeOfFile(lists)).isGreaterThanOrEqualTo(10 * values.length));
                    int count = 0;
                    int[] found = new int[100];
                    for (int size = search.next(found); size > 0; size = search.next(found))
                        count += size;
                    assertThat(count).isEqualTo((int) IntStream.range(0, numbers.length).filter(row -> row % 30_000 >= 10_000 && row % 30_000 < 15_000 && numbers[row] < values.length).count());
                }
            }
        }
    }

    /**
     * What a search reads first can be asked for before the rows of several segments are read, also for a negation, a range and rows that are only tested.
     */
    @Test
    public void testFirstReadsAreAskedFor() throws Exception
    {
        assumeTrue(isCached);
        String[] documents = new String[100_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + random.nextInt(3) + ",\"b\":" + random.nextInt(1000) + '}';
        SegmentFiles files = new SegmentFiles(write(null, 4096, documents));
        SegmentCondition isNeither = SegmentCondition.not(SegmentCondition.anyOf("a", number(0), number(1)));
        assertFirstReads(files, SegmentFiles.Component.ROWS, isNeither, 0, documents.length);
        assertFirstReads(files, SegmentFiles.Component.RANKS, SegmentCondition.range("b", number(100), true, null, false), 0, documents.length);
        assertFirstReads(files, SegmentFiles.Component.RANKS, isNeither, 50_000, 50_010);
    }

    private void assertFirstReads(SegmentFiles files, SegmentFiles.Component component, SegmentCondition condition, int first, int end) throws Exception
    {
        try (SegmentReader segment = open(files);
             RowSearch search = RowSearch.open(segment, rows(segment.rowCount()), List.of(condition), new int[]{ first, end }, true, steps -> {}))
        {
            ChunkCache.instance.clear();
            search.askForRows(16);
            segment.startAsked();
            Awaitility.await().untilAsserted(() -> assertThat(ChunkCache.instance.sizeOfFile(files.file(component).toCanonical())).isPositive());
            assertThat(search.next(new int[16])).isPositive();
        }
    }

    /**
     * A segment has few rows of a range, and another one all of its rows in it.
     */
    @Test
    public void testSortOfFewRowsOfManyDocuments() throws Exception
    {
        String[] documents = new String[20_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + random.nextInt(1_000_000) + ",\"half\":" + row % 2 + '}';
        try (SegmentReader segment = segment(documents); SegmentReader small = segment("{\"a\":-1,\"half\":1}", "{\"half\":1}"))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0, new int[]{ 9000, 9100 }),
                                                      new SortedSearch.Input(small, rows(2), 0, new int[]{ 0, 2 }));
            for (List<SegmentCondition> conditions : List.of(List.<SegmentCondition>of(), List.of(SegmentCondition.anyOf("half", value("1")))))
            {
                SortedSearch search = new SortedSearch(inputs, "a", false, conditions, null, 20);
                List<SortedSearch.Hit> page = search.search();
                assertThat(rowsOf(page).subList(0, 2)).containsExactly(1, 0);
                assertThat(page).hasSize(20);
                assertThat(rowsOf(page).subList(2, 20)).allMatch(row -> row >= 9000 && row < 9100);
                assertThat(search.tested() + search.collected()).isLessThanOrEqualTo(2 * 102);
            }
        }
    }

    /**
     * Opens it as a search does. Through the chunk cache it asks for all that it reads.
     */
    private SegmentReader open(SegmentFiles files) throws IOException
    {
        if (!isCached)
            return new SegmentReader(files.forSearches()).forSearch(null);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false))
        {
            Prefetches ofSearch = new Prefetches();
            prefetches.add(ofSearch);
            SegmentReader reader = new SegmentReader(files.forSearches()).forSearch(ofSearch);
            reader.askForBlocks();
            return reader;
        }
    }

    private List<Object> search(SegmentFiles files) throws Exception
    {
        try (SegmentReader segment = open(files))
        {
            return search(segment, steps -> {});
        }
    }

    private static List<Object> search(SegmentReader segment, SearchLimit work) throws Exception
    {
        List<Object> all = new ArrayList<>();
        List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(segment.rowCount()), 0));
        List<SegmentCondition> searches = new ArrayList<>();
        for (int i = 0; i < 40; i++)
            searches.add(i % 2 == 0 ? SegmentCondition.anyOf("a", value(Integer.toString(25 * i))) : SegmentCondition.range("c", value(Integer.toString(5 * i)), true, null, false));
        // the last ones go from one part of the strings to another
        for (String pattern : new String[]{ "%7", "x_x%", "____5%", "_x___x_3" })
            searches.add(SegmentCondition.matching("b", StringPattern.like(pattern, null), false, PatternSearchTest.NO_LIMIT));
        for (SegmentCondition condition : searches)
        {
            List<SegmentCondition> conditions = List.of(condition);
            int[] found = new int[100];
            try (RowSearch search = RowSearch.open(segment, rows(segment.rowCount()), conditions, new int[]{ 0, segment.rowCount() }, true, work))
            {
                for (int count = search.next(found); count > 0; count = search.next(found))
                {
                    for (int j = 0; j < count; j++)
                        all.add(found[j]);
                }
            }
        }
        for (String path : new String[]{ "a", "b", "c" })
        {
            for (boolean isDescending : new boolean[]{ false, true })
            {
                for (SortedSearch.Way way : new SortedSearch.Way[]{ SortedSearch.Way.WALK, SortedSearch.Way.COLUMN })
                {
                    SortedSearch search = new SortedSearch(inputs, path, isDescending, List.of(SegmentCondition.exists("c")), null, 30, way, work);
                    all.add(rowsOf(search.search()));
                }
            }
        }
        return all;
    }

    private static int advanceStepByStep(RowList list, int target) throws IOException
    {
        int row;
        do
        {
            row = list.nextPosting();
        }
        while (row < target);
        return row;
    }

    @Test
    public void testRanges() throws Exception
    {
        try (SegmentReader segment = segment("{\"a\":-2}", "{\"a\":0.5}", "{\"a\":10}", "{\"a\":\"5\"}", "{\"a\":[3]}", "{\"a\":9007199254740993}"))
        {
            assertRows(segment, SegmentCondition.range("a", value("0.5"), true, value("10"), true), 1, 2);
            assertRows(segment, SegmentCondition.range("a", value("0.5"), false, value("10"), false));
            assertRows(segment, SegmentCondition.range("a", null, false, value("10"), false), 0, 1);
            assertRows(segment, SegmentCondition.range("a", value("9007199254740992"), false, null, false), 5);
            assertRows(segment, SegmentCondition.range("a", value("\"4\""), true, null, false), 3);
        }
    }

    @Test
    public void testSortedPagesOnAnyPath() throws Exception
    {
        String[] documents = { "{\"a\":3,\"b\":1}", "{\"b\":1}", "{\"a\":1}", null, "{\"a\":3}", "{\"a\":\"x\"}", "{\"a\":2,\"b\":1}" };
        try (SegmentReader segment = segment(documents))
        {
            assertPage(segment, false, 10, null, 1, 2, 6, 0, 4, 5);
            assertPage(segment, true, 10, null, 5, 0, 4, 6, 2, 1);
            assertPage(segment, false, 2, null, 1, 2);
            // after row 0
            assertPage(segment, false, 2, SegmentKeys.typedValue(value("3")), 4, 5);
            assertPage(segment, true, 2, SegmentKeys.typedValue(value("3")), 4, 6);
        }
    }

    /**
     * All pages of sorts by the path of a range, in two segments and in memory, compared with the documents.
     */
    @Test
    public void testSortByThePathOfARange() throws Exception
    {
        for (int round = 0; round < 60; round++)
        {
            int values = 1 + random.nextInt(random.nextBoolean() ? 8 : 500);
            boolean isOfStrings = random.nextInt(4) == 0;
            // the input, the row, the value or -1 if it isn't of the type, another value, and the token
            List<long[]> all = new ArrayList<>();
            List<SortedSearch.Input> inputs = new ArrayList<>();
            List<MemorySearch.Shard> shards = new ArrayList<>();
            try
            {
                for (int input = 0; input < 2; input++)
                {
                    String[] documents = new String[1 + random.nextInt(round % 5 == 0 ? 3000 : 150)];
                    long[] tokens = new long[documents.length];
                    MemorySegment memory = new MemorySegment(new OpOrder());
                    for (int row = 0; row < documents.length; row++)
                    {
                        tokens[row] = 2L * row + input;
                        int value = random.nextInt(values);
                        int kind = random.nextInt(12);
                        boolean isOfType = kind > 3;
                        String ofType = isOfStrings ? string(value) : "" + value;
                        String[] others = { "", ",\"a\":[" + ofType + ',' + ofType + ']', ",\"a\":" + (isOfStrings ? "" + value : string(value)), ",\"a\":null" };
                        int b = random.nextInt(3);
                        documents[row] = "{\"b\":" + b + (isOfType ? ",\"a\":" + ofType : others[kind]) + '}';
                        memory.add(ByteBufferUtil.bytes(documents[row]));
                        all.add(new long[]{ input, row, isOfType ? value : -1, b, tokens[row] });
                    }
                    inputs.add(new SortedSearch.Input(open(new SegmentFiles(write(256, documents))), rows(tokens), 0));
                    shards.add(new MemorySearch.Shard(memory, rows(tokens)));
                }
                for (int i = 0; i < 6; i++)
                    assertSortedRange(inputs, new MemorySearch(shards), all, values, isOfStrings);
            }
            finally
            {
                for (SortedSearch.Input input : inputs)
                    input.segment().close();
            }
        }
    }

    /**
     * The values of the segments follow each other as those of a date do, or they are the same few in all of them.
     */
    @Test
    public void testSortedPagesOverManySegments() throws Exception
    {
        // of so many rows one lacks the path, or all but one
        int[] lacking = { 200, 20, 2, -20 };
        for (int round = 0; round < 40; round++)
        {
            boolean isInLayers = round % 2 == 0;
            int share = lacking[round / 2 % lacking.length];
            int count = 2 + random.nextInt(12);
            List<SortedSearch.Input> inputs = new ArrayList<>();
            // the input, the row, the value or -1 if it lacks the path, another value, and the token
            List<long[]> all = new ArrayList<>();
            try
            {
                for (int input = 0; input < count; input++)
                {
                    String[] documents = new String[1 + random.nextInt(random.nextBoolean() ? 20 : 600)];
                    long[] tokens = new long[documents.length];
                    for (int row = 0; row < documents.length; row++)
                    {
                        tokens[row] = (long) row * count + input;
                        int value = random.nextInt(Math.abs(share)) == 0 == share > 0 ? -1 : isInLayers ? 80 * input + random.nextInt(100) : random.nextInt(10);
                        int b = random.nextInt(30);
                        documents[row] = "{\"b\":" + b + (value < 0 ? "" : ",\"a\":" + value) + '}';
                        all.add(new long[]{ input, row, value, b, tokens[row] });
                    }
                    inputs.add(new SortedSearch.Input(open(new SegmentFiles(write(256, documents))), rows(tokens), 0));
                }
                for (int values : new int[]{ 1, 5, 29, 8, 9 })
                {
                    List<SegmentCondition> conditions = List.of(SegmentCondition.anyOf("b", IntStream.range(0, values).mapToObj(SegmentTest::number).toArray(JsonValue[]::new)));
                    for (boolean isDescending : new boolean[]{ false, true })
                    {
                        Comparator<long[]> byValue = Comparator.comparingLong(hit -> hit[2]);
                        List<String> expected = all.stream().filter(hit -> hit[3] < values)
                                                   .sorted((isDescending ? byValue.reversed() : byValue).thenComparingLong(hit -> hit[4]))
                                                   .map(hit -> hit[0] + ", " + hit[1]).collect(Collectors.toList());
                        for (int search = 0; search < 9; search++)
                        {
                            SortedSearch.Way way = SortedSearch.Way.values()[Math.max(0, search - 6)];
                            int limit = search < 6 ? new int[]{ 1, 10, all.size() + 1 }[search % 3] : 1 + random.nextInt(random.nextBoolean() ? 5 : 300);
                            // the walk is given up anywhere, also among the documents that lack the path
                            SortedSearch.testsOfWalk = search < 6 ? random.nextInt(1 << random.nextInt(11)) : -1;
                            List<String> found = new ArrayList<>();
                            SortedSearch.Start start = null;
                            List<SortedSearch.Hit> page;
                            do
                            {
                                page = new SortedSearch(inputs, "a", isDescending, conditions, start, limit, way).search();
                                for (SortedSearch.Hit hit : page)
                                {
                                    found.add(hit.input + ", " + hit.row);
                                    start = SortedSearch.Start.after(hit.value, (long) hit.row * count + hit.input, ByteBufferUtil.bytes(hit.row), null);
                                }
                            }
                            while (page.size() == limit && found.size() < 200);
                            assertEquals("round " + round + ", " + way + ", " + values + ", " + isDescending + ", " + limit + ", " + SortedSearch.testsOfWalk,
                                         expected.subList(0, found.size() < 200 ? expected.size() : found.size()), found);
                        }
                    }
                }
            }
            finally
            {
                SortedSearch.testsOfWalk = -1;
                for (SortedSearch.Input input : inputs)
                    input.segment().close();
            }
        }
    }

    /**
     * The value at the path of the sort is in a range or one of some values, or an element of an array is. Some segments have no arrays, others none that match, and rows lack the path.
     */
    @Test
    public void testSortedPagesOfValuesOrElementsAtThePath() throws Exception
    {
        int values = 60;
        for (int round = 0; round < 12; round++)
        {
            List<SortedSearch.Input> inputs = new ArrayList<>();
            List<MemorySearch.Shard> shards = new ArrayList<>();
            // for each input and row the value, or the element of the array, {@code null} if it lacks the path
            List<Integer[]> valuesOfRows = new ArrayList<>();
            try
            {
                int segments = 1 + random.nextInt(4);
                for (int input = 0; input < segments; input++)
                {
                    int arrays = random.nextInt(3);
                    String[] documents = new String[1 + random.nextInt(random.nextBoolean() ? 30 : 900)];
                    Integer[] ofRows = new Integer[documents.length];
                    long[] tokens = new long[documents.length];
                    MemorySegment memory = new MemorySegment(new OpOrder());
                    for (int row = 0; row < documents.length; row++)
                    {
                        tokens[row] = (long) row * segments + input;
                        boolean isArray = arrays > 0 && random.nextInt(4) == 0;
                        // the elements of some segments are behind all ranges
                        ofRows[row] = random.nextInt(10) == 0 ? null : random.nextInt(values) + (isArray && arrays == 1 ? 1000 : 0);
                        documents[row] = "{\"b\":1" + (ofRows[row] == null ? "" : ",\"a\":" + (isArray ? "[" + ofRows[row] + ']' : ofRows[row])) + '}';
                        memory.add(ByteBufferUtil.bytes(documents[row]));
                    }
                    valuesOfRows.add(ofRows);
                    inputs.add(new SortedSearch.Input(open(new SegmentFiles(write(256, documents))), rows(tokens), 0));
                    shards.add(new MemorySearch.Shard(memory, rows(tokens)));
                }
                for (int i = 0; i < 6; i++)
                {
                    int from = random.nextInt(values);
                    int to = i % 2 == 0 ? from + 1 + random.nextInt(values) : from + 1;
                    SegmentCondition condition = i % 2 == 0 ? SegmentCondition.union(List.of(SegmentCondition.range("a", number(from), true, number(to), false),
                                                                                             SegmentCondition.elementInRange("a", number(from), true, number(to), false, null)))
                                                            : SegmentCondition.anyOf("a", number(from));
                    for (String order : new String[]{ null, "{\"order\":\"asc\",\"missing\":\"_last\"}", "{\"order\":\"desc\",\"missing\":\"_last\"}", "{\"order\":\"desc\",\"missing\":\"_first\"}" })
                    {
                        boolean isDescending = order == null ? random.nextBoolean() : order.contains("desc");
                        int all = valuesOfRows.stream().mapToInt(ofRows -> ofRows.length).sum();
                        // the order of all rows, of which the filter keeps some
                        List<String> expected = sorted(inputs, List.of(), isDescending, order, all + 1, SortedSearch.Way.WALK).stream().filter(hit -> {
                            Integer value = valuesOfRows.get(hit.input)[hit.row];
                            return value != null && value >= from && value < to;
                        }).map(hit -> hit.input + ", " + hit.row).collect(Collectors.toList());
                        for (SortedSearch.Way way : SortedSearch.Way.values())
                        {
                            for (int limit : new int[]{ 1 + random.nextInt(20), all + 1 })
                            {
                                SortedSearch.testsOfWalk = way == SortedSearch.Way.CHOOSE && random.nextBoolean() ? random.nextInt(50) : -1;
                                assertThat(sorted(inputs, List.of(condition), isDescending, order, limit, way)).as("round %d, %s, %s, %d to %d", round, way, order, from, to)
                                    .extracting(hit -> hit.input + ", " + hit.row).isEqualTo(expected.subList(0, Math.min(limit, expected.size())));
                                if (order == null)
                                    assertThat(new MemorySearch(shards).page("a", isDescending, List.of(condition), null, limit, way, steps -> {})).as("in memory, round %d, %s", round, way)
                                        .extracting(hit -> hit.input + ", " + hit.row).isEqualTo(expected.subList(0, Math.min(limit, expected.size())));
                            }
                        }
                    }
                }
            }
            finally
            {
                SortedSearch.testsOfWalk = -1;
                for (SortedSearch.Input input : inputs)
                    input.segment().close();
            }
        }
    }

    /**
     * The values of a list are in nearly all blocks of keys of the path, in some of them, or before or after all others. Another path has the blocks before or behind them.
     */
    @Test
    public void testListsOfManyValues() throws Exception
    {
        int values = 4000;
        for (String path : new String[]{ "b", "a", "c" })
        {
            String[] documents = new String[6000];
            int[][] valuesOfRows = new int[documents.length][];
            for (int row = 0; row < documents.length; row++)
            {
                valuesOfRows[row] = random.ints(random.nextInt(3), 100, 100 + values).toArray();
                documents[row] = "{\"b0\":" + row + (path.equals("b") ? ",\"a\":\"x" + row + "\",\"c\":" + row : "") +
                                 (valuesOfRows[row].length == 0 ? "" : ",\"" + path + "\":" + Arrays.toString(valuesOfRows[row])) + '}';
            }
            try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
            {
                for (int size : new int[]{ 1, 2, 3, 30, 300, 3000 })
                {
                    for (int last : new int[]{ 100, 400, 200 + values })
                    {
                        Set<Integer> wanted = random.ints(size, last == 100 ? 0 : 90, last).boxed().collect(Collectors.toSet());
                        int[] expected = IntStream.range(0, documents.length).filter(row -> Arrays.stream(valuesOfRows[row]).anyMatch(wanted::contains)).toArray();
                        SegmentCondition condition = SegmentCondition.anyOf(path, wanted.stream().map(SegmentTest::number).toArray(JsonValue[]::new));
                        assertArrayEquals(path + ", " + size + " up to " + last, expected, foundRows(segment, rows(documents.length), List.of(condition), 0, documents.length));
                    }
                }
            }
        }
    }

    /**
     * Rows that are listed are a condition like others as long as they are in a union, also if no other member has rows in the segment.
     */
    @Test
    public void testSortedPageOfListedRows() throws Exception
    {
        String[] documents = IntStream.range(0, 300).mapToObj(row -> "{\"a\":" + row + '}').toArray(String[]::new);
        try (SegmentReader segment = segment(documents))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            SegmentCondition listed = SegmentCondition.rows(Map.of(segment, () -> RowRuns.of(new int[]{ 1, 2, 3, 4, 250, 251 }, documents.length)), Map.of());
            for (SegmentCondition other : new SegmentCondition[]{ null, SegmentCondition.range("a", number(1000), true, null, false), SegmentCondition.anyOf("a", number(7)) })
            {
                SegmentCondition union = SegmentCondition.union(other == null ? List.of(listed) : List.of(other, listed));
                for (SortedSearch.Way way : SortedSearch.Way.values())
                    assertThat(rowsOf(new SortedSearch(inputs, "a", false, List.of(union), null, 10, way).search())).as("%s", way)
                        .containsExactlyElementsOf(other != null && other.kind == SegmentCondition.Kind.ANY_OF ? List.of(1, 3, 7, 250) : List.of(1, 3, 250));
            }
        }
    }

    private static List<SortedSearch.Hit> sorted(List<SortedSearch.Input> inputs, List<SegmentCondition> conditions, boolean isDescending, @Nullable String order, int limit,
                                                 SortedSearch.Way way) throws IOException
    {
        SortedFields fields = order == null ? null : new SortedFields(JsonTableModel.byFields("\"a\":" + order), (input, row) -> null, steps -> {});
        return new SortedSearch(inputs, "a", isDescending, conditions, null, limit, way).search(fields);
    }

    /**
     * Without arrays the walk begins where the range does, and its rows aren't tested one by one from the end of the order on.
     */
    @Test
    public void testWalkBeginsAtTheRangeOfValuesOrElements() throws Exception
    {
        String[] documents = IntStream.range(0, 50_000).mapToObj(row -> "{\"a\":" + row + '}').toArray(String[]::new);
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            SegmentCondition range = SegmentCondition.union(List.of(SegmentCondition.range("a", null, false, number(20_000), false),
                                                                    SegmentCondition.elementInRange("a", null, false, number(20_000), false, null)));
            for (SegmentCondition condition : List.of(range, SegmentCondition.anyOf("a", number(19_999))))
            {
                SortedSearch search = new SortedSearch(inputs, "a", true, List.of(condition), null, 1);
                assertThat(rowsOf(search.search())).containsExactly(19_999);
                assertThat(search.tested() + search.collected()).isLessThan(100);
            }
        }
    }

    /**
     * Only the segments that can have rows of the page are gone through.
     */
    @Test
    public void testCollectsInTheSegmentsWithTheBestValues() throws Exception
    {
        List<SortedSearch.Input> inputs = new ArrayList<>();
        try
        {
            for (int input = 0; input < 10; input++)
            {
                String[] documents = new String[1000];
                for (int row = 0; row < documents.length; row++)
                    documents[row] = "{\"a\":" + (1000 * input + row) + ",\"b\":" + row % 20 + '}';
                inputs.add(new SortedSearch.Input(open(new SegmentFiles(write(256, documents))), rows(documents.length), 0));
            }
            List<SegmentCondition> conditions = List.of(SegmentCondition.anyOf("b", number(3)));
            for (boolean isDescending : new boolean[]{ false, true })
            {
                SortedSearch search = new SortedSearch(inputs, "a", isDescending, conditions, null, 20, SortedSearch.Way.COLUMN);
                assertThat(search.search()).hasSize(20).allMatch(hit -> hit.input == (isDescending ? 9 : 0));
                assertThat(search.collected()).isEqualTo(50);
                search = new SortedSearch(inputs, "a", isDescending, conditions, null, 60, SortedSearch.Way.COLUMN);
                assertThat(search.search()).hasSize(60);
                assertThat(search.collected()).isBetween(100L, 200L);
            }
        }
        finally
        {
            for (SortedSearch.Input input : inputs)
                input.segment().close();
        }
    }

    /**
     * All segments are needed for the first row, or a range is tested. The walk finds the page soon, so nothing is collected.
     */
    @Test
    public void testNothingIsCollectedBeforeACheapWalk() throws Exception
    {
        List<SortedSearch.Input> inputs = new ArrayList<>();
        int rows = 2000;
        int segments = 10;
        try
        {
            for (int input = 0; input < segments; input++)
            {
                String[] documents = new String[rows];
                for (int row = 0; row < rows; row++)
                    documents[row] = "{\"few\":" + row / 10 % 20 + ",\"many\":" + (row * segments + input) * 7919 % (rows * segments) + ",\"b\":" + row % 10 + '}';
                inputs.add(new SortedSearch.Input(open(new SegmentFiles(write(256, documents))), rows(rows), 0));
            }
            for (boolean isDescending : new boolean[]{ false, true })
            {
                SortedSearch search = new SortedSearch(inputs, "few", isDescending, List.of(SegmentCondition.anyOf("b", number(3))), null, 5);
                assertThat(search.search()).hasSize(5);
                assertThat(search.collected()).isZero();
                List<SegmentCondition> conditions = List.of(SegmentCondition.anyOf("b", number(3)), SegmentCondition.range("many", number(500), true, number(19_500), true));
                search = new SortedSearch(inputs, "many", isDescending, conditions, null, 10);
                assertThat(search.search()).hasSize(10);
                assertThat(search.collected()).isZero();
            }
        }
        finally
        {
            for (SortedSearch.Input input : inputs)
                input.segment().close();
        }
    }

    /**
     * The segments follow each other in the order. The first one has fewer matches than the page needs, and each of the others has enough for the rest.
     */
    @Test
    public void testCollectsInNoMoreSegmentsThanThePageNeeds() throws Exception
    {
        int rows = 2000;
        List<SortedSearch.Input> inputs = new ArrayList<>();
        try
        {
            for (int input = 0; input < 8; input++)
            {
                String[] documents = new String[rows];
                for (int row = 0; row < rows; row++)
                    documents[row] = "{\"a\":" + (input * rows + row) + ",\"b\":" + (row < (input == 0 ? 10 : 500)) + '}';
                inputs.add(new SortedSearch.Input(segment(documents), rows(rows), 0));
            }
            SortedSearch search = new SortedSearch(inputs, "a", false, List.of(SegmentCondition.anyOf("b", value("true"))), null, 25, SortedSearch.Way.COLUMN);
            assertThat(search.search()).extracting(hit -> hit.input * rows + hit.row).containsExactlyElementsOf(IntStream.concat(IntStream.range(0, 10), IntStream.range(rows, rows + 15)).boxed().collect(Collectors.toList()));
            assertThat(search.collected()).isEqualTo(510);
        }
        finally
        {
            for (SortedSearch.Input input : inputs)
                input.segment().close();
        }
    }

    /**
     * The first segment has the earliest dates, but at the same price the last segment has the first token.
     */
    @Test
    public void testManyKeysAreLookedUpWhereTheyAreNeeded() throws Exception
    {
        List<SortedSearch.Input> inputs = new ArrayList<>();
        try
        {
            for (int input = 0; input < 10; input++)
            {
                String[] documents = new String[256];
                long[] tokens = new long[documents.length];
                for (int row = 0; row < documents.length; row++)
                {
                    documents[row] = "{\"date\":" + (input * documents.length + row) + ",\"price\":" + row + ",\"group\":" + row % 10 + '}';
                    tokens[row] = 10L * row + 9 - input;
                }
                // no search has waited for them, or all would be asked at once
                inputs.add(new SortedSearch.Input(new SegmentReader(new SegmentFiles(write(256, documents)).forSearches()), rows(tokens), 0));
            }
            List<SegmentCondition> conditions = List.of(SegmentCondition.anyOf("group", IntStream.range(0, 9).mapToObj(SegmentTest::number).toArray(JsonValue[]::new)));
            for (SortedSearch.Way way : new SortedSearch.Way[]{ SortedSearch.Way.CHOOSE, SortedSearch.Way.COLUMN })
            {
                long[] steps = new long[2];
                SortedSearch dates = new SortedSearch(inputs, "date", false, conditions, null, 3, way, more -> steps[0] += more);
                SortedSearch prices = new SortedSearch(inputs, "price", false, conditions, null, 3, way, more -> steps[1] += more);
                assertThat(dates.search()).extracting(hit -> hit.input).containsExactly(0, 0, 0);
                assertThat(prices.search()).extracting(hit -> hit.input).containsExactly(9, 8, 7);
                assertThat(steps[0]).isLessThan(steps[1] / 2);
            }
        }
        finally
        {
            for (SortedSearch.Input input : inputs)
                input.segment().close();
        }
    }

    /**
     * The first segment has the whole page, so the keys of a long list need only be looked up there.
     */
    @Test
    public void testSortedPageWithManyKeysInDisjointSegments() throws Exception
    {
        assumeTrue(!isCached);
        List<SortedSearch.Input> inputs = new ArrayList<>();
        try
        {
            for (int input = 0; input < 10; input++)
            {
                String[] documents = new String[1000];
                for (int row = 0; row < documents.length; row++)
                    documents[row] = "{\"a\":" + (input * documents.length + row) + ",\"b\":" + row + '}';
                inputs.add(new SortedSearch.Input(segment(documents), rows(documents.length), 0));
            }
            SegmentCondition condition = SegmentCondition.anyOf("b", IntStream.range(0, 200).mapToObj(i -> number(i * 5)).toArray(JsonValue[]::new));
            AtomicLong steps = new AtomicLong();
            List<SortedSearch.Hit> page = new SortedSearch(inputs, "a", false, List.of(condition), null, 10, steps::addAndGet).search();
            assertThat(page).allMatch(hit -> hit.input == 0);
            assertEquals(IntStream.range(0, 10).map(i -> i * 5).boxed().collect(Collectors.toList()), rowsOf(page));
            assertThat(steps.get()).isLessThan(2L * SearchSteps.lookedUp(condition.lookups()));
        }
        finally
        {
            for (SortedSearch.Input input : inputs)
                input.segment().close();
        }
    }

    /**
     * The values of all segments alternate. A page needs about 170 tests if the matches are spread out.
     */
    @Test
    public void testSortedPageInOverlappingSegments() throws Exception
    {
        int segments = 10;
        int rows = 6800;
        int limit = 10;
        int[] group = new int[rows * segments];
        int[] band = new int[rows * segments];
        List<SortedSearch.Input> inputs = new ArrayList<>();
        try
        {
            for (int input = 0; input < segments; input++)
            {
                String[] documents = new String[rows];
                for (int row = 0; row < rows; row++)
                {
                    int value = row * segments + input;
                    group[value] = value % 17;
                    band[value] = value / 4000;
                    documents[row] = "{\"a\":" + value + ",\"group\":" + group[value] + ",\"band\":" + band[value] + '}';
                }
                inputs.add(new SortedSearch.Input(segment(documents), rows(rows), 0));
            }
            for (boolean isDescending : new boolean[]{ false, true })
            {
                for (boolean matchesLast : new boolean[]{ false, true })
                {
                    int[] values = matchesLast ? band : group;
                    int wanted = matchesLast && !isDescending ? 16 : 0;
                    SegmentCondition condition = SegmentCondition.anyOf(matchesLast ? "band" : "group", number(wanted));
                    List<Integer> matching = IntStream.range(0, values.length).filter(i -> values[i] == wanted).boxed()
                                                      .sorted(isDescending ? Comparator.reverseOrder() : Comparator.naturalOrder()).collect(Collectors.toList());
                    SortedSearch search = new SortedSearch(inputs, "a", isDescending, List.of(condition), null, limit);
                    assertThat(search.search()).extracting(hit -> hit.row * segments + hit.input).isEqualTo(matching.subList(0, limit));
                    if (matchesLast)
                    {
                        assertThat(search.tested()).isLessThanOrEqualTo(600);
                        assertThat(search.collected()).isPositive();
                    }
                    else
                    {
                        assertThat(search.tested()).isLessThanOrEqualTo(250);
                        SegmentCondition range = SegmentCondition.range("group", null, false, number(1), false);
                        SegmentCondition union = SegmentCondition.union(List.of(range, SegmentCondition.anyOf("group", number(17))));
                        SegmentCondition not = SegmentCondition.not(SegmentCondition.range("group", number(1), true, null, false));
                        for (SegmentCondition filter : List.of(range, union, not))
                        {
                            SortedSearch byRange = new SortedSearch(inputs, "a", isDescending, List.of(filter), null, limit);
                            assertThat(byRange.search()).extracting(hit -> hit.row * segments + hit.input).isEqualTo(matching.subList(0, limit));
                            assertThat(byRange.tested()).isLessThanOrEqualTo(250);
                        }
                    }
                }
            }
        }
        finally
        {
            for (SortedSearch.Input input : inputs)
                input.segment().close();
        }
    }

    /**
     * Two conditions match the same rows, or the rows that match are all at one end of the order.
     */
    @Test
    public void testSortWithLinkedConditions() throws Exception
    {
        List<SortedSearch.Input> inputs = new ArrayList<>();
        int rows = 2000;
        int segments = 10;
        try
        {
            for (int input = 0; input < segments; input++)
            {
                String[] documents = new String[rows];
                for (int row = 0; row < rows; row++)
                {
                    int value = (row * segments + input) * 7919 % (rows * segments);
                    // "same" and "again" always have the same value, and all rows that are waiting have a low one
                    documents[row] = "{\"a\":" + value + ",\"same\":" + row % 20 + ",\"again\":" + row % 20 + ",\"waiting\":" + (value < rows * segments / 2) + '}';
                }
                inputs.add(new SortedSearch.Input(open(new SegmentFiles(write(256, documents))), rows(rows), 0));
            }
            for (boolean isDescending : new boolean[]{ false, true })
            {
                List<SegmentCondition> linked = List.of(SegmentCondition.anyOf("same", number(3)), SegmentCondition.anyOf("again", number(3)));
                assertSortedPage(inputs, isDescending, linked, (row, value) -> row % 20 == 3, 2000, 1000);
                List<SegmentCondition> waiting = List.of(SegmentCondition.anyOf("waiting", value("true")));
                assertSortedPage(inputs, isDescending, waiting, (row, value) -> value < rows * segments / 2, 2000, rows * segments / 2);
            }
        }
        finally
        {
            for (SortedSearch.Input input : inputs)
                input.segment().close();
        }
    }

    /**
     * A range and a list match the rows at one end of the order. From the other end the walk has to give up.
     */
    @Test
    public void testSortedPagesWithMatchesAtOneEnd() throws Exception
    {
        int limit = 50;
        String[] documents = new String[240_000];
        int[] values = new int[documents.length];
        for (int row = 0; row < documents.length; row++)
        {
            int value = row * 7919 % documents.length;
            values[row] = value;
            documents[row] = "{\"a\":" + value + ",\"score\":" + value / 20 + ",\"group\":" + value / 1000 % 8 + '}';
        }
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            Comparator<Integer> byValue = Comparator.comparingInt(row -> values[row]);
            for (boolean matchesFirst : new boolean[]{ false, true })
            {
                for (boolean isDescending : new boolean[]{ false, true })
                {
                    // From the far end only 80 rows match before a gap, so the next page crosses it.
                    boolean high = isDescending == matchesFirst;
                    int from = high ? 12_000 - 1604 : 0;
                    int group = high ? 7 : 0;
                    List<SegmentCondition> conditions = List.of(SegmentCondition.range("score", number(from), true, number(from + 1604), false),
                                                                SegmentCondition.anyOf("group", number(group)));
                    List<Integer> matching = IntStream.range(0, documents.length)
                                                      .filter(row -> values[row] / 20 >= from && values[row] / 20 < from + 1604 && values[row] / 1000 % 8 == group)
                                                      .boxed().sorted(isDescending ? byValue.reversed() : byValue).collect(Collectors.toList());
                    SortedSearch.Start start = null;
                    for (int first = 0; first < 2 * limit; first += limit)
                    {
                        AtomicLong collected = new AtomicLong();
                        new SortedSearch(inputs, "a", isDescending, conditions, start, limit, SortedSearch.Way.COLUMN, collected::addAndGet).search();
                        AtomicLong steps = new AtomicLong();
                        SortedSearch search = new SortedSearch(inputs, "a", isDescending, conditions, start, limit, steps::addAndGet);
                        List<SortedSearch.Hit> page = search.search();
                        assertEquals(matching.subList(first, first + limit), rowsOf(page));
                        // the 251 tests would load about 100 pages of the scores, but the 32,000 rows of the range are in a few pages, so these are collected
                        if (matchesFirst)
                            assertThat(steps.get()).isLessThan(collected.get() / 3);
                        else
                        {
                            assertThat(search.tested()).isPositive();
                            assertThat(search.collected()).isPositive();
                            assertThat(steps.get()).isLessThanOrEqualTo(collected.get() * 3 / 2);
                        }
                        SortedSearch.Hit last = page.get(limit - 1);
                        start = SortedSearch.Start.after(last.value, last.row, ByteBufferUtil.bytes(last.row), null);
                    }
                }
            }
        }
    }

    /**
     * The rows of a list can come last in the order, or be spread over all of it.
     */
    @Test
    public void testSortedPageOfAListWithTheLastValues() throws Exception
    {
        String[] documents = new String[100_000];
        int[] values = new int[documents.length];
        for (int row = 0; row < documents.length; row++)
        {
            values[row] = row * 7919 % documents.length;
            documents[row] = "{\"a\":" + values[row] + ",\"group\":" + values[row] / 1000 + ",\"spread\":" + values[row] % 100 + '}';
        }
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            SortedSearch last = new SortedSearch(inputs, "a", false, List.of(SegmentCondition.anyOf("group", number(99))), null, 5);
            assertThat(last.search()).extracting(hit -> values[hit.row]).containsExactly(99_000, 99_001, 99_002, 99_003, 99_004);
            assertThat(last.collected()).isEqualTo(1000);
            // the walk would take longer than to collect so few rows
            assertThat(last.tested()).isZero();

            SortedSearch spread = new SortedSearch(inputs, "a", false, List.of(SegmentCondition.anyOf("spread", number(99))), null, 5);
            assertThat(spread.search()).extracting(hit -> values[hit.row]).containsExactly(99, 199, 299, 399, 499);
            assertThat(spread.tested()).isZero();
        }
    }

    /**
     * The first match comes later than expected, but the walk is allowed fewer tests than it costs to collect the rows.
     */
    @Test
    public void testSortedPageJustBehindAGap() throws Exception
    {
        String[] documents = new String[100_000];
        int[] values = new int[documents.length];
        for (int row = 0; row < documents.length; row++)
        {
            values[row] = row * 7919 % documents.length;
            documents[row] = "{\"a\":" + values[row] + ",\"group\":" + values[row] / 300 % 10 + '}';
        }
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            SortedSearch search = new SortedSearch(inputs, "a", false, List.of(SegmentCondition.anyOf("group", number(1))), null, 32);
            assertThat(search.search()).extracting(hit -> values[hit.row]).isEqualTo(IntStream.range(300, 332).boxed().collect(Collectors.toList()));
            assertThat(search.collected()).isZero();
        }
    }

    /**
     * The first rows of the range were replaced. To collect all rows of the range would cost much more than to go on.
     */
    @Test
    public void testSortedPageOfARangeBehindReplacedRows() throws Exception
    {
        String[] documents = IntStream.range(0, 40_000).mapToObj(row -> "{\"a\":" + row + '}').toArray(String[]::new);
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rowsFrom(300, rows(documents.length)), 0));
            SortedSearch search = new SortedSearch(inputs, "a", false, List.of(SegmentCondition.range("a", null, false, number(20_000), false)), null, 50);
            assertThat(rowsOf(search.search())).isEqualTo(IntStream.range(300, 350).boxed().collect(Collectors.toList()));
            assertThat(search.collected()).isZero();
        }
    }

    /**
     * All rows have the same first value, and the first ones by the second path were replaced. Without the walk on that path all rows are gone through.
     */
    @Test
    public void testSecondPathBehindReplacedRows() throws Exception
    {
        String[] documents = IntStream.range(0, 40_000).mapToObj(row -> "{\"group\":1,\"a\":" + row + '}').toArray(String[]::new);
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rowsFrom(2000, rows(documents.length)), 0));
            long[] steps = { 0 };
            SearchLimit work = count -> steps[0] += count;
            SortedFields fields = new SortedFields(JsonTableModel.byFields("\"group\": 1, \"a\": 1"), (input, row) -> null, work);
            SortedSearch search = new SortedSearch(inputs, "group", false, List.of(), null, 10, work);
            assertThat(rowsOf(search.search(fields))).isEqualTo(IntStream.range(2000, 2010).boxed().collect(Collectors.toList()));
            fields.finish();
            assertThat(steps[0]).isLessThan((long) documents.length * SearchSteps.ENTRY_OF_SEVERAL);
        }
    }

    /**
     * @return those of the rows from this one on, as the others were replaced
     */
    private static TableRows rowsFrom(int first, TableRows rows)
    {
        return new TableRows()
        {
            @Override
            public long token(int row) throws IOException
            {
                return rows.token(row);
            }

            @Override
            public ByteBuffer key(int row) throws IOException
            {
                return rows.key(row);
            }

            @Override
            public int firstRowAfter(long token, ByteBuffer key) throws IOException
            {
                return rows.firstRowAfter(token, key);
            }

            @Override
            public int withoutDead(int[] all, int size)
            {
                int left = 0;
                for (int i = 0; i < size; i++)
                {
                    if (all[i] >= first)
                        all[left++] = all[i];
                }
                return left;
            }
        };
    }

    /**
     * All rows have the same value. The first ones don't match, and the walk finds the whole page in the next batch.
     */
    @Test
    public void testSortedPageInLastBatchOfOneValue() throws Exception
    {
        int limit = 8;
        String[] documents = new String[4096];
        List<Integer> matching = new ArrayList<>();
        for (int row = 0; row < documents.length; row++)
        {
            boolean matches = row >= 24 && row < 24 + documents.length / 2;
            documents[row] = "{\"a\":1,\"b\":" + matches + '}';
            if (matches)
                matching.add(row);
        }
        try (SegmentReader segment = segment(documents))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            List<SegmentCondition> conditions = List.of(SegmentCondition.anyOf("b", value("true")));
            SortedSearch search = new SortedSearch(inputs, "a", false, conditions, null, limit);
            assertEquals(matching.subList(0, limit), rowsOf(search.search()));
            assertThat(search.collected()).isZero();
        }
    }

    /**
     * Only rows of the last value match. The walk gives up early even when a page starts among rows of that value.
     */
    @Test
    public void testSortedPagesWithManyRowsOfOneValue() throws Exception
    {
        int limit = 10;
        String[] documents = new String[32_000];
        for (int row = 0; row < documents.length; row++)
        {
            int value = row / 8000;
            documents[row] = "{\"a\":" + value + ",\"b\":" + (row % 4 == 3 ? value : -1) + '}';
        }
        try (SegmentReader segment = segment(documents))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            for (boolean isDescending : new boolean[]{ false, true })
            {
                int lastValue = isDescending ? 0 : 3;
                List<SegmentCondition> conditions = List.of(SegmentCondition.anyOf("b", number(lastValue)));
                List<Integer> expected = IntStream.range(0, documents.length).filter(row -> row / 8000 == lastValue && row % 4 == 3).boxed().collect(Collectors.toList());
                SortedSearch.Start start = null;
                for (int first = 0; first < 2 * limit; first += limit)
                {
                    SortedSearch search = new SortedSearch(inputs, "a", isDescending, conditions, start, limit);
                    List<SortedSearch.Hit> page = search.search();
                    assertEquals(expected.subList(first, first + limit), rowsOf(page));
                    assertThat(search.tested()).isLessThanOrEqualTo(500);
                    SortedSearch.Hit last = page.get(limit - 1);
                    start = SortedSearch.Start.after(last.value, last.row, ByteBufferUtil.bytes(last.row), null);
                }
            }
        }
    }

    /**
     * Few of the rows that come first match and many of the others, so the walk finds some of the page before it is given up.
     */
    @Test
    public void testWalkThatIsGivenUp() throws Exception
    {
        int rows = 3000;
        int givenUp = 0;
        for (int round = 0; round < 16; round++)
        {
            boolean isDescending = round % 2 == 0;
            int values = random.nextBoolean() ? 100_000 : 200;
            List<SortedSearch.Input> inputs = new ArrayList<>();
            // the input, the row, the value and the token of those that match
            List<long[]> matching = new ArrayList<>();
            try
            {
                for (int input = 0; input < 4; input++)
                {
                    String[] documents = new String[rows];
                    long[] tokens = new long[rows];
                    for (int row = 0; row < rows; row++)
                    {
                        tokens[row] = 4L * row + input;
                        // a few lack the path
                        int value = random.nextInt(rows) == 0 ? -1 : random.nextInt(values);
                        boolean isFirst = value < values / 2 != isDescending;
                        boolean isMatch = value < 0 || random.nextInt(isFirst ? 100 : 2) == 0;
                        documents[row] = "{" + (value < 0 ? "" : "\"a\":" + value + ',') + "\"b\":" + isMatch + '}';
                        if (isMatch)
                            matching.add(new long[]{ input, row, value, tokens[row] });
                    }
                    inputs.add(new SortedSearch.Input(open(new SegmentFiles(write(256, documents))), rows(tokens), 0));
                }
                Comparator<long[]> byValue = Comparator.comparingLong(hit -> hit[2]);
                List<String> expected = matching.stream().sorted((isDescending ? byValue.reversed() : byValue).thenComparingLong(hit -> hit[3]))
                                                .map(hit -> hit[0] + ", " + hit[1]).collect(Collectors.toList());
                int limit = 4 + random.nextInt(5);
                SortedSearch search = new SortedSearch(inputs, "a", isDescending, List.of(SegmentCondition.anyOf("b", value("true"))), null, limit);
                List<String> found = search.search().stream().map(hit -> hit.input + ", " + hit.row).collect(Collectors.toList());
                assertEquals("round " + round, expected.subList(0, limit), found);
                givenUp += search.tested() > 0 && search.collected() > 0 ? 1 : 0;
            }
            finally
            {
                for (SortedSearch.Input input : inputs)
                    input.segment().close();
            }
        }
        assertThat(givenUp).isPositive();
    }

    /**
     * The rows without a value come first. The filter doesn't fit when the walk is past them in some segments, and the rows are collected.
     */
    @Test
    public void testSortWithMissingValuesWhoseFilterDoesntFit() throws Exception
    {
        int rows = 8192;
        String[][] documents = new String[3][rows];
        for (int input = 0; input < documents.length; input++)
            Arrays.fill(documents[input], "{\"a\":" + (4 - input) + ",\"b\":[1]}");
        documents[0][0] = "{\"b\":[0]}";
        documents[0][1] = "{\"a\":1,\"b\":[1]}";
        documents[1][0] = "{\"b\":[1]}";
        try (SegmentReader first = segment(documents[0]); SegmentReader second = segment(documents[1]); SegmentReader third = segment(documents[2]))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(first, rows(rows), 0), new SortedSearch.Input(second, rows(rows), 0),
                                                      new SortedSearch.Input(third, rows(rows), 0));
            for (long bytes : new long[]{ 10_000, 2304 })
            {
                HeldBytes work = new HeldBytes(bytes);
                SegmentCondition condition = SegmentCondition.elementInRange("b", number(1), true, null, false, work);
                SortedSearch search = new SortedSearch(inputs, "a", false, List.of(condition), null, 3, work);
                assertThat(search.search()).as(bytes + " bytes").extracting(hit -> hit.input).containsExactly(1, 0, 2);
            }
        }
    }

    /**
     * The first value is that of many rows in one segment. The other segments only have later values, so the rows are tested in as few batches as without them.
     */
    @Test
    public void testBatchesOfTheFirstValueInOneOfManySegments() throws Exception
    {
        int[] batches = new int[2];
        for (int i = 0; i < batches.length; i++)
        {
            int[] batchesOfAll = new int[1];
            List<SortedSearch.Input> inputs = new ArrayList<>();
            try
            {
                for (int input = 0; input < (i == 0 ? 1 : 50); input++)
                {
                    String[] documents = new String[input == 0 ? 50_000 : 100];
                    for (int row = 0; row < documents.length; row++)
                        documents[row] = "{\"a\":" + input + ",\"b\":" + row % 20 + '}';
                    inputs.add(new SortedSearch.Input(segment(documents), rows(LongStream.range(0, documents.length).toArray(), batchesOfAll), 0));
                }
                SortedSearch search = new SortedSearch(inputs, "a", false, List.of(SegmentCondition.anyOf("b", number(3))), null, 10);
                assertThat(search.search()).extracting(hit -> hit.row).containsExactly(3, 23, 43, 63, 83, 103, 123, 143, 163, 183);
                assertThat(search.collected()).isZero();
                batches[i] = batchesOfAll[0];
            }
            finally
            {
                for (SortedSearch.Input input : inputs)
                    input.segment().close();
            }
        }
        assertThat(batches[1]).isLessThanOrEqualTo(batches[0] + 1);
    }

    /**
     * Each part of the filter has many rows of one group, and few of them are in its range, which is at the end of the order.
     */
    @Test
    public void testSortWithRangesInAUnion() throws Exception
    {
        int rows = 100_000;
        String[] documents = new String[rows];
        for (int row = 0; row < rows; row++)
            documents[row] = "{\"a\":" + row + ",\"group\":" + row % 10 + '}';
        try (SegmentReader segment = segment(documents))
        {
            List<SegmentCondition> parts = new ArrayList<>();
            for (int group = 0; group < 2; group++)
                parts.add(SegmentCondition.intersection(List.of(SegmentCondition.anyOf("group", number(group)), SegmentCondition.range("a", number(rows - 10_000), true, null, false)), PatternSearchTest.NO_LIMIT));
            SortedSearch search = new SortedSearch(List.of(new SortedSearch.Input(segment, rows(rows), 0)), "a", false, List.of(SegmentCondition.union(parts)), null, 4);
            assertThat(search.search()).extracting(hit -> hit.row).containsExactly(rows - 10_000, rows - 9999, rows - 9990, rows - 9989);
            assertThat(search.collected()).isPositive();
            assertThat(search.tested()).isLessThan(1500);
        }
    }

    /**
     * The first rows in the order are among the few that match, so a memtable finds the page with a test for each of its rows.
     */
    @Test
    public void testSortOfFirstRowsInMemory() throws Exception
    {
        MemorySegment segment = new MemorySegment(new OpOrder());
        for (int row = 0; row < 5000; row++)
            segment.add(ByteBufferUtil.bytes("{\"a\":" + row + ",\"b\":" + (row < 500) + '}'));
        MemorySearch search = new MemorySearch(List.of(new MemorySearch.Shard(segment, rows(5000))));
        List<SegmentCondition> conditions = List.of(SegmentCondition.anyOf("b", value("true")));
        long[] steps = new long[2];
        assertThat(search.page("a", false, conditions, null, 10, SortedSearch.Way.WALK, more -> steps[0] += more)).hasSize(10);
        assertThat(search.page("a", false, conditions, null, 10, more -> steps[1] += more)).extracting(hit -> hit.row).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        assertEquals(steps[0], steps[1]);
    }

    /**
     * One row matches of many with the same value, in a memtable.
     */
    @Test
    public void testSortOfOneRowOfALargeGroupInMemory() throws Exception
    {
        int rows = 16_384;
        MemorySegment segment = new MemorySegment(new OpOrder());
        for (int row = 0; row < rows; row++)
            segment.add(ByteBufferUtil.bytes("{\"a\":1,\"b\":" + (row == 7 ? 1 : 0) + '}'));
        MemorySearch search = new MemorySearch(List.of(new MemorySearch.Shard(segment, rows(rows))));
        List<SegmentCondition> conditions = List.of(SegmentCondition.anyOf("b", number(1)));
        // the walk needs a set of all rows for those without a value, which collecting doesn't
        assertThat(search.page("a", false, conditions, null, 32, new HeldBytes(1024))).extracting(hit -> hit.row).containsExactly(7);

        AtomicLong steps = new AtomicLong();
        assertThat(search.page("a", true, conditions, null, 32, steps::addAndGet)).extracting(hit -> hit.row).containsExactly(7);
        assertThat(steps.get()).isLessThan(rows / 10);
    }

    /**
     * The walk is given up among the many rows of the first value. The documents without the path come before it, or after all values.
     */
    @Test
    public void testWalkThatIsGivenUpInTheFirstValue() throws Exception
    {
        int rows = 3000;
        for (boolean isDescending : new boolean[]{ false, true })
        {
            int first = isDescending ? 1_000_000 : 0;
            List<SortedSearch.Input> inputs = new ArrayList<>();
            // the input, the row, the value or -1 if it lacks the path, and the token of those that match
            List<long[]> matching = new ArrayList<>();
            try
            {
                for (int input = 0; input < 2; input++)
                {
                    String[] documents = new String[rows];
                    long[] tokens = new long[rows];
                    for (int row = 0; row < rows; row++)
                    {
                        tokens[row] = 2L * row + input;
                        int value = row % 1000 == 7 ? -1 : row % 2 == 0 ? first : 1 + random.nextInt(100_000);
                        boolean isMatch = value != first || row % 100 == 50;
                        documents[row] = "{" + (value < 0 ? "" : "\"a\":" + value + ',') + "\"b\":" + isMatch + '}';
                        if (isMatch)
                            matching.add(new long[]{ input, row, value, tokens[row] });
                    }
                    inputs.add(new SortedSearch.Input(open(new SegmentFiles(write(256, documents))), rows(tokens), 0));
                }
                Comparator<long[]> byValue = Comparator.comparingLong(hit -> hit[2]);
                List<String> expected = matching.stream().sorted((isDescending ? byValue.reversed() : byValue).thenComparingLong(hit -> hit[3]))
                                                .map(hit -> hit[0] + ", " + hit[1]).collect(Collectors.toList());
                for (int limit : new int[]{ 30, 500 })
                {
                    List<String> found = new ArrayList<>();
                    SortedSearch.Start start = null;
                    List<SortedSearch.Hit> page;
                    do
                    {
                        SortedSearch search = new SortedSearch(inputs, "a", isDescending, List.of(SegmentCondition.anyOf("b", value("true"))), start, limit);
                        page = search.search();
                        if (start == null && limit == 30)
                            assertThat(search.tested() > 0 && search.collected() > 0).isTrue();
                        for (SortedSearch.Hit hit : page)
                        {
                            found.add(hit.input + ", " + hit.row);
                            start = SortedSearch.Start.after(hit.value, 2L * hit.row + hit.input, ByteBufferUtil.bytes(hit.row), null);
                        }
                    }
                    while (page.size() == limit && (limit == 500 || found.size() < 60));
                    assertEquals("descending: " + isDescending + ", pages of " + limit, limit == 500 ? expected : expected.subList(0, found.size()), found);
                }
            }
            finally
            {
                for (SortedSearch.Input input : inputs)
                    input.segment().close();
            }
        }
    }

    private void assertSortedPage(List<SortedSearch.Input> inputs, boolean isDescending, List<SegmentCondition> conditions, BiPredicate<Integer, Integer> filter, int maxTested,
                                  int maxCollected) throws IOException
    {
        List<Integer> expected = new ArrayList<>();
        int rows = inputs.get(0).segment().rowCount();
        for (int row = 0; row < rows * inputs.size(); row++)
        {
            int value = row * 7919 % (rows * inputs.size());
            if (filter.test(row / inputs.size(), value))
                expected.add(value);
        }
        expected.sort(isDescending ? Comparator.reverseOrder() : Comparator.naturalOrder());
        SortedSearch search = new SortedSearch(inputs, "a", isDescending, conditions, null, 20);
        List<Integer> found = search.search().stream().map(hit -> (hit.row * inputs.size() + hit.input) * 7919 % (rows * inputs.size())).collect(Collectors.toList());
        assertThat(found).isEqualTo(expected.subList(0, 20));
        assertThat(search.tested()).isLessThanOrEqualTo(maxTested);
        assertThat(search.collected()).isLessThanOrEqualTo(maxCollected);
    }

    private static String string(int value)
    {
        return String.format("\"s%05d\"", value);
    }

    private void assertSortedRange(List<SortedSearch.Input> inputs, MemorySearch memory, List<long[]> all, int values, boolean isOfStrings) throws Exception
    {
        // also ranges without a row, before and after all values, and the same path twice
        List<SegmentCondition> conditions = new ArrayList<>();
        List<IntPredicate> tests = new ArrayList<>();
        for (int i = 1 + random.nextInt(2); i > 0; i--)
        {
            int from = random.nextInt(values + 2) - 1;
            int to = random.nextInt(3) == 0 ? from : from + random.nextInt(values + 2);
            boolean hasFrom = random.nextInt(4) > 0;
            boolean hasTo = !hasFrom || random.nextInt(4) > 0;
            boolean includesFrom = random.nextBoolean();
            boolean includesTo = random.nextBoolean();
            conditions.add(SegmentCondition.range("a", hasFrom ? value(isOfStrings ? string(from) : "" + from) : null, includesFrom,
                                                  hasTo ? value(isOfStrings ? string(to) : "" + to) : null, includesTo));
            tests.add(value -> value >= 0 && (!hasFrom || (includesFrom ? value >= from : value > from)) && (!hasTo || (includesTo ? value <= to : value < to)));
        }
        if (conditions.size() == 2 && random.nextBoolean())
            conditions = new ArrayList<>(List.of(SegmentCondition.intersection(conditions, PatternSearchTest.NO_LIMIT)));
        int b = random.nextInt(6);
        if (b < 3)
            conditions.add(random.nextInt(conditions.size() + 1), SegmentCondition.anyOf("b", number(b)));

        for (boolean isDescending : new boolean[]{ false, true })
        {
            List<long[]> expected = new ArrayList<>();
            for (long[] hit : all)
            {
                if (tests.stream().allMatch(test -> test.test((int) hit[2])) && (b >= 3 || hit[3] == b))
                    expected.add(hit);
            }
            Comparator<long[]> byValue = Comparator.comparingLong(hit -> hit[2]);
            expected.sort((isDescending ? byValue.reversed() : byValue).thenComparingLong(hit -> hit[4]));
            for (SortedSearch.Way way : SortedSearch.Way.values())
            {
                for (boolean isInMemory : new boolean[]{ false, true })
                {
                    int limit = 1 + random.nextInt(random.nextBoolean() ? 5 : 2000);
                    List<String> found = new ArrayList<>();
                    SortedSearch.Start start = null;
                    List<SortedSearch.Hit> page;
                    do
                    {
                        page = isInMemory ? memory.page("a", isDescending, conditions, start, limit, way, steps -> {})
                                          : new SortedSearch(inputs, "a", isDescending, conditions, start, limit, way).search();
                        for (SortedSearch.Hit hit : page)
                        {
                            found.add(hit.input + ", " + hit.row);
                            start = SortedSearch.Start.after(hit.value, 2L * hit.row + hit.input, ByteBufferUtil.bytes(hit.row), null);
                        }
                    }
                    while (page.size() == limit && found.size() < 50);
                    List<String> asExpected = new ArrayList<>();
                    for (long[] hit : expected.subList(0, Math.min(expected.size(), found.size() < 50 ? expected.size() : found.size())))
                        asExpected.add(hit[0] + ", " + hit[1]);
                    assertEquals(way + (isInMemory ? " in memory" : ""), asExpected, found);
                }
            }
        }
    }

    /**
     * A page takes about as many tests as it has rows, wherever the range is among the values.
     */
    @Test
    public void testSortByThePathOfARangeWalksInIt() throws Exception
    {
        String[] documents = new String[20_000];
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (int row = 0; row < documents.length; row++)
        {
            documents[row] = "{\"a\":" + row * 7919L % documents.length + '}';
            memory.add(ByteBufferUtil.bytes(documents[row]));
        }
        MemorySearch inMemory = new MemorySearch(List.of(new MemorySearch.Shard(memory, rows(documents.length))));
        try (SegmentReader segment = segment(documents))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            for (int rowsInRange : new int[]{ 5, 100, 10_000 })
            {
                List<SegmentCondition> range = List.of(SegmentCondition.range("a", number(5000), true, number(5000 + rowsInRange), false));
                for (boolean isDescending : new boolean[]{ false, true })
                {
                    SortedSearch search = new SortedSearch(inputs, "a", isDescending, range, null, 20);
                    assertEquals(Math.min(20, rowsInRange), search.search().size());
                    assertTrue("Tested " + search.tested() + ", collected " + search.collected(), search.tested() + search.collected() <= 200);
                    long[] steps = new long[1];
                    assertEquals(Math.min(20, rowsInRange), inMemory.page("a", isDescending, range, null, 20, more -> steps[0] += more).size());
                    assertTrue("Steps " + steps[0], steps[0] < 20 * (SearchSteps.walked(100) + SearchSteps.ENTRY));
                }
            }
        }
    }

    /**
     * Documents without the path come first, and those of the kind all have it, or all but a few.
     */
    @Test
    public void testFirstPageOfOneKindInTheOrderOfItsPath() throws Exception
    {
        for (int lacking : new int[]{ 0, 3, 200 })
        {
            String[] documents = new String[20_000];
            int[] valueOf = new int[documents.length];
            List<Integer> expected = new ArrayList<>();
            for (int row = 0; row < documents.length; row++)
            {
                valueOf[row] = random.nextInt(1_000_000);
                boolean isWanted = random.nextInt(10) == 0;
                if (isWanted)
                    expected.add(row);
                if (isWanted && expected.size() % 10 == 0 && expected.size() / 10 <= lacking)
                    valueOf[row] = -1;
                documents[row] = "{\"kind\":\"" + (isWanted ? "wanted" : "k" + random.nextInt(3)) + '"' + (isWanted && valueOf[row] >= 0 ? ",\"a\":" + valueOf[row] : "") + '}';
            }
            expected.sort(Comparator.comparingInt(row -> valueOf[row]));
            try (SegmentReader segment = segment(documents))
            {
                List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
                SegmentCondition kind = SegmentCondition.anyOf("kind", value("\"wanted\""));
                SortedSearch search = new SortedSearch(inputs, "a", false, List.of(kind), null, 20, SortedSearch.Way.WALK);
                assertEquals(expected.subList(0, 20), rowsOf(search.search()));
                // not the rows of other kinds, and not all of this one
                assertTrue("Tested " + search.tested(), search.tested() < 600);

                List<Integer> withPath = new ArrayList<>(expected);
                withPath.removeIf(row -> valueOf[row] < 0);
                search = new SortedSearch(inputs, "a", false, List.of(kind, SegmentCondition.exists("a")), null, 20, SortedSearch.Way.WALK);
                assertEquals(withPath.subList(0, 20), rowsOf(search.search()));
                assertTrue("Tested " + search.tested(), search.tested() < 600);
            }
        }
    }

    /**
     * A document over a limit for writes has all of its keys. One over the wider limits is known not to have them.
     */
    @Test
    public void testDocumentsOverLimits() throws Exception
    {
        String large = "{\"a\":\"" + "x".repeat(4_000_000) + "\"}";
        String many = "{\"a\":[" + "0,".repeat(DocumentLimits.MOST_VALUES) + "1]}";
        String deep = "{\"b\":" + "{\"b\":".repeat(100) + "1" + "}".repeat(100) + '}';
        String longPath = "{\"" + "c".repeat(1001) + "\":1}";
        String whole = "{\"a\":[" + "0,".repeat(20_000) + "1],\"b\":" + "{\"b\":".repeat(90) + "1" + "}".repeat(90) + '}';
        String[] documents = { "{\"a\":1}", large, many, whole, deep, longPath, "{\"a\":" };
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (String document : documents)
            memory.add(ByteBufferUtil.bytes(document));
        assertArrayEquals(new int[]{ 1, 2, 4, 5 }, memory.notWhole());
        memory.discard();
        try (SegmentReader segment = segment(documents))
        {
            assertArrayEquals(new int[]{ 1, 2, 4, 5 }, segment.notWhole());
            assertEquals(6, segment.documents());
            assertRows(segment, SegmentCondition.anyOf("a", value("1")), 0, 3);
            assertRows(segment, SegmentCondition.exists("b" + ".b".repeat(90)), 3, 4);
            assertRows(segment, SegmentCondition.isDocument(), 0, 1, 2, 3, 4, 5);
        }
    }

    /**
     * The rows of the kind that lack the path are remembered if they are few, those of the part never.
     */
    @Test
    public void testFewRowsOfAFrequentValueLackThePath() throws Exception
    {
        SortedSearch.maxRowsWithUnknownPath = 0;
        for (int lacking : new int[]{ 0, 3, RowsWithoutPath.MAX_ROWS, RowsWithoutPath.MAX_ROWS + 1 })
        {
            String[] documents = new String[12_000];
            int[] valueOf = new int[documents.length];
            List<Integer> ofKind = new ArrayList<>();
            for (int row = 0; row < documents.length; row += 2)
                ofKind.add(row);
            Collections.shuffle(ofKind, random);
            Set<Integer> without = new HashSet<>(ofKind.subList(0, lacking));
            for (int row = 0; row < documents.length; row++)
            {
                valueOf[row] = row % 2 == 0 && !without.contains(row) || row % 100 == 1 ? random.nextInt(1000) : -1;
                documents[row] = "{\"kind\":" + row % 2 + ",\"part\":" + row % 3 + (valueOf[row] < 0 ? "" : ",\"a\":" + valueOf[row]) + '}';
            }
            SegmentCondition kind = SegmentCondition.anyOf("kind", value("0"));
            SegmentCondition part = SegmentCondition.anyOf("part", value("0"));
            for (List<SegmentCondition> filter : List.of(List.of(kind), List.of(kind, part)))
            {
                for (boolean isDescending : new boolean[]{ false, true })
                {
                    List<Integer> expected = new ArrayList<>();
                    for (int row = 0; row < documents.length; row += filter.size() == 1 ? 2 : 6)
                        expected.add(row);
                    Comparator<Integer> byValue = Comparator.comparingInt(row -> valueOf[row]);
                    expected.sort(isDescending ? byValue.reversed() : byValue);
                    try (SegmentReader segment = segment(documents))
                    {
                        List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
                        int limit = isDescending ? documents.length : lacking + 20;
                        int[] tested = new int[filter.size() + 2];
                        for (int i = 0; i < tested.length; i++)
                        {
                            SortedSearch search = new SortedSearch(inputs, "a", isDescending, filter, null, limit, SortedSearch.Way.WALK);
                            assertEquals(expected.subList(0, Math.min(limit, expected.size())), rowsOf(search.search()));
                            tested[i] = search.tested();
                            for (SortedSearch.UnknownRows rows : search.unknownRows())
                                rows.find();
                            if (i >= filter.size())
                                assertTrue(search.unknownRows().isEmpty());
                        }
                        // not the 2,000 rows of the part any more
                        if (filter.size() == 2 && lacking <= RowsWithoutPath.MAX_ROWS)
                            assertTrue(Arrays.toString(tested), tested[tested.length - 1] < tested[0] - 900);
                    }
                }
            }
        }
    }

    /**
     * The part is another one for each search, and nothing is known of it. The kind has few rows without the path, which is enough to know.
     */
    @Test
    public void testRememberedRowsOfOneConditionAreEnough() throws Exception
    {
        SortedSearch.maxRowsWithUnknownPath = 0;
        String[] documents = new String[20_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"kind\":" + row % 2 + ",\"part\":" + row % 200 / 2 % 10 + (row % 5000 == 0 || row % 2 == 1 ? "" : ",\"a\":" + row) + '}';
        SegmentCondition kind = SegmentCondition.anyOf("kind", value("0"));
        try (SegmentReader segment = segment(documents))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            SortedSearch first = new SortedSearch(inputs, "a", false, List.of(kind), null, 20, SortedSearch.Way.WALK);
            first.search();
            for (SortedSearch.UnknownRows rows : first.unknownRows())
                rows.find();
            for (int part = 0; part < 10; part++)
            {
                SortedSearch search = new SortedSearch(inputs, "a", false, List.of(kind, SegmentCondition.anyOf("part", value("" + part))), null, 20, SortedSearch.Way.WALK);
                List<Integer> expected = new ArrayList<>();
                for (int row = 0; row < documents.length; row += 5000)
                {
                    if (part == 0)
                        expected.add(row);
                }
                for (int row = 2 * part; expected.size() < 20; row += 20)
                {
                    if (row % 5000 != 0)
                        expected.add(row);
                }
                assertEquals(expected, rowsOf(search.search()));
                assertTrue("part " + part + ", tested " + search.tested(), search.unknownRows().isEmpty() && search.tested() < 300);
            }
        }
    }

    /**
     * The rows of a condition are kept by its id, so a field that it lacks would give the rows of another condition.
     */
    @Test
    public void testIdOfConditionHasEachField() throws Exception
    {
        Supplier<SegmentCondition> condition = () -> SegmentCondition.anyOf("a", number(1), number(2));
        HashCode id = condition.get().id();
        assertTrue(id != null);
        assertEquals(id, condition.get().id());
        // patterns are kept by an id of their own, and each member by its one, and listed rows aren't kept
        Set<String> others = new HashSet<>(List.of("pattern", "grams", "isLeftToDocuments", "walked", "members", "rows", "listsBySegment", "rowsByShard", "testsByShard"));
        // these don't change which rows of a segment are found
        others.addAll(List.of("work", "needsWholeValue", "isExact", "hasKnownDoubts", "wasSkipped", "id"));
        // the test of TextQuery looks at its definition
        others.add("text");
        for (Field field : SegmentCondition.class.getDeclaredFields())
        {
            if (Modifier.isStatic(field.getModifiers()) || others.remove(field.getName()))
                continue;
            SegmentCondition changed = condition.get();
            field.setAccessible(true);
            if (field.getType() == byte[].class)
                field.set(changed, new byte[]{ 1 });
            else if (field.getType() == SegmentCondition.Kind.class)
                field.set(changed, SegmentCondition.Kind.RANGE);
            else if (field.getName().equals("keys"))
                changed.keys.add(new byte[]{ 1 });
            else
                throw new AssertionError("Say here what " + field + " means for the rows that match");
            assertFalse("The id of a condition lacks " + field, id.equals(changed.id()));
        }
        assertEquals(Set.of(), others);
        assertFalse(id.equals(SegmentCondition.anyOf("b", number(1), number(2)).id()));
    }

    private static byte[] keyOf(String path, String value) throws Exception
    {
        return SegmentKeys.key(path, SegmentKeys.VALUE, Encodings.sortKey(value(value), SegmentKeys.MAX_STRING_BYTES));
    }

    /**
     * The rows of the value are open when it turns out that the key of the path can't be read.
     */
    @Test
    public void testNothingStaysOpenAfterDamage() throws Exception
    {
        String[] documents = new String[6000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + row + ",\"between\":" + row + ",\"kind\":" + row % 2 + '}';
        SegmentFiles files = new SegmentFiles(write(documents));
        byte[] path = SegmentKeys.prefix("a", SegmentKeys.PATH);
        byte[] kind = keyOf("kind", "0");
        Path keys = files.file(SegmentFiles.Component.KEYS).toPath();
        byte[] bytes = Files.readAllBytes(keys);
        try (SegmentReader segment = new SegmentReader(files))
        {
            int start = (int) segment.blockOf(path, path.length);
            assertTrue(start != segment.blockOf(kind, kind.length));
            Arrays.fill(bytes, start, start + 100, (byte) 0xFF);
            Files.write(keys, bytes);
            long used = BufferPools.forNetworking().usedSizeInBytes();
            assertThatThrownBy(() -> RowsWithoutPath.find(segment, kind, path)).isInstanceOf(CorruptSSTableException.class);
            assertEquals(files.file(SegmentFiles.Component.KEYS).toString(), segment.damage().file.toString());
            assertEquals(used, BufferPools.forNetworking().usedSizeInBytes());
        }
    }

    @Test
    public void testSumsTellWhetherAllRowsHaveThePath() throws Exception
    {
        String[] documents = new String[9000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = kindOf(row, row % 3 != 2);
        assertWithinPath(true, documents);

        // one of the kinds lacks it once, then a row of the other kind has it instead, so that the numbers are the same
        documents[4500] = kindOf(4500, false);
        assertWithinPath(false, documents);
        documents[4502] = kindOf(4502, true);
        assertWithinPath(false, documents);
    }

    /**
     * Three kinds of documents, of which the first two should have the path.
     */
    private static String kindOf(int row, boolean hasPath)
    {
        return "{\"kind\":" + row % 3 + (row % 3 == 2 ? "" : ",\"same\":1") + (hasPath ? ",\"a\":" + row : "") + '}';
    }

    private void assertWithinPath(boolean isWithin, String[] documents) throws Exception
    {
        byte[] path = SegmentKeys.prefix("a", SegmentKeys.PATH);
        try (SegmentReader segment = segment(documents); SegmentCursor cursor = segment.cursor())
        {
            assertTrue(cursor.find(path, path.length));
            try (KeyRows rows = new KeyRows(cursor, segment.rowCount());
                 SegmentMatches first = new SegmentMatches(segment, SegmentCondition.anyOf("kind", value("0")), cursor);
                 SegmentMatches both = new SegmentMatches(segment, SegmentCondition.anyOf("kind", value("0"), value("1")), cursor);
                 SegmentMatches last = new SegmentMatches(segment, SegmentCondition.anyOf("kind", value("1"), value("2")), cursor);
                 SegmentMatches same = new SegmentMatches(segment, SegmentCondition.exists("same"), cursor))
            {
                assertEquals(isWithin, first.areWithin(rows, cursor));
                assertEquals(isWithin, both.areWithin(rows, cursor));
                assertEquals(isWithin, same.areWithin(rows, cursor));
                assertFalse(last.areWithin(rows, cursor));
            }
        }
    }

    static List<Integer> rowsOf(List<SortedSearch.Hit> hits)
    {
        return hits.stream().map(hit -> hit.row).collect(Collectors.toList());
    }

    @Test
    public void testPositionsOfArrays() throws Exception
    {
        String[] documents = new String[3000];
        int[] valueOf = new int[documents.length];
        for (int row = 0; row < documents.length; row++)
        {
            valueOf[row] = random.nextInt(4) == 0 ? -1 : random.nextInt(2000);
            documents[row] = valueOf[row] < 0 ? "{\"few\":" + row % 100 + '}' : "{\"few\":" + row % 100 + ",\"a\":[{\"b\":" + valueOf[row] + "}]}";
        }
        try (SegmentReader segment = open(new SegmentFiles(write(256, documents))))
        {
            List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
            for (SortedSearch.Way way : new SortedSearch.Way[]{ SortedSearch.Way.WALK, SortedSearch.Way.COLUMN })
            {
                for (boolean isDescending : new boolean[]{ false, true })
                {
                    List<Integer> expected = new ArrayList<>();
                    for (int row = 7; row < documents.length; row += 100)
                        expected.add(row);
                    Comparator<Integer> order = Comparator.comparingInt(row -> valueOf[row]);
                    expected.sort(isDescending ? order.reversed() : order);
                    List<Integer> page = new ArrayList<>();
                    for (SortedSearch.Hit hit : new SortedSearch(inputs, "a.&0.b", isDescending, List.of(SegmentCondition.anyOf("few", value("7"))), null, 100, way).search())
                        page.add(hit.row);
                    assertEquals(expected, page);
                }
            }
            List<Integer> inRange = new ArrayList<>();
            for (int row = 0; row < documents.length; row++)
            {
                if (valueOf[row] >= 500)
                    inRange.add(row);
            }
            assertRows(segment, SegmentCondition.range("a.&0.b", value("500"), true, null, false), inRange.stream().mapToInt(row -> row).toArray());
        }
    }

    @Test
    public void testPageFullBeforeAFrequentValue() throws Exception
    {
        assumeTrue(compression == null && !isCached);
        String[] documents = new String[1000];
        Arrays.fill(documents, "{\"a\":2}");
        Arrays.fill(documents, 0, 4, "{\"a\":1}");
        try (SegmentReader segment = new SegmentReader(new SegmentFiles(write(documents))))
        {
            long used = BufferPools.forNetworking().usedSizeInBytes();
            SortedSearch.Input input = new SortedSearch.Input(segment, rows(documents.length), 0);
            SortedSearch search = new SortedSearch(List.of(input), "a", false, List.of(), null, 4, SortedSearch.Way.WALK);
            assertThat(search.search()).extracting(hit -> hit.row).containsExactly(0, 1, 2, 3);
            assertEquals(used, BufferPools.forNetworking().usedSizeInBytes());
        }
    }

    /**
     * The rows of each value are in all segments, and the page needs only those with the lowest tokens.
     */
    @Test
    public void testPageOfAFrequentValueTestsFewRows() throws Exception
    {
        int segments = 100;
        int rowCount = 300;
        List<SortedSearch.Input> inputs = new ArrayList<>();
        List<long[]> expected = new ArrayList<>();
        try
        {
            for (int input = 0; input < segments; input++)
            {
                String[] documents = new String[rowCount];
                long[] tokens = new long[rowCount];
                for (int row = 0; row < rowCount; row++)
                {
                    int value = random.nextInt(2);
                    boolean isWanted = random.nextInt(10) == 0;
                    documents[row] = "{\"a\":" + value + ",\"wanted\":" + isWanted + '}';
                    // no token is in two segments
                    tokens[row] = (row == 0 ? input : tokens[row - 1]) + segments * (1 + random.nextInt(10));
                    if (value == 1 && isWanted)
                        expected.add(new long[]{ tokens[row], input, row });
                }
                inputs.add(new SortedSearch.Input(segment(documents), rows(tokens), 0));
            }
            expected.sort(Comparator.comparingLong(hit -> hit[0]));

            SortedSearch.Start start = null;
            for (int page = 0; page < 3; page++)
            {
                SortedSearch search = new SortedSearch(inputs, "a", true, List.of(SegmentCondition.anyOf("wanted", value("true"))), start, 20, SortedSearch.Way.WALK);
                List<SortedSearch.Hit> hits = search.search();
                assertEquals(20, hits.size());
                for (int i = 0; i < 20; i++)
                {
                    long[] hit = expected.get(page * 20 + i);
                    assertEquals(hit[1], hits.get(i).input);
                    assertEquals(hit[2], hits.get(i).row);
                }
                // 200 are needed, and each segment tests some before it knows of the others
                assertTrue("Tested " + search.tested(), search.tested() < 800);
                SortedSearch.Hit last = hits.get(19);
                TableRows rows = inputs.get(last.input).tableRows();
                start = SortedSearch.Start.after(last.value, rows.token(last.row), rows.key(last.row), null);
            }
        }
        finally
        {
            for (SortedSearch.Input input : inputs)
                input.segment().close();
        }
    }

    @Test
    public void testLongNames() throws Exception
    {
        // in UTF-8 up to three bytes a letter, longer than what a merge reserves for a key
        for (int length : new int[]{ 600, 670, 700, 990 })
        {
            String name = "\u754c".repeat(length);
            String document = "{\"a\":1,\"" + name + "\":2,\"" + name + "b\":[3,\"" + "x".repeat(3000) + "\"]}";
            try (SegmentReader segment = segment("{\"a\":1}", document))
            {
                assertRows(segment, SegmentCondition.exists(name), 1);
                assertRows(segment, SegmentCondition.anyOf(name, value("2")), 1);
                assertRows(segment, SegmentCondition.anyOf(name + 'b', value("3")), 1);
                assertRows(segment, SegmentCondition.exists("a"), 0, 1);
            }
        }
    }

    /**
     * Deletions are rows without a document. They take no space for the paths of the others.
     */
    @Test
    public void testFewDocuments() throws Exception
    {
        String[] documents = new String[1000];
        String[] withDeletions = new String[100 * documents.length];
        for (int i = 0; i < documents.length; i++)
        {
            documents[i] = "{\"a\":" + random.nextInt(100_000) + ",\"b\":" + i % 7 + ",\"c\":1}";
            withDeletions[100 * i + random.nextInt(100)] = documents[i];
        }
        File dense = write(documents);
        File sparse = write(withDeletions);
        assertTrue(new SegmentFiles(sparse).bytes() < 2 * new SegmentFiles(dense).bytes());
        try (SegmentReader left = open(new SegmentFiles(dense)); SegmentReader right = open(new SegmentFiles(sparse)))
        {
            for (boolean isDescending : new boolean[]{ false, true })
            {
                for (SortedSearch.Way way : new SortedSearch.Way[]{ SortedSearch.Way.WALK, SortedSearch.Way.COLUMN })
                    assertEquals(firstDocuments(left, documents, isDescending, way), firstDocuments(right, withDeletions, isDescending, way));
            }
        }
    }

    /**
     * Each path is in 17 documents, however many the segment has.
     */
    @Test
    public void testManyRarePaths() throws Exception
    {
        long[] bytes = new long[2];
        for (int size = 0; size < 2; size++)
        {
            String[] documents = new String[size == 0 ? 6800 : 27_200];
            for (int row = 0; row < documents.length; row += 2)
                documents[row] = "{\"a" + row / 34 + "\":" + row + '}';
            SegmentFiles files = new SegmentFiles(write(documents));
            bytes[size] = files.bytes();
        }
        // 4 times as many documents
        assertTrue(bytes[1] < 5 * bytes[0]);
    }

    private static List<String> firstDocuments(SegmentReader segment, String[] documents, boolean isDescending, SortedSearch.Way way) throws IOException
    {
        List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(documents.length), 0));
        List<SegmentCondition> conditions = List.of(SegmentCondition.exists("b"));
        return rowsOf(new SortedSearch(inputs, "a", isDescending, conditions, null, 50, way).search()).stream().map(row -> documents[row]).collect(Collectors.toList());
    }

    /**
     * Two segments, each with a path in some rows only, one or many values, and rows without a document.
     */
    @Test
    public void testSortAndRangeOnPathsOfAnyShare() throws Exception
    {
        // of 100 rows; -1 for up to 18 rows in all
        int[] documentShares = { 100, 95, 40, 10, 2 };
        int[] pathShares = { -1, 2, 10, 40, 60, 100 };
        for (int round = 0; round < 61; round++)
        {
            List<String[]> documents = new ArrayList<>();
            List<SortedSearch.Input> inputs = new ArrayList<>();
            // the input, the row, the value or -1, and the token
            List<long[]> all = new ArrayList<>();
            int values = random.nextInt(3) == 0 ? 1 : 1 + random.nextInt(random.nextBoolean() ? 5 : 3000);
            try
            {
                for (int input = 0; input < 2; input++)
                {
                    // the first rows of blocks are beside a list from about 10,000 rows on
                    String[] ofInput = new String[round == 60 ? 60_000 : 1 + random.nextInt(4000)];
                    int documentShare = documentShares[random.nextInt(documentShares.length)];
                    int pathShare = pathShares[random.nextInt(pathShares.length)];
                    if (round == 60)
                    {
                        documentShare = 95;
                        pathShare = 40;
                    }
                    int left = 1 + random.nextInt(18);
                    long[] tokens = new long[ofInput.length];
                    for (int row = 0; row < ofInput.length; row++)
                    {
                        tokens[row] = 2L * row + input;
                        if (random.nextInt(100) >= documentShare)
                            continue;
                        boolean hasPath = pathShare < 0 ? left > 0 && random.nextInt(20) == 0 : random.nextInt(100) < pathShare;
                        left -= hasPath ? 1 : 0;
                        int value = hasPath ? random.nextInt(values) : -1;
                        ofInput[row] = hasPath ? "{\"b\":1,\"a\":" + value + '}' : "{\"b\":1}";
                        all.add(new long[]{ input, row, value, tokens[row] });
                    }
                    documents.add(ofInput);
                    // small blocks, so that a range is in many
                    inputs.add(new SortedSearch.Input(open(new SegmentFiles(write(256, ofInput))), rows(tokens), 0));
                }
                assertPages(inputs, all);
                assertRanges(inputs, all, random.nextInt(values), round == 60 ? 1000 : 1);
            }
            finally
            {
                for (SortedSearch.Input input : inputs)
                    input.segment().close();
            }
        }
    }

    private void assertPages(List<SortedSearch.Input> inputs, List<long[]> all) throws IOException
    {
        for (boolean isDescending : new boolean[]{ false, true })
        {
            // rows with one value are always in the order of their tokens
            Comparator<long[]> byValue = Comparator.comparingLong(hit -> hit[2]);
            all.sort((isDescending ? byValue.reversed() : byValue).thenComparingLong(hit -> hit[3]));
            for (SortedSearch.Way way : new SortedSearch.Way[]{ SortedSearch.Way.WALK, SortedSearch.Way.COLUMN })
            {
                int limit = 1 + random.nextInt(300);
                int from = 0;
                SortedSearch.Start start = null;
                // the first pages, and one from anywhere
                for (int page = 0; page < 3; page++)
                {
                    List<String> expected = new ArrayList<>();
                    for (long[] hit : all.subList(from, Math.min(all.size(), from + limit)))
                        expected.add(hit[0] + ", " + hit[1]);
                    List<String> found = new ArrayList<>();
                    for (SortedSearch.Hit hit : new SortedSearch(inputs, "a", isDescending, List.of(SegmentCondition.exists("b")), start, limit, way).search())
                        found.add(hit.input + ", " + hit.row);
                    assertEquals(expected, found);
                    if (all.isEmpty())
                        return;
                    int last = page == 0 ? Math.min(all.size(), limit) - 1 : random.nextInt(all.size());
                    long[] hit = all.get(last);
                    byte[] value = hit[2] < 0 ? null : SegmentKeys.typedValue(number(hit[2]));
                    start = SortedSearch.Start.after(value, hit[3], ByteBufferUtil.bytes((int) hit[1]), null);
                    from = last + 1;
                }
            }
        }
    }

    /**
     * The rows of a filter are counted to choose the way of a search, so they aren't left to a condition for the number of its keys if they are many.
     */
    @Test
    public void testManyKeysBesideManyRows() throws Exception
    {
        String[] documents = new String[1200];
        for (int i = 0; i < documents.length; i++)
            documents[i] = "{\"a\": 1, \"b\": " + i + '}';
        // a list has at most 1,000 values, so these are 20 of them in an $or
        List<SegmentCondition> lists = new ArrayList<>();
        for (int i = 0; i < 20; i++)
        {
            JsonValue[] values = new JsonValue[1000];
            for (int j = 0; j < values.length; j++)
                values[j] = number(documents.length - 10 + 1000 * i + j);
            lists.add(SegmentCondition.anyOf("b", values));
        }
        List<SegmentCondition> conditions = List.of(SegmentCondition.anyOf("a", number(1)), SegmentCondition.union(lists));

        MemorySegment memory = new MemorySegment(new OpOrder());
        for (String document : documents)
            memory.add(ByteBufferUtil.bytes(document));
        MemorySearch.Shard shard = new MemorySearch.Shard(memory, rows(documents.length));
        assertEquals(10, shard.rows(conditions, false, steps -> {}).size());
        try (SegmentReader segment = segment(documents);
             RowTests tests = new RowTests(segment, rows(documents.length), conditions, null, steps -> {}))
        {
            assertEquals(10, tests.count(), 0);
        }
    }

    interface CountedSearch
    {
        void run(SearchLimit work) throws IOException;
    }

    /**
     * @param minSteps that the search takes. It ends when a limit below that is reached
     */
    static void assertCounted(int minSteps, CountedSearch search) throws IOException
    {
        long[] spent = new long[1];
        search.run(steps -> spent[0] += steps);
        assertTrue("only " + spent[0] + " steps", spent[0] >= minSteps);
        long[] left = { minSteps - 1 };
        assertThrows(IllegalStateException.class, () -> search.run(steps -> {
            left[0] -= steps;
            if (left[0] < 0)
                throw new IllegalStateException("over the limit");
        }));
    }

    /**
     * A few values have most rows, others few. All of them are in one block, so nothing about it tells how many rows a range has.
     */
    @Test
    public void testRangesOfFewValues() throws Exception
    {
        int count = 9000;
        int[] stock = new int[count];
        String[] documents = new String[count];
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (int row = 0; row < count; row++)
        {
            // 0 for a tenth, 7 for a few, and some without the path
            stock[row] = row % 100 == 99 ? -1 : row % 10 == 0 ? 0 : row % 900 == 5 ? 7 : 1 + row % 3;
            documents[row] = stock[row] < 0 ? "{\"b\": 1}" : "{\"a\": " + stock[row] + ", \"b\": " + row % 5 + '}';
            memory.add(ByteBufferUtil.bytes(documents[row]));
        }
        try (SegmentReader segment = segment(documents))
        {
            for (int[] range : new int[][]{ { 1, 9 }, { 0, 9 }, { 1, 1 }, { 2, 3 }, { 7, 7 }, { 4, 6 }, { 8, 9 } })
            {
                SegmentCondition condition = SegmentCondition.range("a", number(range[0]), true, number(range[1]), true);
                assertRowsAndMemory(segment, memory, List.of(condition), row -> stock[row] >= range[0] && stock[row] <= range[1]);
                assertRowsAndMemory(segment, memory, List.of(condition, SegmentCondition.anyOf("b", number(2))), row -> stock[row] >= range[0] && stock[row] <= range[1] && row % 5 == 2);
            }
            assertRowsAndMemory(segment, memory, List.of(SegmentCondition.range("a", number(0), false, null, false), SegmentCondition.range("a", null, false, number(3), false)),
                                row -> stock[row] == 1 || stock[row] == 2);
        }
    }

    /**
     * Most rows have one of a few low numbers. A range can start among them, in the gap or among the rare numbers.
     */
    @Test
    public void testRangeSizesOfFrequentAndRareNumbers() throws Exception
    {
        int[] numbers = new int[30_000];
        Arrays.setAll(numbers, row -> row < 24_000 ? row % 8 : 1000 + row - 24_000);
        String[] documents = new String[numbers.length];
        Arrays.setAll(documents, row -> "{\"a\":" + numbers[row] + '}');
        SegmentFiles files = new SegmentFiles(write(documents));
        try (SegmentReader segment = open(files))
        {
            assertRangeSize(segment, SegmentCondition.range("a", number(6000), true, number(4), true), row -> false);
            assertRangeSize(segment, SegmentCondition.range("a", number(4), true, number(4), false), row -> false);
            assertRangeSize(segment, SegmentCondition.range("a", number(4), false, number(4), true), row -> false);
            for (int from : new int[]{ 4, 500, 2100 })
            {
                for (boolean inclusive : new boolean[]{ false, true })
                {
                    SegmentCondition range = SegmentCondition.range("a", number(from), inclusive, number(6000), inclusive);
                    assertRangeSize(segment, range, row -> inclusive ? numbers[row] >= from && numbers[row] <= 6000
                                                                    : numbers[row] > from && numbers[row] < 6000);
                }
            }
        }
        SegmentFiles output = new SegmentFiles(directory());
        rewrite(files, output);
        try (SegmentReader segment = open(output))
        {
            assertRangeSize(segment, SegmentCondition.range("a", number(2100), true, null, false), row -> numbers[row] >= 2100);
        }
    }

    /**
     * A path with keys for patterns has several types of values. A range of numbers excludes those inside arrays.
     */
    @Test
    public void testRangeSizesOfMixedTypes() throws Exception
    {
        List<String> documents = new ArrayList<>();
        BitSet numbers = new BitSet();
        BitSet strings = new BitSet();
        for (int i = 0; i < 4000; i++)
        {
            boolean inRange = i >= 1 && i < 3500;
            numbers.set(documents.size(), inRange);
            documents.add("{\"a\":" + i + '}');
            strings.set(documents.size(), inRange);
            documents.add("{\"a\":" + string(i) + '}');
            Collections.addAll(documents, "{\"a\":[" + i + ",1]}", "{\"a\":true}", "{\"a\":false}", "{\"a\":null}");
        }
        SegmentFiles files = new SegmentFiles(write(compression, 1024, Set.of("a"), documents.toArray(new String[0])));
        try (SegmentReader segment = open(files))
        {
            assertRangeSize(segment, SegmentCondition.range("a", number(1), true, number(3500), false), numbers::get);
            assertRangeSize(segment, SegmentCondition.range("a", value(string(1)), true, value(string(3500)), false), strings::get);
        }
    }

    /**
     * A path of long strings starts after another path in a block. The ends of the ranges include every block boundary.
     */
    @Test
    public void testRangeSizesOfLongStrings() throws Exception
    {
        for (int values : new int[]{ 128, 1024, 4096 })
        {
            String suffix = "x".repeat(values == 128 ? 100 : 300);
            String[] strings = new String[4096];
            Arrays.setAll(strings, row -> (10_000 + row % values) + suffix);
            String[] documents = new String[strings.length];
            Arrays.setAll(documents, row -> "{\"a\":" + row % 256 + ",\"b\":\"" + strings[row] + "\"}");
            try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
            {
                SegmentCondition range = SegmentCondition.range("b", value("\"10020\""), true, value("\"10090\""), false);
                assertRangeSize(segment, range, row -> strings[row].compareTo("10020") >= 0 && strings[row].compareTo("10090") < 0);
                if (values == 128)
                {
                    for (int i = 0; i < values; i++)
                    {
                        String end = strings[i];
                        assertRangeSize(segment, SegmentCondition.range("b", null, false, value('"' + end + '"'), false),
                                        row -> strings[row].compareTo(end) < 0);
                        assertRangeSize(segment, SegmentCondition.range("b", value('"' + end + "y\""), true, null, false),
                                        row -> strings[row].compareTo(end) > 0);
                    }
                }
            }
        }
    }

    private static void assertRangeSize(SegmentReader segment, SegmentCondition range, IntPredicate isExpected) throws IOException
    {
        int[] expected = IntStream.range(0, segment.rowCount()).filter(isExpected).toArray();
        try (RowTests tests = new RowTests(segment, rows(segment.rowCount()), List.of(range), null, steps -> {}))
        {
            assertEquals(expected.length, tests.count(), 0);
            int[] rows = IntStream.range(0, segment.rowCount()).toArray();
            assertArrayEquals(expected, Arrays.copyOf(rows, tests.filter(rows, rows.length)));
        }
    }

    /**
     * A few values have most rows. In either order of the conditions only the rows of the shorter list need to be tested.
     */
    @Test
    public void testWideRangeWithFewCandidates() throws Exception
    {
        int inRange = 180_000;
        String[] documents = new String[200_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + (row < inRange ? row % 500 : row) + (row % 400 == 0 ? ",\"b\":1}" : "}");
        int[] expected = IntStream.range(0, inRange).filter(row -> row % 400 == 0).toArray();
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
        {
            SegmentCondition range = SegmentCondition.range("a", number(0), true, number(500), false);
            SegmentCondition few = SegmentCondition.exists("b");
            TableRows rows = rows(documents.length);
            AtomicLong first = new AtomicLong();
            AtomicLong last = new AtomicLong();
            assertArrayEquals(expected, foundRows(segment, rows, List.of(range, few), 0, documents.length, first::addAndGet));
            assertArrayEquals(expected, foundRows(segment, rows, List.of(few, range), 0, documents.length, last::addAndGet));
            assertThat(Math.max(first.get(), last.get())).isLessThan(inRange / 10L);
            assertThat(last.get()).isBetween(first.get() * 9 / 10, first.get() * 11 / 10);
        }
    }

    /**
     * A page takes a few thousand tests of rows from a list, far fewer than there are rows in the range.
     */
    @Test
    public void testPageOfAListAndARange() throws Exception
    {
        int inRange = 64_000;
        String[] documents = new String[8 * inRange];
        List<Integer> expected = new ArrayList<>();
        for (int row = 0; row < documents.length; row++)
        {
            int a = row % 8 == 0 ? row / 8 % 2000 : 2000;
            boolean hasB = row % 8 == 1 || row % 800 == 0;
            documents[row] = "{\"a\":" + a + (hasB ? ",\"b\":1}" : "}");
            if (hasB && a < 2000 && expected.size() < 25)
                expected.add(row);
        }
        List<SegmentCondition> conditions = List.of(SegmentCondition.exists("b"), SegmentCondition.range("a", number(0), true, number(2000), false));
        AtomicLong steps = new AtomicLong();
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents)));
             RowSearch search = RowSearch.open(segment, rows(documents.length), conditions, new int[]{ 0, documents.length }, false, steps::addAndGet))
        {
            List<Integer> page = new ArrayList<>();
            while (page.size() < 25)
            {
                int[] found = new int[25 - page.size()];
                int count = search.next(found);
                assertThat(count).isPositive();
                for (int i = 0; i < count; i++)
                    page.add(found[i]);
            }
            assertEquals(expected, page);
            assertThat(steps.get()).isLessThan(inRange / 3L);
        }
    }

    private static SearchLimit holding(Set<Object> parts, AtomicLong steps)
    {
        return new SearchLimit()
        {
            @Override
            public void spend(int spent)
            {
                steps.addAndGet(spent);
            }

            @Override
            public boolean tryHold(Object segment, Object part, long bytes)
            {
                parts.add(part);
                return true;
            }
        };
    }

    /**
     * A page would walk along the rows, but only few of them are in both ranges. When the walk ends, the rows of the first one are collected. The other one has five times as
     * many, so these are tested by their ranks.
     */
    @Test
    public void testWalkThroughTwoRangesWithFewCommonRows() throws Exception
    {
        String[] documents = new String[20_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + (row % 10 == 0 ? row : 100_000 + row) + ",\"b\":" + (row % 2 == 1 || row % 1000 == 0 ? row : 100_000 + row) + '}';
        Set<Object> collected = new HashSet<>();
        SearchLimit limit = holding(collected, new AtomicLong());
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
        {
            SegmentCondition both = SegmentCondition.intersection(List.of(SegmentCondition.range("a", number(0), true, number(100_000), false, limit),
                                                                          SegmentCondition.range("b", number(0), true, number(100_000), false, limit)), limit);
            assertArrayEquals(IntStream.range(0, 20).map(i -> 1000 * i).toArray(), foundRows(segment, rows(documents.length), List.of(both), 0, documents.length, limit));
            assertThat(collected).hasSize(1);
        }
    }

    /**
     * Of 65,536 rows each range has 5,160 or 5,161. The estimate for a page of 64 goes from just over the size of
     * both ranges together to just under it. The two ranges have the same rows, so the page fills at once.
     */
    @Test
    public void testStepsOfAPageOfTwoRanges() throws Exception
    {
        String[] documents = new String[65_536];
        Arrays.setAll(documents, row -> "{\"a\":" + row + ",\"b\":" + row + '}');
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
        {
            // Two passes over candidates and one over ranks. The last batch can go past the end of the page.
            long perRow = 3L * SearchSteps.ENTRY_OF_SEVERAL;
            assertThat(stepsOfPage(segment, 5160, 64)).isLessThan(2 * 64 * perRow);
            assertThat(stepsOfPage(segment, 5161, 64)).isBetween(64 * perRow, 2 * 64 * perRow);
            // The first range is still walked beyond an eighth of its rows.
            assertThat(stepsOfPage(segment, 5161, 700)).isBetween(700 * perRow, 2 * 700 * perRow);
        }
    }

    private long stepsOfPage(SegmentReader segment, int end, int size) throws IOException
    {
        AtomicLong steps = new AtomicLong();
        Set<Object> collected = new HashSet<>();
        SearchLimit work = holding(collected, steps);
        SegmentCondition both = SegmentCondition.intersection(List.of(SegmentCondition.range("a", number(0), true, number(end), false, work),
                                                                      SegmentCondition.range("b", number(0), true, number(end), false, work)), work);
        try (RowSearch search = RowSearch.open(segment, rows(segment.rowCount()), List.of(both), new int[]{ 0, segment.rowCount() }, true, work))
        {
            steps.set(0);
            int[] page = new int[size];
            assertEquals(size, search.next(page));
            assertArrayEquals(IntStream.range(0, size).toArray(), page);
            if (size > end / 8)
                assertThat(collected).isEmpty();
            return steps.get();
        }
    }

    /**
     * A search that reads all rows of two ranges collects them, and doesn't walk along the rows before that.
     */
    @Test
    public void testAllRowsOfTwoRanges() throws Exception
    {
        String[] documents = new String[100_000];
        Arrays.setAll(documents, row -> "{\"a\":" + row * 31L % 100_000 + ",\"b\":" + row * 7919L % 100_000 + '}');
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents))))
        {
            long stepsOfFirst = stepsOfSearch(segment, 64, 16, false);
            long stepsOfAll = stepsOfSearch(segment, documents.length, Integer.MAX_VALUE, true);
            assertThat(stepsOfFirst).isLessThan(stepsOfAll);
            // the walk goes as far as the first range has rows, 10,000
            assertThat(stepsOfAll).isLessThan(stepsOfSearch(segment, 64, Integer.MAX_VALUE, true) - 9000);
        }
    }

    /**
     * @param rowsForPage how many rows the search expects to be read
     * @param limit how many are read
     */
    private long stepsOfSearch(SegmentReader segment, long rowsForPage, int limit, boolean isCollected) throws IOException
    {
        AtomicLong steps = new AtomicLong();
        Set<Object> collected = new HashSet<>();
        SearchLimit work = holding(collected, steps);
        SegmentCondition both = SegmentCondition.intersection(List.of(SegmentCondition.range("a", number(0), true, number(10_000), false, work),
                                                                      SegmentCondition.range("b", number(0), true, number(10_000), false, work)), work);
        int found = 0;
        try (RowSearch search = RowSearch.open(segment, rows(segment.rowCount()), List.of(both), new int[]{ 0, segment.rowCount() }, false, rowsForPage, work))
        {
            int[] page = new int[16];
            for (int size = 1; size > 0 && found < limit; found += size)
            {
                size = search.next(page);
                for (int i = 0; i < size; i++)
                {
                    assertThat(page[i] * 31L % 100_000).isLessThan(10_000);
                    assertThat(page[i] * 7919L % 100_000).isLessThan(10_000);
                }
            }
        }
        if (limit == Integer.MAX_VALUE)
            assertEquals(IntStream.range(0, segment.rowCount()).filter(row -> row * 31L % 100_000 < 10_000 && row * 7919L % 100_000 < 10_000).count(), found);
        assertThat(collected.isEmpty()).isEqualTo(!isCollected);
        return steps.get();
    }

    /**
     * Two ranges with the same rows look as if they had few in common. A page is full after a short walk all the same, and doesn't need all rows of them.
     */
    @Test
    public void testPageOfTwoRangesWithTheSameRows() throws Exception
    {
        String[] documents = new String[100_000];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"a\":" + (row % 20 == 0 ? row : 100_000 + row) + ",\"b\":" + (row % 20 == 0 ? row : 100_000 + row) + '}';
        Set<Object> collected = new HashSet<>();
        AtomicLong steps = new AtomicLong();
        SearchLimit limit = holding(collected, steps);
        SegmentCondition both = SegmentCondition.intersection(List.of(SegmentCondition.range("a", number(0), true, number(100_000), false, limit),
                                                                      SegmentCondition.range("b", number(0), true, number(100_000), false, limit)), limit);
        try (SegmentReader segment = open(new SegmentFiles(write(1024, documents)));
             RowSearch search = RowSearch.open(segment, rows(documents.length), List.of(both), new int[]{ 0, documents.length }, true, limit))
        {
            int[] page = new int[16];
            assertEquals(page.length, search.next(page));
            assertArrayEquals(IntStream.range(0, page.length).map(i -> 20 * i).toArray(), page);
            assertThat(collected).isEmpty();
            assertThat(steps.get()).isLessThan(5000);
        }
    }

    /**
     * A search that takes a few rows of a range isn't stopped by its limit because of all the others.
     */
    @Test
    public void testFirstRowsOfWideRangeWithinLimit() throws Exception
    {
        String[] documents = new String[40000];
        Arrays.setAll(documents, row -> "{\"a\": " + row % 4 + '}');
        SearchLimit limit = new SearchLimit()
        {
            private int left = 30000;

            @Override
            public void spend(int steps)
            {
                left -= steps;
                if (left < 0)
                    throw new IllegalStateException("Too many steps");
            }
        };
        List<SegmentCondition> conditions = List.of(SegmentCondition.range("a", number(0), false, null, false));
        try (SegmentReader segment = segment(documents);
             SegmentFilter filter = new SegmentFilter(segment, rows(documents.length), conditions, new int[]{ 0, documents.length }, limit))
        {
            RowIterator rows = filter.rows();
            assertEquals(1, rows.next());
            assertEquals(2, rows.next());
            assertEquals(3, rows.next());
            assertEquals(5, rows.next());
        }
    }

    /**
     * A search that has to stop closes its filters without another error.
     */
    @Test
    public void testFilterOfStoppedSearchCloses() throws Exception
    {
        String[] documents = new String[4000];
        Arrays.setAll(documents, row -> "{\"a\": " + row % 4 + '}');
        List<SegmentCondition> conditions = List.of(SegmentCondition.range("a", number(0), false, null, false));
        try (SegmentReader segment = segment(documents))
        {
            for (RuntimeException reason : List.of(new SearchTooExpensiveException("Too many steps"), new AbortedOperationException()))
            {
                boolean[] isStopped = new boolean[1];
                int[] refused = new int[1];
                SegmentFilter filter = new SegmentFilter(segment, rows(documents.length), conditions, new int[]{ 0, documents.length }, steps -> {
                    if (isStopped[0])
                    {
                        refused[0]++;
                        throw reason;
                    }
                });
                assertEquals(1, filter.rows().next());
                isStopped[0] = true;
                filter.close();
                assertEquals(1, refused[0]);
            }
        }
    }

    /**
     * A filter with a list of values gives the same rows when it starts again, and finds all it needs in the chunk cache.
     */
    @Test
    public void testListOfValuesStartsAgain() throws Exception
    {
        int count = 40_000;
        String[] documents = new String[count];
        for (int row = 0; row < count; row++)
            documents[row] = "{\"a\": \"tenant" + row % 2000 + "\"}";
        try (SegmentReader segment = segment(documents))
        {
            for (int values : new int[]{ 10, 100, 101 })
            {
                JsonValue[] tenants = new JsonValue[values];
                for (int i = 0; i < values; i++)
                    tenants[i] = value("\"tenant" + 19 * i + '"');
                ChunkCache.instance.clear();
                try (SegmentFilter filter = new SegmentFilter(segment, rows(count), List.of(SegmentCondition.anyOf("a", tenants)), new int[]{ 0, count }, steps -> {}))
                {
                    assertThat(filter.isCheapToStartAgain()).isEqualTo(values <= 100);
                    List<Integer> found = rowsOf(filter);
                    assertThat(found).hasSize(20 * values);
                    long loads = ChunkCache.instance.metrics.misses();
                    assertThat(ChunkCache.instance.size() > 0).isEqualTo(isCached);
                    for (int i = 0; i < 3; i++)
                    {
                        filter.startAgain();
                        assertThat(rowsOf(filter)).isEqualTo(found);
                    }
                    assertThat(ChunkCache.instance.metrics.misses()).isEqualTo(loads);
                }
            }
        }
    }

    private static List<Integer> rowsOf(SegmentFilter filter) throws IOException
    {
        List<Integer> found = new ArrayList<>();
        RowIterator rows = filter.rows();
        for (int row = rows.next(); row != RowIterator.END; row = rows.next())
            found.add(row);
        return found;
    }

    @Test
    public void testRowsOfARangeAreHeld() throws Exception
    {
        int count = 40_000;
        String[] documents = new String[count];
        for (int row = 0; row < count; row++)
            documents[row] = "{\"a\": " + row * 7919 % count + '}';
        try (SegmentReader segment = segment(documents))
        {
            // as a list, and as a bit for each row of the segment
            for (int end : new int[]{ 500, 3000 })
            {
                HeldBytes held = new HeldBytes(Long.MAX_VALUE);
                try (SegmentFilter filter = new SegmentFilter(segment, rows(count), List.of(SegmentCondition.range("a", null, false, number(end), false, held)), new int[]{ 0, count }, held))
                {
                    RowIterator rows = filter.rows();
                    int found = 0;
                    while (rows.next() != RowIterator.END)
                        found++;
                    assertEquals(end, found);
                    assertThat(held.sum()).isBetween(Math.min(end * Integer.BYTES, count / 8L), 1024L + 2 * end * Integer.BYTES);
                }
                assertEquals(0, held.sum());
            }
        }
    }

    /**
     * The filter counts the rows of a range no longer when it takes their memory for another part. The search goes on from its place without them.
     */
    @Test
    public void testRowsOfARangeAreGivenUpWhileTheyAreRead() throws Exception
    {
        int count = 40_000;
        String[] documents = new String[count];
        for (int row = 0; row < count; row++)
            documents[row] = "{\"a\": " + row * 7919 % count + '}';
        int[] expected = IntStream.range(0, count).filter(row -> row * 7919 % count < 3000).toArray();
        try (SegmentReader segment = segment(documents))
        {
            for (int read : new int[]{ 0, 1, 100, 2999, 3000 })
            {
                Runnable[] close = new Runnable[1];
                HeldBytes held = new HeldBytes(Long.MAX_VALUE)
                {
                    @Override
                    public void setClose(Object of, Object part, Runnable closePart)
                    {
                        close[0] = closePart;
                    }
                };
                List<SegmentCondition> conditions = List.of(SegmentCondition.range("a", null, false, number(3000), false, held));
                List<SegmentMatches> matches;
                try (SegmentCursor cursor = segment.cursor())
                {
                    matches = SegmentMatches.of(segment, conditions, cursor, RowRuns.of(new int[]{ 0, count }, count), false, held);
                }
                try (SegmentMatches range = matches.get(0); PostingList rows = SegmentMatches.candidates(matches, true))
                {
                    WeakReference<Object> collected = new WeakReference<>(collected(range));
                    assertThat(collected.get()).isNotNull();
                    for (int i = 0; i < read; i++)
                        assertEquals(expected[i], rows.nextPosting());
                    close[0].run();
                    Awaitility.await().untilAsserted(() -> {
                        System.gc();
                        assertThat(collected.get()).isNull();
                    });
                    int middle = (read + expected.length) / 2;
                    if (middle > read)
                    {
                        long[] marks = new long[count / Long.SIZE];
                        int next = MarkedRows.mark(rows, rows.advance(expected[read]), marks, 0, expected[middle]);
                        assertEquals(expected[middle], next);
                        assertArrayEquals(Arrays.copyOfRange(expected, read, middle), BitSet.valueOf(marks).stream().toArray());
                    }
                    for (int i = middle > read ? middle + 1 : read; i < expected.length; i++)
                        assertEquals(expected[i], i % 3 == 0 ? rows.advance(expected[i]) : rows.nextPosting());
                    assertEquals(PostingList.END_OF_STREAM, rows.nextPosting());
                }
            }
        }
    }

    /**
     * The rows of several lists are marked for a part of the segment after the other. Here most of them have none, or only some at one end.
     */
    @Test
    public void testMarksOfListsWithGaps() throws Exception
    {
        int count = 30_000;
        for (int[] range : new int[][]{ { 0, 700 }, { 5000, 5001 }, { 29_000, count } })
        {
            int[] expected = IntStream.range(range[0], range[1]).filter(row -> row % 7 < 3).toArray();
            String[] documents = new String[count];
            for (int row = 0; row < count; row++)
                documents[row] = "{\"a\": " + (row >= range[0] && row < range[1] ? row % 7 : 9) + '}';
            try (SegmentReader segment = segment(documents))
            {
                assertFilter(segment, List.of(SegmentCondition.anyOf("a", number(0), number(1), number(2))), new int[]{ 0, count }, expected);
            }
        }
    }

    /**
     * Many tests of one long list or of several mark all of their rows, which the filter counts. Without the memory, or when it takes that for another part, the lists are gone
     * through.
     */
    @Test
    public void testMarksOfListsAreHeld() throws Exception
    {
        int count = 40_000;
        String[] documents = new String[count];
        for (int row = 0; row < count; row++)
            documents[row] = "{\"a\": " + row * 7919 % count % 5 + '}';
        int[] all = IntStream.range(0, count).toArray();
        try (SegmentReader segment = segment(documents))
        {
            for (int values : new int[]{ 1, 3 })
            {
                int[] expected = Arrays.stream(all).filter(row -> row * 7919 % count % 5 < values).toArray();
                for (long most : new long[]{ Long.MAX_VALUE, 2000 })
                {
                    List<Runnable> close = new ArrayList<>();
                    HeldBytes held = new HeldBytes(most)
                    {
                        @Override
                        public void setClose(Object of, Object part, Runnable closePart)
                        {
                            close.add(closePart);
                        }
                    };
                    SegmentCondition condition = SegmentCondition.anyOf("a", IntStream.range(0, values).mapToObj(SegmentTest::number).collect(Collectors.toList()), held);
                    try (SegmentCursor cursor = segment.cursor(); SegmentMatches matches = new SegmentMatches(segment, condition, cursor))
                    {
                        matches.expectTestsInAnyOrder(10L * count);
                        // from the front again each time
                        for (int round = 0; round < 4; round++)
                        {
                            int[] rows = all.clone();
                            assertArrayEquals(expected, Arrays.copyOf(rows, matches.filter(rows, count, 10L * count)));
                            if (round == 2 && most == Long.MAX_VALUE)
                            {
                                // the only list isn't marked while files are asked for before they are read
                                boolean isMarked = values > 1 || !segment.isAsking();
                                assertThat(held.sum()).isEqualTo(isMarked ? count / 8 : 0);
                                assertThat(close).hasSize(isMarked ? 1 : 0);
                                close.forEach(Runnable::run);
                            }
                        }
                        assertThat(held.sum()).isLessThanOrEqualTo(most);
                    }
                }
            }
        }
    }

    private static Object collected(SegmentMatches matches) throws ReflectiveOperationException
    {
        Field field = SegmentMatches.class.getDeclaredField("collected");
        field.setAccessible(true);
        return field.get(matches);
    }

    @Test
    public void testRangesThatCantBeHeld() throws Exception
    {
        int count = 20_000;
        int[] values = random.ints(count, 0, 5000).toArray();
        String[] documents = new String[count];
        for (int row = 0; row < count; row++)
            documents[row] = row % 7 == 0 ? "{\"b\": 1}" : "{\"a\": " + values[row] + ", \"b\": " + row % 5 + ", \"c\": [" + values[row] + "]}";
        SearchLimit nothing = new HeldBytes(0);
        try (SegmentReader segment = segment(documents))
        {
            for (int length : new int[]{ 1, 10, 300, 4000 })
            {
                SegmentCondition range = SegmentCondition.range("a", number(500), true, number(500 + length), false, nothing);
                IntPredicate isInRange = row -> row % 7 != 0 && values[row] >= 500 && values[row] < 500 + length;
                assertRows(segment, range, IntStream.range(0, count).filter(isInRange).toArray());
                assertRows(segment, List.of(range, SegmentCondition.anyOf("b", number(2))), IntStream.range(0, count).filter(row -> isInRange.test(row) && row % 5 == 2).toArray());
            }
            SegmentCondition arrayRange = SegmentCondition.range("c.&0", number(500), true, number(4500), false, nothing);
            assertRows(segment, arrayRange, IntStream.range(0, count).filter(row -> row % 7 != 0 && values[row] >= 500 && values[row] < 4500).toArray());
        }
    }

    static class HeldBytes implements SearchLimit
    {
        private final Map<Object, Map<Object, Long>> held = new IdentityHashMap<>();
        private final long most;

        HeldBytes(long most)
        {
            this.most = most;
        }

        @Override
        public void spend(int steps)
        {
        }

        @Override
        public void hold(Object segment, Object part, long bytes)
        {
            if (!tryHold(segment, part, bytes))
                throw new FilterTooLargeException("over the limit");
        }

        @Override
        public boolean tryHold(Object segment, Object part, long bytes)
        {
            long before = held.containsKey(segment) ? held.get(segment).getOrDefault(part, 0L) : 0;
            if (sum() + Math.max(0, bytes - before) > most)
                return false;
            held.computeIfAbsent(segment, s -> new IdentityHashMap<>()).merge(part, bytes, Math::max);
            return true;
        }

        @Override
        public void release(Object segment)
        {
            held.remove(segment);
        }

        long sum()
        {
            return held.values().stream().flatMap(parts -> parts.values().stream()).mapToLong(Long::longValue).sum();
        }
    }

    private static void assertRowsAndMemory(SegmentReader segment, MemorySegment memory, List<SegmentCondition> conditions, IntPredicate isExpected) throws IOException
    {
        int[] expected = IntStream.range(0, segment.rowCount()).filter(isExpected).toArray();
        assertRows(segment, conditions, expected);

        RowFilter filter = new MemorySearch.Shard(memory, rows(memory.rows())).filter(conditions, row -> true, steps -> {});
        assertArrayEquals(expected, IntStream.range(0, memory.rows()).filter(row -> matches(filter, row)).toArray());
        if (filter.costOfRows() == Long.MAX_VALUE)
            return;
        List<Integer> listed = new ArrayList<>();
        RowIterator rows = filter.rows();
        for (int row = rows.next(); row != RowIterator.END; row = rows.next())
            listed.add(row);
        assertThat(listed).containsAll(Ints.asList(expected));
    }

    private static boolean matches(RowFilter filter, int row)
    {
        try
        {
            return filter.matches(row);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    static JsonValue number(long value)
    {
        try
        {
            return value(Long.toString(value));
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
    }

    /**
     * @param step between the rows from which a search starts
     */
    private void assertRanges(List<SortedSearch.Input> inputs, List<long[]> all, int from, int step) throws IOException
    {
        SegmentCondition range = SegmentCondition.range("a", number(from), true, null, false);
        for (int input = 0; input < inputs.size(); input++)
        {
            List<Integer> inRange = new ArrayList<>();
            for (long[] hit : all)
            {
                if (hit[0] == input && hit[2] >= from)
                    inRange.add((int) hit[1]);
            }
            Collections.sort(inRange);
            SegmentReader segment = inputs.get(input).segment();
            int[] expected = inRange.stream().mapToInt(row -> row).toArray();
            assertRows(segment, range, expected);
            assertRows(segment, List.of(SegmentCondition.exists("b"), range), expected);
            for (int first = 0; first < segment.rowCount(); first += step)
            {
                int[] found = new int[1];
                try (RowSearch search = RowSearch.open(segment, rows(segment.rowCount()), List.of(range), new int[]{ first, segment.rowCount() }, true, steps -> {}))
                {
                    int count = search.next(found);
                    int place = Collections.binarySearch(inRange, first);
                    place = place < 0 ? -place - 1 : place;
                    assertEquals(place == inRange.size() ? 0 : 1, count);
                    if (count > 0)
                        assertEquals((int) inRange.get(place), found[0]);
                }
            }
        }
    }

    @Test
    public void testRanksTakeSpaceForTheRowsWithThePath() throws Exception
    {
        long[] bytes = new long[3];
        for (int variant = 0; variant < 3; variant++)
        {
            String[] documents = new String[16_384];
            for (int row = 0; row < documents.length; row++)
                documents[row] = variant > 0 && row % (variant == 1 ? 32 : 1) == 0 ? "{\"a\":" + row + ",\"b\":1}" : "{\"b\":1}";
            bytes[variant] = new SegmentFiles(write(documents)).bytes();
        }
        // one row in 32 has the path in the first case, and all in the second one
        assertTrue(bytes[1] - bytes[0] < (bytes[2] - bytes[0]) / 16);
    }

    @Test
    public void testPackedNumbers() throws Exception
    {
        for (int bits = 0; bits <= PackedNumbers.MAX_BITS; bits++)
        {
            long[] numbers = new long[1 + random.nextInt(3000)];
            for (int i = 0; i < numbers.length; i++)
                numbers[i] = i % 10 == 0 ? (1L << bits) - 1 : random.nextLong() & (1L << bits) - 1;
            assertEquals(bits, PackedNumbers.bits((1L << bits) - 1));
            SegmentFiles files = new SegmentFiles(directory());
            long start;
            try (IndexOutput output = files.create(SegmentFiles.Component.RANKS))
            {
                SAICodecUtils.writeHeader(output);
                PackedNumbers.Writer writer = new PackedNumbers.Writer(output);
                // what comes before doesn't end with the byte
                writer.add(1, 3);
                writer.finish();
                start = output.getFilePointer();
                for (long number : numbers)
                    writer.add(number, bits);
                writer.finish();
                SAICodecUtils.writeFooter(output);
            }
            try (FileHandle file = new FileHandle.Builder(files.file(SegmentFiles.Component.RANKS)).order(ByteOrder.LITTLE_ENDIAN).complete();
                 RandomAccessReader input = file.createReader())
            {
                for (int i = 0; i < numbers.length; i++)
                    assertEquals(numbers[i], PackedNumbers.read(input, start, i, bits));
                assertEquals(numbers[numbers.length / 2], PackedNumbers.read(input, start, numbers.length / 2, bits));
            }
        }
    }

    @Test
    public void testObjectsAndArraysAreEqualInTheOrder() throws Exception
    {
        try (SegmentReader segment = segment("{\"a\":{\"x\":9}}", "{\"a\":[9]}", "{\"a\":{\"x\":1}}", "{\"a\":true}", "{\"a\":[]}", "{\"a\":\"z\"}"))
        {
            assertPage(segment, false, 10, null, 5, 0, 2, 1, 4, 3);
            assertPage(segment, true, 10, null, 3, 1, 4, 0, 2, 5);
        }
    }

    @Test
    public void testLongStringsMatchByTheirStart() throws Exception
    {
        String start = "x".repeat(SegmentKeys.MAX_STRING_BYTES);
        try (SegmentReader segment = segment("{\"a\":\"" + start + "1\"}", "{\"a\":\"" + start + "2\"}", "{\"a\":\"y\"}", "{\"a\":\"x\"}"))
        {
            SegmentCondition condition = SegmentCondition.anyOf("a", value('"' + start + "1\""));
            assertFalse(condition.isExact());
            assertRows(segment, condition, 0, 1);
            assertRows(segment, SegmentCondition.range("a", value('"' + start + "1\""), false, null, false), 0, 1, 2);
            assertRows(segment, SegmentCondition.range("a", null, false, value('"' + start + "1\""), false), 0, 1, 3);
        }
    }

    @Test
    public void testMergeEqualsSegmentOfTheRows() throws Exception
    {
        for (int round = 0; round < 20; round++)
        {
            int inputs = 1 + random.nextInt(4);
            List<String[]> documents = new ArrayList<>();
            List<int[]> maps = new ArrayList<>();
            List<int[]> rows = new ArrayList<>();
            for (int input = 0; input < inputs; input++)
            {
                String[] ofInput = new String[1 + random.nextInt(400)];
                for (int row = 0; row < ofInput.length; row++)
                {
                    ofInput[row] = random.nextInt(8) == 0 ? null : document(input);
                    rows.add(new int[]{ input, row });
                }
                documents.add(ofInput);
                maps.add(new int[ofInput.length]);
                Arrays.fill(maps.get(input), RowNumbers.DROPPED);
            }

            // the rows of each input stay in their order, and some are dropped
            Collections.shuffle(rows, random);
            int[] next = new int[inputs];
            List<String> output = new ArrayList<>();
            for (int[] row : rows)
            {
                int from = next[row[0]]++;
                if (random.nextInt(5) == 0)
                    continue;
                maps.get(row[0])[from] = output.size();
                output.add(documents.get(row[0])[from]);
            }
            int split = random.nextInt(output.size() + 1);
            int[] bounds = { 0, split, output.size() };

            List<SegmentReader> readers = new ArrayList<>();
            List<KeySource> sources = new ArrayList<>();
            for (String[] ofInput : documents)
            {
                readers.add(open(new SegmentFiles(write(anyCompression(), 4096, ofInput))));
                sources.add(readers.get(readers.size() - 1).source());
            }
            List<File> targets = List.of(directory(), directory());
            CompressionParams other = anyCompression();
            try (SegmentWriter first = writer(compression, new SegmentFiles(targets.get(0)), split, 4096);
                 SegmentWriter second = writer(other, new SegmentFiles(targets.get(1)), output.size() - split, 4096))
            {
                new SegmentMerge(sources, maps, List.of(first, second), bounds).write();
            }
            for (int i = 0; i < inputs; i++)
            {
                sources.get(i).close();
                readers.get(i).close();
            }
            assertSameFiles(write(output.subList(0, split).toArray(new String[0])), targets.get(0));
            assertSameFiles(write(other, 4096, output.subList(split, output.size()).toArray(new String[0])), targets.get(1));
        }
    }

    @Test
    public void testKeysLongerThanABlock() throws Exception
    {
        String text = '"' + "x".repeat(SegmentKeys.MAX_STRING_BYTES - 2);
        String[] documents = new String[50];
        for (int row = 0; row < documents.length; row++)
            documents[row] = "{\"id\":" + row + ",\"" + "p".repeat(1 + row * 20) + "\":" + text + row + "\"}";
        try (SegmentReader segment = segment(documents))
        {
            for (int row = 0; row < documents.length; row++)
            {
                assertRows(segment, SegmentCondition.anyOf("p".repeat(1 + row * 20), value(text + row + '"')), row);
                assertRows(segment, SegmentCondition.anyOf("id", value(Integer.toString(row))), row);
            }
        }
    }

    /**
     * Each block that a search reads is compared.
     */
    @Test
    public void testDamagedBlocks() throws Exception
    {
        String[] documents = new String[500];
        for (int row = 0; row < documents.length; row++)
            documents[row] = document(0);
        SegmentFiles files = new SegmentFiles(write(documents));
        Path file = files.file(SegmentFiles.Component.KEYS).toPath();
        byte[] bytes = Files.readAllBytes(file);
        int first;
        try (SegmentReader segment = new SegmentReader(files))
        {
            first = (int) (segment.firstBlock() & -PageChecksums.PAGE_BYTES);
        }
        for (int round = 0; round < 500; round++)
        {
            byte[] damaged = bytes.clone();
            int at = first + random.nextInt(bytes.length - first - CodecUtil.footerLength());
            damaged[at] ^= 1 << random.nextInt(Byte.SIZE);
            Files.write(file, damaged);
            try (SegmentReader segment = open(files); SegmentCursor cursor = segment.cursor())
            {
                byte[] start = SegmentKeys.prefix("", SegmentKeys.VALUE);
                assertThatThrownBy(() -> {
                    cursor.seek(start, start.length);
                    while (cursor.advance())
                    {
                    }
                }).as("byte %d", at).isInstanceOf(CorruptSSTableException.class);
            }
        }
    }

    @Test
    public void testDamagedFirstBlockLeavesNoBuffer() throws Exception
    {
        assumeTrue(compression != null);
        SegmentFiles files = new SegmentFiles(write("{\"a\":1}", "{\"a\":2}"));
        Path file = files.file(SegmentFiles.Component.KEYS).toPath();
        byte[] bytes = Files.readAllBytes(file);
        // the last byte of the length of the block
        bytes[compression.chunkLength() + 3] = Byte.MAX_VALUE;
        Files.write(file, bytes);
        try (SegmentReader segment = SegmentReader.openForMerge(files))
        {
            long before = BufferPools.forNetworking().usedSizeInBytes() + BufferPools.forChunkCache().usedSizeInBytes();
            assertThatThrownBy(segment::source).isInstanceOf(CorruptSSTableException.class);
            assertEquals(before, BufferPools.forNetworking().usedSizeInBytes() + BufferPools.forChunkCache().usedSizeInBytes());
        }
    }

    private String document(int input)
    {
        StringBuilder json = new StringBuilder("{\"id\":").append(random.nextInt());
        json.append(",\"few\":").append(random.nextInt(3));
        json.append(",\"text\":\"").append("long ".repeat(random.nextInt(300))).append(random.nextInt(50)).append('"');
        if (random.nextBoolean())
            json.append(",\"any\":").append(new String[]{ "null", "true", "1.5", "[1,[2],{\"x\":3}]", "{\"y\":{}}" }[random.nextInt(5)]);
        return json.append(",\"only").append(input).append("\":1}").toString();
    }

    /**
     * The rows of the narrower range are collected, and for the wider one the ranks of all rows are tested. Both count besides the way through the rows that are found.
     * The values of a range within one block, as here all of the few ones, are counted as well.
     */
    @Test
    public void testStepsOfARange() throws Exception
    {
        for (int values : new int[]{ 5000, 50 })
        {
            String[] documents = new String[5000];
            for (int i = 0; i < documents.length; i++)
                documents[i] = "{\"a\":" + i % values + '}';
            try (SegmentReader segment = segment(documents))
            {
                for (int fifths : new int[]{ 2, 4 })
                {
                    int rows = 1000 * fifths;
                    int counted = values == 50 ? values * fifths / 5 * SearchSteps.VALUE_COUNTED : 0;
                    List<SegmentCondition> range = List.of(SegmentCondition.range("a", value("0"), true, value(Integer.toString(values * fifths / 5)), false));
                    AtomicLong steps = new AtomicLong();
                    assertEquals(rows, countRows(segment, range, steps::addAndGet));
                    assertThat(steps.get()).as("%d values, %d rows", values, rows).isBetween(2L * rows + 1000 + counted, (2L + SearchSteps.VALUE_COUNTED) * rows + 10_000);
                    // the way through the rows and the look-ups alone take fewer
                    AtomicLong left = new AtomicLong(rows + 1500);
                    assertThatThrownBy(() -> countRows(segment, range, spent -> {
                        if (left.addAndGet(-spent) < 0)
                            throw new IllegalStateException("stopped");
                    })).as("%d values, %d rows", values, rows).hasMessageContaining("stopped");
                }
            }
        }
    }

    private int countRows(SegmentReader segment, List<SegmentCondition> conditions, SearchLimit work) throws IOException
    {
        try (SegmentFilter filter = new SegmentFilter(segment, rows(segment.rowCount()), conditions, new int[]{ 0, segment.rowCount() }, work))
        {
            return countRows(filter);
        }
    }

    private static int countRows(SegmentFilter filter) throws IOException
    {
        int count = 0;
        RowIterator rows = filter.rows();
        while (rows.next() != RowIterator.END)
            count++;
        return count;
    }

    /**
     * Without a condition only few rows lead a search, and not those of the token ranges of a node.
     */
    @Test
    public void testCostOfRunsWithoutConditions() throws Exception
    {
        String[] documents = new String[2000];
        Arrays.fill(documents, "{\"a\":1}");
        try (SegmentReader segment = segment(documents))
        {
            AtomicLong steps = new AtomicLong();
            for (int[] runs : new int[][]{ { 0, 2000 }, { 5, 6 }, { 0, 300, 700, 900, 1500, 2000 }, { 0, 10, 100, 110, 500, 540 } })
            {
                try (SegmentFilter filter = new SegmentFilter(segment, rows(segment.rowCount()), List.of(), runs, steps::addAndGet))
                {
                    assertThat(filter.costOfRows()).as(Arrays.toString(runs)).isEqualTo(Long.MAX_VALUE);
                    assertThat(filter.matches(runs[0])).isTrue();
                }
            }
            assertThat(steps.get()).isZero();
            try (SegmentFilter filter = new SegmentFilter(segment, rows(segment.rowCount()), List.of(), new int[]{ 3, 4, 700, 702, 1999, 2000 }, steps::addAndGet))
            {
                assertThat(filter.costOfRows()).isEqualTo(4);
                RowIterator found = filter.rows();
                for (int row : new int[]{ 3, 700, 701, 1999, RowIterator.END })
                    assertThat(found.next()).isEqualTo(row);
            }
        }
    }

    @Test
    public void testTemporaryFilesAreDeletedWithTheOthers() throws Exception
    {
        SegmentFiles files = new SegmentFiles(write("{\"a\":1}"));
        File temporary = files.temporary("Blocks");
        assertTrue(temporary.createFileIfNotExists());
        assertThat(temporary.name()).endsWith(Descriptor.TMP_EXT);

        files.delete();
        assertFalse(temporary.exists());
        assertFalse(files.isComplete());
    }

    static JsonValue value(String json) throws Exception
    {
        return DocumentParser.parse(ByteBufferUtil.bytes("{\"v\":" + json + '}'), 100, 1000).root().get("v");
    }

    private File directory() throws IOException
    {
        return new File(folder.newFolder());
    }

    private File write(String... documents) throws IOException
    {
        return write(4096, documents);
    }

    private CompressionParams anyCompression()
    {
        List<CompressionParams> all = Arrays.asList(null,
                                                    CompressionParams.lz4(4096, 3584),
                                                    CompressionParams.zstd(16384),
                                                    new CompressionParams("NoopCompressor", 1024, Integer.MAX_VALUE, Map.of()));
        return all.get(random.nextInt(all.size()));
    }

    private SegmentFiles forSearchesOrNot(SegmentFiles files)
    {
        return random.nextBoolean() ? files.forSearches() : files;
    }

    private static SegmentWriter writer(CompressionParams compression, SegmentFiles files, int rows, int blockBytes) throws IOException
    {
        if (compression == null)
            return new SegmentWriter(files, rows, blockBytes);
        if (blockBytes == 4096)
            return new SegmentWriter(files, rows, compression);
        // the smallest chunk that there is
        int chunkLength = Math.max(1024, blockBytes);
        return new SegmentWriter(files, rows, new CompressionParams(compression.klass().getName(), chunkLength, chunkLength, compression.getOtherOptions()));
    }

    private File write(int blockBytes, String... documents) throws IOException
    {
        return write(compression, blockBytes, documents);
    }

    private File write(CompressionParams compression, int blockBytes, String... documents) throws IOException
    {
        return write(compression, blockBytes, Set.of(), documents);
    }

    private File write(CompressionParams compression, int blockBytes, Set<String> patternPaths, String... documents) throws IOException
    {
        MemorySegment memory = new MemorySegment(new OpOrder(), BufferType.OFF_HEAP, patternPaths, null);
        int[] map = new int[documents.length];
        for (int row = 0; row < documents.length; row++)
            map[row] = memory.add(documents[row] == null ? null : ByteBufferUtil.bytes(documents[row]));
        File directory = directory();
        try (SegmentWriter writer = writer(compression, new SegmentFiles(directory), documents.length, blockBytes))
        {
            new SegmentMerge(List.of(memory.source()), List.of(map), List.of(writer), new int[]{ 0, documents.length }).write();
        }
        return directory;
    }

    private SegmentReader segment(String... documents) throws IOException
    {
        return open(new SegmentFiles(write(documents)));
    }

    private static void assertRows(SegmentReader segment, SegmentCondition condition, int... expected) throws IOException
    {
        assertRows(segment, List.of(condition), expected);
    }

    private static void assertRows(SegmentReader segment, List<SegmentCondition> conditions, int... expected) throws IOException
    {
        int[] found = new int[100];
        try (RowSearch search = RowSearch.open(segment, rows(segment.rowCount()), conditions, new int[]{ 0, segment.rowCount() }, true, steps -> {}))
        {
            List<Integer> all = new ArrayList<>();
            for (int count = search.next(found); count > 0; count = search.next(found))
            {
                for (int i = 0; i < count; i++)
                    all.add(found[i]);
            }
            assertArrayEquals(expected, all.stream().mapToInt(row -> row).toArray());
        }
        // all rows, or all but some in the middle
        int gap = segment.rowCount() / 3;
        for (int[] runs : gap == 0 ? new int[][]{ { 0, segment.rowCount() } } : new int[][]{ { 0, segment.rowCount() }, { 0, gap, 2 * gap, segment.rowCount() } })
            assertFilter(segment, conditions, runs, Arrays.stream(expected).filter(row -> runs.length == 2 || row < gap || row >= 2 * gap).toArray());
    }

    /**
     * @return whether one has so many keys that it is left to the documents if the runs or the others leave few rows. Then more rows are found
     */
    private static boolean canBeLeftToDocuments(List<SegmentCondition> conditions)
    {
        return conditions.stream().anyMatch(condition -> SegmentMatches.isLeftToRows(condition, 1));
    }

    private static void assertAccepted(List<Integer> accepted, int[] expected, List<SegmentCondition> conditions)
    {
        if (canBeLeftToDocuments(conditions))
            assertThat(accepted).isSorted().doesNotHaveDuplicates().containsAll(boxed(expected));
        else
            assertEquals(boxed(expected), accepted);
    }

    private static void assertFilter(SegmentReader segment, List<SegmentCondition> conditions, int[] runs, int... expected) throws IOException
    {
        // all rows from the list, all rows without it, and the first ones from the list
        for (int fromList : new int[]{ Integer.MAX_VALUE, 0, 1 + expected.length / 2 })
        {
            try (SegmentFilter filter = new SegmentFilter(segment, rows(segment.rowCount()), conditions, runs, steps -> {});
                 PostingList documents = segment.documentRows())
            {
                List<Integer> found = new ArrayList<>();
                int next = 0;
                if (fromList > 0)
                {
                    RowIterator rows = filter.rows();
                    next = rows.next();
                    for (int i = 0; i < fromList && next != RowIterator.END; i++, next = rows.next())
                    {
                        if (filter.matches(next))
                            found.add(next);
                    }
                }
                for (int row = next == RowIterator.END ? PostingList.END_OF_STREAM : documents.advance(next); row < runs[runs.length - 1]; row = documents.nextPosting())
                {
                    if (filter.matches(row))
                        found.add(row);
                }
                assertAccepted(found, expected, conditions);
            }
        }
        for (int window : new int[]{ 1, 64, 100, 4096 })
            assertMarks(segment, conditions, runs, window, expected);
    }

    /**
     * Marks the rows in one window after the other, and leaves some out.
     */
    private static void assertMarks(SegmentReader segment, List<SegmentCondition> conditions, int[] runs, int window, int... expected) throws IOException
    {
        int end = runs[runs.length - 1];
        for (int gap : new int[]{ 0, window / 2 + 1 })
        {
            try (SegmentFilter filter = new SegmentFilter(segment, rows(segment.rowCount()), conditions, runs, steps -> {}))
            {
                if (filter.costOfRows() == Long.MAX_VALUE)
                    return;
                RowIterator rows = filter.rows();
                List<Integer> found = new ArrayList<>();
                List<Integer> wanted = new ArrayList<>();
                int next = -1;
                for (int first = runs[0]; first < end; first += window + gap)
                {
                    int last = Math.min(first + window, end);
                    for (int row : expected)
                    {
                        if (row >= first && row < last)
                            wanted.add(row);
                    }
                    long[] marks = new long[(window + Long.SIZE - 1) / Long.SIZE];
                    if (next < first)
                        next = rows.advance(first);
                    next = rows.mark(marks, first, last, next);
                    assertThat(next).isGreaterThanOrEqualTo(last);
                    for (int bit = 0; bit < marks.length * Long.SIZE; bit++)
                    {
                        if ((marks[bit / Long.SIZE] & 1L << bit) == 0)
                            continue;
                        assertThat(first + bit).isLessThan(last);
                        if (filter.matches(first + bit))
                            found.add(first + bit);
                    }
                }
                assertAccepted(found, wanted.stream().mapToInt(row -> row).toArray(), conditions);
            }
        }
    }

    /**
     * @param start the value of row 0, after which the page starts, or {@code null}
     */
    private static void assertPage(SegmentReader segment, boolean isDescending, int limit, byte[] start, int... expected) throws IOException
    {
        List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, rows(segment.rowCount()), 0));
        List<SortedSearch.Hit> page = new SortedSearch(inputs, "a", isDescending, List.of(), start == null ? null : SortedSearch.Start.after(start, 0, null, null), limit).search();
        assertArrayEquals(expected, page.stream().mapToInt(hit -> hit.row).toArray());
    }

    static TableRows rows(int rows)
    {
        long[] tokens = new long[rows];
        for (int row = 0; row < rows; row++)
            tokens[row] = row;
        return rows(tokens);
    }

    private static TableRows rows(long[] tokens)
    {
        return rows(tokens, new int[1]);
    }

    /**
     * @param batches counts the batches of rows that are tested
     */
    private static TableRows rows(long[] tokens, int[] batches)
    {
        return new TableRows()
        {
            @Override
            public long token(int row)
            {
                return tokens[row];
            }

            @Override
            public ByteBuffer key(int row)
            {
                return ByteBufferUtil.bytes(row);
            }

            @Override
            public int firstRowAfter(long token, ByteBuffer key)
            {
                int row = Arrays.binarySearch(tokens, token);
                return row < 0 ? -row - 1 : row + 1;
            }

            @Override
            public int withoutDead(int[] rows, int size)
            {
                batches[0]++;
                return size;
            }
        };
    }

    private static void assertSameFiles(File expected, File actual) throws IOException
    {
        assertTrue(expected.tryList().length > 0);
        for (File file : expected.tryList())
            assertArrayEquals(file.name(), Files.readAllBytes(file.toPath()), Files.readAllBytes(new File(actual, file.name()).toPath()));
    }
}
