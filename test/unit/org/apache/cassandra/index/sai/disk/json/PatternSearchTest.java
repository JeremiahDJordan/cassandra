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
import java.util.ArrayList;
import java.util.Collection;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.base.Strings;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.json.text.FilterCache;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.SharedWalk;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assume.assumeFalse;

/**
 * Patterns on the strings of a segment, compared with a look at each value.
 */
@RunWith(Parameterized.class)
public class PatternSearchTest
{
    static final SearchLimit NO_LIMIT = steps -> {};
    private static final long SLOW_READ_NANOS = SegmentReader.slowReadNanos;
    private static final String LONG = "long ".repeat(26);
    private static final String[] LETTERS = { "a", "b", "c", "-", "é", "è", "😀", "😁" };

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
                             new Object[]{ CompressionParams.zstd(4096), true });
    }

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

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
        // one of the two asks ahead for what it reads, as if it weren't in memory
        SegmentReader.slowReadNanos = compression == null ? -1 : SLOW_READ_NANOS;
    }

    @After
    public void forgetLimits()
    {
        prefetches.forEach(Prefetches::close);
        SegmentReader.slowReadNanos = SLOW_READ_NANOS;
        ChunksInUse.assertNone();
    }

    /**
     * What a row has at the path of the patterns: its strings, one if it isn't an array.
     */
    private static final class Row
    {
        private final String json;
        private final List<String> strings;
        private final int few;
        private final int id;

        private Row(String json, List<String> strings, int few, int id)
        {
            this.json = json;
            this.strings = strings;
            this.few = few;
            this.id = id;
        }

        private boolean isArray()
        {
            return json.contains("\"s\":[");
        }

        private boolean hasLongString()
        {
            return strings.stream().anyMatch(string -> ByteBufferUtil.bytes(string).remaining() >= SegmentKeys.MAX_STRING_BYTES);
        }
    }

    private static String word(Random random, int maxLength, int letters)
    {
        StringBuilder word = new StringBuilder();
        for (int i = random.nextInt(maxLength + 1); i > 0; i--)
            word.append(LETTERS[random.nextInt(letters)]);
        return word.toString();
    }

    /**
     * @param isPlain without arrays and long strings, so that the index knows everything
     */
    private static Row row(Random random, int id, int maxLength, boolean isPlain)
    {
        int few = random.nextInt(50);
        String start = "{\"id\":" + id + ",\"few\":" + few;
        int kind = random.nextInt(isPlain ? 12 : 18);
        List<String> strings = new ArrayList<>();
        String value;
        if (kind == 0)
            return new Row(start + '}', strings, few, id);
        if (kind == 1)
            value = new String[]{ "null", "5", "true", "{\"a\":\"abc\"}", "{\"$date\":5}" }[random.nextInt(5)];
        else if (kind < 12)
        {
            strings.add(word(random, maxLength, LETTERS.length));
            value = '"' + strings.get(0) + '"';
        }
        else if (kind < 15)
        {
            strings.add(LONG.substring(0, 124 + random.nextInt(7)) + word(random, 5, LETTERS.length));
            value = '"' + strings.get(0) + '"';
        }
        else
        {
            List<String> elements = new ArrayList<>(List.of("7", "[\"abc\"]", "null"));
            for (int i = random.nextInt(4); i > 0; i--)
            {
                strings.add(random.nextInt(5) == 0 ? LONG + word(random, 5, LETTERS.length) : word(random, maxLength, LETTERS.length));
                elements.add('"' + strings.get(strings.size() - 1) + '"');
            }
            value = '[' + String.join(",", elements.subList(random.nextInt(4), elements.size())) + ']';
            if (value.equals("[]"))
                strings.clear();
        }
        return new Row(start + ",\"s\":" + value + '}', strings, few, id);
    }

    /**
     * A pattern and what it means, said in another way.
     */
    private static final class Wanted
    {
        private final String text;
        private final StringPattern pattern;
        private final Predicate<String> matches;

        private Wanted(String text, StringPattern pattern, Predicate<String> matches)
        {
            this.text = text;
            this.pattern = pattern;
            this.matches = matches;
        }
    }

    private static Wanted like(String pattern)
    {
        StringBuilder regex = new StringBuilder();
        String[] parts = pattern.split("%", -1);
        for (int i = 0; i < parts.length; i++)
        {
            // Between two wildcards the first match leaves the most room for the rest. Don't backtrack over it.
            boolean between = i > 0 && i < parts.length - 1;
            if (i > 0)
                regex.append(between ? "(?>.*?" : ".*");
            parts[i].codePoints().forEach(c -> regex.append(c == '_' ? "." : Pattern.quote(Character.toString(c))));
            if (between)
                regex.append(')');
        }
        Pattern compiled = Pattern.compile(regex.toString(), Pattern.DOTALL);
        return new Wanted(pattern, StringPattern.like(pattern, null), value -> compiled.matcher(value).matches());
    }

    /**
     * @param pattern of a few characters, whose wildcards and some others stand for a part of a regular expression
     */
    private static Wanted regex(Random random, String pattern)
    {
        StringBuilder regex = new StringBuilder();
        pattern.codePoints().forEach(c -> {
            regex.append(c == '%' ? ".*" : c == '_' ? "[^x]" : Character.toString(c));
            if (c != '%' && random.nextInt(6) == 0)
                regex.append(List.of("?", "+", "|a", "{1,2}").get(random.nextInt(4)));
        });
        Pattern compiled = Pattern.compile(regex.toString(), Pattern.DOTALL);
        return new Wanted("regex " + regex, StringPattern.regex(regex.toString()), value -> compiled.matcher(value).matches());
    }

    private static Wanted fuzzy(String word, int edits, int prefix)
    {
        return new Wanted(word + " with " + edits, StringPattern.fuzzy(word, edits, prefix), value -> {
            int[] wanted = word.codePoints().toArray();
            int[] found = value.codePoints().toArray();
            return found.length >= prefix && Arrays.equals(wanted, 0, prefix, found, 0, prefix) && edits(wanted, prefix, found, prefix) <= edits;
        });
    }

    private static int edits(int[] a, int i, int[] b, int j)
    {
        if (i == a.length || j == b.length)
            return a.length - i + b.length - j;
        if (a[i] == b[j])
            return edits(a, i + 1, b, j + 1);
        if (Math.abs(a.length - i - (b.length - j)) > 2)
            return 3;
        return 1 + editsAfterFirst(a, i, b, j);
    }

    private static int editsAfterFirst(int[] a, int i, int[] b, int j)
    {
        int best = atMostOne(a, i + 1, b, j + 1);
        best = Math.min(best, atMostOne(a, i, b, j + 1));
        best = Math.min(best, atMostOne(a, i + 1, b, j));
        if (i + 1 < a.length && j + 1 < b.length && a[i] == b[j + 1] && a[i + 1] == b[j])
            best = Math.min(best, atMostOne(a, i + 2, b, j + 2));
        return best;
    }

    /** @return the edits between two rests if there is one at most, otherwise 2 */
    private static int atMostOne(int[] a, int i, int[] b, int j)
    {
        while (i < a.length && j < b.length && a[i] == b[j])
        {
            i++;
            j++;
        }
        if (i == a.length && j == b.length)
            return 0;
        boolean isOne = Arrays.equals(a, Math.min(i + 1, a.length), a.length, b, Math.min(j + 1, b.length), b.length)
                        || i < a.length && Arrays.equals(a, i + 1, a.length, b, j, b.length)
                        || j < b.length && Arrays.equals(a, i, a.length, b, j + 1, b.length)
                        || i + 1 < a.length && j + 1 < b.length && a[i] == b[j + 1] && a[i + 1] == b[j] && Arrays.equals(a, i + 2, a.length, b, j + 2, b.length);
        return isOne ? 1 : 2;
    }

    private static Wanted wanted(Random random, List<Row> rows)
    {
        // most often one that a row has
        List<String> strings = rows.get(random.nextInt(rows.size())).strings;
        String string = strings.isEmpty() || random.nextInt(4) == 0 ? word(random, 8, LETTERS.length) : strings.get(0);
        int[] letters = string.codePoints().toArray();
        if (random.nextInt(4) == 0 && letters.length > 5 && letters.length < 60)
        {
            int[] other = letters.clone();
            other[random.nextInt(other.length)] = 'x';
            return fuzzy(new String(other, 0, other.length), 1 + random.nextInt(2), random.nextInt(3));
        }
        StringBuilder pattern = new StringBuilder(random.nextInt(3) == 0 ? "%" : "");
        int from = pattern.length() == 0 || letters.length == 0 ? 0 : random.nextInt(letters.length);
        int to = letters.length == 0 ? 0 : from + 1 + random.nextInt(Math.min(random.nextBoolean() ? 3 : 200, letters.length - from));
        for (int i = from; i < to; i++)
            pattern.append(random.nextInt(8) == 0 ? "_" : random.nextInt(12) == 0 ? "%" : new String(letters, i, 1));
        if (to < letters.length || random.nextInt(4) == 0)
            pattern.append('%');
        if (pattern.length() < 12 && random.nextInt(3) == 0)
            return regex(random, pattern.toString());
        return like(pattern.toString().replace("%", "").isEmpty() ? pattern + "a" : pattern.toString());
    }

    private static List<Integer> expected(List<Row> rows, Wanted wanted, int few)
    {
        List<Integer> expected = new ArrayList<>();
        for (int row = 0; row < rows.size(); row++)
        {
            if (rows.get(row).strings.stream().anyMatch(wanted.matches) && (few < 0 || rows.get(row).few < few))
                expected.add(row);
        }
        return expected;
    }

    private static List<Integer> rows(SegmentReader segment, List<SegmentCondition> conditions, int batch) throws IOException
    {
        List<Integer> all = new ArrayList<>();
        int[] found = new int[batch];
        try (RowSearch search = RowSearch.open(segment, tableRows(segment.rowCount()), conditions, new int[]{ 0, segment.rowCount() }, true, steps -> {}))
        {
            for (int count = search.next(found); count > 0; count = search.next(found))
            {
                for (int i = 0; i < count; i++)
                    all.add(found[i]);
            }
        }
        return all;
    }

    private static TableRows tableRows(int rows)
    {
        return new TableRows()
        {
            @Override
            public long token(int row)
            {
                return row;
            }

            @Override
            public ByteBuffer key(int row)
            {
                return ByteBufferUtil.bytes(row);
            }

            @Override
            public int firstRowAfter(long token, ByteBuffer key)
            {
                return token < rows ? (int) token + 1 : rows;
            }
        };
    }

    private static MemorySegment memory(List<Row> rows, boolean hasGrams)
    {
        MemorySegment memory = new MemorySegment(new OpOrder(), BufferType.OFF_HEAP, hasGrams ? Set.of("s") : Set.of(), null);
        for (Row row : rows)
            memory.add(ByteBufferUtil.bytes(row.json));
        return memory;
    }

    private SegmentFiles write(MemorySegment memory) throws IOException
    {
        SegmentFiles files = new SegmentFiles(new File(folder.newFolder()));
        int[] map = new int[memory.rows()];
        for (int row = 0; row < map.length; row++)
            map[row] = row;
        try (SegmentWriter writer = compression == null ? new SegmentWriter(files, map.length, 4096) : new SegmentWriter(files, map.length, compression))
        {
            new SegmentMerge(List.of(memory.source()), List.of(map), List.of(writer), new int[]{ 0, map.length }).write();
        }
        return files;
    }

    @Test
    public void testFailureAfterOpeningGrams() throws Throwable
    {
        assumeFalse(isCached || compression != null);
        MemorySegment memory = new MemorySegment(new OpOrder(), BufferType.OFF_HEAP, Set.of("s"), null);
        for (int i = 0; i < 1000; i++)
            memory.add(ByteBufferUtil.bytes(i % 2 == 0 ? "{\"s\":\"abcdef\"}" : "{\"s\":\"xyz\"}"));
        SegmentCondition condition = SegmentCondition.matching("s", StringPattern.like("%abcdef%", null), true, NO_LIMIT);
        try (SegmentReader segment = new SegmentReader(write(memory)))
        {
            long used = BufferPools.forNetworking().usedSizeInBytes();
            Injections.inject(Injections.newCustom("no_column")
                                        .add(InvokePointBuilder.newInvokePoint().onClass(SegmentReader.class).onMethod("column"))
                                        .add(ActionBuilder.newActionBuilder().actions().doThrow(IOException.class, "\"No column\""))
                                        .build());
            try
            {
                assertThatThrownBy(() -> rows(segment, List.of(condition), 10)).hasMessage("No column");
            }
            finally
            {
                Injections.deleteAll();
            }
            assertEquals(used, BufferPools.forNetworking().usedSizeInBytes());
        }
    }

    private SegmentReader segment(MemorySegment memory) throws IOException
    {
        SegmentFiles files = write(memory);
        if (!isCached)
            return new SegmentReader(files.forSearches()).forSearch(null);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false))
        {
            Prefetches ofSearch = new Prefetches();
            prefetches.add(ofSearch);
            return new SegmentReader(files.forSearches()).forSearch(ofSearch);
        }
    }

    private static JsonValue number(int value) throws Exception
    {
        return DocumentParser.parse(ByteBufferUtil.bytes("{\"v\":" + value + '}'), 100, 1000).root().get("v");
    }

    /**
     * The next keys are asked for before they are read if the first ones come from the disk, and not if they are in memory.
     */
    @Test
    public void testKeysAreAskedFor() throws Throwable
    {
        // a search through the chunk cache has no clock
        assumeFalse(isCached);
        List<Row> rows = new ArrayList<>();
        for (int id = 0; id < 20_000; id++)
        {
            String string = String.format("%05d-%d", id * 7919 % 20_000, id);
            rows.add(new Row("{\"id\":" + id + ",\"s\":\"" + string + "\"}", List.of(string), 0, id));
        }
        SegmentFiles plain = write(memory(rows, false));
        SegmentFiles grams = write(memory(rows, true));
        Injections.Counter asked = Injections.newCounter("asked_for_keys")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(SegmentReader.class).onMethod("askForKeys"))
                                             .build();
        Injections.inject(asked);
        try
        {
            for (boolean isSlow : new boolean[]{ false, true })
            {
                SegmentReader.slowReadNanos = isSlow ? -1 : Long.MAX_VALUE;
                for (Wanted wanted : List.of(like("%4711-%"), like("_4711-%"), like("0%7"), fuzzy("04711-1", 1, 0)))
                {
                    for (boolean hasGrams : new boolean[]{ false, true })
                    {
                        try (SegmentReader segment = new SegmentReader((hasGrams ? grams : plain).forSearches()).forSearch(null))
                        {
                            asked.reset();
                            assertEquals(wanted.text, expected(rows, wanted, -1), rows(segment, List.of(SegmentCondition.matching("s", wanted.pattern, hasGrams, NO_LIMIT)), 100));
                            assertEquals(wanted.text, isSlow, asked.get() > 0);
                        }
                    }
                }
                try (SegmentReader segment = new SegmentReader(plain.forSearches()).forSearch(null))
                {
                    asked.reset();
                    List<Integer> range = IntStream.range(5000, 6000).boxed().collect(Collectors.toList());
                    assertEquals(range, rows(segment, List.of(SegmentCondition.range("id", number(5000), true, number(6000), false)), 100));
                    assertEquals(isSlow, asked.get() > 0);
                }
            }
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    @Test
    public void testValuesOfAnyType() throws Exception
    {
        String[] documents = { "{\"s\":\"MX-4410-B\",\"n\":4410}", "{\"s\":null}", "{\"s\":\"mx_4410\"}", "{}", "{\"s\":\"\"}", "{\"s\":\"a%b\"}", "{\"s\":\"é\uD834\uDD1Ex\"}",
                               "{\"s\":[\"ab\",4410,[\"x4410\"],\"44104410\"]}", "{\"s\":{\"s\":\"4410\"}}", "not JSON" };
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (String document : documents)
            memory.add(ByteBufferUtil.bytes(document));
        try (SegmentReader segment = segment(memory))
        {
            assertRows(memory, segment, "s", "%4410%", 0, 2, 7);
            assertRows(memory, segment, "n", "%4410%");
            assertRows(memory, segment, "s", "MX%", 0);
            assertRows(memory, segment, "s", "mx_4410", 2);
            assertRows(memory, segment, "s", "__x", 6);
            assertRows(memory, segment, "s", "a%b", 5, 7);
            assertRows(memory, segment, "s", "ab", 7);
            assertRows(memory, segment, "s", "a%", 5, 7);
            assertRows(memory, segment, "s", "_%", 0, 2, 5, 6, 7);
            assertRows(memory, segment, "s.s", "4%", 8);
            assertRows(memory, segment, "s.&0", "a%", 7);
            assertRows(memory, segment, "other", "%a%");
        }
    }

    private static void assertRows(MemorySegment memory, SegmentReader segment, String path, String pattern, Integer... expected) throws IOException
    {
        List<SegmentCondition> conditions = List.of(SegmentCondition.matching(path, StringPattern.like(pattern, null), false, NO_LIMIT));
        assertThat(rows(segment, conditions, 10)).as(pattern).containsExactly(expected);
        assertThat(new MemorySearch.Shard(memory, tableRows(memory.rows())).rows(conditions, false, NO_LIMIT).toArray()).as(pattern).containsExactly(expected);
    }

    /**
     * The rows of so many strings aren't kept, and the values of the elements of an array have no order by row.
     */
    @Test
    public void testManyStringsInElements() throws Exception
    {
        MemorySegment memory = new MemorySegment(new OpOrder());
        int rows = 20_000;
        for (int row = 0; row < rows; row++)
            memory.add(ByteBufferUtil.bytes("{\"v\":[{},{\"x\":\"red" + row + "\"},{\"x\":[\"blue" + row + "\"]}],\"t\":[\"red" + row + "\"]}"));
        try (SegmentReader segment = segment(memory))
        {
            for (String path : new String[]{ "v.&*.x", "v.&*", "t.&*" })
            {
                for (String pattern : new String[]{ "r%", "%ed%", "blue%" })
                {
                    boolean isFound = path.equals("v.&*.x") || path.equals("t.&*") && !pattern.equals("blue%");
                    assertThat(rows(segment, List.of(SegmentCondition.matching(path, StringPattern.like(pattern, null), false, steps -> {})), 100)).as("%s, %s", path, pattern).hasSize(isFound ? rows : 0);
                }
            }
        }
    }

    @Test
    public void testLimit() throws Exception
    {
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (int row = 0; row < 20_000; row++)
            memory.add(ByteBufferUtil.bytes("{\"s\":\"" + row * 7919 % 100_000 + "-" + row + "\",\"few\":" + row % 5000 + '}'));
        try (SegmentReader segment = segment(memory))
        {
            // each of 20,000 strings is walked over
            assertTooExpensive(memory, segment, "%-4410%", 20_000 * SearchSteps.KEY_WALKED);
            List<SegmentCondition> found = List.of(limited("%-4410%", 450_000));
            // a search pays once for all of its pages, and as much when another one has found the rows before
            for (int page = 0; page < 5; page++)
                assertThat(rows(segment, found, 10)).containsExactly(4410);
            assertThatThrownBy(() -> rows(segment, List.of(limited("%-4410%", 20_000 * SearchSteps.KEY_WALKED)), 10)).isInstanceOf(SearchTooExpensiveException.class);
            // only the blocks with strings that begin like the pattern are read
            assertThat(rows(segment, List.of(limited("470__-1395", 30_000)), 10)).containsExactly(1395);
            // the strings of four rows are looked up
            assertThat(rows(segment, List.of(SegmentCondition.anyOf("few", number(4410)), limited("%-4410", 30_000)), 10)).containsExactly(4410);
        }
    }

    /**
     * Long strings that begin alike take about as long as short ones, so a search may look at as many of them.
     */
    @Test
    public void testLimitOfStringsThatShareStarts() throws Exception
    {
        String start = Strings.repeat("shared", 20);
        int rows = 20_000;
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (int row = 0; row < rows; row++)
            memory.add(ByteBufferUtil.bytes("{\"s\":\"" + start + row + "\"}"));
        try (SegmentReader segment = segment(memory))
        {
            assertThat(rows(segment, List.of(limited("%d4410%", 450_000)), 10)).containsExactly(4410);
        }
    }

    /**
     * The walks of several threads give what they find to the search, whether or not the cache of filters takes it.
     */
    @Test
    public void testThreadsHelpWithoutCache() throws Throwable
    {
        MemorySegment memory = new MemorySegment(new OpOrder());
        for (int row = 0; row < 20_000; row++)
            memory.add(ByteBufferUtil.bytes("{\"s\":\"" + row * 7919 % 100_000 + "-" + row + "\",\"e\":[\"" + row + "\"]}"));
        long capacity = FilterCache.instance.capacity();
        long nanosAlone = SharedWalk.nanosAlone;
        SharedWalk.nanosAlone = 0;
        Injections.Counter walks = Injections.newCounter("walks_over_strings")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(PatternMatches.class).onMethod("walkOverKeys"))
                                             .build();
        Injections.inject(walks);
        try (SegmentReader first = segment(memory); SegmentReader second = segment(memory))
        {
            for (long ofTest : new long[]{ 0, 64 << 20 })
            {
                FilterCache.instance.setCapacity(ofTest);
                SegmentReader segment = first.forSearch(null);
                SegmentReader other = second.forSearch(null);
                AtomicInteger shared = new AtomicInteger();
                SearchLimit limit = new SearchLimit()
                {
                    @Override
                    public void spend(int steps)
                    {
                    }

                    @Override
                    public void shareWork(SharedWork work)
                    {
                        shared.incrementAndGet();
                    }
                };
                List<SegmentCondition> conditions = List.of(SegmentCondition.matching("s", StringPattern.like("%-4410%", null), false, limit));
                walks.reset();
                List<int[]> all = List.of(new int[]{ 0, segment.rowCount() }, new int[]{ 0, other.rowCount() });
                PatternMatches.findInAll(List.of(segment, other), all, conditions, limit);
                assertThat(shared.get()).as("capacity " + ofTest).isOne();
                assertThat(rows(segment, conditions, 10)).containsExactly(4410);
                assertThat(rows(other, conditions, 10)).containsExactly(4410);
                // one for each segment, as the search takes what was found before, also for a count with conditions of its own
                assertThat(rows(segment, List.of(SegmentCondition.matching("s", StringPattern.like("%-4410%", null), false, limit)), 10)).containsExactly(4410);
                assertThat(walks.get()).as("capacity " + ofTest).isEqualTo(2);

                // the strings with a start are in one place, which the search goes to itself, but not if they are in arrays
                PatternMatches.findInAll(List.of(segment, other), all, List.of(SegmentCondition.matching("s", StringPattern.like("4410%", null), false, limit)), limit);
                assertThat(shared.get()).as("capacity " + ofTest).isOne();
                PatternMatches.findInAll(List.of(segment, other), all, List.of(SegmentCondition.matching("e", StringPattern.like("4410%", null), false, limit)), limit);
                assertThat(shared.get()).as("capacity " + ofTest).isEqualTo(2);
            }
        }
        finally
        {
            Injections.deleteAll();
            SharedWalk.nanosAlone = nanosAlone;
            FilterCache.instance.setCapacity(capacity);
        }
    }

    /**
     * The strings that match are in a few places far apart, so the search goes from one to the next.
     */
    @Test
    public void testBlocksWithoutAMatchAreLeftOut() throws Exception
    {
        int rows = 40_000;
        MemorySegment memory = new MemorySegment(new OpOrder());
        List<String> strings = new ArrayList<>();
        for (int row = 0; row < rows; row++)
        {
            strings.add(String.format("%05d-%d", row * 7919 % 100_000, row));
            memory.add(ByteBufferUtil.bytes("{\"s\":\"" + strings.get(row) + "\"}"));
        }
        try (SegmentReader segment = segment(memory))
        {
            for (Wanted wanted : List.of(like("_71%"), like("__345-%"), like("_9_9_-%7"), like("3_00%"), fuzzy(strings.get(4711), 1, 0), fuzzy(strings.get(4712), 2, 0)))
            {
                List<Integer> expected = new ArrayList<>();
                for (int row = 0; row < rows; row++)
                {
                    if (wanted.matches.test(strings.get(row)))
                        expected.add(row);
                }
                assertThat(expected).as(wanted.text).isNotEmpty();
                SegmentCondition condition = SegmentCondition.matching("s", wanted.pattern, false, NO_LIMIT);
                assertThat(rows(segment, List.of(condition), 1000)).as(wanted.text).isEqualTo(expected);
            }
            // far fewer than all of them are read
            assertThat(rows(segment, List.of(limited("_71%", 250_000)), 1000)).hasSize(400);
        }
    }

    /**
     * Hardly any block has the part of the pattern, of which a key often has only the last bytes and shares the others with the one before.
     */
    @Test
    public void testRarePartsOfStrings() throws Exception
    {
        int rows = 20_000;
        MemorySegment memory = new MemorySegment(new OpOrder());
        List<String> strings = new ArrayList<>();
        for (int row = 0; row < rows; row++)
        {
            // some are cut in the index
            String end = row % 1000 == 7 ? "-" + "long".repeat(SegmentKeys.MAX_STRING_BYTES / 4) : "";
            strings.add(row / 50 + "-" + row * 7919 % 10_000 + "-" + row % 50 + end);
            memory.add(ByteBufferUtil.bytes("{\"r\":\"" + row + "\",\"s\":\"" + strings.get(row) + "\",\"t\":[\"" + strings.get(row) + "\"]}"));
        }
        try (SegmentReader segment = segment(memory))
        {
            for (int row = 0; row < rows; row += 97)
            {
                String string = strings.get(row);
                for (String part : List.of("-" + row * 7919 % 10_000 + "-", string.substring(1, Math.min(7, string.length())), "-" + string.split("-")[1] + "-" + row % 50))
                {
                    for (String path : List.of("s", "t.&*"))
                    {
                        SegmentCondition condition = SegmentCondition.matching(path, StringPattern.like("%" + part + "%", null), false, NO_LIMIT);
                        Set<Integer> found = new HashSet<>(rows(segment, List.of(condition), rows));
                        // those that are cut are left to the document
                        IntStream.range(0, rows).filter(other -> strings.get(other).contains(part)).forEach(other -> assertThat(found).as(part).contains(other));
                        found.removeIf(other -> strings.get(other).contains(part) || strings.get(other).length() >= SegmentKeys.MAX_STRING_BYTES);
                        assertThat(found).as("%s at %s", part, path).isEmpty();
                    }
                }
            }
        }
    }

    /**
     * If nearly all strings have the pieces of a pattern, it takes less to walk over the strings than to look up each of them. The pieces still tell which long strings can't match.
     */
    @Test
    public void testFrequentAndRarePiecesOfStrings() throws Exception
    {
        int rows = 20_000;
        MemorySegment memory = new MemorySegment(new OpOrder(), BufferType.OFF_HEAP, Set.of("s"), null);
        List<String> strings = new ArrayList<>();
        for (int row = 0; row < rows; row++)
        {
            String end = row % 100 == 7 ? "long".repeat(SegmentKeys.MAX_STRING_BYTES / 4) : "";
            strings.add((row % 50 == 7 ? "a " : "the ") + "number " + row + ' ' + end + (row % 1000 == 7 ? " the end" : ""));
            memory.add(ByteBufferUtil.bytes("{\"s\":\"" + strings.get(row) + "\"}"));
        }
        try (SegmentReader segment = segment(memory))
        {
            for (String part : List.of("the", "number 4711 ", "the number 12"))
            {
                // a look-up for each of the rows with "the" would take 20 million
                SearchLimit limit = limit(part.equals("the") ? 1_000_000 : 100_000 + 2000 * strings.stream().filter(string -> string.contains(part)).count());
                SegmentCondition condition = SegmentCondition.matching("s", StringPattern.like("%" + part + "%", null), true, limit);
                // of a string that is longer than its key only a read tells, unless it lacks a piece
                List<Integer> toRead = new ArrayList<>();
                long count = RowSearch.count(segment, List.of(condition), null, new int[]{ 0, rows }, new int[0], toRead::add, null, steps -> {});
                assertThat(toRead).as(part).allMatch(row -> strings.get(row).contains(part));
                assertThat(count + toRead.size()).as(part).isEqualTo(strings.stream().filter(string -> string.contains(part)).count());
            }
        }
    }

    @Test
    public void testPiecesOfStringsWithOneLongStart() throws Exception
    {
        int rows = 20_000;
        MemorySegment memory = new MemorySegment(new OpOrder(), BufferType.OFF_HEAP, Set.of("s"), null);
        String start = "x".repeat(SegmentKeys.MAX_STRING_BYTES);
        for (int row = 0; row < rows; row++)
            memory.add(ByteBufferUtil.bytes("{\"s\":\"" + start + (row % 1000 == 7 ? " needle " : " other ") + row + "\"}"));
        try (SegmentReader segment = segment(memory))
        {
            SegmentCondition condition = SegmentCondition.matching("s", StringPattern.like("%needle%", null), true, NO_LIMIT);
            List<Integer> toRead = new ArrayList<>();
            assertThat(RowSearch.count(segment, List.of(condition), null, new int[]{ 0, rows }, new int[0], toRead::add, null, NO_LIMIT)).isZero();
            assertThat(toRead).hasSize(rows / 1000).allMatch(row -> row % 1000 == 7);
        }
    }

    @Test
    public void testWalksAheadOfACountInFewRows() throws Throwable
    {
        int rows = 20_000;
        MemorySegment memory = new MemorySegment(new OpOrder(), BufferType.OFF_HEAP, Set.of("s"), null);
        for (int row = 0; row < rows; row++)
            memory.add(ByteBufferUtil.bytes("{\"s\":\"the number " + row + "\"}"));
        long capacity = FilterCache.instance.capacity();
        FilterCache.instance.setCapacity(0);
        Injections.Counter walks = Injections.newCounter("walks_ahead_of_a_count")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(PatternMatches.class).onMethod("walkOverKeys"))
                                             .build();
        Injections.inject(walks);
        try (SegmentReader first = segment(memory); SegmentReader second = segment(memory))
        {
            for (boolean hasPieces : new boolean[]{ false, true })
            {
                for (int end : new int[]{ 0, 10, rows })
                {
                    List<SegmentReader> segments = List.of(first.forSearch(null), second.forSearch(null));
                    List<SegmentCondition> conditions = List.of(SegmentCondition.matching("s", StringPattern.like("%the%", null), hasPieces, NO_LIMIT));
                    int[] runs = end == 0 ? new int[0] : new int[]{ 0, end };
                    walks.reset();
                    PatternMatches.findInAll(segments, List.of(runs, runs), conditions, NO_LIMIT);
                    long count = 0;
                    for (SegmentReader segment : segments)
                        count += end == 0 ? 0 : RowSearch.count(segment, conditions, null, runs, new int[0], row -> {}, null, NO_LIMIT);
                    assertThat(count).isEqualTo(2L * end);
                    assertThat(walks.get()).as("rows %d, pieces %s", end, hasPieces).isEqualTo(end == rows ? 2 : 0);
                }
            }
        }
        finally
        {
            Injections.deleteAll();
            FilterCache.instance.setCapacity(capacity);
        }
    }

    private static SearchLimit limit(long max)
    {
        AtomicLong left = new AtomicLong(max);
        return steps -> {
            if (left.addAndGet(-steps) < 0)
                throw new SearchTooExpensiveException("More than " + max);
        };
    }

    private static SegmentCondition limited(String pattern, long max)
    {
        return SegmentCondition.matching("s", StringPattern.like(pattern, null), false, limit(max));
    }

    private static void assertTooExpensive(MemorySegment memory, SegmentReader segment, String pattern, long max)
    {
        assertThatThrownBy(() -> rows(segment, List.of(limited(pattern, max)), 10)).isInstanceOf(SearchTooExpensiveException.class);
        assertThatThrownBy(() -> new MemorySearch.Shard(memory, tableRows(memory.rows())).rows(List.of(limited(pattern, max)), false, NO_LIMIT))
        .isInstanceOf(SearchTooExpensiveException.class);
    }

    /**
     * Each way of the search has its turn: a walk over the keys, a look at the values of a few rows, and one that changes from the second to the first.
     */
    @Test
    public void testRandomPatterns() throws Exception
    {
        for (int seed = 0; seed < 24; seed++)
        {
            Random random = new Random(seed);
            boolean isPlain = seed % 2 == 0;
            // few different strings, or nearly as many as rows
            int maxLength = new int[]{ 2, 6, 24 }[seed / 2 % 3];
            List<Row> rows = new ArrayList<>();
            int count = 100 + random.nextInt(9000);
            for (int id = 0; id < count; id++)
                rows.add(row(random, id, maxLength, isPlain));
            boolean hasGrams = seed % 4 > 1;
            MemorySegment memory = memory(rows, hasGrams);
            MemorySearch.Shard shard = new MemorySearch.Shard(memory, tableRows(rows.size()));
            MemorySearch memorySearch = new MemorySearch(List.of(shard));
            try (SegmentReader segment = segment(memory))
            {
                for (int i = 0; i < 150; i++)
                {
                    Wanted wanted = wanted(random, rows);
                    String message = "seed " + seed + ", " + wanted.text;
                    SegmentCondition pattern = SegmentCondition.matching("s", wanted.pattern, hasGrams, NO_LIMIT);
                    int few = random.nextInt(3) == 0 ? 1 + random.nextInt(49) : -1;
                    List<SegmentCondition> conditions = new ArrayList<>();
                    if (few > 0)
                        conditions.add(SegmentCondition.range("few", null, false, number(few), false));
                    // an id leaves one row
                    int id = random.nextInt(8) == 0 ? random.nextInt(rows.size()) : -1;
                    if (id >= 0)
                        conditions.add(SegmentCondition.anyOf("id", number(id)));
                    conditions.add(pattern);
                    List<Integer> expected = expected(rows, wanted, few);
                    if (id >= 0)
                        expected.removeIf(row -> row != id);

                    assertFound(message, rows, expected, rows(segment, conditions, 1 + random.nextInt(300)), few, id, true, false);
                    assertFilter(message, segment, random, rows, expected, conditions, few, id);
                    List<Integer> inMemory = new ArrayList<>();
                    for (int row : shard.rows(conditions, false, NO_LIMIT).toArray())
                        inMemory.add(row);
                    assertFound(message, rows, expected, inMemory, few, id, false, hasGrams);
                    assertExactInMemory(message, memory, rows, expected, conditions);
                    int other = random.nextInt(rows.size());
                    TreeSet<Integer> withOther = new TreeSet<>(expected(rows, wanted, -1));
                    withOther.add(other);
                    assertExactInMemory(message, memory, rows, withOther, List.of(SegmentCondition.union(List.of(pattern, SegmentCondition.anyOf("id", number(other))))));
                    if (isPlain)
                        assertPages(message, segment, memorySearch, rows, expected, conditions, random);
                }
            }
        }
    }

    private static void assertExactInMemory(String message, MemorySegment memory, List<Row> rows, Collection<Integer> expected, List<SegmentCondition> conditions) throws IOException
    {
        List<Integer> found = new ArrayList<>();
        for (int row : new MemorySearch.Shard(memory, tableRows(rows.size())).rows(conditions, true, NO_LIMIT).toArray())
        {
            // the keys have only the start of a long string
            if (expected.contains(row) || !rows.get(row).hasLongString())
                found.add(row);
        }
        assertThat(found).as(message).containsExactlyElementsOf(expected);
    }

    /**
     * The document decides about long strings, and about arrays if very many rows match.
     */
    private static void assertFound(String message, List<Row> rows, List<Integer> expected, List<Integer> found, int few, int id, boolean isOnDisk, boolean isByGrams)
    {
        assertThat(found).as(message).isSorted().doesNotHaveDuplicates().containsAll(expected);
        List<Integer> others = new ArrayList<>(found);
        others.removeAll(new HashSet<>(expected));
        for (int other : others)
        {
            Row row = rows.get(other);
            boolean isUnknown = row.hasLongString() || isOnDisk && row.isArray() || isByGrams || !isOnDisk && (few > 0 || id >= 0) && found.size() <= 64;
            assertThat(isUnknown).as(message + ": " + row.json).isTrue();
            assertThat(few < 0 || row.few < few).as(message).isTrue();
        }
    }

    /**
     * As a search for words asks: either for a list, which can have rows that don't match, or for one row after the other.
     */
    private static void assertFilter(String message, SegmentReader segment, Random random, List<Row> rows, List<Integer> expected, List<SegmentCondition> conditions, int few, int id) throws IOException
    {
        int[] all = { 0, rows.size() };
        try (SegmentFilter filter = new SegmentFilter(segment, tableRows(rows.size()), conditions, all, NO_LIMIT))
        {
            List<Integer> listed = new ArrayList<>();
            RowIterator list = filter.rows();
            for (int row = list.next(); row != RowIterator.END; row = list.next())
                listed.add(row);
            assertThat(listed).as(message).isSorted().doesNotHaveDuplicates().containsAll(expected);
        }
        try (SegmentFilter filter = new SegmentFilter(segment, tableRows(rows.size()), conditions, all, NO_LIMIT))
        {
            TreeSet<Integer> asked = new TreeSet<>(expected);
            for (int i = random.nextInt(400); i > 0; i--)
                asked.add(random.nextInt(rows.size()));
            List<Integer> found = new ArrayList<>();
            for (int row : asked)
            {
                if (filter.matches(row))
                    found.add(row);
            }
            assertFound(message, rows, expected, found, few, id, true, false);
        }
    }

    private static void assertPages(String message, SegmentReader segment, MemorySearch memory, List<Row> rows, List<Integer> expected, List<SegmentCondition> conditions, Random random) throws IOException
    {
        boolean isDescending = random.nextBoolean();
        int limit = 1 + random.nextInt(60);
        // the order of the ids is that of the rows, the other path has many rows for each value
        boolean isById = random.nextBoolean();
        List<Integer> sorted = new ArrayList<>(expected);
        Comparator<Integer> order = Comparator.comparingInt(row -> isById ? rows.get(row).id : rows.get(row).few);
        sorted.sort((isDescending ? order.reversed() : order).thenComparing(Comparator.naturalOrder()));
        List<Integer> page = sorted.subList(0, Math.min(limit, sorted.size()));
        String path = isById ? "id" : "few";
        List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment, tableRows(rows.size()), 0));
        for (SortedSearch.Way way : SortedSearch.Way.values())
            assertThat(rowsOf(new SortedSearch(inputs, path, isDescending, conditions, null, limit, way).search())).as(message + ' ' + way).isEqualTo(page);
        if (conditions.size() == 1 && conditions.get(0).grams.isEmpty())
            assertThat(rowsOf(memory.page(path, isDescending, conditions, null, limit, steps -> {}))).as(message).isEqualTo(page);
    }

    private static List<Integer> rowsOf(List<SortedSearch.Hit> hits)
    {
        List<Integer> rows = new ArrayList<>();
        for (SortedSearch.Hit hit : hits)
            rows.add(hit.row);
        return rows;
    }
}
