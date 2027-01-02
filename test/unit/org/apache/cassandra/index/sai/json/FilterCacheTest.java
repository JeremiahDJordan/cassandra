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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import com.google.common.hash.HashCode;
import com.google.common.hash.Hashing;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.text.FilterCache;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.utils.ObjectSizes;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Searches whose filters come again, which take the rows of their conditions from a cache.
 */
public class FilterCacheTest extends JsonIndexTester
{
    private static final String[] WORDS = { "red", "blue", "shoe", "shirt", "shoes", "green", "redder" };
    private static final String LIST = "{\"terms\": {\"tags\": [" + IntStream.range(0, 60).filter(tag -> tag % 3 > 0).mapToObj(tag -> "\"t" + tag + '"').collect(Collectors.joining(", ")) + "]}}";
    private static final String[] FILTERS = { LIST,
                                              "{\"terms\": {\"price\": [1, 2, 3, 5, 8, 13, 21, 34, 55]}}",
                                              "{\"terms\": {\"price\": [7, 70, 71]}}",
                                              "{\"range\": {\"price\": {\"gte\": 10, \"lt\": 40}}}",
                                              "{\"range\": {\"price\": {\"gte\": 3}}}",
                                              "{\"range\": {\"tags\": {\"gte\": \"t2\", \"lt\": \"t5\"}}}",
                                              "{\"term\": {\"brand\": \"b1\"}}",
                                              "{\"prefix\": {\"brand\": \"b\"}}",
                                              "{\"wildcard\": {\"brand\": \"*1\"}}",
                                              "{\"match\": {\"title\": \"red shoe\"}}",
                                              "{\"match\": {\"title\": {\"query\": \"red shoe\", \"operator\": \"and\"}}}",
                                              "{\"match_bool_prefix\": {\"title\": \"sho\"}}",
                                              "{\"match\": {\"title\": {\"query\": \"shos\", \"fuzziness\": 1}}}",
                                              "{\"exists\": {\"field\": \"price\"}}" };
    private static final String[] ENDS = { "", ", \"sort\": [{\"price\": \"asc\"}]", ", \"sort\": [{\"price\": \"desc\"}, {\"brand\": \"asc\"}]", ", \"track_total_hits\": true" };

    private long capacity;

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @Before
    public void rememberCapacity()
    {
        capacity = FilterCache.instance.capacity();
    }

    @After
    public void restoreCapacity()
    {
        FilterCache.instance.setCapacity(capacity);
        RowSearch.rowsOfWindow = 1 << 20;
    }

    private void createRows()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, price int, brand text, title text, tags set<text>)");
        disableCompaction();
        createRowIndex();
    }

    private void createRowIndex()
    {
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
    }

    private void writeRow(Random random, int pk)
    {
        execute("INSERT INTO %s (pk, price, brand, title, tags) VALUES (?, ?, ?, ?, ?)", pk, random.nextInt(10) == 0 ? null : random.nextInt(60), "b" + random.nextInt(3),
                WORDS[random.nextInt(WORDS.length)] + ' ' + WORDS[random.nextInt(WORDS.length)], set("t" + random.nextInt(90), "t" + random.nextInt(90)));
    }

    private Object[][] search(String search)
    {
        return getRows(execute("SELECT pk FROM %s WHERE expr(" + index + ", '{" + search + "}') LIMIT 15"));
    }

    private Object[][] count(String search)
    {
        return getRows(execute(countOf(search)));
    }

    private String countOf(String search)
    {
        return "SELECT count(*) FROM %s WHERE expr(" + index + ", '{" + search + "}')";
    }

    private static String filter(String... members)
    {
        return "\"query\": {\"bool\": {\"filter\": [" + String.join(", ", members) + "]}}";
    }

    /**
     * @param searches that were asked before, so that the cache has their conditions
     */
    private void assertSameWithCache(List<String> searches, String as)
    {
        FilterCache.instance.setCapacity(0);
        List<Object[][]> expected = new ArrayList<>();
        for (String search : searches)
        {
            for (String end : ENDS)
                expected.add(search(search + end));
            expected.add(count(search));
        }
        FilterCache.instance.setCapacity(64 << 20);
        for (int time = 0; time < 3; time++)
        {
            int i = 0;
            for (String search : searches)
            {
                for (String end : ENDS)
                    assertThat(search(search + end)).as(as + ' ' + time + ' ' + search + end).isDeepEqualTo(expected.get(i++));
                assertThat(count(search)).as(as + ' ' + time + " count " + search).isDeepEqualTo(expected.get(i++));
            }
        }
    }

    @Test
    public void testRandomRows()
    {
        createRows();
        Random random = new Random(7);
        List<String> searches = new ArrayList<>();
        for (String filter : FILTERS)
        {
            searches.add(filter(filter));
            searches.add("\"query\": {\"bool\": {\"must_not\": " + filter + "}}");
            searches.add("\"query\": {\"bool\": {\"must\": {\"match\": {\"title\": \"blue shirt\"}}, \"filter\": " + filter + "}}");
        }
        for (int i = 0; i < 12; i++)
            searches.add(filter(FILTERS[random.nextInt(FILTERS.length)], FILTERS[random.nextInt(FILTERS.length)], FILTERS[random.nextInt(FILTERS.length)]));
        long hits = FilterCache.instance.metrics().hits();
        for (int round = 0; round < 7; round++)
        {
            for (int i = 0; i < 200; i++)
            {
                int pk = random.nextInt(600);
                if (round == 0 || random.nextInt(4) > 0)
                    writeRow(random, pk);
                else if (random.nextBoolean())
                    execute("UPDATE %s SET price = ?, tags = tags + {'t4'} WHERE pk = ?", random.nextInt(60), pk);
                else
                    execute("DELETE FROM %s WHERE pk = ?", pk);
            }
            if (round != 3)
                flush();
            if (round == 4)
                compact();
            if (round == 5)
            {
                dropIndex("DROP INDEX %s." + index);
                createRowIndex();
            }
            assertSameWithCache(searches, "round " + round);
        }
        assertThat(FilterCache.instance.metrics().hits()).isGreaterThan(hits);

        execute("TRUNCATE %s");
        for (String search : searches)
            assertThat(search(search)).isEmpty();
        for (int pk = 0; pk < 300; pk++)
            writeRow(random, pk);
        flush();
        assertSameWithCache(searches, "after the truncate");
    }

    /**
     * A pattern whose rows are found by its pieces. The index doesn't have all of a long string, so only its row tells whether it matches.
     */
    @Test
    public void testRowsOfAPatternWithPieces()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, price int, code text, codes set<text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'pattern_paths': 'code,codes'}");
        Random random = new Random(3);
        List<Set<String>> codes = new ArrayList<>();
        for (int pk = 0; pk < 5000; pk++)
        {
            String code = (pk % 50 == 0 ? "p".repeat(130) : "") + random.nextInt(100_000) + '-' + random.nextInt(1000);
            Set<String> others = Set.of("x" + random.nextInt(100_000), (pk % 70 == 0 ? "q".repeat(130) : "") + random.nextInt(100_000));
            execute("INSERT INTO %s (pk, price, code, codes) VALUES (?, ?, ?, ?)", pk, pk % 20, code, others);
            // searches look for one of the two columns in half of the rows
            codes.add(pk % 2 == 0 ? Set.of(code) : others);
            if (pk == 3000 || pk == 4500)
                flush();
        }
        for (int i = 0; i < 20; i++)
        {
            boolean isSet = i % 2 == 1;
            String piece = String.valueOf(100 + random.nextInt(900));
            long expected = 0;
            for (int pk = isSet ? 1 : 0; pk < codes.size(); pk += 2)
            {
                if (codes.get(pk).stream().anyMatch(code -> code.contains(piece)))
                    expected++;
            }
            String ofHalf = filter("{\"wildcard\": {\"" + (isSet ? "codes" : "code") + "\": \"*" + piece + "*\"}}",
                                   "{\"terms\": {\"price\": [" + IntStream.range(0, 10).mapToObj(n -> String.valueOf(2 * n + (isSet ? 1 : 0))).collect(Collectors.joining(", ")) + "]}}");
            for (int time = 0; time < 5; time++)
            {
                assertThat(count(ofHalf)).as(piece + ' ' + time).isDeepEqualTo(new Object[][]{ row(expected) });
                assertThat(execute("SELECT pk FROM %s WHERE expr(" + index + ", '{" + ofHalf + "}') LIMIT 5000").size()).as(piece + ' ' + time).isEqualTo((int) expected);
            }
        }
        String search = filter("{\"wildcard\": {\"code\": \"*477*\"}}");
        for (int time = 0; time < 2; time++)
            count(search);
        long found = FilterCache.instance.metrics().misses();
        long taken = FilterCache.instance.metrics().hits();
        for (int time = 0; time < 3; time++)
            count(search);
        assertThat(FilterCache.instance.metrics().misses()).isEqualTo(found);
        assertThat(FilterCache.instance.metrics().hits() - taken).isGreaterThanOrEqualTo(3 * 2);
    }

    /**
     * To find all rows of a pattern for later searches costs more than a page of them, which must not be refused for it. A second condition leaves ten rows.
     */
    @Test
    public void testRepeatedPageOfAPatternWithPieces()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, price int, code text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'pattern_paths': 'code'}");
        Random random = new Random(1);
        for (int pk = 0; pk < 20_000; pk++)
            execute("INSERT INTO %s (pk, price, code) VALUES (?, ?, ?)", pk, pk % 2000, letters(random, 50) + (pk % 33 == 0 ? "777" : "") + letters(random, 55));
        flush();
        String pattern = "{\"wildcard\": {\"code\": \"*777*\"}}";
        try (WithProperties properties = new WithProperties().set(JSON_INDEX_SEARCH_STEP_LIMIT, 300_000))
        {
            for (int time = 0; time < 4; time++)
            {
                assertThat(sortedPage(filter(pattern))).as("time " + time).isEqualTo(3);
                assertThat(sortedPage(filter("{\"term\": {\"price\": 33}}", pattern))).as("time " + time).isEqualTo(1);
            }
        }
    }

    /**
     * Any row with an array may not match, so the cache has two sets of rows for the pattern.
     */
    @Test
    public void testPatternWithPiecesInASmallCache()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, price int, codes set<text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'pattern_paths': 'codes'}");
        Random random = new Random(1);
        for (int pk = 0; pk < 20_000; pk++)
            execute("INSERT INTO %s (pk, price, codes) VALUES (?, ?, ?)", pk, pk % 2000, Set.of(letters(random, 50) + (pk % 15 == 0 ? "777" : "") + letters(random, 55), letters(random, 100)));
        flush();
        // an entry can have one of the sets, but not both
        FilterCache.instance.setCapacity(64_000);
        String search = filter("{\"wildcard\": {\"codes\": \"*777*\"}}");
        for (int time = 0; time < 2; time++)
            assertThat(sortedPage(search)).isEqualTo(3);
        long found = FilterCache.instance.metrics().misses();
        for (int time = 0; time < 4; time++)
            assertThat(sortedPage(search)).isEqualTo(3);
        assertThat(FilterCache.instance.metrics().misses()).isEqualTo(found);
    }

    private int sortedPage(String filter)
    {
        return execute("SELECT pk FROM %s WHERE expr(" + index + ", '{" + filter + ", \"sort\": [{\"price\": \"asc\"}]}') LIMIT 3").size();
    }

    private static String letters(Random random, int count)
    {
        StringBuilder text = new StringBuilder(count);
        for (int i = 0; i < count; i++)
            text.append((char) ('a' + random.nextInt(26)));
        return text.toString();
    }

    /**
     * The conditions that fill the cache were used often. One that is asked for from now on gets in after some searches, and those that are asked for once don't push it out.
     */
    @Test
    public void testNewConditionInFullCache()
    {
        FilterCache.instance.setCapacity(64 << 20);
        long[] segments = LongStream.generate(FilterCache::nextSegment).limit(10).toArray();
        for (int use = 0; use < 12; use++)
        {
            for (int other = 0; other < 300; other++)
                find(other, segments);
        }
        for (int use = 0; use < 30; use++)
            find(1000, segments);
        assertThat(find(1000, segments)).isEqualTo(segments.length);
        for (int once = 2000; once < 5000; once++)
        {
            find(once, segments);
            if (once % 10 == 0)
                assertThat(find(1000, segments)).isEqualTo(segments.length);
        }
    }

    /**
     * @return in how many segments the cache has the rows. They are found and kept in the others, as a search does it
     */
    private static int find(int condition, long[] segments)
    {
        HashCode id = Hashing.sha256().hashInt(condition);
        int known = 0;
        FilterCache.instance.use(id);
        for (long segment : segments)
        {
            if (FilterCache.instance.get(segment, id) != null)
                known++;
            else if (FilterCache.instance.isWanted(id, 40_000))
                FilterCache.instance.put(segment, id, () -> 40_000);
        }
        return known;
    }

    /**
     * The values of some rows and other rows as a whole expire after the cache has them.
     */
    @Test
    public void testRowsThatExpireBetweenSearches()
    {
        createRows();
        Random random = new Random(5);
        for (int pk = 0; pk < 400; pk++)
        {
            writeRow(random, pk);
            if (pk % 5 == 0)
                execute("INSERT INTO %s (pk, price, brand, title, tags) VALUES (?, 20, 'b1', 'red shoe', {'t4'}) USING TTL 20", 1000 + pk);
            if (pk % 7 == 0)
                execute("UPDATE %s USING TTL 20 SET price = 20, tags = {'t4', 't5'} WHERE pk = ?", pk);
        }
        long end = nanoTime() + TimeUnit.SECONDS.toNanos(21);
        flush();
        List<String> searches = new ArrayList<>();
        for (String filter : FILTERS)
            searches.add(filter(filter));
        for (int time = 0; time < 2; time++)
        {
            for (String search : searches)
                search(search);
        }
        assertThat(FilterCache.instance.size()).isPositive();
        assertThat(search(filter(LIST))).isNotEmpty();
        sleepUninterruptibly(end - nanoTime(), TimeUnit.NANOSECONDS);

        List<Object[][]> found = new ArrayList<>();
        for (String search : searches)
        {
            found.add(search(search));
            found.add(count(search));
        }
        FilterCache.instance.setCapacity(0);
        int i = 0;
        for (String search : searches)
        {
            assertThat(found.get(i++)).as(search).isDeepEqualTo(search(search));
            assertThat(found.get(i++)).as(search).isDeepEqualTo(count(search));
        }
    }

    @Test
    public void testKeptFromSecondUse()
    {
        createRows();
        Random random = new Random(1);
        for (int pk = 0; pk < 500; pk++)
            writeRow(random, pk);
        flush();
        FilterCache.instance.setCapacity(0);
        FilterCache.instance.setCapacity(64 << 20);

        search(filter("{\"terms\": {\"tags\": [\"t1\", \"t2\", \"t71\"]}}"));
        assertThat(FilterCache.instance.size()).isZero();
        search(filter("{\"terms\": {\"tags\": [\"t71\", \"t2\", \"t1\"]}}"));
        assertThat(FilterCache.instance.size()).isOne();
        assertThat(FilterCache.instance.weightedSize()).isPositive();
        long hits = FilterCache.instance.metrics().hits();
        search(filter("{\"terms\": {\"tags\": [\"t1\", \"t2\", \"t71\"]}}", "{\"range\": {\"price\": {\"gte\": 17}}}"));
        assertThat(FilterCache.instance.metrics().hits()).isGreaterThan(hits);

        // the rows of one value are a list already
        for (int i = 0; i < 3; i++)
            search(filter("{\"term\": {\"brand\": \"b1\"}}"));
        assertThat(FilterCache.instance.size()).isOne();

        dropIndex("DROP INDEX %s." + index);
        assertThat(FilterCache.instance.size()).isZero();
    }

    /**
     * The index has the number of rows with a word that begins with some letters. To find these rows for the cache would take much longer.
     */
    @Test
    public void testRowsOfAKnownNumberArentKept()
    {
        createRows();
        // it isn't stored for a beginning that few rows have
        for (int pk = 0; pk < 6000; pk++)
            execute("INSERT INTO %s (pk, price, title) VALUES (?, ?, ?)", pk, pk % 7, WORDS[pk % WORDS.length] + pk % 50);
        flush();
        String typed = "{\"match_bool_prefix\": {\"title\": \"sh\"}}";
        long before = FilterCache.instance.metrics().misses();
        for (int time = 0; time < 5; time++)
            assertRows(execute(countOf(filter(typed))), row(2571L));
        assertThat(FilterCache.instance.metrics().misses()).isEqualTo(before);
        for (int pk = 0; pk < 20; pk++)
            execute("UPDATE %s SET price = 9 WHERE pk = ?", pk);
        flush();
        for (int time = 0; time < 5; time++)
            assertRows(execute(countOf(filter(typed))), row(2571L));
        // the small SSTable has no title, so it has no number either
        long withoutTitle = FilterCache.instance.metrics().misses();
        assertThat(withoutTitle - before).isLessThanOrEqualTo(1);

        // rows with another title have to be left out of the number, so the rows are looked for, but only by the first search
        for (int pk = 0; pk < 20; pk++)
            execute("UPDATE %s SET title = ? WHERE pk = ?", pk % 2 == 0 ? "blue" : "shoe", pk);
        flush();
        for (int time = 0; time < 3; time++)
            assertRows(execute(countOf(filter(typed))), row(2572L));
        long found = FilterCache.instance.metrics().misses();
        for (int time = 0; time < 5; time++)
            assertRows(execute(countOf(filter(typed))), row(2572L));
        assertThat(FilterCache.instance.metrics().misses()).isEqualTo(found);
        // with another condition the rows are needed, and each count would look up the values of a list again
        for (String search : List.of(filter(typed, "{\"term\": {\"price\": 3}}"), filter("{\"terms\": {\"price\": [1, 2, 3]}}")))
        {
            long taken = FilterCache.instance.metrics().hits();
            for (int time = 0; time < 5; time++)
                count(search);
            assertThat(FilterCache.instance.metrics().hits()).as(search).isGreaterThan(taken);
        }
    }

    /**
     * If the rows are too many to be kept, too, only the first count looks for those with another title among them.
     */
    @Test
    public void testNumberOfRowsLeftOut() throws Throwable
    {
        createRows();
        int rows = 30_000;
        long found = 0;
        for (int pk = 0; pk < rows; pk++)
        {
            String word = pk < 20 ? pk % 2 == 0 ? "blue" : "shoe" : WORDS[pk % WORDS.length];
            found += word.startsWith("sh") ? 1 : 0;
            execute("INSERT INTO %s (pk, price, title) VALUES (?, ?, ?)", pk, pk % 7, WORDS[pk % WORDS.length] + pk % 50);
        }
        flush();
        for (int pk = 0; pk < 20; pk++)
            execute("UPDATE %s SET title = ? WHERE pk = ?", pk % 2 == 0 ? "blue" : "shoe", pk);
        flush();
        // an entry can have a sixteenth of it, and a bit for each row is more
        FilterCache.instance.setCapacity(55_000);
        String count = countOf(filter("{\"match_bool_prefix\": {\"title\": \"sh\"}}"));
        long first = leastSteps(count, found);
        assertThat(leastSteps(count, found)).isLessThan(first);
        // a replica can be asked for some of its tokens
        long low = execute(count + " AND token(pk) <= 0").one().getLong("count");
        assertThat(low).isBetween(1L, found - 1);
        assertRows(execute(count + " AND token(pk) > 0"), row(found - low));
        assertRows(execute(count + " AND token(pk) <= 0"), row(low));
        assertRows(execute(count), row(found));
        // others are left out, and then none
        for (int pk = 100; pk < 107; pk++)
            execute("UPDATE %s SET title = 'blue' WHERE pk = ?", pk);
        long left = found - 3;
        assertRows(execute(count), row(left));
        flush();
        for (int time = 0; time < 3; time++)
            assertRows(execute(count), row(left));
        compact();
        for (int time = 0; time < 3; time++)
            assertRows(execute(count), row(left));
    }

    /**
     * Rows that only other SSTables share don't change what the index has stored for an SSTable.
     */
    @Test
    public void testNumberOfRowsWithoutLeftOutOnes() throws Throwable
    {
        createRows();
        // the lists of so many words take longer than a look at the number
        int rows = 20_000;
        for (int pk = 0; pk < rows; pk++)
            execute("INSERT INTO %s (pk, price, title) VALUES (?, ?, ?)", pk, pk % 7, "shoe" + pk % 5000);
        flush();
        String count = countOf(filter("{\"match_bool_prefix\": {\"title\": \"sh\"}}"));
        long before = leastSteps(count, rows);
        execute("INSERT INTO %s (pk, title) VALUES (?, 'blue')", rows);
        flush();
        execute("INSERT INTO %s (pk, title) VALUES (?, 'shirt')", rows);
        flush();
        assertThat(leastSteps(count, rows + 1)).isLessThan(before + 50_000);
    }

    /**
     * @return about the least limit with which the count isn't refused
     */
    private long leastSteps(String count, long expected)
    {
        for (long steps = 1000; ; steps += steps / 8)
        {
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, steps))
            {
                assertRows(execute(count), row(expected));
                return steps;
            }
            catch (RuntimeException e)
            {
                assertThat(steps).isLessThan(1L << 32);
            }
        }
    }

    @Test
    public void testCapacity()
    {
        createRows();
        Random random = new Random(1);
        for (int pk = 0; pk < 500; pk++)
            writeRow(random, pk);
        flush();
        CacheService.instance.setJsonIndexFilterCacheCapacityInMB(0);
        assertThat(FilterCache.instance.size()).isZero();
        for (int i = 0; i < 3; i++)
            search(filter(LIST));
        assertThat(FilterCache.instance.size()).isZero();

        // an entry takes less than one in sixteen parts of it
        FilterCache.instance.setCapacity(64 << 10);
        for (int i = 0; i < 300; i++)
        {
            for (int time = 0; time < 2; time++)
                search(filter("{\"terms\": {\"price\": [" + i % 60 + ", " + i + ", " + (100 + i) + "]}}"));
            assertThat(FilterCache.instance.weightedSize()).isLessThanOrEqualTo(64 << 10);
        }
        assertThat(FilterCache.instance.size()).isPositive();
    }

    /**
     * A page needs few of the rows of a broad condition, and doesn't fail because the others are looked for.
     */
    @Test
    public void testConditionWithTooManyRowsForASearch()
    {
        createRows();
        for (int pk = 0; pk < 8000; pk++)
            execute("INSERT INTO %s (pk, title) VALUES (?, ?)", pk, pk % 2 == 0 ? "red shoe" : "blue shirt");
        flush();
        FilterCache.instance.setCapacity(0);
        FilterCache.instance.setCapacity(64 << 20);
        String search = filter("{\"match\": {\"title\": \"red blue\"}}");
        // a sixteenth of that is less than the rows
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 120_000))
        {
            for (int time = 0; time < 6; time++)
                assertThat(search(search)).hasNumberOfRows(15);
            assertThat(FilterCache.instance.size()).isZero();
        }
        for (int time = 0; time < 2; time++)
            assertThat(search(search)).hasNumberOfRows(15);
        assertThat(FilterCache.instance.size()).isOne();
    }

    /**
     * The conditions themselves aren't kept, however long they are.
     */
    @Test
    public void testMemoryOfLongConditions()
    {
        createRows();
        Random random = new Random(1);
        for (int pk = 0; pk < 500; pk++)
            writeRow(random, pk);
        flush();
        FilterCache.instance.setCapacity(0);
        FilterCache.instance.setCapacity(1 << 20);
        long before = ObjectSizes.measureDeep(FilterCache.instance);
        for (int i = 0; i < 1000; i++)
        {
            int first = 1000 * i;
            String list = IntStream.range(0, 500).mapToObj(tag -> "\"a tag with a long name " + (first + tag) + '"').collect(Collectors.joining(", "));
            for (int time = 0; time < 2; time++)
                search(filter("{\"terms\": {\"tags\": [\"t1\", " + list + "]}}"));
            search(filter("{\"wildcard\": {\"brand\": \"*a*long*pattern*" + i + "*\"}}"));
        }
        assertThat(FilterCache.instance.size()).isGreaterThan(1000);
        assertThat(FilterCache.instance.weightedSize()).isLessThanOrEqualTo(1 << 20);
        // the last conditions are remembered by their hashes besides
        assertThat(ObjectSizes.measureDeep(FilterCache.instance) - before).isLessThan(2 << 20);
    }

    /**
     * Some rows don't change, and searches for them have the same answer whatever happens to the others. At last the index is dropped while searches use it.
     */
    @Test
    public void testSearchesBesideWrites() throws Exception
    {
        createRows();
        Random random = new Random(11);
        for (int pk = 0; pk < 600; pk++)
            writeRow(random, pk);
        for (int pk = 10_000; pk < 10_300; pk++)
        {
            writeRow(random, pk);
            execute("UPDATE %s SET brand = 'same' WHERE pk = ?", pk);
        }
        flush();
        FilterCache.instance.setCapacity(0);
        List<String> searches = new ArrayList<>();
        List<Object[][]> expected = new ArrayList<>();
        for (String filter : FILTERS)
        {
            String search = filter(filter, "{\"term\": {\"brand\": \"same\"}}");
            searches.add(search);
            for (String end : ENDS)
                expected.add(search(search + end));
            expected.add(count(search));
        }
        FilterCache.instance.setCapacity(64 << 20);

        long hits = FilterCache.instance.metrics().hits();
        AtomicBoolean isOver = new AtomicBoolean();
        AtomicBoolean isDropped = new AtomicBoolean();
        ExecutorService threads = Executors.newFixedThreadPool(6);
        List<Future<?>> all = new ArrayList<>();
        for (int i = 0; i < 4; i++)
        {
            int first = i;
            all.add(threads.submit(() -> {
                for (int next = first; !isOver.get(); next++)
                {
                    int search = next % searches.size();
                    int end = next / searches.size() % (ENDS.length + 1);
                    String text = searches.get(search);
                    Object[][] found;
                    try
                    {
                        found = end == ENDS.length ? count(text) : search(text + ENDS[end]);
                    }
                    catch (RuntimeException e)
                    {
                        if (isDropped.get())
                            return;
                        throw e;
                    }
                    if (!isDropped.get())
                        assertThat(found).as(text + ' ' + end).isDeepEqualTo(expected.get(search * (ENDS.length + 1) + end));
                }
            }));
        }
        for (int i = 0; i < 2; i++)
        {
            Random ofThread = new Random(i);
            all.add(threads.submit(() -> {
                while (!isOver.get())
                {
                    int pk = ofThread.nextInt(600);
                    if (ofThread.nextInt(4) == 0)
                        execute("DELETE FROM %s WHERE pk = ?", pk);
                    else
                        writeRow(ofThread, pk);
                }
            }));
        }
        try
        {
            for (int i = 0; i < 24 && !isAnyDone(all); i++)
            {
                sleepUninterruptibly(200, TimeUnit.MILLISECONDS);
                flush();
                if (i % 4 == 3)
                    compact();
            }
            // none of them ends by itself but with an error
            for (Future<?> thread : all)
            {
                if (thread.isDone())
                    thread.get();
            }
            assertThat(FilterCache.instance.metrics().hits()).isGreaterThan(hits);
            isDropped.set(true);
            dropIndex("DROP INDEX %s." + index);
            isOver.set(true);
            for (Future<?> thread : all)
                thread.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            isOver.set(true);
            threads.shutdownNow();
        }
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> FilterCache.instance.size() == 0);

        createRowIndex();
        for (String filter : FILTERS)
            searches.add(filter(filter));
        assertSameWithCache(searches, "after the writes");
        execute("TRUNCATE %s");
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> FilterCache.instance.size() == 0);
    }

    private static boolean isAnyDone(List<Future<?>> threads)
    {
        return threads.stream().anyMatch(Future::isDone);
    }

    /**
     * @return filters on words that differ in one option, or in the text, from others
     */
    private static List<String> filtersOnWords()
    {
        List<String> operands = new ArrayList<>();
        for (String text : new String[]{ "cat", "Cat", "cats", "ca", "c_t", "c%", "C%", "!%", "cat dog", "dog cat" })
        {
            String quoted = '"' + text + '"';
            operands.add(quoted);
            for (String words : new String[]{ "", ", \"matchCriteria\": \"any\"", ", \"matchCriteria\": \"all\"", ", \"minimumShouldMatch\": 1", ", \"minimumShouldMatch\": 2",
                                              ", \"prefix\": true", ", \"prefix\": true, \"matchCriteria\": \"any\"", ", \"type\": \"best_fields\"" })
                operands.add("{\"query\": " + quoted + words + '}');
            for (String errors : new String[]{ "{\"maxEdits\": 1, \"prefixLength\": 0}", "{\"maxEdits\": 2, \"prefixLength\": 0}", "{\"maxEdits\": 1, \"prefixLength\": 1}",
                                               "{\"maxEdits\": 1, \"prefixLength\": 2}", "{\"maxEdits\": 2, \"prefixLength\": 0, \"exactEdits\": true}" })
            {
                operands.add("{\"query\": " + quoted + ", \"fuzzy\": " + errors + '}');
                operands.add("{\"word\": " + quoted + ", \"fuzzy\": " + errors + '}');
            }
            operands.add("{\"word\": " + quoted + '}');
            operands.add("{\"word\": [" + quoted + ", \"Dog\"]}");
            for (int edits = 0; edits <= 2; edits++)
                operands.add("{\"near\": " + quoted + ", \"maxEdits\": " + edits + '}');
            for (String like : new String[]{ "", ", \"asWritten\": true", ", \"escape\": \"!\"", ", \"escape\": \"!\", \"asWritten\": true" })
                operands.add("{\"like\": " + quoted + like + '}');
            operands.add("{\"regex\": " + quoted + '}');
        }
        List<String> filters = new ArrayList<>();
        for (String phrase : new String[]{ "cat dog", "dog cat", "cat cat", "cat" })
        {
            for (int slop = 0; slop <= 2; slop++)
            {
                for (String path : new String[]{ "title", "body", "title, body" })
                    filters.add("{\"" + path + "\": {\"$phrase\": {\"query\": \"" + phrase + "\", \"slop\": " + slop + "}}}");
            }
        }
        for (String operand : operands)
        {
            for (String path : new String[]{ "title", "body", "title, body" })
            {
                filters.add("{\"" + path + "\": {\"$match\": " + operand + "}}");
                filters.add("{\"$not\": {\"" + path + "\": {\"$match\": " + operand + "}}}");
            }
        }
        return filters;
    }

    /**
     * @return filters on values that differ in the operator, a bound, the type of a value or the path from others
     */
    private static List<String> filtersOnValues()
    {
        List<String> operands = new ArrayList<>();
        for (String values : new String[]{ "1, 2, 3", "3, 1, 2", "1.0, 2.0, 3.0", "1, 2, 4", "1, 2", "\"1\", \"2\", \"3\"", "\"1\", \"2\", \"4\"", "\"1, 2\", \"3\", \"5\"", "true, 1, \"1\"", "null, 1, 2" })
        {
            for (String operator : new String[]{ "$in", "$nin", "$all" })
                operands.add("{\"" + operator + "\": [" + values + "]}");
        }
        for (String value : new String[]{ "2", "2.5", "\"2\"", "\"25\"", "3" })
        {
            for (String operator : new String[]{ "$gt", "$gte", "$lt", "$lte", "$eq", "$ne" })
                operands.add("{\"" + operator + "\": " + value + '}');
            operands.add("{\"$gte\": " + value + ", \"$lt\": " + (value.startsWith("\"") ? "\"4\"" : "4") + '}');
            operands.add("{\"$gt\": " + value + ", \"$lte\": " + (value.startsWith("\"") ? "\"4\"" : "4") + '}');
            operands.add("{\"$elemMatch\": {\"$gt\": " + value + "}}");
        }
        for (String pattern : new String[]{ "2%", "%2", "_2", "2_", "!_2" })
        {
            operands.add("{\"$like\": \"" + pattern + "\"}");
            operands.add("{\"$like\": \"" + pattern + "\", \"$escape\": \"!\"}");
        }
        List<String> filters = new ArrayList<>();
        for (String operand : operands)
        {
            for (String path : new String[]{ "n", "s", "numbers", "strings", "byName.a", "byName.b" })
                filters.add("{\"" + path + "\": " + operand + '}');
        }
        return filters;
    }

    /**
     * Each filter comes after many others that differ from it in one thing, and the cache must not take one for the other.
     */
    @Test
    public void testFiltersThatLookAlike()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, title text, body text, n double, s text, numbers set<int>, strings set<text>, \"byName\" map<text, int>, long text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName()
                            + "' WITH OPTIONS = {'text_paths': 'title, body', 'index_analyzer.title': 'standard', 'index_analyzer.body': 'whitespace'}");
        String[] words = { "cat", "Cat", "cats", "ca", "bat", "cut", "act", "dog", "Dog", "c_t", "50%", "!x", "coat", "scatter" };
        Random random = new Random(3);
        for (int pk = 0; pk < 400; pk++)
        {
            String title = words[random.nextInt(words.length)] + ' ' + words[random.nextInt(words.length)];
            String body = words[random.nextInt(words.length)] + ' ' + words[random.nextInt(words.length)] + ' ' + words[random.nextInt(words.length)];
            execute("INSERT INTO %s (pk, title, body, n, s, numbers, strings, \"byName\", long) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", pk, title, body, random.nextInt(12) / 2.0,
                    String.valueOf(random.nextInt(30)), set(random.nextInt(6), random.nextInt(6)), set(String.valueOf(random.nextInt(6)), String.valueOf(random.nextInt(30))),
                    map("a", random.nextInt(6), "b", random.nextInt(6)), "x".repeat(200) + random.nextInt(6));
            if (pk == 250)
                flush();
        }
        flush();

        List<String> filters = filtersOnWords();
        filters.addAll(filtersOnValues());
        // these begin alike for longer than a key is
        String start = "x".repeat(200);
        for (String ends : new String[]{ "1, 2, 3", "1, 2, 4", "2, 3, 5" })
            filters.add("{\"long\": {\"$in\": [" + Stream.of(ends.split(", ")).map(end -> '"' + start + end + '"').collect(Collectors.joining(", ")) + "]}}");
        for (String operator : new String[]{ "$gt", "$gte", "$lt", "$lte" })
            filters.add("{\"long\": {\"" + operator + "\": \"" + start + "3\"}}");
        FilterCache.instance.setCapacity(0);
        Map<String, Object[][]> expected = new LinkedHashMap<>();
        for (String filter : filters)
        {
            try
            {
                expected.put(filter, rowsOf(filter));
            }
            catch (InvalidRequestException e)
            {
                // not each option goes with each text
            }
        }
        assertThat(expected.size()).isGreaterThan(filters.size() / 2);
        assertThat(expected.values().stream().map(Arrays::deepToString).distinct().count()).isGreaterThan(200);

        FilterCache.instance.setCapacity(64 << 20);
        List<String> accepted = new ArrayList<>(expected.keySet());
        for (int time = 0; time < 3; time++)
        {
            RowSearch.rowsOfWindow = time == 1 ? 7 : 1 << 20;
            for (String filter : accepted)
                assertThat(rowsOf(filter)).as(time + " " + filter).isDeepEqualTo(expected.get(filter));
            Collections.shuffle(accepted, random);
        }
    }

    private Object[][] rowsOf(String filter)
    {
        return getRows(executeSearch("SELECT pk FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}'));
    }
}
