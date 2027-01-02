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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.json.InternalSearch;
import org.apache.cassandra.index.json.search.ExpensiveSearch;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Counts, totals and searches of a JSON index over whole rows, each compared with a read of the table at the same time. The rows have parts in several SSTables and memtables.
 * A failure names the seed, which {@link #SEEDS} takes, and the writes to some of the rows that differ.
 */
public class RowsInPartsTest extends JsonIndexTester
{
    /** To run these again in place of random ones. */
    private static final long[] SEEDS = {};
    private static final String[] TEXTS = { "red", "blue", "red blue", "green", "blue green", "green red blue" };
    private static final int[] TTLS = { 5, 60, 600 };
    private static final int[] LATER = { 0, 20, 200, 2000 };
    private static final int KINDS = 30;
    /** Longer than the keys of the index have of a string, so a condition on them isn't exact. */
    private static final String LONG = "p".repeat(140);
    private static final String[] NAMES = { "ab", "cd", LONG + 'x', LONG + 'y', LONG + 'z', "q".repeat(130) };
    private static final int FULL_ROW = 0;

    private static final class Sort
    {
        private final String json;
        private final Comparator<UntypedResultSet.Row> order;

        private Sort(String json, Comparator<UntypedResultSet.Row> order)
        {
            this.json = json;
            this.order = order;
        }
    }

    private final Map<String, Predicate<UntypedResultSet.Row>> filters = new LinkedHashMap<>();
    private final List<Sort> sorts = new ArrayList<>();
    private final Map<Integer, List<String>> steps = new HashMap<>();
    private final List<String> events = new ArrayList<>();
    private Random random;
    private long seed;
    private String table;
    private boolean hasC;
    private boolean hasV;
    /** Whether the table has the column that is added between two searches. */
    private boolean hasD;
    private boolean hasIndexOfVectors;
    private boolean addsColumn;
    private int ttlShare;
    private int rows;
    private String setup;
    private int later;
    private final long maxBytes = UpdatedRowsCache.maxBytes;
    @BeforeClass
    public static void allowRows() throws Throwable
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
        requireNetwork();
        // a count that can't be made from the index reads all rows, each with the deletions of its collections
        DatabaseDescriptor.getRawConfig().tombstone_failure_threshold = Integer.MAX_VALUE;
        DatabaseDescriptor.getRawConfig().tombstone_warn_threshold = Integer.MAX_VALUE;
        DatabaseDescriptor.setLocalReadSizeFailThreshold(null);
        DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(null);
        DatabaseDescriptor.setRowIndexReadSizeFailThreshold(null);
    }

    @After
    public void restore()
    {
        SharedRows.rowsOfAPart = 1 << 18;
        VersionPairs.InMemory.minAddedBeforeCleanUp = 4096;
        UpdatedRowsCache.maxBytes = maxBytes;
        addsColumn = false;
    }

    private static Integer number(UntypedResultSet.Row row, String column)
    {
        return row.has(column) ? row.getInt(column) : null;
    }

    private static boolean is(UntypedResultSet.Row row, String column, int value)
    {
        return row.has(column) && row.getInt(column) == value;
    }

    private static Set<Integer> set(UntypedResultSet.Row row, String column)
    {
        return row.has(column) ? row.getSet(column, Int32Type.instance) : Collections.emptySet();
    }

    private static List<Integer> list(UntypedResultSet.Row row)
    {
        return row.has("l") ? row.getList("l", Int32Type.instance) : Collections.emptyList();
    }

    private static Map<String, Integer> map(UntypedResultSet.Row row)
    {
        return row.has("m") ? row.getMap("m", UTF8Type.instance, Int32Type.instance) : Collections.emptyMap();
    }

    private static String name(UntypedResultSet.Row row)
    {
        return row.has("n") ? row.getString("n") : null;
    }

    private static boolean isNamed(UntypedResultSet.Row row, String name)
    {
        return name.equals(name(row));
    }

    private static boolean hasWord(UntypedResultSet.Row row, String column, String word)
    {
        return row.has(column) && Arrays.asList(row.getString(column).split(" ")).contains(word);
    }

    private static boolean hasWordInAny(UntypedResultSet.Row row, String word)
    {
        return hasWord(row, "t", word) || hasWord(row, "u", word);
    }

    private void makeFilters()
    {
        filters.clear();
        filters.put("{}", row -> true);
        filters.put("{'a': 1}", row -> is(row, "a", 1));
        filters.put("{'a': {'$in': [1, 2]}}", row -> is(row, "a", 1) || is(row, "a", 2));
        filters.put("{'a': {'$gte': 1}}", row -> row.has("a") && row.getInt("a") >= 1);
        filters.put("{'a': {'$lt': 2}}", row -> row.has("a") && row.getInt("a") < 2);
        filters.put("{'a': {'$ne': 1}}", row -> !is(row, "a", 1));
        filters.put("{'$not': {'a': 1}}", row -> !is(row, "a", 1));
        filters.put("{'a': {'$exists': false}}", row -> !row.has("a"));
        filters.put("{'a': {'$exists': true}}", row -> row.has("a"));
        filters.put("{'b': {'$exists': false}}", row -> !row.has("b"));
        filters.put("{'a': 1, 'b': 1}", row -> is(row, "a", 1) && is(row, "b", 1));
        filters.put("{'a': 1, 'b': {'$ne': 1}}", row -> is(row, "a", 1) && !is(row, "b", 1));
        filters.put("{'a': {'$exists': false}, 'b': {'$exists': false}}", row -> !row.has("a") && !row.has("b"));
        filters.put("{'$or': [{'a': 1, 'b': 1}, {'b': 2}]}", row -> is(row, "a", 1) && is(row, "b", 1) || is(row, "b", 2));
        filters.put("{'$nor': [{'a': 1}, {'s': 1}]}", row -> !is(row, "a", 1) && !set(row, "s").contains(1));
        filters.put("{'c': 2}", row -> is(row, "c", 2));
        filters.put("{'c': {'$ne': 2}, 'a': {'$gte': 2}}", row -> !is(row, "c", 2) && row.has("a") && row.getInt("a") >= 2);
        filters.put("{'c': {'$exists': false}}", row -> !row.has("c"));
        filters.put("{'s': 1}", row -> set(row, "s").contains(1));
        filters.put("{'s': {'$in': [1, 3]}}", row -> set(row, "s").contains(1) || set(row, "s").contains(3));
        filters.put("{'s': {'$all': [1, 2]}}", row -> set(row, "s").containsAll(List.of(1, 2)));
        filters.put("{'s': {'$nin': [1]}}", row -> !set(row, "s").contains(1));
        filters.put("{'s': {'$exists': false}}", row -> !row.has("s"));
        filters.put("{'s': 2, 'a': 2}", row -> set(row, "s").contains(2) && is(row, "a", 2));
        filters.put("{'s': {'$size': 2}}", row -> set(row, "s").size() == 2);
        filters.put("{'s.0': {'$exists': true}}", row -> !set(row, "s").isEmpty());
        filters.put("{'$and': [{'$or': [{'a': 1}, {'b': 2}]}, {'s': {'$nin': [2]}}]}", row -> (is(row, "a", 1) || is(row, "b", 2)) && !set(row, "s").contains(2));
        filters.put("{'f': 1}", row -> set(row, "f").contains(1));
        filters.put("{'f': {'$exists': false}}", row -> !row.has("f"));
        filters.put("{'m.x': 1}", row -> map(row).getOrDefault("x", -1) == 1);
        filters.put("{'m.x': {'$exists': false}}", row -> !map(row).containsKey("x"));
        filters.put("{'m.y': {'$gte': 1}}", row -> map(row).getOrDefault("y", -1) >= 1);
        filters.put("{'m': {'$exists': false}}", row -> !row.has("m"));
        filters.put("{'m.x': 1, 'b': 1}", row -> map(row).getOrDefault("x", -1) == 1 && is(row, "b", 1));
        filters.put("{'$or': [{'m.x': 2}, {'m.y': 2}]}", row -> map(row).getOrDefault("x", -1) == 2 || map(row).getOrDefault("y", -1) == 2);
        filters.put("{'l': 1}", row -> list(row).contains(1));
        filters.put("{'l': {'$size': 2}}", row -> list(row).size() == 2);
        filters.put("{'l': {'$exists': false}}", row -> !row.has("l"));
        filters.put("{'t': {'$match': 'red'}}", row -> hasWord(row, "t", "red"));
        filters.put("{'t': {'$exists': false}}", row -> !row.has("t"));
        filters.put("{'t': {'$match': 'red'}, 'a': 1}", row -> hasWord(row, "t", "red") && is(row, "a", 1));
        filters.put("{'t': {'$match': 'red'}, 'u': {'$match': 'blue'}}", row -> hasWord(row, "t", "red") && hasWord(row, "u", "blue"));
        filters.put("{'$or': [{'t': {'$match': 'green'}}, {'s': 1}]}", row -> hasWord(row, "t", "green") || set(row, "s").contains(1));
        filters.put("{'$nor': [{'t': {'$match': 'red'}}, {'b': 1}]}", row -> !hasWord(row, "t", "red") && !is(row, "b", 1));
        filters.put("{'t, u': {'$match': {'query': 'red blue', 'matchCriteria': 'all'}}}", row -> hasWordInAny(row, "red") && hasWordInAny(row, "blue"));
        filters.put("{'t, u': {'$match': {'query': 'green blue', 'matchCriteria': 'any'}}}", row -> hasWordInAny(row, "green") || hasWordInAny(row, "blue"));
        filters.put("{'n': '" + LONG + "x'}", row -> isNamed(row, LONG + 'x'));
        filters.put("{'n': {'$ne': '" + LONG + "y'}}", row -> !isNamed(row, LONG + 'y'));
        filters.put("{'n': {'$in': ['" + LONG + "z', 'ab']}}", row -> isNamed(row, LONG + 'z') || isNamed(row, "ab"));
        filters.put("{'n': {'$gte': '" + LONG + "y'}}", row -> row.has("n") && name(row).compareTo(LONG + 'y') >= 0);
        filters.put("{'n': {'$exists': false}}", row -> !row.has("n"));
        filters.put("{'n': '" + LONG + "y', 'a': {'$ne': 1}}", row -> isNamed(row, LONG + 'y') && !is(row, "a", 1));
        filters.put("{'$or': [{'n': '" + LONG + "z'}, {'s': 1}]}", row -> isNamed(row, LONG + 'z') || set(row, "s").contains(1));
        filters.put("{'$nor': [{'n': '" + LONG + "x'}, {'n': 'cd'}]}", row -> !isNamed(row, LONG + 'x') && !isNamed(row, "cd"));
        filters.put("{'id': {'$gte': 30}}", row -> row.getInt("id") >= 30);
        filters.put("{'$or': [{'id': {'$gte': 30}}, {'a': 1}]}", row -> row.getInt("id") >= 30 || is(row, "a", 1));
        filters.put("{'$or': [{'id': 5}, {'s': 1, 'b': 1}]}", row -> row.getInt("id") == 5 || set(row, "s").contains(1) && is(row, "b", 1));
        filters.put("{'id': {'$lt': 30}, 'a': 1}", row -> row.getInt("id") < 30 && is(row, "a", 1));
    }

    private static <T extends Comparable<T>> Comparator<UntypedResultSet.Row> by(Function<UntypedResultSet.Row, T> value, boolean isDescending, boolean isMissingLast)
    {
        return (left, right) -> {
            T first = value.apply(left);
            T second = value.apply(right);
            if (first == null || second == null)
                return first == second ? 0 : (first == null) == isMissingLast ? 1 : -1;
            return isDescending ? second.compareTo(first) : first.compareTo(second);
        };
    }

    private void makeSorts()
    {
        Function<UntypedResultSet.Row, Integer> a = row -> number(row, "a");
        Function<UntypedResultSet.Row, Integer> b = row -> number(row, "b");
        Function<UntypedResultSet.Row, Integer> c = row -> number(row, "c");
        Function<UntypedResultSet.Row, Integer> id = row -> row.getInt("id");
        Function<UntypedResultSet.Row, Integer> x = row -> map(row).get("x");
        Function<UntypedResultSet.Row, Integer> firstOfList = row -> list(row).isEmpty() ? null : list(row).get(0);
        sorts.clear();
        sorts.add(new Sort("'a': 1", by(a, false, false)));
        sorts.add(new Sort("'a': -1", by(a, true, true)));
        sorts.add(new Sort("'b': {'order': 'asc', 'missing': '_last'}", by(b, false, true)));
        sorts.add(new Sort("'b': {'order': 'desc', 'missing': '_first'}", by(b, true, false)));
        sorts.add(new Sort("'b': 1, 'a': -1", by(b, false, false).thenComparing(by(a, true, true))));
        sorts.add(new Sort("'c': -1, 'b': 1", by(c, true, true).thenComparing(by(b, false, false))));
        sorts.add(new Sort("'c': 1", by(c, false, false)));
        sorts.add(new Sort("'m.x': 1", by(x, false, false)));
        sorts.add(new Sort("'m.x': -1, 'a': 1", by(x, true, true).thenComparing(by(a, false, false))));
        sorts.add(new Sort("'l.0': 1", by(firstOfList, false, false)));
        Function<UntypedResultSet.Row, String> n = RowsInPartsTest::name;
        sorts.add(new Sort("'n': 1", by(n, false, false)));
        sorts.add(new Sort("'n': -1", by(n, true, true)));
        sorts.add(new Sort("'n': 1, 'a': -1", by(n, false, false).thenComparing(by(a, true, true))));
        sorts.add(new Sort("'b': -1, 'n': {'order': 'asc', 'missing': '_last'}", by(b, true, true).thenComparing(by(n, false, true))));
        sorts.add(new Sort("'id': 1", by(id, false, false)));
        sorts.add(new Sort("'id': -1", by(id, true, true)));
        sorts.add(new Sort("'a': 1, 'id': -1", by(a, false, false).thenComparing(by(id, true, true))));
    }

    private Object numberOrNull()
    {
        return random.nextInt(5) == 0 ? null : random.nextInt(4);
    }

    private String numbers(char open, char close)
    {
        List<Integer> numbers = new ArrayList<>();
        for (int i = random.nextInt(3); i >= 0; i--)
            numbers.add(random.nextInt(4));
        String text = (open == '{' ? new TreeSet<>(numbers) : numbers).toString();
        return open + text.substring(1, text.length() - 1) + close;
    }

    private String name()
    {
        return random.nextInt(6) == 0 ? null : '\'' + NAMES[random.nextInt(NAMES.length)] + '\'';
    }

    private String words()
    {
        return random.nextInt(5) == 0 ? null : '\'' + TEXTS[random.nextInt(TEXTS.length)] + '\'';
    }

    private String write(int id, int kind, long time)
    {
        int ttl = random.nextInt(100) < ttlShare ? TTLS[random.nextInt(TTLS.length)] : 0;
        String using = " USING " + (ttl == 0 ? "" : "TTL " + ttl + " AND ") + "TIMESTAMP " + time;
        String update = "UPDATE " + table + using + " SET ";
        String where = " WHERE id = " + id;
        String from = " FROM " + table + " USING TIMESTAMP " + time + where;
        String c = (hasC ? ", c" : "") + (hasD ? ", d" : "");
        switch (kind)
        {
            case FULL_ROW:
                return "INSERT INTO " + table + " (id, a, b, s, m, l, f, t, u, n" + c + ") VALUES (" + id + ", " + numberOrNull() + ", " + numberOrNull() + ", " + numbers('{', '}') + ", {'x': " + random.nextInt(4) +
                       ", 'y': " + random.nextInt(4) + "}, " + numbers('[', ']') + ", " + numbers('{', '}') + ", " + words() + ", " + words() + ", " + name() + (hasC ? ", " + numberOrNull() : "") + (hasD ? ", " + numberOrNull() : "") + ')' + using;
            case 1: return "INSERT INTO " + table + " (id, a) VALUES (" + id + ", " + numberOrNull() + ')' + using;
            case 2: return "INSERT INTO " + table + " (id) VALUES (" + id + ')' + using;
            case 3: return update + "a = " + numberOrNull() + where;
            case 4: return update + "b = " + numberOrNull() + (hasC ? ", c = " + numberOrNull() : "") + where;
            case 5: return update + "s = s + " + numbers('{', '}') + where;
            case 6: return update + "s = s - " + numbers('{', '}') + where;
            case 7: return update + "s = " + (random.nextInt(4) == 0 ? "null" : numbers('{', '}')) + where;
            case 8: return "DELETE s[" + random.nextInt(4) + ']' + from;
            case 9: return update + "m['x'] = " + numberOrNull() + where;
            case 10: return update + "m = " + (random.nextInt(4) == 0 ? "null" : random.nextBoolean() ? "{'y': " + random.nextInt(4) + '}' : "{'x': " + random.nextInt(4) + ", 'y': " + random.nextInt(4) + '}') + where;
            case 11: return "DELETE m['" + (random.nextBoolean() ? 'x' : 'y') + "']" + from;
            case 12:
                String list = numbers('[', ']');
                return update + "l = " + List.of("l + " + list, list + " + l", list, "null", "l - " + list).get(random.nextInt(5)) + where;
            case 13: return update + "t = " + words() + where;
            case 14: return update + "u = " + words() + where;
            case 15: return update + "f = " + (random.nextInt(4) == 0 ? "null" : numbers('{', '}')) + where;
            case 16: return "DELETE" + from;
            case 17: return "DELETE a, s" + from;
            case 18: return "DELETE b, t, m" + from;
            case 19: return hasV ? update + "v = " + (random.nextInt(4) == 0 ? "null" : "[1, " + random.nextInt(3) + ']') + where : update + "a = " + numberOrNull() + where;
            case 20: return update + (hasC ? "c = " : "b = ") + numberOrNull() + where;
            case 21: return update + "a = " + numberOrNull() + ", t = " + words() + ", s = s + " + numbers('{', '}') + where;
            case 22: return update + "m['y'] = " + numberOrNull() + ", b = " + numberOrNull() + where;
            case 23: return "DELETE u, l" + (hasC ? ", c" : "") + from;
            case 27: return update + (hasD ? "d = " : "a = ") + numberOrNull() + where;
            case 28: return "DELETE " + (hasD ? "d" : "b") + from;
            case 29: return update + (hasD ? "d = " + numberOrNull() + ", " : "") + "a = " + numberOrNull() + where;
            case 24: return update + "n = " + name() + where;
            case 25: return update + "n = " + name() + ", b = " + numberOrNull() + where;
            default: return "DELETE n, a" + from;
        }
    }

    private void apply(int id, String write)
    {
        steps.computeIfAbsent(id, key -> new ArrayList<>()).add(write.replace(table, "t").replace(LONG, "<long>"));
        execute(write);
    }

    private void addEvent(String event)
    {
        events.add(event);
        steps.values().forEach(ofRow -> ofRow.add("-- " + event));
    }

    /**
     * @param mode of the times: all of a part the same, parts in their order, some old writes among them, all mixed, or only a few times
     */
    private long time(int mode, int part)
    {
        switch (mode)
        {
            case 0: return 1000 + 10L * part;
            case 1: return 1000 + 10L * part + random.nextInt(10);
            case 2: return random.nextInt(10) == 0 ? 1000 + random.nextInt(10 * part + 10) : 1000 + 10L * part + random.nextInt(10);
            case 3: return 1000 + random.nextInt(60);
            default: return 1000 + random.nextInt(3);
        }
    }

    @Test
    public void testFewRows() throws Throwable
    {
        checkForSomeTime(15, 80, 300, 14);
    }

    /**
     * A column is added to the table after some searches, and then written to, also in rows that have nothing else.
     */
    @Test
    public void testColumnAddedBetweenSearches() throws Throwable
    {
        addsColumn = true;
        checkForSomeTime(15, 80, 400, 14);
    }

    @Test
    public void testManyRows() throws Throwable
    {
        checkForSomeTime(25, 1000, 4000, 8);
    }

    /**
     * The largest SSTable has more rows than a window, and the others share rows with it on both sides of each border.
     */
    @Test
    public void testMoreRowsThanAWindow() throws Throwable
    {
        for (long next : SEEDS.length > 0 ? SEEDS : new long[]{ System.nanoTime() })
            check(next, 100_000, 6);
    }

    private void checkForSomeTime(int seconds, int leastRows, int mostRows, int searches) throws Throwable
    {
        if (SEEDS.length > 0)
        {
            for (long next : SEEDS)
                check(next, leastRows + new Random(next).nextInt(mostRows - leastRows), searches);
            return;
        }
        long end = System.nanoTime() + seconds * 1_000_000_000L;
        for (long next = System.nanoTime(); System.nanoTime() < end; next++)
            check(next, leastRows + new Random(next).nextInt(mostRows - leastRows), searches);
    }

    private void check(long seed, int rows, int searches) throws Throwable
    {
        this.seed = seed;
        this.rows = rows;
        random = new Random(seed);
        steps.clear();
        events.clear();
        makeFilters();
        makeSorts();
        hasC = hasV = hasIndexOfVectors = true;
        hasD = false;
        boolean purges = random.nextInt(3) == 0;
        int mode = random.nextInt(5);
        boolean isLarge = rows > 50_000;
        // each page of a sort reads the rows with expired values again, which takes too long with many rows
        ttlShare = isLarge ? 0 : List.of(0, 0, 10, 40).get(random.nextInt(4));
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, s set<int>, m map<text, int>, l list<int>, f frozen<set<int>>, t text, u text, n text, v vector<float, 2>)" +
                    (purges ? " WITH gc_grace_seconds = 0" : ""));
        table = KEYSPACE + '.' + currentTable();
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 't, u'}");
        String ofVectors = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        // the comparison of two SSTables in several pieces, and nothing kept between searches
        SharedRows.rowsOfAPart = List.of(64, 1000, 1 << 18).get(random.nextInt(3));
        VersionPairs.InMemory.minAddedBeforeCleanUp = random.nextBoolean() ? 1 + random.nextInt(100) : 4096;
        UpdatedRowsCache.maxBytes = random.nextInt(4) == 0 ? random.nextInt(3000) : maxBytes;
        setup = "seed " + seed + ", " + rows + " rows, times of mode " + mode + ", " + ttlShare + "% with a TTL" + (purges ? ", purges" : "") + ", comparisons in pieces of " + SharedRows.rowsOfAPart + ", cache of " + UpdatedRowsCache.maxBytes;

        // the first SSTable has most of the rows, many of them whole
        int share = isLarge ? 100 : List.of(100, 90, 60).get(random.nextInt(3));
        for (int id = 0; id < rows; id++)
        {
            if (random.nextInt(100) < share)
                apply(id, write(id, isLarge || random.nextInt(4) > 0 ? FULL_ROW : random.nextInt(KINDS), time(mode, 0)));
        }
        flush();
        addEvent("flush");
        check(searches);

        int[] hot = new int[Math.min(rows, 40)];
        for (int i = 0; i < hot.length; i++)
            hot[i] = random.nextInt(rows);
        int parts = isLarge ? 3 : 3 + random.nextInt(5);
        int dropAt = random.nextInt(4) == 0 ? 1 + random.nextInt(parts) : -1;
        int addAt = addsColumn ? 1 + random.nextInt(parts) : -1;
        int reopenAt = !isLarge && random.nextInt(5) == 0 ? 1 + random.nextInt(parts) : -1;
        // the index of the vectors isn't opened again, so that column stays
        if (reopenAt > 0)
            dropAt = -1;
        for (int part = 1; part <= parts; part++)
        {
            // many parts have only some kinds of writes
            int first = random.nextInt(KINDS);
            int kinds = random.nextInt(4) == 0 ? KINDS : 1 + random.nextInt(5);
            boolean onlyHot = !isLarge && random.nextInt(3) == 0;
            int writes = isLarge ? 4000 : onlyHot ? 20 + random.nextInt(100) : rows / 20 + random.nextInt(rows / 3);
            for (int i = 0; i < writes; i++)
            {
                int id = onlyHot || random.nextInt(8) == 0 ? hot[random.nextInt(hot.length)] : random.nextInt(rows);
                String write = write(id, (first + random.nextInt(kinds)) % KINDS, time(mode, part));
                // two writes to a row at different times, applied at once
                if (random.nextInt(12) == 0)
                    write = "BEGIN UNLOGGED BATCH " + write + "; " + write(id, (first + random.nextInt(kinds)) % KINDS, time(mode, random.nextInt(part + 1))) + "; APPLY BATCH";
                apply(id, write);
            }
            if (random.nextInt(3) == 0)
                check(searches / 2);
            if (part < parts || random.nextBoolean())
            {
                flush();
                addEvent("flush");
            }
            check(searches);
            if (part == dropAt)
            {
                // a column with values in the index can't be dropped
                execute("DROP INDEX " + KEYSPACE + '.' + ofVectors);
                execute("ALTER TABLE " + table + " DROP v");
                addEvent("drop of v");
                hasV = false;
                check(searches);
            }
            if (part == addAt)
                addColumn(mode, part, searches);
            if (part == reopenAt)
            {
                // the lists of shared rows are read from their files then, and nothing is kept from the searches before
                flush();
                addEvent("flush");
                // the other index would stay unloaded
                execute("DROP INDEX " + KEYSPACE + '.' + ofVectors);
                ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
                addEvent("index opened again");
                hasIndexOfVectors = false;
                check(searches);
            }
            if (random.nextInt(4) == 0)
            {
                compactSome(purges);
                check(searches);
            }
        }
        if (random.nextInt(3) == 0)
        {
            compact();
            addEvent("compact all");
            check(searches / 2);
        }
    }

    private void addColumn(int mode, int part, int searches) throws Throwable
    {
        execute("ALTER TABLE " + table + " ADD d int");
        addEvent("add of d");
        hasD = true;
        Function<UntypedResultSet.Row, Integer> d = row -> number(row, "d");
        filters.put("{'d': 1}", row -> is(row, "d", 1));
        filters.put("{'d': {'$exists': false}}", row -> !row.has("d"));
        filters.put("{'d': {'$ne': 1}, 'a': 1}", row -> !is(row, "d", 1) && is(row, "a", 1));
        filters.put("{'$or': [{'d': 2}, {'b': 2}]}", row -> is(row, "d", 2) || is(row, "b", 2));
        sorts.add(new Sort("'d': 1", by(d, false, false)));
        sorts.add(new Sort("'d': -1, 'a': 1", by(d, true, true).thenComparing(by(row -> number(row, "a"), false, false))));
        // before anything has a value there
        if (random.nextBoolean())
            check(searches / 2);
        for (int i = rows / 10 + random.nextInt(rows / 4); i > 0; i--)
        {
            int id = random.nextInt(rows);
            apply(id, write(id, random.nextInt(3) == 0 ? random.nextInt(KINDS) : 27 + random.nextInt(3), time(mode, part)));
        }
        check(searches);
        if (random.nextBoolean())
        {
            flush();
            addEvent("flush");
            check(searches);
        }
    }

    private void compactSome(boolean purges)
    {
        ColumnFamilyStore store = getCurrentColumnFamilyStore();
        List<Descriptor> some = new ArrayList<>();
        for (SSTableReader sstable : store.getLiveSSTables())
        {
            if (random.nextBoolean())
                some.add(sstable.descriptor);
        }
        if (some.size() < 2)
            return;
        FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(store, some, purges ? FBUtilities.nowInSeconds() + 100 : CompactionManager.NO_GC));
        addEvent("compact " + some.size() + " of the sstables");
    }

    private void check(int searches) throws Throwable
    {
        later = ttlShare == 0 ? 0 : LATER[random.nextInt(LATER.length)];
        long nowInSec = FBUtilities.nowInSeconds() + later;
        List<UntypedResultSet.Row> all = read(nowInSec);
        List<String> chosen = new ArrayList<>(filters.keySet());
        Collections.shuffle(chosen, random);
        chosen = new ArrayList<>(chosen.subList(0, Math.min(chosen.size(), Math.max(1, searches))));
        if (random.nextInt(3) == 0)
            chosen.add("{}");
        for (String filter : chosen)
            check(filter, all, nowInSec);
    }

    private List<UntypedResultSet.Row> read(long nowInSec)
    {
        // a read of all rows at once is over the limit of the size of a read
        List<UntypedResultSet.Row> all = new ArrayList<>();
        int slices = 1 + rows / 2000;
        long width = Long.MAX_VALUE / slices * 2;
        long from = Long.MIN_VALUE;
        for (int i = 0; i < slices; i++)
        {
            long to = i == slices - 1 ? Long.MAX_VALUE : from + width;
            QueryProcessor.executeInternalWithNowInSec("SELECT * FROM " + table + " WHERE token(id) > " + from + " AND token(id) <= " + to, nowInSec).forEach(all::add);
            from = to;
        }
        return all;
    }

    private void check(String filter, List<UntypedResultSet.Row> all, long nowInSec) throws Throwable
    {
        String json = filter.replace('\'', '"');
        String where = "";
        Predicate<UntypedResultSet.Row> inRange = row -> true;
        int keys = random.nextInt(15);
        if (keys < 3)
        {
            long from = random.nextLong();
            long to = random.nextBoolean() ? Long.MAX_VALUE : Math.max(from, from + (1L << (58 + random.nextInt(5))));
            where = "token(id) > " + from + " AND token(id) <= " + to + " AND ";
            inRange = row -> tokenOf(row.getInt("id")) > from && tokenOf(row.getInt("id")) <= to;
        }
        else if (keys < 5)
        {
            // a search of some keys doesn't see all SSTables
            int first = random.nextInt(rows);
            int second = keys == 3 ? first : random.nextInt(rows);
            where = keys == 3 ? "id = " + first + " AND " : "id IN (" + first + ", " + second + ") AND ";
            inRange = row -> row.getInt("id") == first || row.getInt("id") == second;
        }
        boolean isByKeys = keys == 3 || keys == 4;
        String context = setup + ", " + later + " s later, after " + events + "\n" + where;
        Predicate<UntypedResultSet.Row> matches = filters.get(filter).and(inRange);

        long count;
        try
        {
            count = executeLocalSearch(new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, nowInSec), "SELECT count(*) FROM " + table + " WHERE " + where + "expr(" + index + ", ?)",
                                       "{\"filter\": " + json + '}').one().getLong("count");
        }
        catch (Throwable t)
        {
            if (canTimeOut(t) || isByKeys && t instanceof InvalidRequestException)
                return;
            throw new AssertionError((context + "count of " + json).replace(LONG, "<long>"), t);
        }
        Map<Integer, UntypedResultSet.Row> expected = matching(all, matches);
        if (count != expected.size())
            fail(context + "count of " + json + " is " + count + ", not " + expected.size(), where, json, expected.keySet(), null, nowInSec);

        boolean isLarge = rows > 50_000;
        int kind = random.nextInt(10);
        Sort sort = kind < 6 ? sorts.get(random.nextInt(sorts.size())) : null;
        String ordered = sort == null ? "" : ", \"sort\": {" + sort.json.replace('\'', '"') + '}';
        if (kind == 8)
        {
            String word = random.nextBoolean() ? "red" : "green";
            boolean both = random.nextBoolean();
            ordered = ", \"sort\": {\"$search\": {\"query\": \"" + word + "\", \"path\": " + (both ? "[\"t\", \"u\"]" : "\"t\"") + "}}";
            matches = matches.and(row -> both ? hasWordInAny(row, word) : hasWord(row, "t", word));
        }
        else if (kind == 9 && hasV && hasIndexOfVectors)
        {
            ordered = ", \"sort\": {\"$vector\": [1.0, 0.5]}";
            matches = matches.and(row -> row.has("v"));
        }
        expected = matching(all, matches);
        String expression = "{\"filter\": " + json + ordered + '}';
        boolean isRanked = kind >= 8 && !ordered.isEmpty();
        int limit = isRanked ? 1000 : random.nextInt(3) == 0 ? 1 + random.nextInt(30) : isLarge && expected.size() > 3000 ? 200 + random.nextInt(2000) : 1_000_000;
        int pageSize = isRanked ? 5000 : limit <= 30 ? PAGE_SIZES[random.nextInt(PAGE_SIZES.length)] : List.of(Math.max(7, limit / 40), 100, 1000, 5000).get(random.nextInt(4));
        if (limit > 30 && expected.size() / pageSize > 60)
            pageSize = 1 + expected.size() / 60;
        String search = context + expression + " limit " + limit + " in pages of " + pageSize;
        List<Integer> found;
        try
        {
            found = ids(where, expression, limit, pageSize, nowInSec);
        }
        catch (Throwable t)
        {
            if (canTimeOut(t) || isByKeys && hasCause(t, InvalidRequestException.class))
                return;
            throw new AssertionError(search.replace(LONG, "<long>"), t);
        }
        checkRows(search, where, expression, expected, sort, limit, found, nowInSec);
        if (!isRanked && random.nextInt(3) == 0)
        {
            int few = random.nextInt(4) == 0 ? 1_000_000 : 1 + random.nextInt(10);
            List<Integer> ofPage = new ArrayList<>();
            String tracked = "{\"filter\": " + json + ordered + ", \"track_total_hits\": true}";
            long total;
            try
            {
                total = total(where, tracked, few, nowInSec, ofPage);
            }
            catch (Throwable t)
            {
                if (canTimeOut(t) || isByKeys && hasCause(t, InvalidRequestException.class))
                    return;
                throw new AssertionError((context + "total of " + tracked).replace(LONG, "<long>"), t);
            }
            if (total != expected.size())
                fail(context + "total of " + tracked + " limit " + few + " is " + total + ", not " + expected.size(), where, json, expected.keySet(), null, nowInSec);
            checkRows(context + "with a total: " + tracked + " limit " + few, where, tracked, expected, sort, few, ofPage, nowInSec);
        }
    }

    private void checkRows(String search, String where, String expression, Map<Integer, UntypedResultSet.Row> expected, @Nullable Sort sort, int limit, List<Integer> found, long nowInSec) throws Throwable
    {
        Set<Integer> distinct = new HashSet<>(found);
        if (distinct.size() != found.size())
            fail(search + "\nhas rows twice: " + twice(found), where, expression, expected.keySet(), found, nowInSec);
        if (!expected.keySet().containsAll(distinct) || found.size() != Math.min(limit, expected.size()))
            fail(search + "\nfound " + found.size() + " rows, not " + Math.min(limit, expected.size()), where, expression, expected.keySet(), found, nowInSec);
        if (sort != null)
        {
            List<UntypedResultSet.Row> inOrder = new ArrayList<>(expected.values());
            inOrder.sort(sort.order);
            for (int i = 0; i < found.size(); i++)
            {
                if (sort.order.compare(expected.get(found.get(i)), inOrder.get(i)) != 0)
                    fail(search + "\nat place " + i + " is the row " + found.get(i) + ", and not one like " + inOrder.get(i).getInt("id") + "\nfound  " + head(found, i) + "\nwanted " + head(ids(inOrder), i),
                         where, expression, Set.of(found.get(i), inOrder.get(i).getInt("id")), List.of(), nowInSec);
            }
        }
    }

    /**
     * Some searches of so many rows are refused also if each has one part, or take longer than a read may on a busy host.
     */
    private boolean canTimeOut(Throwable failure)
    {
        return rows > 50_000 && (hasCause(failure, ReadTimeoutException.class) || hasCause(failure, ExpensiveSearch.class) || hasCause(failure, SearchTooExpensiveException.class));
    }

    private static boolean hasCause(Throwable failure, Class<? extends Throwable> kind)
    {
        for (Throwable t = failure; t != null; t = t.getCause())
        {
            if (kind.isInstance(t))
                return true;
        }
        return false;
    }

    private static Map<Integer, UntypedResultSet.Row> matching(List<UntypedResultSet.Row> all, Predicate<UntypedResultSet.Row> matches)
    {
        Map<Integer, UntypedResultSet.Row> matching = new HashMap<>();
        for (UntypedResultSet.Row row : all)
        {
            if (matches.test(row))
                matching.put(row.getInt("id"), row);
        }
        return matching;
    }

    private static List<Integer> ids(List<UntypedResultSet.Row> rows)
    {
        List<Integer> ids = new ArrayList<>();
        rows.forEach(row -> ids.add(row.getInt("id")));
        return ids;
    }

    private static List<Integer> head(List<Integer> ids, int place)
    {
        return ids.subList(Math.max(0, place - 5), Math.min(ids.size(), place + 5));
    }

    private static Set<Integer> twice(List<Integer> found)
    {
        Set<Integer> seen = new HashSet<>();
        Set<Integer> twice = new TreeSet<>();
        for (int id : found)
        {
            if (!seen.add(id))
                twice.add(id);
        }
        return twice;
    }

    /**
     * @param found {@code null} for a count
     */
    private void fail(String message, String where, String expression, Set<Integer> expected, List<Integer> found, long nowInSec) throws Throwable
    {
        StringBuilder text = new StringBuilder(message.replace(LONG, "<long>"));
        TreeSet<Integer> different = new TreeSet<>();
        if (found != null && !found.isEmpty())
        {
            TreeSet<Integer> missing = new TreeSet<>(expected);
            missing.removeAll(found);
            TreeSet<Integer> tooMany = new TreeSet<>(found);
            tooMany.removeAll(expected);
            text.append("\nmissing ").append(head(new ArrayList<>(missing), 5)).append(" of ").append(missing.size()).append(", too many ").append(head(new ArrayList<>(tooMany), 5)).append(" of ").append(tooMany.size());
            different.addAll(tooMany);
            if (found.size() < expected.size() && missing.size() < 50)
                different.addAll(missing);
            different.addAll(twice(found));
        }
        else if (found != null)
            different.addAll(expected);
        else
        {
            // the rows that are counted wrongly by themselves
            for (int id = 0; id < rows && different.size() < 6 && rows < 5000; id++)
            {
                long count = executeLocalSearch(new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, nowInSec), "SELECT count(*) FROM " + table + " WHERE " + where + "expr(" + index + ", ?)",
                                                "{\"filter\": {\"$and\": [{\"id\": {\"$gte\": " + id + ", \"$lte\": " + id + "}}, " + expression + "]}}").one().getLong("count");
                if (count != (expected.contains(id) ? 1 : 0))
                {
                    different.add(id);
                    text.append("\nrow ").append(id).append(" is counted ").append(count).append(" times by itself");
                }
            }
        }
        int shown = 0;
        for (int id : different)
        {
            if (shown++ == 6)
                break;
            text.append("\nrow ").append(id).append(expected.contains(id) ? " (matches): " : " (doesn't match): ").append(String.join(";\n    ", steps.getOrDefault(id, List.of())));
        }
        text.append("\nsstables: ").append(getCurrentColumnFamilyStore().getLiveSSTables().size()).append(", memtable is clean: ").append(getCurrentColumnFamilyStore().getCurrentMemtable().isClean());
        throw new AssertionError(text.toString());
    }

    private ResultMessage.Rows page(SelectStatement select, QueryState state, PageSize pageSize, PagingState paging)
    {
        QueryOptions options = QueryOptions.create(ConsistencyLevel.ONE, List.of(), false, pageSize, paging, ConsistencyLevel.SERIAL, ProtocolVersion.CURRENT, null);
        CoordinatorWarnings.init();
        try
        {
            ResultMessage.Rows rows = (ResultMessage.Rows) select.execute(state, options, Dispatcher.RequestTime.forImmediateExecution());
            CoordinatorWarnings.done();
            return rows;
        }
        finally
        {
            CoordinatorWarnings.reset();
        }
    }

    private List<Integer> ids(String where, String expression, int limit, int pageSize, long nowInSec)
    {
        QueryState state = new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, nowInSec);
        SelectStatement select = InternalSearch.prepare("SELECT id FROM " + table + " WHERE " + where + "expr(" + index + ", ?) LIMIT " + limit, state.getClientState(), expression);
        List<Integer> ids = new ArrayList<>();
        PagingState paging = null;
        do
        {
            ResultMessage.Rows rows = page(select, state, PageSize.inRows(pageSize), paging);
            for (UntypedResultSet.Row row : UntypedResultSet.create(rows.result))
                ids.add(row.getInt("id"));
            paging = rows.result.metadata.getPagingState();
        }
        while (paging != null);
        return ids;
    }

    /**
     * @param ofPage gets the rows
     */
    private long total(String where, String expression, int limit, long nowInSec, List<Integer> ofPage)
    {
        QueryState state = new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, nowInSec);
        SelectStatement select = InternalSearch.prepare("SELECT id FROM " + table + " WHERE " + where + "expr(" + index + ", ?) LIMIT " + limit, state.getClientState(), expression);
        ResultMessage.Rows rows = page(select, state, PageSize.NONE, null);
        ByteBuffer total = rows.getCustomPayload() == null ? null : rows.getCustomPayload().get("total_hits");
        if (total == null)
            throw new AssertionError("No total for " + expression);
        for (UntypedResultSet.Row row : UntypedResultSet.create(rows.result))
            ofPage.add(row.getInt("id"));
        return LongType.instance.compose(total);
    }
}
