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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import com.google.common.collect.Iterables;
import org.apache.cassandra.index.json.text.SharedWalk;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.json.search.RowsNotComparedException;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares an index of whole rows with a plain check of the rows that the table returns without it, after random writes.
 * The names of the columns are the paths. A failure gives the seed, which {@link #check} takes, and all steps before it.
 */
public class RandomRowIndexTest extends JsonIndexTester
{
    private static final long SECONDS = 20;
    private static final String[] WORDS = { "red", "fox", "dog", "blue", "\u00e4\"\\" };

    /** The type of each column, and its values. There are few of them, so that many rows have the same. */
    /** Longer than a key, which tells nothing of its end. */
    private static final String LONG_TEXT = "red" + "x".repeat(130) + "blue";
    private static final Map<String, Object[]> COLUMNS = new TreeMap<>(Map.ofEntries(Map.entry("dept text", new Object[]{ "a", "b", "B", "\u00e4", "it's \"b\"\\" }),
                                                                              Map.entry("title text", new Object[]{ "red fox", "red dog", "blue", "blue red fox dog" }),
                                                                              Map.entry("body text", new Object[]{ "red", "blue", "dog blue", "none" }),
                                                                              Map.entry("price int", new Object[]{ -2, 0, 1, 2, 3, 40 }),
                                                                              Map.entry("size bigint", new Object[]{ -1L, 0L, 9007199254740992L, 9007199254740993L }),
                                                                              Map.entry("sold timestamp", new Object[]{ -1L, 0L, 1000L, 1766966400000L }),
                                                                              Map.entry("ok boolean", new Object[]{ true, false }),
                                                                              Map.entry("tags set<text>", new Object[]{ Set.of("x"), Set.of("x", "y"), Set.of("z") }),
                                                                              Map.entry("notes list<text>", new Object[]{ List.of("red"), List.of("blue", "xred"), List.of("b", LONG_TEXT), List.of(LONG_TEXT) }),
                                                                              Map.entry("names map<text, text>", new Object[]{ Map.of("w", "red"), Map.of("w", "b", "h", "blue"), Map.of("w", LONG_TEXT, "h", "x") }),
                                                                              Map.entry("attr map<text, int>", new Object[]{ Map.of("w", 1), Map.of("w", 2, "h", 1), Map.of("h", 3, "5", 2), Map.of("5", 1, "0", 3) }),
                                                                              // keys that look like places in a list
                                                                              Map.entry("counts map<int, int>", new Object[]{ Map.of(0, 3), Map.of(0, 1, 5, 2), Map.of(5, 3, 7, 1) }),
                                                                              // a new value replaces all of the old one
                                                                              Map.entry("fixed frozen<map<text, int>>", new Object[]{ Map.of("w", 1), Map.of("w", 2, "h", 1), Map.of("h", 3) }),
                                                                              Map.entry("pair frozen<list<int>>", new Object[]{ List.of(1), List.of(1, 2), List.of(3, 1) }),
                                                                              Map.entry("deep map<text, frozen<map<text, int>>>", new Object[]{ Map.of("a", Map.of("w", 1)), Map.of("a", Map.of("h", 2)), Map.of("a", Map.of("w", 3), "b", Map.of("w", 1)) }),
                                                                              // not in the index
                                                                              Map.entry("v vector<float, 2>", new Object[]{ List.of(1, 2), List.of(3, 4) }),
                                                                              Map.entry("parts list<frozen<map<text, int>>>", new Object[]{ List.of(Map.of("w", 1, "h", 2)), List.of(Map.of("w", 1), Map.of("h", 2)), List.of(Map.of("w", 2, "h", 3), Map.of("w", 1, "h", 1)) }),
                                                                              Map.entry("nums list<int>", new Object[]{ List.of(1), List.of(1, 2), List.of(3, 1), List.of(2) })));
    /** The paths that have one value, for ranges and sorts. */
    private static final String[] SCALARS = { "dept", "price", "size", "sold", "attr.w", "attr.h", "attr.5", "counts.0", "counts.5", "tags.0", "tags.1", "nums.0", "nums.1", "nums.2", "fixed.w", "fixed.h", "pair.1", "deep.a.w", "deep.a.h" };

    private static final String FLUSH = "-- flush";
    private static final String COMPACT = "-- flush and compact";
    private static final String OPEN_AGAIN = "-- flush and open the index again";
    private static final String COMPACT_SOME = "-- flush and compact some";
    private static final String IMPORT = "-- flush and import a copy of all sstables";

    private Random random;
    private boolean hasClusterings;
    /** Whether a compaction drops deletions at once. */
    private boolean purges;
    /** Whether sstables come and go during the searches. */
    private boolean isBusy;
    private List<String> steps;
    /** The rows that are there, for writes of whole rows only. */
    private Set<String> written;
    private long time;
    private long lastTimestamp;

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    private final long nanosAlone = SharedWalk.nanosAlone;

    @Test
    public void testWholeRows() throws Throwable
    {
        checkForSomeTime(true, false);
    }

    /** Also writes and deletes single columns and elements, so that parts of a row are in several sstables. */
    @Test
    public void testSingleColumns() throws Throwable
    {
        checkForSomeTime(false, false);
    }

    @Test
    public void testSearchesDuringMaintenance() throws Throwable
    {
        isBusy = true;
        checkForSomeTime(false, false);
    }

    @After
    public void restore()
    {
        DividedRows.minMatches = 4096;
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.BY_PRICE;
        SharedRows.rowsOfAPart = 1 << 18;
        RowSearch.rowsOfWindow = 1 << 20;
        SharedWalk.nanosAlone = nanosAlone;
        setBatches(false);
    }

    /** Many batches end between two parts of a row if they are small. */
    static void setBatches(boolean areSmall)
    {
        JsonSortedEntries.firstBatch = areSmall ? 1 : 32;
        JsonSortedEntries.maxBatch = areSmall ? 3 : 1024;
        DividedRows.minLookUps = areSmall ? 0 : 1000;
    }

    @Ignore("The index needs a table without clustering columns")
    @Test
    public void testClusterings() throws Throwable
    {
        checkForSomeTime(false, true);
    }

    private void checkForSomeTime(boolean hasWholeRows, boolean hasClusterings) throws Throwable
    {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(SECONDS);
        for (long seed = System.nanoTime(); System.nanoTime() < end; seed++)
            check(seed, hasWholeRows, hasClusterings);
    }

    private void check(long seed, boolean hasWholeRows, boolean hasClusterings) throws Throwable
    {
        this.hasClusterings = hasClusterings;
        random = new Random(seed);
        written = new HashSet<>();
        // no write is older than 1970, as not every format of sstables has the deletion of a partition with a negative time
        time = 10;
        lastTimestamp = 1000 * time;
        purges = random.nextInt(3) == 0;
        // the ways for many rows
        // with a few at once it can be told from them that there are too many
        DividedRows.minMatches = random.nextBoolean() ? 1 + random.nextInt(random.nextBoolean() ? 4 : 60) : 4096;
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.values()[random.nextInt(3)];
        SharedRows.rowsOfAPart = random.nextBoolean() ? 2 : 1 << 18;
        RowSearch.rowsOfWindow = random.nextBoolean() ? 1 + random.nextInt(5) : 1 << 20;
        // other threads help with each pattern
        SharedWalk.nanosAlone = random.nextBoolean() ? 0 : nanosAlone;
        setBatches(random.nextBoolean());
        create();
        int keys = 1 + random.nextInt(20);
        try
        {
            for (int round = 0; round < 8; round++)
            {
                for (int i = random.nextInt(keys + 2); i >= 0; i--)
                    run(hasWholeRows ? wholeRow(keys) : anyWrite(keys));
                maintain();
                AtomicBoolean isOver = new AtomicBoolean(!isBusy);
                CompletableFuture<Void> maintenance = CompletableFuture.runAsync(() -> maintainUntil(isOver, new Random(seed)));
                try
                {
                    for (int i = 0; i < 12; i++)
                    {
                        if (isBusy)
                            run(anyWrite(keys));
                        compare();
                    }
                    compareRanked();
                }
                finally
                {
                    isOver.set(true);
                    maintenance.join();
                }
            }
        }
        catch (Throwable t)
        {
            throw new AssertionError("seed " + seed + ":\n" + inCql(String.join(";\n", steps)), t);
        }
    }

    private void create()
    {
        steps = new ArrayList<>();
        createTable("CREATE TABLE %s (id text, " + (hasClusterings ? "c int, " : "") + String.join(", ", COLUMNS.keySet()) +
                    ", PRIMARY KEY (id" + (hasClusterings ? ", c))" : "))") + (purges ? " WITH gc_grace_seconds = 0" : ""));
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title, body'" + (random.nextBoolean() ? ", 'pattern_paths': 'dept, notes'" : "") + "}");
    }

    private void maintain() throws Throwable
    {
        int step = random.nextInt(13);
        if (step < 4)
            run(FLUSH);
        else if (step == 4)
            run(COMPACT);
        else if (step == 5)
            run(OPEN_AGAIN);
        else if (step == 6 || step == 7)
            run(COMPACT_SOME);
        else if (step == 8)
            run(IMPORT);
    }

    private void run(String step) throws Throwable
    {
        steps.add(step);
        switch (step)
        {
            case FLUSH:
                flush();
                break;
            case COMPACT:
                flush();
                compact();
                break;
            case OPEN_AGAIN:
                flush();
                ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
                break;
            case COMPACT_SOME:
                flush();
                compactSome(random);
                break;
            case IMPORT:
                flush();
                importCopies();
                break;
            default:
                execute(step);
        }
    }

    private void maintainUntil(AtomicBoolean isOver, Random random)
    {
        while (!isOver.get())
        {
            sleepUninterruptibly(random.nextInt(30), TimeUnit.MILLISECONDS);
            int step = random.nextInt(12);
            if (step < 6)
                flush();
            else if (step < 9)
                compactSome(random);
            else if (step == 9)
                importCopies();
            else if (step == 10)
                compact();
            else
                getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Set.of(index));
        }
    }

    private void importCopies()
    {
        // each time there are twice as many
        if (getCurrentColumnFamilyStore().getLiveSSTables().size() <= 8)
            SharedRowsTest.importCopies(getCurrentColumnFamilyStore());
    }

    private void compactSome(Random random)
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<Descriptor> some = new ArrayList<>();
        for (SSTableReader sstable : table.getLiveSSTables())
        {
            if (random.nextBoolean())
                some.add(sstable.descriptor);
        }
        // also what was deleted in this second
        if (!some.isEmpty())
            FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(table, some, purges ? FBUtilities.nowInSeconds() + 1 : CompactionManager.NO_GC));
    }

    private interface Search<T>
    {
        T run() throws Throwable;
    }

    /** A search can be refused while new sstables are compared or the index is built again. */
    private <T> T find(Search<T> search) throws Throwable
    {
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                return search.run();
            }
            catch (RowsNotComparedException | IndexBuildInProgressException | IndexNotAvailableException | ReadFailureException | UnavailableException | com.datastax.driver.core.exceptions.ReadFailureException e)
            {
                if (!isBusy || attempt == 1000)
                    throw e;
                sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
            }
        }
    }

    private String wholeRow(int keys)
    {
        String key = key(keys);
        time++;
        if (random.nextInt(5) == 0)
        {
            written.remove(key);
            return "DELETE FROM %s USING TIMESTAMP " + time + " WHERE " + key;
        }
        // later writes have to replace all columns
        return insert(key, written.add(key) ? someColumns() : new ArrayList<>(COLUMNS.keySet()), " USING TIMESTAMP " + time);
    }

    private String anyWrite(int keys)
    {
        String key = key(keys);
        // some are older than writes before them, and some have the time of the last one
        long timestamp = 1000 * (++time - (random.nextInt(5) == 0 ? random.nextInt(10) : 0)) + time % 1000;
        if (random.nextInt(8) == 0)
            timestamp = lastTimestamp;
        lastTimestamp = timestamp;
        String at = " USING TIMESTAMP " + timestamp;
        String column = anyOf(COLUMNS.keySet().toArray(new String[0]));
        String name = name(column);
        if (random.nextInt(6) == 0)
        {
            int element = random.nextInt(4);
            return "UPDATE %s" + at + " SET nums = " + anyOf("nums + [" + element + "]", "[" + element + "] + nums", "nums - [" + element + "]") + " WHERE " + key;
        }
        if (random.nextInt(8) == 0)
        {
            String part = "[{'w': " + random.nextInt(3) + (random.nextBoolean() ? ", 'h': " + random.nextInt(4) : "") + "}]";
            return "UPDATE %s" + at + " SET parts = " + anyOf("parts + " + part, part + " + parts") + " WHERE " + key;
        }
        switch (random.nextInt(hasClusterings ? 12 : 10))
        {
            case 0:
            case 1:
            case 2:
                return insert(key, someColumns(), at);
            case 3:
            case 4:
                return "UPDATE %s" + at + " SET " + name + " = " + literal(anyOf(COLUMNS.get(column))) + " WHERE " + key;
            case 5:
                return "UPDATE %s" + at + " SET " + anyOf("attr['w'] = " + random.nextInt(4), "attr['h'] = " + random.nextInt(4), "attr['w'] = blobAsInt(0x)", "price = blobAsInt(0x)", "names['w'] = 'blue'", "notes = notes + ['red']", "deep['a'] = {'" + anyOf("w", "h") + "': 2}") + " WHERE " + key;
            case 6:
                return "UPDATE %s" + at + " SET tags = tags " + anyOf("+", "-") + " {'" + anyOf("x", "y", "z") + "'} WHERE " + key;
            case 7:
                return "DELETE " + anyOf(name, "attr['w']") + " FROM %s" + at + " WHERE " + key;
            case 8:
                return "DELETE FROM %s" + at + " WHERE " + key;
            case 9:
                return insert(key, List.of(), at);
            case 10:
                return "DELETE FROM %s" + at + " WHERE " + key.replace("c =", anyOf("c <", "c >="));
            default:
                return "DELETE FROM %s" + at + " WHERE " + key.split(" AND ")[0];
        }
    }

    private String key(int keys)
    {
        int key = random.nextInt(keys);
        return hasClusterings ? "id = 'k" + key % 3 + "' AND c = " + key / 3 : "id = 'k" + key + '\'';
    }

    private List<String> someColumns()
    {
        List<String> columns = new ArrayList<>(COLUMNS.keySet());
        Collections.shuffle(columns, random);
        return columns.subList(0, 1 + random.nextInt(columns.size()));
    }

    private String insert(String key, List<String> columns, String using)
    {
        List<String> names = new ArrayList<>();
        List<String> values = new ArrayList<>();
        for (String part : key.split(" AND "))
        {
            names.add(part.split(" = ")[0]);
            values.add(part.split(" = ")[1]);
        }
        for (String column : columns)
        {
            names.add(name(column));
            values.add(literal(anyOf(COLUMNS.get(column))));
        }
        return "INSERT INTO %s (" + String.join(", ", names) + ") VALUES (" + String.join(", ", values) + ')' + using;
    }

    /**
     * Called before each search.
     */
    protected void prepareSearch(Random random)
    {
    }

    private void compare() throws Throwable
    {
        prepareSearch(random);
        Condition condition = condition(2);
        String partition = hasClusterings && random.nextInt(3) == 0 ? "k" + random.nextInt(3) : null;
        // the paths with their operands
        Map<String, String> sort = new LinkedHashMap<>();
        for (int fields = Math.max(0, random.nextInt(6) - 2); fields > 0; fields--)
        {
            String order = anyOf("1", "-1", "{\"order\": \"asc\", \"missing\": \"_last\"}", "{\"order\": \"desc\", \"missing\": \"_first\"}", "{\"order\": \"desc\", \"missing\": \"_last\"}");
            String path = order.contains("missing") && random.nextInt(3) == 0 ? anyOf("tags", "attr", "fixed", "pair", "nums", "deep.a") : anyOf(SCALARS);
            // an order is only possible by the first element of an array
            sort.put(path.matches("(tags|nums|pair)\\..*") ? path.replaceAll("\\.[1-9]\\b", ".0") : path, order);
        }
        int limit = random.nextInt(3) == 0 ? 1 + random.nextInt(10) : Integer.MAX_VALUE;
        int pageSize = PAGE_SIZES[random.nextInt(PAGE_SIZES.length)];
        String expression = "{\"filter\": " + condition.filter + (sort.isEmpty() ? "" : sort.entrySet().stream().map(field -> "\"" + field.getKey() + "\": " + field.getValue()).collect(Collectors.joining(", ", ", \"sort\": {", "}"))) + '}';
        String where = " FROM %s WHERE " + (partition == null ? "" : "id = '" + partition + "' AND ") + "expr(" + index + ", " + literal(expression) + ')';
        String query = "SELECT *" + where + (limit == Integer.MAX_VALUE ? "" : " LIMIT " + limit);

        List<Row> rows;
        List<String> found;
        long count;
        do
        {
            rows = rows();
            found = find(() -> {
                List<String> ids = new ArrayList<>();
                for (UntypedResultSet.Row row : searchRows(query, pageSize))
                    ids.add(row.getString("id") + (hasClusterings ? "/" + row.getInt("c") : ""));
                return ids;
            });
            count = find(() -> executeSearch("SELECT count(*)" + where).one().getLong("count"));
        }
        // a value can expire in between
        while (!rows.equals(rows()));

        List<Row> expected = rows.stream()
                                 .filter(row -> condition.test.test(row) && (partition == null || row.key.startsWith(partition + '/')))
                                 .collect(Collectors.toList());
        String message = "\n" + inCql(query) + "\nin pages of " + pageSize + " of the rows " + rows + '\n';
        assertThat(count).as(message + "count").isEqualTo(expected.size());
        // rows with the same values stay in the order of the table
        Comparator<Row> order = (left, right) -> 0;
        for (Map.Entry<String, String> field : sort.entrySet())
        {
            String operand = field.getValue();
            boolean isDescending = operand.contains("desc") || operand.equals("-1");
            boolean isMissingFirst = operand.contains("missing") ? operand.contains("_first") : !isDescending;
            Comparator<Object> ofValue = isDescending ? (left, right) -> compareValues(right, left) : RandomRowIndexTest::compareValues;
            order = order.thenComparing(row -> {
                Object value = row.get(field.getKey());
                return operand.contains("missing") && (value instanceof Map || value instanceof Collection) ? null : value;
            }, isMissingFirst ? Comparator.nullsFirst(ofValue) : Comparator.nullsLast(ofValue));
        }
        expected.sort(order);
        assertThat(found).as(message).isEqualTo(expected.stream().map(row -> row.key).limit(limit).collect(Collectors.toList()));
    }

    /** Which rows a search in the words of two columns finds, in any order. */
    private void compareRanked() throws Throwable
    {
        prepareSearch(random);
        Condition condition = condition(1);
        String type = anyOf("", ", \"type\": \"best_fields\"", ", \"type\": \"most_fields\"");
        boolean isInOneColumn = !type.isEmpty();
        WordSearch words = wordSearch();
        String expression = "{\"filter\": " + condition.filter + ", \"sort\": {\"$search\": {\"path\": [\"title\", \"body\"], " + words.members + type + "}}}";
        String where = " FROM %s WHERE expr(" + index + ", " + literal(expression) + ')';
        String query = "SELECT *" + where + " LIMIT 1000";
        List<Row> rows = rows();
        Set<String> found = new TreeSet<>();
        for (UntypedResultSet.Row row : find(() -> executeSearch(query)))
            found.add(row.getString("id") + (hasClusterings ? "/" + row.getInt("c") : ""));
        long count = find(() -> executeSearch("SELECT count(*)" + where).one().getLong("count"));
        Predicate<Row> hasWords = row -> isInOneColumn ? words.isIn(row, "title") || words.isIn(row, "body") : words.isIn(row, "title", "body");
        Set<String> expected = rows.stream().filter(condition.test.and(hasWords)).map(row -> row.key).collect(Collectors.toCollection(TreeSet::new));
        assertThat(found).as(inCql(query) + "\nof the rows " + rows + '\n').isEqualTo(expected);
        assertThat(count).as(inCql(query) + " count").isEqualTo(expected.size());
    }

    private WordSearch wordSearch()
    {
        List<String> words = new ArrayList<>(List.of("red", "fox", "blue", "dog", "green"));
        Collections.shuffle(words, random);
        words = words.subList(0, 2 + random.nextInt(3));
        int least = 1 + random.nextInt(words.size());
        String minimum = least == words.size() && random.nextBoolean() ? "\"matchCriteria\": \"all\"" : "\"minimumShouldMatch\": " + least;
        return new WordSearch("\"query\": \"" + String.join(" ", words) + "\", " + minimum, words, least);
    }

    /** The rows in the order of the table, read without the index. */
    private List<Row> rows() throws Throwable
    {
        List<Row> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT * FROM %s"))
        {
            Map<String, Object> values = new TreeMap<>();
            putIfPresent(values, "dept", row.has("dept") ? row.getString("dept") : null);
            putIfPresent(values, "title", row.has("title") ? row.getString("title") : null);
            putIfPresent(values, "body", row.has("body") ? row.getString("body") : null);
            // it can have no bytes, and then no value
            putIfPresent(values, "price", row.has("price") ? Int32Type.instance.compose(row.getBytes("price")) : null);
            putIfPresent(values, "size", row.has("size") ? row.getLong("size") : null);
            putIfPresent(values, "sold", row.has("sold") ? row.getTimestamp("sold").getTime() : null);
            putIfPresent(values, "ok", row.has("ok") ? row.getBoolean("ok") : null);
            putIfPresent(values, "tags", row.has("tags") ? new TreeSet<>(row.getSet("tags", UTF8Type.instance)) : null);
            putIfPresent(values, "notes", row.has("notes") ? row.getList("notes", UTF8Type.instance) : null);
            putIfPresent(values, "names", row.has("names") ? new TreeMap<>(row.getMap("names", UTF8Type.instance, UTF8Type.instance)) : null);
            putIfPresent(values, "attr", row.has("attr") ? withValues(row.getMap("attr", UTF8Type.instance, Int32Type.instance)) : null);
            putIfPresent(values, "counts", row.has("counts") ? withTexts(row.getMap("counts", Int32Type.instance, Int32Type.instance)) : null);
            putIfPresent(values, "fixed", row.has("fixed") ? new TreeMap<>(row.getFrozenMap("fixed", UTF8Type.instance, Int32Type.instance)) : null);
            putIfPresent(values, "pair", row.has("pair") ? row.getFrozenList("pair", Int32Type.instance) : null);
            putIfPresent(values, "deep", row.has("deep") ? new TreeMap<>(row.getMap("deep", UTF8Type.instance, MapType.getInstance(UTF8Type.instance, Int32Type.instance, false))) : null);
            putIfPresent(values, "parts", row.has("parts") ? row.getList("parts", MapType.getInstance(UTF8Type.instance, Int32Type.instance, false)) : null);
            putIfPresent(values, "nums", row.has("nums") ? row.getList("nums", Int32Type.instance) : null);
            rows.add(new Row(row.getString("id") + (hasClusterings ? "/" + row.getInt("c") : ""), values));
        }
        return rows;
    }

    @Nullable
    private static Map<String, Integer> withValues(Map<String, Integer> map)
    {
        Map<String, Integer> all = new TreeMap<>(map);
        all.values().removeIf(Objects::isNull);
        return all.isEmpty() ? null : all;
    }

    private static Map<String, Integer> withTexts(Map<Integer, Integer> map)
    {
        Map<String, Integer> texts = new TreeMap<>();
        map.forEach((key, value) -> texts.put(key.toString(), value));
        return texts;
    }

    private static void putIfPresent(Map<String, Object> values, String column, @Nullable Object value)
    {
        if (value != null)
            values.put(column, value);
    }

    private static String inCql(String formatted)
    {
        return formatted.replace("%s", "t").replace("%%", "%");
    }

    private Condition condition(int depth)
    {
        int kind = random.nextInt(depth == 0 ? 7 : 10);
        if (kind >= 7)
        {
            List<Condition> parts = new ArrayList<>();
            for (int i = 1 + random.nextInt(3); i >= 0; i--)
                parts.add(condition(depth - 1));
            if (kind == 7)
                return parts.get(0).negation == null ? parts.get(0) : parts.get(0).negated();
            return kind == 8 ? Condition.and(parts) : Condition.or(parts);
        }
        if (random.nextInt(4) == 0)
            return ofElements();
        if (kind == 0)
        {
            if (random.nextBoolean())
            {
                WordSearch words = wordSearch();
                return new Condition("{\"title, body\": {\"$match\": {" + words.members + "}}}", row -> words.isIn(row, "title", "body"), row -> !words.isIn(row, "title", "body"));
            }
            String word = anyOf(WORDS);
            // the analyzer drops a word of symbols and keeps its letters
            String analyzed = word.replaceAll("[\"\\\\]", "");
            return new Condition("{\"title\": {\"$match\": " + json(word) + "}}", row -> row.has("title") && Arrays.asList(((String) row.get("title")).split(" ")).contains(analyzed), null);
        }
        if (kind == 1)
        {
            return ofPattern();
        }
        if (kind == 2)
        {
            String path = anyOf("dept", "title", "price", "size", "sold", "ok", "tags", "attr", "attr.h", "counts", "counts.5", "nums", "fixed", "fixed.w", "pair.1", "deep.a", "deep.a.w");
            boolean exists = random.nextBoolean();
            return new Condition("{\"" + path + "\": {\"" + anyOf("$exists", "$hasValue") + "\": " + exists + "}}", row -> row.has(path) == exists, row -> row.has(path) != exists);
        }
        if (kind == 3 || kind == 4)
        {
            String path = anyOf(SCALARS);
            Object bound = anyValue(path);
            boolean isLess = random.nextBoolean();
            boolean isInclusive = random.nextBoolean();
            Predicate<Row> isInside = row -> row.has(path) && isInside(compareValues(row.get(path), bound), isLess, isInclusive);
            return new Condition("{\"" + path + "\": {\"" + (isLess ? "$lt" : "$gt") + (isInclusive ? "e" : "") + "\": " + json(bound) + "}}",
                                 isInside, isInside.negate());
        }
        String path = anyOf("dept", "title", "price", "size", "sold", "ok", "tags", "attr.w");
        List<Object> values = new ArrayList<>();
        for (int i = kind == 5 ? 0 : random.nextInt(3); i >= 0; i--)
            values.add(path.equals("tags") ? anyOf("x", "y", "z", "none") : anyValue(path));
        Predicate<Row> isEqual = row -> values.stream().anyMatch(value -> value.equals(row.get(path)) || (path.equals("tags") && row.has(path) && ((Set<?>) row.get(path)).contains(value)));
        boolean isNegated = random.nextInt(3) == 0;
        String operand = kind == 5 ? json(values.get(0)) : '[' + values.stream().map(RandomRowIndexTest::json).collect(Collectors.joining(", ")) + ']';
        String filter = "{\"" + path + "\": {\"" + (kind == 5 ? isNegated ? "$ne" : "$eq" : isNegated ? "$nin" : "$in") + "\": " + operand + "}}";
        return isNegated ? new Condition(filter, isEqual.negate(), isEqual) : new Condition(filter, isEqual, isEqual.negate());
    }

    /**
     * A pattern for a string, for any element of a list or a set, or for a value of a map.
     */
    private Condition ofPattern()
    {
        String path = anyOf("dept", "title", "tags", "notes", "names.w", "names.h");
        String part = anyOf("red", "blue", "b", "x", "\"");
        String quoted = part.replace("\"", "\\\"");
        String operand;
        Predicate<String> isLike;
        switch (random.nextInt(6))
        {
            case 0:
                operand = "\"$like\": " + json(part + '%');
                isLike = text -> text.startsWith(part);
                break;
            case 1:
                operand = "\"$like\": " + json('%' + part);
                isLike = text -> text.endsWith(part);
                break;
            case 2:
                operand = "\"$like\": " + json('_' + part + '%');
                isLike = text -> text.startsWith(part, 1);
                break;
            case 3:
                operand = "\"$regexp\": " + json(".*" + quoted + ".*");
                isLike = text -> text.contains(part);
                break;
            case 4:
                operand = "\"$fuzzy\": {\"value\": \"rde\", \"maxEdits\": 1, \"prefixLength\": 0}";
                isLike = List.of("red", "de", "rd", "re")::contains;
                break;
            default:
                operand = "\"$like\": " + json('%' + part + '%');
                isLike = text -> text.contains(part);
        }
        Predicate<Row> matches = row -> row.has(path) && (row.get(path) instanceof Collection ? ((Collection<?>) row.get(path)).stream().anyMatch(text -> isLike.test((String) text))
                                                                                             : isLike.test((String) row.get(path)));
        return new Condition("{\"" + path + "\": {" + operand + "}}", matches, matches.negate());
    }

    /**
     * A condition on several elements of a list or a set, or on a place in it.
     */
    private Condition ofElements()
    {
        if (random.nextInt(3) == 0)
            return ofOneElement();
        boolean isList = random.nextBoolean();
        String path = isList ? "nums" : "tags";
        List<Object> values = new ArrayList<>();
        for (int i = random.nextInt(3); i >= 0; i--)
        {
            Object value = isList ? (Object) random.nextInt(4) : anyOf("x", "y", "z");
            if (isList || !values.contains(value))
                values.add(value);
        }
        String array = values.stream().map(RandomRowIndexTest::json).collect(Collectors.joining(", ", "[", "]"));
        switch (random.nextInt(4))
        {
            case 0:
                int size = 1 + random.nextInt(3);
                boolean isExact = random.nextBoolean();
                Predicate<Row> hasSize = row -> row.has(path) && (isExact ? ((Collection<?>) row.get(path)).size() == size : ((Collection<?>) row.get(path)).size() >= size);
                return new Condition("{\"" + path + "\": {\"$size\": " + (isExact ? size : "{\"$gte\": " + size + '}') + "}}", hasSize, hasSize.negate());
            case 1:
                Predicate<Row> hasElement = row -> row.has(path) && !Collections.disjoint((Collection<?>) row.get(path), values);
                if (random.nextBoolean())
                    return new Condition("{\"" + path + "\": {\"$elemMatch\": {\"$in\": " + array + "}}}", hasElement, hasElement.negate());
                return new Condition("{\"" + path + "\": {\"$all\": " + array + "}}", row -> row.has(path) && ((Collection<?>) row.get(path)).containsAll(values), null);
            case 2:
                // a set has its elements in their order
                List<Object> whole = isList ? values : new ArrayList<>(new TreeSet<>(values));
                String literal = whole.stream().map(RandomRowIndexTest::json).collect(Collectors.joining(", ", "[", "]"));
                return new Condition("{\"" + path + "\": " + literal + "}", row -> row.has(path) && new ArrayList<>((Collection<?>) row.get(path)).equals(whole), null);
            default:
                Object first = values.get(0);
                return new Condition("{\"" + path + ".0\": " + json(first) + "}", row -> first.equals(row.get(path + ".0")), null);
        }
    }

    /**
     * Two conditions for the same element, which can be met by elements of different sstables.
     */
    private Condition ofOneElement()
    {
        int least = random.nextInt(3);
        int other = random.nextInt(4);
        Predicate<Map<?, ?>> hasLeast = part -> part.containsKey("w") && (Integer) part.get("w") >= least;
        Predicate<Map<?, ?>> isOther = part -> part.containsKey("h") && (Integer) part.get("h") == other;
        Predicate<Map<?, ?>> isRight;
        String filter;
        switch (random.nextInt(4))
        {
            case 0:
                isRight = hasLeast.and(isOther);
                filter = "{\"w\": {\"$gte\": " + least + "}, \"h\": " + other + '}';
                break;
            case 1:
                isRight = hasLeast.and(isOther.negate());
                filter = "{\"w\": {\"$gte\": " + least + "}, \"h\": {\"$ne\": " + other + "}}";
                break;
            case 2:
                isRight = hasLeast.or(part -> !part.containsKey("h"));
                filter = "{\"$or\": [{\"w\": {\"$gte\": " + least + "}}, {\"h\": {\"$exists\": false}}]}";
                break;
            default:
                isRight = isOther;
                filter = "{\"h\": " + other + '}';
        }
        Predicate<Row> hasOne = row -> row.has("parts") && ((List<?>) row.get("parts")).stream().anyMatch(part -> isRight.test((Map<?, ?>) part));
        // a list always has the elements
        String path = random.nextBoolean() ? "parts" : "parts.&+";
        if (random.nextInt(4) == 0)
        {
            Predicate<Row> hasOther = row -> row.has("parts") && ((List<?>) row.get("parts")).stream().anyMatch(part -> isOther.test((Map<?, ?>) part));
            return new Condition("{\"parts.&+.h\": " + other + '}', hasOther, hasOther.negate());
        }
        if (random.nextInt(4) == 0)
        {
            Predicate<Row> isInMap = row -> Integer.valueOf(least).equals(row.get("attr.w"));
            return new Condition("{\"attr.&+.w\": " + least + '}', isInMap, isInMap.negate());
        }
        return new Condition("{\"" + path + "\": {\"$elemMatch\": " + filter + "}}", hasOne, hasOne.negate());
    }

    private Object anyValue(String path)
    {
        if (path.startsWith("tags."))
            return anyOf("x", "y", "z");
        if (path.contains("."))
            return random.nextInt(4);
        for (Map.Entry<String, Object[]> column : COLUMNS.entrySet())
        {
            if (name(column.getKey()).equals(path))
                return anyOf(column.getValue());
        }
        throw new AssertionError(path);
    }

    private static boolean isInside(int comparison, boolean isLess, boolean isInclusive)
    {
        return comparison == 0 ? isInclusive : comparison < 0 == isLess;
    }

    /** Strings by their bytes, as their order in UTF-16 can be another one. */
    private static int compareValues(Object left, Object right)
    {
        if (left instanceof String)
            return Arrays.compareUnsigned(((String) left).getBytes(StandardCharsets.UTF_8), ((String) right).getBytes(StandardCharsets.UTF_8));
        return Long.compare(((Number) left).longValue(), ((Number) right).longValue());
    }

    @SafeVarargs
    private <T> T anyOf(T... values)
    {
        return values[random.nextInt(values.length)];
    }

    private static String name(String column)
    {
        return column.substring(0, column.indexOf(' '));
    }

    /** The value in CQL, for {@link String#format}. */
    private static String literal(Object value)
    {
        if (value instanceof String)
            return '\'' + ((String) value).replace("'", "''").replace("%", "%%") + '\'';
        if (value instanceof Set)
            return ((Set<?>) value).stream().map(RandomRowIndexTest::literal).collect(Collectors.joining(", ", "{", "}"));
        if (value instanceof List)
            return ((List<?>) value).stream().map(RandomRowIndexTest::literal).collect(Collectors.joining(", ", "[", "]"));
        if (value instanceof Map)
            return ((Map<?, ?>) value).entrySet().stream().map(entry -> literal(entry.getKey()) + ": " + literal(entry.getValue())).collect(Collectors.joining(", ", "{", "}"));
        return value.toString();
    }

    private static String json(Object value)
    {
        return JsonUtils.writeAsJsonString(value);
    }

    private static final class Row
    {
        private final String key;
        private final Map<String, Object> values;

        private Row(String key, Map<String, Object> values)
        {
            this.key = key;
            this.values = values;
        }

        @Nullable
        private Object get(String path)
        {
            Object value = values;
            for (String name : path.split("\\."))
            {
                if (value instanceof Map)
                    value = ((Map<?, ?>) value).get(name);
                else if (value != null)
                    value = Iterables.get((Collection<?>) value, Integer.parseInt(name), null);
            }
            return value;
        }

        private boolean has(String path)
        {
            return get(path) != null;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof Row && key.equals(((Row) other).key) && values.equals(((Row) other).values);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(key, values);
        }

        @Override
        public String toString()
        {
            return key + values;
        }
    }
    /** Words of which a row has to have a number. */
    private static final class WordSearch
    {
        private final String members;
        private final List<String> words;
        private final int least;

        private WordSearch(String members, List<String> words, int least)
        {
            this.members = members;
            this.words = words;
            this.least = least;
        }

        private boolean isIn(Row row, String... columns)
        {
            Set<String> found = new HashSet<>();
            for (String column : columns)
            {
                if (row.has(column))
                    found.addAll(Arrays.asList(((String) row.get(column)).split(" ")));
            }
            found.retainAll(words);
            return found.size() >= least;
        }
    }

    /** A filter, and which rows it and its negation find. */
    private static final class Condition
    {
        private final String filter;
        private final Predicate<Row> test;
        /** Null if the index can't negate it. */
        @Nullable
        private final Predicate<Row> negation;

        private Condition(String filter, Predicate<Row> test, @Nullable Predicate<Row> negation)
        {
            this.filter = filter;
            this.test = test;
            this.negation = negation;
        }

        private Condition negated()
        {
            return new Condition("{\"$not\": " + filter + '}', negation, test);
        }

        private static Condition and(List<Condition> parts)
        {
            return join("$and", parts, row -> parts.stream().allMatch(part -> part.test.test(row)), row -> parts.stream().anyMatch(part -> part.negation.test(row)));
        }

        private static Condition or(List<Condition> parts)
        {
            return join("$or", parts, row -> parts.stream().anyMatch(part -> part.test.test(row)), row -> parts.stream().allMatch(part -> part.negation.test(row)));
        }

        private static Condition join(String operator, List<Condition> parts, Predicate<Row> test, Predicate<Row> negation)
        {
            String filter = parts.stream().map(part -> part.filter).collect(Collectors.joining(", ", "{\"" + operator + "\": [", "]}"));
            return new Condition(filter, test, parts.stream().allMatch(part -> part.negation != null) ? negation : null);
        }
    }
}
