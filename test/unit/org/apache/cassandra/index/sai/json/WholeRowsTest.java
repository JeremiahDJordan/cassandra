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
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.search.ExpensiveSearch;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Updated rows with parts in several SSTables and memtables: how many of them are read, beside the right answers.
 */
public class WholeRowsTest extends JsonIndexTester
{
    private static final int ROWS = 1000;
    private static final int ROWS_IN_TWO_PARTS = 12_000;
    private static final int ALL_ROWS = ROWS_IN_TWO_PARTS + 600;
    private static final String[] SORTS = { "", ", \"sort\": {\"a\": 1}", ", \"sort\": {\"a\": -1}", ", \"sort\": {\"b\": 1, \"a\": -1}" };

    private final long maxBytes = UpdatedRowsCache.maxBytes;
    private final Map<String, Predicate<UntypedResultSet.Row>> filters = new LinkedHashMap<>();

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @Before
    public void createRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, tags set<int>, title text, body text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        for (int id = 0; id < ROWS; id++)
            execute("INSERT INTO %s (id, a, b, tags, title, body) VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP 10", id, id, id % 10, set(id % 4, 9), "red w" + id % 5, "fox w" + id % 7);
        flush();
        filters.put("{\"a\": {\"$gte\": 5000}}", row -> row.getInt("a") >= 5000);
        filters.put("{\"b\": 3}", row -> row.getInt("b") == 3);
        filters.put("{\"b\": 3, \"a\": {\"$lt\": 5000}}", row -> row.getInt("b") == 3 && row.getInt("a") < 5000);
        filters.put("{\"b\": {\"$ne\": 3}}", row -> row.getInt("b") != 3);
        filters.put("{\"b\": {\"$exists\": false}}", row -> false);
        filters.put("{\"title\": {\"$match\": \"w1\"}}", row -> hasWord(row, "title", "w1"));
        filters.put("{\"title, body\": {\"$match\": {\"query\": \"red w2\", \"matchCriteria\": \"all\"}}}", row -> hasWord(row, "title", "red") && (hasWord(row, "title", "w2") || hasWord(row, "body", "w2")));
    }

    @After
    public void restore()
    {
        UpdatedRowsCache.maxBytes = maxBytes;
    }

    private static boolean hasWord(UntypedResultSet.Row row, String column, String word)
    {
        return List.of(row.getString(column).split(" ")).contains(word);
    }

    private void addFiltersOfTags()
    {
        filters.put("{\"tags\": 7}", row -> row.getSet("tags", Int32Type.instance).contains(7));
        filters.put("{\"tags\": {\"$all\": [9, 7]}, \"b\": {\"$lt\": 5}}", row -> row.getSet("tags", Int32Type.instance).containsAll(Set.of(7, 9)) && row.getInt("b") < 5);
    }

    private void update(int from, int to, int time, String set)
    {
        for (int id = from; id < to; id++)
            execute("UPDATE %s USING TIMESTAMP " + time + " SET " + set + " WHERE id = ?", id);
    }

    private long rowsRead()
    {
        return ((JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next()).queryMetrics.totalRowsFetched.getCount();
    }

    /**
     * @param mostReads how many rows each total can read
     */
    private void assertAnswers(int mostReads) throws Throwable
    {
        List<UntypedResultSet.Row> rows = new ArrayList<>();
        execute("SELECT * FROM %s").forEach(rows::add);
        for (Map.Entry<String, Predicate<UntypedResultSet.Row>> filter : filters.entrySet())
        {
            List<UntypedResultSet.Row> expected = new ArrayList<>();
            for (UntypedResultSet.Row row : rows)
            {
                if (filter.getValue().test(row))
                    expected.add(row);
            }
            long before = rowsRead();
            assertThat(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter.getKey() + '}').one().getLong("count")).as(filter.getKey()).isEqualTo(expected.size());
            assertThat(rowsRead() - before).as("read for " + filter.getKey()).isLessThanOrEqualTo(mostReads);
            for (String sort : SORTS)
                assertPage(expected, filter.getKey(), sort, mostReads);
        }
    }

    private void assertPage(List<UntypedResultSet.Row> expected, String filter, String sort, int mostReads) throws Throwable
    {
        String search = "{\"filter\": " + filter + sort + '}';
        long before = rowsRead();
        List<Integer> found = new ArrayList<>();
        for (UntypedResultSet.Row row : executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 20", search))
            found.add(row.getInt("id"));
        long read = rowsRead() - before;
        Comparator<UntypedResultSet.Row> byA = Comparator.comparingInt(row -> row.getInt("a"));
        List<Integer> ids = new ArrayList<>();
        if (!sort.isEmpty())
            expected.sort(sort.contains("\"b\"") ? Comparator.comparingInt((UntypedResultSet.Row row) -> row.getInt("b")).thenComparing(byA.reversed()) : sort.contains("-1") ? byA.reversed() : byA);
        expected.forEach(row -> ids.add(row.getInt("id")));
        if (sort.isEmpty())
            assertThat(ids).as(search).containsAll(found);
        else
            assertThat(found).as(search).isEqualTo(ids.subList(0, Math.min(20, ids.size())));
        assertThat(found).as(search).hasSize(Math.min(20, ids.size())).doesNotHaveDuplicates();
        // a place from values in two parts is only known from the row
        if (!sort.contains("\"b\""))
            assertThat(read).as("read for " + search).isLessThanOrEqualTo(found.size() + mostReads);
    }

    private Set<Descriptor> live()
    {
        Set<Descriptor> live = new HashSet<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            live.add(sstable.descriptor);
        return live;
    }

    private void compact(Collection<Descriptor> sstables)
    {
        FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(getCurrentColumnFamilyStore(), new ArrayList<>(sstables), CompactionManager.NO_GC));
    }

    /**
     * Each part is newer than the ones before, also after the newer ones were compacted without the first one.
     */
    @Test
    public void testUpdatesInTheirOrder() throws Throwable
    {
        Set<Descriptor> first = live();
        for (int id = 0; id < 500; id++)
            execute("UPDATE %s USING TIMESTAMP 20 SET a = ? WHERE id = ?", 5000 + id, id);
        flush();
        update(250, 750, 30, "title = 'blue w1'");
        flush();
        for (int id = 100; id < 200; id++)
            execute("UPDATE %s USING TIMESTAMP 40 SET a = ? WHERE id = ?", 9000 - id, id);
        beforeAndAfterFlush(() -> assertAnswers(0));
        Set<Descriptor> others = live();
        others.removeAll(first);
        compact(others);
        assertThat(live()).hasSize(2);
        assertAnswers(0);
        compact();
        assertAnswers(0);
    }

    /**
     * Only the rows of such a write are read, and not all of its SSTable.
     */
    @Test
    public void testOldWriteAmongNewOnes() throws Throwable
    {
        for (int id = 0; id < 500; id++)
            execute("UPDATE %s USING TIMESTAMP 20 SET a = ? WHERE id = ?", 5000 + id, id);
        // hidden by the first value, and one at the same time as it
        execute("UPDATE %s USING TIMESTAMP 5 SET a = 7000, b = 3 WHERE id = 900");
        execute("UPDATE %s USING TIMESTAMP 10 SET a = 7000, b = 3 WHERE id = 901");
        flush();
        update(0, 300, 30, "title = 'blue w1'");
        beforeAndAfterFlush(() -> assertAnswers(1));
    }

    @Test
    public void testSetsWithNewElements() throws Throwable
    {
        addFiltersOfTags();
        update(0, 300, 20, "tags = tags + {7}");
        flush();
        update(200, 400, 30, "b = 3");
        beforeAndAfterFlush(() -> assertAnswers(0));
    }

    /**
     * What is left of the set isn't known from the parts.
     */
    @Test
    public void testSetsWithRemovedElements() throws Throwable
    {
        addFiltersOfTags();
        update(0, 300, 20, "tags = tags + {7}");
        flush();
        update(0, 10, 30, "tags = tags - {7}");
        update(10, 15, 30, "tags = tags - {2}");
        beforeAndAfterFlush(() -> assertAnswers(15));
    }

    /**
     * A write of a whole collection replaces all that older parts have of it, so these rows needn't be read.
     */
    @Test
    public void testCollectionsWrittenAgain() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, tags set<int>, list list<text>, m map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 400; id++)
            execute("INSERT INTO %s (id, a, tags, list, m) VALUES (?, ?, {1, 9}, ['red', 'blue'], {'x': 1, 'y': 9}) USING TIMESTAMP 10", id, id);
        flush();
        update(0, 200, 20, "tags = {2, 9}, list = ['red', 'green'], m = {'x': 2}");
        for (int id = 200; id < 300; id++)
            execute("INSERT INTO %s (id, a, tags, list, m) VALUES (?, ?, {1, 3}, ['green'], {'y': 9}) USING TIMESTAMP 20", id, id);
        flush();
        update(0, 50, 30, "tags = tags + {4}, m['z'] = 5");
        update(50, 80, 30, "tags = {}, list = null, m = {}");
        beforeAndAfterFlush(() -> {
            long before = rowsRead();
            assertTotal("{\"tags\": 1}", row -> row.has("tags") && row.getSet("tags", Int32Type.instance).contains(1));
            assertTotal("{\"tags\": 9}", row -> row.has("tags") && row.getSet("tags", Int32Type.instance).contains(9));
            assertTotal("{\"tags\": 4}", row -> row.has("tags") && row.getSet("tags", Int32Type.instance).contains(4));
            assertTotal("{\"list\": \"blue\"}", row -> row.has("list") && row.getList("list", UTF8Type.instance).contains("blue"));
            assertTotal("{\"list\": \"green\"}", row -> row.has("list") && row.getList("list", UTF8Type.instance).contains("green"));
            assertTotal("{\"m.x\": {\"$lt\": 9}}", row -> row.has("m") && row.getMap("m", UTF8Type.instance, Int32Type.instance).getOrDefault("x", 9) < 9);
            assertTotal("{\"m.y\": 9}", row -> row.has("m") && row.getMap("m", UTF8Type.instance, Int32Type.instance).getOrDefault("y", 0) == 9);
            assertThat(rowsRead() - before).isZero();
        });
    }

    private void assertTotal(String filter, Predicate<UntypedResultSet.Row> matches)
    {
        long expected = 0;
        for (UntypedResultSet.Row row : execute("SELECT * FROM %s"))
            expected += matches.test(row) ? 1 : 0;
        assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}'), row(expected));
    }

    /**
     * As after a repair: two parts have the same values and times.
     */
    @Test
    public void testCopiesOfSSTables() throws Throwable
    {
        for (int id = 0; id < 500; id++)
            execute("UPDATE %s USING TIMESTAMP 20 SET a = ? WHERE id = ?", 5000 + id, id);
        flush();
        SharedRowsTest.importCopies(getCurrentColumnFamilyStore());
        assertThat(live()).hasSize(4);
        assertAnswers(0);
    }

    /**
     * One of several parts that are the same says it all, also if its values were written at several times.
     */
    @Test
    public void testSortOfCopies() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, s set<int>, x int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        String[] writes = { "INSERT INTO %s (id, a) VALUES (?, ?) USING TIMESTAMP 10", "UPDATE %s USING TIMESTAMP 20 SET b = ? WHERE id = ?", "UPDATE %s USING TIMESTAMP 30 SET s = s + {1} WHERE id = ?" };
        for (int time = 0; time < 2; time++)
        {
            for (int id = 0; id < 2000; id++)
            {
                execute(writes[0], id, id);
                execute(writes[1], id % 4, id);
                execute(writes[2], id);
            }
            execute("DELETE FROM %s USING TIMESTAMP 40 WHERE id = 3");
            if (time == 0)
            {
                flush();
                SharedRowsTest.importCopies(getCurrentColumnFamilyStore());
            }
        }
        beforeAndAfterFlush(() -> {
            long before = rowsRead();
            String search = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 3";
            assertRows(executeLocalSearch(search, "{\"sort\": {\"b\": 1, \"a\": 1}}"), row(0), row(4), row(8));
            assertRows(executeLocalSearch(search, "{\"sort\": {\"b\": -1, \"a\": 1}}"), row(7), row(11), row(15));
            assertRows(executeLocalSearch(search, "{\"filter\": {\"s\": 1}, \"sort\": {\"b\": -1, \"a\": -1}}"), row(1999), row(1995), row(1991));
            assertThat(rowsRead() - before).isLessThanOrEqualTo(30);
            before = rowsRead();
            for (String filter : new String[]{ "{\"b\": 3}", "{\"b\": 3, \"s\": 1}", "{\"b\": 3, \"x\": {\"$exists\": false}}", "{\"b\": {\"$nin\": [0, 1, 2]}}" })
                assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}'), row(499L));
            assertThat(rowsRead()).isEqualTo(before);
        });
    }

    @Test
    public void testDeletedAndWrittenAgain() throws Throwable
    {
        filters.replaceAll((filter, matches) -> row -> Objects.nonNull(row.getBytes("title")) && row.has("b") && row.has("a") && matches.test(row));
        filters.remove("{\"b\": {\"$exists\": false}}");
        filters.remove("{\"b\": {\"$ne\": 3}}");
        update(0, 400, 20, "b = 3");
        flush();
        for (int id = 100; id < 200; id++)
            execute("DELETE FROM %s USING TIMESTAMP 30 WHERE id = ?", id);
        beforeAndAfterFlush(() -> assertAnswers(0));
        for (int id = 100; id < 110; id++)
            execute("INSERT INTO %s (id, a, b, title, body) VALUES (?, 6000, 3, 'red w1', 'w2') USING TIMESTAMP 40", id);
        beforeAndAfterFlush(() -> assertAnswers(10));
    }

    /**
     * The lists of shared rows are read from the saved caches, and nothing may be kept in memory.
     */
    @Test
    public void testAfterRestartWithoutMemory() throws Throwable
    {
        for (int id = 0; id < 500; id++)
            execute("UPDATE %s USING TIMESTAMP 20 SET a = ? WHERE id = ?", 5000 + id, id);
        flush();
        update(250, 750, 30, "title = 'blue w1'");
        flush();
        assertAnswers(0);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        ReplacedJsonDocumentsTest.openAgain(table, index);
        assertAnswers(0);
        UpdatedRowsCache.maxBytes = 0;
        ReplacedJsonDocumentsTest.openAgain(table, index);
        assertAnswers(0);
    }

    /**
     * The total of a search without a filter takes the same few steps however many rows were updated, and is right after each change.
     */
    @Test
    public void testNumberOfAllRows() throws Throwable
    {
        update(0, 900, 20, "b = 3");
        flush();
        String count = "SELECT count(*) FROM %s WHERE expr(" + index + ", '{}')";
        assertRows(execute(count), row((long) ROWS));
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 8000))
        {
            assertRows(execute(count), row((long) ROWS));
        }
        assertRows(execute("SELECT count(*) FROM %s WHERE id = 1 AND expr(" + index + ", '{}')"), row(1L));
        execute("DELETE FROM %s USING TIMESTAMP 30 WHERE id = 1");
        execute("DELETE FROM %s USING TIMESTAMP 30 WHERE id = 950");
        execute("INSERT INTO %s (id, a) VALUES (5000, 1)");
        execute("UPDATE %s SET b = 4 WHERE id = 2");
        beforeAndAfterFlush(() -> {
            for (int i = 0; i < 2; i++)
                assertRows(execute(count), row(ROWS - 1L));
        });
        compact();
        assertRows(execute(count), row(ROWS - 1L));
    }

    /**
     * As a replica counts them for a coordinator that asks it for some ranges. Each half of the tokens has SSTables of its own.
     */
    @Test
    public void testNumberOfAllRowsInRanges() throws Throwable
    {
        List<Integer> ids = new ArrayList<>();
        for (int id = 0; id < 100; id++)
            ids.add(id);
        ids.sort(Comparator.comparingLong(this::tokenOf));
        int[][] orders = { { 0, 30, 0, 100, 30, 100 }, { 0, 100, 0, 30, 30, 100 }, { 30, 100, 0, 30, 0, 100 }, { 0, 50, 0, 100, 0, 30 } };
        for (int[] ranges : orders)
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            for (List<Integer> ofHalf : List.of(ids.subList(0, 30), ids.subList(30, 100)))
            {
                for (int id : ofHalf)
                    execute("INSERT INTO %s (id, a) VALUES (?, 1)", id);
                flush();
                for (int id : ofHalf)
                    execute("UPDATE %s SET b = 2 WHERE id = ?", id);
                flush();
            }
            for (int time = 0; time < 2; time++)
            {
                for (int i = 0; i < ranges.length; i += 2)
                    assertThat(countOfRange(ids, ranges[i], ranges[i + 1])).as("%s to %s of %s", ranges[i], ranges[i + 1], Arrays.toString(ranges)).isEqualTo(ranges[i + 1] - ranges[i]);
                assertRows(execute("SELECT count(*) FROM %s WHERE expr(" + index + ", '{}')"), row(100L));
            }
        }
        // what is kept for ranges is in the limit of the node
        long before = UpdatedRowsCache.bytes();
        assertThat(before).isPositive();
        UpdatedRowsCache.instance().setCapacity(0);
        assertThat(UpdatedRowsCache.bytes()).isZero();
        assertThat(countOfRange(ids, 0, 30)).isEqualTo(30);
        assertThat(countOfRange(ids, 0, 100)).isEqualTo(100);
        assertThat(UpdatedRowsCache.bytes()).isZero();
    }

    private long countOfRange(List<Integer> ids, int from, int to) throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Token first = table.getPartitioner().getMinimumToken();
        PartitionPosition start = from == 0 ? first.minKeyBound() : table.decorateKey(Int32Type.instance.decompose(ids.get(from - 1))).getToken().maxKeyBound();
        PartitionPosition end = to == ids.size() ? first.minKeyBound() : table.decorateKey(Int32Type.instance.decompose(ids.get(to - 1))).getToken().maxKeyBound();
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand("SELECT count(*) FROM %s WHERE expr(" + index + ", '{}')");
        return ((JsonIndex) table.indexManager.getIndexByName(index)).countRanges(command, List.of(new Range<>(start, end)), PageLimit.ofSteps(command)).getAsLong();
    }

    /**
     * Other SSTables have only other columns of most rows, so they don't make the search longer.
     */
    @Test
    public void testRankedBesideUpdatesOfOtherColumns() throws Throwable
    {
        String search = "{\"sort\": {\"$search\": {\"query\": \"red w6\", \"path\": [\"title\", \"body\"], \"matchCriteria\": \"any\"}}}";
        long before = leastSteps(search);
        for (int time = 0; time < 3; time++)
        {
            update(0, ROWS, 20 + time, "a = " + time);
            flush();
        }
        assertThat(leastSteps(search)).isLessThan(before * 3 / 2);
        // and one that has a title, too
        update(5, 10, 30, "title = 'blue'");
        flush();
        assertThat(leastSteps(search)).isLessThan(before * 2);
    }

    /**
     * @return about the least limit with which the search isn't refused
     */
    private long leastSteps(String search)
    {
        for (long steps = 1000; ; steps += steps / 16)
        {
            try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, steps))
            {
                executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10", search);
                return steps;
            }
            catch (ExpensiveSearch e)
            {
                assertThat(steps).isLessThan(1L << 32);
            }
        }
    }

    /**
     * However much room there is, no search makes again what one before it has made or found no room for.
     */
    @Test
    public void testNothingMadeAgain() throws Throwable
    {
        for (int id = 0; id < 900; id++)
            execute("UPDATE %s USING TIMESTAMP 20 SET a = ? WHERE id = ?", 5000 + id, id);
        flush();
        update(50, 950, 30, "b = 3");
        flush();
        update(100, 1000, 40, "a = 6000");
        flush();
        String count = "SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": {\"$gte\": 5000}, \"b\": {\"$lt\": 9}}}')";
        long expected = executeLocalSearch(count).one().getLong("count");
        for (long bytes : new long[]{ 0, 300, 1000, 2000, 4000, 8000, 1 << 20 })
        {
            UpdatedRowsCache.instance().setCapacity(0);
            assertThat(UpdatedRowsCache.bytes()).isZero();
            UpdatedRowsCache.instance().setCapacity(bytes);
            long refused = JsonSearchMetrics.refusedUpdatedRows.getCount();
            for (int i = 0; i < 2; i++)
                assertThat(executeLocalSearch(count).one().getLong("count")).as("%s bytes", bytes).isEqualTo(expected);
            long made = UpdatedRowsCache.metrics().misses();
            long found = UpdatedRowsCache.metrics().hits();
            assertThat(UpdatedRowsCache.bytes()).isLessThanOrEqualTo(bytes);
            if (bytes == 0)
                assertThat(JsonSearchMetrics.refusedUpdatedRows.getCount()).isGreaterThan(refused);
            refused = JsonSearchMetrics.refusedUpdatedRows.getCount();
            assertThat(executeLocalSearch(count).one().getLong("count")).as("%s bytes", bytes).isEqualTo(expected);
            assertThat(UpdatedRowsCache.metrics().misses()).as("made with %s bytes", bytes).isEqualTo(made);
            assertThat(JsonSearchMetrics.refusedUpdatedRows.getCount()).as("refused with %s bytes", bytes).isEqualTo(refused);
            if (bytes == 1 << 20)
                assertThat(UpdatedRowsCache.metrics().hits()).isGreaterThan(found);
        }
    }

    /**
     * Half of the rows have another part, in an SSTable or in memory. A page goes through a few of them, so it needs the same steps however many there are.
     */
    @Test
    public void testPagesPayForTheirRowsOnly() throws Throwable
    {
        for (int rows : new int[]{ 2000, 40_000 })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, m map<text, int>)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            for (int id = 0; id < rows; id++)
                execute("INSERT INTO %s (id, a, b, c) VALUES (?, ?, ?, ?)", id, id, id % 10, id % 3 == 0 ? null : id);
            execute("UPDATE %s SET m = {'x': 1} WHERE id = 1");
            flush();
            for (int id = 0; id < rows; id += 2)
                execute("UPDATE %s SET a = ?, c = ? WHERE id = ?", id, id % 3 == 0 ? null : id, id);
            String as = rows + " rows";
            List<String> refused = new ArrayList<>();
            beforeAndAfterFlush(() -> {
                // compares the sources with each other
                executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1", "{\"sort\": {\"a\": 1}}");
                for (String search : new String[]{ "{\"sort\": {\"a\": 1}}", "{\"sort\": {\"a\": -1}}", "{\"filter\": {\"b\": 3}}", "{\"filter\": {\"b\": 3}, \"sort\": {\"a\": 1}}",
                                                   "{\"filter\": {\"b\": {\"$ne\": 3}}, \"sort\": {\"a\": -1}}", "{\"filter\": {\"b\": {\"$ne\": 3}}, \"sort\": {\"a\": 1}}", "{\"sort\": {\"c\": {\"order\": \"asc\", \"missing\": \"_first\"}}}",
                                                   "{\"sort\": {\"c\": {\"order\": \"desc\", \"missing\": \"_last\"}}}" })
                {
                    // more than a walk through all rows of the memtable if none of them matches
                    try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 600_000))
                    {
                        assertThat(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10", search).size()).as(as + ", " + search).isEqualTo(10);
                    }
                    catch (ExpensiveSearch e)
                    {
                        refused.add(as + ", " + search + ": " + e.getMessage());
                    }
                }
                assertThat(refused).isEmpty();
            });
        }
    }

    /**
     * Other entries of the map are written later.
     */
    @Test
    public void testSortByAnEntryOfAMap() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, m map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 1000; id++)
            execute("UPDATE %s SET a = 1, m['x'] = ?, m['y'] = 0 WHERE id = ?", id, id);
        flush();
        for (int id = 0; id < 500; id++)
            execute("UPDATE %s SET m['y'] = 1 WHERE id = ?", id);
        execute("UPDATE %s SET m['x'] = 2000 WHERE id = 3");
        execute("DELETE m['x'] FROM %s WHERE id = 5");
        beforeAndAfterFlush(() -> {
            long before = rowsRead();
            assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 5", "{\"sort\": {\"m.x\": 1}}"), row(5), row(0), row(1), row(2), row(4));
            assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 2", "{\"sort\": {\"m.x\": -1}}"), row(3), row(999));
            assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 2", "{\"sort\": {\"m.x\": {\"order\": \"asc\", \"missing\": \"_last\"}}}"), row(0), row(1));
            assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": {\"m.x\": {\"$gte\": 100}}}"), row(901L));
            // the one with the deletion can have the value of the other part
            assertThat(rowsRead() - before).isLessThanOrEqualTo(20);
        });
    }

    /**
     * What a count keeps for the next ones is about the columns that it knew.
     */
    @Test
    public void testColumnAddedDuringACount() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 100; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, ?)", id, id);
        flush();
        Injections.Barrier barrier = Injections.newBarrier("hold_count", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(JsonCount.class).onMethod("run").atInvoke("view"))
                                               .build();
        Injections.inject(barrier);
        String count = "SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": {\"$exists\": false}}}')";
        try
        {
            String search = formatQuery(count);
            CompletableFuture<UntypedResultSet> counted = CompletableFuture.supplyAsync(() -> executeFormattedQuery(search));
            Util.spinAssertEquals(1L, barrier::getCount, 15);
            execute("ALTER TABLE %s ADD x int");
            execute("UPDATE %s SET x = 1 WHERE id = 1007");
            flush();
            execute("DELETE x FROM %s WHERE id = 1007");
            flush();
            barrier.countDown();
            counted.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            Injections.deleteAll();
        }
        assertRows(execute("SELECT id FROM %s WHERE id = 1007"));
        assertRows(execute(count), row(0L));
    }

    /**
     * The count has its SSTables already, but not yet what they share with others.
     */
    @Test
    public void testSSTablesAddedDuringACount() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 100; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, 1)", id);
        flush();
        for (int id = 90; id < 100; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, 2)", id);
        flush();
        Injections.Barrier barrier = Injections.newBarrier("hold_view", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class).onMethod("view").atInvoke("takeSnapshot"))
                                               .build();
        Injections.inject(barrier);
        try
        {
            String count = formatQuery("SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": {\"$ne\": 2}}}')");
            CompletableFuture<UntypedResultSet> counted = CompletableFuture.supplyAsync(() -> executeFormattedQuery(count));
            Util.spinAssertEquals(1L, barrier::getCount, 15);
            SharedRowsTest.importCopies(getCurrentColumnFamilyStore());
            barrier.countDown();
            assertRows(counted.get(1, TimeUnit.MINUTES), row(90L));
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    /**
     * The searches have their SSTables already, but not yet those of the index.
     */
    @Test
    public void testSSTablesAddedBeforeTheSnapshot() throws Throwable
    {
        checkWhileSSTablesAreAdded(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class).onMethod("view").atInvoke("takeSnapshot"));
    }

    /**
     * They have both, but not yet the lists of shared rows.
     */
    @Test
    public void testSSTablesAddedBeforeTheLists() throws Throwable
    {
        checkWhileSSTablesAreAdded(InvokePointBuilder.newInvokePoint().onClass(JsonIndexView.class).onMethod("findSharedRows").atEntry());
    }

    /**
     * After many rows in several parts a page finds out which others can match, and some rows are only shared with the SSTables that the searches don't have.
     */
    private void checkWhileSSTablesAreAdded(InvokePointBuilder moment) throws Throwable
    {
        createRowsOfWhichFewAreInOnePart();
        Injections.Barrier barrier = Injections.newBarrier("hold_searches", 4, false).add(moment).build();
        Injections.inject(barrier);
        try
        {
            List<String> searches = searchesOfRowsInOnePart();
            List<CompletableFuture<UntypedResultSet>> found = new ArrayList<>();
            for (String search : searches)
                found.add(CompletableFuture.supplyAsync(() -> executeFormattedQuery(search)));
            Util.spinAssertEquals(1L, barrier::getCount, 15);
            SharedRowsTest.importCopies(getCurrentColumnFamilyStore());
            barrier.countDown();
            List<UntypedResultSet> results = new ArrayList<>();
            for (CompletableFuture<UntypedResultSet> one : found)
                results.add(one.get(1, TimeUnit.MINUTES));
            assertHaveRowsInOnePart(results);
        }
        finally
        {
            Injections.deleteAll();
        }
        assertHaveRowsInOnePart(executeAll(searchesOfRowsInOnePart()));
    }

    /**
     * The index has compared the new SSTables with the others before they are in the table.
     */
    @Test
    public void testSearchesDuringAnImport() throws Throwable
    {
        createRowsOfWhichFewAreInOnePart();
        Injections.Hold hold = Injections.newHold("hold_import")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(SSTableSegments.class).onMethod("prepareAdded").atExit())
                                         .build();
        Injections.inject(hold);
        try
        {
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            CompletableFuture<Void> imported = CompletableFuture.runAsync(() -> SharedRowsTest.importCopies(table));
            hold.awaitHeld();
            assertHaveRowsInOnePart(executeAll(searchesOfRowsInOnePart()));
            hold.release();
            imported.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            Injections.Hold.releaseAll();
            Injections.deleteAll();
        }
        assertHaveRowsInOnePart(executeAll(searchesOfRowsInOnePart()));
    }

    /**
     * The new SSTable has rows that are written again after a search has its SSTables, of which only one has these rows.
     */
    @Test
    public void testRowsWrittenAgainAndFlushedDuringASearch() throws Throwable
    {
        createRowsOfWhichFewAreInOnePart();
        List<String> searches = new ArrayList<>(searchesOfRowsInOnePart());
        searches.add(searches.get(2).replace("{\"a\": 1}", "{\"b\": 1, \"a\": 1}"));
        List<UntypedResultSet> results = new ArrayList<>();
        for (int i = 0; i < searches.size(); i++)
        {
            int first = ROWS_IN_TWO_PARTS + 100 * i;
            results.add(findBesideFlush(searches.get(i), () -> {
                for (int id = first; id < first + 100; id++)
                    execute("INSERT INTO %s (id, a, b) VALUES (?, ?, 3)", id, place(id, ALL_ROWS));
            }));
        }
        assertHaveRowsInOnePart(results);
    }

    /**
     * A row whose value of the order has expired is in the index at the place of that value, and is read for the right one.
     */
    @Test
    public void testExpiredValueBesideRowsWrittenAgain() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 100; id++)
        {
            execute("INSERT INTO %s (id, a) VALUES (?, 1)", id);
            execute("UPDATE %s" + (id % 2 == 0 ? " USING TTL 1" : "") + " SET b = ? WHERE id = ?", id, id);
        }
        flush();
        for (int id = 90; id < 100; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, 1)", id);
        flush();
        compactTheSmaller();
        TimeUnit.SECONDS.sleep(2);
        List<Integer> expected = new ArrayList<>();
        for (int id = 1; id < 100; id += 2)
            expected.add(id);
        UntypedResultSet found = findBesideFlush(formatQuery("SELECT id FROM %s WHERE expr(" + index + ", '{\"sort\": {\"b\": 1}}')"), () -> {
            for (int id = 0; id < 20; id++)
                execute("INSERT INTO %s (id, a) VALUES (?, 1)", id);
        });
        List<Integer> ids = ids(found);
        // those without a value come first
        assertThat(ids).hasSize(100).doesNotHaveDuplicates();
        assertThat(ids.subList(50, 100)).isEqualTo(expected);
    }

    private interface Writes
    {
        void run() throws Throwable;
    }

    /**
     * Makes the writes and flushes them when the search has its SSTables and the rows of the memtable, but not yet the lists of shared rows.
     */
    private UntypedResultSet findBesideFlush(String search, Writes writes) throws Throwable
    {
        // the index compares the rows of the memtable in the background by the same way, so all that come there are held
        Injections.Barrier barrier = Injections.newBarrier("hold_lists", 1000, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexView.class).onMethod("findSharedRows").atEntry())
                                               .build();
        Injections.inject(barrier);
        try
        {
            CompletableFuture<UntypedResultSet> found = CompletableFuture.supplyAsync(() -> executeFormattedQuery(search));
            Util.spinAssertEquals(true, WholeRowsTest::isSearchHeld, 15);
            writes.run();
            flush();
            JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
            group.compareInBackground();
            Util.spinAssertEquals(true, () -> group.segments.sharedRows.areCompared(new ArrayList<>(group.segments.open())), 15);
            assertThat(isSearchHeld()).isTrue();
            while (barrier.getCount() > 0)
                barrier.countDown();
            return found.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    /**
     * A row counts once for each of its elements that a filter names, until another search has kept the rows of that filter. So few are left then that the range is left to the
     * documents, and the next request of a search by a long text also gets rows before the text, which don't match.
     */
    @Test
    public void testLongTextsWithFilterKeptByAnotherSearch() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, k set<int>, s set<int>, n text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 4000; id++)
            execute("INSERT INTO %s (id, k, s, n) VALUES (?, ?, ?, ?)", id, set(7), set(1), "aa" + id % 10);
        for (int id = 4000; id < 4010; id++)
            execute("INSERT INTO %s (id, k, s, n) VALUES (?, ?, ?, 'ab')", id, set(1, 2, 3), set(1));
        List<Integer> expected = new ArrayList<>();
        for (int id = 4010; id < 4050; id++)
        {
            execute("INSERT INTO %s (id, k, s, n) VALUES (?, ?, ?, ?)", id, set(1, 2, 3), set(9), "p".repeat(140) + id);
            expected.add(id);
        }
        flush();
        String search = formatQuery("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1000");
        String expression = "{\"filter\": {\"k\": {\"$in\": [1, 2, 3]}, \"s\": {\"$elemMatch\": {\"$gt\": 5}}}, \"sort\": {\"n\": 1}}";
        Injections.Hold hold = Injections.newHold("hold_strings")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(JsonSortedEntries.class).onMethod("searchStrings").atEntry())
                                         .build();
        Injections.inject(hold);
        try
        {
            CompletableFuture<UntypedResultSet> found = CompletableFuture.supplyAsync(() -> executeLocalSearch(search, expression));
            hold.awaitHeld();
            for (int i = 0; i < 2; i++)
                assertThat(ids(executeLocalSearch(search, expression))).isEqualTo(expected);
            hold.release();
            assertThat(ids(found.get(1, TimeUnit.MINUTES))).isEqualTo(expected);
        }
        finally
        {
            Injections.Hold.releaseAll();
            Injections.deleteAll();
        }
    }

    private static boolean isSearchHeld()
    {
        for (StackTraceElement[] calls : Thread.getAllStackTraces().values())
        {
            Set<String> methods = new HashSet<>();
            for (StackTraceElement call : calls)
                methods.add(call.getMethodName());
            if (methods.contains("findSharedRows") && !methods.contains("compareMemtablesNow"))
                return true;
        }
        return false;
    }

    /**
     * Of the rows in several parts some have them in two SSTables, some in an SSTable and a memtable, and some in all three.
     */
    @Test
    public void testManyRowsSharedWithAMemtable() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < ALL_ROWS; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?)", id, place(id, ALL_ROWS), id >= ROWS_IN_TWO_PARTS ? 3 : 5);
        flush();
        for (int id = 0; id < ROWS_IN_TWO_PARTS; id += 2)
            execute("UPDATE %s SET b = ? WHERE id = ?", id % 3 == 0 ? 6 : id % 5 == 0 ? 3 : 4, id);
        flush();
        for (int id = 0; id < ROWS_IN_TWO_PARTS; id++)
        {
            if (id % 2 != 0 || id % 3 == 0)
                execute("UPDATE %s SET b = ? WHERE id = ?", id % 5 == 0 ? 3 : 4, id);
        }
        assertHaveRowsInOnePart(executeAll(searchesOfRowsInOnePart()));
    }

    /**
     * The newer part has nothing in the columns of the searches but the deletion of the row.
     */
    @Test
    public void testElementAddedAfterDeletionOfTheRow() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, tags set<text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 3; id++)
            execute("INSERT INTO %s (id, a, tags) VALUES (?, 3, {'x'}) USING TIMESTAMP 10", id);
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 1");
        execute("UPDATE %s USING TIMESTAMP 21 SET tags = tags + {'y'} WHERE id = 1");
        flush();
        String where = " FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": 3}";
        assertRows(execute("SELECT count(*)" + where + "}')"), row(2L));
        assertThat(ids(execute("SELECT id" + where + "}')"))).containsExactlyInAnyOrder(0, 2);
        assertThat(ids(execute("SELECT id" + where + ", \"sort\": {\"a\": 1}}')"))).containsExactlyInAnyOrder(0, 2);
        assertRows(execute("SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": {\"$exists\": false}}}')"), row(1L));
    }

    /**
     * The walk of a sort can have too little memory for its marks, and the search then goes on in another way. A column that few rows have is searched by its rows.
     */
    @Test
    public void testSortsWithLittleMemory() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        int rows = 4 * ROWS;
        for (int id = 0; id < rows; id++)
            execute("INSERT INTO %s (id, a, b, c) VALUES (?, ?, ?, ?) USING TIMESTAMP 10", id, id, id % 10, id % 5 < 2 ? id * 7919 % rows : null);
        flush();
        for (int id = 0; id < rows; id += 2)
            execute("UPDATE %s USING TIMESTAMP 20 SET b = ? WHERE id = ?", id % 7, id);
        for (int id = 0; id < rows; id += 30)
            execute("UPDATE %s USING TIMESTAMP 20 SET c = ? WHERE id = ?", id % 3000, id);
        flush();
        String search = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 500";
        int found = 0;
        int refused = 0;
        for (String filter : new String[]{ "\"c\": {\"$lt\": 3500}", "\"c\": {\"$lt\": 3500}, \"b\": {\"$lt\": 6}" })
        {
            for (String sort : new String[]{ "\"a\": 1", "\"a\": -1", "\"b\": 1, \"a\": -1" })
            {
                String expression = "{\"filter\": {" + filter + "}, \"sort\": {" + sort + "}}";
                List<Integer> expected = ids(executeLocalSearch(search, expression));
                for (long bytes = 100; bytes < 60_000; bytes += Math.max(20, bytes / 16))
                {
                    try (WithProperties properties = JsonIndexFilterMemoryTest.withMemory(bytes))
                    {
                        assertThat(ids(executeLocalSearch(search, expression))).as("%s, %s", expression, bytes).isEqualTo(expected);
                        found++;
                    }
                    catch (ExpensiveSearch e)
                    {
                        refused++;
                    }
                }
            }
        }
        assertThat(found).isPositive();
        assertThat(refused).isPositive();
    }

    /**
     * Only the whole row tells its score, and only rows with all words need one.
     */
    @Test
    public void testRankedByWordsInSeveralParts() throws Throwable
    {
        update(0, 700, 20, "title = 'blue w1'");
        beforeAndAfterFlush(() -> {
            String search = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1000";
            long before = rowsRead();
            List<Integer> ids = ids(executeLocalSearch(search, "{\"sort\": {\"$search\": {\"query\": \"blue w6\", \"path\": [\"title\", \"body\"], \"matchCriteria\": \"all\"}}}"));
            assertThat(ids).hasSize(100).allMatch(id -> id < 700 && id % 7 == 6);
            // for the score and for the page
            assertThat(rowsRead() - before).isLessThanOrEqualTo(2 * 100 + 10);
            assertThat(ids(executeLocalSearch(search, "{\"sort\": {\"$search\": {\"query\": \"blue nowhere\", \"path\": [\"title\", \"body\"], \"matchCriteria\": \"all\"}}}"))).isEmpty();
        });
    }

    /**
     * The words that a search needs can be in elements, entries or columns that several parts have.
     */
    @Test
    public void testNeededWordsInSeveralParts() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, title text, tags set<text>, list list<text>, m map<text, text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, tags, list, m.*'}");
        for (int id = 1; id < 4; id++)
            execute("INSERT INTO %s (id, title, tags, list, m) VALUES (?, 'red', {'red'}, ['red'], {'a': 'red'})", id);
        execute("INSERT INTO %s (id, title) VALUES (4, 'red blue')");
        flush();
        execute("UPDATE %s SET tags = tags + {'blue'}, list = list + ['blue'], m['b'] = 'blue' WHERE id = 1");
        execute("UPDATE %s SET tags = {'blue'}, list = ['blue'], m = {'b': 'blue'} WHERE id = 2");
        execute("UPDATE %s SET title = 'blue' WHERE id = 3");
        execute("UPDATE %s SET title = 'red' WHERE id = 4");
        CheckedFunction check = () -> {
            assertHaveBothWords("\"tags\"", 1);
            assertHaveBothWords("\"list\"", 1);
            assertHaveBothWords("\"m.a\", \"m.b\"", 1);
            assertHaveBothWords("\"title\"");
            assertHaveBothWords("\"title\", \"tags\"", 1, 2, 3);
            assertHaveBothWords("\"title\", \"list\"", 1, 2, 3);
        };
        beforeAndAfterFlush(check);
        compact();
        check.apply();
    }

    private void assertHaveBothWords(String paths, Integer... expected)
    {
        String search = "{\"sort\": {\"$search\": {\"query\": \"red blue\", \"path\": [" + paths + "], \"matchCriteria\": \"all\"}}}";
        assertThat(ids(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 100", search))).as(paths).containsExactlyInAnyOrder(expected);
    }

    /**
     * So that nobody has asked for the lists of the new SSTable yet.
     */
    private void compactTheSmaller()
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader smaller = Collections.min(table.getLiveSSTables(), Comparator.comparingLong(SSTableReader::getTotalRows));
        FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(table, new ArrayList<>(List.of(smaller.descriptor)), CompactionManager.NO_GC));
    }

    private void createRowsOfWhichFewAreInOnePart() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < ALL_ROWS; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?)", id, place(id, ALL_ROWS), id >= ROWS_IN_TWO_PARTS || id % 5 == 0 ? 3 : 4);
        flush();
        for (int id = 0; id < ROWS_IN_TWO_PARTS; id++)
            execute("UPDATE %s SET b = ? WHERE id = ?", id % 5 == 0 ? 3 : 4, id);
        flush();
        compactTheSmaller();
    }

    private List<String> searchesOfRowsInOnePart()
    {
        String where = " FROM %s WHERE expr(" + index + ", '{\"filter\": {\"b\": ";
        return List.of(formatQuery("SELECT count(*)" + where + "{\"$ne\": 4}}}')"), formatQuery("SELECT id" + where + "3}}')"), formatQuery("SELECT id" + where + "3}, \"sort\": {\"a\": 1}}')"));
    }

    private List<UntypedResultSet> executeAll(List<String> searches)
    {
        List<UntypedResultSet> results = new ArrayList<>();
        for (String search : searches)
            results.add(executeFormattedQuery(search));
        return results;
    }

    private static void assertHaveRowsInOnePart(List<UntypedResultSet> results)
    {
        List<Integer> expected = new ArrayList<>();
        for (int id = 0; id < ALL_ROWS; id++)
        {
            if (id >= ROWS_IN_TWO_PARTS || id % 5 == 0)
                expected.add(id);
        }
        assertThat(results.get(0).one().getLong("count")).isEqualTo(expected.size());
        assertThat(ids(results.get(1))).as("in no order").hasSameSizeAs(expected).containsExactlyInAnyOrderElementsOf(expected);
        expected.sort(Comparator.comparing(id -> place(id, ALL_ROWS)));
        for (UntypedResultSet sorted : results.subList(2, results.size()))
            assertThat(ids(sorted)).as("sorted").hasSameSizeAs(expected).isEqualTo(expected);
    }

    private static int place(int id, int rows)
    {
        return (int) (id * 7919L % rows);
    }

    private static List<Integer> ids(Iterable<UntypedResultSet.Row> rows)
    {
        List<Integer> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            ids.add(row.getInt("id"));
        return ids;
    }

    /**
     * Only those have to be read for their place whose values come from two parts, which none of the rows with the first value are, and not all others with it.
     */
    @Test
    public void testSortByTwoColumnsReadsOnlyUpdatedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, n text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 4000; id++)
            execute("INSERT INTO %s (id, a, b, n) VALUES (?, ?, ?, ?)", id, id, id % 4, "name" + id % 4);
        flush();
        for (int id = 0; id < 4000; id++)
        {
            if (id % 4 != 0)
                execute("UPDATE %s SET a = ? WHERE id = ?", 4000 + id, id);
        }
        beforeAndAfterFlush(() -> {
            for (String first : new String[]{ "b", "n" })
            {
                String search = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 5";
                long before = rowsRead();
                assertRows(executeLocalSearch(search, "{\"sort\": {\"" + first + "\": 1, \"a\": 1}}"), row(0), row(4), row(8), row(12), row(16));
                assertRows(executeLocalSearch(search, "{\"sort\": {\"" + first + "\": 1, \"a\": -1}}"), row(3996), row(3992), row(3988), row(3984), row(3980));
                assertThat(rowsRead() - before).isLessThanOrEqualTo(60);
                // all with this value have to be read
                assertRows(executeLocalSearch(search, "{\"sort\": {\"" + first + "\": -1, \"a\": 1}}"), row(3), row(7), row(11), row(15), row(19));
            }
        });
    }

    /**
     * The value of a newer part has expired with all of it, but still hides the one of the older part. So many other rows are gone that the search begins again without these.
     */
    @Test
    public void testSortOfRowWithExpiredPartBesideManyGoneRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        List<Object[]> ascending = new ArrayList<>();
        ascending.add(row(50));
        for (int id = 0; id < 100; id++)
        {
            execute("UPDATE %s SET a = ? WHERE id = ?", id, id);
            if (id != 50)
                ascending.add(row(id));
        }
        execute("INSERT INTO %s (id, a) VALUES (50, 5)");
        flush();
        execute("UPDATE %s USING TTL 1 SET a = 7 WHERE id = 50");
        for (int id = 1000; id < 2000; id++)
            execute("UPDATE %s USING TTL 1 SET a = ? WHERE id = ?", id % 60, id);
        Thread.sleep(2500);
        List<Object[]> descending = new ArrayList<>(ascending);
        Collections.reverse(descending);
        beforeAndAfterFlush(() -> {
            assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 200", "{\"sort\": {\"a\": 1}}"), ascending.toArray(new Object[0][]));
            assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 200", "{\"sort\": {\"a\": -1}}"), descending.toArray(new Object[0][]));
        });
    }

    /**
     * The deletion can have left some values of the first part and not others.
     */
    @Test
    public void testSameDeletionInTwoParts() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("UPDATE %s USING TIMESTAMP 10 SET a = 1 WHERE id = 1");
        execute("UPDATE %s USING TIMESTAMP 30 SET b = 1 WHERE id = 1");
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 1");
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 1");
        beforeAndAfterFlush(() -> {
            for (String filter : new String[]{ "{\"a\": {\"$exists\": false}}", "{\"a\": {\"$ne\": 1}}", "{\"b\": 1}" })
            {
                assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}'), row(1L));
                assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}'), row(1));
            }
            assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": {\"a\": 1}}"), row(0L));
        });
    }
}
