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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

import org.junit.After;
import org.junit.BeforeClass;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every history of a row that has one of some writes in each of three or four steps, with flushes and compactions between them. All rows of a table are read without the
 * index, and each filter and each count of the index, for the whole table and for parts of the ring, has to agree with them: with a memtable beside the SSTables, with
 * SSTables only, and after a compaction.
 */
public abstract class RowHistoriesTester extends JsonIndexTester
{
    private static final String LONG_KEY = "k".repeat(1050);
    private static final int ROWS_OF_A_TABLE = 2000;
    private static final int MAX_FAILURES = 40;

    /**
     * A write to a row. Its time is that of its step, later for a later step, or an older one that is named.
     */
    protected enum Write
    {
        NONE,
        A3("UPDATE %s USING TIMESTAMP ? SET a = 3 WHERE id = ?"),
        A4("UPDATE %s USING TIMESTAMP ? SET a = 4 WHERE id = ?"),
        B1("UPDATE %s USING TIMESTAMP ? SET b = 1 WHERE id = ?"),
        A3_B1("UPDATE %s USING TIMESTAMP ? SET a = 3, b = 1 WHERE id = ?"),
        NO_A("UPDATE %s USING TIMESTAMP ? SET a = null WHERE id = ?"),
        NO_B("UPDATE %s USING TIMESTAMP ? SET b = null WHERE id = ?"),
        /** A value that the index has none for. */
        EMPTY_A("UPDATE %s USING TIMESTAMP ? SET a = blobAsInt(0x) WHERE id = ?"),
        NO_ROW("DELETE FROM %s USING TIMESTAMP ? WHERE id = ?"),
        ROW_A3("INSERT INTO %s (id, a) VALUES (?, 3) USING TIMESTAMP ?"),
        ROW("INSERT INTO %s (id) VALUES (?) USING TIMESTAMP ?"),
        X1("UPDATE %s USING TIMESTAMP ? SET m['x'] = 1 WHERE id = ?"),
        NO_X("DELETE m['x'] FROM %s USING TIMESTAMP ? WHERE id = ?"),
        Y2("UPDATE %s USING TIMESTAMP ? SET m = {'y': 2} WHERE id = ?"),
        NO_M("UPDATE %s USING TIMESTAMP ? SET m = null WHERE id = ?"),
        P("UPDATE %s USING TIMESTAMP ? SET s = s + {'p'} WHERE id = ?"),
        Q("UPDATE %s USING TIMESTAMP ? SET s = s + {'q'} WHERE id = ?"),
        NO_P("UPDATE %s USING TIMESTAMP ? SET s = s - {'p'} WHERE id = ?"),
        ONLY_Q("UPDATE %s USING TIMESTAMP ? SET s = {'q'} WHERE id = ?"),
        RED("UPDATE %s USING TIMESTAMP ? SET t = 'red fox' WHERE id = ?"),
        BLUE("UPDATE %s USING TIMESTAMP ? SET t = 'blue fox' WHERE id = ?"),
        /** Not indexed whole. */
        LONG_KEY_A3,
        A3_THEN_A4(A3, A4),
        A3_THEN_NO_ROW(A3, NO_ROW),
        NO_ROW_THEN_B1(NO_ROW, B1),
        /** Older than all writes of the steps. */
        OLD_A4(50, A4),
        OLD_NO_ROW(50, NO_ROW),
        /** Between the first and the second step. */
        MIDDLE_NO_ROW(150, NO_ROW);

        private final String cql;
        private final Write[] parts;
        private final int time;

        Write()
        {
            this(null, 0);
        }

        Write(String cql)
        {
            this(cql, 0);
        }

        Write(Write... parts)
        {
            this(null, 0, parts);
        }

        Write(int time, Write part)
        {
            this(null, time, part);
        }

        Write(String cql, int time, Write... parts)
        {
            this.cql = cql;
            this.time = time;
            this.parts = parts;
        }
    }

    protected static final Write[] ALL = Write.values();
    protected static final Write[] SOME = { Write.NONE, Write.A3, Write.A4, Write.B1, Write.NO_A, Write.NO_ROW, Write.ROW_A3, Write.X1, Write.NO_X, Write.P, Write.NO_P,
                                          Write.LONG_KEY_A3, Write.OLD_NO_ROW };
    protected static final Write[] FEW = { Write.NONE, Write.A3, Write.A4, Write.B1, Write.NO_A, Write.NO_ROW, Write.ROW_A3, Write.X1, Write.NO_X, Write.LONG_KEY_A3,
                                          Write.OLD_NO_ROW };

    protected enum Schedule
    {
        /** A flush after each step but the last. */
        FLUSHES,
        /** The same, and a compaction before the last step. */
        COMPACTED_BETWEEN,
        /** The last two steps go to one memtable. */
        ONE_MEMTABLE
    }

    private static final class Row
    {
        private final int id;
        private Integer a;
        private Integer b;
        private Map<String, Integer> m = Collections.emptyMap();
        private Set<String> s = Collections.emptySet();
        private String t = "";

        private Row(int id)
        {
            this.id = id;
        }
    }

    private static final class Filter
    {
        private final String json;
        private final Predicate<Row> test;

        private Filter(String json, Predicate<Row> test)
        {
            this.json = json;
            this.test = test;
        }
    }

    private static boolean is(Integer value, int wanted)
    {
        return value != null && value == wanted;
    }

    private static final List<Filter> FILTERS = List.of(
        new Filter("{'a': 3}", row -> is(row.a, 3)),
        new Filter("{'a': 4}", row -> is(row.a, 4)),
        new Filter("{'a': {'$gt': 3}}", row -> is(row.a, 4)),
        new Filter("{'a': {'$gte': 3}}", row -> row.a != null),
        new Filter("{'a': {'$gt': 2, '$lt': 4}}", row -> is(row.a, 3)),
        new Filter("{'a': {'$in': [3, 4]}}", row -> row.a != null),
        new Filter("{'a': {'$exists': true}}", row -> row.a != null),
        new Filter("{'b': 1}", row -> is(row.b, 1)),
        new Filter("{'a': 3, 'b': 1}", row -> is(row.a, 3) && is(row.b, 1)),
        new Filter("{'a': 4, 'b': 1}", row -> is(row.a, 4) && is(row.b, 1)),
        new Filter("{'a': 3, 'b': {'$exists': false}}", row -> is(row.a, 3) && row.b == null),
        new Filter("{'a': 3, 'b': {'$ne': 1}}", row -> is(row.a, 3) && row.b == null),
        new Filter("{'b': 1, 'a': {'$exists': false}}", row -> is(row.b, 1) && row.a == null),
        new Filter("{'b': 1, 'a': {'$ne': 3}}", row -> is(row.b, 1) && !is(row.a, 3)),
        new Filter("{'b': 1, 'a': {'$nin': [3, 4]}}", row -> is(row.b, 1) && row.a == null),
        new Filter("{'$or': [{'a': 3}, {'b': 1}]}", row -> is(row.a, 3) || is(row.b, 1)),
        new Filter("{'$or': [{'a': 4}, {'m.x': 1}]}", row -> is(row.a, 4) || is(row.m.get("x"), 1)),
        new Filter("{'m.x': 1}", row -> is(row.m.get("x"), 1)),
        new Filter("{'m.y': 2}", row -> is(row.m.get("y"), 2)),
        new Filter("{'m.x': {'$exists': true}}", row -> row.m.containsKey("x")),
        new Filter("{'m': {'$exists': true}}", row -> !row.m.isEmpty()),
        new Filter("{'a': 3, 'm.x': 1}", row -> is(row.a, 3) && is(row.m.get("x"), 1)),
        new Filter("{'a': 3, 'm.y': 2}", row -> is(row.a, 3) && is(row.m.get("y"), 2)),
        new Filter("{'a': 3, 'm': {'$exists': false}}", row -> is(row.a, 3) && row.m.isEmpty()),
        new Filter("{'b': 1, 'm.x': {'$exists': false}}", row -> is(row.b, 1) && !row.m.containsKey("x")),
        new Filter("{'m.x': 1, 'm.y': 2}", row -> is(row.m.get("x"), 1) && is(row.m.get("y"), 2)),
        new Filter("{'s': 'p'}", row -> row.s.contains("p")),
        new Filter("{'s': 'p', 'a': 3}", row -> row.s.contains("p") && is(row.a, 3)),
        new Filter("{'s': {'$size': 1}}", row -> row.s.size() == 1),
        new Filter("{'s': {'$size': 2}, 'a': 3}", row -> row.s.size() == 2 && is(row.a, 3)),
        new Filter("{'s': {'$size': 1}, 'b': 1}", row -> row.s.size() == 1 && is(row.b, 1)),
        new Filter("{'s': {'$all': ['p', 'q']}}", row -> row.s.size() == 2),
        new Filter("{'s': {'$in': ['p', 'q']}, 'm.x': 1}", row -> !row.s.isEmpty() && is(row.m.get("x"), 1)),
        new Filter("{'s': {'$exists': false}, 'a': 4}", row -> row.s.isEmpty() && is(row.a, 4)),
        new Filter("{'t': {'$match': 'red'}}", row -> row.t.contains("red")),
        new Filter("{'t': {'$match': 'fox'}, 'a': 3}", row -> row.t.contains("fox") && is(row.a, 3)),
        new Filter("{'t': {'$match': 'blue'}, 'b': {'$exists': false}}", row -> row.t.contains("blue") && row.b == null),
        new Filter("{'a': {'$gte': 3}, 'id': {'$gte': 0}}", row -> row.a != null),
        new Filter("{'id': {'$gte': 0}}", row -> true),
        new Filter("{'id': {'$gte': 100}, 'b': 1}", row -> row.id >= 100 && is(row.b, 1)),
        new Filter("{'$or': [{'id': {'$lt': 100}}, {'b': 1}], 'a': 3}", row -> (row.id < 100 || is(row.b, 1)) && is(row.a, 3)),
        new Filter("{'a': {'$exists': false}}", row -> row.a == null),
        new Filter("{'a': {'$ne': 3}}", row -> !is(row.a, 3)),
        new Filter("{'$or': [{'a': 3, 'b': 1}, {'m.x': 1}]}", row -> is(row.a, 3) && is(row.b, 1) || is(row.m.get("x"), 1)),
        new Filter("{'$or': [{'a': 3, 'b': 1}, {'s': 'p', 'm.x': 1}]}", row -> is(row.a, 3) && is(row.b, 1) || row.s.contains("p") && is(row.m.get("x"), 1)),
        new Filter("{'$and': [{'$or': [{'a': 3}, {'a': 4}]}, {'$or': [{'b': 1}, {'m.x': 1}]}]}", row -> row.a != null && (is(row.b, 1) || is(row.m.get("x"), 1))),
        new Filter("{'a': 3, '$or': [{'b': 1}, {'b': {'$exists': false}}]}", row -> is(row.a, 3)),
        new Filter("{'a': 3, '$or': [{'b': 1}, {'m.x': {'$exists': false}}]}", row -> is(row.a, 3) && (is(row.b, 1) || !row.m.containsKey("x"))),
        new Filter("{'$nor': [{'a': 4}], 'b': 1}", row -> !is(row.a, 4) && is(row.b, 1)),
        new Filter("{'$nor': [{'a': 4}, {'b': 1}], 'm.x': 1}", row -> !is(row.a, 4) && !is(row.b, 1) && is(row.m.get("x"), 1)),
        new Filter("{'$not': {'a': 3}, 'm.x': 1}", row -> !is(row.a, 3) && is(row.m.get("x"), 1)),
        new Filter("{'$not': {'$or': [{'a': 3}, {'b': 1}]}, 's': 'q'}", row -> !is(row.a, 3) && !is(row.b, 1) && row.s.contains("q")),
        new Filter("{}", row -> true));

    private final Random random = new Random(1);
    private final List<String> failures = new ArrayList<>();
    private Write[] writes;
    private int[][] histories;
    private Map<Integer, Row> rows;
    /** All that were written, in the order of their tokens. */
    private int[] idsByToken;
    private Token[] tokens;
    private long fromLists;
    private long counts;
    private long sorted;
    private final Set<String> refusals = new TreeSet<>();

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @After
    public void restore()
    {
        DividedRows.minMatches = 4096;
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.BY_PRICE;
        DividedRows.rowsAtOnce = 1024;
    }

    protected void check(Write[] kinds, int steps, Schedule schedule) throws Throwable
    {
        writes = kinds;
        List<int[]> all = new ArrayList<>();
        int[] history = new int[steps];
        do
            all.add(history.clone());
        while (next(history, kinds.length));
        Collections.shuffle(all, random);
        int tables = 0;
        for (int from = 0; from < all.size() && failures.size() < MAX_FAILURES; from += ROWS_OF_A_TABLE)
        {
            // with few matches of a condition among the rows in parts, and with any number
            DividedRows.rowsAtOnce = tables % 2 == 0 ? 1024 : 32;
            DividedRows.lookUps = DividedRows.LookUpsOfOrder.values()[tables % 3];
            DividedRows.minMatches = tables++ % 3 == 2 ? 64 : 4096;
            check(all.subList(from, Math.min(all.size(), from + ROWS_OF_A_TABLE)), steps, schedule);
        }
        logger.info("Checked {} histories of {} steps with {}: {} of {} counts were made from the lists, {} sorted searches were answered, others refused with {}",
                    all.size(), steps, schedule, fromLists, counts, sorted, refusals);
        assertThat(failures).isEmpty();
        assertThat(fromLists).isPositive();
    }

    private static boolean next(int[] history, int kinds)
    {
        for (int step = history.length - 1; step >= 0; step--)
        {
            if (++history[step] < kinds)
                return true;
            history[step] = 0;
        }
        return false;
    }

    private void check(List<int[]> ofTable, int steps, Schedule schedule) throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, m map<text, int>, s set<text>, t text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 't'}");
        histories = ofTable.toArray(new int[0][]);
        for (int step = 0; step < steps; step++)
        {
            for (int id = 0; id < histories.length; id++)
                write(writes[histories[id][step]], id, 100 * (step + 1), step);
            if (step < steps - 2 || step == steps - 2 && schedule != Schedule.ONE_MEMTABLE)
                flush();
            if (step == steps - 2 && schedule == Schedule.COMPACTED_BETWEEN)
                compact();
        }
        read();
        check("a memtable and the SSTables of " + schedule);
        flush();
        check("the SSTables of " + schedule);
        compact();
        check("one SSTable");
    }

    private void write(Write write, int id, long time, int step) throws Throwable
    {
        if (write == Write.NONE)
            return;
        if (write == Write.LONG_KEY_A3)
        {
            new RowUpdateBuilder(getCurrentColumnFamilyStore().metadata(), time, id).noRowMarker().add("m", Map.of(LONG_KEY, 1)).add("a", 3).build().applyUnsafe();
            return;
        }
        if (write.cql != null)
        {
            if (write.cql.startsWith("INSERT"))
                execute(write.cql, id, time);
            else
                execute(write.cql, time, id);
            return;
        }
        // an older write has another time in each step, as two writes with one time are another matter
        long first = write.time == 0 ? time : write.time + step;
        for (int i = 0; i < write.parts.length; i++)
            write(write.parts[i], id, first + i, step);
    }

    /**
     * Reads the rows without the index.
     */
    private void read() throws Throwable
    {
        rows = new HashMap<>();
        for (UntypedResultSet.Row read : execute("SELECT id, a, b, m, s, t FROM %s"))
        {
            Row row = new Row(read.getInt("id"));
            // a value without bytes is none for the index
            row.a = read.has("a") && read.getBytes("a").hasRemaining() ? (Integer) read.getInt("a") : null;
            row.b = read.has("b") ? read.getInt("b") : null;
            if (read.has("m"))
                row.m = read.getMap("m", UTF8Type.instance, Int32Type.instance);
            if (read.has("s"))
                row.s = read.getSet("s", UTF8Type.instance);
            if (read.has("t"))
                row.t = read.getString("t");
            rows.put(row.id, row);
        }
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Integer[] ids = new Integer[histories.length];
        Token[] ofIds = new Token[histories.length];
        for (int id = 0; id < ids.length; id++)
        {
            ids[id] = id;
            ofIds[id] = table.decorateKey(Int32Type.instance.decompose(id)).getToken();
        }
        Arrays.sort(ids, (left, right) -> ofIds[left].compareTo(ofIds[right]));
        idsByToken = new int[ids.length];
        tokens = new Token[ids.length];
        for (int i = 0; i < ids.length; i++)
        {
            idsByToken[i] = ids[i];
            tokens[i] = ofIds[ids[i]];
        }
    }

    private String history(int id)
    {
        StringBuilder history = new StringBuilder().append(id).append(" (");
        for (int step = 0; step < histories[id].length; step++)
            history.append(step == 0 ? "" : ", ").append(writes[histories[id][step]]);
        return history.append(')').toString();
    }

    private void check(String state) throws Throwable
    {
        for (Filter filter : FILTERS)
        {
            if (failures.size() >= MAX_FAILURES)
                return;
            String json = filter.json.replace('\'', '"');
            String expression = "{\"filter\": " + json + '}';
            String name = filter.json + " with " + state;
            TreeSet<Integer> expected = new TreeSet<>();
            for (Row row : rows.values())
            {
                if (filter.test.test(row))
                    expected.add(row.id);
            }

            compare("The filter " + name, expected, executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 5000", expression));
            try
            {
                UntypedResultSet inOrder = executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 5000", "{\"filter\": " + json + ", \"sort\": {\"a\": 1}}");
                compare("The sorted filter " + name, expected, inOrder);
                sorted++;
            }
            catch (SearchTooExpensiveException e)
            {
                // a sort can cost too much with rows in parts
                if (refusals.size() < 20)
                    refusals.add(e.getClass().getSimpleName() + ": " + e.getMessage());
            }

            long before = countedFromLists();
            long count = executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", expression).one().getLong("count");
            boolean isFromLists = countedFromLists() > before;
            counts++;
            fromLists += isFromLists ? 1 : 0;
            if (count != expected.size())
            {
                addFailure("The count of " + name + " is " + count + " for " + expected.size() + " rows, " + (isFromLists ? "from the lists" : "by reading"));
                findMiscounted(name, expression, expected, 0, idsByToken.length, 3);
            }

            // as a coordinator asks a node for some of its ranges
            PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand("SELECT count(*) FROM %s WHERE expr(" + index + ", '" + expression + "')");
            int[] bounds = { 0, random.nextInt(idsByToken.length + 1), random.nextInt(idsByToken.length + 1), random.nextInt(idsByToken.length + 1), idsByToken.length };
            Arrays.sort(bounds);
            for (int i = 0; i + 1 < bounds.length; i++)
            {
                if (bounds[i] == bounds[i + 1])
                    continue;
                OptionalLong inRange = countIn(command, bounds[i], bounds[i + 1]);
                long wanted = expectedIn(expected, bounds[i], bounds[i + 1]);
                if (inRange.isPresent() && inRange.getAsLong() != wanted)
                {
                    addFailure("The count of " + name + " is " + inRange.getAsLong() + " for " + wanted + " rows in a part of the ring");
                    findMiscounted(name, expression, expected, bounds[i], bounds[i + 1], 3);
                }
            }
        }
    }

    private void compare(String name, Set<Integer> expected, UntypedResultSet result)
    {
        List<Integer> found = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
            found.add(row.getInt("id"));
        TreeSet<Integer> missing = new TreeSet<>(expected);
        missing.removeAll(found);
        TreeSet<Integer> wrong = new TreeSet<>(found);
        wrong.removeAll(expected);
        for (int id : missing)
            addFailure(name + " doesn't find " + history(id));
        for (int id : wrong)
            addFailure(name + " finds " + history(id));
        if (found.size() != new TreeSet<>(found).size())
            addFailure(name + " finds a row twice");
    }

    private void addFailure(String failure)
    {
        if (failures.size() < MAX_FAILURES)
            failures.add(failure);
        logger.error(failure);
    }

    private long expectedIn(Set<Integer> expected, int from, int to)
    {
        long count = 0;
        for (int i = from; i < to; i++)
            count += expected.contains(idsByToken[i]) ? 1 : 0;
        return count;
    }

    /**
     * @param from the place in the order of the tokens of the first row to count
     * @param to that of the one after the last
     */
    private OptionalLong countIn(PartitionRangeReadCommand command, int from, int to)
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Token least = table.getPartitioner().getMinimumToken();
        Range<PartitionPosition> range = Range.makeRowRange(from == 0 ? least : tokens[from - 1], to == tokens.length ? least : tokens[to - 1]);
        return ((JsonIndex) table.indexManager.getIndexByName(index)).countRanges(command, List.of(range), PageLimit.ofSteps(command));
    }

    /**
     * Halves the ring until the rows are found that are counted wrongly.
     *
     * @return how many more are looked for
     */
    private int findMiscounted(String name, String expression, Set<Integer> expected, int from, int to, int most)
    {
        if (most == 0)
            return 0;
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand("SELECT count(*) FROM %s WHERE expr(" + index + ", '" + expression + "')");
        OptionalLong count = countIn(command, from, to);
        if (count.isEmpty() || count.getAsLong() == expectedIn(expected, from, to))
            return most;
        if (to - from == 1)
        {
            addFailure("    " + history(idsByToken[from]) + " is counted " + count.getAsLong() + " times by " + name);
            return most - 1;
        }
        int middle = (from + to) >>> 1;
        most = findMiscounted(name, expression, expected, from, middle, most);
        return findMiscounted(name, expression, expected, middle, to, most);
    }

    private long countedFromLists()
    {
        return ((JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next()).queryMetrics.countedFromLists.getCount();
    }
}
