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

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.apache.cassandra.inject.Expression.method;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Searches for whose view a memtable has several versions of a row, as others write while it is taken. A failure gives the seed, which {@link #check} takes.
 */
public class RowsWrittenDuringSearchTest extends JsonIndexTester
{
    private static final long SECONDS = 20;
    private static final String[] FILTERS = { "", "\"c\": 1", "\"a\": 1, \"c\": {\"$lt\": 2}", "\"c\": {\"$ne\": 1}", "\"a\": {\"$exists\": false}", "\"c\": {\"$gt\": 0}, \"b\": {\"$lt\": 30}" };
    private static final String[] SORTS = { "", "\"b\": 1", "\"b\": -1", "\"a\": 1, \"b\": 1", "\"a\": -1, \"b\": 1", "\"$search\": {\"query\": \"fox red\", \"path\": \"t\"}" };

    /** What a search has to wait for between the time of its view and the memtables in it. One in text has another view before for the statistics. */
    private static final AtomicReference<Runnable> writes = new AtomicReference<>();

    private Random random;

    @Retention(RetentionPolicy.RUNTIME)
    private @interface Called
    {
    }

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @After
    public void restore()
    {
        writes.set(null);
        Injections.deleteAll();
        DividedRows.minMatches = 4096;
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.BY_PRICE;
        RandomRowIndexTest.setBatches(false);
    }

    @Called
    public static void write()
    {
        // the comparisons in the background take views, too
        if (Thread.currentThread().getName().startsWith("JsonIndex"))
            return;
        Runnable all = writes.get();
        if (all != null)
            all.run();
    }

    @Before
    public void writeDuringSearches() throws Throwable
    {
        Injections.inject(Injections.newCustom("writes_during_search")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class.getName()).onMethod("addMemtables").atEntry())
                                    .add(ActionBuilder.newActionBuilder().actions().doAction(method(RowsWrittenDuringSearchTest.class, Called.class).args()))
                                    .build());
    }

    @Test
    public void testSearches() throws Throwable
    {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(SECONDS);
        for (long seed = System.nanoTime(); System.nanoTime() < end; seed++)
            check(seed);
    }

    /**
     * The first version of a row leads the search to it, and the look-ups in the middle of the rows with a = 1 know only the last one.
     */
    @Test
    public void testSortByColumnsWithLookUpsInAGroup() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + indexClass() + "'");
        for (int id = 0; id < 600; id++)
            execute("INSERT INTO %s (id, a, b, c) VALUES (?, ?, ?, ?)", id, id < 20 ? null : id < 400 ? 1 : 2, id, id < 20 || id >= 400 ? 1 : 0);
        flush();
        for (int id = 0; id < 600; id++)
            execute("UPDATE %s SET " + (id < 20 ? "a = 1" : "b = " + (id + 1000)) + " WHERE id = ?", id);
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
        writes.set(() -> CompletableFuture.runAsync(() -> {
            for (int id = 0; id < 20; id++)
                write("a = 1, b = 30", id);
        }).join());
        assertThat(ids("{\"filter\": {\"c\": 1}, \"sort\": {\"a\": 1, \"b\": 1}}")).hasSize(220).contains(IntStream.range(0, 20).boxed().toArray(Integer[]::new));
    }

    private void check(long seed) throws Throwable
    {
        random = new Random(seed);
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, t text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 't'}");
        // the look-ups of the conditions begin late in some of the searches
        DividedRows.minMatches = random.nextBoolean() ? 1 + random.nextInt(60) : 4096;
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.values()[random.nextInt(3)];
        RandomRowIndexTest.setBatches(random.nextBoolean());
        int rows = 10 + random.nextInt(200);
        for (int part = random.nextInt(4); part >= 0; part--)
        {
            for (int i = 0; i < 2 * rows; i++)
                write(rows);
            if (part > 0 || random.nextInt(4) == 0)
                flush();
        }
        for (int i = 0; i < 60; i++)
        {
            String filter = anyOf(FILTERS);
            String sort = random.nextInt(3) == 0 ? anyOf(SORTS) : SORTS[3 + random.nextInt(2)];
            String expression = "{\"filter\": {" + filter + '}' + (sort.isEmpty() ? "" : ", \"sort\": {" + sort + '}') + '}';
            List<Integer> before = ids(expression);
            int count = 1 + random.nextInt(12);
            writes.set(() -> CompletableFuture.runAsync(() -> {
                for (int j = 0; j < count; j++)
                    write(rows);
            }).join());
            List<Integer> found = ids(expression);
            writes.set(null);
            List<Integer> after = ids(expression);
            Set<Integer> always = new HashSet<>(before);
            always.retainAll(after);
            Set<Integer> atAnyTime = new HashSet<>(before);
            atAnyTime.addAll(after);
            assertThat(found).as("seed %d, search %d: %s", seed, i, expression).doesNotHaveDuplicates().containsAll(always).isSubsetOf(atAnyTime);
        }
    }

    private String anyOf(String... values)
    {
        return values[random.nextInt(values.length)];
    }

    private void write(int rows)
    {
        int id = random.nextInt(rows);
        String set = anyOf("a = " + random.nextInt(3), "a = null", "b = " + random.nextInt(50), "a = " + random.nextInt(3) + ", b = " + random.nextInt(50), "c = " + random.nextInt(3),
                           "t = '" + anyOf("red fox", "red dog") + '\'', "a = " + random.nextInt(3) + ", b = " + random.nextInt(50) + ", c = " + random.nextInt(3) + ", t = 'red fox'");
        write(set, id);
    }

    private void write(String set, int id)
    {
        try
        {
            execute("UPDATE %s SET " + set + " WHERE id = " + id);
        }
        catch (Throwable t)
        {
            throw new CompletionException(t);
        }
    }

    private List<Integer> ids(String expression) throws Throwable
    {
        List<Integer> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 500", expression))
            ids.add(row.getInt("id"));
        return ids;
    }
}
