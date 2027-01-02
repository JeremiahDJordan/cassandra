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
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Rows that are written after a sort has taken its view of the index and before it reads them.
 */
@RunWith(Parameterized.class)
public class SortedRowsWrittenDuringSearchTest extends JsonIndexTester
{
    private static final int ROWS = 60;
    private static final String LONG = "x".repeat(200);
    private static final int MAX_WAITS = 1000;

    @Parameterized.Parameter
    public boolean isOfRows;
    @Parameterized.Parameter(1)
    public boolean isClustered;

    private WithProperties properties;
    /** With {n, g}, {@code null} for no value. */
    private final Map<Integer, Integer[]> model = new TreeMap<>();

    @Parameterized.Parameters(name = "rows={0}, clustered={1}")
    public static Collection<Object[]> parameters()
    {
        return List.of(new Object[]{ false, false }, new Object[]{ false, true }, new Object[]{ true, false });
    }

    @Before
    public void allowRows()
    {
        properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_ROWS, isOfRows);
    }

    @After
    public void restore()
    {
        Injections.deleteAll();
        properties.close();
    }

    private void write(int id, Integer n, Integer g) throws Throwable
    {
        String s = n == null ? null : LONG + String.format("%06d", 1000 + n);
        if (isOfRows)
            execute("INSERT INTO %s (k, id, n, g, s) VALUES (1, ?, ?, ?, ?)", id, n, g, s);
        else
            execute("INSERT INTO %s (k, id, body) VALUES (1, ?, ?)", id, (n == null ? "{" : "{\"n\": " + n + ", \"s\": \"" + s + "\", ") + "\"g\": " + g + '}');
        model.put(id, new Integer[]{ n, g });
    }

    private void createRows(boolean isFlushed) throws Throwable
    {
        model.clear();
        createTable("CREATE TABLE %s (k int, id int, body text, n int, g int, s text, PRIMARY KEY (" + (isClustered ? "k, id" : "id") + "))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (" + (isOfRows ? "" : "body") + ") USING '" + JsonIndex.class.getName() + '\'');
        for (int id = 0; id < ROWS; id++)
            write(id, 10 * id, id / 30);
        if (!isFlushed)
            return;
        flush();
        // some are in several parts
        for (int id = 0; id < ROWS; id += 3)
            write(id, 10 * id, id / 30);
    }

    private void writeDuringSearch() throws Throwable
    {
        // forward and back on the page
        write(3, 155, 0);
        write(15, -5, 0);
        // off the page
        write(6, 555, 1);
        // no longer of the filter
        write(7, 99_999, 0);
        write(8, null, 0);
        // twice
        write(9, 170, 0);
        write(9, 12, 0);
        execute("DELETE FROM %s WHERE " + (isClustered ? "k = 1 AND " : "") + "id = 10");
        model.remove(10);
    }

    private List<Integer> expected(String sort, boolean isFiltered, int limit)
    {
        Comparator<Integer> byNumber = Comparator.comparing(id -> model.get(id)[0], Comparator.nullsFirst(Comparator.naturalOrder()));
        Comparator<Integer> byGroup = Comparator.comparing(id -> model.get(id)[1]);
        Comparator<Integer> order = sort.contains("-1") ? byNumber.reversed() : sort.startsWith("\"g\"") ? byGroup.thenComparing(byNumber) : byNumber;
        return model.keySet().stream()
                    .filter(id -> !isFiltered || model.get(id)[0] != null && model.get(id)[0] < 1000)
                    .sorted(order).limit(limit).collect(Collectors.toList());
    }

    private interface Writes
    {
        void run() throws Throwable;
    }

    /**
     * @param writes for which the search waits when it has taken its view
     */
    private List<Integer> search(String sort, boolean isFiltered, int limit, String name, Writes writes) throws Throwable
    {
        Injections.Barrier barrier = Injections.newBarrier(name, MAX_WAITS, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexView.class).onMethod("complete").atEntry())
                                               .build();
        Injections.inject(barrier);
        try
        {
            String query = formatQuery("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT " + limit);
            String expression = '{' + (isFiltered ? "\"filter\": {\"n\": {\"$lt\": 1000}}, " : "") + "\"sort\": {" + sort + "}}";
            CompletableFuture<UntypedResultSet> found = CompletableFuture.supplyAsync(() -> executeLocalSearch(query, expression));
            Util.spinAssertEquals(true, () -> barrier.getCount() < MAX_WAITS, 15);
            writes.run();
            while (barrier.getCount() > 0)
                barrier.countDown();
            List<Integer> ids = new ArrayList<>();
            found.get(1, TimeUnit.MINUTES).forEach(row -> ids.add(row.getInt("id")));
            return ids;
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    @Test
    public void testRowsWithOtherPlaces() throws Throwable
    {
        int searches = 0;
        for (String sort : new String[]{ "\"n\": 1", "\"n\": -1", "\"s\": 1", "\"g\": 1, \"n\": 1" })
        {
            for (boolean isFlushed : new boolean[]{ false, true })
            {
                for (boolean isFiltered : new boolean[]{ false, true })
                {
                    // a page that ends before some of the rows doesn't read them
                    for (int limit : sort.contains("-1") ? new int[]{ 100 } : new int[]{ 20, 100 })
                    {
                        createRows(isFlushed);
                        assertThat(search(sort, isFiltered, limit, "written_during_search_" + searches++, this::writeDuringSearch))
                            .as("%s, flushed %s, filtered %s, limit %s", sort, isFlushed, isFiltered, limit)
                            .isEqualTo(expected(sort, isFiltered, limit));
                    }
                }
            }
        }
    }

    /**
     * The view has neither the memtable nor the SSTable with the new values.
     */
    @Test
    public void testRowsInALaterMemtable() throws Throwable
    {
        int searches = 0;
        for (String sort : Arrays.asList("\"n\": 1", "\"s\": 1", "\"g\": 1, \"n\": 1"))
        {
            for (boolean isFlushed : new boolean[]{ false, true })
            {
                createRows(true);
                assertThat(search(sort, true, 100, "later_memtable_" + searches++, () -> {
                    flush();
                    writeDuringSearch();
                    if (isFlushed)
                        flush();
                })).as("%s, flushed %s", sort, isFlushed).isEqualTo(expected(sort, true, 100));
            }
        }
    }
}
