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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.ReadFailureException;
import com.google.common.collect.Iterables;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.StartupChecksOptions;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.RandomJsonTable;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SortedSearch;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.service.StartupChecks;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsonIndexTest extends JsonIndexTester
{
    @Test
    public void testNumberOutsideTheRangeOfDoubles()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        insert("large", "{\"n\": 1e400, \"price\": 1}");
        insert("ten", "{\"n\": 10, \"price\": 2}");
        insert("eleven", "{\"n\": 11, \"price\": 3}");
        createJsonIndex();

        SortOrder order = by("price", false);
        assertThat(ids("{\"n\": {\"$gt\": 10}}", order)).containsExactly("eleven");
        assertThat(ids("{\"n\": {\"$gte\": 10}}", order)).containsExactly("ten", "eleven");
        assertThat(ids("{\"$not\": {\"n\": {\"$lt\": 10}}}", order)).containsExactly("large", "ten", "eleven");
    }

    @Test
    public void testFilterFromMemtableAndSSTables()
    {
        createTableWithIndex();
        insert("a", "{\"status\": \"new\", \"price\": 5}");
        insert("b", "{\"status\": \"done\", \"price\": 7}");
        for (int i = 0; i < 3; i++)
        {
            assertThat(ids("{\"status\": \"new\"}", null)).containsExactly("a");
            assertThat(ids("{\"price\": {\"$gt\": 4, \"$lte\": 7}}", null)).containsExactlyInAnyOrder("a", "b");
            assertThat(ids("{\"status\": {\"$ne\": \"new\"}}", null)).containsExactly("b");
            assertThat(ids(null, null)).containsExactlyInAnyOrder("a", "b");
            assertThat(ids("{\"_id\": \"b\"}", null)).containsExactly("b");
            if (i == 0)
                flush();
            else
                compact();
        }
    }

    @Test
    public void testUuidPartitionKeys()
    {
        for (String type : List.of("uuid", "timeuuid"))
        {
            createTable("CREATE TABLE %s (id " + type + " PRIMARY KEY, doc text)");
            disableCompaction();
            createJsonIndex();
            UUID key = UUID.fromString(type.equals("uuid") ? "db6962dd-3f90-4c93-8f61-eabfa4a803e2" : "50554d6e-29bb-11e5-b345-feff819cdc9f");
            String text = "\"" + key + "\"";
            String uuid = "{\"$uuid\":\"" + key.toString().toUpperCase() + "\"}";
            String insert = "INSERT INTO %s (id, doc) VALUES (?, ?)";
            execute(insert, key, "{\"x\":" + uuid + "}");
            execute(insert, UUID.fromString("50554d6f-29bb-11e5-b345-feff819cdc9f"), "{\"x\":" + text + "}");
            String select = "SELECT id FROM %s WHERE expr(" + index + ", ?)";
            for (int i = 0; i < 3; i++)
            {
                for (String literal : List.of(text, uuid, "{\"$in\":[" + text + "," + uuid + "]}"))
                {
                    assertRows(execute(select, "{\"filter\":{\"_id\":" + literal + "}}"), row(key));
                    assertRows(execute(select, "{\"filter\":{\"_id\":" + literal + ",\"x\":" + uuid + "}}"), row(key));
                    assertEmpty(execute(select, "{\"filter\":{\"_id\":" + literal + ",\"x\":" + text + "}}"));
                }
                if (i == 0)
                    flush();
                else if (i == 1)
                {
                    execute(insert, key, "{\"x\":" + uuid + ",\"n\":1}");
                    flush();
                    compact();
                }
            }
        }
    }

    /**
     * The segment of the second SSTable has no keys.
     */
    @Test
    public void testSortBesideDeletions() throws Throwable
    {
        createTableWithIndex();
        disableCompaction();
        // so many that the values of the filter are looked up
        for (int n = 0; n < 2000; n++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + n, "{\"n\": " + n + '}');
        flush();
        execute("DELETE FROM %s WHERE id = 'k19'");
        flush();
        String values = IntStream.range(0, 20).mapToObj(Integer::toString).collect(Collectors.joining(", "));
        for (int direction : new int[]{ 1, -1 })
        {
            String expression = "{\"filter\": {\"n\": {\"$in\": [" + values + "]}}, \"sort\": {\"n\": " + direction + "}}";
            assertThat(execute("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 2", expression).stream().map(row -> row.getString("id")))
            .containsExactly(direction > 0 ? "k0" : "k18", direction > 0 ? "k1" : "k17");
        }
    }

    @Test
    public void testSortByKeyBesideDeletions()
    {
        createTable("CREATE TABLE %s (k int, c int, doc text, PRIMARY KEY (k, c))");
        disableCompaction();
        createJsonIndex();
        for (int c = 0; c < 50; c++)
            execute("INSERT INTO %s (k, c, doc) VALUES (1, ?, ?)", c, "{\"n\": " + c % 2 + '}');
        flush();
        execute("DELETE FROM %s WHERE k = 1 AND c = 48");
        flush();
        execute("DELETE FROM %s WHERE k = 2");
        flush();
        for (String filter : new String[]{ "", "\"filter\": {\"n\": 0}, " })
        {
            for (int direction : new int[]{ 1, -1 })
            {
                String select = "SELECT c FROM %s WHERE expr(" + index + ", '{" + filter + "\"sort\": {\"$key.c\": " + direction + "}}') AND k IN (1, 2)";
                List<Integer> expected = IntStream.range(0, 50).filter(c -> c != 48 && (filter.isEmpty() || c % 2 == 0)).boxed().collect(Collectors.toList());
                if (direction < 0)
                    Collections.reverse(expected);
                assertThat(searchRows(select, 7)).extracting(row -> row.getInt("c")).isEqualTo(expected);
            }
        }
    }

    @Test
    public void testSortBySeveralFieldsBesideDeletions()
    {
        createTableWithIndex();
        disableCompaction();
        execute("DELETE FROM %s WHERE id = 'none'");
        flush();
        for (int n = 0; n < 3000; n++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", String.format("k%04d", n), "{\"s\": 1, \"n\": " + n + '}');
        flush();
        execute("DELETE FROM %s WHERE id = 'k2998'");
        flush();
        for (String first : new String[]{ "\"s\": 1", "\"s\": -1", "\"gone\": 1", "\"s\": {\"missing\": \"_last\"}", "\"gone\": {\"order\": \"desc\", \"missing\": \"_first\"}" })
        {
            for (String second : new String[]{ "\"n\": -1", "\"$key.id\": -1" })
            {
                for (String filter : new String[]{ "", "\"filter\": {\"n\": {\"$gte\": 5}}, " })
                {
                    String select = "SELECT id FROM %s WHERE expr(" + index + ", '{" + filter + "\"sort\": {" + first + ", " + second + "}}') LIMIT 6";
                    assertThat(searchRows(select, 2)).extracting(row -> row.getString("id"))
                                                                     .as(select).containsExactly("k2999", "k2997", "k2996", "k2995", "k2994", "k2993");
                }
            }
        }
    }

    @Test
    public void testChangedAndDeletedDocuments()
    {
        createTableWithIndex();
        for (boolean flushes : new boolean[]{ false, true })
        {
            insert("a", "{\"status\": \"new\"}");
            insert("b", "{\"status\": \"new\"}");
            insert("c", "{\"status\": \"new\"}");
            insert("d", "{\"status\": \"new\"}");
            if (flushes)
                flush();
            execute("UPDATE %s SET doc = '{\"status\": \"done\"}' WHERE id = 'a'");
            execute("DELETE FROM %s WHERE id = 'b'");
            execute("DELETE doc FROM %s WHERE id = 'c'");
            execute("UPDATE %s SET note = 'x' WHERE id = 'd'");
            for (int i = 0; i < 3; i++)
            {
                assertThat(ids("{\"status\": \"new\"}", null)).containsExactly("d");
                assertThat(ids("{\"status\": \"done\"}", null)).containsExactly("a");
                assertThat(select(new Query("{\"status\": \"new\"}", null, 0), 10)).containsExactly(new Row("d", "{\"status\": \"new\"}", "x"));
                if (!flushes)
                    break;
                if (i == 0)
                    flush();
                else
                    compact();
            }
        }
    }

    @Test
    public void testWriteOlderThanTheDocument()
    {
        createTableWithIndex();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"status\": \"new\"}') USING TIMESTAMP 20");
        flush();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"status\": \"done\"}') USING TIMESTAMP 10");
        for (int i = 0; i < 3; i++)
        {
            assertThat(ids("{\"status\": \"new\"}", null)).containsExactly("a");
            assertThat(ids("{\"status\": \"done\"}", null)).isEmpty();
            if (i == 0)
                flush();
            else
                compact();
        }
    }

    /**
     * The document is in the older sstable, and the row of the newer one has another column only.
     */
    @Test
    public void testDocumentAndOtherColumnFromTwoSSTables()
    {
        createTableWithIndex();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"status\": \"new\"}') USING TIMESTAMP 10");
        execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"status\": \"new\"}') USING TIMESTAMP 10");
        flush();
        execute("UPDATE %s USING TIMESTAMP 30 SET note = 'x' WHERE id = 'a'");
        execute("UPDATE %s USING TIMESTAMP 30 SET note = 'x' WHERE id = 'b'");
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'b'");
        flush();
        for (int i = 0; i < 2; i++)
        {
            assertThat(select(new Query("{\"status\": \"new\"}", null, 0), 10)).containsExactly(new Row("a", "{\"status\": \"new\"}", "x"));
            compact();
        }
    }

    @Test
    public void testExpiredDocuments()
    {
        createTableWithIndex();
        insert("a", "{\"status\": \"new\"}");
        flush();
        execute("UPDATE %s USING TTL 2 SET doc = '{\"status\": \"done\"}' WHERE id = 'a'");
        assertThat(ids("{\"status\": \"done\"}", null)).containsExactly("a");
        flush();
        sleepUninterruptibly(3, TimeUnit.SECONDS);
        for (int i = 0; i < 2; i++)
        {
            // what the expired document has replaced stays hidden
            assertThat(ids(null, null)).isEmpty();
            assertThat(ids(null, by("price", false))).isEmpty();
            compact();
        }
    }

    @Test
    public void testIndexOnExistingRows()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        insert("a", "{\"status\": \"new\"}");
        insert("b", "not JSON");
        execute("INSERT INTO %s (id, note) VALUES ('c', 'x')");
        flush();
        insert("d", "{\"status\": \"new\"}");
        createJsonIndex();
        assertThat(ids("{\"status\": \"new\"}", null)).containsExactlyInAnyOrder("a", "d");
        assertThat(ids(null, null)).containsExactlyInAnyOrder("a", "d");
        assertThat(ids(null, by("price", true))).containsExactlyInAnyOrder("a", "d");
        flush();
        compact();
        assertThat(ids(null, by("price", true))).containsExactlyInAnyOrder("a", "d");
    }

    @Test
    public void testLike()
    {
        createTableWithIndex();
        String longStart = String.join("", Collections.nCopies(100, "ab"));
        insert("a", "{\"sku\": \"MX-4410-B\", \"t\": [\"ab\", \"cd\"], \"n\": 4410}");
        insert("b", "{\"sku\": null}");
        insert("c", "{\"sku\": \"mx_4410\"}");
        insert("d", "{}");
        flush();
        insert("e", "{\"sku\": \"\"}");
        insert("f", "{\"sku\": \"a%b\"}");
        insert("g", "{\"sku\": \"\u00e9\ud834\udd1ex\"}");
        insert("h", "{\"sku\": \"" + longStart + "4410\"}");
        insert("i", "{\"sku\": \"" + longStart + "x\"}");
        for (int i = 0; i < 2; i++)
        {
            assertIds("{\"sku\": {\"$like\": \"%4410%\"}}", "a", "c", "h");
            assertIds("{\"sku\": {\"$like\": \"MX%\"}}", "a");
            assertIds("{\"sku\": {\"$like\": \"mx_4410\"}}", "c");
            assertIds("{\"sku\": {\"$like\": \"mx!_%\", \"$escape\": \"!\"}}", "c");
            assertIds("{\"sku\": {\"$like\": \"a!%b\", \"$escape\": \"!\"}}", "f");
            assertIds("{\"sku\": {\"$like\": \"__x\"}}", "g");
            assertIds("{\"sku\": {\"$like\": \"_%\"}}", "a", "c", "f", "g", "h", "i");
            assertIds("{\"$not\": {\"sku\": {\"$like\": \"%4410%\"}}}", "b", "d", "e", "f", "g", "i");
            assertIds("{\"n\": {\"$like\": \"44%\"}}");
            assertIds("{\"t\": {\"$like\": \"c%\"}}", "a");
            assertIds("{\"t\": {\"$like\": \"%b%c%\"}}");
            assertIds("{\"sku\": {\"$like\": \"ab%4410\"}}", "h");
            assertIds("{\"sku\": {\"$like\": \"%bx\"}}", "i");
            assertIds("{\"sku\": {\"$like\": \"" + longStart + "%\"}}", "h", "i");
            assertIds("{\"$or\": [{\"sku\": {\"$like\": \"%b\"}}, {\"n\": 4410}, {\"sku\": \"\"}]}", "a", "e", "f");
            assertIds("{\"$or\": [{\"sku\": {\"$like\": \"%b\"}, \"n\": {\"$exists\": false}}, {\"n\": {\"$gt\": 4409}}]}", "a", "f");
            assertIds("{\"sku\": {\"$like\": \"%4%\", \"$ne\": \"mx_4410\"}}", "a", "h");
            flush();
        }
    }

    @Test
    public void testFuzzy()
    {
        createTableWithIndex();
        insert("a", "{\"brand\": \"Solara\"}");
        insert("b", "{\"brand\": \"solara\"}");
        insert("c", "{\"brand\": [\"Velo\", \"Sollara\"]}");
        flush();
        insert("d", "{\"brand\": \"Solara Co\"}");
        insert("e", "{\"brand\": \"Solaar\"}");
        insert("f", "{\"brand\": \"MX\"}");
        insert("g", "{\"brand\": \"MY\"}");
        for (int i = 0; i < 2; i++)
        {
            assertIds("{\"brand\": {\"$fuzzy\": \"Sollara\"}}", "a", "c", "e");
            assertIds("{\"brand\": {\"$fuzzy\": {\"value\": \"Sollara\", \"maxEdits\": 1}}}", "a", "c");
            assertIds("{\"brand\": {\"$fuzzy\": {\"value\": \"Solara\", \"maxEdits\": 1, \"prefixLength\": 0}}}", "a", "b", "c", "e");
            assertIds("{\"brand\": {\"$fuzzy\": \"MX\"}}", "f");
            assertIds("{\"brand\": {\"$fuzzy\": \"Vleo\"}}", "c");
            flush();
        }
    }

    private void assertIds(String filter, String... ids)
    {
        assertThat(ids(filter, null)).as(filter).containsExactlyInAnyOrder(ids);
        assertThat(ids(filter, by("price", true))).as(filter).containsExactlyInAnyOrder(ids);
    }

    @Test
    public void testSort()
    {
        createTableWithIndex();
        insert("missing", "{}");
        insert("null", "{\"price\": null}");
        insert("-1", "{\"price\": -1}");
        insert("2.5", "{\"price\": 2.5}");
        insert("10", "{\"price\": 10}");
        insert("text", "{\"price\": \"10\"}");
        insert("true", "{\"price\": true}");
        insert("date", "{\"price\": {\"$date\": 5}}");
        for (int i = 0; i < 3; i++)
        {
            assertThat(ids(null, by("price", false))).containsExactly("missing", "null", "-1", "2.5", "10", "text", "true", "date");
            assertThat(ids(null, by("price", true))).containsExactly("date", "true", "text", "10", "2.5", "-1", "null", "missing");
            assertThat(ids("{\"price\": {\"$gt\": 0}}", by("price", true))).containsExactly("10", "2.5");
            if (i == 0)
                flush();
            else
                compact();
        }
    }

    /**
     * An entry of the index for a place where the row no longer is must not bring it back, nor count for the page.
     */
    @Test
    public void testSortOfMovedRows()
    {
        createTableWithIndex();
        for (int i = 0; i < 30; i++)
            insert("k" + i, "{\"price\": " + i + ", \"status\": \"new\"}");
        flush();
        for (int i = 0; i < 20; i++)
            insert("k" + i, "{\"price\": " + (100 + i) + ", \"status\": \"" + (i < 10 ? "new" : "done") + "\"}");
        for (int i = 0; i < 2; i++)
        {
            Query query = new Query("{\"status\": \"new\"}", by("price", false), 12);
            for (int pageSize : PAGE_SIZES)
            {
                List<Row> rows = select(query, pageSize);
                assertThat(rows).hasSize(12);
                for (int row = 0; row < 12; row++)
                    assertThat(rows.get(row).id).isEqualTo("k" + (row < 10 ? 20 + row : row - 10));
            }
            flush();
        }
    }

    /**
     * When 80% of its time are over, a search that has read many rows is refused as too expensive. One that has read few, or has waited for most of the time, is late
     * because of the node, and goes on until its time is over.
     */
    @Test
    public void testLateSearch()
    {
        createTableWithIndex();
        // more than are asked for ahead in a slow table
        for (int i = 0; i < 200; i++)
            insert("k" + i, "{\"price\": 1, \"few\": " + i + '}');
        String dear = "SELECT * FROM %s WHERE expr(" + index + ", '{\"filter\": {\"price\": 1}}')";
        String cheap = "SELECT * FROM %s WHERE expr(" + index + ", '{\"filter\": {\"few\": 7}}')";
        // a fiftieth of it is less than what ten rows take
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 50 * 10 * SearchSteps.ROW_READ))
        {
            for (int i = 0; i < 2; i++)
            {
                assertThatThrownBy(() -> readSlowly(dear, 12)).isInstanceOf(SearchTooExpensiveException.class);
                assertThat(readSlowly(cheap, 1)).isEqualTo(1);
                // the read has waited for 90 of its 100 s, or for 50, or longer than it can
                assertThat(readAfter(90, dear)).isEqualTo(200);
                assertThat(readAfter(50, dear)).isEqualTo(200);
                assertThatThrownBy(() -> readAfter(110, cheap)).isInstanceOfAny(QueryCancelledException.class, AbortedOperationException.class);
                // nobody ends this one
                assertThat(readAfter(-1, dear)).isEqualTo(200);
                flush();
            }
        }
    }

    /**
     * Reads rows as a replica does.
     *
     * @param seconds since the start of the query, of 100 that it can take, or negative for one without an end
     */
    private int readAfter(int seconds, String select)
    {
        ReadCommand command = parseReadCommand(select);
        if (seconds >= 0)
            command.setMonitoringTime(approxTime.now() - TimeUnit.SECONDS.toNanos(seconds), false, TimeUnit.SECONDS.toNanos(100), TimeUnit.SECONDS.toNanos(100));
        return read(command, 0, 0);
    }

    /**
     * Reads rows as a replica does, and lets 80% of the time of the read pass after some of them.
     */
    private int readSlowly(String select, int rowsBefore)
    {
        ReadCommand command = parseReadCommand(select);
        long start = approxTime.now();
        long timeout = TimeUnit.SECONDS.toNanos(4);
        command.setMonitoringTime(start, false, timeout, timeout);
        return read(command, rowsBefore, start + timeout / 10 * 8);
    }

    private static int read(ReadCommand command, int rowsBefore, long untilNanos)
    {
        int found = 0;
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator rows = command.executeLocally(controller))
        {
            while (rows.hasNext())
            {
                rows.next().close();
                found++;
                while (found == rowsBefore && !approxTime.isAfter(untilNanos))
                    sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
            }
        }
        return found;
    }

    @Test
    public void testStatementsThatAreRefused()
    {
        createTableWithIndex();
        assertRefused("INSERT INTO %s (id, doc) VALUES ('a', 'not JSON')");
        assertRefused("INSERT INTO %s (id, doc) VALUES ('a', '{\"a\": 1, \"a\": 2}')");
        assertRefused("SELECT * FROM %s WHERE expr(" + index + ", 'not JSON')");
        assertRefused("SELECT * FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": {\"$foo\": 1}}}')");
        assertRefused("SELECT * FROM %s WHERE expr(" + index + ", '{}') AND note = 'x' ALLOW FILTERING");

        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, number int)");
        assertIndexRefused("number");
    }

    /**
     * The index finds rows by their documents alone, so nothing may be left to the usual filter unnoticed.
     */
    @Test
    public void testOtherRestrictionsBesideTheExpression()
    {
        createTableWithIndex();
        execute("INSERT INTO %s (id, doc, note) VALUES ('a', '{\"price\": 1}', 'x')");
        String expression = "expr(" + index + ", '{\"filter\": {\"price\": 1}}')";
        String another = "can't have another restriction beside the expression";
        assertRefused(expression + " AND note = 'x' ALLOW FILTERING", another);
        assertThat(executeNet("SELECT id FROM %s WHERE " + expression + " AND id = 'a'").all()).hasSize(1);
        assertThat(executeNet("SELECT id FROM %s WHERE " + expression + " AND id = 'b'").all()).isEmpty();
        assertRefused(expression + " OR note = 'x' ALLOW FILTERING", another);
        assertRefused(expression + " AND (note = 'x' OR note = 'y') ALLOW FILTERING", another);
        assertRefused(expression + " OR id = 'a' ALLOW FILTERING", "id");
        assertRefused(expression + " AND " + expression, "Multiple custom index expressions");
        assertRefused(expression + " OR " + expression, "Multiple custom index expressions");

        createTable("CREATE TABLE %s (a text, b text, doc text, note text, PRIMARY KEY ((a, b)))");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + '\'');
        execute("INSERT INTO %s (a, b, doc) VALUES ('a', 'b', '{\"price\": 1}')");
        expression = "expr(" + index + ", '{\"filter\": {\"price\": 1}}')";
        assertThat(executeNet("SELECT a FROM %s WHERE " + expression).all()).hasSize(1);
        assertRefused(expression + " AND a = 'a' ALLOW FILTERING", another);
        assertThat(executeNet("SELECT a FROM %s WHERE " + expression + " AND a = 'a' AND b = 'b'").all()).hasSize(1);
    }

    private void assertRefused(String restrictions, String message)
    {
        for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
        {
            Statement statement = new SimpleStatement(formatQuery("SELECT * FROM %s WHERE " + restrictions)).setConsistencyLevel(consistency);
            assertThatThrownBy(() -> sessionNet().execute(statement)).as(restrictions).isInstanceOf(InvalidQueryException.class).hasMessageContaining(message);
        }
    }

    protected void assertRefused(String statement)
    {
        assertThatThrownBy(() -> executeNet(statement)).as(statement).isInstanceOf(InvalidQueryException.class);
    }

    private void assertIndexRefused(String column)
    {
        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s (" + column + ") USING '" + indexClass() + '\''))
        .isInstanceOf(InvalidRequestException.class);
    }

    @Test
    public void testRandomWritesAndQueries()
    {
        checkRandomWritesAndQueries();
    }

    /**
     * Each writer looks for its own documents as soon as they are acknowledged, while others write, flush and compact.
     */
    @Test
    public void testFoundWhenAcknowledged() throws Exception
    {
        createTableWithIndex();
        AtomicBoolean isOver = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        List<Thread> threads = new ArrayList<>();
        boolean[] wrote = new boolean[4];
        for (int i = 0; i < wrote.length; i++)
        {
            int writer = i;
            threads.add(new Thread(() -> {
                for (int n = 0; !isOver.get() && failure.get() == null; n++)
                {
                    String id = "w" + writer + '-' + n % 50;
                    Row row = new Row(id, "{\"status\": \"s" + writer + '-' + n + "\", \"price\": " + (writer * 1_000_000 + n) + '}', null);
                    executeNet("INSERT INTO %s (id, doc) VALUES (?, ?)", row.id, row.doc);
                    String filter = "{\"status\": \"s" + writer + '-' + n + "\"}";
                    assertThat(select(new Query(filter, null, 0), 10)).containsExactly(row);
                    assertThat(select(new Query("{\"price\": {\"$lt\": " + (writer + 1) * 1_000_000 + "}}", by("price", true), 1), 10)).containsExactly(row);
                    // the document that this one has replaced
                    if (n >= 50)
                        assertThat(select(new Query("{\"status\": \"s" + writer + '-' + (n - 50) + "\"}", null, 0), 10)).isEmpty();
                    wrote[writer] = true;
                }
            }));
        }
        threads.add(new Thread(() -> {
            for (int n = 0; !isOver.get() && failure.get() == null; n++)
            {
                sleepUninterruptibly(200, TimeUnit.MILLISECONDS);
                flush();
                if (n % 4 == 3)
                    compact();
            }
        }));
        for (Thread thread : threads)
        {
            thread.setUncaughtExceptionHandler((t, e) -> failure.compareAndSet(null, e));
            thread.start();
        }
        sleepUninterruptibly(10, TimeUnit.SECONDS);
        isOver.set(true);
        for (Thread thread : threads)
            thread.join(TimeUnit.MINUTES.toMillis(1));
        if (failure.get() != null)
            throw new AssertionError(failure.get());
        for (Thread thread : threads)
            assertThat(thread.isAlive()).as(thread.getName()).isFalse();
        assertThat(wrote).containsOnly(true);
    }


@Test
    public void testSortOnAnyPath()
    {
        createTableWithIndex();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"x\": {\"y\": 2}}')");
        execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"x\": {\"y\": 1}}')");
        flush();
        execute("INSERT INTO %s (id, doc) VALUES ('c', '{\"x\": {\"y\": \"1\"}}')");
        assertThat(ids(new SortOrder("x.y", false), 1)).containsExactly("b", "a", "c");
        assertThat(ids(new SortOrder("x.y", true), 2)).containsExactly("c", "a", "b");
    }

    /**
     * One has its only two rows before and after the range, and another one all of its rows before it.
     */
    @Test
    public void testSSTablesWithoutARowInTheRange()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, embedding vector<float, 2>)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
        String json = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'text'}");
        List<String> ids = IntStream.range(0, 200).mapToObj(i -> "k" + i).sorted(Comparator.comparing(this::token)).collect(Collectors.toList());
        for (List<String> ofSSTable : List.of(ids.subList(100, 150), List.of(ids.get(0), ids.get(199)), ids.subList(1, 60)))
        {
            for (String id : ofSSTable)
                execute("INSERT INTO %s (id, doc, embedding) VALUES (?, ?, [1, 0.5])", id, "{\"kind\": " + ids.indexOf(id) % 2 + ", \"n\": " + ids.indexOf(id) + ", \"text\": \"a b\"}");
            flush();
        }

        String range = " AND token(id) > " + token(ids.get(109)) + " AND token(id) <= " + token(ids.get(119));
        List<String> all = ids.subList(110, 120);
        List<String> even = List.of(ids.get(110), ids.get(112), ids.get(114), ids.get(116), ids.get(118));
        String kind = "\"filter\": {\"kind\": 0}";
        assertThat(found(json, kind, range)).containsExactlyElementsOf(even);
        assertThat(found(json, "\"sort\": {\"n\": 1}", range)).containsExactlyElementsOf(all);
        assertThat(found(json, kind + ", \"sort\": {\"n\": 1}", range)).containsExactlyElementsOf(even);
        assertThat(found(json, "\"filter\": {\"n\": {\"$gte\": 115}}, \"sort\": {\"n\": 1}", range)).containsExactlyElementsOf(ids.subList(115, 120));
        assertThat(found(json, kind + ", \"sort\": {\"$vector\": [1, 0]}", range + " LIMIT 100")).containsExactlyInAnyOrderElementsOf(even);
        assertThat(found(json, kind + ", \"sort\": {\"$search\": {\"query\": \"a\", \"path\": \"text\"}}", range + " LIMIT 100")).containsExactlyInAnyOrderElementsOf(even);
    }

    /**
     * A page of another tenant's rows would be thrown away.
     */
    @Test
    public void testSortInMemoryLooksOnlyAtTheRange() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text) WITH memtable = 'skiplist'");
        createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "'");
        List<String> ids = IntStream.range(0, 8000).mapToObj(i -> "k" + i).sorted(Comparator.comparing(this::token)).collect(Collectors.toList());
        for (String id : ids)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, "{\"n\": " + id.hashCode() + '}');

        Token.KeyBound before = currentTableMetadata().partitioner.getToken(ByteBufferUtil.bytes(ids.get(999))).maxKeyBound();
        Token.KeyBound last = currentTableMetadata().partitioner.getToken(ByteBufferUtil.bytes(ids.get(1004))).maxKeyBound();
        JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
        try (JsonIndexView view = group.view(new Range<>(before, last)))
        {
            List<Integer> places = new ArrayList<>();
            for (SortedSearch.Hit hit : view.memory().page("n", false, List.of(), null, 20, steps -> {}))
                places.add(ids.indexOf(ByteBufferUtil.string(view.shards().get(hit.input).documents.key(hit.row).getKey())));
            assertThat(places).containsExactlyInAnyOrder(1000, 1001, 1002, 1003, 1004);
        }
    }

    private long token(String id)
    {
        return currentTableMetadata().partitioner.getToken(ByteBufferUtil.bytes(id)).getLongValue();
    }

    private List<String> found(String index, String expression, String range)
    {
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : executeSearch("SELECT id FROM %s WHERE expr(" + index + ", '{" + expression + "}')" + range))
            ids.add(row.getString("id"));
        return ids;
    }

    /**
     * The index has no key for a whole object, so its members are looked for and the document decides.
     */
    @Test
    public void testFilterByWholeObjectsAndArrays()
    {
        createTableWithIndex();
        String members = "\"a\": 1, \"b\": {\"c\": [1, 2]}, \"d\": 4, \"e\": 5, \"f\": 6, \"g\": 7, \"h\": 8, \"i\": 9, \"j\": ";
        JsonTableModel model = new JsonTableModel();
        String[] values = { "{" + members + "10}", "{" + members + "11}", "{\"a\": 1}", "{\"a\": 1, \"z\": 2}", "{}", "[]", "[1]", "[1, 2]", "[2, 1]", "[{\"a\": 1}, 5]", "[{}]", "[[]]", "null", "1" };
        long timestamp = 1000;
        for (int round = 0; round < 2; round++)
        {
            for (int i = 0; i < values.length; i++)
            {
                Write write = Write.updateDoc("k" + round + i, "{\"x\": " + values[i] + '}', ++timestamp);
                execute(write.cql, write.values);
                model.apply(write);
            }
            if (round == 0)
                flush();
        }
        for (String value : values)
        {
            for (String operator : new String[]{ "$eq", "$ne", "$in", "$nin", "$all" })
            {
                String filter = "{\"x\": {\"" + operator + "\": " + (operator.equals("$eq") || operator.equals("$ne") ? value : "[" + value + ", 1]") + "}}";
                Query query = new Query(filter, null, 0);
                JsonTableModel.assertSameRows(filter, model.select(query), select(query, 100));
                query = new Query(filter, new SortOrder("x", false), 0);
                JsonTableModel.assertSameRows(filter + " sorted", model.select(query), select(query, 5));
            }
        }
    }

    /**
     * A thread that reads has little room on its stack.
     */
    @Test
    public void testDeepestFilters()
    {
        createTableWithIndex();
        JsonTableModel model = new JsonTableModel();
        for (int i = 0; i < 6; i++)
        {
            write(Write.updateDoc("k" + i, "{\"price\": " + i + ", \"x\": " + nested(i < 3 ? 14 : 3, Integer.toString(i % 3)) + '}', i), model);
            if (i == 3)
                flush();
        }
        List<String> filters = new ArrayList<>();
        for (int levels : new int[]{ 3, 14, 101, 990 })
        {
            for (String end : new String[]{ "1", "{}", "[]" })
            {
                for (String operator : new String[]{ "$eq", "$ne", "$in", "$nin", "$all" })
                {
                    String value = nested(levels, end);
                    filters.add("{\"x\": {\"" + operator + "\": " + (operator.length() == 3 && !operator.equals("$in") ? value : '[' + value + ']') + "}}");
                }
            }
        }
        for (String filter : filters)
        {
            for (SortOrder sort : new SortOrder[]{ null, new SortOrder("price", true) })
            {
                Query query = new Query(filter, sort, 0);
                JsonTableModel.assertSameRows(filter.length() < 200 ? filter : filter.substring(0, 60) + "... of " + filter.length(), model.select(query), select(query, 5));
            }
        }

        SortOrder byPrice = new SortOrder("price", false);
        // more groups are refused
        assertThat(ids(new Query("{\"$or\": [{\"price\": 1}, ".repeat(16) + "{\"price\": 2}" + "]}".repeat(16), byPrice, 0), 5)).containsExactly("k1", "k2");
        assertThat(ids(new Query("{\"$and\": [{\"price\": {\"$gt\": 1}}, ".repeat(16) + "{\"price\": 2}" + "]}".repeat(16), byPrice, 0), 5)).containsExactly("k2");
        assertThat(ids(new Query("{\"$not\": ".repeat(15) + "{\"price\": 2}" + "}".repeat(15), byPrice, 0), 5)).containsExactly("k0", "k1", "k3", "k4", "k5");
    }

    private static String nested(int levels, String end)
    {
        return "{\"a\": ".repeat(levels) + end + "}".repeat(levels);
    }

    @Test
    public void testCutFirstPathWhenTheWalkStops()
    {
        createTableWithIndex();
        String prefix = "x".repeat(140);
        JsonTableModel model = new JsonTableModel();
        for (int i = 0; i < 100; i++)
        {
            String name = (i < 10 ? "a" : "b") + prefix + i % 3;
            Write write = Write.insert("k" + i, "{\"name\":\"" + name + "\",\"n\":" + i + '}', null, 1000 + i);
            execute(write.cql, write.values);
            model.apply(write);
        }
        flush();
        Write newer = Write.updateDoc("k2", "{\"name\":\"b" + prefix + "0\",\"n\":200}", 2000);
        execute(newer.cql, newer.values);
        model.apply(newer);
        Query query = new Query("{\"n\":{\"$gte\":0}}", JsonTableModel.byFields("\"name\":1,\"n\":-1"), 0);
        for (long tests : new long[]{ 0, 15, -1 })
        {
            SortedSearch.testsOfWalk = tests;
            try
            {
                JsonTableModel.assertSameRows(query.toString(), model.select(query), select(query, 17));
            }
            finally
            {
                SortedSearch.testsOfWalk = -1;
            }
        }
    }

    @Test
    public void testMissingAndNullTogether()
    {
        createTableWithIndex();
        String prefix = "x".repeat(150);
        insert("e", "{\"price\": []}");
        insert("y", "{\"price\": \"" + prefix + "b\"}");
        insert("b", "{\"price\": null}");
        insert("c", "{}");
        insert("low", "{\"price\": 1}");
        flush();
        insert("f", "{\"price\": {}}");
        insert("z", "{\"price\": \"" + prefix + "a\"}");
        insert("a", "{}");
        insert("d", "{\"price\": null}");
        insert("high", "{\"price\": 2}");
        SortOrder last = JsonTableModel.byFields("\"price\": {\"missing\": \"_last\"}, \"$key.id\": 1");
        SortOrder first = JsonTableModel.byFields("\"price\": {\"order\": \"desc\", \"missing\": \"_first\"}, \"$key.id\": -1");
        for (int i = 0; i < 3; i++)
        {
            assertThat(ids(last, 1)).containsExactly("low", "high", "z", "y", "a", "b", "c", "d", "e", "f");
            assertThat(ids(first, 1)).containsExactly("f", "e", "d", "c", "b", "a", "y", "z", "high", "low");
            assertThat(ids(new Query("{\"price\": {\"$exists\": true}}", first, 0), 2)).containsExactly("f", "e", "d", "b", "y", "z", "high", "low");
            assertThat(ids(new Query("{\"price\": {\"$gte\": 1}}", last, 0), 1)).containsExactly("low", "high");
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testPriceThenKey()
    {
        createTableWithIndex();
        String prefix = "long".repeat(100);
        insert(prefix + "b", "{\"price\": 1, \"last\": 0}");
        insert("z", "{\"price\": 0}");
        insert("c", "{\"price\": 1}");
        flush();
        insert(prefix + "a", "{\"price\": 1, \"last\": 1}");
        insert("a", "{\"price\": 1}");
        SortOrder order = JsonTableModel.byFields("\"price\": 1, \"$key.id\": 1, \"last\": 1");
        for (int i = 0; i < 3; i++)
        {
            assertThat(ids(order, 1)).containsExactly("z", "a", "c", prefix + "a", prefix + "b");
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
        String first = "expr(" + index + ", '{\"sort\": {\"$key.id\": 1}}')";
        assertRefused(first, "sort.$key.id");
        assertThatThrownBy(() -> executeSearch("SELECT id FROM %s WHERE " + first)).hasMessageContaining("starts with a partition key column");
        for (String unknown : new String[]{ "missing", "note" })
            assertThatThrownBy(() -> executeSearch("SELECT id FROM %s WHERE " + first.replace("$key.id", "$key." + unknown))).hasMessageContaining("Unknown key column");
        assertRefused(first.replace("$key.id", "$key.missing"), "sort.$key.missing");
        assertRefused(first.replace("$key.id", "$key.note"), "sort.$key.note");
        assertRefused(first.replace("\"$key.id\": 1", "\"$key.id\": 1, \"$key.id\": -1"), "Duplicate member name");
    }

    @Test
    public void testTupleKeyWithNullAndEmptyComponents()
    {
        createTable("CREATE TABLE %s (k frozen<tuple<int, int, int>> PRIMARY KEY, id int, doc text)");
        disableCompaction();
        createJsonIndex();
        execute("INSERT INTO %s (k, id, doc) VALUES ((1, null, 2), 0, '{\"price\":1,\"n\":0}')");
        flush();
        execute("INSERT INTO %s (k, id, doc) VALUES ((1, blobAsInt(0x), 2), 1, '{\"price\":1,\"n\":1}')");
        flush();
        // The two keys tie in byte-comparable order, so the third field decides.
        for (int direction : new int[]{ 1, -1 })
        {
            String sort = "{\"sort\":{\"price\":1,\"$key.k\":" + direction + ",\"n\":1}}";
            String select = "SELECT id FROM %s WHERE expr(" + index + ", '" + sort + "')";
            assertThat(searchRows(select, 1)).extracting(row -> row.getInt("id")).containsExactly(0, 1);
        }
    }

    @Test
    public void testSortByPartsOfPartitionKey() throws Throwable
    {
        String older = "ff000000-0000-1000-8000-000000000001";
        String newer = "00000000-0001-1000-8000-000000000001";
        for (String[] pair : new String[][]{ { "uuid", older, "00000000-0000-4000-8000-000000000001" },
                                             { "timeuuid", older, newer }, { "inet", "'10.0.0.2'", "'10.0.0.11'" },
                                             { "decimal", "-10.20", "-2.5" }, { "varint", "-1", "9223372036854775808" },
                                             { "text", "''", "'x'" } })
        {
            createTable("CREATE TABLE %s (tenant text, k " + pair[0] + ", id int, doc text, PRIMARY KEY ((tenant, k)))");
            disableCompaction();
            createJsonIndex();
            for (int i = 0; i < 4; i++)
            {
                execute("INSERT INTO %s (tenant, k, id, doc) VALUES (?, " + pair[1 + i % 2] + ", ?, '{\"price\":1}')", i < 2 ? "b" : "a", i);
                if (i == 1)
                    flush();
            }
            String sort = "{\"sort\":{\"price\":1,\"$key.k\":1,\"$key.tenant\":-1}}";
            String select = "SELECT id FROM %s WHERE expr(" + index + ", '" + sort + "')";
            beforeAndAfterFlush(() -> assertThat(searchRows(select, 1)).extracting(row -> row.getInt("id")).containsExactly(0, 2, 1, 3));
        }
    }

    @Test
    public void testMissingValuesAndContainers()
    {
        String[] values = { "", "null", "{}", "{\"x\":1}", "[]", "[1,2]", "1", "2", "\"a\"", "true" };
        for (int count : new int[]{ values.length, 350 })
        {
            createTableWithIndex();
            JsonTableModel model = new JsonTableModel();
            for (int i = 0; i < count + 6; i++)
            {
                String value = values[i % values.length];
                String doc = "{\"group\":1,\"n\":" + i + (value.isEmpty() ? "" : ",\"price\":" + value) + '}';
                Write write = Write.insert("k" + i, doc, null, 1000 + i);
                execute(write.cql, write.values);
                model.apply(write);
                if (i + 1 == count)
                {
                    checkMissingValues(model);
                    flush();
                    checkMissingValues(model);
                }
            }
            flush();
            checkMissingValues(model);
            compact();
            checkMissingValues(model);
        }
    }

    private void checkMissingValues(JsonTableModel model)
    {
        for (String direction : List.of("asc", "desc"))
        {
            for (String missing : List.of("_first", "_last"))
            {
                String price = "\"price\":{\"order\":\"" + direction + "\",\"missing\":\"" + missing + "\"}";
                for (String fields : List.of(price, "\"group\":1," + price + ",\"n\":-1"))
                {
                    for (String filter : new String[]{ null, "{\"n\":{\"$lt\":9}}", "{\"price\":{\"$gte\":2}}" })
                    {
                        Query query = new Query(filter, JsonTableModel.byFields(fields), 0);
                        List<Row> expected = model.select(query);
                        for (int size : new int[]{ 1, 2, 5000 })
                            JsonTableModel.assertSameRows(query + ", pages of " + size, expected, select(query, size));
                    }
                }
            }
        }
    }

    @Test
    public void testManyEqualPrices()
    {
        createTableWithIndex();
        Random random = new Random(89);
        JsonTableModel model = new JsonTableModel();
        for (int i = 0; i < 400; i++)
        {
            Write write = Write.insert("k" + i, "{\"price\": " + random.nextInt(3) + "}", null, 1000 + i);
            model.apply(write);
            execute(write.cql, write.values);
            if (i % 90 == 89)
                flush();
        }
        for (int i = 0; i < 6; i++)
        {
            SortOrder sort = JsonTableModel.byFields("\"price\": 1, \"$key.id\": " + (i % 2 == 0 ? -1 : 1));
            Query query = new Query(i % 3 == 0 ? "{\"price\": 2}" : null, sort, 0);
            JsonTableModel.assertSameRows(query.toString(), model.select(query), select(query, i == 0 ? 1 : 1 + random.nextInt(50)));
            if (i == 2)
                compact();
        }
    }

    @Test
    public void testOrderOfSeveralPaths()
    {
        createTableWithIndex();
        String start = "x".repeat(140);
        insert("cheap", "{\"price\": 1, \"name\": \"ab\"}");
        insert("first", "{\"price\": 2, \"name\": \"" + start + "a\"}");
        insert("missing", "{\"price\": 2}");
        flush();
        insert("last", "{\"price\": 2, \"name\": \"" + start + "b\"}");
        insert("null", "{\"price\": 2, \"name\": null}");
        insert("prefix", "{\"price\": 1, \"name\": \"a\"}");
        Query query = new Query(null, JsonTableModel.byFields("\"price\": 1, \"name\": -1"), 0);
        for (int i = 0; i < 3; i++)
        {
            assertThat(ids(query, 1)).containsExactly("cheap", "prefix", "last", "first", "null", "missing");
            if (i == 0)
                flush();
            else if (i == 1)
                compact();
        }
    }

    @Test
    public void testSeveralPathsAndPages()
    {
        createTableWithIndex();
        Random random = new Random(107);
        JsonTableModel model = new JsonTableModel();
        for (int i = 0; i < 180; i++)
        {
            Write write = RandomJsonTable.withSeveralFields(random, i);
            execute(write.cql, write.values);
            model.apply(write);
            if (i % 50 == 49)
                flush();
        }
        for (int i = 0; i < 12; i++)
        {
            if (i == 6)
                compact();
            Query query = RandomJsonTable.severalFields(random);
            int size = i == 0 ? 1 : i == 1 ? 50 : 1 + random.nextInt(50);
            JsonTableModel.assertSameRows(query.toString(), model.select(query), select(query, size));
        }
        for (String direction : List.of("asc", "desc"))
        {
            for (String missing : List.of("_first", "_last"))
            {
                String value = "\"value\": {\"order\": \"" + direction + "\", \"missing\": \"" + missing + "\"}";
                for (String fields : List.of(value, value + ", \"number\": -1", "\"group\": 1, " + value + ", \"number\": -1"))
                {
                    Query query = new Query("{\"number\": {\"$gte\": 7500}}", JsonTableModel.byFields(fields), 0);
                    for (long tests : new long[]{ 0, 30, -1 })
                    {
                        SortedSearch.testsOfWalk = tests;
                        try
                        {
                            JsonTableModel.assertSameRows(query.toString(), model.select(query), select(query, 7));
                        }
                        finally
                        {
                            SortedSearch.testsOfWalk = -1;
                        }
                    }
                }
            }
        }
        Query few = new Query("{\"number\": {\"$gte\": 9300}}", JsonTableModel.byFields("\"group\": -1, \"value\": 1"), 0);
        for (long tests : new long[]{ 0, 30, -1 })
        {
            SortedSearch.testsOfWalk = tests;
            try
            {
                JsonTableModel.assertSameRows(few.toString(), model.select(few), select(few, 1));
            }
            finally
            {
                SortedSearch.testsOfWalk = -1;
            }
        }

        Query ties = new Query(null, JsonTableModel.byFields("\"group\": 1, \"value\": -1"), 0);
        List<Row> expected = model.select(ties);
        var page = executeNetWithPaging(ties.cql(index), 7);
        List<Row> actual = new ArrayList<>();
        for (com.datastax.driver.core.Row row : page)
        {
            actual.add(new Row(row.getString(0), row.getString(1), row.getString(2)));
            if (actual.size() == 7)
            {
                Write delete = Write.deleteRow(expected.get(30).id, 5000);
                Write update = Write.updateDoc(expected.get(70).id, "{\"group\": 4}", 5001);
                for (Write write : List.of(delete, update))
                {
                    execute(write.cql, write.values);
                    model.apply(write);
                }
                flush();
                compact();
            }
        }
        JsonTableModel.assertSameRows(ties.toString(), model.select(ties), actual);
    }

    @Test
    public void testEightLongFields()
    {
        createTableWithIndex();
        String prefix = "\\u0000".repeat(255);
        List<String> paths = new ArrayList<>();
        List<String> fields = new ArrayList<>();
        for (int i = 0; i < 8; i++)
        {
            paths.add("\"v" + i + "\": " + (i % 2 == 0 ? 1 : -1));
            fields.add("\"v" + i + "\": \"" + prefix + (i == 7 ? "%s" : "a") + "\"");
        }
        String doc = "{" + String.join(", ", fields) + "}";
        insert("first", String.format(doc, "b"));
        flush();
        insert("second", String.format(doc, "a"));
        Query query = new Query(null, JsonTableModel.byFields(String.join(", ", paths)), 0);
        assertThat(ids(query, 1)).containsExactly("first", "second");
    }

    /**
     * The keys of a segment have 128 bytes of a string, and 256 count for the order.
     */
    @Test
    public void testSortOfLongStrings()
    {
        createTableWithIndex();
        List<String> texts = new ArrayList<>();
        for (int length : new int[]{ 127, 128, 129, 200, 255, 256, 257, 300 })
        {
            for (String end : new String[]{ "", "a", "b" })
                texts.add("x".repeat(length) + end);
        }
        for (int i = 0; i < 40; i++)
            texts.add("x".repeat(140) + (char) ('a' + i % 7) + (char) ('a' + i % 5));
        Random random = new Random(1);
        JsonTableModel model = new JsonTableModel();
        long timestamp = 1000;
        for (int round = 0; round < 4; round++)
        {
            for (int i = 0; i < 60; i++)
            {
                String text = texts.get(random.nextInt(texts.size()));
                Write write = Write.updateDoc("k" + random.nextInt(80), "{\"price\": \"" + text + "\"}", ++timestamp);
                execute(write.cql, write.values);
                model.apply(write);
            }
            for (boolean isDescending : new boolean[]{ false, true })
            {
                for (int pageSize : new int[]{ 1, 7, 100 })
                {
                    Query query = new Query(null, new SortOrder("price", isDescending), 0);
                    JsonTableModel.assertSameRows("round " + round + ", pages of " + pageSize + ", " + query, model.select(query), select(query, pageSize));
                }
            }
            if (round == 2)
                compact();
            else
                flush();
        }
    }

    @Test
    public void testTargetThatIsNoColumn()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        assertThatThrownBy(() -> JsonIndex.validateOptions(Map.of("target", "other"), currentTableMetadata()))
        .isInstanceOf(InvalidRequestException.class).hasMessage("Failed to retrieve target column for: other");
    }

    @Test
    public void testTruncateAndDrop()
    {
        createTableWithIndex();
        SortOrder byPrice = new SortOrder("price", false);
        for (int round = 0; round < 3; round++)
        {
            execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"price\": 2}')");
            flush();
            execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"price\": 1}')");
            assertThat(ids(byPrice, 5)).containsExactly("b", "a");
            if (round == 0)
            {
                execute("TRUNCATE %s");
                assertThat(ids(byPrice, 5)).isEmpty();
                continue;
            }
            String index = getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next().getIndexMetadata().name;
            assertThat(segments()).isNotEmpty();
            dropIndex("DROP INDEX %s." + index);
            assertThat(segments()).isEmpty();
            createIndex("CREATE CUSTOM INDEX " + index + " ON %s (doc) USING '" + indexClass() + '\'');
            assertThat(ids(byPrice, 5)).containsExactly("b", "a");
        }
    }

    /**
     * The start of a node lists the tables whose indexes should be replaced by those of SAI.
     */
    @Test
    public void testNoAdviceAtTheStart() throws Exception
    {
        createTableWithIndex();
        String withJsonIndex = KEYSPACE + '.' + currentTable();
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        createIndex("CREATE INDEX ON %s (note) USING 'legacy_local_table'");
        Logger logger = (Logger) LoggerFactory.getLogger(StartupChecks.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            StartupChecks.checkTableSettings.execute(new StartupChecksOptions());
        }
        finally
        {
            logger.detachAppender(appender);
        }
        List<String> advice = appender.list.stream().map(ILoggingEvent::getFormattedMessage).filter(message -> message.contains("non-SAI indexes")).collect(Collectors.toList());
        assertThat(advice).hasSize(1);
        assertThat(advice.get(0)).contains(KEYSPACE + '.' + currentTable()).doesNotContain(withJsonIndex);
    }

    @Test
    public void testExpiredSSTableIsDroppedWithoutReading() throws Throwable
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS + " WITH gc_grace_seconds = 0 AND compaction = {'class': 'TimeWindowCompactionStrategy', " +
                    "'compaction_window_size': 1, 'compaction_window_unit': 'MINUTES', 'expired_sstable_check_frequency_seconds': 1}");
        disableCompaction();
        createJsonIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"price\": 2}') USING TTL 1");
        flush();
        long end = table.getLiveSSTables().iterator().next().getMaxLocalDeletionTime();
        waitForAssert(() -> assertThat(FBUtilities.nowInSeconds()).isGreaterThan(end), 30, TimeUnit.SECONDS);

        Injections.Counter scans = Injections.newCounter("scans")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(SSTableReader.class).onMethod("getScanner()"))
                                             .build();
        Injections.inject(scans);
        compact();
        assertThat(table.getLiveSSTables()).isEmpty();
        assertThat(scans.get()).isZero();
    }

    /**
     * Only the next ones of the rows in memory are put in order.
     */
    @Test
    public void testRowsInMemoryInTheOrderOfTheTable()
    {
        createTableWithIndex();
        int rows = 3000;
        for (int round = 0; round < 2; round++)
        {
            // the second time with a part of them on disk
            for (int i = 0; i < rows; i++)
            {
                if (round == 0 || i % 4 == 0)
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"n\": " + i % 3 + ", \"round\": " + round + '}');
            }
            List<String> all = new ArrayList<>();
            executeNet("SELECT id FROM %s").forEach(row -> all.add(row.getString("id")));
            assertThat(all).hasSize(rows);
            List<String> some = new ArrayList<>(all);
            some.removeIf(id -> Integer.parseInt(id.substring(1)) % 3 != 1);
            for (int pageSize : new int[]{ 1, 31, 32, 33, 5000 })
            {
                assertThat(ids(new Query(null, null, 0), pageSize)).isEqualTo(all);
                assertThat(ids(new Query("{\"n\": 1}", null, 0), pageSize)).isEqualTo(some);
            }
            flush();
        }
    }

    /**
     * Rows that are rewritten without a move have two entries at the same place, between which the entries that are searched for at once
     * can end.
     */
    @Test
    public void testRowsRewrittenAtTheirPlace()
    {
        for (int rowsNotRewritten = 0; rowsNotRewritten < 4; rowsNotRewritten++)
        {
            createTableWithIndex();
            JsonTableModel model = new JsonTableModel();
            long timestamp = 0;
            for (int round = 0; round < 2; round++)
            {
                for (int i = round * rowsNotRewritten; i < 60; i++)
                {
                    // one row does move
                    Write write = Write.updateDoc("k" + i, i == 30 && round == 1 ? "{\"price\": 1}" : "{\"n\": " + round + '}', ++timestamp);
                    execute(write.cql, write.values);
                    model.apply(write);
                }
                flush();
            }
            for (int i = 0; i < 3; i++)
            {
                Query query = new Query(null, new SortOrder("price", i == 1), 0);
                JsonTableModel.assertSameRows(rowsNotRewritten + " rows not rewritten, query " + i, model.select(query), select(query, 5000));
            }
        }
    }

    /**
     * Each SSTable has the rows of its time, some of which replace or delete those of others. The last rows are in memory. The walk in the order of the path is given up at any
     * place, also among the documents that lack the path.
     */
    @Test
    public void testSortedPagesOverManySSTables()
    {
        String[] words = { "ant", "bee", "cat", "dog", "elk" };
        // of so many rows one lacks the price, or all but one
        int[] lacking = { 200, 15, 2, -20 };
        for (int seed = 0; seed < 8; seed++)
        {
            Random random = new Random(seed);
            int share = lacking[seed % lacking.length];
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
            disableCompaction();
            String json = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'text'}");
            // created, price or null, kind and text of each row
            Map<String, Object[]> rows = new HashMap<>();
            int written = 0;
            for (int sstable = 0; sstable < 10; sstable++)
            {
                for (int i = 20 + random.nextInt(random.nextBoolean() ? 50 : 500); i > 0; i--)
                {
                    boolean isNew = rows.isEmpty() || random.nextInt(8) > 0;
                    String id = "k" + (isNew ? written++ : random.nextInt(written));
                    if (!isNew && random.nextBoolean())
                    {
                        execute("DELETE FROM %s WHERE id = ?", id);
                        rows.remove(id);
                        continue;
                    }
                    Integer price = random.nextInt(Math.abs(share)) == 0 == share > 0 ? null : random.nextInt(12);
                    Object[] row = { 10 * written + random.nextInt(100), price, random.nextInt(40), words[random.nextInt(5)] + ' ' + words[random.nextInt(5)] + ' ' + words[random.nextInt(5)] };
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id,
                            "{\"created\": " + row[0] + (price == null ? "" : ", \"price\": " + price) + ", \"kind\": " + row[2] + ", \"name\": \"n" + row[2] + "\", \"text\": \"" + row[3] + "\"}");
                    rows.put(id, row);
                }
                if (sstable < 9)
                    flush();
            }

            Map<String, Predicate<Object[]>> filters = new LinkedHashMap<>();
            filters.put("{\"kind\": 3}", row -> (int) row[2] == 3);
            filters.put("{\"kind\": {\"$in\": [" + IntStream.range(0, 25).mapToObj(Integer::toString).collect(Collectors.joining(", ")) + "]}}", row -> (int) row[2] < 25);
            filters.put("{\"text\": {\"$match\": \"ant bee\"}}", row -> ((String) row[3]).contains("ant") && ((String) row[3]).contains("bee"));
            filters.put("{\"text\": {\"$match\": \"cat\"}, \"kind\": {\"$lt\": 5}}", row -> ((String) row[3]).contains("cat") && (int) row[2] < 5);
            filters.put("{\"name\": {\"$like\": \"n1%\"}}", row -> ("n" + row[2]).startsWith("n1"));
            for (Map.Entry<String, Predicate<Object[]>> filter : filters.entrySet())
            {
                for (int path = 0; path < 2; path++)
                {
                    for (boolean isDescending : new boolean[]{ false, true })
                    {
                        int column = path;
                        Comparator<String> byValue = Comparator.comparing(id -> (Integer) rows.get(id)[column], Comparator.nullsFirst(Comparator.naturalOrder()));
                        List<String> expected = rows.keySet().stream().filter(id -> filter.getValue().test(rows.get(id)))
                                                    .sorted((isDescending ? byValue.reversed() : byValue).thenComparing(this::token)).collect(Collectors.toList());
                        for (int pageSize : new int[]{ 1, 10, 5000 })
                        {
                            int limit = pageSize == 1 ? 40 : 5000;
                            String query = "SELECT id FROM %s WHERE expr(" + json + ", '{\"filter\": " + filter.getKey().replace("%", "%%") + ", \"sort\": {\"" + (path == 0 ? "created" : "price")
                                           + "\": " + (isDescending ? -1 : 1) + "}}') LIMIT " + limit;
                            List<String> found = new ArrayList<>();
                            long tests = random.nextInt(4) == 0 ? -1 : random.nextInt(1 << random.nextInt(12));
                            SortedSearch.testsOfWalk = tests;
                            try
                            {
                                searchRows(query, pageSize).forEach(row -> found.add(row.getString("id")));
                            }
                            finally
                            {
                                SortedSearch.testsOfWalk = -1;
                            }
                            assertThat(found).as("seed %d, pages of %d, %d tests of the walk, %s", seed, pageSize, tests, query).isEqualTo(expected.subList(0, Math.min(limit, expected.size())));
                        }
                    }
                }
            }
        }
    }

    /**
     * What a compaction makes of the segments of its sstables has the same bytes as a segment made from the rows.
     */
    @Test
    public void testCompactionMakesTheSegmentOfTheRows() throws Exception
    {
        checkCompactionMakesTheSegmentOfTheRows();
    }

    /**
     * The compaction goes on without a segment, and searches fail until there is one.
     */
    @Test
    public void testMoreRowsThanASegmentCanNumber()
    {
        createTableWithIndex();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        for (int i = 0; i < 200; i++)
        {
            insert("k" + i, "{\"price\": " + i + '}');
            if (i % 100 == 99)
                flush();
        }
        int limit = SSTableSegmentWriter.maxRows;
        SSTableSegmentWriter.maxRows = 150;
        try
        {
            compact();
            SSTableReader compacted = Iterables.getOnlyElement(table.getLiveSSTables());
            assertThatThrownBy(() -> executeNet("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\":{\"price\":7}}')")).isInstanceOf(ReadFailureException.class);
            assertThatThrownBy(() -> table.indexManager.rebuildIndexesBlocking(Collections.singleton(index)))
            .hasStackTraceContaining(compacted.descriptor + " can't have a segment").hasStackTraceContaining("more than 150 rows");
        }
        finally
        {
            SSTableSegmentWriter.maxRows = limit;
        }
        table.indexManager.rebuildIndexesBlocking(Collections.singleton(index));
        assertThat(ids("{\"price\": 7}", null)).containsExactly("k7");
    }

    /**
     * The sstables that a compaction writes can have more rows together than one pass over the sources can number.
     */
    @Test
    public void testCompactionWithSeveralPassesOverTheSources() throws Exception
    {
        int limit = OperationSegments.maxRowsOfAPass;
        int textLimit = OperationSegments.textOutputsOfAPass;
        // each of the four sstables has about 500 rows
        for (int[] limits : new int[][]{ { 1, textLimit }, { 700, textLimit }, { 1200, textLimit }, { limit, 1 }, { limit, 3 } })
        {
            int maxRows = limits[0];
            createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS + " WITH compaction = {'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4', 'min_sstable_size': '0B'}");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
            for (int i = 0; i < 2000; i++)
            {
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"price\": " + i % 70 + ", \"title\": \"shoe" + i % 90 + " of " + i + "\"}");
                if (i % 1000 == 999)
                    flush();
            }
            OperationSegments.maxRowsOfAPass = maxRows;
            OperationSegments.textOutputsOfAPass = limits[1];
            try
            {
                compact();
            }
            finally
            {
                OperationSegments.maxRowsOfAPass = limit;
                OperationSegments.textOutputsOfAPass = textLimit;
            }
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(4);
            assertSameSegmentsWhenRebuilt("passes of " + maxRows + " rows, texts of " + limits[1] + " sstables");
        }
    }

    /**
     * What a segment remembers of them stays right when they get the path, get another value or are deleted.
     */
    @Test
    public void testDocumentsWithoutThePathAreFoundInTheBackground()
    {
        long maxRows = SortedSearch.maxRowsWithUnknownPath;
        SortedSearch.maxRowsWithUnknownPath = 0;
        try
        {
            createTableWithIndex();
            JsonTableModel model = new JsonTableModel();
            // enough for a search that goes through the values in their order
            for (int i = 0; i < 6000; i++)
                write(Write.updateDoc("k" + i, "{\"kind\": " + i % 2 + (i % 1000 == 0 ? "" : ", \"price\": " + i) + '}', i), model);
            flush();
            assertThat(needsUnknownRows()).isTrue();
            assertSameRowsInBothOrders("before", model, 20);
            Util.spinAssertEquals(false, this::needsUnknownRows, 60);
            assertSameRowsInBothOrders("remembered", model, 20);

            write(Write.updateDoc("k0", "{\"kind\": 0, \"price\": 3000}", 10_000), model);
            write(Write.updateDoc("k1000", "{\"kind\": 1}", 10_000), model);
            write(Write.deleteRow("k2000", 10_000), model);
            write(Write.updateDoc("k3000", "{\"kind\": 0, \"n\": 1}", 10_000), model);
            write(Write.updateDoc("k4", "{\"kind\": 0}", 10_000), model);
            for (String state : new String[]{ "in the memtable", "flushed", "compacted" })
            {
                for (int pageSize : new int[]{ 1, 20 })
                    assertSameRowsInBothOrders(state, model, pageSize);
                if (state.equals("in the memtable"))
                    flush();
                else
                    compact();
            }
        }
        finally
        {
            SortedSearch.maxRowsWithUnknownPath = maxRows;
        }
    }

    private void write(Write write, JsonTableModel model)
    {
        execute(write.cql, write.values);
        model.apply(write);
    }

    private void assertSameRowsInBothOrders(String message, JsonTableModel model, int pageSize)
    {
        for (boolean isDescending : new boolean[]{ false, true })
        {
            Query query = new Query("{\"kind\": 0}", new SortOrder("price", isDescending), 0);
            JsonTableModel.assertSameRows(message + ", pages of " + pageSize + ", " + query, model.select(query), select(query, pageSize));
        }
    }

    private boolean needsUnknownRows()
    {
        JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
        try (JsonIndexView view = group.view(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange()))
        {
            List<SortedSearch.Input> inputs = new ArrayList<>();
            for (JsonIndexView.Segment segment : view.segments())
                inputs.add(new SortedSearch.Input(segment.segment.segment, segment, segment.token(0)));
            JsonValue kind = DocumentParser.parse(ByteBufferUtil.bytes("{\"kind\": 0}"), 100, 100).root().get("kind");
            SortedSearch search = new SortedSearch(inputs, "price", false, Collections.singletonList(SegmentCondition.anyOf("kind", kind)), null, 20);
            search.search();
            return !search.unknownRows().isEmpty();
        }
        catch (IOException | InvalidJsonException e)
        {
            throw new AssertionError(e);
        }
    }


    protected List<String> ids(SortOrder sort, int pageSize)
    {
        return ids(new Query(null, sort, 0), pageSize);
    }

    private List<String> ids(Query query, int pageSize)
    {
        List<String> ids = new ArrayList<>();
        for (Row row : select(query, pageSize))
            ids.add(row.id);
        return ids;
    }
}
