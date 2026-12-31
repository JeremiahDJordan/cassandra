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
package org.apache.cassandra.cql3.validation.operations;

import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import com.datastax.driver.core.ExecutionInfo;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

/**
 * Tests the counts of {@code SELECT FACET(...)} and {@code FACET BY}.
 */
public class SelectFacetTest extends CQLTester
{
    @Test
    public void testAnnOptionsWithoutOrdering() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, brand text)");
        String select = "SELECT FACET(brand) FROM %s WITH ann_options = ";
        String error = "ANN options specified without ORDER BY ... ANN OF ...";
        assertInvalidMessageNet(error, select + "{'rerank_k': 10}");
        assertThatThrownBy(() -> executeNet(sessionNet().prepare(formatQuery(select + "{'rerank_k': ?}")).bind(10)))
        .isInstanceOf(InvalidQueryException.class).hasMessageContaining(error);
        assertThatThrownBy(() -> executeNet(sessionNet().prepare(formatQuery(select + "{'use_pruning': ?}")).bind(true)))
        .isInstanceOf(InvalidQueryException.class).hasMessageContaining(error);
    }

    @Test
    public void testFieldFacets() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, brand text, price int, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, brand, price) VALUES (1, 1, 'acme', 10)");
        execute("INSERT INTO %s (k, c, brand, price) VALUES (1, 2, 'acme', 20)");
        execute("INSERT INTO %s (k, c, brand, price) VALUES (1, 3, 'zeta', 10)");
        execute("INSERT INTO %s (k, c, brand, price) VALUES (2, 1, 'beta', 30)");
        execute("INSERT INTO %s (k, c, price) VALUES (2, 2, 10)");
        execute("INSERT INTO %s (k, c, price) VALUES (2, 3, 5)");
        execute("INSERT INTO %s (k, c, brand) VALUES (3, 1, '')");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT FACET(brand) FROM %s"),
                       row("brand", "acme", 2L),
                       row("brand", "", 1L),
                       row("brand", "beta", 1L),
                       row("brand", "zeta", 1L),
                       row("brand", null, 2L));

            // several facets in one request, in both forms
            Object[][] both = { row("price", "10", 2L), row("price", "20", 1L), row("b", "acme", 2L), row("b", "zeta", 1L) };
            assertRows(execute("SELECT FACET(price, brand AS b) FROM %s WHERE k = 1"), both);
            assertRows(execute("SELECT FACET(price), FACET(brand AS b) FROM %s WHERE k = 1"), both);

            // the values are ordered as numbers
            assertRows(execute("SELECT FACET(price) FROM %s WHERE k = 2"),
                       row("price", "5", 1L),
                       row("price", "10", 1L),
                       row("price", "30", 1L));

            assertRows(execute("SELECT FACET(brand) FROM %s WHERE price = 10 ALLOW FILTERING"),
                       row("brand", "acme", 1L),
                       row("brand", "zeta", 1L),
                       row("brand", null, 1L));

            // TOP leaves the bucket of the rows without a value
            assertRows(execute("SELECT FACET(brand TOP 1) FROM %s"), row("brand", "acme", 2L), row("brand", null, 2L));
            assertRows(execute("SELECT FACET(brand TOP ?) FROM %s", 1), row("brand", "acme", 2L), row("brand", null, 2L));
            assertRows(execute("SELECT FACET(brand TOP ?) FROM %s WHERE k = 3", unset()), row("brand", "", 1L));

            // LIMIT is on the rows of the result, which are the buckets
            assertRows(execute("SELECT FACET(brand, price) FROM %s WHERE k = 1 LIMIT 3"),
                       row("brand", "acme", 2L),
                       row("brand", "zeta", 1L),
                       row("price", "10", 2L));

            assertEmpty(execute("SELECT FACET(brand) FROM %s WHERE k = 100"));
        });
    }

    @Test
    public void testSemicolon() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 2)");
        for (String facets : new String[]{ "v", "v, k", "v TOP 1", "v AS a", "v RANGES (< 1)", "QUERIES (v = 2)" })
            assertRows(execute("SELECT k FROM %s FACET BY " + facets + ';'), row(1));
        assertRows(execute("SELECT FACET(v) FROM %s;"), row("v", "2", 1L));
    }

    @Test
    public void testPrimaryKeyAndStaticColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 text, c int, s text static, v int, PRIMARY KEY ((k1, k2), c)) WITH CLUSTERING ORDER BY (c DESC)");
        execute("INSERT INTO %s (k1, k2, c, s, v) VALUES (1, 'a', 1, 'x', 1)");
        execute("INSERT INTO %s (k1, k2, c, v) VALUES (1, 'a', 2, 1)");
        execute("INSERT INTO %s (k1, k2, c, v) VALUES (1, 'b', 2, 1)");
        execute("INSERT INTO %s (k1, k2, s) VALUES (2, 'a', 'y')");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT FACET(k1, k2, c) FROM %s WHERE k1 = 1 ALLOW FILTERING"),
                       row("k1", "1", 3L),
                       row("k2", "a", 2L), row("k2", "b", 1L),
                       row("c", "2", 2L), row("c", "1", 1L));
            assertRows(execute("SELECT FACET(c RANGES (< 2, >= 2)) FROM %s WHERE k1 = 1 AND k2 = 'a'"),
                       row("c", "< 2", 1L), row("c", ">= 2", 1L));

            // a partition that only has static content is a row, as it is for SELECT s
            assertRowCount(execute("SELECT s FROM %s"), 4);
            assertRows(execute("SELECT FACET(s) FROM %s"),
                       row("s", "x", 2L), row("s", "y", 1L), row("s", null, 1L));
        });
    }

    @Test
    public void testCollections() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, l list<text>, s set<int>, m map<text, text>, fl frozen<list<int>>, fm frozen<map<int, text>>)");
        execute("INSERT INTO %s (k, l, s, m, fl, fm) VALUES (1, ['a', 'a', 'b'], {1, 2}, {'x': 'v', 'y': 'v'}, [7, 7], {1: 'v', 2: 'v'})");
        execute("INSERT INTO %s (k, l, s, m, fl, fm) VALUES (2, ['a'], {2}, {'x': 'w'}, [7, 8], {1: 'w'})");
        execute("INSERT INTO %s (k, l, s, m, fl, fm) VALUES (3, [], {}, {}, [], {})");
        execute("INSERT INTO %s (k) VALUES (4)");

        beforeAndAfterFlush(() -> assertRows(execute("SELECT FACET(l, s, m, fl, fm) FROM %s"),
                                             row("l", "a", 2L), row("l", "b", 1L), row("l", null, 2L),
                                             row("s", "2", 2L), row("s", "1", 1L), row("s", null, 2L),
                                             row("m", "v", 1L), row("m", "w", 1L), row("m", null, 2L),
                                             row("fl", "7", 2L), row("fl", "8", 1L), row("fl", null, 2L),
                                             row("fm", "v", 1L), row("fm", "w", 1L), row("fm", null, 2L)));

        flush();
        execute("UPDATE %s SET l = l - ['a'], s = s - {1}, m['y'] = 'z' WHERE k = 1");
        beforeAndAfterFlush(() -> assertRows(execute("SELECT FACET(l, s, m) FROM %s"),
                                             row("l", "a", 1L), row("l", "b", 1L), row("l", null, 2L),
                                             row("s", "2", 2L), row("s", null, 2L),
                                             row("m", "v", 1L), row("m", "w", 1L), row("m", "z", 1L), row("m", null, 2L)));
    }

    @Test
    public void testUpdatesDeletionsAndExpiration() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c)) WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
        for (int k = 0; k < 4; k++)
            for (int c = 0; c < 10; c++)
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, 'old')", k, c);
        flush();
        execute("UPDATE %s SET v = 'new' WHERE k = 0 AND c = 0");
        execute("DELETE v FROM %s WHERE k = 0 AND c = 1");
        execute("DELETE FROM %s WHERE k = 0 AND c = 2");
        flush();
        execute("DELETE FROM %s WHERE k = 1 AND c >= 5");
        execute("DELETE FROM %s WHERE k = 2");
        execute("INSERT INTO %s (k, c, v) VALUES (2, 0, 'new')");
        flush();
        execute("UPDATE %s USING TTL 1 SET v = 'expiring' WHERE k = 3 AND c = 0");
        execute("INSERT INTO %s (k, c, v) VALUES (3, 100, 'expiring') USING TTL 1");
        Thread.sleep(2000);

        Object[][] expected = { row("v", "old", 21L), row("v", "new", 2L), row("v", null, 2L) };
        beforeAndAfterFlush(() -> assertRows(execute("SELECT FACET(v) FROM %s"), expected));
        compact();
        assertRows(execute("SELECT FACET(v) FROM %s"), expected);
    }

    @Test
    public void testRangeFacets() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, price double, t timestamp, name text)");
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (k, price, t, name) VALUES (?, ?, ?, ?)", i, (double) i, new Date(i * 1000L), String.valueOf((char) ('a' + i)));
        execute("INSERT INTO %s (k) VALUES (100)");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT FACET(price RANGES (< 2, >= 2 AND < 7, > 5, > 100)) FROM %s"),
                       row("price", ">= 2.0 AND < 7.0", 5L),
                       row("price", "> 5.0", 4L),
                       row("price", "< 2.0", 2L),
                       row("price", "> 100.0", 0L),
                       row("price", null, 1L));

            assertRows(execute("SELECT FACET(t RANGES (<= ? AS early, > ? AS late) AS times, name RANGES (>= 'b' AND <= 'd')) FROM %s",
                               new Date(2000), new Date(2000)),
                       row("times", "late", 7L),
                       row("times", "early", 3L),
                       row("times", null, 1L),
                       row("name", ">= 'b' AND <= 'd'", 3L),
                       row("name", null, 1L));
        });
    }

    @Test
    public void testQueryFacets() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, brand text, price int, tags set<text>, m map<text, int>, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, s, brand, price, tags, m) VALUES (1, 1, 5, 'acme', 10, {'new'}, {'a': 1})");
        execute("INSERT INTO %s (k, c, brand, price, tags) VALUES (1, 2, 'acme', 20, {'new', 'sale'})");
        execute("INSERT INTO %s (k, c, brand, price) VALUES (2, 1, 'beta', 10)");
        execute("INSERT INTO %s (k, c) VALUES (2, 2)");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT FACET(QUERIES (brand = 'acme' AND price > 15, price <= 10 OR tags CONTAINS 'sale' AS deals, brand = 'none')) FROM %s"),
                       row("queries", "deals", 3L),
                       row("queries", "brand = 'acme' AND price > 15", 1L),
                       row("queries", "brand = 'none'", 0L));

            // any column can be anywhere in a condition
            assertRows(execute("SELECT FACET(QUERIES (k = 2 OR (c = 2 AND brand IN ('acme', 'x')) AS keys, s = 5 AS static, m['a'] = 1 AS entry, brand != ? AS other) AS q) FROM %s", "acme"),
                       row("q", "keys", 3L),
                       row("q", "static", 2L),
                       row("q", "entry", 1L),
                       row("q", "other", 1L));
        });
    }

    @Test
    public void testValuesOfTypes() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b text)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, d decimal, f double, b blob, u uuid, t timestamp, o boolean, tu frozen<" + type + ">)");
        UUID uuid = UUID.fromString("00000000-0000-4000-8000-000000000001");
        execute("INSERT INTO %s (k, d, f, b, u, t, o, tu) VALUES (1, ?, ?, ?, ?, ?, true, {a: 1, b: 'x'})",
                new BigDecimal("1.5"), Double.NaN, ByteBuffer.wrap(new byte[]{ 1, 2 }), uuid, new Date(0));
        // the same number with another scale
        execute("INSERT INTO %s (k, d, f, o) VALUES (2, ?, 0.5, false)", new BigDecimal("1.50"));

        UntypedResultSet decimals = execute("SELECT FACET(d) FROM %s");
        assertEquals(1, decimals.size());
        assertEquals(2, decimals.one().getLong("count"));

        assertRows(execute("SELECT FACET(f, b, u, t, o, tu) FROM %s"),
                   row("f", "0.5", 1L), row("f", "NaN", 1L),
                   row("b", "0x0102", 1L), row("b", null, 1L),
                   row("u", uuid.toString(), 1L), row("u", null, 1L),
                   row("t", "1970-01-01 00:00:00.000Z", 1L), row("t", null, 1L),
                   row("o", "false", 1L), row("o", "true", 1L),
                   row("tu", "{\"a\": 1, \"b\": \"x\"}", 1L), row("tu", null, 1L));
    }

    @Test
    public void testEmptyValues() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, b blob, t text, tu frozen<tuple<int, text>>)");
        execute("INSERT INTO %s (k, b, t, tu) VALUES (1, 0x, '', ?)", ByteBufferUtil.EMPTY_BYTE_BUFFER);

        beforeAndAfterFlush(() -> assertRows(execute("SELECT FACET(b, t, tu) FROM %s"),
                                             row("b", "0x", 1L), row("t", "", 1L), row("tu", "[null, null]", 1L)));
    }

    @Test
    public void testManyValuesOverSeveralPages() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        int values = 2500;
        for (int i = 0; i < values; i++)
            execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", i % 3, i, i);
        execute("INSERT INTO %s (k, c, v) VALUES (0, -1, 42)");

        PageSize subPageSize = DatabaseDescriptor.getAggregationSubPageSize();
        DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(1024));
        try
        {
            Object[][] rows = getRows(execute("SELECT FACET(v) FROM %s"));
            assertEquals(values, rows.length);
            assertArrayEquals(new Object[][]{ row("v", "42", 2L), row("v", "0", 1L), row("v", "43", 1L), row("v", "2499", 1L) },
                              new Object[][]{ rows[0], rows[1], rows[43], rows[values - 1] });
            // the page size of the client doesn't split the result
            assertEquals(values, executeNetWithPaging("SELECT FACET(v) FROM %s", 10).getAvailableWithoutFetching());
        }
        finally
        {
            DatabaseDescriptor.setAggregationSubPageSize(subPageSize);
        }
    }

    /**
     * The guardrail limits the size of the pages that are returned, not the rows that are counted.
     */
    @Test
    public void testPageWeightGuardrail() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        for (int i = 0; i < 500; i++)
            execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", i % 3, i, "value" + i % 2);

        String fail = Guardrails.instance.getPageWeightFailThreshold();
        Guardrails.instance.setPageWeightThreshold(null, "1KiB");
        try
        {
            assertRowsNet(executeNet("SELECT FACET(v) FROM %s"), row("v", "value0", 250L), row("v", "value1", 250L));
        }
        finally
        {
            Guardrails.instance.setPageWeightThreshold(null, fail);
        }
    }

    @Test
    public void testPreparedStatement() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (k, c, v) VALUES (1, ?, ?)", i, i % 2);
        assertRowsNet(sessionNet().execute(sessionNet().prepare(formatQuery("SELECT FACET(v, QUERIES (v >= :low, c = :low)) FROM %s WHERE k = :k"))
                                                       .bind().setInt("low", 1).setInt("k", 1)),
                      row("v", "0", 2L), row("v", "1", 2L), row("queries", "v >= ?", 2L), row("queries", "c = ?", 1L));
    }

    @Test
    public void testFacetsOfRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, brand text, price int, d double, PRIMARY KEY (k, c))");
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (k, c, brand, price) VALUES (?, ?, ?, ?)", i / 5, i, i < 6 ? "ac\"me" : "beta", i);
        execute("INSERT INTO %s (k, c, d) VALUES (0, 10, ?)", Double.NaN);

        beforeAndAfterFlush(() -> {
            // the facets count the rows before LIMIT, in whatever order they are returned
            String brands = "\"brand\": [{\"value\": \"ac\\\"me\", \"count\": 5}, {\"value\": null, \"count\": 1}]";
            ResultSet result = executeNet("SELECT c FROM %s WHERE k = 0 ORDER BY c DESC LIMIT 2 FACET BY brand, d");
            assertRowsNet(result, row(10), row(4));
            assertFacets('{' + brands + ", \"d\": [{\"value\": \"NaN\", \"count\": 1}, {\"value\": null, \"count\": 5}]}", result);

            result = executeNet("SELECT count(*) FROM %s WHERE k = 1 FACET BY price TOP 1 AS p, price RANGES (< 7 AS low, >= 7), QUERIES (brand = 'beta') AS q");
            assertRowsNet(result, row(5L));
            assertFacets("{\"p\": [{\"value\": 5, \"count\": 1}], " +
                         "\"price\": [{\"value\": \">= 7\", \"count\": 3}, {\"value\": \"low\", \"count\": 2}], " +
                         "\"q\": [{\"value\": \"brand = 'beta'\", \"count\": 4}]}", result);

            result = executeNet("SELECT * FROM %s WHERE price < 5 PER PARTITION LIMIT 1 FACET BY k ALLOW FILTERING");
            assertRowCountNet(result, 1);
            assertFacets("{\"k\": [{\"value\": 0, \"count\": 5}]}", result);

            result = executeNet("SELECT * FROM %s WHERE k = 100 FACET BY brand");
            assertRowCountNet(result, 0);
            assertFacets("{\"brand\": []}", result);
        });

        // the statement that the facets are part of may have markers in any of its clauses
        ResultSet result = sessionNet().execute(sessionNet().prepare(formatQuery("SELECT c FROM %s WHERE k = ? AND c > ? LIMIT ? FACET BY brand TOP ?, QUERIES (price = ? AS q)"))
                                                            .bind(0, 0, 1, 1, 3));
        assertRowsNet(result, row(1));
        assertFacets("{\"brand\": [{\"value\": \"ac\\\"me\", \"count\": 4}, {\"value\": null, \"count\": 1}], \"queries\": [{\"value\": \"q\", \"count\": 1}]}", result);
    }

    @Test
    public void testFacetsOfPagedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", i, i % 2);

        ResultSet result = executeNetWithPaging("SELECT c FROM %s FACET BY v", 4);
        assertEquals(10, result.all().size());
        List<ExecutionInfo> pages = result.getAllExecutionInfo();
        assertEquals(3, pages.size());
        assertEquals("{\"v\": [{\"value\": 0, \"count\": 5}, {\"value\": 1, \"count\": 5}]}", facets(pages.get(0)));
        // the counts would be the same for every page, so only the first one has them
        assertNull(facets(pages.get(1)));
        assertNull(facets(pages.get(2)));
    }

    @Test
    public void testFacetsOfRowsInProtocolV3() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 2)");
        assertRowsNet(ProtocolVersion.V3, executeNet(ProtocolVersion.V3, "SELECT FACET(v) FROM %s"), row("v", "2", 1L));
        assertInvalidThrowMessage(Optional.of(ProtocolVersion.V3),
                                  "FACET BY needs native protocol v4 or later",
                                  null,
                                  "SELECT * FROM %s FACET BY v");
    }

    /**
     * A later page and a read at NODE_LOCAL are refused like any other in v3.
     */
    @Test
    public void testProtocolVersionOfEveryRead() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (k, v) VALUES (?, 1)", i);

        SelectStatement statement = (SelectStatement) QueryProcessor.parseStatement(formatQuery("SELECT k FROM %s FACET BY v"), ClientState.forInternalCalls());
        QueryState state = new QueryState(ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9999)));
        PagingState firstPage = statement.execute(state, options(ProtocolVersion.V4, null), Dispatcher.RequestTime.forImmediateExecution())
                                         .result.metadata.getPagingState();
        assertNotNull(firstPage);
        for (PagingState pagingState : new PagingState[]{ null, firstPage })
        {
            QueryOptions options = options(ProtocolVersion.V3, pagingState);
            assertThatThrownBy(() -> statement.execute(state, options, Dispatcher.RequestTime.forImmediateExecution()))
                .isInstanceOf(InvalidRequestException.class).hasMessage(SelectStatement.FACET_BY_PROTOCOL_VERSION_ERROR);
            assertThatThrownBy(() -> statement.executeLocally(state, options))
                .isInstanceOf(InvalidRequestException.class).hasMessage(SelectStatement.FACET_BY_PROTOCOL_VERSION_ERROR);
        }
    }

    private static QueryOptions options(ProtocolVersion version, PagingState pagingState)
    {
        return QueryOptions.create(ConsistencyLevel.ONE, Collections.emptyList(), false, PageSize.inRows(2), pagingState, null, version, KEYSPACE);
    }

    /**
     * The rows and the facets are two reads, which have to select the same rows.
     */
    @Test
    public void testNondeterministicFunctions() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, t timestamp)");
        execute("INSERT INTO %s (k, t) VALUES (1, currentTimestamp())");

        for (String restriction : new String[]{ "t > currentTimestamp() - 1h", "t != currentTimestamp()", "t NOT IN (currentTimestamp())" })
        {
            assertInvalidMessage("FACET BY is not supported with the function system.currenttimestamp in the WHERE clause",
                                 "SELECT * FROM %s WHERE " + restriction + " FACET BY k ALLOW FILTERING");
            assertRows(execute("SELECT FACET(k) FROM %s WHERE " + restriction + " ALLOW FILTERING"), row("k", "1", 1L));
        }
        assertFacets("{\"t\": [{\"value\": \"recent\", \"count\": 1}]}",
                     executeNet("SELECT k FROM %s WHERE t > toTimestamp(minTimeuuid('2020-01-01')) FACET BY t RANGES (> currentTimestamp() - 1h AS recent) ALLOW FILTERING"));
    }

    @Test
    public void testNondeterministicFunctionsInTokensAndCustomExpressions() throws Throwable
    {
        createTable("CREATE TABLE %s (k uuid PRIMARY KEY, v text)");
        assertInvalidMessage("FACET BY is not supported with the function system.uuid in the WHERE clause",
                             "SELECT * FROM %s WHERE k = ? AND token(k) > token(uuid()) FACET BY v", UUID.randomUUID());
        assertInvalidMessage("FACET BY is not supported with the function system.uuid in the WHERE clause",
                             "SELECT * FROM %s WHERE token(k) > token(uuid()) FACET BY v");

        String index = createIndex("CREATE CUSTOM INDEX ON %s(v) USING '" + StubIndex.class.getName() + "'");
        String function = createFunction(KEYSPACE, "text", "CREATE FUNCTION %s (t text) CALLED ON NULL INPUT RETURNS text LANGUAGE java AS 'return t;'");
        assertInvalidMessage("FACET BY is not supported with the function " + function + " in the WHERE clause",
                             "SELECT * FROM %s WHERE expr(" + index + ", " + function + "('a')) FACET BY v");
    }

    private static void assertFacets(String expected, ResultSet result)
    {
        assertEquals(expected, facets(result.getExecutionInfo()));
    }

    private static String facets(ExecutionInfo info)
    {
        Map<String, ByteBuffer> payload = info.getIncomingPayload();
        return payload == null || !payload.containsKey("facets") ? null : UTF8Type.instance.compose(payload.get("facets"));
    }

    @Test
    public void testKeywordsAsNames() throws Throwable
    {
        createTable("CREATE TABLE %s (facet int PRIMARY KEY, ranges int, queries int, top int)");
        execute("INSERT INTO %s (facet, ranges, queries, top) VALUES (1, 2, 3, 4)");
        assertRows(execute("SELECT facet, ranges, queries, top FROM %s WHERE facet = 1"), row(1, 2, 3, 4));
        assertRows(execute("SELECT FACET(queries, ranges RANGES (> 1), top TOP 1) FROM %s"),
                   row("queries", "3", 1L), row("ranges", "> 1", 1L), row("top", "4", 1L));

        for (String name : new String[]{ "facet", "Ranges", "QUERIES", "Top" })
        {
            for (String statement : new String[]{ "CREATE USER %s", "ALTER USER %s SUPERUSER", "DROP USER %s", "CREATE ROLE %s", "GRANT SELECT ON ALL KEYSPACES TO %s", "ADD IDENTITY %s TO ROLE x" })
                QueryProcessor.parseStatement(String.format(statement, name));

            // the name of a function doesn't depend on its case
            createFunctionOverload(KEYSPACE + '.' + name, "int", "CREATE FUNCTION %s (i int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return i + 1;'");
            for (String call : new String[]{ name.toLowerCase(), name.toUpperCase() })
                assertRows(execute("SELECT " + KEYSPACE + '.' + call + "(facet) FROM %s"), row(2));
        }
    }

    @Test
    public void testInvalidRequests() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int)");
        createTable("CREATE TABLE %s (k int, c int, v int, l list<int>, d duration, ve vector<float, 2>, u " + type + ", PRIMARY KEY (k, c))");

        assertInvalidMessage("Undefined column name x", "SELECT FACET(x) FROM %s");
        assertInvalidMessage("Facets are not supported on vector column ve", "SELECT FACET(ve) FROM %s");
        assertInvalidMessage("Facets are not supported on non-frozen column u of a user-defined type", "SELECT FACET(u) FROM %s");
        assertInvalidMessage("Several facets are named v, name them with AS", "SELECT FACET(v, v RANGES (> 1)) FROM %s");
        assertInvalidMessage("TOP must be strictly positive", "SELECT FACET(v TOP 0) FROM %s");
        assertInvalidMessage("Invalid null value of TOP", "SELECT FACET(v TOP ?) FROM %s", (Object) null);

        assertInvalidMessage("Ranges are not supported on collection column l", "SELECT FACET(l RANGES (> 1)) FROM %s");
        assertInvalidMessage("Ranges are not supported on duration column d", "SELECT FACET(d RANGES (> 1h)) FROM %s");
        assertInvalidMessage("Ranges of column v can only have the operators <, <=, > and >=, got =", "SELECT FACET(v RANGES (= 1)) FROM %s");
        assertInvalidMessage("More than one lower bound in a range of column v", "SELECT FACET(v RANGES (> 1 AND >= 2)) FROM %s");
        assertInvalidMessage("Invalid null value in a range of column v", "SELECT FACET(v RANGES (> ?)) FROM %s", (Object) null);
        assertInvalidMessage("Invalid unset value in a range of column v", "SELECT FACET(v RANGES (> ?)) FROM %s", unset());
        assertInvalidMessage("Invalid STRING constant (a) for \"v\" of type int", "SELECT FACET(v RANGES (> 'a')) FROM %s");

        assertInvalidMessage("Unsupported condition in a facet: token(k) > 1", "SELECT FACET(QUERIES (token(k) > 1)) FROM %s");
        assertInvalidMessage("Unsupported condition in a facet: k IS NULL", "SELECT FACET(QUERIES (k IS NULL)) FROM %s");
        assertInvalidMessage("Unsupported condition in a facet: c IS NOT NULL", "SELECT FACET(QUERIES (c IS NOT NULL)) FROM %s");
        assertInvalidMessage("The condition v : 1 in a facet needs an index that supports it", "SELECT FACET(QUERIES (v : 1)) FROM %s");
        assertInvalidMessage("Unsupported null value for column v", "SELECT FACET(QUERIES (v = ?)) FROM %s", (Object) null);

        assertInvalidThrow(InvalidRequestException.class, "SELECT FACET(v) FROM %s WHERE v = 1");
        assertInvalidMessage("ORDER BY is not supported with SELECT FACET", "SELECT FACET(v) FROM %s WHERE k = 1 ORDER BY c");
        assertInvalidMessage("GROUP BY is not supported with SELECT FACET", "SELECT FACET(v) FROM %s GROUP BY k");
        assertInvalidMessage("PER PARTITION LIMIT is not supported with SELECT FACET", "SELECT FACET(v) FROM %s PER PARTITION LIMIT 1");
        assertInvalidMessage("OFFSET is not supported with SELECT FACET", "SELECT FACET(v) FROM %s LIMIT 1 OFFSET 1");
        assertInvalidThrow(SyntaxException.class, "SELECT FACET() FROM %s");
        assertInvalidThrow(SyntaxException.class, "SELECT FACET(v), v FROM %s");
        assertInvalidThrow(SyntaxException.class, "SELECT FACET(v) FROM %s FACET BY c");
        assertInvalidMessage("FACET BY is not supported with GROUP BY", "SELECT k, count(*) FROM %s GROUP BY k FACET BY v");
        assertInvalidMessage("FACET BY is not supported with SELECT DISTINCT", "SELECT DISTINCT k FROM %s FACET BY v");

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v counter)");
        assertInvalidMessage("Facets are not supported on counter column v", "SELECT FACET(v) FROM %s");
    }
}
