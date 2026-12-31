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
package org.apache.cassandra.index.sai.cql;

import java.io.IOException;
import java.util.Collections;

import com.datastax.driver.core.ResultSet;
import com.google.common.base.Throwables;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.ENABLE_NODELOCAL_QUERIES;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_COUNT_PUSHDOWN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * Tests which facets are counted from JA indexes, and that their counts are those of the rows.
 */
public class FormatJAFacetTest extends SAITester
{
    private static final String SCHEMA = "CREATE TABLE %s (pk int, ck int, category text, brand text, price int, x int, tags list<text>, PRIMARY KEY (pk, ck)) " +
                                         "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}";

    private final WithProperties properties = new WithProperties();
    private StorageCompatibilityMode savedMode;

    @Before
    public void enableCount()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
        properties.set(SAI_ENABLE_COUNT_PUSHDOWN, true);
    }

    @After
    public void restoreSettings()
    {
        properties.close();
        SAIUtil.resetCurrentVersion();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    private void createIndexedTable()
    {
        createTable(SCHEMA);
        createSAIIndex("category", null);
        createSAIIndex("brand", null);
        createSAIIndex("price", null);
    }

    /**
     * Writes a partition of 100 rows: 50 of each category, 60 of 'acme' and 20 of 'beta', and 20 without a brand.
     */
    private void insertPartition(int pk)
    {
        for (int i = 0; i < 100; i++)
        {
            if (i % 5 == 4)
                execute("INSERT INTO %s (pk, ck, category, price) VALUES (?, ?, ?, ?)", pk, i, i % 2 == 0 ? "a" : "b", i);
            else
                execute("INSERT INTO %s (pk, ck, category, brand, price) VALUES (?, ?, ?, ?, ?)", pk, i, i % 2 == 0 ? "a" : "b", i % 5 == 3 ? "beta" : "acme", i);
        }
    }

    @Test
    public void testCountsFromIndexes() throws Throwable
    {
        createIndexedTable();
        insertPartition(1);
        flush();
        insertPartition(2);
        flush();
        assertCountsOfTwoPartitions();
    }

    @Test
    public void testCountsFromSeveralSegments() throws Throwable
    {
        SegmentBuilder.updateLastValidSegmentRowId(17);
        createIndexedTable();
        insertPartition(1);
        insertPartition(2);
        flush();
        assertCountsOfTwoPartitions();
    }

    private void assertCountsOfTwoPartitions()
    {
        assertCounted("SELECT FACET(brand) FROM %s", true,
                      row("brand", "acme", 120L), row("brand", "beta", 40L), row("brand", null, 40L));
        assertCounted("SELECT FACET(brand TOP 1, category, price RANGES (< 10, >= 90, > 95)) FROM %s WHERE category = 'a'", true,
                      row("brand", "acme", 60L), row("brand", null, 20L),
                      row("category", "a", 100L),
                      row("price", "< 10", 10L), row("price", ">= 90", 10L), row("price", "> 95", 4L));
        assertCounted("SELECT FACET(brand) FROM %s WHERE category = 'b' AND price >= 10 AND price < 20", true,
                      row("brand", "acme", 6L), row("brand", "beta", 2L), row("brand", null, 2L));
        assertCounted("SELECT FACET(category) FROM %s WHERE brand = 'none'", true);

        // these need the rows
        assertCounted("SELECT FACET(brand, QUERIES (price < 10)) FROM %s WHERE category = 'a'", false,
                      row("brand", "acme", 60L), row("brand", "beta", 20L), row("brand", null, 20L), row("queries", "price < 10", 10L));
        assertCounted("SELECT FACET(x) FROM %s WHERE category = 'a'", false, row("x", null, 100L));
        assertCounted("SELECT FACET(tags) FROM %s WHERE category = 'a'", false, row("tags", null, 100L));
        assertCounted("SELECT FACET(category) FROM %s WHERE brand = 'beta' OR price = 0", false, row("category", "a", 22L), row("category", "b", 20L));
        assertCounted("SELECT FACET(category) FROM %s WHERE pk = 1 AND brand = 'beta'", false, row("category", "a", 10L), row("category", "b", 10L));
    }

    @Test
    public void testValuesOfTypes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, i int, l bigint, s smallint, t tinyint, f float, d double, b blob, a ascii)");
        for (String column : new String[]{ "i", "l", "s", "t", "f", "d", "b", "a" })
            createSAIIndex(column, null);
        execute("INSERT INTO %s (pk, i, l, s, t, f, d, b, a) VALUES (1, -5, ?, -5, -5, -1.5, -1e10, 0x00ff, 'x')", Long.MIN_VALUE);
        execute("INSERT INTO %s (pk, i, l, s, t, f, d, b, a) VALUES (2, 7, 7, 7, 7, 2.25, 0.5, 0x01, 'y')");
        flush();

        String query = "SELECT FACET(i, l, s, t, f, d, b, a, l RANGES (< 0, >= 0) AS signs) FROM %s";
        assertCounted(query, true,
                      row("i", "-5", 1L), row("i", "7", 1L),
                      row("l", "-9223372036854775808", 1L), row("l", "7", 1L),
                      row("s", "-5", 1L), row("s", "7", 1L),
                      row("t", "-5", 1L), row("t", "7", 1L),
                      row("f", "-1.5", 1L), row("f", "2.25", 1L),
                      row("d", "-1.0E10", 1L), row("d", "0.5", 1L),
                      row("b", "0x00ff", 1L), row("b", "0x01", 1L),
                      row("a", "x", 1L), row("a", "y", 1L),
                      row("signs", "< 0", 1L), row("signs", ">= 0", 1L));
    }

    @Test
    public void testRowsThatIndexesDoNotHave() throws Throwable
    {
        Object[] acme = row("brand", "acme", 120L);
        createIndexedTable();
        insertPartition(1);
        flush();
        insertPartition(2);
        assertCounted("SELECT FACET(brand) FROM %s", false, acme, row("brand", "beta", 40L), row("brand", null, 40L));
        flush();
        assertCounted("SELECT FACET(brand) FROM %s", true, acme, row("brand", "beta", 40L), row("brand", null, 40L));

        // the same partition is in two sstables
        execute("INSERT INTO %s (pk, ck, category, brand, price) VALUES (1, 3, 'b', 'acme', 3)");
        flush();
        assertCounted("SELECT FACET(brand) FROM %s", false, row("brand", "acme", 121L), row("brand", "beta", 39L), row("brand", null, 40L));

        createIndexedTable();
        insertPartition(1);
        execute("DELETE FROM %s WHERE pk = 1 AND ck = 0");
        flush();
        assertCounted("SELECT FACET(brand) FROM %s", false, row("brand", "acme", 59L), row("brand", "beta", 20L), row("brand", null, 20L));

        createIndexedTable();
        insertPartition(1);
        execute("INSERT INTO %s (pk, ck, category, brand, price) VALUES (1, 100, 'a', 'acme', 1) USING TTL 100000");
        flush();
        assertCounted("SELECT FACET(brand) FROM %s", false, row("brand", "acme", 61L), row("brand", "beta", 20L), row("brand", null, 20L));

        // an empty value has no term
        createIndexedTable();
        insertPartition(1);
        execute("INSERT INTO %s (pk, ck, category, brand, price) VALUES (1, 100, 'a', '', 1)");
        flush();
        assertCounted("SELECT FACET(brand) FROM %s", false,
                      row("brand", "acme", 60L), row("brand", "beta", 20L), row("brand", "", 1L), row("brand", null, 20L));

        // a row that only has a value of a dropped column
        createIndexedTable();
        execute("UPDATE %s SET x = 1 WHERE pk = 1 AND ck = 0");
        execute("UPDATE %s SET category = 'a', brand = 'acme', price = 1 WHERE pk = 1 AND ck = 1");
        flush();
        assertCounted("SELECT FACET(brand) FROM %s", true, row("brand", "acme", 1L), row("brand", null, 1L));
        alterTable("ALTER TABLE %s DROP x");
        assertCounted("SELECT FACET(brand) FROM %s", false, row("brand", "acme", 1L));
    }

    @Test
    public void testFacetsOfRows() throws Throwable
    {
        createIndexedTable();
        insertPartition(1);
        flush();
        long before = pushdowns();
        ResultSet result = executeNet("SELECT ck FROM %s WHERE category = 'a' LIMIT 3 FACET BY brand, price RANGES (< 10)");
        assertEquals(3, result.all().size());
        assertEquals("{\"brand\": [{\"value\": \"acme\", \"count\": 30}, {\"value\": \"beta\", \"count\": 10}, {\"value\": null, \"count\": 10}], " +
                     "\"price\": [{\"value\": \"< 10\", \"count\": 5}]}",
                     UTF8Type.instance.compose(result.getExecutionInfo().getIncomingPayload().get("facets")));
        assertEquals(before + 1, pushdowns());
    }

    @Test
    public void testExcludedIndexes() throws Throwable
    {
        createIndexedTable();
        insertPartition(1);
        flush();
        Object[][] expected = { row("brand", "acme", 60L), row("brand", "beta", 20L), row("brand", null, 20L) };
        assertCounted("SELECT FACET(brand) FROM %s WITH excluded_indexes = {*}", false, expected);
        assertCounted("SELECT FACET(brand) FROM %s", true, expected);
    }

    /**
     * Pages in bytes are refused for every aggregation, wherever its counts would come from.
     */
    @Test
    public void testPagesInBytes() throws Throwable
    {
        createIndexedTable();
        insertPartition(1);
        flush();
        SelectStatement statement = (SelectStatement) QueryProcessor.parseStatement(formatQuery("SELECT FACET(brand) FROM %s"), ClientState.forInternalCalls());
        QueryOptions options = QueryOptions.create(ConsistencyLevel.ONE, Collections.emptyList(), false, PageSize.inBytes(1024), null, null, ProtocolVersion.CURRENT, KEYSPACE);
        assertThatThrownBy(() -> statement.execute(QueryState.forInternalCalls(), options, Dispatcher.RequestTime.forImmediateExecution()))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Paging in bytes is not supported");
    }

    /**
     * A client gets the timeout and errors of a read, without the path of the index, at any consistency level.
     */
    @Test
    public void testFailedCounts() throws Throwable
    {
        requireNetwork();
        properties.set(ENABLE_NODELOCAL_QUERIES, true);
        createIndexedTable();
        insertPartition(1);
        flush();

        String path = "/data/secret/TermsData.db";
        Expression error = Expression.newInstance(FSReadError.class)
                                     .args(Expression.newInstance(IOException.class).args(Expression.quote(path)), Expression.quote(path));
        assertFailedCounts("facet_read_error", error, ReadFailureException.class, path);
        assertFailedCounts("facet_abort", Expression.newInstance(AbortedOperationException.class).args(), ReadTimeoutException.class, path);
        assertCounted("SELECT FACET(brand TOP 1) FROM %s", true, row("brand", "acme", 60L), row("brand", null, 20L));
    }

    private void assertFailedCounts(String name, Object cause, Class<? extends Throwable> expected, String path) throws Throwable
    {
        Injection injection = Injections.newCustom(name)
                                        .add(InvokePointBuilder.newInvokePoint().onClass(V10DictionaryReader.class).onMethod("visitTerms"))
                                        .add(ActionBuilder.newActionBuilder().actions().doThrow(Expression.newInstance(RuntimeException.class).args(Expression.quote("wrapped"), cause)))
                                        .build();
        Injections.inject(injection);
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            for (String query : new String[]{ "SELECT FACET(brand) FROM %s", "SELECT FACET(price) FROM %s", "SELECT ck FROM %s LIMIT 1 FACET BY brand" })
            {
                for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.NODE_LOCAL })
                {
                    assertThatThrownBy(() -> client.execute(formatQuery(query), consistency))
                        .hasCauseInstanceOf(expected)
                        .satisfies(e -> assertThat(Throwables.getStackTraceAsString(e)).doesNotContain(path));
                }
            }
        }
        finally
        {
            injection.disable();
        }
    }

    @Test
    public void testManyValues() throws Throwable
    {
        createIndexedTable();
        int values = 3000;
        for (int i = 0; i < values; i++)
            execute("INSERT INTO %s (pk, ck, category, brand, price) VALUES (?, ?, 'a', ?, ?)", i % 10, i, "brand" + i, i / 2);
        flush();
        assertEquals(values, execute("SELECT FACET(brand) FROM %s WHERE category = 'a'").size());
        assertCounted("SELECT FACET(price TOP 2) FROM %s WHERE category = 'a'", true, row("price", "0", 2L), row("price", "1", 2L));

        String fail = Guardrails.instance.getFacetBucketsSizeFailThreshold();
        Guardrails.instance.setFacetBucketsSizeThreshold(null, "100KiB");
        try
        {
            assertInvalidMessageNet("The facet buckets of a query on table", "SELECT FACET(brand) FROM %s");
        }
        finally
        {
            Guardrails.instance.setFacetBucketsSizeThreshold(null, fail);
        }
    }

    private long pushdowns()
    {
        TableQueryMetrics metrics = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).queryMetrics();
        return ((TableQueryMetrics.PerTableAll) metrics.perTableMetrics.get(TableQueryMetrics.QueryKind.ALL)).totalCountPushdowns.getCount();
    }

    /**
     * Checks the counts with and without the pushdown, and whether the indexes have the counts.
     */
    private void assertCounted(String query, boolean isPushed, Object[]... expected)
    {
        long before = pushdowns();
        assertRows(execute(query), expected);
        assertEquals(query, isPushed ? before + 1 : before, pushdowns());
        try (WithProperties disabled = new WithProperties().set(SAI_ENABLE_COUNT_PUSHDOWN, false))
        {
            assertRows(execute(query), expected);
        }
    }
}
