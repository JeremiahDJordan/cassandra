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
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.exceptions.ReadFailureException;
import com.google.common.base.Throwables;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.metrics.IndexMetrics;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.metrics.ClientRangeRequestMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.sensors.ActiveSensorsFactory;
import org.apache.cassandra.sensors.CostCalculator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.Sensor;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.MonotonicClock;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.ENABLE_NODELOCAL_QUERIES;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_COUNT_PUSHDOWN;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR;
import static org.apache.cassandra.config.CassandraRelevantProperties.SENSORS_COST_CALCULATOR;
import static org.apache.cassandra.config.CassandraRelevantProperties.SENSORS_FACTORY;
import static org.apache.cassandra.config.CassandraRelevantProperties.SENSORS_VIA_NATIVE_PROTOCOL;
import static org.apache.cassandra.config.CassandraRelevantProperties.UCS_L0_SHARDS_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class FormatJACountTest extends SAITester
{
    private static final String SCHEMA = "CREATE TABLE %s (pk int, ck int, n int, s text, x int, PRIMARY KEY (pk, ck)) " +
                                         "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}";
    private static final String COUNT = "SELECT count(*) FROM %s WHERE ";
    /**
     * Reads cost their time and what they read, so a request has a cost whether it reads rows or not.
     */
    public static class ReadCostCalculator implements CostCalculator
    {
        private static volatile double lastReadCost;

        @Override
        public double computeReadCost(RequestSensors sensors)
        {
            double cost = 0;
            for (Sensor sensor : sensors.getSensors(s -> s.getType() == Type.READ_BYTES || s.getType() == Type.READ_EXECUTION_TIME))
                cost += sensor.getValue();
            lastReadCost = cost;
            return cost;
        }

        @Override
        public double computeWriteCost(RequestSensors sensors)
        {
            return 0;
        }

        @Override
        public double computeTotalCost(RequestSensors sensors)
        {
            return computeReadCost(sensors);
        }
    }

    private final WithProperties properties = new WithProperties();
    private StorageCompatibilityMode savedMode;

    @BeforeClass
    public static void setUpClass()
    {
        SENSORS_FACTORY.setString(ActiveSensorsFactory.class.getName());
        SENSORS_VIA_NATIVE_PROTOCOL.setBoolean(true);
        SENSORS_COST_CALCULATOR.setString(ReadCostCalculator.class.getName());
        CQLTester.setUpClass();
        requireNetwork();
    }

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
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    @Test
    public void testCountParity() throws Throwable
    {
        String filtered = populate(null);
        String ga = populate(Version.GA);
        populate(Version.JA);

        TableQueryMetrics.PerTableAll metrics = metrics();
        long fetched = metrics.totalRowsFetched.getCount();
        for (String predicate : new String[]{ "s = 'common'", "s = 'other'", "s = 'absent'", "n = -1", "n = 42", "n = 999",
                                              "n >= 127 AND n <= 129", "n > 2 AND n < 500", "n >= -1", "n < 0", "n > 999" })
        {
            String query = COUNT + predicate;
            Object[][] expected = getRows(execute(query.replace("%s", filtered) + " ALLOW FILTERING"));
            assertRows(execute(query.replace("%s", ga)), expected);
            long before = metrics.totalCountPushdowns.getCount();
            assertRows(execute(query), expected);
            assertEquals(predicate, before + 1, metrics.totalCountPushdowns.getCount());
            assertEquals(predicate, fetched, metrics.totalRowsFetched.getCount());
        }

        try (WithProperties disabled = new WithProperties().set(SAI_ENABLE_COUNT_PUSHDOWN, false))
        {
            assertFallback("s = 'common'", 511);
            assertTrue(metrics.totalRowsFetched.getCount() > fetched);
        }
    }

    private String populate(Version version) throws Throwable
    {
        String table = createTable(SCHEMA);
        if (version != null)
        {
            SAIUtil.setCurrentVersion(version);
            createSAIIndex("n", null);
            createSAIIndex("s", null);
        }
        for (int i = 0; i < 512; i++)
            execute("INSERT INTO %s (pk, ck, n, s) VALUES (?, ?, ?, ?)", i / 8, i, i, i == 0 ? "other" : "common");
        for (int i = 0; i < 32; i++)
            execute("INSERT INTO %s (pk, ck, n) VALUES (100, ?, -1)", i);
        execute("INSERT INTO %s (pk, ck, x) VALUES (101, 0, 1)");
        flush();
        return KEYSPACE + '.' + table;
    }

    @Test
    public void testRangeOverAuxiliaryPostings() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("n", "{'bkd_postings_min_leaves': '8'}");
        // several rows have the same value
        int values = 10_000;
        for (int i = 0; i < values; i++)
            execute("INSERT INTO %s (pk, ck, n) VALUES (?, ?, ?)", i / 100, i % 100, i / 2);
        flush();
        assertPushed("n >= 0", values);
        assertPushed("n > 10 AND n <= 4900", 2 * 4890);
        assertPushed("n >= 600 AND n < 1200", 2 * 600);
        assertPushed("n > 4999", 0);
    }

    @Test
    public void testSSTablesOfSeveralVersions() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("n", null);
        SAIUtil.setCurrentVersion(Version.GA);
        execute("INSERT INTO %s (pk, ck, n) VALUES (1, 0, 1)");
        flush();
        SAIUtil.setCurrentVersion(Version.JA);
        execute("INSERT INTO %s (pk, ck, n) VALUES (2, 0, 1)");
        flush();
        assertFallback("n = 1", 2);
        FormatJAParityTest.compactWithMode(this, savedMode);
        assertPushed("n = 1", 2);
    }

    @Test
    public void testCellsWithoutTerm() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("s", null);
        execute("INSERT INTO %s (pk, ck, s) VALUES (1, 0, 'a')");
        execute("INSERT INTO %s (pk, ck, s) VALUES (1, 1, '')");
        flush();
        assertFallback("s = 'a'", 1);
        assertFallback("s = ''", 1);

        createTable(SCHEMA);
        execute("INSERT INTO %s (pk, ck, s) VALUES (1, 0, 'a')");
        execute("INSERT INTO %s (pk, ck, s) VALUES (1, 1, ?)", "x".repeat((int) IndexContext.MAX_STRING_TERM_SIZE + 1));
        flush();
        // the index leaves out the term that is too long
        createSAIIndex("s", null);
        assertFallback("s = 'a'", 1);
    }

    @Test
    public void testSensorsOfRequest() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("n", null);
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (pk, ck, n) VALUES (?, 0, 1)", i);
        flush();

        String table = KEYSPACE + '.' + currentTable();
        ClientRangeRequestMetrics rangeMetrics = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics;
        try (SimpleClient client = newSimpleClient(ProtocolVersion.V5))
        {
            for (boolean isPushed : new boolean[]{ true, false })
            {
                properties.set(SAI_ENABLE_COUNT_PUSHDOWN, isPushed);
                long pushdowns = metrics().totalCountPushdowns.getCount();
                long requests = rangeMetrics.executionTimeMetrics.latency.getCount();
                ResultMessage<?> response = client.execute(formatQuery(COUNT + "n = 1"), ConsistencyLevel.ONE);
                assertEquals(ByteBufferUtil.bytes(100L), ((ResultMessage.Rows) response).result.rows.get(0).get(0));
                assertEquals(isPushed ? pushdowns + 1 : pushdowns, metrics().totalCountPushdowns.getCount());
                assertTrue(rangeMetrics.executionTimeMetrics.latency.getCount() > requests);

                Map<String, ByteBuffer> payload = response.getCustomPayload();
                // the index has the count without reading rows
                assertEquals(!isPushed, payload.containsKey("READ_BYTES_REQUEST." + table));
                double cost = isPushed ? 0 : payload.get("READ_BYTES_REQUEST." + table).getDouble(0);
                cost += payload.get("READ_EXECUTION_TIME_REQUEST." + table).getDouble(0);
                assertEquals(cost, payload.get("READ_COST_REQUEST").getDouble(0), 0);
                assertEquals(cost, payload.get("TOTAL_COST_REQUEST").getDouble(0), 0);
            }
        }
    }

    @Test
    public void testTimeout() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("n", null);
        execute("INSERT INTO %s (pk, ck, n) VALUES (1, 0, 1)");
        flush();

        long timeouts = metrics().totalQueryTimeouts.getCount();
        long pushdowns = metrics().totalCountPushdowns.getCount();
        long rangeTimeouts = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics.timeouts.getCount();
        long began = MonotonicClock.Global.preciseTime.now() - DatabaseDescriptor.getAggregationRpcTimeout(TimeUnit.NANOSECONDS) - TimeUnit.MINUTES.toNanos(1);
        SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(formatQuery(COUNT + "n = 1"), ClientState.forInternalCalls());
        assertThatThrownBy(() -> select.execute(QueryState.forInternalCalls(),
                                                QueryOptions.forInternalCalls(ConsistencyLevel.ONE, Collections.emptyList()),
                                                new Dispatcher.RequestTime(began)))
            .isInstanceOfSatisfying(ReadTimeoutException.class, e -> assertEquals(ConsistencyLevel.ONE, e.consistency));
        assertEquals(timeouts + 1, metrics().totalQueryTimeouts.getCount());
        assertEquals(pushdowns, metrics().totalCountPushdowns.getCount());
        assertEquals(rangeTimeouts + 1, ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics.timeouts.getCount());
    }

    @Test
    public void testDamagedIndex() throws Throwable
    {
        createTable(SCHEMA);
        String name = createSAIIndex("n", null);
        for (int i = 0; i < 20_000; i++)
            execute("INSERT INTO %s (pk, ck, n) VALUES (?, ?, ?)", i / 100, i % 100, i);
        flush();
        IndexContext context = getIndexContext(name);
        File terms = loadDescriptor(getCurrentColumnFamilyStore().getLiveSSTables().iterator().next(), getCurrentColumnFamilyStore())
                     .perIndexComponents(context).get(IndexComponentType.TERMS_DATA).file();
        flipMiddleByte(terms);
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(terms);

        long failures = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics.failures.getCount();
        assertThatThrownBy(() -> executeNet(COUNT + "n >= 0 AND n < 15000"))
            .isInstanceOf(ReadFailureException.class)
            .satisfies(e -> assertThat(Throwables.getStackTraceAsString(e)).doesNotContain(terms.name()).doesNotContain(terms.parentPath()));
        assertEquals(failures + 1, ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics.failures.getCount());
        assertThatThrownBy(() -> executeInternal(COUNT + "n >= 0 AND n < 15000")).isInstanceOf(CorruptSSTableException.class);
    }

    /**
     * A thread that waits for a chunk that another one loads gets the failure of that load wrapped.
     */
    @Test
    public void testWrappedFailures() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("n", null);
        execute("INSERT INTO %s (pk, ck, n) VALUES (1, 0, 1)");
        flush();

        String path = "/data/secret/TermsData.db";
        Expression readError = Expression.newInstance(FSReadError.class)
                                                               .args(Expression.newInstance(IOException.class).args(Expression.quote(path)), Expression.quote(path));
        ClientRangeRequestMetrics rangeMetrics = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics;
        long failures = rangeMetrics.failures.getCount();
        long timeouts = rangeMetrics.timeouts.getCount();

        Injection injection = failCount("wrapped_read_error", readError);
        assertThatThrownBy(() -> executeNet(COUNT + "n = 1"))
            .isInstanceOf(ReadFailureException.class)
            .satisfies(e -> assertThat(Throwables.getStackTraceAsString(e)).doesNotContain(path));
        assertEquals(failures + 1, rangeMetrics.failures.getCount());
        assertThatThrownBy(() -> executeInternal(COUNT + "n = 1")).hasRootCauseInstanceOf(IOException.class);
        properties.set(ENABLE_NODELOCAL_QUERIES, true);
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            assertThatThrownBy(() -> client.execute(formatQuery(COUNT + "n = 1"), ConsistencyLevel.NODE_LOCAL))
                .hasCauseInstanceOf(org.apache.cassandra.exceptions.ReadFailureException.class)
                .satisfies(e -> assertThat(Throwables.getStackTraceAsString(e)).doesNotContain(path));
        }
        injection.disable();

        injection = failCount("wrapped_abort", Expression.newInstance(AbortedOperationException.class).args());
        assertThatThrownBy(() -> executeNet(COUNT + "n = 1")).isInstanceOf(com.datastax.driver.core.exceptions.ReadTimeoutException.class);
        // the driver can retry
        assertTrue(rangeMetrics.timeouts.getCount() > timeouts);
        injection.disable();
        assertPushed("n = 1", 1);
    }

    private static Injection failCount(String name, Object cause) throws Throwable
    {
        Object wrapped = Expression.newInstance(RuntimeException.class)
                                   .args(Expression.quote("wrapped"), Expression.newInstance(ExecutionException.class).args(cause));
        Injection injection = Injections.newCustom(name)
                                        .add(InvokePointBuilder.newInvokePoint().onClass(V10DictionaryReader.class).onMethod("count"))
                                        .add(ActionBuilder.newActionBuilder().actions().doThrow(wrapped))
                                        .build();
        Injections.inject(injection);
        return injection;
    }

    @Test
    public void testUnverifiedFlushAndRebuild() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("n", null);
        try (WithProperties disabled = new WithProperties().set(SAI_ENABLE_COUNT_PUSHDOWN, false))
        {
            execute("INSERT INTO %s (pk, ck, n) VALUES (1, 0, 1)");
            flush();
        }
        assertFallback("n = 1", 1);
        rebuildTableIndexes();
        assertPushed("n = 1", 1);
        long before = metrics().totalCountPushdowns.getCount();
        assertRows(executeInternal("SELECT count(*) AS matches FROM %s WHERE n = 1"), row(1L));
        assertEquals(before + 1, metrics().totalCountPushdowns.getCount());
    }

    @Test
    public void testMemtableAndOverlappingSSTables() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("n", null);
        execute("INSERT INTO %s (pk, ck, n) VALUES (1, 0, 1)");
        execute("UPDATE %s SET n = 2 WHERE pk = 1 AND ck = 0");
        flush();
        assertPushed("n = 1", 0);
        assertPushed("n = 2", 1);

        execute("INSERT INTO %s (pk, ck, n) VALUES (2, 0, 2)");
        assertFallback("n = 2", 2);
        execute("UPDATE %s SET n = 3 WHERE pk = 1 AND ck = 0");
        assertFallback("n = 2", 1);
        flush();
        assertFallback("n >= 1", 2);
        execute("DELETE FROM %s WHERE pk = 2");
        assertFallback("n = 2", 0);
        flush();
        assertFallback("n >= 1", 1);
    }

    @Test
    public void testDisjointSSTablesAndTombstones() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("n", null);
        for (int i = 0; i < 2; i++)
        {
            execute("INSERT INTO %s (pk, ck, n) VALUES (?, 0, 1)", i);
            flush();
        }
        assertPushed("n = 1", 2);
        execute("DELETE FROM %s WHERE pk = 0");
        flush();
        assertFallback("n = 1", 1);

        truncate(false);
        execute("INSERT INTO %s (pk, ck, n) VALUES (1, 0, 1)");
        execute("DELETE FROM %s WHERE pk = 1 AND ck >= 1");
        flush();
        assertFallback("n = 1", 1);
    }

    @Test
    public void testExpiry() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("n", null);
        execute("INSERT INTO %s (pk, ck, n) VALUES (1, 0, 1)");
        execute("INSERT INTO %s (pk, ck, n) VALUES (2, 0, 2) USING TTL 1");
        flush();
        waitForAssert(() -> assertRows(execute("SELECT n FROM %s WHERE pk = 2")));
        assertFallback("n >= 1", 1);
    }

    @Test
    public void testRestrictionsAndOtherAggregates() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("n", null);
        createSAIIndex("s", null);
        execute("INSERT INTO %s (pk, ck, n, s, x) VALUES (1, 0, 1, 'a', 1)");
        execute("INSERT INTO %s (pk, ck, n, s, x) VALUES (1, 1, 1, 'b', 2)");
        execute("INSERT INTO %s (pk, ck, n) VALUES (2, 0, 1)");
        flush();
        assertPushed("n = 1", 3);
        assertFallback("n = 1 AND x = 1 ALLOW FILTERING", 1);
        assertFallback("n = 1 AND s = 'a'", 1);
        assertFallback("token(pk) = token(1) AND n = 1", 2);
        assertFallback("n = 1 LIMIT 1", 3);
        long before = metrics().totalCountPushdowns.getCount();
        assertRows(execute("SELECT count(s) FROM %s WHERE n = 1"), row(2L));
        assertRows(execute("SELECT count(*), sum(x) FROM %s WHERE n = 1"), row(3L, 3));
        assertRowsIgnoringOrder(execute(COUNT + "n = 1 GROUP BY pk"), row(2L), row(1L));
        assertInvalidMessage("PER PARTITION LIMIT is not allowed with aggregate queries.", COUNT + "n = 1 PER PARTITION LIMIT 1");
        assertEquals(before, metrics().totalCountPushdowns.getCount());
    }

    @Test
    public void testInexactNumericOrder() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, d decimal, f float)");
        createSAIIndex("d", null);
        createSAIIndex("f", null);
        execute("INSERT INTO %s (pk, d, f) VALUES (1, 1.0, 1.0)");
        execute("INSERT INTO %s (pk, d, f) VALUES (2, 2.0, NaN)");
        flush();
        assertFallback("d > 1.0", 1);
        assertFallback("f = 1.0", 1);
    }

    @Test
    public void testMultiValuedAndStaticColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, tags list<int>, body text, PRIMARY KEY (pk, ck))");
        createSAIIndex("tags", null);
        createSAIIndex("body", "{'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (pk, ck, tags, body) VALUES (1, 0, [1, 1, 2], 'one two one')");
        flush();
        assertFallback("tags CONTAINS 1", 1);
        assertFallback("body : 'one'", 1);

        createTable("CREATE TABLE %s (pk int, ck int, n int static, PRIMARY KEY (pk, ck))");
        createSAIIndex("n", null);
        execute("INSERT INTO %s (pk, ck, n) VALUES (1, 0, 1)");
        execute("INSERT INTO %s (pk, ck, n) VALUES (1, 1, 1)");
        flush();
        assertFallback("n = 1", 2);
    }

    /**
     * The sensors of a request that returns rows and facets are those of both reads.
     */
    @Test
    public void testSensorsOfRowsWithFacets() throws Throwable
    {
        createTable(SCHEMA);
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (pk, ck, n) VALUES (?, 0, 1)", i);
        flush();

        String sensor = "READ_BYTES_REQUEST." + KEYSPACE + '.' + currentTable();
        try (SimpleClient client = newSimpleClient(ProtocolVersion.V5))
        {
            double rows = client.execute(formatQuery("SELECT n FROM %s LIMIT 1"), ConsistencyLevel.ONE).getCustomPayload().get(sensor).getDouble(0);
            double facets = client.execute(formatQuery("SELECT FACET(n) FROM %s"), ConsistencyLevel.ONE).getCustomPayload().get(sensor).getDouble(0);
            Map<String, ByteBuffer> payload = client.execute(formatQuery("SELECT n FROM %s LIMIT 1 FACET BY n"), ConsistencyLevel.ONE).getCustomPayload();
            assertTrue(rows > 0 && facets > 0);
            assertEquals(rows + facets, payload.get(sensor).getDouble(0), 0);
            assertEquals("{\"n\": [{\"value\": 1, \"count\": 100}]}", ByteBufferUtil.string(payload.get("facets")));
        }
    }

    /**
     * At NODE_LOCAL only the count from the index has sensors, and the read of the facets doesn't report them again.
     */
    @Test
    public void testSensorsOfNodeLocalCountWithFacets() throws Throwable
    {
        createTable(SCHEMA);
        createSAIIndex("n", null);
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (pk, ck, n) VALUES (?, 0, 1)", i);
        flush();

        properties.set(ENABLE_NODELOCAL_QUERIES, true);
        long pushdowns = metrics().totalCountPushdowns.getCount();
        try (SimpleClient client = newSimpleClient(ProtocolVersion.V5))
        {
            ResultMessage<?> response = client.execute(formatQuery(COUNT + "n = 1 FACET BY QUERIES (n = 1)"), ConsistencyLevel.NODE_LOCAL);
            assertEquals(ByteBufferUtil.bytes(100L), ((ResultMessage.Rows) response).result.rows.get(0).get(0));
            assertEquals("{\"queries\": [{\"value\": \"n = 1\", \"count\": 100}]}", ByteBufferUtil.string(response.getCustomPayload().get("facets")));
            assertEquals(pushdowns + 1, metrics().totalCountPushdowns.getCount());
            assertTrue(ReadCostCalculator.lastReadCost > 0);
            assertEquals(ReadCostCalculator.lastReadCost, response.getCustomPayload().get("READ_COST_REQUEST").getDouble(0), 0);
        }
    }

    @Test
    public void testMemtableIndexFlushWithTrieTableAndMultiShard() throws Throwable
    {
        SSTableFormat<?, ?> previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try (WithProperties l0Shards = new WithProperties().set(UCS_L0_SHARDS_ENABLED, true))
        {
            createTable("CREATE TABLE %s (pk int, ck int, n int, s text, PRIMARY KEY (pk, ck)) " +
                        "WITH memtable = 'trie' AND compaction = {'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4', 'min_sstable_size': '0B', 'enabled': false}");
            String nIndex = createSAIIndex("n", null);
            String sIndex = createSAIIndex("s", null);

            for (int pk = 0; pk < 200; pk++)
                execute("INSERT INTO %s (pk, ck, n, s) VALUES (?, 0, ?, ?)", pk, pk % 5, pk % 2 == 0 ? "even" : "odd");
            // Overwrite values in the same memtable before flushing.
            for (int pk = 0; pk < 20; pk++)
                execute("UPDATE %s SET n = 99, s = 'updated' WHERE pk = ? AND ck = 0", pk);
            flush();

            int flushedSSTables = getCurrentColumnFamilyStore().getLiveSSTables().size();
            assertTrue("Expected multi-shard flush", flushedSSTables > 1);
            IndexMetrics nMetrics = getIndexContext(nIndex).getIndexMetrics().orElseThrow();
            IndexMetrics sMetrics = getIndexContext(sIndex).getIndexMetrics().orElseThrow();
            assertEquals(flushedSSTables, nMetrics.memtableIndexFlushCount.getCount());
            assertEquals(0, nMetrics.compactionCount.getCount());
            assertEquals(flushedSSTables, sMetrics.memtableIndexFlushCount.getCount());
            assertEquals(0, sMetrics.compactionCount.getCount());

            long rowsFetchedBefore = metrics().totalRowsFetched.getCount();
            assertPushed("n = 99", 20);
            assertPushed("n = 0", 36);
            assertPushed("n >= 0 AND n <= 4", 180);
            assertPushed("s = 'updated'", 20);
            assertPushed("s = 'even'", 90);
            assertPushed("s = 'odd'", 90);
            assertEquals(rowsFetchedBefore, metrics().totalRowsFetched.getCount());

            // Deletes in a subsequent memtable flush fall back and return exact counts.
            for (int pk = 0; pk < 10; pk++)
                execute("DELETE FROM %s WHERE pk = ? AND ck = 0", pk);
            execute("DELETE n FROM %s WHERE pk = 10 AND ck = 0");
            flush();

            assertEquals(0, nMetrics.compactionCount.getCount());
            assertEquals(0, sMetrics.compactionCount.getCount());
            assertFallback("n = 99", 9);
            assertFallback("s = 'updated'", 10);
            assertFallback("n >= 0", 189);
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
        }
    }

    @Test
    public void testMemtableIndexFlushWithInexactAndOversizedValues() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, f float, d double, s text, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
        String fIndex = createSAIIndex("f", null);
        String dIndex = createSAIIndex("d", null);
        String sIndex = createSAIIndex("s", null);

        execute("INSERT INTO %s (pk, ck, f, d, s) VALUES (1, 0, 1.0, 1.0, 'a')");
        execute("INSERT INTO %s (pk, ck, f, d, s) VALUES (2, 0, NaN, NaN, '')");
        flush();

        for (String name : new String[]{ fIndex, dIndex, sIndex })
        {
            IndexMetrics idxMetrics = getIndexContext(name).getIndexMetrics().orElseThrow();
            assertEquals(1, idxMetrics.memtableIndexFlushCount.getCount());
            assertEquals(0, idxMetrics.compactionCount.getCount());
        }
        assertFallback("f = 1.0", 1);
        assertFallback("d = 1.0", 1);
        assertFallback("s = 'a'", 1);
        assertFallback("s = ''", 1);

        createTable("CREATE TABLE %s (pk int, ck int, s text, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
        String oversizedIndex = createSAIIndex("s", null);
        try (WithProperties skipCoordinatorValidation = new WithProperties().set(SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR, false))
        {
            execute("INSERT INTO %s (pk, ck, s) VALUES (1, 0, 'a')");
            execute("INSERT INTO %s (pk, ck, s) VALUES (1, 1, ?)", "x".repeat(IndexContext.MAX_STRING_TERM_SIZE + 1));
            flush();
        }
        IndexMetrics oversizedMetrics = getIndexContext(oversizedIndex).getIndexMetrics().orElseThrow();
        assertEquals(1, oversizedMetrics.memtableIndexFlushCount.getCount());
        assertEquals(0, oversizedMetrics.compactionCount.getCount());
        assertFallback("s = 'a'", 1);

        // Lowering the string term guardrail before overwriting a long value skips removal in the
        // memtable index and falls back to SSTableIndexWriter on flush so the old posting is not left on disk.
        createTable("CREATE TABLE %s (pk int, ck int, s text, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
        String guardrailIndex = createSAIIndex("s", null);
        String warn = Guardrails.instance.getSaiStringTermSizeWarnThreshold();
        String fail = Guardrails.instance.getSaiStringTermSizeFailThreshold();
        String longValue = "x".repeat(2048);
        try
        {
            execute("INSERT INTO %s (pk, ck, s) VALUES (1, 0, ?)", longValue);
            Guardrails.instance.setSaiStringTermSizeThreshold(null, "128B");
            execute("UPDATE %s SET s = 'short' WHERE pk = 1 AND ck = 0");
        }
        finally
        {
            Guardrails.instance.setSaiStringTermSizeThreshold(warn, fail);
        }
        flush();
        IndexMetrics guardrailMetrics = getIndexContext(guardrailIndex).getIndexMetrics().orElseThrow();
        assertEquals(0, guardrailMetrics.memtableIndexFlushCount.getCount());
        assertEquals(1, guardrailMetrics.compactionCount.getCount());
        assertPushed("s = '" + longValue + "'", 0);
        assertPushed("s = 'short'", 1);
        assertRows(execute("SELECT pk FROM %s WHERE s NOT LIKE 'x%%'"), row(1));

        // Lowering the string term guardrail before overwriting a non-frozen set with a long element
        // falls back to SSTableIndexWriter on flush so the removed element is not left on disk.
        createTable("CREATE TABLE %s (pk int, ck int, vals set<text>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
        String collectionGuardrailIndex = createSAIIndex("vals", null);
        try
        {
            execute("INSERT INTO %s (pk, ck, vals) VALUES (1, 0, ?)", set(longValue, "short"));
            Guardrails.instance.setSaiStringTermSizeThreshold(null, "128B");
            execute("UPDATE %s SET vals = ? WHERE pk = 1 AND ck = 0", Collections.singleton("short"));
        }
        finally
        {
            Guardrails.instance.setSaiStringTermSizeThreshold(warn, fail);
        }
        flush();
        IndexMetrics collectionMetrics = getIndexContext(collectionGuardrailIndex).getIndexMetrics().orElseThrow();
        assertEquals(0, collectionMetrics.memtableIndexFlushCount.getCount());
        assertEquals(1, collectionMetrics.compactionCount.getCount());
        assertEmpty(execute("SELECT pk FROM %s WHERE vals CONTAINS ?", longValue));
        assertRows(execute("SELECT pk FROM %s WHERE vals CONTAINS 'short'"), row(1));
    }

    private TableQueryMetrics.PerTableAll metrics()
    {
        TableQueryMetrics metrics = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).queryMetrics();
        return (TableQueryMetrics.PerTableAll) metrics.perTableMetrics.get(TableQueryMetrics.QueryKind.ALL);
    }

    private void assertFallback(String predicate, long count)
    {
        long before = metrics().totalCountPushdowns.getCount();
        assertRows(execute(COUNT + predicate), row(count));
        assertEquals(predicate, before, metrics().totalCountPushdowns.getCount());
    }

    private void assertPushed(String predicate, long count)
    {
        long before = metrics().totalCountPushdowns.getCount();
        assertRows(execute(COUNT + predicate), row(count));
        assertEquals(predicate, before + 1, metrics().totalCountPushdowns.getCount());
    }
}
