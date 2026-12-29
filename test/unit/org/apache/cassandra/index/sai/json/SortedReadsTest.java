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
import java.util.Comparator;
import java.util.List;
import java.util.stream.IntStream;

import com.datastax.driver.core.PagingState;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.ReadFailureException;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.search.NarrowSearches;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.sensors.ActiveSensorsFactory;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.QueryInfoTrackerTest;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The checks and counts of a coordinator for sorted queries, which are those of any other read.
 */
public class SortedReadsTest extends JsonIndexTester
{
    private static final int ROWS = 20;
    private static final String[] SOME = { "r1", "r2", "r3", "r5", "r6", "r8", "r13", "r19" };

    /** An order by path, by score and by the distance of a vector. Each has rows at the same place. */
    private enum Order
    {
        PATH("{\"sort\": {\"price\": 1}}", ""),
        SCORE("{\"sort\": {\"$search\": {\"query\": \"shoe\", \"path\": \"title\"}}}", " LIMIT 100"),
        VECTOR("{}", " ORDER BY embedding ANN OF [1, 0] LIMIT 100");

        private final String expression;
        private final String rest;

        Order(String expression, String rest)
        {
            this.expression = expression;
            this.rest = rest;
        }
    }

    private boolean isDenylistEnabled;
    private int tombstoneWarnThreshold;
    private int tombstoneFailureThreshold;

    @BeforeClass
    public static void setUpClass()
    {
        CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS.setBoolean(true);
        CassandraRelevantProperties.SENSORS_FACTORY.setString(ActiveSensorsFactory.class.getName());
        JsonIndexTester.setUpClass();
    }

    @Override
    protected String indexOptions()
    {
        return "{'text_paths': 'title', 'index_analyzer': 'standard'}";
    }

    @Before
    public void createRows() throws Throwable
    {
        // the driver would read the schema of the new table meanwhile
        requireNetwork(server -> {}, cluster -> cluster.withQueryOptions(new com.datastax.driver.core.QueryOptions().setMetadataEnabled(false)));
        sessionNet();
        isDenylistEnabled = DatabaseDescriptor.getPartitionDenylistEnabled();
        tombstoneWarnThreshold = StorageService.instance.getTombstoneWarnThreshold();
        tombstoneFailureThreshold = StorageService.instance.getTombstoneFailureThreshold();
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, note text, embedding vector<float, 2>)");
        disableCompaction();
        createJsonIndex();
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
        for (int i = 0; i < ROWS; i++)
        {
            int place = i / 3;
            execute("INSERT INTO %s (id, doc, embedding) VALUES (?, ?, ?)", "r" + i,
                    "{\"price\": " + place + ", \"title\": \"shoe" + " box".repeat(place) + "\"}", vector(1f, (float) place));
        }
    }

    @After
    public void restoreSettings()
    {
        DatabaseDescriptor.setPartitionDenylistEnabled(isDenylistEnabled);
        DatabaseDescriptor.setDenylistRangeReadsEnabled(false);
        Guardrails.instance.setPageWeightThreshold(null, null);
        StorageService.instance.setTombstoneFailureThreshold(tombstoneFailureThreshold);
        StorageService.instance.setTombstoneWarnThreshold(tombstoneWarnThreshold);
        StorageProxy.instance.registerQueryTracker(QueryInfoTracker.NOOP);
    }

    private String select(Order order, String partitions)
    {
        return formatQuery("SELECT id FROM %s WHERE expr(" + index + ", '" + order.expression + "')" + partitions + order.rest);
    }

    private static String in(String... partitions)
    {
        return " AND id IN ('" + String.join("', '", partitions) + "')";
    }

    private List<List<String>> pages(String query, int pageSize)
    {
        List<List<String>> pages = new ArrayList<>();
        Statement statement = new SimpleStatement(query).setFetchSize(pageSize);
        PagingState state = null;
        do
        {
            ResultSet result = sessionNet().execute(statement.setPagingState(state));
            List<String> page = new ArrayList<>();
            for (int i = result.getAvailableWithoutFetching(); i > 0; i--)
                page.add(result.one().getString(0));
            pages.add(page);
            state = result.getExecutionInfo().getPagingState();
        }
        while (state != null);
        return pages;
    }

    private static List<String> all(List<List<String>> pages)
    {
        List<String> all = new ArrayList<>();
        for (List<String> page : pages)
            all.addAll(page);
        return all;
    }

    @Test
    public void testDenylist()
    {
        String[] byToken = SOME.clone();
        Arrays.sort(byToken, Comparator.comparing(key -> getCurrentColumnFamilyStore().decorateKey(ByteBufferUtil.bytes(key))));
        DatabaseDescriptor.setPartitionDenylistEnabled(true);
        DatabaseDescriptor.setDenylistRangeReadsEnabled(true);
        DatabaseDescriptor.setDenylistConsistencyLevel(ConsistencyLevel.ONE);
        assertThat(StorageProxy.instance.denylistKey(KEYSPACE, currentTable(), byToken[2])).isTrue();
        for (Order order : Order.values())
        {
            // the partition between these two isn't read
            assertThat(all(pages(select(order, in(byToken[1], byToken[3])), 3))).as(order.toString()).containsExactlyInAnyOrder(byToken[1], byToken[3]);
            // any request would be too expensive
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1))
            {
                for (String partitions : new String[]{ in(byToken[2]), in(byToken[1], byToken[2]) })
                {
                    assertThatThrownBy(() -> sessionNet().execute(select(order, partitions))).as(order + partitions)
                                                                                             .isInstanceOf(InvalidQueryException.class)
                                                                                             .hasMessageContaining("Unable to read denylisted partition");
                }
                assertThatThrownBy(() -> sessionNet().execute(select(order, ""))).as(order.toString())
                                                                                 .isInstanceOf(InvalidQueryException.class)
                                                                                 .hasMessageContaining("Attempted to read a range containing 1 denylisted keys");
            }
        }
    }

    @Test
    public void testPageIsOneRead()
    {
        ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE);
        TableMetrics table = getCurrentColumnFamilyStore().metric;
        for (Order order : Order.values())
        {
            QueryInfoTrackerTest.TestQueryInfoTracker tracker = new QueryInfoTrackerTest.TestQueryInfoTracker(KEYSPACE);
            StorageProxy.instance.registerQueryTracker(tracker);
            long rangesBefore = metrics.rangeMetrics.executionTimeMetrics.latency.getCount();
            long ofTableBefore = table.coordinatorScanLatency.tableOrKeyspaceTimer().getCount();
            List<List<String>> pages = pages(select(order, ""), 7);
            assertThat(all(pages)).as(order.toString()).hasSize(ROWS).doesNotHaveDuplicates();
            assertThat(tracker.rangeReads.get()).as(order.toString()).isEqualTo(pages.size());
            assertThat(tracker.readRows.get()).as(order.toString()).isEqualTo(ROWS);
            assertThat(metrics.rangeMetrics.executionTimeMetrics.latency.getCount() - rangesBefore).as(order.toString()).isEqualTo(pages.size());
            assertThat(table.coordinatorScanLatency.tableOrKeyspaceTimer().getCount() - ofTableBefore).as(order.toString()).isEqualTo(pages.size());
            assertThat(tracker.reads.get()).as(order.toString()).isZero();

            long readsBefore = metrics.readMetrics.executionTimeMetrics.latency.getCount();
            long ofLevelBefore = metrics.readMetricsForLevel(ConsistencyLevel.LOCAL_ONE).executionTimeMetrics.latency.getCount();
            ofTableBefore = table.coordinatorReadLatency.tableOrKeyspaceTimer().getCount();
            pages = pages(select(order, in(SOME)), 3);
            assertThat(all(pages)).as(order.toString()).hasSize(SOME.length).doesNotHaveDuplicates();
            assertThat(tracker.reads.get()).as(order.toString()).isEqualTo(pages.size());
            assertThat(metrics.readMetrics.executionTimeMetrics.latency.getCount() - readsBefore).as(order.toString()).isEqualTo(pages.size());
            assertThat(metrics.readMetricsForLevel(ConsistencyLevel.LOCAL_ONE).executionTimeMetrics.latency.getCount() - ofLevelBefore).as(order.toString()).isEqualTo(pages.size());
            // one for each partition, as in other reads of several ones
            assertThat(table.coordinatorReadLatency.tableOrKeyspaceTimer().getCount() - ofTableBefore).as(order.toString()).isEqualTo((long) SOME.length * pages.size());
        }
    }

    /**
     * A search by score fails before its page begins, when it asks for the words.
     */
    @Test
    public void testFailureIsCountedOnce()
    {
        ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1))
        {
            for (Order order : Order.values())
            {
                QueryInfoTrackerTest.TestQueryInfoTracker tracker = new QueryInfoTrackerTest.TestQueryInfoTracker(KEYSPACE);
                StorageProxy.instance.registerQueryTracker(tracker);
                long rangesBefore = metrics.rangeMetrics.failures.getCount();
                long readsBefore = metrics.readMetrics.failures.getCount();
                for (String partitions : new String[]{ "", in(SOME) })
                {
                    String query = select(order, partitions).replace("'{}'", "'{\"filter\": {\"price\": {\"$gte\": 0}}}'");
                    assertThatThrownBy(() -> sessionNet().execute(query)).as(order + partitions)
                                                                         .isInstanceOf(InvalidQueryException.class)
                                                                         .hasMessageContaining("is too expensive.");
                }
                assertThat(metrics.rangeMetrics.failures.getCount() - rangesBefore).as(order.toString()).isEqualTo(1);
                assertThat(metrics.readMetrics.failures.getCount() - readsBefore).as(order.toString()).isEqualTo(1);
                // no tracker is told of a top-K query of the whole table that fails
                assertThat(tracker.errorReads.get()).as(order.toString()).isEqualTo(order == Order.VECTOR ? 1 : 2);
                assertThat(tracker.rangeReads.get() + tracker.reads.get()).as(order.toString()).isZero();
            }
        }
    }

    @Test
    public void testPageWeight()
    {
        for (Order order : Order.values())
        {
            for (String partitions : new String[]{ "", in(SOME) })
            {
                Guardrails.instance.setPageWeightThreshold(null, null);
                List<String> expected = all(pages(select(order, partitions), 100));
                for (int bytes : new int[]{ 1, 100, 200 })
                {
                    Guardrails.instance.setPageWeightThreshold(null, bytes + "B");
                    List<List<String>> pages = pages(select(order, partitions), 100);
                    assertThat(pages.get(0).size()).as("%s%s, %d bytes", order, partitions, bytes).isLessThan(expected.size());
                    if (order == Order.SCORE || order == Order.VECTOR)
                        assertThat(pages(select(order, partitions).replace("SELECT id", "SELECT id, score()"), 100)).as("%s%s, %d bytes", order, partitions, bytes).isEqualTo(pages);
                    // the nearest vectors are all on one page
                    List<String> found = all(pages);
                    assertThat(found).as("%s%s, %d bytes", order, partitions, bytes).isEqualTo(order == Order.VECTOR ? expected.subList(0, found.size()) : expected);
                    if (bytes == 1)
                        assertThat(pages.get(0)).as("%s%s", order, partitions).hasSize(1);
                    // without pages the rows end there, as those of other reads
                    if (order == Order.SCORE)
                        assertThat(pages(select(order, partitions), 5000)).as("%s%s, %d bytes", order, partitions, bytes).containsExactly(pages.get(0));
                }
            }
        }
    }

    @Test
    public void testRequestIsOneLocalRead()
    {
        TableMetrics table = getCurrentColumnFamilyStore().metric;
        for (Order order : Order.values())
        {
            long rangesBefore = table.rangeLatency.tableOrKeyspaceMetric().latency.getCount();
            long readsBefore = table.readLatency.tableOrKeyspaceMetric().latency.getCount();
            assertThat(all(pages(select(order, ""), 100))).as(order.toString()).hasSize(ROWS);
            assertThat(table.rangeLatency.tableOrKeyspaceMetric().latency.getCount() - rangesBefore).as(order.toString()).isEqualTo(1);
            assertThat(table.readLatency.tableOrKeyspaceMetric().latency.getCount() - readsBefore).as(order.toString()).isZero();
            assertThat(all(pages(select(order, in(SOME)), 100))).as(order.toString()).hasSize(SOME.length);
            assertThat(table.readLatency.tableOrKeyspaceMetric().latency.getCount() - readsBefore).as(order.toString()).isEqualTo(order == Order.VECTOR ? SOME.length : 1);
        }
    }

    /**
     * The limit is for all rows of a request, as in any other read.
     */
    @Test
    public void testTombstones()
    {
        for (int i = 0; i < ROWS; i++)
            execute("DELETE note FROM %s WHERE id = ?", "r" + i);
        StorageService.instance.setTombstoneWarnThreshold(12);
        StorageService.instance.setTombstoneFailureThreshold(15);
        for (Order order : Order.values())
        {
            String select = select(order, "").replace("SELECT id", "SELECT *");
            assertThatThrownBy(() -> sessionNet().execute(new SimpleStatement(select).setFetchSize(100))).as(order.toString()).isInstanceOf(ReadFailureException.class);
            if (order != Order.VECTOR)
                assertThat(sessionNet().execute(new SimpleStatement(select).setFetchSize(10)).all()).as(order.toString()).hasSize(ROWS);
        }
    }

    /**
     * The read of each row has both ends of the deleted range around it, which are no tombstones of the row.
     */
    @Test
    public void testRowsInADeletedRange()
    {
        createTable("CREATE TABLE %s (tenant text, id text, doc text, embedding vector<float, 2>, PRIMARY KEY (tenant, id))");
        disableCompaction();
        createJsonIndex();
        createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
        execute("DELETE FROM %s WHERE tenant = 't' AND id >= 'r' AND id < 's'");
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (tenant, id, doc, embedding) VALUES ('t', ?, ?, ?)", "r" + i, "{\"price\": " + i + ", \"title\": \"shoe\"}", vector(1f, (float) i));
        StorageService.instance.setTombstoneWarnThreshold(12);
        StorageService.instance.setTombstoneFailureThreshold(15);
        for (Order order : Order.values())
        {
            String select = select(order, " AND tenant = 't'").replace("SELECT id", "SELECT *");
            assertThat(sessionNet().execute(new SimpleStatement(select).setFetchSize(100)).all()).as(order.toString()).hasSize(ROWS);
        }
    }

    /**
     * A row that a request reads for its filter, for its score and as a hit is one row for the limits, and only as a hit.
     */
    @Test
    public void testRowsAreCountedOnce()
    {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < ROWS; i++)
        {
            execute("INSERT INTO %s (id, doc, note) VALUES (?, ?, ?)", "r" + i, "{\"price\": 1, \"title\": \"shoe" + i + "\"}", "n".repeat(10_000));
            ids.add("\"r" + i + '"');
        }
        String select = formatQuery("SELECT * FROM %s WHERE expr(" + index + ", '{\"filter\": {\"_id\": {\"$in\": " + ids + "}}, \"sort\": {\"$search\": {\"query\": \"shoe\", " +
                                    "\"path\": \"title\", \"prefix\": true, \"maxExpansions\": 5}}}') LIMIT ");
        boolean areEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DataStorageSpec.LongBytesBound limit = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        NarrowSearches.readRows();
        try
        {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(ROWS * 15, DataStorageSpec.DataStorageUnit.KIBIBYTES));
            assertThat(sessionNet().execute(select + ROWS).all()).hasSize(ROWS);
            DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(ROWS * 9, DataStorageSpec.DataStorageUnit.KIBIBYTES));
            assertThatThrownBy(() -> sessionNet().execute(select + ROWS)).isInstanceOf(ReadFailureException.class);
            DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(50, DataStorageSpec.DataStorageUnit.KIBIBYTES));
            assertThat(sessionNet().execute(select + 2).all()).hasSize(2);
        }
        finally
        {
            NarrowSearches.reset();
            DatabaseDescriptor.setLocalReadSizeFailThreshold(limit);
            DatabaseDescriptor.setReadThresholdsEnabled(areEnabled);
        }
    }

    /**
     * The vectors of all rows are compared, and two of the rows are hits.
     */
    @Test
    public void testComparedVectorsAreNotCounted()
    {
        String[] ids = IntStream.range(0, ROWS).mapToObj(i -> "r" + i).toArray(String[]::new);
        String select = select(Order.VECTOR, "").replace("SELECT id", "SELECT *").replace("LIMIT 100", "LIMIT ");
        boolean areEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DataStorageSpec.LongBytesBound limit = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        try
        {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(2, DataStorageSpec.DataStorageUnit.KIBIBYTES));
            assertThat(sessionNet().execute(select + 2).all()).hasSize(2);
            assertThatThrownBy(() -> sessionNet().execute(select + ROWS)).isInstanceOf(ReadFailureException.class);
            String named = select(Order.VECTOR, in(ids)).replace("SELECT id", "SELECT *");
            assertThat(sessionNet().execute(named).all()).hasSize(ROWS);
        }
        finally
        {
            DatabaseDescriptor.setLocalReadSizeFailThreshold(limit);
            DatabaseDescriptor.setReadThresholdsEnabled(areEnabled);
        }
    }

    /**
     * For a range the index compares only the first characters of a long string, so it finds all of these rows, and their documents leave out all but one.
     */
    @Test
    public void testRowsThatDoNotMatchAreNotCounted()
    {
        String start = "x".repeat(300);
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (id, doc, note) VALUES (?, ?, ?)", "r" + i, "{\"price\": 1, \"title\": \"shoe\", \"code\": \"" + start + i + "\"}", "n".repeat(10_000));
        boolean areEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DataStorageSpec.LongBytesBound limit = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        try
        {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(50, DataStorageSpec.DataStorageUnit.KIBIBYTES));
            for (String sort : new String[]{ "{\"price\": 1}", "{\"$search\": {\"query\": \"shoe\", \"path\": \"title\"}}" })
            {
                String select = "SELECT * FROM %s WHERE expr(" + index + ", '{\"filter\": {\"code\": {\"$gte\": \"" + start + "7\", \"$lte\": \"" + start + "7\"}}, \"sort\": " + sort + "}') LIMIT 5";
                assertThat(sessionNet().execute(formatQuery(select)).one().getString("id")).as(sort).isEqualTo("r7");
            }
        }
        finally
        {
            DatabaseDescriptor.setLocalReadSizeFailThreshold(limit);
            DatabaseDescriptor.setReadThresholdsEnabled(areEnabled);
        }
    }

    @Test
    public void testSensors()
    {
        for (Order order : Order.values())
        {
            for (String partitions : new String[]{ "", in(SOME) })
            {
                ClientState client = ClientState.forInternalCalls();
                QueryProcessor.getStatement(select(order, partitions), client).execute(new QueryState(client), QueryOptions.DEFAULT, Dispatcher.RequestTime.forImmediateExecution());
                RequestSensors sensors = RequestTracker.instance.get();
                RequestTracker.instance.set(null);
                assertThat(sensors).as(order + partitions).isNotNull();
                for (Type type : new Type[]{ Type.READ_BYTES, Type.READ_EXECUTION_TIME })
                    assertThat(sensors.getSensor(Context.from(currentTableMetadata()), type).get().getValue()).as(order + partitions + ' ' + type).isGreaterThan(0);
            }
        }
    }
}
