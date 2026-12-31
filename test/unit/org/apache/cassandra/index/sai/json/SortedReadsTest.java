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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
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
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.search.NarrowSearches;
import org.apache.cassandra.index.json.search.UnorderedRows;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.metrics.ClearableHistogram;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.sensors.ActiveSensorsFactory;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.QueryInfoTrackerTest;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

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
        SCORE("{\"query\":{\"match\":{\"title\":\"shoe\"}}}", " LIMIT 100"),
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
            ClearableHistogram liveRows = (ClearableHistogram) table.liveScannedHistogram.tableOrKeyspaceHistogram();
            liveRows.clear();
            assertThat(all(pages(select(order, ""), 100))).as(order.toString()).hasSize(ROWS);
            assertThat(table.rangeLatency.tableOrKeyspaceMetric().latency.getCount() - rangesBefore).as(order.toString()).isEqualTo(1);
            assertThat(table.readLatency.tableOrKeyspaceMetric().latency.getCount() - readsBefore).as(order.toString()).isZero();
            assertThat(liveRows.getCount()).as(order.toString()).isEqualTo(1);
            assertThat(liveRows.getSnapshot().getMax()).as(order.toString()).isEqualTo(ROWS);
            liveRows.clear();
            assertThat(all(pages(select(order, in(SOME)), 100))).as(order.toString()).hasSize(SOME.length);
            assertThat(table.readLatency.tableOrKeyspaceMetric().latency.getCount() - readsBefore).as(order.toString()).isEqualTo(order == Order.VECTOR ? SOME.length : 1);
            if (order == Order.VECTOR)
                continue;
            assertThat(liveRows.getCount()).as(order.toString()).isEqualTo(1);
            assertThat(liveRows.getSnapshot().getMax()).as(order.toString()).isEqualTo(SOME.length);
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
     * Searches whose rows don't match, as only the documents tell.
     */
    private String[] rejecting()
    {
        String filter = "\"must_not\":{\"wildcard\":{\"title.keyword\":\"shoe*\"}}";
        return new String[]{ formatQuery("SELECT * FROM %s WHERE expr(" + index + ", '{\"query\":{\"bool\":{" + filter + "}},\"sort\":[{\"price\":\"asc\"}]}')"),
                             formatQuery("SELECT * FROM %s WHERE expr(" + index + ", '{\"query\":{\"bool\":{\"must\":{\"match\":{\"title\":\"shoe\"}}," + filter + "}}}') LIMIT 100") };
    }

    @Test
    public void testRejectedRows()
    {
        TableMetrics table = getCurrentColumnFamilyStore().metric;
        for (String select : rejecting())
        {
            ClearableHistogram liveRows = (ClearableHistogram) table.liveScannedHistogram.tableOrKeyspaceHistogram();
            liveRows.clear();
            long readsBefore = table.rangeLatency.tableOrKeyspaceMetric().latency.getCount();
            assertThat(sessionNet().execute(select).all()).as(select).isEmpty();
            assertThat(table.rangeLatency.tableOrKeyspaceMetric().latency.getCount() - readsBefore).as(select).isEqualTo(1);
            assertThat(liveRows.getCount()).as(select).isEqualTo(1);
            assertThat(liveRows.getSnapshot().getMax()).as(select).isEqualTo(ROWS);
        }
    }

    @Test
    public void testTombstonesOfRejectedRows()
    {
        for (int i = 0; i < ROWS; i++)
            execute("DELETE note FROM %s WHERE id = ?", "r" + i);
        for (String select : rejecting())
        {
            StorageService.instance.setTombstoneWarnThreshold(ROWS - 5);
            StorageService.instance.setTombstoneFailureThreshold(ROWS + 5);
            ResultSet result = sessionNet().execute(select);
            assertThat(result.all()).as(select).isEmpty();
            assertThat(result.getExecutionInfo().getWarnings()).as(select).anyMatch(warning -> warning.contains("tombstone"));
            StorageService.instance.setTombstoneFailureThreshold(ROWS - 2);
            assertThatThrownBy(() -> sessionNet().execute(select)).as(select).isInstanceOf(ReadFailureException.class);
        }
    }

    private void createRowsInADeletedRange()
    {
        createTable("CREATE TABLE %s (tenant text, id text, doc text, PRIMARY KEY (tenant, id))");
        disableCompaction();
        createJsonIndex();
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (tenant, id, doc) VALUES ('t', ?, ?)", "r" + i, "{\"price\": " + i + ", \"title\": \"shoe\"}");
        flush();
        execute("DELETE FROM %s WHERE tenant = 't' AND id >= 'r' AND id < 's'");
    }

    /**
     * A search by a path doesn't know that a later deletion covers the rows until it reads them, and later searches leave them out. A ranked one can leave them out before.
     */
    @Test
    public void testDeletedRows()
    {
        for (Order order : new Order[]{ Order.PATH, Order.SCORE })
        {
            createRowsInADeletedRange();
            ClearableHistogram tombstones = (ClearableHistogram) getCurrentColumnFamilyStore().metric.tombstoneScannedHistogram.tableOrKeyspaceHistogram();
            tombstones.clear();
            long readBefore = rowsFetched();
            assertThat(all(pages(select(order, ""), 100))).as(order.toString()).isEmpty();
            assertThat(tombstones.getCount()).as(order.toString()).isEqualTo(1);
            long read = rowsFetched() - readBefore;
            if (order == Order.PATH)
                assertThat(read).isEqualTo(ROWS);
            // the lowest bucket is that of 0 and 1
            assertThat(tombstones.getSnapshot().getMax()).as(order.toString()).isEqualTo(Math.max(1, read));
        }
        createRowsInADeletedRange();
        StorageService.instance.setTombstoneWarnThreshold(12);
        StorageService.instance.setTombstoneFailureThreshold(15);
        assertThatThrownBy(() -> pages(select(Order.PATH, ""), 100)).isInstanceOf(ReadFailureException.class);
    }

    /**
     * What the metrics of the table and of the index have of one request.
     */
    private final class Scanned
    {
        private final long fetched;
        private final long tombstones;
        private final long bytes;

        private Scanned(String select)
        {
            this(select, 1);
        }

        private Scanned(String select, int requests)
        {
            TableMetrics table = getCurrentColumnFamilyStore().metric;
            ClearableHistogram live = (ClearableHistogram) table.liveScannedHistogram.tableOrKeyspaceHistogram();
            ClearableHistogram dead = (ClearableHistogram) table.tombstoneScannedHistogram.tableOrKeyspaceHistogram();
            ClearableHistogram size = (ClearableHistogram) table.localReadSize.tableOrKeyspaceHistogram();
            live.clear();
            dead.clear();
            size.clear();
            long before = rowsFetched();
            sessionNet().execute(formatQuery(select)).all();
            assertThat(live.getCount()).as(select).isEqualTo(requests);
            fetched = rowsFetched() - before;
            tombstones = dead.getSnapshot().getMax();
            bytes = size.getSnapshot().getMax();
        }
    }

    private String search(String expression)
    {
        return "SELECT * FROM %s WHERE expr(" + index + ", '" + expression + "')";
    }

    /**
     * A search reads the rows of long strings to compare these, and once more as hits. Expired values that can be purged have a size, but are no tombstones, as in any other read.
     */
    @Test
    public void testPurgeableValues() throws Exception
    {
        String start = "x".repeat(300);
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, note text) WITH gc_grace_seconds = 0");
        disableCompaction();
        createJsonIndex();
        for (int i = 0; i < ROWS; i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "r" + i, "{\"price\": " + i + ", \"code\": \"" + start + i + "\"}");
            execute("UPDATE %s USING TTL 1 SET note = ? WHERE id = ?", "n".repeat(10_000), "r" + i);
        }
        Thread.sleep(2500);
        boolean areEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        try
        {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            Scanned all = new Scanned("SELECT * FROM %s");
            assertThat(all.tombstones).isLessThanOrEqualTo(1);
            assertThat(all.bytes).isGreaterThan(ROWS * 10_000);
            Scanned byPrice = new Scanned(search("{\"sort\": {\"price\": 1}}"));
            assertThat(byPrice.fetched).isEqualTo(ROWS);
            assertThat(byPrice.tombstones).isLessThanOrEqualTo(1);
            assertThat(byPrice.bytes).isEqualTo(all.bytes);
            Scanned byCode = new Scanned(search("{\"sort\": {\"code\": 1}}"));
            assertThat(byCode.tombstones).isLessThanOrEqualTo(1);
            Scanned count = new Scanned(search("{\"filter\": {\"code\": {\"$gte\": \"" + start + "\"}}}").replace("*", "count(*)"));
            assertThat(count.fetched).isEqualTo(ROWS);
            assertThat(count.tombstones).isLessThanOrEqualTo(1);
        }
        finally
        {
            DatabaseDescriptor.setReadThresholdsEnabled(areEnabled);
        }
    }

    /**
     * The read of each row has the static row of its partition again.
     */
    @Test
    public void testDeletedStaticRow()
    {
        createTable("CREATE TABLE %s (tenant text, id text, doc text, s text static, PRIMARY KEY (tenant, id))");
        disableCompaction();
        createJsonIndex();
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (tenant, id, doc) VALUES ('t', ?, ?)", "r" + i, "{\"price\": " + i + '}');
        execute("DELETE s FROM %s WHERE tenant = 't'");
        for (String select : new String[]{ "SELECT * FROM %s", search("{\"filter\": {\"price\": {\"$gte\": 0}}}"), search("{\"sort\": {\"price\": 1}}") })
            assertThat(new Scanned(select).tombstones).as(select).isEqualTo(1);
    }

    /**
     * A row that is read for its place still has a document that expires after the time of the query, whenever it is read.
     */
    @Test
    public void testDocumentsThatExpireAfterTheQuery() throws Throwable
    {
        String start = "x".repeat(300);
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        createJsonIndex();
        long nowInSec = FBUtilities.nowInSeconds();
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?) USING TTL 1", "r" + i, "{\"price\": " + i + ", \"code\": \"" + start + i + "\"}");
        Thread.sleep(2500);
        String range = "{\"filter\": {\"code\": {\"$gte\": \"" + start + "\"}}, \"sort\": {\"price\": 1}}";
        beforeAndAfterFlush(() -> {
            for (String expression : List.of("{\"sort\": {\"code\": 1}}", range))
            {
                assertThat(QueryProcessor.executeInternalWithNowInSec(formatQuery(search(expression)), nowInSec).size()).as(expression).isEqualTo(ROWS);
                assertThat(execute(search(expression)).size()).as(expression).isZero();
            }
        });
    }

    /**
     * A large static row has its size once in each request.
     */
    @Test
    public void testSizeOfStaticRow()
    {
        assertSizeOfStaticRow(30_000, 1);
        // the answer is over the weight of one page
        assertSizeOfStaticRow(100_000, 2);
    }

    private void assertSizeOfStaticRow(int bytes, int requests)
    {
        createTable("CREATE TABLE %s (tenant text, id text, doc text, s text static, PRIMARY KEY (tenant, id))");
        disableCompaction();
        createJsonIndex();
        execute("INSERT INTO %s (tenant, s) VALUES ('t', ?)", "n".repeat(bytes));
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (tenant, id, doc) VALUES ('t', ?, ?)", "r" + i, "{\"price\": " + i + '}');
        boolean areEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        try
        {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            for (String select : new String[]{ "SELECT * FROM %s", search("{\"filter\": {\"price\": {\"$gte\": 0}}}"), search("{\"sort\": {\"price\": 1}}") })
                assertThat(new Scanned(select, select.contains("sort") ? requests : 1).bytes).as(select).isBetween((long) bytes, bytes + 30_000L);
            // each row has the static column in the result
            for (com.datastax.driver.core.Row row : sessionNet().execute(formatQuery(search("{\"sort\": {\"price\": 1}}"))))
                assertThat(row.getString("s")).hasSize(bytes);
        }
        finally
        {
            DatabaseDescriptor.setReadThresholdsEnabled(areEnabled);
        }
    }

    /**
     * A compaction purges the rows with their deletion after a search has found them in the index, and before it reads them.
     */
    @Test
    public void testRowsThatAreGoneWithoutATrace() throws Throwable
    {
        String start = "x".repeat(300);
        for (boolean isCount : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (tenant text, id text, doc text, PRIMARY KEY (tenant, id)) WITH gc_grace_seconds = 0");
            disableCompaction();
            createJsonIndex();
            for (int i = 0; i < ROWS; i++)
                execute("INSERT INTO %s (tenant, id, doc) VALUES ('t', ?, ?)", "r" + i, "{\"price\": " + i + ", \"code\": \"" + start + i + "\"}");
            execute("INSERT INTO %s (tenant, id, doc) VALUES ('t', 'z', ?)", "{\"price\": 1, \"code\": \"" + start + "z\"}");
            flush();
            execute("DELETE FROM %s WHERE tenant = 't' AND id >= 'r' AND id < 's'");
            flush();
            Thread.sleep(2500);
            // the index has only the first characters of the strings, so a count reads all rows
            String select = search("{\"filter\": {\"code\": {\"$gte\": \"" + start + "\"}}}");
            if (isCount)
            {
                Injections.Barrier beforeReads = Injections.newBarrier("first_row", 2, false)
                                                           .add(InvokePointBuilder.newInvokePoint().onClass(UnorderedRows.class).onMethod("readRow"))
                                                           .build();
                Injections.inject(beforeReads);
                try
                {
                    CompletableFuture<Long> count = CompletableFuture.supplyAsync(() -> executeLocalSearch(select.replace("*", "count(*)")).one().getLong("count"));
                    waitForAssert(() -> assertThat(beforeReads.getCount()).isEqualTo(1));
                    compact();
                    beforeReads.countDown();
                    assertThat(count.get(1, TimeUnit.MINUTES)).isEqualTo(1);
                }
                finally
                {
                    Injections.deleteAll();
                }
                continue;
            }
            ReadCommand command = parseReadCommand(select);
            List<String> found = new ArrayList<>();
            try (ReadExecutionController controller = command.executionController(); UnfilteredPartitionIterator partitions = command.executeLocally(controller))
            {
                compact();
                while (partitions.hasNext())
                {
                    try (UnfilteredRowIterator partition = partitions.next())
                    {
                        while (partition.hasNext())
                            found.add(UTF8Type.instance.compose(partition.next().clustering().bufferAt(0)));
                    }
                }
            }
            assertThat(found).containsExactly("z");
        }
    }

    @Test
    public void testDeletedRowsWithoutAnOrder()
    {
        createRowsInADeletedRange();
        Scanned scanned = new Scanned(search("{\"filter\": {\"price\": {\"$gte\": 0}}}"));
        assertThat(scanned.fetched).isEqualTo(ROWS);
        assertThat(scanned.tombstones).isEqualTo(ROWS);
    }

    /**
     * The limit is for the index of each partition that is read.
     */
    @Test
    public void testSizeOfPartitionIndex()
    {
        SSTableFormat<?, ?> format = DatabaseDescriptor.getSelectedSSTableFormat();
        DataStorageSpec.LongBytesBound limit = DatabaseDescriptor.getRowIndexReadSizeFailThreshold();
        boolean areEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        try
        {
            DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get("big"));
            createTable("CREATE TABLE %s (tenant text, id text, doc text, note text, PRIMARY KEY (tenant, id))");
            disableCompaction();
            createJsonIndex();
            for (int i = 0; i < ROWS; i++)
                execute("INSERT INTO %s (tenant, id, doc, note) VALUES ('t', ?, ?, ?)", "r" + i, "{\"price\": " + i + '}', "n".repeat(20_000));
            flush();
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            for (String select : new String[]{ "SELECT * FROM %s WHERE tenant = 't' AND id = 'r3'", search("{\"sort\": {\"price\": 1}}") })
            {
                DatabaseDescriptor.setRowIndexReadSizeFailThreshold(null);
                CacheService.instance.invalidateKeyCache();
                assertThat(sessionNet().execute(formatQuery(select)).all()).as(select).isNotEmpty();
                DatabaseDescriptor.setRowIndexReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(1, DataStorageSpec.DataStorageUnit.BYTES));
                CacheService.instance.invalidateKeyCache();
                assertThatThrownBy(() -> sessionNet().execute(formatQuery(select))).as(select).isInstanceOf(ReadFailureException.class);
            }
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);
            DatabaseDescriptor.setRowIndexReadSizeFailThreshold(limit);
            DatabaseDescriptor.setReadThresholdsEnabled(areEnabled);
        }
    }

    private long rowsFetched()
    {
        for (Index.Group group : getCurrentColumnFamilyStore().indexManager.listIndexGroups())
        {
            if (group instanceof JsonIndexGroup)
                return ((JsonIndexGroup) group).queryMetrics.totalRowsFetched.getCount();
        }
        throw new AssertionError("No JSON index");
    }

    @Test
    public void testSizeOfRejectedRows()
    {
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (id, note) VALUES (?, ?)", "r" + i, "n".repeat(10_000));
        boolean areEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DataStorageSpec.LongBytesBound limit = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        try
        {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            for (String select : rejecting())
            {
                DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(ROWS * 15, DataStorageSpec.DataStorageUnit.KIBIBYTES));
                assertThat(sessionNet().execute(select).all()).as(select).isEmpty();
                DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(ROWS * 5, DataStorageSpec.DataStorageUnit.KIBIBYTES));
                assertThatThrownBy(() -> sessionNet().execute(select)).as(select).isInstanceOf(ReadFailureException.class);
            }
        }
        finally
        {
            DatabaseDescriptor.setLocalReadSizeFailThreshold(limit);
            DatabaseDescriptor.setReadThresholdsEnabled(areEnabled);
        }
    }

    /**
     * The request that counts the rows of the filter before a ranked search reads the ones that the filter names.
     */
    @Test
    public void testRowsReadBeforeASearch()
    {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < ROWS; i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "r" + i, "{\"price\": 1, \"title\": \"shoe" + i + "\"}");
            ids.add("\"r" + i + '"');
        }
        String select = formatQuery("SELECT id FROM %s WHERE expr(" + index + ", '{\"query\":{\"bool\":{\"filter\":{\"ids\":{\"values\":" + ids + "}}, " +
                                    "\"must\":{\"match_bool_prefix\":{\"title\":{\"query\":\"shoe\",\"max_expansions\":5}}}}}}') LIMIT 100");
        TableMetrics table = getCurrentColumnFamilyStore().metric;
        ClearableHistogram liveRows = (ClearableHistogram) table.liveScannedHistogram.tableOrKeyspaceHistogram();
        NarrowSearches.readRows();
        try
        {
            liveRows.clear();
            long before = rowsFetched();
            assertThat(sessionNet().execute(select).all()).hasSize(ROWS);
            // for the count, and in the search for the filter, for the score and as a hit
            assertThat(rowsFetched() - before).isEqualTo(4 * ROWS);
            assertThat(liveRows.getCount()).isEqualTo(2);
            assertThat(liveRows.getSnapshot().getMin()).isLessThanOrEqualTo(ROWS);
            assertThat(liveRows.getSnapshot().getMax()).isGreaterThanOrEqualTo(3 * ROWS);
        }
        finally
        {
            NarrowSearches.reset();
        }
    }

    /**
     * A row that a request reads for its filter, for its score and as a hit counts three times.
     */
    @Test
    public void testEachReadOfARowCounts()
    {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < ROWS; i++)
        {
            execute("INSERT INTO %s (id, doc, note) VALUES (?, ?, ?)", "r" + i, "{\"price\": 1, \"title\": \"shoe" + i + "\"}", "n".repeat(10_000));
            ids.add("\"r" + i + '"');
        }
        String select = formatQuery("SELECT * FROM %s WHERE expr(" + index + ", '{\"query\":{\"bool\":{\"filter\":{\"ids\":{\"values\":" + ids + "}}, " +
                                    "\"must\":{\"match_bool_prefix\":{\"title\":{\"query\":\"shoe\",\"max_expansions\":5}}}}}}') LIMIT ");
        boolean areEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DataStorageSpec.LongBytesBound limit = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        NarrowSearches.readRows();
        try
        {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(ROWS * 35, DataStorageSpec.DataStorageUnit.KIBIBYTES));
            assertThat(sessionNet().execute(select + ROWS).all()).hasSize(ROWS);
            DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(ROWS * 25, DataStorageSpec.DataStorageUnit.KIBIBYTES));
            assertThatThrownBy(() -> sessionNet().execute(select + ROWS)).isInstanceOf(ReadFailureException.class);
            // two of the hits, but all rows for the filter and the score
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
     * For a range the index compares only the first characters of a long string, so it reads all of these rows, and their documents leave out all but one.
     */
    @Test
    public void testRowsReadForLongStrings()
    {
        String start = "x".repeat(300);
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (id, doc, note) VALUES (?, ?, ?)", "r" + i, "{\"price\": 1, \"title\": \"shoe\", \"code\": \"" + start + i + "\"}", "n".repeat(10_000));
        boolean areEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DataStorageSpec.LongBytesBound limit = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        try
        {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(ROWS * 45, DataStorageSpec.DataStorageUnit.KIBIBYTES));
            for (String sort : new String[]{ "doc.price", "doc.title BM25 OF 'shoe'" })
            {
                String select = "SELECT * FROM %s WHERE doc.code >= (text) ? AND doc.code <= (text) ? ORDER BY " + sort + " LIMIT 5";
                assertThat(executeNet(select, start + "7", start + "7").one().getString("id")).as(sort).isEqualTo("r7");
            }
            DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(50, DataStorageSpec.DataStorageUnit.KIBIBYTES));
            for (String sort : new String[]{ "doc.price", "doc.title BM25 OF 'shoe'" })
            {
                String select = "SELECT * FROM %s WHERE doc.code >= (text) ? AND doc.code <= (text) ? ORDER BY " + sort + " LIMIT 5";
                assertThatThrownBy(() -> executeNet(select, start + "7", start + "7")).as(sort).isInstanceOf(ReadFailureException.class);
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
