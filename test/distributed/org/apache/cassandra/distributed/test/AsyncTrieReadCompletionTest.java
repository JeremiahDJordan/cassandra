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

package org.apache.cassandra.distributed.test;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.SimpleStatement;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.exceptions.ReadTimeoutException;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessage;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.impl.DistributedTestSnitch;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.ActiveSensorsFactory;
import org.apache.cassandra.sensors.Sensor;
import org.apache.cassandra.sensors.SensorEncoder;
import org.apache.cassandra.sensors.SensorsCustomParams;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.QueryInfoTrackerTest.TestQueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.reads.trie.RefCountedTrieBuffer;
import org.apache.cassandra.service.reads.trie.TrieReadCommand;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.ServerError;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.transport.messages.ExecuteMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.transport.messages.StartupMessage;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SENSORS_FACTORY;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Runs the tests of {@link AsyncReadCompletionTest} on the trie read path, and tests SELECTs of plain columns, which
 * a connection that negotiated trie rows gets as such. Every test checks that the pooled buffers of its responses are
 * released.
 */
public class AsyncTrieReadCompletionTest extends AsyncReadCompletionTest
{
    private static final Map<String, String> TRIE_ROWS_OPTIONS = Map.of(StartupMessage.CQL_VERSION, "3.0.0", StartupMessage.TRIE_FORMAT, "1");

    private static WithProperties properties;
    private static ExecutorService clientExecutor;
    private static SimpleClient client;
    // a connection that didn't negotiate trie rows
    private static SimpleClient rowsClient;
    private static volatile CountDownLatch releaseRequestThread;

    @BeforeClass
    public static void setupCluster() throws Throwable
    {
        properties = new WithProperties().set(SENSORS_FACTORY, TestSensorsFactory.class.getName());
        // the budget lets replicas count the deletions they read, so that the tombstone thresholds apply
        setupCluster(Verb.TRIE_READ_REQ, config -> config.set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                         .set("trie_read_exact_tombstone_budget", 64)
                                                         .set("sstable.selected_format", TrieTableFormat.NAME)
                                                         .set("trie_read_path_enabled", true)
                                                         .set("trie_native_protocol_enabled", true)
                                                         .set("native_transport_async_write_completion_enabled", true));
        DatabaseDescriptor.clientInitialization();
        clientExecutor = Executors.newSingleThreadExecutor();
        client = client(TRIE_ROWS_OPTIONS);
        rowsClient = client(Map.of(StartupMessage.CQL_VERSION, "3.0.0"));
    }

    @AfterClass
    public static void closeClient()
    {
        if (client != null)
            client.close();
        if (rowsClient != null)
            rowsClient.close();
        if (clientExecutor != null)
            clientExecutor.shutdownNow();
        if (properties != null)
            properties.close();
    }

    @After
    public void checkBuffersReleased()
    {
        cluster.filters().reset();
        for (int node = 1; node <= 3; node++)
        {
            int n = node;
            await().atMost(30, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(cluster.get(n).callOnInstance(() -> RefCountedTrieBuffer.activePooledCount())).isZero());
        }
    }

    @Test
    @Override
    public void testReadRepairReadTimeout()
    {
        // the metric that the overridden test checks doesn't count trie reads
        writeMismatch(5, 2, 3);
        dropDataReadsOfReadRepair();

        assertThatThrownBy(() -> session().execute(read("SELECT abs(v) AS v FROM %s.t WHERE k = 5", ConsistencyLevel.QUORUM)))
            .isInstanceOfSatisfying(ReadTimeoutException.class,
                                    e -> assertThat(e.getConsistencyLevel()).isEqualTo(com.datastax.driver.core.ConsistencyLevel.QUORUM));
    }

    @Test
    public void testTakesTriePath()
    {
        insert(20, 0, 20);
        insert(29, 0, 29);

        for (String selection : List.of("v", "abs(v) AS v"))
        {
            SimpleStatement statement = read("SELECT " + selection + " FROM %s.t WHERE k = 20", ConsistencyLevel.QUORUM);
            assertTakesTriePath(() -> assertThat(session().execute(statement).one().getInt("v")).isEqualTo(20));
            assertThat(countOverLimit(() -> session().execute(statement))).isOne();
        }
        assertTakesTriePath(() -> assertThat(select(client, "SELECT v FROM %s.t WHERE k = ?", 20)).isInstanceOf(ResultMessage.TrieRows.class));
        for (SimpleClient reader : List.of(client, rowsClient))
        {
            ResultMessage.Prepared in = reader.prepare(withKeyspace("SELECT v FROM %s.t WHERE k IN (20, 29)"));
            assertTakesTriePath(() -> assertThat(rows(execute(reader, in, org.apache.cassandra.db.ConsistencyLevel.QUORUM, null, PageSize.NONE, null))).isEqualTo(2));
        }
    }

    private static void assertTakesTriePath(Runnable read)
    {
        assertThat(countRequests(Verb.TRIE_READ_REQ, read)).isPositive();
        assertThat(countRequests(Verb.READ_REQ, read)).isZero();
    }

    /**
     * Runs the read, and returns how many requests of the given verb node 1 sends for it.
     */
    private static int countRequests(Verb verb, Runnable read)
    {
        AtomicInteger requests = new AtomicInteger();
        IMessageFilters.Filter count = cluster.filters().outbound().verbs(verb.id).from(1).messagesMatching((from, to, message) -> {
            requests.incrementAndGet();
            return false;
        }).drop();
        read.run();
        count.off();
        return requests.get();
    }

    @Test
    public void testTableThatCachesRowsTakesOrdinaryPath()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_row_cache (k int PRIMARY KEY, v int) WITH caching = {'keys': 'ALL', 'rows_per_partition': 'ALL'}"));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_row_cache (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);

        SimpleStatement statement = read("SELECT v FROM %s.t_row_cache WHERE k = 1", ConsistencyLevel.QUORUM);
        Runnable read = () -> assertThat(session().execute(statement).one().getInt("v")).isEqualTo(1);
        assertThat(countRequests(Verb.READ_REQ, read)).isPositive();
        assertThat(countRequests(Verb.TRIE_READ_REQ, read)).isZero();
        assertThat(countOverLimit(read)).isOne();
    }

    @Test
    public void testPagesAfterPreparedWrites()
    {
        ResultMessage.Prepared insert = client.prepare(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (?, ?, ?)"));
        for (int c = 0; c < 20; c++)
            client.executePrepared(insert, List.of(bytes(21), bytes(c), bytes(c)), org.apache.cassandra.db.ConsistencyLevel.QUORUM);

        for (SimpleClient reader : List.of(client, rowsClient))
        {
            ResultMessage.Prepared select = reader.prepare(withKeyspace("SELECT k, c FROM %s.t WHERE k = ?"));
            PagingState pagingState = null;
            int firstClustering = 0;
            for (int pageRows : new int[]{ 8, 8, 4 })
            {
                Message.Response page = execute(reader, select, 21, PageSize.inRows(8), pagingState);
                assertThat(keys(reader, page)).containsOnly(21).hasSize(pageRows);
                if (reader == rowsClient)
                    assertThat(column(page, 1)).startsWith(firstClustering).isSorted();
                firstClustering += pageRows;
                pagingState = pagingState(page);
            }
            assertThat(pagingState).isNull();
        }
    }

    @Test
    public void testWaitingNativeReadDoesNotHoldRequestThread() throws Throwable
    {
        insert(22, 0, 22);
        insert(23, 0, 23);

        for (SimpleClient reader : List.of(client, rowsClient))
        {
            Future<Message.Response> waiting = startWaitingRead(reader, 22);
            assertThat(rows(select(reader == client ? rowsClient : client, "SELECT v FROM %s.t WHERE k = ?", 23))).isOne();
            assertThat(waiting.isDone()).isFalse();
            assertError(waiting.get(30, TimeUnit.SECONDS), org.apache.cassandra.exceptions.ReadTimeoutException.class);
        }
    }

    @Test
    public void testConnectionClosedWhileReadWaits() throws Throwable
    {
        insert(24, 0, 24);
        long timeouts = readTimeouts();
        int connections = connectedClients();
        SimpleClient closing = client(TRIE_ROWS_OPTIONS);
        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertThat(connectedClients()).isEqualTo(connections + 1));

        // node 2 sends its response after the connection is closed
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        cluster.filters().outbound().verbs(Verb.TRIE_READ_RSP.id).from(2).to(1).messagesMatching((from, to, message) -> {
            held.countDown();
            Uninterruptibles.awaitUninterruptibly(closed, READ_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return false;
        }).drop();
        ResultMessage.Prepared select = closing.prepare(withKeyspace("SELECT v FROM %s.t WHERE k = ?"));
        Future<Message.Response> response = clientExecutor.submit(() -> execute(closing, select, org.apache.cassandra.db.ConsistencyLevel.ALL, 24, PageSize.NONE, null));
        try
        {
            assertThat(held.await(30, TimeUnit.SECONDS)).isTrue();
            closing.close();
            await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertThat(connectedClients()).isEqualTo(connections));
            assertThat(asyncReadsInFlight()).isOne();
        }
        finally
        {
            closed.countDown();
            response.cancel(true);
        }
        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertThat(asyncReadsInFlight()).isZero());
        assertThat(readTimeouts()).isEqualTo(timeouts);
    }

    @Test
    public void testTrieRowsDigestMismatch()
    {
        writeMismatch(25, 2);
        assertRepairsOnRequestThread(() -> assertThat(rows(selectAtAll(25))).isEqualTo(1));
        for (int node = 1; node <= 3; node++)
            assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT v FROM %s.t WHERE k = 25")), row(1));
    }

    /// The replicas only send what is queried of the map, and have the cells of such a small one in one payload.
    @Test
    public void testSelectedElement() throws Throwable
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_elements (k int PRIMARY KEY, m map<int, int>) WITH speculative_retry = 'NEVER'"));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_elements (k, m) VALUES (0, { 1 : 1, 2 : 2, 3 : 3 })"), ConsistencyLevel.ALL);
        cluster.forEach(instance -> instance.flush(KEYSPACE));
        SimpleStatement select = read("SELECT m[1] AS v FROM %s.t_elements WHERE k = 0", ConsistencyLevel.ALL);

        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        cluster.filters().outbound().verbs(Verb.TRIE_READ_RSP.id).from(3).to(1).messagesMatching((from, to, message) -> {
            held.countDown();
            Uninterruptibles.awaitUninterruptibly(release, READ_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return false;
        }).drop();
        // node 2 sends the data, and the others digests
        InetAddress dataReplica = cluster.get(2).broadcastAddress().getAddress();
        int port = cluster.get(2).broadcastAddress().getPort();
        cluster.get(1).runOnInstance(() -> {
            DistributedTestSnitch.sortByProximityAddressOverride = InetAddressAndPort.getByAddressOverrideDefaults(dataReplica, port);
            releaseRequestThread = new CountDownLatch(1);
        });
        try
        {
            ResultSetFuture result = session().executeAsync(select);
            assertThat(held.await(30, TimeUnit.SECONDS)).isTrue();
            // equal responses need no request thread, and the only one is busy
            assertThat(cluster.get(1).callOnInstance(() -> {
                CountDownLatch busy = new CountDownLatch(1);
                CountDownLatch done = releaseRequestThread;
                Stage.NATIVE_TRANSPORT_REQUESTS.execute(() -> {
                    busy.countDown();
                    Uninterruptibles.awaitUninterruptibly(done, 1, TimeUnit.MINUTES);
                });
                return Uninterruptibles.awaitUninterruptibly(busy, 30, TimeUnit.SECONDS);
            })).isTrue();
            release.countDown();
            assertThat(result.getUninterruptibly(30, TimeUnit.SECONDS).one().getInt("v")).isEqualTo(1);
        }
        finally
        {
            release.countDown();
            cluster.get(1).runOnInstance(() -> {
                DistributedTestSnitch.sortByProximityAddressOverride = null;
                releaseRequestThread.countDown();
            });
        }
        cluster.filters().reset();

        cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_elements SET m[1] = 4 WHERE k = 0"));
        assertRepairsOnRequestThread(() -> assertThat(session().execute(select).one().getInt("v")).isEqualTo(4));
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT m[1] FROM %s.t_elements WHERE k = 0")), row(4));
    }

    @Test
    public void testTrieRowsReadRepairWriteTimeout()
    {
        writeMismatch(26, 2);
        assertRepairWriteTimesOut(() -> selectAtAll(26));
    }

    private static void assertRepairWriteTimesOut(Supplier<Message.Response> read)
    {
        cluster.filters().verbs(Verb.READ_REPAIR_REQ.id).from(1).drop();
        assertError(read.get(), org.apache.cassandra.exceptions.ReadTimeoutException.class);
    }

    @Test
    public void testTrieRowsWarnings()
    {
        insert(30, 0, 30);
        assertWarnsOnceOfReadSize(() -> {
            Message.Response response = selectAtAll(30);
            assertThat(response).isInstanceOf(ResultMessage.TrieRows.class);
            return response.getWarnings();
        });
    }

    @Test
    public void testTrieRowsReplicaFailure()
    {
        for (int c = 0; c < 10; c++)
            cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t WHERE k = 27 AND c = ?"), ConsistencyLevel.ALL, c);
        assertError(selectAtAll(27), org.apache.cassandra.exceptions.ReadFailureException.class);
    }

    @Test
    public void testReadSizeFailure()
    {
        insert(28, 0, 0);
        insert(28, 1, 1);
        for (SimpleClient reader : List.of(client, rowsClient))
        {
            cluster.get(1).runOnInstance(() -> {
                DatabaseDescriptor.setReadThresholdsEnabled(true);
                DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(1));
            });
            try
            {
                Message.Response response = select(reader, "SELECT v FROM %s.t WHERE k = ?", 28);
                assertError(response, org.apache.cassandra.exceptions.ReadFailureException.class);
                assertThat(((org.apache.cassandra.exceptions.ReadFailureException) ((ErrorMessage) response).error).failureReasonByEndpoint.values())
                    .containsExactly(RequestFailureReason.READ_SIZE);
            }
            finally
            {
                cluster.get(1).runOnInstance(() -> {
                    DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(null);
                    DatabaseDescriptor.setReadThresholdsEnabled(false);
                });
            }
            assertThat(rows(select(reader, "SELECT v FROM %s.t WHERE k = ?", 28))).isEqualTo(2);
        }
    }

    @Test
    public void testFailureToEncodeSensors()
    {
        insert(33, 0, 33);
        cluster.get(1).runOnInstance(() -> {
            SensorsCustomParams.setViaNativeProtocol(true);
            TestSensorsFactory.fails = true;
        });
        try
        {
            assertError(select(client, "SELECT v FROM %s.t WHERE k = ?", 33), ServerError.class);
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> {
                SensorsCustomParams.setViaNativeProtocol(false);
                TestSensorsFactory.fails = false;
            });
        }
        assertThat(rows(select(client, "SELECT v FROM %s.t WHERE k = ?", 33))).isOne();
    }

    @Test
    public void testTrackedRowsAndSensors()
    {
        for (int k = 34; k < 36; k++)
        {
            for (int c = 0; c < 2; c++)
                insert(k, c, c);
        }
        cluster.get(1).runOnInstance(() -> {
            SensorsCustomParams.setViaNativeProtocol(true);
            StorageProxy.instance.registerQueryTracker(new TestQueryInfoTracker(KEYSPACE));
        });
        try
        {
            for (SimpleClient reader : List.of(client, rowsClient))
            {
                assertTracksRowsAndSensors(reader, "k = 34", 2);
                assertTracksRowsAndSensors(reader, "k IN (34, 35)", 4);
            }
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> {
                SensorsCustomParams.setViaNativeProtocol(false);
                StorageProxy.instance.registerQueryTracker(QueryInfoTracker.NOOP);
            });
        }
    }

    private static void assertTracksRowsAndSensors(SimpleClient reader, String restriction, int expectedRows)
    {
        int tracked = trackedRows();
        ResultMessage.Prepared select = prepareSelect(reader, withKeyspace("%s.t WHERE " + restriction));
        Message.Response response = execute(reader, select, org.apache.cassandra.db.ConsistencyLevel.QUORUM, null, PageSize.NONE, null);
        assertThat(rows(response)).isEqualTo(expectedRows);
        assertThat(trackedRows()).isEqualTo(tracked + expectedRows);
        assertThat(response.getCustomPayload()).containsKey(withKeyspace("READ_BYTES_REQUEST.%s.t"));
    }

    private static int trackedRows()
    {
        return cluster.get(1).callOnInstance(() -> ((TestQueryInfoTracker) StorageProxy.queryTracker()).readRows.get());
    }

    @Test
    public void testLegacyReadAfterSchemaMismatch()
    {
        String keyspace = KEYSPACE + "_lag";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        try
        {
            cluster.schemaChange("CREATE TABLE " + keyspace + ".t (k int PRIMARY KEY, v int, dropped1 int, dropped2 int)");
            cluster.schemaChange("ALTER TABLE " + keyspace + ".t DROP dropped1");
            int k = key(cluster, keyspace, false);
            cluster.coordinator(1).execute("INSERT INTO " + keyspace + ".t (k, v) VALUES (?, 1)", ConsistencyLevel.ONE, k);
            ResultMessage.Prepared before = client.prepare("SELECT v FROM " + keyspace + ".t WHERE k = ?");
            assertThat(execute(client, before, k, PageSize.NONE, null)).isInstanceOf(ResultMessage.TrieRows.class);

            // the only replica of the partition doesn't learn that node 1 drops another column
            cluster.filters().outbound().verbs(Verb.SCHEMA_PUSH_REQ.id, Verb.SCHEMA_PULL_RSP.id).from(1).drop();
            cluster.get(1).schemaChangeInternal("ALTER TABLE " + keyspace + ".t DROP dropped2");
            ResultMessage.Prepared after = client.prepare("SELECT v FROM " + keyspace + ".t WHERE k = ?");
            Message.Response response = execute(client, after, k, PageSize.NONE, null);
            assertThat(response).isInstanceOf(ResultMessage.Rows.class);
            assertThat(rows(response)).isEqualTo(1);
        }
        finally
        {
            cluster.filters().reset();
            cluster.schemaChange("DROP KEYSPACE " + keyspace);
        }
    }

    @Test
    public void testReadsThatContactOnlyCoordinatorKeepBlockingPath()
    {
        for (int k = 80; k < 82; k++)
            insert(k, 0, k);
        String keyspace = KEYSPACE + "_in_rf1";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        cluster.schemaChange("CREATE TABLE " + keyspace + ".t (k int PRIMARY KEY, v int)");
        int local = key(cluster, keyspace, true);
        int remote = key(cluster, keyspace, false);

        for (SimpleClient reader : List.of(client, rowsClient))
        {
            for (String restriction : List.of("k = 80", "k IN (80, 81)"))
            {
                ResultMessage.Prepared select = prepareSelect(reader, withKeyspace("%s.t WHERE " + restriction));
                assertThat(overLimit(reader, select, org.apache.cassandra.db.ConsistencyLevel.ONE)).isZero();
                assertThat(overLimit(reader, select, org.apache.cassandra.db.ConsistencyLevel.LOCAL_ONE)).isZero();
                assertThat(overLimit(reader, select, org.apache.cassandra.db.ConsistencyLevel.QUORUM)).isOne();
            }
            // one partition on another node is enough
            ResultMessage.Prepared select = prepareSelect(reader, String.format("%s.t WHERE k IN (%d, %d)", keyspace, local, remote));
            assertThat(overLimit(reader, select, org.apache.cassandra.db.ConsistencyLevel.ONE)).isOne();
        }
    }

    private static long overLimit(SimpleClient reader, ResultMessage.Prepared select, org.apache.cassandra.db.ConsistencyLevel consistencyLevel)
    {
        return countOverLimit(() -> assertThat(execute(reader, select, consistencyLevel, null, PageSize.NONE, null)).isInstanceOf(ResultMessage.class));
    }

    @Test
    public void testInDoesNotHoldRequestThread() throws Throwable
    {
        for (int k = 40; k < 44; k++)
            insert(k, 0, k);
        insert(44, 0, 44);

        for (SimpleClient reader : List.of(client, rowsClient))
        {
            // node 2 never gets the request for one of the partitions
            CountDownLatch dropped = new CountDownLatch(1);
            IMessageFilters.Filter drop = cluster.filters().verbs(readVerb.id).from(1).to(2).messagesMatching((from, to, message) -> {
                boolean first = dropped.getCount() > 0;
                dropped.countDown();
                return first;
            }).drop();
            ResultMessage.Prepared in = prepareSelect(reader, withKeyspace("%s.t WHERE k IN (40, 41, 42, 43)"));
            Future<Message.Response> waiting = clientExecutor.submit(() -> execute(reader, in, org.apache.cassandra.db.ConsistencyLevel.ALL, null, PageSize.NONE, null));
            assertThat(dropped.await(30, TimeUnit.SECONDS)).isTrue();

            assertThat(session().execute(read("SELECT v FROM %s.t WHERE k = 44", ConsistencyLevel.ALL)).one().getInt("v")).isEqualTo(44);
            assertThat(waiting.isDone()).isFalse();
            assertError(waiting.get(30, TimeUnit.SECONDS), org.apache.cassandra.exceptions.ReadTimeoutException.class);
            drop.off();
            assertThat(rows(execute(reader, in, org.apache.cassandra.db.ConsistencyLevel.ALL, null, PageSize.NONE, null))).isEqualTo(4);
        }
    }

    @Test
    public void testInDigestMismatches()
    {
        int k = 50;
        for (SimpleClient reader : List.of(client, rowsClient))
        {
            int first = k;
            insert(first, 0, 1);
            writeMismatch(first + 1, 2);
            insert(first + 2, 0, 1);
            writeMismatch(first + 3, 3);

            ResultMessage.Prepared in = prepareSelect(reader, withKeyspace(String.format("%%s.t WHERE k IN (%d, %d, %d, %d)", first, first + 1, first + 2, first + 3)));
            assertRepairsOnRequestThread(() -> assertThat(rows(execute(reader, in, org.apache.cassandra.db.ConsistencyLevel.ALL, null, PageSize.NONE, null))).isEqualTo(4));
            for (int partition = first; partition < first + 4; partition++)
            {
                for (int node = 1; node <= 3; node++)
                    assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT v FROM %s.t WHERE k = ?"), partition), row(1));
            }
            k += 4;
        }
    }

    @Test
    public void testInReadRepairWriteTimeout()
    {
        writeMismatch(96, 2);
        writeMismatch(97, 2);
        for (SimpleClient reader : List.of(client, rowsClient))
        {
            ResultMessage.Prepared in = prepareSelect(reader, withKeyspace("%s.t WHERE k IN (96, 97)"));
            assertRepairWriteTimesOut(() -> execute(reader, in, org.apache.cassandra.db.ConsistencyLevel.ALL, null, PageSize.NONE, null));
        }
    }

    @Test
    public void testInReplicaFailure()
    {
        for (int k = 60; k < 63; k++)
            insert(k, 0, k);
        for (int c = 0; c < 10; c++)
            cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t WHERE k = 61 AND c = ?"), ConsistencyLevel.ALL, c);

        for (SimpleClient reader : List.of(client, rowsClient))
        {
            ResultMessage.Prepared in = prepareSelect(reader, withKeyspace("%s.t WHERE k IN (60, 61, 62)"));
            long failures = readFailures();
            assertError(execute(reader, in, org.apache.cassandra.db.ConsistencyLevel.ALL, null, PageSize.NONE, null), org.apache.cassandra.exceptions.ReadFailureException.class);
            assertThat(readFailures()).isEqualTo(failures + 1);
        }
    }

    @Test
    public void testInLimit()
    {
        for (int k = 70; k < 73; k++)
        {
            for (int c = 0; c < 3; c++)
                insert(k, c, c);
        }
        for (SimpleClient reader : List.of(client, rowsClient))
        {
            ResultMessage.Prepared in = prepareSelect(reader, withKeyspace("%s.t WHERE k IN (70, 71, 72) LIMIT 5"));
            Runnable read = () -> assertThat(rows(execute(reader, in, org.apache.cassandra.db.ConsistencyLevel.QUORUM, null, PageSize.NONE, null))).isEqualTo(5);
            read.run();
            // TrieNativeReadExecutor reads the partitions one after the other
            assertThat(countOverLimit(read)).isEqualTo(reader == client ? 0 : 1);
        }
    }

    @Test
    public void testInWithPageSize()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_unclustered (k int PRIMARY KEY, v int)"));
        for (int k = 0; k < 4; k++)
        {
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_unclustered (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, k, k);
            insert(98 + k, 0, 0);
        }
        for (SimpleClient reader : List.of(client, rowsClient))
        {
            ResultMessage.Prepared in = reader.prepare(withKeyspace("SELECT k, v FROM %s.t_unclustered WHERE k IN (0, 1, 2, 3)"));
            for (int pageSize = 4; pageSize <= 5; pageSize++)
            {
                PageSize size = PageSize.inRows(pageSize);
                assertThat(countOverLimit(() -> assertThat(keys(reader, executeAtQuorum(reader, in, size, null))).containsExactly(0, 1, 2, 3))).isOne();
                Message.Response response = executeAtQuorum(reader, in, size, null);
                assertThat(keys(reader, response)).containsExactly(0, 1, 2, 3);
                if (reader == rowsClient)
                    assertThat(column(response, 1)).containsExactly(0, 1, 2, 3);
            }

            // each partition may fill the page
            ResultMessage.Prepared clustered = reader.prepare(withKeyspace("SELECT k, c FROM %s.t WHERE k IN (98, 99, 100, 101)"));
            assertThat(countOverLimit(() -> assertThat(keys(reader, executeAtQuorum(reader, clustered, PageSize.inRows(5), null))).containsExactly(98, 99, 100, 101))).isZero();
        }
    }

    @Test
    public void testInWithPerPartitionLimitResumed()
    {
        for (int k = 90; k < 93; k++)
        {
            for (int c = 0; c < 4; c++)
                insert(k, c, c);
        }
        for (SimpleClient reader : List.of(client, rowsClient))
        {
            ResultMessage.Prepared in = reader.prepare(withKeyspace("SELECT k, c FROM %s.t WHERE k IN (90, 91, 92) PER PARTITION LIMIT 3"));

            // ends after the first row of the second partition
            Message.Response first = executeAtQuorum(reader, in, PageSize.inRows(4), null);
            assertThat(keys(reader, first)).containsExactly(90, 90, 90, 91);
            PagingState pagingState = pagingState(first);
            assertThat(pagingState).isNotNull();

            // has room for the rows of both partitions left: two and three
            Runnable second = () -> {
                Message.Response page = executeAtQuorum(reader, in, PageSize.inRows(6), pagingState);
                assertThat(keys(reader, page)).containsExactly(91, 91, 92, 92, 92);
                if (reader == rowsClient)
                    assertThat(column(page, 1)).containsExactly(1, 2, 0, 1, 2);
            };
            second.run();
            assertThat(countOverLimit(second)).isOne();
        }
    }

    @Test
    public void testInSpeculativeRetry()
    {
        for (int k = 10; k < 14; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_speculating (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, k, k);
        updateSpeculationThreshold("t_speculating");

        dropReadsToFirstRemoteReplica();
        for (SimpleClient reader : List.of(client, rowsClient))
        {
            ResultMessage.Prepared in = prepareSelect(reader, withKeyspace("%s.t_speculating WHERE k IN (10, 11, 12, 13)"));
            long retries = speculativeRetries("t_speculating");
            long start = Clock.Global.nanoTime();
            assertThat(rows(execute(reader, in, org.apache.cassandra.db.ConsistencyLevel.QUORUM, null, PageSize.NONE, null))).isEqualTo(4);
            assertThat(TimeUnit.NANOSECONDS.toSeconds(Clock.Global.nanoTime() - start)).isLessThan(READ_TIMEOUT_SECONDS);
            assertThat(speculativeRetries("t_speculating")).isGreaterThan(retries);
        }
    }

    @Test
    public void testInDigestMismatchDoesNotWaitForSlowPartition() throws Throwable
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_slow (k int PRIMARY KEY, v int) WITH speculative_retry = 'NEVER'"));
        int k = 0;
        for (SimpleClient reader : List.of(client, rowsClient))
        {
            int mismatching = k++;
            int slow = k++;
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_slow (k, v) VALUES (?, 0) USING TIMESTAMP 1"), ConsistencyLevel.ALL, mismatching);
            cluster.get(1).executeInternal(withKeyspace("UPDATE %s.t_slow USING TIMESTAMP 2 SET v = 1 WHERE k = ?"), mismatching);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_slow (k, v) VALUES (?, 1)"), ConsistencyLevel.ALL, slow);

            // the response for the slow partition is held until the coordinator has read the other one again
            Set<Integer> slowReads = ConcurrentHashMap.newKeySet();
            CountDownLatch mismatchingReads = new CountDownLatch(2);
            cluster.filters().outbound().verbs(readVerb.id).from(1).messagesMatching((from, to, message) -> {
                if (readsPartition(message, slow))
                    slowReads.add(message.id());
                else
                    mismatchingReads.countDown();
                return false;
            }).drop();
            CountDownLatch release = new CountDownLatch(1);
            cluster.filters().outbound().verbs(Verb.TRIE_READ_RSP.id).to(1).messagesMatching((from, to, message) -> {
                if (slowReads.contains(message.id()))
                    Uninterruptibles.awaitUninterruptibly(release, READ_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                return false;
            }).drop();

            ResultMessage.Prepared in = prepareSelect(reader, withKeyspace(String.format("%%s.t_slow WHERE k IN (%d, %d)", mismatching, slow)));
            Future<Message.Response> response = clientExecutor.submit(() -> executeAtQuorum(reader, in, PageSize.NONE, null));
            try
            {
                assertThat(mismatchingReads.await(READ_TIMEOUT_SECONDS - 1, TimeUnit.SECONDS)).isTrue();
                assertThat(response.isDone()).isFalse();
            }
            finally
            {
                release.countDown();
            }
            assertThat(rows(response.get(30, TimeUnit.SECONDS))).isEqualTo(2);
            cluster.filters().reset();
        }
    }

    @Test
    public void testInFailureDoesNotWaitForSlowPartition()
    {
        for (int c = 0; c < 10; c++)
            cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t WHERE k = 94 AND c = ?"), ConsistencyLevel.ALL, c);
        insert(95, 0, 95);

        cluster.filters().outbound().verbs(readVerb.id).from(1).to(2).messagesMatching((from, to, message) -> readsPartition(message, 95)).drop();
        for (SimpleClient reader : List.of(client, rowsClient))
        {
            ResultMessage.Prepared in = prepareSelect(reader, withKeyspace("%s.t WHERE k IN (94, 95)"));
            long start = Clock.Global.nanoTime();
            assertError(execute(reader, in, org.apache.cassandra.db.ConsistencyLevel.ALL, null, PageSize.NONE, null), org.apache.cassandra.exceptions.ReadFailureException.class);
            assertThat(TimeUnit.NANOSECONDS.toSeconds(Clock.Global.nanoTime() - start)).isLessThan(READ_TIMEOUT_SECONDS);
        }
    }

    /**
     * Whether the given request of node 1 reads the given partition of a table with an int key.
     */
    private static boolean readsPartition(IMessage message, int k)
    {
        return cluster.get(1).callOnInstance(() -> {
            SinglePartitionReadCommand command = (SinglePartitionReadCommand) ((TrieReadCommand) Instance.deserializeMessage(message).payload).command;
            return Int32Type.instance.compose(command.partitionKey().getKey()) == k;
        });
    }

    private static long speculativeRetries(String table)
    {
        return cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(table).metric.speculativeRetries.getCount());
    }

    private static void updateSpeculationThreshold(String table)
    {
        cluster.get(1).runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(table).updateSpeculationThreshold());
    }

    /**
     * Sends a read at ALL whose request to node 2 is dropped, and returns once it is.
     */
    private static Future<Message.Response> startWaitingRead(SimpleClient client, int k) throws InterruptedException
    {
        CountDownLatch dropped = new CountDownLatch(1);
        IMessageFilters.Filter drop = cluster.filters().verbs(readVerb.id).from(1).to(2).messagesMatching((from, to, message) -> {
            dropped.countDown();
            return true;
        }).drop();
        ResultMessage.Prepared select = client.prepare(withKeyspace("SELECT v FROM %s.t WHERE k = ?"));
        Future<Message.Response> response = clientExecutor.submit(() -> execute(client, select, org.apache.cassandra.db.ConsistencyLevel.ALL, k, PageSize.NONE, null));
        assertThat(dropped.await(30, TimeUnit.SECONDS)).isTrue();
        drop.off();
        return response;
    }

    private static SimpleClient client(Map<String, String> startupOptions)
    {
        try
        {
            return SimpleClient.builder("127.0.0.1", 9042)
                               .protocolVersion(ProtocolVersion.V5)
                               .build()
                               .connect(startupOptions);
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
    }

    /**
     * Prepares a select of v. {@code TrieNativeReadExecutor} serves the one of the trie rows client, and
     * {@code StorageProxy} the other, as it doesn't select a plain column.
     */
    private static ResultMessage.Prepared prepareSelect(SimpleClient reader, String from)
    {
        return reader.prepare("SELECT " + (reader == client ? "v" : "abs(v) AS v") + " FROM " + from);
    }

    private static Message.Response select(SimpleClient client, String query, int k)
    {
        return execute(client, client.prepare(withKeyspace(query)), k, PageSize.NONE, null);
    }

    private static Message.Response selectAtAll(int k)
    {
        return execute(client, client.prepare(withKeyspace("SELECT v FROM %s.t WHERE k = ?")), org.apache.cassandra.db.ConsistencyLevel.ALL, k, PageSize.NONE, null);
    }

    private static Message.Response execute(SimpleClient client, ResultMessage.Prepared prepared, int k, PageSize pageSize, PagingState pagingState)
    {
        return execute(client, prepared, org.apache.cassandra.db.ConsistencyLevel.QUORUM, k, pageSize, pagingState);
    }

    private static Message.Response execute(SimpleClient client,
                                            ResultMessage.Prepared prepared,
                                            org.apache.cassandra.db.ConsistencyLevel consistencyLevel,
                                            Integer k,
                                            PageSize pageSize,
                                            PagingState pagingState)
    {
        QueryOptions options = QueryOptions.create(consistencyLevel, k == null ? Collections.emptyList() : Collections.singletonList(bytes(k)), false, pageSize, pagingState, null, ProtocolVersion.V5, null);
        return client.execute(new ExecuteMessage(prepared.statementId, prepared.resultMetadataId, options), false);
    }

    private static Message.Response executeAtQuorum(SimpleClient client, ResultMessage.Prepared prepared, PageSize pageSize, PagingState pagingState)
    {
        return execute(client, prepared, org.apache.cassandra.db.ConsistencyLevel.QUORUM, null, pageSize, pagingState);
    }

    private static PagingState pagingState(Message.Response response)
    {
        return response instanceof ResultMessage.Rows
               ? ((ResultMessage.Rows) response).result.metadata.getPagingState()
               : ((ResultMessage.TrieRows) response).metadata.getPagingState();
    }

    /**
     * The partition key of each row, which is the first column that the query selects, of a response in the format that the
     * client gets.
     */
    private static List<Integer> keys(SimpleClient reader, Message.Response response)
    {
        assertThat(response).isInstanceOf(reader == client ? ResultMessage.TrieRows.class : ResultMessage.Rows.class);
        if (reader != client)
            return column(response, 0);

        List<Integer> keys = new ArrayList<>();
        for (ResultMessage.TrieRows.Segment segment : ((ResultMessage.TrieRows) response).segments)
            keys.addAll(Collections.nCopies(segment.segmentRowCount, Int32Type.instance.compose(segment.singlePartitionKey)));
        return keys;
    }

    private static List<Integer> column(Message.Response response, int index)
    {
        List<Integer> values = new ArrayList<>();
        for (List<ByteBuffer> row : ((ResultMessage.Rows) response).result.rows)
            values.add(Int32Type.instance.compose(row.get(index)));
        return values;
    }

    private static int rows(Message.Response response)
    {
        if (response instanceof ResultMessage.Rows)
            return ((ResultMessage.Rows) response).result.size();
        assertThat(response).isInstanceOf(ResultMessage.TrieRows.class);
        return ((ResultMessage.TrieRows) response).totalRowCount();
    }

    private static void assertError(Message.Response response, Class<? extends Exception> expected)
    {
        assertThat(response).isInstanceOf(ErrorMessage.class);
        assertThat((Throwable) ((ErrorMessage) response).error).isInstanceOf(expected);
    }

    private static ByteBuffer bytes(int value)
    {
        return Int32Type.instance.decompose(value);
    }

    private static long readFailures()
    {
        return cluster.get(1).callOnInstance(() -> ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).readMetrics.failures.getCount());
    }

    private static long readTimeouts()
    {
        return cluster.get(1).callOnInstance(() -> ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).readMetrics.timeouts.getCount());
    }

    private static int connectedClients()
    {
        return (Integer) cluster.get(1).metrics().getGauge("org.apache.cassandra.metrics.Client.ConnectedNativeClients");
    }

    /**
     * Sensors whose names node 1 can be made to fail to encode.
     */
    public static class TestSensorsFactory extends ActiveSensorsFactory
    {
        private static volatile boolean fails;

        @Override
        public SensorEncoder createSensorEncoder()
        {
            SensorEncoder encoder = super.createSensorEncoder();
            return new SensorEncoder()
            {
                @Override
                public Optional<String> encodeRequestSensorName(Sensor sensor)
                {
                    if (fails)
                        throw new IllegalStateException("injected failure");
                    return encoder.encodeRequestSensorName(sensor);
                }

                @Override
                public Optional<String> encodeGlobalSensorName(Sensor sensor)
                {
                    return encoder.encodeGlobalSensorName(sensor);
                }
            };
        }
    }
}
