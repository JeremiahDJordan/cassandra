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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.ReadTimeoutException;
import com.datastax.driver.core.exceptions.WriteFailureException;
import com.datastax.driver.core.exceptions.WriteTimeoutException;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.metrics.ClientWriteRequestMetrics;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.AsyncReadCompletionTest.driver;
import static org.apache.cassandra.distributed.test.AsyncReadCompletionTest.read;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Tests writes that complete from the replica acknowledgements, without a native transport request thread waiting for
 * them. Two nodes in each of two datacenters, both replicating the keyspace twice; node 1 is the coordinator, has one
 * request thread, and tracks EACH_QUORUM as its ideal consistency level.
 */
public class AsyncWriteCompletionTest extends TestBaseImpl
{
    private static final int WRITE_TIMEOUT_SECONDS = 5;

    private static Cluster cluster;
    private static com.datastax.driver.core.Cluster driver;
    private static Session session;
    // the other replica in node 1's datacenter, and the replicas in the other one
    private static int localPeer;
    private static int[] remotes;
    // the id of the mutation that the local peer answers with a failure, of its class loader (see failMutation)
    private static volatile int failingMutation;

    @BeforeClass
    public static void setupCluster() throws Throwable
    {
        cluster = Cluster.build(4)
                         .withDCs(2)
                         .withConfig(config -> {
                             config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)
                                   .set("native_transport_async_write_completion_enabled", true)
                                   // testLatencyExcludesWaitForRequestThread holds the request thread with a read
                                   .set("native_transport_async_read_completion_enabled", false)
                                   .set("native_transport_max_threads", 1)
                                   .set("write_request_timeout", WRITE_TIMEOUT_SECONDS + "s")
                                   .set("read_request_timeout", 2 * WRITE_TIMEOUT_SECONDS + "s")
                                   .set("native_transport_timeout", "30s")
                                   .set("unlogged_batch_across_partitions_warn_threshold", 2);
                             if (config.num() == 1)
                                 config.set("ideal_consistency_level", "EACH_QUORUM");
                         })
                         .start();
        String localDc = cluster.get(1).config().localDatacenter();
        localPeer = IntStream.rangeClosed(2, 4).filter(node -> cluster.get(node).config().localDatacenter().equals(localDc)).findFirst().getAsInt();
        remotes = IntStream.rangeClosed(2, 4).filter(node -> node != localPeer).toArray();
        String remoteDc = cluster.get(remotes[0]).config().localDatacenter();
        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'NetworkTopologyStrategy', '" + localDc + "': 2, '" + remoteDc + "': 2}");
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, PRIMARY KEY (k, c))"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_latency (k int PRIMARY KEY, v int)"));

        cluster.get(localPeer).runOnInstance(() -> MessagingService.instance().inboundSink.add(message -> {
            if (message.verb() != Verb.MUTATION_REQ || (int) message.id() != failingMutation)
                return true;
            MessagingService.instance().inboundSink.fail(message.header, new RuntimeException("injected failure"));
            return false;
        }));

        driver = driver(cluster);
        session = driver.connect();
    }

    @AfterClass
    public static void closeCluster()
    {
        if (driver != null)
            driver.close();
        if (cluster != null)
            cluster.close();
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(asyncWritesInFlight()).isZero());
    }

    @Test
    public void testWaitingWriteDoesNotHoldRequestThread() throws Throwable
    {
        assertDoesNotHoldRequestThread(write("INSERT INTO %s.t (k, c, v) VALUES (0, 0, 0)", ConsistencyLevel.ALL));
    }

    @Test
    public void testWaitingBatchDoesNotHoldRequestThread() throws Throwable
    {
        BatchStatement batch = new BatchStatement(BatchStatement.Type.UNLOGGED);
        batch.add(new SimpleStatement(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (11, 0, 11)")));
        batch.add(new SimpleStatement(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (12, 0, 12)")));
        batch.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.ALL);
        assertDoesNotHoldRequestThread(batch);
    }

    @Test
    public void testWaitingPreparedWriteDoesNotHoldRequestThread() throws Throwable
    {
        BoundStatement insert = session.prepare(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (?, 0, ?)")).bind(13, 13);
        insert.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.ALL);
        assertDoesNotHoldRequestThread(insert);
    }

    @Test
    public void testTimeout()
    {
        cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(localPeer).drop();
        assertThatThrownBy(() -> session.execute(write("INSERT INTO %s.t (k, c, v) VALUES (2, 0, 2)", ConsistencyLevel.LOCAL_QUORUM)))
            .isInstanceOfSatisfying(WriteTimeoutException.class, e -> {
                assertThat(e.getReceivedAcknowledgements()).isEqualTo(1);
                assertThat(e.getRequiredAcknowledgements()).isEqualTo(2);
                assertThat(e.getWriteType()).isEqualTo(com.datastax.driver.core.WriteType.SIMPLE);
            });
    }

    @Test
    public void testReplicaFailure()
    {
        failMutation(1);
        long start = Clock.Global.nanoTime();
        assertThatThrownBy(() -> session.execute(batch(14, 15))).isInstanceOfSatisfying(WriteFailureException.class, e -> {
            assertThat(e.getFailures()).isEqualTo(1);
            assertThat(e.getWriteType()).isEqualTo(com.datastax.driver.core.WriteType.UNLOGGED_BATCH);
        });
        assertThat(TimeUnit.NANOSECONDS.toMillis(Clock.Global.nanoTime() - start)).isLessThan(TimeUnit.SECONDS.toMillis(WRITE_TIMEOUT_SECONDS));
    }

    @Test
    public void testReplicaFailureDoesNotWaitForLaterMutation() throws Throwable
    {
        // the local peer fails the first mutation of the batch, and its acknowledgement of the second one is held
        failMutation(0);
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        cluster.filters().outbound().verbs(Verb.MUTATION_RSP.id).from(localPeer).to(1).messagesMatching((from, to, message) -> {
            held.countDown();
            Uninterruptibles.awaitUninterruptibly(release, 1, TimeUnit.MINUTES);
            return false;
        }).drop();
        try
        {
            long start = Clock.Global.nanoTime();
            assertThatThrownBy(() -> session.execute(batch(16, 17))).isInstanceOf(WriteFailureException.class);
            assertThat(TimeUnit.NANOSECONDS.toMillis(Clock.Global.nanoTime() - start)).isLessThan(TimeUnit.SECONDS.toMillis(WRITE_TIMEOUT_SECONDS));
            assertThat(held.await(30, TimeUnit.SECONDS)).isTrue();
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(asyncWritesInFlight()).isZero());
        }
        finally
        {
            release.countDown();
        }

        // the acknowledgement of this write comes after the one that was held
        long[] metrics = writeMetrics();
        session.execute(write("INSERT INTO %s.t (k, c, v) VALUES (18, 0, 18)", ConsistencyLevel.ALL));
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(asyncWritesInFlight()).isZero());
        assertThat(writeMetrics()).containsExactly(metrics[0], metrics[1], metrics[2] + 1);
    }

    @Test
    public void testTimeoutBeforeReplicaFailureOfLaterMutation()
    {
        // the local peer never gets the first mutation of the batch, and fails the second one
        failMutation(1);
        AtomicInteger mutations = new AtomicInteger();
        cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).from(1).to(localPeer)
               .messagesMatching((from, to, message) -> mutations.getAndIncrement() == 0).drop();
        assertThatThrownBy(() -> session.execute(batch(19, 20))).isInstanceOf(WriteTimeoutException.class);
        assertThat(mutations.get()).isEqualTo(2);
    }

    private static BatchStatement batch(int... keys)
    {
        BatchStatement batch = new BatchStatement(BatchStatement.Type.UNLOGGED);
        for (int k : keys)
            batch.add(new SimpleStatement(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (?, 0, ?)"), k, k));
        batch.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.LOCAL_QUORUM);
        return batch;
    }

    /**
     * Lets the local peer fail one of the mutations that node 1 sends it, given its position among them.
     */
    private static void failMutation(int position)
    {
        AtomicInteger mutations = new AtomicInteger();
        cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).from(1).to(localPeer).messagesMatching((from, to, message) -> {
            int id = message.id();
            if (mutations.getAndIncrement() == position)
                cluster.get(localPeer).runOnInstance(() -> failingMutation = id);
            return false;
        }).drop();
    }

    /**
     * The failures, timeouts and latencies that node 1 has recorded for writes.
     */
    private static long[] writeMetrics()
    {
        return cluster.get(1).callOnInstance(() -> {
            ClientWriteRequestMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).writeMetrics;
            return new long[]{ metrics.failures.getCount(), metrics.timeouts.getCount(), metrics.executionTimeMetrics.latency.getCount() };
        });
    }

    @Test
    public void testReplicaWarnings()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_index (k int PRIMARY KEY, v text)"));
        cluster.schemaChange(withKeyspace("CREATE INDEX v_idx ON %s.t_index (v) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

        // over the default max term size of 8KiB
        ResultSet result = session.execute(write("INSERT INTO %s.t_index (k, v) VALUES (0, '" + "b".repeat(9000) + "')", ConsistencyLevel.ALL));
        assertThat(result.getExecutionInfo().getWarnings())
            .containsOnlyOnce(String.format(IndexContext.TERM_NOT_INDEXED_WARNING, "v", KEYSPACE, "v_idx"));
    }

    @Test
    public void testLatencyExcludesWaitForRequestThread() throws Throwable
    {
        // the write times out, and its completion waits for the only request thread, which a read holds until its own
        // timeout
        CountDownLatch dropped = new CountDownLatch(1);
        cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(localPeer).messagesMatching((from, to, message) -> {
            dropped.countDown();
            return true;
        }).drop();
        CountDownLatch holdsRequestThread = new CountDownLatch(1);
        cluster.filters().verbs(Verb.READ_REQ.id).from(1).to(localPeer).messagesMatching((from, to, message) -> {
            holdsRequestThread.countDown();
            return true;
        }).drop();
        long start = Clock.Global.nanoTime();
        ResultSetFuture waiting = session.executeAsync(write("INSERT INTO %s.t_latency (k, v) VALUES (0, 0)", ConsistencyLevel.ALL));
        assertThat(dropped.await(30, TimeUnit.SECONDS)).isTrue();
        // only the write's deadline completes it, not the expiry of its request to the local peer
        cluster.get(1).runOnInstance(() -> MessagingService.instance().callbacks.unsafeClear());
        ResultSetFuture read = session.executeAsync(read("SELECT v FROM %s.t_latency WHERE k = 0", ConsistencyLevel.ALL));
        assertThat(holdsRequestThread.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(waiting.isDone()).isFalse();

        assertThatThrownBy(() -> waiting.getUninterruptibly(1, TimeUnit.MINUTES)).isInstanceOf(WriteTimeoutException.class);
        assertThat(TimeUnit.NANOSECONDS.toMillis(Clock.Global.nanoTime() - start)).isGreaterThan(WRITE_TIMEOUT_SECONDS * 1500L);
        assertThatThrownBy(() -> read.getUninterruptibly(1, TimeUnit.MINUTES)).isInstanceOf(ReadTimeoutException.class);
        assertThat(cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_latency")
                                                               .metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getCount())).isEqualTo(1);
        long maxLatencyMicros = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_latency")
                                                                            .metric.coordinatorWriteLatency.tableOrKeyspaceTimer().getSnapshot().getMax());
        assertThat(maxLatencyMicros).isBetween(TimeUnit.MILLISECONDS.toMicros(WRITE_TIMEOUT_SECONDS * 800L),
                                               TimeUnit.MILLISECONDS.toMicros(WRITE_TIMEOUT_SECONDS * 1500L));
    }

    @Test
    public void testRemoteDatacenter()
    {
        session.execute(write("INSERT INTO %s.t (k, c, v) VALUES (3, 0, 3)", ConsistencyLevel.EACH_QUORUM));
        for (int remote : remotes)
            assertRows(cluster.get(remote).executeInternal(withKeyspace("SELECT v FROM %s.t WHERE k = 3")), row(3));
    }

    @Test
    public void testHintAndIdealConsistencyLevel()
    {
        long hints = cluster.get(1).callOnInstance(() -> StorageMetrics.totalHints.getCount());
        long failedIdeal = failedIdealConsistencyLevel();

        // the write completes without the remote replicas, which get hints once their requests expire
        cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(remotes).drop();
        session.execute(write("INSERT INTO %s.t (k, c, v) VALUES (5, 0, 5)", ConsistencyLevel.LOCAL_QUORUM));

        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(cluster.get(1).callOnInstance(() -> StorageMetrics.totalHints.getCount())).isGreaterThan(hints);
            assertThat(failedIdealConsistencyLevel()).isEqualTo(failedIdeal + 1);
        });
    }

    @Test
    public void testUnloggedBatchWarning()
    {
        BatchStatement batch = new BatchStatement(BatchStatement.Type.UNLOGGED);
        for (int k = 6; k < 9; k++)
            batch.add(new SimpleStatement(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (?, 0, ?)"), k, k));
        batch.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.LOCAL_QUORUM);

        ResultSet result = session.execute(batch);
        assertThat(result.getExecutionInfo().getWarnings()).anyMatch(warning -> warning.contains("Unlogged batch covering 3 partitions"));
        for (int k = 6; k < 9; k++)
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT v FROM %s.t WHERE k = ?"), ConsistencyLevel.ALL, k), row(k));
    }

    @Test
    public void testPreparedDelete()
    {
        assertDeletesPrepared(session);
        try (com.datastax.driver.core.Cluster v4Driver = driver(cluster, ProtocolVersion.V4);
             Session v4Session = v4Driver.connect())
        {
            assertDeletesPrepared(v4Session);
        }
    }

    private static void assertDeletesPrepared(Session session)
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (?, 0, 9)"), ConsistencyLevel.ALL, 9);
        BoundStatement delete = session.prepare(withKeyspace("DELETE FROM %s.t WHERE k = ? AND c = ?")).bind(9, 0);
        delete.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.ALL);
        session.execute(delete);
        assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT v FROM %s.t WHERE k = 9"), ConsistencyLevel.ALL));
    }

    @Test
    public void testOverLimit() throws Throwable
    {
        long overLimit = cluster.get(1).callOnInstance(() -> StorageMetrics.asyncWritesOverLimit.getCount());
        int limit = cluster.get(1).callOnInstance(() -> DatabaseDescriptor.getNativeTransportMaxConcurrentAsyncWrites());
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setNativeTransportMaxConcurrentAsyncWrites(1));
        try
        {
            // the second write waits on the request thread while the first one waits for its timeout
            ResultSetFuture waiting = executeWithFirstMutationDropped(write("INSERT INTO %s.t (k, c, v) VALUES (10, 0, 10)", ConsistencyLevel.ALL));
            session.execute(write("INSERT INTO %s.t (k, c, v) VALUES (10, 1, 10)", ConsistencyLevel.ALL));
            assertThat(waiting.isDone()).isFalse();
            assertThat(cluster.get(1).callOnInstance(() -> StorageMetrics.asyncWritesOverLimit.getCount())).isEqualTo(overLimit + 1);
            assertThatThrownBy(() -> waiting.getUninterruptibly(1, TimeUnit.MINUTES)).isInstanceOf(WriteTimeoutException.class);
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setNativeTransportMaxConcurrentAsyncWrites(limit));
        }
    }

    private static void assertDoesNotHoldRequestThread(Statement statement) throws Throwable
    {
        ResultSetFuture waiting = executeWithFirstMutationDropped(statement);
        session.execute(write("INSERT INTO %s.t (k, c, v) VALUES (1, 0, 1)", ConsistencyLevel.ALL));
        assertThat(waiting.isDone()).isFalse();
        assertThatThrownBy(() -> waiting.getUninterruptibly(1, TimeUnit.MINUTES)).isInstanceOfSatisfying(WriteTimeoutException.class, e -> {
            assertThat(e.getReceivedAcknowledgements()).isEqualTo(3);
            assertThat(e.getRequiredAcknowledgements()).isEqualTo(4);
        });
    }

    /**
     * Executes the statement while the first mutation node 1 sends to the local peer is dropped.
     */
    private static ResultSetFuture executeWithFirstMutationDropped(Statement statement) throws InterruptedException
    {
        CountDownLatch dropped = new CountDownLatch(1);
        IMessageFilters.Filter drop = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(localPeer).messagesMatching((from, to, message) -> {
            dropped.countDown();
            return true;
        }).drop();
        ResultSetFuture waiting = session.executeAsync(statement);
        assertThat(dropped.await(30, TimeUnit.SECONDS)).isTrue();
        drop.off();
        return waiting;
    }

    private static SimpleStatement write(String query, ConsistencyLevel consistencyLevel)
    {
        SimpleStatement statement = new SimpleStatement(withKeyspace(query));
        statement.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.valueOf(consistencyLevel.name()));
        return statement;
    }

    private static long failedIdealConsistencyLevel()
    {
        return cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).metric.writeFailedIdealCL.getCount());
    }

    private static int asyncWritesInFlight()
    {
        return cluster.get(1).callOnInstance(() -> StorageMetrics.asyncWritesInFlight.getValue());
    }
}
