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
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.PoolingOptions;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.SocketOptions;
import com.datastax.driver.core.exceptions.ReadFailureException;
import com.datastax.driver.core.exceptions.ReadTimeoutException;
import com.datastax.driver.core.exceptions.WriteTimeoutException;
import com.datastax.driver.core.policies.FallthroughRetryPolicy;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.util.SingleHostLoadBalancingPolicy;
import org.apache.cassandra.metrics.ReadRepairMetrics;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Tests single-partition reads that complete from the replica responses, without a native transport request thread
 * waiting for them. Node 1 is the coordinator and has one request thread, node 3 fails the reads that scan more than
 * a few tombstones, and every node warns about them. The reads select a function of a column, as the trie read path
 * serves those of plain columns without {@code StorageProxy#readAsync}.
 */
public class AsyncReadCompletionTest extends TestBaseImpl
{
    static final int READ_TIMEOUT_SECONDS = 5;

    static Cluster cluster;
    // the verb of the reads that the coordinator sends to replicas
    static Verb readVerb;
    private static com.datastax.driver.core.Cluster driver;
    private static Session session;
    // of node 1's class loader (see testOnlyLocalContactSpeculates)
    private static volatile CountDownLatch releaseReadStage;

    @BeforeClass
    public static void setupCluster() throws Throwable
    {
        setupCluster(Verb.READ_REQ, config -> {});
    }

    static void setupCluster(Verb verb, Consumer<IInstanceConfig> configUpdater) throws Throwable
    {
        readVerb = verb;
        cluster = init(Cluster.build(3)
                              .withConfig(config -> {
                                  config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)
                                        .set("native_transport_async_read_completion_enabled", true)
                                        .set("native_transport_max_threads", 1)
                                        .set("dynamic_snitch", false)
                                        .set("read_request_timeout", READ_TIMEOUT_SECONDS + "s")
                                        .set("write_request_timeout", 2 * READ_TIMEOUT_SECONDS + "s")
                                        .set("native_transport_timeout", "30s")
                                        .set("tombstone_warn_threshold", 2);
                                  if (config.num() == 3)
                                      config.set("tombstone_failure_threshold", 5);
                                  configUpdater.accept(config);
                              })
                              .start());
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, PRIMARY KEY (k, c))"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_speculating (k int PRIMARY KEY, v int) WITH speculative_retry = '50ms'"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_latency (k int PRIMARY KEY, v int)"));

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
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(asyncReadsInFlight()).isZero());
    }

    @Test
    public void testWaitingReadDoesNotHoldRequestThread() throws Throwable
    {
        insert(0, 0, 0);
        insert(1, 0, 1);

        // node 2 never gets the first read, which waits for its timeout
        CountDownLatch dropped = new CountDownLatch(1);
        IMessageFilters.Filter drop = cluster.filters().verbs(readVerb.id).from(1).to(2).messagesMatching((from, to, message) -> {
            dropped.countDown();
            return true;
        }).drop();
        ResultSetFuture waiting = session.executeAsync(read("SELECT abs(v) AS v FROM %s.t WHERE k = 0", ConsistencyLevel.ALL));
        assertThat(dropped.await(30, TimeUnit.SECONDS)).isTrue();
        drop.off();

        assertThat(session.execute(read("SELECT abs(v) AS v FROM %s.t WHERE k = 1", ConsistencyLevel.ALL)).one().getInt("v")).isEqualTo(1);
        assertThat(waiting.isDone()).isFalse();
        assertThatThrownBy(() -> waiting.getUninterruptibly(1, TimeUnit.MINUTES)).isInstanceOf(ReadTimeoutException.class);
    }

    @Test
    public void testLatencyExcludesWaitForRequestThread() throws Throwable
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_latency (k, v) VALUES (0, 0)"), ConsistencyLevel.ALL);

        // the read times out, and its completion waits for the only request thread, which a logged batch (always on the
        // blocking path) holds until its own timeout
        CountDownLatch dropped = new CountDownLatch(1);
        cluster.filters().verbs(readVerb.id).from(1).to(2).messagesMatching((from, to, message) -> {
            dropped.countDown();
            return true;
        }).drop();
        CountDownLatch holdsRequestThread = new CountDownLatch(1);
        cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
            holdsRequestThread.countDown();
            return true;
        }).drop();
        long start = Clock.Global.nanoTime();
        ResultSetFuture read = session.executeAsync(read("SELECT abs(v) AS v FROM %s.t_latency WHERE k = 0", ConsistencyLevel.ALL));
        assertThat(dropped.await(30, TimeUnit.SECONDS)).isTrue();
        // only the read's deadline completes it, not the expiry of its request to node 2
        cluster.get(1).runOnInstance(() -> MessagingService.instance().callbacks.unsafeClear());
        BatchStatement batch = new BatchStatement(BatchStatement.Type.LOGGED);
        batch.add(new SimpleStatement(withKeyspace("INSERT INTO %s.t_latency (k, v) VALUES (1, 1)")));
        batch.add(new SimpleStatement(withKeyspace("INSERT INTO %s.t_latency (k, v) VALUES (2, 2)")));
        batch.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.ALL);
        ResultSetFuture write = session.executeAsync(batch);
        assertThat(holdsRequestThread.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(read.isDone()).isFalse();

        assertThatThrownBy(() -> read.getUninterruptibly(1, TimeUnit.MINUTES)).isInstanceOf(ReadTimeoutException.class);
        assertThat(TimeUnit.NANOSECONDS.toMillis(Clock.Global.nanoTime() - start)).isGreaterThan(READ_TIMEOUT_SECONDS * 1500L);
        assertThatThrownBy(() -> write.getUninterruptibly(1, TimeUnit.MINUTES)).isInstanceOf(WriteTimeoutException.class);
        assertThat(cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_latency")
                                                               .metric.coordinatorReadLatency.tableOrKeyspaceTimer().getCount())).isEqualTo(1);
        assertThat(maxReadLatencyMicros("t_latency")).isBetween(TimeUnit.MILLISECONDS.toMicros(READ_TIMEOUT_SECONDS * 800L),
                                                                 TimeUnit.MILLISECONDS.toMicros(READ_TIMEOUT_SECONDS * 1500L));
    }

    @Test
    public void testNoMismatchOfUnchangedData() throws Throwable
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_unchanged (k int PRIMARY KEY, v int) WITH speculative_retry = 'ALWAYS'"));
        for (int k = 0; k < 100; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_unchanged (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, k, k);
        long mismatches = digestMismatches();
        long repairRequests = readRepairRequests("t_unchanged");

        for (ConsistencyLevel consistencyLevel : List.of(ConsistencyLevel.QUORUM, ConsistencyLevel.ALL))
        {
            for (int round = 0; round < 5; round++)
            {
                List<ResultSetFuture> reads = new ArrayList<>();
                for (int k = 0; k < 100; k++)
                    reads.add(session.executeAsync(read("SELECT abs(v) AS v FROM %s.t_unchanged WHERE k = " + k, consistencyLevel)));
                for (int k = 0; k < 100; k++)
                    assertThat(reads.get(k).getUninterruptibly(1, TimeUnit.MINUTES).one().getInt("v")).isEqualTo(k);
            }
        }
        assertThat(digestMismatches()).isEqualTo(mismatches);
        assertThat(readRepairRequests("t_unchanged")).isEqualTo(repairRequests);
    }

    @Test
    public void testOnlyLocalReplicaKeepsBlockingPath()
    {
        String keyspace = KEYSPACE + "_rf1";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        cluster.schemaChange("CREATE TABLE " + keyspace + ".t (k int PRIMARY KEY, v int)");

        SimpleStatement local = read("SELECT abs(v) AS v FROM %s_rf1.t WHERE k = " + key(cluster, keyspace, true), ConsistencyLevel.ONE);
        SimpleStatement remote = read("SELECT abs(v) AS v FROM %s_rf1.t WHERE k = " + key(cluster, keyspace, false), ConsistencyLevel.ONE);
        assertThat(countOverLimit(() -> session.execute(local))).isZero();
        assertThat(countOverLimit(() -> session.execute(remote))).isOne();
    }

    @Test
    public void testOnlyLocalContactKeepsBlockingPath()
    {
        insert(10, 0, 10);
        for (ConsistencyLevel consistencyLevel : List.of(ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_ONE))
        {
            SimpleStatement local = read("SELECT abs(v) AS v FROM %s.t WHERE k = 10", consistencyLevel);
            assertThat(countOverLimit(() -> assertThat(session.execute(local).one().getInt("v")).isEqualTo(10))).isZero();
        }
        SimpleStatement quorum = read("SELECT abs(v) AS v FROM %s.t WHERE k = 10", ConsistencyLevel.QUORUM);
        assertThat(countOverLimit(() -> session.execute(quorum))).isOne();

        // speculates to a second replica from the start
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_always (k int PRIMARY KEY, v int) WITH speculative_retry = 'ALWAYS'"));
        SimpleStatement always = read("SELECT abs(v) AS v FROM %s.t_always WHERE k = 10", ConsistencyLevel.ONE);
        assertThat(countOverLimit(() -> session.execute(always))).isOne();
    }

    @Test
    public void testOnlyLocalContactSpeculates()
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_speculating (k, v) VALUES (2, 2)"), ConsistencyLevel.ALL);
        cluster.get(1).runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_speculating").updateSpeculationThreshold());
        long retries = speculativeRetries();

        // the local read waits for a thread of the read stage
        cluster.get(1).runOnInstance(() -> releaseReadStage = new CountDownLatch(1));
        try
        {
            assertThat(cluster.get(1).callOnInstance(() -> {
                int threads = Stage.READ.getMaximumPoolSize();
                CountDownLatch busy = new CountDownLatch(threads);
                CountDownLatch release = releaseReadStage;
                for (int i = 0; i < threads; i++)
                {
                    Stage.READ.execute(() -> {
                        busy.countDown();
                        Uninterruptibles.awaitUninterruptibly(release, 1, TimeUnit.MINUTES);
                    });
                }
                return Uninterruptibles.awaitUninterruptibly(busy, 30, TimeUnit.SECONDS);
            })).isTrue();

            SimpleStatement read = read("SELECT abs(v) AS v FROM %s.t_speculating WHERE k = 2", ConsistencyLevel.ONE);
            assertThat(countOverLimit(() -> assertThat(session.execute(read).one().getInt("v")).isEqualTo(2))).isZero();
            assertThat(speculativeRetries()).isEqualTo(retries + 1);
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> releaseReadStage.countDown());
        }

        await().atMost(30, TimeUnit.SECONDS)
               .untilAsserted(() -> assertThat(cluster.get(1).callOnInstance(() -> Stage.READ.executor().getActiveTaskCount())).isZero());
    }

    @Test
    public void testSpeculativeRetry()
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_speculating (k, v) VALUES (0, 0)"), ConsistencyLevel.ALL);
        cluster.get(1).runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_speculating").updateSpeculationThreshold());
        long retries = speculativeRetries();
        long mismatches = digestMismatches();

        dropReadsToFirstRemoteReplica();
        assertThat(session.execute(read("SELECT abs(v) AS v FROM %s.t_speculating WHERE k = 0", ConsistencyLevel.QUORUM)).one().getInt("v")).isZero();
        assertThat(speculativeRetries()).isGreaterThan(retries);
        assertThat(digestMismatches()).isEqualTo(mismatches);
    }

    @Test
    public void testSpeculativeRetryWithDigestMismatch()
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_speculating (k, v) VALUES (1, 0) USING TIMESTAMP 1"), ConsistencyLevel.ALL);
        for (int node = 2; node <= 3; node++)
            cluster.get(node).executeInternal(withKeyspace("UPDATE %s.t_speculating USING TIMESTAMP 2 SET v = 1 WHERE k = 1"));
        cluster.get(1).runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_speculating").updateSpeculationThreshold());
        long retries = speculativeRetries();

        dropReadsToFirstRemoteReplica();
        assertThat(session.execute(read("SELECT abs(v) AS v FROM %s.t_speculating WHERE k = 1", ConsistencyLevel.QUORUM)).one().getInt("v")).isEqualTo(1);
        assertThat(speculativeRetries()).isGreaterThan(retries);
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT v FROM %s.t_speculating WHERE k = 1")), row(1));
    }

    @Test
    public void testTimeout()
    {
        insert(2, 0, 2);
        cluster.filters().verbs(readVerb.id).from(1).to(2, 3).drop();
        assertThatThrownBy(() -> session.execute(read("SELECT abs(v) AS v FROM %s.t WHERE k = 2", ConsistencyLevel.QUORUM)))
            .isInstanceOf(ReadTimeoutException.class);
    }

    @Test
    public void testReplicaFailure()
    {
        for (int c = 0; c < 10; c++)
            cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t WHERE k = 3 AND c = ?"), ConsistencyLevel.ALL, c);

        long start = Clock.Global.nanoTime();
        assertThatThrownBy(() -> session.execute(read("SELECT abs(v) AS v FROM %s.t WHERE k = 3", ConsistencyLevel.ALL)))
            .isInstanceOf(ReadFailureException.class);
        assertThat(TimeUnit.NANOSECONDS.toMillis(Clock.Global.nanoTime() - start)).isLessThan(TimeUnit.SECONDS.toMillis(READ_TIMEOUT_SECONDS));
    }

    @Test
    public void testReplicaFailureWithoutRetry()
    {
        // the retry would wait longer than the read timeout, so the coordinator doesn't send it
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_no_retry (k int, c int, v int, PRIMARY KEY (k, c)) WITH speculative_retry = '60000ms'"));
        cluster.get(1).runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_no_retry").updateSpeculationThreshold());
        for (int c = 0; c < 10; c++)
            cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t_no_retry WHERE k = 0 AND c = ?"), ConsistencyLevel.ALL, c);

        // both replicas that node 1 may read from besides itself fail the read
        int threshold = cluster.get(2).callOnInstance(() -> StorageService.instance.getTombstoneFailureThreshold());
        cluster.get(2).runOnInstance(() -> StorageService.instance.setTombstoneFailureThreshold(5));
        try
        {
            long start = Clock.Global.nanoTime();
            assertThatThrownBy(() -> session.execute(read("SELECT abs(v) AS v FROM %s.t_no_retry WHERE k = 0", ConsistencyLevel.QUORUM)))
                .isInstanceOf(ReadFailureException.class);
            assertThat(TimeUnit.NANOSECONDS.toMillis(Clock.Global.nanoTime() - start)).isLessThan(TimeUnit.SECONDS.toMillis(READ_TIMEOUT_SECONDS));
        }
        finally
        {
            cluster.get(2).runOnInstance(() -> StorageService.instance.setTombstoneFailureThreshold(threshold));
        }
    }

    @Test
    public void testDigestMismatch()
    {
        writeMismatch(4, 2);

        SimpleStatement read = read("SELECT abs(v) AS v FROM %s.t WHERE k = 4", ConsistencyLevel.ALL);
        assertRepairsOnRequestThread(() -> assertThat(session.execute(read).one().getInt("v")).isEqualTo(1));
        for (int node = 1; node <= 3; node++)
            assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT v FROM %s.t WHERE k = 4")), row(1));
    }

    @Test
    public void testReadRepairReadTimeout()
    {
        writeMismatch(5, 2, 3);
        long repairTimeouts = cluster.get(1).callOnInstance(() -> ReadRepairMetrics.timedOut.getCount());
        dropDataReadsOfReadRepair();

        assertThatThrownBy(() -> session.execute(read("SELECT abs(v) AS v FROM %s.t WHERE k = 5", ConsistencyLevel.QUORUM)))
            .isInstanceOfSatisfying(ReadTimeoutException.class,
                                    e -> assertThat(e.getConsistencyLevel()).isEqualTo(com.datastax.driver.core.ConsistencyLevel.QUORUM));
        assertThat(cluster.get(1).callOnInstance(() -> ReadRepairMetrics.timedOut.getCount())).isEqualTo(repairTimeouts + 1);
    }

    @Test
    public void testReadRepairWriteTimeout()
    {
        writeMismatch(9, 2);
        cluster.filters().verbs(Verb.READ_REPAIR_REQ.id).from(1).drop();

        assertThatThrownBy(() -> session.execute(read("SELECT abs(v) AS v FROM %s.t WHERE k = 9", ConsistencyLevel.ALL)))
            .isInstanceOf(ReadTimeoutException.class);
    }

    @Test
    public void testPagingPrepared()
    {
        for (int c = 0; c < 20; c++)
            insert(6, c, c);

        assertPagesPrepared(session);
        try (com.datastax.driver.core.Cluster v4Driver = driver(cluster, ProtocolVersion.V4);
             Session v4Session = v4Driver.connect())
        {
            assertPagesPrepared(v4Session);
        }
    }

    private static void assertPagesPrepared(Session session)
    {
        BoundStatement statement = session.prepare(withKeyspace("SELECT abs(c) AS c FROM %s.t WHERE k = ?")).bind(6);
        statement.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM);
        statement.setFetchSize(3);
        int expected = 0;
        for (Row row : session.execute(statement))
            assertThat(row.getInt("c")).isEqualTo(expected++);
        assertThat(expected).isEqualTo(20);
    }

    @Test
    public void testWarnings()
    {
        for (int c = 0; c < 3; c++)
            cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t WHERE k = 7 AND c = ?"), ConsistencyLevel.ALL, c);

        ResultSet result = session.execute(read("SELECT abs(v) AS v FROM %s.t WHERE k = 7", ConsistencyLevel.ALL));
        assertThat(result.getExecutionInfo().getWarnings()).anyMatch(warning -> warning.contains("tombstone"));
    }

    @Test
    public void testCoordinatorWarnings()
    {
        insert(11, 0, 11);
        assertWarnsOnceOfReadSize(() -> session.execute(read("SELECT abs(v) AS v FROM %s.t WHERE k = 11", ConsistencyLevel.ALL)).getExecutionInfo().getWarnings());
    }

    /**
     * Checks that a read returns the warning that the coordinator makes of those of all replicas.
     */
    static void assertWarnsOnceOfReadSize(Supplier<List<String>> read)
    {
        setLocalReadSizeWarnThreshold(1L);
        try
        {
            assertThat(read.get()).filteredOn(warning -> warning.contains("3 nodes loaded over")).hasSize(1);
        }
        finally
        {
            setLocalReadSizeWarnThreshold(null);
        }
    }

    private static void setLocalReadSizeWarnThreshold(Long bytes)
    {
        cluster.forEach(instance -> instance.runOnInstance(() -> {
            DatabaseDescriptor.setReadThresholdsEnabled(bytes != null);
            DatabaseDescriptor.setLocalReadSizeWarnThreshold(bytes == null ? null : new DataStorageSpec.LongBytesBound(bytes));
        }));
    }

    /**
     * Runs the reads while the limit of asynchronous reads is 0, and returns how many of them exceeded it. Those that
     * keep the blocking path in any case don't.
     */
    static long countOverLimit(Runnable reads)
    {
        long overLimit = cluster.get(1).callOnInstance(() -> StorageMetrics.asyncReadsOverLimit.getCount());
        int limit = cluster.get(1).callOnInstance(() -> DatabaseDescriptor.getNativeTransportMaxConcurrentAsyncReads());
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setNativeTransportMaxConcurrentAsyncReads(0));
        try
        {
            reads.run();
            return cluster.get(1).callOnInstance(() -> StorageMetrics.asyncReadsOverLimit.getCount()) - overLimit;
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setNativeTransportMaxConcurrentAsyncReads(limit));
        }
    }

    /**
     * An int key that node 1 owns, or one that it doesn't.
     */
    static int key(Cluster cluster, String keyspace, boolean owned)
    {
        return cluster.get(1).callOnInstance(() -> {
            Collection<Range<Token>> ranges = StorageService.instance.getPrimaryRanges(keyspace);
            int k = 0;
            while (Range.isInRanges(DatabaseDescriptor.getPartitioner().getToken(Int32Type.instance.decompose(k)), ranges) != owned)
                k++;
            return k;
        });
    }

    /**
     * A driver that sends every request to node 1 and doesn't retry.
     */
    static com.datastax.driver.core.Cluster driver(Cluster cluster)
    {
        return driver(cluster, ProtocolVersion.V5);
    }

    static com.datastax.driver.core.Cluster driver(Cluster cluster, ProtocolVersion version)
    {
        InetAddress node1 = cluster.get(1).broadcastAddress().getAddress();
        return com.datastax.driver.core.Cluster.builder()
                                               .addContactPoints(node1)
                                               .withLoadBalancingPolicy(new SingleHostLoadBalancingPolicy(node1))
                                               .withSocketOptions(new SocketOptions().setReadTimeoutMillis(60000))
                                               .withPoolingOptions(new PoolingOptions().setHeartbeatIntervalSeconds(5000))
                                               .withProtocolVersion(version)
                                               .withRetryPolicy(FallthroughRetryPolicy.INSTANCE)
                                               .build();
    }

    /**
     * Checks that node 1 sends the repairs of the read from a request thread, and not from the thread of a response.
     */
    static void assertRepairsOnRequestThread(Runnable read)
    {
        Set<String> threads = ConcurrentHashMap.newKeySet();
        cluster.filters().outbound().verbs(Verb.READ_REPAIR_REQ.id).from(1).messagesMatching((from, to, message) -> {
            threads.add(Thread.currentThread().getName());
            return false;
        }).drop();
        read.run();
        assertThat(threads).isNotEmpty().allMatch(name -> name.contains("Native-Transport-Requests"));
    }

    /**
     * Drops the read requests from node 1 to the first other replica it sends one to.
     */
    static void dropReadsToFirstRemoteReplica()
    {
        AtomicInteger dropped = new AtomicInteger();
        cluster.filters().verbs(readVerb.id).from(1).messagesMatching((from, to, message) -> to != 1 && (dropped.compareAndSet(0, to) || dropped.get() == to)).drop();
    }

    /**
     * Lets the other replicas get the digest request of the next QUORUM read, but not the data requests of its read repair.
     */
    static void dropDataReadsOfReadRepair()
    {
        AtomicInteger reads = new AtomicInteger();
        cluster.filters().verbs(readVerb.id).from(1).messagesMatching((from, to, message) -> to != 1 && reads.incrementAndGet() > 1).drop();
    }

    /**
     * Writes a row to every replica, then a newer value of it to the given nodes only.
     */
    static void writeMismatch(int k, int... newerNodes)
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (?, 0, 0) USING TIMESTAMP 1"), ConsistencyLevel.ALL, k);
        for (int node : newerNodes)
            cluster.get(node).executeInternal(withKeyspace("UPDATE %s.t USING TIMESTAMP 2 SET v = 1 WHERE k = ? AND c = 0"), k);
    }

    static void insert(int k, int c, int v)
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (?, ?, ?)"), ConsistencyLevel.ALL, k, c, v);
    }

    static SimpleStatement read(String query, ConsistencyLevel consistencyLevel)
    {
        SimpleStatement statement = new SimpleStatement(withKeyspace(query));
        statement.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.valueOf(consistencyLevel.name()));
        return statement;
    }

    static Session session()
    {
        return session;
    }

    private static long speculativeRetries()
    {
        return cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_speculating").metric.speculativeRetries.getCount());
    }

    /**
     * The longest read node 1 has coordinated on the given table, as its coordinator read latency histogram has it.
     */
    private static long maxReadLatencyMicros(String table)
    {
        return cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(table)
                                                           .metric.coordinatorReadLatency.tableOrKeyspaceTimer().getSnapshot().getMax());
    }

    private static long digestMismatches()
    {
        return cluster.get(1).callOnInstance(() -> ReadRepairMetrics.repairedBlocking.getCount());
    }

    private static long readRepairRequests(String table)
    {
        return cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(table).metric.readRepairRequests.getCount());
    }

    static int asyncReadsInFlight()
    {
        return cluster.get(1).callOnInstance(() -> StorageMetrics.asyncReadsInFlight.getValue());
    }
}
