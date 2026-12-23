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

package org.apache.cassandra.service.reads.trie;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ResponseVerbHandler;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/// Tests that a read completing from the replica responses completes once and releases every pooled response, however it
/// ends. The reads send a request to each of three remote replicas and need two responses.
public class AsyncTrieReadTest extends CQLTester
{
    private static ExecutorService executor;
    private static List<Replica> replicas;

    private final Map<InetAddressAndPort, Message<?>> requests = new ConcurrentHashMap<>();
    private ReadCommand command;
    // responses with another one are of another schema, and have another digest
    private UUID schemaVersion;
    private long pooledBefore;

    @BeforeClass
    public static void setupReplicas() throws Exception
    {
        requireNetwork();
        executor = Executors.newSingleThreadExecutor(task -> new Thread(task, "request-executor"));
        replicas = new ArrayList<>();
        for (int i = 2; i <= 4; i++)
            replicas.add(ReplicaUtils.full(InetAddressAndPort.getByName("127.0.0." + i)));
    }

    @AfterClass
    public static void shutdownExecutor()
    {
        executor.shutdownNow();
    }

    @Before
    public void captureRequests()
    {
        MessagingService.instance().outboundSink.add((message, to) -> {
            requests.put(to, message);
            return false;
        });
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        command = (ReadCommand) parseReadCommand("SELECT * FROM %s WHERE k = 0");
        schemaVersion = TrieReadMergeResolver.tableSchemaVersion(command.metadata());
        pooledBefore = RefCountedTrieBuffer.activePooledCount();
    }

    @After
    public void checkReleased()
    {
        MessagingService.instance().outboundSink.clear();
        assertThat(RefCountedTrieBuffer.activePooledCount()).isEqualTo(pooledBefore);
    }

    @Test
    public void testCompletesOnLastResponseNeeded()
    {
        AtomicInteger resolved = new AtomicInteger();
        Future<String> result = read(TimeUnit.MINUTES.toNanos(1), executor, resolved);

        respond(0, schemaVersion);
        assertThat(result.isDone()).isFalse();
        respond(1, schemaVersion);
        assertThat(result.getNow()).isEqualTo(Thread.currentThread().getName());
        respond(2, schemaVersion);
        assertThat(resolved).hasValue(1);
    }

    @Test
    public void testDecidedBeforeWaiting()
    {
        TrieReadRequest request = start(TimeUnit.MINUTES.toNanos(1));
        respond(0, schemaVersion);
        respond(1, schemaVersion);
        assertThat(read(request, TimeUnit.MINUTES.toNanos(1), executor, new AtomicInteger()).getNow()).isEqualTo(Thread.currentThread().getName());
    }

    @Test
    public void testDigestMismatchResolvesOnExecutor() throws Throwable
    {
        // another schema, and another digest of the same schema
        for (TrieReadResponse second : List.of(pooledResponse(UUID.randomUUID(), TrieSummaryMode.EXACT), pooledResponse(schemaVersion, TrieSummaryMode.SUMMARIZED)))
        {
            Future<String> result = read(TimeUnit.MINUTES.toNanos(1), executor, new AtomicInteger());
            respond(0, schemaVersion);
            respond(requests, 1, second);
            assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo("request-executor");
        }
    }

    @Test
    public void testOnlyResponseWithOtherSchemaResolvesOnExecutor() throws Throwable
    {
        long timeout = TimeUnit.MINUTES.toNanos(1);
        for (boolean isSameSchema : new boolean[]{ true, false })
        {
            TrieReadRequest request = start(timeout, 1, TrieReadRequest.ResponseUse.SINGLE);
            Future<String> result = read(request, timeout, executor, new AtomicInteger());
            respond(0, isSameSchema ? schemaVersion : UUID.randomUUID());
            assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo(isSameSchema ? Thread.currentThread().getName() : "request-executor");
        }
    }

    @Test
    public void testProjectedResponsesWithDeletionSummariesResolveOnExecutor() throws Throwable
    {
        long timeout = TimeUnit.MINUTES.toNanos(1);
        for (TrieSummaryMode mode : TrieSummaryMode.values())
        {
            Future<String> result = read(start(timeout, 2, TrieReadRequest.ResponseUse.COMPARED), timeout, executor, new AtomicInteger());
            respond(requests, 0, pooledResponse(schemaVersion, mode));
            respond(requests, 1, pooledResponse(schemaVersion, mode));
            assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo(mode == TrieSummaryMode.EXACT ? Thread.currentThread().getName() : "request-executor");
        }
    }

    @Test
    public void testTimeout()
    {
        AtomicInteger resolved = new AtomicInteger();
        Future<String> result = read(TimeUnit.MILLISECONDS.toNanos(100), executor, resolved);
        respond(0, schemaVersion);

        assertThatThrownBy(() -> result.get(30, TimeUnit.SECONDS)).hasCauseInstanceOf(ReadTimeoutException.class);
        respond(1, schemaVersion);
        assertThat(resolved).hasValue(1);
    }

    @Test
    public void testReplicaFailures()
    {
        Future<String> result = read(TimeUnit.MINUTES.toNanos(1), executor, new AtomicInteger());
        respond(0, schemaVersion);
        fail(1);
        assertThat(result.isDone()).isFalse();
        fail(2);
        assertThat(result.cause()).isInstanceOf(ReadFailureException.class);
    }

    @Test
    public void testRejectedHandOff()
    {
        ExecutorService rejecting = Executors.newSingleThreadExecutor();
        rejecting.shutdown();
        for (UUID secondVersion : new UUID[]{ UUID.randomUUID(), null })
        {
            AtomicInteger resolved = new AtomicInteger();
            Future<String> result = read(TimeUnit.MILLISECONDS.toNanos(500), rejecting, resolved);
            respond(0, schemaVersion);
            // a digest mismatch, or no response until the deadline
            if (secondVersion != null)
                respond(1, secondVersion);

            assertThatThrownBy(() -> result.get(30, TimeUnit.SECONDS)).hasCauseInstanceOf(OverloadedException.class);
            respond(2, schemaVersion);
            assertThat(resolved).hasValue(0);
        }
    }

    @Test
    public void testExecutorShutDown()
    {
        // takes tasks but doesn't run them, as a SEP executor that is shut down may
        ExecutorService shutDown = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>(), (task, pool) -> {});
        shutDown.shutdown();
        Future<String> result = read(TimeUnit.MINUTES.toNanos(1), shutDown, new AtomicInteger());
        respond(0, schemaVersion);
        respond(1, UUID.randomUUID());
        assertThat(result.cause()).isInstanceOf(OverloadedException.class);
    }

    @Test
    public void testFailureBeforeResponsesAreTaken()
    {
        TrieReadRequest request = start(TimeUnit.MINUTES.toNanos(1));
        Future<Object> result = AsyncTrieRead.of(new TrieReadRequest[]{ request },
                                                 Clock.Global.nanoTime() + TimeUnit.MINUTES.toNanos(1),
                                                 () -> { throw new IllegalStateException(); },
                                                 executor).result();
        respond(0, schemaVersion);
        respond(1, schemaVersion);
        assertThat(result.cause()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testSeveralRequests()
    {
        long timeout = TimeUnit.MINUTES.toNanos(1);
        TrieReadRequest first = start(timeout);
        Map<InetAddressAndPort, Message<?>> firstRequests = new HashMap<>(requests);
        TrieReadRequest second = start(timeout);
        AtomicInteger resolved = new AtomicInteger();
        Future<Object> result = AsyncTrieRead.of(new TrieReadRequest[]{ first, second }, Clock.Global.nanoTime() + timeout, () -> {
            resolved.incrementAndGet();
            first.await().releaseAll();
            return null;
        }, executor).result();

        respond(0, schemaVersion);
        respond(1, schemaVersion);
        assertThat(result.isDone()).isFalse();

        // the first request fails, and the responses of the second are released
        requests.putAll(firstRequests);
        respond(0, schemaVersion);
        fail(1);
        fail(2);
        assertThat(result.cause()).isInstanceOf(ReadFailureException.class);
        assertThat(resolved).hasValue(1);
    }

    @Test
    public void testSpeculatesOnlyIfNotDoneFromTheStart()
    {
        // a read of several partitions speculates for all its requests at once
        startToTwoReplicas(TrieReadRequest.SpeculationMode.DYNAMIC, 2).speculate();
        assertThat(requests).hasSize(3);
        startToTwoReplicas(TrieReadRequest.SpeculationMode.ALWAYS, 1).speculate();
        assertThat(requests).hasSize(2);
    }

    @Test
    public void testMismatchDoesNotWaitForOtherRequest() throws Throwable
    {
        AtomicInteger resolved = new AtomicInteger();
        CountDownLatch firstTaken = new CountDownLatch(1);
        TrieReadRequest first = start(TimeUnit.MINUTES.toNanos(1));
        Map<InetAddressAndPort, Message<?>> firstRequests = new HashMap<>(requests);
        TrieReadRequest second = start(TimeUnit.MINUTES.toNanos(1));
        Future<String> result = readBoth(first, second, resolved, firstTaken);

        respond(firstRequests, 0, schemaVersion);
        respond(firstRequests, 1, UUID.randomUUID());
        assertThat(firstTaken.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(result.isDone()).isFalse();

        respond(0, schemaVersion);
        respond(1, schemaVersion);
        assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo("request-executor");
        assertThat(resolved).hasValue(1);
    }

    @Test
    public void testFailureDoesNotWaitForOtherRequest()
    {
        TrieReadRequest first = start(TimeUnit.MINUTES.toNanos(1));
        Map<InetAddressAndPort, Message<?>> firstRequests = new HashMap<>(requests);
        TrieReadRequest second = start(TimeUnit.MINUTES.toNanos(1));
        Future<String> result = readBoth(first, second, new AtomicInteger(), new CountDownLatch(1));
        respond(0, schemaVersion);

        fail(firstRequests, 0);
        fail(firstRequests, 1);
        // half the timeout of the second request
        assertThat(result.awaitUninterruptibly(30, TimeUnit.SECONDS)).isTrue();
        assertThat(result.cause()).isInstanceOf(ReadFailureException.class);

        respond(1, schemaVersion);
    }

    @Test
    public void testSpeculatesWhileResolverWaits() throws Throwable
    {
        getCurrentColumnFamilyStore().sampleReadLatencyMicros = TimeUnit.SECONDS.toMicros(2);
        CountDownLatch firstTaken = new CountDownLatch(1);
        TrieReadRequest first = start(TimeUnit.MINUTES.toNanos(1));
        Map<InetAddressAndPort, Message<?>> firstRequests = new HashMap<>(requests);
        TrieReadRequest second = startToTwoReplicas(TrieReadRequest.SpeculationMode.DYNAMIC, 2);
        Future<String> result = readBoth(first, second, new AtomicInteger(), firstTaken);

        respond(firstRequests, 0, schemaVersion);
        respond(firstRequests, 1, UUID.randomUUID());
        assertThat(firstTaken.await(30, TimeUnit.SECONDS)).isTrue();

        // the retry can make up for the failure
        respond(0, schemaVersion);
        fail(1);
        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertThat(requests).hasSize(3));
        assertThat(result.isDone()).isFalse();
        respond(2, schemaVersion);
        assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo("request-executor");
    }

    @Test
    public void testMismatchRacesLastDecision() throws Throwable
    {
        ExecutorService racers = Executors.newFixedThreadPool(2);
        try
        {
            for (int i = 0; i < 500; i++)
            {
                TrieReadRequest first = start(TimeUnit.MINUTES.toNanos(1));
                Map<InetAddressAndPort, Message<?>> firstRequests = new HashMap<>(requests);
                TrieReadRequest second = start(TimeUnit.MINUTES.toNanos(1));
                Map<InetAddressAndPort, Message<?>> secondRequests = new HashMap<>(requests);
                AtomicInteger resolved = new AtomicInteger();
                Future<String> result = readBoth(first, second, resolved, new CountDownLatch(1));
                respond(firstRequests, 0, schemaVersion);
                respond(secondRequests, 0, schemaVersion);

                CyclicBarrier start = new CyclicBarrier(2);
                java.util.concurrent.Future<?> mismatching = racers.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    respond(firstRequests, 1, UUID.randomUUID());
                    return null;
                });
                java.util.concurrent.Future<?> matching = racers.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    respond(secondRequests, 1, schemaVersion);
                    return null;
                });
                mismatching.get(30, TimeUnit.SECONDS);
                matching.get(30, TimeUnit.SECONDS);
                assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo("request-executor");
                assertThat(resolved).hasValue(1);
            }
        }
        finally
        {
            racers.shutdownNow();
        }
    }

    /// Starts a read of two requests that takes the responses of the first and then of the second.
    private static Future<String> readBoth(TrieReadRequest first, TrieReadRequest second, AtomicInteger resolved, CountDownLatch firstTaken)
    {
        return AsyncTrieRead.of(new TrieReadRequest[]{ first, second }, Clock.Global.nanoTime() + TimeUnit.MINUTES.toNanos(1), () -> {
            resolved.incrementAndGet();
            first.await().releaseAll();
            firstTaken.countDown();
            second.await().releaseAll();
            return Thread.currentThread().getName();
        }, executor).result();
    }

    /// Starts a request to two of the three replicas that leaves speculation to its caller.
    private TrieReadRequest startToTwoReplicas(TrieReadRequest.SpeculationMode mode, int blockFor)
    {
        requests.clear();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Token token = ((SinglePartitionReadCommand) command).partitionKey().getToken();
        List<Replica> contacts = replicas.subList(0, 2);
        ReplicaPlan.ForTokenRead plan = new ReplicaPlan.ForTokenRead(cfs.keyspace, cfs.keyspace.getReplicationStrategy(), ConsistencyLevel.QUORUM,
                                                                     EndpointsForToken.copyOf(token, replicas), EndpointsForToken.copyOf(token, contacts));
        TrieReadRequest request = new TrieReadRequest(contacts, Collections.nCopies(contacts.size(), command), Verb.TRIE_READ_REQ,
                                                      ConsistencyLevel.QUORUM, blockFor, true, TrieReadRequest.ResponseUse.MERGED, cfs, plan, command, mode,
                                                      Dispatcher.RequestTime.forImmediateExecution(),
                                                      Clock.Global.nanoTime() + TimeUnit.MINUTES.toNanos(1));
        request.start(true);
        request.leaveSpeculationToCaller(true);
        return request;
    }

    @Test
    public void testResponseRacesExpiry() throws Throwable
    {
        ExecutorService racers = Executors.newFixedThreadPool(2);
        try
        {
            for (int i = 0; i < 500; i++)
            {
                TrieReadRequest request = start(TimeUnit.MINUTES.toNanos(1));
                AtomicInteger decided = new AtomicInteger();
                respond(0, schemaVersion);
                request.whenDecided(decided::incrementAndGet);
                request.checkDecided();

                CyclicBarrier start = new CyclicBarrier(2);
                java.util.concurrent.Future<?> responding = racers.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    respond(1, schemaVersion);
                    return null;
                });
                java.util.concurrent.Future<?> expiring = racers.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    request.expire();
                    return null;
                });
                responding.get(30, TimeUnit.SECONDS);
                expiring.get(30, TimeUnit.SECONDS);

                assertThat(decided).hasValue(1);
                try
                {
                    request.await().releaseAll();
                }
                catch (ReadTimeoutException e)
                {
                    // the expiry decided the request first
                }
                assertThat(RefCountedTrieBuffer.activePooledCount()).isEqualTo(pooledBefore);
            }
        }
        finally
        {
            racers.shutdownNow();
        }
    }

    private TrieReadRequest start(long timeoutNanos)
    {
        return start(timeoutNanos, 2, TrieReadRequest.ResponseUse.MERGED);
    }

    private TrieReadRequest start(long timeoutNanos, int blockFor, TrieReadRequest.ResponseUse responseUse)
    {
        requests.clear();
        TrieReadRequest request = TrieReadRequest.simple(replicas,
                                                         Collections.nCopies(replicas.size(), command),
                                                         Verb.TRIE_READ_REQ,
                                                         ConsistencyLevel.QUORUM,
                                                         blockFor,
                                                         responseUse,
                                                         command,
                                                         Dispatcher.RequestTime.forImmediateExecution(),
                                                         Clock.Global.nanoTime() + timeoutNanos);
        request.start(true);
        assertThat(requests).hasSize(replicas.size());
        return request;
    }

    /// Starts a read whose result is the name of the thread that resolves it.
    private Future<String> read(long timeoutNanos, ExecutorService executor, AtomicInteger resolved)
    {
        return read(start(timeoutNanos), timeoutNanos, executor, resolved);
    }

    private static Future<String> read(TrieReadRequest request, long timeoutNanos, ExecutorService executor, AtomicInteger resolved)
    {
        return AsyncTrieRead.of(new TrieReadRequest[]{ request }, Clock.Global.nanoTime() + timeoutNanos, () -> {
            resolved.incrementAndGet();
            request.await().releaseAll();
            return Thread.currentThread().getName();
        }, executor).result();
    }

    private void respond(int replica, UUID schemaVersion)
    {
        respond(requests, replica, schemaVersion);
    }

    private static void respond(Map<InetAddressAndPort, Message<?>> requests, int replica, UUID schemaVersion)
    {
        respond(requests, replica, pooledResponse(schemaVersion, TrieSummaryMode.EXACT));
    }

    private static void respond(Map<InetAddressAndPort, Message<?>> requests, int replica, TrieReadResponse response)
    {
        respond(replica, requests.get(replicas.get(replica).endpoint()).responseWith(response));
        // as the inbound message handler does once the response is handled
        response.release();
    }

    private void fail(int replica)
    {
        fail(requests, replica);
    }

    private static void fail(Map<InetAddressAndPort, Message<?>> requests, int replica)
    {
        respond(replica, requests.get(replicas.get(replica).endpoint()).failureResponse(RequestFailureReason.UNKNOWN));
    }

    private static void respond(int replica, Message<?> message)
    {
        ResponseVerbHandler.instance.doVerb(message.withFrom(replicas.get(replica).endpoint()));
    }

    /// A response in a pooled buffer; responses with the same schema version have the same digest.
    private static TrieReadResponse pooledResponse(UUID schemaVersion, TrieSummaryMode mode)
    {
        byte[] trie = TrieReadMessagesTest.partitionMarkerTrie();
        TrieReadResponse response = TrieReadResponse.TrieDataResponse.builder()
                                                                     .flags(TrieReadResponse.FLAG_SINGLE_PARTITION | (mode == TrieSummaryMode.EXACT ? TrieReadResponse.FLAG_SUMMARY_IS_EXACT : 0))
                                                                     .tableSchemaVersion(schemaVersion)
                                                                     .generations(1L, 1L)
                                                                     .rowCount(1)
                                                                     .logicalLiveDataSize(1L)
                                                                     .singlePartitionKey(ByteBufferUtil.bytes(0))
                                                                     .liveEncodingStats(EncodingStats.NO_STATS)
                                                                     .liveTrie(trie, trie.length)
                                                                     .deletionSummary(mode == TrieSummaryMode.EXACT
                                                                                      ? TrieReadResponse.DeletionSummary.exact(Collections.emptyList(), Collections.emptyList())
                                                                                      : TrieReadResponse.DeletionSummary.summarized(Collections.emptyList()))
                                                                     .build();
        try
        {
            return TrieReadMessagesTest.roundTrip(response, MessagingService.VERSION_DS_23);
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }
}
