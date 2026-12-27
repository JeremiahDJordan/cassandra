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
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.dht.Token;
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
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.net.ResponseVerbHandler;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.reads.trie.TrieCoordinatorExecutor.AsyncSinglePartitionRead;
import org.apache.cassandra.service.reads.trie.TrieReadCommand.ResponseUse;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/// Tests that a trie read that completes without a waiting thread releases every pooled response, however it ends. The reads
/// send a request to each of three remote replicas and need two responses.
public class AsyncTrieReadTest extends CQLTester
{
    private static List<Replica> replicas;

    private final Map<InetAddressAndPort, Message<?>> requests = new ConcurrentHashMap<>();
    private String keyspace;
    private SinglePartitionReadCommand command;
    // responses with another one are of another schema
    private UUID schemaVersion;
    private long pooledBefore;

    @BeforeClass
    public static void setupReplicas() throws Exception
    {
        requireNetwork();
        replicas = new ArrayList<>();
        for (int i = 2; i <= 4; i++)
            replicas.add(ReplicaUtils.full(InetAddressAndPort.getByName("127.0.0." + i)));
    }

    @Before
    public void captureRequests()
    {
        MessagingService.instance().outboundSink.add((message, to) -> {
            requests.put(to, message);
            return false;
        });
        keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        String table = createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v int)");
        command = (SinglePartitionReadCommand) parseReadCommand("SELECT * FROM " + keyspace + '.' + table + " WHERE k = 0");
        schemaVersion = TrieReadMergeResolver.tableSchemaVersion(command.metadata());
        pooledBefore = RefCountedTrieBuffer.activePooledCount();
    }

    @After
    public void checkReleased()
    {
        MessagingService.instance().outboundSink.clear();
        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertThat(StorageProxy.asyncReads.using()).isZero());
        assertThat(RefCountedTrieBuffer.activePooledCount()).isEqualTo(pooledBefore);
    }

    @Test
    public void testCompletesOnThreadOfLastResponse()
    {
        AsyncTrieRead<String> result = read(TimeUnit.MINUTES.toNanos(1), start(2, ResponseUse.MERGED));
        respond(0, schemaVersion);
        assertThat(result.isDone()).isFalse();
        respond(1, schemaVersion);
        assertThat(result.getNow()).isEqualTo(Thread.currentThread().getName());
        respond(2, schemaVersion);
    }

    @Test
    public void testResponsesThatDifferAreReadAgainByRequestExecutor() throws Throwable
    {
        for (TrieSummaryMode mode : TrieSummaryMode.values())
        {
            // summaries of deletions tell nothing about equal digests
            AsyncTrieRead<String> result = read(TimeUnit.MINUTES.toNanos(1), start(2, ResponseUse.COMPARED));
            Map<InetAddressAndPort, Message<?>> first = new HashMap<>(requests);
            requests.clear();
            respond(first, 0, pooledResponse(schemaVersion, mode, 0));
            respond(first, 1, pooledResponse(schemaVersion, mode, 0));
            if (mode == TrieSummaryMode.EXACT)
            {
                assertThat(result.getNow()).isEqualTo(Thread.currentThread().getName());
                continue;
            }

            await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertThat(requests).hasSize(2));
            assertThat(result.isDone()).isFalse();
            fail(0);
            assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo(ReadFailureException.class.getSimpleName());
        }
    }

    @Test
    public void testLargeResponseIsResolvedByRequestExecutor() throws Throwable
    {
        AsyncTrieRead<String> result = read(TimeUnit.MINUTES.toNanos(1), start(1, ResponseUse.SINGLE));
        respond(requests, 0, pooledResponse(schemaVersion, TrieSummaryMode.EXACT, OutboundConnections.LARGE_MESSAGE_THRESHOLD));
        assertThat(result.get(30, TimeUnit.SECONDS)).contains("Native-Transport-Requests");

        // or only its deletions are large
        List<TrieReadResponse.ExactDeletion> deletions = new ArrayList<>();
        for (int i = 0; i < 100; i++)
            deletions.add(new TrieReadResponse.ExactDeletion(TrieTombstoneMarker.covering(1, 1, TrieTombstoneMarker.Kind.ROW),
                                                             new byte[OutboundConnections.LARGE_MESSAGE_THRESHOLD / 50], null));
        result = read(TimeUnit.MINUTES.toNanos(1), start(1, ResponseUse.SINGLE));
        respond(requests, 0, pooledResponse(schemaVersion, TrieReadResponse.DeletionSummary.exact(deletions, Collections.emptyList()), 0));
        assertThat(result.get(30, TimeUnit.SECONDS)).contains("Native-Transport-Requests");
    }

    @Test
    public void testTimeout() throws Throwable
    {
        AsyncTrieRead<String> result = read(TimeUnit.MILLISECONDS.toNanos(100), start(2, ResponseUse.MERGED));
        respond(0, schemaVersion);
        assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo(ReadTimeoutException.class.getSimpleName());
        respond(1, schemaVersion);
    }

    @Test
    public void testFailureReleasesResponsesOfOtherPartition() throws Throwable
    {
        TrieReadRequest first = start(2, ResponseUse.MERGED);
        Map<InetAddressAndPort, Message<?>> firstRequests = new HashMap<>(requests);
        TrieReadRequest second = start(2, ResponseUse.MERGED);
        AsyncTrieRead<String> result = read(TimeUnit.MINUTES.toNanos(1), first, second);
        respond(0, schemaVersion);

        fail(firstRequests, 0);
        fail(firstRequests, 1);
        assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo(ReadFailureException.class.getSimpleName());
        respond(1, schemaVersion);
    }

    @Test
    public void testFailureBeforeResponsesAreTaken()
    {
        AsyncTrieRead<String> result = read(TimeUnit.MINUTES.toNanos(1), reads -> { throw new IllegalStateException(); }, start(2, ResponseUse.MERGED));
        respond(0, schemaVersion);
        respond(1, schemaVersion);
        assertThat(result.getNow()).isEqualTo(IllegalStateException.class.getSimpleName());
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
    public void testRetryCanMakeUpForFailure() throws Throwable
    {
        getCurrentColumnFamilyStore(keyspace).sampleReadLatencyMicros = TimeUnit.SECONDS.toMicros(2);
        AsyncTrieRead<String> result = read(TimeUnit.MINUTES.toNanos(1), startToTwoReplicas(TrieReadRequest.SpeculationMode.DYNAMIC, 2));
        respond(0, schemaVersion);
        fail(1);
        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertThat(requests).hasSize(3));
        assertThat(result.isDone()).isFalse();
        respond(2, schemaVersion);
        assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo(Thread.currentThread().getName());
    }

    @Test
    public void testResponseRacesExpiry() throws Throwable
    {
        race(racer -> {
            TrieReadRequest request = start(2, ResponseUse.MERGED);
            AtomicInteger decided = new AtomicInteger();
            respond(0, schemaVersion);
            assertThat(request.whenDecided(decided::incrementAndGet)).isTrue();

            racer.race(() -> respond(1, schemaVersion), request::expire);
            assertThat(decided).hasValue(1);
            return request;
        });
    }

    @Test
    public void testResponseRacesWait() throws Throwable
    {
        race(racer -> {
            TrieReadRequest request = start(2, ResponseUse.MERGED);
            AtomicInteger decided = new AtomicInteger();
            respond(0, schemaVersion);

            // the task runs, or the caller learns that it won't
            racer.race(() -> respond(1, schemaVersion), () -> {
                if (!request.whenDecided(decided::incrementAndGet))
                    decided.incrementAndGet();
            });
            assertThat(decided).hasValue(1);
            assertThat(request.hasFailed()).isFalse();
            return request;
        });
    }

    @Test
    public void testFailureRacesRetry() throws Throwable
    {
        race(racer -> {
            TrieReadRequest request = startToTwoReplicas(TrieReadRequest.SpeculationMode.DYNAMIC, 2);
            AtomicInteger decided = new AtomicInteger();
            respond(0, schemaVersion);
            assertThat(request.whenDecided(decided::incrementAndGet)).isTrue();

            racer.race(() -> fail(1), request::speculate);
            assertThat(decided).hasValue(0);
            respond(2, schemaVersion);
            assertThat(decided).hasValue(1);
            assertThat(request.hasFailed()).isFalse();
            return request;
        });
    }

    private interface Racer
    {
        void race(Runnable first, Runnable second) throws Exception;
    }

    private interface Round
    {
        TrieReadRequest run(Racer racer) throws Exception;
    }

    private void race(Round round) throws Exception
    {
        ExecutorService racers = Executors.newFixedThreadPool(2);
        try
        {
            for (int i = 0; i < 500; i++)
            {
                round.run((first, second) -> {
                    CyclicBarrier start = new CyclicBarrier(2);
                    List<java.util.concurrent.Future<?>> running = new ArrayList<>();
                    for (Runnable task : new Runnable[]{ first, second })
                    {
                        running.add(racers.submit(() -> {
                            start.await(30, TimeUnit.SECONDS);
                            task.run();
                            return null;
                        }));
                    }
                    for (java.util.concurrent.Future<?> task : running)
                        task.get(30, TimeUnit.SECONDS);
                }).cancelAndRelease();
                assertThat(RefCountedTrieBuffer.activePooledCount()).isEqualTo(pooledBefore);
            }
        }
        finally
        {
            racers.shutdownNow();
        }
    }

    private TrieReadRequest start(int blockFor, ResponseUse responseUse)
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
                                                         Clock.Global.nanoTime() + TimeUnit.MINUTES.toNanos(1));
        request.start(true);
        assertThat(requests).hasSize(replicas.size());
        return request;
    }

    /// Starts a request to two of the three replicas that leaves speculation to its caller.
    private TrieReadRequest startToTwoReplicas(TrieReadRequest.SpeculationMode mode, int blockFor)
    {
        requests.clear();
        List<Replica> contacts = replicas.subList(0, 2);
        TrieReadRequest request = new TrieReadRequest(contacts, Collections.nCopies(contacts.size(), command), Verb.TRIE_READ_REQ,
                                                      ConsistencyLevel.QUORUM, blockFor, ResponseUse.MERGED, getCurrentColumnFamilyStore(keyspace),
                                                      replicaPlan(contacts), command, mode, Dispatcher.RequestTime.forImmediateExecution(),
                                                      Clock.Global.nanoTime() + TimeUnit.MINUTES.toNanos(1));
        request.start(true);
        request.leaveSpeculationToCaller(true);
        return request;
    }

    private ReplicaPlan.ForTokenRead replicaPlan(List<Replica> contacts)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore(keyspace);
        Token token = command.partitionKey().getToken();
        return new ReplicaPlan.ForTokenRead(cfs.keyspace, cfs.keyspace.getReplicationStrategy(), ConsistencyLevel.QUORUM,
                                            EndpointsForToken.copyOf(token, replicas), EndpointsForToken.copyOf(token, contacts));
    }

    /// Returns a read whose result is the name of the thread that resolves it, or of the class of its failure.
    private AsyncTrieRead<String> read(long timeoutNanos, TrieReadRequest... requests)
    {
        return read(timeoutNanos, reads -> {
            for (AsyncSinglePartitionRead partition : reads)
                partition.awaitResolved(false).response.release();
            return Thread.currentThread().getName();
        }, requests);
    }

    private AsyncTrieRead<String> read(long timeoutNanos, Function<AsyncSinglePartitionRead[], String> resolver, TrieReadRequest... requests)
    {
        assertThat(StorageProxy.startAsyncRead(requests.length)).isTrue();
        TrieReadPlan.SinglePartitionPlan plan = new TrieReadPlan.SinglePartitionPlan(command, getCurrentColumnFamilyStore(keyspace), command.metadata().params.speculativeRetry,
                                                                                     replicaPlan(replicas), ConsistencyLevel.QUORUM);
        AsyncSinglePartitionRead[] reads = new AsyncSinglePartitionRead[requests.length];
        for (int i = 0; i < reads.length; i++)
            reads[i] = new AsyncSinglePartitionRead(plan, Dispatcher.RequestTime.forImmediateExecution(), Clock.Global.nanoTime() + timeoutNanos, requests[i]);

        AsyncTrieRead<String> read = new AsyncTrieRead<>(reads, () -> resolver.apply(reads));
        read.start(failure -> failure.getClass().getSimpleName());
        return read;
    }

    private void respond(int replica, UUID schemaVersion)
    {
        respond(requests, replica, pooledResponse(schemaVersion, TrieSummaryMode.EXACT, 0));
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

    /// A response in a pooled buffer, with the given number of bytes that belong to no node before those of the trie.
    private static TrieReadResponse pooledResponse(UUID schemaVersion, TrieSummaryMode mode, int unusedBytes)
    {
        return pooledResponse(schemaVersion,
                              mode == TrieSummaryMode.EXACT
                              ? TrieReadResponse.DeletionSummary.exact(Collections.emptyList(), Collections.emptyList())
                              : TrieReadResponse.DeletionSummary.summarized(Collections.emptyList()),
                              unusedBytes);
    }

    private static TrieReadResponse pooledResponse(UUID schemaVersion, TrieReadResponse.DeletionSummary summary, int unusedBytes)
    {
        byte[] trie = TrieReadMessagesTest.partitionMarkerTrie();
        byte[] padded = new byte[unusedBytes + trie.length];
        System.arraycopy(trie, 0, padded, unusedBytes, trie.length);
        TrieReadResponse response = TrieReadResponse.TrieDataResponse.builder()
                                                                     .flags(TrieReadResponse.FLAG_SINGLE_PARTITION | (summary.mode == TrieSummaryMode.EXACT ? TrieReadResponse.FLAG_SUMMARY_IS_EXACT : 0))
                                                                     .tableSchemaVersion(schemaVersion)
                                                                     .generations(1L, 1L)
                                                                     .rowCount(1)
                                                                     .logicalLiveDataSize(1L)
                                                                     .singlePartitionKey(ByteBufferUtil.bytes(0))
                                                                     .liveEncodingStats(EncodingStats.NO_STATS)
                                                                     .liveTrie(padded, padded.length)
                                                                     .deletionSummary(summary)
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
