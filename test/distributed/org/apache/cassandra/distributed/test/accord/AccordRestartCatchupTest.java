/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test.accord;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.awaitility.Awaitility;
import org.junit.Test;

import accord.local.BootstrapReason;
import accord.messages.AbstractRequest;
import accord.messages.PreAccept.PreAcceptOk;
import accord.primitives.Ranges;
import accord.primitives.TxnId;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessage;
import org.apache.cassandra.distributed.api.IMessageFilters.Filter;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static accord.local.durability.DurabilityService.SyncLocal.NoLocal;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static accord.local.durability.DurabilityService.SyncRemote.Quorum;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.ACCORD_BEGIN_RECOVER_RSP;
import static org.apache.cassandra.net.Verb.ACCORD_GET_MAX_CONFLICT_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_PRE_ACCEPT_RSP;
import static org.apache.cassandra.net.Verb.ACCORD_READ_RSP;
import static org.apache.cassandra.service.accord.AccordService.getBlocking;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class AccordRestartCatchupTest extends TestBaseImpl
{
    static final int KEYS = 20;

    @Test
    public void testRestartOfOnlyReplica() throws Throwable
    {
        testRestart(1, 1);
    }

    @Test
    public void testRestartWithTwoReplicas() throws Throwable
    {
        testRestart(2, 2);
    }

    @Test
    public void testRestartOfAllReplicas() throws Throwable
    {
        testRestart(3, 1, 2, 3);
    }

    /**
     * With several replicas, the nodes that start have to recover a transaction that none of them has decided
     */
    private static void testRestart(int replicas, int... restarted) throws Throwable
    {
        try (Cluster cluster = startCluster(replicas))
        {
            createTable(cluster);
            write(cluster, 1);
            List<Filter> undecided = replicas > 1 ? writeWithoutDecision(cluster, 2) : Collections.emptyList();

            if (replicas > 2)
                cluster.forEach(node -> node.config().set("accord.catchup_on_start_on_timeout", "CONTINUE"));
            restart(cluster, undecided, restarted);
            assertSameValues(cluster);

            write(cluster, 3);
            for (int i = 1; i <= replicas; i++)
                assertEquals(Collections.nCopies(KEYS, 3), read(cluster, i));
        }
    }

    @Test
    public void testRestartWhileOtherReplicaHasLostLog() throws Throwable
    {
        try (Cluster cluster = startCluster(3))
        {
            createTable(cluster);
            write(cluster, 1);
            List<Filter> undecided = writeWithoutDecision(cluster, 2);

            // node 3 refuses all requests until it knows the max conflict
            cluster.filters().verbs(ACCORD_GET_MAX_CONFLICT_REQ.id).from(3).drop();
            cluster.get(3).asyncRunsOnInstance(() -> getBlocking(((AccordService) AccordService.instance()).rebootstrap(BootstrapReason.LOG_INCOMPLETE, true))).call();
            Util.spinUntilTrue(() -> AccordFailureReplyTest.ask(cluster).equals("failure"), 60);

            restart(cluster, undecided, 1, 2);
            assertEquals("failure", AccordFailureReplyTest.ask(cluster));
        }
    }

    /**
     * The transaction is decided, but its read never reaches its coordinator
     */
    @Test
    public void testRestartWithTransactionThatReads() throws Throwable
    {
        try (Cluster cluster = startCluster(3, 2))
        {
            createTable(cluster);
            write(cluster, 1);
            int key = keyOnNodes2And3(cluster);

            CountDownLatch read = new CountDownLatch(1);
            Filter reads = cluster.filters().verbs(ACCORD_READ_RSP.id).to(1).messagesMatching((from, to, message) -> {
                read.countDown();
                return true;
            }).drop();
            Filter recoveries = cluster.filters().verbs(ACCORD_BEGIN_RECOVER_RSP.id).drop();
            cluster.coordinator(1).asyncExecuteWithResult("BEGIN TRANSACTION\n" +
                                                          "  LET r = (SELECT v FROM " + KEYSPACE + ".tbl WHERE k = " + key + ");\n" +
                                                          "  IF r.v = 1 THEN\n" +
                                                          "    INSERT INTO " + KEYSPACE + ".tbl (k, v) VALUES (" + key + ", 2);\n" +
                                                          "  END IF\n" +
                                                          "COMMIT TRANSACTION", ConsistencyLevel.QUORUM);
            assertTrue(read.await(1, TimeUnit.MINUTES));

            restart(cluster, Arrays.asList(reads, recoveries), 2, 3);
            for (int i = 1; i <= 3; i++)
                assertEquals(2, (int) read(cluster, i).get(key));
        }
    }

    /**
     * The node can apply a sync point from before the writes that it has missed, but doesn't hear of these for a while
     */
    @Test
    public void testCatchupWaitsForMissedWrites() throws Throwable
    {
        try (Cluster cluster = startCluster(3))
        {
            createTable(cluster);
            write(cluster, 1);

            IInvokableInstance node = cluster.get(2);
            ClusterUtils.stopUnchecked(node);
            sync(cluster.get(1));
            write(cluster, 2);

            int[] verbs = Stream.of(Verb.values()).filter(verb -> verb.name().startsWith("ACCORD_")).mapToInt(verb -> verb.id).toArray();
            cluster.filters().verbs(verbs).messagesMatching((from, to, message) -> (from == 2 || to == 2) && isAboutWrite(cluster, message)).drop();
            Future<?> start = startAsync(node);
            Awaitility.await().atMost(2, TimeUnit.MINUTES).ignoreExceptions().until(() -> !node.logs().grep("by agreeing a new sync point").getResult().isEmpty());
            try
            {
                start.get(15, TimeUnit.SECONDS);
            }
            catch (TimeoutException e)
            {
                cluster.filters().reset();
                start.get(5, TimeUnit.MINUTES);
            }

            assertFalse(node.logs().grep("Finished catchup with all quorums").getResult().isEmpty());
            for (int k = 0; k < KEYS; k++)
                assertRows(node.executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE k = ?"), k), row(2));
        }
    }

    @Test
    public void testSlowCatchupIsNotRepeated() throws Throwable
    {
        try (Cluster cluster = startCluster(2))
        {
            createTable(cluster);
            write(cluster, 1);

            IInvokableInstance node = cluster.get(2);
            node.config().set("accord.catchup_on_start_success_latency", "0s");
            node.config().set("accord.catchup_on_start_on_timeout", "EXIT");
            restart(cluster, Collections.emptyList(), 2);

            assertEquals(1, node.logs().grep("Finished catchup with all quorums").getResult().size());
            assertEquals(Collections.nCopies(KEYS, 1), read(cluster, 2));
        }
    }

    private static boolean isAboutWrite(Cluster cluster, IMessage message)
    {
        return cluster.get(1).callOnInstance(() -> {
            Object payload = Instance.deserializeMessage(message).payload;
            return payload instanceof AbstractRequest && ((AbstractRequest<?, ?>) payload).txnId.isWrite();
        });
    }

    private static void sync(IInvokableInstance node)
    {
        node.runOnInstance(() -> {
            TableMetadata table = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").metadata();
            Ranges ranges = Ranges.single(TokenRange.fullRange(table.id, table.partitioner));
            getBlocking(AccordService.instance().sync(null, TxnId.NONE, ranges, null, null, NoLocal, Quorum, UnknownReadable, 1L, TimeUnit.MINUTES));
        });
    }

    private static int keyOnNodes2And3(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> {
            String self = FBUtilities.getBroadcastAddressAndPort().getHostAddressAndPort();
            return IntStream.range(0, KEYS)
                            .filter(k -> !StorageService.instance.getNaturalEndpointsWithPort(KEYSPACE, "tbl", String.valueOf(k)).contains(self))
                            .findFirst()
                            .getAsInt();
        });
    }

    static Cluster startCluster(int replicas) throws IOException
    {
        return startCluster(replicas, replicas);
    }

    static Cluster startCluster(int nodes, int replicas, Feature... features) throws IOException
    {
        return init(Cluster.build(nodes)
                           .withoutVNodes()
                           .withConfig(c -> c.with(NETWORK, GOSSIP).with(features)
                                             .set("accord.recover_syncpoint", "5s")
                                             .set("accord.catchup_on_start_fail_latency", "90s"))
                           .start(), replicas);
    }

    private static void restart(Cluster cluster, List<Filter> undecided, int... nodes) throws Exception
    {
        for (int i : nodes)
            ClusterUtils.stopUnchecked(cluster.get(i));
        undecided.forEach(Filter::off);

        List<Future<?>> starts = new ArrayList<>();
        for (int i : nodes)
            starts.add(startAsync(cluster.get(i)));
        for (Future<?> start : starts)
            start.get(5, TimeUnit.MINUTES);

        for (int i : nodes)
            assertFalse("Node " + i, cluster.get(i).logs().grep("Finished catchup with all quorums").getResult().isEmpty());
    }

    private static List<Filter> writeWithoutDecision(Cluster cluster, int v) throws InterruptedException
    {
        CountDownLatch witnessed = new CountDownLatch(cluster.size() - 1);
        Filter preAccepts = cluster.filters().verbs(ACCORD_PRE_ACCEPT_RSP.id).to(1).messagesMatching((from, to, message) -> {
            if (!cluster.get(to).callOnInstance(() -> ((PreAcceptOk) Instance.deserializeMessage(message).payload).txnId.isWrite()))
                return false;
            witnessed.countDown();
            return true;
        }).drop();
        Filter recoveries = cluster.filters().verbs(ACCORD_BEGIN_RECOVER_RSP.id).drop();
        cluster.coordinator(1).asyncExecuteWithResult(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (0, ?)"), ConsistencyLevel.QUORUM, v);
        assertTrue(witnessed.await(1, TimeUnit.MINUTES));
        return Arrays.asList(preAccepts, recoveries);
    }

    /**
     * The transaction without a decision may have been executed or invalidated
     */
    private static void assertSameValues(Cluster cluster)
    {
        List<Integer> values = read(cluster, 1);
        assertTrue(values.toString(), values.get(0) == 1 || values.get(0) == 2);
        assertEquals(Collections.nCopies(KEYS - 1, 1), values.subList(1, KEYS));
        for (int i = 2; i <= cluster.size(); i++)
            assertEquals(values, read(cluster, i));
    }

    private static List<Integer> read(Cluster cluster, int node)
    {
        List<Integer> values = new ArrayList<>();
        for (int k = 0; k < KEYS; k++)
            values.add((Integer) cluster.coordinator(node).execute(withKeyspace("SELECT v FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, k)[0][0]);
        return values;
    }

    static Future<?> startAsync(IInvokableInstance node)
    {
        AsyncPromise<Void> promise = new AsyncPromise<>();
        new Thread(() -> {
            try
            {
                node.startup();
                promise.setSuccess(null);
            }
            catch (Throwable t)
            {
                promise.setFailure(t);
            }
        }, "start-" + node.config().num()).start();
        return promise;
    }

    static void createTable(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
    }

    static void write(Cluster cluster, int v)
    {
        for (int k = 0; k < KEYS; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, v);
    }
}
