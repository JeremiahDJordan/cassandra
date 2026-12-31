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

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.impl.CoordinatorHelper;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.ReadSizeAbortException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.transport.Dispatcher;

import static org.apache.cassandra.config.CassandraRelevantProperties.RANGE_READ_LOCAL_GROUPING_ENABLED;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.AssertionUtils.isThrowable;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

public class LocalMultiRangeReadTest extends TestBaseImpl
{
    private static final String QUERY = "SELECT k FROM %s.t WHERE v = 1";
    private static final AtomicInteger latencySamples = new AtomicInteger();
    private static CountDownLatch release;
    private static final AtomicLong latencyMillis = new AtomicLong(-1);

    @Test
    public void testLocalReplica() throws Exception
    {
        for (boolean local : new boolean[] { false, true })
            testReads(1, local, ONE);
    }

    @Test
    public void testLocalAndRemoteReplicas() throws Exception
    {
        for (boolean local : new boolean[] { false, true })
            testReads(3, local, ONE, LOCAL_QUORUM, ALL);
    }

    @Test
    public void testGroupByFunctionAcrossReplicas() throws Exception
    {
        for (boolean local : new boolean[] { false, true })
        {
            try (WithProperties properties = new WithProperties().set(RANGE_READ_LOCAL_GROUPING_ENABLED, local);
                 Cluster cluster = init(Cluster.build(3)
                                               .withTokenCount(4)
                                               .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3, 4))
                                               .withConfig(c -> c.with(GOSSIP, NETWORK))
                                               .start(), 1))
            {
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, ts timestamp, v int, PRIMARY KEY (k, ts))"));
                cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(v) USING 'sai'"));
                SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
                ICoordinator coordinator = cluster.coordinator(1);
                for (int k = 0; k < 36; k++)
                    for (int minute = 0; minute < 8; minute++)
                        coordinator.execute(withKeyspace("INSERT INTO %s.t (k, ts, v) VALUES (?, ?, 1)"), ONE, k, minute * 60000L);

                List<Object[]> groups = new ArrayList<>();
                for (Object[] key : coordinator.execute(withKeyspace("SELECT DISTINCT k FROM %s.t"), ONE))
                {
                    groups.add(row(key[0], 5L));
                    groups.add(row(key[0], 3L));
                }

                AtomicInteger self = new AtomicInteger();
                AtomicInteger remote = new AtomicInteger();
                countRequests(cluster, self, remote);
                String query = withKeyspace("SELECT k, count(*) FROM %s.t WHERE v = 1 GROUP BY k, floor(ts, 5m) LIMIT 61");
                Iterator<Object[]> rows = coordinator.executeWithPaging(query, ONE, 31);
                assertThat(rows.hasNext()).isTrue();
                assertThat(self.get() == 0).isEqualTo(local);
                assertThat(remote.get()).isPositive();
                assertRows(rows, groups.subList(0, 61).toArray(new Object[0][]));
            }
        }
    }

    private static void countRequests(Cluster cluster, AtomicInteger self, AtomicInteger remote)
    {
        cluster.filters().outbound().verbs(Verb.MULTI_RANGE_REQ.id).from(1).messagesMatching((from, to, message) -> {
            (to == 1 ? self : remote).incrementAndGet();
            return false;
        }).drop();
    }

    private void testReads(int nodes, boolean local, ConsistencyLevel... levels) throws Exception
    {
        try (WithProperties properties = new WithProperties().set(RANGE_READ_LOCAL_GROUPING_ENABLED, local);
             Cluster cluster = init(Cluster.build(nodes)
                                           .withTokenCount(4)
                                           .withConfig(c -> SAIUtil.withNonStrictReplicaFiltering(c.with(GOSSIP, NETWORK).set("concurrent_reads", 2), true))
                                           .start(), nodes))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int, data blob)"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX v_idx ON %s.t(v) USING 'StorageAttachedIndex'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            List<Integer> expected = new ArrayList<>();
            for (int k = 0; k < 60; k++)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ALL, k, k % 3);
                if (k % 3 == 1)
                    expected.add(k);
            }

            AtomicInteger self = new AtomicInteger();
            AtomicInteger remote = new AtomicInteger();
            countRequests(cluster, self, remote);

            String query = withKeyspace(QUERY);
            for (ConsistencyLevel level : levels)
            {
                self.set(0);
                remote.set(0);
                List<Integer> keys = new ArrayList<>();
                cluster.coordinator(1).executeWithPaging(query, level, 3).forEachRemaining(row -> keys.add((Integer) row[0]));
                assertThat(keys).containsExactlyInAnyOrderElementsOf(expected);
                List<Integer> limited = new ArrayList<>();
                for (Object[] row : cluster.coordinator(1).execute(query + " LIMIT 5", level))
                    limited.add((Integer) row[0]);
                assertThat(limited).containsExactlyElementsOf(keys.subList(0, 5));
                if (local)
                    assertThat(self.get()).isZero();
                else if (nodes == 1 || level == ALL)
                    assertThat(self.get()).isPositive();
                if (level == LOCAL_QUORUM || level == ALL)
                    assertThat(remote.get()).isPositive();
            }

            if (nodes == 1)
            {
                testLatency(cluster, query);
                testThresholds(cluster);
                testFailures(cluster, query, self, local);
            }
            else
            {
                // The first row returned by the local replica is shadowed on another replica.
                Object[][] first = cluster.coordinator(1).execute(query + " LIMIT 6", ALL);
                cluster.get(2).executeInternal(withKeyspace("DELETE FROM %s.t WHERE k = ?"), first[0][0]);
                Object[][] rows = cluster.coordinator(1).execute(query + " LIMIT 5", ALL);
                assertRows(rows, first[1], first[2], first[3], first[4], first[5]);
                testNonStrictFilter(cluster);
            }
        }
    }

    private void testNonStrictFilter(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t2 (k int PRIMARY KEY, a int, b int)"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t2(a) USING 'sai'"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t2(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

        // No replica has both values of the row. Replicas always filter repaired data strictly, so only node1 returns it.
        cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t2 (k, a) VALUES (1, 1)"));
        cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t2 (k, b) VALUES (1, 2)"));
        cluster.get(2).flush(KEYSPACE);
        cluster.get(2).runOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("t2");
            try
            {
                cfs.mutateRepaired(cfs.getLiveSSTables(), System.currentTimeMillis(), null, false);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        });
        assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, a, b FROM %s.t2 WHERE a = 1 AND b = 2"), ALL), row(1, 1, 2));
    }

    private static void testLatency(Cluster cluster, String query)
    {
        // the request started 1.5 s before this read
        cluster.get(1).runOnInstance(() -> {
            MessagingService.instance().latencySubscribers.subscribe((address, latency, unit) -> latencyMillis.set(unit.toMillis(latency)));
            long startedAtNanos = preciseTime.now() - TimeUnit.MILLISECONDS.toNanos(1500);
            CoordinatorHelper.unsafeExecuteInternal(query, null, ONE, new Dispatcher.RequestTime(startedAtNanos, startedAtNanos));
            await().until(() -> latencyMillis.get() >= 0);
            assertThat(latencyMillis.get()).isLessThan(1000);
        });
    }

    private void testThresholds(Cluster cluster)
    {
        ICoordinator coordinator = cluster.coordinator(1);
        String query = withKeyspace("SELECT k, data FROM %s.t WHERE v = 1");
        coordinator.execute(withKeyspace("UPDATE %s.t SET data = ? WHERE k = 1"), ONE, ByteBuffer.allocate(4096));
        cluster.get(1).runOnInstance(() -> {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound("1KiB"));
        });
        assertThatThrownBy(() -> coordinator.execute(query, ONE)).is(isThrowable(ReadSizeAbortException.class));

        cluster.get(1).runOnInstance(() -> {
            DatabaseDescriptor.setLocalReadSizeFailThreshold(null);
            DatabaseDescriptor.getGuardrailsConfig().setTombstonesThreshold(1, 3);
        });
        String delete = withKeyspace("DELETE data FROM %s.t WHERE k = ?");
        coordinator.execute(delete, ONE, 1);
        coordinator.execute(delete, ONE, 4);
        assertThat(coordinator.executeWithResult(query, ONE).warnings()).isEmpty();
        long warnings = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t").metric.tombstoneWarnings.getCount());
        assertThat(warnings).isPositive();

        coordinator.execute(delete, ONE, 7);
        coordinator.execute(delete, ONE, 10);
        assertThatThrownBy(() -> coordinator.execute(query, ONE)).hasMessageContaining("READ_TOO_MANY_TOMBSTONES");
    }

    private static void blockReaders(Cluster cluster, long timeout)
    {
        cluster.get(1).runOnInstance(() -> {
            DatabaseDescriptor.setRangeRpcTimeout(timeout);
            release = new CountDownLatch(1);
            CountDownLatch started = new CountDownLatch(2);
            for (int i = 0; i < 2; i++)
                Stage.READ.execute(() -> {
                    started.countDown();
                    Uninterruptibles.awaitUninterruptibly(release, 30, TimeUnit.SECONDS);
                });
            assertThat(Uninterruptibles.awaitUninterruptibly(started, 10, TimeUnit.SECONDS)).isTrue();
        });
    }

    private void testFailures(Cluster cluster, String query, AtomicInteger self, boolean local) throws Exception
    {
        cluster.get(1).runOnInstance(() -> MessagingService.instance().latencySubscribers.subscribe((address, latency, unit) -> latencySamples.incrementAndGet()));

        // Keep both readers busy until the coordinator times out.
        self.set(0);
        blockReaders(cluster, 500);
        try
        {
            assertThatThrownBy(() -> cluster.coordinator(1).execute(query, ONE)).is(isThrowable(ReadTimeoutException.class));
            assertThat(self.get() == 0).isEqualTo(local);
            // A request that was sent expires by the approximate clock, which can be behind.
            cluster.get(1).runOnInstance(() -> {
                long timedOut = preciseTime.now();
                await().until(() -> approxTime.isAfter(timedOut));
            });
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> release.countDown());
        }
        await().until(() -> cluster.get(1).callOnInstance(() ->
            MessagingService.instance().metrics.getDroppedMessages().get(Verb.MULTI_RANGE_REQ.toString()) > 0));
        await().until(() -> cluster.get(1).callOnInstance(() -> latencySamples.get()) > 0);

        // The index starts rebuilding after the coordinator has selected this replica.
        self.set(0);
        blockReaders(cluster, 30000);
        try
        {
            CompletableFuture<Object[][]> read = CompletableFuture.supplyAsync(() -> cluster.coordinator(1).execute(query, ONE));
            await().until(() -> cluster.get(1).callOnInstance(() -> Stage.READ.getPendingTaskCount()) > 0);
            cluster.get(1).runOnInstance(() -> {
                SecondaryIndexManager indexes = Keyspace.open(KEYSPACE).getColumnFamilyStore("t").indexManager;
                indexes.markIndexesBuilding(Collections.singleton(indexes.getIndexByName("v_idx")), true, false);
                release.countDown();
            });
            assertThatThrownBy(() -> read.get(30, TimeUnit.SECONDS)).hasMessageContaining("INDEX_BUILD_IN_PROGRESS");
            assertThat(self.get() == 0).isEqualTo(local);
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> release.countDown());
        }
    }
}
