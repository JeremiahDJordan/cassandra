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

import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.util.concurrent.Uninterruptibles;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IIsolatedExecutor;
import org.apache.cassandra.distributed.api.IMessage;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArgument;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.NetworkTopology.dcAndRack;
import static org.apache.cassandra.distributed.shared.NetworkTopology.networkTopology;
import static org.apache.cassandra.utils.AssertionUtils.isThrowable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Queries ordered by an index that read the coordinator's own replica locally instead of sending a message to itself.
 */
public class TopKLocalReadTest extends TestBaseImpl
{
    private static final int NODES = 4;
    private static final int DC1_NODES = 3;
    private static final int ROWS_PER_RANGE = 20;
    private static final int ROWS = DC1_NODES * ROWS_PER_RANGE;
    private static final int LIMIT = 6;
    private static final int TERMS_PER_RANGE = 600;

    private static final String KS_WHOLE = "ks_whole";
    private static final String KS_PART = "ks_part";

    private static final long[] TOKENS = { -3_000_000_000_000_000_000L, 0L, 3_000_000_000_000_000_000L, 3_000_000_000_000_000_001L };
    private static final String[] ORDERINGS = { "v ANN OF [-1, 1]", "s BM25 OF 'word'", "n" };

    private static Cluster cluster;
    private static Object[][] expected;

    @BeforeClass
    public static void startCluster() throws Exception
    {
        cluster = Cluster.build(NODES)
                         .withDataDirCount(1)
                         .withTokenSupplier((TokenSupplier) node -> Collections.singletonList(Long.toString(TOKENS[node - 1])))
                         .withNodeIdTopology(networkTopology(NODES, node -> node <= DC1_NODES ? dcAndRack("dc1", "rack1") : dcAndRack("dc2", "rack1")))
                         .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                     .set("dynamic_snitch", false)
                                                     .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                     .set("read_thresholds_enabled", false))
                         .withInstanceInitializer(Queryability::install)
                         .start();
        cluster.setUncaughtExceptionsFilter(e -> String.valueOf(e.getMessage()).contains("Cannot service reads"));

        int[] keysByRank = pickKeysByRank();
        expected = new Object[LIMIT][];
        for (int rank = 0; rank < LIMIT; rank++)
            expected[rank] = row(keysByRank[rank]);

        createAndPopulate(KS_WHOLE, 3, keysByRank);
        createAndPopulate(KS_PART, 2, keysByRank);
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void resetState()
    {
        cluster.filters().reset();
        resetQueryability();
    }

    /**
     * Picks partition keys so that rank {@code r} falls in token range {@code r % 3} and each range has the same number of rows.
     */
    private static int[] pickKeysByRank()
    {
        int[] keysByRank = new int[ROWS];
        int[] counts = new int[DC1_NODES];
        int total = 0;
        for (int key = 0; total < ROWS; key++)
        {
            int range = rangeOf(key);
            if (range < 0 || counts[range] >= ROWS_PER_RANGE)
                continue;
            keysByRank[counts[range] * DC1_NODES + range] = key;
            counts[range]++;
            total++;
        }
        return keysByRank;
    }

    private static int rangeOf(int key)
    {
        long token = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(key)).getLongValue();
        if (token > TOKENS[2] && token <= TOKENS[3])
            return -1;
        if (token > TOKENS[0] && token <= TOKENS[1])
            return 1;
        if (token > TOKENS[1] && token <= TOKENS[2])
            return 2;
        return 0;
    }

    /**
     * Builds document text so ranks 0..5 match {@code 'word'} in strict descending BM25 order while each token range
     * has the same document count, term document frequency and average document length.
     */
    private static String documentText(int rank)
    {
        switch (rank)
        {
            case 0:
                return "word" + " word".repeat(9);
            case 1:
                return "word" + " other".repeat(9);
            case 2:
                return "word" + " other".repeat(44);
            case 3:
                return "word" + " other".repeat(109);
            case 4:
                return "word" + " other".repeat(239);
            case 5:
                return "word" + " other".repeat(499);
            default:
                int range = rank % DC1_NODES;
                int index = rank / DC1_NODES - 2;
                int backgroundRows = ROWS_PER_RANGE - 2;
                int usedInRange = range == 0 ? 120 : range == 1 ? 250 : 545;
                int remaining = TERMS_PER_RANGE - usedInRange;
                int words = remaining / backgroundRows + (index < remaining % backgroundRows ? 1 : 0);
                return "other" + " other".repeat(words - 1);
        }
    }

    private static void createAndPopulate(String keyspace, int dc1Rf, int[] keysByRank)
    {
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': " + dc1Rf + '}');
        cluster.schemaChange("CREATE TABLE " + keyspace + ".t (k int PRIMARY KEY, n int, s text, v vector<float, 2>)");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + keyspace + ".t(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + keyspace + ".t(n) USING 'StorageAttachedIndex'");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + keyspace + ".t(s) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);

        for (int rank = 0; rank < ROWS; rank++)
        {
            int key = keysByRank[rank];
            cluster.coordinator(1).execute("INSERT INTO " + keyspace + ".t (k, n, s, v) VALUES (?, ?, ?, [" + rank + ", 1])",
                                           ConsistencyLevel.ALL, key, rank, documentText(rank));
            if (rank == 2)
                cluster.forEach(node -> node.flush(keyspace));
        }
    }

    private static void resetQueryability()
    {
        for (int node = 1; node <= NODES; node++)
        {
            cluster.get(node).runOnInstance(() -> {
                Queryability.fail = false;
                Queryability.delayMillis = 0;
                CountDownLatch latch = Queryability.hold;
                Queryability.hold = null;
                if (latch != null)
                    latch.countDown();
                Queryability.reads.set(0);
            });
        }
    }

    private static int reads(int node)
    {
        return cluster.get(node).callOnInstance(() -> Queryability.reads.getAndSet(0));
    }

    private static String query(String keyspace, String order)
    {
        return "SELECT k FROM " + keyspace + ".t ORDER BY " + order + " LIMIT " + LIMIT;
    }

    private static boolean isForKeyspace(int from, IMessage message, String keyspace)
    {
        return cluster.get(from).callsOnInstance((IIsolatedExecutor.SerializableCallable<Boolean>) () -> {
            Message<?> decoded = Instance.deserializeMessage(message);
            return ((ReadCommand) decoded.payload).metadata().keyspace.equals(keyspace);
        }).call();
    }

    @Test
    public void testLocalAndRemoteReads()
    {
        List<Integer> selfMessages = new CopyOnWriteArrayList<>();
        List<Integer> remoteMessages = new CopyOnWriteArrayList<>();
        for (String keyspace : new String[]{ KS_WHOLE, KS_PART })
        {
            cluster.filters().reset();
            cluster.filters().outbound().verbs(Verb.RANGE_REQ.id, Verb.SORTED_READ_REQ.id).messagesMatching((from, to, message) -> {
                if (isForKeyspace(from, message, keyspace))
                {
                    if (from == to)
                        selfMessages.add(from);
                    else
                        remoteMessages.add(to);
                }
                return false;
            }).drop();

            for (int coordinator = 1; coordinator <= NODES; coordinator++)
            {
                for (String order : ORDERINGS)
                {
                    resetQueryability();
                    selfMessages.clear();
                    remoteMessages.clear();

                    String cql = query(keyspace, order);
                    assertRows(cluster.coordinator(coordinator).execute(cql, ConsistencyLevel.ONE), expected);

                    String description = keyspace + " coordinator=" + coordinator + " order=" + order;
                    assertThat(selfMessages).as(description).isEmpty();
                    if (coordinator <= DC1_NODES)
                    {
                        assertThat(reads(coordinator)).as(description).isEqualTo(1);
                        if (KS_WHOLE.equals(keyspace))
                            assertThat(remoteMessages).as(description).isEmpty();
                        else
                            assertThat(remoteMessages).as(description).isNotEmpty().doesNotContain(coordinator);
                    }
                    else
                    {
                        assertThat(reads(coordinator)).as(description).isZero();
                        assertThat(remoteMessages).as(description).isNotEmpty().doesNotContain(coordinator);
                    }
                }
            }
        }
    }

    @Test
    public void testCoordinatorOwnPartFails()
    {
        for (String keyspace : new String[]{ KS_WHOLE, KS_PART })
        {
            for (int coordinator = 1; coordinator <= DC1_NODES; coordinator++)
            {
                for (String order : ORDERINGS)
                {
                    resetQueryability();
                    cluster.get(coordinator).runOnInstance(() -> Queryability.fail = true);

                    assertRows(cluster.coordinator(coordinator).execute(query(keyspace, order), ConsistencyLevel.ONE), expected);
                    assertThat(reads(coordinator)).as("%s coordinator=%d order=%s", keyspace, coordinator, order).isEqualTo(1);
                }
            }
        }
    }

    /**
     * Another replica answers for a table that isn't ready.
     */
    @Test
    public void testCoordinatorIsNotReady()
    {
        cluster.get(1).runOnInstance(() -> Readiness.isNotReady = true);
        try
        {
            for (String order : ORDERINGS)
            {
                resetQueryability();
                assertRows(cluster.coordinator(1).execute(query(KS_PART, order), ConsistencyLevel.ONE), expected);
                assertThat(reads(1)).as(order).isZero();
            }
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> Readiness.isNotReady = false);
        }
    }

    @Test
    public void testCoordinatorOwnPartTimesOut()
    {
        long savedRangeTimeout = cluster.get(1).callOnInstance(() -> DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS));
        long savedReadTimeout = cluster.get(1).callOnInstance(() -> DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MILLISECONDS));
        try
        {
            long shortRangeTimeoutMs = 1000;
            long longReadTimeoutMs = 15_000;
            cluster.get(1).runOnInstance(() -> {
                DatabaseDescriptor.setRangeRpcTimeout(shortRangeTimeoutMs);
                DatabaseDescriptor.setReadRpcTimeout(longReadTimeoutMs);
            });

            for (String order : ORDERINGS)
            {
                resetQueryability();
                cluster.get(1).runOnInstance(() -> Queryability.hold = new CountDownLatch(1));
                String cql = query(KS_PART, order);
                long startNanos = System.nanoTime();
                try
                {
                    assertThatThrownBy(() -> cluster.coordinator(1).execute(cql, ConsistencyLevel.ONE))
                        .as("timeout for %s", order)
                        .is(isThrowable(ReadTimeoutException.class))
                        .hasMessageContaining("Operation timed out");
                }
                finally
                {
                    cluster.get(1).runOnInstance(() -> {
                        CountDownLatch latch = Queryability.hold;
                        Queryability.hold = null;
                        if (latch != null)
                            latch.countDown();
                    });
                }
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                assertThat(elapsedMs).as("elapsed ms for %s", order).isBetween(shortRangeTimeoutMs - 100, 8000L);
                assertThat(reads(1)).as("local read count for %s", order).isEqualTo(1);
            }

            // A local read slower than read_request_timeout still completes within range_request_timeout.
            cluster.get(1).runOnInstance(() -> {
                DatabaseDescriptor.setRangeRpcTimeout(10_000);
                DatabaseDescriptor.setReadRpcTimeout(200);
            });

            for (String order : ORDERINGS)
            {
                resetQueryability();
                cluster.get(1).runOnInstance(() -> Queryability.delayMillis = 500);
                assertRows(cluster.coordinator(1).execute(query(KS_PART, order), ConsistencyLevel.ONE), expected);
                assertThat(reads(1)).as("local read count for %s", order).isEqualTo(1);
            }
        }
        finally
        {
            resetQueryability();
            cluster.get(1).runOnInstance(() -> {
                DatabaseDescriptor.setRangeRpcTimeout(savedRangeTimeout);
                DatabaseDescriptor.setReadRpcTimeout(savedReadTimeout);
            });
        }
    }

    public static class Queryability
    {
        static volatile boolean fail;
        static volatile long delayMillis;
        static volatile CountDownLatch hold;
        static final AtomicInteger reads = new AtomicInteger();

        static void install(ClassLoader classLoader, int node)
        {
            new ByteBuddy().rebase(SecondaryIndexManager.class)
                           .method(named("checkQueryability").and(takesArgument(0, Index.QueryPlan.class)))
                           .intercept(MethodDelegation.to(Queryability.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(ColumnFamilyStore.class)
                           .method(named("isReadyToServeData"))
                           .intercept(MethodDelegation.to(Readiness.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void checkQueryability(Index.QueryPlan queryPlan, @SuperCall Runnable zuper)
        {
            reads.incrementAndGet();
            CountDownLatch latch = hold;
            if (latch != null)
                Uninterruptibles.awaitUninterruptibly(latch, 30, TimeUnit.SECONDS);
            long delay = delayMillis;
            if (delay > 0)
                Uninterruptibles.sleepUninterruptibly(delay, TimeUnit.MILLISECONDS);
            if (fail)
                throw new IndexNotAvailableException(queryPlan.getFirst());
            zuper.run();
        }
    }

    public static class Readiness
    {
        static volatile boolean isNotReady;

        @SuppressWarnings("unused")
        public static boolean isReadyToServeData(@SuperCall Callable<Boolean> zuper) throws Exception
        {
            return !isNotReady && zuper.call();
        }
    }
}
