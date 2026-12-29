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

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.plan.QueryReferencingTooManyIndexesException;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Queries ordered by an index when some replicas can't answer although the coordinator takes their index as queryable.
 */
@RunWith(Parameterized.class)
public class TopKReplicaFailureTest extends TestBaseImpl
{
    static final int NODES = 4;
    private static final int ROWS = 200;
    private static final int DELETED = 30;
    private static final int LIMIT = 20;
    /** Has the highest BM25 score. */
    private static final int BEST = 100;

    private static Cluster cluster;

    @Parameterized.Parameter
    public boolean trieReadPath;

    @Parameterized.Parameters(name = "trieReadPath={0}")
    public static Object[] parameters()
    {
        return new Object[] { false, true };
    }

    @Before
    public void setReadPath()
    {
        boolean enabled = trieReadPath;
        cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setTrieReadPathEnabled(enabled)));
    }

    @BeforeClass
    public static void startCluster() throws Exception
    {
        cluster = init(Cluster.build(NODES)
                              .withDataDirCount(1)
                              .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                          .set("memtable", Map.of("configurations", Map.of("default", Map.of("class_name", "TrieMemtable"))))
                                                          .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                          .set("read_thresholds_enabled", false))
                              .withInstanceInitializer(Queryability::install)
                              .start(), 3);
        ignoreFailures(cluster);
        createTable(cluster, KEYSPACE);
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + KEYSPACE + ".t(s) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
        for (int k = 0; k < ROWS; k++)
        {
            // the row with the shortest text has the best score
            String text = "word" + (k == BEST ? "" : " and several others");
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, n, s, v) VALUES (?, ?, ?, [" + k + ", 1])"), ConsistencyLevel.ALL, k, k, text);
            if (k == ROWS / 2)
                cluster.forEach(node -> node.flush(KEYSPACE));
        }
        // From here on each token range is on a node and the next one, and the one after them still has the rows that
        // are deleted then.
        cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
        for (int k = 0; k < DELETED; k++)
            cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t WHERE k = ?"), ConsistencyLevel.ALL, k);

        cluster.schemaChange("CREATE KEYSPACE three WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        createTable(cluster, "three");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, "three");
        for (int k = 0; k < ROWS; k++)
            cluster.coordinator(1).execute("INSERT INTO three.t (k, n, v) VALUES (?, ?, [" + k + ", 1])", ConsistencyLevel.ALL, k, k);
    }

    static void ignoreFailures(Cluster cluster)
    {
        cluster.setUncaughtExceptionsFilter(e -> {
            // that of the coordinator's own part is a cause
            String failure = (e.getCause() == null ? e : e.getCause()).getClass().getSimpleName();
            return failure.equals("IndexNotAvailableException") || failure.equals("QueryReferencingTooManyIndexesException");
        });
    }

    static void createTable(Cluster cluster, String keyspace)
    {
        cluster.schemaChange("CREATE TABLE " + keyspace + ".t (k int PRIMARY KEY, n int, s text, v vector<float, 2>)");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + keyspace + ".t(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + keyspace + ".t(n) USING 'StorageAttachedIndex'");
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    private static void failOn(Integer... nodes)
    {
        failOn(cluster, Failure.INDEX_NOT_AVAILABLE, nodes);
    }

    static void failOn(Cluster cluster, Failure failure, Integer... nodes)
    {
        List<Integer> failing = Arrays.asList(nodes);
        for (int node = 1; node <= NODES; node++)
        {
            String name = failing.contains(node) ? failure.name() : null;
            cluster.get(node).runOnInstance(() -> {
                Queryability.failure = name;
                Queryability.reads.set(0);
            });
        }
    }

    static int reads(Cluster cluster, int node)
    {
        return cluster.get(node).callOnInstance(() -> Queryability.reads.getAndSet(0));
    }

    private static void assertNearest()
    {
        assertNearest(KEYSPACE, DELETED);
        for (int node = 1; node <= NODES; node++)
            assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT k FROM %s.t ORDER BY s BM25 OF 'word' LIMIT 1"), ConsistencyLevel.ONE), row(BEST));
    }

    private static void assertNearest(String keyspace, int first)
    {
        Object[][] expected = IntStream.range(first, first + LIMIT).mapToObj(k -> row(k)).toArray(Object[][]::new);
        for (int node = 1; node <= NODES; node++)
        {
            for (String order : new String[]{ "v ANN OF [-1, 1]", "n" })
                assertRows(cluster.coordinator(node).execute("SELECT k FROM " + keyspace + ".t ORDER BY " + order + " LIMIT " + LIMIT, ConsistencyLevel.ONE), expected);
        }
    }

    @Test
    public void testOtherReplicasAnswer()
    {
        failOn();
        assertNearest();
        for (int node = 1; node <= NODES; node++)
        {
            failOn(node);
            assertNearest();
        }
        failOn(1, 3);
        assertNearest();
        failOn(2, 4);
        assertNearest();
    }

    @Test
    public void testSeveralFailuresInARange()
    {
        for (int node = 1; node <= NODES; node++)
        {
            failOn(node, node % NODES + 1);
            assertNearest("three", 0);
        }
        failOn(1, 3);
        assertNearest("three", 0);

        failOn(1, 2, 3);
        assertThatThrownBy(() -> cluster.coordinator(4).execute("SELECT k FROM three.t ORDER BY v ANN OF [-1, 1] LIMIT 20", ConsistencyLevel.ONE))
            .hasMessageContaining("3 failures")
            .hasMessageContaining("INDEX_NOT_AVAILABLE");
    }

    /**
     * Another replica would reach the same limit.
     */
    @Test
    public void testLimitOfReplica()
    {
        int refused = 0;
        for (int failing = 1; failing <= NODES; failing++)
        {
            for (int node = 1; node <= NODES; node++)
            {
                failOn(cluster, Failure.TOO_MANY_INDEXES, failing);
                int coordinator = node;
                Throwable error = catchThrowable(() -> cluster.coordinator(coordinator).execute("SELECT k FROM three.t ORDER BY v ANN OF [-1, 1] LIMIT 20", ConsistencyLevel.ONE));
                boolean isAsked = reads(cluster, failing) > 0;
                assertThat(error != null).isEqualTo(isAsked);
                if (!isAsked)
                    continue;
                assertThat(error).hasMessageContaining("READ_TOO_MANY_INDEXES");
                refused++;
            }
        }
        assertThat(refused).isPositive();
    }

    @Test
    public void testNoReplicaLeft()
    {
        failOn(2, 3);
        for (int node = 1; node <= NODES; node++)
        {
            int coordinator = node;
            assertThatThrownBy(() -> cluster.coordinator(coordinator).execute(withKeyspace("SELECT k FROM %s.t ORDER BY v ANN OF [-1, 1] LIMIT 20"), ConsistencyLevel.ONE))
                .hasMessageContaining("2 failures")
                .hasMessageContaining("INDEX_NOT_AVAILABLE");
        }
    }

    enum Failure
    {
        INDEX_NOT_AVAILABLE, TOO_MANY_INDEXES
    }

    public static class Queryability
    {
        /** The name of a {@link Failure}, or {@code null}. */
        static volatile String failure;
        static final AtomicInteger reads = new AtomicInteger();

        static void install(ClassLoader classLoader, int node)
        {
            new ByteBuddy().rebase(SecondaryIndexManager.class)
                           .method(named("checkQueryability"))
                           .intercept(MethodDelegation.to(Queryability.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void checkQueryability(Index.QueryPlan queryPlan, @SuperCall Runnable zuper)
        {
            reads.incrementAndGet();
            String name = failure;
            if ("INDEX_NOT_AVAILABLE".equals(name))
                throw new IndexNotAvailableException(queryPlan.getFirst());
            if ("TOO_MANY_INDEXES".equals(name))
                throw new QueryReferencingTooManyIndexesException("too many");
            zuper.run();
        }
    }
}
