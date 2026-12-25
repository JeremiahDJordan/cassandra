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

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

import com.google.common.util.concurrent.Uninterruptibles;

import org.assertj.core.api.AbstractThrowableAssert;
import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.AssertionUtils;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Shared;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertTrue;

/**
 * Nodes that can't create an index go on with the cluster metadata log.
 */
@RequiresClusterMetadataService
public class IndexCreationFailureTest extends TestBaseImpl
{
    private static final String CREATE_INDEX = "CREATE CUSTOM INDEX idx ON %s.t(v) USING '" + FailingIndex.class.getName() + '\'';

    @After
    public void after()
    {
        FailingNodes.reset();
    }

    @Test
    public void testFailureOnOneNode() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(config -> config.with(GOSSIP).with(NETWORK)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            insert(cluster, 1);

            FailingNodes.nodes = Set.of(2);
            cluster.schemaChange(withKeyspace(CREATE_INDEX));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t2 (k int PRIMARY KEY)"));
            assertSameEpoch(cluster);
            insert(cluster, 2);

            // the first node answers from its index, and the second one has no index to use
            waitForStatus(cluster.get(1), 1, KEYSPACE, "idx", Index.Status.BUILD_SUCCEEDED);
            waitForStatus(cluster.get(1), 2, KEYSPACE, "idx", Index.Status.BUILD_FAILED);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.t WHERE v = 0"), ConsistencyLevel.ONE), row(1), row(2));
            assertThatThrownBy(() -> cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.t WHERE v = 0"), ConsistencyLevel.ALL))
            .hasMessageContaining("INDEX_NOT_AVAILABLE");
            assertThatThrownBy(() -> cluster.coordinator(2).execute(withKeyspace("SELECT k FROM %s.t WHERE v = 0"), ConsistencyLevel.ONE))
            .hasMessageContaining("ALLOW FILTERING");

            restart(cluster, 2);
            insert(cluster, 3);
            assertSameEpoch(cluster);
            waitForStatus(cluster.get(2), 2, KEYSPACE, "idx", Index.Status.BUILD_FAILED);

            FailingNodes.nodes = Set.of();
            cluster.get(2).nodetoolResult("rebuild_index", KEYSPACE, "t", "idx").asserts().success();
            cluster.get(1).shutdown().get();
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT k FROM %s.t WHERE v = 0"), ConsistencyLevel.ONE), row(1), row(2), row(3));
        }
    }

    @Test
    public void testFailureOnAllNodes() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(config -> config.with(GOSSIP).with(NETWORK)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));

            FailingNodes.nodes = Set.of(1, 2);
            cluster.schemaChange(withKeyspace(CREATE_INDEX));
            insert(cluster, 1);
            restart(cluster, 1);
            cluster.schemaChange(withKeyspace("DROP INDEX %s.idx"));
            assertSameEpoch(cluster);

            FailingNodes.nodes = Set.of();
            cluster.schemaChange(withKeyspace(CREATE_INDEX));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.t WHERE v = 0"), ConsistencyLevel.ALL), row(1));
        }
    }

    /** The index is dropped while a node with its files can't create it, and another one of the same name is created. */
    @Test
    public void testDropWhileUnavailable() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(config -> config.with(GOSSIP).with(NETWORK)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int, w int)"));
            cluster.schemaChange(withKeyspace(CREATE_INDEX));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v, w) VALUES (1, 0, 1)"), ConsistencyLevel.ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v, w) VALUES (2, 1, 0)"), ConsistencyLevel.ALL);
            cluster.forEach(node -> node.flush(KEYSPACE));

            FailingNodes.nodes = Set.of(2);
            restart(cluster, 2);
            waitForStatus(cluster.get(2), 2, KEYSPACE, "idx", Index.Status.BUILD_FAILED);
            cluster.schemaChange(withKeyspace("DROP INDEX %s.idx"));

            FailingNodes.reset();
            cluster.schemaChange(withKeyspace(CREATE_INDEX.replace("(v)", "(w)")));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT k FROM %s.t WHERE w = 0")), row(2));
        }
    }

    @Test
    public void testReplicaWithoutIndexRefusesReads() throws Exception
    {
        testReplicaWithoutIndexRefusesReads(false);
    }

    @Test
    public void testReplicaWithoutIndexRefusesTransactionalReads() throws Exception
    {
        testReplicaWithoutIndexRefusesReads(true);
    }

    private static void testReplicaWithoutIndexRefusesReads(boolean transactional) throws Exception
    {
        try (Cluster cluster = Cluster.build(2).withConfig(config -> config.with(GOSSIP).with(NETWORK)).start())
        {
            cluster.schemaChange("CREATE KEYSPACE rf1 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE rf1.t (k int PRIMARY KEY, z text, b int, c int) WITH transactional_mode = '" + (transactional ? "full" : "off") + '\'');
            FailingNodes.nodes = Set.of(2);
            FailingNodes.healthyIndex = "b_idx";
            cluster.schemaChange("CREATE CUSTOM INDEX z_idx ON rf1.t(z) USING '" + FailingIndexWithAnyStatus.class.getName() + "' WITH OPTIONS = {'case_sensitive': 'false'}");
            cluster.schemaChange("CREATE CUSTOM INDEX b_idx ON rf1.t(b) USING '" + FailingIndexWithAnyStatus.class.getName() + '\'');
            cluster.schemaChange("CREATE CUSTOM INDEX c_idx ON rf1.t(c) USING '" + FailingCustomIndex.class.getName() + '\'');
            waitForStatus(cluster.get(1), 1, "rf1", "z_idx", Index.Status.BUILD_SUCCEEDED);
            waitForStatus(cluster.get(1), 1, "rf1", "b_idx", Index.Status.BUILD_SUCCEEDED);
            waitForStatus(cluster.get(2), 2, "rf1", "b_idx", Index.Status.BUILD_SUCCEEDED);
            for (int k = 0; k < 10; k++)
                cluster.coordinator(1).execute("INSERT INTO rf1.t (k, z, b, c) VALUES (?, 'ABC', 1, 1)", ConsistencyLevel.ALL, k);

            int key = (int) cluster.get(2).executeInternal("SELECT k FROM rf1.t LIMIT 1")[0][0];
            assertRefused(cluster, transactional, "z_idx", "SELECT k FROM rf1.t WHERE z = 'abc'");
            assertRefused(cluster, transactional, "z_idx", "SELECT k FROM rf1.t WHERE b = 1 AND z = 'abc'");
            assertRefused(cluster, transactional, "c_idx", "SELECT k FROM rf1.t WHERE expr(c_idx, 'nothing')");
            assertRefused(cluster, transactional, "z_idx", "SELECT k FROM rf1.t WHERE k = " + key + " AND z = 'abc'");

            // reads that don't need the unavailable indexes
            assertNumRows(cluster, "SELECT k FROM rf1.t WHERE b = 1", 10);
            assertNumRows(cluster, "SELECT k FROM rf1.t WHERE b = 1 AND c = 1 ALLOW FILTERING", 10);

            // the replica also refuses while it tries to create the index
            CountDownLatch creating = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            FailingNodes.onCreate = () -> {
                creating.countDown();
                Uninterruptibles.awaitUninterruptibly(resume, 60, SECONDS);
            };
            CompletableFuture<NodeToolResult> rebuild = CompletableFuture.supplyAsync(() -> cluster.get(2).nodetoolResult("rebuild_index", "rf1", "t", "c_idx"));
            try
            {
                assertTrue(creating.await(60, SECONDS));
                assertRefused(cluster, transactional, "c_idx", "SELECT k FROM rf1.t WHERE expr(c_idx, 'nothing')");
            }
            finally
            {
                resume.countDown();
            }
            rebuild.get(60, SECONDS).asserts().failure();
            assertRefused(cluster, transactional, "c_idx", "SELECT k FROM rf1.t WHERE expr(c_idx, 'nothing')");

            FailingNodes.reset();
            FailingNodes.diskErrorIndex = "z_idx";
            cluster.get(2).nodetoolResult("rebuild_index", "rf1", "t", "z_idx").asserts().failure();
            assertRefused(cluster, transactional, "z_idx", "SELECT k FROM rf1.t WHERE z = 'abc'");

            FailingNodes.reset();
            cluster.get(2).nodetoolResult("rebuild_index", "rf1", "t", "z_idx", "c_idx").asserts().success();
            assertNumRows(cluster, "SELECT k FROM rf1.t WHERE b = 1 AND z = 'abc'", 10);
            assertNumRows(cluster, "SELECT k FROM rf1.t WHERE k = " + key + " AND z = 'abc'", 1);
            assertNumRows(cluster, "SELECT k FROM rf1.t WHERE expr(c_idx, 'nothing')", 0);
        }
    }

    /**
     * The row filter needs the analyzer of an index that the read doesn't use.
     */
    @Test
    public void testRowFilterNeedsAnalyzer() throws Exception
    {
        try (Cluster cluster = Cluster.build(2).withConfig(config -> config.with(GOSSIP).with(NETWORK)).start())
        {
            cluster.schemaChange("CREATE KEYSPACE rf1 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE rf1.t (k int PRIMARY KEY, b int, z text, w text, tags set<text>)");
            cluster.schemaChange("CREATE INDEX b_idx ON rf1.t(b) USING 'legacy_local_table'");
            FailingNodes.nodes = Set.of(2);
            for (String column : new String[]{ "z", "tags" })
                cluster.schemaChange("CREATE CUSTOM INDEX " + column + "_idx ON rf1.t(" + column + ") USING '" + FailingIndexWithAnyStatus.class.getName() + "' WITH OPTIONS = {'case_sensitive': 'false'}");
            // node 2 only has one of the two indexes on w
            cluster.schemaChange("CREATE CUSTOM INDEX w_idx ON rf1.t(w) USING '" + FailingIndexWithAnyStatus.class.getName() + '\'');
            cluster.schemaChange("CREATE CUSTOM INDEX w_analyzed_idx ON rf1.t(w) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
            for (String index : new String[]{ "z_idx", "tags_idx", "w_idx", "w_analyzed_idx" })
                waitForStatus(cluster.get(1), 1, "rf1", index, Index.Status.BUILD_SUCCEEDED);
            waitForStatus(cluster.get(1), 2, "rf1", "b_idx", Index.Status.BUILD_SUCCEEDED);
            for (int k = 0; k < 10; k++)
                cluster.coordinator(1).execute("INSERT INTO rf1.t (k, b, z, w, tags) VALUES (?, 1, 'ABC', 'ABC', {'ABC'})", ConsistencyLevel.ALL, k);

            int key = (int) cluster.get(2).executeInternal("SELECT k FROM rf1.t LIMIT 1")[0][0];
            int otherKey = (int) cluster.get(1).executeInternal("SELECT k FROM rf1.t LIMIT 1")[0][0];
            assertRefused(cluster, false, "tags_idx", "SELECT k FROM rf1.t WHERE b = 1 AND tags CONTAINS 'abc' ALLOW FILTERING");
            assertRefused(cluster, false, "z_idx", "SELECT k FROM rf1.t WHERE k = " + key + " AND z != 'abc' ALLOW FILTERING");
            assertNumRows(cluster, "SELECT k FROM rf1.t WHERE k = " + otherKey + " AND z != 'abc' ALLOW FILTERING", 0);
            assertNumRows(cluster, "SELECT k FROM rf1.t WHERE z >= 'A' ALLOW FILTERING", 10);

            assertRefused(cluster, false, "w_idx", "SELECT k FROM rf1.t WHERE k = " + key + " AND w != 'abc' ALLOW FILTERING");
            assertNumRows(cluster, "SELECT k FROM rf1.t WHERE k = " + otherKey + " AND w != 'abc' ALLOW FILTERING", 1);

            // the node without the indexes coordinates reads of the other one
            for (String filter : new String[]{ "z = 'abc'", "z != 'abc'", "z IN ('abc', 'x')", "z NOT IN ('abc', 'x')", "tags CONTAINS 'abc'", "w = 'abc'" })
            {
                String query = "SELECT k FROM rf1.t WHERE k = ? AND " + filter + " ALLOW FILTERING";
                assertThatThrownBy(() -> cluster.coordinator(2).execute(query, ConsistencyLevel.ONE, otherKey)).as(query).hasMessageContaining("isn't available on this node");
            }
            String query = "SELECT k FROM rf1.t WHERE k = ? AND z IN ? ALLOW FILTERING";
            assertThatThrownBy(() -> cluster.coordinator(2).execute(query, ConsistencyLevel.ONE, otherKey, List.of("abc", "x"))).hasMessageContaining("isn't available on this node");
            assertRows(cluster.coordinator(1).execute(query, ConsistencyLevel.ONE, otherKey, List.of("abc", "x")), row(otherKey));
            assertThat(cluster.coordinator(2).execute("SELECT k FROM rf1.t WHERE z >= 'A' ALLOW FILTERING", ConsistencyLevel.ONE)).hasNumberOfRows(10);
        }
    }

    private static void assertNumRows(Cluster cluster, String query, int rows)
    {
        assertThat(cluster.coordinator(1).execute(query, ConsistencyLevel.ONE)).hasNumberOfRows(rows);
    }

    private static void assertRefused(Cluster cluster, boolean transactional, String index, String query)
    {
        long mark = cluster.get(2).logs().mark();
        AbstractThrowableAssert<?, ?> failure = assertThatThrownBy(() -> cluster.coordinator(1).execute(query, ConsistencyLevel.ONE)).as(query);
        if (!transactional)
        {
            failure.hasMessageContaining("INDEX_NOT_AVAILABLE");
            return;
        }

        // Accord doesn't tell the coordinator why the replica didn't answer
        failure.is(AssertionUtils.isThrowableInstanceof(ReadTimeoutException.class));
        assertThat(cluster.get(2).logs().grep(mark, "The secondary index '" + index + "' is not yet available").getResult()).as(query).isNotEmpty();
    }

    private static void insert(Cluster cluster, int k)
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, 0)"), ConsistencyLevel.ALL, k);
    }

    private static void restart(Cluster cluster, int node) throws Exception
    {
        cluster.get(node).shutdown().get();
        cluster.get(node).startup();
    }

    private static void assertSameEpoch(Cluster cluster)
    {
        long epoch = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
        await().atMost(30, SECONDS).until(() -> cluster.get(2).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch()) >= epoch);
    }

    /** Waits until the node knows the status of the index on the replica. */
    private static void waitForStatus(IInvokableInstance node, int replica, String keyspace, String index, Index.Status status)
    {
        String address = "127.0.0." + replica + ":7012";
        int ordinal = status.ordinal();
        await().atMost(60, SECONDS).until(() -> node.callOnInstance(() ->
            IndexStatusManager.instance.getIndexStatus(InetAddressAndPort.getByNameUnchecked(address), keyspace, index).ordinal()) == ordinal);
    }

    @Shared
    public static class FailingNodes
    {
        public static volatile Set<Integer> nodes = Set.of();
        public static volatile String healthyIndex = "";
        public static volatile String diskErrorIndex = "";
        public static volatile Runnable onCreate = () -> {};

        public static void reset()
        {
            nodes = Set.of();
            healthyIndex = "";
            diskErrorIndex = "";
            onCreate = () -> {};
        }
    }

    private static void maybeFail(IndexMetadata metadata)
    {
        byte[] address = FBUtilities.getBroadcastAddressAndPort().getAddress().getAddress();
        if (!FailingNodes.nodes.contains((int) address[address.length - 1]) || metadata.name.equals(FailingNodes.healthyIndex))
            return;

        FailingNodes.onCreate.run();
        throw new IllegalStateException("This node can't create the index");
    }

    /**
     * A storage-attached index that {@link FailingNodes} can't create.
     */
    public static class FailingIndex extends StorageAttachedIndex
    {
        public FailingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            maybeFail(metadata);
        }

        @Override
        public void register(IndexRegistry registry)
        {
            super.register(registry);
            if (getIndexMetadata().name.equals(FailingNodes.diskErrorIndex))
                throw new FSWriteError(new IOException("no space today"), "somewhere");
        }
    }

    /**
     * A {@link FailingIndex} that coordinators read whatever its status is, as if they didn't know it yet.
     */
    public static class FailingIndexWithAnyStatus extends FailingIndex
    {
        public FailingIndexWithAnyStatus(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean isQueryable(Status status)
        {
            return true;
        }
    }

    /**
     * An index that finds no rows, and that {@link FailingNodes} can't create.
     */
    public static class FailingCustomIndex extends StubIndex
    {
        public FailingCustomIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            maybeFail(metadata);
        }

        @Override
        public boolean supportsExpression(ColumnMetadata column, Operator operator)
        {
            // the column of an expr() expression is named after the index
            return column.name.toString().equals(getIndexMetadata().name);
        }

        @Override
        public Searcher searcherFor(ReadCommand command)
        {
            return new Searcher(command)
            {
                @Override
                public UnfilteredPartitionIterator search(ReadExecutionController controller)
                {
                    return EmptyIterators.unfilteredPartition(command.metadata());
                }
            };
        }
    }
}
