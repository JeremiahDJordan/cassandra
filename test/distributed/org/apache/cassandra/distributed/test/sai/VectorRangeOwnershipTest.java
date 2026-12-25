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

import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.tcm.transformations.PrepareJoin;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitRingJoin;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeCommit;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseCommits;
import static org.junit.Assert.assertEquals;

/**
 * ANN queries of the whole ring while nodes have data of ranges that they don't replicate anymore.
 */
@RequiresClusterMetadataService
public class VectorRangeOwnershipTest extends TestBaseImpl
{
    private static final int ROWS = 60;

    @Test
    public void testDecreasedReplicationFactor() throws Throwable
    {
        try (Cluster cluster = cluster(3))
        {
            createAndPopulate(cluster, 2);
            assertAnnQueries(cluster, 0);

            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            deleteNearestAndAssert(cluster);
        }
    }

    @Test
    public void testAddedNode() throws Throwable
    {
        try (Cluster cluster = cluster(2))
        {
            createAndPopulate(cluster, 1);
            bootstrapAndJoinNode(cluster);
            awaitRingJoin(cluster.get(1), cluster.get(3));
            awaitRingJoin(cluster.get(2), cluster.get(3));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            deleteNearestAndAssert(cluster);
        }
    }

    @Test
    public void testJoiningNode() throws Throwable
    {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (Cluster cluster = cluster(2))
        {
            createAndPopulate(cluster, 1);
            IInvokableInstance joining = cluster.bootstrap(cluster.newInstanceConfig()
                                                                  .set("auto_bootstrap", true)
                                                                  .set(Constants.KEY_DTEST_FULL_STARTUP, true));
            // the joining node is read by then, but its tokens aren't in the token map yet
            Callable<?> pending = pauseBeforeCommit(cluster.get(1), e -> e instanceof PrepareJoin.FinishJoin);
            Future<?> startup = executor.submit(() -> joining.startup());
            pending.call();
            try
            {
                assertAnnQueries(cluster, 0);
            }
            finally
            {
                unpauseCommits(cluster.get(1));
            }
            startup.get();
        }
        finally
        {
            executor.shutdown();
        }
    }

    private static Cluster cluster(int nodes) throws Throwable
    {
        return Cluster.build(nodes)
                      .withDataDirCount(1)
                      .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                      .withConfig(config -> config.with(GOSSIP, NETWORK))
                      .start();
    }

    private static void createAndPopulate(Cluster cluster, int rf)
    {
        cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + rf + "}"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, a int, v vector<float, 2>)"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(a) USING 'sai'"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(v) USING 'sai' WITH OPTIONS = {'similarity_function' : 'euclidean'}"));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
        for (int k = 0; k < ROWS; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, a, v) VALUES (" + k + ", " + k % 10 + ", [" + k + ", 1])"), ConsistencyLevel.ALL);
    }

    private static void deleteNearestAndAssert(Cluster cluster)
    {
        for (int k = 0; k < ROWS / 2; k++)
            cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t WHERE k = " + k), ConsistencyLevel.ALL);

        assertAnnQueries(cluster, ROWS / 2);
        cluster.forEach(node -> node.flush(KEYSPACE));
        assertAnnQueries(cluster, ROWS / 2);
    }

    /**
     * @param first the first key that isn't deleted, which is also the one nearest to the query vector
     */
    private static void assertAnnQueries(Cluster cluster, int first)
    {
        Set<Integer> all = new TreeSet<>();
        for (int k = first; k < ROWS; k++)
            all.add(k);

        for (int node = 1; node <= 2; node++)
        {
            assertEquals(all, keys(cluster, node, "ORDER BY v ANN OF [0, 1] LIMIT 100"));
            assertEquals(Set.of(first, first + 1, first + 2), keys(cluster, node, "ORDER BY v ANN OF [0, 1] LIMIT 3"));
            for (int a = 0; a < 3; a++)
            {
                String restriction = "WHERE a = " + a;
                Set<Integer> matching = keys(cluster, node, restriction);
                assertEquals(matching, keys(cluster, node, restriction + " ORDER BY v ANN OF [0, 1] LIMIT 100"));
                // the planner drops the sort, as all rows have the same value
                assertEquals(matching, keys(cluster, node, restriction + " ORDER BY a LIMIT 100"));
            }
            for (int k : all)
            {
                String restriction = "WHERE token(k) >= token(" + k + ')';
                assertEquals(keys(cluster, node, restriction), keys(cluster, node, restriction + " ORDER BY v ANN OF [0, 1] LIMIT 100"));
            }
        }
    }

    private static Set<Integer> keys(Cluster cluster, int node, String clauses)
    {
        Set<Integer> keys = new TreeSet<>();
        for (Object[] row : cluster.coordinator(node).execute(withKeyspace("SELECT k FROM %s.t " + clauses), ConsistencyLevel.ONE))
            keys.add((Integer) row[0]);
        return keys;
    }
}
