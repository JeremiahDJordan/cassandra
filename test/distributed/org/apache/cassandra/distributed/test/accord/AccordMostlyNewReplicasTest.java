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

import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.service.StorageService;

import static com.google.common.collect.Iterables.getOnlyElement;
import static org.apache.cassandra.Util.spinAssertEquals;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.ACCORD_FETCH_DATA_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_PRE_ACCEPT_REQ;
import static org.junit.Assert.assertTrue;

/**
 * Most replicas of a range have only just gained it
 */
@RequiresClusterMetadataService
public class AccordMostlyNewReplicasTest extends AccordBootstrapTestBase
{
    private static final int KEYS = 20;

    @Test
    public void testRaiseReplicationFromOneToThree() throws Throwable
    {
        try (Cluster cluster = startCluster(3, 1))
        {
            write(cluster, 1, 1);
            alterReplication(cluster, 3);
            awaitMaxEpochReadyToRead(cluster);
            for (int i = 1; i <= 3; i++)
                for (int k = 0; k < KEYS; k++)
                    assertLocal(cluster, i, k, 1);
        }
    }

    @Test
    public void testOnlyEarlierReplicaIsUnreachable() throws Throwable
    {
        try (Cluster cluster = startCluster(3, 1))
        {
            write(cluster, 1, 1);
            Set<Integer> bootstrapping = ConcurrentHashMap.newKeySet();
            cluster.filters().verbs(ACCORD_FETCH_DATA_REQ.id).messagesMatching((from, to, message) -> {
                bootstrapping.add(from);
                return true;
            }).drop();
            alterReplication(cluster, 3);
            // the new replicas get these at once, and the others only with their bootstraps
            for (int k = 0; k < KEYS; k += 2)
                write(cluster, 1, k, 2);

            // they ask for the data once the sync points of their bootstraps are agreed
            spinAssertEquals(true, 60, () -> bootstrapping.contains(2) && bootstrapping.contains(3));
            cluster.filters().allVerbs().from(1).drop();
            cluster.filters().allVerbs().to(1).drop();
            int failed = 0;
            for (int k = 0; k < KEYS; k++)
            {
                try
                {
                    assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT v FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, k), row(2 - k % 2));
                }
                catch (RuntimeException e)
                {
                    failed++;
                }
            }
            // those that node 1 had before, as the others can't read them yet
            assertTrue(failed > 0);

            cluster.filters().reset();
            for (int i = 1; i <= 3; i++)
                for (int k = 0; k < KEYS; k++)
                    assertLocal(cluster, i, k, 2 - k % 2);
        }
    }

    @Test
    public void testTwoMovesInARow() throws Throwable
    {
        try (Cluster cluster = startCluster(5, 3))
        {
            write(cluster, 1, 1);
            long[] tokens = new long[2];
            for (int i = 0; i < 2; i++)
                tokens[i] = cluster.get(i + 1).callOnInstance(() -> Long.valueOf(getOnlyElement(StorageService.instance.getTokens())));

            // the range up to the token of node 1 goes from nodes 1, 2 and 3 to 2, 3 and 4, and most of it then to 3, 4 and 5.
            // Nodes 4 and 5 only agree the sync points of their bootstraps after that
            cluster.filters().verbs(ACCORD_PRE_ACCEPT_REQ.id).from(4, 5).drop();
            long third = (tokens[1] - tokens[0]) / 3;
            move(cluster, 1, tokens[0] - 2 * third);
            move(cluster, 2, tokens[0] - third);
            cluster.filters().reset();

            awaitMaxEpochReadyToRead(cluster);
            for (int k = 0; k < KEYS; k++)
                assertRows(cluster.coordinator(4).execute(withKeyspace("SELECT v FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, k), row(1));
        }
    }

    private static Cluster startCluster(int nodes, int rf) throws Throwable
    {
        Cluster cluster = init(Cluster.build().withNodes(nodes)
                                      .withoutVNodes()
                                      .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(nodes))
                                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(nodes, "dc0", "rack0"))
                                      .withConfig(config -> config
                                                            .set("accord.shard_durability_target_splits", "1")
                                                            .set("accord.shard_durability_cycle", "20s")
                                                            .set("read_request_timeout", "5s")
                                                            .with(NETWORK, GOSSIP))
                                      .start(), rf);
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
        awaitMaxEpochReadyToRead(cluster);
        return cluster;
    }

    private static void alterReplication(Cluster cluster, int rf)
    {
        cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + rf + '}'));
    }

    private static void move(Cluster cluster, int node, long token)
    {
        cluster.get(node).runOnInstance(() -> StorageService.instance.move(Long.toString(token)));
    }

    private static void write(Cluster cluster, int coordinator, int v)
    {
        for (int k = 0; k < KEYS; k++)
            write(cluster, coordinator, k, v);
    }

    private static void write(Cluster cluster, int coordinator, int k, int v)
    {
        cluster.coordinator(coordinator).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, v);
    }

    private static void assertLocal(Cluster cluster, int node, int k, int v)
    {
        String query = withKeyspace("SELECT v FROM %s.tbl WHERE k = ?");
        spinAssertEquals(Arrays.deepToString(new Object[][] { row(v) }), 60, () -> Arrays.deepToString(cluster.get(node).executeInternal(query, k)));
    }
}
