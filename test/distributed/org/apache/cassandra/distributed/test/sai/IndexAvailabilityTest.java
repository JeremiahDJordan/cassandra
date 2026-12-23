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

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;
import java.util.function.IntFunction;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.schema.IndexMetadata;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.sai.SAIUtil.waitForIndexQueryableOnFirstNode;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

public class IndexAvailabilityTest extends IndexAvailabilityTester
{
    @Test
    public void testNonQueryableNodeN2Rf2() throws Exception
    {
        shouldSkipNonQueryableNode(2, Collections.singletonList(1), Arrays.asList(1, 2));
    }

    @Test
    public void testSkipNonQueryableNodeN3Rf3() throws Exception
    {
        shouldSkipNonQueryableNode(3, Collections.singletonList(1), Arrays.asList(1, 2), Arrays.asList(1, 2, 3));
    }

    @Test
    public void testSkipNonQueryableNodeN1Rf1() throws Exception
    {
        shouldSkipNonQueryableNode(1, Collections.singletonList(1));
    }

    @Test
    public void testIndexExceptionsTwoIndexesOn3NodeCluster() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(3)
                .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                .start()))
        {
            String ks2 = "ks2";
            String cf1 = "cf1";
            String index1 = "cf1_idx1";
            String index2 = "cf1_idx2";

            // Create keyspace, table with correct column types
            cluster.schemaChange(String.format(CREATE_KEYSPACE, ks2, 2));
            cluster.schemaChange("CREATE TABLE " + ks2 + '.' + cf1 + " (pk int PRIMARY KEY, v1 int, v2 int)");
            executeOnAllCoordinators(cluster,
                                     "SELECT pk FROM " + ks2 + '.' + cf1 + " WHERE v1=0 AND v2=0 ALLOW FILTERING",
                                     ConsistencyLevel.LOCAL_QUORUM,
                                     0);
            executeOnAllCoordinators(cluster,
                                     "SELECT pk FROM " + ks2 + '.' + cf1 + " WHERE v2=0 ALLOW FILTERING",
                                     ConsistencyLevel.LOCAL_QUORUM,
                                     0);
            executeOnAllCoordinators(cluster,
                                     "SELECT pk FROM " + ks2 + '.' + cf1 + " WHERE v1=0 ALLOW FILTERING",
                                     ConsistencyLevel.LOCAL_QUORUM,
                                     0);

            cluster.schemaChange(String.format(CREATE_INDEX, index1, ks2, cf1, "v1"));
            cluster.schemaChange(String.format(CREATE_INDEX, index2, ks2, cf1, "v2"));
            waitForIndexQueryableOnFirstNode(cluster, ks2);

            // Mark only index2 as building on node3, leave index1 in BUILD_SUCCEEDED state
            markIndexBuilding(cluster.get(3), ks2, cf1, index2);
            cluster.forEach(node -> waitForIndexingStatus(node, ks2, index2, cluster.get(3), Index.Status.FULL_REBUILD_STARTED));

            assertThatThrownBy(() ->
                    executeOnAllCoordinators(cluster,
                            "SELECT pk FROM " + ks2 + '.' + cf1 + " WHERE v1=0 AND v2=0",
                            ConsistencyLevel.LOCAL_QUORUM,
                            0))
                    .hasMessageContaining("Operation failed - received 1 responses and 1 failures: INDEX_BUILD_IN_PROGRESS");

            // Mark only index2 as failing/building on node2, leave index1 in BUILD_SUCCEEDED state
            markIndexBuilding(cluster.get(2), ks2, cf1, index2);
            cluster.forEach(node -> waitForIndexingStatus(node, ks2, index2, cluster.get(2), Index.Status.FULL_REBUILD_STARTED));

            assertThatThrownBy(() ->
                    executeOnAllCoordinators(cluster,
                            "SELECT pk FROM " + ks2 + '.' + cf1 + " WHERE v1=0 AND v2=0",
                            ConsistencyLevel.LOCAL_QUORUM,
                            0))
                    .hasMessageContaining("Operation failed - received 1 responses and 1 failures: INDEX_BUILD_IN_PROGRESS");

            // Mark only index2 as failing on node1, leave index1 in BUILD_SUCCEEDED state
            markIndexNonQueryable(cluster.get(1), ks2, cf1, index2);
            cluster.forEach(node -> waitForIndexingStatus(node, ks2, index2, cluster.get(1), Index.Status.BUILD_FAILED));

            assertThatThrownBy(() ->
                    executeOnAllCoordinators(cluster,
                            "SELECT pk FROM " + ks2 + '.' + cf1 + " WHERE v1=0 AND v2=0",
                            ConsistencyLevel.LOCAL_QUORUM,
                            0))
                    .hasMessageMatching("^Operation failed - received 0 responses and 2 failures: INDEX_NOT_AVAILABLE from .+, INDEX_BUILD_IN_PROGRESS from .+$");
        }
    }

    private void shouldSkipNonQueryableNode(int nodes, List<Integer>... nonQueryableNodesList) throws Exception
    {
        try (Cluster cluster = init(Cluster.build(nodes)
                                           .withConfig(config -> config.with(GOSSIP)
                                                                       .with(NETWORK))
                                           .start()))
        {
            String table = "non_queryable_node_test_" + System.currentTimeMillis();
            cluster.schemaChange(String.format(CREATE_TABLE, KEYSPACE, table));
            cluster.schemaChange(String.format(CREATE_INDEX, "", KEYSPACE, table, "v1"));
            cluster.schemaChange(String.format(CREATE_INDEX, "", KEYSPACE, table, "v2"));
            waitForIndexQueryableOnFirstNode(cluster, KEYSPACE);

            // create 100 rows in 1 sstable
            int rows = 100;
            for (int i = 0; i < rows; i++)
                cluster.coordinator(1).execute(String.format("INSERT INTO %s.%s(pk, v1, v2) VALUES ('%d', 0, '0');", KEYSPACE, table, i), ConsistencyLevel.QUORUM);
            cluster.forEach(node -> node.flush(KEYSPACE));

            String numericQuery = String.format("SELECT pk FROM %s.%s WHERE v1=0", KEYSPACE, table);
            String stringQuery = String.format("SELECT pk FROM %s.%s WHERE v2='0'", KEYSPACE, table);
            String multiIndexQuery = String.format("SELECT pk FROM %s.%s WHERE v1=0 AND v2='0'", KEYSPACE, table);

            // get index name base on node id to have different non-queryable index on different nodes.
            Function<Integer, String> nodeIdToColumn = nodeId -> "v" + (nodeId % 2 + 1);
            IntFunction<String> nodeIdToIndex = nodeId -> IndexMetadata.generateDefaultIndexName(table, ColumnIdentifier.getInterned(nodeIdToColumn.apply(nodeId), false));

            for (List<Integer> nonQueryableNodes : nonQueryableNodesList)
            {
                int numericLiveReplicas = (int) (nodes - nonQueryableNodes.stream().map(nodeIdToColumn).filter(c -> c.equals("v1")).count());
                int stringLiveReplicas = (int) (nodes - nonQueryableNodes.stream().map(nodeIdToColumn).filter(c -> c.equals("v2")).count());
                int liveReplicas = nodes - nonQueryableNodes.size();

                // mark index non-queryable at once and wait for ack from remote peers
                for (int local : nonQueryableNodes)
                    markIndexNonQueryable(cluster.get(local), KEYSPACE, table, nodeIdToIndex.apply(local));

                for (int local : nonQueryableNodes)
                    for (int remote = 1; remote <= cluster.size(); remote++)
                        waitForIndexingStatus(cluster.get(remote), KEYSPACE, nodeIdToIndex.apply(local), cluster.get(local), Index.Status.BUILD_FAILED);

                // test different query types
                executeOnAllCoordinatorsAllConsistencies(cluster, numericQuery, numericLiveReplicas, rows);
                executeOnAllCoordinatorsAllConsistencies(cluster, stringQuery, stringLiveReplicas, rows);
                executeOnAllCoordinatorsAllConsistencies(cluster, multiIndexQuery, liveReplicas, rows);

                // rebuild local index at once and wait for remote ack
                for (int local : nonQueryableNodes)
                {
                    String index = nodeIdToIndex.apply(local);
                    cluster.get(local).runOnInstance(() -> ColumnFamilyStore.rebuildSecondaryIndex(KEYSPACE, table, index));
                }

                for (int local : nonQueryableNodes)
                    for (int remote = 1; remote <= cluster.size(); remote++)
                        waitForIndexingStatus(cluster.get(remote), KEYSPACE, nodeIdToIndex.apply(local), cluster.get(local), Index.Status.BUILD_SUCCEEDED);

                // With cl=all, query should pass
                executeOnAllCoordinators(cluster, numericQuery, ConsistencyLevel.ALL, rows);
                executeOnAllCoordinators(cluster, stringQuery, ConsistencyLevel.ALL, rows);
                executeOnAllCoordinators(cluster, multiIndexQuery, ConsistencyLevel.ALL, rows);
            }
        }
    }

    private void executeOnAllCoordinatorsAllConsistencies(Cluster cluster, String statement, int liveReplicas, int num)
    {
        int allReplicas = cluster.size();

        // test different consistency levels
        executeOnAllCoordinators(cluster, statement, ConsistencyLevel.ONE, liveReplicas >= 1 ? num : -1);
        if (allReplicas >= 2)
            executeOnAllCoordinators(cluster, statement, ConsistencyLevel.TWO, liveReplicas >= 2 ? num : -1);
        executeOnAllCoordinators(cluster, statement, ConsistencyLevel.ALL, liveReplicas >= allReplicas ? num : -1);
    }

    private void executeOnAllCoordinators(Cluster cluster, String query, ConsistencyLevel level, int expected)
    {
        // test different coordinator
        for (int nodeId = 1; nodeId <= cluster.size(); nodeId++)
        {
            if (expected >= 0)
                assertEquals(expected, cluster.coordinator(nodeId).execute(query, level).length);
            else
            {
                try
                {
                    cluster.coordinator(nodeId).execute(query, level);
                }
                catch (Throwable e)
                {
                    assertEquals("ReadFailureException", e.getClass().getSimpleName());
                }
            }
        }
    }
}
