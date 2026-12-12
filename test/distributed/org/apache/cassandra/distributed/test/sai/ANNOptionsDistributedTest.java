/*
 * Copyright DataStax, Inc.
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

import org.assertj.core.api.Assertions;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

/**
 * Distributed tests for ANN options.
 */
public class ANNOptionsDistributedTest extends TestBaseImpl
{
    private static final int NUM_REPLICAS = 2;
    private static final int RF = 2;

    /**
     * ANN options are accepted with every node on the current version (although SAI rejects them for now).
     * {@code QueryOptionsPeerGateTest} checks their refusal for nodes on earlier versions.
     */
    @Test
    public void testANNOptionsWithCurrentVersion() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(NUM_REPLICAS)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .start(), RF))
        {
            // null indicates that the query should succeed
            testSelectWithAnnOptions(cluster, null);
        }
    }

    private static void testSelectWithAnnOptions(Cluster cluster, String expectedErrorMessage)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, n int, v vector<float, 2>)"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t(v) USING 'StorageAttachedIndex'"));
        // Wait for index to be queryable on all nodes since test queries from all coordinators
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

        String selectRerankk = withKeyspace("SELECT * FROM %s.t ORDER BY v ANN OF [1, 1] LIMIT 10 WITH ann_options = {'rerank_k': 10}");
        String selectUsePruning = withKeyspace("SELECT * FROM %s.t ORDER BY v ANN OF [1, 1] LIMIT 10 WITH ann_options = {'use_pruning': false}");

        for (int i = 1; i <= cluster.size(); i++)
        {
            ICoordinator coordinator = cluster.coordinator(i);
            if (expectedErrorMessage == null)
            {
                coordinator.execute(selectRerankk, ConsistencyLevel.ONE);
                coordinator.execute(selectUsePruning, ConsistencyLevel.ONE);
            }
            else
            {
                Assertions.assertThatThrownBy(() -> coordinator.execute(selectRerankk, ConsistencyLevel.ONE))
                          .hasMessageContaining(expectedErrorMessage);
                Assertions.assertThatThrownBy(() -> coordinator.execute(selectUsePruning, ConsistencyLevel.ONE))
                          .hasMessageContaining(expectedErrorMessage);
            }
        }
    }
}
