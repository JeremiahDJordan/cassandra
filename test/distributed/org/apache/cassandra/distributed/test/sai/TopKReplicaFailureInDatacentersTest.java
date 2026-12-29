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

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.distributed.test.sai.TopKReplicaFailureTest.Failure;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.NetworkTopology.dcAndRack;
import static org.apache.cassandra.distributed.shared.NetworkTopology.networkTopology;
import static org.apache.cassandra.distributed.test.sai.TopKReplicaFailureTest.NODES;
import static org.apache.cassandra.distributed.test.sai.TopKReplicaFailureTest.createTable;
import static org.apache.cassandra.distributed.test.sai.TopKReplicaFailureTest.failOn;
import static org.apache.cassandra.distributed.test.sai.TopKReplicaFailureTest.ignoreFailures;
import static org.apache.cassandra.distributed.test.sai.TopKReplicaFailureTest.reads;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Only {@code LOCAL_ONE} keeps a query ordered by an index in its datacenter when replicas fail.
 */
public class TopKReplicaFailureInDatacentersTest extends TestBaseImpl
{
    @Test
    public void testReplicasOfOtherDatacenter() throws Exception
    {
        try (Cluster datacenters = Cluster.build(NODES)
                                          .withNodeIdTopology(networkTopology(NODES, node -> dcAndRack(node <= 2 ? "dc1" : "dc2", "rack1")))
                                          .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                          .withInstanceInitializer(TopKReplicaFailureTest.Queryability::install)
                                          .start())
        {
            ignoreFailures(datacenters);
            datacenters.schemaChange("CREATE KEYSPACE two WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 2}");
            createTable(datacenters, "two");
            SAIUtil.waitForIndexQueryableOnAllNodes(datacenters, "two");
            for (int k = 0; k < 10; k++)
                datacenters.coordinator(1).execute("INSERT INTO two.t (k, n, v) VALUES (?, ?, [" + k + ", 1])", ConsistencyLevel.ALL, k, k);

            String query = "SELECT k FROM two.t ORDER BY v ANN OF [-1, 1] LIMIT 2";
            for (int failing = 1; failing <= 2; failing++)
            {
                failOn(datacenters, Failure.INDEX_NOT_AVAILABLE, failing);
                assertRows(datacenters.coordinator(1).execute(query, ConsistencyLevel.LOCAL_ONE), row(0), row(1));
                assertThat(reads(datacenters, 3) + reads(datacenters, 4)).isZero();
            }

            failOn(datacenters, Failure.INDEX_NOT_AVAILABLE, 1, 2);
            assertThatThrownBy(() -> datacenters.coordinator(1).execute(query, ConsistencyLevel.LOCAL_ONE)).hasMessageContaining("INDEX_NOT_AVAILABLE");
            assertThat(reads(datacenters, 3) + reads(datacenters, 4)).isZero();
            assertRows(datacenters.coordinator(1).execute(query, ConsistencyLevel.ONE), row(0), row(1));
        }
    }
}
