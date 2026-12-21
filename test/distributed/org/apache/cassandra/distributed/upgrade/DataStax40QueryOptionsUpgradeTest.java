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
package org.apache.cassandra.distributed.upgrade;

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.config.CassandraRelevantProperties.ENABLE_NODELOCAL_QUERIES;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.NetworkTopology.dcAndRack;
import static org.apache.cassandra.distributed.shared.NetworkTopology.networkTopology;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * SAI optimizer options, which need DS 20, and GROUP BY functions, which DataStax 4.0 can't deserialize, while dc1 runs
 * this release in HCD_1 and dc2 still runs DataStax 4.0, on DS 12.
 */
public class DataStax40QueryOptionsUpgradeTest extends DataStaxUpgradeTestBase
{
    private static final String UNSUPPORTED = "SAI optimizer options are not supported in clusters below DS 20.";
    private static final String GROUP_BY_FUNCTION_UNSUPPORTED = "GROUP BY functions aren't supported while the query can contact nodes on a messaging version before 5.0";

    @Test
    public void testOptimizerOptionsWithDataStax40Datacenter() throws Throwable
    {
        try (UpgradeableCluster cluster = builder(2, dataStax40Version(), config -> {})
                                          .withNodeIdTopology(networkTopology(2, node -> dcAndRack("dc" + node, "rack1")))
                                          .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 1}");
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t(v) USING 'StorageAttachedIndex'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (0, 1)"), ALL);
            cluster.get(1).flush(KEYSPACE);
            restart(cluster, 1, CURRENT_VERSION, "HCD_1");

            // a read of both nodes connects node 1 to node 2 again
            cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.t WHERE k = 0"), ALL);

            // the query of dc1 only is accepted, the one that can reach dc2 isn't
            String select = withKeyspace("SELECT k FROM %s.t WHERE v = 1 WITH optimizer_options = {'intersection_clause_limit': '3'}");
            await().atMost(60, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertRows(cluster.coordinator(1).execute(select, LOCAL_ONE), row(0)));
            assertThatThrownBy(() -> cluster.coordinator(1).execute(select, ONE)).hasMessageContaining(UNSUPPORTED);

            ((IInvokableInstance) cluster.get(1)).runOnInstance(() -> StorageService.instance.setNewFeaturePeerVersionCheck("none"));
            // no longer refused: the read returns the row, or times out where it reaches the DataStax 4.0 node, as the
            // message it can't serialize is dropped
            Object[][][] rows = new Object[1][][];
            Throwable failure = catchThrowable(() -> rows[0] = cluster.coordinator(1).execute(select, ONE));
            if (failure == null)
                assertRows(rows[0], row(0));
            else
                assertThat(failure).hasStackTraceContaining(ReadTimeoutException.class.getName());
        }
    }

    /**
     * Node 1 runs this release and node 2, in the same datacenter, DataStax 4.0: a NODE_LOCAL query only reads node 1.
     */
    @Test
    public void testOptimizerOptionsAtNodeLocal() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(ENABLE_NODELOCAL_QUERIES, true);
             UpgradeableCluster cluster = builder(2, dataStax40Version(), config -> {}).start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t(v) USING 'StorageAttachedIndex'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (0, 1)"), ALL);
            cluster.get(1).flush(KEYSPACE);
            restart(cluster, 1, CURRENT_VERSION, "HCD_1");

            // a read at ALL connects node 1 to node 2 again
            cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.t WHERE k = 0"), ALL);

            String select = withKeyspace("SELECT k FROM %s.t WHERE v = 1 WITH optimizer_options = {'intersection_clause_limit': '3'}");
            await().atMost(60, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThatThrownBy(() -> cluster.coordinator(1).execute(select, ONE)).hasMessageContaining(UNSUPPORTED));
            // a NODE_LOCAL read runs on this node only, as a client's does
            assertThat(((IInvokableInstance) cluster.get(1)).callOnInstance(() -> QueryProcessor.process(select, org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL).size())).isEqualTo(1);
        }
    }

    @Test
    public void testGroupByFunctionWithDataStax40Datacenter() throws Throwable
    {
        try (UpgradeableCluster cluster = builder(2, dataStax40Version(), config -> {})
                                          .withNodeIdTopology(networkTopology(2, node -> dcAndRack("dc" + node, "rack1")))
                                          .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 1}");
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c timestamp, v int, PRIMARY KEY (k, c))"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (0, '2026-01-01 00:10:00+0000', 1)"), ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (0, '2026-01-01 00:20:00+0000', 2)"), ALL);
            restart(cluster, 1, CURRENT_VERSION, "HCD_1");

            // refused before node 1 has read from node 2
            String select = withKeyspace("SELECT k, sum(v) FROM %s.t WHERE k = 0 GROUP BY k, floor(c, 1h)");
            assertThatThrownBy(() -> cluster.coordinator(1).execute(select, ALL)).hasMessageContaining(GROUP_BY_FUNCTION_UNSUPPORTED);

            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, sum(v) FROM %s.t WHERE k = 0 GROUP BY k"), ALL), row(0, 3));

            // the query of dc1 only is accepted, the one that can reach dc2 isn't
            assertRows(cluster.coordinator(1).execute(select, LOCAL_ONE), row(0, 3));
            assertThatThrownBy(() -> cluster.coordinator(1).execute(select, ONE)).hasMessageContaining(GROUP_BY_FUNCTION_UNSUPPORTED);
        }
    }
}
