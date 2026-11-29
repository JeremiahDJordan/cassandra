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

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.service.StorageService;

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
 * SAI optimizer options, which need DS 20, while dc1 runs this release in HCD_1 and dc2 still runs DataStax 4.0, on
 * DS 12.
 */
public class DataStax40QueryOptionsUpgradeTest extends DataStaxUpgradeTestBase
{
    private static final String UNSUPPORTED = "SAI optimizer options are not supported in clusters below DS 20.";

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
}
