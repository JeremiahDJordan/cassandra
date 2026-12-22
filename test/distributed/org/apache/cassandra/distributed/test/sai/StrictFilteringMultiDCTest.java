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

import java.io.IOException;

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class StrictFilteringMultiDCTest extends TestBaseImpl
{
    @Test
    public void testShortReadWithOneLocalReplica() throws IOException
    {
        try (Cluster cluster = Cluster.build(2).withDCs(2).withConfig(config -> config.set("sai_non_strict_filtering_enabled", true).with(GOSSIP).with(NETWORK)).start())
        {
            cluster.schemaChange("CREATE KEYSPACE one_local_replica WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1, 'datacenter2': 1}");
            cluster.schemaChange("CREATE TABLE one_local_replica.t (k int PRIMARY KEY, a int, b int)");
            cluster.schemaChange("CREATE INDEX ON one_local_replica.t(a) USING 'sai'");
            cluster.schemaChange("CREATE INDEX ON one_local_replica.t(b) USING 'sai'");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, "one_local_replica");

            // the matching row is the last one in token order, after rows that only match a = 1
            int last = 0;
            for (int k = 1; k < 10; k++)
                if (Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k)).compareTo(Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(last))) > 0)
                    last = k;
            for (int k = 0; k < 10; k++)
                cluster.coordinator(1).execute("INSERT INTO one_local_replica.t(k, a, b) VALUES (?, 1, ?)", ConsistencyLevel.ALL, k, k == last ? 2 : 3);

            String select = "SELECT k FROM one_local_replica.t WHERE a = 1 AND b = 2 LIMIT 1";
            assertRows(cluster.coordinator(1).execute(select, ConsistencyLevel.LOCAL_QUORUM), row(last));
        }
    }
}
