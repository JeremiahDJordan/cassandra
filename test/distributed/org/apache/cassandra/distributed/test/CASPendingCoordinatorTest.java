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

package org.apache.cassandra.distributed.test;

import java.io.IOException;

import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaLayout;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.PAXOS_USE_SELF_EXECUTION;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SKIP_CMS_RECONFIGURATION_AFTER_TOPOLOGY_CHANGE;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_USE_ATOMIC_LONG_PROCESSOR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class CASPendingCoordinatorTest extends CASTestBase
{
    /**
     * A pending replica coordinating a CAS on a key moving to it counts its own promise:
     *  - Range moves from {1, 2, 3} to {2, 3, 4}; {4} has started joining, so it's a pending replica, and coordinates
     *  - {4} prepares on !{1} => {2, 3} and itself, a quorum of the natural replicas plus the pending one
     */
    @Test
    public void testPendingCoordinatorCountsItsOwnPromise() throws IOException
    {
        try (WithProperties properties = new WithProperties().set(PAXOS_USE_SELF_EXECUTION, true)
                                                             .set(TCM_SKIP_CMS_RECONFIGURATION_AFTER_TOPOLOGY_CHANGE, true)
                                                             .set(TCM_USE_ATOMIC_LONG_PROCESSOR, true);
             Cluster cluster = init(Cluster.build(4)
                                           .withConfig(config -> config.set("paxos_variant", "v2")
                                                                       .set("write_request_timeout", "1000ms")
                                                                       .set("cas_contention_timeout", "1000ms")
                                                                       .set("request_timeout", "1000ms")
                                                                       .set("accord.enabled", false))
                                           .withoutVNodes()
                                           .start(), 3))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
            removeFromRing(cluster.get(4));
            startJoin(cluster, 4);
            for (int i = 1 ; i <= 3 ; ++i)
                cluster.get(i).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(cluster.get(4));

            int pk = pk(cluster, 1, 2);
            cluster.get(4).runOnInstance(() -> {
                Keyspace keyspace = Keyspace.open(KEYSPACE);
                Token token = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(pk));
                InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
                Assert.assertFalse(EndpointsForToken.natural(keyspace, token).get().contains(self));
                Assert.assertTrue(ReplicaLayout.forTokenWriteLiveAndDown(keyspace, token).all().contains(self));
            });
            drop(cluster, 4, to(1), to(), to());
            assertRows(cluster.coordinator(4).execute("INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v) VALUES (?, 1, 1) IF NOT EXISTS", ONE, pk),
                       row(true));
        }
    }

    private static void startJoin(Cluster cluster, int node)
    {
        IInstanceConfig config = cluster.get(node).config();
        InetAddressAndPort address = InetAddressAndPort.getByAddress(config.broadcastAddress());
        String dc = config.localDatacenter();
        String rack = config.localRack();
        Token token = Murmur3Partitioner.instance.getTokenFactory().fromString(config.getString("initial_token"));
        cluster.get(node).runOnInstance(() -> {
            ClusterMetadataTestHelper.register(address, dc, rack);
            ClusterMetadataTestHelper.lazyJoin(address, token).prepareJoin().startJoin();
        });
    }
}
