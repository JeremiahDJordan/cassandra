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

import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import accord.local.Node;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos.Status;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class AccordMaybeDownTest extends TestBaseImpl
{
    /**
     * Node 4 doesn't receive any messages, so it takes the others for down and has one of them recorded as down
     */
    @Test
    public void testNodeThatIsWronglyRecordedAsDownIsAsked() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(4).withConfig(c -> c.with(NETWORK, GOSSIP)).start(), 3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            int[] ids = new int[5];
            for (int node = 1; node <= 4; node++)
                ids[node] = cluster.get(node).callOnInstance(() -> ClusterMetadata.current().myNodeId().id());

            cluster.filters().allVerbs().to(4).drop();
            Awaitility.await()
                      .atMost(2, TimeUnit.MINUTES)
                      .until(() -> {
                          for (int node = 1; node <= 3; node++)
                          {
                              if (!isRecordedAsDown(cluster, node, ids[4]) || !isHealthyNodeRecordedAsDown(cluster, node, ids))
                                  return false;
                          }
                          return true;
                      });

            for (int node = 1; node <= 3; node++)
            {
                for (int peer = 1; peer <= 3; peer++)
                {
                    if (node != peer)
                        awaitHeartbeat(cluster, node, peer);
                }
            }

            for (int node = 1; node <= 3; node++)
            {
                assertTrue(isHealthyNodeRecordedAsDown(cluster, node, ids));
                for (int k = 0; k < 20; k++)
                {
                    cluster.coordinator(node).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, node);
                    assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?"), ConsistencyLevel.QUORUM, k), row(k, node));
                }
            }
        }
    }

    private static void awaitHeartbeat(Cluster cluster, int on, int peer)
    {
        InetAddressAndPort endpoint = InetAddressAndPort.getByAddress(cluster.get(peer).broadcastAddress());
        cluster.get(on).runOnInstance(() -> {
            long now = Clock.Global.nanoTime();
            spinUntilTrue(() -> Gossiper.instance.getEndpointStateForEndpoint(endpoint).getUpdateTimestamp() > now, 60);
        });
    }

    private static boolean isHealthyNodeRecordedAsDown(Cluster cluster, int on, int[] ids)
    {
        return isRecordedAsDown(cluster, on, ids[1]) || isRecordedAsDown(cluster, on, ids[2]) || isRecordedAsDown(cluster, on, ids[3]);
    }

    private static boolean isRecordedAsDown(Cluster cluster, int on, int id)
    {
        return cluster.get(on).callOnInstance(() -> ClusterMetadata.current().accordNodeInfos.status(new Node.Id(id)) == Status.MAYBE_DOWN);
    }
}
