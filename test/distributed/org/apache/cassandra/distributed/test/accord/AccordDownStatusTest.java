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

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos.Status;
import org.apache.cassandra.service.accord.topology.AccordTopology;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class AccordDownStatusTest extends TestBaseImpl
{
    private static final int WAIT_SECONDS = 120;

    /**
     * Node 3 takes the others for down, and can only commit this once it has seen them up again
     */
    @Test
    public void testNodesAreUpAfterNetworkCut() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             // for the request that is sent during the cut
                                                             .set("cms_await_timeout", "10s"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));

            IMessageFilters.Filter commits = cluster.filters().verbs(Verb.TCM_COMMIT_REQ.id).from(3).drop();
            IMessageFilters.Filter from = cluster.filters().allVerbs().from(3).to(1, 2).drop();
            IMessageFilters.Filter to = cluster.filters().allVerbs().from(1, 2).to(3).drop();
            awaitAlive(cluster, 3, 1, false);
            awaitAlive(cluster, 3, 2, false);
            awaitAlive(cluster, 1, 3, false);
            awaitAlive(cluster, 2, 3, false);
            cluster.get(3).logs().watchFor(Duration.ofSeconds(WAIT_SECONDS), "Committing UPDATE_AVAILABILITY");
            from.off();
            to.off();
            for (int node = 1; node <= 3; node++)
            {
                for (int peer = 1; peer <= 3; peer++)
                {
                    if (node != peer)
                        awaitAlive(cluster, node, peer, true);
                }
                // the listeners are notified after the peer counts as alive
                awaitStage(cluster.get(node), "GOSSIP");
            }

            commits.off();
            // the updates are committed one after the other, and one can start another
            for (int i = 0; i < 3; i++)
            {
                for (int node = 1; node <= 3; node++)
                    awaitStage(cluster.get(node), "MISC");
            }
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));

            for (int node = 1; node <= 3; node++)
            {
                assertEquals(Status.NORMAL.name(), cluster.get(node).callOnInstance(() -> {
                    NodeId self = ClusterMetadata.current().directory.peerId(FBUtilities.getBroadcastAddressAndPort());
                    return ClusterMetadata.current().accordNodeInfos.status(AccordTopology.tcmIdToAccord(self)).name();
                }));
                cluster.coordinator(node).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, node, node);
            }
        }
    }

    private static void awaitAlive(Cluster cluster, int node, int peer, boolean alive)
    {
        InetAddressAndPort endpoint = InetAddressAndPort.getByAddress(cluster.get(peer).broadcastAddress());
        cluster.get(node).runOnInstance(() -> spinUntilTrue(() -> FailureDetector.instance.isAlive(endpoint) == alive, WAIT_SECONDS));
    }

    // the tasks that the stage has at the moment
    private static void awaitStage(IInvokableInstance instance, String stage)
    {
        instance.runOnInstance(() -> assertTrue(Stage.valueOf(stage).submit(() -> {}).awaitUninterruptibly(WAIT_SECONDS, TimeUnit.SECONDS)));
    }
}
