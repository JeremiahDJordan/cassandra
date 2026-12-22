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

package org.apache.cassandra.distributed.test;

import java.util.Collections;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.migration.GossipMetadataPublisher;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.GossipModeClusterTest.awaitGossipModeRingAndPlacements;
import static org.apache.cassandra.distributed.test.GossipModeClusterTest.awaitPeersUp;
import static org.apache.cassandra.net.Verb.GOSSIP_DIGEST_ACK;
import static org.apache.cassandra.net.Verb.GOSSIP_DIGEST_ACK2;
import static org.apache.cassandra.net.Verb.GOSSIP_DIGEST_SYN;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Before the metadata service is initialized, a node of the ring that hibernates without announcing its tokens.
 */
public class GossipModeHibernationTest extends TestBaseImpl
{
    /**
     * A node that hibernates without tokens while it restarts, as DSE nodes do, stays in the ring: a write stores a hint
     * for it, which it gets once it is normal again.
     */
    @Test
    public void testWritesHintedToHibernatingNode() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2")).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            int[] gossip = { GOSSIP_DIGEST_SYN.id, GOSSIP_DIGEST_ACK.id, GOSSIP_DIGEST_ACK2.id };
            IMessageFilters.Filter from = cluster.filters().verbs(gossip).from(3).drop();
            IMessageFilters.Filter to = cluster.filters().verbs(gossip).to(3).drop();
            int hibernating = hibernate(cluster, 3, false);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"), ConsistencyLevel.QUORUM);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1"), ConsistencyLevel.QUORUM), row(1, 1));
            assertRows(cluster.get(3).executeInternal(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1")));

            from.off();
            to.off();
            // a later generation of node 3, which starting gossip again makes the next one
            cluster.get(3).runOnInstance(() -> Gossiper.instance.forceNewerGeneration());
            cluster.get(3).nodetoolResult("disablegossip").asserts().success();
            cluster.get(3).nodetoolResult("enablegossip").asserts().success();
            assertTrue(cluster.get(3).callOnInstance(() -> Gossiper.instance.getCurrentGenerationNumber(FBUtilities.getBroadcastAddressAndPort())) > hibernating);
            await().atMost(3, MINUTES).pollInterval(1, SECONDS)
                   .until(() -> cluster.get(3).executeInternal(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1")).length == 1);
        }
    }

    /**
     * A node that starts while its peers have it hibernating without tokens, as one that stopped while it hibernated,
     * joins the ring as usual.
     */
    @Test
    public void testStartOfNodeThatStoppedWhileHibernating() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2")).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.get(3).shutdown().get();
            hibernate(cluster, 3, false);
            cluster.get(3).startup();
            awaitPeersUp(cluster);
            awaitGossipModeRingAndPlacements(cluster);
            cluster.coordinator(3).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1"), ConsistencyLevel.ALL), row(1, 1));
        }
    }

    /**
     * A replacement at the same address that didn't finish and starts again as if it had stays down for its peers, as it
     * lacks data.
     */
    @Test
    public void testStartOfUnfinishedReplacement() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2")).start()))
        {
            cluster.get(3).runOnInstance(() -> SystemKeyspace.setBootstrapState(SystemKeyspace.BootstrapState.IN_PROGRESS));
            cluster.get(3).shutdown().get();
            hibernate(cluster, 3, true);
            cluster.get(3).startup();
            assertHibernates(cluster, 3);
        }
    }

    /**
     * A member of the ring that its peers have hibernating without tokens and that starts with join_ring=false hibernates
     * and keeps its tokens, also for its next start.
     */
    @Test
    public void testStartWithoutJoiningTheRing() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2")).start()))
        {
            cluster.get(3).shutdown().get();
            hibernate(cluster, 3, false);
            try (WithProperties properties = new WithProperties().set(JOIN_RING, false))
            {
                cluster.get(3).startup();
            }
            assertHibernates(cluster, 3);
            awaitGossipModeRingAndPlacements(cluster);

            cluster.get(3).shutdown().get();
            cluster.get(3).startup();
            awaitPeersUp(cluster);
            awaitGossipModeRingAndPlacements(cluster);
        }
    }

    /** A node of the ring that its peers have no gossip state of, as when it stopped before it announced a status, starts. */
    @Test
    public void testStartOfNodeUnknownToItsPeers() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2")).start()))
        {
            cluster.get(2).shutdown().get();
            String address = address(cluster, 2);
            cluster.get(1).runOnInstance(() -> {
                InetAddressAndPort endpoint = InetAddressAndPort.getByNameUnchecked(address);
                Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(endpoint));
                assertNull(Gossiper.instance.getEndpointStateForEndpoint(endpoint));
            });
            cluster.get(2).startup();
            awaitPeersUp(cluster);
            awaitGossipModeRingAndPlacements(cluster);
        }
    }

    /** The other nodes have a generation of the node that it announced itself, hibernating and down. */
    private static void assertHibernates(Cluster cluster, int node)
    {
        String address = address(cluster, node);
        int generation = cluster.get(node).callOnInstance(() -> Gossiper.instance.getCurrentGenerationNumber(FBUtilities.getBroadcastAddressAndPort()));
        for (int peer = 1; peer < node; peer++)
        {
            IInvokableInstance instance = cluster.get(peer);
            await().during(5, SECONDS).atMost(1, MINUTES).until(() -> instance.callOnInstance(() -> {
                InetAddressAndPort endpoint = InetAddressAndPort.getByNameUnchecked(address);
                EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
                return state.getHeartBeatState().getGeneration() == generation && Gossiper.isHibernate(state) && !FailureDetector.instance.isAlive(endpoint);
            }));
        }
    }

    private static String address(Cluster cluster, int node)
    {
        return cluster.get(node).config().broadcastAddress().getAddress().getHostAddress();
    }

    /**
     * Gives the other nodes a next generation of the node that hibernates, with or without its tokens, and returns it once
     * they have published the cluster metadata it gives.
     */
    private static int hibernate(Cluster cluster, int node, boolean withTokens)
    {
        String address = address(cluster, node);
        int generation = 1 + cluster.get(1).callOnInstance(() -> Gossiper.instance.getCurrentGenerationNumber(InetAddressAndPort.getByNameUnchecked(address)));
        for (IInvokableInstance peer : cluster)
        {
            if (peer.config().num() == node)
                continue;
            peer.runOnInstance(() -> {
                InetAddressAndPort endpoint = InetAddressAndPort.getByNameUnchecked(address);
                Gossiper.runInGossipStageBlocking(() -> {
                    EndpointState current = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
                    EndpointState next = new EndpointState(new HeartBeatState(generation, 100));
                    for (Map.Entry<ApplicationState, VersionedValue> state : current.states())
                        if ((withTokens || state.getKey() != ApplicationState.TOKENS) && state.getKey() != ApplicationState.STATUS && state.getKey() != ApplicationState.STATUS_WITH_PORT)
                            next.addApplicationState(state.getKey(), state.getValue());
                    next.addApplicationState(ApplicationState.STATUS, StorageService.instance.valueFactory.hibernate(true));
                    Gossiper.instance.applyStateLocally(Collections.singletonMap(endpoint, next));
                });
            });
            peer.runOnInstance(() -> {
                InetAddressAndPort endpoint = InetAddressAndPort.getByNameUnchecked(address);
                GossipMetadataPublisher.instance.runBlocking(publisher -> publisher.publish(null, () -> {}));
                assertTrue(Gossiper.isHibernate(Gossiper.instance.getEndpointStateForEndpoint(endpoint)));
                assertFalse(FailureDetector.instance.isAlive(endpoint));
            });
        }
        return generation;
    }
}
