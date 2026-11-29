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

import java.util.Collection;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.Test;

import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeState;

import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_MAX_ATTEMPTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_TIMEOUT;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The start of a node of this release in gossip mode next to DataStax 5.0 nodes, whose dtest jar is in the directory
 * named by {@code cassandra.test.datastax_50_dtest_jar_dir}, in the ring states those nodes gossip during their own
 * restarts and ring changes. Nodes 2 and 4 are stopped DataStax 5.0 nodes whose next states node 1, a seed of this
 * release, holds; node 3 restarts and derives its cluster metadata from node 1's answer to its shadow round.
 */
public class GossipStartupDataStax50UpgradeTest extends DataStaxUpgradeTestBase
{
    private static final Pattern INITIAL_METADATA = Pattern.compile("Created initial ClusterMetadata .*");

    @Test
    public void testRestartNextToPartlyAnnouncedRestart() throws Throwable
    {
        try (UpgradeableCluster cluster = cluster())
        {
            // node 2 has announced its host id and tokens, not its datacenter, rack and status; node 4 is leaving,
            // which its stored peers row doesn't show
            inject(cluster, 2, null, ApplicationState.HOST_ID, ApplicationState.TOKENS, ApplicationState.RELEASE_VERSION, ApplicationState.NET_VERSION);
            inject(cluster, 4, "LEAVING");
            String initial = restart3(cluster);
            assertEquals(NodeState.JOINED, state(initial, 2));
            assertEquals(NodeState.LEAVING, state(initial, 4));
            // the next start next to the same announcement still has node 2's stored datacenter, rack and tokens
            initial = restart3(cluster);
            assertEquals(NodeState.JOINED, state(initial, 2));
        }
    }

    @Test
    public void testRestartNextToBootstrapAndMove() throws Throwable
    {
        try (UpgradeableCluster cluster = cluster())
        {
            inject(cluster, 2, "BOOT");
            inject(cluster, 4, "MOVING");
            String initial = restart3(cluster);
            assertEquals(NodeState.BOOTSTRAPPING, state(initial, 2));
            assertEquals(NodeState.MOVING, state(initial, 4));
        }
    }

    @Test
    public void testRestartNextToReplacement() throws Throwable
    {
        try (UpgradeableCluster cluster = cluster())
        {
            inject(cluster, 2, "BOOT_REPLACE");
            String initial = restart3(cluster);
            assertEquals(NodeState.BOOT_REPLACING, state(initial, 2));
        }
    }

    /** Nodes 1 and 3 on this release in HCD_2, DataStax 5.0 nodes 2 and 4 stopped. */
    private static UpgradeableCluster cluster() throws Throwable
    {
        UpgradeableCluster cluster = builder(4, dataStax50Version(), config -> {}).start();
        try
        {
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            restart(cluster, 3, CURRENT_VERSION, "HCD_2");
            cluster.get(2).shutdown().get();
            cluster.get(4).shutdown().get();
            return cluster;
        }
        catch (Throwable t)
        {
            cluster.close();
            throw t;
        }
    }

    /**
     * Gives node 1 a next generation of the node's state: its states with the given status, or only the given states
     * without a status.
     */
    private static void inject(UpgradeableCluster cluster, int node, String status, ApplicationState... only)
    {
        String endpoint = cluster.get(node).config().broadcastAddress().getAddress().getHostAddress();
        String replaced = cluster.get(4).config().broadcastAddress().getAddress().getHostAddress();
        int[] kept = new int[only.length];
        for (int i = 0; i < only.length; i++)
            kept[i] = only[i].ordinal();
        ((IInvokableInstance) cluster.get(1)).runOnInstance(() -> Gossiper.runInGossipStageBlocking(() -> {
            InetAddressAndPort address = InetAddressAndPort.getByNameUnchecked(endpoint);
            EndpointState current = Gossiper.instance.getEndpointStateForEndpoint(address);
            EndpointState next = new EndpointState(new HeartBeatState(current.getHeartBeatState().getGeneration() + 1, 1));
            VersionedValue.VersionedValueFactory values = StorageService.instance.valueFactory;
            Collection<Token> tokens = Gossiper.instance.getTokensFor(address, ClusterMetadata.current().partitioner);
            for (ApplicationState state : ApplicationState.values())
            {
                VersionedValue value = current.getApplicationState(state);
                if (value == null || state == ApplicationState.STATUS || state == ApplicationState.STATUS_WITH_PORT)
                    continue;
                if (kept.length == 0 || contains(kept, state.ordinal()))
                    next.addApplicationState(state, value);
            }
            if (status != null)
            {
                VersionedValue statusValue;
                switch (status)
                {
                    case "LEAVING":
                        statusValue = values.leaving(tokens);
                        break;
                    case "BOOT":
                        statusValue = values.bootstrapping(tokens);
                        break;
                    case "BOOT_REPLACE":
                        statusValue = values.bootReplacingWithPort(InetAddressAndPort.getByNameUnchecked(replaced));
                        break;
                    case "MOVING":
                        statusValue = values.moving(tokens.iterator().next().nextValidToken());
                        break;
                    default:
                        throw new IllegalArgumentException(status);
                }
                next.addApplicationState(ApplicationState.STATUS_WITH_PORT, statusValue);
            }
            Gossiper.instance.endpointStateMap.put(address, next);
        }));
    }

    private static boolean contains(int[] values, int value)
    {
        for (int v : values)
        {
            if (v == value)
                return true;
        }
        return false;
    }

    /** Restarts node 3 and returns the cluster metadata its start derived, as it logs it. */
    private static String restart3(UpgradeableCluster cluster) throws Exception
    {
        IUpgradeableInstance node = cluster.get(3);
        long mark = node.logs().mark();
        node.shutdown().get();
        try (WithProperties properties = new WithProperties().set(TCM_SHADOW_ROUND_TIMEOUT, 2000).set(TCM_SHADOW_ROUND_MAX_ATTEMPTS, 2))
        {
            node.startup();
        }
        List<String> lines = node.logs().grep(mark, INITIAL_METADATA.pattern()).getResult();
        assertTrue("No initial cluster metadata logged", !lines.isEmpty());
        return lines.get(lines.size() - 1);
    }

    /** The state that the logged cluster metadata gives the node. */
    private static NodeState state(String metadata, int node)
    {
        Matcher matcher = Pattern.compile("\\(/127\\.0\\.0\\." + node + ":7012\\): \\{(\\d+),").matcher(metadata);
        assertTrue("Node " + node + " missing from " + metadata, matcher.find());
        return NodeState.values()[Integer.parseInt(matcher.group(1))];
    }
}
