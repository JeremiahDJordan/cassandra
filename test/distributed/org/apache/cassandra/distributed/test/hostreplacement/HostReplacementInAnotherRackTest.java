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

package org.apache.cassandra.distributed.test.hostreplacement;

import java.io.IOException;
import java.net.InetAddress;

import org.assertj.core.api.Assertions;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.sequences.InProgressSequences;
import org.apache.cassandra.tcm.sequences.SequenceState;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_UNSAFE_REPLACE;
import static org.apache.cassandra.config.CassandraRelevantProperties.DTEST_ACCORD_ENABLED;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.addInstance;
import static org.apache.cassandra.distributed.shared.ClusterUtils.assertRingIs;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitRingJoin;
import static org.apache.cassandra.distributed.shared.ClusterUtils.getCurrentEpoch;
import static org.apache.cassandra.distributed.shared.ClusterUtils.startHostReplacement;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopUnchecked;
import static org.apache.cassandra.distributed.shared.ClusterUtils.updateAddress;
import static org.apache.cassandra.distributed.test.hostreplacement.HostReplacementTest.setupCluster;
import static org.apache.cassandra.tcm.Transformation.Kind.START_REPLACE;

public class HostReplacementInAnotherRackTest extends TestBaseImpl
{
    @Test
    public void replaceDownedHostInAnotherRack() throws IOException
    {
        try (Cluster cluster = threeRackCluster())
        {
            IInvokableInstance seed = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(3);
            setupCluster(cluster);
            stopUnchecked(nodeToRemove);

            IInvokableInstance replacement = addInstance(cluster, cluster.get(2).config(), c -> c.set("auto_bootstrap", true));
            long epoch = getCurrentEpoch(seed).getEpoch();
            Assertions.assertThatThrownBy(() -> startHostReplacement(nodeToRemove, replacement))
                      .hasMessageContaining("Cannot replace " + nodeToRemove.config().broadcastAddress())
                      .hasMessageContaining("in datacenter datacenter1 and rack rack3 with a node in datacenter datacenter1 and rack rack2")
                      .hasMessageContaining("-Dcassandra.allow_unsafe_replace=true");

            Assertions.assertThat(getCurrentEpoch(seed).getEpoch()).isEqualTo(epoch);
            assertRows(seed.executeInternal("SELECT state FROM system_views.peers WHERE peer = ?",
                                            nodeToRemove.config().broadcastAddress().getAddress()),
                       row(NodeState.JOINED.toString()));

            stopUnchecked(replacement);
            IInstanceConfig config = replacement.config();
            config.networkTopology().put(config.broadcastAddress(),
                                         NetworkTopology.dcAndRack(config.localDatacenter(), nodeToRemove.config().localRack()));
            startHostReplacement(nodeToRemove, replacement);
            awaitRingJoin(seed, replacement);
            assertRingIs(seed, seed, cluster.get(2), replacement);
        }
    }

    @Test
    public void replaceDownedHostInAnotherRackWithUnsafeReplace() throws IOException
    {
        try (Cluster cluster = threeRackCluster())
        {
            IInvokableInstance seed = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(3);
            setupCluster(cluster);
            Object[][] expected = seed.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl");
            stopUnchecked(nodeToRemove);

            IInvokableInstance replacement = addInstance(cluster, cluster.get(2).config(), c -> c.set("auto_bootstrap", true));
            startHostReplacement(nodeToRemove, replacement, (inst, props) -> props.set(ALLOW_UNSAFE_REPLACE, true));
            Assertions.assertThat(replacement.logs().grep("WARN.*Replacement fails if other nodes have to take over ranges").getResult()).isNotEmpty();
            awaitRingJoin(seed, replacement);
            assertRingIs(seed, seed, cluster.get(2), replacement);
            assertRows(replacement.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl"), expected);
        }
    }

    @Test
    public void replaceDownedHostAtSameAddressWithAnotherRackConfigured() throws IOException
    {
        try (WithProperties properties = new WithProperties().set(DTEST_ACCORD_ENABLED, false);
             Cluster cluster = threeRackCluster())
        {
            IInvokableInstance seed = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(3);
            setupCluster(cluster);
            InetAddress address = nodeToRemove.config().broadcastAddress().getAddress();
            String query = "SELECT host_id, rack FROM system_views.peers WHERE peer = ?";
            Object[][] previous = seed.executeInternal(query, address);
            Object[][] expected = seed.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl");
            stopUnchecked(nodeToRemove);

            IInvokableInstance replacement = addInstance(cluster, cluster.get(2).config(), c -> c.set("auto_bootstrap", true));
            updateAddress(replacement, address.getHostAddress());
            startHostReplacement(nodeToRemove, replacement);
            awaitRingJoin(seed, replacement);
            assertRows(replacement.executeInternal(query, address), previous);
            assertRows(replacement.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl"), expected);
        }
    }

    @Test
    public void resumeReplacementInAnotherRackWithoutUnsafeReplace() throws IOException
    {
        try (Cluster cluster = threeRackCluster())
        {
            IInvokableInstance seed = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(3);
            setupCluster(cluster);
            Object[][] expected = seed.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl");
            stopUnchecked(nodeToRemove);

            IInvokableInstance replacement = addInstance(cluster, cluster.get(2).config(), c -> c.set("auto_bootstrap", true));
            replacement.runOnInstance(() -> InProgressSequences.replaceListener((sequence, state) ->
                sequence.nextStep() == START_REPLACE ? SequenceState.halted() : state));
            startHostReplacement(nodeToRemove, replacement, (inst, props) -> props.set(ALLOW_UNSAFE_REPLACE, true));
            Assertions.assertThat(replacement.callOnInstance(() -> ClusterMetadata.current().myNodeState().name()))
                      .isEqualTo(NodeState.BOOT_REPLACING.name());
            stopUnchecked(replacement);

            startHostReplacement(nodeToRemove, replacement);
            awaitRingJoin(seed, replacement);
            assertRingIs(seed, seed, cluster.get(2), replacement);
            assertRows(replacement.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl"), expected);
        }
    }

    private static Cluster threeRackCluster() throws IOException
    {
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(3);
        return Cluster.build().withRacks(1, 3, 1)
                      .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                        .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                      .withTokenSupplier(node -> even.token(node == 4 ? 3 : node))
                      .start();
    }
}
