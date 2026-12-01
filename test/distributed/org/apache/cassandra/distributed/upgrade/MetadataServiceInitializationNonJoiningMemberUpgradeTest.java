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

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The initialization of the metadata service of a cluster upgraded from DataStax 5.0 with a node that never joined
 * the ring.
 */
public class MetadataServiceInitializationNonJoiningMemberUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * A node that never joined the ring (join_ring=false since DataStax 5.0) is prepared like a joined one: when it
     * doesn't answer, the initialization fails naming it; when it does, it is fenced and has the first epoch.
     */
    @Test
    public void testNonJoiningMember() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = builder(3, earlier, config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4)).start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            createTable(cluster);
            IInstanceConfig config = cluster.newInstanceConfig();
            config.networkTopology().put(config.broadcastAddress(), NetworkTopology.dcAndRack(cluster.get(1).config().localDatacenter(),
                                                                                            cluster.get(1).config().localRack()));
            IUpgradeableInstance nonJoining = cluster.bootstrap(config, earlier);
            try (WithProperties properties = new WithProperties().set(JOIN_RING, false))
            {
                nonJoining.startup();
            }
            ClusterUtils.recordOwnMessagingVersions(cluster);
            for (String mode : new String[]{ "HCD_2", "UPGRADING", "NONE" })
            {
                for (int n = 4; n >= 1; n--)
                {
                    IUpgradeableInstance node = cluster.get(n);
                    node.shutdown().get();
                    node.config().set("storage_compatibility_mode", mode);
                    node.setVersion(CURRENT_VERSION);
                    try (WithProperties properties = new WithProperties().set(JOIN_RING, n != 4))
                    {
                        node.startup();
                    }
                    ClusterUtils.recordOwnMessagingVersions(cluster);
                    // the non-joining node isn't in the ring nodetool shows
                    for (IUpgradeableInstance peer : cluster)
                    {
                        String address = node.config().broadcastAddress().getAddress().getHostAddress();
                        if (peer != node && !peer.isShutdown() && isCurrent(peer))
                            awaitTrue(() -> ((IInvokableInstance) peer).callOnInstance(() -> FailureDetector.instance.isAlive(InetAddressAndPort.getByNameUnchecked(address))));
                    }
                }
            }
            assertThat(peerState(cluster.get(1), "127.0.0.4")).isEqualTo("REGISTERED");

            cluster.filters().verbs(Verb.TCM_INIT_MIG_RSP.id).from(4).to(1).drop();
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("Did not get response from [/127.0.0.4:7012]");
            IUpgradeableInstance member = cluster.get(4);
            awaitTrue(() -> !isMigrating(member));
            cluster.filters().reset();

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            cluster.get(4).logs().watchFor("Received election initiation message");
            for (int n = 1; n <= 4; n++)
                awaitInitialized(cluster.get(n));
            assertThat(peerState(cluster.get(4), "127.0.0.4")).isEqualTo("REGISTERED");
        }
    }
}
