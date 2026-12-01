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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_MAX_ATTEMPTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_TIMEOUT;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The recovery of failed bootstraps through gossip before the metadata service is initialized.
 */
public class GossipTopologyDriveBootstrapRecoveryTest extends GossipTopologyDriveTestBase
{
    @Test
    public void testBootstrapRecovery() throws Throwable
    {
        try (UpgradeableCluster cluster = cluster(3))
        {
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));

            // the joiner's streaming fails and it is left joining; the resumed bootstrap streams, and is refused as if
            // the metadata service had been initialized meanwhile; the restart the refusal asks for streams again
            Faults.failStreams("127.0.0.4", 1);
            Faults.refuseJoins("127.0.0.4", 1);
            IUpgradeableInstance joiner = bootstrap(cluster, newNode(cluster, "HCD_2"));
            assertThat(state(cluster.get(1), "127.0.0.4")).isEqualTo("BOOTSTRAPPING");
            assertThat(joiner.nodetoolResult("bootstrap", "resume", "--force").getError())
            .hasMessageContaining("restart this node to join through the metadata service");
            assertThat(Faults.streams("127.0.0.4")).isEqualTo(1);
            assertThat(((IInvokableInstance) joiner).callOnInstance(() -> SystemKeyspace.getBootstrapState().name())).isEqualTo("IN_PROGRESS");
            joiner.shutdown().get();
            joiner.startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            assertThat(Faults.streams("127.0.0.4")).isEqualTo(2);
            assertThat(joiner.logs().grep(GOSSIP_STATE_ERROR).getResult()).isEmpty();
            assertOnReplicas(cluster, keys);

            // a new node can't start without joining the ring
            IInstanceConfig notJoining = newNode(cluster, "HCD_2").set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
            IUpgradeableInstance notJoiningNode = cluster.bootstrap(notJoining, CURRENT_VERSION);
            try (WithProperties properties = new WithProperties().set(JOIN_RING, false))
            {
                assertThatStartupFails(notJoiningNode, "can't start with -Dcassandra.join_ring=false");
            }
            notJoiningNode.shutdown().get();

            // a joiner that its peers lose while it streams is evicted, and its pending ranges go
            Faults.hold("127.0.0.6");
            IUpgradeableInstance stopped = cluster.bootstrap(newNode(cluster, "HCD_2").set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false), CURRENT_VERSION);
            CompletableFuture<Void> start = CompletableFuture.runAsync(stopped::startup);
            try
            {
                awaitState(cluster.get(1), "127.0.0.6", "BOOTSTRAPPING");
                assertThat(pendingWrites(cluster.get(1))).isTrue();
                cluster.filters().allVerbs().from(6).drop();
                cluster.filters().allVerbs().to(6).drop();
                long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
                while (state(cluster.get(1), "127.0.0.6") != null && System.nanoTime() < deadline)
                    Thread.sleep(500);
                assertThat(state(cluster.get(1), "127.0.0.6")).isNull();
                assertThat(pendingWrites(cluster.get(1))).isFalse();
            }
            finally
            {
                Faults.release();
            }
            start.handle((r, t) -> null).get(1, TimeUnit.MINUTES);
            cluster.filters().reset();

            // that joiner, whose bootstrap isn't complete, doesn't start from its stored peers when no seed answers
            stopped.shutdown().get();
            for (int node = 1; node <= 4; node++)
                cluster.get(node).shutdown().get();
            try (WithProperties properties = new WithProperties().set(TCM_SHADOW_ROUND_TIMEOUT, 2000).set(TCM_SHADOW_ROUND_MAX_ATTEMPTS, 2))
            {
                assertThatStartupFails(stopped, "starts only when a seed answers");
            }
        }
    }
}
