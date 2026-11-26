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

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.impl.AbstractCluster.SHARED_PREDICATE;
import static org.apache.cassandra.distributed.upgrade.BytePagingUpgradeTestBase.ROWS;
import static org.apache.cassandra.distributed.upgrade.BytePagingUpgradeTestBase.underPageWeight;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unpaged reads under the page weight guardrail along the upgrade from Apache Cassandra 5.0 to 6.0 in CASSANDRA_5:
 * through a node of this build, a partition read from an Apache Cassandra 5.0 replica, which gets no bytes limit,
 * returns as many rows as a partition of the same rows read from this node, also when it's read as the command of that
 * partition through SelectStatement#executeWithReadQuery.
 */
public class BytePagingApache50UpgradeTest extends UpgradeTestBase
{
    private static final int KEYS = 16;

    @Test
    public void testPageWeight() throws Throwable
    {
        Versions.Version earlier = Versions.find().getLatest(v50);
        try (UpgradeableCluster cluster = UpgradeableCluster.build(2)
                                                           .withVersion(earlier)
                                                           .withConfig(config -> config.with(NETWORK, GOSSIP).set("storage_compatibility_mode", "NONE"))
                                                           // the JNA wrapper of Apache Cassandra 5.0 has other method signatures than this build's
                                                           .withSharedClasses(s -> !s.startsWith("org.apache.cassandra.utils.NativeLibrary") && SHARED_PREDICATE.test(s))
                                                           .start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE ks.t (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
            for (int pk = 0; pk < KEYS; pk++)
            {
                for (int ck = 0; ck < ROWS; ck++)
                    cluster.coordinator(1).execute("INSERT INTO ks.t (pk, ck, v) VALUES (?, ?, ?)", ConsistencyLevel.ALL, pk, ck, ck);
            }

            int[] keys = null;
            for (int n : new int[]{ 2, 1 })
            {
                IUpgradeableInstance node = cluster.get(n);
                node.shutdown().get();
                node.setVersion(CURRENT_VERSION);
                useCassandra5Mode(node);
                node.startup();
                assertCassandra5Mode(node);

                IInvokableInstance coordinator = (IInvokableInstance) cluster.get(2);
                if (keys == null)
                    keys = new int[]{ key(cluster, 1), key(cluster, 2) };
                int remoteKey = keys[0];
                Awaitility.await().atMost(2, TimeUnit.MINUTES).ignoreExceptions().untilAsserted(() -> {
                    coordinator.coordinator().execute("SELECT pk FROM ks.t WHERE pk = ? LIMIT 1", ConsistencyLevel.ONE, remoteKey);
                });
                List<String> local = coordinator.callOnInstance(underPageWeight("SELECT ck, v FROM ks.t WHERE pk = " + keys[1]));
                List<String> remote = coordinator.callOnInstance(underPageWeight("SELECT ck, v FROM ks.t WHERE pk = " + keys[0]));
                assertThat(local).hasSizeLessThan(ROWS);
                assertThat(remote).isEqualTo(local);
                assertThat(coordinator.callOnInstance(underPageWeight("SELECT ck, v FROM ks.t WHERE pk = " + keys[0], true))).isEqualTo(local);
            }
        }
    }

    /** The first of the written partitions whose replica is the given node, found on node 2, of this build. */
    private static int key(UpgradeableCluster cluster, int node)
    {
        String address = cluster.get(node).config().broadcastAddress().getAddress().getHostAddress() + ':';
        int key = ((IInvokableInstance) cluster.get(2)).callOnInstance(BytePagingReads.keyWithReplicas("ks", "t", 0, List.of(address)));
        assertThat(key).isLessThan(KEYS);
        return key;
    }
}
