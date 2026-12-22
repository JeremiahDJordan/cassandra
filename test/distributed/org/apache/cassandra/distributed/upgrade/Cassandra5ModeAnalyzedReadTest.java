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

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.concurrent.TimeUnit;

import org.assertj.core.api.Assertions;
import org.junit.Test;

import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.impl.AbstractCluster;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.awaitility.Awaitility.await;

/**
 * A read of a full primary key with an analyzed restriction, planned by a node of this release in CASSANDRA_5 while
 * the Apache Cassandra 5.0 replica of the key is down and its version unknown, and sent once the replica is back.
 */
public class Cassandra5ModeAnalyzedReadTest extends UpgradeTestBase
{
    private static final String QUERY = "SELECT k FROM ks.t WHERE k = ? AND a = 'APPLE'";

    // the read planned on node 1, kept there until node 3 is back
    private static SinglePartitionReadCommand.Group planned;

    @Test
    public void testFullKeyReadPlannedWhileApacheReplicaIsUnknown() throws Throwable
    {
        try (UpgradeableCluster cluster = UpgradeableCluster.build(3)
                                                            .withVersion(ApacheMixedClusterTestBase.apacheVersion())
                                                            .withDataDirCount(1)
                                                            .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                                        .set("storage_compatibility_mode", "NONE"))
                                                            // Apache Cassandra 5.0's NativeLibrary classes have other method signatures than this build's
                                                            .withSharedClasses(name -> !name.startsWith("org.apache.cassandra.utils.NativeLibrary") && AbstractCluster.SHARED_PREDICATE.test(name))
                                                            .start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE ks.t (k int PRIMARY KEY, a text)");
            cluster.schemaChange("CREATE CUSTOM INDEX a_idx ON ks.t(a) USING 'StorageAttachedIndex' WITH OPTIONS = { 'case_sensitive': 'false' }");
            for (int node = 1; node <= 2; node++)
            {
                IUpgradeableInstance instance = cluster.get(node);
                instance.shutdown().get();
                instance.config().set("storage_compatibility_mode", "CASSANDRA_5");
                instance.setVersion(CURRENT_VERSION);
                instance.startup();
            }
            cluster.forEach(ClusterUtils::awaitRingHealthy);

            // a key that only node 3, the Apache Cassandra 5.0 node, has
            InetSocketAddress apache = cluster.get(3).broadcastAddress();
            int key = 0;
            while (!cluster.get(3).nodetoolResult("getendpoints", "ks", "t", String.valueOf(key)).getStdout().contains(apache.getAddress().getHostAddress()))
                key++;
            cluster.coordinator(3).execute("INSERT INTO ks.t (k, a) VALUES (?, 'Apple')", ConsistencyLevel.ONE, key);

            // node 3 stops, and nodes 1 and 2 restart, so that node 1 doesn't know node 3's version
            cluster.get(3).shutdown().get();
            cluster.get(1).shutdown().get();
            cluster.get(2).shutdown().get();
            cluster.get(1).startup();
            cluster.get(2).startup();

            int k = key;
            IInvokableInstance coordinator = (IInvokableInstance) cluster.get(1);
            Assertions.assertThat(coordinator.callOnInstance(() -> {
                InetAddressAndPort replica = InetAddressAndPort.getByAddress(apache);
                if (MessagingService.instance().versions.getRawIfKnown(replica) != null || FailureDetector.instance.isAlive(replica))
                    return "node 3 known on node 1";
                SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(QUERY).prepare(ClientState.forInternalCalls());
                QueryOptions options = QueryOptions.forInternalCalls(org.apache.cassandra.db.ConsistencyLevel.ONE,
                                                                     Collections.singletonList(Int32Type.instance.decompose(k)));
                planned = (SinglePartitionReadCommand.Group) select.getQuery(options, FBUtilities.nowInSeconds());
                return "planned";
            })).isEqualTo("planned");

            cluster.get(3).startup();
            await().atMost(2, TimeUnit.MINUTES)
                   .until(() -> coordinator.callOnInstance(() -> FailureDetector.instance.isAlive(InetAddressAndPort.getByAddress(apache))));
            Assertions.assertThat(coordinator.callOnInstance(() -> {
                int rows = 0;
                try (PartitionIterator partitions = StorageProxy.read(planned, org.apache.cassandra.db.ConsistencyLevel.ONE,
                                                                      ClientState.forInternalCalls(),
                                                                      Dispatcher.RequestTime.forImmediateExecution()))
                {
                    while (partitions.hasNext())
                    {
                        try (RowIterator partition = partitions.next())
                        {
                            while (partition.hasNext())
                            {
                                partition.next();
                                rows++;
                            }
                        }
                    }
                }
                return rows;
            })).isEqualTo(1);
        }
    }
}
