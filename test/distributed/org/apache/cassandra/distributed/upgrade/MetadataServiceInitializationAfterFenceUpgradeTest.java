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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.migration.GossipMetadataPublisher;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A schema change after a node's fence during the initialization of the metadata service of a cluster upgraded from
 * DataStax 5.0.
 */
public class MetadataServiceInitializationAfterFenceUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * A schema change on a node after its fence waits until the metadata service is initialized, and is then made
     * through it.
     */
    @Test
    public void testSchemaChangeAfterMembersFence() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            // every node prepared and fenced, the initiator held before the first metadata log entry
            Faults.hold("finish", "127.0.0.1");
            CompletableFuture<NodeToolResult> initialize = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("cms", "initialize"));
            CompletableFuture<Void> change;
            try
            {
                Faults.awaitReached();
                assertThat(isMigrating(cluster.get(2))).isTrue();
                long mark = cluster.get(2).logs().mark();
                change = CompletableFuture.runAsync(() -> execute(cluster, 2, "CREATE TABLE " + KEYSPACE + ".after_fence (k int PRIMARY KEY)"));
                // the fence holds it, not the publisher, which still runs tasks
                cluster.get(2).logs().watchFor(mark, "Schema change waits: The metadata service is being initialized");
                ((IInvokableInstance) cluster.get(2)).runOnInstance(() -> GossipMetadataPublisher.instance.runBlocking(publisher -> null));
                assertThat(change).isNotDone();
            }
            finally
            {
                Faults.release();
            }
            initialize.get(5, TimeUnit.MINUTES).asserts().success();
            change.get(1, TimeUnit.MINUTES);
            assertInitializedWith(cluster, "after_fence");
            // made through the metadata service, after its initialization
            assertThat(((IInvokableInstance) cluster.get(2)).callOnInstance(() -> ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE)
                                                                                                    .getTableOrViewNullable("after_fence").epoch.getEpoch()))
            .isGreaterThan(Epoch.FIRST.nextEpoch().getEpoch());
        }
    }
}
