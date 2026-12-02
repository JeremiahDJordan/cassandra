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

import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A schema change on the initiator of the initialization of the metadata service of a cluster upgraded from DataStax
 * 5.0.
 */
public class MetadataServiceInitializationInitiatorUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * The initiator queues its fence behind an in-flight schema change. The initial metadata includes that change.
     */
    @Test
    public void testSchemaChangeOnInitiator() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            Faults.hold("publish", "127.0.0.1");
            CompletableFuture<Void> change = CompletableFuture.runAsync(() -> execute(cluster, 1, "CREATE TABLE " + KEYSPACE + ".on_initiator (k int PRIMARY KEY)"));
            CompletableFuture<NodeToolResult> initialize;
            try
            {
                Faults.awaitReached();
                initialize = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("cms", "initialize"));
                // the initiator waits for the publisher, behind the held change, to fence
                await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) cluster.get(1)).callOnInstance(() -> Thread.getAllStackTraces().entrySet().stream().anyMatch(e -> e.getKey().getState() == Thread.State.WAITING
                        && Arrays.stream(e.getValue()).anyMatch(f -> f.getMethodName().equals("initializeFromGossip"))
                        && Arrays.stream(e.getValue()).anyMatch(f -> f.getMethodName().equals("runBlocking")))));
                assertThat(isMigrating(cluster.get(2))).isFalse();
            }
            finally
            {
                Faults.release();
            }
            change.get(1, TimeUnit.MINUTES);
            initialize.get(5, TimeUnit.MINUTES).asserts().success();
            assertInitializedWith(cluster, "on_initiator");
            assertThat(((IInvokableInstance) cluster.get(2)).callOnInstance(() -> ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE)
                                                                                                    .getTableOrViewNullable("on_initiator").epoch.getEpoch()))
            .isLessThanOrEqualTo(Epoch.FIRST.nextEpoch().getEpoch());
        }
    }
}
