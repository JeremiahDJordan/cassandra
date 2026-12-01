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
import org.apache.cassandra.distributed.api.NodeToolResult;

/**
 * A schema change before a node's fence during the initialization of the metadata service of a cluster upgraded from
 * DataStax 5.0.
 */
public class MetadataServiceInitializationBeforeFenceUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * A schema change written on a node after the initiator's capture and before the node's prepare: the attempt is
     * started again, and the change is in the first epoch.
     */
    @Test
    public void testSchemaChangeBeforeMembersFence() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            Faults.hold("publish", "127.0.0.2");
            CompletableFuture<Void> change = CompletableFuture.runAsync(() -> execute(cluster, 2, "CREATE TABLE " + KEYSPACE + ".before_fence (k int PRIMARY KEY)"));
            Faults.awaitReached();
            CompletableFuture<NodeToolResult> initialize = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("cms", "initialize"));
            cluster.get(2).logs().watchFor("Received election initiation message");
            Faults.release();
            change.get(1, TimeUnit.MINUTES);
            initialize.get(5, TimeUnit.MINUTES).asserts().success();
            cluster.get(1).logs().watchFor("The schema changed during the initialization of the metadata service; starting again");
            assertInitializedWith(cluster, "before_fence");
        }
    }
}
