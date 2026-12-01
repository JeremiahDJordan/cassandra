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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A schema change on the initiator of the initialization of the metadata service of a cluster upgraded from DataStax
 * 5.0.
 */
public class MetadataServiceInitializationInitiatorUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * A schema change on the initiator held between its preview and its write: the initiator's fence follows it, and
     * the change is in the first epoch.
     */
    @Test
    public void testSchemaChangeOnInitiator() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            Faults.hold("publish", "127.0.0.1");
            CompletableFuture<Void> change = CompletableFuture.runAsync(() -> execute(cluster, 1, "CREATE TABLE " + KEYSPACE + ".on_initiator (k int PRIMARY KEY)"));
            Faults.awaitReached();
            CompletableFuture<NodeToolResult> initialize = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("cms", "initialize"));
            Thread.sleep(1000);
            assertThat(isMigrating(cluster.get(2))).isFalse();
            Faults.release();
            change.get(1, TimeUnit.MINUTES);
            initialize.get(5, TimeUnit.MINUTES).asserts().success();
            assertInitializedWith(cluster, "on_initiator");
        }
    }
}
