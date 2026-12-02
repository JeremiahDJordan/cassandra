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
import org.apache.cassandra.distributed.shared.ClusterUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A move during the initialization of the metadata service of a cluster upgraded from DataStax 5.0.
 */
public class MetadataServiceInitializationMoveUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * A move admitted after the initiator's first checks and before its fence task: the task sees it and refuses.
     */
    @Test
    public void testMoveBeforeTheFence() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            Faults.hold("checked", "127.0.0.1");
            CompletableFuture<NodeToolResult> initialize = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("cms", "initialize"));
            Faults.awaitReached();
            String token = Long.toString(Long.parseLong(ClusterUtils.getTokens(cluster.get(2)).get(0)) + 1000);
            CompletableFuture<NodeToolResult> move = CompletableFuture.supplyAsync(() -> cluster.get(2).nodetoolResult("move", token));
            await().atMost(1, TimeUnit.MINUTES).until(() -> "MOVING".equals(peerState(cluster.get(1), "127.0.0.2")));
            Faults.release();
            initialize.get(5, TimeUnit.MINUTES).asserts().failure()
                      .errorContains("Can't initialize the metadata service while nodes join, leave or move: [/127.0.0.2:7012 MOVING]");
            move.get(5, TimeUnit.MINUTES).asserts().success();
            for (int n = 1; n <= 3; n++)
                assertThat(isMigrating(cluster.get(n))).isFalse();

            for (int n = 1; n <= 3; n++)
                awaitToken(cluster.get(n), "127.0.0.2", token);
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
        }
    }
}
