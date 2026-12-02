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
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The initialization of the metadata service of a cluster upgraded from DataStax 5.0 with a node that misses its
 * notification.
 */
public class MetadataServiceInitializationNotificationUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * The notification of the initialization doesn't reach node 3, nor anything else from the other nodes: it stays
     * fenced, a schema change on it waits, and once it hears from them it catches up and the change is made through
     * the metadata service.
     */
    @Test
    public void testNotificationLost() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            CompletableFuture<Void> change;
            // node 3 gets the prepare and nothing after it
            cluster.filters().inbound().to(3).messagesMatching((from, to, message) -> message.verb() != Verb.TCM_INIT_MIG_REQ.id).drop();
            try
            {
                cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
                awaitInitialized(cluster.get(1));
                awaitInitialized(cluster.get(2));
                assertThat(isMigrating(cluster.get(3))).isTrue();
                assertThat(epoch(cluster.get(3)).isBefore(Epoch.EMPTY)).isTrue();
                long mark = cluster.get(3).logs().mark();
                change = CompletableFuture.runAsync(() -> execute(cluster, 3, "CREATE TABLE " + KEYSPACE + ".notify_lost (k int PRIMARY KEY)"));
                cluster.get(3).logs().watchFor(mark, "Schema change waits: The metadata service is being initialized");
                assertThat(change).isNotDone();
            }
            finally
            {
                cluster.filters().reset();
            }
            change.get(1, TimeUnit.MINUTES);
            assertInitializedWith(cluster, "notify_lost");
            assertThat(((IInvokableInstance) cluster.get(3)).callOnInstance(() -> ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE)
                                                                                                    .getTableOrViewNullable("notify_lost").epoch.getEpoch()))
            .isGreaterThan(Epoch.FIRST.nextEpoch().getEpoch());
        }
    }
}
