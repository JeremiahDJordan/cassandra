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
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.DISCARD_INCOMPLETE_CMS_INITIALIZATION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * An initialization of the metadata service of a cluster upgraded from DataStax 5.0 that fails between its two
 * metadata log entries.
 */
public class MetadataServiceInitializationFailureUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * The initialization fails between its two metadata log entries: the initiator and the prepared nodes keep their
     * fences; the initiator's restart is refused, its start with the discard property, nodetool cms
     * abortinitialization and a schema change then lead to an initialization that holds the change.
     */
    @Test
    public void testFailureBetweenTheEntries() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster(config -> config.set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false)))
        {
            Faults.hold("fail-initialize", "127.0.0.1");
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("stopped between its two metadata log entries; restart this node and follow the steps it logs");
            for (int n = 1; n <= 3; n++)
                assertThat(isMigrating(cluster.get(n))).isTrue();

            IUpgradeableInstance initiator = cluster.get(1);
            initiator.shutdown().get();
            assertStartupRefused(initiator, "only its first entry, PRE_INITIALIZE_CMS, started by /127.0.0.1:7012", "Follow the steps for this error");
            try (WithProperties discard = new WithProperties().set(DISCARD_INCOMPLETE_CMS_INITIALIZATION, true))
            {
                initiator.startup();
            }
            ClusterUtils.recordOwnMessagingVersions(cluster);
            awaitPeersUp(cluster);
            cluster.get(2).nodetoolResult("cms", "abortinitialization", "--initiator", "127.0.0.1").asserts().success();
            for (int n = 1; n <= 3; n++)
            {
                IUpgradeableInstance node = cluster.get(n);
                await().atMost(1, TimeUnit.MINUTES).until(() -> !isMigrating(node));
            }
            List<String> tables = new ArrayList<>();
            createTable(cluster, 2, tables);

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
            assertInitializedWith(cluster, tables.get(0));
        }
    }
}
