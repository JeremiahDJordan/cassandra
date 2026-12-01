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

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * An initialization of the metadata service refused until every node of a cluster upgraded from DataStax 5.0 runs in
 * NONE.
 */
public class MetadataServiceInitializationRefusalUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * An initialization from a node not in NONE is refused by it, and one from a node in NONE is refused by the nodes
     * that aren't, which stay unfenced; with every node in NONE, an alive node can't be ignored.
     */
    @Test
    public void testRefusedUntilEveryNodeRunsInNone() throws Throwable
    {
        try (UpgradeableCluster cluster = gossipEraCluster(builder(3, dataStax50Version(), config -> {}), "UPGRADING", TopologyDriveTestBase::createTable))
        {
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("storage_compatibility_mode is UPGRADING on /127.0.0.1:7012");

            restart(cluster, 1, CURRENT_VERSION, "NONE");
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("refused the initialization of the metadata service; check their logs for the reason");
            for (int n = 2; n <= 3; n++)
            {
                cluster.get(n).logs().watchFor("Refusing election initiation message from /127.0.0.1:7012: Can't initialize the metadata service while storage_compatibility_mode is UPGRADING");
                assertThat(isMigrating(cluster.get(n))).isFalse();
            }
            List<String> tables = new ArrayList<>();
            createTable(cluster, 2, tables);

            restart(cluster, 3, CURRENT_VERSION, "NONE");
            restart(cluster, 2, CURRENT_VERSION, "NONE");
            cluster.get(1).nodetoolResult("cms", "initialize", "--ignore", "127.0.0.3").asserts().failure()
                   .errorContains("ignored node /127.0.0.3:7012 is alive; remove or replace it, or stop it, before initializing");

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
            createTable(cluster, 3, tables);
            assertTables(cluster, tables);
        }
    }
}
