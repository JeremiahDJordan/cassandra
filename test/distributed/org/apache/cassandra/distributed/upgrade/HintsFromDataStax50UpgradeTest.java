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

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.awaitility.Awaitility.await;

/** A DataStax 5.0 coordinator delivers hints to a replica running this release before CMS initialization. */
public class HintsFromDataStax50UpgradeTest extends DataStaxUpgradeTestBase
{
    @Test
    public void testHintsToUpgradedReplica() throws Throwable
    {
        try (UpgradeableCluster cluster = builder(2, dataStax50Version(), config -> {}).start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v text)"));
            cluster.get(2).shutdown().get();
            for (int pk = 0; pk < 10; pk++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, 'h')"), ConsistencyLevel.ONE, pk);

            restart(cluster, 2, CURRENT_VERSION, "HCD_2");
            await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT pk FROM %s.tbl")).length == 10);
        }
    }
}
