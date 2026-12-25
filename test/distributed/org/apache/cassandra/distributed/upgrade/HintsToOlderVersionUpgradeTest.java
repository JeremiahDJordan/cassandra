/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.net.Verb.MUTATION_REQ;
import static org.awaitility.Awaitility.await;

/**
 * Hints of an upgraded node for a node that still runs a 4.x version.
 */
public class HintsToOlderVersionUpgradeTest extends DataStaxUpgradeTestBase
{
    @Test
    public void testHintToDataStax40Node() throws Throwable
    {
        testHintToOlderNode(dataStax40Version(), "HCD_1");
    }

    @Test
    public void testHintToApache41Node() throws Throwable
    {
        testHintToOlderNode(Versions.find().getLatest(v41), "CASSANDRA_4");
    }

    private static void testHintToOlderNode(Version version, String mode) throws Throwable
    {
        try (UpgradeableCluster cluster = builder(2, version, config -> {}).start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            restart(cluster, 1, CURRENT_VERSION, mode);
            // the older node doesn't get this change, so it has another schema version
            cluster.coordinator(1).execute(withKeyspace("CREATE TABLE %s.other (pk int PRIMARY KEY)"), ConsistencyLevel.ONE);

            IMessageFilters.Filter noWrites = cluster.filters().outbound().verbs(MUTATION_REQ.id).from(1).to(2).drop();
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"), ConsistencyLevel.ONE);
            noWrites.off();

            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 1")).length == 1);
        }
    }
}
