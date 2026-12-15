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

import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.config.CassandraRelevantProperties.SCHEMA_PULL_INTERVAL_MS;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.apacheVersion;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.bootstrapFirstApache50Node;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertTrue;

public class Apache50HintTest extends DataStaxUpgradeTestBase
{
    @Test
    public void testMissedPushAfterJoin() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(SCHEMA_PULL_INTERVAL_MS, 5000);
             UpgradeableCluster cluster = startCluster(3, config -> {}, apacheVersion(), apacheVersion()))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            for (int n = 1; n <= 2; n++)
                restart(cluster, n, CURRENT_VERSION, "CASSANDRA_5");

            IUpgradeableInstance joined = bootstrapFirstApache50Node(cluster);
            Set<Integer> dropped = ConcurrentHashMap.newKeySet();
            cluster.filters().verbs(Verb.SCHEMA_PUSH_REQ.id).to(3).messagesMatching((from, to, message) -> dropped.add(from)).drop();
            cluster.coordinator(1).execute(withKeyspace("CREATE TABLE %s.missed (k int PRIMARY KEY)"), ONE);
            await().atMost(1, TimeUnit.MINUTES).until(() ->
                joined.executeInternal("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 'missed'", KEYSPACE).length == 1);
            assertTrue(dropped.contains(1));
        }
    }

    @Test
    public void testHintToApacheNodeBehindOnTableCreation() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(SCHEMA_PULL_INTERVAL_MS, 5000);
             UpgradeableCluster cluster = startCluster(2, config -> {}, apacheVersion(), apacheVersion()))
        {
            IUpgradeableInstance mode = cluster.get(2);
            mode.shutdown().get();
            useCassandra5Mode(mode);
            mode.setVersion(CURRENT_VERSION);
            mode.startup();
            cluster.forEach(ClusterUtils::awaitRingHealthy);
            IUpgradeableInstance apache = cluster.get(1);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"), false, mode);
            ClusterUtils.awaitGossipSchemaMatch(cluster);

            // Drop the schema change and a write to the new table while both nodes stay alive.
            IMessageFilters.Filter noSchema = cluster.filters().verbs(Verb.SCHEMA_PUSH_REQ.id, Verb.SCHEMA_PULL_REQ.id).drop();
            mode.coordinator().execute(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"), ONE);
            IMessageFilters.Filter noWrites = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(2).to(1).drop();
            mode.coordinator().execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"), ONE);
            UUID apacheHostId = (UUID) apache.executeInternal("SELECT host_id FROM system.local")[0][0];
            await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) mode).callOnInstance(() -> HintsService.instance.getTotalHintsSize(apacheHostId)) > 0);
            noWrites.off();

            mode.logs().watchFor(Duration.ofMinutes(1), "Not delivering hints to endpoint");
            assertTrue(((IInvokableInstance) mode).callOnInstance(() -> HintsService.instance.getTotalHintsSize(apacheHostId)) > 0);

            noSchema.off();
            await().atMost(1, TimeUnit.MINUTES).until(() ->
                apache.executeInternal("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 'tbl'", KEYSPACE).length == 1);
            ClusterUtils.awaitGossipSchemaMatch(cluster);
            await().atMost(1, TimeUnit.MINUTES).until(() -> apache.executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 1")).length == 1);
        }
    }
}
