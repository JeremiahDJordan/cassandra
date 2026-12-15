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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.config.CassandraRelevantProperties.SCHEMA_PULL_INTERVAL_MS;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.apacheVersion;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.awaitMigrationDelay;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.bootstrapFirstApache50Node;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class Apache50RollbackSchemaTest extends DataStaxUpgradeTestBase
{
    @Test
    public void testReplacementInCassandra5() throws Throwable
    {
        replace("CASSANDRA_5");
    }

    @Test
    public void testReplacementInUpgrading() throws Throwable
    {
        replace("UPGRADING");
    }

    @Test
    public void testReplacementBeforeInitialization() throws Throwable
    {
        replace("NONE");
    }

    private static void replace(String lastMode) throws Throwable
    {
        Version apache = apacheVersion();
        try (WithProperties properties = new WithProperties().set(SCHEMA_PULL_INTERVAL_MS, 5000);
             UpgradeableCluster cluster = startCluster(3, config -> {}, apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY)"));
            for (int k = 0; k < 100; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k) VALUES (?)"), ALL, k);
            cluster.forEach(node -> node.flush(KEYSPACE));

            for (String mode : new String[]{ "CASSANDRA_5", "UPGRADING", "NONE" })
            {
                for (int n = 1; n <= 2; n++)
                    restart(cluster, n, CURRENT_VERSION, mode);
                if (mode.equals(lastMode))
                    break;
            }

            int version = lastMode.equals("CASSANDRA_5") ? MessagingService.VERSION_50 : MessagingService.VERSION_DS_30;
            Apache50ReadRefusalTest.assertKnownVersion(cluster, 1, 2, version);
            String insert = withKeyspace("INSERT INTO %s.tbl (k) VALUES (?)");
            String select = withKeyspace("SELECT k FROM %s.tbl");
            cluster.coordinator(1).execute(insert, ALL, 100);
            assertEquals(101, cluster.coordinator(1).execute(select, ALL).length);

            // No Apache node remains to answer schema pulls. Lose the first push from each donor.
            Set<Integer> dropped = ConcurrentHashMap.newKeySet();
            cluster.filters().verbs(Verb.SCHEMA_PUSH_REQ.id).to(3).messagesMatching((from, to, message) -> dropped.add(from)).drop();
            IUpgradeableInstance replacement = bootstrapFirstApache50Node(cluster);
            assertFalse(dropped.isEmpty());
            Apache50ReadRefusalTest.assertKnownVersion(cluster, 1, 3, MessagingService.VERSION_50);
            assertTrue(replacement.executeInternal(select).length > 0);

            if (version == MessagingService.VERSION_DS_30)
            {
                // Apache won't push to a node advertising version 120.
                awaitMigrationDelay();
                cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD v int"), false, replacement, 10, TimeUnit.SECONDS);
            }

            cluster.get(2).nodetoolResult("decommission", "--force").asserts().success();
            cluster.coordinator(1).execute(insert, ALL, 101);
            assertEquals(102, replacement.executeInternal(select).length);
            assertEquals(102, cluster.coordinator(1).execute(select, ALL).length);
        }
    }
}
