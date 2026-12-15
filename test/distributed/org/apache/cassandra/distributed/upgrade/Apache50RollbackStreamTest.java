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

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.io.sstable.ApacheReadability;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.apacheVersion;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.bootstrapFirstApache50Node;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class Apache50RollbackStreamTest extends UpgradeTestBase
{
    @Test
    public void testDecommissionOfNodeInUpgradingToApacheNode() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(3,
                                                       config -> {
                                                           if (config.num() == 2)
                                                               config.set("sstable", Map.of("selected_format", "big"));
                                                       }, apacheVersion(), apacheVersion()))
        {
            for (int i = 1; i <= 2; ++i)
            {
                IUpgradeableInstance node = cluster.get(i);
                node.shutdown().get();
                useCassandra5Mode(node);
                node.setVersion(CURRENT_VERSION);
                node.startup();
                ClusterUtils.awaitRingHealthy(node);
            }
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"), false, cluster.get(1));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.indexed (pk int PRIMARY KEY, v text)"), false, cluster.get(1));
            cluster.schemaChange(withKeyspace("CREATE INDEX indexed_v ON %s.indexed (v) USING 'sai'"), false, cluster.get(1));

            // The departing node writes BIG pa and DataStax indexes.
            IUpgradeableInstance departing = cluster.get(2);
            departing.shutdown().get();
            departing.config().set("storage_compatibility_mode", "UPGRADING");
            departing.startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            cluster.forEach(ClusterUtils::awaitRingHealthy);
            for (int pk = 0; pk < 100; pk++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.indexed (pk, v) VALUES (?, 'v')"), ALL, pk);
            departing.flush(KEYSPACE);
            assertTrue(((IInvokableInstance) departing).callOnInstance(() -> {
                for (SSTableReader sstable : Keyspace.open(KEYSPACE).getColumnFamilyStore("indexed").getLiveSSTables())
                {
                    if (sstable.descriptor.version.toFormatAndVersionString().equals("big-pa") &&
                        !ApacheReadability.hasCompleteAaGroups(sstable))
                        return true;
                }
                return false;
            }));
            Set<Integer> departingKeys = keys(departing.executeInternal(withKeyspace("SELECT pk FROM %s.indexed WHERE v = 'v'")));
            assertFalse(departingKeys.isEmpty());

            // The first Apache node needs the schema before it can bootstrap and take over node 2's range.
            IUpgradeableInstance apache = bootstrapFirstApache50Node(cluster);
            Set<Integer> expected = keys(apache.executeInternal(withKeyspace("SELECT pk FROM %s.indexed")));
            expected.addAll(departingKeys);
            departing.nodetoolResult("decommission", "--force").asserts().success();
            assertEquals(expected, keys(apache.executeInternal(withKeyspace("SELECT pk FROM %s.indexed WHERE v = 'v'"))));
        }
    }

    private static Set<Integer> keys(Object[][] rows)
    {
        Set<Integer> keys = new HashSet<>();
        for (Object[] row : rows)
            keys.add((Integer) row[0]);
        return keys;
    }
}
