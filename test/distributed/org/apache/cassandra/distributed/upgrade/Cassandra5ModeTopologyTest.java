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
import java.util.Set;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.ApacheReadability;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.apache.cassandra.config.CassandraRelevantProperties.RING_DELAY;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Bootstraps and decommissions in clusters of nodes of this build in storage_compatibility_mode CASSANDRA_5 and Apache
 * nodes.
 */
public class Cassandra5ModeTopologyTest extends ApacheMixedClusterTestBase
{
    private static final WithProperties properties = new WithProperties();

    @BeforeClass
    public static void setRingDelay()
    {
        properties.set(RING_DELAY, 5000); // slept in by the bootstraps and decommissions
    }

    @AfterClass
    public static void resetRingDelay()
    {
        properties.close();
    }

    @Test
    public void testApacheNodeBootstrapsFromModeNode() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(3,
                                                       config -> {
                                                           if (config.num() == 2)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_5");
                                                       },
                                                       apacheVersion(), CURRENT_VERSION))
        {
            // with two replicas, the new node takes a range from each node, and that of the mode node from it
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"), false, cluster.get(2));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.indexed (pk int PRIMARY KEY, v text)"), false, cluster.get(2));
            cluster.schemaChange(withKeyspace("CREATE INDEX indexed_v ON %s.indexed (v) USING 'sai'"), false, cluster.get(2));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.plain (pk int PRIMARY KEY, v text)"), false, cluster.get(2));
            assertSchemaAgreement(cluster);
            for (int pk = 0; pk < 100; pk++)
            {
                cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.indexed (pk, v) VALUES (?, 'v')"), ALL, pk);
                cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.plain (pk, v) VALUES (?, 'v')"), ALL, pk);
            }
            cluster.forEach(instance -> instance.flush(KEYSPACE));

            IUpgradeableInstance apache = bootstrapNode(cluster, apacheVersion());
            assertTrue(apache.executeInternal(withKeyspace("SELECT pk FROM %s.indexed")).length > 0);
            assertTrue(apache.executeInternal(withKeyspace("SELECT pk FROM %s.plain")).length > 0);
            for (int node = 1; node <= 3; node++)
            {
                assertEquals(100, cluster.coordinator(node).execute(withKeyspace("SELECT pk FROM %s.indexed WHERE v = 'v'"), ONE).length);
                assertEquals(100, cluster.coordinator(node).execute(withKeyspace("SELECT pk FROM %s.plain"), ONE).length);
            }
        }
    }

    @Test
    public void testDecommissionOfNodeInUpgradingToApacheNode() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(3,
                                                       config -> config.set("storage_compatibility_mode", "CASSANDRA_5"),
                                                       CURRENT_VERSION, CURRENT_VERSION))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"), false, cluster.get(1));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.indexed (pk int PRIMARY KEY, v text)"), false, cluster.get(1));
            cluster.schemaChange(withKeyspace("CREATE INDEX indexed_v ON %s.indexed (v) USING 'sai'"), false, cluster.get(1));

            // node 2 has left the mode, and its rows have indexes of our formats
            IUpgradeableInstance departing = cluster.get(2);
            departing.shutdown().get();
            departing.config().set("storage_compatibility_mode", "UPGRADING");
            departing.startup();
            awaitLiveMembers(cluster);
            for (int pk = 0; pk < 100; pk++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.indexed (pk, v) VALUES (?, 'v')"), ALL, pk);
            departing.flush(KEYSPACE);
            assertTrue(((IInvokableInstance) departing).callOnInstance(() -> {
                for (SSTableReader sstable : Keyspace.open(KEYSPACE).getColumnFamilyStore("indexed").getLiveSSTables())
                {
                    if (!ApacheReadability.hasCompleteAaGroups(sstable))
                        return true;
                }
                return false;
            }));
            Set<Integer> departingKeys = keys(departing.executeInternal(withKeyspace("SELECT pk FROM %s.indexed WHERE v = 'v'")));
            assertFalse(departingKeys.isEmpty());

            // an Apache node takes node 2's range when node 2 is decommissioned
            IUpgradeableInstance apache = bootstrapNode(cluster, apacheVersion());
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
