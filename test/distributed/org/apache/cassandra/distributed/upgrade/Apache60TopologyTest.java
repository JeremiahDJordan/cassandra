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

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.io.sstable.ApacheReadability;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_60_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.assertVersions;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.restart;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.bootstrapNode;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class Apache60TopologyTest extends UpgradeTestBase
{
    @Test
    public void testRepairAcrossBothRolls() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v text)"));
            restart(cluster, 1, CURRENT_VERSION, "CASSANDRA_6");
            Apache50ReadRefusalTest.assertKnownVersion(cluster, 1, 2, 14);
            Apache50RepairTest.repairBothWays(cluster, 0);
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            Apache50ReadRefusalTest.assertKnownVersion(cluster, 1, 2, 14);
            restart(cluster, 2, CURRENT_VERSION, "UPGRADING");
            Apache50ReadRefusalTest.assertKnownVersion(cluster, 2, 1, 14);
            Apache50RepairTest.repairBothWays(cluster, 10);
            restart(cluster, 1, CURRENT_VERSION, "UPGRADING");
            assertVersions(cluster, 1010, 1010);
            for (int n = 1; n <= 2; n++)
                restart(cluster, n, CURRENT_VERSION, "NONE");
            Apache50RepairTest.repairBothWays(cluster, 20);
        }
    }

    @Test
    public void testRepairWithApacheReplacement() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(3, config -> {}, apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v text)"));
            restart(cluster, 1, CURRENT_VERSION, "CASSANDRA_6");
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            restart(cluster, 1, CURRENT_VERSION, "UPGRADING");
            bootstrapNode(cluster, apache);

            for (int source : new int[]{ 1, 3 })
            {
                cluster.get(source).executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, 'r')"), source);
                cluster.get(source).nodetoolResult("repair", "-full", KEYSPACE).asserts().success();
                for (int n = 1; n <= 3; n++)
                    assertRows(cluster.get(n).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = ?"), source), row("r"));
            }
        }
    }

    @Test
    public void testReplacementRollbackDuringUpgrading() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(3, config -> {}, apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.indexed (pk int PRIMARY KEY, v text)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX indexed_v ON %s.indexed (v) USING 'sai'"));
            restart(cluster, 1, CURRENT_VERSION, "CASSANDRA_6");
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            restart(cluster, 2, CURRENT_VERSION, "UPGRADING");
            assertVersions(cluster, 10, 1010);

            // Only the non-CMS member has started writing DataStax index components.
            IUpgradeableInstance departing = cluster.get(2);
            for (int pk = 0; pk < 100; pk++)
                cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.indexed (pk, v) VALUES (?, 'v')"), ALL, pk);
            cluster.forEach(node -> node.flush(KEYSPACE));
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

            IUpgradeableInstance replacement = bootstrapNode(cluster, apache);
            // Only this small test cluster drops below the replication factor of the system keyspaces.
            departing.nodetoolResult("decommission", "--force").asserts().success();
            String query = withKeyspace("SELECT pk FROM %s.indexed WHERE v = 'v'");
            assertTrue(keys(replacement.executeInternal(query)).containsAll(departingKeys));
            Set<Integer> expected = new HashSet<>();
            for (int pk = 0; pk < 100; pk++)
                expected.add(pk);
            assertEquals(expected, keys(replacement.coordinator().execute(query, ALL)));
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
