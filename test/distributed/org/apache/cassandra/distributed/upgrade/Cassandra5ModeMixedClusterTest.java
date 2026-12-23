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
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.io.sstable.ApacheReadability;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.config.CassandraRelevantProperties.RING_DELAY;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A node of this build in storage_compatibility_mode CASSANDRA_5 beside an Apache node: messaging version 13, Apache's
 * schema tables, equal schema versions, and batches, hints, repair and analyzed index reads across both kinds of node.
 */
public class Cassandra5ModeMixedClusterTest extends ApacheMixedClusterTestBase
{
    // 20 years, so that the cells expire after 2038
    private static final int MAX_TTL = 630720000;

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
    @SuppressWarnings("unchecked")
    public void testModeNodeBesideApacheNode() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(2,
                                                       config -> {
                                                           config.set("user_defined_functions_enabled", true)
                                                                 .set("hinted_handoff_enabled", false);
                                                           if (config.num() == 2)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_5");
                                                       },
                                                       apacheVersion(), CURRENT_VERSION))
        {
            IUpgradeableInstance apache = cluster.get(1);
            IUpgradeableInstance mode = cluster.get(2);
            assertEquals(MessagingService.VERSION_50, (int) ((IInvokableInstance) mode).callOnInstance(() -> MessagingService.current_version));

            String schemaColumns = "SELECT table_name, column_name, kind, position, type FROM system_schema.columns WHERE keyspace_name = 'system_schema'";
            // Apache Cassandra doesn't have hidden_columns, which is empty without views in DSE's format
            Object[][] modeColumns = Arrays.stream(mode.executeInternal(schemaColumns))
                                           .filter(row -> !row[0].equals("hidden_columns"))
                                           .toArray(Object[][]::new);
            assertArrayEquals(apache.executeInternal(schemaColumns), modeColumns);
            assertSchemaAgreement(cluster);

            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"), false, mode);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int, ck int, v text, PRIMARY KEY (pk, ck))"), false, apache);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.counters (pk int PRIMARY KEY, c counter)"), false, mode);
            cluster.schemaChange(withKeyspace("CREATE FUNCTION %s.plus (a int, b int) CALLED ON NULL INPUT RETURNS int " +
                                              "LANGUAGE java AS 'return a == null || b == null ? null : a + b;'"), false, mode);
            assertSchemaAgreement(cluster);

            Map<String, String> compaction = (Map<String, String>) mode.executeInternal("SELECT compaction FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 'counters'", KEYSPACE)[0][0];
            assertEquals("org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy", compaction.get("class"));
            assertThatThrownBy(() -> mode.coordinator().execute(withKeyspace("ALTER TABLE %s.tbl WITH compaction = {'class': 'UnifiedCompactionStrategy', 'adaptive': 'false'}"), ALL))
            .hasMessageContaining("Apache Cassandra 5.0 doesn't support");

            // the batches stay in the batchlog of the other node, which serialized them, and only their replay writes
            // them to that node
            IMessageFilters.Filter keepBatches = cluster.filters().verbs(Verb.BATCH_REMOVE_REQ.id).drop();
            for (int node = 1; node <= 2; node++)
            {
                IMessageFilters.Filter skipReplica = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(node).to(3 - node).drop();
                cluster.coordinator(node).execute("BEGIN BATCH " +
                                                  "INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v) VALUES (?, 0, 'a') USING TTL " + MAX_TTL + "; " +
                                                  "INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v) VALUES (?, 1, 'b'); " +
                                                  "APPLY BATCH", ONE, node, node + 10);
                assertEquals(0, cluster.get(3 - node).executeInternal(withKeyspace("SELECT ck FROM %s.tbl WHERE pk = ") + node).length);
                skipReplica.off();
                cluster.coordinator(node).execute("BEGIN COUNTER BATCH " +
                                                  "UPDATE " + KEYSPACE + ".counters SET c = c + 1 WHERE pk = 0; " +
                                                  "UPDATE " + KEYSPACE + ".counters SET c = c + 2 WHERE pk = ?; " +
                                                  "APPLY BATCH", ALL, node);
            }
            for (IUpgradeableInstance instance : new IUpgradeableInstance[]{ apache, mode })
                assertRows(instance.executeInternal("SELECT version FROM system.batches"), row(MessagingService.VERSION_50));
            keepBatches.off();
            for (int node = 1; node <= 2; node++)
            {
                IUpgradeableInstance replica = cluster.get(3 - node);
                String select = withKeyspace("SELECT ck FROM %s.tbl WHERE pk = ") + node;
                await().atMost(1, TimeUnit.MINUTES).until(() -> {
                    replica.nodetoolResult("replaybatchlog").asserts().success();
                    return replica.executeInternal(select).length == 1;
                });
            }

            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (pk, ck, v) VALUES (100, 0, 'x') IF NOT EXISTS"), ALL);
            assertRows(mode.executeInternal("SELECT most_recent_commit_version FROM system.paxos"), row(MessagingService.VERSION_50));

            for (int node = 1; node <= 2; node++)
            {
                for (int pk = 1; pk <= 2; pk++)
                {
                    Object[][] rows = cluster.coordinator(node).execute(withKeyspace("SELECT ck, v, ttl(v) FROM %s.tbl WHERE pk = ?"), ALL, pk);
                    assertEquals(1, rows.length);
                    assertTrue((int) rows[0][2] > MAX_TTL - 3600);
                    assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT ck, v FROM %s.tbl WHERE pk = ?"), ALL, pk + 10), row(1, "b"));
                }
                for (int pk = 0; pk <= 2; pk++)
                    assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT c FROM %s.counters WHERE pk = ?"), ALL, pk), row(2L));
            }

            // repair with a row on one replica only, from each side
            for (int node = 1; node <= 2; node++)
            {
                int pk = 200 + node;
                cluster.get(node).executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, ck, v) VALUES (?, 0, 'r')"), pk);
                cluster.get(node).nodetoolResult("repair", "-full", KEYSPACE).asserts().success();
                assertEquals(1, cluster.get(3 - node).executeInternal(withKeyspace("SELECT ck FROM %s.tbl WHERE pk = ?"), pk).length);
            }
        }
    }

    @Test
    public void testHintToApacheNodeBehindOnTableCreation() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(2,
                                                       config -> {
                                                           if (config.num() == 2)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_5");
                                                       },
                                                       apacheVersion(), CURRENT_VERSION))
        {
            IUpgradeableInstance apache = cluster.get(1);
            IUpgradeableInstance mode = cluster.get(2);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"), false, mode);
            assertSchemaAgreement(cluster);

            // the Apache node doesn't get the new table, and misses a write to it, which the mode node hints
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
            apache.nodetoolResult("resetlocalschema").asserts().success();
            assertSchemaAgreement(cluster);
            await().atMost(1, TimeUnit.MINUTES).until(() -> apache.executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 1")).length == 1);
        }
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
    public void testSchemaFromApacheNode() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(3,
                                                       config -> {
                                                           if (config.num() > 1)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_5");
                                                       },
                                                       apacheVersion(), CURRENT_VERSION))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"), false, cluster.get(1));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"), false, cluster.get(1));
            for (int pk = 0; pk < 20; pk++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), ALL, pk, pk);

            // a node in the mode bootstraps beside the Apache node and the mode node, and streams the rows of its ranges
            IUpgradeableInstance bootstrapped = bootstrapNode(cluster, CURRENT_VERSION);
            assertSchemaAgreement(cluster);
            assertEquals(20, cluster.coordinator(bootstrapped.config().num()).execute(withKeyspace("SELECT pk FROM %s.tbl"), ALL).length);

            // node 2, in UPGRADING after CASSANDRA_5, gets a change it missed from the Apache node alone
            IUpgradeableInstance upgrading = cluster.get(2);
            upgrading.shutdown().get();
            bootstrapped.shutdown().get();
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH comment = 'from Apache'"), true, cluster.get(1));
            upgrading.config().set("storage_compatibility_mode", "UPGRADING");
            upgrading.startup();
            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> "from Apache".equals(upgrading.executeInternal("SELECT comment FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 'tbl'", KEYSPACE)[0][0]));
        }
    }

    @Test
    public void testCollectionTypesApacheRefuses() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(2,
                                                       config -> {
                                                           if (config.num() == 2)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_5");
                                                       },
                                                       apacheVersion(), CURRENT_VERSION))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"), false, cluster.get(2));
            cluster.schemaChange(withKeyspace("CREATE TYPE %s.inner (a int)"), false, cluster.get(2));

            // Apache refuses these when it loads its schema too
            for (String refused : Arrays.asList("CREATE TABLE %s.refused (k int PRIMARY KEY, s frozen<set<duration>>)",
                                                "CREATE TABLE %s.refused (k int PRIMARY KEY, m map<int, frozen<map<duration, int>>>)",
                                                "CREATE TYPE %s.refused (l list<inner>)",
                                                "CREATE TYPE %s.refused (l list<list<int>>)"))
            {
                assertThatThrownBy(() -> cluster.coordinator(1).execute(withKeyspace(refused), ALL)).hasMessageContaining("not allowed");
                assertThatThrownBy(() -> cluster.coordinator(2).execute(withKeyspace(refused), ALL)).hasMessageContaining("Apache Cassandra 5.0 doesn't support");
            }

            cluster.schemaChange(withKeyspace("CREATE TYPE %s.holder (u inner, l list<frozen<inner>>, fl frozen<list<list<int>>>)"), false, cluster.get(2));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, h frozen<holder>, m map<int, duration>, s frozen<set<tuple<duration, int>>>)"), false, cluster.get(2));
            assertSchemaAgreement(cluster);
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (k, m, s) VALUES (1, {1: 1h}, {(1d, 1)})"), ALL);
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT k FROM %s.tbl")), row(1));
        }
    }

    @Test
    public void testVectorIndexOnDescendingClusteringColumn() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(2,
                                                       config -> {
                                                           // one data directory, which vector indexes need on the path
                                                           config.set("data_file_directories", new String[]{ ((String[]) config.get("data_file_directories"))[0] });
                                                           if (config.num() == 2)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_5");
                                                       },
                                                       apacheVersion(), CURRENT_VERSION))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"), false, cluster.get(2));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int, v vector<float, 2>, PRIMARY KEY (k, v)) WITH CLUSTERING ORDER BY (v DESC)"), false, cluster.get(2));

            // with the index, writes fail on the Apache node
            assertThatThrownBy(() -> cluster.coordinator(2).execute(withKeyspace("CREATE INDEX ON %s.tbl (v) USING 'sai'"), ALL))
            .hasMessageContaining("vector index on descending clustering column v");
            assertSchemaAgreement(cluster);
            for (int node = 1; node <= 2; node++)
                cluster.coordinator(node).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, [1, 2])"), ALL, node);
            assertEquals(2, cluster.get(1).executeInternal(withKeyspace("SELECT k FROM %s.tbl")).length);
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

    @Test
    public void testAnalyzedRestrictionsOnFullPrimaryKey() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(2,
                                                       config -> {
                                                           if (config.num() == 2)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_5");
                                                       },
                                                       apacheVersion(), CURRENT_VERSION))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"), false, cluster.get(2));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, s set<text>, l list<text>, m map<text, text>, t text, v int)"), false, cluster.get(2));
            for (String target : Arrays.asList("s", "l", "keys(m)", "values(m)", "t"))
                cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.tbl (" + target + ") USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}"), false, cluster.get(2));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.tbl (v) USING 'legacy_local_table'"), false, cluster.get(2));
            assertSchemaAgreement(cluster);
            for (int pk = 0; pk < 20; pk++)
                cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (pk, s, l, m, t, v) VALUES (?, {'Apple'}, ['Apple'], {'Apple': 'Pear'}, 'Apple', 1)"), ALL, pk);

            // a row of each node, read from each node; Apache Cassandra 5.0 has no : operator, and its coordinators read
            // v = 1 AND s CONTAINS 'apple' through the legacy index, comparing raw values of s
            for (int replica = 1; replica <= 2; replica++)
            {
                int pk = (int) cluster.get(replica).executeInternal(withKeyspace("SELECT pk FROM %s.tbl LIMIT 1"))[0][0];
                for (int node = 1; node <= 2; node++)
                {
                    for (String restriction : Arrays.asList("t = 'apple'", "t : 'apple'", "s CONTAINS 'apple'", "l CONTAINS 'apple'", "m CONTAINS KEY 'apple'", "m CONTAINS 'pear'", "v = 1 AND s CONTAINS 'apple'"))
                    {
                        if (node == 1 && (restriction.contains(":") || restriction.contains("v = 1")))
                            continue;
                        String select = withKeyspace("SELECT pk FROM %s.tbl WHERE pk = ? AND ") + restriction + " ALLOW FILTERING";
                        assertRows(cluster.coordinator(node).execute(select, ONE, pk), row(pk));
                    }
                }
            }
            assertEquals(20, cluster.coordinator(2).execute(withKeyspace("SELECT pk FROM %s.tbl WHERE v = 1 AND s CONTAINS 'apple' ALLOW FILTERING"), ONE).length);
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
