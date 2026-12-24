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

import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class Apache50SchemaChangeTest extends ApacheMixedClusterTestBase
{
    @Test
    public void testSchemaCreatedOnDataStax() throws Throwable
    {
        Version apache = apacheVersion();
        Assume.assumeTrue(apache.version.getMajor() == 5);
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, apache, CURRENT))
        {
            for (String cql : new String[]{
                "CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}",
                "CREATE TYPE %s.address (street text, zip int)",
                "CREATE TABLE %s.customers (k int PRIMARY KEY, address address, old frozen<address>, name text) " +
                "WITH compaction = {'class': 'LeveledCompactionStrategy', 'sstable_size_in_mb': '80'} " +
                "AND compression = {'class': 'ZstdCompressor', 'compression_level': '5'}",
                "CREATE INDEX names ON %s.customers (name) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}",
                "ALTER TABLE %s.customers DROP old" })
                cluster.schemaChange(withKeyspace(cql), false, cluster.get(2));

            // Keep an address on disk and another in the commit log when Apache restarts.
            String insert = withKeyspace("INSERT INTO %s.customers (k, address, name) VALUES (?, {street: 'Main', zip: 12345}, 'Alice')");
            cluster.coordinator(2).execute(insert, ALL, 1);
            cluster.get(1).flush(KEYSPACE);
            cluster.coordinator(2).execute(insert, ALL, 2);
            assertRefused(cluster, "ALTER TABLE %s.customers DROP address", "cannot drop non-frozen user type column address");

            cluster.get(1).shutdown().get();
            cluster.get(1).startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            cluster.forEach(ClusterUtils::awaitRingHealthy);
            cluster.get(1).nodetoolResult("compact", KEYSPACE, "customers").asserts().success();
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.customers ADD extra int"), false, cluster.get(1));
            for (int key : new int[]{ 1, 2 })
                assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT address.street, address.zip, name FROM %s.customers WHERE k = ?"), key),
                           row("Main", 12345, "Alice"));
        }
    }

    @Test
    public void testMixedSchemaChanges() throws Throwable
    {
        Version apache = apacheVersion();
        Assume.assumeTrue(apache.version.getMajor() == 5);
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set("materialized_views_enabled", true), apache, CURRENT))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v text) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T4, L10, N'}"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD extra int"), false, cluster.get(2));

            assertRefused(cluster, "ALTER TABLE %s.tbl WITH compaction = {'class': 'UnifiedCompactionStrategy', 'adaptive': 'false'}", "adaptive");
            assertRefused(cluster, "ALTER TABLE %s.tbl WITH compression = {'class': 'AdaptiveCompressor'}", "AdaptiveCompressor");
            assertRefused(cluster, "ALTER TABLE %s.tbl ADD d map<int, frozen<list<'DateRangeType'>>>", "DateRangeType");
            assertRefused(cluster, "CREATE INDEX analyzed ON %s.tbl(v) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}", "index_analyzer");

            cluster.schemaChange(withKeyspace("CREATE TYPE %s.inner_type (a int)"), false, cluster.get(2));
            assertRefused(cluster, "CREATE TYPE %s.holder (l list<inner_type>)", "non-frozen type inside");
            assertRefused(cluster, "CREATE TABLE %s.durations (k int PRIMARY KEY, s frozen<set<duration>>)", "duration as a set element");
            assertRefused(cluster, "ALTER TABLE %s.tbl ADD m frozen<map<duration, int>>", "duration as a map key");
            cluster.schemaChange(withKeyspace("CREATE TYPE %s.holder (u inner_type)"), false, cluster.get(2));

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.events (k int, c int, PRIMARY KEY (k, c))"));
            assertRefused(cluster, "CREATE MATERIALIZED VIEW %s.invalid_view AS SELECT * FROM %<s.events " +
                                   "WHERE k IS NOT NULL AND c IS NOT NULL AND c NOT IN (1, 2) PRIMARY KEY (c, k)", "NOT IN");

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.vectors (k int, v vector<float, 2>, PRIMARY KEY (k, v)) WITH CLUSTERING ORDER BY (v DESC)"));
            assertRefused(cluster, "CREATE INDEX descending ON %s.vectors(v) USING 'sai'", "vector index on descending clustering column v");

            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH comment = 'changed on Apache'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v, extra) VALUES (1, 'text', 42)"), ALL);
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT * FROM %s.tbl WHERE k = 1"), ALL), row(1, 42, "text"));
        }
    }

    private static void assertRefused(UpgradeableCluster cluster, String statement, String feature)
    {
        assertThatThrownBy(() -> cluster.coordinator(2).execute(withKeyspace(statement), ALL))
        .hasMessageContaining("Apache Cassandra 5.0")
        .hasMessageContaining(feature);
    }
}
