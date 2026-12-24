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

import java.util.Objects;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_60_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.assertVersions;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.restart;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

public class Apache60SchemaUpgradeTest extends UpgradeTestBase
{
    @Test
    public void testApacheCMS() throws Throwable
    {
        checkSchema(2);
    }

    @Test
    public void testDataStaxCMS() throws Throwable
    {
        checkSchema(1);
    }

    private void checkSchema(int upgraded) throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        int old = 3 - upgraded;
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set("sasi_indexes_enabled", true), apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int CHECK v > 0)"));
            cluster.get(upgraded).config().set("sasi_indexes_enabled", false);
            restart(cluster, upgraded, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 11, 11);

            // Neither a remote nor a local CMS should see an unsupported change from this coordinator.
            assertThatThrownBy(() -> cluster.coordinator(upgraded).execute(withKeyspace("ALTER TABLE %s.tbl ADD d map<int, frozen<list<'DateRangeType'>>>"), ALL))
            .hasMessageContaining("DateRangeType");

            // An Apache coordinator can use its own UCS options and identifiers, even with a DataStax CMS.
            cluster.schemaChange(withKeyspace("CREATE TYPE %s.geo_distance (x int)"), false, cluster.get(old));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.geo_distance (k int PRIMARY KEY, v int) WITH compaction = " +
                                              "{'class': 'UnifiedCompactionStrategy', 'parallelize_output_shards': 'false'}"),
                                 false, cluster.get(old));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.geo_distance ADD x int"), false, cluster.get(upgraded));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.geo_distance DROP x USING TIMESTAMP 2000"), false, cluster.get(old));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.geo_distance ADD x int"), false, cluster.get(old));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.geo_distance DROP x USING TIMESTAMP 1000"), false, cluster.get(old));

            cluster.schemaChange("CREATE KEYSPACE replayed WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}",
                                 false, cluster.get(upgraded));
            cluster.schemaChange("CREATE TYPE replayed.pair (a int, b text)", false, cluster.get(upgraded));
            cluster.schemaChange("CREATE TABLE replayed.by_value (k int PRIMARY KEY, v int, p frozen<pair>)", false, cluster.get(upgraded));
            cluster.schemaChange("CREATE INDEX v_idx ON replayed.by_value (v) USING 'sai' WITH OPTIONS = {'shards': '2'}",
                                 false, cluster.get(upgraded));
            cluster.coordinator(upgraded).execute("INSERT INTO replayed.by_value (k, v, p) VALUES (1, 7, {a: 3, b: 'z'})", ALL);
            // The Apache coordinator may still see the replica's index build in progress through gossip.
            String query = "SELECT p.a FROM replayed.by_value WHERE v = 7";
            Object[][] rows = await().atMost(1, TimeUnit.MINUTES)
                                     .ignoreExceptionsMatching(t -> t.getMessage() != null && t.getMessage().contains("INDEX_BUILD_IN_PROGRESS"))
                                     .until(() -> cluster.coordinator(old).execute(query, ALL), Objects::nonNull);
            assertRows(rows, row(3));

            // The upgraded node doesn't have this index class.
            cluster.schemaChange("CREATE TABLE replayed.with_sasi (k int PRIMARY KEY, v text)", false, cluster.get(upgraded));
            cluster.schemaChange("CREATE CUSTOM INDEX sasi_idx ON replayed.with_sasi (v) USING 'org.apache.cassandra.index.sasi.SASIIndex'",
                                 false, cluster.get(old));
            cluster.coordinator(old).execute("INSERT INTO replayed.with_sasi (k, v) VALUES (1, 'a')", ALL);

            cluster.schemaChange(withKeyspace("COMMENT ON COLUMN %s.tbl.v IS 'value'"), false, cluster.get(old));
            cluster.schemaChange(withKeyspace("SECURITY LABEL ON COLUMN %s.tbl.v IS 'restricted'"), false, cluster.get(upgraded));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH nodesync = {'enabled': 'false'} AND comment = 'kept'"), false, cluster.get(upgraded));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.dictionary (k int PRIMARY KEY, v text) WITH compression = {'class': 'ZstdDictionaryCompressor'}"), false, cluster.get(old));
            cluster.get(1).nodetoolResult("cms", "snapshot").asserts().success();
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl DROP v"), false, cluster.get(old));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.dictionary ADD label text"), false, cluster.get(upgraded));
            cluster.get(1).nodetoolResult("cms", "snapshot").asserts().success();
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD extra int"), false, cluster.get(upgraded));
            cluster.coordinator(old).execute(withKeyspace("INSERT INTO %s.tbl (k, extra) VALUES (1, 42)"), ALL);

            restart(cluster, old, apache, "NONE");
            restart(cluster, upgraded, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 11, 11);
            for (int i = 1; i <= 2; i++)
            {
                assertRows(cluster.get(i).executeInternal(withKeyspace("SELECT extra FROM %s.tbl WHERE k = 1")), row(42));
                assertRows(cluster.get(i).executeInternal(withKeyspace("SELECT comment FROM system_schema.tables WHERE keyspace_name = '%s' AND table_name = 'tbl'")), row("kept"));
                assertThat(cluster.get(i).executeInternal(withKeyspace("SELECT label FROM %s.dictionary"))).isEmpty();
                assertRows(cluster.get(i).executeInternal(query), row(3));
                assertRows(cluster.get(i).executeInternal("SELECT k FROM replayed.with_sasi WHERE v = 'a' ALLOW FILTERING"), row(1));
            }
        }
    }
}
