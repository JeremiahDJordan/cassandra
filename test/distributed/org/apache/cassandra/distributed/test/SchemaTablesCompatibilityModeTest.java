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
package org.apache.cassandra.distributed.test;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

public class SchemaTablesCompatibilityModeTest extends TestBaseImpl
{
    // the columns of Cassandra 4.1's system_schema.tables and views; Cassandra 5.0 adds allow_auto_snapshot and
    // incremental_backups, and auto_repair with -Dcassandra.autorepair.enable=true
    private static final Set<String> CASSANDRA_4_1_TABLES = ImmutableSet.of("keyspace_name", "table_name", "bloom_filter_fp_chance", "caching", "comment", "compaction", "compression",
                                                                            "memtable", "crc_check_chance", "dclocal_read_repair_chance", "default_time_to_live", "extensions", "flags",
                                                                            "gc_grace_seconds", "id", "max_index_interval", "memtable_flush_period_in_ms", "min_index_interval",
                                                                            "read_repair_chance", "speculative_retry", "additional_write_policy", "cdc", "read_repair");
    private static final Set<String> CASSANDRA_4_1_VIEWS = ImmutableSet.of("keyspace_name", "view_name", "base_table_id", "base_table_name", "where_clause", "bloom_filter_fp_chance",
                                                                           "caching", "comment", "compaction", "compression", "memtable", "crc_check_chance", "dclocal_read_repair_chance",
                                                                           "default_time_to_live", "extensions", "gc_grace_seconds", "id", "include_all_columns", "max_index_interval",
                                                                           "memtable_flush_period_in_ms", "min_index_interval", "read_repair_chance", "speculative_retry",
                                                                           "additional_write_policy", "cdc", "read_repair");
    private static final Set<String> CASSANDRA_5_0_ADDED = ImmutableSet.of("allow_auto_snapshot", "incremental_backups");

    @Test
    public void testTablesColumnsInCassandraModes() throws Throwable
    {
        for (boolean autoRepair : new boolean[]{ false, true })
        {
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.AUTOREPAIR_ENABLE, autoRepair))
            {
                assertColumns(StorageCompatibilityMode.CASSANDRA_4, CASSANDRA_4_1_TABLES, CASSANDRA_4_1_VIEWS);
                Set<String> added = autoRepair ? Sets.union(CASSANDRA_5_0_ADDED, ImmutableSet.of("auto_repair")) : CASSANDRA_5_0_ADDED;
                assertColumns(StorageCompatibilityMode.CASSANDRA_5, Sets.union(CASSANDRA_4_1_TABLES, added), Sets.union(CASSANDRA_4_1_VIEWS, added));
            }
        }
    }

    /**
     * DataStax 5.0 writes allow_auto_snapshot and incremental_backups in HCD_1 too, as HCD_2 does. A node restarted from
     * UPGRADING back into HCD_1 replays the compaction_history rows written in UPGRADING.
     */
    @Test
    public void testSwitchToHcd1ModeWithoutDrain() throws Throwable
    {
        try (Cluster cluster = init(Cluster.create(1, config -> config.set("materialized_views_enabled", true)
                                                                      .set("storage_compatibility_mode", StorageCompatibilityMode.HCD_1.toString()))))
        {
            restart(cluster, StorageCompatibilityMode.UPGRADING);
            createTableAndView(cluster, "flushed");

            // only in the commit log: compaction_history rows with compaction_properties
            CassandraRelevantProperties.UNSAFE_SYSTEM.setBoolean(true);
            try
            {
                for (int i = 0; i < 2; i++)
                {
                    cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".flushed (k, v) VALUES (?, 1)", ALL, i);
                    cluster.get(1).flush(KEYSPACE);
                }
                cluster.get(1).forceCompact(KEYSPACE, "flushed");
                cluster.get(1).shutdown().get();
            }
            finally
            {
                CassandraRelevantProperties.UNSAFE_SYSTEM.reset();
            }
            cluster.get(1).config().set("storage_compatibility_mode", StorageCompatibilityMode.HCD_1.toString());
            cluster.get(1).startup();

            cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".flushed (k, v) VALUES (5, 2)", ALL);
            assertRows(cluster.coordinator(1).execute("SELECT v FROM " + KEYSPACE + ".flushed WHERE k = 5", ALL), row(2));
            assertRows(cluster.coordinator(1).execute("SELECT table_name, allow_auto_snapshot, incremental_backups FROM system_schema.tables WHERE keyspace_name = ?", ALL, KEYSPACE),
                       row("flushed", false, false));
            assertRows(cluster.coordinator(1).execute("SELECT view_name, allow_auto_snapshot, incremental_backups FROM system_schema.views WHERE keyspace_name = ?", ALL, KEYSPACE),
                       row("flushed_view", false, false));
            // the schema a node loads from its schema tables in gossip mode
            assertThat(cluster.get(1).callOnInstance(() -> {
                Set<String> enabled = new HashSet<>();
                SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).tablesAndViews().forEach(table -> {
                    if (table.params.allowAutoSnapshot || table.params.incrementalBackups)
                        enabled.add(table.name);
                });
                return enabled;
            })).isEmpty();

            cluster.get(1).flush(SchemaConstants.SYSTEM_KEYSPACE_NAME);
            assertThat(sstableColumns(cluster, SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.COMPACTION_HISTORY)).doesNotContain("compaction_properties");
        }
    }

    private static void createTableAndView(Cluster cluster, String table)
    {
        cluster.schemaChange("CREATE TABLE " + KEYSPACE + '.' + table + " (k int PRIMARY KEY, v int) WITH allow_auto_snapshot = false AND incremental_backups = false");
        cluster.schemaChange("CREATE MATERIALIZED VIEW " + KEYSPACE + '.' + table + "_view AS SELECT * FROM " + KEYSPACE + '.' + table
                             + " WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k) WITH allow_auto_snapshot = false AND incremental_backups = false");
    }

    /**
     * A node restarted from HCD_2 into UPGRADING keeps the schema tables of the HCD_2 family, and replays its commit log
     * in HCD_2.
     */
    @Test
    public void testSwitchFromUpgradingToHcd2ModeWithoutDrain() throws Throwable
    {
        try (Cluster cluster = init(Cluster.create(1, config -> config.set("accord.enabled", true)
                                                                      .set("storage_compatibility_mode", StorageCompatibilityMode.HCD_2.toString()))))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".flushed (k int PRIMARY KEY, v int)");
            restart(cluster, StorageCompatibilityMode.UPGRADING);
            assertThat(cluster.coordinator(1).executeWithResult("SELECT * FROM system_schema.keyspaces", ALL).names()).doesNotContain("fast_path");
            assertThat(cluster.coordinator(1).executeWithResult("SELECT * FROM system_schema.tables", ALL).names()).doesNotContain("fast_path", "auto_repair");

            // only in the commit log: a keyspace's schema rows and a table's row
            CassandraRelevantProperties.UNSAFE_SYSTEM.setBoolean(true);
            try
            {
                cluster.schemaChange("CREATE KEYSPACE logged_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
                cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".flushed (k, v) VALUES (5, 2)", ALL);
                cluster.get(1).shutdown().get();
            }
            finally
            {
                CassandraRelevantProperties.UNSAFE_SYSTEM.reset();
            }
            cluster.get(1).config().set("storage_compatibility_mode", StorageCompatibilityMode.HCD_2.toString());
            cluster.get(1).startup();

            assertRows(cluster.coordinator(1).execute("SELECT v FROM " + KEYSPACE + ".flushed WHERE k = 5", ALL), row(2));
            assertRows(cluster.get(1).executeInternal("SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = 'logged_ks'"), row("logged_ks"));

            cluster.get(1).flush(SchemaConstants.SCHEMA_KEYSPACE_NAME);
            cluster.get(1).forceCompact(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.KEYSPACES);
            cluster.get(1).forceCompact(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.TABLES);
            assertThat(sstableColumns(cluster, SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.KEYSPACES)).doesNotContain("fast_path");
            assertThat(sstableColumns(cluster, SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.TABLES)).doesNotContain("fast_path", "auto_repair");
        }
    }

    private static void restart(Cluster cluster, StorageCompatibilityMode mode) throws Exception
    {
        cluster.get(1).shutdown().get();
        cluster.get(1).config().set("storage_compatibility_mode", mode.toString());
        cluster.get(1).startup();
    }

    private static void assertColumns(StorageCompatibilityMode mode, Set<String> tables, Set<String> views) throws Exception
    {
        try (Cluster cluster = init(Cluster.create(1, config -> config.set("sstable", Map.of("selected_format", "big"))
                                                                      .set("storage_compatibility_mode", mode.toString()))))
        {
            assertThat(cluster.coordinator(1).executeWithResult("SELECT * FROM system_schema.tables", ALL).names()).as(mode + " tables").containsExactlyInAnyOrderElementsOf(tables);
            assertThat(cluster.coordinator(1).executeWithResult("SELECT * FROM system_schema.views", ALL).names()).as(mode + " views").containsExactlyInAnyOrderElementsOf(views);
        }
    }

    private static Set<String> sstableColumns(Cluster cluster, String keyspace, String table)
    {
        return cluster.get(1).callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
            Set<String> columns = new HashSet<>();
            for (SSTableReader sstable : cfs.getLiveSSTables())
            {
                for (ColumnMetadata column : sstable.header.columns())
                    columns.add(column.name.toString());
            }
            return columns;
        });
    }
}
