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

package org.apache.cassandra.service;

import java.util.HashMap;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node in storage_compatibility_mode DSE_6_8 or DSE_6_9, or in UPGRADING after one of them, keeps the definitions of
 * the replicated system keyspaces it loaded, without the auth tables of Cassandra 5.0; in NONE it adds this release's
 * tables and columns.
 */
public class DseSystemKeyspacesTest extends CQLTester
{
    // each test its own, as a dropped keyspace shadows one created again at the fixed timestamp of its generation
    private static final String KEPT = "dse_replicated_kept";
    private static final String OTHER_MODE = "dse_replicated_other_mode";
    private static final String DROPPED = "dse_replicated_dropped";
    private static final String DROPPED_COLUMNS = "dse_replicated_dropped_columns";

    private StorageCompatibilityMode mode;

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restore() throws Throwable
    {
        start(StorageCompatibilityMode.NONE);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        schemaChange("DROP KEYSPACE IF EXISTS " + KEPT);
        schemaChange("DROP KEYSPACE IF EXISTS " + OTHER_MODE);
        schemaChange("DROP KEYSPACE IF EXISTS " + DROPPED);
        schemaChange("DROP KEYSPACE IF EXISTS " + DROPPED_COLUMNS);
    }

    @Test
    public void testKeptUntilNone()
    {
        start(StorageCompatibilityMode.DSE_6_8);
        StorageService.setUpSystemKeyspace(keyspace(KEPT, table(KEPT, "a").build()), 1);
        assertThat(tableNames(KEPT)).containsExactly("a");

        KeyspaceMetadata later = keyspace(KEPT, table(KEPT, "a").addRegularColumn("extra", UTF8Type.instance).build(), table(KEPT, "b").build());
        StorageService.setUpSystemKeyspace(later, 2);
        assertThat(tableNames(KEPT)).containsExactly("a");
        assertThat(extraColumn()).isNull();

        start(StorageCompatibilityMode.UPGRADING);
        StorageService.setUpSystemKeyspace(later, 2);
        assertThat(tableNames(KEPT)).containsExactly("a");
        assertThat(extraColumn()).isNull();
        assertThat(AuthKeyspace.hasCassandra5Tables()).isFalse();

        start(StorageCompatibilityMode.NONE);
        assertThat(AuthKeyspace.hasCassandra5Tables()).isTrue();
        StorageService.setUpSystemKeyspace(later, 2);
        assertThat(tableNames(KEPT)).containsExactlyInAnyOrder("a", "b");
        assertThat(extraColumn()).isNotNull();
    }

    private static ColumnMetadata extraColumn()
    {
        return Schema.instance.getTableMetadata(KEPT, "a").getColumn(UTF8Type.instance.decompose("extra"));
    }

    @Test
    public void testUpgradingAfterOtherMode()
    {
        start(StorageCompatibilityMode.HCD_1);
        start(StorageCompatibilityMode.UPGRADING);
        assertThat(AuthKeyspace.hasCassandra5Tables()).isTrue();
        StorageService.setUpSystemKeyspace(keyspace(OTHER_MODE, table(OTHER_MODE, "a").build()), 1);
        StorageService.setUpSystemKeyspace(keyspace(OTHER_MODE, table(OTHER_MODE, "a").build(), table(OTHER_MODE, "b").build()), 2);
        assertThat(tableNames(OTHER_MODE)).containsExactlyInAnyOrder("a", "b");
    }

    @Test
    public void testDroppedTableAddedInNone() throws Throwable
    {
        start(StorageCompatibilityMode.NONE);
        KeyspaceMetadata definition = keyspace(DROPPED, table(DROPPED, "a").build(), table(DROPPED, "b").build());
        StorageService.setUpSystemKeyspace(definition, 1);
        schemaChange("DROP TABLE " + DROPPED + ".b");

        KeyspaceMetadata later = keyspace(DROPPED, table(DROPPED, "a").build(), table(DROPPED, "b").build(), table(DROPPED, "c").build());
        StorageService.setUpSystemKeyspace(later, 2);
        assertThat(tableNames(DROPPED)).containsExactlyInAnyOrder("a", "b", "c");
        assertRows(execute("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", DROPPED), row("a"), row("b"), row("c"));
        assertRows(execute("SELECT column_name FROM system_schema.columns WHERE keyspace_name = ? AND table_name = 'b'", DROPPED), row("pk"), row("v"));
        assertRows(execute("SELECT writetime(comment) FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 'c'", DROPPED), row(2L));
    }

    @Test
    public void testDroppedColumnsAddedInNone() throws Throwable
    {
        start(StorageCompatibilityMode.NONE);
        KeyspaceMetadata definition = keyspace(DROPPED_COLUMNS, table(DROPPED_COLUMNS, "a").build(), table(DROPPED_COLUMNS, "b").build());
        StorageService.setUpSystemKeyspace(definition, 1);
        schemaChange("DROP TABLE " + DROPPED_COLUMNS + ".b");
        // the table row of b is live again, as when its drop was purged before the drops of its columns
        execute("INSERT INTO system_schema.tables (keyspace_name, table_name) VALUES (?, 'b')", DROPPED_COLUMNS);

        StorageService.setUpSystemKeyspace(definition, 1);
        assertThat(tableNames(DROPPED_COLUMNS)).containsExactlyInAnyOrder("a", "b");
        assertRows(execute("SELECT column_name FROM system_schema.columns WHERE keyspace_name = ? AND table_name = 'b'", DROPPED_COLUMNS), row("pk"), row("v"));
    }

    private static void start(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        ApacheUpgradePath.instance.initialize();
        ApacheUpgradePath.instance.beforeGossipStart(new HashMap<>());
    }

    private static List<String> tableNames(String keyspace)
    {
        return Schema.instance.getKeyspaceMetadata(keyspace).tables.stream().map(t -> t.name).collect(Collectors.toList());
    }

    private static TableMetadata.Builder table(String keyspace, String name)
    {
        return TableMetadata.builder(keyspace, name)
                            .addPartitionKeyColumn("pk", Int32Type.instance)
                            .addRegularColumn("v", Int32Type.instance);
    }

    private static KeyspaceMetadata keyspace(String name, TableMetadata... tables)
    {
        return KeyspaceMetadata.create(name, KeyspaceParams.simple(1), Tables.of(tables));
    }
}
