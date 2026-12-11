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

package org.apache.cassandra.schema;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.UnknownTableException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The schema mutations exchanged with DSE nodes: in the DSE modes, none update the column_masks schema table, which DSE
 * doesn't have, and the updates of DSE 6's own schema tables in its schema changes are left out; in DSE_5_1 they have
 * DSE 5.1's tables and columns only.
 */
public class DseSchemaMutationsTest extends CQLTester
{
    private static final TableId COLUMN_MASKS = TableId.forSystemTable(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.COLUMN_MASKS);

    // the columns of DSE 5.1.51's schema tables, from its SchemaKeyspace
    private static final Map<String, Set<String>> DSE_51_COLUMNS =
        ImmutableMap.<String, Set<String>>builder()
                    .put("keyspaces", ImmutableSet.of("durable_writes", "replication"))
                    .put("tables", ImmutableSet.of("bloom_filter_fp_chance", "caching", "comment", "compaction", "compression", "crc_check_chance",
                                                   "dclocal_read_repair_chance", "default_time_to_live", "extensions", "flags", "gc_grace_seconds", "id",
                                                   "max_index_interval", "memtable_flush_period_in_ms", "min_index_interval", "read_repair_chance",
                                                   "speculative_retry", "cdc"))
                    .put("columns", ImmutableSet.of("clustering_order", "column_name_bytes", "kind", "position", "type"))
                    .put("dropped_columns", ImmutableSet.of("dropped_time", "type"))
                    .put("triggers", ImmutableSet.of("options"))
                    .put("views", ImmutableSet.of("base_table_id", "base_table_name", "where_clause", "bloom_filter_fp_chance", "caching", "comment",
                                                  "compaction", "compression", "crc_check_chance", "dclocal_read_repair_chance", "default_time_to_live",
                                                  "extensions", "gc_grace_seconds", "id", "include_all_columns", "max_index_interval",
                                                  "memtable_flush_period_in_ms", "min_index_interval", "read_repair_chance", "speculative_retry", "cdc"))
                    .put("indexes", ImmutableSet.of("kind", "options"))
                    .put("types", ImmutableSet.of("field_names", "field_types"))
                    .put("functions", ImmutableSet.of("argument_names", "body", "language", "return_type", "called_on_null_input"))
                    .put("aggregates", ImmutableSet.of("final_func", "initcond", "return_type", "state_func", "state_type"))
                    .build();

    @After
    public void restore()
    {
        start(StorageCompatibilityMode.NONE);
    }

    @Test
    public void testNoColumnMasksInDseModes()
    {
        TableMetadata table = CreateTableStatement.parse("CREATE TABLE t (k int PRIMARY KEY, v int)", "dse_masks").build();
        KeyspaceMetadata keyspace = KeyspaceMetadata.create("dse_masks", KeyspaceParams.simple(1), Tables.of(table));
        Keyspaces created = Keyspaces.of(keyspace);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");

        start(StorageCompatibilityMode.NONE);
        assertThat(tables(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), created), FBUtilities.timestampMicros()))).contains(COLUMN_MASKS);
        assertThat(tables(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(created, Keyspaces.none()), FBUtilities.timestampMicros()))).contains(COLUMN_MASKS);
        assertThat(tables(SchemaKeyspace.convertSchemaToMutations())).contains(COLUMN_MASKS);

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9, StorageCompatibilityMode.DSE_5_1 })
        {
            start(mode);
            assertThat(tables(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), created), FBUtilities.timestampMicros()))).doesNotContain(COLUMN_MASKS);
            assertThat(tables(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(created, Keyspaces.none()), FBUtilities.timestampMicros()))).doesNotContain(COLUMN_MASKS);
            assertThat(tables(SchemaKeyspace.convertSchemaToMutations())).doesNotContain(COLUMN_MASKS);
        }
    }

    @Test
    public void testDseSchemaTablesLeftOut() throws IOException
    {
        // a DROP KEYSPACE made on DSE deletes the keyspace's partition of each of DSE's schema tables, as DSE defines them
        TableMetadata keyspaces = Schema.instance.getTableMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.KEYSPACES);
        TableMetadata edges = CreateTableStatement.parse("CREATE TABLE edges (keyspace_name text, table_name text, label_name text, from_table text, " +
                                                         "from_partition_key_columns frozen<list<text>>, from_clustering_columns frozen<list<text>>, " +
                                                         "to_table text, to_partition_key_columns frozen<list<text>>, to_clustering_columns frozen<list<text>>, " +
                                                         "PRIMARY KEY ((keyspace_name), table_name, label_name))", SchemaConstants.SCHEMA_KEYSPACE_NAME)
                                                  .id(TableId.forSystemTable(SchemaConstants.SCHEMA_KEYSPACE_NAME, "edges"))
                                                  .build();
        long timestamp = FBUtilities.timestampMicros();
        long now = FBUtilities.nowInSeconds();
        TableMetadata hiddenColumns = Schema.instance.getTableMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.HIDDEN_COLUMNS);
        Mutation drop = new Mutation.PartitionUpdateCollector(SchemaConstants.SCHEMA_KEYSPACE_NAME, keyspaces.partitioner.decorateKey(UTF8Type.instance.decompose("dropped")))
                        .add(PartitionUpdate.fullPartitionDelete(keyspaces, UTF8Type.instance.decompose("dropped"), timestamp, now))
                        .add(PartitionUpdate.fullPartitionDelete(edges, UTF8Type.instance.decompose("dropped"), timestamp, now))
                        .add(PartitionUpdate.fullPartitionDelete(hiddenColumns, UTF8Type.instance.decompose("dropped"), timestamp, now))
                        .build();

        Collection<Mutation> received = roundTrip(Arrays.asList(drop), MessagingService.VERSION_3014);
        assertThat(received).hasSize(1);
        assertThat(received.iterator().next().getTableIds()).containsExactlyInAnyOrder(keyspaces.id, hiddenColumns.id);

        assertThatThrownBy(() -> roundTrip(Arrays.asList(drop), MessagingService.current_version)).isInstanceOf(UnknownTableException.class);
    }

    /**
     * In DSE_5_1 the schema rows, as pushed and as answered to a pull, have only the tables and columns of DSE 5.1.51's
     * schema tables, those of Apache Cassandra 3.11, cdc included.
     */
    @Test
    public void testDse51Layout() throws Throwable
    {
        start(StorageCompatibilityMode.DSE_5_1);
        String type = createType("CREATE TYPE %s (a int, b text)");
        String table = createTable("CREATE TABLE %s (k int, c int, s int static, v text, l list<int>, u frozen<" + type + ">, PRIMARY KEY (k, c)) " +
                                   "WITH compaction = {'class': 'LeveledCompactionStrategy'}");
        schemaChange("ALTER TABLE " + KEYSPACE + '.' + table + " DROP s");
        schemaChange("ALTER TABLE " + KEYSPACE + '.' + table + " WITH speculative_retry = 'NEVER'");
        createIndex("CREATE INDEX ON %s (v) USING 'legacy_local_table'");
        String function = createFunction(KEYSPACE, "int, int", "CREATE FUNCTION %s (a int, b int) CALLED ON NULL INPUT RETURNS int " +
                                                               "LANGUAGE java AS 'return a == null || b == null ? null : a + b;'");
        createAggregate(KEYSPACE, "int", "CREATE AGGREGATE %s (int) SFUNC " + shortFunctionName(function) + " STYPE int INITCOND 0");

        Collection<Mutation> pullAnswer = SchemaKeyspace.convertSchemaToMutations();
        assertDse51Columns(pullAnswer);
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE);
        assertDse51Columns(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), Keyspaces.of(keyspace)), FBUtilities.timestampMicros()));
        assertThat(pullAnswer.stream().flatMap(mutation -> mutation.getPartitionUpdates().stream())
                             .filter(update -> update.metadata().name.equals(SchemaKeyspaceTables.TABLES) &&
                                               UTF8Type.instance.compose(update.partitionKey().getKey()).equals(KEYSPACE)))
                  .isNotEmpty()
                  .allMatch(update -> update.columns().contains(update.metadata().getColumn(ColumnIdentifier.getInterned("cdc", true))));
    }

    private static void assertDse51Columns(Collection<Mutation> mutations)
    {
        for (Mutation mutation : mutations)
        {
            for (PartitionUpdate update : mutation.getPartitionUpdates())
            {
                String table = update.metadata().name;
                assertThat(DSE_51_COLUMNS).containsKey(table);
                for (ColumnMetadata column : update.columns())
                    assertThat(DSE_51_COLUMNS.get(table)).as(table).contains(column.name.toString());
            }
        }
    }

    private static Collection<Mutation> roundTrip(List<Mutation> mutations, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            SchemaMutationsSerializer.instance.serialize(mutations, out, version);
            return SchemaMutationsSerializer.instance.deserialize(new DataInputBuffer(out.getData()), version);
        }
    }

    private static Set<TableId> tables(Collection<Mutation> mutations)
    {
        return mutations.stream().flatMap(mutation -> mutation.getTableIds().stream()).collect(Collectors.toSet());
    }

    private static void start(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        ApacheUpgradePath.instance.initialize();
        ApacheUpgradePath.instance.beforeGossipStart(new HashMap<>());
    }
}
