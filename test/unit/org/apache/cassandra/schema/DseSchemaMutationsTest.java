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
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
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
 * The schema mutations exchanged with DSE 6.8 and 6.9 nodes: in the DSE modes, none update the column_masks schema
 * table, which DSE doesn't have, and the updates of DSE's own schema tables in DSE's schema changes are left out.
 */
public class DseSchemaMutationsTest extends CQLTester
{
    private static final TableId COLUMN_MASKS = TableId.forSystemTable(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.COLUMN_MASKS);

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
