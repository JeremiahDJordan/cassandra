/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cassandra.schema;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Optional;
import java.util.UUID;

import com.google.common.collect.ImmutableMap;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.schema.Keyspaces.KeyspacesDiff;
import org.apache.cassandra.schema.SchemaTransformation.SchemaTransformationResult;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.mock;

public class SchemaTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
        ServerTestUtils.prepareServer();
        Schema.instance.loadFromDisk();
    }

    @Test
    public void testTransKsMigration() throws IOException
    {
        assertEquals(0, Schema.instance.getNonSystemKeyspaces().size());

        Gossiper.instance.start((int) (System.currentTimeMillis() / 1000));
        try
        {
            // add a few.
            saveKeyspaces();
            Schema.instance.reloadSchemaAndAnnounceVersion();

            assertNotNull(Schema.instance.getKeyspaceMetadata("ks0"));
            assertNotNull(Schema.instance.getKeyspaceMetadata("ks1"));

            Schema.instance.transform(keyspaces -> keyspaces.without(Arrays.asList("ks0", "ks1")));

            assertNull(Schema.instance.getKeyspaceMetadata("ks0"));
            assertNull(Schema.instance.getKeyspaceMetadata("ks1"));

            saveKeyspaces();
            Schema.instance.reloadSchemaAndAnnounceVersion();

            assertNotNull(Schema.instance.getKeyspaceMetadata("ks0"));
            assertNotNull(Schema.instance.getKeyspaceMetadata("ks1"));
        }
        finally
        {
            Gossiper.instance.stop();
        }
    }

    @Test
    public void testSchemaManagerMocking()
    {
        Keyspace.unsetInitialized();
        try
        {
            SchemaUpdateHandler updateHandler = mock(SchemaUpdateHandler.class);
            Schema schemaManager = new Schema(false, Keyspaces.of(SchemaKeyspace.metadata(), SystemKeyspace.metadata()), updateHandler);
            assertThat(schemaManager.getKeyspaceMetadata("ks")).isNull();

            KeyspaceMetadata newKs = KeyspaceMetadata.create("ks", KeyspaceParams.simple(1));
            DistributedSchema before = new DistributedSchema(schemaManager.distributedKeyspaces(), schemaManager.getVersion());
            DistributedSchema after = new DistributedSchema(schemaManager.distributedKeyspaces().withAddedOrUpdated(newKs), UUID.randomUUID());
            KeyspacesDiff diff = Keyspaces.diff(before.getKeyspaces(), after.getKeyspaces());
            SchemaTransformationResult transformation = new SchemaTransformationResult(before, after, diff);
            schemaManager.mergeAndUpdateVersion(transformation, true);

            assertThat(schemaManager.getKeyspaceMetadata("ks")).isEqualTo(newKs);
            assertThat(schemaManager.getKeyspaceInstance("ks")).isNull(); // means that we didn't open the keyspace, which is expected since Keyspace is uninitialized
        }
        finally
        {
            Keyspace.setInitialized();
        }
    }

    @Test
    public void testSchemaVersionUpdates() {
        KeyspaceMetadata ksm = KeyspaceMetadata.create("testSchemaVersionUpdates", KeyspaceParams.simple(1));
        SchemaTransformationResult r = Schema.instance.transform(current -> current.withAddedOrUpdated(ksm));

        // later than the transformation's own mutations, and the second replay later than the first
        long timestamp = FBUtilities.timestampMicros() + 1;
        try
        {
            Collection<Mutation> mutations = SchemaKeyspace.convertSchemaDiffToMutations(r.diff, timestamp, timestamp);
            if (Schema.instance.updateHandler instanceof DefaultSchemaUpdateHandler)
            {
                ((DefaultSchemaUpdateHandler) Schema.instance.updateHandler).applyMutations(mutations);
                // now as if a 2nd schema update is received with same data (ie same alter to 2 differnet nodes)
                mutations = SchemaKeyspace.convertSchemaDiffToMutations(r.diff, timestamp + 1, timestamp + 1);
                ((DefaultSchemaUpdateHandler) Schema.instance.updateHandler).applyMutations(mutations);
                // schema should match the current digest
                assertEquals(SchemaKeyspace.calculateSchemaDigest(), Schema.instance.getVersion());
            }
        }
        finally
        {
            Schema.instance.transform(new SchemaTransformation()
            {
                public Keyspaces apply(Keyspaces current)
                {
                    return current.without(ksm.name);
                }

                public Optional<Long> fixedTimestampMicros()
                {
                    return Optional.of(timestamp + 2);
                }
            });
        }
    }

    @Test
    public void testInvalidMultiTableChangeFromPeer()
    {
        String keyspace = "invalid_change_from_peer";
        TableMetadata t1 = table(keyspace, "t1", Int32Type.instance).build();
        TableMetadata t2 = table(keyspace, "t2", Int32Type.instance).build();
        Schema.instance.transform(schema -> schema.withAddedOrUpdated(KeyspaceMetadata.create(keyspace, KeyspaceParams.simple(1), Tables.of(t1, t2))));
        // later than the creation's mutations
        long timestamp = FBUtilities.timestampMicros() + 1;
        try
        {
            KeyspaceMetadata before = Schema.instance.getKeyspaceMetadata(keyspace);
            TableMetadata t1Altered = t1.unbuild().addRegularColumn("w", Int32Type.instance).build();

            // the second table's column changes to a type it can't load over the current one
            TableMetadata t2Incompatible = table(keyspace, "t2", UTF8Type.instance).id(t2.id).build();
            assertNotApplied(before, changes(before, timestamp, t1Altered, t2Incompatible));

            // the second table's row has a compaction class that doesn't exist
            PartitionUpdate.SimpleBuilder unknownClass = PartitionUpdate.simpleBuilder(SchemaKeyspace.metadata().getTableOrViewNullable(SchemaKeyspaceTables.TABLES), keyspace)
                                                                     .timestamp(timestamp);
            unknownClass.row(t2.name).add("compaction", ImmutableMap.of("class", "NoSuchCompactionStrategy"));
            Collection<Mutation> mutations = new ArrayList<>(changes(before, timestamp, t1Altered, t2));
            mutations.add(unknownClass.buildAsMutation());
            assertNotApplied(before, mutations);

            // the second table gets an index whose class doesn't exist
            IndexMetadata unknownClassIndex = IndexMetadata.fromSchemaMetadata("unknown_class_idx", IndexMetadata.Kind.CUSTOM,
                                                                               ImmutableMap.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, "org.apache.cassandra.index.NoSuchIndex",
                                                                                               IndexTarget.TARGET_OPTION_NAME, "v"));
            assertNotApplied(before, changes(before, timestamp, t1Altered, t2.unbuild().indexes(Indexes.of(unknownClassIndex)).build()));

            // the second table gets an index whose class can't be created
            IndexMetadata noConstructorIndex = IndexMetadata.fromSchemaMetadata("no_constructor_idx", IndexMetadata.Kind.CUSTOM,
                                                                                ImmutableMap.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, NoConstructorIndex.class.getName(),
                                                                                                IndexTarget.TARGET_OPTION_NAME, "v"));
            assertNotApplied(before, changes(before, timestamp, t1Altered, t2.unbuild().indexes(Indexes.of(noConstructorIndex)).build()));

            TableMetadata t2Altered = t2.unbuild().addRegularColumn("w", Int32Type.instance).build();
            handler().applyMutations(changes(before, timestamp, t1Altered, t2Altered));
            assertThat(Schema.instance.getTableMetadata(keyspace, "t1")).isEqualTo(t1Altered);
            assertThat(Schema.instance.getTableMetadata(keyspace, "t2")).isEqualTo(t2Altered);
            assertEquals(SchemaKeyspace.calculateSchemaDigest(), Schema.instance.getVersion());
        }
        finally
        {
            Schema.instance.transform(new SchemaTransformation()
            {
                public Keyspaces apply(Keyspaces current)
                {
                    return current.without(keyspace);
                }

                public Optional<Long> fixedTimestampMicros()
                {
                    return Optional.of(timestamp + 1);
                }
            });
        }
    }

    private static TableMetadata.Builder table(String keyspace, String name, AbstractType<?> type)
    {
        return TableMetadata.builder(keyspace, name).addPartitionKeyColumn("pk", Int32Type.instance).addRegularColumn("v", type);
    }

    private static Collection<Mutation> changes(KeyspaceMetadata keyspace, long timestamp, TableMetadata... tables)
    {
        return SchemaTestUtil.changeMutations(keyspace, keyspace.withSwapped(Tables.of(tables)), timestamp);
    }

    private static void assertNotApplied(KeyspaceMetadata keyspace, Collection<Mutation> mutations)
    {
        UUID digest = SchemaKeyspace.calculateSchemaDigest();
        UUID version = Schema.instance.getVersion();
        assertThatThrownBy(() -> handler().applyMutations(mutations)).isInstanceOf(ConfigurationException.class);
        assertThat(SchemaKeyspace.calculateSchemaDigest()).isEqualTo(digest);
        assertThat(SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(keyspace.name)).isEqualTo(keyspace);
        assertThat(Schema.instance.getVersion()).isEqualTo(version);
        assertThat(Schema.instance.getKeyspaceMetadata(keyspace.name)).isEqualTo(keyspace);
        assertThat(Keyspace.open(keyspace.name).getMetadata()).isEqualTo(keyspace);
        for (TableMetadata table : keyspace.tables)
            assertThat(Schema.instance.getTableMetadata(table.id)).isEqualTo(table);
    }

    private static DefaultSchemaUpdateHandler handler()
    {
        return (DefaultSchemaUpdateHandler) Schema.instance.updateHandler;
    }

    public static class NoConstructorIndex extends StubIndex
    {
        private NoConstructorIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }
    }

    @Test
    public void testKeyspaceCreationWhenNotInitialized() {
        Keyspace.unsetInitialized();
        try
        {
            SchemaTestUtil.addOrUpdateKeyspace(KeyspaceMetadata.create("test", KeyspaceParams.simple(1)), true);
            assertNotNull(Schema.instance.getKeyspaceMetadata("test"));
            assertNull(Schema.instance.getKeyspaceInstance("test"));

            SchemaTestUtil.dropKeyspaceIfExist("test", true);
            assertNull(Schema.instance.getKeyspaceMetadata("test"));
            assertNull(Schema.instance.getKeyspaceInstance("test"));
        }
        finally
        {
            Keyspace.setInitialized();
        }

        SchemaTestUtil.addOrUpdateKeyspace(KeyspaceMetadata.create("test", KeyspaceParams.simple(1)), true);
        assertNotNull(Schema.instance.getKeyspaceMetadata("test"));
        assertNotNull(Schema.instance.getKeyspaceInstance("test"));

        SchemaTestUtil.dropKeyspaceIfExist("test", true);
        assertNull(Schema.instance.getKeyspaceMetadata("test"));
        assertNull(Schema.instance.getKeyspaceInstance("test"));
    }

    private void saveKeyspaces()
    {
        Collection<Mutation> mutations = Arrays.asList(SchemaKeyspace.makeCreateKeyspaceMutation(KeyspaceMetadata.create("ks0", KeyspaceParams.simple(3)), FBUtilities.timestampMicros()).build(),
                                                       SchemaKeyspace.makeCreateKeyspaceMutation(KeyspaceMetadata.create("ks1", KeyspaceParams.simple(3)), FBUtilities.timestampMicros()).build());
        SchemaKeyspace.applyChanges(mutations);
    }
}
