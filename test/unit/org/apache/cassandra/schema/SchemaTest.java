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
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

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
import org.awaitility.Awaitility;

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
        assertEquals(0, Schema.instance.distributedKeyspaces().size());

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
    public void testSchemaVersionUpdates()
    {
        KeyspaceMetadata ksm = KeyspaceMetadata.create("testSchemaVersionUpdates", KeyspaceParams.simple(1));
        SchemaTransformation.SchemaTransformationResult r = Schema.instance.transform(current -> current.withAddedOrUpdated(ksm));

        Collection<Mutation> mutations = SchemaKeyspace.convertSchemaDiffToMutations(r.diff, FBUtilities.timestampMicros());
        if (Schema.instance.updateHandler instanceof DefaultSchemaUpdateHandler)
        {
            ((DefaultSchemaUpdateHandler) Schema.instance.updateHandler).applyMutations(mutations);
            // now as if a 2nd schema update is received with same data (ie same alter to 2 differnet nodes)
            mutations = SchemaKeyspace.convertSchemaDiffToMutations(r.diff, FBUtilities.timestampMicros());
            ((DefaultSchemaUpdateHandler) Schema.instance.updateHandler).applyMutations(mutations);
            // schema should match the current digest
            assertEquals(SchemaKeyspace.calculateSchemaDigest(), Schema.instance.getVersion());
        }
        Schema.instance.transform(current -> current.without(ksm.name));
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

    /**
     * This test checks that the schema version is updated only after the entire schema change is processed.
     * In particular, we expect that {@link Schema#getVersion()} returns stale schema version as it was before
     * the change, but it does not block. On the other hand, {@link Schema#getDistributedSchemaBlocking()} should block
     * until the schema change is processed and return the new schema version.
     */
    @Test
    public void testGettingSchemaVersion()
    {
        Duration timeout = Duration.ofMillis(DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MILLISECONDS));

        // the listener with a barrier will let us control the schema change process
        CyclicBarrier barrier = new CyclicBarrier(2);
        SchemaChangeListener listener = new SchemaChangeListener()
        {
            @Override
            public void onCreateKeyspace(KeyspaceMetadata keyspace)
            {
                try
                {
                    barrier.await();
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
                catch (BrokenBarrierException e)
                {
                    throw new RuntimeException(e);
                }
            }
        };

        String suffix = String.valueOf(System.currentTimeMillis());
        try
        {
            Schema.instance.registerListener(listener);

            // initial schema version - we will expect it not to change until the entire schema change is processed
            UUID v0 = Schema.instance.getDistributedSchemaBlocking().getVersion();

            // a multi-step schema transformation
            SchemaTransformation transformation = schema -> {
                schema = schema.withAddedOrUpdated(KeyspaceMetadata.create("test1" + suffix, KeyspaceParams.simple(1)));
                schema = schema.withAddedOrUpdated(KeyspaceMetadata.create("test2" + suffix, KeyspaceParams.simple(1)));
                schema = schema.withAddedOrUpdated(KeyspaceMetadata.create("test3" + suffix, KeyspaceParams.simple(1)));
                return schema;
            };

            // schema change is executed async because it is expected to wait for the barrier
            ForkJoinTask<SchemaTransformation.SchemaTransformationResult> resultFuture = ForkJoinPool.commonPool().submit(() -> Schema.instance.transform(transformation, true));

            // let the first statement execute
            barrier.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
            Awaitility.await().atMost(timeout).until(() -> Schema.instance.distributedKeyspaces().containsKeyspace("test1" + suffix));
            assertThat(Schema.instance.getVersion()).isEqualTo(v0); // we should be able to get version unsafely, and it should return stale schema version
            assertThat(resultFuture.isDone()).isFalse(); // the schema change should not be done yet

            // let's query the schema version safely - in particular, this task should not finish until the schema change is done
            ForkJoinTask<UUID> futureSchemaVersion = ForkJoinPool.commonPool().submit(() -> Schema.instance.getDistributedSchemaBlocking().getVersion());

            // let the second statement execute
            barrier.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
            Awaitility.await().atMost(timeout).until(() -> Schema.instance.distributedKeyspaces().containsKeyspace("test2" + suffix));
            assertThat(Schema.instance.getVersion()).isEqualTo(v0); // we should be able to get version unsafely, and it should return stale schema version
            assertThat(resultFuture.isDone()).isFalse(); // the schema change should not be done yet
            assertThat(futureSchemaVersion.isDone()).isFalse(); // the schema version should not be available yet

            // let the third statement execute
            barrier.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
            Awaitility.await().atMost(timeout).until(() -> Schema.instance.distributedKeyspaces().containsKeyspace("test3" + suffix));

            SchemaTransformation.SchemaTransformationResult result = resultFuture.get(timeout.toMillis(), TimeUnit.MILLISECONDS); // the schema change should be done shortly
            assertThat(futureSchemaVersion.isDone()).isTrue(); // the schema version should be available now
            UUID v1 = futureSchemaVersion.get();
            assertThat(v1).isNotEqualTo(v0); // the schema version should be updated
            assertThat(result).isNotNull();
            assertThat(Schema.instance.getVersion()).isEqualTo(v1);
            assertThat(result.after.getVersion()).isEqualTo(v1);
            assertThat(result.before.getVersion()).isEqualTo(v0);
        }
        catch (BrokenBarrierException | TimeoutException | ExecutionException e)
        {
            throw new RuntimeException(e);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
        finally
        {
            Schema.instance.unregisterListener(listener);
            barrier.reset();
            Schema.instance.transform(schema -> schema.without(Arrays.asList("test1" + suffix, "test2" + suffix, "test3" + suffix)));
        }
    }

    private void saveKeyspaces()
    {
        Collection<Mutation> mutations = Arrays.asList(SchemaKeyspace.makeCreateKeyspaceMutation(KeyspaceMetadata.create("ks0", KeyspaceParams.simple(3)), FBUtilities.timestampMicros()).build(),
                                                       SchemaKeyspace.makeCreateKeyspaceMutation(KeyspaceMetadata.create("ks1", KeyspaceParams.simple(3)), FBUtilities.timestampMicros()).build());
        SchemaKeyspace.applyChanges(mutations);
    }
}
