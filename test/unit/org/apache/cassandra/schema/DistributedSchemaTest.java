/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.schema;

import java.util.Collections;
import java.util.HashMap;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.reads.PercentileSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.repair.ReadRepairStrategy;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class DistributedSchemaTest
{

    @BeforeClass
    public static void beforeClass()
    {
        ServerTestUtils.prepareServerNoRegister();
    }

    @Test
    public void fromSystemTablesPreservesExistingSchemaProperties()
    {
        TableMetadata defaultTable  = AuthKeyspace.metadata().tables.getNullable(AuthKeyspace.ROLES);
        TableMetadata modifiedTable = defaultTable.unbuild()
                                                  .id(TableId.fromLong(0))
                                                  .comment("Testing")
                                                  .gcGraceSeconds(60)
                                                  .compaction(CompactionParams.lcs(new HashMap<>()))
                                                  .speculativeRetry(new PercentileSpeculativeRetryPolicy(50.0))
                                                  .build();
        assertThat(modifiedTable).isNotEqualTo(defaultTable);

        TableMetadata nonstandard = TableMetadata.builder(SchemaConstants.AUTH_KEYSPACE_NAME, "nonstandard")
                                                 .addPartitionKeyColumn("pk", Int32Type.instance)
                                                 .comment("A non-standard table that should be preserved")
                                                 .params(TableParams.builder(SchemaConstants.AUTH_KEYSPACE_NAME).readRepair(ReadRepairStrategy.NONE).build())
                                                 .build();
        KeyspaceMetadata km = KeyspaceMetadata.create(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                      KeyspaceParams.simple(3),
                                                      Tables.of(modifiedTable, nonstandard));

        DistributedSchema schema = DistributedSchema.fromSystemTables(Keyspaces.of(km), UUID.randomUUID());
        KeyspaceMetadata merged = schema.getKeyspaceMetadata(SchemaConstants.AUTH_KEYSPACE_NAME);
        assertThat(merged.getTableOrViewNullable(AuthKeyspace.ROLES)).isEqualTo(modifiedTable);
        assertThat(merged.getTableOrViewNullable("nonstandard")).isEqualTo(nonstandard);

        // check all other default tables in the auth keyspace were included in the merged schema
        AuthKeyspace.metadata().tables.forEach(tm -> {
           if (!tm.name.equals(AuthKeyspace.ROLES))
               assertThat(merged.getTableOrViewNullable(tm.name)).isEqualTo(tm);
        });

    }

    @Test
    public void testGossipModeVersionIsTheSchemaDigest()
    {
        DistributedSchema schema = DistributedSchema.fromSystemTables();
        assertEquals(SchemaKeyspace.calculateSchemaDigest(), schema.getVersion());
        assertEquals(3, schema.getVersion().version());
        assertNotEquals(new UUID(0, Epoch.UPGRADE_GOSSIP.getEpoch()), schema.getVersion());

        KeyspaceMetadata keyspace = KeyspaceMetadata.create("gossip_mode_digest", KeyspaceParams.simple(1));
        SchemaKeyspace.applyChanges(Collections.singleton(SchemaKeyspace.makeCreateKeyspaceMutation(keyspace, FBUtilities.timestampMicros()).build()));
        try
        {
            DistributedSchema changed = DistributedSchema.fromSystemTables();
            assertTrue(changed.getKeyspaces().containsKeyspace(keyspace.name));
            assertEquals(SchemaKeyspace.calculateSchemaDigest(), changed.getVersion());
            assertNotEquals(schema.getVersion(), changed.getVersion());
        }
        finally
        {
            dropKeyspaceRows(keyspace);
        }
        assertEquals(schema.getVersion(), DistributedSchema.fromSystemTables().getVersion());
    }

    @Test
    public void testMetadataKeyspaceRowsLeftOut()
    {
        DistributedSchema schema = DistributedSchema.fromSystemTables();
        KeyspaceMetadata metadataKeyspace = DistributedMetadataLogKeyspace.initialMetadata("datacenter1");
        SchemaKeyspace.applyChanges(Collections.singleton(SchemaKeyspace.makeCreateKeyspaceMutation(metadataKeyspace, FBUtilities.timestampMicros()).build()));
        try
        {
            assertTrue(SchemaKeyspace.fetchNonSystemKeyspaces().containsKeyspace(SchemaConstants.METADATA_KEYSPACE_NAME));
            DistributedSchema withRows = DistributedSchema.fromSystemTables();
            assertFalse(withRows.getKeyspaces().containsKeyspace(SchemaConstants.METADATA_KEYSPACE_NAME));
            assertEquals(schema.getVersion(), withRows.getVersion());
            assertEquals(schema.getKeyspaces(), withRows.getKeyspaces());
        }
        finally
        {
            dropKeyspaceRows(metadataKeyspace);
        }
    }

    @Test
    public void testCopiesInGossipModeKeepTheVersion()
    {
        DistributedSchema schema = DistributedSchema.fromSystemTables();
        UUID digest = schema.getVersion();
        ClusterMetadata gossipMode = new ClusterMetadata(Murmur3Partitioner.instance).forceEpoch(Epoch.UPGRADE_GOSSIP);

        ClusterMetadata built = gossipMode.transformer().with(schema).build().metadata;
        assertEquals(Epoch.UPGRADE_GOSSIP, built.epoch);
        assertEquals(digest, built.schema.getVersion());
        assertEquals(digest, built.forceEpoch(Epoch.UPGRADE_GOSSIP).schema.getVersion());
        assertEquals(digest, schema.withLastModified(Epoch.UPGRADE_STARTUP).getVersion());
        assertEquals(new UUID(0, Epoch.FIRST.getEpoch()), built.forceEpoch(Epoch.FIRST).schema.getVersion());
    }

    @Test
    public void testPreInitializeOnGossipModeSchema()
    {
        ClusterMetadata gossipMode = new ClusterMetadata(Murmur3Partitioner.instance).forceEpoch(Epoch.UPGRADE_GOSSIP)
                                                                                     .transformer()
                                                                                     .with(DistributedSchema.fromSystemTables())
                                                                                     .build()
                                                                                     .metadata;
        Transformation.Result result = PreInitialize.withFirstCMS(InetAddressAndPort.getByNameUnchecked("127.0.0.1"), "datacenter1").execute(gossipMode);
        assertTrue(result.isSuccess());
        ClusterMetadata preInitialized = result.success().metadata;
        assertEquals(Epoch.FIRST, preInitialized.epoch);
        assertEquals(new UUID(0, Epoch.FIRST.getEpoch()), preInitialized.schema.getVersion());
        assertTrue(preInitialized.schema.getKeyspaces().containsKeyspace(SchemaConstants.METADATA_KEYSPACE_NAME));
    }

    @Test
    public void testGossipModeSchemaOnlyFromSchemaTables()
    {
        for (Epoch epoch : new Epoch[]{ Epoch.UPGRADE_GOSSIP, Epoch.UPGRADE_STARTUP })
            assertThatThrownBy(() -> new DistributedSchema(Keyspaces.none(), epoch)).isInstanceOf(IllegalArgumentException.class);
        assertEquals(new UUID(0, 5), new DistributedSchema(Keyspaces.none(), Epoch.create(5)).getVersion());
    }

    private static void dropKeyspaceRows(KeyspaceMetadata keyspace)
    {
        SchemaKeyspace.applyChanges(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.none()), FBUtilities.timestampMicros()));
    }
}
