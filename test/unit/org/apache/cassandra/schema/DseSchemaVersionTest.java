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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseNode;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The schema version computed over the {@code system_schema} a DSE node wrote equals the one that node gossiped, in
 * the storage_compatibility_mode of its release only.
 */
public class DseSchemaVersionTest
{
    private static StorageCompatibilityMode mode;

    @BeforeClass
    public static void setUp()
    {
        ServerTestUtils.daemonInitialization();
        // DSE's default partitioner, as in the sstables
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServer();
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testDse68() throws IOException
    {
        testSchemaVersion(DseNode.DSE_6_8_66, StorageCompatibilityMode.DSE_6_8);
    }

    @Test
    public void testDse69() throws IOException
    {
        testSchemaVersion(DseNode.DSE_6_9_26, StorageCompatibilityMode.DSE_6_9);
    }

    @Test
    public void testDse51() throws IOException
    {
        testSchemaVersion(DseNode.DSE_5_1_51, StorageCompatibilityMode.DSE_5_1);
    }

    private static void testSchemaVersion(DseNode node, StorageCompatibilityMode dseMode) throws IOException
    {
        loadSchemaTables(DseFixtures.nodeKeyspaceDirectory(node, SchemaConstants.SCHEMA_KEYSPACE_NAME));

        DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
        assertThat(SchemaKeyspace.calculateSchemaDigest()).isEqualTo(node.schemaVersion);

        for (StorageCompatibilityMode other : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_1, StorageCompatibilityMode.NONE,
                                                                              dseMode == StorageCompatibilityMode.DSE_5_1 ? StorageCompatibilityMode.DSE_6_8 : StorageCompatibilityMode.DSE_5_1 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(other);
            assertThat(SchemaKeyspace.calculateSchemaDigest()).isNotEqualTo(node.schemaVersion);
        }
    }

    /**
     * Replaces the rows of every schema table with the sstables in {@code keyspace}, a {@code system_schema} directory
     * DSE wrote; DSE's own tables are left out.
     */
    static void loadSchemaTables(Path keyspace) throws IOException
    {
        SchemaKeyspace.truncate();
        Keyspace schema = Keyspace.open(SchemaConstants.SCHEMA_KEYSPACE_NAME);
        try (Stream<Path> directories = Files.list(keyspace))
        {
            for (Path directory : (Iterable<Path>) directories::iterator)
            {
                String table = directory.getFileName().toString().split("-")[0];
                if (schema.getMetadata().tables.getNullable(table) == null)
                    continue;
                ColumnFamilyStore cfs = schema.getColumnFamilyStore(table);
                List<String> failed = cfs.importNewSSTables(Collections.singleton(directory.toString()), false, false, false, false, false, false, true);
                assertThat(failed).isEmpty();
            }
        }
    }
}
