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
package org.apache.cassandra.tools;

import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Indexes;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.tools.ToolRunner.ToolResult;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An offline tool opens a table that has a custom index whose class isn't there.
 */
public class ToolsMissingIndexClassTest extends OfflineToolUtils
{
    @Test
    public void testScrub()
    {
        DatabaseDescriptor.toolInitialization();
        IndexMetadata index = IndexMetadata.fromSchemaMetadata("v_idx", IndexMetadata.Kind.CUSTOM,
                                                               Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, "com.example.MissingIndex",
                                                                      IndexTarget.TARGET_OPTION_NAME, "v"));
        TableMetadata table = TableMetadata.builder("ks", "t")
                                           .addPartitionKeyColumn("k", Int32Type.instance)
                                           .addRegularColumn("v", Int32Type.instance)
                                           .indexes(Indexes.of(index))
                                           .build();
        KeyspaceMetadata keyspace = KeyspaceMetadata.create("ks", KeyspaceParams.simple(1), Tables.of(table));
        // the first tool of this JVM reads the schema from the tables
        for (Mutation mutation : SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), Keyspaces.of(keyspace)), FBUtilities.timestampMicros()))
        {
            for (PartitionUpdate update : mutation.getPartitionUpdates())
                writeSSTable(update);
        }

        ToolRunner.invokeClass(StandaloneScrubber.class, "system_schema", "tables").assertOnExitCode();
        ToolResult tool = ToolRunner.invokeClass(StandaloneScrubber.class, "ks", "t");
        assertThat(tool.getStdout()).contains("Pre-scrub sstables snapshotted into snapshot");
        tool.assertOnExitCode();
    }

    /** The tables of an offline tool have no memtable. */
    private static void writeSSTable(PartitionUpdate update)
    {
        ColumnFamilyStore cfs = Keyspace.open(update.metadata().keyspace).getColumnFamilyStore(update.metadata().id);
        Descriptor descriptor = cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables());
        SerializationHeader header = new SerializationHeader(true, update.metadata(), update.columns(), update.stats());
        try (SSTableTxnWriter writer = SSTableTxnWriter.create(cfs, descriptor, 1, ActiveRepairService.UNREPAIRED_SSTABLE, null, false, header))
        {
            writer.append(update.unfilteredIterator());
            cfs.addSSTables(writer.finish(true, cfs.getStorageHandler()));
        }
    }
}
