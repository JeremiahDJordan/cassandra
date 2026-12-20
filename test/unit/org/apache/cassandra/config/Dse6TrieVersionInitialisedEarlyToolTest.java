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

package org.apache.cassandra.config;

import org.junit.Test;

import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.DataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CONFIG_ALLOW_SYSTEM_PROPERTIES;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A tool reading a cassandra.yaml that says {@code storage_compatibility_mode: DSE_6_8} writes trie version
 * {@code bb} even when the trie version class was initialised before the mode applied. In a class of its own: the
 * case depends on the class initialisation order of a fresh JVM.
 */
public class Dse6TrieVersionInitialisedEarlyToolTest
{
    @Test
    public void toolWritesTheTrieVersionOfTheModeAfterAnEarlyClassLoad() throws Exception
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        try (WithProperties properties = new WithProperties()
                                         .clear(TRIE_INDEX_FORMAT_VERSION)
                                         .set(CONFIG_ALLOW_SYSTEM_PROPERTIES, true)
                                         .with("cassandra.settings.storage_compatibility_mode", "DSE_6_8"))
        {
            // loaded before the mode applies
            Class.forName("org.apache.cassandra.io.sstable.format.bti.BtiFormat$BtiVersion", true,
                          getClass().getClassLoader());

            DatabaseDescriptor.toolInitialization();
            assertThat(TRIE_INDEX_FORMAT_VERSION.getString()).isEqualTo("bb");
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion().version).isEqualTo("bb");

            TableMetadata metadata = TableMetadata.builder("ks", "tbl")
                                                  .addPartitionKeyColumn("k", Int32Type.instance)
                                                  .build();
            File dir = new File(FileUtils.getTempDir(), "ks/tbl-" + System.nanoTime());
            dir.tryCreateDirectories();
            Descriptor descriptor = new Descriptor(dir, "ks", "tbl", new SequenceBasedSSTableId(1),
                                                   DatabaseDescriptor.getSelectedSSTableFormat());
            try (SequentialWriter writer = DataComponent.buildWriter(descriptor, metadata.params.compression,
                                                                     SequentialWriterOption.DEFAULT,
                                                                     new MetadataCollector(metadata.comparator),
                                                                     OperationType.WRITE, null))
            {
                assertThat(writer).isNotNull();
            }
            finally
            {
                dir.deleteRecursive();
            }
        }
    }
}
