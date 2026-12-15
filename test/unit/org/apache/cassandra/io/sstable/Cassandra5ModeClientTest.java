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

package org.apache.cassandra.io.sstable;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class Cassandra5ModeClientTest
{
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testClientWritesForApache50() throws Exception
    {
        File directory = new File(folder.newFolder());
        Config config = new Config();
        config.storage_compatibility_mode = StorageCompatibilityMode.CASSANDRA_5;
        config.data_file_directories = new String[]{ directory.absolutePath() };
        config.num_tokens = 1;
        DatabaseDescriptor.clientInitialization(true, () -> config);

        CQLSSTableWriterClientTest.assertWrittenVersions(directory, "apache", "oa", "da");
        assertThatThrownBy(() -> CQLSSTableWriter.builder()
                                                 .inDirectory(directory)
                                                 .forTable("CREATE TABLE client_versions.compressed (k int PRIMARY KEY) WITH compression = {'class': 'AdaptiveCompressor'}")
                                                 .using("INSERT INTO client_versions.compressed (k) VALUES (?)")
                                                 .build())
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("AdaptiveCompressor");

        try (CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                       .inDirectory(directory)
                                                       .forTable("CREATE TABLE client_versions.compressed (k int PRIMARY KEY) WITH compression = {'class': 'LZ4Compressor'}")
                                                       .using("INSERT INTO client_versions.compressed (k) VALUES (?)")
                                                       .build())
        {
            writer.addRow(1);
        }
    }
}
