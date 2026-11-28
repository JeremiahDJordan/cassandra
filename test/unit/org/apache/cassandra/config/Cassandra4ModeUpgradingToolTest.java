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

import java.util.Collections;

import org.junit.Test;

import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A tool whose configuration sets storage_compatibility_mode UPGRADING, on a node that ran in CASSANDRA_4, writes big
 * sstables, which Apache Cassandra 4.0 reads.
 */
public class Cassandra4ModeUpgradingToolTest
{
    @Test
    public void testToolInitialization()
    {
        Config.setOverrideLoadConfig(() -> {
            Config config = new YamlConfigurationLoader().loadConfig();
            config.storage_compatibility_mode = StorageCompatibilityMode.UPGRADING;
            File record = new File(config.metadata_directory, ApacheUpgradePath.FILE);
            record.parent().tryCreateDirectories();
            FileUtils.write(record, Collections.singletonList(StorageCompatibilityMode.CASSANDRA_4.name()));
            return config;
        });
        try
        {
            DatabaseDescriptor.toolInitialization();

            assertEquals(SSTableFormat.Type.BIG, SSTableFormat.Type.current());
            assertTrue(DatabaseDescriptor.isUUIDSSTableIdentifiersEnabled());
        }
        finally
        {
            Config.setOverrideLoadConfig(null);
            new File(DatabaseDescriptor.getMetadataDirectory(), ApacheUpgradePath.FILE).deleteIfExists();
        }
    }
}
