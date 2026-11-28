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

import java.util.function.Consumer;

import org.junit.Test;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * A tool whose configuration sets storage_compatibility_mode CASSANDRA_4 writes big sstables with sequence
 * identifiers, and refuses settings with which it would write what Apache Cassandra 4.0 can't read.
 */
public class Cassandra4ModeToolTest
{
    @Test
    public void testToolInitialization()
    {
        toolInitialization(config -> {});

        assertEquals(StorageCompatibilityMode.CASSANDRA_4, DatabaseDescriptor.getStorageCompatibilityMode());
        assertEquals(SSTableFormat.Type.BIG, SSTableFormat.Type.current());
        assertFalse(DatabaseDescriptor.isUUIDSSTableIdentifiersEnabled());
    }

    @Test
    public void testToolInitializationRefusesUUIDIdentifiers()
    {
        assertThatThrownBy(() -> toolInitialization(config -> config.enable_uuid_sstable_identifiers = true))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("enable_uuid_sstable_identifiers: true");
    }

    private static void toolInitialization(Consumer<Config> change)
    {
        try
        {
            Config.setOverrideLoadConfig(() -> {
                Config config = new YamlConfigurationLoader().loadConfig();
                config.storage_compatibility_mode = StorageCompatibilityMode.CASSANDRA_4;
                // the test configuration sets one, which the mode refuses
                config.default_compaction = null;
                change.accept(config);
                return config;
            });
            DatabaseDescriptor.updateInitialized(false, false, false);
            DatabaseDescriptor.toolInitialization();
        }
        finally
        {
            Config.setOverrideLoadConfig(null);
        }
    }
}
