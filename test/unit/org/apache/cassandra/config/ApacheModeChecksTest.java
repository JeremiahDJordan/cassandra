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

import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.DS_CURRENT_MESSAGING_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.IMMUTABLE_SAI_COMPONENTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_READ_APACHE_FORMAT;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VERSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_UUID_IMPL;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ApacheModeChecksTest
{
    private final StorageCompatibilityMode originalMode = DatabaseDescriptor.getStorageCompatibilityMode();

    @After
    public void restoreConfig()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(originalMode);
        DatabaseDescriptor.unsafeDaemonInitialization(DatabaseDescriptor::loadConfig);
    }

    @Test
    public void testApache50Configuration()
    {
        try (WithProperties properties = new WithProperties().set(SSTABLE_COMPRESSION_SELECTOR_CLASS, ""))
        {
            ParameterizedClass lz4 = new ParameterizedClass("LZ4Compressor", Map.of("lz4_compressor_type", "fast"));
            for (ParameterizedClass compressor : List.of(lz4, new ParameterizedClass("")))
            {
                Config config = DatabaseDescriptor.loadConfig();
                config.storage_compatibility_mode = StorageCompatibilityMode.CASSANDRA_5;
                config.flush_compression = Config.FlushCompression.fast;
                config.commitlog_compression = compressor;
                config.hints_compression = new ParameterizedClass("org.apache.cassandra.io.compress.ZstdCompressor", Map.of("compression_level", "3"));
                config.default_compaction = new ParameterizedClass("SizeTieredCompactionStrategy", Map.of("min_threshold", "4"));
                DatabaseDescriptor.unsafeDaemonInitialization(() -> config);
            }
        }
    }

    @Test
    public void testApache60AcceptsBothBtiVersions()
    {
        for (String version : List.of("da", "ea"))
        {
            try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, version))
            {
                Config config = DatabaseDescriptor.loadConfig();
                config.storage_compatibility_mode = StorageCompatibilityMode.CASSANDRA_6;
                DatabaseDescriptor.unsafeDaemonInitialization(() -> config);
            }
        }
    }

    @Test
    public void testDataStaxSettings()
    {
        try (WithProperties properties = new WithProperties().set(SSTABLE_CHECKSUM_TYPE, "CRC32C")
                                                             .set(SSTABLE_UUID_IMPL, "ulid"))
        {
            for (StorageCompatibilityMode mode : List.of(StorageCompatibilityMode.HCD_2, StorageCompatibilityMode.NONE))
            {
                Config config = DatabaseDescriptor.loadConfig();
                config.storage_compatibility_mode = mode;
                config.flush_compression = Config.FlushCompression.adaptive;
                config.default_compaction = new ParameterizedClass("UnifiedCompactionStrategy", Map.of("adaptive", "false"));
                DatabaseDescriptor.unsafeDaemonInitialization(() -> config);
            }
        }
    }

    @Test
    public void testApache50MessagingVersion()
    {
        try (WithProperties properties = new WithProperties().set(DS_CURRENT_MESSAGING_VERSION, 112))
        {
            Config config = DatabaseDescriptor.loadConfig();
            config.storage_compatibility_mode = StorageCompatibilityMode.CASSANDRA_5;
            config.flush_compression = Config.FlushCompression.adaptive;
            assertThatThrownBy(() -> DatabaseDescriptor.unsafeDaemonInitialization(() -> config))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining("flush_compression: adaptive")
            .hasMessageContaining("-Dds.current_messaging_version=112")
            .hasMessageContaining("CASSANDRA_5")
            .hasMessageContaining("messaging version 13");
        }
        try (WithProperties properties = new WithProperties().set(DS_CURRENT_MESSAGING_VERSION, 13))
        {
            Config config = DatabaseDescriptor.loadConfig();
            config.storage_compatibility_mode = StorageCompatibilityMode.CASSANDRA_5;
            DatabaseDescriptor.unsafeDaemonInitialization(() -> config);
        }
    }

    @Test
    public void testApacheIndexSettings()
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.storage_compatibility_mode = StorageCompatibilityMode.CASSANDRA_5;
        try (WithProperties properties = new WithProperties().set(IMMUTABLE_SAI_COMPONENTS, true)
                                                             .set(SAI_READ_APACHE_FORMAT, false)
                                                             .set(SAI_VERSION_SELECTOR_CLASS, "com.example.Selector"))
        {
            assertThatThrownBy(() -> DatabaseDescriptor.unsafeDaemonInitialization(() -> config))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining("cassandra.sai.immutable_components=true")
            .hasMessageContaining("cassandra.sai.read_apache_format=false")
            .hasMessageContaining("cassandra.sai.version.selector.class=com.example.Selector");
        }
    }

    @Test
    public void testStartupRefusesIncompatibleSettings()
    {
        checkIncompatibleSettings(StorageCompatibilityMode.CASSANDRA_5);
    }

    @Test
    public void testApache60StartupRefusesIncompatibleSettings()
    {
        checkIncompatibleSettings(StorageCompatibilityMode.CASSANDRA_6);
    }

    private void checkIncompatibleSettings(StorageCompatibilityMode mode)
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.storage_compatibility_mode = mode;
        config.flush_compression = Config.FlushCompression.adaptive;
        config.commitlog_compression = new ParameterizedClass("AdaptiveCompressor");
        config.hints_compression = new ParameterizedClass("ZstdCompressor", Map.of("level", "3"));
        config.default_compaction = new ParameterizedClass("UnifiedCompactionStrategy", Map.of("adaptive", "false"));
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, "cc")
                                                             .set(SSTABLE_CHECKSUM_TYPE, "CRC32C")
                                                             .set(SSTABLE_UUID_IMPL, "ulid"))
        {
            assertThatThrownBy(() -> DatabaseDescriptor.unsafeDaemonInitialization(() -> config))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining(mode.name())
            .hasMessageContaining("flush_compression: adaptive")
            .hasMessageContaining("commitlog_compression: compressor org.apache.cassandra.io.compress.AdaptiveCompressor")
            .hasMessageContaining("hints_compression: compressor option 'level'")
            .hasMessageContaining("default_compaction: compaction option 'adaptive'")
            .hasMessageContaining("cassandra.trie_index_format_version=cc")
            .hasMessageContaining("cassandra.sstable.checksums.type=CRC32C")
            .hasMessageContaining("cassandra.sstable.id.uuid_impl=ulid");
        }
    }
}
