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
import java.util.function.Consumer;

import com.google.common.collect.ImmutableMap;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;

import static org.apache.cassandra.config.CassandraRelevantProperties.DS_CURRENT_MESSAGING_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SYSTEM_DISTRIBUTED_NTS_RF_OVERRIDE_PROPERTY;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class Cassandra4ModeChecksTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testMessagingVersionProperty()
    {
        try (WithProperties properties = new WithProperties())
        {
            properties.set(DS_CURRENT_MESSAGING_VERSION, 102);
            assertThatThrownBy(() -> Cassandra4ModeChecks.validateMode(true)).hasMessageContaining("-Dds.current_messaging_version=102 isn't allowed");
            Cassandra4ModeChecks.validateMode(false);

            properties.set(DS_CURRENT_MESSAGING_VERSION, 12);
            Cassandra4ModeChecks.validateMode(true);
        }
    }

    @Test
    public void testConfiguration()
    {
        Config config = new Config();
        config.commitlog_compression = new ParameterizedClass("LZ4Compressor", Collections.emptyMap());
        config.hints_compression = new ParameterizedClass("org.apache.cassandra.io.compress.ZstdCompressor", Collections.emptyMap());
        config.memtable = ImmutableMap.of("class", "SkipListMemtable");
        config.enable_uuid_sstable_identifiers = false;
        assertThatCode(() -> Cassandra4ModeChecks.validateConfiguration(config)).doesNotThrowAnyException();
        config.commitlog_compression = new ParameterizedClass("", Collections.emptyMap());
        assertThatCode(() -> Cassandra4ModeChecks.validateConfiguration(config)).doesNotThrowAnyException();

        assertRefused("flush_compression: adaptive", c -> c.flush_compression = Config.FlushCompression.adaptive);
        assertRefused("commitlog_compression: AdaptiveCompressor",
                      c -> c.commitlog_compression = new ParameterizedClass("AdaptiveCompressor", Collections.emptyMap()));
        assertRefused("hints_compression: com.example.Compressor",
                      c -> c.hints_compression = new ParameterizedClass("com.example.Compressor", Collections.emptyMap()));
        assertRefused("hints_compression: no compressor class",
                      c -> c.hints_compression = new ParameterizedClass("", Collections.emptyMap()));
        assertRefused("memtable: {class=PersistentMemoryMemtable}", c -> c.memtable = ImmutableMap.of("class", "PersistentMemoryMemtable"));
        assertRefused("enable_uuid_sstable_identifiers: true", c -> c.enable_uuid_sstable_identifiers = true);
        assertRefused("default_compaction: SizeTieredCompactionStrategy",
                      c -> c.default_compaction = new ParameterizedClass("SizeTieredCompactionStrategy", Collections.emptyMap()));

        assertRefused("-Dcassandra.sstable.format.default=bti", SSTableFormat.FORMAT_DEFAULT_PROP, "bti");
        assertRefused("-Dcassandra.sstable.checksums.type=CRC32C", SSTABLE_CHECKSUM_TYPE.getKey(), "CRC32C");
        assertRefused("-Dcassandra.sstable.compression.selector.class=com.example.Selector", SSTABLE_COMPRESSION_SELECTOR_CLASS.getKey(), "com.example.Selector");
        assertRefused("-Dcassandra.system_distributed_replication_dc_names", SYSTEM_DISTRIBUTED_NTS_RF_OVERRIDE_PROPERTY.getKey(), "3");
    }

    private static void assertRefused(String refusal, Consumer<Config> change)
    {
        Config config = new Config();
        change.accept(config);
        assertThatThrownBy(() -> Cassandra4ModeChecks.validateConfiguration(config))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining(refusal);
    }

    private static void assertRefused(String refusal, String property, String value)
    {
        try (WithProperties properties = new WithProperties(property, value))
        {
            assertThatThrownBy(() -> Cassandra4ModeChecks.validateConfiguration(new Config()))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining(refusal);
        }
    }
}
