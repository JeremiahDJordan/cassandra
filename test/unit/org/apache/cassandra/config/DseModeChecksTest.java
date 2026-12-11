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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions.InternodeEncryption;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.compress.DeflateCompressor;
import org.apache.cassandra.io.compress.ZstdCompressor;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.IMMUTABLE_SAI_COMPONENTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_CURRENT_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VERSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class DseModeChecksTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testConfiguration()
    {
        assertAccepted(c -> {});

        assertRefused("flush_compression: adaptive", c -> c.flush_compression = Config.FlushCompression.adaptive);
        assertRefused("flush_compression: none", c -> c.flush_compression = Config.FlushCompression.none);
        assertRefused("local_system_data_file_directory, as DSE reads its system tables only from the data directories",
                      c -> c.local_system_data_file_directory = "/var/lib/cassandra/system");
        assertRefused("paxos_variant: v2", c -> c.paxos_variant = Config.PaxosVariant.v2);
        assertRefused("paxos_variant: v1_without_linearizable_reads_or_rejected_writes",
                      c -> c.paxos_variant = Config.PaxosVariant.v1_without_linearizable_reads_or_rejected_writes);

        assertAccepted(c -> {
            c.commitlog_compression = new ParameterizedClass("LZ4Compressor");
            c.hints_compression = new ParameterizedClass(DeflateCompressor.class.getName());
        });
        assertAccepted(c -> c.commitlog_compression = new ParameterizedClass());
        assertRefused("hints_compression: no compressor class", c -> c.hints_compression = new ParameterizedClass());
        assertRefused("commitlog_compression: ZstdCompressor", c -> c.commitlog_compression = new ParameterizedClass("ZstdCompressor"));
        assertRefused("hints_compression: " + ZstdCompressor.class.getName(), c -> c.hints_compression = new ParameterizedClass(ZstdCompressor.class.getName()));
        assertRefused("transparent_data_encryption_options.enabled: true", c -> c.transparent_data_encryption_options.enabled = true);

        assertRefused("-Dcassandra.sai.immutable_components=true", new WithProperties().set(IMMUTABLE_SAI_COMPONENTS, true));
        assertRefused("-Dcassandra.sai.latest.version=ec", new WithProperties().set(SAI_CURRENT_VERSION, "ec"));
        assertRefused("-Dcassandra.sai.version.selector.class=com.example.Selector", new WithProperties().set(SAI_VERSION_SELECTOR_CLASS, "com.example.Selector"));
        assertRefused("-Dcassandra.sstable.checksums.type=XXHASH64", new WithProperties().set(SSTABLE_CHECKSUM_TYPE, "XXHASH64"));
        assertRefused("-Dcassandra.sstable.compression.selector.class=com.example.Selector", new WithProperties().set(SSTABLE_COMPRESSION_SELECTOR_CLASS, "com.example.Selector"));
    }

    @Test
    public void testInternodeEncryption()
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            for (InternodeEncryption encryption : new InternodeEncryption[]{ InternodeEncryption.all, InternodeEncryption.dc, InternodeEncryption.rack })
            {
                ServerEncryptionOptions options = new ServerEncryptionOptions().withInternodeEncryption(encryption).withLegacySslStoragePort(true);
                assertAccepted(c -> c.server_encryption_options = options);
                assertAccepted(c -> c.server_encryption_options = options.withOptional(false));
                assertRefused("server_encryption_options.optional isn't allowed in storage_compatibility_mode DSE_6_8",
                              c -> c.server_encryption_options = options.withOptional(true));
                assertAccepted(c -> c.server_encryption_options = options.withLegacySslStoragePort(false));
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void testPaxosVariantOverJmx()
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        Config.PaxosVariant variant = Paxos.getPaxosVariant();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            assertThatThrownBy(() -> StorageProxy.instance.setPaxosVariant("v2"))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("storage_compatibility_mode DSE_6_8 allows only paxos_variant v1");
            assertThat(Paxos.getPaxosVariant()).isEqualTo(variant);
            StorageProxy.instance.setPaxosVariant("v1");

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
            StorageProxy.instance.setPaxosVariant("v2");
            assertThat(Paxos.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v2);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            Paxos.setPaxosVariant(variant);
        }
    }

    private static void assertAccepted(Consumer<Config> change)
    {
        Config config = new Config();
        config.flush_compression = Config.FlushCompression.table;
        change.accept(config);
        assertThatCode(() -> DseModeChecks.validateConfiguration(config)).doesNotThrowAnyException();
    }

    private static void assertRefused(String refusal, Consumer<Config> change)
    {
        Config config = new Config();
        change.accept(config);
        assertThatThrownBy(() -> DseModeChecks.validateConfiguration(config))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining(refusal);
    }

    private static void assertRefused(String refusal, WithProperties properties)
    {
        try (WithProperties ignored = properties)
        {
            assertThatThrownBy(() -> DseModeChecks.validateConfiguration(new Config()))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining(refusal);
        }
    }
}
