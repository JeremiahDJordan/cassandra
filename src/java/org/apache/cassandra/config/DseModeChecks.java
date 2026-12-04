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

import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.auth.AllowAllCIDRAuthorizer;
import org.apache.cassandra.auth.AllowAllNetworkAuthorizer;
import org.apache.cassandra.auth.MutualTlsAuthenticator;
import org.apache.cassandra.auth.MutualTlsWithPasswordFallbackAuthenticator;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.IMMUTABLE_SAI_COMPONENTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_CURRENT_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VERSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;

/**
 * Checks of a node in {@link StorageCompatibilityMode#DSE_6_8} or {@link StorageCompatibilityMode#DSE_6_9}: settings
 * with which it would write sstables DSE doesn't read, run a Paxos variant other than the one DSE runs or encrypt
 * internode connections as DSE 6 nodes don't accept, and, at start, what it can't keep beside DSE's schema and
 * system_auth.
 */
public final class DseModeChecks
{
    private DseModeChecks()
    {
    }

    /**
     * Throws if the configuration encrypts internode connections as DSE 6 nodes don't accept or, naming each setting,
     * if it makes the node write sstables DSE doesn't read or run another Paxos variant than v1.
     */
    static void validateConfiguration(Config conf)
    {
        validateInternodeEncryption(conf.server_encryption_options);

        List<String> refused = new ArrayList<>();

        if (!"CRC32".equalsIgnoreCase(SSTABLE_CHECKSUM_TYPE.getString()))
            refused.add(String.format("-D%s=%s", SSTABLE_CHECKSUM_TYPE.getKey(), SSTABLE_CHECKSUM_TYPE.getString()));
        // DSE has neither the adaptive nor the no-op compressor
        if (conf.flush_compression == Config.FlushCompression.adaptive || conf.flush_compression == Config.FlushCompression.none)
            refused.add("flush_compression: " + conf.flush_compression);
        if (!SSTABLE_COMPRESSION_SELECTOR_CLASS.getDefaultValue().equals(SSTABLE_COMPRESSION_SELECTOR_CLASS.getString()))
            refused.add(String.format("-D%s=%s", SSTABLE_COMPRESSION_SELECTOR_CLASS.getKey(), SSTABLE_COMPRESSION_SELECTOR_CLASS.getString()));
        // the SAI version of the mode is the one the DSE release reads
        if (SAI_CURRENT_VERSION.isPresent())
            refused.add(String.format("-D%s=%s", SAI_CURRENT_VERSION.getKey(), SAI_CURRENT_VERSION.getString()));
        if (!SAI_VERSION_SELECTOR_CLASS.getString().isEmpty())
            refused.add(String.format("-D%s=%s", SAI_VERSION_SELECTOR_CLASS.getKey(), SAI_VERSION_SELECTOR_CLASS.getString()));
        // SAI components named with a build generation, as DSE never names them
        if (IMMUTABLE_SAI_COMPONENTS.getBoolean())
            refused.add(String.format("-D%s=true", IMMUTABLE_SAI_COMPONENTS.getKey()));
        if (conf.local_system_data_file_directory != null)
            refused.add("local_system_data_file_directory, as DSE reads its system tables only from the data directories");
        for (SSTableFormat<?, ?> format : DatabaseDescriptor.getSSTableFormats().values())
        {
            if (!(format instanceof BigFormat || format instanceof BtiFormat))
                refused.add("sstable format " + format.name() + " of " + format.getClass().getName());
        }
        if (conf.paxos_variant != Config.PaxosVariant.v1)
            refused.add("paxos_variant: " + conf.paxos_variant);

        if (!refused.isEmpty())
            throw new ConfigurationException(String.format("storage_compatibility_mode %s doesn't allow settings with which this node would " +
                                                           "write sstables DSE can't read or run another Paxos variant than DSE's v1: %s",
                                                           DatabaseDescriptor.getStorageCompatibilityMode(), String.join("; ", refused)),
                                             false);
    }

    /**
     * Throws, naming each, if a node on the DSE upgrade path (see {@link ApacheUpgradePath#isOnDsePath()}) starting
     * after its schema has loaded, before it opens its tables and replays its commit log, has a materialized view
     * (this release can't read the hidden columns of DSE's views), a network or CIDR authorizer or a mutual TLS
     * authenticator (their tables are added in NONE), or ignores index classes it doesn't have (the indexes DSE maintains
     * would stop being maintained).
     */
    public static void validateStart()
    {
        if (!ApacheUpgradePath.isOnDsePath())
            return;

        List<String> refused = new ArrayList<>();
        for (KeyspaceMetadata keyspace : Schema.instance.distributedKeyspaces())
            keyspace.views.forEach(view -> refused.add("materialized view " + keyspace.name + '.' + view.name()));
        if (!(DatabaseDescriptor.getNetworkAuthorizer() instanceof AllowAllNetworkAuthorizer))
            refused.add("network_authorizer " + DatabaseDescriptor.getNetworkAuthorizer().getClass().getName());
        if (!(DatabaseDescriptor.getCIDRAuthorizer() instanceof AllowAllCIDRAuthorizer))
            refused.add("cidr_authorizer " + DatabaseDescriptor.getCIDRAuthorizer().getClass().getName());
        if (DatabaseDescriptor.getAuthenticator() instanceof MutualTlsAuthenticator || DatabaseDescriptor.getAuthenticator() instanceof MutualTlsWithPasswordFallbackAuthenticator)
            refused.add("authenticator " + DatabaseDescriptor.getAuthenticator().getClass().getName());
        if (INDEX_UNKNOWN_IGNORE.getBoolean())
            refused.add(String.format("-D%s=true", INDEX_UNKNOWN_IGNORE.getKey()));

        if (!refused.isEmpty())
            throw new ConfigurationException(String.format("%s doesn't start with %s: drop views before the upgrade and create them " +
                                                           "again, set these authorizers and authenticators, and ignore unknown index classes " +
                                                           "only once every node runs in storage_compatibility_mode NONE",
                                                           ApacheUpgradePath.dsePathDescription(), String.join("; ", refused)),
                                             false);
    }

    /**
     * Every encrypted outbound connection dials ssl_storage_port, where DSE 6.8 accepts TLS and DSE 6.9 connects, and
     * never falls back to plain text, which DSE 6 nodes refuse there.
     */
    private static void validateInternodeEncryption(EncryptionOptions.ServerEncryptionOptions encryption)
    {
        if (encryption.internode_encryption == EncryptionOptions.ServerEncryptionOptions.InternodeEncryption.none)
            return;
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (encryption.isExplicitlyOptional())
            throw new ConfigurationException(String.format("server_encryption_options.optional isn't allowed in storage_compatibility_mode %s: DSE 6 nodes accept no plain text on ssl_storage_port",
                                                           mode),
                                             false);
    }

    /**
     * Throws if the node runs in a DSE mode and {@code variant} isn't v1: DSE runs Paxos v1, and v1 without
     * linearizable reads breaks the linearizability of the lightweight transactions DSE nodes coordinate.
     */
    public static void validatePaxosVariant(Config.PaxosVariant variant)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (mode.isDse() && variant != Config.PaxosVariant.v1)
            throw new IllegalArgumentException(String.format("storage_compatibility_mode %s allows only paxos_variant v1, which DSE runs, not %s",
                                                             mode, variant));
    }
}
