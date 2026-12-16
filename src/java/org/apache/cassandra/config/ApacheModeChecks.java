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
import java.util.Collections;
import java.util.List;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.ApacheReadability;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.SchemaCompatibility;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.DS_CURRENT_MESSAGING_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.IMMUTABLE_SAI_COMPONENTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.NODES_PERSISTENCE_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_READ_APACHE_FORMAT;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VERSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_UUID_IMPL;
import static org.apache.cassandra.config.CassandraRelevantProperties.SYSTEM_DISTRIBUTED_NTS_DC_OVERRIDE_PROPERTY;
import static org.apache.cassandra.config.CassandraRelevantProperties.SYSTEM_DISTRIBUTED_NTS_RF_OVERRIDE_PROPERTY;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;

/**
 * Checks of a node upgrading from Apache Cassandra 5.0 or 6.0, made before it writes anything: settings with
 * which it would write what Apache Cassandra doesn't read.
 */
final class ApacheModeChecks
{
    private static final String NODES_PERSISTENCE = "org.apache.cassandra.nodes.NodesPersistence";

    private ApacheModeChecks()
    {
    }

    /**
     * Throws, naming each setting, if the configuration makes the node write what Apache Cassandra doesn't read.
     */
    static void validateConfiguration(Config conf, StorageCompatibilityMode mode)
    {
        List<String> refused = new ArrayList<>();

        if (TRIE_INDEX_FORMAT_VERSION.isPresent() && !ApacheReadability.readsBti(mode, TRIE_INDEX_FORMAT_VERSION.getString()))
            refused.add(String.format("-D%s=%s", TRIE_INDEX_FORMAT_VERSION.getKey(), TRIE_INDEX_FORMAT_VERSION.getString()));
        if (!"CRC32".equalsIgnoreCase(SSTABLE_CHECKSUM_TYPE.getString()))
            refused.add(String.format("-D%s=%s", SSTABLE_CHECKSUM_TYPE.getKey(), SSTABLE_CHECKSUM_TYPE.getString()));
        // Apache reads only numeric and UUID sstable identifiers
        if (!"uuid".equalsIgnoreCase(SSTABLE_UUID_IMPL.getString()))
            refused.add(String.format("-D%s=%s", SSTABLE_UUID_IMPL.getKey(), SSTABLE_UUID_IMPL.getString()));
        if (conf.flush_compression == Config.FlushCompression.adaptive)
            refused.add("flush_compression: adaptive");
        String selector = SSTABLE_COMPRESSION_SELECTOR_CLASS.getString();
        if (!selector.isEmpty() && !selector.equals(SSTABLE_COMPRESSION_SELECTOR_CLASS.getDefaultValue()))
            refused.add(String.format("-D%s=%s", SSTABLE_COMPRESSION_SELECTOR_CLASS.getKey(), selector));
        if (IMMUTABLE_SAI_COMPONENTS.getBoolean())
            refused.add(String.format("-D%s=true", IMMUTABLE_SAI_COMPONENTS.getKey()));
        if (!SAI_READ_APACHE_FORMAT.getBoolean())
            refused.add(String.format("-D%s=false", SAI_READ_APACHE_FORMAT.getKey()));
        if (!SAI_VERSION_SELECTOR_CLASS.getString().isEmpty())
            refused.add(String.format("-D%s=%s", SAI_VERSION_SELECTOR_CLASS.getKey(), SAI_VERSION_SELECTOR_CLASS.getString()));
        for (SSTableFormat<?, ?> format : DatabaseDescriptor.getSSTableFormats().values())
        {
            if (!(format instanceof BigFormat || format instanceof BtiFormat))
                refused.add("sstable format " + format.name() + " of " + format.getClass().getName());
        }
        if (DatabaseDescriptor.isDaemonInitialized())
            checkDaemonSettings(conf, mode, refused);

        if (!refused.isEmpty())
            throw new ConfigurationException(String.format("storage_compatibility_mode %s doesn't allow settings incompatible with " +
                                                           "Apache Cassandra %d.0. Remove these settings or use Apache " +
                                                           "Cassandra %d.0 values: %s",
                                                           mode, mode.major, mode.major, String.join("; ", refused)),
                                             false);
    }

    private static void checkDaemonSettings(Config conf, StorageCompatibilityMode mode, List<String> refused)
    {
        if (mode == StorageCompatibilityMode.CASSANDRA_5 && DS_CURRENT_MESSAGING_VERSION.isPresent() &&
            DS_CURRENT_MESSAGING_VERSION.getInt() != MessagingService.VERSION_50)
            refused.add(String.format("-D%s=%s (expected messaging version %d)", DS_CURRENT_MESSAGING_VERSION.getKey(),
                                      DS_CURRENT_MESSAGING_VERSION.getString(), MessagingService.VERSION_50));

        if (conf.commitlog_compression != null)
            refused.addAll(SchemaCompatibility.compressorIncompatibilities("commitlog_compression", conf.commitlog_compression));
        // unlike the commit log, hints don't treat a compressor without a class as no compression
        if (conf.hints_compression != null && (conf.hints_compression.class_name == null || conf.hints_compression.class_name.isEmpty()))
            refused.add("hints_compression: no compressor class");
        else if (conf.hints_compression != null)
            refused.addAll(SchemaCompatibility.compressorIncompatibilities("hints_compression", conf.hints_compression));
        if (conf.default_compaction != null)
        {
            CompactionParams defaultCompaction = CompactionParams.create(CompactionParams.classFromName(conf.default_compaction.class_name),
                                                                         conf.default_compaction.parameters == null ? Collections.emptyMap() : conf.default_compaction.parameters);
            refused.addAll(SchemaCompatibility.forApache(mode).compactionIncompatibilities("default_compaction", defaultCompaction));
        }
        if (SYSTEM_DISTRIBUTED_NTS_DC_OVERRIDE_PROPERTY.isPresent() || SYSTEM_DISTRIBUTED_NTS_RF_OVERRIDE_PROPERTY.isPresent())
            refused.add(String.format("-D%s and -D%s", SYSTEM_DISTRIBUTED_NTS_DC_OVERRIDE_PROPERTY.getKey(), SYSTEM_DISTRIBUTED_NTS_RF_OVERRIDE_PROPERTY.getKey()));
        if (NODES_PERSISTENCE_CLASS.isPresent() && !NODES_PERSISTENCE.equals(NODES_PERSISTENCE_CLASS.getString()))
            refused.add(String.format("-D%s=%s", NODES_PERSISTENCE_CLASS.getKey(), NODES_PERSISTENCE_CLASS.getString()));
    }
}
