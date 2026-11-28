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

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.DefaultCompressionSelector;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.DS_CURRENT_MESSAGING_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SYSTEM_DISTRIBUTED_NTS_DC_OVERRIDE_PROPERTY;
import static org.apache.cassandra.config.CassandraRelevantProperties.SYSTEM_DISTRIBUTED_NTS_RF_OVERRIDE_PROPERTY;

/**
 * Checks of a node in {@link StorageCompatibilityMode#CASSANDRA_4}, made before it writes anything: settings with
 * which it would write what Apache Cassandra 4.0 doesn't read.
 */
public final class Cassandra4ModeChecks
{
    private static final String COMPRESSOR_PACKAGE = "org.apache.cassandra.io.compress.";

    // the commit log and hints compressors of Apache Cassandra 4.0 (cassandra-4.0.21 cassandra.yaml)
    private static final ImmutableSet<String> COMMIT_LOG_COMPRESSORS = ImmutableSet.of(COMPRESSOR_PACKAGE + "LZ4Compressor",
                                                                                       COMPRESSOR_PACKAGE + "SnappyCompressor",
                                                                                       COMPRESSOR_PACKAGE + "DeflateCompressor",
                                                                                       COMPRESSOR_PACKAGE + "ZstdCompressor");

    // the memtables that write the commit log, which Apache Cassandra 4.0 replays
    private static final ImmutableSet<String> MEMTABLES = ImmutableSet.of("SkipListMemtable", "TrieMemtable", "TrieMemtableStage1");
    private static final String MEMTABLE_PACKAGE = "org.apache.cassandra.db.memtable.";

    private Cassandra4ModeChecks()
    {
    }

    /**
     * Throws if a node, {@code daemon}, sets another messaging version than the one of
     * {@link StorageCompatibilityMode#CASSANDRA_4}.
     */
    static void validateMode(boolean daemon)
    {
        if (daemon && DS_CURRENT_MESSAGING_VERSION.isPresent() && DS_CURRENT_MESSAGING_VERSION.getInt() != MessagingService.VERSION_40)
            throw new ConfigurationException(String.format("-D%s=%s isn't allowed in storage_compatibility_mode %s, which uses messaging version %d",
                                                           DS_CURRENT_MESSAGING_VERSION.getKey(), DS_CURRENT_MESSAGING_VERSION.getString(),
                                                           StorageCompatibilityMode.CASSANDRA_4, MessagingService.VERSION_40),
                                             false);
    }

    /**
     * Throws, naming each setting, if the configuration makes the node write what Apache Cassandra 4.0 doesn't read.
     */
    static void validateConfiguration(Config conf)
    {
        List<String> refused = new ArrayList<>();

        String format = System.getProperty(SSTableFormat.FORMAT_DEFAULT_PROP);
        if (format != null && !SSTableFormat.Type.BIG.name.equalsIgnoreCase(format))
            refused.add(String.format("-D%s=%s", SSTableFormat.FORMAT_DEFAULT_PROP, format));
        if (!"CRC32".equalsIgnoreCase(SSTABLE_CHECKSUM_TYPE.getString()))
            refused.add(String.format("-D%s=%s", SSTABLE_CHECKSUM_TYPE.getKey(), SSTABLE_CHECKSUM_TYPE.getString()));
        if (conf.flush_compression == Config.FlushCompression.adaptive)
            refused.add("flush_compression: adaptive");
        String selector = SSTABLE_COMPRESSION_SELECTOR_CLASS.getString();
        if (!selector.isEmpty() && !DefaultCompressionSelector.class.getName().equals(selector))
            refused.add(String.format("-D%s=%s", SSTABLE_COMPRESSION_SELECTOR_CLASS.getKey(), selector));
        if (SYSTEM_DISTRIBUTED_NTS_DC_OVERRIDE_PROPERTY.isPresent() || SYSTEM_DISTRIBUTED_NTS_RF_OVERRIDE_PROPERTY.isPresent())
            refused.add(String.format("-D%s and -D%s", SYSTEM_DISTRIBUTED_NTS_DC_OVERRIDE_PROPERTY.getKey(), SYSTEM_DISTRIBUTED_NTS_RF_OVERRIDE_PROPERTY.getKey()));
        // a commit log compressor without a class is no compression
        if (conf.commitlog_compression != null && !Strings.isNullOrEmpty(conf.commitlog_compression.class_name)
            && !COMMIT_LOG_COMPRESSORS.contains(expandCompressorName(conf.commitlog_compression.class_name)))
            refused.add("commitlog_compression: " + conf.commitlog_compression.class_name);
        // unlike the commit log, hints don't treat a compressor without a class as no compression
        if (conf.hints_compression != null && Strings.isNullOrEmpty(conf.hints_compression.class_name))
            refused.add("hints_compression: no compressor class");
        else if (conf.hints_compression != null && !COMMIT_LOG_COMPRESSORS.contains(expandCompressorName(conf.hints_compression.class_name)))
            refused.add("hints_compression: " + conf.hints_compression.class_name);
        // Apache Cassandra 4.0 has no default_compaction, and it would change the internal keyspaces' tables
        if (conf.default_compaction != null)
            refused.add("default_compaction: " + conf.default_compaction);
        if (conf.memtable != null && !conf.memtable.isEmpty())
        {
            String memtable = conf.memtable.get("class");
            if (memtable == null || !MEMTABLES.contains(memtable.startsWith(MEMTABLE_PACKAGE) ? memtable.substring(MEMTABLE_PACKAGE.length()) : memtable))
                refused.add("memtable: " + conf.memtable);
        }
        if (Boolean.TRUE.equals(conf.enable_uuid_sstable_identifiers))
            refused.add("enable_uuid_sstable_identifiers: true");

        if (!refused.isEmpty())
            throw new ConfigurationException(String.format("storage_compatibility_mode %s doesn't allow settings with which this node would " +
                                                           "write what Apache Cassandra 4.0 can't read: %s",
                                                           StorageCompatibilityMode.CASSANDRA_4, String.join("; ", refused)),
                                             false);
    }

    private static String expandCompressorName(String className)
    {
        return className.contains(".") ? className : COMPRESSOR_PACKAGE + className;
    }
}
