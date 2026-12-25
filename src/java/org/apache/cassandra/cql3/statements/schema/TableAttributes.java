/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.cql3.statements.schema;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQL3Type;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.CqlBuilder;
import org.apache.cassandra.cql3.functions.types.utils.Bytes;
import org.apache.cassandra.cql3.statements.PropertyDefinitions;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.schema.AutoRepairParams;
import org.apache.cassandra.schema.CachingParams;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.MemtableParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.schema.TableParams.Option;
import org.apache.cassandra.service.accord.topology.FastPathStrategy;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.service.consensus.migration.TransactionalMigrationFromMode;
import org.apache.cassandra.service.reads.SpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.repair.ReadRepairStrategy;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.tcm.transformations.AlterSchema;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.lang.String.format;
import static org.apache.cassandra.schema.TableParams.Option.ADDITIONAL_WRITE_POLICY;
import static org.apache.cassandra.schema.TableParams.Option.ALLOW_AUTO_SNAPSHOT;
import static org.apache.cassandra.schema.TableParams.Option.BLOOM_FILTER_FP_CHANCE;
import static org.apache.cassandra.schema.TableParams.Option.CACHING;
import static org.apache.cassandra.schema.TableParams.Option.CDC;
import static org.apache.cassandra.schema.TableParams.Option.COMMENT;
import static org.apache.cassandra.schema.TableParams.Option.COMPRESSION;
import static org.apache.cassandra.schema.TableParams.Option.CRC_CHECK_CHANCE;
import static org.apache.cassandra.schema.TableParams.Option.DEFAULT_TIME_TO_LIVE;
import static org.apache.cassandra.schema.TableParams.Option.EXTENSIONS;
import static org.apache.cassandra.schema.TableParams.Option.GC_GRACE_SECONDS;
import static org.apache.cassandra.schema.TableParams.Option.INCREMENTAL_BACKUPS;
import static org.apache.cassandra.schema.TableParams.Option.MAX_INDEX_INTERVAL;
import static org.apache.cassandra.schema.TableParams.Option.MEMTABLE_FLUSH_PERIOD_IN_MS;
import static org.apache.cassandra.schema.TableParams.Option.MIN_INDEX_INTERVAL;
import static org.apache.cassandra.schema.TableParams.Option.READ_REPAIR;
import static org.apache.cassandra.schema.TableParams.Option.SPECULATIVE_RETRY;
import static org.apache.cassandra.schema.TableParams.Option.TRANSACTIONAL_MODE;

public final class TableAttributes extends PropertyDefinitions
{
    public static final String ID = "id";
    public static final Set<String> validKeywords;
    private static final Set<String> obsoleteKeywords = ImmutableSet.of(
        "nodesync",
        "dse_vertex_label_property",
        "dse_edge_label_property"
    );

    private static final Set<String> UNSUPPORTED_DSE_COMPACTION_STRATEGIES = ImmutableSet.of(
        "org.apache.cassandra.db.compaction.TieredCompactionStrategy",
        "TieredCompactionStrategy",
        "org.apache.cassandra.db.compaction.MemoryOnlyStrategy",
        "MemoryOnlyStrategy"
    );

    static
    {
        ImmutableSet.Builder<String> validBuilder = ImmutableSet.builder();
        for (Option option : Option.values())
            validBuilder.add(option.toString());
        validBuilder.add(ID);
        validKeywords = validBuilder.build();
    }

    private final Map<ColumnIdentifier, DroppedColumn.Raw> droppedColumnRecords = new HashMap<>();

    boolean hasObsoleteOptions()
    {
        for (String keyword : obsoleteKeywords)
        {
            if (hasProperty(keyword))
                return true;
        }
        return false;
    }

    public void validate(String keyspace)
    {
        validate(validKeywords, obsoleteKeywords);
        build(TableParams.builder(keyspace)).validate();
    }

    /**
     * Checks the options against this node's storage compatibility mode. Only done where the statement is submitted: a
     * node replaying a committed statement from the metadata log must not refuse it.
     */
    public void validateStorageCompatibility()
    {
        Version version = ClusterMetadata.current().directory.commonSerializationVersion;
        if (!version.isAtLeast(Version.DS_1))
        {
            if (!droppedColumnRecords.isEmpty())
                throw new InvalidRequestException("Apache Cassandra 6.0 cannot replay DROPPED COLUMN RECORD while the cluster uses metadata version " + version);
            if (hasUnsupportedDseCompaction())
                throw new InvalidRequestException("Apache Cassandra 6.0 cannot replay compaction strategy " +
                                                  getMap(Option.COMPACTION).get(CompactionParams.Option.CLASS.toString()));
        }
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        // the default, which schema tables without the column stand for, is accepted, as DESCRIBE writes it
        if (hasOption(Option.AUTO_REPAIR)
            && !SchemaKeyspace.hasAutoRepairColumn()
            && !AutoRepairParams.fromMap(getMap(Option.AUTO_REPAIR)).equals(AutoRepairParams.DEFAULT))
            throw new ConfigurationException("auto_repair option is not supported while storage_compatibility_mode is "
                                             + mode + "; set storage_compatibility_mode to UPGRADING or NONE");

        // the schema tables of Cassandra 4.1, CC4 and DSE, which these modes roll back to, have no column for them
        if (mode.isBefore(5))
        {
            for (Option option : new Option[]{ ALLOW_AUTO_SNAPSHOT, INCREMENTAL_BACKUPS })
            {
                // only false is written to the schema, see SchemaKeyspace#addTableParamsToRowBuilder
                if (!getBoolean(option.toString(), true))
                    throw new ConfigurationException(option + " = false is not supported while storage_compatibility_mode is "
                                                     + mode
                                                     + "; set storage_compatibility_mode to UPGRADING or NONE");
            }
        }
    }

    public void addDroppedColumnRecord(ColumnIdentifier name, CQL3Type.Raw type, boolean isStatic, long timestamp)
    {
        DroppedColumn.Raw newRecord = new DroppedColumn.Raw(name, type, isStatic, timestamp);
        if (droppedColumnRecords.put(name, newRecord) != null)
            throw new InvalidRequestException(String.format("Cannot have multiple dropped column record for column %s", name));
    }

    public Collection<DroppedColumn.Raw> droppedColumnRecords()
    {
        return droppedColumnRecords.values();
    }

    /**
     * Refuses a transactional mode for a view. This is only for new statements, as the metadata log can have older ones.
     */
    void validateForView()
    {
        if (hasOption(TRANSACTIONAL_MODE) && TransactionalMode.fromString(getString(TRANSACTIONAL_MODE)) != TransactionalMode.off
            || hasOption(Option.TRANSACTIONAL_MIGRATION_FROM) && TransactionalMigrationFromMode.fromString(getString(Option.TRANSACTIONAL_MIGRATION_FROM)) != TransactionalMigrationFromMode.none)
            throw new ConfigurationException("Cannot set transactional_mode or transactional_migration_from for a materialized view");
    }

    boolean setsTransactionalMode()
    {
        return hasOption(TRANSACTIONAL_MODE) || hasOption(Option.TRANSACTIONAL_MIGRATION_FROM);
    }

    TableParams asNewTableParams(String keyspaceName)
    {
        TableParams.Builder builder = TableParams.builder(keyspaceName);
        if (!hasOption(Option.COMPACTION))
            builder.compaction(CompactionParams.defaultForNewTable());
        if (!hasOption(TRANSACTIONAL_MODE) && !SchemaConstants.isSystemKeyspace(keyspaceName) && Schema.instance.distributedKeyspaces().names().contains(keyspaceName))
            builder.transactionalMode(DatabaseDescriptor.defaultTransactionalMode());
        return build(builder);
    }

    TableParams asAlteredTableParams(TableParams previous)
    {
        if (getId() != null)
            throw new ConfigurationException("Cannot alter table id.");
        return build(previous.unbuild());
    }

    /**
     * The memtable configuration named by the memtable option, or {@code null} for the default one. The map form, from
     * Astra/CC 4.0 schemas, names a memtable class, translated to the configuration of that class.
     */
    public String memtableConfigurationKey()
    {
        if (!(properties.get(Option.MEMTABLE.toString()) instanceof Map))
            return getString(Option.MEMTABLE);

        String memtableClass = getMap(Option.MEMTABLE)
                               .entrySet()
                               .stream()
                               .filter(e -> e.getKey().equals("class"))
                               .map(Map.Entry::getValue)
                               .findFirst()
                               .orElse(null);

        if (memtableClass == null)
            return null;

        // Only process as a known memtable if it's in the standard package or is a short name (no package qualifier)
        if (!memtableClass.startsWith("org.apache.cassandra.db.memtable.") && memtableClass.contains("."))
            // Custom fully qualified class name from a different package.
            return memtableClass;

        // Extract short class name for comparison against known types
        String shortClassName = memtableClass.contains(".")
                                ? memtableClass.substring(memtableClass.lastIndexOf('.') + 1)
                                : memtableClass;

        String configKey = MemtableParams.standardConfigurationKey(shortClassName);
        // Unknown short name or unknown class in standard package - use as configuration key
        return configKey != null ? configKey : shortClassName;
    }

    /**
     * Whether the memtable option has the map form, which Cassandra 6.0 nodes can't read.
     */
    boolean hasMemtableMap()
    {
        return properties.get(Option.MEMTABLE.toString()) instanceof Map;
    }

    /**
     * The options as they follow {@code WITH} in CQL, with the memtable option in its string form and without the
     * obsolete options, which are ignored; {@code null} if an option has a value that can't be written back.
     */
    String toCqlWithMemtableKey()
    {
        return toCql(obsoleteKeywords);
    }

    @Override
    protected boolean appendValue(CqlBuilder builder, String name, Object value)
    {
        if (!name.equals(Option.MEMTABLE.toString()))
            return super.appendValue(builder, name, value);

        String key = memtableConfigurationKey();
        builder.appendWithSingleQuotes(key == null ? MemtableParams.DEFAULT.configurationKey() : key);
        return true;
    }

    public TableId getId() throws ConfigurationException
    {
        String id = getSimple(ID);
        try
        {
            return id != null ? TableId.fromString(id) : null;
        }
        catch (IllegalArgumentException e)
        {
            throw new ConfigurationException("Invalid table id", e);
        }
    }

    public static Set<String> validKeywords()
    {
        return ImmutableSet.copyOf(validKeywords);
    }

    public static Set<String> allKeywords()
    {
        return Sets.union(validKeywords, obsoleteKeywords);
    }

    /**
     * Returs `true` if this attributes instance has a COMPACTION option with a recognized unsupported compaction
     * strategy class (coming from DSE). `false` otherwise.
     */
    boolean hasUnsupportedDseCompaction()
    {
        if (hasOption(Option.COMPACTION))
        {
            Map<String, String> compactionOptions = getMap(Option.COMPACTION);
            String strategy = compactionOptions.get(CompactionParams.Option.CLASS.toString());
            return UNSUPPORTED_DSE_COMPACTION_STRATEGIES.contains(strategy);
        }
        else
        {
            return false;
        }
    }

    private TableParams build(TableParams.Builder builder)
    {
        if (hasOption(ALLOW_AUTO_SNAPSHOT))
            builder.allowAutoSnapshot(getBoolean(ALLOW_AUTO_SNAPSHOT.toString(), true));

        if (hasOption(BLOOM_FILTER_FP_CHANCE))
            builder.bloomFilterFpChance(getDouble(BLOOM_FILTER_FP_CHANCE));

        if (hasOption(CACHING))
            builder.caching(CachingParams.fromMap(getMap(CACHING)));

        if (hasOption(COMMENT))
            builder.comment(getString(COMMENT));
        
        if (hasOption(Option.COMPACTION))
        {
            if (hasUnsupportedDseCompaction())
                builder.compaction(CompactionParams.defaultForNewTable());
            else
            {
                CompactionParams compaction = CompactionParams.fromMap(getMap(Option.COMPACTION));
                if (!AlterSchema.isExecuting())
                    compaction.validateAllowed();
                builder.compaction(compaction);
            }
        }

        if (hasOption(COMPRESSION))
            builder.compression(CompressionParams.fromMap(getMap(COMPRESSION)));

        if (hasOption(Option.MEMTABLE))
            builder.memtable(MemtableParams.getWithFallback(memtableConfigurationKey()));

        if (hasOption(DEFAULT_TIME_TO_LIVE))
            builder.defaultTimeToLive(getInt(DEFAULT_TIME_TO_LIVE));

        // extensions in CQL are strings, but are stored as a frozen map<string,bytes>
        if (hasOption(EXTENSIONS))
            builder.extensions(getMap(EXTENSIONS)
                               .entrySet()
                               .stream()
                               .collect(Collectors.toMap(Map.Entry::getKey, entry -> Bytes.fromHexString(entry.getValue()))));

        if (hasOption(GC_GRACE_SECONDS))
            builder.gcGraceSeconds(getInt(GC_GRACE_SECONDS));

        if (hasOption(INCREMENTAL_BACKUPS))
            builder.incrementalBackups(getBoolean(INCREMENTAL_BACKUPS.toString(), true));

        if (hasOption(MAX_INDEX_INTERVAL))
            builder.maxIndexInterval(getInt(MAX_INDEX_INTERVAL));

        if (hasOption(MEMTABLE_FLUSH_PERIOD_IN_MS))
            builder.memtableFlushPeriodInMs(getInt(MEMTABLE_FLUSH_PERIOD_IN_MS));

        if (hasOption(MIN_INDEX_INTERVAL))
            builder.minIndexInterval(getInt(MIN_INDEX_INTERVAL));

        if (hasOption(SPECULATIVE_RETRY))
            builder.speculativeRetry(SpeculativeRetryPolicy.fromString(getString(SPECULATIVE_RETRY)));

        if (hasOption(ADDITIONAL_WRITE_POLICY))
            builder.additionalWritePolicy(SpeculativeRetryPolicy.fromString(getString(ADDITIONAL_WRITE_POLICY)));

        if (hasOption(CRC_CHECK_CHANCE))
            builder.crcCheckChance(getDouble(CRC_CHECK_CHANCE));

        if (hasOption(CDC))
            builder.cdc(getBoolean(CDC));

        if (hasOption(READ_REPAIR))
            builder.readRepair(ReadRepairStrategy.fromString(getString(READ_REPAIR)));

        if (hasOption(Option.FAST_PATH))
        {
            try
            {
                builder.fastPath(FastPathStrategy.fromMap(getMap(Option.FAST_PATH)));
            }
            catch (SyntaxException e)
            {
                builder.fastPath(FastPathStrategy.tableStrategyFromString(getString(Option.FAST_PATH)));
            }
        }

        if (hasOption(Option.TRANSACTIONAL_MODE))
            builder.transactionalMode(TransactionalMode.fromString(getString(Option.TRANSACTIONAL_MODE)));

        if (hasOption(Option.TRANSACTIONAL_MIGRATION_FROM))
            builder.transactionalMigrationFrom(TransactionalMigrationFromMode.fromString(getString(Option.TRANSACTIONAL_MIGRATION_FROM)));

        if (hasOption(Option.AUTO_REPAIR))
            builder.automatedRepair(AutoRepairParams.create(getMap(Option.AUTO_REPAIR)));

        return builder.build();
    }

    public boolean hasOption(Option option)
    {
        return hasProperty(option.toString());
    }

    private String getString(Option option)
    {
        String value = getSimple(option.toString());
        if (value == null)
            throw new IllegalStateException(format("Option '%s' is absent", option));
        return value;
    }

    private Map<String, String> getMap(Option option)
    {
        Map<String, String> value = getMap(option.toString());
        if (value == null)
            throw new IllegalStateException(format("Option '%s' is absent", option));
        return value;
    }

    private boolean getBoolean(Option option)
    {
        return parseBoolean(option.toString(), getString(option));
    }

    private int getInt(Option option)
    {
        return toInt(option.toString(), getString(option), null);
    }

    private double getDouble(Option option)
    {
        String value = getString(option);
        try
        {
            return Double.parseDouble(value);
        }
        catch (NumberFormatException e)
        {
            throw new SyntaxException(String.format("Invalid double value %s for '%s'", value, option));
        }
    }
}
