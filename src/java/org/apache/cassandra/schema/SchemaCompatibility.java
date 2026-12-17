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

package org.apache.cassandra.schema;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.functions.UDAggregate;
import org.apache.cassandra.cql3.functions.UDFunction;
import org.apache.cassandra.db.marshal.AbstractGeometricType;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DateRangeType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.sasi.SASIIndex;
import org.apache.cassandra.schema.KeyspaceMetadata.KeyspaceDiff;
import org.apache.cassandra.schema.Keyspaces.KeyspacesDiff;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * Checks that schema changes are ones Apache Cassandra 4.0 nodes read and accept, so that those nodes can share the
 * cluster and every node can go back to Apache Cassandra 4.0. Apache validates schema only when a statement changes it,
 * never when it loads it, and re-validates a table as a whole on every change, so every new or changed element is
 * checked whole.
 * <p>
 * At start, it also refuses DSE's materialized views this release can't read.
 * <p>
 * Replication strategies, compaction strategies, compressors and indexes must be classes Apache Cassandra 4.0 has: the
 * interfaces of this version aren't Apache's, so a class built for one rarely loads on the other.
 */
public final class SchemaCompatibility
{
    // SchemaConstants.NAME_LENGTH (cassandra-4.0.21)
    private static final int NAME_LENGTH = 48;

    // locator (cassandra-4.0.21)
    private static final Set<String> REPLICATION_CLASSES = ImmutableSet.of("org.apache.cassandra.locator.SimpleStrategy",
                                                                           "org.apache.cassandra.locator.NetworkTopologyStrategy");

    // CompactionParams.Option and AbstractCompactionStrategy#validateOptions (cassandra-4.0.21)
    private static final Set<String> COMPACTION_OPTIONS = ImmutableSet.of("class",
                                                                          "enabled",
                                                                          "provide_overlapping_tombstones",
                                                                          "only_purge_repaired_tombstones",
                                                                          "tombstone_threshold",
                                                                          "tombstone_compaction_interval",
                                                                          "unchecked_tombstone_compaction",
                                                                          "log_all",
                                                                          "min_threshold",
                                                                          "max_threshold");

    // SizeTieredCompactionStrategyOptions (cassandra-4.0.21)
    private static final Set<String> SIZE_TIERED_OPTIONS = ImmutableSet.of("min_sstable_size", "bucket_low", "bucket_high");

    // the validateOptions methods of each strategy (cassandra-4.0.21 SizeTieredCompactionStrategy,
    // LeveledCompactionStrategy, TimeWindowCompactionStrategy and DateTieredCompactionStrategy)
    private static final Map<String, Set<String>> COMPACTION_STRATEGY_OPTIONS =
        ImmutableMap.of("org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy",
                        SIZE_TIERED_OPTIONS,
                        "org.apache.cassandra.db.compaction.LeveledCompactionStrategy",
                        Sets.union(ImmutableSet.of("sstable_size_in_mb", "fanout_size", "single_sstable_uplevel"), SIZE_TIERED_OPTIONS),
                        "org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy",
                        Sets.union(ImmutableSet.of("timestamp_resolution",
                                                   "compaction_window_unit",
                                                   "compaction_window_size",
                                                   "expired_sstable_check_frequency_seconds",
                                                   "unsafe_aggressive_sstable_expiration"),
                                   SIZE_TIERED_OPTIONS),
                        "org.apache.cassandra.db.compaction.DateTieredCompactionStrategy",
                        Sets.union(ImmutableSet.of("timestamp_resolution",
                                                   "max_sstable_age_days",
                                                   "base_time_seconds",
                                                   "expired_sstable_check_frequency_seconds",
                                                   "max_window_size_seconds"),
                                   SIZE_TIERED_OPTIONS));

    // CompressionParams (cassandra-4.0.21)
    private static final Set<String> COMPRESSION_OPTIONS = ImmutableSet.of("class", "chunk_length_in_kb", "min_compress_ratio", "enabled");

    // the supportedOptions methods of each compressor (cassandra-4.0.21 io/compress)
    private static final Map<String, Set<String>> COMPRESSOR_OPTIONS =
        ImmutableMap.of("org.apache.cassandra.io.compress.LZ4Compressor", ImmutableSet.of("lz4_compressor_type", "lz4_high_compressor_level"),
                        "org.apache.cassandra.io.compress.SnappyCompressor", ImmutableSet.of(),
                        "org.apache.cassandra.io.compress.DeflateCompressor", ImmutableSet.of(),
                        "org.apache.cassandra.io.compress.ZstdCompressor", ImmutableSet.of("compression_level"),
                        "org.apache.cassandra.io.compress.NoopCompressor", ImmutableSet.of());

    private SchemaCompatibility()
    {
    }

    /**
     * The elements created or changed from {@code before} to {@code after} that Apache Cassandra 4.0 doesn't read or
     * accept, each described with the reason; empty if there are none.
     */
    public static List<String> incompatibilities(Keyspaces before, Keyspaces after)
    {
        List<String> incompatibilities = new ArrayList<>();
        KeyspacesDiff diff = Keyspaces.diff(before, after);

        for (KeyspaceMetadata keyspace : diff.created)
        {
            checkKeyspace(keyspace, incompatibilities);
            keyspace.types.forEach(type -> checkType(type, incompatibilities));
            keyspace.tables.forEach(table -> checkTable(table, incompatibilities));
            keyspace.views.forEach(view -> checkTable(view.metadata, incompatibilities));
            keyspace.userFunctions.udfs().forEach(function -> checkFunction(function, incompatibilities));
            keyspace.userFunctions.udas().forEach(aggregate -> checkAggregate(aggregate, incompatibilities));
        }

        for (KeyspaceDiff keyspaceDiff : diff.altered)
        {
            if (!keyspaceDiff.before.params.equals(keyspaceDiff.after.params))
                checkKeyspace(keyspaceDiff.after, incompatibilities);
            keyspaceDiff.types.created.forEach(type -> checkType(type, incompatibilities));
            keyspaceDiff.types.altered.forEach(altered -> checkType(altered.after, incompatibilities));
            keyspaceDiff.tables.created.forEach(table -> checkTable(table, incompatibilities));
            keyspaceDiff.tables.altered.forEach(altered -> checkTable(altered.after, incompatibilities));
            keyspaceDiff.views.created.forEach(view -> checkTable(view.metadata, incompatibilities));
            keyspaceDiff.views.altered.forEach(altered -> checkTable(altered.after.metadata, incompatibilities));
            keyspaceDiff.udfs.created.udfs().forEach(function -> checkFunction(function, incompatibilities));
            keyspaceDiff.udfs.altered.forEach(altered -> checkFunction(altered.after, incompatibilities));
            keyspaceDiff.udas.created.udas().forEach(aggregate -> checkAggregate(aggregate, incompatibilities));
            keyspaceDiff.udas.altered.forEach(altered -> checkAggregate(altered.after, incompatibilities));
        }

        return incompatibilities;
    }

    /**
     * The reasons Apache Cassandra 4.0 doesn't accept {@code compression} as the compression of {@code element}; empty
     * if none.
     */
    public static List<String> compressionIncompatibilities(String element, CompressionParams compression)
    {
        List<String> incompatibilities = new ArrayList<>();
        checkCompression(element, compression, incompatibilities);
        return incompatibilities;
    }

    /**
     * In storage_compatibility_mode CASSANDRA_4, throws naming the SASI indexes of the loaded schema, which this node
     * doesn't update on writes as Apache Cassandra 4.0 nodes do.
     */
    public static void validateLoadedSchemaInCassandra4Mode()
    {
        if (DatabaseDescriptor.getStorageCompatibilityMode() != StorageCompatibilityMode.CASSANDRA_4)
            return;

        List<String> indexes = new ArrayList<>();
        for (KeyspaceMetadata keyspace : Schema.instance.getNonSystemKeyspaces())
        {
            for (TableMetadata table : keyspace.tables)
            {
                for (IndexMetadata index : table.indexes)
                {
                    if (index.isCustom() && SASIIndex.class.getName().equals(index.getIndexClassName()))
                        indexes.add(keyspace.name + '.' + index.name);
                }
            }
        }

        if (!indexes.isEmpty())
            throw new ConfigurationException(String.format("storage_compatibility_mode %s doesn't support SASI indexes, as this node doesn't " +
                                                           "update them on writes; drop them on the Apache Cassandra 4.0 nodes first: %s",
                                                           StorageCompatibilityMode.CASSANDRA_4, String.join(", ", indexes)),
                                             false);
    }

    /**
     * Throws, naming each, if the schema has materialized views in the format of DSE 6.7 and later, with a version other
     * than 0 in system_schema.views: this release doesn't have their hidden columns, kept in DSE's
     * system_schema.hidden_columns, so it can't read their sstables.
     */
    public static void validateLoadedViews()
    {
        // not in the layout storage_compatibility_mode CASSANDRA_4 declares
        TableMetadata viewsTable = Schema.instance.getTableMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.VIEWS);
        if (viewsTable.getColumn(ColumnIdentifier.getInterned("version", true)) == null)
            return;

        List<String> views = new ArrayList<>();
        String query = String.format("SELECT keyspace_name, view_name, version FROM %s.%s", SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.VIEWS);
        for (UntypedResultSet.Row row : QueryProcessor.executeInternal(query))
        {
            if (row.has("version") && row.getInt("version") != 0)
                views.add(row.getString("keyspace_name") + '.' + row.getString("view_name"));
        }

        if (!views.isEmpty())
            throw new ConfigurationException(String.format("This node doesn't start with materialized views created on DSE 6.7 or later, whose hidden " +
                                                           "columns this release doesn't read; drop them before the upgrade, on DSE or the earlier " +
                                                           "release, and create them again once every node runs this release: %s",
                                                           String.join(", ", views)),
                                             false);
    }

    private static void checkKeyspace(KeyspaceMetadata keyspace, List<String> incompatibilities)
    {
        String element = "keyspace " + keyspace.name;
        if (keyspace.name.length() > NAME_LENGTH)
            incompatibilities.add(String.format("%s: name longer than %d characters", element, NAME_LENGTH));
        checkClass(element, "replication strategy", keyspace.params.replication.klass.getName(), REPLICATION_CLASSES, incompatibilities);
    }

    private static void checkType(UserType type, List<String> incompatibilities)
    {
        String element = "type " + type.keyspace + '.' + type.getNameAsString();
        type.fieldTypes().forEach(fieldType -> checkDataType(element, fieldType, incompatibilities));
    }

    private static void checkTable(TableMetadata table, List<String> incompatibilities)
    {
        String element = (table.isView() ? "view " : "table ") + table.keyspace + '.' + table.name;

        for (ColumnMetadata column : table.columns())
            checkDataType(element, column.type, incompatibilities);

        // a dropped non-frozen user type column is recorded with a non-frozen tuple type, which Apache doesn't have
        for (DroppedColumn dropped : table.droppedColumns.values())
        {
            checkDataType(element, dropped.column.type, incompatibilities);
            if (dropped.column.type instanceof TupleType && dropped.column.type.isMultiCell())
                incompatibilities.add(String.format("%s: dropped non-frozen column %s of a user type", element, dropped.column.name));
        }

        checkCompaction(element, table.params.compaction, incompatibilities);
        checkCompression(element, table.params.compression, incompatibilities);

        // a table without a memtable option takes this node's default, which the startup checks allow
        Map<String, String> memtable = table.params.memtable.asMap();
        if (!memtable.isEmpty() && !memtable.equals(DatabaseDescriptor.getMemtableOptions()))
            incompatibilities.add(String.format("%s: memtable %s", element, memtable));

        for (IndexMetadata index : table.indexes)
        {
            if (index.isCustom())
                incompatibilities.add(String.format("%s index %s: index %s", element, index.name, index.getIndexClassName()));
        }

        for (TriggerMetadata trigger : table.triggers)
        {
            if (trigger.classOption.startsWith("org.apache.cassandra."))
                incompatibilities.add(String.format("%s: trigger %s", element, trigger.classOption));
        }
    }

    private static void checkCompaction(String element, CompactionParams compaction, List<String> incompatibilities)
    {
        String strategy = compaction.klass().getName();
        if (!checkClass(element, "compaction strategy", strategy, COMPACTION_STRATEGY_OPTIONS.keySet(), incompatibilities))
            return;

        Set<String> strategyOptions = COMPACTION_STRATEGY_OPTIONS.get(strategy);
        for (String option : compaction.asMap().keySet())
        {
            if (!COMPACTION_OPTIONS.contains(option) && !strategyOptions.contains(option))
                incompatibilities.add(String.format("%s: compaction option '%s' of %s", element, option, compaction.klass().getSimpleName()));
        }
    }

    private static void checkCompression(String element, CompressionParams compression, List<String> incompatibilities)
    {
        if (!compression.isEnabled())
            return;

        String compressor = compression.klass().getName();
        if (!checkClass(element, "compressor", compressor, COMPRESSOR_OPTIONS.keySet(), incompatibilities))
            return;

        Set<String> compressorOptions = COMPRESSOR_OPTIONS.get(compressor);
        for (String option : compression.asMap().keySet())
        {
            if (!COMPRESSION_OPTIONS.contains(option) && !compressorOptions.contains(option))
                incompatibilities.add(String.format("%s: compression option '%s' of %s", element, option, compression.klass().getSimpleName()));
        }
    }

    private static void checkFunction(UDFunction function, List<String> incompatibilities)
    {
        String element = "function " + function.name();
        function.argTypes().forEach(type -> checkDataType(element, type, incompatibilities));
        checkDataType(element, function.returnType(), incompatibilities);
    }

    private static void checkAggregate(UDAggregate aggregate, List<String> incompatibilities)
    {
        String element = "aggregate " + aggregate.name();
        aggregate.argTypes().forEach(type -> checkDataType(element, type, incompatibilities));
        checkDataType(element, aggregate.stateType(), incompatibilities);
        checkDataType(element, aggregate.returnType(), incompatibilities);
    }

    private static void checkDataType(String element, AbstractType<?> type, List<String> incompatibilities)
    {
        AbstractType<?> unwrapped = type.unwrap();
        if (unwrapped instanceof AbstractGeometricType || unwrapped instanceof DateRangeType || unwrapped instanceof VectorType)
        {
            incompatibilities.add(String.format("%s: type %s", element, unwrapped.asCQL3Type()));
            return;
        }
        for (AbstractType<?> subType : unwrapped.subTypes())
            checkDataType(element, subType, incompatibilities);
    }

    /**
     * Adds an incompatibility, and returns false, when {@code className} isn't one of {@code apacheClasses}.
     */
    private static boolean checkClass(String element, String kind, String className, Set<String> apacheClasses, List<String> incompatibilities)
    {
        if (apacheClasses.contains(className))
            return true;

        incompatibilities.add(String.format("%s: %s %s", element, kind, className));
        return false;
    }
}
