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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.cql3.functions.UDAggregate;
import org.apache.cassandra.cql3.functions.UDFunction;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.marshal.AbstractGeometricType;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.DateRangeType;
import org.apache.cassandra.db.marshal.DurationType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.KeyspaceMetadata.KeyspaceDiff;
import org.apache.cassandra.schema.Keyspaces.KeyspacesDiff;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.utils.LocalizeString.toUpperCaseLocalized;

/**
 * Checks that Apache Cassandra 5.0 can load local schema changes and still alter the affected tables.
 * Apache validates the whole table on ALTER, so gossip schema changes must pass the checks for all columns,
 * indexes and options of each changed table.
 * <p>
 * The checks assume that operators install the same custom classes and carry over memtable configuration keys,
 * the target SSTable size, custom vector index settings and the number of data directories.
 */
public final class SchemaCompatibility
{
    private static final String APACHE_PACKAGE = "org.apache.cassandra.";

    // SchemaConstants.NAME_LENGTH (cassandra-5.0.9)
    private static final int NAME_LENGTH = 48;

    // locator (cassandra-5.0.9)
    private static final Set<String> REPLICATION_CLASSES = ImmutableSet.of("org.apache.cassandra.locator.SimpleStrategy",
                                                                           "org.apache.cassandra.locator.NetworkTopologyStrategy",
                                                                           "org.apache.cassandra.locator.LocalStrategy");

    // CompactionParams.Option and AbstractCompactionStrategy#validateOptions (cassandra-5.0.9)
    private static final Set<String> COMPACTION_OPTIONS = ImmutableSet.of("class",
                                                                          "enabled",
                                                                          "provide_overlapping_tombstones",
                                                                          "only_purge_repaired_tombstones",
                                                                          "tombstone_threshold",
                                                                          "tombstone_compaction_interval",
                                                                          "unchecked_tombstone_compaction",
                                                                          "log_all");

    // SizeTieredCompactionStrategyOptions (cassandra-5.0.9)
    private static final Set<String> SIZE_TIERED_OPTIONS = ImmutableSet.of("min_sstable_size", "bucket_low", "bucket_high");

    private static final Set<String> THRESHOLD_OPTIONS = ImmutableSet.of("min_threshold", "max_threshold");

    // the validateOptions methods of each strategy (cassandra-5.0.9 SizeTieredCompactionStrategy,
    // LeveledCompactionStrategy, TimeWindowCompactionStrategy and unified/Controller)
    private static final Map<String, Set<String>> COMPACTION_STRATEGY_OPTIONS =
        ImmutableMap.of("org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy",
                        Sets.union(THRESHOLD_OPTIONS, SIZE_TIERED_OPTIONS),
                        "org.apache.cassandra.db.compaction.LeveledCompactionStrategy",
                        ImmutableSet.<String>builder().add("sstable_size_in_mb", "fanout_size", "single_sstable_uplevel")
                                                      .addAll(THRESHOLD_OPTIONS)
                                                      .addAll(SIZE_TIERED_OPTIONS)
                                                      .build(),
                        "org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy",
                        ImmutableSet.<String>builder().add("timestamp_resolution",
                                                           "compaction_window_unit",
                                                           "compaction_window_size",
                                                           "expired_sstable_check_frequency_seconds",
                                                           "unsafe_aggressive_sstable_expiration")
                                                      .addAll(THRESHOLD_OPTIONS)
                                                      .addAll(SIZE_TIERED_OPTIONS)
                                                      .build(),
                        "org.apache.cassandra.db.compaction.UnifiedCompactionStrategy",
                        ImmutableSet.of("scaling_parameters",
                                        "min_sstable_size",
                                        "flush_size_override",
                                        "base_shard_count",
                                        "target_sstable_size",
                                        "sstable_growth",
                                        "max_sstables_to_compact",
                                        "unsafe_aggressive_sstable_expiration",
                                        "expired_sstable_check_frequency_seconds",
                                        "overlap_inclusion_method"));

    private static final String UNIFIED_COMPACTION_STRATEGY = "org.apache.cassandra.db.compaction.UnifiedCompactionStrategy";

    // unified/Controller (cassandra-5.0.9)
    private static final long UNIFIED_MIN_FLUSH_SIZE = 1L << 20;

    // UnifiedCompactionStrategy#parseScalingParameter (cassandra-5.0.9)
    private static final Pattern SCALING_PARAMETER = Pattern.compile("N|L\\d+|T\\d+|[+-]?\\d+");

    // CompressionParams (cassandra-5.0.9)
    private static final Set<String> COMPRESSION_OPTIONS = ImmutableSet.of("class", "chunk_length_in_kb", "min_compress_ratio", "enabled");

    // the supportedOptions methods of each compressor (cassandra-5.0.9 io/compress)
    private static final Map<String, Set<String>> COMPRESSOR_OPTIONS =
        ImmutableMap.of("org.apache.cassandra.io.compress.LZ4Compressor", ImmutableSet.of("lz4_compressor_type", "lz4_high_compressor_level"),
                        "org.apache.cassandra.io.compress.SnappyCompressor", ImmutableSet.of(),
                        "org.apache.cassandra.io.compress.DeflateCompressor", ImmutableSet.of(),
                        "org.apache.cassandra.io.compress.ZstdCompressor", ImmutableSet.of("compression_level"),
                        "org.apache.cassandra.io.compress.NoopCompressor", ImmutableSet.of());

    // index implementations (cassandra-5.0.9)
    private static final Set<String> INDEX_CLASSES = ImmutableSet.of("org.apache.cassandra.index.sai.StorageAttachedIndex",
                                                                     "org.apache.cassandra.index.sasi.SASIIndex");

    // StorageAttachedIndex#VALID_OPTIONS and IndexWriterConfig (cassandra-5.0.9)
    private static final String MAXIMUM_NODE_CONNECTIONS = "maximum_node_connections";
    private static final String CONSTRUCTION_BEAM_WIDTH = "construction_beam_width";
    private static final String OPTIMIZE_FOR = "optimize_for";
    private static final Set<String> ANALYSIS_OPTIONS = ImmutableSet.of("case_sensitive", "normalize", "ascii");
    private static final Set<String> SAI_OPTIONS = ImmutableSet.<String>builder().add(IndexTarget.TARGET_OPTION_NAME,
                                                                                      IndexTarget.CUSTOM_INDEX_OPTION_NAME,
                                                                                      MAXIMUM_NODE_CONNECTIONS,
                                                                                      CONSTRUCTION_BEAM_WIDTH,
                                                                                      "similarity_function",
                                                                                      OPTIMIZE_FOR)
                                                                                 .addAll(ANALYSIS_OPTIONS)
                                                                                 .build();
    // index/sai/disk/v1/vector/OptimizeFor (cassandra-5.0.9)
    private static final Set<String> OPTIMIZE_FOR_VALUES = ImmutableSet.of("LATENCY", "RECALL");

    // Apache Cassandra 5.0 parses the stored view predicate and prepares it as a SELECT on base table writes.
    private static final Set<Operator> VIEW_OPERATORS = ImmutableSet.of(Operator.EQ, Operator.LT, Operator.LTE, Operator.GT,
                                                                        Operator.GTE, Operator.IN, Operator.IS_NOT, Operator.CONTAINS,
                                                                        Operator.CONTAINS_KEY, Operator.LIKE);

    private SchemaCompatibility()
    {
    }

    /** The elements of the change that Apache Cassandra 5.0 doesn't read or accept. */
    public static List<String> incompatibilities(KeyspacesDiff diff)
    {
        List<String> incompatibilities = new ArrayList<>();

        for (KeyspaceMetadata keyspace : diff.created)
        {
            checkKeyspace(keyspace, incompatibilities);
            keyspace.types.forEach(type -> checkType(type, incompatibilities));
            keyspace.tables.forEach(table -> checkTable(table, incompatibilities));
            keyspace.views.forEach(view -> checkView(view, incompatibilities));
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
            keyspaceDiff.views.created.forEach(view -> checkView(view, incompatibilities));
            keyspaceDiff.views.altered.forEach(altered -> checkView(altered.after, incompatibilities));
            keyspaceDiff.udfs.created.udfs().forEach(function -> checkFunction(function, incompatibilities));
            keyspaceDiff.udfs.altered.forEach(altered -> checkFunction(altered.after, incompatibilities));
            keyspaceDiff.udas.created.udas().forEach(aggregate -> checkAggregate(aggregate, incompatibilities));
            keyspaceDiff.udas.altered.forEach(altered -> checkAggregate(altered.after, incompatibilities));
        }

        return incompatibilities;
    }

    /**
     * The reasons Apache Cassandra 5.0 doesn't accept {@code compaction} as the compaction of {@code element}; empty if
     * none.
     */
    public static List<String> compactionIncompatibilities(String element, CompactionParams compaction)
    {
        List<String> incompatibilities = new ArrayList<>();
        checkCompaction(element, compaction, incompatibilities);
        return incompatibilities;
    }

    /**
     * The reasons Apache Cassandra 5.0 doesn't accept {@code compression} as the compression of {@code element}; empty
     * if none.
     */
    public static List<String> compressionIncompatibilities(String element, CompressionParams compression)
    {
        List<String> incompatibilities = new ArrayList<>();
        checkCompression(element, compression, incompatibilities);
        return incompatibilities;
    }

    /**
     * The reasons Apache Cassandra 5.0 doesn't accept {@code compressor}, a compressor class and its options, as the
     * compressor of {@code element}, a commit log or hints setting, whose files name their compressor: only its own
     * compressors. An empty class disables commit log compression. The caller rejects an empty class for hints.
     */
    public static List<String> compressorIncompatibilities(String element, ParameterizedClass compressor)
    {
        List<String> incompatibilities = new ArrayList<>();
        if (compressor.class_name == null || compressor.class_name.isEmpty())
            return incompatibilities;

        String className = compressor.class_name.contains(".") ? compressor.class_name : "org.apache.cassandra.io.compress." + compressor.class_name;
        if (!COMPRESSOR_OPTIONS.containsKey(className))
        {
            incompatibilities.add(String.format("%s: compressor %s", element, className));
            return incompatibilities;
        }

        if (compressor.parameters != null)
        {
            for (String option : compressor.parameters.keySet())
            {
                if (!COMPRESSOR_OPTIONS.get(className).contains(option))
                    incompatibilities.add(String.format("%s: compressor option '%s'", element, option));
            }
        }
        return incompatibilities;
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

    private static void checkView(ViewMetadata view, List<String> incompatibilities)
    {
        checkTable(view.metadata, incompatibilities);
        // Apache 5.0 parses the stored WHERE clause each time it loads the view.
        checkWhereClause("view " + view.metadata, view.whereClause.root(), true, incompatibilities);
    }

    private static void checkWhereClause(String element, WhereClause.ExpressionElement expression, boolean root,
                                         List<String> incompatibilities)
    {
        if (expression.isDisjunction())
            incompatibilities.add(element + ": OR in WHERE clause");
        else if (!root && expression.relations().size() + expression.operations().size() > 1)
            incompatibilities.add(element + ": parenthesized conditions in WHERE clause");

        for (Relation relation : expression.relations())
        {
            Operator operator = relation.operator();
            if (!VIEW_OPERATORS.contains(operator))
                incompatibilities.add(element + ": " + (operator == Operator.BOUNDED_ANN ? "GEO_DISTANCE" : operator) + " in WHERE clause");
        }
        for (WhereClause.ExpressionElement child : expression.operations())
            checkWhereClause(element, child, false, incompatibilities);
    }

    private static void checkTable(TableMetadata table, List<String> incompatibilities)
    {
        String element = (table.isView() ? "view " : "table ") + table.keyspace + '.' + table.name;

        for (ColumnMetadata column : table.columns())
            checkDataType(element, column.type, incompatibilities);

        for (DroppedColumn dropped : table.droppedColumns.values())
        {
            // Apache reads a dropped multi-cell UDT as a frozen tuple and cannot decode its existing cells.
            if (dropped.column.type.isTuple() && dropped.column.type.isMultiCell())
                incompatibilities.add(element + ": cannot drop non-frozen user type column " + dropped.column.name);
            else
                checkDataType(element, dropped.column.type, incompatibilities);
        }

        checkCompaction(element, table.params.compaction, incompatibilities);
        checkCompression(element, table.params.compression, incompatibilities);

        if (table.params.memtable != MemtableParams.DEFAULT)
        {
            String key = table.params.memtable.configurationKey();
            if (!MemtableParams.knownDefinitions().contains(key))
                incompatibilities.add(String.format("%s: memtable configuration '%s' isn't defined in this node's memtable configurations", element, key));
        }

        Set<Pair<ColumnMetadata, IndexTarget.Type>> storageAttachedTargets = new HashSet<>();
        for (IndexMetadata index : table.indexes)
        {
            checkIndex(element, table, index, incompatibilities);

            // cassandra-5.0.9 StorageAttachedIndex#validateOptions allows one storage-attached index per target
            Pair<ColumnMetadata, IndexTarget.Type> target = target(table, index);
            if (target != null && StorageAttachedIndex.class.getName().equals(index.getIndexClassName()) && !storageAttachedTargets.add(target))
                incompatibilities.add(String.format("%s: more than one storage-attached index on column %s", element, target.left.name));
        }
    }

    private static void checkCompaction(String element, CompactionParams compaction, List<String> incompatibilities)
    {
        Map<String, String> options = compaction.asMap();
        String strategy = compaction.klass().getName();
        if (!checkClass(element, "compaction strategy", strategy, COMPACTION_STRATEGY_OPTIONS.keySet(), incompatibilities)
            || !strategy.startsWith(APACHE_PACKAGE))
            return;

        Set<String> strategyOptions = COMPACTION_STRATEGY_OPTIONS.get(strategy);
        for (String option : options.keySet())
        {
            if (!COMPACTION_OPTIONS.contains(option) && !strategyOptions.contains(option))
                incompatibilities.add(String.format("%s: compaction option '%s' of %s", element, option, compaction.klass().getSimpleName()));
        }

        // Apache CompactionParams.validate checks these bounds after validating the strategy options.
        if (strategyOptions.contains("min_threshold"))
        {
            try
            {
                int min = compaction.minCompactionThreshold();
                int max = compaction.maxCompactionThreshold();
                if (min < 2 || max <= 0 || min > max)
                    incompatibilities.add(String.format("%s: expected 2 <= min_threshold (%d) <= max_threshold (%d)", element, min, max));
            }
            catch (NumberFormatException e)
            {
                incompatibilities.add(element + ": min_threshold and max_threshold must be integers in range");
            }
        }

        String scalingParameters = options.get("scaling_parameters");
        if (scalingParameters != null)
        {
            for (String parameter : scalingParameters.split(","))
            {
                if (!SCALING_PARAMETER.matcher(parameter.trim()).matches())
                    incompatibilities.add(String.format("%s: compaction scaling parameter '%s'", element, parameter.trim()));
            }
        }

        if (strategy.equals(UNIFIED_COMPACTION_STRATEGY))
        {
            try
            {
                validateUnifiedCompactionOptions(options);
            }
            catch (ConfigurationException | NumberFormatException e)
            {
                incompatibilities.add(String.format("%s: compaction options of UnifiedCompactionStrategy: %s", element, e.getMessage()));
            }
        }
    }

    // Additional bounds in cassandra-5.0.9 unified/Controller#validateOptions.
    private static void validateUnifiedCompactionOptions(Map<String, String> options)
    {
        String flush = options.get("flush_size_override");
        if (flush != null && FBUtilities.parseHumanReadableBytes(flush) < UNIFIED_MIN_FLUSH_SIZE)
            throw new ConfigurationException("flush_size_override " + flush + " is below 1MiB");

        String target = options.get("target_sstable_size");
        long targetSize;
        if (target == null)
            targetSize = CassandraRelevantProperties.UCS_TARGET_SSTABLE_SIZE.getSizeInBytes();
        else
        {
            double size = FBUtilities.parseHumanReadable(target, null, "B");
            if (size >= Long.MAX_VALUE)
                throw new ConfigurationException("target_sstable_size " + target + " is out of range");
            targetSize = (long) Math.ceil(size);
        }

        String minimum = options.get("min_sstable_size");
        if (minimum != null)
        {
            long minSize = FBUtilities.parseHumanReadableBytes(minimum);
            if (minSize < 0 || minSize >= (long) Math.ceil(targetSize * Math.sqrt(0.5)))
                throw new ConfigurationException("min_sstable_size " + minimum + " should be at least 0 and less than 70% of the target SSTable size");
        }
    }

    private static void checkCompression(String element, CompressionParams compression, List<String> incompatibilities)
    {
        if (!compression.isEnabled())
            return;

        String compressor = compression.klass().getName();
        if (!checkClass(element, "compressor", compressor, COMPRESSOR_OPTIONS.keySet(), incompatibilities)
            || !compressor.startsWith(APACHE_PACKAGE))
            return;

        Set<String> compressorOptions = COMPRESSOR_OPTIONS.get(compressor);
        for (String option : compression.asMap().keySet())
        {
            if (!COMPRESSION_OPTIONS.contains(option) && !compressorOptions.contains(option))
                incompatibilities.add(String.format("%s: compression option '%s' of %s", element, option, compression.klass().getSimpleName()));
        }
    }

    private static void checkIndex(String tableElement, TableMetadata table, IndexMetadata index, List<String> incompatibilities)
    {
        String element = tableElement + " index " + index.name;
        if (!index.isCustom())
            return;

        // system_schema.indexes stores the alias. Apache cannot expand aliases from trusted_index_implementations.
        String stored = index.options.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME);
        if (!stored.contains(".") && !stored.equalsIgnoreCase("sai") && !stored.equalsIgnoreCase("StorageAttachedIndex"))
            incompatibilities.add(String.format("%s: unknown index alias '%s'", element, stored));

        String indexClass = index.getIndexClassName();
        checkClass(element, "index", indexClass, INDEX_CLASSES, incompatibilities);

        Pair<ColumnMetadata, IndexTarget.Type> target = target(table, index);
        if (target == null)
            return;

        // cassandra-5.0.9 CreateIndexStatement#validateCustomIndexColumnName
        String targetName = target.left.name.toString();
        if (!SchemaConstants.isValidCharsName(targetName) || targetName.length() > NAME_LENGTH)
            incompatibilities.add(String.format("%s: target column name '%s' isn't a word of at most %d characters", element, targetName, NAME_LENGTH));

        if (!StorageAttachedIndex.class.getName().equals(indexClass))
            return;

        for (String option : index.options.keySet())
        {
            if (!SAI_OPTIONS.contains(option))
                incompatibilities.add(String.format("%s: option '%s'", element, option));
        }

        if (!CassandraRelevantProperties.SAI_VECTOR_ALLOW_CUSTOM_PARAMETERS.getBoolean())
        {
            for (String option : new String[]{ MAXIMUM_NODE_CONNECTIONS, CONSTRUCTION_BEAM_WIDTH })
            {
                if (index.options.containsKey(option))
                    incompatibilities.add(String.format("%s: option '%s' needs %s", element, option, CassandraRelevantProperties.SAI_VECTOR_ALLOW_CUSTOM_PARAMETERS.getKey()));
            }
        }

        String optimizeFor = index.options.get(OPTIMIZE_FOR);
        if (optimizeFor != null && !OPTIMIZE_FOR_VALUES.contains(toUpperCaseLocalized(optimizeFor)))
            incompatibilities.add(String.format("%s: %s '%s'", element, OPTIMIZE_FOR, optimizeFor));

        AbstractType<?> indexedType = TypeUtil.cellValueType(target.left, target.right).unwrap();
        boolean analyzed = false;
        for (String option : index.options.keySet())
        {
            if (ANALYSIS_OPTIONS.contains(option))
            {
                analyzed = true;
                break;
            }
        }
        if (analyzed && (target.left.isPrimaryKeyColumn() || !(indexedType instanceof UTF8Type || indexedType instanceof AsciiType)))
            incompatibilities.add(String.format("%s: analysis options on column %s", element, target.left.name));

        if (StorageAttachedIndex.indexesBlobTerms(indexedType))
            incompatibilities.add(String.format("%s: index on blob values of column %s", element, target.left.name));

        if (indexedType instanceof VectorType)
        {
            if (!(((VectorType<?>) indexedType).elementType instanceof FloatType))
                incompatibilities.add(String.format("%s: vector index on non-float vector column %s", element, target.left.name));
            if (DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations().length > 1)
                incompatibilities.add(String.format("%s: vector index with more than one data directory", element));
        }
    }

    /**
     * The column and target type of an index with a target, or null for one without.
     */
    private static Pair<ColumnMetadata, IndexTarget.Type> target(TableMetadata table, IndexMetadata index)
    {
        String target = index.options.get(IndexTarget.TARGET_OPTION_NAME);
        return target == null ? null : TargetParser.parse(table, target);
    }

    private static void checkFunction(UDFunction function, List<String> incompatibilities)
    {
        String element = "function " + function.name();
        if (function.isDeterministic() || function.isMonotonic() || !function.monotonicOn().isEmpty())
            incompatibilities.add(String.format("%s: DETERMINISTIC or MONOTONIC", element));
        function.argTypes().forEach(type -> checkDataType(element, type, incompatibilities));
        checkDataType(element, function.returnType(), incompatibilities);
    }

    private static void checkAggregate(UDAggregate aggregate, List<String> incompatibilities)
    {
        String element = "aggregate " + aggregate.name();
        if (aggregate.isDeterministic())
            incompatibilities.add(String.format("%s: DETERMINISTIC", element));
        aggregate.argTypes().forEach(type -> checkDataType(element, type, incompatibilities));
        checkDataType(element, aggregate.stateType(), incompatibilities);
        checkDataType(element, aggregate.returnType(), incompatibilities);
    }

    private static void checkDataType(String element, AbstractType<?> type, List<String> incompatibilities)
    {
        AbstractType<?> unwrapped = type.unwrap();
        if (unwrapped instanceof AbstractGeometricType || unwrapped instanceof DateRangeType)
        {
            incompatibilities.add(String.format("%s: type %s", element, unwrapped.asCQL3Type()));
            return;
        }
        // Apache checks collection types even when parsing fields of a user type from system_schema.
        if (unwrapped.isCollection())
        {
            if (unwrapped.isMultiCell())
            {
                for (AbstractType<?> subType : unwrapped.subTypes())
                {
                    if (subType.isMultiCell())
                    {
                        incompatibilities.add(element + ": non-frozen type inside " + unwrapped.asCQL3Type());
                        break;
                    }
                }
            }
            if (unwrapped instanceof SetType && ((SetType<?>) unwrapped).getElementsType() == DurationType.instance)
                incompatibilities.add(element + ": duration as a set element");
            if (unwrapped instanceof MapType && ((MapType<?, ?>) unwrapped).getKeysType() == DurationType.instance)
                incompatibilities.add(element + ": duration as a map key");
        }
        for (AbstractType<?> subType : unwrapped.subTypes())
            checkDataType(element, subType, incompatibilities);
    }

    /**
     * Adds an incompatibility, and returns false, when {@code className} is under {@code org.apache.cassandra.} and
     * isn't one of {@code apacheClasses}.
     */
    private static boolean checkClass(String element, String kind, String className, Set<String> apacheClasses, List<String> incompatibilities)
    {
        if (!className.startsWith(APACHE_PACKAGE) || apacheClasses.contains(className))
            return true;

        incompatibilities.add(String.format("%s: %s %s", element, kind, className));
        return false;
    }
}
