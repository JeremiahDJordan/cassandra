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
import java.util.Collections;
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
import org.apache.cassandra.db.marshal.ListType;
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
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.LocalizeString.toUpperCaseLocalized;

/**
 * Checks local schema changes for compatibility with Apache Cassandra. Apache 5.0 revalidates the whole
 * table on ALTER, so the gossip checks cover all columns, indexes and options of a changed table. For the
 * Apache 6.0 metadata log, check only what the entry changes so that existing definitions can be replayed.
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

    // SizeTieredCompactionStrategyOptions in Apache Cassandra 5.0.9 and 6.0
    private static final Set<String> SIZE_TIERED_OPTIONS = ImmutableSet.of("min_sstable_size", "bucket_low", "bucket_high");

    private static final Set<String> THRESHOLD_OPTIONS = ImmutableSet.of("min_threshold", "max_threshold");

    // The three legacy strategies have the same options in Apache Cassandra 5.0.9 and 6.0 (243566b968a).
    // Each unified/Controller has its own set of options.
    private static final Map<String, Set<String>> LEGACY_STRATEGIES =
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
                                                      .build());

    private static final String UNIFIED_COMPACTION_STRATEGY = "org.apache.cassandra.db.compaction.UnifiedCompactionStrategy";
    private static final Set<String> UCS_50 = ImmutableSet.of("scaling_parameters",
                                                             "min_sstable_size",
                                                             "flush_size_override",
                                                             "base_shard_count",
                                                             "target_sstable_size",
                                                             "sstable_growth",
                                                             "max_sstables_to_compact",
                                                             "unsafe_aggressive_sstable_expiration",
                                                             "expired_sstable_check_frequency_seconds",
                                                             "overlap_inclusion_method");

    private static final Set<String> UCS_60 = Sets.union(UCS_50, ImmutableSet.of("parallelize_output_shards", "max_sstables_per_shard_factor"));

    // unified/Controller in both releases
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

    // ZstdDictionaryCompressor in Apache Cassandra 6.0
    private static final String ZSTD_DICTIONARY = "org.apache.cassandra.io.compress.ZstdDictionaryCompressor";
    private static final Set<String> DICTIONARY_OPTIONS = ImmutableSet.of("compression_level", "training_max_dictionary_size",
                                                                         "training_max_total_sample_size", "training_min_frequency");

    // db/memtable in both releases
    private static final Set<String> MEMTABLE_CLASSES = ImmutableSet.of("org.apache.cassandra.db.memtable.SkipListMemtable",
                                                                        "org.apache.cassandra.db.memtable.SkipListMemtableFactory",
                                                                        "org.apache.cassandra.db.memtable.ShardedSkipListMemtable",
                                                                        "org.apache.cassandra.db.memtable.TrieMemtable");

    // index implementations in both releases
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
    // StorageAttachedIndex.VALID_OPTIONS in Apache Cassandra 6.0
    private static final Set<String> SAI_OPTIONS_60 = Sets.union(SAI_OPTIONS, ImmutableSet.of("shards"));

    // index/sai/disk/v1/vector/OptimizeFor in both releases
    private static final Set<String> OPTIMIZE_FOR_VALUES = ImmutableSet.of("LATENCY", "RECALL");

    // Apache Cassandra 5.0 parses the stored view predicate and prepares it as a SELECT on base table writes.
    private static final Set<Operator> VIEW_OPERATORS = ImmutableSet.of(Operator.EQ, Operator.LT, Operator.LTE, Operator.GT,
                                                                        Operator.GTE, Operator.IN, Operator.IS_NOT, Operator.CONTAINS,
                                                                        Operator.CONTAINS_KEY, Operator.LIKE);
    private static final Set<Operator> APACHE_6_VIEW_OPERATORS = ImmutableSet.of(Operator.NEQ, Operator.BETWEEN, Operator.NOT_IN,
                                                                                Operator.NOT_CONTAINS, Operator.NOT_CONTAINS_KEY);

    private static final SchemaCompatibility APACHE_5 = new SchemaCompatibility(false, true);
    private static final SchemaCompatibility APACHE_6 = new SchemaCompatibility(true, true);
    private static final SchemaCompatibility APACHE_6_LOG = new SchemaCompatibility(true, false);

    public static SchemaCompatibility forApache(StorageCompatibilityMode mode)
    {
        if (!mode.writesApacheSSTables())
            throw new IllegalArgumentException("Expected an Apache 5.0 or 6.0 storage compatibility mode, got " + mode);
        return mode == StorageCompatibilityMode.CASSANDRA_6 ? APACHE_6 : APACHE_5;
    }

    private final boolean apache6;
    private final boolean checkLocalSettings;
    private final Map<String, Set<String>> strategies;
    private final Map<String, Set<String>> compressors;

    private SchemaCompatibility(boolean apache6, boolean checkLocalSettings)
    {
        this.apache6 = apache6;
        this.checkLocalSettings = checkLocalSettings;
        strategies = ImmutableMap.<String, Set<String>>builder().putAll(LEGACY_STRATEGIES)
                                                               .put(UNIFIED_COMPACTION_STRATEGY, apache6 ? UCS_60 : UCS_50)
                                                               .build();
        compressors = apache6 ? ImmutableMap.<String, Set<String>>builder().putAll(COMPRESSOR_OPTIONS)
                                                                         .put(ZSTD_DICTIONARY, DICTIONARY_OPTIONS)
                                                                         .build()
                              : COMPRESSOR_OPTIONS;
    }

    /**
     * Validate the change at submission and before committing it to the shared log. The coordinator and the
     * metadata service may run in different modes. Neither may add an entry that an Apache node cannot replay.
     * A committed transformation is never subject to this check.
     */
    public static String refusal(ClusterMetadata metadata, KeyspacesDiff diff)
    {
        return APACHE_6.checkLogChange(metadata, diff);
    }

    /** A CMS member cannot use its own configuration to refuse a change validated by the coordinator. */
    public static String refusalAtCommit(ClusterMetadata metadata, KeyspacesDiff diff)
    {
        return APACHE_6_LOG.checkLogChange(metadata, diff);
    }

    private String checkLogChange(ClusterMetadata metadata, KeyspacesDiff diff)
    {
        Version version = metadata.directory.commonSerializationVersion;
        if (version.isAtLeast(Version.DS_1))
            return null;

        List<String> reasons = check(diff);
        return reasons.isEmpty() ? null : "Apache Cassandra 6.0 cannot apply this schema change while the cluster uses metadata version " +
                                          version + ": " + String.join("; ", reasons);
    }

    /** The elements of the change that Apache Cassandra 5.0 doesn't read or accept. */
    public static List<String> incompatibilities(KeyspacesDiff diff)
    {
        return APACHE_5.check(diff);
    }

    private List<String> check(KeyspacesDiff diff)
    {
        List<String> incompatibilities = new ArrayList<>();

        for (KeyspaceMetadata keyspace : diff.created)
        {
            checkKeyspace(keyspace, incompatibilities);
            keyspace.types.forEach(type -> checkType(type, incompatibilities));
            keyspace.tables.forEach(table -> checkTable(null, table, incompatibilities));
            keyspace.views.forEach(view -> checkView(null, view, incompatibilities));
            keyspace.userFunctions.udfs().forEach(function -> checkFunction(function, incompatibilities));
            keyspace.userFunctions.udas().forEach(aggregate -> checkAggregate(aggregate, incompatibilities));
        }

        for (KeyspaceDiff keyspaceDiff : diff.altered)
        {
            if (!keyspaceDiff.before.params.equals(keyspaceDiff.after.params))
                checkKeyspace(keyspaceDiff.after, incompatibilities);
            keyspaceDiff.types.created.forEach(type -> checkType(type, incompatibilities));
            keyspaceDiff.types.altered.forEach(altered -> checkType(altered.after, incompatibilities));
            keyspaceDiff.tables.created.forEach(table -> checkTable(null, table, incompatibilities));
            keyspaceDiff.tables.altered.forEach(altered -> checkTable(apache6 ? altered.before : null, altered.after, incompatibilities));
            keyspaceDiff.views.created.forEach(view -> checkView(null, view, incompatibilities));
            keyspaceDiff.views.altered.forEach(altered -> checkView(apache6 ? altered.before : null, altered.after, incompatibilities));
            keyspaceDiff.udfs.created.udfs().forEach(function -> checkFunction(function, incompatibilities));
            keyspaceDiff.udfs.altered.forEach(altered -> checkFunction(altered.after, incompatibilities));
            keyspaceDiff.udas.created.udas().forEach(aggregate -> checkAggregate(aggregate, incompatibilities));
            keyspaceDiff.udas.altered.forEach(altered -> checkAggregate(altered.after, incompatibilities));
        }

        return incompatibilities;
    }

    /**
     * The reasons Apache Cassandra doesn't accept {@code compaction} as the compaction of {@code element}; empty if
     * none.
     */
    public List<String> compactionIncompatibilities(String element, CompactionParams compaction)
    {
        List<String> incompatibilities = new ArrayList<>();
        checkCompaction(element, compaction, incompatibilities);
        return incompatibilities;
    }

    /**
     * The reasons Apache Cassandra doesn't accept {@code compression} as the compression of {@code element}; empty
     * if none.
     */
    public List<String> compressionIncompatibilities(String element, CompressionParams compression)
    {
        List<String> incompatibilities = new ArrayList<>();
        checkCompression(element, compression, incompatibilities);
        return incompatibilities;
    }

    /**
     * The reasons Apache Cassandra doesn't accept {@code compressor}, a compressor class and its options, as the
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

    private void checkKeyspace(KeyspaceMetadata keyspace, List<String> incompatibilities)
    {
        String element = "keyspace " + keyspace.name;
        if (keyspace.name.length() > NAME_LENGTH)
            incompatibilities.add(String.format("%s: name longer than %d characters", element, NAME_LENGTH));
        if (apache6 && keyspace.params.replication.isMeta())
            return;
        checkClass(element, "replication strategy", keyspace.params.replication.klass.getName(), REPLICATION_CLASSES, incompatibilities);
    }

    private void checkType(UserType type, List<String> incompatibilities)
    {
        String element = "type " + type.keyspace + '.' + type.getNameAsString();
        for (AbstractType<?> field : type.fieldTypes())
        {
            if (apache6 && field.isUDT() && field.isMultiCell())
                incompatibilities.add(element + ": non-frozen UDT field " + field.asCQL3Type());
            checkDataType(element, field, incompatibilities);
        }
    }

    private void checkView(ViewMetadata before, ViewMetadata view, List<String> incompatibilities)
    {
        checkTable(before == null ? null : before.metadata, view.metadata, incompatibilities);
        // Both Apache releases parse the stored WHERE clause when loading a view.
        if (before == null || !before.whereClause.equals(view.whereClause))
            checkWhereClause("view " + view.metadata, view.whereClause.root(), true, incompatibilities);
    }

    private void checkWhereClause(String element, WhereClause.ExpressionElement expression, boolean root,
                                  List<String> incompatibilities)
    {
        if (expression.isDisjunction())
            incompatibilities.add(element + ": OR in WHERE clause");
        else if (!root && expression.relations().size() + expression.operations().size() > 1)
            incompatibilities.add(element + ": parenthesized conditions in WHERE clause");

        for (Relation relation : expression.relations())
        {
            Operator operator = relation.operator();
            if (!VIEW_OPERATORS.contains(operator) && !(apache6 && APACHE_6_VIEW_OPERATORS.contains(operator)))
                incompatibilities.add(element + ": " + (operator == Operator.BOUNDED_ANN ? "GEO_DISTANCE" : operator) + " in WHERE clause");
        }
        for (WhereClause.ExpressionElement child : expression.operations())
            checkWhereClause(element, child, false, incompatibilities);
    }

    // A gossip peer loads the whole changed table. A log entry needs only the new and changed elements.
    private void checkTable(TableMetadata before, TableMetadata table, List<String> incompatibilities)
    {
        String element = (table.isView() ? "view " : "table ") + table.keyspace + '.' + table.name;

        for (ColumnMetadata column : table.columns())
            if (before == null || !column.equals(before.getColumn(column.name)))
                checkDataType(element, column.type, incompatibilities);

        for (DroppedColumn dropped : table.droppedColumns.values())
        {
            if (before != null && dropped.equals(before.droppedColumns.get(dropped.column.name.bytes)))
                continue;
            // Apache reads a dropped multi-cell UDT as a frozen tuple and cannot decode its existing cells.
            if (dropped.column.type.isTuple() && dropped.column.type.isMultiCell())
                incompatibilities.add(element + ": cannot drop non-frozen user type column " + dropped.column.name);
            else
                checkDataType(element, dropped.column.type, incompatibilities);
        }

        if (before == null || !before.params.compaction.equals(table.params.compaction))
            checkCompaction(element, table.params.compaction, incompatibilities);
        if (before == null || !before.params.compression.equals(table.params.compression))
            checkCompression(element, table.params.compression, incompatibilities);

        if (checkLocalSettings && table.params.memtable != MemtableParams.DEFAULT &&
            (before == null || !before.params.memtable.equals(table.params.memtable)))
        {
            String key = table.params.memtable.configurationKey();
            if (!MemtableParams.knownDefinitions().contains(key))
                incompatibilities.add(String.format("%s: memtable configuration '%s' isn't defined in this node's memtable configurations", element, key));
            else if (apache6)
            {
                String className = MemtableParams.configurationClassName(key);
                if (className == null)
                    incompatibilities.add(String.format("%s: memtable configuration '%s' has no class", element, key));
                else
                    checkClass(element, "memtable configuration '" + key + "' of", className, MEMTABLE_CLASSES, incompatibilities);
            }
        }

        Set<Pair<ColumnMetadata, IndexTarget.Type>> storageAttachedTargets = new HashSet<>();
        for (IndexMetadata index : table.indexes)
        {
            if (before == null || !index.equals(before.indexes.get(index.name).orElse(null)))
                checkIndex(element, table, index, incompatibilities);

            // cassandra-5.0.9 StorageAttachedIndex#validateOptions allows one storage-attached index per target
            Pair<ColumnMetadata, IndexTarget.Type> target = target(table, index);
            if (target != null && StorageAttachedIndex.class.getName().equals(index.getIndexClassName()) && !storageAttachedTargets.add(target))
                incompatibilities.add(String.format("%s: more than one storage-attached index on column %s", element, target.left.name));
        }
    }

    private void checkCompaction(String element, CompactionParams compaction, List<String> incompatibilities)
    {
        Map<String, String> options = compaction.asMap();
        String strategy = compaction.klass().getName();
        if (!checkClass(element, "compaction strategy", strategy, strategies.keySet(), incompatibilities)
            || !strategy.startsWith(APACHE_PACKAGE))
            return;

        Set<String> strategyOptions = strategies.get(strategy);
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
    private void validateUnifiedCompactionOptions(Map<String, String> options)
    {
        String flush = options.get("flush_size_override");
        if (flush != null && FBUtilities.parseHumanReadableBytes(flush) < UNIFIED_MIN_FLUSH_SIZE)
            throw new ConfigurationException("flush_size_override " + flush + " is below 1MiB");

        String target = options.get("target_sstable_size");
        if (!checkLocalSettings && target == null)
            return;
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

    private void checkCompression(String element, CompressionParams compression, List<String> incompatibilities)
    {
        if (!compression.isEnabled())
            return;

        String compressor = compression.klass().getName();
        if (!checkClass(element, "compressor", compressor, compressors.keySet(), incompatibilities)
            || !compressor.startsWith(APACHE_PACKAGE))
            return;

        Set<String> compressorOptions = compressors.get(compressor);
        for (String option : compression.asMap().keySet())
        {
            if (!COMPRESSION_OPTIONS.contains(option) && !compressorOptions.contains(option))
                incompatibilities.add(String.format("%s: compression option '%s' of %s", element, option, compression.klass().getSimpleName()));
        }
    }

    private void checkIndex(String tableElement, TableMetadata table, IndexMetadata index, List<String> incompatibilities)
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
            if (!(apache6 ? SAI_OPTIONS_60 : SAI_OPTIONS).contains(option))
                incompatibilities.add(String.format("%s: option '%s'", element, option));
        }

        if (checkLocalSettings && !CassandraRelevantProperties.SAI_VECTOR_ALLOW_CUSTOM_PARAMETERS.getBoolean())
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

        if (!apache6 && StorageAttachedIndex.indexesBlobTerms(indexedType))
            incompatibilities.add(String.format("%s: index on blob values of column %s", element, target.left.name));

        if (indexedType instanceof VectorType)
        {
            if (!(((VectorType<?>) indexedType).elementType instanceof FloatType))
                incompatibilities.add(String.format("%s: vector index on non-float vector column %s", element, target.left.name));
            // Apache accepts this index but can't build it
            if (target.left.type.isReversed())
                incompatibilities.add(String.format("%s: vector index on descending clustering column %s", element, target.left.name));
            if (checkLocalSettings && DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations().length > 1)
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

    private void checkFunction(UDFunction function, List<String> incompatibilities)
    {
        String element = "function " + function.name();
        if (function.isDeterministic() || function.isMonotonic() || !function.monotonicOn().isEmpty())
            incompatibilities.add(String.format("%s: DETERMINISTIC or MONOTONIC", element));
        function.argTypes().forEach(type -> checkDataType(element, type, incompatibilities));
        checkDataType(element, function.returnType(), incompatibilities);
    }

    private void checkAggregate(UDAggregate aggregate, List<String> incompatibilities)
    {
        String element = "aggregate " + aggregate.name();
        if (aggregate.isDeterministic())
            incompatibilities.add(String.format("%s: DETERMINISTIC", element));
        aggregate.argTypes().forEach(type -> checkDataType(element, type, incompatibilities));
        checkDataType(element, aggregate.stateType(), incompatibilities);
        checkDataType(element, aggregate.returnType(), incompatibilities);
    }

    private void checkDataType(String element, AbstractType<?> type, List<String> incompatibilities)
    {
        checkDataType(element, type, true, incompatibilities);
    }

    /**
     * @param parsedAlone whether Apache parses {@code type} as a whole type stored in its schema tables, rather than
     *                    inside a collection, tuple or vector, where it doesn't take counters as collection values
     */
    private void checkDataType(String element, AbstractType<?> type, boolean parsedAlone, List<String> incompatibilities)
    {
        AbstractType<?> unwrapped = type.unwrap();
        if (unwrapped instanceof AbstractGeometricType || unwrapped instanceof DateRangeType ||
            (apache6 && unwrapped.isTuple() && unwrapped.isMultiCell()))
        {
            incompatibilities.add(String.format("%s: type %s", element, unwrapped.asCQL3Type()));
            return;
        }
        // CQL3Type.Raw.RawCollection#prepare and RawTuple#prepare, which also parse the types stored in the schema
        // tables, even the fields of a user type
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
            AbstractType<?> keys = unwrapped instanceof MapType ? ((MapType<?, ?>) unwrapped).getKeysType().unwrap() : null;
            AbstractType<?> values = unwrapped instanceof MapType ? ((MapType<?, ?>) unwrapped).getValuesType().unwrap()
                                   : unwrapped instanceof SetType ? ((SetType<?>) unwrapped).getElementsType().unwrap()
                                   : ((ListType<?>) unwrapped).getElementsType().unwrap();
            if (unwrapped instanceof SetType && values instanceof DurationType)
                incompatibilities.add(element + ": duration as a set element");
            if (keys instanceof DurationType)
                incompatibilities.add(element + ": duration as a map key");
            if (keys != null && keys.isCounter())
                incompatibilities.add(element + ": counter as a map key");
            if (!parsedAlone && values.isCounter())
                incompatibilities.add(element + ": counter inside a nested collection");
        }
        else if (unwrapped.isTuple())
        {
            for (AbstractType<?> subType : unwrapped.subTypes())
            {
                if (subType.unwrap().isCounter())
                {
                    incompatibilities.add(element + ": counter inside a tuple");
                    break;
                }
            }
        }

        // Apache parses the fields of a user type alone; a vector stores its element type as it is, not frozen as in subTypes()
        List<AbstractType<?>> subTypes = unwrapped instanceof VectorType ? Collections.singletonList(((VectorType<?>) unwrapped).elementType)
                                                                         : unwrapped.subTypes();
        for (AbstractType<?> subType : subTypes)
            checkDataType(element, subType, unwrapped.isUDT(), incompatibilities);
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
