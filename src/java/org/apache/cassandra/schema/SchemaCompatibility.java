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

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.cql3.GeoDistanceRelation;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.functions.FunctionName;
import org.apache.cassandra.cql3.functions.UDAggregate;
import org.apache.cassandra.cql3.functions.UDFunction;
import org.apache.cassandra.cql3.functions.masking.ColumnMask;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.marshal.AbstractGeometricType;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.DateRangeType;
import org.apache.cassandra.db.marshal.DurationType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.NoopIndex;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.KeyspaceMetadata.KeyspaceDiff;
import org.apache.cassandra.schema.Keyspaces.KeyspacesDiff;
import org.apache.cassandra.service.reads.PercentileSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.SpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.repair.ReadRepairStrategy;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * Checks that schema changes are ones the nodes of an Apache Cassandra release read and accept, so that those nodes
 * can share the cluster and every node can go back to that release. Apache validates schema only when a statement
 * changes it, apart from the parsing of stored types and view WHERE clauses when it loads it, and re-validates a table
 * as a whole on every change, so every new or changed element is checked whole.
 * <p>
 * Classes under {@code org.apache.cassandra.} must be ones the release has; other classes pass, since they load here
 * and come from the schema being upgraded. The checks read this node's settings where Apache reads its own: memtable
 * configurations, auto-repair, custom vector index options, the UCS target SSTable size and data directories.
 * <p>
 * DSE writes a pushed schema change to its schema tables before it loads it, so a change it can't load stops its next
 * start. The checks of DSE 6.8 and 6.9 take the columns of DSE's schema tables, legacy secondary and storage-attached
 * indexes and the DSE indexes this release loads as {@link NoopIndex}, as DSE 6.8.66 and 6.9.26 load them with their
 * default settings. Those of DSE 5.1 take what DSE 5.1.51 loads and, on its own next change of the element, accepts:
 * Apache Cassandra 3.11's schema columns, options and names of at most 48 characters, and no storage-attached index.
 */
public final class SchemaCompatibility
{
    private static final Logger logger = LoggerFactory.getLogger(SchemaCompatibility.class);

    public enum Target
    {
        APACHE_5_0("Apache Cassandra 5.0"),
        DSE_6_8("DSE 6.8"),
        DSE_6_9("DSE 6.9"),
        DSE_5_1("DSE 5.1");

        private final String description;

        Target(String description)
        {
            this.description = description;
        }

        /**
         * The DSE release of {@code mode}, a DSE mode.
         */
        public static Target dse(StorageCompatibilityMode mode)
        {
            Preconditions.checkArgument(mode.isAnyDse(), "Not a DSE storage_compatibility_mode: %s", mode);
            return valueOf(mode.name());
        }

        private boolean isDse()
        {
            return this != APACHE_5_0;
        }

        @Override
        public String toString()
        {
            return description;
        }
    }

    private static final String APACHE_PACKAGE = "org.apache.cassandra.";
    // DSE's CFSCompactionStrategy, which this release has, checked as the strategies of its own package are
    private static final String DSE_CFS_COMPACTION_STRATEGY = "com.datastax.bdp.hadoop.cfs.compaction.CFSCompactionStrategy";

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
    private static final String TIME_WINDOW_COMPACTION_STRATEGY = "org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy";

    // unified/Controller and utils/Overlaps (cassandra-5.0.9)
    private static final long UNIFIED_MIN_TARGET_SSTABLE_SIZE = 1L << 20;
    private static final Set<String> OVERLAP_INCLUSION_METHODS = ImmutableSet.of("NONE", "SINGLE", "TRANSITIVE");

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

    // IndexMetadata#indexNameAliases (cassandra-5.0.9)
    private static final Set<String> INDEX_ALIASES = ImmutableSet.of(StorageAttachedIndex.NAME, "storageattachedindex");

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

    // Relation#toRestriction (cassandra-5.0.9)
    private static final Set<Operator> VIEW_OPERATORS = ImmutableSet.of(Operator.EQ, Operator.LT, Operator.LTE, Operator.GTE, Operator.GT,
                                                                        Operator.IN, Operator.CONTAINS, Operator.CONTAINS_KEY, Operator.IS_NOT,
                                                                        Operator.LIKE_PREFIX, Operator.LIKE_SUFFIX, Operator.LIKE_CONTAINS,
                                                                        Operator.LIKE_MATCHES, Operator.LIKE);

    private static final Set<String> NATIVE_FUNCTIONS_NOT_IN_APACHE = ImmutableSet.of("sai_analyze", "normalize_l2", "random_float_vector");

    // locator (DSE 6.8.66 and 6.9.26)
    private static final Set<String> DSE_REPLICATION_CLASSES = ImmutableSet.<String>builder().addAll(REPLICATION_CLASSES)
                                                                                         .add("org.apache.cassandra.locator.EverywhereStrategy")
                                                                                         .build();

    // cassandra-3.11 DateTieredCompactionStrategyOptions, which DSE 6.8.66 and 6.9.26 have
    private static final Set<String> DATE_TIERED_OPTIONS = ImmutableSet.of("timestamp_resolution",
                                                                           "base_time_seconds",
                                                                           "max_sstable_age_days",
                                                                           "max_window_size_seconds",
                                                                           "expired_sstable_check_frequency_seconds");

    // DSE 6.8.66 and 6.9.26 TieredCompactionStrategy takes only the options of its tiering strategy:
    // TimeWindowStorageStrategy those of TimeWindowCompactionStrategyOptions and SizeTieredCompactionStrategyOptions,
    // DateTieredStorageStrategy those of DateTieredCompactionStrategyOptions
    private static final String DSE_TIERED_COMPACTION_STRATEGY = "org.apache.cassandra.db.compaction.TieredCompactionStrategy";
    private static final Set<String> DSE_TIERED_OPTIONS = ImmutableSet.of("class", "config", "tiering_strategy", "max_tier_ages");
    private static final Set<String> DSE_TIME_WINDOW_STORAGE_OPTIONS = ImmutableSet.<String>builder().addAll(DSE_TIERED_OPTIONS)
                                                                                                    .add("timestamp_resolution",
                                                                                                         "compaction_window_unit",
                                                                                                         "compaction_window_size",
                                                                                                         "expired_sstable_check_frequency_seconds",
                                                                                                         "unsafe_aggressive_sstable_expiration",
                                                                                                         "split_during_flush")
                                                                                                    .addAll(SIZE_TIERED_OPTIONS)
                                                                                                    .build();
    private static final Set<String> DSE_DATE_TIERED_STORAGE_OPTIONS = Sets.union(DSE_TIERED_OPTIONS, DATE_TIERED_OPTIONS);

    // the options of DSE's strategies are Apache's, with split_during_flush of TimeWindowCompactionStrategy, and those
    // of DSE's DateTieredCompactionStrategy, MemoryOnlyStrategy, TieredCompactionStrategy and CFSCompactionStrategy; DSE loads
    // UnifiedCompactionStrategy only with -Ddse.ucs.enabled=true (DSE 6.8.66 and 6.9.26 CompactionParams#classFromName
    // and the strategies' validateOptions)
    private static final Map<String, Set<String>> DSE_COMPACTION_STRATEGY_OPTIONS =
        ImmutableMap.<String, Set<String>>builder()
                    .putAll(Maps.transformEntries(Maps.filterKeys(COMPACTION_STRATEGY_OPTIONS, strategy -> !strategy.equals(UNIFIED_COMPACTION_STRATEGY)),
                                                  (strategy, options) -> strategy.equals(TIME_WINDOW_COMPACTION_STRATEGY)
                                                                         ? Sets.union(options, ImmutableSet.of("split_during_flush"))
                                                                         : options))
                    .put("org.apache.cassandra.db.compaction.DateTieredCompactionStrategy",
                         ImmutableSet.<String>builder().addAll(DATE_TIERED_OPTIONS)
                                                       .addAll(THRESHOLD_OPTIONS)
                                                       .addAll(SIZE_TIERED_OPTIONS)
                                                       .build())
                    .put("org.apache.cassandra.db.compaction.MemoryOnlyStrategy",
                         ImmutableSet.of("mos_min_threshold", "mos_max_threshold", "mos_max_active_compactions"))
                    .put(DSE_TIERED_COMPACTION_STRATEGY, DSE_TIME_WINDOW_STORAGE_OPTIONS)
                    .put(DSE_CFS_COMPACTION_STRATEGY,
                         ImmutableSet.<String>builder().addAll(THRESHOLD_OPTIONS)
                                                       .addAll(SIZE_TIERED_OPTIONS)
                                                       .add("max_sstable_fragmentation", "max_multirow_sstable_count")
                                                       .build())
                    .build();

    // io/compress (DSE 6.8.66 and 6.9.26), apart from DSE's encrypting compressors
    private static final Map<String, Set<String>> DSE_COMPRESSOR_OPTIONS =
        ImmutableMap.copyOf(Maps.filterKeys(COMPRESSOR_OPTIONS, compressor -> !compressor.endsWith(".ZstdCompressor") && !compressor.endsWith(".NoopCompressor")));

    // the class names DSE takes for SAI as they are stored; 'sai' isn't one
    private static final Set<String> DSE_STORAGE_ATTACHED_INDEX_CLASSES = ImmutableSet.of("StorageAttachedIndex", StorageAttachedIndex.class.getName());

    // StorageAttachedIndex#validateOptions (DSE 6.8.66)
    private static final Set<String> DSE_6_8_SAI_OPTIONS = ImmutableSet.<String>builder().add(IndexTarget.TARGET_OPTION_NAME,
                                                                                              IndexTarget.CUSTOM_INDEX_OPTION_NAME,
                                                                                              "bkd_postings_min_leaves",
                                                                                              "bkd_postings_skip")
                                                                                         .addAll(ANALYSIS_OPTIONS)
                                                                                         .build();

    // StorageAttachedIndex#validateOptions (DSE 6.9.26), without maximum_node_connections and construction_beam_width,
    // which DSE takes only with its own system property
    private static final Set<String> DSE_6_9_SAI_OPTIONS = ImmutableSet.<String>builder().addAll(DSE_6_8_SAI_OPTIONS)
                                                                                         .add("enable_segment_compaction",
                                                                                              "similarity_function",
                                                                                              "source_model",
                                                                                              OPTIMIZE_FOR,
                                                                                              "index_analyzer",
                                                                                              "query_analyzer")
                                                                                         .build();

    // cassandra-3.11 (DSE 5.1.51) LeveledCompactionStrategy#validateOptions, which refuses the thresholds this release
    // gives every LCS table: they are taken at their defaults only, which the schema tables leave out for DSE 5.1
    private static final String LEVELED_COMPACTION_STRATEGY = "org.apache.cassandra.db.compaction.LeveledCompactionStrategy";

    // the strategies and options of DSE 5.1.51: DSE 6's without UnifiedCompactionStrategy, LCS's single_sstable_uplevel
    // and the split_during_flush of TWCS and of the tiered time-window storage
    private static final Map<String, Set<String>> DSE_51_COMPACTION_STRATEGY_OPTIONS =
        ImmutableMap.copyOf(Maps.transformEntries(DSE_COMPACTION_STRATEGY_OPTIONS,
                                                  (strategy, options) -> Sets.difference(options, ImmutableSet.of("single_sstable_uplevel", "split_during_flush"))));

    // cassandra-3.11 CompressionParams (DSE 5.1.51)
    private static final Set<String> DSE_51_COMPRESSION_OPTIONS = Sets.difference(COMPRESSION_OPTIONS, ImmutableSet.of("min_compress_ratio"));

    private SchemaCompatibility()
    {
    }

    /**
     * The elements created or changed from {@code before} to {@code after} that {@code target} doesn't read or accept,
     * each described with the reason; empty if there are none.
     */
    public static List<String> incompatibilities(Target target, Keyspaces before, Keyspaces after)
    {
        List<String> incompatibilities = new ArrayList<>();
        KeyspacesDiff diff = Keyspaces.diff(before, after);

        for (KeyspaceMetadata keyspace : diff.created)
        {
            checkKeyspace(target, keyspace, incompatibilities);
            keyspace.types.forEach(type -> checkType(target, type, incompatibilities));
            keyspace.tables.forEach(table -> checkCreatedTable(target, table, incompatibilities));
            keyspace.views.forEach(view -> checkView(target, view, incompatibilities));
            keyspace.userFunctions.udfs().forEach(function -> checkFunction(target, function, incompatibilities));
            keyspace.userFunctions.udas().forEach(aggregate -> checkAggregate(target, aggregate, incompatibilities));
        }

        for (KeyspaceDiff keyspaceDiff : diff.altered)
        {
            if (!keyspaceDiff.before.params.equals(keyspaceDiff.after.params))
                checkKeyspace(target, keyspaceDiff.after, incompatibilities);
            keyspaceDiff.types.created.forEach(type -> checkType(target, type, incompatibilities));
            keyspaceDiff.types.altered.forEach(altered -> checkType(target, altered.after, incompatibilities));
            keyspaceDiff.tables.created.forEach(table -> checkCreatedTable(target, table, incompatibilities));
            keyspaceDiff.tables.altered.forEach(altered -> checkTable(target, altered.after, incompatibilities));
            keyspaceDiff.views.created.forEach(view -> checkView(target, view, incompatibilities));
            keyspaceDiff.views.altered.forEach(altered -> checkView(target, altered.after, incompatibilities));
            keyspaceDiff.udfs.created.udfs().forEach(function -> checkFunction(target, function, incompatibilities));
            keyspaceDiff.udfs.altered.forEach(altered -> checkFunction(target, altered.after, incompatibilities));
            keyspaceDiff.udas.created.udas().forEach(aggregate -> checkAggregate(target, aggregate, incompatibilities));
            keyspaceDiff.udas.altered.forEach(altered -> checkAggregate(target, altered.after, incompatibilities));
        }

        return incompatibilities;
    }

    /**
     * The reasons {@code target} doesn't accept {@code compaction} as the compaction of {@code element}; empty if none.
     */
    public static List<String> compactionIncompatibilities(Target target, String element, CompactionParams compaction)
    {
        List<String> incompatibilities = new ArrayList<>();
        checkCompaction(target, element, compaction, incompatibilities);
        return incompatibilities;
    }

    /**
     * The reasons {@code target} doesn't accept {@code compression} as the compression of {@code element}; empty if none.
     */
    public static List<String> compressionIncompatibilities(Target target, String element, CompressionParams compression)
    {
        List<String> incompatibilities = new ArrayList<>();
        checkCompression(target, element, compression, incompatibilities);
        return incompatibilities;
    }

    /**
     * The reasons {@code target} doesn't accept {@code compressor}, a compressor class and its options, as the
     * compressor of {@code element}, a commit log or hints setting, whose files name their compressor: only its own
     * compressors; empty if none, or if the class is empty, which disables compression.
     */
    public static List<String> compressorIncompatibilities(Target target, String element, ParameterizedClass compressor)
    {
        List<String> incompatibilities = new ArrayList<>();
        if (compressor.class_name == null || compressor.class_name.isEmpty())
            return incompatibilities;

        String className = compressor.class_name.contains(".") ? compressor.class_name : "org.apache.cassandra.io.compress." + compressor.class_name;
        Map<String, Set<String>> compressorOptions = compressorOptions(target);
        if (!compressorOptions.containsKey(className))
        {
            incompatibilities.add(String.format("%s: compressor %s", element, className));
            return incompatibilities;
        }

        if (compressor.parameters != null)
        {
            for (String option : compressor.parameters.keySet())
            {
                if (!compressorOptions.get(className).contains(option))
                    incompatibilities.add(String.format("%s: compressor option '%s'", element, option));
            }
        }
        return incompatibilities;
    }

    /**
     * In storage_compatibility_mode CASSANDRA_5, logs an error for each element of the schema stored in the schema
     * tables, including what the commit log replayed into them, that Apache Cassandra 5.0 doesn't read or accept, and
     * returns them.
     */
    public static List<String> reportStoredSchemaInCassandra5Mode()
    {
        if (DatabaseDescriptor.getStorageCompatibilityMode() != StorageCompatibilityMode.CASSANDRA_5)
            return Collections.emptyList();
        return reportInCassandra5Mode(Keyspaces.none(), SchemaKeyspace.fetchNonSystemKeyspaces());
    }

    /**
     * In storage_compatibility_mode CASSANDRA_5, logs an error for each element created or changed from {@code before}
     * to {@code after} that Apache Cassandra 5.0 doesn't read or accept, and returns them.
     */
    public static List<String> reportInCassandra5Mode(Keyspaces before, Keyspaces after)
    {
        if (DatabaseDescriptor.getStorageCompatibilityMode() != StorageCompatibilityMode.CASSANDRA_5)
            return Collections.emptyList();

        List<String> incompatibilities = incompatibilities(Target.APACHE_5_0, before, after);
        for (String incompatibility : incompatibilities)
            logger.error("Schema not supported by {}: {}. Alter or drop the element with a statement {} accepts.",
                         Target.APACHE_5_0, incompatibility, Target.APACHE_5_0);
        return incompatibilities;
    }

    private static void checkKeyspace(Target target, KeyspaceMetadata keyspace, List<String> incompatibilities)
    {
        String element = "keyspace " + keyspace.name;
        if (keyspace.name.length() > NAME_LENGTH && (!target.isDse() || target == Target.DSE_5_1))
            incompatibilities.add(String.format("%s: name longer than %d characters", element, NAME_LENGTH));
        checkClass(element, "replication strategy", keyspace.params.replication.klass.getName(),
                   target.isDse() ? DSE_REPLICATION_CLASSES : REPLICATION_CLASSES, incompatibilities);
        // DSE reads each replication factor as an integer
        if (target.isDse())
        {
            for (String value : keyspace.params.replication.options.values())
            {
                if (value.contains("/"))
                {
                    incompatibilities.add(element + ": transient replication");
                    break;
                }
            }
        }
    }

    private static void checkType(Target target, UserType type, List<String> incompatibilities)
    {
        String element = "type " + type.keyspace + '.' + type.getNameAsString();
        type.fieldTypes().forEach(fieldType -> checkDataType(target, element, fieldType, incompatibilities));
    }

    private static void checkView(Target target, ViewMetadata view, List<String> incompatibilities)
    {
        checkTable(target, view.metadata, incompatibilities);
        // Apache parses the stored WHERE clause when it loads the schema, and prepares it as a SELECT when it uses the view
        if (!target.isDse())
            checkViewWhereClause("view " + view.metadata.keyspace + '.' + view.name(), view.whereClause.root(), true, incompatibilities);
    }

    private static void checkViewWhereClause(String element, WhereClause.ExpressionElement expression, boolean root, List<String> incompatibilities)
    {
        if (expression.isDisjunction())
            incompatibilities.add(element + ": OR in WHERE clause");
        else if (!root && expression.relations().size() + expression.operations().size() > 1)
            incompatibilities.add(element + ": parenthesized conditions in WHERE clause");

        for (Relation relation : expression.relations())
        {
            if (relation instanceof GeoDistanceRelation)
                incompatibilities.add(element + ": GEO_DISTANCE in WHERE clause");
            else if (!VIEW_OPERATORS.contains(relation.operator()))
                incompatibilities.add(element + ": " + relation.operator() + " in WHERE clause");
        }

        for (WhereClause.ExpressionElement child : expression.operations())
            checkViewWhereClause(element, child, false, incompatibilities);
    }

    private static void checkCreatedTable(Target target, TableMetadata table, List<String> incompatibilities)
    {
        checkTable(target, table, incompatibilities);
        // DSE 5.1 has compact tables, whose options can be altered, but not this release's new ones
        if (table.isCompactTable() && target == Target.DSE_5_1)
            incompatibilities.add("table " + table.keyspace + '.' + table.name + ": COMPACT STORAGE");
    }

    private static void checkTable(Target target, TableMetadata table, List<String> incompatibilities)
    {
        String element = (table.isView() ? "view " : "table ") + table.keyspace + '.' + table.name;
        // DSE 6 doesn't start with a compact table
        if (table.isCompactTable() && target.isDse() && target != Target.DSE_5_1)
            incompatibilities.add(element + ": COMPACT STORAGE");
        if (table.name.length() > NAME_LENGTH && target == Target.DSE_5_1)
            incompatibilities.add(String.format("%s: name longer than %d characters", element, NAME_LENGTH));

        for (ColumnMetadata column : table.columns())
        {
            checkDataType(target, element, column.type, incompatibilities);
            ColumnMask mask = column.getMask();
            if (mask != null && target.isDse())
                incompatibilities.add(String.format("%s: mask of column %s", element, column.name));
            else if (mask != null)
                checkNativeFunction(element, mask.function, incompatibilities);
        }

        // a dropped non-frozen user type column is recorded with a non-frozen tuple type, which Apache doesn't have
        for (DroppedColumn dropped : table.droppedColumns.values())
        {
            checkDataType(target, element, dropped.column.type, incompatibilities);
            if (dropped.column.type instanceof TupleType && dropped.column.type.isMultiCell() && !target.isDse())
                incompatibilities.add(String.format("%s: dropped non-frozen column %s of a user type", element, dropped.column.name));
        }

        checkCompaction(target, element, table.params.compaction, incompatibilities);
        checkCompression(target, element, table.params.compression, incompatibilities);

        if (target.isDse())
            checkDseTableParams(target, element, table.params, incompatibilities);
        // Apache maps the key to a memtable through its own memtable configurations
        else if (table.params.memtable != MemtableParams.DEFAULT && !MemtableParams.knownDefinitions().contains(table.params.memtable.configurationKey()))
            incompatibilities.add(String.format("%s: memtable configuration '%s' isn't defined in this node's memtable configurations",
                                                element, table.params.memtable.configurationKey()));

        if (!target.isDse() && !table.params.autoRepair.equals(AutoRepairParams.DEFAULT) && !CassandraRelevantProperties.AUTOREPAIR_ENABLE.getBoolean())
            incompatibilities.add(String.format("%s: auto_repair needs %s", element, CassandraRelevantProperties.AUTOREPAIR_ENABLE.getKey()));

        Set<Pair<ColumnMetadata, IndexTarget.Type>> storageAttachedTargets = new HashSet<>();
        for (IndexMetadata index : table.indexes)
        {
            checkIndex(target, element, table, index, incompatibilities);

            // cassandra-5.0.9 StorageAttachedIndex#validateOptions allows one storage-attached index per target
            Pair<ColumnMetadata, IndexTarget.Type> indexTarget = target(table, index);
            if (indexTarget != null && StorageAttachedIndex.class.getName().equals(index.getIndexClassName()) && !storageAttachedTargets.add(indexTarget))
                incompatibilities.add(String.format("%s: more than one storage-attached index on column %s", element, indexTarget.left.name));
        }
    }

    /**
     * The table options DSE doesn't have, as its tables schema table has no column for them, and the speculative retry
     * policies it doesn't parse.
     */
    private static void checkDseTableParams(Target target, String element, TableParams params, List<String> incompatibilities)
    {
        if (target == Target.DSE_5_1)
        {
            if (params.readRepair != ReadRepairStrategy.BLOCKING)
                incompatibilities.add(element + ": read_repair");
            if (!params.additionalWritePolicy.equals(PercentileSpeculativeRetryPolicy.NINETY_NINE_P))
                incompatibilities.add(element + ": additional_write_policy");
            if (!params.autoRepair.equals(AutoRepairParams.DEFAULT))
                incompatibilities.add(element + ": auto_repair");
        }
        if (params.memtable != MemtableParams.DEFAULT)
            incompatibilities.add(element + ": memtable");
        if (!params.allowAutoSnapshot)
            incompatibilities.add(element + ": allow_auto_snapshot");
        if (!params.incrementalBackups)
            incompatibilities.add(element + ": incremental_backups");
        checkDseSpeculativeRetry(element, "speculative_retry", params.speculativeRetry, incompatibilities);
        // DSE 5.1 has no additional_write_policy, refused above
        if (target != Target.DSE_5_1)
            checkDseSpeculativeRetry(element, "additional_write_policy", params.additionalWritePolicy, incompatibilities);
    }

    // DSE 6.8.66, 6.9.26 and 5.1.51 SpeculativeRetryParam has no MIN and MAX
    private static void checkDseSpeculativeRetry(String element, String option, SpeculativeRetryPolicy policy, List<String> incompatibilities)
    {
        if (policy.kind() == SpeculativeRetryPolicy.Kind.HYBRID)
            incompatibilities.add(String.format("%s: %s '%s'", element, option, policy));
    }

    private static void checkCompaction(Target target, String element, CompactionParams compaction, List<String> incompatibilities)
    {
        Map<String, String> options = compaction.asMap();
        String strategy = compaction.klass().getName();
        Map<String, Set<String>> strategies = target == Target.DSE_5_1 ? DSE_51_COMPACTION_STRATEGY_OPTIONS
                                              : target.isDse() ? DSE_COMPACTION_STRATEGY_OPTIONS : COMPACTION_STRATEGY_OPTIONS;
        boolean checked = strategy.startsWith(APACHE_PACKAGE) || strategy.equals(DSE_CFS_COMPACTION_STRATEGY);
        if (!checked)
            return;
        if (!strategies.containsKey(strategy))
        {
            incompatibilities.add(String.format("%s: compaction strategy %s", element, strategy));
            return;
        }

        Set<String> strategyOptions = strategies.get(strategy);
        Set<String> commonOptions = COMPACTION_OPTIONS;
        if (target.isDse() && strategy.equals(DSE_TIERED_COMPACTION_STRATEGY))
        {
            commonOptions = ImmutableSet.of();
            if (options.getOrDefault("tiering_strategy", "").endsWith("DateTieredStorageStrategy"))
                strategyOptions = DSE_DATE_TIERED_STORAGE_OPTIONS;
        }
        if (target == Target.DSE_5_1 && strategy.equals(LEVELED_COMPACTION_STRATEGY)
            && !CompactionParams.DEFAULT_THRESHOLDS.equals(Maps.filterKeys(options, THRESHOLD_OPTIONS::contains)))
            incompatibilities.add(String.format("%s: compaction options min_threshold and max_threshold of LeveledCompactionStrategy", element));
        for (String option : options.keySet())
        {
            if (!commonOptions.contains(option) && !strategyOptions.contains(option))
                incompatibilities.add(String.format("%s: compaction option '%s' of %s", element, option, compaction.klass().getSimpleName()));
        }

        // cassandra-5.0.9 CompactionParams#validate
        try
        {
            int minThreshold = compaction.minCompactionThreshold();
            int maxThreshold = compaction.maxCompactionThreshold();
            if (minThreshold < 2 || minThreshold > maxThreshold)
                incompatibilities.add(String.format("%s: expected 2 <= min_threshold (%d) <= max_threshold (%d)", element, minThreshold, maxThreshold));
        }
        catch (NumberFormatException e)
        {
            incompatibilities.add(String.format("%s: compaction thresholds: %s", element, e.getMessage()));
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

    /**
     * Throws for the UnifiedCompactionStrategy option values Apache rejects, as cassandra-5.0.9
     * unified/Controller#validateOptions does; the scaling parameters are checked separately.
     */
    private static void validateUnifiedCompactionOptions(Map<String, String> options)
    {
        String s = options.get("base_shard_count");
        if (s != null && Integer.parseInt(s) <= 0)
            throw new ConfigurationException("base_shard_count should be positive: " + s);

        // read as Apache reads it, which takes it to have the same value on the Apache nodes
        long targetSSTableSize = CassandraRelevantProperties.UCS_TARGET_SSTABLE_SIZE.getSizeInBytes();
        s = options.get("target_sstable_size");
        if (s != null)
        {
            double targetSize = FBUtilities.parseHumanReadable(s, null, "B");
            if (targetSize >= Long.MAX_VALUE || targetSize < UNIFIED_MIN_TARGET_SSTABLE_SIZE)
                throw new ConfigurationException("target_sstable_size " + s + " is out of range");
            targetSSTableSize = (long) Math.ceil(targetSize);
        }

        s = options.get("flush_size_override");
        if (s != null && FBUtilities.parseHumanReadableBytes(s) < UNIFIED_MIN_TARGET_SSTABLE_SIZE)
            throw new ConfigurationException("flush_size_override " + s + " is below 1MiB");

        s = options.get("max_sstables_to_compact");
        if (s != null)
            Integer.parseInt(s);

        s = options.get("expired_sstable_check_frequency_seconds");
        if (s != null && Long.parseLong(s) <= 0)
            throw new ConfigurationException("expired_sstable_check_frequency_seconds should be positive: " + s);

        s = options.get("unsafe_aggressive_sstable_expiration");
        if (s != null && !s.equalsIgnoreCase("true") && !s.equalsIgnoreCase("false"))
            throw new ConfigurationException("unsafe_aggressive_sstable_expiration should be true or false: " + s);

        s = options.get("overlap_inclusion_method");
        if (s != null && !OVERLAP_INCLUSION_METHODS.contains(s.toUpperCase()))
            throw new ConfigurationException("overlap_inclusion_method " + s);

        s = options.get("min_sstable_size");
        if (s != null)
        {
            long minSSTableSize = FBUtilities.parseHumanReadableBytes(s);
            if (minSSTableSize < 0 || minSSTableSize >= (long) Math.ceil(targetSSTableSize * Math.sqrt(0.5)))
                throw new ConfigurationException("min_sstable_size " + s + " should be at least 0 and less than 70% of the target SSTable size");
        }

        s = options.get("sstable_growth");
        if (s != null)
        {
            double growth = FBUtilities.parsePercent(s);
            if (growth < 0 || growth > 1)
                throw new ConfigurationException("sstable_growth " + s + " should be between 0 and 1");
        }
    }

    private static Map<String, Set<String>> compressorOptions(Target target)
    {
        return target.isDse() ? DSE_COMPRESSOR_OPTIONS : COMPRESSOR_OPTIONS;
    }

    private static void checkCompression(Target target, String element, CompressionParams compression, List<String> incompatibilities)
    {
        if (!compression.isEnabled())
            return;

        String compressor = compression.klass().getName();
        if (!checkClass(element, "compressor", compressor, compressorOptions(target).keySet(), incompatibilities)
            || !compressor.startsWith(APACHE_PACKAGE))
            return;

        Set<String> compressorOptions = compressorOptions(target).get(compressor);
        Set<String> compressionOptions = target == Target.DSE_5_1 ? DSE_51_COMPRESSION_OPTIONS : COMPRESSION_OPTIONS;
        for (String option : compression.asMap().keySet())
        {
            if (!compressionOptions.contains(option) && !compressorOptions.contains(option))
                incompatibilities.add(String.format("%s: compression option '%s' of %s", element, option, compression.klass().getSimpleName()));
        }
    }

    private static void checkIndex(Target target, String tableElement, TableMetadata table, IndexMetadata index, List<String> incompatibilities)
    {
        String element = tableElement + " index " + index.name;
        if (!index.isCustom())
            return;

        if (target.isDse())
        {
            checkDseIndex(target, element, table, index, incompatibilities);
            return;
        }

        // the schema keeps the class as written, and Apache expands only its own aliases
        String storedClass = index.options.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME);
        if (!storedClass.contains(".") && !INDEX_ALIASES.contains(storedClass.toLowerCase()))
            incompatibilities.add(String.format("%s: index alias '%s'", element, storedClass));

        String indexClass = index.getIndexClassName();
        checkClass(element, "index", indexClass, INDEX_CLASSES, incompatibilities);

        Pair<ColumnMetadata, IndexTarget.Type> indexTarget = target(table, index);
        if (indexTarget == null)
            return;

        // cassandra-5.0.9 CreateIndexStatement#validateCustomIndexColumnName
        String targetName = indexTarget.left.name.toString();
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
        if (optimizeFor != null && !OPTIMIZE_FOR_VALUES.contains(optimizeFor.toUpperCase()))
            incompatibilities.add(String.format("%s: %s '%s'", element, OPTIMIZE_FOR, optimizeFor));

        AbstractType<?> indexedType = TypeUtil.cellValueType(indexTarget.left, indexTarget.right).unwrap();
        boolean analyzed = !Collections.disjoint(index.options.keySet(), ANALYSIS_OPTIONS);
        if (analyzed && (indexTarget.left.isPrimaryKeyColumn() || !(indexedType instanceof UTF8Type || indexedType instanceof AsciiType)))
            incompatibilities.add(String.format("%s: analysis options on column %s", element, indexTarget.left.name));

        if (indexedType instanceof VectorType)
        {
            if (!(((VectorType<?>) indexedType).elementType instanceof FloatType))
                incompatibilities.add(String.format("%s: vector index on non-float vector column %s", element, indexTarget.left.name));
            if (DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations().length > 1)
                incompatibilities.add(String.format("%s: vector index with more than one data directory", element));
        }
    }

    /**
     * Takes the indexes DSE created that this release loads as {@link NoopIndex}, and storage-attached indexes stored
     * under a class name DSE reads, with the options and on the types of the DSE release; DSE 6.8 doesn't index booleans,
     * tuples and user types, nor analyze other types than text.
     */
    private static void checkDseIndex(Target target, String element, TableMetadata table, IndexMetadata index, List<String> incompatibilities)
    {
        String indexClass = index.options.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME);
        if (NoopIndex.isDseStandIn(indexClass))
            return;
        if (!DSE_STORAGE_ATTACHED_INDEX_CLASSES.contains(indexClass) || target == Target.DSE_5_1)
        {
            incompatibilities.add(String.format("%s: index class '%s'", element, indexClass));
            return;
        }

        Set<String> validOptions = target == Target.DSE_6_8 ? DSE_6_8_SAI_OPTIONS : DSE_6_9_SAI_OPTIONS;
        for (String option : index.options.keySet())
        {
            if (!validOptions.contains(option))
                incompatibilities.add(String.format("%s: option '%s'", element, option));
        }

        Pair<ColumnMetadata, IndexTarget.Type> indexTarget = target(table, index);
        if (indexTarget == null)
            return;
        AbstractType<?> indexedType = TypeUtil.cellValueType(indexTarget.left, indexTarget.right).unwrap();
        if (target != Target.DSE_6_8)
            return;

        // the key and value of map entries
        List<AbstractType<?>> types = TypeUtil.isComposite(indexedType) ? indexedType.subTypes() : Collections.singletonList(indexedType);
        for (AbstractType<?> type : types)
        {
            if (type instanceof BooleanType || type instanceof TupleType)
            {
                incompatibilities.add(String.format("%s: index on %s values of column %s", element, indexedType.asCQL3Type(), indexTarget.left.name));
                break;
            }
        }
        // DSE 6.8 refuses them on other types even with their default values
        boolean analyzed = !Collections.disjoint(index.options.keySet(), ANALYSIS_OPTIONS);
        if (analyzed && !(indexedType instanceof UTF8Type || indexedType instanceof AsciiType))
            incompatibilities.add(String.format("%s: analysis options on column %s", element, indexTarget.left.name));
    }

    /**
     * The column and target type of an index with a target, or null for one without.
     */
    private static Pair<ColumnMetadata, IndexTarget.Type> target(TableMetadata table, IndexMetadata index)
    {
        String target = index.options.get(IndexTarget.TARGET_OPTION_NAME);
        return target == null ? null : TargetParser.parse(table, target);
    }

    private static void checkFunction(Target target, UDFunction function, List<String> incompatibilities)
    {
        String element = "function " + function.name();
        if ((!target.isDse() || target == Target.DSE_5_1) && (function.isDeterministic() || function.isMonotonic() || !function.monotonicOn().isEmpty()))
            incompatibilities.add(String.format("%s: DETERMINISTIC or MONOTONIC", element));
        function.argTypes().forEach(type -> checkDataType(target, element, type, incompatibilities));
        checkDataType(target, element, function.returnType(), incompatibilities);
    }

    private static void checkAggregate(Target target, UDAggregate aggregate, List<String> incompatibilities)
    {
        String element = "aggregate " + aggregate.name();
        if ((!target.isDse() || target == Target.DSE_5_1) && aggregate.isDeterministic())
            incompatibilities.add(String.format("%s: DETERMINISTIC", element));
        if (!target.isDse())
        {
            checkNativeFunction(element, aggregate.stateFunction(), incompatibilities);
            if (aggregate.finalFunction() != null)
                checkNativeFunction(element, aggregate.finalFunction(), incompatibilities);
        }
        aggregate.argTypes().forEach(type -> checkDataType(target, element, type, incompatibilities));
        checkDataType(target, element, aggregate.stateType(), incompatibilities);
        checkDataType(target, element, aggregate.returnType(), incompatibilities);
    }

    private static void checkNativeFunction(String element, Function function, List<String> incompatibilities)
    {
        FunctionName name = function.name();
        if (SchemaConstants.SYSTEM_KEYSPACE_NAME.equals(name.keyspace) && NATIVE_FUNCTIONS_NOT_IN_APACHE.contains(name.name))
            incompatibilities.add(String.format("%s: function %s", element, name));
    }

    private static void checkDataType(Target target, String element, AbstractType<?> type, List<String> incompatibilities)
    {
        checkDataType(target, element, type, true, incompatibilities);
    }

    /**
     * @param parsedAlone whether Apache and DSE 5.1 parse {@code type} as a whole type stored in their schema
     *                    tables, rather than inside a collection, tuple or vector, where they don't take counters as
     *                    collection values
     */
    private static void checkDataType(Target target, String element, AbstractType<?> type, boolean parsedAlone, List<String> incompatibilities)
    {
        AbstractType<?> unwrapped = type.unwrap();
        if ((target == Target.APACHE_5_0 && (unwrapped instanceof AbstractGeometricType || unwrapped instanceof DateRangeType))
            || ((target == Target.DSE_6_8 || target == Target.DSE_5_1) && unwrapped instanceof VectorType)
            || (target == Target.DSE_6_9 && unwrapped instanceof VectorType && !(((VectorType<?>) unwrapped).elementType instanceof FloatType)))
        {
            incompatibilities.add(String.format("%s: type %s", element, unwrapped.asCQL3Type()));
            return;
        }
        // CQL3Type.Raw.RawCollection#prepare and RawTuple#prepare (cassandra-5.0.9 and DSE 5.1.51), which also parse
        // the types stored in the schema tables; DSE 6.8 and 6.9 load these types
        if ((target == Target.APACHE_5_0 || target == Target.DSE_5_1) && unwrapped.isCollection())
        {
            if (unwrapped.isMultiCell())
            {
                for (AbstractType<?> subType : unwrapped.subTypes())
                {
                    AbstractType<?> nested = subType.unwrap();
                    if (nested.isMultiCell() && (nested.isCollection() || nested.isUDT()))
                    {
                        incompatibilities.add(String.format("%s: non-frozen type inside %s", element, unwrapped.asCQL3Type()));
                        break;
                    }
                }
            }
            AbstractType<?> keys = unwrapped instanceof MapType ? ((MapType<?, ?>) unwrapped).getKeysType().unwrap() : null;
            AbstractType<?> values = unwrapped instanceof MapType ? ((MapType<?, ?>) unwrapped).getValuesType().unwrap()
                                   : unwrapped instanceof SetType ? ((SetType<?>) unwrapped).getElementsType().unwrap()
                                   : ((ListType<?>) unwrapped).getElementsType().unwrap();
            if (unwrapped instanceof SetType && values instanceof DurationType)
                incompatibilities.add(String.format("%s: duration as a set element", element));
            if (keys instanceof DurationType)
                incompatibilities.add(String.format("%s: duration as a map key", element));
            if (keys != null && keys.isCounter())
                incompatibilities.add(String.format("%s: counter as a map key", element));
            if (!parsedAlone && values.isCounter())
                incompatibilities.add(String.format("%s: counter inside a nested collection", element));
        }
        else if ((target == Target.APACHE_5_0 || target == Target.DSE_5_1) && unwrapped.isTuple())
        {
            for (AbstractType<?> subType : unwrapped.subTypes())
            {
                if (subType.unwrap().isCounter())
                {
                    incompatibilities.add(String.format("%s: counter inside a tuple", element));
                    break;
                }
            }
        }

        // Apache and DSE 5.1 parse the fields of a user type alone; a vector stores its element type as it is, not frozen as in subTypes()
        List<AbstractType<?>> subTypes = unwrapped instanceof VectorType ? Collections.singletonList(((VectorType<?>) unwrapped).elementType)
                                                                         : unwrapped.subTypes();
        for (AbstractType<?> subType : subTypes)
            checkDataType(target, element, subType, unwrapped.isUDT(), incompatibilities);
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
