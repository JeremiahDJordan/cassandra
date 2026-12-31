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

package org.apache.cassandra.index.sai;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.index.sai.analyzer.PhraseQuery;
import org.apache.cassandra.index.sai.geo.GeoText;
import org.apache.cassandra.index.sai.plan.Operation;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQL3Type;
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.CassandraWriteContext;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.LocalPartitioner;
import org.apache.cassandra.dht.OrderPreservingPartitioner;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexBuildDecider;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.SecondaryIndexBuilder;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.AnalyzerEqOperatorSupport;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.analyzer.NonTokenizingOptions;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.index.sai.view.View;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.FutureCombiner;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VALIDATE_TERMS_AT_COORDINATOR;
import static org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig.MAX_TOP_K;

public class StorageAttachedIndex implements AttachedIndex
{
    public static final String NAME = "sai";
    // JA and earlier builds can announce the same messaging version. They ignore this padding state.
    public static final ApplicationState POSITIONS_STATE = ApplicationState.X9;
    public static final String EMPTY_CLUSTERING_FIELD_ERROR =
    "Cannot write a row whose clustering has an empty value, such as blobAsInt(0x), in a tuple or UDT field of a " +
    "type that orders it like a null value, to a table with storage-attached index %s: use null instead, or a range " +
    "deletion to delete such a row";
    public static final String COMPRESSION_OPTION_UNSUPPORTED_BY_NODES_MESSAGE =
    "Cannot create a storage-attached index with the compression option on column %s while there are nodes on a " +
    "messaging version without it, because nodes %s do not support it";
    public static final String COMPRESSION_OPTION_UNSUPPORTED_IN_COMPATIBILITY_MODE_MESSAGE =
    "Cannot create a storage-attached index with the compression option while storage_compatibility_mode is %s; " +
    "set storage_compatibility_mode to UPGRADING or NONE";
    public static final String POSITIONS_OPTION_UNSUPPORTED_BY_NODES_MESSAGE =
    "Cannot create a storage-attached index with the positions option on column %s because nodes %s do not support it";
    public static final String POSITIONS_UNSUPPORTED_BY_NODES_MESSAGE =
    "Cannot create a storage-attached index with positions on column %s because nodes %s do not support them or do not " +
    "write format ja";
    public static final String POSITIONS_OPTION_UNSUPPORTED_IN_COMPATIBILITY_MODE_MESSAGE =
    "Cannot create a storage-attached index with the positions option while storage_compatibility_mode is %s; " +
    "set storage_compatibility_mode to UPGRADING or NONE";
    public static final String MAP_ENTRIES_ANALYZER_ERROR =
    "Cannot create an index with an analyzer on the entries of map %s, because its values of type %s cannot be analyzed.";
    public static final String MAP_ENTRIES_ANALYZER_UNSUPPORTED_BY_NODES_MESSAGE =
    "Cannot create a storage-attached index with an analyzer on the entries of map %s while there are nodes on a " +
    "messaging version without it, because nodes %s do not support it";
    public static final String GEO_COLUMN_ERROR =
    "A storage-attached index on a geometric type needs a regular or static column of type 'PointType', " +
    "'LineStringType' or 'PolygonType', and %s is not one";
    public static final String GEO_FORMAT_ERROR = "The option 'geo_format' has to be 'lat_lon', not '%s'";
    public static final String GEO_FORMAT_COLUMN_ERROR =
    "The option 'geo_format' needs a regular or static column of type text, varchar or ascii, and %s is not one";
    public static final String GEO_OPTION_ERROR = "A storage-attached index on places or shapes doesn't support the option %s";
    public static final String GEO_INDEX_UNSUPPORTED_BY_NODES_MESSAGE =
    "Cannot create a storage-attached index on the places or shapes of column %s while there are nodes on a messaging version " +
    "without it, because nodes %s do not support it";
    public static final String GEO_INDEX_UNSUPPORTED_IN_COMPATIBILITY_MODE_MESSAGE =
    "Cannot create a storage-attached index on the places or shapes of column %s while storage_compatibility_mode is %s; " +
    "set storage_compatibility_mode to UPGRADING or NONE";
    public static final String NGRAM_WITHOUT_QUERY_ANALYZER_WARNING =
    "Using an ngram analyzer without defining a query_analyzer. " +
    "This means that the same ngram analyzer will be applied to both indexed and queried column values. " +
    "Applying ngram analysis to the queried values usually produces too many search tokens to be useful. " +
    "The large number of tokens can also have a negative impact in performance. " +
    "In most cases it's better to use a simpler query_analyzer such as the standard one.";

    private static final Logger logger = LoggerFactory.getLogger(StorageAttachedIndex.class);

    private static final boolean VALIDATE_TERMS_AT_COORDINATOR = SAI_VALIDATE_TERMS_AT_COORDINATOR.getBoolean();

    private static class StorageAttachedIndexBuildingSupport implements IndexBuildingSupport
    {
        public NavigableMap<SSTableReader, Set<StorageAttachedIndex>> prepareSSTablesToBuild(StorageAttachedIndexGroup group,
                                                       Set<Index> indexes,
                                                       Collection<SSTableReader> sstablesToRebuild,
                                                       boolean isFullRebuild)
        {
            NavigableMap<SSTableReader, Set<StorageAttachedIndex>> sstables = new TreeMap<>(SSTableReader.idComparator);

            indexes.stream()
                   .filter((i) -> i instanceof StorageAttachedIndex)
                   .forEach((i) ->
                            {
                                StorageAttachedIndex sai = (StorageAttachedIndex) i;
                                IndexContext indexContext = ((StorageAttachedIndex) i).getIndexContext();

                                // If this is not a full manual index rebuild we can skip SSTables that already have an
                                // attached index. Otherwise, we override any pre-existent index.
                                Collection<SSTableReader> ss = sstablesToRebuild;
                                if (!isFullRebuild)
                                {
                                    ss = sstablesToRebuild.stream()
                                                          .filter(s -> !IndexDescriptor.isIndexBuildCompleteOnDisk(s, indexContext))
                                                          .collect(Collectors.toList());
                                }

                                group.prepareIndexSSTablesForRebuild(ss, sai);

                                ss.forEach((sstable) ->
                                           {
                                               Set<StorageAttachedIndex> toBuild = sstables.get(sstable);
                                               if (toBuild == null) sstables.put(sstable, (toBuild = new HashSet<>()));
                                               toBuild.add(sai);
                                           });
                            });

            return sstables;
        }

        @Override
        public SecondaryIndexBuilder getIndexBuildTask(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstablesToRebuild, boolean isFullRebuild)
        {
            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
            NavigableMap<SSTableReader, Set<StorageAttachedIndex>> sstables = prepareSSTablesToBuild(group, indexes, sstablesToRebuild, isFullRebuild);
            return new StorageAttachedIndexBuilder(group, sstables, isFullRebuild, false);
        }

        @Override
        public List<SecondaryIndexBuilder> getParallelIndexBuildTasks(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstablesToRebuild, boolean isFullRebuild)
        {
            StorageAttachedIndexGroup indexGroup = StorageAttachedIndexGroup.getIndexGroup(cfs);
            NavigableMap<SSTableReader, Set<StorageAttachedIndex>> sstables = prepareSSTablesToBuild(indexGroup, indexes, sstablesToRebuild, isFullRebuild);

            List<List<SSTableReader>> groups = groupBySize(new ArrayList<>(sstables.keySet()), DatabaseDescriptor.getConcurrentCompactors());
            List<SecondaryIndexBuilder> builders = new ArrayList<>();

            for (List<SSTableReader> group : groups)
            {
                SortedMap<SSTableReader, Set<StorageAttachedIndex>> current = new TreeMap<>(Comparator.comparing(sstable -> sstable.descriptor.id));
                group.forEach(sstable -> current.put(sstable, sstables.get(sstable)));

                builders.add(new StorageAttachedIndexBuilder(indexGroup, current, isFullRebuild, false));
            }

            logger.info("Creating {} parallel index builds over {} total sstables for {}...", builders.size(), sstables.size(), cfs.metadata());

            return builders;
        }
    }

    // Used to build indexes on newly added SSTables:
    private static final StorageAttachedIndexBuildingSupport INDEX_BUILDER_SUPPORT = new StorageAttachedIndexBuildingSupport();

    private static final Set<String> VALID_OPTIONS = ImmutableSet.of(NonTokenizingOptions.CASE_SENSITIVE,
                                                                     NonTokenizingOptions.NORMALIZE,
                                                                     NonTokenizingOptions.ASCII,
                                                                     // For now, we leave this for backward compatibility even though it's not used
                                                                     IndexContext.ENABLE_SEGMENT_COMPACTION_OPTION_NAME,
                                                                     IndexTarget.TARGET_OPTION_NAME,
                                                                     IndexTarget.CUSTOM_INDEX_OPTION_NAME,
                                                                     IndexWriterConfig.POSTING_LIST_LVL_MIN_LEAVES,
                                                                     IndexWriterConfig.POSTING_LIST_LVL_SKIP_OPTION,
                                                                     IndexWriterConfig.MAXIMUM_NODE_CONNECTIONS,
                                                                     IndexWriterConfig.CONSTRUCTION_BEAM_WIDTH,
                                                                     IndexWriterConfig.NEIGHBORHOOD_OVERFLOW,
                                                                     IndexWriterConfig.ALPHA,
                                                                     IndexWriterConfig.ENABLE_HIERARCHY,
                                                                     IndexWriterConfig.QUANTIZATION,
                                                                     IndexWriterConfig.QUANTIZED_BYTES,
                                                                     IndexWriterConfig.SIMILARITY_FUNCTION,
                                                                     IndexWriterConfig.SOURCE_MODEL,
                                                                     IndexWriterConfig.OPTIMIZE_FOR,
                                                                     IndexWriterConfig.COMPRESSION,
                                                                     GeoText.GEO_FORMAT,
                                                                     IndexWriterConfig.POSITIONS,
                                                                     LuceneAnalyzer.INDEX_ANALYZER,
                                                                     LuceneAnalyzer.QUERY_ANALYZER,
                                                                     AnalyzerEqOperatorSupport.OPTION);

    private static final Set<String> GEO_OPTIONS = ImmutableSet.of(IndexTarget.TARGET_OPTION_NAME,
                                                                   IndexTarget.CUSTOM_INDEX_OPTION_NAME,
                                                                   IndexWriterConfig.COMPRESSION,
                                                                   GeoText.GEO_FORMAT);

    // this does not include vectors because each Vector declaration is a separate type instance
    public static final Set<CQL3Type> SUPPORTED_TYPES = ImmutableSet.of(CQL3Type.Native.ASCII, CQL3Type.Native.BIGINT, CQL3Type.Native.DATE,
                                                                        CQL3Type.Native.DOUBLE, CQL3Type.Native.FLOAT, CQL3Type.Native.INT,
                                                                        CQL3Type.Native.SMALLINT, CQL3Type.Native.TEXT, CQL3Type.Native.TIME,
                                                                        CQL3Type.Native.TIMESTAMP, CQL3Type.Native.TIMEUUID, CQL3Type.Native.TINYINT,
                                                                        CQL3Type.Native.UUID, CQL3Type.Native.VARCHAR, CQL3Type.Native.INET,
                                                                        CQL3Type.Native.VARINT, CQL3Type.Native.DECIMAL, CQL3Type.Native.BOOLEAN);

    private static final Set<Class<? extends IPartitioner>> ILLEGAL_PARTITIONERS =
            ImmutableSet.of(OrderPreservingPartitioner.class, LocalPartitioner.class, ByteOrderedPartitioner.class, RandomPartitioner.class);

    private final ColumnFamilyStore baseCfs;
    private final IndexMetadata config;
    private final IndexContext indexContext;

    // Tracks whether or not we've started the index build on initialization.
    private volatile boolean canFlushFromMemtableIndex = false;

    // Tracks whether the index has been dropped due to removal, a table drop, etc or index schema is unloaded after schema unassignment
    private volatile boolean dropped = false;
    private volatile boolean unloaded = false;

    /**
     * Called via reflection from SecondaryIndexManager
     */
    public StorageAttachedIndex(ColumnFamilyStore baseCfs, IndexMetadata config)
    {
        this.baseCfs = baseCfs;
        this.config = config;
        TableMetadata tableMetadata = baseCfs.metadata();
        Pair<ColumnMetadata, IndexTarget.Type> target = TargetParser.parse(tableMetadata, config);
        this.indexContext = new IndexContext(tableMetadata.keyspace,
                                             tableMetadata.name,
                                             tableMetadata.id,
                                             tableMetadata.partitionKeyType,
                                             tableMetadata.comparator,
                                             target.left,
                                             target.right,
                                             config,
                                             baseCfs);
    }

    /** Whether this node can write token positions. A custom selector decides the format when the index is created. */
    public static boolean supportsPositions()
    {
        return Version.canSelect(Version.JA);
    }

    /**
     * Rejects the creation of an index with an analyzer on the entries of a map whose values can't be analyzed, or with
     * an invalid analyzer. Only checked when the index is created, so that an index created by an earlier version, which
     * ignored the analyzer, keeps working.
     */
    public static void validateMapEntriesAnalyzer(TableMetadata table, IndexMetadata index)
    {
        Pair<ColumnMetadata, IndexTarget.Type> target = TargetParser.parse(table, index);
        if (target == null || !AbstractAnalyzer.isAnalyzed(index.options))
            return;

        AbstractType<?> type = TypeUtil.cellValueType(target.left, target.right);
        if (TypeUtil.isComposite(type) && !AbstractAnalyzer.isAnalyzableMapEntry(type))
        {
            throw new InvalidRequestException(String.format(MAP_ENTRIES_ANALYZER_ERROR,
                                                            target.left.name, type.subTypes().get(1).asCQL3Type()));
        }

        AbstractAnalyzer.validateOptions(target.left.name.toString(), type, index.options);
    }

    /**
     * Rejects an index on geometric types, with an analyzer on the entries of a map or
     * with the compression or positions option while some node of the cluster may not be able to build it (see
     * {@link DataStaxFeatureSupport}), or when creating an index on geometric types or with compression or positions in a
     * compatibility mode that still allows rolling back to an earlier release.
     * Only checked when the index is
     * created, so an existing index does not block other schema changes.
     */
    public static void validateSupportedByAllNodes(TableMetadata table, IndexMetadata index)
    {
        Pair<ColumnMetadata, IndexTarget.Type> target = TargetParser.parse(table, index);
        if (target == null)
            return;

        AbstractType<?> type = TypeUtil.indexedType(target.left, target.right, index.options);
        boolean hasCompression = index.options.containsKey(IndexWriterConfig.COMPRESSION);
        boolean hasPositionsOption = index.options.containsKey(IndexWriterConfig.POSITIONS);
        boolean isAnalyzedMapEntries = IndexContext.isAnalyzedMapEntries(type, index.options);
        boolean isGeo = TypeUtil.isGeo(type);
        if (!hasCompression && !hasPositionsOption && !isAnalyzedMapEntries && !isGeo)
            return;

        boolean positions = Boolean.parseBoolean(index.options.get(IndexWriterConfig.POSITIONS));
        if (hasPositionsOption)
        {
            StorageCompatibilityMode mode = StorageCompatibilityMode.onDisk();
            if (mode.isBefore(5))
                throw new InvalidRequestException(String.format(POSITIONS_OPTION_UNSUPPORTED_IN_COMPATIBILITY_MODE_MESSAGE, mode));
        }

        if (positions)
        {
            if (!Version.current(table.keyspace).onOrAfter(Version.JA))
                throw new InvalidRequestException("SAI positions require format JA");
            ColumnFamilyStore cfs = Schema.instance.getColumnFamilyStoreInstance(table.id);
            StorageAttachedIndexGroup group = cfs == null ? null : StorageAttachedIndexGroup.getIndexGroup(cfs);
            Version minVersion = group == null ? null : group.getMinVersion();
            if (minVersion != null && !minVersion.onOrAfter(Version.JA))
                throw new InvalidRequestException("Rewrite existing SAI indexes in format JA before enabling positions");
        }

        if (isGeo)
        {
            StorageCompatibilityMode mode = StorageCompatibilityMode.onDisk();
            if (mode.isBefore(5))
                throw new InvalidRequestException(String.format(GEO_INDEX_UNSUPPORTED_IN_COMPATIBILITY_MODE_MESSAGE, target.left.name, mode));
        }

        if (hasCompression)
        {
            StorageCompatibilityMode mode = StorageCompatibilityMode.onDisk();
            if (mode.isBefore(5))
                throw new InvalidRequestException(String.format(COMPRESSION_OPTION_UNSUPPORTED_IN_COMPATIBILITY_MODE_MESSAGE, mode));
        }

        if (DatabaseDescriptor.getNewFeaturePeerVersionCheck() == Config.NewFeaturePeerVersionCheck.none)
            return;

        // A node that is down gets the schema when it comes back, so a node whose version isn't known counts even when
        // it's down.
        Set<InetAddressAndPort> nodes = DataStaxFeatureSupport.nodesOfSchemaChange(table.keyspace);
        if (hasPositionsOption)
        {
            Set<InetAddressAndPort> unsupported = new HashSet<>();
            for (InetAddressAndPort node : nodes)
            {
                if (node.equals(FBUtilities.getBroadcastAddressAndPort()))
                    continue;
                EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(node);
                VersionedValue support = state == null ? null : state.getApplicationState(POSITIONS_STATE);
                if (support == null || (positions && !"ja".equals(support.value)))
                    unsupported.add(node);
            }
            if (!unsupported.isEmpty())
                throw new InvalidRequestException(String.format(positions ? POSITIONS_UNSUPPORTED_BY_NODES_MESSAGE : POSITIONS_OPTION_UNSUPPORTED_BY_NODES_MESSAGE,
                                                                target.left.name, unsupported));
        }

        if (hasCompression)
        {
            Set<InetAddressAndPort> unsupported = DataStaxFeatureSupport.nodesNotSupporting(nodes, MessagingService::supportsDataStax24Features);
            if (!unsupported.isEmpty())
                throw new InvalidRequestException(String.format(COMPRESSION_OPTION_UNSUPPORTED_BY_NODES_MESSAGE, target.left.name, unsupported));
        }

        if (isAnalyzedMapEntries)
        {
            Set<InetAddressAndPort> unsupported =
                DataStaxFeatureSupport.nodesNotSupporting(nodes, MessagingService::supportsDataStax24Features);
            if (!unsupported.isEmpty())
                throw new InvalidRequestException(String.format(MAP_ENTRIES_ANALYZER_UNSUPPORTED_BY_NODES_MESSAGE,
                                                                target.left.name, unsupported));
        }

        if (isGeo)
        {
            Set<InetAddressAndPort> unsupported =
                DataStaxFeatureSupport.nodesNotSupporting(nodes, MessagingService::supportsDataStax24Features);
            if (!unsupported.isEmpty())
                throw new InvalidRequestException(String.format(GEO_INDEX_UNSUPPORTED_BY_NODES_MESSAGE, target.left.name, unsupported));
        }
    }

    /**
     * Used via reflection in {@link IndexMetadata}
     */
    @SuppressWarnings({ "unused" })
    public static Map<String, String> validateOptions(Map<String, String> options, TableMetadata metadata)
    {
        Map<String, String> unknown = new HashMap<>(2);

        for (Map.Entry<String, String> option : options.entrySet())
        {
            if (!VALID_OPTIONS.contains(option.getKey()))
            {
                unknown.put(option.getKey(), option.getValue());
            }
        }

        if (!unknown.isEmpty())
        {
            return unknown;
        }

        if (ILLEGAL_PARTITIONERS.contains(metadata.partitioner.getClass()))
        {
            throw new InvalidRequestException("Storage-attached index does not support the following IPartitioner implementations: " + ILLEGAL_PARTITIONERS);
        }

        String targetColumn = options.get(IndexTarget.TARGET_OPTION_NAME);

        if (targetColumn == null)
        {
            throw new InvalidRequestException("Missing target column");
        }

        if (targetColumn.split(",").length > 1)
        {
            throw new InvalidRequestException("A storage-attached index cannot be created over multiple columns: " + targetColumn);
        }

        Pair<ColumnMetadata, IndexTarget.Type> target = TargetParser.parse(metadata, targetColumn);

        if (target == null)
        {
            throw new InvalidRequestException("Failed to retrieve target column for: " + targetColumn);
        }

        // Check for duplicate indexes considering both target and analyzer configuration
        boolean isAnalyzed = AbstractAnalyzer.isAnalyzed(options);
        long duplicateCount = metadata.indexes.stream()
                                              .filter(index -> index.getIndexClassName().equals(StorageAttachedIndex.class.getName()))
                                              .filter(index -> {
                                                  // Indexes on the same column with different target (KEYS, VALUES, ENTRIES)
                                                  // are allowed on non-frozen Maps
                                                  var existingTarget = TargetParser.parse(metadata, index.options.get(IndexTarget.TARGET_OPTION_NAME));
                                                  if (existingTarget == null || !existingTarget.equals(target))
                                                      return false;
                                                  // Also allow different indexes if one is analyzed and the other isn't,
                                                  // or if one has the places of a text
                                                  return GeoText.hasPlaces(options) == GeoText.hasPlaces(index.options)
                                                         && isAnalyzed == AbstractAnalyzer.isAnalyzed(index.options);
                                              })
                                              .count();
        // >1 because "metadata.indexes" already includes current index
        if (duplicateCount > 1)
            throw new InvalidRequestException(String.format("Cannot create duplicate storage-attached index on column: %s", target.left));

        // Analyzer is not supported against PK columns
        if (isAnalyzed)
        {
            for (ColumnMetadata column : metadata.primaryKeyColumns())
            {
                if (column.name.equals(target.left.name))
                    logger.warn("Schema contains an invalid index analyzer on primary key column, allowed for backwards compatibility: " + target.left);
            }
        }

        if (GeoText.hasPlaces(options))
        {
            if (!GeoText.LAT_LON.equals(options.get(GeoText.GEO_FORMAT)))
                throw new InvalidRequestException(String.format(GEO_FORMAT_ERROR, options.get(GeoText.GEO_FORMAT)));
            if (target.left.isPrimaryKeyColumn() || !GeoText.isText(target.left.type))
                throw new InvalidRequestException(String.format(GEO_FORMAT_COLUMN_ERROR, target.left.name));
        }

        AbstractType<?> type = TypeUtil.indexedType(target.left, target.right, options);

        if (Boolean.parseBoolean(options.get(IndexWriterConfig.POSITIONS)) && (!isAnalyzed || target.left.type != UTF8Type.instance))
            throw new InvalidRequestException("SAI positions require an analyzed text or varchar column");

        if (TypeUtil.isGeo(type))
        {
            for (String option : options.keySet())
            {
                if (!GEO_OPTIONS.contains(option))
                    throw new InvalidRequestException(String.format(GEO_OPTION_ERROR, option));
            }
        }

        // Validate analyzers by building them
        try
        {
            if (AbstractAnalyzer.validateOptions(targetColumn, type, options))
                ClientWarn.instance.warn(NGRAM_WITHOUT_QUERY_ANALYZER_WARNING);
        }
        catch (InvalidRequestException e)
        {
            // Those of map entries are refused when the index is created (see validateMapEntriesAnalyzer). An existing
            // index can have invalid ones, as earlier versions ignored them.
            if (!IndexContext.isAnalyzedMapEntries(type, options))
                throw e;
            logger.warn("The analyzer of an index on the entries of map {} is not valid", target.left, e);
        }

        var config = IndexWriterConfig.fromOptions(null, type, options);

        // If we are indexing map entries we need to validate the sub-types
        if (TypeUtil.isComposite(type))
        {
            for (AbstractType<?> subType : type.subTypes())
            {
                if (!SUPPORTED_TYPES.contains(subType.asCQL3Type()) && !TypeUtil.isFrozen(subType))
                    throw new InvalidRequestException("Unsupported composite type for SAI: " + subType.asCQL3Type());
            }
        }
        else if (type.isVector())
        {
            validateExistingVersions(target.left, type, metadata);

            if (type.valueLengthIfFixed() == 4 && config.getSimilarityFunction() == VectorSimilarityFunction.COSINE)
                throw new InvalidRequestException("Cosine similarity is not supported for single-dimension vectors");

            // vectors of fixed length types are fixed length too, so we can reject the index creation
            // if that fixed length is over the max term size for vectors
            if (type.isValueLengthFixed() && IndexContext.MAX_VECTOR_TERM_SIZE < type.valueLengthIfFixed())
            {
                AbstractType<?> elementType = ((VectorType<?>) type).elementType;
                var error = String.format("Vector index created with %s will produce terms of %s, " +
                                          "exceeding the max vector term size of %s. " +
                                          "That sets an implicit limit of %d dimensions for %s vectors.",
                                          type.asCQL3Type(),
                                          FBUtilities.prettyPrintMemory(type.valueLengthIfFixed()),
                                          FBUtilities.prettyPrintMemory(IndexContext.MAX_VECTOR_TERM_SIZE),
                                          IndexContext.MAX_VECTOR_TERM_SIZE / elementType.valueLengthIfFixed(),
                                          elementType.asCQL3Type());
                // VSTODO until we can safely differentiate client and system requests, we can only log here
                // Ticket for this: https://github.com/riptano/VECTOR-SEARCH/issues/85
                logger.warn(error);
            }
        }
        else if (TypeUtil.isGeo(type))
        {
            if (target.left.isPrimaryKeyColumn() || !TypeUtil.isGeo(target.left.type) && !GeoText.hasPlaces(options))
                throw new InvalidRequestException(String.format(GEO_COLUMN_ERROR, target.left.name));
            validateExistingVersions(target.left, type, metadata);
        }
        else if (!SUPPORTED_TYPES.contains(type.asCQL3Type()) && !TypeUtil.isFrozen(type))
        {
            throw new InvalidRequestException("Unsupported type for SAI: " + type.asCQL3Type());
        }

        return Collections.emptyMap();
    }

    /**
     * A table with a vector or geo index writes in a version that supports it (see {@link Version#forTable}), but any
     * pre-existing indexes must be in such a version too.
     */
    private static void validateExistingVersions(ColumnMetadata column, AbstractType<?> type, TableMetadata metadata)
    {
        ColumnFamilyStore baseCfs = Schema.instance.getColumnFamilyStoreInstance(metadata.id);
        StorageAttachedIndexGroup indexGroup = baseCfs == null ? null : StorageAttachedIndexGroup.getIndexGroup(baseCfs);
        if (indexGroup == null)
            return;

        // An existing index is validated again by other schema changes of the table, which it must not refuse.
        for (StorageAttachedIndex index : indexGroup.getIndexes())
        {
            IndexContext context = index.getIndexContext();
            if (context.getDefinition().name.equals(column.name) && context.getValidator().equals(type))
                return;
        }

        Version version = indexGroup.getMinVersion();
        if (version != null && !version.onOrAfter(Version.earliestFor(type)))
            throw new InvalidRequestException(unsupportedByExistingVersionError(version, type));
    }

    @Override
    public void register(IndexRegistry registry)
    {
        // index will be available for writes
        registry.registerIndex(this, StorageAttachedIndexGroup.GROUP_KEY, () -> new StorageAttachedIndexGroup(baseCfs));
    }

    @Override
    public void unregister(IndexRegistry registry)
    {
        registry.unregisterIndex(this, StorageAttachedIndexGroup.GROUP_KEY);
    }

    @Override
    public IndexMetadata getIndexMetadata()
    {
        return config;
    }

    @Override
    public boolean shouldSkipInitialization()
    {
        // SAI performs partial initialization so it must always execute it; the actual index build is then still skipped
        // if IndexBuildDecider.instance.onInitialBuild().skipped() is true.
        return false;
    }

    @Override
    public Callable<?> getInitializationTask()
    {
        IndexBuildDecider.Decision decision = IndexBuildDecider.instance.onInitialBuild();
        // New storage-attached indexes will be available for queries after on disk index data are built.
        // Memtable data will be indexed via flushing triggered by schema change
        // We only want to validate the index files if we are starting up
        return () -> startInitialBuild(baseCfs, StorageService.instance.isStarting(), decision.skipped()).get();
    }

    private Future<?> startInitialBuild(ColumnFamilyStore baseCfs, boolean validate, boolean skipIndexBuild)
    {
        // The table takes a version that can write the new index, which the memtables created from the flush below use.
        StorageAttachedIndexGroup.getIndexGroup(baseCfs).currentVersion();

        if (skipIndexBuild)
        {
            logger.info("Skipping initialization task for {}.{} after flushing memtable", baseCfs.metadata(), indexContext.getIndexName());
            // Force another flush to make sure on disk index is generated for memtable data before marking it queryable.
            // In case of offline scrub, there is no live memtables.
            if (!baseCfs.getTracker().getView().liveMemtables.isEmpty())
                baseCfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.INDEX_BUILD_STARTED);

            // even though we're skipping the index build, we still want to add any initial sstables that have indexes into SAI.
            // Index will be queryable if all existing sstables have index files; otherwise non-queryable
            Set<SSTableReader> sstables = baseCfs.getLiveSSTables();
            StorageAttachedIndexGroup indexGroup = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
            indexGroup.onSSTableChanged(Collections.emptyList(), sstables, Collections.singleton(this), validate);

            // From now on, all memtable will have attached memtable index. It is now safe to flush indexes directly from flushing Memtables.
            canFlushFromMemtableIndex = true;
            return ImmediateFuture.success(null);
        }

        if (baseCfs.indexManager.isIndexQueryable(this))
        {
            logger.debug(indexContext.logMessage("Skipping validation and building in initialization task, as pre-join has already made the storage attached index queryable..."));
            canFlushFromMemtableIndex = true;
            return ImmediateFuture.success(null);
        }

        StorageAttachedIndexGroup indexGroup = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
        assert indexGroup != null;

        // Any pre-existing indexes must be in a version compatible with the vector index
        Version earliest = Version.earliestFor(indexContext.getValidator());
        if (earliest != null)
        {
            Version minVersion = indexGroup.getMinVersion();
            if (minVersion != null && minVersion.compareTo(earliest) < 0)
                throw new FeatureNeedsIndexRebuildException(unsupportedByExistingVersionError(minVersion, indexContext.getValidator()));
        }

        logger.debug(indexContext.logMessage("Stopping active compactions to make sure all sstables are indexed after initial build."));
        stopCompactionsAndFlush(baseCfs);

        // From now on, all memtable will have attached memtable index. It is now safe to flush indexes directly from flushing Memtables.
        canFlushFromMemtableIndex = true;

        List<SSTableReader> nonIndexed = findNonIndexedSSTables(baseCfs, indexGroup, validate);

        if (nonIndexed.isEmpty())
        {
            return ImmediateFuture.success(null);
        }

        // split sorted sstables into groups with similar size and build each group in separate compaction thread
        List<List<SSTableReader>> groups = groupBySize(nonIndexed, DatabaseDescriptor.getConcurrentCompactors());
        List<Future<?>> futures = new ArrayList<>();

        for (List<SSTableReader> group : groups)
        {
            SortedMap<SSTableReader, Set<StorageAttachedIndex>> current = new TreeMap<>(SSTableReader.idComparator);
            group.forEach(sstable -> current.put(sstable, Collections.singleton(this)));

            futures.add(CompactionManager.instance.submitIndexBuild(new StorageAttachedIndexBuilder(indexGroup, current, false, true)));
        }

        logger.info(indexContext.logMessage("Submitting {} parallel initial index builds over {} total sstables..."), futures.size(), nonIndexed.size());
        return FutureCombiner.allOf(futures);
    }

    /**
     * @param type the type of the indexed values, one that not all versions support (see {@link Version#earliestFor})
     */
    public static String unsupportedByExistingVersionError(Version existingVersion, AbstractType<?> type)
    {
        return String.format("The sstables of the table have SAI components in the on-disk format version %s, " +
                             "which does not support %s indexes. " +
                             "The minimum version that supports %s is %s. %s " +
                             "Then run nodetool upgradesstables -a to upgrade the existing indexes, " +
                             "and create this index again or, if it exists, rebuild it. The version can be " +
                             "restored afterwards.",
                             existingVersion,
                             type.isVector() ? "vector" : "geo",
                             type.isVector() ? "vectors" : "them",
                             Version.earliestFor(type),
                             selectEarliestVersion(type));
    }

    public static String unsupportedByComponentsVersionError(Version componentsVersion, AbstractType<?> type)
    {
        return String.format("The SAI components written for the sstable use the on-disk format version %s, " +
                             "which does not support %s indexes. " +
                             "The minimum version that supports %s is %s. %s " +
                             "Sstables whose SAI components are older than %s need nodetool upgradesstables -a, " +
                             "then a rebuild of the index.",
                             componentsVersion,
                             type.isVector() ? "vector" : "geo",
                             type.isVector() ? "vectors" : "them",
                             Version.earliestFor(type),
                             selectEarliestVersion(type),
                             Version.earliestFor(type));
    }

    private static String selectEarliestVersion(AbstractType<?> type)
    {
        return String.format("Select version %s or later for the keyspace in the configured SAI version selector, " +
                             "or with the -D%s system property under the default selector.",
                             Version.earliestFor(type),
                             CassandraRelevantProperties.SAI_CURRENT_VERSION.getKey());
    }

    /**
     * Stops compactions whose writers were created without a new index and flushes live memtables before an initial build.
     */
    public static void stopCompactionsAndFlush(ColumnFamilyStore cfs)
    {
        CompactionManager.instance.interruptCompactionFor(Collections.singleton(cfs.metadata()),
                                                          OperationType.REWRITES_SSTABLES,
                                                          Predicates.alwaysTrue(),
                                                          true,
                                                          TableOperation.StopTrigger.INDEX_BUILD);
        if (!cfs.getTracker().getView().liveMemtables.isEmpty())
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.INDEX_BUILD_STARTED);
    }

    /**
     * Splits SSTables into groups of similar overall size.
     *
     * @param toRebuild a list of SSTables to split (Note that this list will be sorted in place!)
     * @param parallelism an upper bound on the number of groups
     *
     * @return a {@link List} of SSTable groups, each represented as a {@link List} of {@link SSTableReader}
     */
    @VisibleForTesting
    public static List<List<SSTableReader>> groupBySize(List<SSTableReader> toRebuild, int parallelism)
    {
        List<List<SSTableReader>> groups = new ArrayList<>();

        toRebuild.sort(Comparator.comparingLong(SSTableReader::onDiskLength).reversed());
        Iterator<SSTableReader> sortedSSTables = toRebuild.iterator();
        double dataPerCompactor = toRebuild.stream().mapToLong(SSTableReader::onDiskLength).sum() * 1.0 / parallelism;

        while (sortedSSTables.hasNext())
        {
            long sum = 0;
            List<SSTableReader> current = new ArrayList<>();

            while (sortedSSTables.hasNext() && sum < dataPerCompactor)
            {
                SSTableReader sstable = sortedSSTables.next();
                sum += sstable.onDiskLength();
                current.add(sstable);
            }

            assert !current.isEmpty();
            groups.add(current);
        }

        return groups;
    }

    @Override
    public Callable<?> getMetadataReloadTask(IndexMetadata indexMetadata)
    {
        return null;
    }

    @Override
    public Callable<?> getBlockingFlushTask()
    {
        return null; // storage-attached indexes are flushed alongside memtable
    }

    @Override
    public Callable<?> getInvalidateTask()
    {
        return () ->
        {
            // mark index as invalid, in-progress SSTableIndexWriters will abort
            dropped = true;

            // in case of dropping table, SSTable indexes should already been removed by SSTableListChangedNotification.
            for (SSTableIndex sstableIndex : indexContext.getView().getIndexes())
            {
                var components = sstableIndex.usedPerIndexComponents();
                sstableIndex.getSSTable().unregisterComponents(components.allAsCustomComponents(), baseCfs.getTracker());
            }

            indexContext.invalidate(true);
            return null;
        };
    }

    @Override
    public Callable<?> getUnloadTask()
    {
        return () ->
        {
            // mark index as invalid, in-progress SSTableIndexWriters will abort
            unloaded = true;

            indexContext.invalidate(false);
            return null;
        };
    }

    @Override
    public Callable<?> getPreJoinTask(boolean hadBootstrap)
    {
        /*
         * During bootstrap, streamed SSTable are already built for existing indexes via {@link StorageAttachedIndexBuildingSupport}
         * from {@link org.apache.cassandra.streaming.StreamReceiveTask.OnCompletionRunnable}.
         *
         * For indexes created during bootstrapping, we don't have to block bootstrap for them.
         */

        return this::startPreJoinTask;
    }

    public boolean canFlushFromMemtableIndex()
    {
        return canFlushFromMemtableIndex;
    }

    public BooleanSupplier isDropped()
    {
        return () -> dropped;
    }

    public BooleanSupplier isUnloaded()
    {
        return () -> unloaded;
    }

    @SuppressWarnings("SameReturnValue")
    private Future<?> startPreJoinTask()
    {
        try
        {
            if (baseCfs.indexManager.isIndexQueryable(this))
            {
                logger.debug(indexContext.logMessage("Skipping validation in pre-join task, as the initialization task has already made the index queryable..."));
                baseCfs.indexManager.makeIndexQueryable(this, Status.BUILD_SUCCEEDED);
                return null;
            }

            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
            Collection<SSTableReader> nonIndexed = findNonIndexedSSTables(baseCfs, group, true);

            if (nonIndexed.isEmpty())
            {
                // If the index is complete, mark it queryable before the node starts accepting requests:
                baseCfs.indexManager.makeIndexQueryable(this, Status.BUILD_SUCCEEDED);
            }
        }
        catch (Throwable t)
        {
            logger.error(indexContext.logMessage("Failed in pre-join task!"), t);
        }

        return null;
    }

    @Override
    public Callable<?> getTruncateTask(long truncatedAt)
    {
        /*
         * index files will be removed as part of base sstable lifecycle in {@link LogTransaction#delete(java.io.File)}
         * asynchronously, but we need to mark the index queryable because if the truncation is during the initial
         * build of the index it won't get marked queryable by the build.
         */
        return () -> {
            logger.info(indexContext.logMessage("Making index queryable during table truncation"));
            baseCfs.indexManager.makeIndexQueryable(this, Status.BUILD_SUCCEEDED);
            return null;
        };
    }

    @Override
    public boolean shouldBuildBlocking()
    {
        return true;
    }

    @Override
    public boolean isSSTableAttached()
    {
        return true;
    }

    @Override
    public Optional<ColumnFamilyStore> getBackingTable()
    {
        return Optional.empty();
    }

    @Override
    public boolean dependsOn(ColumnMetadata column)
    {
        return indexContext.getDefinition().compareTo(column) == 0;
    }

    @Override
    public boolean supportsExpression(ColumnMetadata column, Operator operator)
    {
        return dependsOn(column) && indexContext.supports(operator);
    }

    @Override
    public boolean supportsExpression(RowFilter.Expression expression)
    {
        if (expression instanceof Operation.WholeKeyExpression && isAnalyzed())
            return false;

        return supportsExpression(expression.column(), expression.operator());
    }

    @Override
    public boolean filtersMultipleContains()
    {
        return false;
    }

    @Override
    public AbstractType<?> customExpressionValueType()
    {
        return null;
    }

    @Override
    public boolean isAnalyzed()
    {
        return indexContext.isAnalyzed();
    }

    @Override
    public Optional<Analyzer> getAnalyzer(ByteBuffer queriedValue)
    {
        if (!indexContext.isAnalyzed())
            return Optional.empty();

        return analyzerOf(analyze(indexContext.getQueryAnalyzerFactory().forValues(), queriedValue));
    }

    @Override
    public Optional<Analyzer> getAnalyzer(Operator operator, ByteBuffer queriedValue)
    {
        if (!indexContext.isAnalyzed())
            return Optional.empty();

        operator = operator.withoutNegation();
        if (operator == Operator.TOKEN_LIKE)
        {
            AbstractAnalyzer analyzer = indexContext.getAnalyzerFactory().create();
            return analyzerOf(Collections.singletonList(LikePatterns.normalize(queriedValue, analyzer::normalize)));
        }

        if (operator == Operator.TOKEN_REGEX)
            return analyzerOf(Collections.singletonList(queriedValue));

        if (operator.isNormalized())
            return analyzerOf(analyze(indexContext.getAnalyzerFactory(), queriedValue));

        if (operator == Operator.TOKEN_FUZZY)
            return analyzerOf(Collections.singletonList(normalizeFuzzyTerm(operator, queriedValue)));

        if (operator.isAnalyzerMatch() && PhraseQuery.isPhrase(indexContext, queriedValue))
            return Optional.of(new PhraseQuery(indexContext, queriedValue));

        return getAnalyzer(queriedValue);
    }

    /**
     * @param queriedTokens the analyzed queried value, memoized so we don't have to re-analyze it for every evaluated
     * column value
     */
    private Optional<Analyzer> analyzerOf(List<ByteBuffer> queriedTokens)
    {
        return Optional.of(new Analyzer() {
            @Override
            public List<ByteBuffer> indexedTokens(ByteBuffer value)
            {
                return analyze(indexContext.getAnalyzerFactory().forValues(), value);
            }

            @Override
            public List<ByteBuffer> queriedTokens()
            {
                return queriedTokens;
            }
        });
    }

    private ByteBuffer normalizeFuzzyTerm(Operator operator, ByteBuffer value)
    {
        AbstractAnalyzer analyzer = indexContext.getQueryAnalyzerFactory().create();
        ByteBuffer term = null;
        try
        {
            analyzer.reset(LikePatterns.fuzzyTerm(value));
            if (analyzer.hasNext())
                term = analyzer.nextNormalized();
            if (term == null || !term.hasRemaining() || analyzer.hasNext())
                throw new InvalidRequestException(operator + " requires a single analyzed term");
        }
        finally
        {
            analyzer.end();
        }
        return LikePatterns.fuzzyValue(operator, term, LikePatterns.maxEdits(value), indexContext.getColumnName());
    }

    private static List<ByteBuffer> analyze(AbstractAnalyzer.AnalyzerFactory factory, ByteBuffer value)
    {
        if (value == null)
            return null;

        List<ByteBuffer> tokens = new ArrayList<>();
        AbstractAnalyzer analyzer = factory.create();
        try
        {
            analyzer.reset(value.duplicate());
            while (analyzer.hasNext())
                tokens.add(analyzer.next());
        }
        finally
        {
            analyzer.end();
        }
        return tokens;
    }

    @Override
    public RowFilter getPostIndexQueryFilter(RowFilter filter)
    {
        // it should be executed from the SAI query plan, this is only used by the singleton index query plan
        throw new UnsupportedOperationException();
    }

    @Override
    public void validate(ReadCommand command) throws InvalidRequestException
    {
        var indexQueryPlan = command.indexQueryPlan();
        if (indexQueryPlan == null)
            return;

        indexContext.validateEmptyValues(command.rowFilter().root);
        if (!indexQueryPlan.isTopK())
            return;

        // to avoid overflow HNSW internal data structure and avoid OOM when filtering top-k
        if (command.limits().isUnlimited() || command.limits().count() > MAX_TOP_K)
            throw new InvalidRequestException(String.format("SAI based ORDER BY clause requires a LIMIT that is not greater than %s. LIMIT was %s",
                                                            MAX_TOP_K, command.limits().isUnlimited() ? "NO LIMIT" : command.limits().count()));

        indexContext.validate(command.rowFilter());
    }

    @Override
    public long getEstimatedResultRows()
    {
        // This is temporary (until proper QueryPlan is integrated into Cassandra)
        // and allows us to prioritize storage-attached indexes if any in the query since they
        // are going to be more efficient, to query and intersect, than built-in indexes.
        // See CNDB-14764 for details.
        // Please remember to update StorageAttachedIndexQueryPlan#getEstimatedResultRows() when changing this.
        return Long.MIN_VALUE;
    }

    @Override
    public boolean isQueryable(Status status)
    {
        return !CassandraRelevantProperties.SAI_INDEX_READS_DISABLED.getBoolean()
            && (status == Status.BUILD_SUCCEEDED || status == Status.UNKNOWN);
    }

    /**
     * Refuses the rows and deletions of rows that an index can't tell from others by the byte-comparable form of their
     * clustering, see {@link TypeUtil#hasEmptyFieldEncodedAsNull}.
     */
    public static void validateClusterings(PartitionUpdate update, String indexName)
    {
        ClusteringComparator comparator = update.metadata().comparator;
        if (comparator.size() == 0)
            return;

        for (Row row : update.rows())
        {
            if (TypeUtil.hasEmptyFieldEncodedAsNull(comparator, row.clustering()))
                throw new InvalidRequestException(String.format(EMPTY_CLUSTERING_FIELD_ERROR, indexName));
        }
    }

    @Override
    public void validate(PartitionUpdate update, ClientState state) throws InvalidRequestException
    {
        validateClusterings(update, indexContext.getIndexName());

        if (!VALIDATE_TERMS_AT_COORDINATOR)
            return;

        ColumnMetadata column = indexContext.getDefinition();
        // the rows of the update have no cells of the regular and static columns it doesn't have
        if (!column.isPrimaryKeyColumn() && !update.columns().contains(column))
            return;

        DecoratedKey key = update.partitionKey();
        Boolean validateMaxTermSize = IndexContext.validateMaxTermSizeAtCoordinator();
        if (column.isPartitionKey())
        {
            // the same term for every row, and indexed with the static row too, if it has live data
            Row row = Iterables.getFirst(update.rows(), null);
            if (row == null && update.staticRow().hasLiveData(FBUtilities.nowInSeconds(), false))
                row = update.staticRow();
            if (row != null)
                indexContext.validate(key, row, state, validateMaxTermSize);
        }
        else if (column.isStatic())
        {
            Row staticRow = update.staticRow();
            if (!staticRow.isEmpty())
                indexContext.validate(key, staticRow, state, validateMaxTermSize);
        }
        else
        {
            for (Row row : update.rows())
                indexContext.validate(key, row, state, validateMaxTermSize);
        }
    }


    @Override
    public int getFlushPeriodInMs()
    {
        return indexContext.isVector()
               ? CassandraRelevantProperties.SAI_VECTOR_FLUSH_PERIOD_IN_MILLIS.getInt()
               : CassandraRelevantProperties.SAI_NON_VECTOR_FLUSH_PERIOD_IN_MILLIS.getInt();
    }

    /**
     * This method is called by the startup tasks to find SSTables that don't have indexes. The method is
     * synchronized so that the view is unchanged between validation and the selection of non-indexed SSTables.
     *
     * @return a list SSTables without attached indexes
     */
    private synchronized List<SSTableReader> findNonIndexedSSTables(ColumnFamilyStore baseCfs, StorageAttachedIndexGroup group, boolean validate)
    {
        Set<SSTableReader> sstables = baseCfs.getLiveSSTables();

        // Initialize the SSTable indexes w/ valid existing components...
        assert group != null : "Missing index group on " + baseCfs.name;
        group.onSSTableChanged(Collections.emptyList(), sstables, Collections.singleton(this), validate);

        // ...then identify and rebuild the SSTable indexes that are missing.
        List<SSTableReader> nonIndexed = new ArrayList<>();
        View view = indexContext.getView();

        for (SSTableReader sstable : sstables)
        {
            // An SSTable is considered not indexed if:
            //   1. The current view does not contain the SSTable
            //   2. The SSTable is not marked compacted
            //   3. The column index does not have a completion marker
            if (!view.containsSSTableIndex(sstable.descriptor)
                && !sstable.isMarkedCompacted()
                && !IndexDescriptor.isIndexBuildCompleteOnDisk(sstable, indexContext))
            {
                nonIndexed.add(sstable);
            }
        }

        return nonIndexed;
    }

    private class UpdateIndexer extends IndexerAdapter
    {
        private final DecoratedKey key;
        private final Memtable mt;
        private final WriteContext writeContext;

        UpdateIndexer(DecoratedKey key, Memtable mt, WriteContext writeContext)
        {
            this.key = key;
            this.mt = mt;
            this.writeContext = writeContext;
        }

        @Override
        public void insertRow(Row row)
        {
            indexContext.index(key, row, mt, CassandraWriteContext.fromContext(writeContext).getGroup());
        }

        @Override
        public void updateRow(Row oldRow, Row newRow)
        {
            indexContext.update(key, oldRow, newRow, mt, CassandraWriteContext.fromContext(writeContext).getGroup());
        }

        @Override
        public void removeRowData(Row oldRowData)
        {
            indexContext.removeRowData(key, oldRowData, mt, CassandraWriteContext.fromContext(writeContext).getGroup());
        }

        @Override
        public void partitionDelete(DeletionTime deletionTime)
        {
            // Initialize the memtable index to ensure proper SAI views of the data
            indexContext.initializeMemtableIndex(mt).markCoveringDeletion();
        }

        @Override
        public void rangeTombstone(RangeTombstone tombstone)
        {
            // Initialize the memtable index to ensure proper SAI views of the data
            indexContext.initializeMemtableIndex(mt).markCoveringDeletion();
        }

        @Override
        public void removeRow(Row row)
        {
            // Initialize the memtable index to ensure proper SAI views of the data
            indexContext.initializeMemtableIndex(mt);
        }
    }

    protected static abstract class IndexerAdapter implements Indexer
    {
        @Override
        public void begin() { }

        @Override
        public void finish() { }
    }

    @Override
    public Searcher searcherFor(ReadCommand command) throws InvalidRequestException
    {
        // searchers should be created from the query plan, this is only used by the singleton index query plan
        throw new UnsupportedOperationException();
    }

    @Override
    public SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker)
    {
        throw new UnsupportedOperationException("Storage-attached index flush observers should never be created directly.");
    }

    @Override
    public Indexer indexerFor(DecoratedKey key,
                              RegularAndStaticColumns columns,
                              long nowInSec,
                              WriteContext writeContext,
                              IndexTransaction.Type transactionType,
                              Memtable memtable)
    {
        if (transactionType == IndexTransaction.Type.UPDATE)
        {
            return new UpdateIndexer(key, memtable, writeContext);
        }

        // we are only interested in the data from Memtable
        // everything else is going to be handled by SSTableWriter observers
        return null;
    }

    @Override
    public IndexBuildingSupport getBuildTaskSupport()
    {
        return INDEX_BUILDER_SUPPORT;
    }

    public IndexContext getIndexContext()
    {
        return indexContext;
    }

    @Override
    public String columnName()
    {
        return indexContext.getColumnName();
    }

    @Override
    public Boolean isString()
    {
        return indexContext.isLiteral();
    }

    @Override
    public String analyzer()
    {
        return indexContext.getAnalyzerFactory().toString();
    }

    @Override
    public Long sharedDiskSize()
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
        return group == null ? null : group.diskUsage();
    }

    @Override
    public List<SSTableState> sstables()
    {
        List<SSTableState> states = new ArrayList<>();
        Set<SSTableReader> live = baseCfs.getLiveSSTables();
        View view = indexContext.getView();
        for (SSTableIndex index : view)
        {
            // the live sstables have the result of the compaction already
            if (index.getSSTable().isMarkedCompacted())
                continue;
            states.add(SSTableState.ready(index.getSSTable(), index.getVersion().toString(), index.getRowCount(), index.minSSTableRowId(), index.maxSSTableRowId(),
                                          index::sizeOfPerSSTableComponents, index::sizeOfPerColumnComponents));
        }
        for (SSTableReader sstable : indexContext.sstablesWithoutIndex(live, view))
            states.add(SSTableState.without(sstable, SSTableStatus.MISSING));
        return states;
    }

    @Override
    public String toString()
    {
        return String.format("%s.%s.%s", baseCfs.keyspace.getName(), baseCfs.name, config == null ? "?" : config.name);
    }

    /**
     * Removes this index from the {@link SecondaryIndexManager}'s set of queryable indexes.
     *
     * This usually happens in response to an index writing failure from {@link StorageAttachedIndexWriter}.
     */
    public void makeIndexNonQueryable()
    {
        baseCfs.indexManager.makeIndexNonQueryable(this, Status.BUILD_FAILED);
        logger.warn(indexContext.logMessage("Storage-attached index is no longer queryable. Please restart this node to repair it."));
    }

    /**
     * Serializes the discarding of the components of an index name ({@link #onAddedToExistingTable}) with the deletion
     * of the files of a dropped index once its last reader is released ({@link SSTableIndex#release}) or under its
     * stream/rebuild reservation ({@link StorageAttachedIndexGroup#deleteFilesWhenNotStreamed}): both go by file names,
     * which an index created again with the same name reuses.
     */
    public static final Object SAME_NAME_FILES_LOCK = new Object();

    /**
     * Whether the table has a storage-attached index of the provided name.
     */
    static boolean hasStorageAttachedIndexNamed(TableMetadata metadata, String name)
    {
        return metadata.indexes.get(name)
                               .map(index -> isStorageAttachedIndexClass(index.getIndexClassName()))
                               .orElse(false);
    }

    public static boolean isStorageAttachedIndexClass(String className)
    {
        // Subclasses are storage-attached indexes too, e.g. they run StorageAttachedIndex#onAddedToExistingTable. A
        // class that can't be found isn't taken for one.
        try
        {
            FBUtilities.classForNameWithoutInitialization(className, "Index", StorageAttachedIndex.class);
            return true;
        }
        catch (ConfigurationException | LinkageError e)
        {
            return false;
        }
    }

    public static final String EMPTY_CLUSTERING_FIELD_ROW_ERROR =
    "Cannot index the row %s: its clustering has an empty value, such as blobAsInt(0x), in a tuple or UDT field of " +
    "a type that orders it like a null value, and storage-attached indexes cannot order it with the rows that have " +
    "a null value there";

    public static final String QUERY_VALUE_TOO_LARGE_ERROR_MESSAGE =
    "%s of column %s is too large to be sent to the replicas: %d bytes, the maximum is %d bytes.";

    /**
     * The largest first component of a {@link CompositeType} value, such as the map key of an entries index term: a
     * component length is an unsigned short, and 0xFFFF is reserved for the first one (the static prefix).
     */
    public static final int MAX_COMPOSITE_FIRST_COMPONENT_SIZE = FBUtilities.MAX_UNSIGNED_SHORT - 1;

    /** How many times the initial build of an index builds the sstables it missed, see buildSSTablesMissedByInitialBuild. */
    public static final int MAX_BUILDS_OF_MISSED_SSTABLES = 10;

    /**
     * @param loadAll loads the index of every live SSTable, and returns whether every one of them has a valid index
     * @return whether an index attached to the SSTables of the table needs no initial build, see
     * {@link #tryMarkQueryableWithoutInitialBuild}
     */
    public static boolean isCompleteAtStart(ColumnFamilyStore cfs, Supplier<Boolean> loadAll)
    {
        for (Memtable memtable : cfs.getTracker().getView().getAllMemtables())
        {
            if (!memtable.isClean())
                return false;
        }

        // If SSTables are being added without the index's components (streamed or imported), leave it to the initial
        // build, which selects them once added
        if (!Boolean.TRUE.equals(loadAll.get()))
            return false;

        // CNDB may want the index to stay non-queryable after the initial build.
        return IndexBuildDecider.instance.isIndexQueryableAfterInitialBuild(cfs);
    }
}
