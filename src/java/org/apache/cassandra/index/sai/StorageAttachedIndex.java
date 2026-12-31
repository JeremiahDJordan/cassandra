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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Predicate;
import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.Sets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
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
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowPurger;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.LocalPartitioner;
import org.apache.cassandra.dht.OrderPreservingPartitioner;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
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
import org.apache.cassandra.index.sai.analyzer.PhraseQuery;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.ComponentsBuildId;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDefinitionDigest;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.geo.GeoText;
import org.apache.cassandra.index.sai.plan.Operation;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.index.sai.view.View;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.SSTableWatcher;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableStreamRebuildState;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.FutureCombiner;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.cassandra.utils.concurrent.Refs;

import static org.apache.cassandra.config.CassandraRelevantProperties.RANGE_READ_ENDPOINT_GROUPING_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_DEFERRED_GRAPH_INSERT_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VALIDATE_TERMS_AT_COORDINATOR;
import static org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig.MAX_TOP_K;

public class StorageAttachedIndex implements AttachedIndex
{
    public static final String NAME = "sai";
    // JA and earlier builds can announce the same messaging version. They ignore this padding state.
    public static final ApplicationState POSITIONS_STATE = ApplicationState.X9;
    public static final String QUERY_VALUE_TOO_LARGE_ERROR_MESSAGE =
    "%s of column %s is too large to be sent to the replicas: %d bytes, the maximum is %d bytes.";
    public static final String MAP_ENTRY_TOO_LARGE_ERROR_MESSAGE =
    "%s of column %s is too large: %d bytes, the maximum is %d bytes.";
    public static final String MAP_KEY_TOO_LARGE_FOR_ENTRIES_INDEX_ERROR_MESSAGE =
    "%s of column %s is too large for its entries index: %d bytes, the maximum is %d bytes.";
    /**
     * The largest first component of a {@link CompositeType} value, such as the map key of an entries index term: a
     * component length is an unsigned short, and 0xFFFF is reserved for the first one (the static prefix).
     */
    public static final int MAX_COMPOSITE_FIRST_COMPONENT_SIZE = FBUtilities.MAX_UNSIGNED_SHORT - 1;
    public static final String DROPPED_INDEX_STILL_BUILDING_MESSAGE =
    "Cannot create index %s while a build of a dropped index of the same name is still running on this node; retry once it has stopped";
    public static final String VECTOR_NON_FLOAT_ERROR = "SAI ANN indexes are only allowed on vector columns with float elements";
    public static final String VECTOR_ELEMENTS_ERROR = "Cannot create %s() index on column %s, whose %s are vectors";
    public static final String EMPTY_CLUSTERING_FIELD_ERROR =
    "Cannot write a row whose clustering has an empty value, such as blobAsInt(0x), in a tuple or UDT field of a " +
    "type that orders it like a null value, to a table with storage-attached index %s: use null instead, or a range " +
    "deletion to delete such a row";
    public static final String EMPTY_CLUSTERING_FIELD_ROW_ERROR =
    "Cannot index the row %s: its clustering has an empty value, such as blobAsInt(0x), in a tuple or UDT field of " +
    "a type that orders it like a null value, and storage-attached indexes cannot order it with the rows that have " +
    "a null value there";
    public static final String BLOB_INDEX_UNSUPPORTED_BY_NODES_MESSAGE =
    "Cannot create a storage-attached index on the blob values of column %s while there are nodes on a messaging " +
    "version below DS 22 (5.0.10): nodes %s don't support it";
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
    private static final boolean ENDPOINT_GROUPING_ENABLED = RANGE_READ_ENDPOINT_GROUPING_ENABLED.getBoolean();
    private static final boolean DEFERRED_VECTOR_GRAPH_INSERTS = SAI_VECTOR_DEFERRED_GRAPH_INSERT_ENABLED.getBoolean();

    private static class StorageAttachedIndexBuildingSupport implements IndexBuildingSupport
    {
        /** Maximum number of blocked sstable names to log when a rebuild is rejected, to keep the message bounded. */
        private static final int MAX_LOGGED_SSTABLES = 16;

        /** Reserves the stream rebuild status of every returned sstable; the builders created by the caller release it. */
        public NavigableMap<SSTableReader, Set<StorageAttachedIndex>> prepareSSTablesToBuild(StorageAttachedIndexGroup group,
                                                       Set<Index> indexes,
                                                       Collection<SSTableReader> sstablesToRebuild,
                                                       boolean isFullRebuild)
        {
            NavigableMap<SSTableReader, Set<StorageAttachedIndex>> sstables = new TreeMap<>(SSTableReader.idComparator);

            // First resolve, without mutating anything, which SSTables each index will rebuild.
            Map<StorageAttachedIndex, Collection<SSTableReader>> targets = new LinkedHashMap<>();
            indexes.stream()
                   .filter((i) -> i instanceof StorageAttachedIndex)
                   .forEach((i) ->
                            {
                                StorageAttachedIndex sai = (StorageAttachedIndex) i;
                                IndexContext indexContext = ((StorageAttachedIndex) i).getIndexContext();

                                // If this is not a full manual index rebuild we can skip SSTables that already have an
                                // attached index. Otherwise, we override any pre-existent index.
                                // A compaction result opened early is still being written, with its index
                                // components, by the compaction, which adds it when it completes: never build it.
                                Collection<SSTableReader> ss = new ArrayList<>();
                                for (SSTableReader s : sstablesToRebuild)
                                {
                                    if (s.openReason != SSTableReader.OpenReason.EARLY)
                                        ss.add(s);
                                }
                                if (!isFullRebuild)
                                {
                                    ss = ss.stream()
                                           .filter(s -> !IndexDescriptor.isIndexBuildCompleteOnDisk(s, indexContext))
                                           .collect(Collectors.toList());
                                }

                                targets.put(sai, ss);
                            });

            // Reserve the per-sstable rebuild status for every unique target sstable BEFORE preparing (and possibly
            // deleting) any index components. A zero-copy stream reserves the same status when its outgoing file is
            // constructed, so this ensures a rebuild cannot delete/rewrite SAI components underneath an in-flight
            // stream. The returned builder(s) own these reservations and release them when they finish.
            Set<SSTableReader> reserved = new LinkedHashSet<>();
            for (Collection<SSTableReader> ss : targets.values())
            {
                for (SSTableReader sstable : ss)
                {
                    if (reserved.contains(sstable))
                        continue;
                    if (sstable.streamRebuildState().tryBeginRebuild())
                    {
                        reserved.add(sstable);
                    }
                    else
                    {
                        reserved.forEach(s -> s.streamRebuildState().endRebuild());

                        // For debugging, list the SSTables that are blocking this rebuild because they are not in a
                        // NORMAL state. Either a zero-copy stream is in flight, or another build holds them, such as
                        // the other builders of a rebuild that has just failed, which go on after it has returned.
                        // Whatever held the SSTable may have let go of it since, so the states are read once, after
                        // the failed reservation. Cap the list so the message stays bounded.
                        Map<SSTableReader, SSTableStreamRebuildState.State> blocked = new LinkedHashMap<>();
                        Set<SSTableReader> seen = new HashSet<>();
                        for (Collection<SSTableReader> targetSSTables : targets.values())
                        {
                            for (SSTableReader s : targetSSTables)
                            {
                                if (!seen.add(s))
                                    continue;
                                SSTableStreamRebuildState.State state = s.streamRebuildState().state();
                                if (state != SSTableStreamRebuildState.State.NORMAL)
                                    blocked.put(s, state);
                            }
                        }
                        String reason;
                        if (blocked.containsValue(SSTableStreamRebuildState.State.ZCS_STREAMING))
                            reason = "Cannot build SAI index while entire SSTable streaming is in progress. ";
                        else if (!blocked.isEmpty())
                            reason = "Cannot build SAI index while another index build holds some of its SSTables (e.g. the " +
                                     "builders of a rebuild that has just failed, which go on for a while after it has " +
                                     "returned). Retry once it is done. ";
                        else
                            reason = "Cannot build SAI index: an entire SSTable stream or another index build held one of its " +
                                     "SSTables until just now. Retry. ";
                        StringJoiner blockedSSTables = new StringJoiner(", ");
                        int listed = 0;
                        for (Map.Entry<SSTableReader, SSTableStreamRebuildState.State> e : blocked.entrySet())
                        {
                            if (listed++ == MAX_LOGGED_SSTABLES)
                                break;
                            blockedSSTables.add(e.getKey().descriptor + " (" + e.getValue() + ')');
                        }
                        throw new RuntimeException(reason + String.format("Couldn't reserve %s.", sstable.descriptor) +
                                                   (blocked.isEmpty() ? "" : String.format(" Blocked sstable(s) (up to %d shown): %s",
                                                                                           MAX_LOGGED_SSTABLES, blockedSSTables)));
                    }
                }
            }

            // Now it is safe to prepare the index views/components and assemble the build map.
            try
            {
                targets.forEach((sai, ss) ->
                                {
                                    // A truncation can have made the index queryable since the rebuild started
                                    if (isFullRebuild && group.table().indexManager.isIndexQueryable(sai))
                                        group.table().indexManager.makeIndexNonQueryable(sai, Status.FULL_REBUILD_STARTED);
                                    group.prepareIndexSSTablesForRebuild(ss, sai);

                                    ss.forEach((sstable) ->
                                               {
                                                   Set<StorageAttachedIndex> toBuild = sstables.get(sstable);
                                                   if (toBuild == null) sstables.put(sstable, (toBuild = new HashSet<>()));
                                                   toBuild.add(sai);
                                               });
                                });
            }
            catch (RuntimeException | Error e)
            {
                reserved.forEach(s -> s.streamRebuildState().endRebuild());
                throw e;
            }

            return sstables;
        }

        @Override
        public SecondaryIndexBuilder getIndexBuildTask(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstablesToRebuild, boolean isFullRebuild)
        {
            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
            NavigableMap<SSTableReader, Set<StorageAttachedIndex>> sstables = prepareSSTablesToBuild(group, indexes, sstablesToRebuild, isFullRebuild);
            // the builder owns (and releases) the stream rebuild status reserved by prepareSSTablesToBuild
            return new StorageAttachedIndexBuilder(group, sstables, isFullRebuild, false, true);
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
                SortedMap<SSTableReader, Set<StorageAttachedIndex>> current = new TreeMap<>(SSTableReader.idComparator);
                group.forEach(sstable -> current.put(sstable, sstables.get(sstable)));

                // each builder owns (and releases) the stream rebuild status reserved by prepareSSTablesToBuild for
                // its own subset of the sstables; the groups partition the reserved sstables
                builders.add(new StorageAttachedIndexBuilder(indexGroup, current, isFullRebuild, false, true));
            }

            // the last builder of a full rebuild checks that the rebuilt indexes have every live sstable in their views
            if (isFullRebuild && !builders.isEmpty())
            {
                Set<StorageAttachedIndex> rebuilt = new HashSet<>();
                for (Index index : indexes)
                {
                    if (index instanceof StorageAttachedIndex)
                        rebuilt.add((StorageAttachedIndex) index);
                }
                StorageAttachedIndexBuilder.FullRebuild fullRebuild =
                    new StorageAttachedIndexBuilder.FullRebuild(indexGroup, rebuilt, builders.size());
                builders.forEach(builder -> ((StorageAttachedIndexBuilder) builder).partOf(fullRebuild));
            }

            logger.info("Creating {} parallel index builds over {} total sstables for {}...", builders.size(), sstables.size(), cfs.metadata());

            return builders;
        }
    }

    // Used to build indexes on newly added SSTables:
    private static final StorageAttachedIndexBuildingSupport INDEX_BUILDER_SUPPORT = new StorageAttachedIndexBuildingSupport();

    /**
     * Serializes the discarding of the components of an index name ({@link #onAddedToExistingTable}) with the deletion
     * of the files of a dropped index once its last reader is released ({@link SSTableIndex#release}) or under its
     * stream/rebuild reservation ({@link StorageAttachedIndexGroup#deleteFilesWhenNotStreamed}): both go by file names,
     * which an index created again with the same name reuses.
     */
    public static final Object SAME_NAME_FILES_LOCK = new Object();

    /** How many times the initial build of an index builds the sstables it missed, see buildSSTablesMissedByInitialBuild. */
    public static final int MAX_BUILDS_OF_MISSED_SSTABLES = 10;

    /**
     * The compactions that the initial build of an index stops, and waits for, before it selects the sstables to build:
     * those that rewrite sstables, with writers that may have been created without the index. Major compactions aren't
     * in {@link OperationType#REWRITES_SSTABLES}, which other code uses.
     */
    private static final Predicate<OperationType> COMPACTIONS_STOPPED_BY_INITIAL_BUILD =
        type -> OperationType.REWRITES_SSTABLES.apply(type) || type == OperationType.MAJOR_COMPACTION;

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
                                                                        CQL3Type.Native.VARINT, CQL3Type.Native.DECIMAL, CQL3Type.Native.BOOLEAN,
                                                                        CQL3Type.Native.BLOB);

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

    // Why this index must not be built and made queryable, if it must not: components of its name that it must not use
    // may be left on disk (see onAddedToExistingTable). Only the initialization task, which SecondaryIndexManager runs
    // once per instance, and the pre-join and truncate tasks read it. It is never cleared: a rebuild (nodetool
    // rebuild_index) doesn't read it, and builds every SSTable from the data, deleting the files of the index's names
    // first.
    private volatile String cannotBuildReason = null;

    // set for an index added to an existing table until its initial build is over (see onAddedToExistingTable)
    private volatile boolean addedToExistingTable = false;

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

    /**
     * Rejects the creation of an index on vectors that SAI can't search: the elements, keys or values of a collection
     * of vectors ({@link #VECTOR_ELEMENTS_ERROR}), and vectors whose elements aren't floats
     * ({@link #VECTOR_NON_FLOAT_ERROR}), which only exist with {@code -Dcassandra.float_only_vectors=false}. Only checked
     * when the index is created, so that an index created on such a column by an earlier version keeps working and
     * doesn't block schema changes.
     */
    public static void validateVectorTarget(ColumnMetadata column, IndexTarget.Type target)
    {
        AbstractType<?> type = TypeUtil.cellValueType(column, target);
        if (!type.isVector())
            return;
        if (column.type.unwrap().isCollection())
            throw new InvalidRequestException(String.format(VECTOR_ELEMENTS_ERROR, target, column, target));
        if (!(((VectorType<?>) type).elementType instanceof FloatType))
            throw new InvalidRequestException(VECTOR_NON_FLOAT_ERROR);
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
     * Rejects an index on blob values (CASSANDRA-20012), on geometric types, with an analyzer on the entries of a map or
     * with the compression or positions option while some node of the cluster may not be able to build it (see
     * {@link DataStaxFeatureSupport}), or when creating an index on geometric types or with compression or positions in a
     * compatibility mode that still allows rolling back to an earlier release.
     * Frozen ({@code FULL}) indexes of blobs are not affected by the blob check. Only checked when the index is
     * created, so an existing index does not block other schema changes.
     */
    public static void validateSupportedByAllNodes(TableMetadata table, IndexMetadata index)
    {
        Pair<ColumnMetadata, IndexTarget.Type> target = TargetParser.parse(table, index);
        if (target == null)
            return;

        AbstractType<?> type = TypeUtil.indexedType(target.left, target.right, index.options);
        boolean hasBlobTerms = indexesBlobTerms(type);
        boolean hasCompression = index.options.containsKey(IndexWriterConfig.COMPRESSION);
        boolean hasPositionsOption = index.options.containsKey(IndexWriterConfig.POSITIONS);
        boolean isAnalyzedMapEntries = IndexContext.isAnalyzedMapEntries(type, index.options);
        boolean isGeo = TypeUtil.isGeo(type);
        if (!hasBlobTerms && !hasCompression && !hasPositionsOption && !isAnalyzedMapEntries && !isGeo)
            return;

        boolean positions = Boolean.parseBoolean(index.options.get(IndexWriterConfig.POSITIONS));
        if (hasPositionsOption)
        {
            StorageCompatibilityMode mode = StorageCompatibilityMode.onDisk();
            if (mode.isBefore(5) || mode == StorageCompatibilityMode.CASSANDRA_5)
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
            if (mode.isBefore(5) || mode == StorageCompatibilityMode.CASSANDRA_5)
                throw new InvalidRequestException(String.format(GEO_INDEX_UNSUPPORTED_IN_COMPATIBILITY_MODE_MESSAGE, target.left.name, mode));
        }

        if (hasCompression)
        {
            StorageCompatibilityMode mode = StorageCompatibilityMode.onDisk();
            if (mode.isBefore(5) || mode == StorageCompatibilityMode.CASSANDRA_5)
                throw new InvalidRequestException(String.format(COMPRESSION_OPTION_UNSUPPORTED_IN_COMPATIBILITY_MODE_MESSAGE, mode));
        }

        // A node that is down gets the schema when it comes back, so a node whose version isn't known counts even when
        // it's down.
        Set<InetAddressAndPort> nodes = DataStaxFeatureSupport.nodesOfSchemaChange(table.keyspace);
        if (hasPositionsOption)
        {
            InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
            Set<InetAddressAndPort> unsupported = new HashSet<>();
            if (!MessagingService.supportsDataStax23Features(MessagingService.featureVersion()))
                unsupported.add(local);
            if (DatabaseDescriptor.getNewFeaturePeerVersionCheck() != Config.NewFeaturePeerVersionCheck.none)
            {
                for (InetAddressAndPort node : nodes)
                {
                    if (node.equals(local))
                        continue;
                    EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(node);
                    VersionedValue support = state == null ? null : state.getApplicationState(POSITIONS_STATE);
                    if (support == null || (positions && !"ja".equals(support.value)))
                        unsupported.add(node);
                }
            }
            if (!unsupported.isEmpty())
                throw new InvalidRequestException(String.format(positions ? POSITIONS_UNSUPPORTED_BY_NODES_MESSAGE : POSITIONS_OPTION_UNSUPPORTED_BY_NODES_MESSAGE,
                                                                target.left.name, unsupported));
        }

        if (hasBlobTerms)
        {
            Set<InetAddressAndPort> unsupported = DataStaxFeatureSupport.nodesNotSupporting(nodes, MessagingService::isDataStax22OrLater);
            if (!unsupported.isEmpty())
                throw new InvalidRequestException(String.format(BLOB_INDEX_UNSUPPORTED_BY_NODES_MESSAGE, target.left.name, unsupported));
        }

        if (hasCompression)
        {
            Set<InetAddressAndPort> unsupported = DataStaxFeatureSupport.nodesNotSupporting(nodes, MessagingService::supportsDataStax23Features);
            if (!unsupported.isEmpty())
                throw new InvalidRequestException(String.format(COMPRESSION_OPTION_UNSUPPORTED_BY_NODES_MESSAGE, target.left.name, unsupported));
        }

        if (isAnalyzedMapEntries)
        {
            Set<InetAddressAndPort> unsupported =
                DataStaxFeatureSupport.nodesNotSupporting(nodes, MessagingService::supportsDataStax23Features);
            if (!unsupported.isEmpty())
                throw new InvalidRequestException(String.format(MAP_ENTRIES_ANALYZER_UNSUPPORTED_BY_NODES_MESSAGE,
                                                                target.left.name, unsupported));
        }

        if (isGeo)
        {
            Set<InetAddressAndPort> unsupported =
                DataStaxFeatureSupport.nodesNotSupporting(nodes, MessagingService::supportsDataStax23Features);
            if (!unsupported.isEmpty())
                throw new InvalidRequestException(String.format(GEO_INDEX_UNSUPPORTED_BY_NODES_MESSAGE, target.left.name, unsupported));
        }
    }

    /**
     * Whether an index on values of the given type has blob terms, i.e. the type is blob or a composite (map entries)
     * with a blob component.
     */
    public static boolean indexesBlobTerms(AbstractType<?> type)
    {
        if (TypeUtil.isBytes(type))
            return true;
        if (TypeUtil.isComposite(type))
        {
            for (AbstractType<?> subType : type.subTypes())
            {
                if (TypeUtil.isBytes(subType))
                    return true;
            }
        }
        return false;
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

        // Blob values can't be analyzed, alone or in map entries, whose keys aren't analyzed. Unlike the other non-string
        // types, whose index_analyzer is ignored with a warning, reject any analyzer option, query_analyzer included: blob
        // indexes are new (CASSANDRA-20012), so no existing index has one.
        if (indexesBlobTerms(type)
            && !AbstractAnalyzer.isAnalyzableMapEntry(type)
            && (AbstractAnalyzer.isAnalyzed(options) || options.containsKey(LuceneAnalyzer.QUERY_ANALYZER)))
            throw new InvalidRequestException("CQL type " + CQL3Type.Native.BLOB + " cannot be analyzed.");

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
            long maxVectorTermSize = IndexContext.maxVectorTermSize();
            if (type.isValueLengthFixed() && maxVectorTermSize < type.valueLengthIfFixed())
            {
                AbstractType<?> elementType = ((VectorType<?>) type).elementType;
                var error = String.format("Vector index created with %s will produce terms of %s, " +
                                          "exceeding the max vector term size of %s. " +
                                          "That sets an implicit limit of %d dimensions for %s vectors.",
                                          type.asCQL3Type(),
                                          FBUtilities.prettyPrintMemory(type.valueLengthIfFixed()),
                                          FBUtilities.prettyPrintMemory(maxVectorTermSize),
                                          maxVectorTermSize / elementType.valueLengthIfFixed(),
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
     * Refuses a new vector index that the selected SAI version can't write. Don't use this for an existing index, because
     * {@link Version#forTable} picks a newer version for its table.
     */
    public static void validateSelectedVersion(IndexMetadata index, TableMetadata table)
    {
        if (!StorageAttachedIndex.class.getName().equals(index.getIndexClassName()))
            return;

        // Apache Cassandra's format, which has vectors, is written whatever version is selected
        if (Version.writesApacheFormat())
            return;

        Pair<ColumnMetadata, IndexTarget.Type> target = TargetParser.parse(table, index);
        Version selected = Version.current(table.keyspace);
        AbstractType<?> type = TypeUtil.cellValueType(target.left, target.right);
        // the table writes the version that a geo index needs, whatever the one selected
        if (type.isVector() && !selected.canWrite(type))
            throw new InvalidRequestException(vectorUnsupportedBySelectedVersionError(selected, type));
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

    /**
     * Rejects the creation of an index while a build of a dropped SAI index of the same name on the table is still
     * running on this node, as it writes files of the names the new index uses. The other nodes aren't checked.
     */
    public static void validateNoBuildOfDroppedIndex(TableMetadata table, String indexName)
    {
        if (StorageAttachedIndexBuilder.isBuildingDroppedIndex(table.id, indexName))
            throw new InvalidRequestException(String.format(DROPPED_INDEX_STILL_BUILDING_MESSAGE, indexName));
    }

    /**
     * Whether the table has a storage-attached index of the provided name.
     */
    static boolean hasStorageAttachedIndexNamed(TableMetadata metadata, String name)
    {
        return metadata.indexes.get(name)
                               .map(index -> isStorageAttachedIndexClass(index.getIndexClassName()))
                               .orElse(false);
    }

    /**
     * Discards the per-index components named after this index that are already on disk for the table's SSTables and
     * weren't built for its definition, so that it is built from the data: in particular, components written before
     * their completion marker carried the definition of their index (see {@link IndexDefinitionDigest}) don't say which
     * index they were written for (e.g. a dropped index of the same name). They are found from the TOC and from the
     * files on disk, and deleted right away, even while a stream or a rebuild holds the SSTable, as the build of this
     * index would append to them (an entire-SSTable stream sending them fails). If a completion marker of them is still
     * on disk afterwards, the initial build of this index fails rather than use them.
     * <p>
     * The components Apache Cassandra wrote for an index of this name are discarded the same way (see
     * {@link StorageAttachedIndexGroup#discardApacheIndexComponents}).
     */
    @Override
    public void onAddedToExistingTable()
    {
        addedToExistingTable = true;
        synchronized (SAME_NAME_FILES_LOCK)
        {
            // The live SSTables, and the sources a running compaction has written out of the live set: it restores them
            // if it is stopped. The instances of the canonical set first, as those are the ones it restores.
            Set<SSTableReader> sstables = Sets.newHashSet(baseCfs.getSSTables(SSTableSet.CANONICAL));
            sstables.addAll(baseCfs.getLiveSSTables());
            Map<SSTableReader, Set<String>> filesOnDisk;
            try
            {
                filesOnDisk = Objects.requireNonNull(SSTableWatcher.instance.listSAIComponentFiles(sstables),
                                                     "SSTableWatcher#listSAIComponentFiles returned null");
            }
            catch (Throwable t)
            {
                // Files of the name that the TOC doesn't list may be left: don't build over them
                JVMStabilityInspector.inspectThrowable(t);
                logger.error(indexContext.logMessage("Could not list the SAI files of the table's SSTables, " +
                                                     "to find the components of an index of the same name. " +
                                                     "This index won't be built on this node until it is rebuilt: " +
                                                     "run nodetool rebuild_index before restarting this node."), t);
                cannotBuildReason = "could not list the SAI files of the table's SSTables, to find the components of an index of the same name";
                filesOnDisk = Collections.emptyMap();
            }
            for (SSTableReader sstable : sstables)
            {
                if (!discardComponentsOfName(sstable, filesOnDisk.getOrDefault(sstable, Collections.emptySet())))
                    cannotBuildReason = "could not delete the components of an index of the same name on " + sstable.descriptor;
            }

            indexContext.setUsesApacheComponents(false);
            if (!StorageAttachedIndexGroup.discardApacheIndexComponents(baseCfs, indexContext.getIndexName(), sstables, filesOnDisk))
                cannotBuildReason = "could not delete the Apache Cassandra components of an index of the same name";
            // Those of an index of the same name are gone: the components in Apache Cassandra's format that flushes and
            // builds write from now on in storage_compatibility_mode CASSANDRA_5 are this index's
            if (cannotBuildReason == null && Version.writesApacheFormat())
                indexContext.setUsesApacheComponents(true);

            // A descriptor cached for another index of the table may still describe the deleted components, which
            // the new index would otherwise try to load
            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
            if (group != null)
                group.forgetCachedComponentsOfName(indexContext.getIndexName());
        }
    }

    /**
     * Unregisters from the TOC, and deletes, the per-index components named after this index on the provided SSTable
     * that it doesn't use: those the TOC lists, and those of the provided files on disk.
     *
     * @param filesOnDisk names of SAI component files of the SSTable on disk (see {@link SSTableWatcher#listSAIComponentFiles})
     * @return false if a completion marker of those components is still on disk, so that they could still be used
     */
    private boolean discardComponentsOfName(SSTableReader sstable, Set<String> filesOnDisk)
    {
        String name = indexContext.getIndexName();
        Map<Component, ComponentsBuildId> listed = new HashMap<>();
        Set<ComponentsBuildId> builds = new HashSet<>();
        for (Component component : sstable.components())
        {
            Optional<Version.ParsedFileName> parsed = tryParseFileName(component.name, indexContext);
            // Apache Cassandra's are discarded by StorageAttachedIndexGroup#discardApacheIndexComponents
            if (parsed.isEmpty() || !name.equals(parsed.get().indexName) || parsed.get().buildId.version().isApache())
                continue;
            listed.put(component, parsed.get().buildId);
            builds.add(parsed.get().buildId);
        }
        for (String file : filesOnDisk)
        {
            Optional<Version.ParsedFileName> parsed = tryParseFileName(file, indexContext);
            if (parsed.isPresent() && name.equals(parsed.get().indexName) && !parsed.get().buildId.version().isApache())
                builds.add(parsed.get().buildId);
        }

        // Components built for this definition are what a build of this index would write. Those the TOC lists are
        // kept, and so is the build the SSTable's descriptor holds for an index of this definition: DROP INDEX unlisted
        // it while a reader kept its files, and this index loads it. Others, e.g. a generation an earlier rebuild
        // replaced, are discarded.
        IndexDescriptor descriptor = IndexDescriptor.empty(sstable.descriptor, sstable.metadata().comparator);
        Set<ComponentsBuildId> listedBuilds = new HashSet<>(listed.values());
        ComponentsBuildId loaded = listedBuilds.isEmpty() ? loadedBuild(sstable) : null;
        Set<ComponentsBuildId> kept = new HashSet<>();
        for (ComponentsBuildId buildId : builds)
        {
            boolean used = listedBuilds.contains(buildId) || buildId.equals(loaded);
            if (used && isBuiltForDefinition(descriptor, buildId))
                kept.add(buildId);
        }
        builds.removeAll(kept);
        if (loaded != null && kept.contains(loaded))
            listKeptBuild(sstable, descriptor, loaded);
        if (builds.isEmpty())
            return true;
        Set<Component> stale = new HashSet<>();
        listed.forEach((component, buildId) -> {
            if (builds.contains(buildId))
                stale.add(component);
        });

        Ref<? extends SSTableReader> ref = sstable.tryRef();
        if (ref == null)
            return true; // gone, and its files with it
        try
        {
            try
            {
                if (!stale.isEmpty())
                    sstable.unregisterComponents(stale, baseCfs.getTracker());
            }
            catch (Throwable t)
            {
                // Deleting the files, completion markers included, is then what keeps them from being used.
                JVMStabilityInspector.inspectThrowable(t);
                logger.warn(indexContext.logMessage("Failed to unregister the components of an index of the same " +
                                                    "name from {}. Deleting their files."),
                            sstable.descriptor, t);
            }

            boolean discarded = true;
            for (ComponentsBuildId buildId : builds)
            {
                // All types, including any the TOC doesn't list: the build of this index would append to them.
                EnumSet<IndexComponentType> types = EnumSet.allOf(IndexComponentType.class);
                IndexComponents.ForWrite components =
                    descriptor.perIndexComponentsOfBuild(indexContext, buildId, types);
                try
                {
                    SSTableWatcher.instance.onIndexDropped(sstable.metadata(), components);
                }
                catch (Throwable t)
                {
                    // The local check below doesn't see storage that isn't local: a failure counts as such
                    JVMStabilityInspector.inspectThrowable(t);
                    logger.warn(indexContext.logMessage("Failed to delete the components of an index of the same " +
                                                        "name from {}"),
                                sstable.descriptor, t);
                    discarded = false;
                }
                discarded &= completionMarkerDeleted(descriptor, buildId);
            }
            if (discarded)
                logger.info(indexContext.logMessage("Discarded the components of an index of the same name on {}"), sstable.descriptor);
            else
                logger.error(indexContext.logMessage("Could not delete the completion marker of the components " +
                                                     "of an index of the same name on {}. " +
                                                     "This index won't be built on this node until they are deleted " +
                                                     "and the index is rebuilt."),
                             sstable.descriptor);
            return discarded;
        }
        finally
        {
            ref.release();
        }
    }

    /**
     * @return the parsed SAI file name, or empty if it isn't one, or is of a version this node doesn't know, which
     * index discovery doesn't read either
     */
    static Optional<Version.ParsedFileName> tryParseFileName(String name, IndexContext context)
    {
        try
        {
            return Version.tryParseFileName(name);
        }
        catch (IllegalArgumentException e)
        {
            logger.warn(context.logMessage("Ignoring SAI file {}: {}"), name, e.getMessage());
            return Optional.empty();
        }
    }

    /**
     * @return the build of this index's name that the descriptor cached for the provided SSTable holds, complete, for
     * an index of this definition (that of a dropped index of the same definition), or null
     */
    private @Nullable ComponentsBuildId loadedBuild(SSTableReader sstable)
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
        if (group == null)
            return null;
        IndexDescriptor cached = group.cachedDescriptorFor(sstable);
        if (cached == null || !cached.includedIndexes().contains(indexContext))
            return null;
        IndexComponents.ForRead components = cached.perIndexComponents(indexContext);
        return components.isComplete() ? components.buildId() : null;
    }

    /**
     * Registers in the TOC the components of the provided build of this index's name on disk.
     */
    private void listKeptBuild(SSTableReader sstable, IndexDescriptor descriptor, ComponentsBuildId buildId)
    {
        EnumSet<IndexComponentType> types = EnumSet.allOf(IndexComponentType.class);
        IndexComponents.ForWrite components = descriptor.perIndexComponentsOfBuild(indexContext, buildId, types);
        Set<Component> kept = components.allAsCustomComponents();
        if (kept.isEmpty())
            return;

        Ref<? extends SSTableReader> ref = sstable.tryRef();
        if (ref == null)
            return;
        try
        {
            Tracker tracker = baseCfs.getTracker();
            sstable.registerComponents(kept, tracker.getView().liveSSTables().contains(sstable) ? tracker : null);
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn(indexContext.logMessage("Failed to register the components of this index's definition on {}"),
                        sstable.descriptor, t);
        }
        finally
        {
            ref.release();
        }
    }

    /**
     * Whether the completion marker of the provided build of this index's name holds the digest of this index's
     * definition (see {@link IndexDefinitionDigest}).
     */
    private boolean isBuiltForDefinition(IndexDescriptor descriptor, ComponentsBuildId buildId)
    {
        EnumSet<IndexComponentType> types = EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER);
        IndexComponents.ForWrite marker = descriptor.perIndexComponentsOfBuild(indexContext, buildId, types);
        if (!marker.has(IndexComponentType.COLUMN_COMPLETION_MARKER))
            return false;
        try
        {
            File file = marker.get(IndexComponentType.COLUMN_COMPLETION_MARKER).file();
            return Arrays.equals(IndexDefinitionDigest.readMarker(file), IndexDefinitionDigest.markerContent(config, indexContext.isAnalyzedMapEntries()));
        }
        catch (IOException e)
        {
            return false;
        }
    }

    /**
     * Makes sure the completion marker of the provided build of this index's name is not on disk: deletes it if it is.
     *
     * @return whether the completion marker is not on disk
     */
    private boolean completionMarkerDeleted(IndexDescriptor descriptor, ComponentsBuildId buildId)
    {
        EnumSet<IndexComponentType> types = EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER);
        IndexComponents.ForWrite marker = descriptor.perIndexComponentsOfBuild(indexContext, buildId, types);
        if (!marker.has(IndexComponentType.COLUMN_COMPLETION_MARKER))
            return true;
        File file = marker.get(IndexComponentType.COLUMN_COMPLETION_MARKER).file();
        try
        {
            file.delete();
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn(indexContext.logMessage("Failed to delete {}"), file, t);
        }
        return !file.exists();
    }

    @Override
    public Callable<?> getInitializationTask()
    {
        IndexBuildDecider.Decision decision = IndexBuildDecider.instance.onInitialBuild();
        // New storage-attached indexes will be available for queries after on disk index data are built.
        // Memtable data will be indexed via flushing triggered by schema change
        // We only want to validate the index files if we are starting up
        boolean isStarting = StorageService.instance.isStarting();

        // If we are starting up and the index is already built for every live SSTable, mark it queryable right away,
        // before gossip starts, so peers never see this node UP with a non-queryable index (CASSANDRA-20732).
        // Not for an index added to an existing table (see onAddedToExistingTable) until its initial build is over, as
        // it must build from the data: it doesn't use the components that were on disk before it, and fails its initial
        // build if components of a same-name index stand in the way (see checkCanBuild).
        if (isStarting && !decision.skipped() && cannotBuildReason == null
            && indexContext.usesApacheComponents() && !addedToExistingTable)
        {
            try
            {
                if (tryMarkQueryableWithoutInitialBuild())
                    return () -> null;
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                // This runs synchronously while the table is opened, so don't fail there. The initial build will
                // validate the index again and fail it if it has to.
                logger.warn(indexContext.logMessage("Failed to check whether the index can skip its initial build. " +
                                                    "Falling back to the initial build."), t);
            }
        }

        return () -> {
            try
            {
                checkCanBuild();
                Object result = startInitialBuild(baseCfs, isStarting, decision.skipped()).get();
                if (!decision.skipped())
                    buildSSTablesMissedByInitialBuild();
                return result;
            }
            finally
            {
                // The components written by Apache Cassandra of the SSTables that arrive from now on are this index's.
                indexContext.setUsesApacheComponents(true);
                addedToExistingTable = false;
            }
        };
    }

    /**
     * Marks this index queryable without an initial build if every live SSTable already has a valid index, and
     * nothing else stands in the way.
     * <p>
     * This is only safe when there is no memtable data: rows written before the index was created are not in the
     * memtable index, and the initial build flushes them so they get indexed. That holds on startup, where this is
     * called before the commit log is replayed. It also checks the memtables, in case something leaves the node in
     * STARTING mode for longer (unit tests, for example).
     *
     * @return {@code true} if the index was marked queryable, {@code false} if the initial build must run as usual
     */
    private boolean tryMarkQueryableWithoutInitialBuild()
    {
        StorageAttachedIndexGroup indexGroup = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
        assert indexGroup != null : "Index group does not exist for table " + baseCfs.keyspace + '.' + baseCfs.name;

        // Leave version incompatibilities to the initial build, which fails the index with a clear error.
        if (!isCompleteAtStart(baseCfs, () -> versionIncompatibility(indexGroup) == null && isIndexLoadedForAllSSTables(indexGroup)))
            return false;

        // From now on, all memtables will have an attached memtable index, so it is safe to flush indexes directly
        // from flushing memtables.
        canFlushFromMemtableIndex = true;
        baseCfs.indexManager.makeIndexQueryable(this, Status.BUILD_SUCCEEDED);
        logger.debug(indexContext.logMessage("Skipping initial build, as the index is already built for all SSTables..."));
        return true;
    }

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
        if (!Boolean.TRUE.equals(cfs.indexManager.trySelectSSTablesForInitialBuild(loadAll)))
            return false;

        // CNDB may want the index to stay non-queryable after the initial build.
        return IndexBuildDecider.instance.isIndexQueryableAfterInitialBuild(cfs);
    }

    /**
     * Loads the index of every live SSTable into the view, validating its components.
     *
     * @return {@code true} if every component was valid and every live SSTable is now in the view, {@code false}
     * otherwise, in which case the initial build must take care of it
     */
    private synchronized boolean isIndexLoadedForAllSSTables(StorageAttachedIndexGroup indexGroup)
    {
        Set<SSTableReader> sstables = baseCfs.getLiveSSTables();
        if (!indexGroup.onSSTableChanged(Collections.emptyList(), sstables, Collections.singleton(this), true).isEmpty())
            return false;

        // Unlike findNonIndexedSSTables, don't trust completion markers on disk: an SSTable that isn't in the view
        // can't be queried, whatever the reason, so the index isn't ready.
        View view = indexContext.getView();
        for (SSTableReader sstable : sstables)
        {
            if (!sstable.isMarkedCompacted() && !view.containsSSTableIndex(sstable.descriptor))
                return false;
        }
        return true;
    }

    /**
     * @return the error message if this is a vector or geo index and the version of other indexes on the existing
     * SSTables doesn't support it, or {@code null} otherwise
     */
    private String versionIncompatibility(StorageAttachedIndexGroup indexGroup)
    {
        Version earliest = Version.earliestFor(indexContext.getValidator());
        if (earliest == null)
            return null;

        Version minVersion = indexGroup.getMinVersion();
        return minVersion != null && minVersion.compareTo(earliest) < 0
               ? unsupportedByExistingVersionError(minVersion, indexContext.getValidator())
               : null;
    }

    private void checkCanBuild()
    {
        String reason = cannotBuildReason;
        if (reason != null)
            throw new IllegalStateException(indexContext.logMessage("Cannot build the index: " + reason + ". " +
                                                                    "Rebuild the index once the cause is fixed."));
    }

    /**
     * Builds this index on the sstables that are still without it once its initial build is over, until there are
     * none. The builders skip an sstable they can't reference any more. That's right when a compaction has replaced it
     * (its result has the index, as its writers were created after the initial build stopped the compactions of the
     * table), but not when that compaction was then stopped, which restores its sources as other readers. A compaction
     * that is being committed has marked its sources compacted, but not added its result to the index yet.
     *
     * @throws IllegalStateException if some sstables are still without this index after several attempts
     */
    private void buildSSTablesMissedByInitialBuild() throws Exception
    {
        int builds = 0;
        while (true)
        {
            // What the index lost so far (e.g. components found invalid as the build loaded them) is missing from its
            // view, and built below. Only what it loses from now on fails the initial build.
            baseCfs.indexManager.forgetRunningBuildInvalidations(this);
            // Usually, every sstable is in the view, so don't reload the index on all of them to find that out.
            View view = indexContext.getView();
            boolean anyMissing = false;
            for (SSTableReader sstable : baseCfs.getSSTables(SSTableSet.CANONICAL))
                anyMissing |= !view.containsSSTableIndex(sstable.descriptor);
            if (!anyMissing)
                return;

            // A compaction can take a moment to add its result, or to restore its sources if it's being stopped. A truncate
            // that is still running can remove the sstables.
            do
            {
                TimeUnit.SECONDS.sleep(1);
            } while (baseCfs.isRunningWithCompactionsDisabled());

            // the view of an index that was dropped or unloaded meanwhile is empty
            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
            if (dropped || unloaded || group == null || !group.containsIndex(this))
                return;

            List<SSTableReader> nonIndexed = findNonIndexedSSTables(baseCfs, group, false);
            if (nonIndexed.isEmpty())
                continue;

            if (++builds > MAX_BUILDS_OF_MISSED_SSTABLES)
                throw new IllegalStateException(indexContext.logMessage("SSTables are still without this index after its initial build"));

            logger.info(indexContext.logMessage("Building {} SSTables that are still without this index after its initial build: {}"),
                        nonIndexed.size(), StorageAttachedIndexGroup.descriptors(nonIndexed));
            buildSSTables(group, nonIndexed);
        }
    }

    private void buildSSTables(StorageAttachedIndexGroup group, List<SSTableReader> sstables) throws Exception
    {
        List<Future<?>> futures = new ArrayList<>();
        for (List<SSTableReader> sstablesGroup : groupBySize(sstables, DatabaseDescriptor.getConcurrentCompactors()))
        {
            SortedMap<SSTableReader, Set<StorageAttachedIndex>> current = new TreeMap<>(SSTableReader.idComparator);
            sstablesGroup.forEach(sstable -> current.put(sstable, Collections.singleton(this)));
            StorageAttachedIndexBuilder builder = new StorageAttachedIndexBuilder(group, current, false, true);
            futures.add(CompactionManager.instance.submitIndexBuild(builder));
        }
        FutureCombiner.allOf(futures).get();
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
        String versionError = versionIncompatibility(indexGroup);
        if (versionError != null)
            throw new FeatureNeedsIndexRebuildException(versionError);

        logger.debug(indexContext.logMessage("Stopping active compactions to make sure all sstables are indexed after initial build."));
        stopCompactionsAndFlush(baseCfs);

        // From now on, all memtable will have attached memtable index. It is now safe to flush indexes directly from flushing Memtables.
        canFlushFromMemtableIndex = true;

        // Wait for SSTables being added without this index's components (streamed or imported), so they are selected
        List<SSTableReader> nonIndexed = baseCfs.indexManager.selectSSTablesForInitialBuild(() -> findNonIndexedSSTables(baseCfs, indexGroup, validate));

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

    public static String vectorUnsupportedBySelectedVersionError(Version selectedVersion, AbstractType<?> type)
    {
        return String.format("The configured on-disk format version %s does not support vector indexes. " +
                             "The minimum version that supports vectors is %s. %s",
                             selectedVersion,
                             Version.JVECTOR_EARLIEST,
                             selectEarliestVersion(type));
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
                                                          COMPACTIONS_STOPPED_BY_INITIAL_BUILD,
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
            ListMultimap<Descriptor, SSTableReader> readers = StorageAttachedIndexGroup.currentReaders(baseCfs);
            for (SSTableIndex sstableIndex : indexContext.getView().getIndexes())
            {
                var components = sstableIndex.usedPerIndexComponents();
                StorageAttachedIndexGroup.unregisterComponents(readers, sstableIndex.getSSTable(), components.allAsCustomComponents(), baseCfs.getTracker());
            }
            // The SSTables not in the view may still have this index's Apache Cassandra components (e.g. while it is
            // rebuilt, or after a failed build): they must not be left for an index created later with the same name.
            StorageAttachedIndexGroup.removeApacheIndexComponents(baseCfs, indexContext.getIndexName());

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

            // If SSTables are being added without this index's components (streamed or imported), leave it to the
            // initial build, which selects them once added, to make the index queryable
            Collection<SSTableReader> nonIndexed = baseCfs.indexManager.trySelectSSTablesForInitialBuild(() -> findNonIndexedSSTables(baseCfs, group, true));

            if (nonIndexed != null && nonIndexed.isEmpty() && cannotBuildReason == null)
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
         * asynchronously, but we need to mark the index queryable, as its build can have failed on the SSTables that the
         * truncation has removed. If the truncation has kept an SSTable that the index doesn't have, the index stays as
         * it is.
         */
        return () -> {
            // The index can be dropped or unloaded while the table is truncated
            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
            if (dropped || unloaded || group == null || !group.containsIndex(this) || baseCfs.indexManager.isIndexQueryable(this))
                return null;

            // Until the initialization task flushes them, the memtables can have rows written before the index was
            // created, which its memtable index doesn't have. That task makes the index queryable once they're flushed.
            if (!canFlushFromMemtableIndex)
                return null;

            // The SSTables may have the components of a dropped index of the same name, which mustn't be loaded
            String reason = cannotBuildReason;
            if (reason != null)
            {
                logger.warn(indexContext.logMessage("Not making index queryable during table truncation: {}"), reason);
                return null;
            }

            List<SSTableReader> nonIndexed;
            try
            {
                nonIndexed = baseCfs.indexManager.selectSSTablesForInitialBuild(() -> {
                    synchronized (this)
                    {
                        // Checked again once the selection can start. The SSTables mustn't be loaded for an index that
                        // was dropped, or found unbuildable, while this waited for it
                        if (dropped || unloaded || !group.containsIndex(this) || cannotBuildReason != null)
                            return null;

                        return findNonIndexedSSTables(baseCfs, group, false);
                    }
                });
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                // Failing here would fail the truncation after its SSTables are discarded
                logger.warn(indexContext.logMessage("Not making index queryable during table truncation"), t);
                return null;
            }

            if (nonIndexed == null)
                return null;

            if (!nonIndexed.isEmpty())
            {
                logger.info(indexContext.logMessage("Not making index queryable during table truncation, as the kept SSTables {} are not indexed"),
                            StorageAttachedIndexGroup.descriptors(nonIndexed));
                return null;
            }

            if (dropped || !group.containsIndex(this))
                return null;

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
    public boolean notifyIndexerAboutRowsInFullyExpiredSSTables()
    {
        // The index components of a fully expired SSTable are deleted together with it, and the index doesn't need to
        // hear about its rows (indexerFor doesn't even return an indexer for compaction), so don't make compaction
        // read the whole SSTable just to drop it.
        return false;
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
        // With range read endpoint grouping (the default), an SAI range read is sent through messaging, also to this node
        // unless cassandra.range_read_local_grouping_enabled is set, and so is a top-k one. A single-partition read, or
        // without endpoint grouping a range read, served by this node's replica alone isn't serialized, and works with
        // larger values.
        boolean serialized = command instanceof PartitionRangeReadCommand
                             && (ENDPOINT_GROUPING_ENABLED || command.isTopK());
        if (serialized)
            validateSerializedValueSizes(command.rowFilter().root());
        validateMapEntrySizes(command.rowFilter().root());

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

    /**
     * Rejects the query values of a range read sent through messaging, on any column, that are larger than
     * {@link FBUtilities#MAX_UNSIGNED_SHORT} bytes, the most the read command can serialize. The whole value of an IN
     * restriction (the packed list) is serialized as one value, and a map entry's key and value separately.
     * <p>
     * Values larger than the index's maximum term size aren't rejected: that limit is a write-time guardrail, which
     * may have been different when the indexed values were written, and such a value can only match nothing.
     */
    private static void validateSerializedValueSizes(RowFilter.FilterElement element)
    {
        for (RowFilter.Expression expression : element.expressions())
        {
            if (expression instanceof RowFilter.SimpleExpression || expression instanceof RowFilter.MultiColumnBm25Expression)
            {
                validateValueSize(QUERY_VALUE_TOO_LARGE_ERROR_MESSAGE,
                                  expression.operator() == Operator.IN ? "IN list" : "Query value",
                                  expression.column(), expression.getIndexValue(), FBUtilities.MAX_UNSIGNED_SHORT);
            }
            else if (expression instanceof RowFilter.MapComparisonExpression)
            {
                RowFilter.MapComparisonExpression entry = (RowFilter.MapComparisonExpression) expression;
                validateValueSize(QUERY_VALUE_TOO_LARGE_ERROR_MESSAGE, "Map key", expression.column(),
                                  entry.getMapKey(), FBUtilities.MAX_UNSIGNED_SHORT);
                validateValueSize(QUERY_VALUE_TOO_LARGE_ERROR_MESSAGE, "Map value", expression.column(),
                                  entry.getMapValue(), FBUtilities.MAX_UNSIGNED_SHORT);
            }
        }

        for (RowFilter.FilterElement child : element.children())
            validateSerializedValueSizes(child);
    }

    /**
     * Rejects, in any read that SAI plans, the map entry comparisons whose key or value can't be encoded in a
     * {@link CompositeType} entry term, on any map column, indexed or not, as range reads can't send them either: a
     * component length is an unsigned short, so the key and value can have at most 65535 bytes. On an entries index
     * the key is limited to 65534 bytes, as {@code 0xFFFF} is reserved for the length of the first component of a
     * composite.
     */
    private void validateMapEntrySizes(RowFilter.FilterElement element)
    {
        boolean entriesIndex = TypeUtil.isComposite(indexContext.getValidator());
        for (RowFilter.Expression expression : element.expressions())
        {
            if (expression instanceof RowFilter.MapComparisonExpression)
            {
                RowFilter.MapComparisonExpression entry = (RowFilter.MapComparisonExpression) expression;
                validateValueSize(MAP_ENTRY_TOO_LARGE_ERROR_MESSAGE, "Map key", expression.column(),
                                  entry.getMapKey(), FBUtilities.MAX_UNSIGNED_SHORT);
                validateValueSize(MAP_ENTRY_TOO_LARGE_ERROR_MESSAGE, "Map value", expression.column(),
                                  entry.getMapValue(), FBUtilities.MAX_UNSIGNED_SHORT);

                if (entriesIndex && expression.column().compareTo(indexContext.getDefinition()) == 0)
                    validateValueSize(MAP_KEY_TOO_LARGE_FOR_ENTRIES_INDEX_ERROR_MESSAGE, "Map key", expression.column(),
                                      entry.getMapKey(), MAX_COMPOSITE_FIRST_COMPONENT_SIZE);
            }
        }

        for (RowFilter.FilterElement child : element.children())
            validateMapEntrySizes(child);
    }

    private static void validateValueSize(String message, String what, ColumnMetadata column, ByteBuffer value, int max)
    {
        if (value != null && value.remaining() > max)
            throw new InvalidRequestException(String.format(message, what, column.name, value.remaining(), max));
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
            if (row == null && update.staticRow().hasLiveData(FBUtilities.nowInSeconds(), RowPurger.PURGE_EMPTY_ROWS))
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
     * @throws IllegalStateException if the index of some SSTables failed to load although their components are
     * complete and weren't found corrupt. They aren't rebuilt, and the index can't be made queryable.
     */
    private synchronized List<SSTableReader> findNonIndexedSSTables(ColumnFamilyStore baseCfs, StorageAttachedIndexGroup group, boolean validate)
    {
        // The canonical set has the sources of a running compaction as they were, also those it has read to the end, and
        // none of its results opened early, which it adds when it completes.
        Set<SSTableReader> sstables = Sets.newHashSet(baseCfs.getSSTables(SSTableSet.CANONICAL));

        assert group != null : "Missing index group on " + baseCfs.name;
        List<SSTableReader> nonIndexed = new ArrayList<>();
        List<Descriptor> failedToLoad = new ArrayList<>();
        try (Refs<SSTableReader> toLoad = new Refs<>())
        {
            // A reader that was released (e.g. by a compaction that is being stopped) can't be loaded. Loading it anyway
            // would invalidate its healthy per-SSTable components.
            for (SSTableReader sstable : sstablesNotInView(sstables))
            {
                if (!toLoad.tryRef(sstable) && !sstable.isMarkedCompacted())
                    nonIndexed.add(sstable);
            }

            // Initialize the SSTable indexes w/ valid existing components. An invalid per-SSTable component fails the
            // whole load, and is invalidated, so load the SSTables again without it...
            if (group.onSSTableChanged(Collections.emptyList(), toLoad, Collections.singleton(this), validate).contains(this))
                group.onSSTableChanged(Collections.emptyList(), sstablesNotInView(toLoad), Collections.singleton(this), validate);

            // ...then identify and rebuild the SSTable indexes that are missing.
            for (SSTableReader sstable : sstablesNotInView(toLoad))
            {
                if (sstable.isMarkedCompacted())
                    continue;

                if (IndexDescriptor.isIndexBuildCompleteOnDisk(sstable, indexContext))
                {
                    // Another build can have completed the components since the load above, so load the SSTable again by
                    // itself.
                    group.onSSTableBuilt(sstable, Collections.singleton(this), validate);
                    if (indexContext.getView().containsSSTableIndex(sstable.descriptor) || sstable.isMarkedCompacted())
                        continue;

                    // Corrupt components are invalidated when they fail to validate or to load. If they are still
                    // complete, loading them failed for another reason (e.g. too many open files, out of direct memory,
                    // or the mmap limit). Rebuilding wouldn't help, and would replace healthy components.
                    if (IndexDescriptor.isIndexBuildCompleteOnDisk(sstable, indexContext))
                    {
                        failedToLoad.add(sstable.descriptor);
                        continue;
                    }
                }
                nonIndexed.add(sstable);
            }
        }

        if (!failedToLoad.isEmpty())
        {
            String message = String.format("Failed to load the index of %d SSTable(s) whose index components are " +
                                           "complete: %s. They are not rebuilt, as the errors above don't show " +
                                           "that these are corrupt, and the index stays non-queryable. Once the " +
                                           "cause is fixed, restart the node, or rebuild the index.",
                                           failedToLoad.size(), failedToLoad);
            throw new IllegalStateException(indexContext.logMessage(message));
        }

        return nonIndexed;
    }

    private List<SSTableReader> sstablesNotInView(Collection<SSTableReader> sstables)
    {
        View view = indexContext.getView();
        List<SSTableReader> notInView = new ArrayList<>();
        for (SSTableReader sstable : sstables)
        {
            if (!view.containsSSTableIndex(sstable.descriptor))
                notInView.add(sstable);
        }
        return notInView;
    }

    private class UpdateIndexer extends IndexerAdapter
    {
        private final DecoratedKey key;
        private final Memtable mt;
        private final WriteContext writeContext;
        // the vector graph inserts of the update, done once the memtable no longer holds the partition's locks
        @Nullable
        private final CassandraOnHeapGraph.PendingInserts graphInserts;

        UpdateIndexer(DecoratedKey key, Memtable mt, WriteContext writeContext)
        {
            this.key = key;
            this.mt = mt;
            this.writeContext = writeContext;
            this.graphInserts = indexContext.isVector() ? new CassandraOnHeapGraph.PendingInserts(DEFERRED_VECTOR_GRAPH_INSERTS) : null;
        }

        @Override
        public void insertRow(Row row)
        {
            indexContext.index(key, row, mt, CassandraWriteContext.fromContext(writeContext).getGroup(), graphInserts);
        }

        @Override
        public void updateRow(Row oldRow, Row newRow)
        {
            indexContext.update(key, oldRow, newRow, mt, CassandraWriteContext.fromContext(writeContext).getGroup(), graphInserts);
        }

        @Override
        public void afterPut()
        {
            if (graphInserts != null)
            {
                OpOrder.Group opGroup = CassandraWriteContext.fromContext(writeContext).getGroup();
                graphInserts.complete(bytes -> mt.markExtraOnHeapUsed(bytes, opGroup));
            }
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

        /**
         * Removes the values the memtable removed for the row without writing anything in their place (e.g. a trie
         * memtable on a range or partition deletion), so that a row written again doesn't keep the old values in the
         * index. Only the removed values: the row may still exist (see {@link Index.Indexer#removeRowData}).
         */
        @Override
        public void removeRowData(Row oldRowData)
        {
            indexContext.removeRowData(key, oldRowData, mt, CassandraWriteContext.fromContext(writeContext).getGroup());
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
        // a build of the index that is running may have built data the index no longer serves
        baseCfs.indexManager.invalidateRunningBuilds(this);
        baseCfs.indexManager.makeIndexNonQueryable(this, Status.BUILD_FAILED);
        logger.warn(indexContext.logMessage("Storage-attached index is no longer queryable. See the error logged with this for " +
                                            "its cause: unless it says otherwise, restarting this node, which builds the index " +
                                            "again, or nodetool rebuild_index repairs it."));
    }
}
