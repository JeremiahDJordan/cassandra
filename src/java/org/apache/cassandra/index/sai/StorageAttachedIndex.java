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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQL3Type;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.CassandraWriteContext;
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
import org.apache.cassandra.db.lifecycle.SSTableSet;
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
import org.apache.cassandra.io.sstable.format.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.concurrent.Refs;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VALIDATE_TERMS_AT_COORDINATOR;
import static org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig.MAX_TOP_K;

public class StorageAttachedIndex implements Index
{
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
                                // Never build a compaction result opened early. The compaction is still writing it, with
                                // its index components, and adds it when it completes.
                                Collection<SSTableReader> ss = new ArrayList<>();
                                for (SSTableReader sstable : sstablesToRebuild)
                                {
                                    if (sstable.openReason != SSTableReader.OpenReason.EARLY
                                        && (isFullRebuild || !IndexDescriptor.isIndexBuildCompleteOnDisk(sstable, indexContext)))
                                        ss.add(sstable);
                                }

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
                SortedMap<SSTableReader, Set<StorageAttachedIndex>> current = new TreeMap<>(SSTableReader.idComparator);
                group.forEach(sstable -> current.put(sstable, sstables.get(sstable)));

                builders.add(new StorageAttachedIndexBuilder(indexGroup, current, isFullRebuild, false));
            }

            logger.info("Creating {} parallel index builds over {} total sstables for {}...", builders.size(), sstables.size(), cfs.metadata());

            return builders;
        }
    }

    // Used to build indexes on newly added SSTables:
    private static final StorageAttachedIndexBuildingSupport INDEX_BUILDER_SUPPORT = new StorageAttachedIndexBuildingSupport();

    /** How many times the initial build of an index builds the sstables it missed, see buildSSTablesMissedByInitialBuild. */
    private static final int MAX_BUILDS_OF_MISSED_SSTABLES = 10;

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
                                                                     IndexWriterConfig.SIMILARITY_FUNCTION,
                                                                     IndexWriterConfig.SOURCE_MODEL,
                                                                     IndexWriterConfig.OPTIMIZE_FOR,
                                                                     LuceneAnalyzer.INDEX_ANALYZER,
                                                                     LuceneAnalyzer.QUERY_ANALYZER,
                                                                     AnalyzerEqOperatorSupport.OPTION);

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
                                                  // Also allow different indexes if one is analyzed and the other isn't
                                                  return isAnalyzed == AbstractAnalyzer.isAnalyzed(index.options);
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

        AbstractType<?> type = TypeUtil.cellValueType(target.left, target.right);

        // Validate analyzers by building them
        try (AbstractAnalyzer.AnalyzerFactory analyzerFactory = AbstractAnalyzer.fromOptions(targetColumn, type, options))
        {
            if (AbstractAnalyzer.hasQueryAnalyzer(options))
                AbstractAnalyzer.fromOptionsQueryAnalyzer(type, options).close();
            else if (analyzerFactory.isNGram())
                ClientWarn.instance.warn(NGRAM_WITHOUT_QUERY_ANALYZER_WARNING);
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
            if (!Version.current(metadata.keyspace).onOrAfter(Version.JVECTOR_EARLIEST))
            {
                throw new InvalidRequestException(vectorUnsupportedByCurrentVersionError(Version.current(metadata.keyspace)));
            }

            // Also, any pre-existing indexes must be in a version compatible with vectors.
            ColumnFamilyStore baseCfs = Schema.instance.getColumnFamilyStoreInstance(metadata.id);
            if (baseCfs != null)
            {
                StorageAttachedIndexGroup indexGroup = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
                if (indexGroup != null)
                {
                    Version version = indexGroup.getMinVersion();
                    if (!version.onOrAfter(Version.JVECTOR_EARLIEST))
                        throw new InvalidRequestException(vectorUnsupportedByExistingVersionError(version));
                }
            }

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
        else if (!SUPPORTED_TYPES.contains(type.asCQL3Type()) && !TypeUtil.isFrozen(type))
        {
            throw new InvalidRequestException("Unsupported type for SAI: " + type.asCQL3Type());
        }

        return Collections.emptyMap();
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
        return () -> {
            Set<Descriptor> existing = new HashSet<>();
            Object result = startInitialBuild(baseCfs, StorageService.instance.isStarting(), decision.skipped(), existing).get();
            if (!decision.skipped())
                buildSSTablesMissedByInitialBuild(existing);
            return result;
        };
    }

    /**
     * Builds this index on the sstables that are still without it once its initial build is over, until there are
     * none. The builders skip an sstable they can't reference any more. That's right when a compaction has replaced it
     * (its result has the index, as its writers were created after the initial build stopped the compactions of the
     * table), but not when that compaction was then stopped, which restores its sources as other readers. A compaction
     * that is being committed has marked its sources compacted, but not added its result to the index yet.
     *
     * @param existing the sstables of the table when the initial build selected those it builds. Sstables added since
     * have the index, or get a build of their own.
     * @throws IllegalStateException if some sstables are still without this index after several attempts, or if the index
     * has lost some of those added since, and no other build adds them
     */
    private void buildSSTablesMissedByInitialBuild(Set<Descriptor> existing) throws Exception
    {
        int builds = 0;
        boolean invalidated = false;
        boolean lostAdded = false;
        while (true)
        {
            // The index can have lost SSTables since the build started, for example if their components failed to load, or if
            // their own build failed. They are looked for below, and what the index loses from now on fails the build when it
            // completes.
            invalidated |= baseCfs.indexManager.forgetRunningBuildInvalidations(this);
            invalidated |= baseCfs.indexManager.needsFullRebuild(config.name);

            // Usually, every sstable is in the view, so don't reload the index on all of them to find that out.
            View view = indexContext.getView();
            boolean anyMissing = false;
            for (SSTableReader sstable : baseCfs.getSSTables(SSTableSet.CANONICAL))
                anyMissing |= (invalidated || existing.contains(sstable.descriptor)) && !view.containsSSTableIndex(sstable.descriptor);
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
            boolean addedSince = nonIndexed.removeIf(sstable -> !existing.contains(sstable.descriptor));
            // Looked at twice, as the build of an SSTable that was just added may not have started yet, or have just ended
            boolean lostBefore = lostAdded;
            lostAdded = invalidated && addedSince && !baseCfs.indexManager.hasSeveralBuildsInProgress(config.name);
            if (lostAdded && lostBefore)
                throw new IllegalStateException(indexContext.logMessage("SSTables that were added during the initial build are without this index"));
            if (nonIndexed.isEmpty())
                continue;

            if (builds++ == MAX_BUILDS_OF_MISSED_SSTABLES)
                throw new IllegalStateException(indexContext.logMessage("SSTables are still without this index after its initial build"));

            logger.info(indexContext.logMessage("Building {} SSTables that are still without this index after its initial build: {}"),
                        nonIndexed.size(), nonIndexed);
            buildSSTables(group, nonIndexed);
        }
    }

    private void buildSSTables(StorageAttachedIndexGroup group, List<SSTableReader> sstables) throws Exception
    {
        List<ListenableFuture<?>> futures = new ArrayList<>();
        for (List<SSTableReader> sstablesGroup : groupBySize(sstables, DatabaseDescriptor.getConcurrentCompactors()))
        {
            SortedMap<SSTableReader, Set<StorageAttachedIndex>> current = new TreeMap<>(SSTableReader.idComparator);
            sstablesGroup.forEach(sstable -> current.put(sstable, Collections.singleton(this)));
            futures.add(CompactionManager.instance.submitIndexBuild(new StorageAttachedIndexBuilder(group, current, false, true)));
        }
        Futures.allAsList(futures).get();
    }

    private Future<?> startInitialBuild(ColumnFamilyStore baseCfs, boolean validate, boolean skipIndexBuild, Set<Descriptor> existing)
    {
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
            return CompletableFuture.completedFuture(null);
        }

        if (baseCfs.indexManager.isIndexQueryable(this))
        {
            logger.debug(indexContext.logMessage("Skipping validation and building in initialization task, as pre-join has already made the storage attached index queryable..."));
            canFlushFromMemtableIndex = true;
            return CompletableFuture.completedFuture(null);
        }

        StorageAttachedIndexGroup indexGroup = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
        assert indexGroup != null;

        // verify the compatibility of the on-disk format version with the vector index
        if (indexContext.isVector())
        {
            // The current version must support vectors
            Version currentVersion = indexContext.version();
            if (currentVersion.compareTo(Version.JVECTOR_EARLIEST) < 0)
            {
                throw new FeatureNeedsIndexRebuildException(vectorUnsupportedByCurrentVersionError(currentVersion));
            }

            // Also, any pre-existing indexes must be in a version compatible with vectors
            Version minVersion = indexGroup.getMinVersion();
            if (minVersion.compareTo(Version.JVECTOR_EARLIEST) < 0)
            {
                throw new FeatureNeedsIndexRebuildException(vectorUnsupportedByExistingVersionError(minVersion));
            }
        }

        // stop in-progress compaction tasks to prevent compacted sstables not being indexed.
        logger.debug(indexContext.logMessage("Stopping active compactions to make sure all sstables are indexed after initial build."));
        CompactionManager.instance.interruptCompactionFor(Collections.singleton(baseCfs.metadata()),
                                                          OperationType.REWRITES_SSTABLES,
                                                          Predicates.alwaysTrue(),
                                                          true,
                                                          TableOperation.StopTrigger.INDEX_BUILD);

        // Force another flush to make sure on disk index is generated for memtable data before marking it queryable.
        // In case of offline scrub, there is no live memtables.
        if (!baseCfs.getTracker().getView().liveMemtables.isEmpty())
        {
            baseCfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.INDEX_BUILD_STARTED);
        }

        // From now on, all memtable will have attached memtable index. It is now safe to flush indexes directly from flushing Memtables.
        canFlushFromMemtableIndex = true;

        for (SSTableReader sstable : baseCfs.getSSTables(SSTableSet.CANONICAL))
            existing.add(sstable.descriptor);
        List<SSTableReader> nonIndexed = findNonIndexedSSTables(baseCfs, indexGroup, validate);

        if (nonIndexed.isEmpty())
        {
            return CompletableFuture.completedFuture(null);
        }

        // split sorted sstables into groups with similar size and build each group in separate compaction thread
        List<List<SSTableReader>> groups = groupBySize(nonIndexed, DatabaseDescriptor.getConcurrentCompactors());
        List<ListenableFuture<?>> futures = new ArrayList<>();

        for (List<SSTableReader> group : groups)
        {
            SortedMap<SSTableReader, Set<StorageAttachedIndex>> current = new TreeMap<>(SSTableReader.idComparator);
            group.forEach(sstable -> current.put(sstable, Collections.singleton(this)));

            futures.add(CompactionManager.instance.submitIndexBuild(new StorageAttachedIndexBuilder(indexGroup, current, false, true)));
        }

        logger.info(indexContext.logMessage("Submitting {} parallel initial index builds over {} total sstables..."), futures.size(), nonIndexed.size());
        return Futures.allAsList(futures);
    }

    @VisibleForTesting
    public static String vectorUnsupportedByCurrentVersionError(Version currentVersion)
    {
        return String.format("The current configured on-disk format version %s does not support vector indexes. " +
                             "The minimum version that supports vectors is %s. " +
                             "The on-disk format version can be set via the -D%s system property.",
                             currentVersion,
                             Version.JVECTOR_EARLIEST,
                             CassandraRelevantProperties.SAI_CURRENT_VERSION.name());
    }

    @VisibleForTesting
    public static String vectorUnsupportedByExistingVersionError(Version existingVersion)
    {
        return String.format("The current sstables have other indexes using the on-disk format version %s, " +
                             "which is not compatible with vector indexes. " +
                             "The minimum version that supports vectors is %s. " +
                             "The on-disk format version can be set via the -D%s system property, " +
                             "and the indexes on the sstables can be upgraded via nodetool upgradesstables." +
                             "Then it will be needed to rebuild the index after the upgrade.",
                             existingVersion,
                             Version.JVECTOR_EARLIEST,
                             CassandraRelevantProperties.SAI_CURRENT_VERSION.name());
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
            Map<Descriptor, SSTableReader> canonical = StorageAttachedIndexGroup.canonicalSSTables(baseCfs);
            for (SSTableIndex sstableIndex : indexContext.getView().getIndexes())
            {
                var components = sstableIndex.usedPerIndexComponents();
                SSTableReader sstable = sstableIndex.getSSTable();
                canonical.getOrDefault(sstable.descriptor, sstable).unregisterComponents(components.allAsCustomComponents(), baseCfs.getTracker());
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

    @VisibleForTesting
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
         * asynchronously, but we need to mark the index queryable, as its build can have failed on the SSTables that the
         * truncation has removed. If the truncation has kept an SSTable that the index doesn't have, the index stays as
         * it is.
         */
        return () -> {
            // The index can be dropped or unloaded while the table is truncated
            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(baseCfs);
            if (dropped || unloaded || group == null || !group.containsIndex(this) || baseCfs.indexManager.isIndexQueryable(this))
                return null;

            // Until the initialization task has flushed them, the memtables can have rows that were written before the index
            // was created, which its memtable index doesn't have. That task makes the index queryable, unless it fails.
            if (!canFlushFromMemtableIndex)
            {
                logger.info(indexContext.logMessage("Not making index queryable during table truncation, as its initialization hasn't flushed the memtables"));
                return null;
            }

            List<SSTableReader> nonIndexed;
            try
            {
                synchronized (this)
                {
                    // The SSTables must not be loaded for an index that was dropped while this waited for the monitor
                    if (dropped || unloaded || !group.containsIndex(this))
                        return null;

                    nonIndexed = findNonIndexedSSTables(baseCfs, group, false);
                }
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                // Throwing it would fail the truncation, which has removed its SSTables already
                logger.warn(indexContext.logMessage("Not making index queryable during table truncation"), t);
                return null;
            }

            if (!nonIndexed.isEmpty())
            {
                logger.info(indexContext.logMessage("Not making index queryable during table truncation, as it doesn't have the kept SSTables {}"), nonIndexed);
                return null;
            }

            if (dropped || unloaded || !group.containsIndex(this))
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

        // memoize the analyzed queried value, so we don't have to re-analyze it for every evaluated column value
        List<ByteBuffer> queriedTokens = analyze(indexContext.getQueryAnalyzerFactory(), queriedValue);

        return Optional.of(new Analyzer() {
            @Override
            public List<ByteBuffer> indexedTokens(ByteBuffer value)
            {
                return analyze(indexContext.getAnalyzerFactory(), value);
            }

            @Override
            public List<ByteBuffer> queriedTokens()
            {
                return queriedTokens;
            }
        });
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

    @Override
    public void validate(PartitionUpdate update) throws InvalidRequestException
    {
        if (!VALIDATE_TERMS_AT_COORDINATOR)
            return;

        DecoratedKey key = update.partitionKey();
        for (Row row : update.rows())
            indexContext.validate(key, row);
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
        // The canonical set has the sources of a running compaction as they were, rather than the readers whose starts it
        // has moved (which can't be built, as their first keys aren't readable) or its results opened early.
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
        public void partitionDelete(DeletionTime deletionTime)
        {
            // Initialize the memtable index to ensure proper SAI views of the data
            indexContext.initializeMemtableIndex(mt);
        }

        @Override
        public void rangeTombstone(RangeTombstone tombstone)
        {
            // Initialize the memtable index to ensure proper SAI views of the data
            indexContext.initializeMemtableIndex(mt);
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
                              int nowInSec,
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
        logger.warn(indexContext.logMessage("Storage-attached index is no longer queryable. Please restart this node to repair it."));
    }
}
