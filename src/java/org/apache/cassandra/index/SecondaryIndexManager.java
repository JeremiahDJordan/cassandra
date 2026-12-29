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
package org.apache.cassandra.index;

import java.io.UncheckedIOException;
import java.lang.reflect.Constructor;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.WeakHashMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.MapMaker;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;  //checkstyle: permit this import
import com.google.common.util.concurrent.ListenableFuture;  //checkstyle: permit this import
import com.google.common.util.concurrent.SettableFuture;
import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.FutureTask;
import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.CassandraWriteContext;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.MutableDeletionInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.ReadCommand.PotentialTxnConflicts;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.WriteOrigin;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.marshal.ValueAccessor;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowDiffListener;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index.IndexBuildingSupport;
import org.apache.cassandra.index.internal.CassandraIndex;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.AnalyzerEqOperatorSupport;
import org.apache.cassandra.index.transactions.CleanupTransaction;
import org.apache.cassandra.index.transactions.CompactionTransaction;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.notifications.INotification;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.notifications.SSTableListChangedNotification;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Indexes;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.pager.SinglePartitionPager;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.migration.GossipSchemaCoordinator;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.apache.cassandra.utils.concurrent.Promise;
import org.apache.cassandra.utils.concurrent.Refs;

import static com.google.common.base.Throwables.getRootCause;
import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.config.CassandraRelevantProperties.FORCE_DEFAULT_INDEXING_PAGE_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE;
import static org.apache.cassandra.utils.ExecutorUtils.awaitTermination;
import static org.apache.cassandra.utils.ExecutorUtils.shutdown;

/**
 * Handles the core maintenance functionality associated with indexes: adding/removing them to or from
 * a table, (re)building during bootstrap or other streaming operations, flushing, reloading metadata
 * and so on.
 * <br><br>
 * The Index interface defines a number of methods which return {@code Callable<?>}. These are primarily the
 * management tasks for an index implementation. Most of them are currently executed in a blocking
 * fashion via submission to SIM's blockingExecutor. This provides the desired behaviour in pretty
 * much all cases, as tasks like flushing an index needs to be executed synchronously to avoid potentially
 * deadlocking on the FlushWriter or PostFlusher. Several of these {@code Callable<?>} returning methods on Index could
 * then be defined with as void and called directly from SIM (rather than being run via the executor service).
 * Separating the task defintion from execution gives us greater flexibility though, so that in future, for example,
 * if the flush process allows it we leave open the possibility of executing more of these tasks asynchronously.
 * <br><br>
 * The primary exception to the above is the Callable returned from Index#addIndexedColumn. This may
 * involve a significant effort, building a new index over any existing data. We perform this task asynchronously;
 * as it is called as part of a schema update, which we do not want to block for a long period. Building non-custom
 * indexes is performed on the CompactionManager.
 * <br><br>
 * This class also provides instances of processors which listen to updates to the base table and forward to
 * registered Indexes the info required to keep those indexes up to date.
 * There are two variants of these processors, each with a factory method provided by SIM:
 * IndexTransaction: deals with updates generated on the regular write path.
 * CleanupTransaction: used when partitions are modified during compaction or cleanup operations.
 * Further details on their usage and lifecycles can be found in the interface definitions below.
 * <br><br>
 * The bestIndexFor method is used at query time to identify the most selective index of those able
 * to satisfy any search predicates defined by a ReadCommand's RowFilter. It returns a thin IndexAccessor object
 * which enables the ReadCommand to access the appropriate functions of the Index at various stages in its lifecycle.
 * e.g. the getEstimatedResultRows is required when StorageProxy calculates the initial concurrency factor for
 * distributing requests to replicas, whereas a Searcher instance is needed when the ReadCommand is executed locally on
 * a target replica.
 * <br><br>
 * Finally, this class provides a clear and safe lifecycle to manage index builds, either full rebuilds via
 * {@link this#rebuildIndexesBlocking(Set)} or builds of new sstables
 * added via {@link org.apache.cassandra.notifications.SSTableAddedNotification}s, guaranteeing
 * the following:
 * <ul>
 * <li>The initialization task and any subsequent successful (re)build mark the index as built.</li>
 * <li>If any (re)build operation fails, the index is not marked as built, and only another full rebuild can mark the
 * index as built.</li>
 * <li>Full rebuilds cannot be run concurrently with other full or sstable (re)builds.</li>
 * <li>SSTable builds can always be run concurrently with any other builds.</li>
 * </ul>
 */
public class SecondaryIndexManager implements IndexRegistry, INotificationConsumer
{
    private static final Logger logger = LoggerFactory.getLogger(SecondaryIndexManager.class);

    public static final PageSize DEFAULT_PAGE_SIZE = PageSize.inRows(10000);
    private static final PageSize INDEXING_PAGE_SIZE = PageSize.inBytes(32 * 1024 * 1024);

    // how many times the SSTable-attached indexes missing on SSTables about to be added are built before giving up
    private static final int MAX_SSTABLE_ATTACHED_INDEX_BUILDS = 3;

    /**
     * All registered indexes.
     */
    private final Map<String, Index> indexes = Maps.newConcurrentMap();

    /**
     * The indexes that had a build failure.
     */
    private final Set<String> needsFullRebuild = Sets.newConcurrentHashSet();

    /**
     * The indexes that are available for querying.
     */
    private final Set<String> queryableIndexes = Sets.newConcurrentHashSet();

    /**
     * The indexes that are available for writing.
     */
    private final Map<String, Index> writableIndexes = Maps.newConcurrentMap();

    /**
     * The indexes of the schema that this node goes without, with the reason: it doesn't support them (see
     * {@link #unavailabilityReason}) or couldn't create them. They have no instance, nothing writes or builds them, and
     * their status is {@link Index.Status#BUILD_FAILED}.
     */
    private final Map<String, String> unavailableIndexes = Maps.newConcurrentMap();

    /**
     * Whether any registered index answers true to {@link Index#preparesWrites()}. Recomputed when an index is
     * registered or removed, so the write path can skip {@link #prepareWrite} -- no call, no allocation -- for
     * the tables (nearly all of them) whose indexes do not use the hook.
     */
    private volatile boolean preparesWrites;

    /**
     * The groups of all the registered indexes
     */
    private final ConcurrentMap<Index.Group.Key, Index.Group> indexGroups = Maps.newConcurrentMap();

    /**
     * The count of pending index builds for each index.
     */
    private final Map<String, AtomicInteger> inProgressBuilds = Maps.newConcurrentMap();

    /**
     * The index instances whose running build must not make them queryable, see {@link #invalidateRunningBuilds}: not by
     * name, so that the late invalidation of a dropped index doesn't fail the build of another index of its name.
     */
    private final Set<Index> invalidatedBuilds = Collections.newSetFromMap(new MapMaker().weakKeys().makeMap());

    /**
     * The index instances that were removed and unregistered, whose builds no longer count under their name.
     */
    private final Set<Index> removedIndexes = Collections.newSetFromMap(new MapMaker().weakKeys().makeMap());

    /**
     * Read: held by {@link #buildSSTableAttachedIndexesBeforeAdding} until the SSTables are added. Write: held while
     * the initial build of an SSTable-attached index selects the live SSTables.
     */
    private final ReentrantReadWriteLock sstableAttachedIndexesAddLock = new ReentrantReadWriteLock();

    private final Set<SSTableBuild> sstableBuildsInProgress = Sets.newConcurrentHashSet();

    // executes tasks returned by Indexer#addIndexColumn which may require index(es) to be (re)built
    private static final ExecutorPlus asyncExecutor = executorFactory()
            .withJmxInternal()
            .sequential("SecondaryIndexManagement");

    // executes all blocking tasks produced by Indexers e.g. getFlushTask, getMetadataReloadTask etc
    private static final ExecutorPlus blockingExecutor = ImmediateExecutor.INSTANCE;

    /**
     * The underlying column family containing the source data for these indexes
     */
    public final ColumnFamilyStore baseCfs;
    private final Keyspace keyspace;

    public SecondaryIndexManager(ColumnFamilyStore baseCfs)
    {
        this.baseCfs = baseCfs;
        this.keyspace = baseCfs.keyspace;
        baseCfs.getTracker().subscribe(this);
    }

    /**
     * Drops and adds new indexes associated with the underlying CF
     */
    public void reload(TableMetadata baseTable)
    {
        // figure out what needs to be added and dropped.
        Indexes tableIndexes = baseTable.indexes;
        synchronized (this)
        {
            // writableIndexes also has the indexes that didn't register themselves
            Set<String> known = Sets.union(Sets.union(indexes.keySet(), writableIndexes.keySet()), unavailableIndexes.keySet()).immutableCopy();
            for (String indexName : known)
            {
                if (!tableIndexes.has(indexName))
                    removeIndex(indexName);
            }
        }

        // we call add for every index definition in the collection as
        // some may not have been created here yet, only added to schema
        for (IndexMetadata tableIndex : tableIndexes)
            addIndex(tableIndex, false, SystemKeyspace.isIndexBuilt(baseTable.keyspace, tableIndex.name));
    }

    private Future<?> reloadIndex(IndexMetadata indexDef)
    {
        Index index = indexes.get(indexDef.name);
        Callable<?> reloadTask = index.getMetadataReloadTask(indexDef);
        return reloadTask == null
               ? ImmediateFuture.success(null)
               : blockingExecutor.submit(reloadTask);
    }

    private synchronized Future<Void> createIndex(IndexMetadata indexDef, boolean isNewCF, boolean isBuilt)
    {
        // an index that didn't register itself isn't dropped first when a schema change replaces it
        Index unregistered = writableIndexes.get(indexDef.name);
        if (unregistered != null && !unregistered.getIndexMetadata().equals(indexDef))
            markIndexRemoved(unregistered);
        final Index index = createInstance(indexDef);
        // before registering it, so that nothing uses the index before it was told
        if (!isNewCF)
            index.onAddedToExistingTable();
        index.register(this);
        if (writableIndexes.put(index.getIndexMetadata().name, index) == null)
            logger.info("Index [{}] registered and writable.", index.getIndexMetadata().name);

        markIndexesBuilding(ImmutableSet.of(index), true, isBuilt);

        return buildIndex(index);
    }

    @VisibleForTesting
    public Future<Void> buildIndex(final Index index)
    {
        FutureTask<?> initialBuildTask = new FutureTask<>(() -> null);
        // if the index didn't register itself, we can probably assume that no initialization needs to happen
        if (indexes.containsKey(index.getIndexMetadata().name))
        {
            try
            {
                if (!index.shouldSkipInitialization())
                {
                    Callable<?> call = index.getInitializationTask();
                    if (call != null)
                        initialBuildTask = new FutureTask<>(call);
                }
            }
            catch (Throwable t)
            {
                logAndMarkIndexesFailed(Collections.singleton(index), t, true);
                throw t;
            }
        }

        // otherwise run the initialization task asynchronously with a callback to mark it built or failed
        final Promise<Void> initialization = new AsyncPromise<>();
        // we want to ensure we invoke this task asynchronously, so we want to add our callback before submission
        // to ensure the work is not completed before we register the callback and so it gets performed by us.
        // This is because Keyspace.open("system") can transitively attempt to open Keyspace.open("system")
        initialBuildTask.addCallback(
            success -> {
                if (IndexBuildDecider.instance.isIndexQueryableAfterInitialBuild(baseCfs) && !markIndexBuilt(index, true))
                {
                    IllegalStateException failure = failedDuringBuild(Collections.singleton(index));
                    try
                    {
                        logAndMarkIndexesFailed(Collections.singleton(index), failure, true);
                    }
                    finally
                    {
                        initialization.tryFailure(failure);
                    }
                    return;
                }
                initialization.trySuccess(null);
            },
            failure -> {
                try
                {
                    logAndMarkIndexesFailed(Collections.singleton(index), failure, true);
                }
                finally
                {
                    initialization.tryFailure(failure);
                }
            }
        );
        asyncExecutor.execute(initialBuildTask);

        return initialization;
    }

    /**
     * Adds and builds a index. An index that can't be created is unavailable on this node, as the other nodes may have it
     * and the node has to go on with the schema.
     *
     * @param indexDef the IndexMetadata describing the index
     * @param isNewCF true if the index is added as part of a new table/columnfamily (i.e. loading a CF at startup),
     * false for all other cases (i.e. newly added index)
     */
    public synchronized Future<?> addIndex(IndexMetadata indexDef, boolean isNewCF)
    {
        return addIndex(indexDef, isNewCF, isNewCF);
    }

    /**
     * @param isBuilt true if the build state recorded under the index name is kept, false if it is cleared
     */
    private synchronized Future<?> addIndex(IndexMetadata indexDef, boolean isNewCF, boolean isBuilt)
    {
        Index registered = indexes.get(indexDef.name);
        try
        {
            String reason = unavailabilityReason(indexDef);
            if (reason != null)
            {
                if (registered != null)
                    removeIndex(indexDef.name);
                if (markIndexUnavailable(indexDef.name, reason))
                    logger.error("Index [{}] isn't available on this node: {}. Queries on its column need ALLOW FILTERING.",
                                 indexDef.name, reason);
                return ImmediateFuture.success(null);
            }

            // the index was dropped and created again with another definition, and this node got both as one schema change
            boolean isReplaced = registered != null && !registered.getIndexMetadata().equals(indexDef);
            if (isReplaced)
                removeIndex(indexDef.name);

            if (registered == null || isReplaced)
            {
                Future<Void> build = createIndex(indexDef, isNewCF, isBuilt && !isReplaced);
                markIndexAvailable(indexDef.name);
                return build;
            }
        }
        catch (Throwable t)
        {
            return onCreationFailure(indexDef.name, t);
        }

        return reloadIndex(indexDef);
    }

    /**
     * Keeps an index that can't be created as unavailable, or throws the failure if the node can't go on without the index.
     */
    private Future<?> onCreationFailure(String indexName, Throwable failure)
    {
        // an index whose initialization failed is registered and marked as failed
        boolean isRegistered = needsFullRebuild.contains(indexName);
        if (isRegistered)
            markIndexAvailable(indexName);

        // clients, tools and the node's own tables need all indexes, without the metadata log the schema change or the start
        // fails, and disk errors are up to the disk failure policy
        if (!DatabaseDescriptor.isDaemonInitialized() ||
            SchemaConstants.isLocalSystemKeyspace(baseCfs.getKeyspaceName()) ||
            !followsMetadataLog() ||
            Throwables.anyCauseMatches(failure, cause -> cause instanceof FSError || cause instanceof CorruptSSTableException))
        {
            if (!isRegistered)
                undoRegistration(indexName);
            throw Throwables.unchecked(failure);
        }

        JVMStabilityInspector.inspectThrowable(failure);

        if (!isRegistered)
        {
            logger.error("Index [{}] can't be created and isn't available on this node. nodetool rebuild_index, a change of the " +
                         "table and a restart try to create it again.", indexName, failure);
            markIndexUnavailable(indexName, getRootCause(failure).toString());
            undoRegistration(indexName);
        }
        return ImmediateFuture.failure(failure);
    }

    /**
     * @return whether the index wasn't unavailable for this reason yet
     */
    private boolean markIndexUnavailable(String indexName, String reason)
    {
        if (reason.equals(unavailableIndexes.put(indexName, reason)))
            return false;

        // it misses the writes from here on, so it's built when it is available again
        if (DatabaseDescriptor.isDaemonInitialized() && SystemKeyspace.isIndexBuilt(baseCfs.getKeyspaceName(), indexName))
            SystemKeyspace.setIndexRemoved(baseCfs.getKeyspaceName(), indexName);
        IndexStatusManager.instance.propagateLocalIndexStatus(keyspace.getName(), indexName, Index.Status.BUILD_FAILED);
        return true;
    }

    private void markIndexAvailable(String indexName)
    {
        // an IN prepared without the index compares raw values
        if (unavailableIndexes.remove(indexName) != null)
            QueryProcessor.invalidatePreparedStatements(baseCfs.getKeyspaceName(), baseCfs.name);
    }

    /**
     * Forgets an index that failed after it registered itself. A storage-attached index is only unloaded, as it may still
     * use its files after a restart.
     */
    private void undoRegistration(String indexName)
    {
        queryableIndexes.remove(indexName);
        writableIndexes.remove(indexName);
        inProgressBuilds.remove(indexName);
        if (unavailableIndexes.containsKey(indexName))
            IndexStatusManager.instance.propagateLocalIndexStatus(keyspace.getName(), indexName, Index.Status.BUILD_FAILED);

        Index index = indexes.remove(indexName);
        if (index != null)
        {
            removedIndexes.add(index);
            updatePreparesWrites();
            index.unregister(this);
            executeBlocking(index.isSSTableAttached() ? index.getUnloadTask() : index.getInvalidateTask(), null);
        }
    }

    /**
     * Tries again to create those of the given indexes that this node couldn't create.
     *
     * @return the builds of the indexes, and the flush of the rows that they missed in the memtable
     */
    private List<Future<?>> createUnavailableIndexes(Set<String> indexNames)
    {
        List<Future<?>> builds = new ArrayList<>();
        try
        {
            synchronized (this)
            {
                for (IndexMetadata index : baseCfs.metadata().indexes)
                {
                    if (indexNames.contains(index.name) && unavailableIndexes.containsKey(index.name))
                        builds.add(addIndex(index, false));
                }
            }
        }
        finally
        {
            if (!builds.isEmpty())
                builds.add(baseCfs.forceFlush(ColumnFamilyStore.FlushReason.INDEX_BUILD_STARTED));
        }
        return builds;
    }

    public Set<String> getUnavailableIndexes()
    {
        return ImmutableSet.copyOf(unavailableIndexes.keySet());
    }

    /**
     * The command only names one of its indexes. Only SAI uses several, so the others are found by their columns.
     *
     * @return the index that this node goes without and that a command of another node uses, or null if there is none
     */
    @Nullable
    public String findUnavailableIndex(IndexMetadata commandIndex, RowFilter rowFilter)
    {
        // without the metadata log, the rows are filtered instead
        if (unavailableIndexes.isEmpty() || !followsMetadataLog())
            return null;

        if (unavailableIndexes.containsKey(commandIndex.name))
            return commandIndex.name;

        if (!(getIndexGroup(commandIndex) instanceof StorageAttachedIndexGroup))
            return null;

        for (IndexMetadata index : baseCfs.metadata().indexes)
        {
            String target = index.options.get(IndexTarget.TARGET_OPTION_NAME);
            if (target == null ||
                !unavailableIndexes.containsKey(index.name) ||
                !index.getIndexClassName().equals(commandIndex.getIndexClassName()) ||
                !StorageAttachedIndex.isSupportedTarget(baseCfs.metadata(), index) ||
                rowFilter.indexHints.excludes(index.name))
                continue;

            Pair<ColumnMetadata, IndexTarget.Type> parsed = TargetParser.parse(baseCfs.metadata(), target);
            for (RowFilter.Expression expression : rowFilter.expressions())
            {
                if (parsed != null && !expression.isCustom() && expression.column().equals(parsed.left))
                    return index.name;
            }
        }
        return null;
    }

    /**
     * Finds an index that this node goes without and that decides which analyzer the filter uses. The filter compares raw
     * values without an analyzed index, and may use the analyzer of another index on the column without a plain one. This
     * can name an index that makes no difference to the filter, but it must not miss one that does.
     *
     * @param isCoordinator whether this node builds the filter from a statement, rather than getting it from another node
     */
    @Nullable
    public String findUnavailableAnalyzer(RowFilter rowFilter, boolean isCoordinator)
    {
        if (unavailableIndexes.isEmpty() || rowFilter.isEmpty() || !followsMetadataLog())
            return null;

        for (IndexMetadata unavailable : baseCfs.metadata().indexes)
        {
            if (!unavailableIndexes.containsKey(unavailable.name))
                continue;

            ColumnMetadata column = storageAttachedIndexColumn(unavailable, rowFilter.indexHints);
            if (column == null)
                continue;

            for (IndexMetadata index : baseCfs.metadata().indexes)
            {
                if (!column.equals(storageAttachedIndexColumn(index, rowFilter.indexHints)))
                    continue;

                for (RowFilter.Expression expression : rowFilter.expressions())
                {
                    if (!expression.isCustom() && expression.column().equals(column) && mayUseAnalyzer(expression.operator(), index.options, isCoordinator))
                        return unavailable.name;
                }
            }
        }
        return null;
    }

    /**
     * @return the column of a storage-attached index, or null if the index is of another kind, excluded by the hints, or its
     * target can't be parsed
     */
    @Nullable
    private ColumnMetadata storageAttachedIndexColumn(IndexMetadata index, IndexHints hints)
    {
        String target = index.options.get(IndexTarget.TARGET_OPTION_NAME);
        if (target == null || hints.excludes(index.name) || !StorageAttachedIndex.isStorageAttachedIndexClass(index.getIndexClassName()))
            return null;

        Pair<ColumnMetadata, IndexTarget.Type> parsed = TargetParser.parse(baseCfs.metadata(), target);
        return parsed == null ? null : parsed.left;
    }

    /**
     * Whether an expression with the operator may use the analyzer of an index with these options, which has to be so for
     * every operator that {@link IndexContext#supports} accepts for an analyzed column and that compares single values.
     */
    @VisibleForTesting
    static boolean mayUseAnalyzer(Operator operator, Map<String, String> options, boolean isCoordinator)
    {
        if (!AbstractAnalyzer.isAnalyzed(options))
            return false;

        switch (operator)
        {
            case EQ:
            case NEQ:
                return maySupportEquals(options);
            // a coordinator with the index sends these as several = or !=, so they compare raw values on a replica
            case IN:
            case NOT_IN:
                return isCoordinator && maySupportEquals(options);
            // these always compare raw values
            case LT:
            case LTE:
            case GT:
            case GTE:
            case BETWEEN:
            case NOT_LIKE:
            case NOT_LIKE_PREFIX:
            case NOT_LIKE_SUFFIX:
            case NOT_LIKE_CONTAINS:
            case NOT_LIKE_MATCHES:
                return false;
            default:
                return !operator.isLike();
        }
    }

    private static boolean maySupportEquals(Map<String, String> options)
    {
        try
        {
            return AnalyzerEqOperatorSupport.supportsEqualsFromOptions(options);
        }
        catch (InvalidRequestException e)
        {
            // a value that this node doesn't know may be why it can't create the index
            return true;
        }
    }

    /**
     * Whether this node follows the cluster metadata log, which it can't do any more if it refuses an index.
     */
    private static boolean followsMetadataLog()
    {
        ClusterMetadata metadata = ClusterMetadata.currentNullable();
        return metadata != null && !GossipSchemaCoordinator.isGossipMode(metadata);
    }

    /**
     * @return why this node goes without the index, or null if it isn't unavailable
     */
    @Nullable
    public String getUnavailabilityReason(String indexName)
    {
        return unavailableIndexes.get(indexName);
    }

    /**
     * Checks if the specified index is queryable.
     *
     * @param index the index
     * @return <code>true</code> if the specified index is queryable, <code>false</code> otherwise
     */
    public boolean isIndexQueryable(Index index)
    {
        return isIndexQueryable(index.getIndexMetadata().name);
    }

    /**
     * Checks if the specified index is queryable.
     *
     * @param indexName name of the index
     * @return <code>true</code> if the specified index is registered, <code>false</code> otherwise
     */
    public boolean isIndexQueryable(String indexName)
    {
        return queryableIndexes.contains(indexName);
    }

    /**
     * Throws an {@link IndexNotAvailableException} if any of the indexes in the specified {@link Index.QueryPlan} is
     * not queryable, as it's defined by {@link #isIndexQueryable(Index)}. If the reason for the index to be not available
     * is that it's building, it will throw an {@link IndexBuildInProgressException}.
     *
     * @param queryPlan a query plan
     * @throws IndexNotAvailableException if the query plan has any index that is not queryable
     */
    public void checkQueryability(Index.QueryPlan queryPlan)
    {
        for (Index index : queryPlan.getIndexes())
            checkQueryability(index);
    }

    /**
     * Throws an {@link IndexNotAvailableException}, or an {@link IndexBuildInProgressException} during a full rebuild,
     * if the specified index is not queryable, as it's defined by {@link #isIndexQueryable(Index)}.
     *
     * @param index an index of this table
     */
    public void checkQueryability(Index index)
    {
        if (isIndexQueryable(index))
            return;

        // In Astra index can be queryable during index build, thus we need to check both not queryable and building
        // Plus isQueryable is always true for non-SAI index implementations
        InetAddressAndPort endpoint = FBUtilities.getBroadcastAddressAndPort();
        Index.Status indexStatus = IndexStatusManager.instance.getIndexStatus(endpoint, keyspace.getName(), index.getIndexMetadata().name);
        if (indexStatus == Index.Status.FULL_REBUILD_STARTED)
            throw new IndexBuildInProgressException(index);

        throw new IndexNotAvailableException(index);
    }

    /**
     * Checks if the specified index is writable.
     *
     * @param index the index
     * @return <code>true</code> if the specified index is writable, <code>false</code> otherwise
     */
    public boolean isIndexWritable(Index index)
    {
        return writableIndexes.containsKey(index.getIndexMetadata().name);
    }

    /**
     * @return the SSTables given to the builds of the given index in progress that aren't full rebuilds (see
     * {@link #buildIndexesAsync}), e.g. the asynchronous build of SSTables reloaded from remote storage: from before
     * their builders are submitted until the index is marked built, or until the build fails (before the index is
     * marked failed)
     */
    public Set<Descriptor> sstablesOfBuildsInProgress(String indexName)
    {
        Set<Descriptor> sstables = new HashSet<>();
        for (SSTableBuild build : sstableBuildsInProgress)
        {
            if (build.indexes.contains(indexName))
                sstables.addAll(build.sstables);
        }
        return sstables;
    }

    /**
     * Checks if the specified index has any running build task.
     *
     * @param indexName the index name
     * @return {@code true} if the index is building, {@code false} otherwise
     */
    @VisibleForTesting
    public synchronized boolean isIndexBuilding(String indexName)
    {
        AtomicInteger counter = inProgressBuilds.get(indexName);
        return counter != null && counter.get() > 0;
    }

    public synchronized void removeIndex(String indexName)
    {
        if (unavailableIndexes.remove(indexName) != null)
        {
            SystemKeyspace.setIndexRemoved(baseCfs.getKeyspaceName(), indexName);
            // an index created with the same name after a restart would use them, as they don't tell the index they're of
            StorageAttachedIndexGroup.removeApacheIndexComponents(baseCfs, indexName);
            IndexStatusManager.instance.propagateLocalIndexStatus(keyspace.getName(), indexName, Index.Status.DROPPED);
            return;
        }

        Index removed = indexes.remove(indexName);
        logger.trace(removed == null ? "Index {} was not registered" : "Removed index {} from registry", indexName);

        if (null != removed)
        {
            updatePreparesWrites();
            removed.unregister(this);

            markIndexRemoved(removed);
            executeBlocking(removed.getInvalidateTask(), null);
        }
        else
        {
            // an index that didn't register itself keeps its build state under its name until its initialization ends
            Index unregistered = writableIndexes.get(indexName);
            if (unregistered != null)
                markIndexRemoved(unregistered);
        }
    }


    public Set<IndexMetadata> getDependentIndexes(ColumnMetadata column)
    {
        if (indexes.isEmpty())
            return Collections.emptySet();

        Set<IndexMetadata> dependentIndexes = new HashSet<>();
        for (Index index : indexes.values())
            if (index.dependsOn(column))
                dependentIndexes.add(index.getIndexMetadata());

        return dependentIndexes;
    }

    /**
     * Called when dropping a Table
     */
    public void markAllIndexesRemoved()
    {
        listIndexes().forEach(this::markIndexRemoved);
        unavailableIndexes.keySet().forEach(this::removeIndex);
    }

    /**
     * Does a blocking full rebuild/recovery of the specifed indexes from all the sstables in the base table, after
     * flushing its memtable.
     * Note also that this method of (re)building/recovering indexes:
     * a) takes a set of index *names* rather than Indexers
     * b) marks existing indexes removed prior to rebuilding
     * c) fails if such marking operation conflicts with any ongoing index builds, as full rebuilds cannot be run
     * concurrently
     * Indexes that this node couldn't create are created again, which also builds them.
     *
     * @param indexNames the list of indexes to be rebuilt
     */
    public void rebuildIndexesBlocking(Set<String> indexNames)
    {
        Set<String> unavailable = ImmutableSet.copyOf(Sets.intersection(indexNames, getUnavailableIndexes()));
        if (!unavailable.isEmpty())
        {
            FBUtilities.waitOnFutures(createUnavailableIndexes(unavailable));
            for (String indexName : unavailable)
            {
                String reason = getUnavailabilityReason(indexName);
                if (reason != null)
                    throw new IllegalStateException(String.format("Index %s isn't available on this node: %s", indexName, reason));
            }

            indexNames = Sets.difference(indexNames, unavailable);
            if (indexNames.isEmpty())
                return;
        }

        rebuildAvailableIndexesBlocking(indexNames);
    }

    private void rebuildAvailableIndexesBlocking(Set<String> indexNames)
    {
        // Get the set of indexes that require blocking build
        Set<Index> toRebuild = indexes.values()
                                      .stream()
                                      .filter(index -> indexNames.contains(index.getIndexMetadata().name))
                                      .filter(Index::shouldBuildBlocking)
                                      .collect(Collectors.toSet());

        if (toRebuild.isEmpty())
        {
            logger.info("No defined indexes with the supplied names: {}", Joiner.on(',').join(indexNames));
            return;
        }

        // Optimistically mark the indexes as writable, so we don't miss incoming writes
        for (Index index : toRebuild)
        {
            String name = index.getIndexMetadata().name;
            if (writableIndexes.put(name, index) == null)
                logger.info("Index [{}] became writable starting recovery.", name);
        }

        // Once we are tracking new writes, flush any memtable contents to not miss them from the sstable-based rebuild,
        // also when the indexes were already writable: an index can miss a write that the memtable applied
        baseCfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.INDEX_BUILD_STARTED);

        // An index that loses an sstable after the sstables are selected must fail its build, so mark the indexes first. What
        // they have lost before is selected.
        Set<Index> marked = markIndexesBuilding(toRebuild, true, false);
        if (marked.isEmpty())
            return;
        marked.forEach(this::forgetRunningBuildInvalidations);

        // Now that we are tracking new writes and we haven't left untracked contents on the memtables, we are ready to
        // index the sstables
        try (ColumnFamilyStore.RefViewFragment viewFragment = baseCfs.selectAndReference(View.selectFunction(SSTableSet.CANONICAL));
             Refs<SSTableReader> allSSTables = viewFragment.refs)
        {
            FBUtilities.waitOnFuture(submitIndexBuilds(allSSTables, marked, true, null));
        }
    }

    /**
     * Checks if the specified {@link ColumnFamilyStore} is a secondary index.
     *
     * @param cfs the <code>ColumnFamilyStore</code> to check.
     * @return <code>true</code> if the specified <code>ColumnFamilyStore</code> is a secondary index,
     * <code>false</code> otherwise.
     */
    public static boolean isIndexColumnFamilyStore(ColumnFamilyStore cfs)
    {
        return isIndexColumnFamily(cfs.name);
    }

    /**
     * Checks if the specified {@link ColumnFamilyStore} is the one secondary index.
     *
     * @param cfName the name of the <code>ColumnFamilyStore</code> to check.
     * @return <code>true</code> if the specified <code>ColumnFamilyStore</code> is a secondary index,
     * <code>false</code> otherwise.
     */
    public static boolean isIndexColumnFamily(String cfName)
    {
        return cfName.contains(Directories.SECONDARY_INDEX_NAME_SEPARATOR);
    }

    /**
     * Returns the parent of the specified {@link ColumnFamilyStore}.
     *
     * @param cfs the <code>ColumnFamilyStore</code>
     * @return the parent of the specified <code>ColumnFamilyStore</code>
     */
    public static ColumnFamilyStore getParentCfs(ColumnFamilyStore cfs)
    {
        String parentCfs = getParentCfsName(cfs.name);
        return cfs.keyspace.getColumnFamilyStore(parentCfs);
    }

    /**
     * Returns the parent name of the specified {@link ColumnFamilyStore}.
     *
     * @param cfName the <code>ColumnFamilyStore</code> name
     * @return the parent name of the specified <code>ColumnFamilyStore</code>
     */
    public static String getParentCfsName(String cfName)
    {
        assert isIndexColumnFamily(cfName);
        return StringUtils.substringBefore(cfName, Directories.SECONDARY_INDEX_NAME_SEPARATOR);
    }

    /**
     * Returns the index name
     *
     * @param cfs the <code>ColumnFamilyStore</code>
     * @return the index name
     */
    public static String getIndexName(ColumnFamilyStore cfs)
    {
        return getIndexName(cfs.name);
    }

    /**
     * Returns the index name
     *
     * @param cfName the <code>ColumnFamilyStore</code> name
     * @return the index name
     */
    public static String getIndexName(String cfName)
    {
        assert isIndexColumnFamily(cfName);
        return StringUtils.substringAfter(cfName, Directories.SECONDARY_INDEX_NAME_SEPARATOR);
    }

    /**
     * Validates all index groups against the specified SSTables.
     *
     * @param sstables SSTables for which indexes in the group should be built
     * @param throwOnIncomplete whether to throw an error if any index in the group is incomplete
     * @param validateChecksum whether to validate checksum or not
     *
     * @return true if all indexes in all groups are complete and valid
     *         false if an index in any group is incomplete and {@code throwOnIncomplete} is false
     *
     * @throws IllegalStateException if {@code throwOnIncomplete} is true and an index in any group is incomplete
     * @throws UncheckedIOException if there is a problem validating any on-disk component in any group
     */
    public boolean validateSSTableAttachedIndexes(Collection<SSTableReader> sstables, boolean throwOnIncomplete, boolean validateChecksum)
    {
        boolean complete = true;

        for (Index.Group group : indexGroups.values())
        {
            if (group.getIndexes().stream().anyMatch(Index::isSSTableAttached))
                complete &= group.validateSSTableAttachedIndexes(sstables, throwOnIncomplete, validateChecksum);
        }

        return complete;
    }

    /**
     * @return the SSTable-attached indexes of the index groups of the table, which are the indexes whose components
     * the flush observers of a new SSTable writer write
     */
    public Set<Index> listSSTableAttachedIndexes()
    {
        Set<Index> sstableAttachedIndexes = new HashSet<>();
        for (Index.Group group : indexGroups.values())
        {
            for (Index index : group.getIndexes())
            {
                if (index.isSSTableAttached())
                    sstableAttachedIndexes.add(index);
            }
        }
        return sstableAttachedIndexes;
    }

    /**
     * Makes sure that every SSTable-attached index of the table is complete on SSTables that aren't live yet (streamed
     * or imported) before they are added to the table, validating them and building the missing ones. The indexes
     * are checked again after each build, as one can be created during it, and the SSTables are refused after
     * {@link #MAX_SSTABLE_ATTACHED_INDEX_BUILDS} builds.
     * <p>
     * This returns holding a lock, which the caller must release once it has added the SSTables to the table, or
     * failed to. Until then, the initial build of an SSTable-attached index doesn't select the live SSTables it builds
     * (see {@link #selectSSTablesForInitialBuild}), so an index created after the last check builds the SSTables once
     * they are added.
     *
     * @param sstables SSTables that aren't live yet, and are about to be added to the table
     * @param complete SSTable-attached indexes known to be complete on the SSTables, e.g. because their writers wrote
     *                 them, which are not validated
     * @param validateChecksum whether to validate the checksums of the index components
     *
     * @return the lock to release once the SSTables are added
     *
     * @throws IllegalStateException if an index is still incomplete on the SSTables after the last build
     * @throws UncheckedIOException if there is a problem validating any on-disk component
     */
    public Lock buildSSTableAttachedIndexesBeforeAdding(Collection<SSTableReader> sstables,
                                                        Set<Index> complete,
                                                        boolean validateChecksum)
    {
        Lock lock = sstableAttachedIndexesAddLock.readLock();
        int builds = 0;
        while (true)
        {
            boolean ready = false;
            lock.lock();
            try
            {
                ready = complete.containsAll(listSSTableAttachedIndexes());
            }
            finally
            {
                if (!ready)
                    lock.unlock();
            }
            if (ready)
                return lock;

            Set<Index> indexes = listSSTableAttachedIndexes();
            if (validateSSTableAttachedIndexes(sstables, builds == MAX_SSTABLE_ATTACHED_INDEX_BUILDS, validateChecksum))
            {
                complete = indexes;
            }
            else
            {
                buildMissingSSTableAttachedIndexes(sstables);
                builds++;
            }
        }
    }

    /**
     * Selects the live SSTables that the initial build of an SSTable-attached index builds, after the SSTables
     * prepared by {@link #buildSSTableAttachedIndexesBeforeAdding} are added to the table.
     *
     * @param select selects the live SSTables to build
     *
     * @return the selected SSTables
     */
    public <T> T selectSSTablesForInitialBuild(Supplier<T> select)
    {
        Lock lock = sstableAttachedIndexesAddLock.writeLock();
        lock.lock();
        try
        {
            return select.get();
        }
        finally
        {
            lock.unlock();
        }
    }

    /**
     * As {@link #selectSSTablesForInitialBuild}, but doesn't wait for SSTables prepared by
     * {@link #buildSSTableAttachedIndexesBeforeAdding} to be added to the table. If any are, this selects nothing and
     * returns {@code null}, but it waits for the selection of another index. This is for callers that shouldn't wait for
     * an add, such as the pre-join task, which then leaves the index to its initial build, which selects the SSTables
     * once they are added.
     *
     * @param select selects the live SSTables to build
     *
     * @return the selected SSTables, or {@code null} if SSTables are being added
     */
    public <T> T trySelectSSTablesForInitialBuild(Supplier<T> select)
    {
        Lock lock = sstableAttachedIndexesAddLock.writeLock();
        while (!Uninterruptibles.tryLockUninterruptibly(lock, 100, TimeUnit.MILLISECONDS))
        {
            if (sstableAttachedIndexesAddLock.getReadLockCount() > 0)
                return null;
        }

        try
        {
            return select.get();
        }
        finally
        {
            lock.unlock();
        }
    }

    /**
     * Builds the missing SSTable-attached indexes of each group, see
     * {@link Index.Group#buildMissingSSTableAttachedIndexes}.
     */
    public void buildMissingSSTableAttachedIndexes(Collection<SSTableReader> sstables)
    {
        for (Index.Group group : indexGroups.values())
        {
            if (hasSSTableAttachedIndex(group))
                group.buildMissingSSTableAttachedIndexes(sstables);
        }
    }

    /**
     * Checks the SSTable-attached indexes of each group, see
     * {@link Index.Group#checkSSTableAttachedIndexesAfterAdding}.
     */
    public void checkSSTableAttachedIndexesAfterAdding(Collection<SSTableReader> sstables)
    {
        for (Index.Group group : indexGroups.values())
        {
            if (hasSSTableAttachedIndex(group))
                group.checkSSTableAttachedIndexesAfterAdding(sstables);
        }
    }

    private static boolean hasSSTableAttachedIndex(Index.Group group)
    {
        for (Index index : group.getIndexes())
        {
            if (index.isSSTableAttached())
                return true;
        }
        return false;
    }

    /**
     * Incrementally builds indexes for the specified SSTables in a blocking fashion.
     * <p>
     * This is similar to {@link #buildIndexesBlocking}, but it is designed to be used in cases where failure will
     * cascade through to failing the containing operation that actuates the build. (ex. streaming and SSTable import)
     * <p>
     * It does not update index build status or queryablility on failure or success and does not call
     * {@link #flushIndexesBlocking(Set, FutureCallback, Set)}, as this is an artifact of the legacy non-SSTable-attached
     * index implementation.
     *
     * @param sstables the SSTables for which indexes must be built
     */
    public void buildSSTableAttachedIndexesBlocking(Collection<SSTableReader> sstables)
    {
        Set<Index> toBuild = indexes.values().stream().filter(Index::isSSTableAttached).collect(Collectors.toSet());

        if (toBuild.isEmpty())
            return;

        logger.info("Submitting incremental index build of {} for data in {}...",
                    commaSeparated(toBuild),
                    sstables.stream().map(SSTableReader::toString).collect(Collectors.joining(",")));

        // Group all building tasks
        Map<Index.IndexBuildingSupport, Set<Index>> byType = new HashMap<>();
        for (Index index : toBuild)
        {
            Set<Index> stored = byType.computeIfAbsent(index.getBuildTaskSupport(), i -> new HashSet<>());
            stored.add(index);
        }

        // Schedule all index building tasks with callbacks to handle success and failure
        List<ListenableFuture<?>> futures = new ArrayList<>(byType.size());
        byType.forEach((buildingSupport, groupedIndexes) ->
        {
            List<SecondaryIndexBuilder> builders = buildingSupport.getParallelIndexBuildTasks(baseCfs, groupedIndexes, sstables, false);
            List<ListenableFuture<?>> builderFutures = builders.stream().map(CompactionManager.instance::submitIndexBuild).collect(Collectors.toList());
            final SettableFuture<Object> build = SettableFuture.create();
            Futures.addCallback(Futures.allAsList(builderFutures), new FutureCallback<Object>()
            {
                @Override
                public void onFailure(Throwable t)
                {
                    logger.warn("Failed to incrementally build indexes {}", groupedIndexes.stream().map(i -> i.getIndexMetadata().name).collect(Collectors.toList()));
                    build.setException(t);
                }

                @Override
                public void onSuccess(Object o)
                {
                    logger.info("Incremental index build of {} completed", groupedIndexes.stream().map(i -> i.getIndexMetadata().name).collect(Collectors.toList()));
                    build.set(o);
                }
            }, ImmediateExecutor.INSTANCE);
            futures.add(build);
        });

        // Finally wait for the index builds to finish
        FBUtilities.waitOnFutures(futures);
    }

    /**
     * Performs a blocking (re)indexing/recovery of the specified SSTables for the specified indexes.
     * <p>
     * If the index doesn't support ALL {@link Index.LoadType} it performs a recovery {@link Index#getRecoveryTaskSupport()}
     * instead of a build {@link Index#getBuildTaskSupport()}
     *
     * @param sstables      the SSTables to be (re)indexed
     * @param indexes       the indexes to be (re)built for the specifed SSTables
     * @param isFullRebuild True if this method is invoked as a full index rebuild, false otherwise
     */
    @SuppressWarnings({"unchecked", "RedundantSuppression"})
    public void buildIndexesBlocking(Collection<SSTableReader> sstables, Set<Index> indexes, boolean isFullRebuild)
    {
        FBUtilities.waitOnFuture(buildIndexesAsync(sstables, indexes, isFullRebuild));
    }

    /**
     * Performs an asynchronous (re)indexing of the specified SSTables for the specified indexes.
     *
     * @param sstables the SSTables to be (re)indexed
     * @param allIndexes the indexes to be (re)built for the specified SSTables
     * @param isFullRebuild True if this method is invoked as a full index rebuild, false otherwise
     */
    private java.util.concurrent.Future<?> buildIndexesAsync(Collection<SSTableReader> sstables, Set<Index> allIndexes, boolean isFullRebuild)
    {
        if (allIndexes.isEmpty())
            return ImmediateFuture.success(null);

        // Mark all indexes as building: this step must happen first, because if any index can't be marked, the whole
        // process needs to abort. Only the marked indexes are built: the others were dropped.
        Set<Index> indexes = markIndexesBuilding(allIndexes, isFullRebuild, false);
        if (indexes.isEmpty())
            return ImmediateFuture.success(null);
        SSTableBuild sstableBuild = isFullRebuild ? null : new SSTableBuild(indexes, sstables);
        if (sstableBuild != null)
            sstableBuildsInProgress.add(sstableBuild);
        try
        {
            return submitIndexBuilds(sstables, indexes, isFullRebuild, sstableBuild);
        }
        catch (Throwable t)
        {
            // Nothing is going to build these SSTables: the end check of a full rebuild must count them.
            if (sstableBuild != null)
                sstableBuildsInProgress.remove(sstableBuild);
            throw t;
        }
    }

    private java.util.concurrent.Future<?> submitIndexBuilds(Collection<SSTableReader> sstables, Set<Index> indexes, boolean isFullRebuild,
                                                             @Nullable SSTableBuild sstableBuild)
    {
        // Build indexes in a try/catch, so that any index not marked as either built or failed will be marked as failed:
        final Set<Index> builtIndexes = Sets.newConcurrentHashSet();
        final Set<Index> unbuiltIndexes = Sets.newConcurrentHashSet();

        logger.info("Submitting index {} of {} for data in {}",
                    isFullRebuild ? "recovery" : "build",
                    Index.joinNames(indexes),
                    sstables.stream().map(SSTableReader::toString).collect(Collectors.joining(",")));

        // Group all building tasks
        Map<Index.IndexBuildingSupport, Set<Index>> byType = new HashMap<>();
        for (Index index : indexes)
        {
            IndexBuildingSupport buildOrRecoveryTask = isFullRebuild
                                                       ? index.getBuildTaskSupport()
                                                       : index.getRecoveryTaskSupport();
            Set<Index> stored = byType.computeIfAbsent(buildOrRecoveryTask, i -> new HashSet<>());
            stored.add(index);
        }

        // Schedule all index building tasks with a callback to mark them as built or failed
        List<ListenableFuture<?>> futures = new ArrayList<>(byType.size());
        byType.forEach((buildingSupport, groupedIndexes) ->
                       {
                           Set<Memtable> switchedBefore = getSwitchedMemtables(groupedIndexes);
                           List<SecondaryIndexBuilder> builders;
                           try
                           {
                               builders = buildingSupport.getParallelIndexBuildTasks(baseCfs, groupedIndexes, sstables, isFullRebuild);
                           }
                           catch (Throwable t)
                           {
                               // Creating the build tasks can fail before anything is submitted (e.g. an SAI rebuild
                               // rejected because a zero-copy stream holds one of its sstables): mark these indexes
                               // failed, as a failed build would, so they don't stay counted as building forever.
                               if (sstableBuild != null)
                                   sstableBuild.removeIndexes(groupedIndexes);
                               unbuiltIndexes.addAll(groupedIndexes);
                               logAndMarkIndexesFailed(groupedIndexes, t, false);
                               SettableFuture<Object> failed = SettableFuture.create();
                               failed.setException(t);
                               futures.add(failed);
                               return;
                           }
                           List<ListenableFuture<?>> builderFutures = new ArrayList<>(builders.size());
                           try
                           {
                               for (SecondaryIndexBuilder builder : builders)
                                   builderFutures.add(CompactionManager.instance.submitIndexBuild(builder));
                           }
                           catch (Throwable t)
                           {
                               // Submitting a builder threw (a rejection gives a cancelled future instead): that
                               // builder and those after it never run, so release what they reserved and mark
                               // these indexes failed now; the builders already submitted run on, without a
                               // callback.
                               if (sstableBuild != null)
                                   sstableBuild.removeIndexes(groupedIndexes);
                               for (SecondaryIndexBuilder notSubmitted : builders.subList(builderFutures.size(), builders.size()))
                               {
                                   try
                                   {
                                       notSubmitted.onNotExecuted();
                                   }
                                   catch (Throwable t2)
                                   {
                                       t.addSuppressed(t2);
                                   }
                               }
                               unbuiltIndexes.addAll(groupedIndexes);
                               logAndMarkIndexesFailed(groupedIndexes, t, false);
                               SettableFuture<Object> failed = SettableFuture.create();
                               Futures.whenAllComplete(builderFutures).run(() -> failed.setException(t), ImmediateExecutor.INSTANCE);
                               futures.add(failed);
                               return;
                           }
                           final SettableFuture<Object> build = SettableFuture.create();
                           // Like allAsList(builderFutures), but done only once every builder is: allAsList fails as
                           // soon as one builder fails, while the others may still be building.
                           ListenableFuture<List<Object>> builds = Futures.whenAllComplete(builderFutures)
                                                                         .callAsync(() -> Futures.allAsList(builderFutures), ImmediateExecutor.INSTANCE);
                           Futures.addCallback(builds, new FutureCallback<Object>()
                           {
                               @Override
                               public void onFailure(Throwable t)
                               {
                                   try
                                   {
                                       // These indexes no longer add the SSTables to their views: remove them from
                                       // the build first, so that the end check of a full rebuild doesn't leave the
                                       // SSTables to it while they are being marked failed.
                                       if (sstableBuild != null)
                                           sstableBuild.removeIndexes(groupedIndexes);
                                       unbuiltIndexes.addAll(groupedIndexes);
                                       logAndMarkIndexesFailed(groupedIndexes, t, false);
                                   }
                                   finally
                                   {
                                       build.setException(t);
                                   }
                               }

                               @Override
                               public void onSuccess(Object o)
                               {
                                   try
                                   {
                                       // first, because the entries of a failed flush are lost at a restart
                                       flushBuiltIndexesBlocking(groupedIndexes, switchedBefore);
                                   }
                                   catch (Throwable t)
                                   {
                                       onFailure(t);
                                       return;
                                   }
                                   try
                                   {
                                       Set<Index> failed = new HashSet<>();
                                       for (Index index : groupedIndexes)
                                       {
                                           if (markIndexBuilt(index, isFullRebuild))
                                               builtIndexes.add(index);
                                           else
                                               failed.add(index);
                                       }
                                       // the SSTables are in the views of these indexes now
                                       if (sstableBuild != null)
                                           sstableBuild.removeIndexes(groupedIndexes);
                                       if (failed.isEmpty())
                                       {
                                           logger.info("Index build of {} completed", Index.joinNames(groupedIndexes));
                                           build.set(o);
                                           return;
                                       }
                                       IllegalStateException failure = failedDuringBuild(failed);
                                       try
                                       {
                                           unbuiltIndexes.addAll(failed);
                                           logAndMarkIndexesFailed(failed, failure, false);
                                       }
                                       finally
                                       {
                                           build.setException(failure);
                                       }
                                   }
                                   catch (Throwable t)
                                   {
                                       // the indexes that aren't marked built are marked failed once every group is done
                                       if (sstableBuild != null)
                                           sstableBuild.removeIndexes(groupedIndexes);
                                       build.setException(t);
                                   }
                               }
                           }, ImmediateExecutor.INSTANCE);
                           futures.add(build);
                       });

        ListenableFuture<List<Object>> allIndexBuilds = Futures.allAsList(futures);
        SettableFuture finalResult = SettableFuture.create();
        // Finish once every group is done: allIndexBuilds fails as soon as one group fails, while the others may
        // still be building.
        Futures.whenAllComplete(futures).run(() -> {
            // (the indexes are marked built or failed by now)
            if (sstableBuild != null)
                sstableBuildsInProgress.remove(sstableBuild);
            try
            {
                finalizeIndexBuild(indexes, builtIndexes, unbuiltIndexes);
                finalResult.setFuture(allIndexBuilds);
            }
            catch (Throwable t)
            {
                finalResult.setException(t);
            }
        }, ImmediateExecutor.INSTANCE);
        return finalResult;
    }

    private void finalizeIndexBuild(Set<Index> indexes, Set<Index> builtIndexes, Set<Index> unbuiltIndexes)
    {
        Exception accumulatedFail = null;
        try
        {
            // Fail any indexes that couldn't be marked
            Set<Index> failedIndexes = Sets.difference(indexes, Sets.union(builtIndexes, unbuiltIndexes));
            if (!failedIndexes.isEmpty())
            {
                logAndMarkIndexesFailed(failedIndexes, accumulatedFail, false);
            }
        }
        catch (Exception e)
        {
            if (accumulatedFail != null)
            {
                accumulatedFail.addSuppressed(e);
            }
            else
            {
                throw e;
            }
        }
    }

    /**
     * The memtables of the index tables that have been switched out and wait for their flush, are being flushed, or
     * couldn't be flushed. The set doesn't keep them in memory after their flush.
     */
    public Set<Memtable> getSwitchedMemtables(Set<Index> indexes)
    {
        Set<Memtable> memtables = Collections.newSetFromMap(new WeakHashMap<>());
        synchronized (baseCfs.getTracker())
        {
            for (Index index : indexes)
                index.getBackingTable().ifPresent(cfs -> {
                    synchronized (cfs.getTracker())
                    {
                        View view = cfs.getTracker().getView();
                        // the last one is the current memtable
                        memtables.addAll(view.liveMemtables.subList(0, Math.max(0, view.liveMemtables.size() - 1)));
                        memtables.addAll(view.flushingMemtables);
                    }
                });
        }
        return memtables;
    }

    /**
     * Flushes the indexes at the end of their build. Also fails if an earlier flush has failed, because it can have
     * had entries of the build.
     *
     * @param switchedBefore the result of {@link #getSwitchedMemtables(Set)} before the build
     */
    public void flushBuiltIndexesBlocking(Set<Index> indexes, Set<Memtable> switchedBefore)
    {
        // Flush the indexes with an asynchronous callback to log the success or failure of the flush
        flushIndexesBlocking(indexes, new FutureCallback()
        {
            String indexNames = StringUtils.join(indexes.stream()
                                                        .map(i -> i.getIndexMetadata().name)
                                                        .collect(Collectors.toList()), ',');

            @Override
            public void onFailure(Throwable ignored)
            {
                logger.info("Index flush of {} failed", indexNames);
            }

            @Override
            public void onSuccess(Object ignored)
            {
                logger.info("Index flush of {} completed", indexNames);
            }
        }, switchedBefore);
    }

    /**
     * Marks the specified indexes as (re)building if:
     * 1) There's no in progress rebuild of any of the given indexes.
     * 2) There's an in progress rebuild but the caller is not a full rebuild.
     * <p>
     * Otherwise, this method invocation fails, as it is not possible to run full rebuilds while other concurrent rebuilds
     * are in progress. Please note this is checked atomically against all given indexes; that is, no index will be marked
     * if even a single one fails.
     * <p>
     * Marking an index as "building" practically means:
     * 1) The index is removed from the "failed" set if this is a full rebuild.
     * 2) The index is removed from the system keyspace built indexes; this only happens if this method is not invoked
     * for a new table initialization, as in such case there's no need to remove it (it is either already not present,
     * or already present because already built).
     * <p>
     * Thread safety is guaranteed by having all methods managing index builds synchronized: being synchronized on
     * the SecondaryIndexManager instance, it means all invocations for all different indexes will go through the same
     * lock, but this is fine as the work done while holding such lock is trivial.
     * <p>
     * {@link #markIndexBuilt(Index, boolean)} or {@link #markIndexFailed(Index, boolean)} should be always called after
     * the rebuilding has finished, so that the index build state can be correctly managed and the index rebuilt.
     *
     * @param allIndexes the index to be marked as building
     * @param isFullRebuild {@code true} if this method is invoked as a full index rebuild, {@code false} otherwise
     * @param isNewCF {@code true} if this method is invoked when initializing a new table/columnfamily (i.e. loading a CF at startup),
     * {@code false} for all other cases (i.e. newly added index)
     * @return the indexes marked as building: those that weren't replaced or removed
     */
    @VisibleForTesting
    public synchronized Set<Index> markIndexesBuilding(Set<Index> allIndexes, boolean isFullRebuild, boolean isNewCF)
    {
        String keyspaceName = baseCfs.getKeyspaceName();
        // markIndexBuilt and markIndexFailed ignore an index that has been replaced by another one with the same name,
        // so it mustn't be counted as building under that name either: its replacement would look as building forever.
        Set<Index> indexes = new HashSet<>();
        for (Index index : allIndexes)
        {
            if (!isReplaced(index))
                indexes.add(index);
        }
        // The same goes for a removed index, whose builds may end after another index of its name is created
        indexes.removeIf(removedIndexes::contains);

        // First step is to validate against concurrent rebuilds; it would be more optimized to do everything on a single
        // step, but we're not really expecting a very high number of indexes, and this isn't on any hot path, so
        // we're favouring readability over performance
        indexes.forEach(index ->
                        {
                            String indexName = index.getIndexMetadata().name;
                            AtomicInteger counter = inProgressBuilds.computeIfAbsent(indexName, ignored -> new AtomicInteger(0));

                            if (counter.get() > 0 && isFullRebuild)
                                throw new IllegalStateException(String.format("Cannot rebuild index %s as another index build for the same index is currently in progress.", indexName));
                        });

        // Second step is the actual marking:
        indexes.forEach(index ->
                        {
                            String indexName = index.getIndexMetadata().name;
                            AtomicInteger counter = inProgressBuilds.computeIfAbsent(indexName, ignored -> new AtomicInteger(0));

                            if (isFullRebuild)
                            {
                                needsFullRebuild.remove(indexName);
                                invalidatedBuilds.remove(index);
                                makeIndexNonQueryable(index, Index.Status.FULL_REBUILD_STARTED);
                            }

                            if (counter.getAndIncrement() == 0 && DatabaseDescriptor.isDaemonInitialized() && !isNewCF)
                                SystemKeyspace.setIndexRemoved(keyspaceName, indexName);
                        });
        return indexes;
    }

    /**
     * Marks the specified index as built if there are no in progress index builds and the index is not failed.
     * {@link #markIndexesBuilding(Set, boolean, boolean)} should always be invoked before this method.
     *
     * @param index the index to be marked as built
     * @param isFullRebuild {@code true} if this method is invoked as a full index rebuild, {@code false} otherwise
     * @return {@code false}, without marking it built, if it is a full rebuild that was invalidated while it ran (see
     * {@link #invalidateRunningBuilds}): the caller marks it failed
     */
    public synchronized boolean markIndexBuilt(Index index, boolean isFullRebuild)
    {
        String indexName = index.getIndexMetadata().name;
        if (isReplaced(index) || removedIndexes.contains(index))
            return true;
        if (isFullRebuild && invalidatedBuilds.remove(index))
            return false;

        if (isFullRebuild)
        {
            makeIndexQueryable(index, Index.Status.BUILD_SUCCEEDED);
            // invalidated meanwhile, maybe after the index was made non-queryable (see invalidateRunningBuilds)
            if (invalidatedBuilds.remove(index))
            {
                makeIndexNonQueryable(index, Index.Status.BUILD_FAILED);
                return false;
            }
        }

        AtomicInteger counter = inProgressBuilds.get(indexName);
        if (counter != null)
        {
            assert counter.get() > 0;
            if (counter.decrementAndGet() == 0)
            {
                inProgressBuilds.remove(indexName);
                if (!needsFullRebuild.contains(indexName) && DatabaseDescriptor.isDaemonInitialized() && Keyspace.isInitialized())
                    SystemKeyspace.setIndexBuilt(baseCfs.getKeyspaceName(), indexName);
            }
        }
        return true;
    }

    /**
     * Fails the full build of the specified index that is running, if a build of it is in progress, when it completes:
     * the index lost data that build may have built already, so the build must not make it queryable. Not
     * synchronized, as {@link #makeIndexNonQueryable}: indexes call it under their own locks.
     */
    public void invalidateRunningBuilds(Index index)
    {
        String indexName = index.getIndexMetadata().name;
        AtomicInteger builds = inProgressBuilds.get(indexName);
        if (builds != null && builds.get() > 0 && !isReplaced(index) && !removedIndexes.contains(index))
            invalidatedBuilds.add(index);
    }

    /**
     * Forgets what invalidated the running build of the specified index so far (see {@link #invalidateRunningBuilds}),
     * when that build looks for what it still has to build: it builds what the index lost before then.
     */
    public void forgetRunningBuildInvalidations(Index index)
    {
        invalidatedBuilds.remove(index);
    }

    private static IllegalStateException failedDuringBuild(Collection<Index> indexes)
    {
        return new IllegalStateException(String.format("Index %s lost data while it was being built, and needs a full rebuild",
                                                       Index.joinNames(indexes)));
    }

    /**
     * Marks the specified index as failed.
     * {@link #markIndexesBuilding(Set, boolean, boolean)} should always be invoked before this method.
     *
     * @param index the index to be marked as built
     * @param isInitialBuild {@code true} if the index failed during its initial build, {@code false} otherwise
     */
    private synchronized void markIndexFailed(Index index, boolean isInitialBuild)
    {
        String indexName = index.getIndexMetadata().name;
        if (isReplaced(index) || removedIndexes.contains(index))
            return;

        AtomicInteger counter = inProgressBuilds.get(indexName);
        if (counter != null)
        {
            assert counter.get() > 0;

            counter.decrementAndGet();

            if (DatabaseDescriptor.isDaemonInitialized())
                SystemKeyspace.setIndexRemoved(baseCfs.getKeyspaceName(), indexName);

            needsFullRebuild.add(indexName);

            if (!index.getSupportedLoadTypeOnFailure(isInitialBuild).supportsWrites() && writableIndexes.remove(indexName) != null)
                logger.info("Index [{}] became not-writable because of failed build.", indexName);

            if (!index.getSupportedLoadTypeOnFailure(isInitialBuild).supportsReads() && queryableIndexes.remove(indexName))
                logger.info("Index [{}] became not-queryable because of failed build.", indexName);

            makeIndexNonQueryable(index, Index.Status.BUILD_FAILED);
        }
    }

    /**
     * Whether the index was dropped and replaced by one of the same name, whose build state (kept by index name) its
     * builds must not change. An index is not replaced while no index of its name is registered.
     */
    private boolean isReplaced(Index index)
    {
        Index registered = indexes.get(index.getIndexMetadata().name);
        return registered != null && registered != index;
    }

    private void logAndMarkIndexesFailed(Set<Index> indexes, Throwable indexBuildFailure, boolean isInitialBuild)
    {
        try
        {
            // (this rethrows a failure caused by an InterruptedException)
            JVMStabilityInspector.inspectThrowable(indexBuildFailure);
        }
        finally
        {
            if (indexBuildFailure != null)
                logger.warn("Index build of {} failed. Please run full index rebuild to fix it.", Index.joinNames(indexes), indexBuildFailure);
            else
                logger.warn("Index build of {} failed. Please run full index rebuild to fix it.", Index.joinNames(indexes));
            indexes.forEach(i -> this.markIndexFailed(i, isInitialBuild));
        }
    }

    /**
     * Marks the specified index as removed.
     *
     * @param index the index to be removed
     */
    private synchronized void markIndexRemoved(Index index)
    {
        String indexName = index.getIndexMetadata().name;
        SystemKeyspace.setIndexRemoved(baseCfs.getKeyspaceName(), indexName);
        queryableIndexes.remove(indexName);
        writableIndexes.remove(indexName);
        needsFullRebuild.remove(indexName);
        inProgressBuilds.remove(indexName);
        invalidatedBuilds.remove(index);
        if (indexes.get(indexName) != index)
            removedIndexes.add(index);
        // remove existing indexing status
        IndexStatusManager.instance.propagateLocalIndexStatus(keyspace.getName(), indexName, Index.Status.DROPPED);
    }

    @Override
    public Index getIndexByName(String indexName)
    {
        return indexes.get(indexName);
    }

    /**
     * Why this node can't serve an index that is in the schema, or null if it can. The other nodes accepted the index:
     * Apache Cassandra creates storage-attached indexes that aren't supported here
     * (see {@link StorageAttachedIndex#isSupportedTarget}), and the class of a custom index may only be installed on them.
     */
    private String unavailabilityReason(IndexMetadata indexDef)
    {
        if (!indexDef.isCustom())
            return null;

        String className = indexDef.getIndexClassName();
        if (IndexMetadata.isSAIIndex(className))
            return StorageAttachedIndex.isSupportedTarget(baseCfs.metadata(), indexDef)
                   ? null
                   : "storage-attached indexes on the whole of a non-frozen collection, or on the vector elements of a collection, aren't supported";

        try
        {
            loadIndexClass(className);
            return null;
        }
        catch (ConfigurationException e)
        {
            // Before the metadata service is initialized, GossipSchemaCoordinator refuses the schema change. A client that
            // writes sstables needs all indexes, and an offline tool none. It opens the tables before it has metadata.
            if (!DatabaseDescriptor.isToolInitialized() && (DatabaseDescriptor.isClientInitialized() || !followsMetadataLog()))
                return null;
            return e.getMessage();
        }
    }

    static Class<? extends Index> loadIndexClass(String className)
    {
        return FBUtilities.classForNameWithoutInitialization(className, "Index", Index.class);
    }

    /**
     * Checks that the class of the given index can be found, unless unknown custom index classes are ignored, and has
     * the constructor that creating the index uses.
     */
    public static void validateIndexClass(IndexMetadata indexDef)
    {
        if (!indexDef.isCustom())
            return;

        Class<? extends Index> indexClass;
        try
        {
            indexClass = loadIndexClass(indexDef.getIndexClassName());
        }
        catch (ConfigurationException e)
        {
            if (INDEX_UNKNOWN_IGNORE.getBoolean())
                return;
            throw e;
        }

        try
        {
            indexClass.getConstructor(ColumnFamilyStore.class, IndexMetadata.class);
        }
        catch (NoSuchMethodException e)
        {
            throw new ConfigurationException(String.format("Index class '%s' has no public constructor taking a ColumnFamilyStore and an IndexMetadata",
                                                           indexClass.getName()), e);
        }
    }

    @Nullable
    private Index createInstance(IndexMetadata indexDef)
    {
        Index newIndex;
        if (indexDef.isCustom())
        {
            assert indexDef.options != null;
            // Find any aliases to the fully qualified index class name:
            String className = IndexMetadata.expandAliases(indexDef.options.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME));
            assert !Strings.isNullOrEmpty(className);

            try
            {
                Class<? extends Index> indexClass;
                try
                {
                    indexClass = loadIndexClass(className);
                }
                catch (ConfigurationException e)
                {
                    // ConfigurationException can only be thrown from loadIndexClass(…)
                    //  anything from the index constructor will get wrapped in an InvocationTargetException
                    if (INDEX_UNKNOWN_IGNORE.getBoolean())
                    {
                        logger.error("Cannot find index type {}, but '{}' is true so creating noop index {}",
                                     className, INDEX_UNKNOWN_IGNORE.getKey(), indexDef.name);

                        indexClass = NoopIndex.class;
                    }
                    else
                    {
                        throw e;
                    }
                }
                Constructor<? extends Index> ctor = indexClass.getConstructor(ColumnFamilyStore.class, IndexMetadata.class);
                newIndex = ctor.newInstance(baseCfs, indexDef);
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        }
        else
        {
            newIndex = CassandraIndex.newIndex(baseCfs, indexDef);
        }
        return newIndex;
    }

    /**
     * Truncate all indexes
     */
    public void truncateAllIndexesBlocking(final long truncatedAt)
    {
        executeAllBlocking(indexes.values().stream(), (index) -> index.getTruncateTask(truncatedAt), null);
    }

    /**
     * Remove all indexes
     */
    public void dropAllIndexes(boolean dropData)
    {
        markAllIndexesRemoved();
        if (dropData)
            invalidateAllIndexesBlocking();

        // TODO: Determine whether "dropData" should guard this or be passed to Group#invalidate()
        indexGroups.forEach((key, group) -> group.invalidate());
    }

    /**
     * unload all indexes without removing index data
     */
    public void unloadAllIndexes()
    {
        executeAllBlocking(indexes.values().stream(), Index::getUnloadTask, null);
        indexGroups.forEach((key, group) -> group.unload());
    }

    @VisibleForTesting
    public void invalidateAllIndexesBlocking()
    {
        executeAllBlocking(indexes.values().stream(), Index::getInvalidateTask, null);
    }

    /**
     * Perform a blocking flush all indexes
     */
    public void flushAllIndexesBlocking()
    {
        flushIndexesBlocking(ImmutableSet.copyOf(indexes.values()));
    }

    /**
     * Perform a blocking flush of selected indexes
     */
    public void flushIndexesBlocking(Set<Index> indexes)
    {
        flushIndexesBlocking(indexes, null, null);
    }

    /**
     * Performs a blocking execution of pre-join tasks of all indexes
     */
    public void executePreJoinTasksBlocking(boolean hadBootstrap)
    {
        logger.debug("Executing pre-join{} tasks for: {}", hadBootstrap ? " post-bootstrap" : "", this.baseCfs);
        executeAllBlocking(indexes.values().stream(), (index) ->
        {
            return index.getPreJoinTask(hadBootstrap);
        }, null);
    }

    private void flushIndexesBlocking(Set<Index> indexes, FutureCallback<Object> callback,
                                      Set<Memtable> switchedBefore)
    {
        if (indexes.isEmpty())
            return;

        List<Future<?>> wait = new ArrayList<>();
        List<Index> nonCfsIndexes = new ArrayList<>();
        Set<Memtable> earlier = new HashSet<>();

        // for each CFS backed index, submit a flush task which we'll wait on for completion
        // for the non-CFS backed indexes, we'll flush those while we wait.
        synchronized (baseCfs.getTracker())
        {
            indexes.forEach(index ->
                            index.getBackingTable()
                                 .map(cfs -> {
                                     // together, so that no other flush comes in between
                                     synchronized (cfs.getTracker())
                                     {
                                         earlier.addAll(getSwitchedMemtables(Collections.singleton(index)));
                                         return wait.add(cfs.forceFlush(ColumnFamilyStore.FlushReason.INDEX_BUILD_COMPLETED));
                                     }
                                 })
                                 .orElseGet(() -> nonCfsIndexes.add(index)));
        }

        executeAllBlocking(nonCfsIndexes.stream(), Index::getBlockingFlushTask, callback);
        FBUtilities.waitOnFutures(wait);

        if (switchedBefore != null)
        {
            // the earlier flushes have ended too, and a memtable that couldn't be flushed is still there
            earlier.removeAll(switchedBefore);
            earlier.removeIf(Memtable::isClean);
            earlier.retainAll(getSwitchedMemtables(indexes));
            if (!earlier.isEmpty())
                throw new IllegalStateException("A flush failed during the build of " + Index.joinNames(indexes));
        }
    }

    /**
     * Performs a blocking flush of all custom indexes
     */
    public void flushAllNonCFSBackedIndexesBlocking(Memtable baseCfsMemtable)
    {
        executeAllBlocking(indexes.values()
                                  .stream()
                                  .filter(index -> index.getBackingTable().isEmpty()),
                           index -> index.getBlockingFlushTask(baseCfsMemtable),
                           null);
    }

    /**
     * @return all indexes which are marked as built and ready to use
     */
    public List<String> getBuiltIndexNames()
    {
        Set<String> allIndexNames = new HashSet<>();
        indexes.values().stream()
               .map(i -> i.getIndexMetadata().name)
               .forEach(allIndexNames::add);
        return SystemKeyspace.getBuiltIndexes(baseCfs.getKeyspaceName(), allIndexNames);
    }

    /**
     * @return all backing Tables used by registered indexes
     */
    public Set<ColumnFamilyStore> getAllIndexColumnFamilyStores()
    {
        Set<ColumnFamilyStore> backingTables = new HashSet<>();
        indexes.values().forEach(index -> index.getBackingTable().ifPresent(backingTables::add));
        return backingTables;
    }

    /**
     * @return if there are ANY indexes registered for this table
     */
    public boolean hasIndexes()
    {
        return !indexes.isEmpty();
    }

    public void indexPartition(DecoratedKey key, Set<Index> indexes, PageSize pageSize)
    {
        indexPartition(key, indexes, pageSize, baseCfs.metadata().regularAndStaticColumns());
    }

    /**
     * When building an index against existing data in sstables, add the given partition to the index
     *
     * @param key the key for the partition being indexed
     * @param indexes the indexes that must be updated
     * @param pageSize the number of {@link Unfiltered} objects to process in a single page
     * @param columns the columns indexed by at least one of the supplied indexes
     */
    public void indexPartition(DecoratedKey key, Set<Index> indexes, PageSize pageSize, RegularAndStaticColumns columns)
    {
        if (logger.isTraceEnabled())
            logger.trace("Indexing partition {}", baseCfs.metadata().partitionKeyType.getString(key.getKey()));

        if (!indexes.isEmpty())
        {
            // the row cache is invalidated only after this for sstables that were streamed or imported, so it can lack
            // their rows
            baseCfs.invalidateCachedPartition(key);

            SinglePartitionReadCommand cmd = SinglePartitionReadCommand.create(baseCfs.metadata(),
                                                                               FBUtilities.nowInSeconds(),
                                                                               ColumnFilter.selection(columns),
                                                                               RowFilter.none(),
                                                                               DataLimits.NONE,
                                                                               key,
                                                                               new ClusteringIndexSliceFilter(Slices.ALL, false),
                                                                               PotentialTxnConflicts.ALLOW);

            long nowInSec = cmd.nowInSec();
            boolean readStatic = false;

            SinglePartitionPager pager = new SinglePartitionPager(cmd, null, ProtocolVersion.CURRENT);
            while (!pager.isExhausted())
            {
                UnfilteredRowIterator partition;
                try (ReadExecutionController controller = cmd.executionController();
                     UnfilteredPartitionIterator page = pager.fetchPageUnfiltered(baseCfs.metadata(), pageSize, controller))
                {
                    if (!page.hasNext())
                        break;

                    try (UnfilteredRowIterator onePartition = page.next())
                    {
                        partition = ImmutableBTreePartition.create(onePartition).unfilteredIterator();
                    }
                }

                try (WriteContext ctx = keyspace.getWriteHandler().createContextForIndexing())
                {
                    {
                        Set<Index.Indexer> indexers = new HashSet<>(indexGroups.size());

                        for (Index.Group g : indexGroups.values())
                        {
                            Index.Indexer indexerFor = g.indexerFor(indexes::contains,
                                                                    key,
                                                                    partition.columns(),
                                                                    nowInSec,
                                                                    ctx,
                                                                    IndexTransaction.Type.UPDATE,
                                                                    null);
                            if (indexerFor != null)
                                indexers.add(indexerFor);
                        }

                        // Short-circuit empty partitions if static row is processed or isn't read
                        if (!readStatic && partition.isEmpty() && partition.staticRow().isEmpty())
                            break;

                        indexers.forEach(Index.Indexer::begin);

                        if (!readStatic)
                        {
                            if (!partition.staticRow().isEmpty())
                                indexers.forEach(indexer -> indexer.insertRow(partition.staticRow()));
                            indexers.forEach((Index.Indexer i) -> i.partitionDelete(partition.partitionLevelDeletion()));
                            readStatic = true;
                        }

                        MutableDeletionInfo.Builder deletionBuilder = MutableDeletionInfo.builder(partition.partitionLevelDeletion(), baseCfs.getComparator(), false);

                        while (partition.hasNext())
                        {
                            Unfiltered unfilteredRow = partition.next();

                            if (unfilteredRow.isRow())
                            {
                                Row row = (Row) unfilteredRow;
                                indexers.forEach(indexer -> indexer.insertRow(row));
                            }
                            else
                            {
                                assert unfilteredRow.isRangeTombstoneMarker();
                                RangeTombstoneMarker marker = (RangeTombstoneMarker) unfilteredRow;
                                deletionBuilder.add(marker);
                            }
                        }

                        MutableDeletionInfo deletionInfo = deletionBuilder.build();
                        if (deletionInfo.hasRanges())
                        {
                            Iterator<RangeTombstone> iter = deletionInfo.rangeIterator(false);
                            while (iter.hasNext())
                            {
                                RangeTombstone rt = iter.next();
                                indexers.forEach(indexer -> indexer.rangeTombstone(rt));
                            }
                        }

                        indexers.forEach(Index.Indexer::finish);
                    }
                }
                finally
                {
                    if (partition != null)
                    {
                        partition.close();
                    }
                }
            }
        }
    }

    /**
     * Returns the page size used when indexing an entire partition.
     */
    public PageSize calculateIndexingPageSize()
    {
        return FORCE_DEFAULT_INDEXING_PAGE_SIZE.getBoolean() ? DEFAULT_PAGE_SIZE : INDEXING_PAGE_SIZE;
    }

    /**
     * Delete all data from all indexes for this partition.
     * For when cleanup rips a partition out entirely.
     * <p>
     * TODO : improve cleanup transaction to batch updates and perform them async
     */
    public void deletePartition(UnfilteredRowIterator partition, long nowInSec)
    {
        if (!handles(IndexTransaction.Type.CLEANUP))
            return;

        // we need to acquire memtable lock because secondary index deletion may
        // cause a race (see CASSANDRA-3712). This is done internally by the
        // index transaction when it commits
        CleanupTransaction indexTransaction = newCleanupTransaction(partition.partitionKey(),
                                                                    partition.columns(),
                                                                    nowInSec);
        indexTransaction.start();
        indexTransaction.onPartitionDeletion(DeletionTime.build(FBUtilities.timestampMicros(), nowInSec));
        indexTransaction.commit();

        while (partition.hasNext())
        {
            Unfiltered unfiltered = partition.next();
            if (unfiltered.kind() != Unfiltered.Kind.ROW)
                continue;

            indexTransaction = newCleanupTransaction(partition.partitionKey(),
                                                     partition.columns(),
                                                     nowInSec);
            indexTransaction.start();
            indexTransaction.onRowDelete((Row) unfiltered);
            indexTransaction.commit();
        }
    }

    /**
     * Called at query time to choose which (if any) of the registered index implementations to use for a given query.
     * <p>
     * This is a two-step processes, firstly compiling the set of searchable indexes then choosing the one which reduces
     * the search space the most.
     * <p>
     * In the first phase, if the command's RowFilter contains any custom index expressions, the indexes that they
     * specify are automatically included. Following that, the registered indexes are filtered to include only those
     * which support the standard expressions in the RowFilter.
     * <p>
     * The filtered set then sorted by selectivity, as reported by the Index implementations' getEstimatedResultRows
     * method.
     * Once we have the filtered set of indexes, one is selected as the best one according to the following rules:
     * <ol>
     *     <li>An index included by the query's index hints is better than an index not included by the hints.</li>
     *     <li>If it's a contains restriction, then a non-analyzed index is better. See CNDB-13925 for details.</li>
     *     <li>An index more selective according to {@link Index#getEstimatedResultRows()} is better. This is done
     *     accordingly to the {@link Index.QueryPlan#getEstimatedResultRows()} method. Please note that some index
     *     implementations (SAI) will always return -1 for that method to prioritize themselves. Third party
     *     implementations can also return similar fixed values. See CNDB-14764 for details.</li>
     * </ol>
     * <p>
     * Implementation specific validation of the target expression, either custom or standard, by the selected
     * index should be performed in the searcherFor method to ensure that we pick the right index regardless of
     * the validity of the expression.
     * <p>
     * This method is only called once during the lifecycle of a ReadCommand and the result is
     * cached for future use when obtaining a Searcher, getting the index's underlying CFS for
     * ReadOrderGroup, or an estimate of the result size from an average index query.
     *
     * @param rowFilter RowFilter of the command to be executed
     * @return the best available index query plan for the row filter, or {@code null} if none of the registered indexes
     * can support the command.
     */
    public Index.QueryPlan getBestIndexQueryPlanFor(RowFilter rowFilter)
    {
        if (indexes.isEmpty() || rowFilter.isEmpty())
            return null;

        for (RowFilter.Expression expression : rowFilter.expressions())
        {
            if (expression.isCustom())
            {
                // Only a single custom expression is allowed per query and, if present,
                // we want to always favour the index specified in such an expression
                RowFilter.CustomExpression customExpression = (RowFilter.CustomExpression) expression;
                logger.trace("Command contains a custom index expression, using target index {}", customExpression.getTargetIndex().name);
                Tracing.trace("Command contains a custom index expression, using target index {}", customExpression.getTargetIndex().name);
                Index.Group group = getIndexGroup(customExpression.getTargetIndex());
                return group == null ? null : group.queryPlanFor(rowFilter);
            }
        }

        Set<Index.QueryPlan> queryPlans = new HashSet<>(indexGroups.size());
        for (Index.Group g : indexGroups.values())
        {
            Index.QueryPlan queryPlan = g.queryPlanFor(rowFilter);

            if (queryPlan != null)
                queryPlans.add(queryPlan);
        }

        if (queryPlans.isEmpty())
        {
            logger.trace("No applicable indexes found");
            Tracing.trace("No applicable indexes found");
            return null;
        }

        // Prepare a plan comparator based first on the user-provided hints, which will prefer the plan closest to
        // satisfying the index hints, then on rules about peference of non-analyzed indexes over analyzed indexes for
        // CONTAINS operators as described by CNDB-13925, and finally on the index-provided selectivity, which will
        // prefer the most selective index.
        // Selectivity is determined by the Index#getEstimatedResultRows() method. Please note that some index
        // implementations (SASI and SAI) will always return -1 for that method to prioritize themselves. Third party
        // implementations can also return similar fixed values. See CNDB-14764 for details.
        // We let pass plans that don't satisfy the index hints so we can provide a better error message later,
        // at the validation at the end of this method. That validation will be done over the plan that is closest to
        // satisfying the index hints, so the error message will only complain about the missing parts.
        // Nodes below DS 10 only apply an analyzer with the index it comes from (see RowFilter#requiresIndexBelowDS10),
        // so while the read may contact them, analyzed indexes aren't put after the others for CONTAINS. The SAI plan
        // then comes first unless sai_options.prioritize_over_legacy_index is off.
        boolean analyzedIndexRequired = queryPlans.size() > 1 && rowFilter.requiresIndexBelowDS10(baseCfs.getKeyspaceName());
        Comparator<Index.QueryPlan> planComparator = rowFilter.indexHints.comparator()
                                                              .thenComparing((Index.QueryPlan plan) -> analyzedIndexRequired || !hasAnalyzerOnContains(plan, rowFilter))
                                                              .thenComparing(Comparator.<Index.QueryPlan>naturalOrder().reversed());

        // find the best plan
        Index.QueryPlan selected = queryPlans.size() == 1
                                   ? Iterables.getOnlyElement(queryPlans)
                                   : queryPlans.stream()
                                               .max(planComparator)
                                               .orElseThrow(() -> new AssertionError("Could not select an index plan."));

        // pay for an additional threadlocal get() rather than build the strings unnecessarily
        if (Tracing.isTracing())
        {
            StringJoiner joiner = new StringJoiner(",");

            for (Index.QueryPlan p : queryPlans)
                joiner.add(commaSeparated(p.getIndexes()) + ':' + p.getEstimatedResultRows());

            Tracing.trace("Index mean cardinalities are {}. Scanning with {}.",
                          joiner.toString(), commaSeparated(selected.getIndexes()));
        }

        return selected;
    }

    private static boolean hasAnalyzerOnContains(Index.QueryPlan plan, RowFilter rowFilter)
    {
        for (RowFilter.Expression expression : rowFilter.expressions())
        {
            if (expression.isAnyContains())
            {
                for (Index index : plan.getIndexes())
                {
                    if (index.supportsExpression(expression) && index.isAnalyzed())
                        return true;
                }
            }
        }
        return false;
    }

    private static String commaSeparated(Collection<Index> indexes)
    {
        StringJoiner joiner = new StringJoiner(",");

        for (Index i : indexes)
            joiner.add(i.getIndexMetadata().name);

        return joiner.toString();
    }

    public Optional<Index> getBestIndexFor(ColumnMetadata column, Operator operator)
    {
        return IndexHints.NONE.getBestIndexFor(indexes.values(), i -> i.supportsExpression(column, operator), operator.isAnyContains());
    }

    @Override
    public Optional<Index> getBestIndexFor(ColumnMetadata column, Operator operator, IndexHints hints)
    {
        return hints.getBestIndexFor(indexes.values(), i -> i.supportsExpression(column, operator), operator.isAnyContains());
    }

    public boolean isSaiIndexed(RowFilter.Expression expression, IndexHints hints)
    {
        return getBestIndexFor(expression, hints, StorageAttachedIndex.class).isPresent();
    }

    public <T extends Index> Optional<T> getBestIndexFor(RowFilter.Expression expression, IndexHints hints, Class<T> indexType)
    {
        return hints.getBestIndexFor(indexes.values(),
                                     i -> i.supportsExpression(expression) && indexType.isInstance(i),
                                     expression.isAnyContains())
                         .map(indexType::cast);
    }

    /**
     * Called at write time to ensure that values present in the update
     * are valid according to the rules of all registered indexes which
     * will process it. The partition key as well as the clustering and
     * cell values for each row in the update may be checked by index
     * implementations
     *
     * @param update PartitionUpdate containing the values to be validated by registered Index implementations
     * @param state state related to the client connection
     */
    @Override
    public void validate(PartitionUpdate update, ClientState state) throws InvalidRequestException
    {
        if (indexes.isEmpty())
            return;
        for (Index index : indexes.values())
            index.validate(update, state);
    }

    /*
     * IndexRegistry methods
     */
    @Override
    public void registerIndex(Index index, Index.Group.Key groupKey, Supplier<Index.Group> groupSupplier)
    {
        String name = index.getIndexMetadata().name;
        indexes.put(name, index);
        removedIndexes.remove(index);
        updatePreparesWrites();
        logger.trace("Registered index {}", name);

        // instantiate and add the index group if it hasn't been already added
        Index.Group group = indexGroups.computeIfAbsent(groupKey, k -> groupSupplier.get());

        // add the created index to its group
        group.addIndex(index);
    }

    @Override
    public void unregisterIndex(Index removed, Index.Group.Key groupKey)
    {
        Index.Group group = indexGroups.get(groupKey);
        if (group != null && group.containsIndex(removed))
        {
            // Remove the index from non-singleton groups...
            group.removeIndex(removed);

            // if no more indexes left in the group, remove it
            if (group.getIndexes().isEmpty())
            {
                Index.Group removedGroup = indexGroups.remove(groupKey);
                if (removedGroup != null)
                    removedGroup.invalidate();
            }
        }
    }

    public Index getIndex(@Nonnull IndexMetadata metadata)
    {
        return indexes.get(metadata.name);
    }

    public Collection<Index> listIndexes()
    {
        return ImmutableSet.copyOf(indexes.values());
    }

    @Override
    public Collection<Index> listNotExcludedIndexes(IndexHints hints)
    {
        if (indexes.isEmpty())
            return Collections.emptySet();

        if (hints == IndexHints.NONE || hints.excluded.isEmpty())
            return listIndexes();

        ImmutableSet.Builder<Index> builder = ImmutableSet.builder();
        for (Index index : indexes.values())
        {
            if (!hints.excludes(index))
                builder.add(index);
        }
        return builder.build();
    }

    public Set<Index.Group> listIndexGroups()
    {
        return ImmutableSet.copyOf(indexGroups.values());
    }

    public Index.Group getIndexGroup(Index.Group.Key key)
    {
        return indexGroups.get(key);
    }

    /**
     * Returns the {@link Index.Group} the specified index belongs to, as specified during registering with
     * {@link #registerIndex(Index, Index.Group.Key, Supplier)}.
     *
     * @param metadata the index metadata
     * @return the group the index belongs to, or {@code null} if the index is not registered or if it hasn't been
     * associated to any group
     */
    @Nullable
    public Index.Group getIndexGroup(@Nonnull IndexMetadata metadata)
    {
        Index index = getIndex(metadata);
        return index == null ? null : getIndexGroup(index);
    }

    @VisibleForTesting
    public boolean needsFullRebuild(String index)
    {
        return needsFullRebuild.contains(index);
    }

    public Index.Group getIndexGroup(Index index)
    {
        for (Index.Group g : indexGroups.values())
            if (g.containsIndex(index))
                return g;

        return null;
    }

    /*
     * Handling of index updates.
     * Implementations of the various IndexTransaction interfaces, for keeping indexes in sync with base data
     * during updates, compaction and cleanup. Plus factory methods for obtaining transaction instances.
     */

    /**
     * Whether {@link #prepareWrite} has anything to do for this table: true iff a registered index answers true
     * to {@link Index#preparesWrites()}. A volatile read, nothing else -- the write path checks it for every
     * partition update it applies.
     */
    public boolean preparesWrites()
    {
        return preparesWrites;
    }

    private void updatePreparesWrites()
    {
        boolean any = false;
        for (Index index : indexes.values())
            any |= index.preparesWrites();
        preparesWrites = any;
    }

    /**
     * Offers {@code update} to every writable index that {@linkplain Index#preparesWrites prepares writes},
     * BEFORE the enclosing mutation is appended to the commit log (see {@link Index#prepareWrite}). Called by
     * the keyspace write handler, and only when {@link #preparesWrites()} is true, with the same writability
     * test {@link #newUpdateTransaction} will apply, so an index is prepared for exactly the updates it will
     * later be asked an {@link Index.Indexer} for.
     * <p>
     * The handles the indexes return are added to {@code handles}, keyed by index (identity), which the caller
     * puts in the {@link CassandraWriteContext} of the mutation for {@link CassandraWriteContext#takePreparedWrite}.
     * The map is created lazily, when the first index actually returns a handle, and only then.
     * <p>
     * If an index throws, the handles already collected for this mutation -- including those of other tables,
     * {@code handles} being per mutation -- are {@linkplain #abortPreparedWrites aborted} and the map emptied
     * before the exception propagates: the write is failing before anything was persisted.
     *
     * @param handles the mutation's handles collected so far, or null if none yet
     * @return {@code handles}, or the map created for the first handle; null if there is still none
     */
    public @Nullable Map<Index, Index.PreparedWrite> prepareWrite(PartitionUpdate update,
                                                                   WriteOptions options,
                                                                   WriteOrigin origin,
                                                                   @Nullable Map<Index, Index.PreparedWrite> handles)
    {
        try
        {
            for (Index index : indexes.values())
            {
                if (!index.preparesWrites() || !writableIndexes.containsKey(index.getIndexMetadata().name))
                    continue;
                Index.PreparedWrite handle = index.prepareWrite(update, options, origin);
                if (handle == null)
                    continue;
                if (handles == null)
                    handles = new IdentityHashMap<>(2);
                handles.put(index, handle);
            }
            return handles;
        }
        catch (Throwable t)
        {
            if (handles != null)
            {
                abortPreparedWrites(handles);
                handles.clear();
            }
            throw t;
        }
    }

    /**
     * Tells each index that the handle it returned from {@link Index#prepareWrite} will not be taken back in
     * {@link Index#indexerFor} (see {@link Index#abortWrite}). Never throws: an index failing to abort is
     * logged, and the others are still told.
     */
    public static void abortPreparedWrites(Map<Index, Index.PreparedWrite> handles)
    {
        for (Map.Entry<Index, Index.PreparedWrite> entry : handles.entrySet())
        {
            try
            {
                entry.getKey().abortWrite(entry.getValue());
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                logger.error("Index {} failed to abort a prepared write", entry.getKey().getIndexMetadata().name, t);
            }
        }
    }

    /**
     * Transaction for updates on the write path.
     */
    public UpdateTransaction newUpdateTransaction(PartitionUpdate update, WriteContext ctx, long nowInSec, Memtable memtable)
    {
        if (!hasIndexes())
            return UpdateTransaction.NO_OP;

        List<Index.Indexer> indexers = new ArrayList<>(indexGroups.size());

        for (Index.Group g : indexGroups.values())
        {
            Index.Indexer indexer = g.indexerFor(writableIndexSelector(),
                                                 update,
                                                 nowInSec,
                                                 ctx,
                                                 IndexTransaction.Type.UPDATE,
                                                 memtable);
            if (indexer != null)
                indexers.add(indexer);
        }

        if (indexers.isEmpty())
            return UpdateTransaction.NO_OP;
        boolean atomicMemtable = memtable != null && memtable.appliesUpdatesAtomically();
        boolean atomicOnRequest = !atomicMemtable && memtable != null && memtable.appliesUpdatesAtomicallyOnRequest();
        return new WriteTimeTransaction(atomicMemtable, atomicOnRequest, indexers.toArray(Index.Indexer[]::new));
    }

    private Predicate<Index> writableIndexSelector()
    {
        return index -> writableIndexes.containsKey(index.getIndexMetadata().name);
    }

    /**
     * Transaction for use when merging rows during compaction
     */
    public CompactionTransaction newCompactionTransaction(DecoratedKey key,
                                                          RegularAndStaticColumns regularAndStaticColumns,
                                                          int versions,
                                                          long nowInSec)
    {
        // the check for whether there are any registered indexes is already done in CompactionIterator
        return new IndexGCTransaction(key, regularAndStaticColumns, keyspace, versions, nowInSec, listIndexGroups(), writableIndexSelector());
    }

    /**
     * Transaction for use when removing partitions during cleanup
     */
    public CleanupTransaction newCleanupTransaction(DecoratedKey key,
                                                    RegularAndStaticColumns regularAndStaticColumns,
                                                    long nowInSec)
    {
        if (!hasIndexes())
            return CleanupTransaction.NO_OP;

        return new CleanupGCTransaction(key, regularAndStaticColumns, keyspace, nowInSec, listIndexGroups(), writableIndexSelector());
    }

    /**
     * @param type index transaction type
     * @return true if at least one of the indexes will be able to handle given index transaction type
     */
    public boolean handles(IndexTransaction.Type type)
    {
        for (Index.Group group : indexGroups.values())
        {
            if (group.handles(type))
                return true;
        }
        return false;
    }

    /** The indexes and SSTables of a build that isn't a full rebuild (see {@link #sstablesOfBuildsInProgress}). */
    private static final class SSTableBuild
    {
        final Set<String> indexes;
        final Set<Descriptor> sstables;

        SSTableBuild(Set<Index> indexes, Collection<SSTableReader> sstables)
        {
            this.indexes = Sets.newConcurrentHashSet();
            indexes.forEach(index -> this.indexes.add(index.getIndexMetadata().name));
            this.sstables = new HashSet<>();
            sstables.forEach(sstable -> this.sstables.add(sstable.descriptor));
        }

        /** Removes the indexes of a building-support group whose build is done; the other groups may still be building. */
        void removeIndexes(Set<Index> done)
        {
            done.forEach(index -> indexes.remove(index.getIndexMetadata().name));
        }
    }

    /// Records an index's failure, suppressed by the first one. Only an `OutOfMemoryError` ends the delivery, not what
    /// else the inspection throws (an `UncheckedInterruptedException` for an interrupt).
    public static Throwable addFailure(@Nullable Throwable failures, Throwable t)
    {
        try
        {
            JVMStabilityInspector.inspectThrowable(t);
        }
        catch (OutOfMemoryError e)
        {
            throw e;
        }
        catch (Throwable inspection)
        {
            // the failure itself is recorded below
        }
        return Throwables.merge(failures, t);
    }

    /**
     * A single use transaction for processing a partition update on the regular write path
     */
    private static final class WriteTimeTransaction implements UpdateTransaction
    {
        private static final Index.Indexer[] NO_INDEXERS = new Index.Indexer[0];

        private final Index.Indexer[] indexers;
        /// The indexers that get each event as it arrives.
        private final Index.Indexer[] immediateIndexers;
        /// The indexers whose events are held in [#pendingEvents]: all of them on a memtable that applies updates
        /// atomically ([#commit] delivers the events, [#abort] drops them), and on one that does so on request, those
        /// that [require atomic updates][Index.Indexer#requiresAtomicUpdates] (see [#onApplied]).
        private final Index.Indexer[] heldIndexers;
        /// Whether the memtable applies every update atomically, and [#commit] delivers the held events.
        private final boolean atomicMemtable;
        /// Whether events are held for the [#heldIndexers]: on a memtable that applies updates atomically, and on one
        /// that does so on request once it has asked [#requiresAtomicApply]; until then they get events as they arrive.
        private boolean holding;
        /// The held events not yet delivered, or null if there are no [#heldIndexers].
        @Nullable
        private final List<Consumer<Index.Indexer>> pendingEvents;
        /// The failures of the held indexers in [#onApplied], reported by [#commit], or null.
        @Nullable
        private Throwable appliedFailures;
        final Row.Builder toRemove = BTreeRow.sortedBuilder();
        final Row.Builder toInsert = BTreeRow.sortedBuilder();
        boolean rowUpdated = false;
        boolean rowExisted = true;

        /// @param atomicMemtable whether the memtable applies updates atomically
        /// @param atomicOnRequest whether the memtable applies updates atomically on request, if it doesn't always
        private WriteTimeTransaction(boolean atomicMemtable, boolean atomicOnRequest, Index.Indexer... indexers)
        {
            this.atomicMemtable = atomicMemtable;
            // don't allow null indexers, if we don't need any use a NullUpdater object
            for (Index.Indexer indexer : indexers) assert indexer != null;
            this.indexers = indexers;

            if (atomicMemtable)
            {
                this.heldIndexers = indexers;
                this.immediateIndexers = NO_INDEXERS;
            }
            else if (atomicOnRequest)
            {
                this.heldIndexers = select(indexers, true);
                this.immediateIndexers = heldIndexers.length == 0 ? indexers : select(indexers, false);
            }
            else
            {
                this.heldIndexers = NO_INDEXERS;
                this.immediateIndexers = indexers;
            }
            this.pendingEvents = heldIndexers.length > 0 ? new ArrayList<>() : null;
            this.holding = atomicMemtable;
        }

        /// The indexers that do, or don't, [require atomic updates][Index.Indexer#requiresAtomicUpdates].
        private static Index.Indexer[] select(Index.Indexer[] indexers, boolean requiresAtomicUpdates)
        {
            int count = 0;
            for (Index.Indexer indexer : indexers)
                if (indexer.requiresAtomicUpdates() == requiresAtomicUpdates)
                    count++;
            if (count == indexers.length)
                return indexers;
            if (count == 0)
                return NO_INDEXERS;
            Index.Indexer[] selected = new Index.Indexer[count];
            int i = 0;
            for (Index.Indexer indexer : indexers)
                if (indexer.requiresAtomicUpdates() == requiresAtomicUpdates)
                    selected[i++] = indexer;
            return selected;
        }

        public void start()
        {
            for (Index.Indexer indexer : indexers)
                indexer.begin();
        }

        @Override
        public boolean requiresAtomicApply()
        {
            if (atomicMemtable || pendingEvents == null)
                return false;
            // The memtable asks before the first event; from now on it must report the merge it applies.
            assert !rowUpdated && pendingEvents.isEmpty() : "requiresAtomicApply() asked after the first event";
            holding = true;
            return true;
        }

        @Override
        public void onAttemptLost()
        {
            if (!holding)
                return;
            // The last row of the attempt goes to the immediate indexers now rather than with the next attempt's first
            // event. The held indexers never see the attempt.
            maybeCompleteRow();
            pendingEvents.clear();
        }

        @Override
        public void onApplied()
        {
            if (!holding)
                return;
            // The memtable has applied the update, so an indexer that fails on one event must not cost the other
            // events, or the other indexers: deliver everything, and report the failures in commit().
            Throwable failures = null;
            try
            {
                maybeCompleteRow();
            }
            catch (Throwable t)
            {
                failures = addFailure(failures, t);
            }
            appliedFailures = deliverPendingEvents(failures);
        }

        public void onPartitionDeletion(DeletionTime deletionTime)
        {
            maybeCompleteRow();
            deliver(indexer -> indexer.partitionDelete(deletionTime));
        }

        public void onRangeTombstone(RangeTombstone tombstone)
        {
            maybeCompleteRow();
            deliver(indexer -> indexer.rangeTombstone(tombstone));
        }

        public void onInserted(Row row)
        {
            maybeCompleteRow();
            deliver(indexer -> indexer.insertRow(row));
        }

        public void onUpdated(Row existing, Row updated)
        {
            startRow(existing.clustering(), existing.primaryKeyLivenessInfo(), existing.deletion(), updated.primaryKeyLivenessInfo(), updated.deletion());
            // diff listener collates the columns to be added & removed from the indexes
            RowDiffListener diffListener = new RowDiffListener()
            {
                public void onPrimaryKeyLivenessInfo(int i, Clustering clustering, LivenessInfo merged, LivenessInfo original)
                {
                }

                public void onDeletion(int i, Clustering clustering, Row.Deletion merged, Row.Deletion original)
                {
                }

                public void onComplexDeletion(int i, Clustering clustering, ColumnMetadata column, DeletionTime merged, DeletionTime original)
                {
                }

                public void onCell(int i, Clustering clustering, Cell merged, Cell original)
                {
                    onCellUpdate(original, merged);
                }
            };
            Rows.diff(diffListener, updated, existing);
            maybeCompleteRow();
        }

        private void deliver(Consumer<Index.Indexer> event)
        {
            if (!holding)
            {
                for (Index.Indexer indexer : indexers)
                    event.accept(indexer);
                return;
            }
            // Held first, so that an immediate indexer that fails on the last row in onApplied() doesn't cost the held
            // indexers the event.
            pendingEvents.add(event);
            for (Index.Indexer indexer : immediateIndexers)
                event.accept(indexer);
        }

        /// Delivers the held events to every held indexer, even if some fail, and records the failures.
        @Nullable
        private Throwable deliverPendingEvents(@Nullable Throwable failures)
        {
            for (Consumer<Index.Indexer> event : pendingEvents)
            {
                for (Index.Indexer indexer : heldIndexers)
                {
                    try
                    {
                        event.accept(indexer);
                    }
                    catch (Throwable t)
                    {
                        failures = addFailure(failures, t);
                    }
                }
            }
            pendingEvents.clear();
            return failures;
        }

        private void maybeCompleteRow()
        {
            if (rowUpdated)
            {
                if (rowExisted)
                {
                    Row oldRow = toRemove.build();
                    Row newRow = toInsert.build();
                    if (newRow != null && !newRow.isEmpty())
                    {
                        deliver(indexer -> indexer.updateRow(oldRow, newRow));
                    }
                    else if (oldRow != null && oldRow.columnCount() > 0)
                    {
                        // The memtable removed data of the row and wrote nothing in its place: not an update of
                        // the row, indexes only see it if they ask for it (see Index.Indexer#removeRowData).
                        deliver(indexer -> indexer.removeRowData(oldRow));
                    }
                }
                else
                {
                    Row newRow = toInsert.build();
                    deliver(indexer -> indexer.insertRow(newRow));
                }
                rowUpdated = false;
            }
        }

        public void startRow(Clustering clustering,
                             LivenessInfo existingLiveness,
                             Row.Deletion existingDeletion,
                             LivenessInfo updatedLiveness,
                             Row.Deletion updatedDeletion)
        {
            maybeCompleteRow();
            toInsert.newRow(clustering);
            toInsert.addPrimaryKeyLivenessInfo(updatedLiveness);
            toInsert.addRowDeletion(updatedDeletion);
            if (existingLiveness != null)
            {
                toRemove.newRow(clustering);
                toRemove.addPrimaryKeyLivenessInfo(existingLiveness);
                toRemove.addRowDeletion(existingDeletion);
                rowExisted = true;
            }
            else
                rowExisted = false;
            rowUpdated = true;
        }

        public void onCellUpdate(Cell<?> original, Cell<?> merged)
        {
            if (merged != null && !merged.equals(original))
                toInsert.addCell(merged);

            if (rowExisted && merged == null || (original != null && shouldCleanupOldValue(original, merged)))
                toRemove.addCell(original);
        }

        public void onComplexColumnDeletion(ColumnMetadata column, DeletionTime deletionTime)
        {
            toInsert.addComplexDeletion(column, deletionTime);
        }

        public void commit()
        {
            Throwable failures = appliedFailures;
            try
            {
                maybeCompleteRow();
            }
            catch (Throwable t)
            {
                failures = addFailure(failures, t);
            }

            if (pendingEvents != null)
            {
                if (atomicMemtable)
                {
                    // The memtable has already applied the update, so an indexer that fails on one event must not cost
                    // the other events, or the other indexers: deliver everything, then report the first failure.
                    failures = deliverPendingEvents(failures);
                }
                else
                {
                    // onApplied() delivered the events of the merge the memtable applied. Anything left belongs to a
                    // merge it didn't apply, because the update failed.
                    pendingEvents.clear();
                }
            }

            Throwables.maybeFail(finish(failures));
        }

        @Override
        public void abort()
        {
            if (!atomicMemtable)
            {
                // Only memtables that apply updates atomically call abort(). For others, the events of the immediate
                // indexers were delivered as they arrived and cannot be taken back.
                commit();
                return;
            }

            // Drop the events, including the row being built. The indexers saw begin(), so end with finish(), as an
            // update with no events.
            rowUpdated = false;
            pendingEvents.clear();
            Throwables.maybeFail(finish(null));
        }

        @Override
        public void afterPut()
        {
            Throwable failures = null;
            for (Index.Indexer indexer : indexers)
            {
                try
                {
                    indexer.afterPut();
                }
                catch (Throwable t)
                {
                    failures = addFailure(failures, t);
                }
            }
            Throwables.maybeFail(failures);
        }

        /// Calls finish() on every indexer, even if some fail, and records their failures.
        @Nullable
        private Throwable finish(@Nullable Throwable failures)
        {
            for (Index.Indexer indexer : indexers)
            {
                try
                {
                    indexer.finish();
                }
                catch (Throwable t)
                {
                    failures = addFailure(failures, t);
                }
            }
            return failures;
        }

        private <V1, V2> boolean shouldCleanupOldValue(Cell<V1> oldCell, Cell<V2> newCell)
        {
            // If either the value or timestamp is different, then we
            // should delete from the index. If not, then we can infer that
            // at least one of the cells is an ExpiringColumn and that the
            // difference is in the expiry time. In this case, we don't want to
            // delete the old value from the index as the tombstone we insert
            // will just hide the inserted value.
            // Completely identical cells (including expiring columns with
            // identical ttl & localExpirationTime) will not get this far due
            // to the oldCell.equals(newCell) in StandardUpdater.update
            return !ValueAccessor.equals(oldCell.value(), oldCell.accessor(), newCell.value(), newCell.accessor())
                   || oldCell.timestamp() != newCell.timestamp();
        }
    }

    /**
     * A single-use transaction for updating indexes for a single partition during compaction where the only
     * operation is to merge rows
     * TODO : make this smarter at batching updates so we can use a single transaction to process multiple rows in
     * a single partition
     */
    private static final class IndexGCTransaction implements CompactionTransaction
    {
        private final DecoratedKey key;
        private final RegularAndStaticColumns columns;
        private final Keyspace keyspace;
        private final int versions;
        private final long nowInSec;
        private final Collection<Index.Group> indexGroups;
        private final Predicate<Index> writableIndexSelector;

        private Row[] rows;

        private IndexGCTransaction(DecoratedKey key,
                                   RegularAndStaticColumns columns,
                                   Keyspace keyspace,
                                   int versions,
                                   long nowInSec,
                                   Collection<Index.Group> indexGroups,
                                   Predicate<Index> writableIndexSelector)
        {
            this.key = key;
            this.columns = columns;
            this.keyspace = keyspace;
            this.versions = versions;
            this.indexGroups = indexGroups;
            this.nowInSec = nowInSec;
            this.writableIndexSelector = writableIndexSelector;
        }

        public void start()
        {
            if (versions > 0)
                rows = new Row[versions];
        }

        public void onRowMerge(Row merged, Row... versions)
        {
            // Diff listener constructs rows representing deltas between the merged and original versions
            // These delta rows are then passed to registered indexes for removal processing
            final Row.Builder[] builders = new Row.Builder[versions.length];
            RowDiffListener diffListener = new RowDiffListener()
            {
                public void onPrimaryKeyLivenessInfo(int i, Clustering clustering, LivenessInfo merged, LivenessInfo original)
                {
                    if (original != null && (merged == null || !merged.isLive(nowInSec)))
                        getBuilder(i, clustering).addPrimaryKeyLivenessInfo(original);
                }

                public void onDeletion(int i, Clustering clustering, Row.Deletion merged, Row.Deletion original)
                {
                }

                public void onComplexDeletion(int i, Clustering clustering, ColumnMetadata column, DeletionTime merged, DeletionTime original)
                {
                }

                public void onCell(int i, Clustering clustering, Cell merged, Cell original)
                {
                    if (original != null && (merged == null || !merged.isLive(nowInSec)))
                        getBuilder(i, clustering).addCell(original);
                }

                private Row.Builder getBuilder(int index, Clustering clustering)
                {
                    if (builders[index] == null)
                    {
                        builders[index] = BTreeRow.sortedBuilder();
                        builders[index].newRow(clustering);
                    }
                    return builders[index];
                }
            };

            Rows.diff(diffListener, merged, versions);

            for (int i = 0; i < builders.length; i++)
                if (builders[i] != null)
                    rows[i] = builders[i].build();
        }

        public void commit()
        {
            if (rows == null)
                return;

            try (WriteContext ctx = keyspace.getWriteHandler().createContextForIndexing())
            {
                for (Index.Group group : indexGroups)
                {
                    Index.Indexer indexer = group.indexerFor(writableIndexSelector, key, columns, nowInSec, ctx, Type.COMPACTION, null);
                    if (indexer == null)
                        continue;

                    indexer.begin();
                    for (Row row : rows)
                        if (row != null)
                            indexer.removeRow(row);
                    indexer.finish();
                }
            }
        }
    }

    /**
     * A single-use transaction for updating indexes for a single partition during cleanup, where
     * partitions and rows are only removed
     * TODO : make this smarter at batching updates so we can use a single transaction to process multiple rows in
     * a single partition
     */
    private static final class CleanupGCTransaction implements CleanupTransaction
    {
        private final DecoratedKey key;
        private final RegularAndStaticColumns columns;
        private final Keyspace keyspace;
        private final long nowInSec;
        private final Collection<Index.Group> indexGroups;
        private final Predicate<Index> writableIndexSelector;

        private Row row;
        private DeletionTime partitionDelete;

        private CleanupGCTransaction(DecoratedKey key,
                                     RegularAndStaticColumns columns,
                                     Keyspace keyspace,
                                     long nowInSec,
                                     Collection<Index.Group> indexGroups,
                                     Predicate<Index> writableIndexSelector)
        {
            this.key = key;
            this.columns = columns;
            this.keyspace = keyspace;
            this.indexGroups = indexGroups;
            this.nowInSec = nowInSec;
            this.writableIndexSelector = writableIndexSelector;
        }

        public void start()
        {
        }

        public void onPartitionDeletion(DeletionTime deletionTime)
        {
            partitionDelete = deletionTime;
        }

        public void onRowDelete(Row row)
        {
            this.row = row;
        }

        public void commit()
        {
            if (row == null && partitionDelete == null)
                return;

            try (WriteContext ctx = keyspace.getWriteHandler().createContextForIndexing())
            {
                for (Index.Group group : indexGroups)
                {
                    Index.Indexer indexer = group.indexerFor(writableIndexSelector, key, columns, nowInSec, ctx, Type.CLEANUP, null);
                    if (indexer == null)
                        continue;

                    indexer.begin();

                    if (partitionDelete != null)
                        indexer.partitionDelete(partitionDelete);

                    if (row != null)
                        indexer.removeRow(row);

                    indexer.finish();
                }
            }
        }
    }

    private void executeBlocking(Callable<?> task, FutureCallback callback)
    {
        if (null != task)
        {
            Future<?> f = blockingExecutor.submit(task);
            if (callback != null) f.addCallback(callback);
            FBUtilities.waitOnFuture(f);
        }
    }

    private void executeAllBlocking(Stream<Index> indexers, Function<Index, Callable<?>> function, FutureCallback callback)
    {
        if (function == null)
        {
            logger.error("failed to flush indexes: {} because flush task is missing.", indexers);
            return;
        }

        List<Future<?>> waitFor = new ArrayList<>();
        indexers.forEach(indexer ->
                         {
                             Callable<?> task = function.apply(indexer);
                             if (null != task)
                             {
                                 Future<?> f = blockingExecutor.submit(task);
                                 if (callback != null) f.addCallback(callback);
                                 waitFor.add(f);
                             }
                         });
        FBUtilities.waitOnFutures(waitFor);
    }

    @Override
    public void handleNotification(INotification notification, Object sender)
    {
        if (indexes.isEmpty())
            return;

        if (notification instanceof SSTableAddedNotification)
        {
            SSTableAddedNotification notice = (SSTableAddedNotification) notification;

            // SSTables associated to a memtable come from a flush, so their contents have already been indexed
            if (notice.memtable().isEmpty())
            {
                IndexBuildDecider.Decision decision = IndexBuildDecider.instance.onSSTableAdded(notice);
                build(decision, notice.added, i -> i.shouldBuildBlocking() && !i.isSSTableAttached());
            }
        }
        else if (notification instanceof SSTableListChangedNotification)
        {
            SSTableListChangedNotification notice = (SSTableListChangedNotification) notification;

            IndexBuildDecider.Decision decision = IndexBuildDecider.instance.onSSTableListChanged(notice);
            build(decision, notice.added, Index::shouldBuildBlocking);
        }
    }

    private void build(IndexBuildDecider.Decision decision, Iterable<SSTableReader> sstables, Predicate<Index> indexFilter)
    {
        if (decision == IndexBuildDecider.Decision.ASYNC)
        {
            buildIndexesAsync(Lists.newArrayList(sstables),
                              indexes.values().stream().filter(indexFilter).collect(Collectors.toSet()),
                              false);
        }
        else if (decision == IndexBuildDecider.Decision.SYNC)
        {
            buildIndexesBlocking(Lists.newArrayList(sstables),
                                 indexes.values().stream().filter(indexFilter).collect(Collectors.toSet()),
                                 false);
        }
    }

    @VisibleForTesting
    public static void shutdownAndWait(long timeout, TimeUnit units) throws InterruptedException, TimeoutException
    {
        shutdown(asyncExecutor, blockingExecutor);
        awaitTermination(timeout, units, asyncExecutor, blockingExecutor);
    }

    public void makeIndexNonQueryable(Index index, Index.Status status)
    {
        String name = index.getIndexMetadata().name;
        if (indexes.get(name) == index)
        {
            IndexStatusManager.instance.propagateLocalIndexStatus(keyspace.getName(), name, status);
            if (!index.isQueryable(status))
                queryableIndexes.remove(name);
        }
    }

    public void makeIndexQueryable(Index index, Index.Status status)
    {
        String name = index.getIndexMetadata().name;
        if (indexes.get(name) == index)
        {
            IndexStatusManager.instance.propagateLocalIndexStatus(keyspace.getName(), name, status);
            if (index.isQueryable(status))
            {
                if (queryableIndexes.add(name))
                    logger.info("Index [{}] became queryable after successful build.", name);
            }

            if (writableIndexes.put(name, index) == null)
                logger.info("Index [{}] became writable after successful build.", name);
        }
    }

}
