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
package org.apache.cassandra.db;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.management.MalformedObjectNameException;
import javax.management.ObjectName;
import javax.management.openmbean.CompositeData;
import javax.management.openmbean.CompositeDataSupport;
import javax.management.openmbean.CompositeType;
import javax.management.openmbean.OpenDataException;
import javax.management.openmbean.OpenType;
import javax.management.openmbean.SimpleType;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Function;
import com.google.common.base.Joiner;
import com.google.common.base.Predicate;
import com.google.common.base.Predicates;
import com.google.common.base.Strings;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.common.primitives.Longs;
import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cache.CounterCacheKey;
import org.apache.cassandra.cache.IRowCacheEntry;
import org.apache.cassandra.cache.RowCacheKey;
import org.apache.cassandra.cache.RowCacheSentinel;
import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.FutureTask;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.commitlog.IntervalSet;
import org.apache.cassandra.db.compaction.AbstractCompactionTask;
import org.apache.cassandra.db.compaction.AbstractTableOperation;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.CompactionRealm;
import org.apache.cassandra.db.compaction.CompactionSSTable;
import org.apache.cassandra.db.compaction.CompactionStrategy;
import org.apache.cassandra.db.compaction.CompactionStrategyContainer;
import org.apache.cassandra.db.compaction.CompactionStrategyFactory;
import org.apache.cassandra.db.compaction.CompactionStrategyManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.compaction.unified.Environment;
import org.apache.cassandra.db.compaction.unified.RealEnvironment;
import org.apache.cassandra.db.compression.CompressionDictionaryManager;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.lifecycle.ILifecycleTransaction;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.lifecycle.SSTableIntervalTree;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.memtable.Flushing;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.ShardBoundaries;
import org.apache.cassandra.db.partitions.CachedPartition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.repair.CassandraTableRepairManager;
import org.apache.cassandra.db.streaming.CassandraStreamManager;
import org.apache.cassandra.db.view.TableViews;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.exceptions.TruncateException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.internal.CassandraIndex;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.SSTableIdFactory;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.StorageHandler;
import org.apache.cassandra.io.sstable.filter.BloomFilterTracker;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.journal.RecordPointer;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.metrics.KeyspaceMetrics;
import org.apache.cassandra.metrics.Sampler;
import org.apache.cassandra.metrics.Sampler.Sample;
import org.apache.cassandra.metrics.Sampler.SamplerType;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.metrics.TopPartitionTracker;
import org.apache.cassandra.repair.TableRepairManager;
import org.apache.cassandra.repair.consistent.admin.PendingStat;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.CompactionParams.TombstoneOption;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.DseCompressors;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.service.DseUpgradeGuards;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.PaxosRepairHistory;
import org.apache.cassandra.service.paxos.TablePaxosRepairHistory;
import org.apache.cassandra.service.snapshot.SnapshotManager;
import org.apache.cassandra.service.snapshot.SnapshotOptions;
import org.apache.cassandra.service.snapshot.SnapshotType;
import org.apache.cassandra.service.snapshot.TableSnapshot;
import org.apache.cassandra.streaming.TableStreamManager;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.DefaultValue;
import org.apache.cassandra.utils.ExecutorUtils;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.MBeanWrapper;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.OverlapIterator;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.WrappedRunnable;
import org.apache.cassandra.utils.concurrent.CountDownLatch;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.concurrent.Refs;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.config.CassandraRelevantProperties.DISABLED_AUTO_COMPACTION_PROPERTY;
import static org.apache.cassandra.config.CassandraRelevantProperties.MEMTABLE_RECLAIM_THREADS;
import static org.apache.cassandra.config.DatabaseDescriptor.getFlushWriters;
import static org.apache.cassandra.db.commitlog.CommitLogPosition.NONE;
import static org.apache.cassandra.db.compaction.CompactionManager.NO_GC;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.Throwables.maybeFail;
import static org.apache.cassandra.utils.Throwables.merge;
import static org.apache.cassandra.utils.Throwables.perform;
import static org.apache.cassandra.utils.concurrent.CountDownLatch.newCountDownLatch;

public class ColumnFamilyStore implements ColumnFamilyStoreMBean, Memtable.Owner, SSTable.Owner, CompactionRealm
{
    private static final Logger logger = LoggerFactory.getLogger(ColumnFamilyStore.class);
    /*
    We keep a pool of threads for each data directory, size of each pool is memtable_flush_writers.
    When flushing we start a Flush runnable in the flushExecutor. Flush calculates how to split the
    memtable ranges over the existing data directories and creates a FlushRunnable for each of the directories.
    The FlushRunnables are executed in the perDiskflushExecutors and the Flush will block until all FlushRunnables
    are finished. By having flushExecutor size the same size as each of the perDiskflushExecutors we make sure we can
    have that many flushes going at the same time.
    */
    private static final ExecutorPlus flushExecutor = DatabaseDescriptor.enableMemtableAndCommitLog()
                                                      ? executorFactory().withJmxInternal().pooled("MemtableFlushWriter", getFlushWriters())
                                                      : null;

    // post-flush executor is single threaded to provide guarantee that any flush Future on a CF will never return until prior flushes have completed
    private static final ExecutorPlus postFlushExecutor = DatabaseDescriptor.enableMemtableAndCommitLog()
                                                          ? executorFactory().withJmxInternal().sequential("MemtablePostFlush")
                                                          : null;

    private static final PerDiskFlushExecutors perDiskflushExecutors = DatabaseDescriptor.enableMemtableAndCommitLog()
                                                                       ? new PerDiskFlushExecutors(DatabaseDescriptor.getFlushWriters(),
                                                                                                  DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations(),
                                                                                                  DatabaseDescriptor.useSpecificLocationForLocalSystemData())
                                                                       : null;

    // we use multiple reclaim executors to permit reclaim when a CFS's read order gets blocked
    private static ExecutorPlus[] reclaimExecutors;

    static
    {
        if (DatabaseDescriptor.enableMemtableAndCommitLog())
        {
            int count = MEMTABLE_RECLAIM_THREADS.getInt();
            if (count <= 0)
                throw new ConfigurationException(MEMTABLE_RECLAIM_THREADS.name() + " must be 1 or greater, was " + count);
            reclaimExecutors = new ExecutorPlus[count];
            for (int i = 0; i < count; ++i)
            {
                reclaimExecutors[i] = executorFactory().withJmxInternal().sequential("MemtableReclaimMemory" + (i > 0 ? Integer.toString(i) : ""));
            }
        }
        else
            reclaimExecutors = null;
    }

    private static final AtomicLong failedFlushes = new AtomicLong();

    /**
     * Reason for initiating a memtable flush.
     */
    public enum FlushReason
    {
        COMMITLOG_DIRTY,
        MEMTABLE_LIMIT,
        MEMTABLE_PERIOD_EXPIRED,
        INDEX_BUILD_STARTED,
        INDEX_BUILD_COMPLETED,
        INDEX_REMOVED,
        INDEX_TABLE_FLUSH,
        VIEW_BUILD_STARTED,
        VIEW_BUILD_COMPLETED,
        INTERNALLY_FORCED,  // explicitly requested flush, necessary for the operation of an internal table
        USER_FORCED, // flush explicitly requested by the user (e.g. nodetool flush)
        STARTUP,
        DRAIN,
        SNAPSHOT,
        TRUNCATE,
        DROP,
        STREAMING,
        STREAMS_RECEIVED,
        VALIDATION,
        ANTICOMPACTION,
        SCHEMA_CHANGE,
        OWNED_RANGES_CHANGE,
        ACCORD,
        ACCORD_TXN_GC,
        UNIT_TESTS, // explicitly requested flush needed for a test
        /** Flush performed to a remote storage. Used by remote commit log replay */
        REMOTE_REPLAY,
        BATCHLOG_REPLAY,
        TRIE_LIMIT,
        INDEX_MEMTABLE_LIMIT,
        INDEX_MEMTABLE_PERIOD_EXPIRED,
    }

    private static final String[] COUNTER_NAMES = new String[]{"table", "count", "error", "value"};
    private static final String[] COUNTER_DESCS = new String[]
    { "keyspace.tablename",
      "number of occurances",
      "error bounds",
      "value" };
    private static final CompositeType COUNTER_COMPOSITE_TYPE;

    private static final String SAMPLING_RESULTS_NAME = "SAMPLING_RESULTS";

    static final String TOKEN_DELIMITER = ":";

    /** Special values used when the local ranges are not changed with ring changes (e.g. local tables). */
    // TODO - make this Epoch.EMPTY
    public static final Epoch RING_VERSION_IRRELEVANT = Epoch.create(-1);
    private static final long NEVER_TRUNCATED = Long.MIN_VALUE;

    static
    {
        try
        {
            OpenType<?>[] counterTypes = new OpenType[] { SimpleType.STRING, SimpleType.LONG, SimpleType.LONG, SimpleType.STRING };
            COUNTER_COMPOSITE_TYPE = new CompositeType(SAMPLING_RESULTS_NAME, SAMPLING_RESULTS_NAME, COUNTER_NAMES, COUNTER_DESCS, counterTypes);
        } catch (OpenDataException e)
        {
            throw new RuntimeException(e);
        }
    }

    public final Keyspace keyspace;
    public final String name;
    /**
     * Returns the table a {@link #reload(TableMetadata)} reloads with from the start of the reload, as a schema change
     * reloads the table before it is published.
     */
    public final TableMetadataRef.PendingUpdates metadata;
    private final String mbeanName;
    /** @deprecated See CASSANDRA-9448 */
    @Deprecated(since = "3.0")
    private final String oldMBeanName;

    public enum STATUS
    {
        /**
         * Initial status when CFS is created
         */
        VALID,
        /**
         * When table is invalidated with unloading data
         */
        INVALID_UNLOADED,
        /**
         * When table is invalidated with dropping data
         */
        INVALID_DROPPED;

        /**
         * @return true if CFS is not invalidated
         */
        public boolean isValid()
        {
            return this == VALID;
        }

        /**
         * @return true if CFS is invalidated and sstables should be dropped locally and remotely
         */
        public boolean isInvalidAndShouldDropData()
        {
            return this == INVALID_DROPPED;
        }
    }
    private volatile STATUS status = STATUS.VALID;

    /**
     * Whether the files of the live sstables stay on disk when this table is dropped, as its snapshot failed.
     */
    private volatile boolean keepsDroppedSSTables = false;

    /**
     * The factory of the current memtable, which creates the memtables. A schema change sets it in its {@link #reload},
     * right before the memtable switch.
     */
    private volatile Memtable.Factory memtableFactory;
    /** The current memtable if it was created with another factory than its table's, see {@link #createMemtable}. */
    private volatile Memtable memtableOfAnotherFactory;

    /**
     * Memtables and SSTables on disk for this column family.
     *
     * We synchronize on the Tracker to ensure isolation when we want to make sure
     * that the memtable we're acting on doesn't change out from under us.  I.e., flush
     * synchronizes on it to make sure it can submit on both executors atomically,
     * so anyone else who wants to make sure flush doesn't interfere should as well.
     */
    private final Tracker data;

    // held for writing when a truncation starts and ends, and for reading while streamed data is checked and added
    private final ReadWriteLock truncationLock = new ReentrantReadWriteLock();
    private final Condition noRunningTruncations = truncationLock.writeLock().newCondition();
    private int runningTruncations;
    // the end of the last truncation that succeeded
    private long lastTruncationNanos = NEVER_TRUNCATED;

    /* The read order, used to track accesses to off-heap memtable storage */
    public final OpOrder readOrdering = new OpOrder();

    /* This is used to generate the next index for a SSTable */
    private final Supplier<? extends SSTableId> sstableIdGenerator;

    private final StorageHandler storageHandler;
    public final SecondaryIndexManager indexManager;
    public final TableViews viewManager;

    /* These are locally held copies to be changed from the config during runtime */
    private volatile DefaultValue<Integer> minCompactionThreshold;
    private volatile DefaultValue<Integer> maxCompactionThreshold;
    private volatile DefaultValue<Double> crcCheckChance;

    // also the lock that makes the replacement of the strategy container atomic with the pause and resume of compactions
    private final CompactionStrategyFactory strategyFactory;
    private volatile CompactionStrategyContainer strategyContainer;
    // guarded by strategyFactory
    private boolean compactionStrategyPaused;

    private final Directories directories;

    public volatile TableMetrics metric;
    public volatile long sampleReadLatencyMicros;
    public volatile long additionalWriteLatencyMicros;

    private final CassandraTableWriteHandler writeHandler;
    private final CassandraStreamManager streamManager;

    private final TableRepairManager repairManager;
    public final TopPartitionTracker topPartitions;

    private final SSTableImporter sstableImporter;
    private final CompressionDictionaryManager compressionDictionaryManager;

    private volatile boolean compactionSpaceCheck = true;

    // Tombtone partitions that ignore the gc_grace_seconds during compaction
    private final Set<DecoratedKey> partitionKeySetIgnoreGcGrace = ConcurrentHashMap.newKeySet();

    /** The local ranges are used by the {@link DiskBoundaryManager} to create the disk boundaries but can also be
     * used independently. They are created lazily and invalidated whenever {@link this#invalidateLocalRangesAndDiskBoundaries()}
     * is called.
     */
    private volatile SortedLocalRanges localRanges;

    @VisibleForTesting
    final DiskBoundaryManager diskBoundaryManager = new DiskBoundaryManager();
    private volatile LocalRangeSplits cachedShardBoundaries = null;

    private volatile boolean neverPurgeTombstones = false;

    private final AtomicLong lastFailedFlush = new AtomicLong();

    // set if the table is missing in a snapshot of the cluster metadata, as nobody may have dropped it
    private volatile boolean alwaysSnapshotOnDrop = false;

    private class PaxosRepairHistoryLoader
    {
        private TablePaxosRepairHistory history;

        TablePaxosRepairHistory get()
        {
            if (history != null)
                return history;

            synchronized (this)
            {
                if (history != null)
                    return history;

                history = TablePaxosRepairHistory.load(getKeyspaceName(), name);
                return history;
            }
        }

    }

    private final PaxosRepairHistoryLoader paxosRepairHistory = new PaxosRepairHistoryLoader();

    // BloomFilterTracker is updated from corresponding {@link SSTableReader}s. Metrics are queried via CFS instance.
    private final BloomFilterTracker bloomFilterTracker = BloomFilterTracker.createMeterTracker();

    private final RequestTracker requestTracker = RequestTracker.instance;

    private final ReentrantLock longRunningSerializedOperationsLock = new ReentrantLock();

    private final List<Future<?>> initialBuilds = new LinkedList<>();

    public static void shutdownPostFlushExecutor() throws InterruptedException
    {
        postFlushExecutor.shutdown();
        postFlushExecutor.awaitTermination(60, TimeUnit.SECONDS);
    }

    public static void shutdownExecutorsAndWait(long timeout, TimeUnit unit) throws InterruptedException, TimeoutException
    {
        List<ExecutorService> executors = new ArrayList<>();
        Collections.addAll(executors, postFlushExecutor, flushExecutor);
        Collections.addAll(executors, reclaimExecutors);
        perDiskflushExecutors.appendAllExecutors(executors);
        ExecutorUtils.shutdownAndWait(timeout, unit, executors);
    }

    public boolean isReadyToServeData()
    {
        return storageHandler.isReady();
    }

    public void reload()
    {
        reload(metadata());
    }

    public void reload(TableMetadata tableMetadata)
    {
        // an index table's update is set by the reload of its base table
        if (!isIndex())
            setPendingUpdate(tableMetadata);

        // metadata object has been mutated directly. make all the members jibe with new settings.

        // only update these runtime-modifiable settings if they have not been modified.
        if (!minCompactionThreshold.isModified())
            for (ColumnFamilyStore cfs : concatWithIndexes())
                cfs.minCompactionThreshold = new DefaultValue<>(tableMetadata.params.compaction.minCompactionThreshold());
        if (!maxCompactionThreshold.isModified())
            for (ColumnFamilyStore cfs : concatWithIndexes())
                cfs.maxCompactionThreshold = new DefaultValue<>(tableMetadata.params.compaction.maxCompactionThreshold());
        if (!crcCheckChance.isModified())
            for (ColumnFamilyStore cfs : concatWithIndexes())
                cfs.crcCheckChance = new DefaultValue<>(tableMetadata.params.crcCheckChance);

        reloadCompactionStrategy(tableMetadata.params.compaction, CompactionStrategyContainer.ReloadReason.METADATA_CHANGE);
        compressionDictionaryManager.maybeReloadFromSchema(tableMetadata.params.compression);

        indexManager.reload(tableMetadata);

        memtableFactory = tableMetadata.params.memtable.factory();
        if (DatabaseDescriptor.enableMemtableAndCommitLog())
            switchMemtableOrNotify(FlushReason.SCHEMA_CHANGE, tableMetadata, Memtable::metadataUpdated);

        if (metric.metricsAggregation != TableMetrics.MetricsAggregation.fromMetadata(tableMetadata))
        { // Reload the metrics if histogram aggregation has changed
            metric.release(); // release first because of those static tables containing metric names
            metric = new TableMetrics(this, memtableFactory.createMemtableMetrics(metadata));
        }
    }

    /**
     * Sets the updated table of this store and its legacy index stores. Memtables are only created under the tracker's
     * lock (see {@link Flush}), so {@link #createMemtable} sees the table that the memtable is created with.
     */
    private void setPendingUpdate(TableMetadata updated)
    {
        synchronized (data)
        {
            metadata.setPendingUpdate(updated);
            for (ColumnFamilyStore indexCfs : indexManager.getAllIndexColumnFamilyStores())
            {
                // an index replaced by one with the same name keeps its table until the index manager removes it
                indexCfs.metadata().indexName()
                        .flatMap(updated.indexes::get)
                        .filter(index -> !index.isCustom() && isRegistered(index))
                        .ifPresent(index -> {
                            TableMetadata indexMetadata = CassandraIndex.indexCfsMetadata(updated, index);
                            synchronized (indexCfs.data)
                            {
                                indexCfs.metadata.setPendingUpdate(indexMetadata, metadata, updated.epoch);
                            }
                        });
            }
        }
    }

    private boolean isRegistered(IndexMetadata index)
    {
        Index registered = indexManager.getIndexByName(index.name);
        return registered != null && registered.getIndexMetadata().equals(index);
    }

    /**
     * Reload the compaction strategy using the given compaction parameters and reason.
     */
    private void reloadCompactionStrategy(CompactionParams compactionParams, CompactionStrategyContainer.ReloadReason reason)
    {
        synchronized (strategyFactory)
        {
            CompactionStrategyContainer previous = strategyContainer;
            CompactionStrategyContainer reloaded = strategyFactory.reload(previous, compactionParams, reason, storageHandler.enableAutoCompaction());
            if (reloaded != previous)
            {
                // a container that replaces a paused one stays paused until the operation that paused it resumes it
                if (compactionStrategyPaused)
                    reloaded.pause();
                strategyContainer = reloaded;
                getTracker().subscribe(reloaded);
                if (previous != null)
                    getTracker().unsubscribe(previous);
            }
        }
    }

    public static Runnable getBackgroundCompactionTaskSubmitter()
    {
        return () -> CompactionManager.instance.submitBackground(ImmutableSet.copyOf(Iterables.filter(all(), cfs -> !SchemaConstants.ACCORD_KEYSPACE_NAME.equals(cfs.keyspace.getName()))));
    }

    @VisibleForTesting
    public CompactionStrategyFactory getCompactionFactory()
    {
        return strategyFactory;
    }

    @Override
    public CompactionParams getCompactionParams()
    {
        return strategyContainer.getCompactionParams();
    }

    @Override
    public Map<String, String> getCompactionParameters()
    {
        return getCompactionParams().asMap();
    }

    @Override
    public String getCompactionParametersJson()
    {
        return JsonUtils.writeAsJsonString(getCompactionParameters());
    }

    @Override
    public void setCompactionParameters(Map<String, String> options)
    {
        try
        {
            CompactionParams params = CompactionParams.fromMap(options);
            params.validateAllowed();
            reloadCompactionStrategy(params, CompactionStrategyContainer.ReloadReason.JMX_REQUEST);
        }
        catch (Throwable t)
        {
            logger.error("Could not set new local compaction strategy", t);
            // dont propagate the ConfigurationException over jmx, user will only see a ClassNotFoundException
            throw new IllegalArgumentException("Could not set new local compaction strategy: "+t.getMessage());
        }
    }

    @Override
    public void setCompactionParametersJson(String options)
    {
        setCompactionParameters(JsonUtils.fromJsonMap(options));
    }

    @Override
    public Map<String,String> getCompressionParameters()
    {
        return metadata.getLocal().params.compression.asMap();
    }

    @Override
    public String getCompressionParametersJson()
    {
        return JsonUtils.writeAsJsonString(getCompressionParameters());
    }

    @Override
    public void setCompressionParameters(Map<String,String> opts)
    {
        try
        {
            CompressionParams params = CompressionParams.fromMap(opts);
            params.validate();

            TableMetadata orig = metadata();
            TableMetadata overridden = orig.unbuild().compression(params).epoch(orig.epoch).build();
            DseCompressors.checkTable(overridden);
            params.validateStorageCompatibility();
            metadata.setLocalOverrides(overridden);
        }
        catch (ConfigurationException e)
        {
            throw new IllegalArgumentException(e.getMessage());
        }
    }

    @Override
    public void setCompressionParametersJson(String options)
    {
        setCompressionParameters(JsonUtils.fromJsonMap(options));
    }

    @VisibleForTesting
    public ColumnFamilyStore(Keyspace keyspace,
                             String columnFamilyName,
                             Supplier<? extends SSTableId> sstableIdGenerator,
                             TableMetadata initMetadata,
                             Directories directories,
                             boolean loadSSTables,
                             boolean registerBookeeping)
    {
        this(keyspace, columnFamilyName, sstableIdGenerator, initMetadata, directories, loadSSTables, registerBookeeping, true);
    }

    @VisibleForTesting
    public ColumnFamilyStore(Keyspace keyspace,
                             String columnFamilyName,
                             Supplier<? extends SSTableId> sstableIdGenerator,
                             TableMetadata initMetadata,
                             Directories directories,
                             boolean loadSSTables,
                             boolean registerBookeeping,
                             boolean addIndexes)
    {
        this(keyspace, columnFamilyName, sstableIdGenerator, initMetadata, directories, loadSSTables, registerBookeeping, addIndexes, null);
    }

    /**
     * @param baseMetadata for the store of a legacy index table, the table of the base store
     */
    private ColumnFamilyStore(Keyspace keyspace,
                              String columnFamilyName,
                              Supplier<? extends SSTableId> sstableIdGenerator,
                              TableMetadata initMetadata,
                              Directories directories,
                              boolean loadSSTables,
                              boolean registerBookeeping,
                              boolean addIndexes,
                              @Nullable TableMetadataRef.PendingUpdates baseMetadata)
    {
        assert directories != null;
        assert initMetadata != null : "null metadata for " + keyspace + ':' + columnFamilyName;

        this.keyspace = keyspace;
        this.metadata = TableMetadataRef.withPendingUpdates(initMetadata.ref);
        // the schema may still hold another index of the same name, which this one replaces
        if (baseMetadata != null)
            metadata.setPendingUpdate(initMetadata, baseMetadata);
        this.directories = directories;
        name = columnFamilyName;
        minCompactionThreshold = new DefaultValue<>(initMetadata.params.compaction.minCompactionThreshold());
        maxCompactionThreshold = new DefaultValue<>(initMetadata.params.compaction.maxCompactionThreshold());
        crcCheckChance = new DefaultValue<>(initMetadata.params.crcCheckChance);
        viewManager = keyspace.viewManager.forTable(initMetadata);
        this.sstableIdGenerator = sstableIdGenerator;
        sampleReadLatencyMicros = DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MICROSECONDS) / 2;
        additionalWriteLatencyMicros = DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.MICROSECONDS) / 2;
        memtableFactory = initMetadata.params.memtable.factory();

        logger.debug("Initializing {}.{}", getKeyspaceName(), name);

        // Create Memtable and its metrics object only on online
        Memtable initialMemtable = null;
        TableMetrics.ReleasableMetric memtableMetrics = null;
        if (DatabaseDescriptor.enableMemtableAndCommitLog())
        {
            initialMemtable = createMemtable(new AtomicReference<>(CommitLog.instance.getCurrentPosition()));
            memtableMetrics = memtableFactory.createMemtableMetrics(metadata);
            data = new Tracker(this, initialMemtable, loadSSTables);
        }
        else
        {
            data = new Tracker(this, null, false);
        }

        // Note that this needs to happen before we load the first sstables, or the global sstable tracker will not
        // be notified on the initial loading.
        data.subscribe(StorageService.instance.sstablesTracker);
        data.subscribe(SnapshotManager.instance);

        // Created here, ahead of the `if (data.loadsstables)` block below, because the SSTableReader.openAll()
        // call in it reads back owner.compressionDictionaryManager() for every dictionary-compressed sstable it
        // opens. Were this still null by then, each such sstable would leak a dictionary reference (CASSANDRA-21047).
        compressionDictionaryManager = new CompressionDictionaryManager(this, registerBookeeping);

        storageHandler = StorageHandler.create(this, metadata, directories, data);
        logger.debug("Initialized storage handler with {} for {}.{}", storageHandler.getClass().getSimpleName(), keyspace.getName(), name);

        Collection<SSTableReader> sstables = null;
        // scan for sstables corresponding to this cf and load them
        if (loadSSTables)
            sstables = storageHandler.loadInitialSSTables();

        // compaction strategy should be created after the CFS has been prepared
        this.strategyFactory = new CompactionStrategyFactory(this);
        this.strategyContainer = strategyFactory.reload(null,
                                                        metadata.get().params.compaction,
                                                        CompactionStrategyContainer.ReloadReason.FULL,
                                                        storageHandler.enableAutoCompaction());
        getTracker().subscribe(strategyContainer);

        if (!strategyContainer.isEnabled() || DISABLED_AUTO_COMPACTION_PROPERTY.getBoolean())
        {
            logger.info("Strategy driven background compactions for {} are disabled: strategy container={}, {}={}",
                        metadata, strategyContainer.isEnabled(), DISABLED_AUTO_COMPACTION_PROPERTY.getKey(),
                        DISABLED_AUTO_COMPACTION_PROPERTY.getBoolean());
            this.strategyContainer.disable();
        }

        indexManager = new SecondaryIndexManager(this);

        // The metrics must exist before the indexes are added: adding an index can start its initial build, which
        // records metrics, and SAI loads (and may invalidate, which updates the tracked size of) the index components
        // of the SSTables right away when the node starts. The index manager is created first, as some gauges read it.
        metric = new TableMetrics(this, memtableMetrics);

        if (data.loadsstables && sstables != null)
        {
            data.updateInitialSSTableSize(sstables);
        }

        // create the private ColumnFamilyStores for the secondary column indexes
        if (addIndexes)
        {
            for (IndexMetadata info : initMetadata.indexes)
                initialBuilds.add(indexManager.addIndex(info, true));
        }

        if (registerBookeeping)
        {
            // register the mbean
            mbeanName = getTableMBeanName(getKeyspaceName(), name, isIndex());
            oldMBeanName = getColumnFamilieMBeanName(getKeyspaceName(), name, isIndex());

            String[] objectNames = {mbeanName, oldMBeanName};
            for (String objectName : objectNames)
                MBeanWrapper.instance.registerMBean(this, objectName);
        }
        else
        {
            mbeanName = null;
            oldMBeanName= null;
        }
        writeHandler = new CassandraTableWriteHandler(this);
        streamManager = new CassandraStreamManager(this);
        repairManager = new CassandraTableRepairManager(this);
        sstableImporter = new SSTableImporter(this);

        if (DatabaseDescriptor.isClientOrToolInitialized() || SchemaConstants.isSystemKeyspace(getKeyspaceName()))
            topPartitions = null;
        else
            topPartitions = new TopPartitionTracker(initMetadata);
    }

    /**
     * Waits for the completion of index builds created during CFS initialization.
     * <p>
     * This method blocks until all initial index builds have been completed or the timeout expires. Note that this method
     * will throw if initial build tasks failed.
     *
     * @param timeout the maximum time to wait before timing out
     * @param unit    the time unit of the timeout argument
     */
    public void awaitInitialIndexBuilds(long timeout, TimeUnit unit)
    {
        FBUtilities.waitOnFutures(initialBuilds, timeout, unit);
    }

    public static String getTableMBeanName(String ks, String name, boolean isIndex)
    {
        return String.format("org.apache.cassandra.db:type=%s,keyspace=%s,table=%s",
                      isIndex ? "IndexTables" : "Tables",
                      ks, name);
    }

    public static String getColumnFamilieMBeanName(String ks, String name, boolean isIndex)
    {
       return String.format("org.apache.cassandra.db:type=%s,keyspace=%s,columnfamily=%s",
                            isIndex ? "IndexColumnFamilies" : "ColumnFamilies",
                            ks, name);
    }

    public void updateSpeculationThreshold()
    {
        try
        {
            sampleReadLatencyMicros = metadata().params.speculativeRetry.calculateThreshold(metric.coordinatorReadLatency.tableOrKeyspaceTimer(), sampleReadLatencyMicros);
            additionalWriteLatencyMicros = metadata().params.additionalWritePolicy.calculateThreshold(metric.coordinatorWriteLatency.tableOrKeyspaceTimer(), additionalWriteLatencyMicros);
        }
        catch (Throwable e)
        {
            logger.error("Exception caught while calculating speculative retry threshold for {}: {}", metadata(), e);
        }
    }

    public TableWriteHandler getWriteHandler()
    {
        return writeHandler;
    }

    public TableStreamManager getStreamManager()
    {
        return streamManager;
    }

    public TableRepairManager getRepairManager()
    {
        return repairManager;
    }

    @Override
    public Environment makeUCSEnvironment()
    {
        return new RealEnvironment(this);
    }

    public TableMetadata metadata()
    {
        return metadata.get();
    }

    @Override
    public TableMetadataRef metadataRef()
    {
        return metadata;
    }

    @Override
    public TableMetrics metrics()
    {
        return metric;
    }

    @Override
    public AbstractReplicationStrategy getKeyspaceReplicationStrategy()
    {
        return keyspace.getReplicationStrategy();
    }

    @Override
    public Directories getDirectories()
    {
        return directories;
    }

    public StorageHandler getStorageHandler()
    {
        return storageHandler;
    }

    @Override
    public List<String> getDataPaths() throws IOException
    {
        List<String> dataPaths = new ArrayList<>();
        for (File dataPath : directories.getCFDirectories())
        {
            dataPaths.add(dataPath.canonicalPath());
        }

        return dataPaths;
    }

    public boolean writesShouldSkipCommitLog()
    {
        return memtableFactory.writesShouldSkipCommitLog();
    }

    public boolean memtableWritesAreDurable()
    {
        return memtableFactory.writesAreDurable();
    }

    public boolean streamToMemtable()
    {
        return memtableFactory.streamToMemtable();
    }

    public boolean streamFromMemtable()
    {
        return memtableFactory.streamFromMemtable();
    }

    public SSTableMultiWriter createSSTableMultiWriter(Descriptor descriptor, long keyCount, long repairedAt, TimeUUID pendingRepair, boolean isTransient, SerializationHeader header, ILifecycleTransaction txn)
    {
        return createSSTableMultiWriter(descriptor, keyCount, repairedAt, pendingRepair, isTransient, IntervalSet.empty(), 0, header, txn);
    }

    public SSTableMultiWriter createSSTableMultiWriter(Descriptor descriptor, long keyCount, long repairedAt, TimeUUID pendingRepair, boolean isTransient, IntervalSet<CommitLogPosition> commitLogPositions, SerializationHeader header, ILifecycleTransaction txn)
    {
        return createSSTableMultiWriter(descriptor, keyCount, repairedAt, pendingRepair, isTransient, commitLogPositions, 0, header, txn);
    }

    public SSTableMultiWriter createSSTableMultiWriter(Descriptor descriptor, long keyCount, long repairedAt, TimeUUID pendingRepair, boolean isTransient, IntervalSet<CommitLogPosition> commitLogPositions, int sstableLevel, SerializationHeader header, ILifecycleTransaction txn)
    {
        return getCompactionStrategy().createSSTableMultiWriter(descriptor, keyCount, repairedAt, pendingRepair, isTransient, commitLogPositions, sstableLevel, header, indexManager.listIndexGroups(), txn);
    }

    @Override
    public boolean supportsEarlyOpen()
    {
        return strategyContainer.supportsEarlyOpen();
    }

    /** call when dropping or renaming a CF. Performs mbean housekeeping and invalidates CFS to other operations */
    public void invalidate()
    {
        invalidate(true, true);
    }

    public void invalidate(boolean expectMBean)
    {
        invalidate(expectMBean, true);
    }

    public void invalidate(boolean expectMBean, boolean dropData)
    {
        if (logger.isTraceEnabled())
        {
            logger.trace("Invalidating CFS {}, status: {}, expectMBean: {}, dropData: {}",
                         metadata.name, status, expectMBean, dropData);
        }

        // disable and cancel in-progress compactions before invalidating
        status = dropData ? STATUS.INVALID_DROPPED : STATUS.INVALID_UNLOADED;

        try
        {
            unregisterMBean();
        }
        catch (Exception e)
        {
            if (expectMBean)
            {
                JVMStabilityInspector.inspectThrowable(e);
                // this shouldn't block anything.
                logger.warn("Failed unregistering mbean: {}", mbeanName, e);
            }
        }

        strategyContainer.shutdown();

        // Do not remove truncation records for index CFs, given they have the same ID as their backing/base tables.
        if (!metadata.get().isIndex())
            SystemKeyspace.removeTruncationRecord(metadata.id);

        storageHandler.runWithReloadingDisabled(() -> {
            if (status.isInvalidAndShouldDropData())
            {
                data.dropSSTables();

                indexManager.dropAllIndexes(dropData);
            }
            else
            {
                // In CNDB, because of multi-tenancy, we might just unload a CFS without deleting the data as
                // a tenant can be moved to a different set of nodes, which will then need to read data from remote storage
                data.unloadSSTables();

                indexManager.unloadAllIndexes();
            }

            storageHandler.unload();

            // wait for sstable GlobalTidy to complete
            if (!status.isValid())
            {
                LifecycleTransaction.waitForDeletions(); // just in case an index had a reference on the sstable
            }
        });

        invalidateCaches();
        if (logger.isTraceEnabled())
            logger.trace("CFS {} invalidated", metadata.name);

        if (topPartitions != null)
            topPartitions.close();

        compressionDictionaryManager.close();
    }

    /**
     * Removes every SSTable in the directory from the Tracker's view.
     * @param directory the unreadable directory, possibly with SSTables in it, but not necessarily.
     */
    void maybeRemoveUnreadableSSTables(File directory)
    {
        data.removeUnreadableSSTables(directory);
    }

    void unregisterMBean() throws MalformedObjectNameException
    {
        ObjectName[] objectNames = {new ObjectName(mbeanName), new ObjectName(oldMBeanName)};
        for (ObjectName objectName : objectNames)
        {
            if (MBeanWrapper.instance.isRegistered(objectName))
                MBeanWrapper.instance.unregisterMBean(objectName);
        }

        // unregister metrics
        metric.release();
    }


    public static ColumnFamilyStore createColumnFamilyStore(Keyspace keyspace, TableMetadata metadata, boolean loadSSTables, boolean addIndexes)
    {
        return createColumnFamilyStore(keyspace, metadata.name, metadata, loadSSTables, addIndexes);
    }

    public static ColumnFamilyStore createColumnFamilyStore(Keyspace keyspace,
                                                            String columnFamily,
                                                            TableMetadata metadata,
                                                            boolean loadSSTables,
                                                            boolean addIndexes)
    {
        Directories directories = new Directories(metadata);
        return createColumnFamilyStore(keyspace, columnFamily, metadata, directories, loadSSTables, true, addIndexes);
    }

    public static ColumnFamilyStore createColumnFamilyStore(Keyspace keyspace,
                                                            String columnFamily,
                                                            TableMetadata metadata,
                                                            Directories directories,
                                                            boolean loadSSTables,
                                                            boolean registerBookkeeping)
    {
        return createColumnFamilyStore(keyspace, columnFamily, metadata, directories, loadSSTables, registerBookkeeping, true);
    }

    /**
     * Creates the store of a legacy index table of {@code baseCfs}. Created by a reload of the base table, it has the
     * given index table as a pending update from the start.
     */
    public static synchronized ColumnFamilyStore createIndexColumnFamilyStore(ColumnFamilyStore baseCfs, TableMetadata metadata)
    {
        Directories directories = new Directories(metadata);
        return new ColumnFamilyStore(baseCfs.keyspace, metadata.name,
                                     directories.getUIDGenerator(SSTableIdFactory.instance.defaultBuilder()),
                                     metadata, directories, baseCfs.getTracker().loadsstables, true, true, baseCfs.metadata);
    }

    /** This is only directly used by offline tools */
    public static synchronized ColumnFamilyStore createColumnFamilyStore(Keyspace keyspace,
                                                                         String columnFamily,
                                                                         TableMetadata metadata,
                                                                         Directories directories,
                                                                         boolean loadSSTables,
                                                                         boolean registerBookkeeping,
                                                                         boolean addIndexes)
    {
        return new ColumnFamilyStore(keyspace, columnFamily,
                                     directories.getUIDGenerator(SSTableIdFactory.instance.defaultBuilder()),
                                     metadata, directories, loadSSTables, registerBookkeeping, addIndexes);
    }

    /**
     * Removes unnecessary files from the cf directory at startup: these include temp files, orphans, zero-length files
     * and compacted sstables. Files that cannot be recognized will be ignored.
     */
    public static void scrubDataDirectories(TableMetadata metadata) throws StartupException
    {
        Directories directories = new Directories(metadata);
        Set<File> cleanedDirectories = new HashSet<>();

        directories.removeTemporaryDirectories();

        logger.trace("Removing temporary or obsoleted files from unfinished operations for table {}", metadata.name);
        if (!LifecycleTransaction.removeUnfinishedLeftovers(metadata))
            throw new StartupException(StartupException.ERR_WRONG_DISK_STATE,
                                       String.format("Cannot remove temporary or obsoleted files for %s due to a problem with transaction " +
                                                     "log files. Please check records with problems in the log messages above and fix them. " +
                                                     "Refer to the 3.0 upgrading instructions in NEWS.txt " +
                                                     "for a description of transaction log files.", metadata));

        logger.trace("Further extra check for orphan sstable files for {}", metadata.name);
        for (Map.Entry<Descriptor,Set<Component>> sstableFiles : directories.sstableLister(Directories.OnTxnErr.IGNORE).list().entrySet())
        {
            Descriptor desc = sstableFiles.getKey();
            File directory = desc.directory;
            Set<Component> components = sstableFiles.getValue();

            if (!cleanedDirectories.contains(directory))
            {
                cleanedDirectories.add(directory);
                for (File tmpFile : desc.getTemporaryFiles())
                {
                    logger.info("Removing unfinished temporary file {}", tmpFile);
                    tmpFile.tryDelete();
                }
            }

            desc.getFormat().deleteOrphanedComponents(desc, components);
        }

        // cleanup incomplete saved caches
        Pattern tmpCacheFilePattern = Pattern.compile(metadata.keyspace + '-' + metadata.name + "-(Key|Row)Cache.*\\.tmp$");
        File dir = DatabaseDescriptor.getSavedCachesLocation();

        if (dir.exists())
        {
            assert dir.isDirectory();
            for (File file : dir.tryList())
                if (tmpCacheFilePattern.matcher(file.name()).matches())
                    if (!file.tryDelete())
                        logger.warn("could not delete {}", file.absolutePath());
        }

        // also clean out any index leftovers.
        for (IndexMetadata index : metadata.indexes)
            if (!index.isCustom())
            {
                TableMetadata indexMetadata = CassandraIndex.indexCfsMetadata(metadata, index);
                scrubDataDirectories(indexMetadata);
            }
    }

    /**
     * See #{@code StorageService.importNewSSTables} for more info
     *
     * @param ksName The keyspace name
     * @param cfName The columnFamily name
     */
    public static void loadNewSSTables(String ksName, String cfName)
    {
        /* ks/cf existence checks will be done by open and getCFS methods for us */
        Keyspace keyspace = Keyspace.open(ksName);
        keyspace.getColumnFamilyStore(cfName).loadNewSSTables();
    }

    /** @deprecated See CASSANDRA-6719 */
    @Deprecated(since = "4.0")
    @Override
    public void loadNewSSTables()
    {
        DseUpgradeGuards.refuseWhileUpgrading("refresh");

        SSTableImporter.Options options = SSTableImporter.Options.options().resetLevel(true).build();
        sstableImporter.importNewSSTables(options);
    }

    /**
     * #{@inheritDoc}
     */
    @Override
    public List<String> importNewSSTables(Set<String> srcPaths, boolean resetLevel, boolean clearRepaired, boolean verifySSTables, boolean verifyTokens, boolean invalidateCaches, boolean extendedVerify, boolean copyData)
    {
        return sstableImporter.importNewSSTables(SSTableImporter.Options.options(srcPaths)
                                                                        .resetLevel(resetLevel)
                                                                        .clearRepaired(clearRepaired)
                                                                        .verifySSTables(verifySSTables)
                                                                        .verifyTokens(verifyTokens)
                                                                        .invalidateCaches(invalidateCaches)
                                                                        .extendedVerify(extendedVerify)
                                                                        .copyData(copyData).build());
    }

    @Override
    public List<String> importNewSSTables(Set<String> srcPaths, boolean resetLevel, boolean clearRepaired, boolean verifySSTables, boolean verifyTokens, boolean invalidateCaches, boolean extendedVerify)
    {
        return sstableImporter.importNewSSTables(SSTableImporter.Options.options(srcPaths)
                                                                        .resetLevel(resetLevel)
                                                                        .clearRepaired(clearRepaired)
                                                                        .verifySSTables(verifySSTables)
                                                                        .verifyTokens(verifyTokens)
                                                                        .invalidateCaches(invalidateCaches)
                                                                        .extendedVerify(extendedVerify)
                                                                        .build());
    }

    @Override
    public List<String> importNewSSTables(Set<String> srcPaths, boolean resetLevel, boolean clearRepaired,
                                          boolean verifySSTables, boolean verifyTokens, boolean invalidateCaches,
                                          boolean extendedVerify, boolean copyData, boolean failOnMissingIndex,
                                          boolean validateIndexChecksum)
    {
        return sstableImporter.importNewSSTables(SSTableImporter.Options.options(srcPaths)
                                                                        .resetLevel(resetLevel)
                                                                        .clearRepaired(clearRepaired)
                                                                        .verifySSTables(verifySSTables)
                                                                        .verifyTokens(verifyTokens)
                                                                        .invalidateCaches(invalidateCaches)
                                                                        .extendedVerify(extendedVerify)
                                                                        .failOnMissingIndex(failOnMissingIndex)
                                                                        .validateIndexChecksum(validateIndexChecksum)
                                                                        .copyData(copyData)
                                                                        .build());
    }

    Descriptor getUniqueDescriptorFor(Descriptor descriptor, File targetDirectory)
    {
        Descriptor newDescriptor;
        do
        {
            newDescriptor = new Descriptor(descriptor.version,
                                           targetDirectory,
                                           descriptor.ksname,
                                           descriptor.cfname,
                                           // Increment the generation until we find a filename that doesn't exist. This is needed because the new
                                           // SSTables that are being loaded might already use these generation numbers.
                                           sstableIdGenerator.get());
        }
        while (newDescriptor.fileFor(Components.DATA).exists());
        return newDescriptor;
    }

    public void rebuildSecondaryIndex(String idxName)
    {
        rebuildSecondaryIndex(getKeyspaceName(), metadata.name, idxName);
    }

    public static void rebuildSecondaryIndex(String ksName, String cfName, String... idxNames)
    {
        ColumnFamilyStore cfs = Keyspace.open(ksName).getColumnFamilyStore(cfName);

        logger.info("User Requested secondary index re-build for {}/{} indexes: {}", ksName, cfName, Joiner.on(',').join(idxNames));
        cfs.indexManager.rebuildIndexesBlocking(Sets.newHashSet(Arrays.asList(idxNames)));
    }

    /** @deprecated See CASSANDRA-9448 */
    @Deprecated(since = "3.0")
    @Override
    public String getColumnFamilyName()
    {
        return getTableName();
    }

    @Override
    public String getTableName()
    {
        return name;
    }

    @Override
    public String getKeyspaceName()
    {
        return keyspace.getName();
    }

    public String getKeyspaceTableName()
    {
        return getKeyspaceName() + '.' + getTableName();
    }

    public KeyspaceMetrics getKeyspaceMetrics()
    {
        return keyspace.metric;
    }

    @Override
    public Descriptor newSSTableDescriptor(File directory)
    {
        return newSSTableDescriptor(directory, DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion());
    }

    public Descriptor newSSTableDescriptor(File directory, SSTableFormat<?, ?> format)
    {
        return newSSTableDescriptor(directory, format.getLatestVersion());
    }

    public Descriptor newSSTableDescriptor(File directory, Version version)
    {
        Descriptor newDescriptor = new Descriptor(version,
                                                  directory,
                                                  getKeyspaceName(),
                                                  name,
                                                  sstableIdGenerator.get());
        assert !newDescriptor.fileFor(Components.DATA).exists();
        return newDescriptor;
    }

    /**
     * Checks with the memtable if it should be switched for the given reason, and if not, calls the specified
     * notification method.
     */
    private void switchMemtableOrNotify(FlushReason reason, TableMetadata metadata, Consumer<Memtable> elseNotify)
    {
        Memtable currentMemtable;
        // under the tracker's lock, so that a memtable another thread switches in meanwhile is checked too
        synchronized (data)
        {
            if (data.getView().liveMemtables.isEmpty())
                return;

            currentMemtable = data.getView().getCurrentMemtable();
            // An index table is switched together with its base table. If it was flushed alone and that failed, the flush of
            // the base table would mark the writes as persisted without their index entries.
            // The memtable can't tell that it was created with the factory from before the schema change.
            if (!isIndex() && (currentMemtable.shouldSwitch(reason, metadata)
                               || reason == FlushReason.SCHEMA_CHANGE && currentMemtable == memtableOfAnotherFactory))
            {
                switchMemtable(reason);
                return;
            }
        }
        elseNotify.accept(currentMemtable);
    }

    /**
     * Switches the memtable that a write started with the given operation group would be applied to, if it predates
     * columns of the update (see {@link Memtable#predatesColumnsOf}), as {@link #reload} is about to do. Must be called
     * before the commit log append: a write with a commit log position has to go to the memtable that owns it.
     *
     * @return true if the write has to be started again with a new operation group, which is after the switch's barrier
     */
    public boolean switchMemtableIfOutdatedFor(PartitionUpdate update, OpOrder.Group opGroup)
    {
        if (data.getView().liveMemtables.isEmpty())
            return false;

        Memtable memtable = data.getMemtableFor(opGroup, null);
        if (!memtable.predatesColumnsOf(update))
            return false;

        // If the memtable has been switched already, this only waits for that switch to have issued its barrier.
        // Unlike switchMemtableIfCurrent, nothing waits for the flushes.
        synchronized (data)
        {
            if (data.getView().getCurrentMemtable() == memtable)
                switchMemtable(FlushReason.SCHEMA_CHANGE);
        }
        return true;
    }

    /**
     * Switches the memtable iff the live memtable is the one provided
     *
     * @param memtable
     */
    public Future<CommitLogPosition> switchMemtableIfCurrent(Memtable memtable, FlushReason reason)
    {
        synchronized (data)
        {
            if (data.getView().getCurrentMemtable() == memtable)
                return switchMemtable(reason);
        }
        logger.debug("Memtable is no longer current, returning future that completes when current flushing operation completes");
        return waitForFlushes();
    }

    /*
     * switchMemtable puts Memtable.getSortedContents on the writer executor.  When the write is complete,
     * we turn the writer into an SSTableReader and add it to ssTables where it is available for reads.
     * This method does not block except for synchronizing on Tracker, but the Future it returns will
     * not complete until the Memtable (and all prior Memtables) have been successfully flushed, and the CL
     * marked clean up to the position owned by the Memtable.
     */
    @VisibleForTesting
    public Future<CommitLogPosition> switchMemtable(FlushReason reason)
    {
        synchronized (data)
        {
            logFlush(reason);
            Flush flush = new Flush(false);
            flushExecutor.execute(flush);
            postFlushExecutor.execute(flush.postFlushTask);
            return flush.postFlushTask;
        }
    }

    // print out size of all memtables we're enqueuing
    private void logFlush(FlushReason reason)
    {
        // reclaiming includes that which we are GC-ing;
        Memtable.MemoryUsage usage = Memtable.newMemoryUsage();
        getTracker().getView().getCurrentMemtable().addMemoryUsageTo(usage);

        for (ColumnFamilyStore indexCfs : indexManager.getAllIndexColumnFamilyStores())
            indexCfs.getTracker().getView().getCurrentMemtable().addMemoryUsageTo(usage);

        logger.debug("Enqueuing flush of {}.{}, Reason: {}, Usage: {}", getKeyspaceName(), name, reason, usage);
    }


    /**
     * Flush if there is unflushed data in the memtables
     *
     * @return a Future yielding the commit log position that can be guaranteed to have been successfully written
     *         to sstables for this table once the future completes
     */
    public Future<CommitLogPosition> forceFlush(FlushReason reason)
    {
        synchronized (data)
        {
            if (!data.getView().liveMemtables.isEmpty())
            {
                Memtable current = data.getView().getCurrentMemtable();
                for (ColumnFamilyStore cfs : concatWithIndexes())
                    if (!cfs.data.getView().getCurrentMemtable().isClean())
                        return flushMemtable(current, reason);
                return waitForFlushes();
            }
            else
            {
                return ImmediateFuture.success(CommitLogPosition.NONE);
            }
        }
    }

    /**
     * Flush if there is unflushed data that was written to the CommitLog before @param flushIfDirtyBefore
     * (inclusive).
     *
     * @return a Future yielding the commit log position that can be guaranteed to have been successfully written
     *         to sstables for this table once the future completes
     */
    public Future<?> forceFlush(CommitLogPosition flushIfDirtyBefore)
    {
        // we don't loop through the remaining memtables since here we only care about commit log dirtiness
        // and this does not vary between a table and its table-backed indexes
        Memtable current = data.getView().getCurrentMemtable();
        if (current.mayContainDataBefore(flushIfDirtyBefore))
            return flushMemtable(current, FlushReason.COMMITLOG_DIRTY);
        return waitForFlushes();
    }

    private Future<CommitLogPosition> flushMemtable(Memtable current, FlushReason reason)
    {
        if (current.shouldSwitch(reason))
            return switchMemtableIfCurrent(current, reason);
        else
            return waitForFlushes();
    }

    /**
     * @return a Future yielding the commit log position that can be guaranteed to have been successfully written
     *         to sstables for this table once the future completes
     */
    private Future<CommitLogPosition> waitForFlushes()
    {
        // we grab the current memtable; once any preceding memtables have flushed, we know its
        // commitLogLowerBound has been set (as this it is set with the upper bound of the preceding memtable)
        final Memtable current = data.getView().getCurrentMemtable();
        return postFlushExecutor.submit(current::getCommitLogLowerBound);
    }

    public Future<Void> waitForPriorFlushes()
    {
        return postFlushExecutor.submit(() -> null);
    }

    /**
     * @return the number of failed memtable flushes of all tables since this process started
     */
    public static long failedFlushes()
    {
        return failedFlushes.get();
    }

    /**
     * @return {@link #failedFlushes()} as of the last failed flush of this table, or 0 if none failed
     */
    public long lastFailedFlush()
    {
        return lastFailedFlush.get();
    }

    public CommitLogPosition forceBlockingFlush(FlushReason reason)
    {
        return FBUtilities.waitOnFuture(forceFlush(reason));
    }

    /**
     * Both synchronises custom secondary indexes and provides ordering guarantees for futures on switchMemtable/flush
     * etc, which expect to be able to wait until the flush (and all prior flushes) requested have completed.
     */
    private final class PostFlush implements Callable<CommitLogPosition>
    {
        final CountDownLatch latch = newCountDownLatch(1);
        final Memtable mainMemtable;
        volatile Throwable flushFailure = null;

        private PostFlush(Memtable mainMemtable)
        {
            this.mainMemtable = mainMemtable;
        }

        @Override
        public CommitLogPosition call()
        {
            try
            {
                // we wait on the latch for the commitLogUpperBound to be set, and so that waiters
                // on this task can rely on all prior flushes being complete
                latch.await();
            }
            catch (InterruptedException e)
            {
                throw new UncheckedInterruptedException(e);
            }

            CommitLogPosition commitLogUpperBound = NONE;
            // If a flush errored out but the error was ignored, make sure we don't discard the commit log.
            if (flushFailure == null && mainMemtable != null)
            {
                commitLogUpperBound = mainMemtable.getFinalCommitLogUpperBound();
                // an index table has its base table's id: only the base table's flush can discard its commit log
                if (!isIndex())
                    CommitLog.instance.discardCompletedSegments(metadata.id, mainMemtable.getCommitLogLowerBound(), commitLogUpperBound);
            }

            metric.pendingFlushes.dec();

            if (flushFailure != null)
            {
                Throwables.throwIfUnchecked(flushFailure);
                throw new RuntimeException(flushFailure);
            }

            return commitLogUpperBound;
        }
    }

    /**
     * Should only be constructed/used from switchMemtable() or truncate(), with ownership of the Tracker monitor.
     * In the constructor the current memtable(s) are swapped, and a barrier on outstanding writes is issued;
     * when run by the flushWriter the barrier is waited on to ensure all outstanding writes have completed
     * before all memtables are immediately written, and the CL is either immediately marked clean or, if
     * there are custom secondary indexes, the post flush clean up is left to update those indexes and mark
     * the CL clean
     */
    private final class Flush implements Runnable
    {
        final OpOrder.Barrier writeBarrier;
        final Map<ColumnFamilyStore, Memtable> memtables;
        final FutureTask<CommitLogPosition> postFlushTask;
        final PostFlush postFlush;
        final boolean truncate;

        private Flush(boolean truncate)
        {
            if (logger.isTraceEnabled())
                logger.trace("Creating flush task {}@{}", hashCode(), name);
            // if true, we won't flush, we'll just wait for any outstanding writes, switch the memtable, and discard
            this.truncate = truncate;

            metric.pendingFlushes.inc();
            /*
             * To ensure correctness of switch without blocking writes, run() needs to wait for all write operations
             * started prior to the switch to complete. We do this by creating a Barrier on the writeOrdering
             * that all write operations register themselves with, and assigning this barrier to the memtables,
             * after which we *.issue()* the barrier. This barrier is used to direct write operations started prior
             * to the barrier.issue() into the memtable we have switched out, and any started after to its replacement.
             * In doing so it also tells the write operations to update the commitLogUpperBound of the memtable, so
             * that we know the CL position we are dirty to, which can be marked clean when we complete.
             */
            writeBarrier = Keyspace.writeOrder.newBarrier();

            memtables = new LinkedHashMap<>();

            // submit flushes for the memtable for any indexed sub-cfses, and our own
            AtomicReference<CommitLogPosition> commitLogUpperBound = new AtomicReference<>();
            for (ColumnFamilyStore cfs : concatWithIndexes())
            {
                // switch all memtables, regardless of their dirty status, setting the barrier
                // so that we can reach a coordinated decision about cleanliness once they
                // are no longer possible to be modified
                Memtable newMemtable = cfs.createMemtable(commitLogUpperBound);
                Memtable oldMemtable = cfs.data.switchMemtable(truncate, newMemtable);
                oldMemtable.switchOut(writeBarrier, commitLogUpperBound);
                memtables.put(cfs, oldMemtable);
            }

            // we then ensure an atomic decision is made about the upper bound of the continuous range of commit log
            // records owned by this memtable
            setCommitLogUpperBound(commitLogUpperBound);

            // we then issue the barrier; this lets us wait for all operations started prior to the barrier to complete;
            // since this happens after wiring up the commitLogUpperBound, we also know all operations with earlier
            // commit log segment position have also completed, i.e. the memtables are done and ready to flush
            writeBarrier.issue();
            postFlush = new PostFlush(Iterables.get(memtables.values(), 0, null));
            postFlushTask = new FutureTask<>(postFlush);
        }

        @Override
        public void run()
        {
            if (logger.isTraceEnabled())
                logger.trace("Flush task {}@{} starts executing, waiting on barrier", hashCode(), name);

            long start = nanoTime();

            // mark writes older than the barrier as blocking progress, permitting them to exceed our memory limit
            // if they are stuck waiting on it, then wait for them all to complete
            writeBarrier.markBlocking();
            writeBarrier.await();

            if (logger.isTraceEnabled())
                logger.trace("Flush task for task {}@{} waited {} ms at the barrier", hashCode(), name, TimeUnit.NANOSECONDS.toMillis(nanoTime() - start));

            try
            {
                // mark all memtables as flushing, removing them from the live memtable list, and let them know that all
                // writes to them have completed
                for (Map.Entry<ColumnFamilyStore, Memtable> entry : memtables.entrySet())
                {
                    entry.getKey().data.markFlushing(entry.getValue());
                    entry.getValue().writeComplete();
                }

                metric.memtableSwitchCount.inc();

                // Flush the 2i tables first. Commit log replay skips the data that has been flushed, so if we crash with
                // only the "data" memtable flushed, its rows have no index entries. Sync the commit log before, as the 2i
                // tables must not have deletions of entries for writes that a crash can still lose.
                // If that fails, flush anyway, as sstables keep the data that the commit log may not have.
                if (!truncate && has2iDataToFlush())
                    CommitLog.instance.syncAndHandleErrors();

                for (Map.Entry<ColumnFamilyStore, Memtable> entry : memtables.entrySet())
                {
                    if (entry.getKey() != ColumnFamilyStore.this)
                        flushMemtable(entry.getKey(), entry.getValue(), false);
                }

                // Flush "data" memtable with non-cf 2i
                flushMemtable(ColumnFamilyStore.this, memtables.get(ColumnFamilyStore.this), true);
            }
            catch (Throwable t)
            {
                lastFailedFlush.accumulateAndGet(failedFlushes.incrementAndGet(), Math::max);
                postFlush.flushFailure = t;
                JVMStabilityInspector.inspectThrowable(t);
            }
            finally
            {
                if (logger.isTraceEnabled())
                    logger.trace("Flush task {}@{} signaling post flush task", hashCode(), name);

                // signal the post-flush we've done our work
                postFlush.latch.decrement();

                if (logger.isTraceEnabled())
                {
                    if (postFlush.flushFailure != null)
                        logger.trace("Flush task task {}@{} failed", hashCode(), name);
                    else
                        logger.trace("Flush task task {}@{} finished successfully", hashCode(), name);
                }
            }
        }

        private boolean has2iDataToFlush()
        {
            for (Map.Entry<ColumnFamilyStore, Memtable> entry : memtables.entrySet())
            {
                if ((entry.getKey() != ColumnFamilyStore.this || isIndex()) && !entry.getValue().isClean())
                    return true;
            }
            return false;
        }

        public Collection<SSTableReader> flushMemtable(ColumnFamilyStore cfs, Memtable memtable, boolean flushNonCf2i)
        {
            if (logger.isTraceEnabled())
                logger.trace("Flush task task {}@{} flushing memtable {}", hashCode(), name, memtable);

            if (memtable.isClean() || truncate)
            {
                try
                {
                    cfs.replaceFlushed(memtable, Collections.emptyList(), Optional.empty());
                    return Collections.emptyList();
                }
                finally
                {
                    if (!cfs.getTracker().getView().flushingMemtables.contains(memtable))
                        reclaim(memtable);
                }
            }
            long start = Clock.Global.nanoTime();
            List<Future<SSTableMultiWriter>> futures = new ArrayList<>();
            long totalBytesOnDisk = 0;
            long maxBytesOnDisk = 0;
            long minBytesOnDisk = Long.MAX_VALUE;
            List<SSTableReader> sstables = new ArrayList<>();
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, metadata))
            {
                List<Flushing.FlushRunnable> flushRunnables = null;
                List<SSTableMultiWriter> flushResults = null;

                try
                {
                    // flush the memtable
                    flushRunnables = Flushing.flushRunnables(cfs, memtable, txn);
                    ExecutorPlus[] executors = perDiskflushExecutors.getExecutorsFor(getKeyspaceName(), name);

                    for (int i = 0; i < flushRunnables.size(); i++)
                        futures.add(executors[i].submit(flushRunnables.get(i)));

                    /**
                     * we can flush 2is as soon as the barrier completes, as they will be consistent with (or ahead of) the
                     * flushed memtables and CL position, which is as good as we can guarantee.
                     * TODO: SecondaryIndex should support setBarrier(), so custom implementations can co-ordinate exactly
                     * with CL as we do with memtables/CFS-backed SecondaryIndexes.
                     */
                    if (flushNonCf2i)
                        indexManager.flushAllNonCFSBackedIndexesBlocking(memtable);

                    // It may be worthwhile to add an early abort mechanism here if one of the futures throws.
                    // In such a case this code will run the other threads to completion and only then abort the operation.
                    flushResults = Lists.newArrayList(FBUtilities.waitOnFutures(futures));
                }
                catch (Throwable t)
                {
                    logger.error("Flushing {} failed with error", memtable.toString(), t);
                    t = Flushing.abortRunnables(flushRunnables, t);

                    // wait for any flush runnables that were submitted (after aborting they should complete immediately)
                    // this ensures that the writers are aborted by FlushRunnable.writeSortedContents(), in the worst
                    // case we'll repeat the same exception twice if the initial exception was thrown whilst waiting
                    // on a future
                    for (Future<SSTableMultiWriter> future : futures)
                        t = perform(t, () -> Uninterruptibles.getUninterruptibly(future));

                    //finally abort the transaction
                    t = txn.abort(t);

                    // and re-throw
                    Throwables.throwIfUnchecked(t);
                    throw new RuntimeException(t);
                }

                try
                {
                    Iterator<SSTableMultiWriter> writerIterator = flushResults.iterator();
                    while (writerIterator.hasNext())
                    {
                        SSTableMultiWriter writer = writerIterator.next();
                        if (writer.getBytesWritten() > 0)
                        {
                            writer.prepareToCommit();
                        }
                        else
                        {
                            maybeFail(writer.abort(null));
                            writerIterator.remove();
                        }
                    }

                    // This can throw on remote storage, e.g. if a file cannot be uploaded
                    txn.prepareToCommit();

                    // Open the underlying readers, the one that will be returned below by `finished()`.
                    // Currently needs to be called before commit, because committing will close a certain number
                    // of resources used by the writers which are accessed to open the readers.
                    for (SSTableMultiWriter writer : flushResults)
                        writer.openResult(storageHandler);
                }
                catch (Throwable t)
                {
                    for (SSTableMultiWriter writer : flushResults)
                        t = writer.abort(t);
                    t = txn.abort(t);
                    Throwables.throwIfUnchecked(t);
                    throw new RuntimeException(t);
                }

                Throwable accumulate = null;

                for (SSTableMultiWriter writer : flushResults)
                {
                    accumulate = writer.commit(accumulate);
                    metric.flushSizeOnDisk().update(writer.getOnDiskBytesWritten());
                }

                maybeFail(txn.commit(accumulate));

                for (SSTableMultiWriter writer : flushResults)
                {
                    Collection<SSTableReader> flushedSSTables = writer.finished();
                    for (SSTableReader sstable : flushedSSTables)
                    {
                        if (sstable != null)
                        {
                            sstables.add(sstable);
                            long size = sstable.bytesOnDisk();
                            totalBytesOnDisk += size;
                            maxBytesOnDisk = Math.max(maxBytesOnDisk, size);
                            minBytesOnDisk = Math.min(minBytesOnDisk, size);
                        }
                    }
                }
                metric.memTableFlushCompleted(Clock.Global.nanoTime() - start);

                cfs.replaceFlushed(memtable, sstables, Optional.of(txn.opId()));
                memtable.notifyFlushed();
            }
            finally
            {
                if (!cfs.getTracker().getView().flushingMemtables.contains(memtable))
                    reclaim(memtable);
            }
            cfs.strategyFactory.getCompactionLogger().flush(sstables);
            if (logger.isTraceEnabled())
            {
                logger.trace("Flushed to {} ({} sstables, {}), biggest {}, smallest {}",
                             sstables,
                             sstables.size(),
                             FBUtilities.prettyPrintMemory(totalBytesOnDisk),
                             FBUtilities.prettyPrintMemory(maxBytesOnDisk),
                             FBUtilities.prettyPrintMemory(minBytesOnDisk));
            }
            return sstables;
        }

        private void reclaim(final Memtable memtable)
        {
            // issue a read barrier for reclaiming the memory, and offload the wait to another thread
            final OpOrder.Barrier readBarrier = readOrdering.newBarrier();
            readBarrier.issue();
            postFlushTask.addListener(new WrappedRunnable()
            {
                @Override
                public void runMayThrow()
                {
                    readBarrier.await();
                    memtable.discard();
                }
            }, reclaimExecutor());
        }

        @Override
        public String toString()
        {
            return "Flush " + keyspace + '.' + name;
        }
    }

    /**
     * Choose a reclaim executor, based on the table id's hash code. Each CFS is served by an assigned thread (i.e.
     * its individual reclamations are still performed in order) as flushes on the same CFS wait on the same read order
     * and would block multiple threads if spread among the executors.
     */
    public ExecutorService reclaimExecutor()
    {
        return reclaimExecutors[Math.floorMod(metadata.id.hashCode(), reclaimExecutors.length)];
    }

    /**
     * Creates a memtable with {@link #memtableFactory}. While a schema change is reloaded, before it is published, the
     * memtable gets the updated table but the factory from before the change, as the commit log must not see the new
     * factory before the reload's memtable switch.
     */
    public Memtable createMemtable(AtomicReference<CommitLogPosition> commitLogUpperBound)
    {
        Memtable.Factory factory = memtableFactory;
        Memtable memtable = factory.create(commitLogUpperBound, metadata, this);
        memtableOfAnotherFactory = factory.equals(metadata().params.memtable.factory()) ? null : memtable;
        return memtable;
    }

    // atomically set the upper bound for the commit log
    private static void setCommitLogUpperBound(AtomicReference<CommitLogPosition> commitLogUpperBound)
    {
        // we attempt to set the holder to the current commit log context. at the same time all writes to the memtables are
        // also maintaining this value, so if somebody sneaks ahead of us somehow (should be rare) we simply retry,
        // so that we know all operations prior to the position have not reached it yet
        CommitLogPosition lastReplayPosition;
        while (true)
        {
            lastReplayPosition = new Memtable.LastCommitLogPosition((CommitLog.instance.getCurrentPosition()));
            CommitLogPosition currentLast = commitLogUpperBound.get();
            if ((currentLast == null || currentLast.compareTo(lastReplayPosition) <= 0)
                && commitLogUpperBound.compareAndSet(currentLast, lastReplayPosition))
                break;
        }
    }

    @Override
    public Future<CommitLogPosition> signalFlushRequired(Memtable memtable, FlushReason reason)
    {
        // An index table is flushed together with its base table. If it was flushed alone and that failed, a later flush
        // of the base table would mark the writes as persisted without their index entries.
        ColumnFamilyStore baseCfs = isIndex() ? keyspace.getIfExists(metadata.id) : null;
        if (baseCfs == null) // not an index table, or the base table is being created or dropped
            return switchMemtableIfCurrent(memtable, reason);

        synchronized (baseCfs.data)
        {
            if (data.getView().getCurrentMemtable() == memtable)
                return baseCfs.switchMemtable(reason);
        }
        return baseCfs.waitForFlushes();
    }

    @Override
    public Memtable getCurrentMemtable()
    {
        return data.getView().getCurrentMemtable();
    }

    public static Iterable<Memtable> activeMemtables()
    {
        return Iterables.transform(ColumnFamilyStore.all(),
                                   cfs -> cfs.getTracker().getView().getCurrentMemtable());
    }

    @Override
    public Iterable<Memtable> getIndexMemtables()
    {
        return Iterables.transform(indexManager.getAllIndexColumnFamilyStores(),
                                   cfs -> cfs.getTracker().getView().getCurrentMemtable());
    }

    @Override
    public SecondaryIndexManager getIndexManager()
    {
        return indexManager;
    }

    /**
     * Insert/Update the column family for this key.
     * Caller is responsible for acquiring Keyspace.switchLock
     * @param update to be applied
     * @param context write context for current update
     * @param updateIndexes whether secondary indexes should be updated
     */
    public void apply(PartitionUpdate update, CassandraWriteContext context, boolean updateIndexes)

    {
        long start = nanoTime();
        metric.writeRequests.inc();
        OpOrder.Group opGroup = context.getGroup();
        CommitLogPosition commitLogPosition = context.getPosition();
        try
        {
            Memtable mt = data.getMemtableFor(opGroup, commitLogPosition);
            UpdateTransaction indexer = newUpdateTransaction(update, context, updateIndexes, mt);
            long timeDelta;
            DecoratedKey key = update.partitionKey();
            try
            {
                Throwable putFailure = null;
                try
                {
                    // Nesting is tracked on the context; updateIndexes cannot identify it, as index build and compaction cleanup also pass false. See Memtable#checkSpaceAndPut.
                    if (context.enterMemtableWrite())
                    {
                        try
                        {
                            timeDelta = mt.checkSpaceAndPut(update, indexer, opGroup);
                        }
                        finally
                        {
                            context.exitMemtableWrite();
                        }
                    }
                    else
                    {
                        timeDelta = mt.put(update, indexer, opGroup);
                    }
                }
                catch (Throwable t)
                {
                    putFailure = t;
                    throw t;
                }
                finally
                {
                    afterPut(indexer, putFailure);
                }
            }
            finally
            {
                // also if the put throws, because an index can fail after the memtable applied the update
                invalidateCachedPartition(key);
            }
            metric.topWritePartitionFrequency.addSample(key.getKey(), 1);
            int dataSize = update.dataSize();
            if (metric.topWritePartitionSize.isEnabled()) // dont compute datasize if not needed
                metric.topWritePartitionSize.addSample(key.getKey(), dataSize);
            metric.bytesInserted.inc(dataSize);
            StorageHook.instance.reportWrite(metadata.id, update);
            metric.writeLatency.addNano(nanoTime() - start);
            int affectedRows = update.affectedRowCount();
            metric.totalRowsMutated.inc(affectedRows);
            metric.rowsMutatedPerWriteHistogram.update(affectedRows);
            // CASSANDRA-11117 - certain resolution paths on memtable put can result in very
            // large time deltas, either through a variety of sentinel timestamps (used for empty values, ensuring
            // a minimal write, etc). This limits the time delta to the max value the histogram
            // can bucket correctly. This also filters the Long.MAX_VALUE case where there was no previous value
            // to update.
            if(timeDelta < Long.MAX_VALUE)
                metric.colUpdateTimeDeltaHistogram.update(Math.min(18165375903306L, timeDelta));

            if (!isIndex())
            {
                RequestSensors sensors = requestTracker.get();
                if (sensors != null)
                    sensors.incrementSensor(Context.from(this.metadata.get()), Type.WRITE_BYTES, dataSize);
            }
        }
        catch (RuntimeException e)
        {
            if (e instanceof InvalidRequestException)
            {
                throw new InvalidRequestException(e.getMessage()
                                                  + " for ks: "
                                                  + keyspace.getName() + ", table: " + name, e);
            }
            throw new RuntimeException(e.getMessage()
                                       + " for ks: "
                                       + getKeyspaceName() + ", table: " + name, e);
        }
    }

    /**
     * Tells the index transaction that the memtable is done with the update (see {@link UpdateTransaction#afterPut}).
     * If the put failed with {@code putFailure}, which the caller is rethrowing, a failure here is added to it as
     * suppressed, unless it is an {@link OutOfMemoryError}, which is thrown instead so that the JVM handles it.
     */
    private static void afterPut(UpdateTransaction indexer, @Nullable Throwable putFailure)
    {
        if (putFailure == null)
        {
            indexer.afterPut();
            return;
        }
        try
        {
            indexer.afterPut();
        }
        catch (OutOfMemoryError e)
        {
            throw e;
        }
        catch (Throwable t)
        {
            if (t != putFailure)
                putFailure.addSuppressed(t);
        }
    }

    private UpdateTransaction newUpdateTransaction(PartitionUpdate update, CassandraWriteContext context, boolean updateIndexes, Memtable memtable)
    {
        return updateIndexes
               ? indexManager.newUpdateTransaction(update, context, FBUtilities.nowInSeconds(), memtable)
               : UpdateTransaction.NO_OP;
    }

    public static class VersionedLocalRanges extends ArrayList<Splitter.WeightedRange>
    {
        public final Epoch ringVersion;

        public VersionedLocalRanges(Epoch ringVersion, int initialSize)
        {
            super(initialSize);
            this.ringVersion = ringVersion;
        }
    }

    public VersionedLocalRanges localRangesWeighted()
    {
        if (!SchemaConstants.isLocalSystemKeyspace(getKeyspaceName())
            && getPartitioner() == ClusterMetadata.current().partitioner)
        {
            DiskBoundaryManager.VersionedRangesAtEndpoint versionedLocalRanges = DiskBoundaryManager.getVersionedLocalRanges(this);
            Set<Range<Token>> localRanges = versionedLocalRanges.rangesAtEndpoint.ranges();
            Epoch epoch = versionedLocalRanges.epoch;
            if (!localRanges.isEmpty())
            {
                VersionedLocalRanges weightedRanges = new VersionedLocalRanges(epoch, localRanges.size());
                for (Range<Token> r : localRanges)
                {
                    // WeightedRange supports only unwrapped ranges as it relies
                    // on right - left == num tokens equality
                    for (Range<Token> u: r.unwrap())
                        weightedRanges.add(new Splitter.WeightedRange(1.0, u));
                }
                weightedRanges.sort(Comparator.comparing(Splitter.WeightedRange::left));
                return weightedRanges;
            }
            else
            {
                return fullWeightedRange(epoch, getPartitioner());
            }
        }
        else
        {
            // Local tables need to cover the full token range and don't care about ring changes.
            // We also end up here if the table's partitioner is not the database's, which can happen in tests.
            return fullWeightedRange(RING_VERSION_IRRELEVANT, getPartitioner());
        }
    }

    @Override
    public ShardBoundaries localRangeSplits(int shardCount)
    {
        if (shardCount == 1 || !getPartitioner().splitter().isPresent())
            return ShardBoundaries.NONE;

        LocalRangeSplits splits = cachedShardBoundaries;
        ClusterMetadata metadata = ClusterMetadata.currentNullable();
        if (metadata == null)
            return ShardBoundaries.NONE;

        // the ranges are created again whenever they change; before the first epoch, their epoch stays the same
        SortedLocalRanges localRanges = getLocalRanges();
        if (splits == null ||
            splits.boundaries.shardCount() != shardCount ||
            splits.localRanges != localRanges)
        {
            List<Token> positions = localRanges.split(shardCount);
            splits = new LocalRangeSplits(localRanges, new ShardBoundaries(positions.subList(0, positions.size() - 1),
                                                                           localRanges.getEpoch()));
            cachedShardBoundaries = splits;
            logger.debug("Memtable shard boundaries for {}.{}: {}", keyspace.getName(), getTableName(), positions);
        }
        return splits.boundaries;
    }

    private static final class LocalRangeSplits
    {
        final SortedLocalRanges localRanges;
        final ShardBoundaries boundaries;

        LocalRangeSplits(SortedLocalRanges localRanges, ShardBoundaries boundaries)
        {
            this.localRanges = localRanges;
            this.boundaries = boundaries;
        }
    }

    @VisibleForTesting
    public static VersionedLocalRanges fullWeightedRange(Epoch epoch, IPartitioner partitioner)
    {
        VersionedLocalRanges ranges = new VersionedLocalRanges(epoch, 1);
        ranges.add(new Splitter.WeightedRange(1.0, new Range<>(partitioner.getMinimumToken(), partitioner.getMinimumToken())));
        return ranges;
    }

    /**
     * @param sstables
     * @return sstables whose key range overlaps with that of the given sstables, not including itself.
     * (The given sstables may or may not overlap with each other.)
     */
    @Override
    public Set<SSTableReader> getOverlappingLiveSSTables(Iterable<? extends CompactionSSTable> sstables)
    {
        if (logger.isTraceEnabled())
            logger.trace("Checking for sstables overlapping {}", sstables);

        // a normal compaction won't ever have an empty sstables list, but we create a skeleton
        // compaction controller for streaming, and that passes an empty list.
        if (!sstables.iterator().hasNext())
            return ImmutableSet.of();

        View view = data.getView();

        List<CompactionSSTable> sortedByFirst = Lists.newArrayList(sstables);
        sortedByFirst.sort(CompactionSSTable.firstKeyComparator);

        List<AbstractBounds<PartitionPosition>> bounds = new ArrayList<>();
        PartitionPosition first = null, last = null;
        /*
        normalize the intervals covered by the sstables
        assume we have sstables like this (brackets representing first/last key in the sstable);
        [   ] [   ]    [   ]   [  ]
           [   ]         [       ]
        then we can, instead of searching the interval tree 6 times, normalize the intervals and
        only query the tree 2 times, for these intervals;
        [         ]    [          ]
         */
        for (CompactionSSTable sstable : sortedByFirst)
        {
            if (first == null)
            {
                first = sstable.getFirst();
                last = sstable.getLast();
            }
            else
            {
                if (sstable.getFirst().compareTo(last) <= 0) // we do overlap
                {
                    if (sstable.getLast().compareTo(last) > 0)
                        last = sstable.getLast();
                }
                else
                {
                    bounds.add(AbstractBounds.bounds(first, true, last, true));
                    first = sstable.getFirst();
                    last = sstable.getLast();
                }
            }
        }
        bounds.add(AbstractBounds.bounds(first, true, last, true));
        Set<SSTableReader> overlaps = new HashSet<>();

        for (AbstractBounds<PartitionPosition> bound : bounds)
            Iterables.addAll(overlaps, view.liveSSTablesInBounds(bound.left, bound.right));

        for (CompactionSSTable sstable : sstables)
            overlaps.remove(sstable);
        return overlaps;
    }

    /**
     * like getOverlappingSSTables, but acquires references before returning
     */
    public Refs<SSTableReader> getAndReferenceOverlappingLiveSSTables(Iterable<SSTableReader> sstables)
    {
        while (true)
        {
            Set<SSTableReader> overlapped = getOverlappingLiveSSTables(sstables);
            Refs<SSTableReader> refs = Refs.tryRef(overlapped);
            if (refs != null)
                return refs;
        }
    }

    /*
     * Called after a BinaryMemtable flushes its in-memory data, or we add a file
     * via bootstrap. This information is cached in the ColumnFamilyStore.
     * This is useful for reads because the ColumnFamilyStore first looks in
     * the in-memory store and the into the disk to find the key. If invoked
     * during recoveryMode the onMemtableFlush() need not be invoked.
     *
     * param @ filename - filename just flushed to disk
     */
    @VisibleForTesting
    public void addSSTable(SSTableReader sstable)
    {
        assert sstable.getColumnFamilyName().equals(name);
        addSSTables(Collections.singletonList(sstable), OperationType.UNKNOWN);
    }

    @VisibleForTesting
    public void addSSTables(Collection<SSTableReader> sstables)
    {
        addSSTables(sstables, OperationType.UNKNOWN);
    }

    public void addSSTables(Collection<SSTableReader> sstables, OperationType operationType)
    {
        data.addSSTables(sstables, operationType);
        CompactionManager.instance.submitBackground(this);
    }

    /**
     * Adds streamed sstables unless this table is being truncated or was truncated since the given time.
     *
     * @param sinceNanos the {@code nanoTime} at which the stream started
     * @param beforeAdd run right before the sstables are added, not run if they aren't
     * @return whether the sstables were added
     */
    public boolean addStreamedSSTables(Collection<SSTableReader> sstables, long sinceNanos, Runnable beforeAdd)
    {
        boolean added = data.addSSTables(sstables, OperationType.STREAM, add -> runUnlessTruncated(sinceNanos, () -> {
            beforeAdd.run();
            add.run();
        }));
        if (added)
            CompactionManager.instance.submitBackground(this);
        return added;
    }

    /**
     * Runs a step that adds streamed data to this table, unless a truncation of the table is running or has ended since
     * the given time. A truncation that starts while the step runs waits for it, and then removes what it added.
     *
     * @return whether the step was run
     */
    public boolean runUnlessTruncated(long sinceNanos, Runnable addData)
    {
        truncationLock.readLock().lock();
        try
        {
            if (isTruncatedSince(sinceNanos))
                return false;

            addData.run();
            return true;
        }
        finally
        {
            truncationLock.readLock().unlock();
        }
    }

    /**
     * Waits until no truncation of this table is running, but no longer than a client waits for a TRUNCATE.
     *
     * @return whether a truncation has succeeded since the given time, and none is running
     */
    public boolean awaitTruncation(long sinceNanos)
    {
        long deadlineNanos = nanoTime() + DatabaseDescriptor.getTruncateRpcTimeout(TimeUnit.NANOSECONDS);
        truncationLock.writeLock().lock();
        try
        {
            while (runningTruncations > 0)
            {
                if (!Uninterruptibles.awaitUninterruptibly(noRunningTruncations, deadlineNanos - nanoTime(), TimeUnit.NANOSECONDS))
                    return false;
            }
            return isTruncatedSince(sinceNanos);
        }
        finally
        {
            truncationLock.writeLock().unlock();
        }
    }

    /**
     * @return whether a truncation of this table is running, or one that succeeded has ended since the given time
     */
    public boolean isTruncatedSince(long sinceNanos)
    {
        truncationLock.readLock().lock();
        try
        {
            return runningTruncations > 0 || lastTruncationNanos != NEVER_TRUNCATED && lastTruncationNanos - sinceNanos >= 0;
        }
        finally
        {
            truncationLock.readLock().unlock();
        }
    }

    private void truncationStarted()
    {
        truncationLock.writeLock().lock();
        try
        {
            runningTruncations++;
        }
        finally
        {
            truncationLock.writeLock().unlock();
        }
    }

    private void truncationEnded(boolean succeeded)
    {
        truncationLock.writeLock().lock();
        try
        {
            runningTruncations--;
            if (succeeded)
                lastTruncationNanos = nanoTime();
            if (runningTruncations == 0)
                noRunningTruncations.signalAll();
        }
        finally
        {
            truncationLock.writeLock().unlock();
        }
    }

    /**
     * Calculate expected file size of SSTable after compaction.
     *
     * If operation type is {@code CLEANUP} and we're not dealing with an index sstable,
     * then we calculate expected file size with checking token range to be eliminated.
     *
     * Otherwise, we just add up all the files' size, which is the worst case file
     * size for compaction of all the list of files given.
     *
     * @param sstables SSTables to calculate expected compacted file size
     * @param operation Operation type
     * @return Expected file size of SSTable after compaction
     */
    @Override
    public long getExpectedCompactedFileSize(Iterable<SSTableReader> sstables, OperationType operation)
    {
        if (operation != OperationType.CLEANUP || isIndex())
        {
            return CompactionSSTable.getTotalDataBytes(sstables);
        }

        // cleanup size estimation only counts bytes for keys local to this node
        long expectedFileSize = 0;
        Collection<Range<Token>> ranges = StorageService.instance.getLocalReplicas(getKeyspaceName()).ranges();
        for (SSTableReader sstable : sstables)
        {
            List<SSTableReader.PartitionPositionBounds> positions = sstable.getPositionsForRanges(ranges);
            for (SSTableReader.PartitionPositionBounds position : positions)
                expectedFileSize += position.upperPosition - position.lowerPosition;
        }

        double compressionRatio = metric.compressionRatio.getValue();
        if (compressionRatio > 0d)
            expectedFileSize *= compressionRatio;

        return expectedFileSize;
    }

    public CompactionManager.AllSSTableOpStatus forceCleanup(int jobs) throws ExecutionException, InterruptedException
    {
        return CompactionManager.instance.performCleanup(ColumnFamilyStore.this, jobs);
    }

    public CompactionManager.AllSSTableOpStatus scrub(boolean disableSnapshot, IScrubber.Options options, int jobs) throws ExecutionException, InterruptedException
    {
        return scrub(disableSnapshot, false, options, jobs);
    }

    public CompactionManager.AllSSTableOpStatus scrub(boolean disableSnapshot, boolean skipCorrupted, IScrubber.OverwriteTTLMode overwriteTTLMode, boolean checkData, int jobs) throws ExecutionException, InterruptedException
    {
        return scrub(disableSnapshot, skipCorrupted, overwriteTTLMode, false, checkData, jobs);
    }

    @VisibleForTesting
    public CompactionManager.AllSSTableOpStatus scrub(boolean disableSnapshot, boolean skipCorrupted, IScrubber.OverwriteTTLMode overwriteTTLMode, boolean alwaysFail, boolean checkData, int jobs) throws ExecutionException, InterruptedException
    {
        IScrubber.Options options = IScrubber.options()
                                             .skipCorrupted(skipCorrupted)
                                             .checkData(checkData)
                                             .overwriteTTLMode(overwriteTTLMode)
                                             .build();
        return scrub(disableSnapshot, alwaysFail, options, jobs);
    }

    @VisibleForTesting
    public CompactionManager.AllSSTableOpStatus scrub(boolean disableSnapshot, boolean alwaysFail, IScrubber.Options options, int jobs) throws ExecutionException, InterruptedException
    {
        // skip snapshot creation during scrub, SEE JIRA 5891
        if (!disableSnapshot)
            data.notifyPreScrubbed();

        try
        {
            return CompactionManager.instance.performScrub(ColumnFamilyStore.this, options, jobs);
        }
        catch(Throwable t)
        {
            if (!rebuildOnFailedScrub(t))
                throw t;

            return alwaysFail ? CompactionManager.AllSSTableOpStatus.ABORTED : CompactionManager.AllSSTableOpStatus.SUCCESSFUL;
        }
    }

    /**
     * CASSANDRA-5174 : For an index cfs we may be able to discard everything and just rebuild
     * the index when a scrub fails.
     *
     * @return true if we are an index cfs and we successfully rebuilt the index
     */
    public boolean rebuildOnFailedScrub(Throwable failure)
    {
        if (!isIndex() || !SecondaryIndexManager.isIndexColumnFamilyStore(this))
            return false;

        // all the sstables and only them are discarded: an index table shares its base table's id and views
        Boolean discarded = runWithCompactionsDisabled(() -> {
            discardSSTables(Long.MAX_VALUE);
            return true;
        }, OperationType.P0, true, false, AbstractTableOperation.StopTrigger.TRUNCATE);
        if (discarded == null)
        {
            logger.warn("Unable to stop compactions of {} to rebuild index after scrub failure", name);
            return false;
        }

        logger.warn("Rebuilding index for {} because of <{}>", name, failure.getMessage());

        ColumnFamilyStore parentCfs = SecondaryIndexManager.getParentCfs(this);
        assert parentCfs.indexManager.getAllIndexColumnFamilyStores().contains(this);

        String indexName = SecondaryIndexManager.getIndexName(this);

        parentCfs.rebuildSecondaryIndex(indexName);
        return true;
    }

    public CompactionManager.AllSSTableOpStatus verify(IVerifier.Options options) throws ExecutionException, InterruptedException
    {
        return CompactionManager.instance.performVerify(ColumnFamilyStore.this, options);
    }

    /**
     * Rewrites all SSTables according to specified parameters
     *
     * @param skipIfCurrentVersion - if {@link true}, will rewrite only SSTables that have version older than the current one ({@link SSTableFormat#getLatestVersion()})
     * @param skipIfNewerThanTimestamp - max timestamp (local creation time) for SSTable; SSTables created _after_ this timestamp will be excluded from compaction
     * @param skipIfCompressionMatches - if {@link true}, will rewrite only SSTables whose compression parameters are different from {@code TableMetadata#params#getCompressionParameters()}
     * @param jobs number of jobs for parallel execution
     */
    public CompactionManager.AllSSTableOpStatus sstablesRewrite(final boolean skipIfCurrentVersion,
                                                                final long skipIfNewerThanTimestamp,
                                                                final boolean skipIfCompressionMatches,
                                                                final int jobs) throws ExecutionException, InterruptedException
    {
        return CompactionManager.instance.performSSTableRewrite(ColumnFamilyStore.this, skipIfCurrentVersion, skipIfNewerThanTimestamp, skipIfCompressionMatches, jobs);
    }

    public CompactionManager.AllSSTableOpStatus relocateSSTables(int jobs) throws ExecutionException, InterruptedException
    {
        return CompactionManager.instance.relocateSSTables(this, jobs);
    }

    public CompactionManager.AllSSTableOpStatus garbageCollect(TombstoneOption tombstoneOption, int jobs) throws ExecutionException, InterruptedException
    {
        return CompactionManager.instance.performGarbageCollection(this, tombstoneOption, jobs);
    }

    public void markObsolete(Collection<SSTableReader> sstables, OperationType compactionType)
    {
        assert !sstables.isEmpty();
        maybeFail(data.dropSSTables(Predicates.in(sstables), compactionType, null));
    }

    /**
     * Beware, this code doesn't have noexcept guarantees
     */
    void replaceFlushed(Memtable memtable, Collection<SSTableReader> sstables, Optional<TimeUUID> operationId)
    {
        data.replaceFlushed(memtable, sstables, operationId);
        if (sstables != null && !sstables.isEmpty())
            CompactionManager.instance.submitBackground(this);
    }

    public boolean isValid()
    {
        return status.isValid();
    }

    /**
     * @return status of the current column family store
     */
    public STATUS status()
    {
        return status;
    }
    
    /**
     * Package protected for access from the CompactionManager.
     */
    public Tracker getTracker()
    {
        return data;
    }


    /**
     * Convenience method for getting the set of live sstables associated with this ColumnFamilyStore. Note that this
     * will also contain any early-opened sstables.
     * @return the tracker's current view's {@link SSTableSet#LIVE} sstables
     */
    @Override
    public Set<SSTableReader> getLiveSSTables()
    {
        return data.getLiveSSTables();
    }

    @Override
    public Iterable<SSTableReader> getSSTables(SSTableSet sstableSet)
    {
        return data.getView().select(sstableSet);
    }

    public Iterable<SSTableReader> getNoncompactingSSTables()
    {
        return data.getNoncompacting();
    }

    @Override
    public <S extends CompactionSSTable> Iterable<S> getNoncompactingSSTables(Iterable<S> candidates)
    {
        return data.getNoncompacting(candidates);
    }

    @Override
    public Set<SSTableReader> getCompactingSSTables()
    {
        return data.getCompacting();
    }

    @Override
    public Iterable<Memtable> getAllMemtables()
    {
        return data.getView().getAllMemtables();
    }

    @Override
    public OpOrder readOrdering()
    {
        return readOrdering;
    }

    @Override
    public int getMemtableFlushPeriodInMs()
    {
        // An index table is flushed together with its base table, not by a period of its own. If such a flush failed, a
        // later one of the base table would mark the writes as persisted without their index entries.
        if (isIndex())
            return 0;

        int flushPeriodInMs = metadata().params.memtableFlushPeriodInMs;
        flushPeriodInMs = pickSmallerFlushPeriod(flushPeriodInMs, CassandraRelevantProperties.FLUSH_PERIOD_IN_MILLIS.getInt());

        // When creating CFS, indexManager is initialized after memtable, we need to handle null here; Later when SAI
        // is initialized, SAI will force flush to create new memtable with proper flush period.
        if (indexManager == null)
            return flushPeriodInMs;

        for (Index index : indexManager.listIndexes())
            flushPeriodInMs = pickSmallerFlushPeriod(flushPeriodInMs, index.getFlushPeriodInMs());
        return flushPeriodInMs;
    }

    private static int pickSmallerFlushPeriod(int period1, int period2)
    {
        if (period1 > 0 && period2 > 0)
            return Math.min(period1, period2);
        return period1 > 0 ? period1 : period2;
    }

    public Map<TimeUUID, PendingStat> getPendingRepairStats()
    {
        Map<TimeUUID, PendingStat.Builder> builders = new HashMap<>();
        for (SSTableReader sstable : getLiveSSTables())
        {
            TimeUUID session = sstable.getPendingRepair();
            if (session == null)
                continue;

            if (!builders.containsKey(session))
                builders.put(session, new PendingStat.Builder());

            builders.get(session).addSSTable(sstable);
        }

        Map<TimeUUID, PendingStat> stats = new HashMap<>();
        for (Map.Entry<TimeUUID, PendingStat.Builder> entry : builders.entrySet())
        {
            stats.put(entry.getKey(), entry.getValue().build());
        }
        return stats;
    }

    public boolean isFilterFullyCoveredBy(ClusteringIndexFilter filter,
                                          DataLimits limits,
                                          CachedPartition cached,
                                          long nowInSec,
                                          boolean enforceStrictLiveness)
    {
        // We can use the cached value only if we know that no data it doesn't contain could be covered
        // by the query filter, that is if:
        //   1) either the whole partition is cached
        //   2) or we can ensure than any data the filter selects is in the cached partition

        // We can guarantee that a partition is fully cached if the number of rows it contains is less than
        // what we were caching when it was cached. When doing that, we should be careful about expiring cells: we
        // should count something expired that wasn't when the partition was cached, or we could decide that the whole
        // partition is cached when it's not. This is why we use CachedPartition#isFullyCached.
        if (cached.isFullyCached())
            return true;

        // If the whole partition isn't cached, then we must guarantee that the filter cannot select data that
        // is not in the cache. We can guarantee that if either the filter is a "head filter" and the cached
        // partition has more live rows that queried (where live rows refers to the rows that are live now),
        // or if we can prove that everything the filter selects is in the cached partition based on its content.
        return (filter.isHeadFilter() && limits.hasEnoughLiveData(cached,
                                                                  nowInSec,
                                                                  filter.selectsAllPartition(),
                                                                  enforceStrictLiveness))
               || filter.isFullyCoveredBy(cached);
    }

    public PaxosRepairHistory getPaxosRepairHistory()
    {
        return paxosRepairHistory.get().getHistory();
    }

    public PaxosRepairHistory getPaxosRepairHistoryForRanges(Collection<Range<Token>> ranges)
    {
        return paxosRepairHistory.get().getHistoryForRanges(ranges);
    }

    public void syncPaxosRepairHistory(PaxosRepairHistory sync, boolean flush)
    {
        paxosRepairHistory.get().merge(sync, flush);
    }

    public void onPaxosRepairComplete(Collection<Range<Token>> ranges, Ballot highBallot)
    {
        paxosRepairHistory.get().add(ranges, highBallot, true);
    }

    public Ballot getPaxosRepairLowBound(DecoratedKey key)
    {
        return paxosRepairHistory.get().getBallotForToken(key.getToken());
    }

    public long getDefaultGcBefore(long nowInSec)
    {
        // 2ndary indexes have ExpiringColumns too, so we need to purge tombstones deleted before now. We do not need to
        // add any GcGrace however since 2ndary indexes are local to a node.
        return isIndex() ? nowInSec : gcBefore(nowInSec);
    }

    public long gcBefore(long nowInSec)
    {
        TableMetadata metadata = metadata();
        if (metadata.requiresAccordSupport())
            return NO_GC;
        return nowInSec - metadata.params.gcGraceSeconds;
    }

    public RefViewFragment selectAndReference(Function<View, Iterable<SSTableReader>> filter)
    {
        long failingSince = -1L;
        while (true)
        {
            ViewFragment view = select(filter);
            Refs<SSTableReader> refs = Refs.tryRef(view.sstables);
            if (refs != null)
                return new RefViewFragment(view.sstables, view.memtables, refs);
            if (failingSince <= 0)
            {
                failingSince = nanoTime();
            }
            else if (nanoTime() - failingSince > TimeUnit.MILLISECONDS.toNanos(100))
            {
                List<SSTableReader> released = new ArrayList<>();
                for (SSTableReader reader : view.sstables)
                    if (reader.selfRef().globalCount() == 0)
                        released.add(reader);
                NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.SECONDS,
                                 "Spinning trying to capture readers {}, released: {}, ", view.sstables, released);
                failingSince = nanoTime();
            }
        }
    }

    public ViewFragment select(Function<View, Iterable<SSTableReader>> filter)
    {
        View view = data.getView();
        List<SSTableReader> sstables = Lists.newArrayList(Objects.requireNonNull(filter.apply(view)));
        return new ViewFragment(sstables, view.getAllMemtables());
    }

    // WARNING: this returns the set of LIVE sstables only, which may be only partially written
    @Override
    public List<String> getSSTablesForKey(String key)
    {
        return getSSTablesForKey(key, false);
    }

    @Override
    public List<String> getSSTablesForKey(String key, boolean hexFormat)
    {
        return withSSTablesForKey(key, hexFormat, SSTableReader::getFilename);
    }

    @Override
    public Map<Integer, Set<String>> getSSTablesForKeyWithLevel(String key, boolean hexFormat)
    {
        List<Pair<Integer, String>> ssts = withSSTablesForKey(key, hexFormat, sstr -> Pair.create(sstr.getSSTableLevel(), sstr.getFilename()));
        HashMap<Integer, Set<String>> result = new HashMap<>();
        for (Pair<Integer, String> sst : ssts)
        {
            Set<String> perLevel = result.get(sst.left);
            if (perLevel == null)
            {
                perLevel = new HashSet<>();
                result.put(sst.left, perLevel);
            }

            perLevel.add(sst.right);
        }

        return result;
    }

    public <T> List<T> withSSTablesForKey(String key, boolean hexFormat, Function<SSTableReader, T> mapper)
    {
        ByteBuffer keyBuffer = hexFormat ? ByteBufferUtil.hexToBytes(key) : metadata().partitionKeyType.fromString(key);
        DecoratedKey dk = decorateKey(keyBuffer);
        try (OpOrder.Group op = readOrdering.start())
        {
            List<T> mapped = new ArrayList<>();
            for (SSTableReader sstr : select(View.select(SSTableSet.LIVE, dk)).sstables)
            {
                // check if the key actually exists in this sstable, without updating cache and stats
                if (sstr.getPosition(dk, SSTableReader.Operator.EQ, false) >= 0)
                    mapped.add(mapper.apply(sstr));
            }
            return mapped;
        }
    }

    @Override
    public void beginLocalSampling(String sampler, int capacity, int durationMillis)
    {
        metric.samplers.get(SamplerType.valueOf(sampler)).beginSampling(capacity, durationMillis);
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Override
    public List<CompositeData> finishLocalSampling(String sampler, int count) throws OpenDataException
    {
        Sampler samplerImpl = metric.samplers.get(SamplerType.valueOf(sampler));
        List<Sample> samplerResults = samplerImpl.finishSampling(count);
        List<CompositeData> result = new ArrayList<>(count);
        for (Sample counter : samplerResults)
        {
            //Not duplicating the buffer for safety because AbstractSerializer and ByteBufferUtil.bytesToHex
            //don't modify position or limit
            result.add(new CompositeDataSupport(COUNTER_COMPOSITE_TYPE, COUNTER_NAMES, new Object[] {
                    getKeyspaceName() + "." + name,
                    counter.count,
                    counter.error,
                    samplerImpl.toString(counter.value) })); // string
        }
        return result;
    }

    @Override
    public boolean isCompactionDiskSpaceCheckEnabled()
    {
        return compactionSpaceCheck;
    }

    @Override
    public void compactionDiskSpaceCheck(boolean enable)
    {
        compactionSpaceCheck = enable;
    }

    public void cleanupCache()
    {
        Collection<Range<Token>> ranges = StorageService.instance.getLocalReplicas(getKeyspaceName()).ranges();

        for (Iterator<RowCacheKey> keyIter = CacheService.instance.rowCache.keyIterator();
             keyIter.hasNext(); )
        {
            RowCacheKey key = keyIter.next();
            DecoratedKey dk = decorateKey(ByteBuffer.wrap(key.key));
            if (key.sameTable(metadata()) && !Range.isInRanges(dk.getToken(), ranges))
                invalidateCachedPartition(dk);
        }

        if (metadata().isCounter())
        {
            for (Iterator<CounterCacheKey> keyIter = CacheService.instance.counterCache.keyIterator();
                 keyIter.hasNext(); )
            {
                CounterCacheKey key = keyIter.next();
                DecoratedKey dk = decorateKey(key.partitionKey());
                if (key.sameTable(metadata()) && !Range.isInRanges(dk.getToken(), ranges))
                    CacheService.instance.counterCache.remove(key);
            }
        }
    }

    public ClusteringComparator getComparator()
    {
        return metadata().comparator;
    }

    /**
     * @return the cached partition for @param key if it is already present in the cache.
     * Not that this will not readAndCache the parition if it is not present, nor
     * are these calls counted in cache statistics.
     *
     * Note that this WILL cause deserialization of a SerializingCache partition, so if all you
     * need to know is whether a partition is present or not, use containsCachedParition instead.
     */
    public CachedPartition getRawCachedPartition(DecoratedKey key)
    {
        if (!isRowCacheEnabled())
            return null;
        IRowCacheEntry cached = CacheService.instance.rowCache.getInternal(new RowCacheKey(metadata(), key));
        return cached == null || cached instanceof RowCacheSentinel ? null : (CachedPartition)cached;
    }

    private void invalidateCaches()
    {
        CacheService.instance.invalidateKeyCacheForCf(metadata());
        CacheService.instance.invalidateRowCacheForCf(metadata());
        if (metadata().isCounter())
            CacheService.instance.invalidateCounterCacheForCf(metadata());
    }

    public int invalidateRowCache(Collection<Bounds<Token>> boundsToInvalidate)
    {
        int invalidatedKeys = 0;
        for (Iterator<RowCacheKey> keyIter = CacheService.instance.rowCache.keyIterator();
             keyIter.hasNext(); )
        {
            RowCacheKey key = keyIter.next();
            DecoratedKey dk = decorateKey(ByteBuffer.wrap(key.key));
            if (key.sameTable(metadata()) && Bounds.isInBounds(dk.getToken(), boundsToInvalidate))
            {
                invalidateCachedPartition(dk);
                invalidatedKeys++;
            }
        }
        return invalidatedKeys;
    }

    public int invalidateCounterCache(Collection<Bounds<Token>> boundsToInvalidate)
    {
        int invalidatedKeys = 0;
        for (Iterator<CounterCacheKey> keyIter = CacheService.instance.counterCache.keyIterator();
             keyIter.hasNext(); )
        {
            CounterCacheKey key = keyIter.next();
            DecoratedKey dk = decorateKey(key.partitionKey());
            if (key.sameTable(metadata()) && Bounds.isInBounds(dk.getToken(), boundsToInvalidate))
            {
                CacheService.instance.counterCache.remove(key);
                invalidatedKeys++;
            }
        }
        return invalidatedKeys;
    }

    /**
     * @return true if @param key is contained in the row cache
     */
    public boolean containsCachedParition(DecoratedKey key)
    {
        return CacheService.instance.rowCache.getCapacity() != 0 && CacheService.instance.rowCache.containsKey(new RowCacheKey(metadata(), key));
    }

    public void invalidateCachedPartition(RowCacheKey key)
    {
        CacheService.instance.rowCache.remove(key);
    }

    @Override
    public void invalidateCachedPartition(DecoratedKey key)
    {
        if (!isRowCacheEnabled())
            return;

        invalidateCachedPartition(new RowCacheKey(metadata(), key));
    }

    public ClockAndCount getCachedCounter(CounterCacheKey key)
    {
        if (CacheService.instance.counterCache.getCapacity() == 0L) // counter cache disabled.
            return null;
        return CacheService.instance.counterCache.get(key);
    }

    public void putCachedCounter(CounterCacheKey key, ClockAndCount clockAndCount)
    {
        if (CacheService.instance.counterCache.getCapacity() == 0L) // counter cache disabled.
            return;
        CacheService.instance.counterCache.put(key, clockAndCount);
    }

    public void forceMajorCompaction()
    {
        forceMajorCompaction(false, -1);
    }

    @Override
    public void forceMajorCompaction(boolean splitOutput)
    {
        forceMajorCompaction(splitOutput, -1);
    }

    public void forceMajorCompaction(int permittedParallelism)
    {
        forceMajorCompaction(false, permittedParallelism);
    }

    public void forceMajorCompaction(boolean splitOutput, int permittedParallelism)
    {
        CompactionManager.instance.performMaximal(this, splitOutput, permittedParallelism);
    }

    @VisibleForTesting
    public List<Future<?>> submitMajorCompaction(boolean splitOutput, int permittedParallelism)
    {
        return CompactionManager.instance.submitMaximal(this, splitOutput, permittedParallelism);
    }

    @Override
    public void forceCompactionForTokenRange(Collection<Range<Token>> tokenRanges) throws ExecutionException, InterruptedException
    {
        CompactionManager.instance.forceCompactionForTokenRange(this, tokenRanges);
    }

    @Override
    public void forceCompactionForTokenRanges(String... strings)
    {
        CompactionManager.instance.forceCompactionForTokenRange(this, toTokenRanges(getPartitioner(), strings));
    }

    static Set<Range<Token>> toTokenRanges(IPartitioner partitioner, String... strings)
    {
        Token.TokenFactory tokenFactory = partitioner.getTokenFactory();
        Set<Range<Token>> tokenRanges = new HashSet<>();
        for (String str : strings)
        {
            String[] splits = str.split(TOKEN_DELIMITER);
            assert splits.length == 2 : String.format("Unable to parse token range %s; needs to have two tokens separated by %s", str, TOKEN_DELIMITER);
            String lhsStr = splits[0];
            assert !Strings.isNullOrEmpty(lhsStr) : String.format("Unable to parse token range %s; left hand side of the token separater is empty", str);
            String rhsStr = splits[1];
            assert !Strings.isNullOrEmpty(rhsStr) : String.format("Unable to parse token range %s; right hand side of the token separater is empty", str);
            Token lhs = tokenFactory.fromString(lhsStr);
            Token rhs = tokenFactory.fromString(rhsStr);
            tokenRanges.add(new Range<>(lhs, rhs));
        }
        return tokenRanges;
    }

    public void forceCompactionForKey(DecoratedKey key)
    {
        CompactionManager.instance.forceCompactionForKey(this, key);
    }

    public void forceCompactionKeysIgnoringGcGrace(String... partitionKeysIgnoreGcGrace)
    {
        List<DecoratedKey> decoratedKeys = new ArrayList<>();
        try
        {
            partitionKeySetIgnoreGcGrace.clear();

            for (String key : partitionKeysIgnoreGcGrace) {
                DecoratedKey dk = decorateKey(metadata().partitionKeyType.fromString(key));
                partitionKeySetIgnoreGcGrace.add(dk);
                decoratedKeys.add(dk);
            }

            CompactionManager.instance.forceCompactionForKeys(this, decoratedKeys);
        } finally
        {
            partitionKeySetIgnoreGcGrace.clear();
        }
    }

    @Override
    public boolean shouldIgnoreGcGraceForKey(DecoratedKey dk)
    {
        return partitionKeySetIgnoreGcGrace.contains(dk);
    }

    public boolean shouldIgnoreGcGraceForAnyKey()
    {
        return !partitionKeySetIgnoreGcGrace.isEmpty();
    }

    public static Iterable<ColumnFamilyStore> all()
    {
        List<Iterable<ColumnFamilyStore>> stores = new ArrayList<>(Schema.instance.getKeyspaces().size());
        for (Keyspace keyspace : Keyspace.all())
        {
            stores.add(keyspace.getColumnFamilyStores());
        }
        return Iterables.concat(stores);
    }

    public Iterable<DecoratedKey> keySamples(Range<Token> range)
    {
        try (RefViewFragment view = selectAndReference(View.selectFunction(SSTableSet.CANONICAL)))
        {
            Iterable<DecoratedKey>[] samples = new Iterable[view.sstables.size()];
            int i = 0;
            for (SSTableReader sstable: view.sstables)
            {
                samples[i++] = sstable.getKeySamples(range);
            }
            return Iterables.concat(samples);
        }
    }

    public long estimatedKeysForRange(Range<Token> range)
    {
        try (RefViewFragment view = selectAndReference(View.selectFunction(SSTableSet.CANONICAL)))
        {
            long count = 0;
            for (SSTableReader sstable : view.sstables)
                count += sstable.estimatedKeysForRanges(Collections.singleton(range));
            return count;
        }
    }

    public void writeAndAddMemtableRanges(TimeUUID repairSessionID,
                                          Supplier<Collection<Range<PartitionPosition>>> rangesSupplier,
                                          Refs<SSTableReader> placeIntoRefs)
    {
        SSTableMultiWriter memtableContent = writeMemtableRanges(rangesSupplier, repairSessionID);
        if (memtableContent != null)
        {
            try
            {
                Collection<SSTableReader> sstables = memtableContent.finish(true, storageHandler);
                try (Refs sstableReferences = Refs.ref(sstables))
                {
                    // This moves all references to placeIntoRefs, clearing sstableReferences
                    placeIntoRefs.addAll(sstableReferences);
                }

                // Release the reference any written sstables start with.
                for (SSTableReader rdr : sstables)
                {
                    rdr.selfRef().release();
                    logger.debug("Memtable ranges (keys {} size {}) written in {}",
                                 rdr.estimatedKeys(),
                                 rdr.getDataChannel().size(),
                                 rdr);
                }
            }
            catch (Throwable t)
            {
                memtableContent.close();
                Throwables.throwIfUnchecked(t);
                throw new RuntimeException(t);
            }
        }
    }

    private SSTableMultiWriter writeMemtableRanges(Supplier<Collection<Range<PartitionPosition>>> rangesSupplier,
                                                   TimeUUID repairSessionID)
    {
        if (!streamFromMemtable())
            return null;

        Collection<Range<PartitionPosition>> ranges = rangesSupplier.get();
        Memtable current = getTracker().getView().getCurrentMemtable();
        if (current.isClean())
            return null;

        try (OpOrder.Group protectData = readOrdering.start())
        {
            List<Memtable.FlushablePartitionSet<?>> dataSets = new ArrayList<>(ranges.size());
            IntervalSet.Builder<CommitLogPosition> commitLogIntervals = new IntervalSet.Builder();
            long keys = 0;
            for (Range<PartitionPosition> range : ranges)
            {
                Memtable.FlushablePartitionSet<?> dataSet = current.getFlushSet(range.left, range.right);
                dataSets.add(dataSet);
                commitLogIntervals.add(dataSet.commitLogLowerBound(), dataSet.commitLogUpperBound());
                keys += dataSet.partitionCount();
            }
            if (keys == 0)
                return null;

            // TODO: Can we write directly to stream, skipping disk?
            Memtable.FlushablePartitionSet<?> firstDataSet = dataSets.get(0);
            SSTableMultiWriter writer = createSSTableMultiWriter(newSSTableDescriptor(directories.getDirectoryForNewSSTables()),
                                                                 keys,
                                                                 0,
                                                                 repairSessionID,
                                                                 false,
                                                                 commitLogIntervals.build(),
                                                                 new SerializationHeader(true,
                                                                                         firstDataSet.metadata(),
                                                                                         firstDataSet.columns(),
                                                                                         firstDataSet.encodingStats()),
                                                                 DO_NOT_TRACK);
            try
            {
                for (Memtable.FlushablePartitionSet<?> dataSet : dataSets)
                    new Flushing.FlushRunnable(dataSet, writer, metric, false).call();  // executes on this thread

                return writer;
            }
            catch (Error | RuntimeException t)
            {
                writer.abort(t);
                throw t;
            }
        }
    }

    private static final ILifecycleTransaction DO_NOT_TRACK = new ILifecycleTransaction()
    {
        @Override
        public void trackNew(SSTable sstable)
        {

        }

        @Override
        public void untrackNew(SSTable sstable)
        {

        }

        @Override
        public OperationType opType()
        {
            return OperationType.FLUSH;
        }

        @Override
        public void checkpoint() {}

        @Override
        public Throwable abortCheckpoint(Throwable accumulate) {return accumulate;}

        @Override
        public void update(SSTableReader reader, boolean original) {}

        @Override
        public void update(Collection<SSTableReader> readers, boolean original) {}

        @Override
        public SSTableReader current(SSTableReader reader) {return null;}

        @Override
        public void obsolete(SSTableReader reader) {}

        @Override
        public void obsoleteOriginals() {}

        @Override
        public Set<SSTableReader> originals() {return Set.of();}

        @Override
        public boolean isObsolete(SSTableReader reader) {return false;}

        @Override
        public boolean isOffline() {return false;}

        @Override
        public TimeUUID opId() {return null;}

        @Override
        public void cancel(SSTableReader removedSSTable) {}

        @Override
        public Throwable commit(Throwable accumulate) {return null;}

        @Override
        public Throwable abort(Throwable accumulate) {return null;}

        @Override
        public void prepareToCommit() {}

        @Override
        public void close() {}
    };

    /*
     * For testing.  No effort is made to clear historical or even the current memtables, nor for
     * thread safety.  All we do is wipe the sstable containers clean, while leaving the actual
     * data files present on disk.  (This allows tests to easily call loadNewSSTables on them.)
     *
     * This will release references to current SSTableReader instances. Test that wishes to keep
     * references to these sstables must reference then prior to calling this method via
     * {@link SSTableReader#selfRef().ref()}.
     */
    @VisibleForTesting
    public void clearUnsafe()
    {
        for (final ColumnFamilyStore cfs : concatWithIndexes())
        {
            cfs.runWithCompactionsDisabled((Callable<Void>) () -> {
                cfs.data.reset(cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE)));
                cfs.reloadCompactionStrategy(metadata().params.compaction, CompactionStrategyContainer.ReloadReason.FULL);
                return null;
            }, OperationType.P0, true, false, TableOperation.StopTrigger.UNIT_TESTS);
        }
    }

    public void truncateBlocking()
    {
        truncateBlocking(false);
    }

    public void truncateBlockingWithoutSnapshot()
    {
        truncateBlocking(true);
    }

    @FunctionalInterface
    interface AdaptiveLogger
    {
        void log(String template, Object... args);
    }

    /**
     * Truncate deletes the entire column family's data with no expensive tombstone creation
     * @param noSnapshot if {@code true} no snapshot will be taken
     */
    private void truncateBlocking(boolean noSnapshot)
    {
        List<ColumnFamilyStore> truncated = Lists.newArrayList(viewManager.allViewsCfs());
        truncated.add(this);

        // first of all, so that streamed data is either added before and truncated below, or not added
        for (ColumnFamilyStore cfs : truncated)
            cfs.truncationStarted();

        boolean succeeded = false;
        try
        {
            truncate(noSnapshot);
            succeeded = true;
        }
        finally
        {
            for (ColumnFamilyStore cfs : truncated)
                cfs.truncationEnded(succeeded);
        }
    }

    private void truncate(boolean noSnapshot)
    {
        // We have two goals here:
        // - truncate should delete everything written before truncate was invoked
        // - but not delete anything that isn't part of the snapshot we create.
        // We accomplish this by first flushing manually, then snapshotting, and
        // recording the timestamp IN BETWEEN those actions. Any sstables created
        // with this timestamp or greater time, will not be marked for delete.
        //
        // Bonus complication: since we store commit log segment position in sstable metadata,
        // truncating those sstables means we will replay any CL segments from the
        // beginning if we restart before they [the CL segments] are discarded for
        // normal reasons post-truncate.  To prevent this, we store truncation
        // position in the System keyspace.
        AdaptiveLogger log = truncateLogger();

        log.log("Truncating {}.{}", getKeyspaceName(), name);

        viewManager.stopBuild();

        final CommitLogPosition replayAfter;
        // before the memtable is flushed or dropped, as only writes that are in it by then are truncated;
        // the store of an index has the id of its base table, which isn't truncated
        final RecordPointer accordPosition = isIndex() ? null : AccordService.syncJournalForTruncate(metadata());

        // This is a no-op on local storage, but on remote storage where compaction runs offline, this
        // ensures that any live sstables created by the compaction process before it was interrupted,
        // will actually be obsoleted by one of the writers - since all writers must be running for
        // a truncate to run, then at least one writer per token range will load sstables created by compaction
        storageHandler.reloadSSTables(StorageHandler.ReloadReason.TRUNCATION);

        if (!noSnapshot &&
               ((keyspace.getMetadata().params.durableWrites && !memtableWritesAreDurable())  // need to clear dirty regions
               || isAutoSnapshotEnabled()))
        {
            replayAfter = forceBlockingFlush(FlushReason.TRUNCATE);
            viewManager.forceBlockingFlush(FlushReason.TRUNCATE);
        }
        else
        {
            // just nuke the memtable data w/o writing to disk first
            // note: this does not wait for the switch to complete, but because the post-flush processing is serial,
            // the call below does.
            viewManager.dumpMemtables();
            replayAfter = FBUtilities.waitOnFuture(dumpMemtable());
        }

        Throwable failure = null;
        try
        {
            // run with sstable reloading disabled so that remote storage does not reload sstables we are discarding
            Boolean[] result = new Boolean[1];
            storageHandler.runWithReloadingDisabled(() -> {
                result[0] = runWithCompactionsDisabled(() -> runTruncate(getTruncationTime(), noSnapshot, replayAfter, accordPosition), OperationType.P0, true, true, AbstractTableOperation.StopTrigger.TRUNCATE);
            });
            Boolean succeeded = result[0];
            // null means compactions couldn't be disabled, not failure of the truncate work itself
            if (succeeded == null)
                failure = new TruncateException("Unable to stop in-progress compactions. Please retry when current compaction tasks have completed or overall system load has decreased.");
            else if (!succeeded)
                failure = new TruncateException("Truncate failed.");
        }
        catch (Throwable t)
        {
            failure = t;
        }

        try
        {
            viewManager.build();
        }
        catch (Throwable t)
        {
            failure = merge(failure, t);
        }

        maybeFail(failure);

        log.log("Truncate of {}.{} is complete", getKeyspaceName(), name);
    }

    /**
     * Has to be called with compactions disabled. A compaction of data from before and after the truncation time results
     * in an sstable that is newer than the truncation, which would keep the old data.
     */
    private long getTruncationTime()
    {
        long now = currentTimeMillis();
        // make sure none of our sstables are somehow in the future (clock drift, perhaps)
        for (ColumnFamilyStore cfs : concatWithIndexes())
            for (SSTableReader sstable : cfs.getLiveSSTables())
                now = Math.max(now, sstable.maxDataAge);
        return now;
    }

    private AdaptiveLogger truncateLogger()
    {
        if (keyspace.getName().equals(SchemaConstants.SYSTEM_KEYSPACE_NAME))
            return logger::debug;
        else
            return logger::info;
    }

    private boolean runTruncate(long truncatedAt, boolean noSnapshot, CommitLogPosition replayAfter, @Nullable RecordPointer accordPosition)
    {
        truncateLogger().log("Truncating {}.{} with truncatedAt={}", getKeyspaceName(), getTableName(), truncatedAt);
        // since truncation can happen at different times on different nodes, we need to make sure
        // that any repairs are aborted, otherwise we might clear the data on one node and then
        // stream in data that is actually supposed to have been deleted
        ActiveRepairService.instance().abort((prs) -> prs.getTableIds().contains(metadata.id),
                                             "Stopping parent sessions {} due to truncation of tableId=" + metadata.id);
        data.notifyTruncated(replayAfter, noSnapshot, truncatedAt, DatabaseDescriptor.getAutoSnapshotTtl());

        try
        {
            discardSSTables(truncatedAt);

            indexManager.truncateAllIndexesBlocking(truncatedAt);
            viewManager.truncateBlocking(replayAfter, truncatedAt);

            SystemKeyspace.saveTruncationRecord(metadata.id, truncatedAt, replayAfter, accordPosition);
        }
        finally
        {
            logger.trace("cleaning out row cache");
            invalidateCaches();
            for (ColumnFamilyStore viewCfs : viewManager.allViewsCfs())
                viewCfs.invalidateCaches();
        }
        return true;
    }

    /**
     * Drops current memtable without flushing to disk. This should only be called when truncating a column family
     * that cannot have dirty intervals in the commit log (i.e. one which is not durable, or where the memtable itself
     * performs durable writes).
     */
    public Future<CommitLogPosition> dumpMemtable()
    {
        synchronized (data)
        {
            final Flush flush = new Flush(true);
            flushExecutor.execute(flush);
            postFlushExecutor.execute(flush.postFlushTask);
            return flush.postFlushTask;
        }
    }

    public void unloadCf()
    {
        if (keyspace.getMetadata().params.durableWrites && !memtableWritesAreDurable())  // need to clear dirty regions
            forceBlockingFlush(ColumnFamilyStore.FlushReason.DROP);
        else
            FBUtilities.waitOnFuture(dumpMemtable());
    }

    /**
     * @return whether an operation runs with compactions disabled on this table (see {@link #runWithCompactionsDisabled})
     */
    public boolean isRunningWithCompactionsDisabled()
    {
        return longRunningSerializedOperationsLock.isLocked();
    }

    @Override
    public <V> V runWithCompactionsDisabled(Callable<V> callable, OperationType operationType, boolean interruptValidation, boolean interruptViews, TableOperation.StopTrigger trigger)
    {
        return runWithCompactionsDisabled(callable, (sstable) -> true, operationType, interruptValidation, interruptViews, true, trigger);
    }

    /**
     * Runs callable with compactions paused and compactions including sstables matching sstablePredicate stopped
     *
     * @param callable what to do when compactions are paused
     * @param sstablesPredicate which sstables should we cancel compactions for
     * @param interruptValidation if we should interrupt validation compactions
     * @param interruptViews if we should interrupt view compactions and view builds
     * @param interruptIndexes if we should interrupt compactions on indexes. NOTE: if you set this to true your sstablePredicate
     *                         must be able to handle LocalPartitioner sstables!
     * @param trigger the cause for interrupting compactions
     */
    public <V> V runWithCompactionsDisabled(Callable<V> callable,
                                            Predicate<SSTableReader> sstablesPredicate,
                                            OperationType operationType,
                                            boolean interruptValidation,
                                            boolean interruptViews,
                                            boolean interruptIndexes,
                                            TableOperation.StopTrigger trigger)
    {
        // synchronize so that concurrent invocations don't re-enable compactions partway through unexpectedly,
        // and so we only run one major compaction at a time
        longRunningSerializedOperationsLock.lock();
        try
        {
            logger.debug("Started cancelling in-progress compactions for {}", metadata.name);
            Iterable<ColumnFamilyStore> toInterruptFor = concatWith(interruptIndexes, interruptViews);

            Iterable<TableMetadata> toInterruptForMetadata = Iterables.transform(toInterruptFor, ColumnFamilyStore::metadata);

            logger.debug("Cancelling in-progress compactions for {}.{} ({}) {}", metadata.keyspace, metadata.name,
                         debugToInterruptFor(toInterruptFor), onelinerStackTrace(new Throwable()));

            try (CompactionManager.CompactionPauser pause = CompactionManager.instance.pauseGlobalCompaction();
                 CompactionManager.CompactionPauser pausedStrategies = pauseCompactionStrategies(toInterruptFor))
            {
                List<TableOperation> uninterruptibleOps = CompactionManager.instance.getCompactionsMatching(toInterruptForMetadata,
                                                                                                              sstablesPredicate,
                                                                                                              (progress) -> progress.operationType().priority <= operationType.priority
                                                                                                                          && (interruptViews || progress.operationType() != OperationType.VIEW_BUILD));
                if (!uninterruptibleOps.isEmpty())
                {
                    logger.info("Unable to cancel in-progress compactions, since they're running with higher or same priority: {}. You can abort these operations using `nodetool stop`.",
                                uninterruptibleOps.stream().map((compaction) -> String.format("%s@%s (%s)",
                                                                                                compaction.getProgress().operationType(),
                                                                                                compaction.getProgress().metadata().name,
                                                                                                compaction.getProgress().operationId()))
                                                    .collect(Collectors.joining(",")));
                    return null;
                }

                Collection<AbstractCompactionTask> uninterruptibleTasks = CompactionManager.instance.active.getScheduledTasksMatching(toInterruptFor,
                                                                                                                                      sstablesPredicate,
                                                                                                                                      task -> task.getCompactionType().priority <= operationType.priority);
                if (!uninterruptibleTasks.isEmpty())
                {
                    logger.info("Unable to cancel {} scheduled compactions with higher or same priority. You can abort these operations using `nodetool stop`.", uninterruptibleTasks.size());
                    return null;
                }

                // We have checked that there are no operations with overriding priority and can now stop all the tasks
                // we find satisfying the sstables predicate. If new higher-priority tasks happen to appear in-between,
                // we will still stop them; any task that appears at this point is in violation of the compaction pause
                // we are operating under and is okay to cancel.

                // Cancel scheduled compactions matching predicate. This must be done first because tasks progress from
                // scheduled to active.
                CompactionManager.instance.active.cancelScheduledTasksAffecting(toInterruptFor, sstablesPredicate, trigger);

                // interrupt in-progress compactions
                CompactionManager.instance.interruptCompactionForCFs(toInterruptFor, sstablesPredicate, interruptValidation, interruptViews, trigger);

                // keep interrupting until done, as operations holding matching sstables may start new tasks meanwhile
                CompactionManager.instance.waitForCessation(toInterruptFor, sstablesPredicate, interruptValidation, interruptViews, trigger);

                // doublecheck that we finished, instead of timing out
                if (!allCompactionsFinished(toInterruptFor, sstablesPredicate))
                    return null;

                logger.trace("Compactions successfully cancelled");

                // run our task
                try
                {
                    return callable.call();
                }
                catch (Exception e)
                {
                    throw new RuntimeException(e);
                }
            }
            finally
            {
                logger.debug("Finished cancelling in-progress compactions for {}", metadata.name);
            }
        }
        finally
        {
            longRunningSerializedOperationsLock.unlock();
        }
    }

    private boolean allCompactionsFinished( Iterable<ColumnFamilyStore> cfss, Predicate<SSTableReader> sstablesPredicate)
    {
        for (ColumnFamilyStore cfs : cfss)
        {
            List<SSTableReader> compactingSatisfyingPredicate = cfs.getCompactingSSTables().stream().filter(sstablesPredicate).collect(Collectors.toList());
            if (!compactingSatisfyingPredicate.isEmpty())
            {
                logger.warn("Unable to cancel in-progress compactions for {}.{}.  Perhaps there is an unusually " +
                            "large row in progress somewhere, or the system is simply overloaded.", metadata.keyspace, metadata.name);
                logger.debug("SSTables in in-flight operations: {}", compactingSatisfyingPredicate);
                logger.debug("Operations involving these sstables: {}", CompactionManager.instance.getOperationsInvolving(List.of(cfs.metadata()), sstablesPredicate));
                return false;
            }
        }

        return true;
    }

    private static CompactionManager.CompactionPauser pauseCompactionStrategies(Iterable<ColumnFamilyStore> toPause)
    {
        ArrayList<ColumnFamilyStore> successfullyPaused = new ArrayList<>();
        try
        {
            for (ColumnFamilyStore cfs : toPause)
            {
                successfullyPaused.ensureCapacity(successfullyPaused.size() + 1); // to avoid OOM:ing after pausing the strategies
                cfs.pauseCompactionStrategy();
                successfullyPaused.add(cfs);
            }
            return () -> maybeFail(resumeAll(null, toPause));
        }
        catch (Throwable t)
        {
            resumeAll(t, successfullyPaused);
            throw t;
        }
    }

    private void pauseCompactionStrategy()
    {
        synchronized (strategyFactory)
        {
            strategyContainer.pause();
            compactionStrategyPaused = true;
        }
    }

    private void resumeCompactionStrategy()
    {
        synchronized (strategyFactory)
        {
            compactionStrategyPaused = false;
            strategyContainer.resume();
        }
    }

    private static Throwable resumeAll(Throwable accumulate, Iterable<ColumnFamilyStore> cfss)
    {
        for (ColumnFamilyStore cfs : cfss)
        {
            try
            {
                cfs.resumeCompactionStrategy();
            }
            catch (Throwable t)
            {
                accumulate = merge(accumulate, t);
            }
        }
        return accumulate;
    }

    private static String debugToInterruptFor(Iterable<ColumnFamilyStore> toInterruptFor)
    {
        StringBuilder debug = new StringBuilder();
        for (ColumnFamilyStore cfs : toInterruptFor)
            debug.append(cfs.getKeyspaceName()).append('.').append(cfs.getTableName()).append(',');
        debug.setLength(debug.length() - 1);
        return debug.toString();
    }

    private static String onelinerStackTrace(Throwable t)
    {
        return ExceptionUtils.getStackTrace(t)
            .replace("java.lang.Throwable", "")
            .replaceAll("at org[.]apache[.]cassandra[.]", "at ..")
            .replaceAll("at [a-z].+\n", "")
            .replaceAll("\n|\t", " ")
            .replaceAll(" +", " ");
     }

    public <T> T withAllSSTables(final OperationType operationType, TableOperation.StopTrigger trigger, Function<LifecycleTransaction, T> op)
    {
        Callable<LifecycleTransaction> callable = () -> {
            assert data.getCompacting().isEmpty() : data.getCompacting();
            Iterable<SSTableReader> sstables = Iterables.filter(getLiveSSTables(), sstable -> !sstable.isMarkedSuspect());
            LifecycleTransaction modifier = data.tryModify(sstables, operationType);
            assert modifier != null: "something marked things compacting while compactions are disabled";
            return modifier;
        };

        try (LifecycleTransaction compacting = runWithCompactionsDisabled(callable, operationType, false, false, trigger))
        {
            return op.apply(compacting);
        }
    }

    @Override
    public String toString()
    {
        return String.format("%s.%s", getKeyspaceName(), getTableName());
    }

    /**
     * Do not use outside of tests / benchmarks.
     * Ensures no flushing will run while the given runnable is executing.
     */
    @VisibleForTesting
    public void unsafeRunWithoutFlushing(Runnable r)
    {
        synchronized (data)
        {
            r.run();
        }
    }

    public void disableAutoCompaction()
    {
        // we don't use CompactionStrategy.pause since we don't want users flipping that on and off
        // during runWithCompactionsDisabled
        strategyContainer.disable();
    }

    public boolean compactionShouldBeEnabled()
    {
        return strategyContainer.getCompactionParams().isEnabled();
    }

    public void enableAutoCompaction()
    {
        enableAutoCompaction(false);
    }

    /**
     * used for tests - to be able to check things after a minor compaction
     * @param waitForFuture if we should block until autocompaction is done
     */
    @VisibleForTesting
    public void enableAutoCompaction(boolean waitForFuture)
    {
        strategyContainer.enable();
        Future<?> future = CompactionManager.instance.submitBackground(this);
        if (waitForFuture)
            FBUtilities.waitOnFuture(future);
    }

    @Override
    public boolean isAutoCompactionDisabled()
    {
        return !this.strategyContainer.isEnabled();
    }

    public List<SSTableReader> getCandidatesForUpgrade()
    {
        Set<SSTableReader> compacting = getTracker().getCompacting();
        return getLiveSSTables().stream()
                                .filter(s -> !compacting.contains(s) && !s.descriptor.version.isLatestVersion())
                                .sorted((o1, o2) -> {
                                    File f1 = o1.descriptor.fileFor(Components.DATA);
                                    File f2 = o2.descriptor.fileFor(Components.DATA);
                                    return Longs.compare(f1.lastModified(), f2.lastModified());
                                }).collect(Collectors.toList());
    }

    public SortedLocalRanges getLocalRanges()
    {
        synchronized (this)
        {
            if (localRanges != null && !localRanges.isOutOfDate())
                return localRanges;

            localRanges = SortedLocalRanges.create(this);
            return localRanges;
        }
    }

    /**
     * Return the compaction strategy for this CFS. Even though internally the strategy container
     * implements the strategy, we would like to just expose {@link CompactionStrategy} externally.
     * This is not currently possible for the reasons explained in {@link this#getCompactionStrategyContainer()},
     * so we expose the container as well, but using a separate method, marked as deprecated.
     *
     * @return the compaction strategy for this CFS
     */
    public CompactionStrategy getCompactionStrategy()
    {
        return strategyContainer;
    }

    /**
     * The reasons for exposing the compaction strategy container are the following:
     *
     * - Unit tests
     * - Repair
     *
     * Eventually we would like to only expose the {@link CompactionStrategy}, so for new code call
     * {@link this#getCompactionStrategy()} instead.
     *
     * @return the compaction strategy container
     */
    /** @deprecated See STAR-13 */
    @Deprecated(since = "unknown")
    @VisibleForTesting
    public CompactionStrategyContainer getCompactionStrategyContainer()
    {
        return strategyContainer;
    }

    /**
     * This option determines if tombstones should only be removed when the sstable has been repaired.
     * Because this option was introduced in patch releases (I'm guessing), the compaction parameters were
     * abused. Eventually this option should be moved out of the compaction parameters. TODO: move it
     * to the new compaction strategy interface.
     *
     * @return true if tombstones can only be removed if the sstable has been repaired
     */
    @Override
    public boolean onlyPurgeRepairedTombstones()
    {
        // index sstables are never repaired
        if (isIndex())
            return false;

        // Here we need to ask the CSM for the parameters in case they were changed over JMX without changing the schema,
        // for now the CSM has the up-to-date copy of the params
        return strategyContainer.getCompactionParams().onlyPurgeRepairedTombstones();
    }

    @Override
    public void setCrcCheckChance(double crcCheckChance)
    {
        try
        {
            TableParams.builder(getKeyspaceName()).crcCheckChance(crcCheckChance).build().validate();
            for (ColumnFamilyStore cfs : concatWithIndexes())
            {
                cfs.crcCheckChance.set(crcCheckChance);
                cfs.metadata.setLocalOverrides(cfs.metadata().unbuild().crcCheckChance(crcCheckChance).build());
                for (SSTableReader sstable : cfs.getSSTables(SSTableSet.LIVE))
                    sstable.setCrcCheckChance(crcCheckChance);
            }
        }
        catch (ConfigurationException e)
        {
            throw new IllegalArgumentException(e.getMessage());
        }
    }


    @Override
    public Double getCrcCheckChance()
    {
        return crcCheckChance.value();
    }

    @Override
    public void setCompactionThresholds(int minThreshold, int maxThreshold)
    {
        validateCompactionThresholds(minThreshold, maxThreshold);

        minCompactionThreshold.set(minThreshold);
        maxCompactionThreshold.set(maxThreshold);
        CompactionManager.instance.submitBackground(this);
    }

    @Override
    public int getMinimumCompactionThreshold()
    {
        return minCompactionThreshold.value();
    }

    @Override
    public void setMinimumCompactionThreshold(int minCompactionThreshold)
    {
        validateCompactionThresholds(minCompactionThreshold, maxCompactionThreshold.value());
        this.minCompactionThreshold.set(minCompactionThreshold);
    }

    @Override
    public int getMaximumCompactionThreshold()
    {
        return maxCompactionThreshold.value();
    }

    @Override
    public void setMaximumCompactionThreshold(int maxCompactionThreshold)
    {
        validateCompactionThresholds(minCompactionThreshold.value(), maxCompactionThreshold);
        this.maxCompactionThreshold.set(maxCompactionThreshold);
    }

    private void validateCompactionThresholds(int minThreshold, int maxThreshold)
    {
        if (minThreshold > maxThreshold)
            throw new RuntimeException(String.format("The min_compaction_threshold cannot be larger than the max_compaction_threshold. " +
                                                     "Min is '%d', Max is '%d'.", minThreshold, maxThreshold));

        if (maxThreshold == 0 || minThreshold == 0)
            throw new RuntimeException("Disabling compaction by setting min_compaction_threshold or max_compaction_threshold to 0 " +
                                       "is deprecated, set the compaction strategy option 'enabled' to 'false' instead or use the nodetool command 'disableautocompaction'.");
    }

    // End JMX get/set.

    @Override
    public boolean isCompactionActive()
    {
        return getCompactionStrategyContainer().isActive();
    }

    public long getMaxSSTableBytes()
    {
        return getCompactionStrategy().getMaxSSTableBytes();
    }

    public int getMeanEstimatedCellPerPartitionCount()
    {
        long sum = 0;
        long count = 0;
        for (SSTableReader sstable : getSSTables(SSTableSet.CANONICAL))
        {
            long n = sstable.getEstimatedCellPerPartitionCount().count();
            sum += sstable.getEstimatedCellPerPartitionCount().mean() * n;
            count += n;
        }
        return count > 0 ? (int) (sum / count) : 0;
    }

    public double getMeanPartitionSize()
    {
        long sum = 0;
        long count = 0;
        for (SSTableReader sstable : getSSTables(SSTableSet.CANONICAL))
        {
            long n = sstable.getEstimatedPartitionSize().count();
            sum += sstable.getEstimatedPartitionSize().mean() * n;
            count += n;
        }
        return count > 0 ? sum * 1.0 / count : 0;
    }

    public int getMeanRowsPerPartition()
    {
        long totalRows = 0;
        long totalPartitions = 0;
        for (SSTableReader sstable : getSSTables(SSTableSet.CANONICAL))
        {
            totalPartitions += sstable.getEstimatedPartitionSize().count();
            totalRows += sstable.getTotalRows();
        }

        return totalPartitions > 0 ? (int) (totalRows / totalPartitions) : 0;
    }

    @Override
    public long estimateKeys()
    {
        long n = 0;
        for (SSTableReader sstable : getSSTables(SSTableSet.CANONICAL))
            n += sstable.estimatedKeys();
        return n;
    }

    @Override
    public IPartitioner getPartitioner()
    {
        return metadata().partitioner;
    }

    public DecoratedKey decorateKey(ByteBuffer key)
    {
        return getPartitioner().decorateKey(key);
    }

    @Override
    public BloomFilterTracker getBloomFilterTracker()
    {
        return bloomFilterTracker;
    }

    public long getBloomFilterFalsePositiveCount()
    {
        return bloomFilterTracker.getFalsePositiveCount();
    }

    public long getBloomFilterTruePositiveCount()
    {
        return bloomFilterTracker.getTruePositiveCount();
    }

    public long getBloomFilterTrueNegativeCount()
    {
        return bloomFilterTracker.getTrueNegativeCount();
    }

    public double getRecentBloomFilterFalsePositiveRate()
    {
        return bloomFilterTracker.getRecentFalsePositiveRate();
    }

    public double getRecentBloomFilterTruePositiveRate()
    {
        return bloomFilterTracker.getRecentTruePositiveRate();
    }

    public double getRecentBloomFilterTrueNegativeRate()
    {
        return bloomFilterTracker.getRecentTrueNegativeRate();
    }

    public long getLazyBloomFilterHitCount()
    {
        return bloomFilterTracker.getLazyBloomFilterHitCount();
    }

    public long getLoadedBloomFilterHitCount()
    {
        return bloomFilterTracker.getLoadedBloomFilterHitCount();
    }

    public long getPassThroughBloomFilterHitCount()
    {
        return bloomFilterTracker.getPassThroughBloomFilterHitCount();
    }

    public long getReadRequests()
    {
        return metric == null ? 0 : metric.readRequests.getCount();
    }

    public long getBytesInserted()
    {
        return metric == null ? 0 : metric.bytesInserted.getCount();
    }

    /** true if this CFS contains secondary index data */
    public boolean isIndex()
    {
        return metadata().isIndex();
    }

    /**
     * @return true if the table or one of its index tables has rows in a memtable, also in one that is being flushed
     */
    public boolean hasRowsToFlush()
    {
        for (ColumnFamilyStore cfs : concatWithIndexes())
        {
            View view = cfs.getTracker().getView();
            if (!view.getCurrentMemtable().isClean() || view.liveMemtables.size() > 1 || !view.flushingMemtables.isEmpty())
                return true;
        }
        return false;
    }

    public Iterable<ColumnFamilyStore> concatWithIndexes()
    {
        return concatWith(true, false);
    }

    public Iterable<ColumnFamilyStore> concatWith(boolean includeIndexes, boolean includeViews)
    {
        // we return the main CFS first, which we rely on for simplicity in switchMemtable(), for getting the
        // latest commit log segment position
        Set<ColumnFamilyStore> mainCFS = Collections.singleton(this);
        if (includeIndexes && includeViews)
            return Iterables.concat(mainCFS,
                                    indexManager.getAllIndexColumnFamilyStores(),
                                    viewManager.allViewsCfs());
        if (includeIndexes)
            return Iterables.concat(mainCFS, indexManager.getAllIndexColumnFamilyStores());
        if (includeViews)
            return Iterables.concat(mainCFS, viewManager.allViewsCfs());
        return mainCFS;
    }

    @Override
    public List<String> getBuiltIndexes()
    {
        return indexManager.getBuiltIndexNames();
    }

    @Override
    public int getUnleveledSSTables()
    {
        if (strategyContainer instanceof CompactionStrategyManager)
            return ((CompactionStrategyManager) strategyContainer).getUnleveledSSTables();
        else
            return 0;
    }

    @Override
    public int[] getSSTableCountPerLevel()
    {
        return strategyContainer.getSSTableCountPerLevel();
    }

    @Override
    public long[] getPerLevelSizeBytes()
    {
        return strategyContainer.getPerLevelSizeBytes();
    }

    @Override
    public double[] getPerLevelAvgTokenSpace()
    {
        return strategyContainer.getPerLevelAvgTokenSpace();
    }

    @Override
    public double[] getPerLevelMaxDensityThreshold()
    {
        return strategyContainer.getPerLevelMaxDensityThreshold();
    }

    @Override
    public double[] getPerLevelAvgSize()
    {
        return strategyContainer.getPerLevelAvgSize();
    }

    @Override
    public double[] getPerLevelAvgDensity()
    {
        return strategyContainer.getPerLevelAvgDensity();
    }

    @Override
    public double[] getPerLevelAvgDensityMaxDensityThresholdRatio()
    {
        return strategyContainer.getPerLevelAvgDensityMaxDensityThresholdRatio();
    }

    @Override
    public double[] getPerLevelMaxDensityMaxDensityThresholdRatio()
    {
        return strategyContainer.getPerLevelMaxDensityMaxDensityThresholdRatio();
    }

    @Override
    public boolean isLeveledCompaction()
    {
        return strategyContainer.isLeveledCompaction();
    }

    @Override
    public int[] getSSTableCountPerTWCSBucket()
    {
        return strategyContainer.getSSTableCountPerTWCSBucket();
    }

    @Override
    public int getLevelFanoutSize()
    {
        return strategyContainer.getLevelFanoutSize();
    }

    public static class ViewFragment
    {
        public final List<SSTableReader> sstables;
        public final Iterable<Memtable> memtables;

        public ViewFragment(List<SSTableReader> sstables, Iterable<Memtable> memtables)
        {
            this.sstables = sstables;
            this.memtables = memtables;
        }
    }

    public static class RefViewFragment extends ViewFragment implements AutoCloseable
    {
        public final Refs<SSTableReader> refs;

        public RefViewFragment(List<SSTableReader> sstables, Iterable<Memtable> memtables, Refs<SSTableReader> refs)
        {
            super(sstables, memtables);
            this.refs = refs;
        }

        public void release()
        {
            refs.release();
        }

        @Override
        public void close()
        {
            refs.release();
        }
    }

    public boolean isEmpty()
    {
        return data.getView().isEmpty();
    }

    public boolean isRowCacheEnabled()
    {

        boolean retval = metadata().params.caching.cacheRows() && CacheService.instance.rowCache.getCapacity() > 0;
        assert(!retval || !isIndex());
        return retval;
    }

    public boolean isCounterCacheEnabled()
    {
        return metadata().isCounter() && CacheService.instance.counterCache.getCapacity() > 0;
    }

    public boolean isKeyCacheEnabled()
    {
        return metadata().params.caching.cacheKeys() && CacheService.instance.keyCache.getCapacity() > 0;
    }

    public boolean isAutoSnapshotEnabled()
    {
        return metadata().params.allowAutoSnapshot && DatabaseDescriptor.isAutoSnapshot();
    }

    /**
     * The drop of this table takes a snapshot that doesn't expire, whatever the settings are
     */
    public void alwaysSnapshotOnDrop()
    {
        alwaysSnapshotOnDrop = true;
    }

    public boolean isTableIncrementalBackupsEnabled()
    {
        return DatabaseDescriptor.isIncrementalBackupsEnabled() && metadata().params.incrementalBackups;
    }

    /**
     * Discard all SSTables that were created before given timestamp.
     *
     * Caller should first ensure that comapctions have quiesced.
     *
     * @param truncatedAt The timestamp of the truncation
     *                    (all SSTables before that timestamp are going be marked as compacted)
     */
    public void discardSSTables(long truncatedAt)
    {
        assert data.getCompacting().isEmpty() : data.getCompacting();
        AdaptiveLogger log = truncateLogger();

        List<SSTableReader> truncatedSSTables = new ArrayList<>();
        int keptSSTables = 0;
        for (SSTableReader sstable : getSSTables(SSTableSet.LIVE))
        {
            if (!sstable.newSince(truncatedAt))
            {
                truncatedSSTables.add(sstable);
            }
            else
            {
                keptSSTables++;
                log.log("Truncation is keeping {} maxDataAge={} truncatedAt={}", sstable, sstable.maxDataAge, truncatedAt);
            }
        }

        if (!truncatedSSTables.isEmpty())
        {
            log.log("Truncation is dropping {} sstables and keeping {} due to sstable.maxDataAge > truncatedAt", truncatedSSTables.size(), keptSSTables);
            markObsolete(truncatedSSTables, OperationType.TRUNCATE_TABLE);
        }
    }

    /**
     * Discard sstables that matches given filter with provided operation type
     */
    public void discardSSTables(Iterable<SSTableReader> sstables, Predicate<SSTableReader> filter, OperationType operationType)
    {
        List<SSTableReader> discarded = new ArrayList<>();
        for (SSTableReader sstable : sstables)
        {
            if (filter.apply(sstable))
                discarded.add(sstable);
        }

        if (!discarded.isEmpty())
            markObsolete(discarded, operationType);
    }

    @Override
    public double getDroppableTombstoneRatio()
    {
        double allDroppable = 0;
        long allColumns = 0;
        int localTime = (int)(currentTimeMillis() / 1000);

        for (SSTableReader sstable : getSSTables(SSTableSet.LIVE))
        {
            allDroppable += sstable.getDroppableTombstonesBefore(localTime - metadata().params.gcGraceSeconds);
            allColumns += sstable.getEstimatedCellPerPartitionCount().mean() * sstable.getEstimatedCellPerPartitionCount().count();
        }
        return allColumns > 0 ? allDroppable / allColumns : 0;
    }

    public Set<String> getFilesOfCfs()
    {
        Set<String> files = new HashSet<>();

        for (ColumnFamilyStore cfs : concatWithIndexes())
        {
            for (SSTableReader sstable : cfs.getTracker().getView().liveSSTables())
            {
                for (Component component : sstable.components())
                    files.add(sstable.descriptor.fileFor(component).absolutePath());
            }
        }

        return files;
    }

    @Override
    public long trueSnapshotsSize()
    {
        return SnapshotManager.instance.getTrueSnapshotsSize(getKeyspaceName(), getTableName());
    }

    /**
     * Returns a ColumnFamilyStore by id if it exists, null otherwise
     * Differently from others, this method does not throw exception if the table does not exist.
     */
    public static ColumnFamilyStore getIfExists(TableId id)
    {
        TableMetadata metadata = Schema.instance.getTableMetadata(id);
        if (metadata == null)
            return null;

        return getIfExists(metadata);
    }

    /**
     * Returns a ColumnFamilyStore by metadata if it exists, null otherwise
     * Differently from others, this method does not throw exception if the table does not exist.
     */
    public static ColumnFamilyStore getIfExists(TableMetadata table)
    {
        return Keyspace.openAndGetStoreIfExists(table);
    }

    /**
     * Returns a ColumnFamilyStore by ksname and cfname if it exists, null otherwise
     * Differently from others, this method does not throw exception if the keyspace or table does not exist.
     */
    public static ColumnFamilyStore getIfExists(String ksName, String cfName)
    {
        if (ksName == null || cfName == null)
            return null;

        Keyspace keyspace = Keyspace.openIfExists(ksName);
        if (keyspace == null)
            return null;

        TableMetadata table = Schema.instance.getTableMetadata(ksName, cfName);
        if (table == null)
            return null;

        return keyspace.getColumnFamilyStore(table.id);
    }

    public static TableMetrics metricsFor(TableId tableId)
    {
        return Objects.requireNonNull(getIfExists(tableId)).metric;
    }

    @Nullable
    public static TableMetrics metricsForIfPresent(TableId tableId)
    {
        ColumnFamilyStore cfs = getIfExists(tableId);
        return cfs == null ? null : cfs.metric;
    }

    // Used by CNDB
    public long getMemtablesLiveSize()
    {
        long liveSize = 0L;
        for (Memtable memtable : data.getView().getAllMemtables())
            liveSize += memtable.getLiveDataSize();
        return liveSize;
    }

    @Override
    public List<File> getDirectoriesForFiles(Set<SSTableReader> sstables)
    {
        Directories.DataDirectory[] writeableLocations = directories.getWriteableLocations();
        if (writeableLocations.length == 1 || sstables.isEmpty())
        {
            List<File> ret = new ArrayList<>(writeableLocations.length);
            for (Directories.DataDirectory ddir : writeableLocations)
                ret.add(getDirectories().getLocationForDisk(ddir));
            return ret;
        }

        DecoratedKey first = null;
        DecoratedKey last = null;
        for (SSTableReader sstable : sstables)
        {
            if (first == null || first.compareTo(sstable.getFirst()) > 0)
                first = sstable.getFirst();
            if (last == null || last.compareTo(sstable.getLast()) < 0)
                last = sstable.getLast();
        }

        DiskBoundaries diskBoundaries = getDiskBoundaries();
        return diskBoundaries.getDisksInBounds(first, last).stream().map(directories::getLocationForDisk).collect(Collectors.toList());
    }

    @Override
    public DiskBoundaries getDiskBoundaries()
    {
        return diskBoundaryManager.getDiskBoundaries(this, metadata.get());
    }

    public DiskBoundaries getDiskBoundaries(TableMetadata initialMetadata)
    {
        return diskBoundaryManager.getDiskBoundaries(this, initialMetadata);
    }

    public void invalidateLocalRangesAndDiskBoundaries()
    {
        synchronized (this)
        {
            if (localRanges != null)
                localRanges.invalidate();
        }

        diskBoundaryManager.invalidate();

        switchMemtableOrNotify(FlushReason.OWNED_RANGES_CHANGE, metadata(), Memtable::localRangesUpdated);
    }

    @Override
    public void setNeverPurgeTombstones(boolean value)
    {
        if (neverPurgeTombstones != value)
            logger.info("Changing neverPurgeTombstones for {}.{} from {} to {}", getKeyspaceName(), getTableName(), neverPurgeTombstones, value);
        else
            logger.info("Not changing neverPurgeTombstones for {}.{}, it is {}", getKeyspaceName(), getTableName(), neverPurgeTombstones);

        neverPurgeTombstones = value;
    }

    @Override
    public boolean getNeverPurgeTombstones()
    {
        return neverPurgeTombstones;
    }

    void onTableDroppedPreCommitlogSegmentRecycling()
    {
        indexManager.markAllIndexesRemoved();
        if (logger.isTraceEnabled())
            logger.trace("CFS {} is being dropped: indexes removed", name);

        CompactionManager.instance.interruptCompactionForCFs(concatWithIndexes(), (sstable) -> true, true, TableOperation.StopTrigger.DROP_TABLE);
        if (logger.isTraceEnabled())
            logger.trace("CFS {} is being dropped: compactions stopped", name);

        try
        {
            data.notifyDropped(alwaysSnapshotOnDrop || isAutoSnapshotEnabled(), alwaysSnapshotOnDrop ? null : DatabaseDescriptor.getAutoSnapshotTtl());
        }
        catch (Throwable t)
        {
            // the drop is part of the cluster metadata, so this node has to apply it without the snapshot
            keepsDroppedSSTables = true;
            logger.error("Unable to take a snapshot of dropped table {}. Its data files stay in {}. Rows that weren't flushed can be " +
                         "missing from them. Restore the table from them, for example with nodetool import before you create its " +
                         "indexes, or delete them by hand. " +
                         "Move them away before you create a table with the same id, or with the same name if the directory has no id " +
                         "in its name, as this node loads them otherwise.",
                         getKeyspaceTableName(), directories.getCFDirectories(), t);
            // The disk failure policy can stop the native transport and gossip or exit. That waits until the drop is applied,
            // and doesn't block the thread that applies it.
            Stage.MISC.execute(() -> {
                ClusterMetadataService.instance().log().waitForHighestConsecutive();
                JVMStabilityInspector.inspectThrowable(t);
            });
        }
    }

    public boolean keepsDroppedSSTables()
    {
        return keepsDroppedSSTables;
    }

    void onTableDroppedPostCommitlogSegmentRecycling()
    {
        if (logger.isTraceEnabled())
            logger.trace("Dropping CFS {}: shutting down compaction strategy", name);
        strategyContainer.shutdown();

        // wait for any outstanding reads/writes that might affect the CFS
        if (logger.isTraceEnabled())
            logger.trace("Dropping CFS {}: waiting for read and write barriers", name);
        Keyspace.writeOrder.awaitNewBarrier();
        readOrdering.awaitNewBarrier();
    }

    /**
     * The thread pools used to flush memtables.
     *
     * <p>Each disk has its own set of thread pools to perform memtable flushes.</p>
     * <p>Based on the configuration. Local system keyspaces can have their own disk
     * to allow for special redundancy mechanism. If it is the case the executor services returned for
     * local system keyspaces will be different from the ones for the other keyspaces.</p>
     */
    private static final class PerDiskFlushExecutors
    {
        /**
         * The flush executors for non local system keyspaces.
         */
        private final ExecutorPlus[] nonLocalSystemflushExecutors;

        /**
         * The flush executors for the local system keyspaces.
         */
        private final ExecutorPlus[] localSystemDiskFlushExecutors;

        /**
         * {@code true} if local system keyspaces are stored in their own directory and use an extra flush executor,
         * {@code false} otherwise.
         */
        private final boolean useSpecificExecutorForSystemKeyspaces;

        public PerDiskFlushExecutors(int flushWriters,
                                     File[] locationsForNonSystemKeyspaces,
                                     boolean useSpecificLocationForSystemKeyspaces)
        {
            ExecutorPlus[] flushExecutors = createPerDiskFlushWriters(locationsForNonSystemKeyspaces.length, flushWriters);
            nonLocalSystemflushExecutors = flushExecutors;
            useSpecificExecutorForSystemKeyspaces = useSpecificLocationForSystemKeyspaces;
            localSystemDiskFlushExecutors = useSpecificLocationForSystemKeyspaces ? new ExecutorPlus[] {newThreadPool("LocalSystemKeyspacesDiskMemtableFlushWriter", flushWriters)}
                                                                                  : new ExecutorPlus[] {flushExecutors[0]};
        }

        private static ExecutorPlus[] createPerDiskFlushWriters(int numberOfExecutors, int flushWriters)
        {
            ExecutorPlus[] flushExecutors = new ExecutorPlus[numberOfExecutors];
            for (int i = 0; i < numberOfExecutors; i++)
            {
                flushExecutors[i] = newThreadPool("PerDiskMemtableFlushWriter_"+i, flushWriters);
            }
            return flushExecutors;
        }

        private static ExecutorPlus newThreadPool(String poolName, int size)
        {
            return executorFactory().withJmxInternal().pooled(poolName, size);
        }

        /**
         * Returns the flush executors for the specified keyspace.
         *
         * @param keyspaceName the keyspace name
         * @param tableName the table name
         * @return the flush executors that should be used for flushing the memtables of the specified keyspace.
         */
        public ExecutorPlus[] getExecutorsFor(String keyspaceName, String tableName)
        {
            return Directories.isStoredInLocalSystemKeyspacesDataLocation(keyspaceName, tableName) ? localSystemDiskFlushExecutors
                                                                                                   : nonLocalSystemflushExecutors;
        }

        /**
         * Appends all the {@code ExecutorService} used for flushes to the collection.
         *
         * @param collection the collection to append to.
         */
        public void appendAllExecutors(Collection<? super ExecutorService> collection)
        {
            Collections.addAll(collection, nonLocalSystemflushExecutors);
            if (useSpecificExecutorForSystemKeyspaces)
                Collections.addAll(collection, localSystemDiskFlushExecutors);
        }
    }

    /*
     * Check SSTables whether or not they are misplaced.
     * @return true if any of the SSTables is misplaced.
     *         If all SSTables are correctly placed or the partitioner does not support splitting, it returns false.
     */
    @Override
    public boolean hasMisplacedSSTables()
    {
        if (!getPartitioner().splitter().isPresent())
            return false;

        final DiskBoundaries diskBoundaries = getDiskBoundaries();
        for (SSTableReader sstable : getSSTables(SSTableSet.CANONICAL))
        {
            Directories.DataDirectory dataDirectory = getDirectories().getDataDirectoryForFile(sstable.descriptor);
            if (!diskBoundaries.isInCorrectLocation(sstable, dataDirectory))
                return true;
        }
        return false;
    }

    @Override
    public long getMaxSSTableSize()
    {
        return metric.maxSSTableSize.getValue();
    }

    @Override
    public long getMaxSSTableDuration()
    {
        return metric.maxSSTableDuration.getValue();
    }

    @Override
    public Map<String, Long> getTopSizePartitions()
    {
        if (topPartitions == null)
            return Collections.emptyMap();
        return topPartitions.getTopSizePartitionMap();
    }

    @Override
    public Long getTopSizePartitionsLastUpdate()
    {
        if (topPartitions == null)
            return null;
        return topPartitions.topSizes().lastUpdate;
    }

    @Override
    public Map<String, Long> getTopTombstonePartitions()
    {
        if (topPartitions == null)
            return Collections.emptyMap();
        return topPartitions.getTopTombstonePartitionMap();
    }

    @Override
    public Long getTopTombstonePartitionsLastUpdate()
    {
        if (topPartitions == null)
            return null;
        return topPartitions.topTombstones().lastUpdate;
    }

    @Override
    public OpOrder.Barrier newReadOrderingBarrier()
    {
        return readOrdering.newBarrier();
    }

    @Override
    public TableMetrics getMetrics()
    {
        return metric;
    }

    @Override
    public CompressionDictionaryManager compressionDictionaryManager()
    {
        return compressionDictionaryManager;
    }

    public TableId getTableId()
    {
        return metadata().id;
    }

    private static void verifyMetadata(SSTableReader sstable, long repairedAt, TimeUUID pendingRepair, boolean isTransient)
    {
        if (!Objects.equals(pendingRepair, sstable.getPendingRepair()))
            throw new IllegalStateException(String.format("Failed setting pending repair to %s on %s (pending repair is %s)", pendingRepair, sstable, sstable.getPendingRepair()));
        if (repairedAt != sstable.getRepairedAt())
            throw new IllegalStateException(String.format("Failed setting repairedAt to %d on %s (repairedAt is %d)", repairedAt, sstable, sstable.getRepairedAt()));
        if (isTransient != sstable.isTransient())
            throw new IllegalStateException(String.format("Failed setting isTransient to %b on %s (isTransient is %b)", isTransient, sstable, sstable.isTransient()));
    }

    @Override
    public TableSnapshot snapshotWithoutMemtable(String snapshotName)
    {
        return snapshotWithoutMemtable(snapshotName, Instant.ofEpochMilli(currentTimeMillis()));
    }

    @Override
    public TableSnapshot snapshotWithoutMemtable(String snapshotName, Instant creationTime)
    {
        // USER keeps the given name as is; system snapshot types add their own prefix to it
        SnapshotOptions options = new SnapshotOptions.Builder(snapshotName, SnapshotType.USER, sstable -> true, getKeyspaceTableName())
                                  .creationTime(creationTime)
                                  .skipFlush()
                                  .cfs(this)
                                  .build();
        return SnapshotManager.instance.takeSnapshot(options).get(0);
    }

    /**
     * This method is exposed for testing only
     * NotThreadSafe
     */
    @VisibleForTesting
    public int mutateRepaired(Collection<SSTableReader> sstables, long repairedAt, TimeUUID pendingRepair, boolean isTransient) throws IOException
    {
        Set<SSTableReader> changed = new HashSet<>();
        try
        {
            for (SSTableReader sstable: sstables)
            {
                sstable.mutateRepairedAndReload(repairedAt, pendingRepair, isTransient);
                verifyMetadata(sstable, repairedAt, pendingRepair, isTransient);
                changed.add(sstable);
            }
        }
        finally
        {
            // if there was an exception mutating repairedAt, we should still notify for the
            // sstables that we were able to modify successfully before releasing the lock
            getTracker().notifySSTableRepairedStatusChanged(changed);
        }
        return changed.size();
    }

    /**
     * Mutates sstable repairedAt times and notifies listeners of the change with the writeLock held. Prevents races
     * with other processes between when the metadata is changed and when sstables are moved between strategies.
     */
    public int mutateRepaired(@Nullable final ReentrantReadWriteLock.WriteLock writeLock,
                              Collection<SSTableReader> sstables,
                              long repairedAt,
                              TimeUUID pendingRepair,
                              boolean isTransient) throws IOException
    {
        if (writeLock == null)
            return mutateRepaired(sstables, repairedAt, pendingRepair, isTransient);

        writeLock.lock();
        try
        {
            return mutateRepaired(sstables, repairedAt, pendingRepair, isTransient);
        }
        finally
        {
            writeLock.unlock();
        }
    }

    @Override
    public int mutateRepairedWithLock(Collection<SSTableReader> sstables, long repairedAt, TimeUUID pendingRepair, boolean isTransient) throws IOException
    {
        return mutateRepaired(getCompactionStrategyContainer().getWriteLock(), sstables, repairedAt, pendingRepair, isTransient);
    }

    @Override
    public void repairSessionCompleted(TimeUUID sessionID)
    {
        getCompactionStrategyContainer().repairSessionCompleted(sessionID);
    }

    public boolean hasPendingRepairSSTables(TimeUUID sessionID)
    {
        return Iterables.any(data.getLiveSSTables(), pendingRepairPredicate(sessionID));
    }

    public Set<SSTableReader> getPendingRepairSSTables(TimeUUID sessionID)
    {
        return ImmutableSet.copyOf(Iterables.filter(data.getLiveSSTables(), pendingRepairPredicate(sessionID)));
    }

    public static Predicate<SSTableReader> pendingRepairPredicate(@Nonnull TimeUUID sessionID)
    {
        return sstable -> sstable.getPendingRepair() != null && sessionID.equals(sstable.getPendingRepair());
    }

    @Override
    public LifecycleTransaction tryModify(Iterable<? extends CompactionSSTable> ssTableReaders,
                                          OperationType operationType,
                                          TimeUUID id)
    {
        return data.tryModify(Iterables.transform(ssTableReaders, SSTableReader.class::cast), operationType, id);
    }

    @Override
    public CompactionRealm.OverlapTracker getOverlapTracker(Iterable<SSTableReader> sources)
    {
        return new OverlapTracker(sources);
    }

    class OverlapTracker implements CompactionRealm.OverlapTracker
    {
        final Iterable<SSTableReader> compacting;
        private Refs<SSTableReader> overlappingSSTables;
        private OverlapIterator<PartitionPosition, SSTableReader> overlapIterator;
        // the live sstables before the overlaps were collected
        private Set<SSTableReader> collectedLiveSSTables;
        // Those with the last key that were flushed or streamed since then. They are kept apart because the files of the
        // overlaps can be in use.
        private Refs<SSTableReader> newSSTables = Refs.tryRef(Collections.<SSTableReader>emptyList());

        OverlapTracker(Iterable<SSTableReader> compacting)
        {
            this.compacting = compacting;
            collectOverlaps();
        }

        @Override
        public Collection<? extends CompactionSSTable> overlaps()
        {
            return overlappingSSTables;
        }

        @Override
        public Collection<? extends CompactionSSTable> overlaps(DecoratedKey key)
        {
            collectNewSSTables(key);
            overlapIterator.update(key);
            return newSSTables.isEmpty() ? overlapIterator.overlaps()
                                         : Lists.newArrayList(Iterables.concat(overlapIterator.overlaps(), newSSTables));
        }

        private void collectNewSSTables(DecoratedKey key)
        {
            Refs<SSTableReader> refs;
            do
            {
                View view = data.getView();
                Iterable<SSTableReader> added = compacting == null || view.liveSSTables() == collectedLiveSSTables
                                                ? Collections.<SSTableReader>emptyList()
                                                : Iterables.filter(view.liveSSTablesInBounds(key, key),
                                                                   sstable -> !Iterables.contains(compacting, sstable) && overlappingSSTables.get(sstable) == null);
                refs = Refs.tryRef(added);
            }
            while (refs == null);

            newSSTables.release();
            newSSTables = refs;
        }

        @Override
        public <V> Iterable<V> openSelectedOverlappingSSTables(DecoratedKey key,
                                                               Predicate<CompactionSSTable> filter,
                                                               Function<SSTableReader, V> transformation)
        {
            overlapIterator.update(key);

            Iterable<SSTableReader> overlaps = overlapIterator.overlaps();
            Iterable<V> transformed = Iterables.transform(overlaps, sstable -> filter.apply(sstable)
                                                                               ? transformation.apply(sstable)
                                                                               : null);
            return Iterables.filter(transformed, Predicates.notNull());
        }

        @Override
        public void close()
        {
            overlapIterator = null;
            overlappingSSTables.release();
            newSSTables.release();
            newSSTables = Refs.tryRef(Collections.<SSTableReader>emptyList());
        }

        @Override
        public boolean maybeRefresh()
        {
            for (CompactionSSTable reader : overlappingSSTables)
            {
                if (reader.isMarkedCompacted())
                {
                    close();
                    collectOverlaps();
                    return true;
                }
            }
            return false;
        }

        public void refreshOverlaps()
        {
            if (this.overlappingSSTables != null)
                close();
            collectOverlaps();
        }
        
        private void collectOverlaps()
        {
            collectedLiveSSTables = data.getView().liveSSTables();
            if (compacting == null)
                overlappingSSTables = Refs.tryRef(Collections.<SSTableReader>emptyList());
            else
                overlappingSSTables = getAndReferenceOverlappingLiveSSTables(compacting);
            this.overlapIterator = new OverlapIterator<>(SSTableIntervalTree.buildIntervals(overlappingSSTables));

            if (logger.isTraceEnabled())
                logger.trace("Refreshed overlaps: {}", overlappingSSTables);
        }
    }
}
