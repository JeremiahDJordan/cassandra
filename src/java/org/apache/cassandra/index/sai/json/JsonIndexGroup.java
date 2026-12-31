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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import java.util.function.Supplier;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.LocalAwareExecutorPlus;
import org.apache.cassandra.concurrent.SharedExecutorPool;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.ILifecycleTransaction;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexBuildDecider;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.SecondaryIndexBuilder;
import org.apache.cassandra.index.SingletonIndexGroup;
import org.apache.cassandra.index.json.search.NamedPartitions;
import org.apache.cassandra.index.json.search.RefusedSearchException;
import org.apache.cassandra.index.json.search.SearchCounts;
import org.apache.cassandra.index.json.search.RowsNotComparedException;
import org.apache.cassandra.index.json.text.ChosenWords;
import org.apache.cassandra.index.json.text.CorruptTextException;
import org.apache.cassandra.index.json.text.PartialText;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.RepeatableWork;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextIndex;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextSegment;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.json.text.WordsAhead;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.index.sai.disk.json.SegmentFiles;
import org.apache.cassandra.index.sai.disk.json.SortedSearch;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.notifications.INotification;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.MemtableDiscardedNotification;
import org.apache.cassandra.notifications.SSTableAddFailedNotification;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.notifications.SSTableAddingNotification;
import org.apache.cassandra.notifications.SSTableListChangedNotification;
import org.apache.cassandra.notifications.TruncationNotification;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NonThrowingCloseable;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.concurrent.Refs;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static com.google.common.util.concurrent.Uninterruptibles.tryLockUninterruptibly;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * What a {@link JsonIndex} has of its table: a segment for each sstable, and the documents of each memtable.
 */
final class JsonIndexGroup extends SingletonIndexGroup implements INotificationConsumer, SSTableIndexComponentsState.ComponentsOwner
{
    private static final Logger logger = LoggerFactory.getLogger(JsonIndexGroup.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    final ColumnFamilyStore cfs;
    final JsonIndex index;
    private final String name;
    private final JsonComponents components;

    private static final int MAX_SLEEP_FOR_COMPARISON_MILLIS = 20;
    private static final long MAX_WAIT_FOR_COMPARISON_NANOS = TimeUnit.SECONDS.toNanos(1);
    /** Otherwise lists are only made for a kind that has none, so they miss each later sstable. */
    @VisibleForTesting
    static volatile boolean areListsKeptUp = true;
    private static final int STEPS_BETWEEN_CHECKS_OF_COMPACTIONS = 1 << 20;
    /** Searches don't wait for these, so they don't take the threads of the comparisons. */
    private static final LocalAwareExecutorPlus lister = SharedExecutorPool.SHARED.newExecutor(1, "internal", "JsonIndexLists");
    /** Nor do they wait for these. The lists of another table can take long. */
    @VisibleForTesting
    static final LocalAwareExecutorPlus memtableComparer = SharedExecutorPool.SHARED.newExecutor(Math.max(1, FBUtilities.getAvailableProcessors() / 8), "internal", "JsonIndexMemtables");
    private static final long MAX_NANOS_FOR_LISTS = TimeUnit.SECONDS.toNanos(1);
    private static final long MAX_NANOS_FOR_LISTS_OF_COMPACTION = TimeUnit.SECONDS.toNanos(10);
    private static final long NANOS_BETWEEN_FAILED_COMPARISONS = TimeUnit.SECONDS.toNanos(10);

    /** Whether the segments are compared in the background, or will be. */
    private final AtomicBoolean isComparing = new AtomicBoolean();
    /** For one thread at a time, as the others would do the same. */
    private final ReentrantLock comparing = new ReentrantLock();
    /** Since when searches wait for the comparison in the background, {@code null} if none does. */
    @Nullable
    private volatile Long comparedSince;
    /** Whether there can be segments that the comparison that is going on doesn't know. */
    private volatile boolean isComparisonWanted;
    /** When the last comparison failed, {@code null} if it didn't. */
    @Nullable
    private volatile Long comparisonFailedAt;
    /** The number of the last mark in {@link DeadRows}. */
    private final AtomicLong clock = new AtomicLong();
    final ComparedRows.Comparisons comparisons;
    private final Map<Memtable, MemtableDocuments> memtables = new ConcurrentHashMap<>();
    /** Its monitor also guards the rows that are marked as replaced, by sstables and memtables. */
    final SSTableSegments segments;
    final PartsWithoutPlace.Cache withoutPlace = new PartsWithoutPlace.Cache();
    /** Held while the lists are changed. */
    private final ReentrantLock listing = new ReentrantLock();
    /** The sstables whose segments are built in the background, or will be. */
    private final Set<Descriptor> builtInBackground = ConcurrentHashMap.newKeySet();
    /** Whether the documents that were in a memtable before the index have left it. */
    private volatile boolean hasFlushed;
    /** Whether the rows that some search needs are looked for in the background. */
    private final AtomicBoolean isFindingRows = new AtomicBoolean();
    private final InBackground lists = new InBackground(lister, this::findSkippedPartsNow, "make the lists for its sorts");
    private final InBackground comparisonOfMemtables = new InBackground(memtableComparer, this::compareMemtablesNow, "compare the rows of its memtables");
    /** The running flushes and compactions with the number of their writers. Guarded by itself. */
    private final Map<LifecycleNewTracker, RunningOperation> operations = new IdentityHashMap<>();
    @Nullable
    private volatile JsonIndexMetrics metrics;
    @Nullable
    @VisibleForTesting
    volatile JsonQueryMetrics queryMetrics;

    private static final class RunningOperation
    {
        private final OperationSegments segments;
        private int writers;

        private RunningOperation(OperationSegments segments)
        {
            this.segments = segments;
        }
    }

    JsonIndexGroup(ColumnFamilyStore cfs, JsonIndex index)
    {
        super(index);
        this.cfs = cfs;
        this.index = index;
        this.comparisons = new ComparedRows.Comparisons(index.versionRule());
        this.name = index.getIndexMetadata().name;
        this.components = new JsonComponents(index, cfs.getKeyspaceName(), cfs.metadata().comparator);
        this.segments = new SSTableSegments(cfs, index, components, this::buildInBackground, this::forgetSegment);
    }

    @Override
    public void addIndex(Index added)
    {
        super.addIndex(added);
        cfs.getTracker().subscribe(this);
        if (CassandraRelevantProperties.SAI_INDEX_METRICS_ENABLED.getBoolean())
            metrics = new JsonIndexMetrics(this);
        queryMetrics = new JsonQueryMetrics(cfs.getKeyspaceName(), cfs.name, name);
    }

    @Override
    public void invalidate()
    {
        close();
    }

    @Override
    public void unload()
    {
        close();
    }

    void close()
    {
        cfs.getTracker().unsubscribe(this);
        if (metrics != null)
            metrics.release();
        if (queryMetrics != null)
            queryMetrics.release();
        segments.close();
        synchronized (segments)
        {
            for (MemtableDocuments documents : memtables.values())
                documents.discard();
            memtables.clear();
        }
    }

    void onCount(boolean fromLists)
    {
        JsonQueryMetrics current = queryMetrics;
        if (current != null)
            (fromLists ? current.countedFromLists : current.countedByReading).inc();
    }

    /** The rows are read instead, which is a search of its own. */
    void onCountGivenUp(long steps)
    {
        JsonQueryMetrics current = queryMetrics;
        if (current != null)
            current.searchSteps.update(steps);
    }

    void onSearchEnd(SearchCounts search)
    {
        JsonQueryMetrics current = queryMetrics;
        if (current != null)
            current.record(search);
    }

    long memtableBytesOnHeap()
    {
        long bytes = 0;
        for (MemtableDocuments documents : memtables.values())
            bytes += documents.bytesOnHeap();
        return bytes;
    }

    long memtableBytesOffHeap()
    {
        long bytes = 0;
        for (MemtableDocuments documents : memtables.values())
            bytes += documents.bytesOffHeap();
        return bytes;
    }

    // Writes

    /**
     * The documents of the update are prepared here, as the memtable has no lock yet. The deletion of a row can come with other columns than that of the documents, for which
     * the index would need no indexer.
     */
    @Override
    @Nullable
    public Index.Indexer indexerFor(Predicate<Index> indexSelector,
                                    PartitionUpdate update,
                                    long nowInSec,
                                    WriteContext context,
                                    IndexTransaction.Type transactionType,
                                    Memtable memtable)
    {
        if (transactionType != IndexTransaction.Type.UPDATE || memtable == null || !indexSelector.test(index))
            return null;
        RegularAndStaticColumns columns = update.columns();
        boolean hasDocument = index.documents().isIn(columns);
        if (!hasDocument && !columns.isEmpty())
        {
            if (!hasDeletion(update))
                return null;
            columns = RegularAndStaticColumns.NONE;
        }
        return index.indexerFor(update.partitionKey(), columns, hasDocument ? index.prepare(update, memtable) : null, context, transactionType, memtable);
    }

    private static boolean hasDeletion(PartitionUpdate update)
    {
        if (!update.deletionInfo().isLive())
            return true;
        // without clustering columns that is all, as a row is deleted with its partition
        if (update.metadata().comparator.size() == 0)
            return false;
        for (Row row : update.rows())
        {
            if (!row.deletion().isLive())
                return true;
        }
        return false;
    }

    @Override
    public boolean handles(IndexTransaction.Type type)
    {
        return type == IndexTransaction.Type.UPDATE;
    }

    @Nullable
    MemtableDocuments existingDocuments(Memtable memtable)
    {
        return memtables.get(memtable);
    }

    boolean areMerged()
    {
        return index.documents().areMerged();
    }

    MemtableDocuments documents(Memtable memtable)
    {
        MemtableDocuments documents = memtables.get(memtable);
        return documents != null ? documents : memtables.computeIfAbsent(memtable, m -> new MemtableDocuments(cfs, clock, index.patternPaths(), index.textPaths(), hasFlushed, areMerged()));
    }

    // Flushes and compactions

    @Override
    public Set<Component> componentsForNewSSTable()
    {
        return components.namesForNewSSTable();
    }

    @Override
    public Set<Component> activeComponents(SSTableReader sstable)
    {
        IndexComponents.ForRead build = segments.build(sstable);
        return build == null ? Collections.emptySet() : build.allAsCustomComponents();
    }

    @Override
    public SSTableIndexComponentsState addTo(SSTableIndexComponentsState state, SSTableReader sstable)
    {
        IndexComponents.ForRead build = segments.build(sstable);
        return build == null ? state : state.unbuild().addPerIndex(name, build.buildId(), build.liveSizeOnDiskInBytes() >> 20).build();
    }

    @Override
    public void onComponentsChanged(Collection<SSTableReader> sstables)
    {
        for (SSTableReader sstable : sstables)
            segments.changeOver(sstable);
        if (areMerged())
            compareInBackground();
    }

    @Override
    public SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker, TableMetadata table, long keyCount)
    {
        return writer(descriptor, components.files(components.ofNewSSTable(descriptor)), tracker, steps -> {});
    }

    /**
     * Starts to write another segment of an sstable that exists.
     *
     * @param stop called while words are merged, to end the build
     */
    SSTableSegmentWriter writer(SSTableReader sstable, SearchLimit stop)
    {
        return writer(sstable.descriptor, components.files(components.next(sstable)), null, stop);
    }

    private SSTableSegmentWriter writer(Descriptor descriptor, SegmentFiles files, @Nullable LifecycleNewTracker tracker, SearchLimit stop)
    {
        OperationSegments operation = start(tracker, stop);
        try
        {
            return new SSTableSegmentWriter(descriptor, index.documents(), cfs.metadata().comparator, files, operation, tracker == null, writer -> end(tracker, operation), () -> segments.discardPrepared(descriptor),
                                            () -> segments.refuse(descriptor));
        }
        catch (IOException e)
        {
            end(tracker, operation);
            throw new FSWriteError(e, descriptor.baseFile());
        }
        catch (Throwable t)
        {
            end(tracker, operation);
            throw t;
        }
    }

    private OperationSegments start(@Nullable LifecycleNewTracker tracker, SearchLimit stop)
    {
        // other trackers can be shared by operations that have nothing to do with each other
        if (!(tracker instanceof ILifecycleTransaction))
            return new OperationSegments(Collections.emptyList(), null, index.compression(false), stop, descriptor -> {});

        synchronized (operations)
        {
            RunningOperation operation = operations.get(tracker);
            if (operation == null)
            {
                operation = new RunningOperation(operation((ILifecycleTransaction) tracker));
                operations.put(tracker, operation);
            }
            operation.writers++;
            return operation.segments;
        }
    }

    private OperationSegments operation(ILifecycleTransaction transaction)
    {
        for (Map.Entry<Memtable, MemtableDocuments> memtable : memtables.entrySet())
        {
            if (transaction.equals(memtable.getKey().getFlushTransaction()))
            {
                // for all sstables of the flush
                AtomicLong nanosLeft = new AtomicLong(MAX_NANOS_FOR_LISTS);
                return new OperationSegments(List.of(memtable.getValue().shards), memtable.getValue(), index.compression(true), steps -> {}, writer -> {
                    segments.prepare(writer, Collections.emptySet());
                    listSkippedParts(writer.descriptor(), Collections.emptySet(), List.of(memtable.getValue().shards), nanosLeft);
                });
            }
        }

        List<SegmentSource> sources = new ArrayList<>();
        Set<Descriptor> originals = new HashSet<>();
        Set<SSTableReader> inTable = transaction.originals().isEmpty() ? Collections.emptySet() : segments.sstables();
        // otherwise nobody would tell what becomes of the results
        boolean isForTable = true;
        for (SSTableReader sstable : transaction.originals())
        {
            originals.add(sstable.descriptor);
            boolean isLocal = inTable.contains(sstable);
            isForTable &= isLocal;
            // the documents of the others are parsed
            SSTableSegment segment = segments.openForCompaction(sstable, isLocal);
            if (segment == null)
                continue;
            try
            {
                sources.add(segment.source());
            }
            catch (IOException | RuntimeException | FSError e)
            {
                logger.error("The JSON segment of {} can't be read, its documents are parsed", sstable, e);
            }
            finally
            {
                segment.release();
            }
        }
        return new OperationSegments(sources, null, index.compression(false), steps -> {}, isForTable ? writer -> {
            segments.prepare(writer, originals);
            // others are streamed and may not get into the table
            if (!originals.isEmpty() && !keepsRows(transaction.opType()))
                withoutPlace.clear();
            else if (!originals.isEmpty())
                listSkippedParts(writer.descriptor(), originals, Collections.emptyList(), new AtomicLong(MAX_NANOS_FOR_LISTS_OF_COMPACTION));
        } : writer -> {});
    }

    private void end(@Nullable LifecycleNewTracker tracker, OperationSegments segments)
    {
        synchronized (operations)
        {
            RunningOperation operation = operations.get(tracker);
            if (operation == null || operation.segments != segments || --operation.writers > 0)
                return;
            operations.remove(tracker);
        }
        segments.close();
    }

    // Segments of sstables

    /**
     * @return whether this node builds a segment that is missing or damaged, whenever somebody meets it, or leaves that to others
     */
    static boolean buildsMissingSegments()
    {
        return !IndexBuildDecider.instance.onInitialBuild().skipped();
    }

    /**
     * What a flush or a compaction writes has its segment already, so nothing is built by default. One that is missing is built all the same.
     */
    private static boolean buildsMissingSegments(IndexBuildDecider.Decision decision, OperationType type)
    {
        boolean isReload = type == OperationType.REMOTE_RELOAD || type == OperationType.REMOTE_RELOAD_FOR_REPAIR;
        return !decision.skipped() || !isReload && buildsMissingSegments();
    }

    /**
     * Where others build the segments of sstables, as {@link IndexBuildDecider} says, only those that are there are opened.
     */
    void buildInitially()
    {
        if (!buildsMissingSegments())
        {
            flushDocumentsBeforeIndex();
            hasFlushed = true;
            openAllIfPossible(segments.sstables());
            return;
        }

        StorageAttachedIndex.stopCompactionsAndFlush(cfs);
        hasFlushed = true;

        List<SSTableReader> missing = openForFirstBuild();
        for (int builds = 0; !missing.isEmpty(); builds++)
        {
            if (builds > StorageAttachedIndex.MAX_BUILDS_OF_MISSED_SSTABLES)
                throw new IllegalStateException("SSTables are still without a segment of the JSON index " + name + " after its first build: " + missing);
            build(missing);
            missing = openForFirstBuild();
            if (missing.isEmpty())
                return;
            // an operation that was stopped gives its sstables back as other readers, and a truncate can be about to remove them
            do
            {
                sleepUninterruptibly(1, TimeUnit.SECONDS);
            } while (cfs.isRunningWithCompactionsDisabled() && !segments.isClosed());
            missing = openForFirstBuild();
        }
    }

    /**
     * Opens the segments of all sstables while the table is opened, and makes the index queryable if none is missing.
     *
     * @return whether there is nothing left to do for a first build
     */
    boolean openAtStart()
    {
        if (!buildsMissingSegments() || !StorageAttachedIndex.isCompleteAtStart(cfs, this::openAll) || areMerged() && !areCompared())
            return false;
        hasFlushed = true;
        cfs.indexManager.makeIndexQueryable(index, Index.Status.BUILD_SUCCEEDED);
        return true;
    }

    /**
     * @return whether every sstable of the table has an open segment
     */
    private boolean openAll()
    {
        Set<SSTableReader> sstables = segments.sstables();
        if (!openAllIfPossible(sstables).isEmpty())
            return false;
        for (SSTableReader sstable : sstables)
        {
            // the storage can have failed for it
            if (segments.needsSegment(sstable) && !segments.has(sstable.descriptor))
                return false;
        }
        return true;
    }

    /**
     * @return whether the lists of the rows that the segments share are loaded and complete
     */
    private boolean areCompared()
    {
        SSTableSegments.Snapshot snapshot = segments.takeSnapshot();
        try
        {
            return segments.sharedRows.areCompared(segments.needed(snapshot.all()));
        }
        finally
        {
            snapshot.release();
        }
    }

    /**
     * @return whether that is known without the saved lists, which only a comparison loads. Before all segments are open it would leave out those of the others
     */
    private boolean isNothingToCompare()
    {
        SSTableSegments.Snapshot snapshot = segments.takeSnapshot();
        try
        {
            return segments.sharedRows.isNothingMissing(segments.toCompare(snapshot.all(), false));
        }
        finally
        {
            snapshot.release();
        }
    }

    /**
     * @return the sstables that have no segment, after all of those that are just being added
     */
    private List<SSTableReader> openForFirstBuild()
    {
        return openAllIfPossible(cfs.indexManager.selectSSTablesForInitialBuild(segments::sstables));
    }

    /**
     * A build can have failed on an sstable that the truncate has removed. One that is running makes the index queryable at its end.
     */
    void onTruncate()
    {
        if (segments.isClosed() || !hasFlushed || cfs.indexManager.isIndexQueryable(index) || cfs.indexManager.isIndexBuilding(name))
            return;
        if (cfs.indexManager.selectSSTablesForInitialBuild(this::openAll) && IndexBuildDecider.instance.isIndexQueryableAfterInitialBuild(cfs))
            cfs.indexManager.makeIndexQueryable(index, Index.Status.BUILD_SUCCEEDED);
    }

    /**
     * The memtable can have documents from before the index, which no search would find in it.
     */
    private void flushDocumentsBeforeIndex()
    {
        if (!cfs.getTracker().getView().liveMemtables.isEmpty())
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.INDEX_BUILD_STARTED);
    }

    private void build(List<SSTableReader> sstables)
    {
        if (sstables.isEmpty())
            return;
        List<Future<?>> builds = new ArrayList<>();
        List<SecondaryIndexBuilder> builders = builders(sstables, false, true);
        for (SecondaryIndexBuilder builder : builders)
            builds.add(CompactionManager.instance.submitIndexBuild(builder));
        logger.info("Building the JSON index {} for {} sstables", name, sstables.size());
        FBUtilities.waitOnFutures(builds);
        for (SecondaryIndexBuilder builder : builders)
            FBUtilities.waitOnFuture(((JsonIndexBuilder) builder).published());
    }

    /**
     * @param isFullRebuild whether to build complete segments too
     */
    JsonIndexBuilder builder(Collection<SSTableReader> sstables, boolean isFullRebuild)
    {
        return new JsonIndexBuilder(cfs, this, segments, sstables, isFullRebuild, false, () -> countBuilds(sstables));
    }

    /**
     * @return at most one for each compactor, for about the same amount of data if no sstable has more
     */
    List<SecondaryIndexBuilder> builders(Collection<SSTableReader> sstables, boolean isFullRebuild, boolean isFirstBuild)
    {
        List<SSTableReader> all = new ArrayList<>(sstables);
        AtomicBoolean counted = new AtomicBoolean();
        Runnable countOnce = () -> {
            synchronized (counted)
            {
                if (!counted.get())
                {
                    countBuilds(all);
                    counted.set(true);
                }
            }
        };
        List<SecondaryIndexBuilder> builders = new ArrayList<>();
        for (List<SSTableReader> part : StorageAttachedIndex.groupBySize(all, DatabaseDescriptor.getConcurrentCompactors()))
            builders.add(new JsonIndexBuilder(cfs, this, segments, part, isFullRebuild, isFirstBuild, countOnce));
        return builders;
    }

    private void countBuilds(Collection<SSTableReader> sstables)
    {
        try
        {
            components.countBuilds(sstables, false);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public boolean validateSSTableAttachedIndexes(Collection<SSTableReader> sstables, boolean throwOnIncomplete, boolean validateChecksum)
    {
        boolean isComplete = true;
        for (SSTableReader sstable : sstables)
        {
            // the writer of an sstable that is opened early makes its segment
            if (sstable.openReason == SSTableReader.OpenReason.EARLY || segments.isUsable(sstable, validateChecksum))
                continue;
            if (throwOnIncomplete)
                throw new IllegalStateException("The JSON index " + name + " is not complete for " + sstable.descriptor);
            // the others can be damaged too
            isComplete = false;
        }
        return isComplete;
    }

    @Override
    public void checkCompleteForImport(Descriptor descriptor, boolean validateChecksum)
    {
        if (!segments.canImport(descriptor, validateChecksum))
            throw new IllegalStateException("Missing JSON index to import for index " + name + " on " + cfs.metadata() + ", SSTable " + descriptor);
    }

    @Override
    public void buildMissingSSTableAttachedIndexes(Collection<SSTableReader> sstables)
    {
        builder(sstables, false).build();
    }

    void compareInBackground(SSTableSegment segment, SSTableSegment other, SSTableSegment.Pair pair)
    {
        submitBackground(new BackgroundIndexBuilder(
            cfs.metadata(),
            pair.cost(),
            "Can't compare the JSON segment of " + segment.descriptor + " with that of " + other.descriptor,
            progress -> {
                // not while this waits for a thread, as the files are kept as long as the segments are open
                if (!segment.tryReference())
                    return;
                try
                {
                    if (!other.tryReference())
                        return;
                    try
                    {
                        checkIsNeeded(segment, other);
                        segment.compareWith(other, pair, () -> {
                            checkIsNeeded(segment, other);
                            progress.accept(SSTableSegment.ROWS_BETWEEN_CHECKS);
                        });
                    }
                    finally
                    {
                        other.release();
                    }
                }
                finally
                {
                    segment.release();
                }
            },
            pair::endComparison));
    }

    /**
     * Ends the comparison of a segment that has left the table meanwhile, as its files are kept until then.
     */
    private void checkIsNeeded(SSTableSegment segment, SSTableSegment other)
    {
        if (segment.isRemoved || other.isRemoved || segments.isClosed())
            throw new AbortedOperationException();
    }

    /**
     * Does nothing while it is done for another search, as a later one asks again.
     *
     * @param searched the segments of the search, which has them open
     */
    void findInBackground(List<JsonIndexView.Segment> searched, List<SortedSearch.UnknownRows> unknown)
    {
        if (!isFindingRows.compareAndSet(false, true))
            return;
        long totalRows = 0;
        // the search can change its list before this begins
        List<SSTableSegment> ofRows = new ArrayList<>(unknown.size());
        for (SortedSearch.UnknownRows rows : unknown)
        {
            totalRows += rows.rowsOfValue;
            ofRows.add(searched.get(rows.input).segment);
        }
        submitBackground(new BackgroundIndexBuilder(
            cfs.metadata(),
            totalRows,
            "Can't read the JSON segments of " + cfs.metadata(),
            progress -> {
                for (int i = 0; i < ofRows.size(); i++)
                {
                    SortedSearch.UnknownRows ofSegment = unknown.get(i);
                    progress.accept(0);
                    SSTableSegment segment = ofRows.get(i);
                    // it can be gone since the search
                    if (!segment.tryReference())
                        continue;
                    try
                    {
                        ofSegment.find();
                    }
                    finally
                    {
                        segment.release();
                    }
                    progress.accept(ofSegment.rowsOfValue);
                }
            },
            () -> isFindingRows.set(false)));
    }

    /**
     * Not on the threads for index builds, which can take hours, while searches need the result.
     */
    private static void submitBackground(BackgroundIndexBuilder builder)
    {
        try
        {
            SharedRows.comparer.execute(() -> {
                try (NonThrowingCloseable ignored = CompactionManager.instance.active.onOperationStart(builder))
                {
                    builder.build();
                }
            });
        }
        catch (Throwable t)
        {
            builder.onNotExecuted();
            throw t;
        }
    }

    /**
     * @return whether the sstable is being compacted, so that the result can be in the table already
     */
    boolean isCompacted(Descriptor descriptor)
    {
        for (SSTableReader sstable : cfs.getTracker().getCompacting())
        {
            if (sstable.descriptor.equals(descriptor))
                return true;
        }
        return false;
    }

    @Override
    public void handleNotification(INotification notification, Object sender)
    {
        if (notification instanceof SSTableAddingNotification)
        {
            if (areMerged())
                segments.prepareAdded(((SSTableAddingNotification) notification).adding);
        }
        else if (notification instanceof SSTableAddFailedNotification)
        {
            for (SSTableReader sstable : ((SSTableAddFailedNotification) notification).notAdded)
                segments.discardPrepared(sstable.descriptor);
        }
        else if (notification instanceof SSTableAddedNotification)
        {
            SSTableAddedNotification addition = (SSTableAddedNotification) notification;
            openAll(addition.added, buildsMissingSegments(IndexBuildDecider.instance.onSSTableAdded(addition), addition.operationType));
        }
        else if (notification instanceof SSTableListChangedNotification)
        {
            SSTableListChangedNotification change = (SSTableListChangedNotification) notification;
            Set<Descriptor> removed = new HashSet<>();
            for (SSTableReader sstable : change.removed)
                removed.add(sstable.descriptor);
            // a reader can take the place of another one of the same sstable
            for (SSTableReader sstable : change.added)
                removed.remove(sstable.descriptor);
            if (!removed.isEmpty())
            {
                if (keepsRows(change.operationType))
                    dropSkippedParts(removed);
                else
                    withoutPlace.clear();
            }
            segments.remove(removed);
            // nothing marks rows by them any more
            for (MemtableDocuments documents : memtables.values())
            {
                for (Descriptor descriptor : removed)
                    documents.forget(descriptor);
            }
            openAll(change.added, buildsMissingSegments(IndexBuildDecider.instance.onSSTableListChanged(change), change.operationType));
        }
        else if (notification instanceof TruncationNotification)
        {
            // values that only a memtable had are gone without a change of the sstables
            withoutPlace.clear();
        }
        else if (notification instanceof MemtableDiscardedNotification)
        {
            discard(((MemtableDiscardedNotification) notification).memtable);
        }
    }

    /**
     * @return whether the new sstables of the operation have all values of the rows of the old ones that weren't deleted
     */
    private static boolean keepsRows(OperationType type)
    {
        switch (type)
        {
            case COMPACTION:
            case MAJOR_COMPACTION:
            case TOMBSTONE_COMPACTION:
            case ANTICOMPACTION:
            case GARBAGE_COLLECT:
            case UPGRADE_SSTABLES:
            case RELOCATE:
                return true;
            default:
                return false;
        }
    }

    private void forgetSegment(Descriptor descriptor)
    {
        for (MemtableDocuments documents : memtables.values())
            documents.forget(descriptor);
    }

    private void discard(Memtable memtable)
    {
        synchronized (segments)
        {
            MemtableDocuments discarded = memtables.remove(memtable);
            if (discarded != null)
                discarded.discard();
            segments.forget(memtable);
            for (MemtableDocuments documents : memtables.values())
            {
                documents.forget(memtable);
                if (discarded != null)
                {
                    for (MemtableDocuments.Shard shard : discarded.shards)
                        documents.forget(shard);
                }
            }
        }
    }

    /**
     * Remembers that the document of a row was replaced by a write to a memtable, or by what an sstable has.
     *
     * @param marks by memtables and sstables
     */
    <T> void mark(Map<T, DeadRows> marks, T newer, int row)
    {
        synchronized (segments)
        {
            // nothing would remove it later
            if (memtables.containsKey(newer) || segments.has(newer))
                marks.computeIfAbsent(newer, n -> new DeadRows(clock)).mark(row);
        }
    }

    private void openAll(Iterable<SSTableReader> sstables, boolean buildsMissing)
    {
        List<SSTableReader> toOpen = new ArrayList<>();
        for (SSTableReader sstable : sstables)
        {
            if (sstable.openReason == SSTableReader.OpenReason.EARLY)
                continue;
            // a new reader of an sstable can come with another build
            segments.changeOver(sstable);
            toOpen.add(sstable);
        }
        for (SSTableReader sstable : openAllIfPossible(toOpen))
        {
            if (buildsMissing)
                buildInBackground(sstable);
        }
    }

    /**
     * Until this is done, queries that need the segment fail on this node. If the build is stopped, the next one of them starts another.
     */
    private void buildInBackground(SSTableReader sstable)
    {
        if (segments.isRefused(sstable) || !builtInBackground.add(sstable.descriptor))
            return;
        logger.info("Building the segment of {} for the JSON index {}, see nodetool compactionstats", sstable.descriptor, name);
        CompactionManager.instance.submitIndexBuild(new JsonIndexBuilder(cfs, this, segments, Collections.singleton(sstable), false, false, () -> countBuilds(Collections.singleton(sstable)))
        {
            @Override
            public void build()
            {
                try
                {
                    super.build();
                }
                finally
                {
                    published().addListener(this::onNotExecuted);
                }
            }

            @Override
            public void onNotExecuted()
            {
                builtInBackground.remove(sstable.descriptor);
                segments.onBuildEnded(sstable);
            }
        });
    }

    boolean isBuildingInBackground()
    {
        return !builtInBackground.isEmpty();
    }

    // Queries

    @Override
    @Nullable
    public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
    {
        return index.queryPlanFor(rowFilter);
    }

    JsonIndexView view(AbstractBounds<PartitionPosition> range)
    {
        return view(Collections.singletonList(range));
    }

    JsonIndexView view(List<AbstractBounds<PartitionPosition>> ranges)
    {
        return view(ranges, true, steps -> {});
    }

    /**
     * Takes a view of all documents that the index has in the ranges. Those of a write that was acknowledged are in it.
     *
     * @param readsValues whether the index is asked for more than words
     */
    JsonIndexView view(List<AbstractBounds<PartitionPosition>> ranges, boolean readsValues, SearchLimit work)
    {
        return view(ranges, sstable -> true, readsValues ? JsonIndexView.Mode.VALUES : JsonIndexView.Mode.NO_PREFETCH, work, Prefetches::new);
    }

    /**
     * @param isInRanges whether an sstable that has tokens of the ranges is wanted
     * @param newPrefetches for the reads of the search, called at most once for each attempt to take a view
     */
    JsonIndexView view(List<AbstractBounds<PartitionPosition>> ranges, Predicate<SSTableReader> isInRanges, SearchLimit work, Supplier<Prefetches> newPrefetches)
    {
        return view(ranges, isInRanges, JsonIndexView.Mode.VALUES, work, newPrefetches);
    }

    /**
     * @param replicated {@code null} for all
     * @return whether an sstable can have rows of the ranges, by its first and last token
     */
    static Predicate<SSTableReader> isIn(@Nullable ReplicatedRanges replicated)
    {
        return sstable -> replicated == null || replicated.intersects(sstable.getFirst().getToken(), sstable.getLast().getToken());
    }

    /**
     * At a switch a write can still reach the old memtable. Wait for its write barrier before
     * treating that memtable as immutable, then take a view including those last writes.
     */
    @Nullable
    JsonIndexView viewForComparison(List<AbstractBounds<PartitionPosition>> ranges, boolean readsValues, SearchLimit work)
    {
        return viewForComparison(ranges, readsValues, work, DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.NANOSECONDS) / 20);
    }

    /** Return null if the caller would rather read than wait longer for the write barrier. */
    @Nullable
    JsonIndexView viewForComparison(List<AbstractBounds<PartitionPosition>> ranges, boolean readsValues, SearchLimit work, long waitNanos)
    {
        long start = nanoTime();
        while (true)
        {
            if (cfs.getTracker().getView().liveMemtables.size() <= 1)
            {
                JsonIndexView view = view(ranges, readsValues, work);
                if (view.canCompareMemtables())
                    return view;
                view.close();
            }
            work.spend(0);
            if (nanoTime() - start >= waitNanos)
                return null;
            sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
        }
    }

    private JsonIndexView view(List<AbstractBounds<PartitionPosition>> ranges, Predicate<SSTableReader> isInRanges, JsonIndexView.Mode mode, SearchLimit work, Supplier<Prefetches> newPrefetches)
    {
        long start = nanoTime();
        int waits = 0;
        Set<Descriptor> gone = new HashSet<>();
        while (true)
        {
            // before the view, which then has what was written after the deletions
            Map<Memtable, Map<DecoratedKey, Long>> deletedInMemtables = mode == JsonIndexView.Mode.TEXTS_ONLY || mode == JsonIndexView.Mode.SSTABLES_ONLY ? Collections.emptyMap() : deletedInMemtables(ranges);
            // before the rest: the newer document behind a later mark may not be in what follows
            long time = clock.get();
            long takenAt = nanoTime();
            ColumnFamilyStore.RefViewFragment fragment = cfs.selectAndReference(current -> gone.isEmpty() ? current.select(SSTableSet.CANONICAL) : SSTableSegments.sstables(current, gone));
            SSTableSegments.Snapshot snapshot = segments.takeSnapshot();
            boolean isCompared = true;
            JsonIndexView view = new JsonIndexView(this, fragment, snapshot, time, takenAt, ranges, deletedIn(fragment.memtables, deletedInMemtables), newPrefetches);
            try
            {
                if (addMemtables(view, fragment.memtables, mode) && addSegments(view, snapshot, ranges, Iterables.filter(fragment.sstables, isInRanges::test), gone, mode, work))
                {
                    // the documents of the memtables are gone then
                    if (segments.isClosed())
                        throw new IndexNotAvailableException(index);
                    boolean needsParts = areMerged() && mode != JsonIndexView.Mode.TEXTS_ONLY;
                    // before anything is read for a search that has to wait
                    isCompared = !needsParts || view.findSharedRows(mode, work);
                    if (isCompared)
                    {
                        view.complete(mode);
                        if (!needsParts || view.findDividedRows(mode, work))
                            return view;
                    }
                    waits++;
                }
            }
            catch (Throwable t)
            {
                view.close();
                throw t;
            }
            view.close();
            if (waits > 0)
                waitForComparison(start, waits, isCompared, mode);
        }
    }

    /**
     * A view of merged documents needs a comparison of its segments, or the end of a write or a flush.
     *
     * @param isCompared whether the segments are compared, so that it is something else
     */
    private void waitForComparison(long start, int waits, boolean isCompared, JsonIndexView.Mode mode)
    {
        if (!isCompared && hasComparisonFailed())
            throw new RowsNotComparedException("The JSON index " + name + " can't compare its SSTables on this node, which has to be done before a search. The log has the reason");
        // long enough for the SSTables of a flush, but the thread is one of all reads of the node, so only the first searches wait for a longer one
        Long since = isCompared ? null : comparedSince;
        if (since == null && !isCompared && mode.isOfSearch() && isComparing.get())
            comparedSince = start;
        long waited = nanoTime() - (since != null && since - start < 0 ? since : start);
        if (!mode.isOfSearch() || waited > Math.min(MAX_WAIT_FOR_COMPARISON_NANOS, DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.NANOSECONDS) / 10 * 8))
            throw new RowsNotComparedException("The JSON index " + name + " is still comparing its SSTables on this node or flushing a memtable, which has to be done before a search. Try again later");
        sleepUninterruptibly(Math.min(waits, MAX_SLEEP_FOR_COMPARISON_MILLIS), TimeUnit.MILLISECONDS);
    }

    /**
     * @return whether the last comparison failed so short a time ago that it isn't tried again yet
     */
    private boolean hasComparisonFailed()
    {
        Long failedAt = comparisonFailedAt;
        return failedAt != null && nanoTime() - failedAt < NANOS_BETWEEN_FAILED_COMPARISONS;
    }

    /**
     * Compares the segments of the table with each other, for searches that wait for it or so that the next one doesn't have to.
     */
    void compareInBackground()
    {
        // a run that had nothing to do could wait long for a thread, and searches would count that as a comparison
        if (!isComparing.get() && isNothingToCompare())
        {
            compareMemtables();
            findSkippedParts();
            return;
        }
        isComparisonWanted = true;
        if (hasComparisonFailed() || !isComparing.compareAndSet(false, true))
            return;
        // a search that waits begins to count. Others can have all threads for a while
        comparedSince = null;
        boolean isStarted = false;
        try
        {
            SharedRows.comparer.execute(() -> {
                try
                {
                    compareAll(steps -> {});
                }
                finally
                {
                    comparedSince = null;
                    isComparing.set(false);
                }
                // of segments that have come at the end
                if (isComparisonWanted && !segments.isClosed())
                    compareInBackground();
            });
            isStarted = true;
        }
        finally
        {
            if (!isStarted)
            {
                comparedSince = null;
                isComparing.set(false);
            }
        }
    }

    /**
     * Compares the segments in this thread, so that the first search after a build doesn't wait for it.
     *
     * @param stop called while they are compared, to end it
     */
    void compareNow(SearchLimit stop)
    {
        isComparisonWanted = true;
        while (!tryLockUninterruptibly(comparing, 100, TimeUnit.MILLISECONDS))
            stop.spend(0);
        try
        {
            compareAll(stop);
        }
        finally
        {
            comparing.unlock();
        }
    }

    private void compareAll(SearchLimit stop)
    {
        comparing.lock();
        try
        {
            while (isComparisonWanted)
            {
                isComparisonWanted = false;
                if (!compareOnce(stop))
                    return;
                if (comparedSince != null)
                    comparedSince = nanoTime();
            }
        }
        finally
        {
            comparing.unlock();
        }
    }

    /**
     * @return whether to go on if there are other segments since
     */
    private boolean compareOnce(SearchLimit stop)
    {
        SSTableSegments.Snapshot snapshot = segments.takeSnapshot();
        try
        {
            segments.sharedRows.compareAll(segments.toCompare(snapshot.all(), true), steps -> {
                stop.spend(steps);
                if (segments.isClosed())
                    throw new AbortedOperationException();
            });
            comparisonFailedAt = null;
            compareMemtables();
            findSkippedParts();
            return true;
        }
        catch (AbortedOperationException e)
        {
            logger.debug("The JSON index {} was closed while its SSTables were compared", name);
            return false;
        }
        catch (CompactionInterruptedException e)
        {
            throw e;
        }
        catch (IOException | RuntimeException | FSError e)
        {
            // a damaged one is built again, and the others can be compared without it
            if (e instanceof CorruptSSTableException && !segments.isCurrent(snapshot))
            {
                isComparisonWanted = true;
                return true;
            }
            comparisonFailedAt = nanoTime();
            noSpamLogger.warn("Can't compare the SSTables of the JSON index {}", name, e);
            return false;
        }
        finally
        {
            snapshot.release();
        }
    }

    /**
     * Compares the rows of the memtables with the segments, as each view does with those that weren't yet.
     */
    private void compareMemtablesNow()
    {
        SearchLimit work = steps -> {
            if (segments.isClosed())
                throw new AbortedOperationException();
        };
        try (OpOrder.Group reading = cfs.readOrdering.start(); JsonIndexView view = view(allRanges(), sstable -> true, JsonIndexView.Mode.COMPARISON, work, Prefetches::new))
        {
            logger.trace("Compared {} shards of memtables with {} segments", view.shards().size(), view.segments().size());
        }
        catch (RowsNotComparedException | IndexNotAvailableException e)
        {
            // a search does what is left
            logger.debug("The memtables of {} weren't compared for the JSON index {}", cfs.metadata(), name, e);
        }
    }

    /**
     * Compares the rows of the memtables with the segments in the background, so that the next search has few left to compare. It isn't part of the comparison of the
     * segments, which searches wait for.
     */
    void compareMemtables()
    {
        if (!memtables.isEmpty() && !cfs.getLiveSSTables().isEmpty())
            comparisonOfMemtables.start();
    }

    /**
     * Brings the lists of the sorts that were used lately up to the segments of now, in the background. Searches don't wait for it.
     */
    void findSkippedParts()
    {
        if (!withoutPlace.used().isEmpty())
            lists.start();
    }

    private interface Work
    {
        void run() throws IOException;
    }

    /**
     * Work that searches don't need. It runs once at a time, and once more if it was started meanwhile.
     */
    private final class InBackground
    {
        private final LocalAwareExecutorPlus executor;
        private final Work work;
        private final String what;
        private final AtomicBoolean isRunning = new AtomicBoolean();
        private volatile boolean isWanted;

        private InBackground(LocalAwareExecutorPlus executor, Work work, String what)
        {
            this.executor = executor;
            this.work = work;
            this.what = what;
        }

        private void start()
        {
            isWanted = true;
            if (!isRunning.compareAndSet(false, true))
                return;
            boolean isStarted = false;
            try
            {
                executor.execute(this::run);
                isStarted = true;
            }
            finally
            {
                if (!isStarted)
                    isRunning.set(false);
            }
        }

        private void run()
        {
            try
            {
                while (isWanted && !segments.isClosed())
                {
                    isWanted = false;
                    work.run();
                }
            }
            catch (AbortedOperationException e)
            {
                logger.debug("The JSON index {} was closed. It didn't {} to the end", name, what);
            }
            catch (IOException | RuntimeException | FSError e)
            {
                noSpamLogger.warn("The JSON index {} can't {}", name, what, e);
            }
            finally
            {
                isRunning.set(false);
            }
            if (isWanted && !segments.isClosed())
                start();
        }
    }

    private void findSkippedPartsNow() throws IOException
    {
        SearchLimit work = steps -> {
            if (segments.isClosed())
                throw new AbortedOperationException();
        };
        listing.lock();
        try
        {
            List<PartsWithoutPlace> used = withoutPlace.used();
            if (used.isEmpty())
                return;
            withoutPlace.begin();
            try (JsonIndexView view = view(allRanges(), sstable -> true, JsonIndexView.Mode.SSTABLES_ONLY, work, Prefetches::new))
            {
                if (view.dividedRows() == null)
                    return;
                DividedRows divided = new DividedRows(view, Collections.emptyList(), work);
                for (PartsWithoutPlace parts : used)
                {
                    if (areListsKeptUp || parts.lists() == null)
                        divided.update(parts, segments.open(), Collections.emptyList());
                }
            }
            catch (RowsNotComparedException | IndexNotAvailableException e)
            {
                logger.debug("The lists for the sorts of the JSON index {} are brought up to date later", name, e);
            }
        }
        finally
        {
            listing.unlock();
        }
    }

    private List<AbstractBounds<PartitionPosition>> allRanges()
    {
        return Collections.singletonList(DataRange.allData(cfs.getPartitioner()).keyRange());
    }

    /**
     * @param snapshot that is released with the view, also if there can't be one
     * @return a view without sstables and memtables
     */
    private JsonIndexView viewOf(SSTableSegments.Snapshot snapshot)
    {
        try
        {
            ColumnFamilyStore.RefViewFragment nothing = new ColumnFamilyStore.RefViewFragment(Collections.emptyList(), Collections.emptyList(), Refs.ref(Collections.emptyList()));
            return new JsonIndexView(this, nothing, snapshot, clock.get(), nanoTime(), allRanges(), Collections.emptyMap(), Prefetches::new);
        }
        catch (Throwable t)
        {
            snapshot.release();
            throw t;
        }
    }

    private void dropSkippedParts(Set<Descriptor> compacted)
    {
        Map<String, Set<String>> keys = segments.keys(compacted);
        if (keys == null)
        {
            withoutPlace.clear();
            logger.debug("Dropped the lists for all sorts of the JSON index {}, as one of the compacted SSTables {} has no segment", name, compacted);
            return;
        }
        int dropped = withoutPlace.drop(keys);
        if (dropped > 0)
            logger.debug("Dropped the lists for {} sorts of the JSON index {}, as they don't know one of the compacted SSTables {}", dropped, name, compacted);
    }

    /**
     * Brings the lists of the sorts up to an sstable that is about to be added to the table, so that searches don't look up its rows until that is done in the background.
     *
     * @param originals the sstables whose place it takes, none for a flush
     * @param flushed the shards of the memtable
     * @param nanosLeft how long it can take
     */
    private void listSkippedParts(Descriptor descriptor, Set<Descriptor> originals, Collection<MemtableDocuments.Shard> flushed, AtomicLong nanosLeft)
    {
        if (withoutPlace.used().isEmpty())
            return;
        boolean isFlush = originals.isEmpty();
        if (!isFlush)
            dropSkippedParts(originals);
        else if (!areListsKeptUp || nanosLeft.get() <= 0)
            return;
        long start = nanoTime();
        long end = start + nanosLeft.get();
        long[] unchecked = { 0 };
        SearchLimit work = steps -> {
            // the memtables of all tables wait for a flush
            if (nanoTime() - end > 0)
                throw new AbortedOperationException();
            // looks at all compactions of the node
            unchecked[0] += steps;
            if (steps == 0 || unchecked[0] > STEPS_BETWEEN_CHECKS_OF_COMPACTIONS)
            {
                unchecked[0] = 0;
                segments.checkStop(originals);
            }
        };
        boolean isLocked = false;
        try
        {
            while (!(isLocked = listing.tryLock(isFlush ? 0 : 100, TimeUnit.MILLISECONDS)))
            {
                // the background does it later
                if (isFlush || nanoTime() - start > MAX_NANOS_FOR_LISTS)
                    return;
                work.spend(0);
            }
            withoutPlace.begin();
            SSTableSegments.Snapshot snapshot = segments.takeSnapshotWith(descriptor, originals);
            if (snapshot == null)
                return;
            try (JsonIndexView view = viewOf(snapshot))
            {
                SSTableSegment added = snapshot.get(descriptor).segment;
                List<SSTableSegment> needed = segments.needed(snapshot.all());
                if (!needed.contains(added))
                    return;
                for (SSTableSegment segment : needed)
                    view.add(snapshot.get(segment.descriptor), null, view.ranges());
                if (added.keys.isEmpty() || !view.findSharedRows(JsonIndexView.Mode.SSTABLES_ONLY, work) || !view.findDividedRows(JsonIndexView.Mode.SSTABLES_ONLY, work))
                    return;
                DividedRows divided = new DividedRows(view, Collections.emptyList(), work);
                for (PartsWithoutPlace parts : withoutPlace.used())
                {
                    if (!isFlush)
                        divided.add(parts, added, segments.open(), originals);
                    else if (parts.lists() != null)
                        divided.update(parts, segments.open(), flushed);
                }
            }
        }
        catch (AbortedOperationException e)
        {
            logger.debug("The lists for the sorts of the JSON index {} are made later for {}", name, descriptor);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
        catch (IOException | RuntimeException | FSError | AssertionError e)
        {
            noSpamLogger.warn("Can't make the lists for the sorts of the JSON index {}", name, e);
        }
        finally
        {
            nanosLeft.addAndGet(start - nanoTime());
            if (isLocked)
                listing.unlock();
        }
    }

    private List<SSTableReader> openAllIfPossible(Collection<SSTableReader> sstables)
    {
        List<SSTableReader> missing = segments.openAllIfPossible(sstables);
        if (areMerged())
            compareInBackground();
        return missing;
    }

    /**
     * @return what the segments and memtables of this node have for the weights of the words
     */
    TextStatistics statistics(TextQuery query, @Nullable ReplicatedRanges replicated, SearchLimit limit)
    {
        RepeatableWork work = new RepeatableWork(limit);
        return readTexts(null, replicated, work, (view, onDisk, all) -> {
            try (WordsAhead ahead = new WordsAhead(onDisk, view.prefetches(), work))
            {
                return ahead.readWords(query, () -> TextStatistics.of(query, all, work));
            }
        });
    }

    /**
     * @return the same with the best words of what somebody types, or {@code null} if these can't be known without a walk through all of them
     */
    @Nullable
    TextStatistics statisticsOfStart(TextQuery query, @Nullable ReplicatedRanges replicated, SearchLimit limit)
    {
        RepeatableWork work = new RepeatableWork(limit);
        return readTexts(null, replicated, work, (view, onDisk, all) -> {
            try (WordsAhead ahead = new WordsAhead(onDisk, view.prefetches(), work))
            {
                return ahead.readStarts(query, () -> TextStatistics.ofStart(query, all, ahead, work));
            }
        });
    }

    /**
     * @param partitions that count alone
     * @return the same for the documents in these partitions, including replaced or deleted ones until compacted
     */
    TextStatistics statistics(TextQuery query, List<AbstractBounds<PartitionPosition>> partitions, SearchLimit limit)
    {
        RepeatableWork work = new RepeatableWork(limit);
        try (OpOrder.Group reading = cfs.readOrdering.start(); JsonIndexView view = view(partitions, false, work))
        {
            List<TextSegment> onDisk = view.openTexts(work);
            view.askForEdges(work);
            List<int[]> runs = new ArrayList<>(onDisk.size());
            List<int[]> ofSegments = new ArrayList<>(onDisk.size());
            for (int i = 0; i < onDisk.size(); i++)
            {
                JsonIndexView.Segment segment = view.segments().get(i);
                int[] segmentRuns = segment.rowsIn(cfs, work);
                runs.add(segmentRuns);
                ofSegments.add(segment.rowsOf(segmentRuns));
            }
            try (WordsAhead ahead = new WordsAhead(onDisk, view.prefetches(), work))
            {
                List<PartialText> all = new ArrayList<>();
                for (int i = 0; i < onDisk.size(); i++)
                {
                    int[] rows = ofSegments.get(i);
                    if (rows.length > 0)
                        all.add(new PartialText(onDisk.get(i), rows, work, ahead.loads()));
                }
                for (SearchedTexts texts : view.texts())
                {
                    int[] rows = texts.rowsIn(partitions, work);
                    if (rows.length > 0)
                        all.add(new PartialText(texts.text(), rows, work));
                }
                WordsAhead.Runs runsOf = segment -> ofSegments.get(segment).length == 0 ? new int[0] : runs.get(segment);
                return ahead.readWords(query, runsOf, () -> TextStatistics.of(query, all, work));
            }
            catch (AbortedOperationException | RefusedSearchException | CorruptSSTableException e)
            {
                throw e;
            }
            catch (RuntimeException | IOException | AssertionError e)
            {
                checkTextDamage(view, e, work);
                throw e;
            }
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * @param partitions that the query names, {@code null} for none. Others can have the words, too
     * @return the words of this node whose hashes are in the paging state of a search
     */
    ChosenWords chosenWords(RankedText ranked, @Nullable List<AbstractBounds<PartitionPosition>> partitions, @Nullable ReplicatedRanges replicated, SearchLimit work)
    {
        return readTexts(partitions, replicated, work, (view, onDisk, all) -> ChosenWords.of(ranked, all, work));
    }

    private interface TextsRead<T>
    {
        T read(JsonIndexView view, List<TextSegment> onDisk, List<TextIndex> all) throws IOException;
    }

    private <T> T readTexts(@Nullable List<AbstractBounds<PartitionPosition>> ranges, @Nullable ReplicatedRanges replicated, SearchLimit work, TextsRead<T> read)
    {
        List<AbstractBounds<PartitionPosition>> searched = ranges != null ? ranges : Collections.singletonList(AbstractBounds.unbounded(cfs.getPartitioner()));
        try (OpOrder.Group reading = cfs.readOrdering.start(); JsonIndexView view = view(searched, isIn(replicated), JsonIndexView.Mode.TEXTS_ONLY, work, Prefetches::new))
        {
            List<TextSegment> onDisk = view.openTexts(work);
            List<TextIndex> all = new ArrayList<>(onDisk.size() + view.texts().size());
            all.addAll(onDisk);
            for (SearchedTexts texts : view.texts())
                all.add(texts.text());
            try
            {
                return read.read(view, onDisk, all);
            }
            catch (AbortedOperationException | RefusedSearchException | CorruptSSTableException e)
            {
                throw e;
            }
            catch (CorruptTextException | RuntimeException | AssertionError e)
            {
                checkTextDamage(view, e, work);
                throw e;
            }
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private static void checkTextDamage(JsonIndexView view, Throwable failure, SearchLimit work) throws IOException
    {
        // tells which one is damaged, if that is the reason
        for (JsonIndexView.Segment segment : view.segments())
        {
            if (!segment.reader.canBeDamage(failure))
                continue;
            segment.reader.readText(text -> {
                text.validate(work);
                return null;
            });
        }
    }

    /**
     * @param gone gets the sstables whose documents are in others that the next view has
     * @return whether the view is still good; it isn't when an sstable has gone, or has just come, as its segment has to be known before the fragment is taken
     */
    private boolean addSegments(JsonIndexView view, SSTableSegments.Snapshot snapshot, List<AbstractBounds<PartitionPosition>> ranges, Iterable<SSTableReader> sstables, Set<Descriptor> gone, JsonIndexView.Mode mode, SearchLimit work)
    {
        boolean isGood = true;
        // what the background finds out counts for all of an sstable, so it looks into all of those that have something for this node
        List<AbstractBounds<PartitionPosition>> rangesOfNode = mode.isOfSearch() ? null : segments.rangesOfNode();
        for (SSTableReader sstable : sstables)
        {
            List<AbstractBounds<PartitionPosition>> ofSSTable = rangesOf(view, sstable, ranges, work);
            if (ofSSTable.isEmpty())
                continue;
            SSTableSegments.Snapshot.Entry entry = snapshot.get(sstable.descriptor);
            if (entry != null)
            {
                if (rangesOfNode != null && !entry.segment.overlapsAny(rangesOfNode))
                    continue;
                view.add(entry, sstable, ofSSTable);
                continue;
            }
            if (segments.isClosed())
                throw new IndexNotAvailableException(index);
            // to open a damaged one hides the index and starts its build
            if (!(mode.isOfSearch() ? segments.open(sstable) : segments.has(sstable.descriptor) || !segments.needsSegment(sstable)))
            {
                if (mode.isOfSearch() && buildsMissingSegments())
                    buildInBackground(sstable);
                throw new IndexNotAvailableException(index);
            }
            if (sstable.isMarkedCompacted())
                gone.add(sstable.descriptor);
            isGood = false;
        }
        return isGood;
    }

    /**
     * @return the ranges without the single keys that the sstable doesn't have or that were deleted since, none if it has nothing in the others either
     */
    private static List<AbstractBounds<PartitionPosition>> rangesOf(JsonIndexView view, SSTableReader sstable, List<AbstractBounds<PartitionPosition>> ranges, SearchLimit work)
    {
        List<AbstractBounds<PartitionPosition>> ofSSTable = new ArrayList<>(ranges.size());
        boolean isInAny = false;
        int asked = 0;
        for (AbstractBounds<PartitionPosition> range : ranges)
        {
            boolean isIn = (range.right.isMinimum() || sstable.getFirst().compareTo(range.right) <= 0) && sstable.getLast().compareTo(range.left) >= 0;
            DecoratedKey key = NamedPartitions.key(range);
            asked += key != null && isIn ? 1 : 0;
            if (key != null && !(isIn && sstable.mayContainAssumingKeyIsInRange(key) && !view.isDeletedIn(sstable, key)))
                continue;
            ofSSTable.add(range);
            isInAny |= isIn;
        }
        if (asked > 0)
            work.spendOnKeys(SearchSteps.lookedUp(asked, SearchSteps.KEY_IN_SSTABLE));
        return isInAny ? ofSSTable : Collections.emptyList();
    }

    /**
     * A search would read each row of a large partition to find out that it was deleted.
     *
     * @return by memtable the deletion of each partition that the search names, or those that the index has kept for a search that names none. Without
     * clustering columns a partition is one row
     */
    private Map<Memtable, Map<DecoratedKey, Long>> deletedInMemtables(List<AbstractBounds<PartitionPosition>> ranges)
    {
        TableMetadata table = cfs.metadata();
        if (table.comparator.size() == 0)
            return Collections.emptyMap();
        Map<Memtable, Map<DecoratedKey, Long>> deleted = new IdentityHashMap<>();
        if (!NamedPartitions.areNamed(ranges))
        {
            for (Memtable memtable : cfs.getTracker().getView().getAllMemtables())
            {
                MemtableDocuments documents = memtables.get(memtable);
                if (documents != null && !documents.deletedPartitions().isEmpty())
                    deleted.put(memtable, new HashMap<>(documents.deletedPartitions()));
            }
            return deleted;
        }
        try (OpOrder.Group reading = cfs.readOrdering.start())
        {
            for (Memtable memtable : cfs.getTracker().getView().getAllMemtables())
            {
                MemtableDocuments documents = memtables.get(memtable);
                if (documents == null)
                    continue;
                for (AbstractBounds<PartitionPosition> range : ranges)
                {
                    DecoratedKey key = NamedPartitions.key(range);
                    Partition partition = memtable.getPartition(key);
                    if (partition == null || partition.partitionLevelDeletion().isLive())
                        continue;
                    // the memtable can have more of an update than the index
                    Long time = documents.shard(key).isComplete() ? (Long) partition.partitionLevelDeletion().markedForDeleteAt() : documents.deletedPartitions().get(key);
                    if (time != null)
                        deleted.computeIfAbsent(memtable, m -> new HashMap<>()).put(key, time);
                }
            }
        }
        return deleted;
    }

    /**
     * @param memtables those of a view. The rows of an sstable can be newer than a truncation or a compaction that has dropped the deletion of another one
     * @return the newest deletion of each partition
     */
    private static Map<DecoratedKey, Long> deletedIn(Iterable<Memtable> memtables, Map<Memtable, Map<DecoratedKey, Long>> deletedInMemtables)
    {
        if (deletedInMemtables.isEmpty())
            return Collections.emptyMap();
        Map<DecoratedKey, Long> deleted = new HashMap<>();
        for (Memtable memtable : memtables)
            deletedInMemtables.getOrDefault(memtable, Collections.emptyMap()).forEach((key, time) -> deleted.merge(key, time, Math::max));
        return deleted;
    }

    /**
     * @return whether the view is still good; it isn't when a memtable was flushed and its documents are in an sstable
     */
    private boolean addMemtables(JsonIndexView view, Iterable<Memtable> all, JsonIndexView.Mode mode)
    {
        if (mode == JsonIndexView.Mode.SSTABLES_ONLY)
            return true;
        // A flush exchanges the memtable and its sstables in one tracker view. Retry if its index was discarded.
        for (Memtable memtable : all)
        {
            MemtableDocuments documents = memtables.get(memtable);
            if (documents != null)
                view.add(memtable, documents, mode);
            else if (!Iterables.contains(cfs.getTracker().getView().getAllMemtables(), memtable))
                return false;
        }
        return true;
    }
}
