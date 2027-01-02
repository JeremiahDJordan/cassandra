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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.apache.ApacheOnDiskFormat;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.metrics.IndexGroupMetrics;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.metrics.TableStateMetrics;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.index.sai.view.View;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.SSTableWatcher;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.notifications.INotification;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.MemtableDiscardedNotification;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.notifications.SSTableListChangedNotification;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.lucene.index.CorruptIndexException;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_INDEX_READS_DISABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_TABLE_STATE_METRICS_ENABLED;

/**
 * Orchestrates building of storage-attached indices, and manages lifecycle of resources shared between them.
 */
@ThreadSafe
public class StorageAttachedIndexGroup implements Index.Group, INotificationConsumer
{
    private static final Logger logger = LoggerFactory.getLogger(StorageAttachedIndexGroup.class);

    public static final Index.Group.Key GROUP_KEY = new Index.Group.Key(StorageAttachedIndexGroup.class);

    /** How often an index that is being built is checked for the end of its build, see {@link #checkAfterBuild}. */
    private static final long CHECK_AFTER_BUILD_INTERVAL_MS = 100;

    private final TableQueryMetrics queryMetrics;
    @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
    private final Optional<TableStateMetrics> stateMetrics;
    private final IndexGroupMetrics groupMetrics;

    private final Set<StorageAttachedIndex> indices = ConcurrentHashMap.newKeySet();
    private final ColumnFamilyStore baseCfs;

    private final SSTableContextManager contextManager;
    private final Object sharedRowsLock = new Object();
    @Nullable
    private volatile SaiSharedRows sharedRows;
    private boolean sharedRowsClosed;
    // Held while the views are updated from contexts of the manager, and while removeIndex or unload releases them all.
    // Not the group's monitor: removeIndex runs under the SecondaryIndexManager's, which onSSTableChanged takes under the
    // group's.
    private final Object contextsLock = new Object();

    // The SAI version of the table, which new memtables and writers use (see currentVersion)
    private volatile Version version;
    private final Object versionLock = new Object();
    // The version of each live memtable, decided when its first memtable index is created
    private final ConcurrentMap<Memtable, Version> memtableVersions = new ConcurrentHashMap<>();

    // The SSTables written without index files, as their index writer couldn't be created, until they are added to the
    // table. Those of a write that fails later stay here.
    private final Set<Descriptor> writtenWithoutIndexes = ConcurrentHashMap.newKeySet();

    StorageAttachedIndexGroup(ColumnFamilyStore baseCfs)
    {
        this.baseCfs = baseCfs;
        this.queryMetrics = new TableQueryMetrics(baseCfs.metadata());
        this.stateMetrics = SAI_TABLE_STATE_METRICS_ENABLED.getBoolean()
                            ? Optional.of(new TableStateMetrics(baseCfs.metadata(), this))
                            : Optional.empty();
        this.groupMetrics = new IndexGroupMetrics(baseCfs.metadata(), this);
        this.contextManager = new SSTableContextManager(baseCfs.getTracker(), () -> currentVersion().forNewComponents());
        this.version = versionForNewSSTables(baseCfs);

        Tracker tracker = baseCfs.getTracker();
        tracker.subscribe(this);
    }

    @Nullable
    public static StorageAttachedIndexGroup getIndexGroup(ColumnFamilyStore cfs)
    {
        return (StorageAttachedIndexGroup) cfs.indexManager.getIndexGroup(GROUP_KEY);
    }

    @Override
    public Set<StorageAttachedIndex> getIndexes()
    {
        return ImmutableSet.copyOf(indices);
    }

    @Override
    public void addIndex(Index index)
    {
        assert index instanceof StorageAttachedIndex;
        indices.add((StorageAttachedIndex) index);
        maybeInitSharedRows();
    }

    @Nullable
    public SaiSharedRows getOrCreateSharedRows()
    {
        return maybeInitSharedRows();
    }

    @VisibleForTesting
    public void reloadSharedRowsForTesting()
    {
        if (SAI_INDEX_READS_DISABLED.getBoolean())
            return;
        SaiSharedRows old;
        synchronized (contextsLock)
        {
            synchronized (sharedRowsLock)
            {
                if (sharedRowsClosed || !shouldTrackSharedRows())
                    return;
                old = sharedRows;
                sharedRows = new SaiSharedRows(baseCfs, contextManager);
            }
        }
        if (old != null)
            old.close();
    }

    @Override
    public void onTableMetadataChanged()
    {
        if (shouldTrackSharedRows())
        {
            maybeInitSharedRows();
            return;
        }
        SaiSharedRows toDelete = null;
        synchronized (sharedRowsLock)
        {
            if (!shouldTrackSharedRows())
            {
                toDelete = sharedRows;
                sharedRows = null;
            }
        }
        if (toDelete != null)
            toDelete.deleteFiles();
    }

    @Nullable
    private SaiSharedRows maybeInitSharedRows()
    {
        if (!shouldTrackSharedRows())
            return null;
        SaiSharedRows current = sharedRows;
        if (current != null)
            return current;
        SaiSharedRows created;
        synchronized (contextsLock)
        {
            synchronized (sharedRowsLock)
            {
                if (sharedRowsClosed || !shouldTrackSharedRows())
                    return null;
                current = sharedRows;
                if (current != null)
                    return current;
                created = new SaiSharedRows(baseCfs, contextManager);
                sharedRows = created;
            }
        }
        created.triggerBackgroundCompareIfNeeded();
        return created;
    }

    private boolean shouldTrackSharedRows()
    {
        return !SAI_INDEX_READS_DISABLED.getBoolean()
               && baseCfs.metadata().params.allowMultiColumnBm25()
               && hasMultipleAnalyzedTextIndexes();
    }

    private boolean hasMultipleAnalyzedTextIndexes()
    {
        int analyzed = 0;
        for (StorageAttachedIndex index : indices)
        {
            IndexContext ctx = index.getIndexContext();
            if (ctx.isIndexed() && ctx.isLiteral() && ctx.isAnalyzed() && !ctx.isCollection())
            {
                if (++analyzed >= 2)
                    return true;
            }
        }
        return false;
    }

    @Override
    public void removeIndex(Index index)
    {
        assert index instanceof StorageAttachedIndex;
        boolean removed = indices.remove(index);
        assert removed : "Cannot remove non-existing index " + index;
        SaiSharedRows toDelete = null;
        synchronized (sharedRowsLock)
        {
            if (!shouldTrackSharedRows())
            {
                toDelete = sharedRows;
                sharedRows = null;
            }
        }
        if (toDelete != null)
            toDelete.deleteFiles();
        /*
         * per index files are dropped via {@link StorageAttachedIndex#getInvalidateTask()}
         */
        if (indices.isEmpty())
        {
            // We unregister the per-sstable components first, then we clear the context, which closes all the contexts
            // and unsure there is not more reference to it. When that's done, we can safely remove the component files
            // on disk. Note that we copy the contexts list because we're going to clear the manager, and we need to
            // make sure this does not clear the `contexts` collection below (since it exists to be used after the clear).
            // The views aren't updated anymore once the group has no index (see onSSTableChanged).
            Collection<SSTableContext> contexts;
            synchronized (contextsLock)
            {
                contexts = new ArrayList<>(contextManager.allContexts());
                ListMultimap<Descriptor, SSTableReader> readers = currentReaders(baseCfs);
                contexts.forEach(context -> {
                    var components = context.usedPerSSTableComponents();
                    unregisterComponents(readers, context.sstable, components.allAsCustomComponents(), baseCfs.getTracker());
                });

                contextManager.clear();
            }

            contexts.forEach(context -> {
                SSTableWatcher.instance.onIndexDropped(baseCfs.metadata(), context.usedPerSSTableComponents().forWrite());
            });
        }
    }

    /**
     * The readers to unregister the components of dropped indexes from: the canonical reader of each SSTable and, if a
     * running compaction has moved its start, the one in the live set. The compaction and later ones record how many files
     * these readers have, so they must not keep components whose files are gone.
     */
    static ListMultimap<Descriptor, SSTableReader> currentReaders(ColumnFamilyStore cfs)
    {
        ListMultimap<Descriptor, SSTableReader> readers = ArrayListMultimap.create();
        for (SSTableReader sstable : cfs.getSSTables(SSTableSet.CANONICAL))
            readers.put(sstable.descriptor, sstable);
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            List<SSTableReader> canonical = readers.get(sstable.descriptor);
            if (canonical.isEmpty() || canonical.get(0) != sstable)
                readers.put(sstable.descriptor, sstable);
        }
        return readers;
    }

    /**
     * Unregisters the components with the {@link #currentReaders} of the SSTable, or with the provided reader, which an
     * index still has, if there are none.
     */
    static void unregisterComponents(ListMultimap<Descriptor, SSTableReader> readers, SSTableReader indexed, Collection<Component> components, Tracker tracker)
    {
        List<SSTableReader> current = readers.get(indexed.descriptor);
        if (current.isEmpty())
            indexed.unregisterComponents(components, tracker);
        for (SSTableReader sstable : current)
            sstable.unregisterComponents(components, tracker);
    }

    @Override
    public void invalidate()
    {
        // in case of dropping table, sstable contexts should already been removed by SSTableListChangedNotification.
        // in case of removing last index from group,  sstable contexts should already been removed by StorageAttachedIndexGroup#removeIndex
        SaiSharedRows current;
        synchronized (sharedRowsLock)
        {
            sharedRowsClosed = true;
            current = sharedRows;
            sharedRows = null;
        }
        if (current != null)
            current.deleteFiles();
        queryMetrics.release();
        groupMetrics.release();
        stateMetrics.ifPresent(TableStateMetrics::release);
        baseCfs.getTracker().unsubscribe(this);
    }

    @Override
    public void unload()
    {
        baseCfs.getTracker().unsubscribe(this);

        SaiSharedRows current;
        synchronized (sharedRowsLock)
        {
            sharedRowsClosed = true;
            current = sharedRows;
            sharedRows = null;
        }
        if (current != null)
            current.close();
        synchronized (contextsLock)
        {
            contextManager.clear();
        }
        queryMetrics.release();
        groupMetrics.release();
        stateMetrics.ifPresent(TableStateMetrics::release);
    }

    @Override
    public boolean supportsMultipleContains()
    {
        return true;
    }

    @Override
    public boolean supportsDisjunction()
    {
        return true;
    }

    @Override
    public boolean containsIndex(Index index)
    {
        return index instanceof StorageAttachedIndex && indices.contains(index);
    }

    @Override
    public Index.Indexer indexerFor(Predicate<Index> indexSelector,
                                    PartitionUpdate update,
                                    long nowInSec,
                                    WriteContext ctx,
                                    IndexTransaction.Type transactionType,
                                    Memtable memtable)
    {
        // Spares the partition lock of a skip-list memtable (see requiresAtomicUpdates) to an update that can't change
        // a memtable index. Not for a trie memtable: it has no such lock, and reading the deletions of a trie update
        // costs more than the indexer.
        if (transactionType == IndexTransaction.Type.UPDATE
            && memtable != null
            && !memtable.appliesUpdatesAtomically()
            && changesNoIndexEntry(indexSelector, update)
            && initializeMemtableIndexes(indexSelector, update.columns(), memtable))
            return null;

        return indexerFor(indexSelector, update.partitionKey(), update.columns(), nowInSec, ctx, transactionType, memtable);
    }

    /**
     * Whether the update only writes or deletes cells of regular and static columns that none of the selected indexes
     * is on, with no partition, range, row or complex deletion, so no index entry can change.
     */
    private boolean changesNoIndexEntry(Predicate<Index> indexSelector, PartitionUpdate update)
    {
        if (!update.deletionInfo().isLive())
            return false;

        RegularAndStaticColumns columns = update.columns();
        boolean selected = false;
        for (StorageAttachedIndex index : indices)
        {
            if (!indexSelector.test(index))
                continue;
            if (mayIndex(index, columns))
                return false;
            selected = true;
        }
        if (!selected)
            return false;

        if (hasRowOrComplexDeletion(update.staticRow()))
            return false;
        for (Row row : update.rows())
            if (hasRowOrComplexDeletion(row))
                return false;
        return true;
    }

    private static boolean hasRowOrComplexDeletion(Row row)
    {
        return !row.deletion().isLive() || row.hasComplexDeletion();
    }

    /**
     * Gives the selected indexes a memtable index for the memtable, as queries only read the memtables of the indexes
     * (see QueryView) and this one gets data of indexed rows. Returns false if one of them, created since
     * {@link #changesNoIndexEntry}, is on a column of the update.
     */
    private boolean initializeMemtableIndexes(Predicate<Index> indexSelector, RegularAndStaticColumns columns, Memtable memtable)
    {
        for (StorageAttachedIndex index : indices)
        {
            if (!indexSelector.test(index))
                continue;
            if (mayIndex(index, columns))
                return false;
            index.getIndexContext().initializeMemtableIndex(memtable);
        }
        return true;
    }

    private static boolean hasOtherColumn(Row row, RegularAndStaticColumns columns)
    {
        for (ColumnData data : row)
        {
            if (!columns.contains(data.column()))
                return true;
        }
        return false;
    }

    private static boolean mayIndex(StorageAttachedIndex index, RegularAndStaticColumns columns)
    {
        ColumnMetadata column = index.getIndexContext().getDefinition();
        return column.isPrimaryKeyColumn() || columns.contains(column);
    }

    @Override
    public Index.Indexer indexerFor(Predicate<Index> indexSelector,
                                    DecoratedKey key,
                                    RegularAndStaticColumns columns,
                                    long nowInSec,
                                    WriteContext ctx,
                                    IndexTransaction.Type transactionType,
                                    Memtable memtable)
    {
        if (transactionType != IndexTransaction.Type.UPDATE)
            return null;

        final List<Index.Indexer> indexers = new ArrayList<>(4);
        // those whose column isn't in the update, which only a deletion can change
        final List<StorageAttachedIndex> others = new ArrayList<>(indices.size());
        for (StorageAttachedIndex index : indices)
        {
            if (!indexSelector.test(index))
                continue;
            if (memtable == null || mayIndex(index, columns))
                indexers.add(index.indexerFor(key, columns, nowInSec, ctx, transactionType, memtable));
            else
                others.add(index);
        }

        // Only a memtable that applies updates atomically, always or on request (which this indexer makes, see
        // requiresAtomicUpdates), delivers events for an update it has already applied. On any other memtable an
        // indexer failure fails the update before it is applied, so stop at the first one.
        final boolean deliverToAll = memtable != null && (memtable.appliesUpdatesAtomically() || memtable.appliesUpdatesAtomicallyOnRequest());

        return indexers.isEmpty() && others.isEmpty() ? null : new StorageAttachedIndex.IndexerAdapter()
        {
            // The memtable indexes must see each applied update once, in memtable order: they remove the old values of
            // a row on update, count the occurrences of a value and keep BM25 document lengths.
            @Override
            public boolean requiresAtomicUpdates()
            {
                return true;
            }

            @Override
            public void insertRow(Row row)
            {
                // the row has nothing for the others, but queries only read the memtables of the indexes
                Consumer<StorageAttachedIndex> initialize = index -> index.getIndexContext().initializeMemtableIndex(memtable);
                if (!deliverToAll)
                {
                    indexers.forEach(indexer -> indexer.insertRow(row));
                    others.forEach(initialize);
                    return;
                }
                Throwable failures = deliver(indexers, indexer -> indexer.insertRow(row), null);
                Throwables.maybeFail(deliver(others, initialize, failures));
            }

            @Override
            public void updateRow(Row oldRow, Row newRow)
            {
                // the rows only have the cells that the update changed or removed
                if (!others.isEmpty() && hasOtherColumn(oldRow, columns))
                    includeOthers();
                forEach(indexer -> indexer.updateRow(oldRow, newRow));
            }

            private void includeOthers()
            {
                for (int i = 0; i < others.size(); i++)
                    indexers.add(others.get(i).indexerFor(key, columns, nowInSec, ctx, transactionType, memtable));
                others.clear();
            }

            @Override
            public void removeRow(Row row)
            {
                includeOthers();
                forEach(indexer -> indexer.removeRow(row));
            }

            @Override
            public void removeRowData(Row oldRowData)
            {
                includeOthers();
                forEach(indexer -> indexer.removeRowData(oldRowData));
            }

            @Override
            public void partitionDelete(DeletionTime deletionTime)
            {
                includeOthers();
                forEach(indexer -> indexer.partitionDelete(deletionTime));
            }

            @Override
            public void rangeTombstone(RangeTombstone tombstone)
            {
                includeOthers();
                forEach(indexer -> indexer.rangeTombstone(tombstone));
            }

            // every SAI index completes the work its events left, whatever happened to the update
            @Override
            public void afterPut()
            {
                forAll(Index.Indexer::afterPut);
            }

            // On a memtable that applies updates atomically, delivers the event to every SAI index, then throws the
            // first failure; otherwise stops at the first failure, which fails the update before it is applied.
            private void forEach(Consumer<Index.Indexer> action)
            {
                if (!deliverToAll)
                {
                    indexers.forEach(action::accept);
                    return;
                }
                forAll(action);
            }

            // delivers the event to every SAI index, then throws the first failure
            private void forAll(Consumer<Index.Indexer> action)
            {
                Throwables.maybeFail(deliver(indexers, action, null));
            }

            private <T> Throwable deliver(List<T> targets, Consumer<T> action, @Nullable Throwable failures)
            {
                for (T target : targets)
                {
                    try
                    {
                        action.accept(target);
                    }
                    catch (Throwable t)
                    {
                        failures = SecondaryIndexManager.addFailure(failures, t);
                    }
                }
                return failures;
            }
        };
    }

    @Override
    public StorageAttachedIndexQueryPlan queryPlanFor(RowFilter rowFilter)
    {
        return StorageAttachedIndexQueryPlan.create(baseCfs, queryMetrics, indices, rowFilter);
    }

    @Override
    public SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker, TableMetadata tableMetadata, long keyCount)
    {
        // The version is decided for the indexes written, which a concurrent CREATE or DROP INDEX can't change.
        Set<StorageAttachedIndex> indexes = getIndexes();
        IndexDescriptor indexDescriptor = IndexDescriptor.empty(descriptor, tableMetadata.comparator, currentVersion(indexes).forNewComponents());
        try
        {
            return new StorageAttachedIndexWriter(indexDescriptor, tableMetadata, indexes, tracker, keyCount, baseCfs.metric);
        }
        catch (Throwable t)
        {
            String message = "Unable to create storage-attached index writer on SSTable flush." +
                             " All indexes from this table are going to be marked as non-queryable and will need to be rebuilt.";
            logger.error(indexDescriptor.logMessage(message), t);
            writtenWithoutIndexes.add(descriptor);
            indices.forEach(StorageAttachedIndex::makeIndexNonQueryable);
            return null;
        }
    }

    @Override
    public boolean handles(IndexTransaction.Type type)
    {
        // to skip CleanupGCTransaction and IndexGCTransaction
        return type == IndexTransaction.Type.UPDATE;
    }

    @Override
    public Set<Component> componentsForNewSSTable()
    {
        // The writer decides its version when it opens, and the TOC lists the components it writes.
        return IndexDescriptor.componentsForNewlyFlushedSSTable(indices, version.forNewComponents(), baseCfs.metadata().hasClustering());
    }

    @Override
    public Set<Component> activeComponents(SSTableReader sstable)
    {
        return activeComponents(descriptorFor(sstable));
    }

    /**
     * Returns the active components tracked by the supplied descriptor.
     */
    Set<Component> activeComponents(IndexDescriptor indexDescriptor)
    {
        Set<Component> components = indexDescriptor
                                    .perSSTableComponents()
                                    .all()
                                    .stream()
                                    .map(IndexComponent::asCustomComponent)
                                    .collect(Collectors.toSet());

        for (StorageAttachedIndex index : indices)
        {
            indexDescriptor.perIndexComponents(index.getIndexContext())
                           .all()
                           .stream()
                           .map(IndexComponent::asCustomComponent)
                           .forEach(components::add);
        }

        return components;
    }

    @Override
    public void handleNotification(INotification notification, Object sender)
    {
        // unfortunately, we can only check the type of notification via instanceof :(
        if (notification instanceof SSTableAddedNotification)
        {
            SSTableAddedNotification notice = (SSTableAddedNotification) notification;

            // Avoid validation for index files just written following Memtable flush. ZCS streaming should
            // validate index checksum. Also avoid validation for UNKNOWN operations (imports) as they
            // are already validated in SSTableImporter.
            boolean validate = notice.fromStreaming() || 
                              (!notice.memtable().isPresent() && notice.operationType != OperationType.UNKNOWN);
            onSSTableChanged(Collections.emptySet(), Lists.newArrayList(notice.added), indices, validate);
            failIndexesMissingWritten(notice.added);
        }
        else if (notification instanceof SSTableListChangedNotification)
        {
            SSTableListChangedNotification notice = (SSTableListChangedNotification) notification;

            // Avoid validation for index files just written during compaction.
            onSSTableChanged(notice.removed, notice.added, indices, false);
            failIndexesMissingWritten(notice.added);
        }
        else if (notification instanceof MemtableDiscardedNotification)
        {
            Memtable discarded = ((MemtableDiscardedNotification) notification).memtable;
            indices.forEach(index -> index.getIndexContext().discardMemtable(discarded));
            memtableVersions.remove(discarded);
            SaiSharedRows current = sharedRows;
            if (current != null)
                current.onMemtableDiscarded(discarded);
        }
    }

    /**
     * Makes the indexes that lack an SSTable written without index files non-queryable. A full build that didn't know the
     * SSTable can have made them queryable since its index writer couldn't be created.
     */
    private synchronized void failIndexesMissingWritten(Iterable<SSTableReader> added)
    {
        for (SSTableReader sstable : added)
        {
            if (!writtenWithoutIndexes.remove(sstable.descriptor) || sstable.isMarkedCompacted())
                continue;

            for (StorageAttachedIndex index : indices)
            {
                if (!index.getIndexContext().getView().containsSSTableIndex(sstable.descriptor))
                    index.makeIndexNonQueryable();
            }
        }
    }

    @Override
    public void checkCompleteForImport(Descriptor descriptor, boolean validateChecksum)
    {
        Set<IndexContext> contexts = new HashSet<>();
        for (StorageAttachedIndex index : indices)
            contexts.add(index.getIndexContext());

        IndexDescriptor indexDescriptor = IndexDescriptor.load(descriptor, baseCfs.metadata(), contexts);
        if (!indexDescriptor.perSSTableComponents().isComplete())
            throw new IllegalStateException(String.format("Missing SAI index to import for SSTable %s on %s.%s",
                                                          descriptor,
                                                          baseCfs.getKeyspaceName(),
                                                          baseCfs.getTableName()));

        for (IndexContext context : contexts)
        {
            if (!indexDescriptor.perIndexComponents(context).isComplete())
                throw new IllegalStateException(String.format("Missing SAI index to import for index %s on %s.%s",
                                                              context.getIndexName(),
                                                              baseCfs.getKeyspaceName(),
                                                              baseCfs.getTableName()));
        }
    }

    /**
     * Checks that every index of this group includes the specified SSTables, just added by a stream or import that
     * built the missing indexes first (see {@link #buildMissingSSTableAttachedIndexes}). An index created after that
     * build looks for them at the end of its running initial build, and builds them before it becomes queryable. An index
     * that isn't being built is made non-queryable.
     */
    @Override
    public void checkSSTableAttachedIndexesAfterAdding(Collection<SSTableReader> added)
    {
        for (StorageAttachedIndex index : indices)
        {
            List<SSTableReader> missing = unindexedLiveSSTables(index, added);
            if (missing.isEmpty())
                continue;

            if (baseCfs.indexManager.isIndexBuilding(index.getIndexMetadata().name))
            {
                logger.info(index.getIndexContext().logMessage("SSTables {} were added without this index while it is being built. " +
                                                               "They will be built before it becomes queryable."), descriptors(missing));
                checkAfterBuild(index, missing);
            }
            else
            {
                // The initial build may have built them, and ended, since they were found missing
                missing = unindexedLiveSSTables(index, missing);
                if (!missing.isEmpty())
                    makeNonQueryable(index, missing);
            }
        }
    }

    /**
     * Once the build of the specified index is over, makes it non-queryable if it still doesn't include some of the
     * specified SSTables. That covers SSTables added just after its initial build looked for SSTables without the index.
     */
    private void checkAfterBuild(StorageAttachedIndex index, List<SSTableReader> sstables)
    {
        ScheduledExecutors.optionalTasks.schedule(() -> {
            if (!indices.contains(index))
                return;

            if (baseCfs.indexManager.isIndexBuilding(index.getIndexMetadata().name))
            {
                checkAfterBuild(index, sstables);
                return;
            }

            List<SSTableReader> missing = unindexedLiveSSTables(index, sstables);
            if (!missing.isEmpty())
                makeNonQueryable(index, missing);
        }, CHECK_AFTER_BUILD_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    private void makeNonQueryable(StorageAttachedIndex index, List<SSTableReader> missing)
    {
        logger.warn(index.getIndexContext().logMessage("SSTables {} were added without this index, " +
                                                       "which won't be able to return their rows until it's rebuilt."), descriptors(missing));
        index.makeIndexNonQueryable();
    }

    /**
     * @return those of the specified SSTables that are live, but not included by the specified index
     */
    private List<SSTableReader> unindexedLiveSSTables(StorageAttachedIndex index, Collection<SSTableReader> sstables)
    {
        // Ignore the SSTables that a compaction has already replaced, as their replacements are indexed.
        Set<SSTableReader> live = baseCfs.getTracker().getView().liveSSTables();
        View view = index.getIndexContext().getView();
        List<SSTableReader> unindexed = new ArrayList<>();
        for (SSTableReader sstable : sstables)
        {
            if (!sstable.isMarkedCompacted() && live.contains(sstable) && !view.containsSSTableIndex(sstable.descriptor))
                unindexed.add(sstable);
        }
        return unindexed;
    }

    static List<Descriptor> descriptors(Collection<SSTableReader> sstables)
    {
        List<Descriptor> descriptors = new ArrayList<>(sstables.size());
        for (SSTableReader sstable : sstables)
            descriptors.add(sstable.descriptor);
        return descriptors;
    }

    /**
     * Builds the indexes of this group that are missing or incomplete on the specified SSTables, which aren't live yet,
     * without adding the SSTables to the views of the indexes: the indexes pick them up when they are added to the
     * table.
     * <p>
     * This repeats until no index is missing, in case an index is created while the missing ones are built. An index
     * that is still incomplete after it's been built (for instance, because its build was stopped) is an error.
     */
    @Override
    public void buildMissingSSTableAttachedIndexes(Collection<SSTableReader> sstables)
    {
        try
        {
            buildMissingIndexes(sstables);
        }
        finally
        {
            // The builds cache the descriptors of the SSTables, which may never be added (e.g. if the stream fails).
            contextManager.forgetUntrackedDescriptors(sstables);
        }
    }

    private void buildMissingIndexes(Collection<SSTableReader> sstables)
    {
        Map<SSTableReader, Set<StorageAttachedIndex>> built = Collections.emptyMap();
        while (true)
        {
            NavigableMap<SSTableReader, Set<StorageAttachedIndex>> missing = missingIndexes(sstables);
            if (missing.isEmpty())
                return;

            for (Map.Entry<SSTableReader, Set<StorageAttachedIndex>> entry : missing.entrySet())
            {
                Set<StorageAttachedIndex> justBuilt = built.getOrDefault(entry.getKey(), Collections.emptySet());
                if (!Collections.disjoint(justBuilt, entry.getValue()))
                    throw new IllegalStateException(String.format("Storage-attached indexes %s are still incomplete " +
                                                                  "on SSTable %s after building them",
                                                                  Sets.intersection(justBuilt, entry.getValue()), entry.getKey().descriptor));
            }

            if (logger.isInfoEnabled())
            {
                StringJoiner indexesBySSTable = new StringJoiner(", ");
                for (Map.Entry<SSTableReader, Set<StorageAttachedIndex>> entry : missing.entrySet())
                {
                    List<String> names = new ArrayList<>(entry.getValue().size());
                    for (StorageAttachedIndex index : entry.getValue())
                        names.add(index.getIndexContext().getIndexName());
                    Collections.sort(names);
                    indexesBySSTable.add(entry.getKey().descriptor + "=" + names);
                }
                logger.info("Building storage-attached indexes missing on {} SSTables of {} before adding them: {}",
                            missing.size(), baseCfs.metadata(), indexesBySSTable);
            }

            List<Future<?>> futures = new ArrayList<>();
            List<SSTableReader> toBuild = new ArrayList<>(missing.keySet());
            int parallelism = DatabaseDescriptor.getConcurrentCompactors();
            for (List<SSTableReader> group : StorageAttachedIndex.groupBySize(toBuild, parallelism))
            {
                SortedMap<SSTableReader, Set<StorageAttachedIndex>> current = new TreeMap<>(SSTableReader.idComparator);
                group.forEach(sstable -> current.put(sstable, missing.get(sstable)));
                futures.add(CompactionManager.instance.submitIndexBuild(new StorageAttachedIndexBuilder(this, current, false, false, false, false)));
            }
            FBUtilities.waitOnFutures(futures);

            built = missing;
        }
    }

    /**
     * @return for each of the specified SSTables that misses some of the indexes of this group, or has some of them
     * incomplete, those indexes
     */
    private NavigableMap<SSTableReader, Set<StorageAttachedIndex>> missingIndexes(Collection<SSTableReader> sstables)
    {
        NavigableMap<SSTableReader, Set<StorageAttachedIndex>> missing = new TreeMap<>(SSTableReader.idComparator);
        Set<StorageAttachedIndex> indexes = ImmutableSet.copyOf(indices);
        if (indexes.isEmpty())
            return missing;

        Set<IndexContext> contexts = new HashSet<>();
        for (StorageAttachedIndex index : indexes)
            contexts.add(index.getIndexContext());
        for (SSTableReader sstable : sstables)
        {
            // Load a fresh descriptor, to see the components that are on disk now.
            IndexDescriptor descriptor = IndexDescriptor.load(sstable, contexts);
            boolean perSSTableComplete = descriptor.perSSTableComponents().isComplete();
            for (StorageAttachedIndex index : indexes)
            {
                IndexComponents.ForRead perIndex = descriptor.perIndexComponents(index.getIndexContext());
                if (!perSSTableComplete || !perIndex.isComplete())
                    missing.computeIfAbsent(sstable, k -> new HashSet<>()).add(index);
            }
        }
        return missing;
    }

    void prepareIndexSSTablesForRebuild(Collection<SSTableReader> ss, StorageAttachedIndex index)
    {
        try
        {
            index.getIndexContext().prepareSSTablesForRebuild(ss);
        }
        catch (Throwable t)
        {
            // Mark the index non-queryable, as its view may be compromised.
            index.makeIndexNonQueryable();

            throw Throwables.unchecked(t);
        }
    }

    /**
     * This method is synchronized to avoid concurrent initialization tasks validating same per-SSTable files.
     *
     * @return the set of column indexes that were marked as non-queryable as a result of their per-SSTable index
     * files being corrupt or being unable to successfully update their views
     */
    public synchronized Set<StorageAttachedIndex> onSSTableChanged(Collection<SSTableReader> removed, Iterable<SSTableReader> added,
                                                            Set<StorageAttachedIndex> indexes, boolean validate)
    {
        // An SSTable can still list Apache Cassandra components that our components have replaced, if they couldn't
        // be removed then (e.g. a stream held the SSTable, and we restarted since).
        for (SSTableReader sstable : added)
        {
            if (!apacheComponents(sstable).isEmpty())
                ScheduledExecutors.optionalTasks.execute(() -> removeReplacedApacheComponents(sstable));
        }

        Map<StorageAttachedIndex, Set<SSTableReader>> unloadable = new HashMap<>();
        Set<StorageAttachedIndex> incomplete = new HashSet<>();
        boolean invalidPerSstable = false;
        synchronized (contextsLock)
        {
            // The last index was dropped, which released the contexts (see removeIndex): no view is updated
            if (indices.isEmpty())
                return indexes;

            Optional<Set<SSTableContext>> optValid = contextManager.update(removed, added, validate, indices, unloadable);
            if (optValid.isEmpty())
            {
                // This means at least one sstable had invalid per-sstable components, so mark all indexes non-queryable.
                indices.forEach(StorageAttachedIndex::makeIndexNonQueryable);
                invalidPerSstable = true;
            }
            else
            {
                for (StorageAttachedIndex index : indexes)
                {
                    // An SSTable that is loaded again, for example because a compaction of it was stopped, can have lost its
                    // per-SSTable components to the rebuild of another index. An index that still has the SSTable in its view
                    // goes on serving it from the files it has open.
                    Set<SSTableReader> toRemove = new HashSet<>(removed);
                    toRemove.removeAll(unloadable.getOrDefault(index, Collections.emptySet()));
                    Set<SSTableContext> invalid = index.getIndexContext().onSSTableChanged(toRemove, optValid.get(), validate);

                    if (!invalid.isEmpty())
                    {
                        // Mark the index non-queryable, as its view may be compromised, and incomplete, for our callers.
                        index.makeIndexNonQueryable();
                        incomplete.add(index);
                    }
                }
            }
        }
        if (invalidPerSstable)
        {
            SaiSharedRows current = sharedRows;
            if (current != null && !removed.isEmpty())
                current.onSSTableChanged(removed, Collections.emptyList());
            return indexes;
        }

        // An index that doesn't have such an SSTable in its view can't serve it, so it can't stay queryable. Its rebuild
        // (rebuild_index, or the initial build at the next start) brings it back.
        for (Map.Entry<StorageAttachedIndex, Set<SSTableReader>> entry : unloadable.entrySet())
        {
            StorageAttachedIndex index = entry.getKey();
            // The view of an index that is being built or rebuilt misses SSTables, which its build looks for at its end
            if (!baseCfs.indexManager.isIndexQueryable(index))
                continue;
            View view = index.getIndexContext().getView();
            List<Descriptor> missing = new ArrayList<>();
            for (SSTableReader sstable : entry.getValue())
            {
                if (!view.containsSSTableIndex(sstable.descriptor))
                    missing.add(sstable.descriptor);
            }
            if (missing.isEmpty())
                continue;
            logger.warn(index.getIndexContext().logMessage("Index has complete components on {} SSTable(s) whose per-SSTable index " +
                                                           "components are incomplete, so it can't serve them: making it " +
                                                           "non-queryable until it is rebuilt (nodetool rebuild_index {} {} {}): {}"),
                        missing.size(), baseCfs.keyspace.getName(), baseCfs.name, index.getIndexContext().getIndexName(),
                        missing.subList(0, Math.min(10, missing.size())));
            index.makeIndexNonQueryable();
        }
        SaiSharedRows current = sharedRows;
        if (current != null)
            current.onSSTableChanged(removed, added);
        return incomplete;
    }

    /**
     * Adds an SSTable whose components for the given indexes are complete on disk to the views of these indexes. The
     * cached descriptor of the SSTable can be older than the components, for example if a compaction that was stopped
     * restored the SSTable while its index was built. It is replaced then, as the SSTable would be skipped with it.
     *
     * @return the set of column indexes that were marked as non-queryable as a result of their per-SSTable index files
     * being corrupt or being unable to successfully update their views
     */
    synchronized Set<StorageAttachedIndex> onSSTableBuilt(SSTableReader sstable, Set<StorageAttachedIndex> indexes, boolean validate)
    {
        // Nothing would remove the cached descriptor of a compacted SSTable again
        if (sstable.isMarkedCompacted())
            return Collections.emptySet();

        Collection<SSTableReader> built = Collections.singleton(sstable);
        IndexDescriptor cached = descriptorFor(sstable);
        IndexDescriptor onDisk = IndexDescriptor.load(sstable, contexts());
        boolean outdated = isOutdated(cached.perSSTableComponents(), onDisk.perSSTableComponents());
        for (StorageAttachedIndex index : indexes)
            outdated |= isOutdated(cached.perIndexComponents(index.getIndexContext()), onDisk.perIndexComponents(index.getIndexContext()));

        // The descriptor isn't replaced if another rebuild has deleted the per-SSTable components again
        outdated &= onDisk.perSSTableComponents().isComplete();
        return onSSTableChanged(outdated ? built : Collections.emptyList(), built, indexes, validate);
    }

    private static boolean isOutdated(IndexComponents.ForRead cached, IndexComponents.ForRead onDisk)
    {
        return !cached.isComplete() || !cached.buildId().equals(onDisk.buildId());
    }

    /**
     * Removes the SAI components written by Apache Cassandra 5.0 that the provided SSTable lists, once our components
     * have replaced them (see {@link StorageAttachedIndexBuilder}): unregisters them from the TOC, then deletes them.
     * They are streamable, so this runs under the SSTable's stream/rebuild reservation (CASSANDRA-21520), which the
     * caller may already hold; without it, the removal is retried once no stream or rebuild holds the SSTable.
     *
     * @param reserved whether the caller holds the stream/rebuild reservation of the SSTable
     * @param tracker the tracker accounting for the size of the SSTable's components, {@code null} for an SSTable
     *                that isn't live yet
     */
    void removeApacheComponents(SSTableReader sstable, boolean reserved, @Nullable Tracker tracker)
    {
        // builds that write Apache Cassandra's format replace none of its components
        if (Version.writesApacheFormat())
            return;
        Set<Component> apacheComponents = apacheComponents(sstable);
        if (apacheComponents.isEmpty())
            return;

        if (!reserved && !sstable.streamRebuildState().tryBeginRebuild())
        {
            logger.debug(logMessage("Not removing the Apache Cassandra SAI components of {} while it is " +
                                    "being streamed or rebuilt; will retry when it is not"),
                         sstable.descriptor);
            sstable.streamRebuildState().runWhenNormal(() -> ScheduledExecutors.optionalTasks.execute(() -> removeReplacedApacheComponents(sstable)));
            return;
        }

        try
        {
            sstable.unregisterComponents(apacheComponents, tracker);
            // Apache Cassandra also writes a PartitionToSize component for tables without clustering columns, but
            // doesn't list it in the TOC.
            if (!baseCfs.metadata().hasClustering())
                apacheComponents.add(new Component(SSTableFormat.Components.Types.CUSTOM,
                                                   ApacheOnDiskFormat.fileNameFormat(IndexComponentType.PARTITION_TO_SIZE, null, 0)));
            // Another removal may have deleted them already, which is fine.
            deleteFiles(sstable, apacheComponents);
            logger.debug(logMessage("Removed the Apache Cassandra SAI components of {}"), sstable.descriptor);
        }
        finally
        {
            if (!reserved)
                sstable.streamRebuildState().endRebuild();
        }
    }

    /**
     * Removes the Apache Cassandra components of the provided SSTable if it is live and its TOC lists our complete
     * per-SSTable components, which replaced them (see {@link #removeApacheComponents}). Otherwise, they are either
     * still used, or the build that replaces them removes them. The TOC, not the cached descriptor, says so: a build
     * links our components to the descriptor as soon as it writes them, before registering them, and may still fail.
     * SSTables being replaced (see {@link StorageAttachedIndexBuilder#isRebuildingAllIndexesOf}) are left to the
     * build that replaces them.
     */
    private void removeReplacedApacheComponents(SSTableReader sstable)
    {
        Ref<? extends SSTableReader> ref = sstable.tryRef();
        if (ref == null)
            return; // gone
        try
        {
            if (apacheComponents(sstable).isEmpty()
                || sstable.isMarkedCompacted()
                || !baseCfs.getLiveSSTables().contains(sstable)
                || indices.isEmpty()
                || StorageAttachedIndexBuilder.isRebuildingAllIndexesOf(sstable)
                || !hasRegisteredPerSSTableComponents(sstable))
                return;
            removeApacheComponents(sstable, false, baseCfs.getTracker());
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn(logMessage("Failed to remove the replaced Apache Cassandra SAI components of {}"), sstable.descriptor, t);
        }
        finally
        {
            ref.release();
        }
    }

    /**
     * @return whether the TOC of the provided SSTable lists the completion marker of per-SSTable components of ours
     */
    private static boolean hasRegisteredPerSSTableComponents(SSTableReader sstable)
    {
        for (Component component : sstable.components())
        {
            Optional<Version.ParsedFileName> parsed = Version.tryParseFileName(component.name);
            if (parsed.isPresent()
                && parsed.get().indexName == null
                && parsed.get().component == IndexComponentType.GROUP_COMPLETION_MARKER
                && !parsed.get().buildId.version().isApache())
                return true;
        }
        return false;
    }

    /**
     * Removes the components written by Apache Cassandra for the provided dropped index from every SSTable of the
     * table: unregisters them from the TOC right away, so that no index adopts them, and deletes them under the
     * SSTable's stream/rebuild reservation (see {@link #deleteFilesWhenNotStreamed}). DROP INDEX only cleans up the
     * SSTables in the index's view, which misses them while the index is rebuilt or after a failed build.
     */
    static void removeApacheIndexComponents(ColumnFamilyStore cfs, String indexName)
    {
        for (SSTableReader sstable : currentReaders(cfs).values())
        {
            Set<Component> components = apacheIndexComponents(sstable, indexName);
            if (components.isEmpty())
                continue;
            Ref<? extends SSTableReader> ref = sstable.tryRef();
            if (ref == null)
                continue;
            try
            {
                sstable.unregisterComponents(components, cfs.getTracker());
                logger.debug("[{}.{}.{}] Unregistered the Apache Cassandra SAI components of the dropped index from {}",
                             cfs.getKeyspaceName(), cfs.name, indexName, sstable.descriptor);
                deleteFilesWhenNotStreamed(sstable, indexName, components);
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                logger.warn("[{}.{}.{}] Failed to remove the Apache Cassandra SAI components of the dropped index from {}",
                            cfs.getKeyspaceName(), cfs.name, indexName, sstable.descriptor, t);
            }
            finally
            {
                ref.release();
            }
        }
    }

    /**
     * Discards the components written by Apache Cassandra for the provided index name from every live SSTable of the
     * table, for an index of that name added to it: found from the TOC and the files on disk, unregistered and deleted
     * right away, even if the TOC can't be rewritten, as {@link StorageAttachedIndex#onAddedToExistingTable} does for
     * our components.
     *
     * @param sstables the live SSTables of the table
     * @param filesOnDisk the names of the SAI component files on disk of those SSTables
     * @return false if the completion marker of such components is still on disk on an SSTable
     */
    static boolean discardApacheIndexComponents(ColumnFamilyStore cfs, String indexName,
                                                Collection<SSTableReader> sstables,
                                                Map<SSTableReader, Set<String>> filesOnDisk)
    {
        String prefix = Version.APACHE_COMPONENT_PREFIX + indexName + Version.SAI_SEPARATOR;
        boolean discarded = true;
        for (SSTableReader sstable : sstables)
        {
            Set<Component> listed = apacheIndexComponents(sstable, indexName);
            Set<Component> components = new HashSet<>(listed);
            for (String file : filesOnDisk.getOrDefault(sstable, Collections.emptySet()))
                if (file.startsWith(prefix))
                    components.add(new Component(SSTableFormat.Components.Types.CUSTOM, file));
            if (components.isEmpty())
                continue;
            Ref<? extends SSTableReader> ref = sstable.tryRef();
            if (ref == null)
                continue;
            try
            {
                try
                {
                    if (!listed.isEmpty())
                        sstable.unregisterComponents(listed, cfs.getTracker());
                }
                catch (Throwable t)
                {
                    JVMStabilityInspector.inspectThrowable(t);
                    logger.warn("[{}.{}.{}] Failed to unregister the Apache Cassandra SAI components of an index " +
                                "of the same name from {}. Deleting their files.",
                                cfs.getKeyspaceName(), cfs.name, indexName, sstable.descriptor, t);
                }
                deleteFiles(sstable, components);
                String markerName = ApacheOnDiskFormat.fileNameFormat(IndexComponentType.COLUMN_COMPLETION_MARKER,
                                                                      indexName, 0);
                File marker = sstable.descriptor.fileFor(new Component(SSTableFormat.Components.Types.CUSTOM,
                                                                       markerName));
                if (marker.exists())
                {
                    discarded = false;
                    logger.error("[{}.{}.{}] Could not delete {}, the completion marker of the Apache Cassandra SAI " +
                                 "components of an index of the same name",
                                 cfs.getKeyspaceName(), cfs.name, indexName, marker);
                }
                else
                {
                    logger.info("[{}.{}.{}] Discarded the Apache Cassandra SAI components of an index of the same name on {}",
                                cfs.getKeyspaceName(), cfs.name, indexName, sstable.descriptor);
                }
            }
            finally
            {
                ref.release();
            }
        }
        return discarded;
    }

    private static Set<Component> apacheIndexComponents(SSTableReader sstable, String indexName)
    {
        String prefix = Version.APACHE_COMPONENT_PREFIX + indexName + Version.SAI_SEPARATOR;
        Set<Component> components = new HashSet<>();
        for (Component component : sstable.components())
        {
            if (component.name.startsWith(prefix))
                components.add(component);
        }
        return components;
    }

    /**
     * Deletes the files of the provided (unregistered) components of the provided dropped index of the provided SSTable
     * under its stream/rebuild reservation, now if possible, or once no stream or rebuild holds it. Not once an index
     * of the same name has been created: it has discarded them (see {@link StorageAttachedIndex#onAddedToExistingTable}),
     * and in storage_compatibility_mode CASSANDRA_5 it writes its own files under the same names.
     */
    static void deleteFilesWhenNotStreamed(SSTableReader sstable, String indexName, Set<Component> components)
    {
        sstable.streamRebuildState().runWhenReserved(ScheduledExecutors.optionalTasks, () -> {
            synchronized (StorageAttachedIndex.SAME_NAME_FILES_LOCK)
            {
                if (!StorageAttachedIndex.hasStorageAttachedIndexNamed(sstable.metadata(), indexName))
                    deleteFiles(sstable, components);
            }
        });
    }

    private static void deleteFiles(SSTableReader sstable, Set<Component> components)
    {
        for (Component component : components)
        {
            try
            {
                File file = sstable.descriptor.fileFor(component);
                file.deleteIfExists();
                StorageProvider.instance.invalidateFileSystemCache(file);
            }
            catch (FSError e)
            {
                logger.warn("Could not delete the Apache Cassandra SAI component {} of {}", component.name, sstable.descriptor, e);
            }
        }
    }

    private static Set<Component> apacheComponents(SSTableReader sstable)
    {
        Set<Component> components = new HashSet<>();
        for (Component component : sstable.components())
        {
            if (Version.isApacheComponentFileName(component.name))
                components.add(component);
        }
        return components;
    }

    private String logMessage(String message)
    {
        return String.format("[%s.%s.*] %s", baseCfs.getKeyspaceName(), baseCfs.name, message);
    }

    public void validateComponents(SSTableReader sstable, boolean validateChecksum) throws CorruptIndexException
    {
        IndexDescriptor indexDescriptor = descriptorFor(sstable);
        if (!indexDescriptor.perSSTableComponents().isValid(validateChecksum))
            throw new CorruptIndexException("Failed validation of per-SSTable components", sstable.getFilename());

        for (StorageAttachedIndex index : indices)
        {
            IndexContext ctx = index.getIndexContext();
            if (!indexDescriptor.perIndexComponents(ctx).isValid(validateChecksum))
                throw new CorruptIndexException("Failed validation of per-column components for " + ctx, sstable.getFilename());
        }
    }

    /**
     * A vector index doesn't support splitting a flush into several SSTables: the memtable index builds its on-disk
     * graph once, for the whole memtable (CASSANDRA-19661).
     */
    @Override
    public boolean supportsL0Shards()
    {
        for (StorageAttachedIndex index : indices)
        {
            if (index.getIndexContext().isVector())
                return false;
        }
        return true;
    }

    @Override
    public boolean validateSSTableAttachedIndexes(Collection<SSTableReader> sstables, boolean throwOnIncomplete, boolean validateChecksum)
    {
        boolean complete = true;

        for (SSTableReader sstable : sstables)
        {
            logger.debug("Validating {} SAI indices for {}", indices.size(), sstable.getFilename());
            if (indices.isEmpty())
            {
                logger.debug("No SAI indices to validate for {}", sstable.getFilename());
                return true;
            }
            
            // For validation, we need to load a fresh descriptor to ensure we see the current state of files
            IndexDescriptor indexDescriptor = IndexDescriptor.load(sstable, contexts());
            IndexComponents.ForRead perSSTableComponents = indexDescriptor.perSSTableComponents();

            logger.debug("Per-SSTable components complete: {}", indexDescriptor.perSSTableComponents().isComplete());
            if (indexDescriptor.perSSTableComponents().isComplete())
            {
                perSSTableComponents.validateComponents(sstable, baseCfs.getTracker(), validateChecksum, true);

                for (StorageAttachedIndex index : indices)
                {
                    IndexComponents.ForRead perIndexComponents = indexDescriptor.perIndexComponents(index.getIndexContext());

                    logger.debug("Per-index components complete for {}: {}", index.getIndexContext().getIndexName(), perIndexComponents.isComplete());
                    if (perIndexComponents.isComplete())
                        perIndexComponents.validateComponents(sstable, baseCfs.getTracker(), validateChecksum, true);
                    else if (throwOnIncomplete)
                        throw new IllegalStateException(indexDescriptor.logMessage("Incomplete per-column index build for SSTable " + sstable.descriptor));
                    else
                        complete = false;
                }
            }
            else if (throwOnIncomplete)
            {
                throw new IllegalStateException(indexDescriptor.logMessage("Incomplete per-SSTable index build" + sstable.descriptor));
            }
            else
            {
                complete = false;
            }
        }

        return complete;
    }

    /**
     * open index files by checking number of {@link SSTableContext} and {@link SSTableIndex},
     * so transient open files during validation and files that are still open for in-flight requests will not be tracked.
     *
     * @return total number of open files for all {@link StorageAttachedIndex}es.
     */
    public int openIndexFiles()
    {
        return contextManager.openFiles() + indices.stream().mapToInt(index -> index.getIndexContext().openPerIndexFiles()).sum();
    }

    /**
     * @return total disk usage of all per-sstable index files
     */
    public long diskUsage()
    {
        return contextManager.diskUsage();
    }

    /**
     * @return count of indexes building
     */
    public int totalIndexBuildsInProgress()
    {
        return (int) indices.stream().filter(i -> baseCfs.indexManager.isIndexBuilding(i.getIndexMetadata().name)).count();
    }

    /**
     * @return count of queryable indexes
     */
    public int totalQueryableIndexCount()
    {
        return (int) indices.stream().filter(i -> baseCfs.indexManager.isIndexQueryable(i)).count();
    }

    /**
     * @return count of indexes
     */
    public int totalIndexCount()
    {
        return indices.size();
    }

    /**
     * @return total disk usage of all per-sstable index files and per-column index files
     */
    public long totalDiskUsage()
    {
        // Note that this only account the "active" files. That is, if we have old versions/generations or incomplete
        // build still on disk, those won't be counted. Counting only "live" data here is consistent with the fact
        // that `TableStateMetrics.diskUsagePercentageOfBaseTable` compare the number obtain from this to the base
        // table "live" disk space use. But there is certainly a small risk for being misleading, and where base
        // tables expose both a "liveDiskSpaceUsed" and "totalDiskSpaceUsed", SAI only exposes "diskUsageBytes", which
        // has we just mentioned is the "live" usage. Might be worth improving at some point.
        return diskUsage() + indices.stream().flatMap(i -> i.getIndexContext().getView().getIndexes().stream())
                                    .mapToLong(SSTableIndex::sizeOfPerColumnComponents).sum();
    }

    public TableMetadata metadata()
    {
        return baseCfs.metadata();
    }

    // Needed by CNDB
    public TableQueryMetrics queryMetrics()
    {
        return queryMetrics;
    }

    // Needed by CNDB
    public Optional<TableStateMetrics> stateMetrics()
    {
        return stateMetrics;
    }

    public ColumnFamilyStore table()
    {
        return baseCfs;
    }

    @VisibleForTesting
    public SSTableContextManager sstableContextManager()
    {
        return contextManager;
    }

    /**
     * Returns the {@link IndexDescriptor} for the given {@link SSTableReader} (which must belong to the base table
     * of this group).
     * Note that this always return a non-null value, since all sstables must be indexed, but that descriptor could
     * be "empty" if the sstable has never had an index built yet.
     */
    public IndexDescriptor descriptorFor(SSTableReader sstable)
    {
        return contextManager.getOrLoadIndexDescriptor(sstable, indices);
    }

    /** @return the descriptor cached for the SSTable, if any, without loading one */
    @Nullable
    IndexDescriptor cachedDescriptorFor(SSTableReader sstable)
    {
        return contextManager.trackedIndexDescriptor(sstable);
    }

    /** Forgets the per-index components of that name of the descriptors cached for the SSTables of the table. */
    void forgetCachedComponentsOfName(String indexName)
    {
        contextManager.forgetPerIndexComponentsOfName(indexName);
    }

    /**
     * simulate index loading on restart with index file validation
     */
    @VisibleForTesting
    public void unsafeReload()
    {
        contextManager.clear();
        onSSTableChanged(baseCfs.getLiveSSTables(), Collections.emptySet(), indices, false);
        onSSTableChanged(Collections.emptySet(), baseCfs.getLiveSSTables(), indices, true);
    }

    /**
     * Simulate the index going through a restart of node
     */
    @VisibleForTesting
    public void reset()
    {
        contextManager.clear();
        indices.forEach(index -> index.makeIndexNonQueryable());
        onSSTableChanged(baseCfs.getLiveSSTables(), Collections.emptySet(), indices, false);
    }

    private Set<IndexContext> contexts()
    {
        Set<IndexContext> contexts = Sets.newHashSetWithExpectedSize(indices.size());
        for (StorageAttachedIndex index : indices)
            contexts.add(index.getIndexContext());
        return contexts;
    }

    /**
     * @return the version of the SAI components of new SSTables of the provided table (see
     * {@link Version#forTable(TableMetadata, Collection, Supplier)}), for its indexes and those of its SAI index group
     */
    public static Version versionForNewSSTables(ColumnFamilyStore cfs)
    {
        StorageAttachedIndexGroup group = getIndexGroup(cfs);
        Set<StorageAttachedIndex> indexes = group == null ? Collections.emptySet() : group.getIndexes();
        return Version.current(cfs.keyspace.getName()).forTable(cfs.metadata(), indexes, () -> sstableVersions(cfs, group));
    }

    /**
     * @return the SAI version last decided for the table (see {@link #currentVersion})
     */
    Version version()
    {
        return version;
    }

    /**
     * @return the SAI version of the table for its current indexes (see {@link #currentVersion(Collection)})
     */
    public Version currentVersion()
    {
        return currentVersion(getIndexes());
    }

    /**
     * Decides the SAI version of the table for the provided indexes from the version selected for its keyspace (see
     * {@link Version#forTable}), and records it as the table's version. Memtables created afterwards take the recorded
     * version, while existing memtables keep theirs.
     *
     * @param indexes the indexes written, which a concurrent CREATE or DROP INDEX can't change
     * @return the SAI version of the table for a new memtable or a new write
     */
    public Version currentVersion(Collection<StorageAttachedIndex> indexes)
    {
        TableMetadata table = baseCfs.metadata();
        synchronized (versionLock)
        {
            Version selected = Version.current(table.keyspace);
            Version decided = selected.forTable(table, indexes, () -> sstableVersions(baseCfs, this));
            if (!decided.equals(version))
            {
                if (decided.equals(selected))
                    logger.info("Table {} now uses SAI on-disk format version {}", table, decided);
                else
                    logger.info("Table {} now uses SAI on-disk format version {} instead of the configured {}, " +
                                "which can't write its {}; {} is the newest version {}",
                                table, decided, selected, selected.firstUnwritableIndex(table, indexes), decided,
                                decided.onOrAfter(Version.LATEST) ? "this release writes" : "of its existing SAI components");
                version = decided;
            }
            return decided;
        }
    }

    /**
     * @return the SAI version of the memtable indexes of the provided memtable, the same for all of them but those of
     * an index added after it was recorded that it can't write (see {@link IndexContext#initializeMemtableIndex})
     */
    public Version memtableVersion(Memtable memtable)
    {
        return memtableVersions.computeIfAbsent(memtable, m -> currentVersion());
    }

    /**
     * @return the SAI versions of the complete per-SSTable components of the finished SSTables of the provided table, read
     * without adding SSTables to the descriptors tracked by the group
     */
    private static List<Version> sstableVersions(ColumnFamilyStore cfs, @Nullable StorageAttachedIndexGroup group)
    {
        List<Version> versions = new ArrayList<>();
        for (SSTableReader sstable : cfs.getSSTables(SSTableSet.CANONICAL))
        {
            IndexDescriptor tracked = group == null ? null : group.contextManager.trackedIndexDescriptor(sstable);
            IndexDescriptor descriptor = tracked != null && tracked.perSSTableComponents().isComplete()
                                         ? tracked
                                         : IndexDescriptor.load(sstable, Collections.emptySet());
            IndexComponents.ForRead components = descriptor.perSSTableComponents();
            // Apache Cassandra's format can have any index, and a build that doesn't write it replaces its components
            if (components.isComplete() && !components.version().isApache())
                versions.add(components.version());
        }
        return versions;
    }

    /**
     * @return the minimum version of the complete per-sstable index components of the sstables of this group,
     * or {@code null} if there are none.
     */
    @Nullable
    public Version getMinVersion()
    {
        Version minVersion = null;
        for (Version sstableVersion : sstableVersions(baseCfs, this))
        {
            if (minVersion == null || sstableVersion.compareTo(minVersion) < 0)
                minVersion = sstableVersion;
        }
        return minVersion;
    }
}
