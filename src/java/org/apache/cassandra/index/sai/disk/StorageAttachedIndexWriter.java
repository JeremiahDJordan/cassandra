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
package org.apache.cassandra.index.sai.disk;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.base.Preconditions;
import com.google.common.base.Stopwatch;
import com.google.common.collect.Sets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.OnDiskFormat;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.MemtableIndexWriter;
import org.apache.cassandra.index.sai.disk.v1.SSTableIndexWriter;
import org.apache.cassandra.index.sai.memory.RowMapping;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableWriter;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * Writes all on-disk index structures attached to a given SSTable.
 */
public class StorageAttachedIndexWriter implements SSTableFlushObserver
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    private static final LifecycleNewTracker REBUILD_TRACKER = new LifecycleNewTracker()
    {
        @Override
        public void trackNew(SSTable table)
        {
        }

        @Override
        public void untrackNew(SSTable table)
        {
        }

        @Override
        public OperationType opType()
        {
            return OperationType.INDEX_BUILD;
        }
    };

    private final IndexDescriptor indexDescriptor;
    private final TableMetadata tableMetadata;
    private final Version version;
    private final PrimaryKey.Factory primaryKeyFactory;
    private final Collection<StorageAttachedIndex> indices;
    private final List<PerIndexWriter> perIndexWriters;
    private final PerSSTableWriter perSSTableWriter;
    private final Stopwatch stopwatch = Stopwatch.createUnstarted();
    private final RowMapping rowMapping;
    private final OperationType opType;
    private final long keyCount;
    private final TableMetrics tableMetrics;
    private final Collection<StorageAttachedIndex> nonQueryableOnAbort;
    // Apache Cassandra's row ids leave out rows without live data
    private final boolean skipRowsWithoutLiveData;
    private final boolean hasClustering;
    private final ClusteringComparator comparator;
    private final ByteComparable.Version rowMappingVersion;
    @Nullable
    private final PrimaryKeyMap existingRowIds;
    // null unless a compaction copies terms from the segments it reads
    @Nullable
    private final CompactedRows compactedRows;
    private final long nowInSeconds = FBUtilities.nowInSeconds();

    private DecoratedKey currentKey;
    private byte[] pendingClusteringPath;
    private int pendingClusteringOffset;
    private int pendingClusteringLength;
    private boolean tokenOffsetWriterCompleted = false;
    private boolean aborted = false;

    private long sstableRowId = 0;
    private long totalTimeSpent = 0;

    public StorageAttachedIndexWriter(IndexDescriptor indexDescriptor,
                                      TableMetadata tableMetadata,
                                      Collection<StorageAttachedIndex> indices,
                                      LifecycleNewTracker lifecycleNewTracker,
                                      long keyCount,
                                      TableMetrics tableMetrics) throws IOException
    {
        this(indexDescriptor, tableMetadata, indices, lifecycleNewTracker, keyCount, false, tableMetrics);
    }

    public StorageAttachedIndexWriter(IndexDescriptor indexDescriptor,
                                      TableMetadata tableMetadata,
                                      Collection<StorageAttachedIndex> indices,
                                      LifecycleNewTracker lifecycleNewTracker,
                                      long keyCount,
                                      boolean perIndexComponentsOnly,
                                      TableMetrics tableMetrics) throws IOException
    {
        this(indexDescriptor, tableMetadata, indices, indices, lifecycleNewTracker, keyCount, perIndexComponentsOnly, null, tableMetrics);
    }

    /**
     * @param nonQueryableOnAbort the indexes to make non-queryable if the write is aborted because of an index error
     *                            (see {@link #abort(Throwable, boolean)}), usually all the indexes written
     * @param existingRowIds the primary key map of the existing per-SSTable components that per-index components only
     *                       are written for, to take the row IDs from, or null to number the rows as they come
     */
    public StorageAttachedIndexWriter(IndexDescriptor indexDescriptor,
                                      TableMetadata tableMetadata,
                                      Collection<StorageAttachedIndex> indices,
                                      Collection<StorageAttachedIndex> nonQueryableOnAbort,
                                      LifecycleNewTracker lifecycleNewTracker,
                                      long keyCount,
                                      boolean perIndexComponentsOnly,
                                      @Nullable PrimaryKeyMap existingRowIds,
                                      TableMetrics tableMetrics) throws IOException
    {
        assert existingRowIds == null || perIndexComponentsOnly;
        this.nonQueryableOnAbort = nonQueryableOnAbort;
        this.existingRowIds = existingRowIds;
        // The version of the existing per-sstable components, if any, or that of new components (see
        // IndexDescriptor#versionForNewComponents).
        this.version = indexDescriptor.versionForNewComponents();
        OnDiskFormat onDiskFormat = version.onDiskFormat();
        this.skipRowsWithoutLiveData = version.isApache();
        this.hasClustering = tableMetadata.hasClustering();
        this.comparator = tableMetadata.comparator;
        this.indexDescriptor = indexDescriptor;
        this.tableMetadata = tableMetadata;
        this.primaryKeyFactory = onDiskFormat.newPrimaryKeyFactory(tableMetadata.comparator);
        this.indices = indices;
        this.opType = lifecycleNewTracker.opType();
        this.keyCount = keyCount;
        this.rowMappingVersion = version.byteComparableVersionFor(IndexComponentType.CLUSTERING_KEY_BLOCKS,
                                                                  indexDescriptor.descriptor.version);
        RowMapping candidateRowMapping = RowMapping.create(opType, primaryKeyFactory, rowMappingVersion);
        List<PerIndexWriter> writers = new ArrayList<>(indices.size());
        boolean hasMemtableIndexWriter = false;
        for (StorageAttachedIndex i : indices)
        {
            PerIndexWriter writer = onDiskFormat.newPerIndexWriter(i,
                                                                   indexDescriptor,
                                                                   lifecycleNewTracker,
                                                                   candidateRowMapping,
                                                                   keyCount);
            if (writer != null) // a null here means the column had no data to flush
            {
                writers.add(writer);
                if (writer instanceof MemtableIndexWriter)
                    hasMemtableIndexWriter = true;
            }
        }
        this.perIndexWriters = writers;
        this.rowMapping = hasMemtableIndexWriter ? candidateRowMapping : RowMapping.DUMMY;

        // If the SSTable components are already being built by another index build then we don't want
        // to build them again so use a NO-OP writer
        this.perSSTableWriter = perIndexComponentsOnly
                                ? PerSSTableWriter.NONE
                                : onDiskFormat.newPerSSTableWriter(indexDescriptor);
        this.tableMetrics = tableMetrics;

        this.compactedRows = CompactedRows.create(lifecycleNewTracker);
        if (compactedRows != null)
        {
            try
            {
                for (PerIndexWriter writer : writers)
                {
                    if (writer instanceof SSTableIndexWriter)
                        ((SSTableIndexWriter) writer).copyFrom(compactedRows);
                }
            }
            catch (Throwable t)
            {
                for (PerIndexWriter writer : writers)
                {
                    try
                    {
                        writer.abort(t);
                    }
                    catch (Throwable suppressed)
                    {
                        t.addSuppressed(suppressed);
                    }
                }
                FileUtils.closeQuietly(compactedRows);
                perSSTableWriter.abort(t);
                throw t;
            }
        }
    }

    public long rowCount()
    {
        return existingRowIds == null ? sstableRowId : existingRowIds.count();
    }

    @Override
    public void begin()
    {
        logger.trace(indexDescriptor.logMessage("Starting partition iteration for storage attached index flush for SSTable {}..."), indexDescriptor.descriptor);
        stopwatch.start();
    }

    @Override
    public void startPartition(DecoratedKey key, long position, long keyPositionForSASI)
    {
        if (aborted) return;

        currentKey = key;

        try
        {
            perSSTableWriter.startPartition(key, position);
        }
        catch (Throwable t)
        {
            logger.error(indexDescriptor.logMessage("Failed to record a partition start during an index build"), t);
            abort(t, true);
            // fail compaction task or index build task if SAI failed
            throw Throwables.unchecked(t);
        }
    }

    @Override
    public void partitionLevelDeletion(DeletionTime deletionTime)
    {
        if (aborted || deletionTime.isLive())
            return;
        perSSTableWriter.recordCoveringDeletion();
    }

    @Override
    public void rangeTombstone()
    {
        if (aborted)
            return;
        perSSTableWriter.recordCoveringDeletion();
    }

    @Override
    public void nextUnfilteredCluster(Unfiltered unfiltered)
    {
        if (aborted) return;

        if (!unfiltered.isRow())
        {
            perSSTableWriter.recordCoveringDeletion();
            return;
        }

        Row row = (Row) unfiltered;
        if (skipRowsWithoutLiveData && !row.hasLiveData(nowInSeconds, false))
            return;

        try
        {
            addRow(row);
        }
        catch (Throwable t)
        {
            logFailure("Failed to record a row during an index build", t);
            abort(t, true);
            // fail compaction task or index build task if SAI failed
            throw Throwables.unchecked(t);
        }
    }

    /**
     * @return the version of the components this writer writes
     */
    public Version version()
    {
        return version;
    }

    @Override
    public boolean requiresDataFilePosition()
    {
        return Version.AA.equals(version);
    }

    /**
     * Flushes of memtable indexes only need the primary keys of the rows written, to map them to row ids.
     */
    @Override
    public boolean acceptsPrimaryKeyOnlyNotifications()
    {
        if (opType != OperationType.FLUSH)
            return false;

        for (PerIndexWriter w : perIndexWriters)
        {
            if (!(w instanceof MemtableIndexWriter))
                return false;
        }
        return true;
    }

    @Override
    public boolean acceptsEncodedClusteringPath()
    {
        return rowMappingVersion == TrieBackedPartition.BYTE_COMPARABLE_VERSION
               && perSSTableWriter.supportsEncodedClusteringPath();
    }

    @Override
    public void addPrimaryKey(DecoratedKey key, Clustering<?> clustering)
    {
        if (aborted) return;

        try
        {
            long now = Clock.Global.nanoTime();
            PrimaryKey primaryKey = primaryKeyFactory.create(key, clustering);
            perSSTableWriter.nextRow(primaryKey);
            rowMapping.add(primaryKey, sstableRowId++);
            totalTimeSpent += (Clock.Global.nanoTime() - now);
        }
        catch (Throwable t)
        {
            logger.error(indexDescriptor.logMessage("Failed to record a primary key during an index build"), t);
            abort(t, true);
            // fail compaction task or index build task if SAI failed
            throw Throwables.unchecked(t);
        }
    }

    @Override
    public void addPrimaryKey(DecoratedKey key, byte[] clusteringPath, int offset, int length)
    {
        if (aborted) return;

        if (!hasClustering)
        {
            addPrimaryKey(key, Clustering.EMPTY);
            return;
        }
        if (!acceptsEncodedClusteringPath())
        {
            addPrimaryKey(key, TrieBackedPartition.clusteringFromPath(comparator, clusteringPath, offset, offset + length));
            return;
        }

        try
        {
            long now = Clock.Global.nanoTime();
            perSSTableWriter.nextRow(key, clusteringPath, offset, length);
            rowMapping.add(key, clusteringPath, offset, length, sstableRowId++);
            totalTimeSpent += (Clock.Global.nanoTime() - now);
        }
        catch (Throwable t)
        {
            logger.error(indexDescriptor.logMessage("Failed to record a primary key during an index build"), t);
            abort(t, true);
            // fail compaction task or index build task if SAI failed
            throw Throwables.unchecked(t);
        }
    }

    @Override
    public void nextRow(Row row, byte[] clusteringPath, int offset, int length)
    {
        if (hasClustering && acceptsEncodedClusteringPath())
        {
            pendingClusteringPath = clusteringPath;
            pendingClusteringOffset = offset;
            pendingClusteringLength = length;
            try
            {
                if (row.isStatic() && !row.isEmpty())
                    staticRow(row);
                else
                    nextUnfilteredCluster(row);
            }
            finally
            {
                pendingClusteringPath = null;
            }
        }
        else
        {
            if (row.isStatic() && !row.isEmpty())
                staticRow(row);
            else
                nextUnfilteredCluster(row);
        }
    }

    @Override
    public void staticRow(Row staticRow)
    {
        if (aborted) return;

        if (staticRow.isEmpty())
            return;
        // Rows aren't indexed once they have expired, whether or not the existing components number them
        if (existingRowIds != null && !staticRow.hasLiveData(nowInSeconds, false))
            return;

        try
        {
            addRow(staticRow);
        }
        catch (Throwable t)
        {
            logger.error(indexDescriptor.logMessage("Failed to record a static row during an index build"), t);
            abort(t, true);
            // fail compaction task or index build task if SAI failed
            throw Throwables.unchecked(t);
        }
    }

    @Override
    public void onSSTableWriterSwitched()
    {
        if (aborted) return;

        try
        {
            long start = Clock.Global.nanoTime();
            for (PerIndexWriter w : perIndexWriters)
            {
                w.onSSTableWriterSwitched(stopwatch);
            }
            FileUtils.closeQuietly(compactedRows);
            totalTimeSpent += (Clock.Global.nanoTime() - start);
        }
        catch (Throwable t)
        {
            logFailure("Failed to flush segment on sstable writer switched", t);
            abort(t, true);
            // fail compaction task or index build task if SAI failed
            throw Throwables.unchecked(t);
        }
    }

    @Override
    public void complete(SSTable sstable)
    {
        long startComplete = Clock.Global.nanoTime();
        try
        {
            if (aborted) return;

            long start = stopwatch.elapsed(TimeUnit.MILLISECONDS);

            logger.trace(indexDescriptor.logMessage("Completed partition iteration for index flush for SSTable {}. Elapsed time: {} ms"),
                         indexDescriptor.descriptor,
                         start);

            try
            {
                perSSTableWriter.complete(stopwatch);
                tokenOffsetWriterCompleted = true;
                long elapsed = stopwatch.elapsed(TimeUnit.MILLISECONDS);
                logger.trace(indexDescriptor.logMessage("Completed per-SSTable write for SSTable {}. Duration: {} ms. Total elapsed time: {} ms."),
                             indexDescriptor.descriptor,
                             elapsed - start,
                             elapsed);

                start = elapsed;

                rowMapping.complete();

                for (PerIndexWriter perIndexWriter : perIndexWriters)
                    perIndexWriter.complete(stopwatch);

                rebuildFailedMerges(sstable);

                // The handling of components of new sstables is a tad backward: instead of registering the
                // components as we write them, all the components are collected beforehand in `SSTableWriter#create`,
                // at the version current then. Some of them may not be written (an index with nothing indexed for
                // this sstable only keeps its completion marker), and the version written can differ if a version
                // selector changed it in between, so the SAI components are made those written.
                // Note: for index build/rebuild on existing sstable, `SSTableWriter#create` is not used, and instead
                // we do only register components written (see `StorageAttachedIndexBuilder#completeSSTable`).
                if (opType != OperationType.INDEX_BUILD)
                    registerWrittenComponents(sstable);

                elapsed = stopwatch.elapsed(TimeUnit.MILLISECONDS);
                logger.trace(indexDescriptor.logMessage("Completed per-index writes for SSTable {}. Duration: {} ms. Total elapsed time: {} ms."),
                             indexDescriptor.descriptor,
                             elapsed - start,
                             elapsed);
            }
            catch (Throwable t)
            {
                logFailure("Failed to complete an index build", t);
                abort(t, true);
                // fail compaction task or index build task if SAI failed
                throw Throwables.unchecked(t);
            }
        }
        finally
        {
            FileUtils.closeQuietly(compactedRows);
            totalTimeSpent += (Clock.Global.nanoTime() - startComplete);
            tableMetrics.updateStorageAttachedIndexWritingTime(totalTimeSpent, opType);
        }
    }

    private void rebuildFailedMerges(SSTable sstable) throws IOException
    {
        List<StorageAttachedIndex> toRebuild = null;
        for (int i = 0; i < perIndexWriters.size(); i++)
        {
            PerIndexWriter writer = perIndexWriters.get(i);
            if (writer instanceof SSTableIndexWriter && ((SSTableIndexWriter) writer).needsRowRebuild())
            {
                if (toRebuild == null)
                    toRebuild = new ArrayList<>();
                StorageAttachedIndex index = findIndex(writer.indexContext());
                if (index != null)
                    toRebuild.add(index);
            }
        }
        if (toRebuild == null || toRebuild.isEmpty())
            return;

        Set<Component> baseComponents = new HashSet<>();
        for (Component component : sstable.components())
        {
            if (!(component.type == SSTableFormat.Components.Types.CUSTOM && component.name.startsWith(Version.SAI_DESCRIPTOR)))
                baseComponents.add(component);
        }

        SSTableReader reader = SSTableReader.open(null, sstable.descriptor, baseComponents, sstable.metadataRef(), false, true);
        try
        {
            StorageAttachedIndexWriter rebuildWriter = new StorageAttachedIndexWriter(indexDescriptor,
                                                                                      tableMetadata,
                                                                                      toRebuild,
                                                                                      Collections.emptySet(),
                                                                                      REBUILD_TRACKER,
                                                                                      keyCount,
                                                                                      true,
                                                                                      null,
                                                                                      tableMetrics);
            try
            {
                rebuildWriter.begin();
                if (reader instanceof TrieTableReader)
                {
                    ((TrieTableReader) reader).scanRowsForIndexBuild(tableMetadata, new TrieTableReader.IndexBuildConsumer()
                    {
                        @Override
                        public void startPartition(DecoratedKey key, long position)
                        {
                            if (compactedRows != null)
                                compactedRows.throwIfStopRequested();
                            rebuildWriter.startPartition(key, 0L, 0L);
                        }

                        @Override
                        public void row(Row row)
                        {
                            TrieTableWriter.notifyRow(rebuildWriter, row);
                        }

                        @Override
                        public void row(Row row, byte[] clusteringPath, int offset, int length)
                        {
                            rebuildWriter.nextRow(row, clusteringPath, offset, length);
                        }
                    });
                }
                else
                {
                    try (RandomAccessReader dataFile = reader.openDataReaderForScan())
                    {
                        StorageAttachedIndexBuilder.scanPartitions(reader, dataFile, rebuildWriter, false, 1024, () -> {
                            if (compactedRows != null)
                                compactedRows.throwIfStopRequested();
                            return true;
                        }, bytes -> {});
                    }
                }
                Preconditions.checkState(rebuildWriter.rowCount() == sstableRowId,
                                         "Rebuilt index row count %s does not match compacted row count %s for %s",
                                         rebuildWriter.rowCount(), sstableRowId, sstable.descriptor);
                rebuildWriter.complete(reader);
            }
            catch (Throwable t)
            {
                rebuildWriter.abort(t, false);
                throw t;
            }

            for (PerIndexWriter rebuilt : rebuildWriter.perIndexWriters)
            {
                for (int i = 0; i < perIndexWriters.size(); i++)
                {
                    if (perIndexWriters.get(i).indexContext() == rebuilt.indexContext())
                    {
                        perIndexWriters.set(i, rebuilt);
                        break;
                    }
                }
            }
        }
        finally
        {
            reader.selfRef().release();
        }
    }

    @Nullable
    private StorageAttachedIndex findIndex(IndexContext context)
    {
        for (StorageAttachedIndex index : indices)
        {
            if (index.getIndexContext() == context)
                return index;
        }
        return null;
    }

    private void registerWrittenComponents(SSTable sstable)
    {
        IndexComponents.ForRead perSSTableComponents = indexDescriptor.perSSTableComponents();
        // Apache Cassandra's format writes a PartitionToSize component for skinny tables that the TOC doesn't list
        Set<IndexComponentType> listed = perSSTableComponents.onDiskFormat().perSSTableComponentTypes(hasClustering);
        Set<Component> written = new HashSet<>();
        for (IndexComponent component : perSSTableComponents.all())
        {
            if (listed.contains(component.componentType()))
                written.add(component.asCustomComponent());
        }
        for (PerIndexWriter perIndexWriter : perIndexWriters)
            written.addAll(perIndexWriter.writtenComponents().allAsCustomComponents());

        Set<Component> registered = sstable.components()
                                           .stream()
                                           .filter(c -> c.type == SSTableFormat.Components.Types.CUSTOM && c.name.startsWith(Version.SAI_DESCRIPTOR))
                                           .collect(Collectors.toSet());
        Set<Component> toRemove = Sets.difference(registered, written);
        Set<Component> toAdd = Sets.difference(written, registered);
        if (logger.isTraceEnabled())
        {
            logger.trace(indexDescriptor.logMessage("Removing components {} not written and adding written components {} to TOC of SSTable {}"),
                         toRemove,
                         toAdd,
                         indexDescriptor.descriptor);
        }

        // During flush, this happens as we finalize the sstable and before its size is tracked, so not passing a
        // tracker is correct and intended (there is nothing to update in the tracker).
        if (!toRemove.isEmpty())
            sstable.unregisterComponents(toRemove, null);
        sstable.registerComponents(toAdd, null);
    }

    /**
     * Aborts all column index writers and, only if they have not yet completed, SSTable-level component writers.
     *
     * @param accumulator the initial exception thrown from the failed writer
     */
    @Override
    public void abort(Throwable accumulator)
    {
        abort(accumulator, false);
    }

    /**
     *
     * @param accumulator original cause of the abort
     * @param fromIndex true if the cause of the abort was the index itself, false otherwise
     */
    public void abort(Throwable accumulator, boolean fromIndex)
    {
        if (aborted)
            return;

        // Mark the write aborted, so we can short-circuit any further operations on the component writers.
        aborted = true;

        // For non-compaction and non-flush, make any indexes involved in this transaction non-queryable,
        // as they will likely not match the backing table.
        // For compaction and flush: the task should be aborted and new sstables will not be added to tracker.
        // We do not want to mark the index as non-queryable on compaction and flush because otherwise
        // the index status would be propagated to the other nodes and that would make querying the index impossible
        // also on the other nodes. If the problem with compaction or flush repeats, then it is better to fail
        // on this node only and let the rest of the cluster operate normally.
        // The others that copy terms leave their input and its indexes as they are too.
        if (fromIndex && compactedRows == null && opType != OperationType.COMPACTION && opType != OperationType.FLUSH)
            nonQueryableOnAbort.forEach(StorageAttachedIndex::makeIndexNonQueryable);

        for (PerIndexWriter perIndexWriter : perIndexWriters)
        {
            try
            {
                perIndexWriter.abort(accumulator);
            }
            catch (Throwable t)
            {
                if (accumulator != null)
                {
                    accumulator.addSuppressed(t);
                }
            }
        }

        if (compactedRows != null)
        {
            // one of the segments may be damaged
            if (fromIndex && !(accumulator instanceof CompactionInterruptedException))
            {
                for (StorageAttachedIndex index : indices)
                    index.getIndexContext().onMergeFailure(compactedRows.sstables());
            }
            FileUtils.closeQuietly(compactedRows);
        }

        if (!tokenOffsetWriterCompleted)
        {
            // If the token/offset files have already been written successfully, they can be reused later.
            perSSTableWriter.abort(accumulator);
        }

        // If the abort was from an index error, propagate the error upstream so index builds, compactions, and
        // flushes can handle it correctly.
        if (fromIndex)
            throw Throwables.unchecked(accumulator);
    }

    private void logFailure(String message, Throwable t)
    {
        if (t instanceof CompactionInterruptedException)
            logger.debug(indexDescriptor.logMessage(message), t);
        else
            logger.error(indexDescriptor.logMessage(message), t);
    }

    private void addRow(Row row) throws IOException, TrieSpaceExhaustedException
    {
        // we are using System.nanoTime() instead of ApproximateTime.nanoTime() here because
        // it is verify likely that this method takes microsecronds instead of milliseconds
        // and ApproximateTime.nanoTime() precision is 2 milliseconds
        long now = Clock.Global.nanoTime();
        PrimaryKey primaryKey = primaryKeyFactory.create(currentKey, row.clustering());
        long rowId = sstableRowId++;
        if (existingRowIds != null)
        {
            // The rows that have expired since the existing components were written have row IDs there
            rowId = existingRowIds.exactRowIdOrInvertedCeiling(primaryKey);
            // a static key matches the first row of its partition, which is a regular row if the static row isn't numbered
            if (rowId >= 0 && row.isStatic()
                && !existingRowIds.primaryKeyFromRowId(rowId).loadDeferred().clustering().equals(Clustering.STATIC_CLUSTERING))
                rowId = -1;
            if (rowId < 0)
                throw new IllegalStateException(indexDescriptor.logMessage(String.format("The per-SSTable index components of %s don't number the row %s. %s",
                                                                                         indexDescriptor.descriptor, primaryKey,
                                                                                         StorageAttachedIndexBuilder.REBUILD_ALL_INDEXES)));
        }
        if (pendingClusteringPath != null)
            perSSTableWriter.nextRow(primaryKey, pendingClusteringPath, pendingClusteringOffset, pendingClusteringLength);
        else
            perSSTableWriter.nextRow(primaryKey);
        rowMapping.add(primaryKey, rowId);

        for (PerIndexWriter w : perIndexWriters)
        {
            w.addRow(primaryKey, row, rowId);
        }

        totalTimeSpent += (Clock.Global.nanoTime() - now);
    }
}
