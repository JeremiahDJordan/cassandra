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

package org.apache.cassandra.db.streaming;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.locks.Lock;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.Uninterruptibles;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.primitives.Ranges;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.ReadCommand.PotentialTxnConflicts;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.StreamingLifecycleTransaction;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.ThrottledUnfilteredIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.db.view.View;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestTimeoutException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableTxnSingleStreamWriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.service.accord.AccordDataStore;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.IAccordService;
import org.apache.cassandra.service.accord.TimeOnlyRequestBookkeeping.LatencyRequestBookkeeping;
import org.apache.cassandra.service.accord.topology.AccordTopology;
import org.apache.cassandra.streaming.IncomingStream;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamReceiver;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Refs;

import static accord.local.durability.DurabilityService.SyncLocal.Self;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static accord.local.durability.DurabilityService.SyncRemote.NoRemote;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.REPAIR_MUTATION_REPAIR_ROWS_PER_BATCH;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

public class CassandraStreamReceiver implements StreamReceiver
{
    private static final Logger logger = LoggerFactory.getLogger(CassandraStreamReceiver.class);

    private static final int MAX_ROWS_PER_BATCH = REPAIR_MUTATION_REPAIR_ROWS_PER_BATCH.getInt();
    private static final long MAX_CONFLICT_RETRY_NANOS = SECONDS.toNanos(1);

    // the operations whose receiver is a replica of the data, or a pending one, and gets the current writes too;
    // REGION_DECOMMISSION doesn't tell whether its receiver does
    private static final Set<StreamOperation> GETS_WRITES_ITSELF = EnumSet.of(StreamOperation.BOOTSTRAP,
                                                                              StreamOperation.REBUILD,
                                                                              StreamOperation.DECOMMISSION,
                                                                              StreamOperation.RELOCATION,
                                                                              StreamOperation.RESTORE_REPLICA_COUNT);

    private final ColumnFamilyStore cfs;
    private final StreamSession session;

    // Transaction tracking new files received
    private final StreamingLifecycleTransaction txn;

    //  holds references to SSTables received
    protected final Collection<SSTableReader> sstables;

    protected volatile boolean receivedEntireSSTable;

    private final List<Range<Token>> ranges;
    // The SSTable-attached indexes when this receiver is created, before its SSTable writers. The flush observers of
    // those writers write the components of these indexes, but not those of an index created later.
    private final Set<Index> sstableAttachedIndexesAtStart;


    public CassandraStreamReceiver(ColumnFamilyStore cfs, StreamSession session, List<Range<Token>> ranges, int totalFiles)
    {
        this.cfs = cfs;
        this.session = session;
        // this is an "offline" transaction, as we currently manually expose the sstables once done;
        // this should be revisited at a later date, so that LifecycleTransaction manages all sstable state changes
        this.txn = new StreamingLifecycleTransaction(cfs.metadata);
        this.ranges = ranges;
        this.sstables = new ArrayList<>(totalFiles);
        this.sstableAttachedIndexesAtStart = cfs.indexManager.listSSTableAttachedIndexes();
    }

    public static CassandraStreamReceiver fromReceiver(StreamReceiver receiver)
    {
        Preconditions.checkArgument(receiver instanceof CassandraStreamReceiver);
        return (CassandraStreamReceiver) receiver;
    }

    private static CassandraIncomingFile getFile(IncomingStream stream)
    {
        Preconditions.checkArgument(stream instanceof CassandraIncomingFile, "Wrong stream type: {}", stream);
        return (CassandraIncomingFile) stream;
    }

    @Override
    public synchronized void received(IncomingStream stream)
    {
        CassandraIncomingFile file = getFile(stream);

        Collection<SSTableReader> finished = null;
        SSTableTxnSingleStreamWriter sstable = (SSTableTxnSingleStreamWriter)file.getSSTable();
        try
        {
            finished = sstable.transferOwnershipTo(txn, cfs.getStorageHandler());
        }
        catch (Throwable t)
        {
            Throwables.maybeFail(sstable.abort(t));
        }
        txn.update(finished);
        sstables.addAll(finished);
        receivedEntireSSTable |= file.isEntireSSTable();
    }

    @Override
    public void discardStream(IncomingStream stream)
    {
        CassandraIncomingFile file = getFile(stream);
        Throwables.maybeFail(file.getSSTable().abort(null));
    }

    @Override
    public synchronized void abort()
    {
        sstables.clear();
        txn.abort();
    }

    private boolean hasViews(ColumnFamilyStore cfs)
    {
        return !Iterables.isEmpty(View.findAll(cfs.metadata.keyspace, cfs.getTableName()));
    }

    private boolean hasCDC(ColumnFamilyStore cfs)
    {
        return DatabaseDescriptor.isCDCEnabled() && cfs.metadata().params.cdc;
    }

    // returns true if it is a cdc table and cdc on repair is enabled.
    private boolean cdcRequiresWriteCommitLog(ColumnFamilyStore cfs)
    {
        return DatabaseDescriptor.isCDCOnRepairEnabled() && hasCDC(cfs);
    }

    /*
     * We have a special path for views and for CDC.
     *
     * For views, since the view requires cleaning up any pre-existing state, we must put all partitions
     * through the same write path as normal mutations. This also ensures any 2is are also updated.
     *
     * For CDC-enabled tables and write path for CDC is enabled, we want to ensure that the mutations are
     * run through the CommitLog, so they can be archived by the CDC process on discard.
     */
    @VisibleForTesting
    boolean requiresWritePath(ColumnFamilyStore cfs)
    {
        return cdcRequiresWriteCommitLog(cfs)
               || cfs.streamToMemtable()
               || (session.streamOperation().requiresViewBuild() && hasViews(cfs) && DatabaseDescriptor.isMaterializedViewsOnRepairEnabled());
    }

    /**
     * The given partition of an sstable holding data with a TTL, with stats that say that it may hold such data. Each
     * partition reports the stats of the whole sstable, whose min TTL counts its data without TTL, so when the sstable
     * also holds such data, a partition reports no data with a TTL, even one holding only data with a TTL, and the
     * memtable it is written to would take it as holding none (see
     * {@link org.apache.cassandra.db.memtable.Memtable#hasExpiringData}). Any TTL is at least 1.
     */
    private static UnfilteredRowIterator withExpiringDataStats(UnfilteredRowIterator partition)
    {
        EncodingStats stats = partition.stats();
        if (stats.minTTL != EncodingStats.NO_STATS.minTTL)
            return partition;

        EncodingStats expiringStats = new EncodingStats(stats.minTimestamp, stats.minLocalDeletionTime, 1);
        return new WrappingUnfilteredRowIterator()
        {
            @Override
            public UnfilteredRowIterator wrapped()
            {
                return partition;
            }

            @Override
            public EncodingStats stats()
            {
                return expiringStats;
            }
        };
    }

    /**
     * @return false if the table was truncated since the session was created; the rest of the data wasn't applied then
     */
    private boolean sendThroughWritePath(ColumnFamilyStore cfs, Collection<SSTableReader> readers)
    {
        boolean writeCDCCommitLog = cdcRequiresWriteCommitLog(cfs);
        ColumnFilter filter = ColumnFilter.all(cfs.metadata());
        for (SSTableReader reader : readers)
        {
            Keyspace ks = Keyspace.open(reader.getKeyspaceName());
            WriteOptions opts = WriteOptions.forStreaming(session.streamOperation(), writeCDCCommitLog);
            boolean hasExpiringData = reader.getMaxTTL() > LivenessInfo.NO_TTL;
            // When doing mutation-based repair we split each partition into smaller batches
            // ({@link Stream MAX_ROWS_PER_BATCH}) to avoid OOMing and generating heap pressure
            try (ISSTableScanner scanner = reader.getScanner();
                 CloseableIterator<UnfilteredRowIterator> throttledPartitions = ThrottledUnfilteredIterator.throttle(scanner, MAX_ROWS_PER_BATCH))
            {
                while (throttledPartitions.hasNext())
                {
                    // MV *can* be applied unsafe if there's no CDC on the CFS as we flush
                    // before transaction is done.
                    //
                    // If the CFS has CDC, however, these updates need to be written to the CommitLog
                    // so they get archived into the cdc_raw folder
                    //
                    // The rows don't go through Accord, like streamed sstables that are added directly, so the check for tables
                    // that use it is skipped
                    UnfilteredRowIterator partition = throttledPartitions.next();
                    if (hasExpiringData)
                        partition = withExpiringDataStats(partition);
                    Mutation mutation = new Mutation(PartitionUpdate.fromIterator(partition, filter), PotentialTxnConflicts.ALLOW);
                    if (!cfs.runUnlessTruncated(session.createdAtNanos(), () -> ks.apply(mutation, opts)))
                        return false;
                }
            }
        }
        return true;
    }

    public synchronized void finishTransaction()
    {
        txn.finish();
    }

    private void awaitEarlierTransactions(Ranges accordRanges)
    {
        IAccordService accordService = AccordService.instance();
        long startedAtNanos = nanoTime();
        long timeoutNanos = DatabaseDescriptor.getAccordRangeSyncPointTimeoutNanos();
        long deadlineNanos = startedAtNanos + timeoutNanos;
        try
        {
            // TODO (expected): use the source bounds for the streams to avoid waiting unnecessarily long
            Timestamp min = maxConflict(accordService, accordRanges, startedAtNanos, deadlineNanos);
            AccordService.getBlocking(accordService.sync("[Stream #" + session.planId() + ']', TxnId.atLeast(min), accordRanges, null, null, Self, NoRemote, UnknownReadable, deadlineNanos - nanoTime(), NANOSECONDS).chain()
                                      , accordRanges, new LatencyRequestBookkeeping(cfs.metric.accordPostStreamRepair.tableOrKeyspaceMetric()), startedAtNanos, deadlineNanos);
        }
        catch (RuntimeException e)
        {
            abort();
            throw new RuntimeException(String.format("Could not add the streamed data of %s.%s, as Accord could not apply the earlier transactions of %s. " +
                                                     "This needs a quorum of the replicas, and this node must have fetched the ranges for Accord ('Completed bootstrap of' in its log), " +
                                                     "within accord.range_syncpoint_timeout. Repair the ranges again once both are the case. " +
                                                     "If the quorum needs a node that has been removed, mark this node as hard removed for Accord first.",
                                                     cfs.getKeyspaceName(), cfs.getTableName(), ranges), e);
        }
    }

    /**
     * Accord asks the replicas only once, with the timeout of a read
     */
    private static Timestamp maxConflict(IAccordService accordService, Ranges ranges, long startedAtNanos, long deadlineNanos)
    {
        while (true)
        {
            try
            {
                return AccordService.getBlocking(accordService.maxConflict(ranges), ranges, new LatencyRequestBookkeeping(null), startedAtNanos, deadlineNanos);
            }
            catch (RequestTimeoutException e)
            {
                if (deadlineNanos - nanoTime() <= MAX_CONFLICT_RETRY_NANOS)
                    throw e;

                logger.debug("Could not get the max conflict of {} yet, trying again", ranges, e);
                Uninterruptibles.sleepUninterruptibly(MAX_CONFLICT_RETRY_NANOS, NANOSECONDS);
            }
        }
    }

    @Override
    public void finished()
    {
        if (session.streamOperation().requiresBarrierTransaction() && cfs.metadata().requiresAccordSupport())
        {
            // Accord doesn't apply transactions of these before their repair has finished, so waiting would never end
            Ranges accordRanges = AccordTopology.toAccordRanges(cfs.getTableId(), ranges).without(AccordDataStore.syncing());
            if (!accordRanges.isEmpty())
                awaitEarlierTransactions(accordRanges);
        }

        // decided when all files are received, as a view or CDC can be added to the table while they are streamed
        boolean requiresWritePath = requiresWritePath(cfs);
        Collection<SSTableReader> readers = sstables;
        boolean added;

        try (Refs<SSTableReader> refs = Refs.ref(readers))
        {
            if (requiresWritePath)
            {
                added = sendThroughWritePath(cfs, readers);
                // Without CDC the rows and the view updates, also those in the batchlog, aren't in the commit log. The table
                // is flushed last: if it has the rows and a view doesn't, a new repair doesn't bring them back.
                if (added)
                {
                    if (cfs.viewManager.hasViews())
                        SystemKeyspace.forceBlockingFlush(SystemKeyspace.BATCHES);
                    cfs.viewManager.forceBlockingFlush(ColumnFamilyStore.FlushReason.STREAMS_RECEIVED);
                    cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.STREAMS_RECEIVED);
                }
            }
            else
            {
                // Validate the SSTable-attached indexes of entire SSTables, and build the missing ones, as DataStax 4.0
                // nodes send entire SSTables without them. Otherwise, the flush observers have written the indexes in
                // sstableAttachedIndexesAtStart, so only the indexes created since are built. Any exception thrown
                // doing so fails the stream.
                Lock addLock = cfs.indexManager.buildSSTableAttachedIndexesBeforeAdding(readers,
                                                                                       receivedEntireSSTable ? Collections.emptySet() : sstableAttachedIndexesAtStart,
                                                                                       receivedEntireSSTable);
                try
                {
                    // add sstables (this will build non-SSTable-attached secondary indexes too, see CASSANDRA-10130)
                    logger.debug("[Stream #{}] Received {} sstables from {} ({})", session.planId(), readers.size(), session.peer, readers);
                    added = cfs.addStreamedSSTables(readers, session.createdAtNanos(), this::finishTransaction);
                }
                finally
                {
                    addLock.unlock();
                    // also if the build of an index fails, because the sstables are live then
                    invalidateCaches(readers);
                }
                // An SSTable-attached index created since they were validated or built doesn't cover them.
                if (added)
                    cfs.indexManager.checkSSTableAttachedIndexesAfterAdding(readers);
            }
        }

        if (!added)
            onTruncated();
    }

    private void invalidateCaches(Collection<SSTableReader> readers)
    {
        if (cfs.isRowCacheEnabled() || cfs.metadata().isCounter())
        {
            List<Bounds<Token>> boundsToInvalidate = new ArrayList<>(readers.size());
            readers.forEach(sstable -> boundsToInvalidate.add(new Bounds<Token>(sstable.getFirst().getToken(), sstable.getLast().getToken())));
            Set<Bounds<Token>> nonOverlappingBounds = Bounds.getNonOverlappingBounds(boundsToInvalidate);

            if (cfs.isRowCacheEnabled())
            {
                int invalidatedKeys = cfs.invalidateRowCache(nonOverlappingBounds);
                if (invalidatedKeys > 0)
                    logger.debug("[Stream #{}] Invalidated {} row cache entries on table {}.{} after stream " +
                                 "receive task completed.", session.planId(), invalidatedKeys,
                                 cfs.getKeyspaceName(), cfs.getTableName());
            }

            if (cfs.metadata().isCounter())
            {
                int invalidatedKeys = cfs.invalidateCounterCache(nonOverlappingBounds);
                if (invalidatedKeys > 0)
                    logger.debug("[Stream #{}] Invalidated {} counter cache entries on table {}.{} after stream " +
                                 "receive task completed.", session.planId(), invalidatedKeys,
                                 cfs.getKeyspaceName(), cfs.getTableName());
            }
        }
    }

    /**
     * The table was truncated while its data was streamed. The sources picked the data before that, so it isn't added.
     * That is all where this node also gets the writes since the truncation itself, as a replica or a pending one. In a
     * repair or a bulk load the data can have writes that this node misses, so those have to be run again, and so does
     * any operation if the truncation fails or takes too long, as the older data can still be there then.
     */
    private void onTruncated()
    {
        abort();
        if (!GETS_WRITES_ITSELF.contains(session.streamOperation()) || !cfs.awaitTruncation(session.createdAtNanos()))
            throw new RuntimeException(String.format("%s of %s.%s failed, as the table was truncated while its data was streamed. Run it again.",
                                                     session.streamOperation().getDescription(), cfs.getKeyspaceName(), cfs.getTableName()));

        logger.info("[Stream #{}] Discarded the data received from {} for {}.{}, which was truncated since the stream started",
                    session.planId(), session.peer, cfs.getKeyspaceName(), cfs.getTableName());
    }

    /**
     * Deletes the streamed sstables, unless the transaction was finished to add them to the table.
     */
    @Override
    public synchronized void cleanup()
    {
        txn.close();
    }
}
