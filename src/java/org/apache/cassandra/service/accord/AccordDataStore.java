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

package org.apache.cassandra.service.accord;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.api.DataStore;
import accord.coordinate.CoordinateMaxConflict;
import accord.local.CommandStore;
import accord.local.Node;
import accord.local.RedundantBefore;
import accord.local.SafeCommandStore;
import accord.primitives.Ranges;
import accord.primitives.TxnId;
import accord.utils.Invariants;
import accord.utils.SortedArrays.SortedArrayList;
import accord.utils.UnhandledEnum;
import accord.utils.async.AsyncResults;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.UnknownTableException;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.repair.RepairCoordinator;
import org.apache.cassandra.repair.RepairParallelism;
import org.apache.cassandra.repair.messages.RepairOption;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordDurableOnFlush.ReportDurable;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.progress.ProgressEvent;
import org.apache.cassandra.utils.progress.ProgressListener;

import static accord.utils.Invariants.illegalArgument;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

public class AccordDataStore implements DataStore
{
    // one entry for each repair, as those of several command stores run at the same time
    private static final Map<FetchResult, Ranges> SYNCING = new ConcurrentHashMap<>();

    private static final Logger logger = LoggerFactory.getLogger(AccordDataStore.class);
    private static final long MAX_CONFLICT_RETRY_NANOS = SECONDS.toNanos(1);
    enum FlushListenerKey { KEY }

    /**
     * Ensures data for the intersecting ranges is flushed to sstable before calling back with reportOnSuccess.
     * This is used to gate journal cleanup, since we skip the CommitLog for applying to the data table.
     */
    @Override
    public void ensureDurable(CommandStore commandStore, Ranges ranges, RedundantBefore reportOnSuccess, int flags)
    {
        if (commandStore.node().isReplaying() || ranges.isEmpty())
            return;

        logger.debug("{} awaiting local data durability for {}", commandStore, ranges);
        ensureDurableInternal(commandStore, reportOnSuccess, flags);
    }

    @Override
    public void ensureDurable(CommandStore commandStore, RedundantBefore reportOnSuccess, int flags)
    {
        logger.debug("{} awaiting full local data durability", commandStore);
        ensureDurableInternal(commandStore, reportOnSuccess, flags);
    }

    private void ensureDurableInternal(CommandStore commandStore, RedundantBefore redundantBefore, int flags)
    {
        if (((AccordCommandStore) commandStore).hasFailedReplay())
            redundantBefore = RedundantBefore.EMPTY;

        ColumnFamilyStore cfs = Schema.instance.getColumnFamilyStoreInstance(((AccordCommandStore)commandStore).tableId());
        AccordDurableOnFlush.notifyOnDurable(cfs, commandStore, ReportDurable.of(redundantBefore, flags));
    }

    public FetchResult image(Node node, SafeCommandStore safeStore, Ranges ranges, TxnId atLeast, SortedArrayList<Node.Id> readable, FetchRanges callback)
    {
        AccordFetchCoordinator coordinator;
        try
        {
            coordinator = new AccordFetchCoordinator(node, ranges, atLeast, readable, callback, safeStore.commandStore());
        }
        catch (Throwable t)
        {
            return new FetchResult.Failure(t);
        }

        coordinator.start();
        return coordinator.result();
    }

    /**
     * The ranges that this node is repairing with {@link #sync}, because it has lost or missed some of their transactions
     */
    public static Ranges syncing()
    {
        Ranges ranges = Ranges.EMPTY;
        for (Ranges syncing : SYNCING.values())
            ranges = ranges.with(syncing);
        return ranges;
    }

    // sync performs a quorum data repair, so does not read from any particular source node(s)
    // TODO (desired): perform a point-to-point repair with some readable node instead, to save effort
    @Override
    public FetchResult sync(Node node, SafeCommandStore safeStore, Ranges ranges, TxnId atLeast, SortedArrayList<Node.Id> readable, FetchRanges callback)
    {
        TableId tableId = ((AccordCommandStore)safeStore.commandStore()).tableId();

        ClusterMetadata cm = ClusterMetadata.current();
        TableMetadata tableMetadata = cm.schema.getTableMetadata(tableId);
        if (tableMetadata == null)
        {
            Throwable fail = new UnknownTableException("Could not find tableId " + tableId + " in ClusterMetadata", tableId);
            callback.fail(ranges, fail);
            return new FetchResult.Failure(fail);
        }

        class SyncResult extends AsyncResults.SettableResult<Ranges> implements FetchResult
        {
            @Override
            public void abort(Ranges ranges)
            {
                // do nothing if unimplemented
                // TODO (expected): implement this
            }
        }

        // TODO (expected): add some automatic slicing of ranges and retry/back-off logic; but for now,
        //  since this is done at the command store level, and this is already a slice of a node, this should be fine
        SyncResult syncResult = new SyncResult();
        class Listener implements ProgressListener
        {
            StartingRangeFetch starting;
            {
                StartingRangeFetch starting = callback.starting(ranges);
                Invariants.require(starting != null);
                synchronized (this)
                {
                    this.starting = starting;
                }
            }

            @Override
            public void progress(String tag, ProgressEvent event)
            {
                switch (event.getType())
                {
                    default: throw new UnhandledEnum(event.getType());
                    case SUCCESS:
                        SYNCING.remove(syncResult);
                        reportFetched(nanoTime() + DatabaseDescriptor.getAccordRangeSyncPointTimeoutNanos());
                        break;
                    case START:
                    case PROGRESS:
                    case NOTIFICATION:
                        break;
                    case COMPLETE:
                        // after an ERROR, other sessions of the repair can stream data until here
                        SYNCING.remove(syncResult);
                        break;
                    case ABORT:
                    case ERROR:
                        RuntimeException ex = new RuntimeException(String.format("Repair failed (%s): %s", event.getType(), event.getMessage()));
                        fail(ex);
                        break;
                }
            }

            private void reportFetched(long deadlineNanos)
            {
                // The data can contain every transaction that was applied before the repair has finished, also those that our
                // own command stores don't know. Each of them was agreed by a quorum, so any quorum knows a bound.
                CoordinateMaxConflict.maxConflict(node, ranges, (maxConflict, failure) -> {
                    if (failure == null)
                    {
                        StartingRangeFetch start = takeStarting();
                        if (start == null)
                            return;

                        // the ranges can't be completed any more if they are reported as fetched and the bound then fails
                        start.started(maxConflict);
                        callback.fetched(ranges);
                        syncResult.trySuccess(null);
                    }
                    else if (deadlineNanos - nanoTime() > MAX_CONFLICT_RETRY_NANOS)
                    {
                        logger.debug("Could not get the max conflict of {} yet, trying again", ranges, failure);
                        node.scheduler().once(() -> reportFetched(deadlineNanos), MAX_CONFLICT_RETRY_NANOS, NANOSECONDS);
                    }
                    else fail(failure);
                });
            }

            synchronized StartingRangeFetch takeStarting()
            {
                StartingRangeFetch start = starting;
                starting = null;
                return start;
            }

            void fail(Throwable fail)
            {
                fail(takeStarting(), fail);
            }

            void fail(StartingRangeFetch starting, Throwable fail)
            {
                if (starting != null)
                {
                    try { starting.cancel(); }
                    catch (Throwable t)
                    {
                        t.addSuppressed(fail);
                        node.agent().onException(t);
                    }
                }
                try { callback.fail(ranges, fail); }
                catch (Throwable t)
                {
                    if (t != fail)
                        t.addSuppressed(fail);
                    node.agent().onException(t);
                }
                try { syncResult.tryFailure(fail); }
                catch (Throwable t)
                {
                    if (t != fail)
                        t.addSuppressed(fail);
                    node.agent().onException(t);
                }
            }
        }

        Listener listener = new Listener();
        SYNCING.put(syncResult, ranges);
        try
        {
            RepairCoordinator coord = StorageService.instance.newRepairCoordinator(tableMetadata.keyspace, options(tableMetadata, ranges));
            coord.addProgressListener(listener);

            ScheduledExecutors.optionalTasks.submit(coord).addCallback((s, f) -> {
                if (f != null)
                {
                    SYNCING.remove(syncResult);
                    syncResult.tryFailure(f);
                }
            });
        }
        catch (Throwable t)
        {
            SYNCING.remove(syncResult);
            listener.fail(t);
        }

        return syncResult;
    }

    private static RepairOption options(TableMetadata tableMetadata, Ranges accordRanges)
    {
        List<Range<Token>> ranges = new ArrayList<>();
        RangesAtEndpoint localRanges = StorageService.instance.getLocalReplicas(tableMetadata.keyspace);
        // repair validation requires that we separate by local range, even if they are adjacent;
        // unsure if this is important, so just splitting into ranges that are wholly contained by local ranges
        accordRanges.forEach(accordRange -> {
            Range<Token> range = ((TokenRange)accordRange).toKeyspaceRange();
            localRanges.ranges().forEach(localRange -> {
                if (localRange.contains(range)) ranges.add(range);
                else if (localRange.intersects(range)) ranges.addAll(range.intersectionWith(localRange));
            });
        });

        Ranges matchedWithLocal = Ranges.of(ranges.stream().map(r -> TokenRange.fromKeyspaceRange(tableMetadata.id, r)).toArray(TokenRange[]::new)).mergeTouching();
        if (!matchedWithLocal.containsAll(accordRanges))
            throw illegalArgument("Local ranges %s do not fully cover requested accord ranges %s (overlap: %s)", localRanges, accordRanges, matchedWithLocal);

        RepairOption option = new RepairOption(RepairParallelism.PARALLEL, // parallelism
                false,                      // primaryRange
                false,                      // incremental
                false,                      // trace
                5,                          // jobThreads
                ranges,                     // ranges
                true,                       // pullRepair
                true,                       // forceRepair
                PreviewKind.NONE,           // previewKind
                false,                      // optimiseStreams
                true,                       // ignoreUnreplicatedKeyspaces
                true,                       // repairData
                false,                      // repairPaxos
                true,                       // dontPurgeTombstones
                false,                      // repairAccord
                false
        );
        // no other tables, as each of them has its own repair, and this one would have to wait for theirs
        option.getColumnFamilies().add(tableMetadata.name);
        for (ViewMetadata view : Keyspace.open(tableMetadata.keyspace).getMetadata().views.forTable(tableMetadata.id))
            option.getColumnFamilies().add(view.name());
        return option;
    }
}
