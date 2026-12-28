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
package org.apache.cassandra.service.consensus.migration;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSortedMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.log.Entry;
import org.apache.cassandra.tcm.log.LogStorage;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * The migration state that the tables with transactions had in earlier epochs, back to the oldest one that Accord still has.
 * Whether a transaction may read and write a table is decided by the epoch that it executes in, so that all nodes that compute
 * its writes decide the same.
 */
public class TableMigrationHistory
{
    private static final Logger logger = LoggerFactory.getLogger(TableMigrationHistory.class);

    public static final TableMigrationHistory instance = new TableMigrationHistory();

    /**
     * What is needed to decide whether Accord manages a key or range of the table
     */
    public static final class State
    {
        private static final State UNKNOWN = new State(null, null);
        // the table doesn't use Accord, or doesn't exist
        private static final State NOT_ON_ACCORD = new State(null, null);

        @Nullable
        public final TableMetadata metadata;
        @Nullable
        public final TableMigrationState migrationState;

        private State(@Nullable TableMetadata metadata, @Nullable TableMigrationState migrationState)
        {
            this.metadata = metadata;
            this.migrationState = migrationState;
        }

        public boolean isOnAccord()
        {
            return metadata != null;
        }

        // TableMigrationState.equals does not compare which ranges Accord can't read yet
        private boolean isSame(State that)
        {
            if (!isOnAccord() || !that.isOnAccord())
                return this == that;
            return migrationState == that.migrationState
                   && metadata.params.transactionalMode == that.metadata.params.transactionalMode
                   && metadata.params.transactionalMigrationFrom == that.metadata.params.transactionalMigrationFrom;
        }
    }

    private static final class Skipped
    {
        final Epoch from;
        final Epoch until;

        Skipped(Epoch from, Epoch until)
        {
            this.from = from;
            this.until = until;
        }
    }

    // the states of a table by the epoch from which they apply
    private final Map<TableId, ImmutableSortedMap<Epoch, State>> states = new ConcurrentHashMap<>();
    // epochs that this node has no metadata of, because it caught up with a snapshot
    private final List<Skipped> skipped = new CopyOnWriteArrayList<>();
    // nothing is known about the epochs before this one
    private volatile Epoch oldest = Epoch.EMPTY;
    // only set once the states of its epoch can be read
    private volatile ClusterMetadata latest;

    @VisibleForTesting
    TableMigrationHistory()
    {
    }

    /**
     * Restores the history from the local metadata log, back to the given epoch
     */
    public synchronized void start(Epoch oldest)
    {
        reset();
        ClusterMetadata current = ClusterMetadata.current();
        // Accord has no transactions of its own otherwise, and the whole log would be replayed
        if (oldest.isAfter(Epoch.EMPTY))
            restore(oldest, current.epoch);
        // the epochs that are still missing are unknown
        add(current);
        truncateBefore(oldest);
    }

    private void restore(Epoch oldest, Epoch current)
    {
        MetadataSnapshots snapshots = new MetadataSnapshots.SystemKeyspaceMetadataSnapshots();
        try
        {
            ClusterMetadata snapshot = snapshots.getSnapshotBefore(oldest);
            if (snapshot != null)
                add(snapshot);
            replay(snapshot != null ? snapshot : new ClusterMetadata(DatabaseDescriptor.getPartitioner()), current);

            // the log has a hole where the node caught up with a snapshot
            List<Epoch> later = new ArrayList<>(snapshots.listSnapshotsSince(oldest));
            Collections.sort(later);
            for (Epoch epoch : later)
            {
                if (latest != null && epoch.isEqualOrBefore(latest.epoch) || epoch.isEqualOrAfter(current))
                    continue;
                snapshot = snapshots.getSnapshot(epoch);
                if (snapshot == null)
                    continue;
                add(snapshot);
                replay(snapshot, current);
            }
        }
        catch (Exception e)
        {
            logger.warn("Can't restore all migration states of the tables back to epoch {}", oldest, e);
        }
    }

    /**
     * Adds the epochs after the given one, up to the first that is missing or can't be executed again
     */
    private void replay(ClusterMetadata metadata, Epoch until)
    {
        try
        {
            Iterator<Entry> entries = LogStorage.SystemKeyspace.getEntries(metadata.epoch, until).iterator();
            while (entries.hasNext())
            {
                Entry entry = entries.next();
                // The current epoch isn't replayed, as an ALTER can depend on the configuration, which may have been different then
                if (entry.epoch.isEqualOrAfter(until) || !entry.epoch.isDirectlyAfter(metadata.epoch))
                    return;
                Transformation.Result result = entry.transform.execute(metadata);
                if (!result.isSuccess())
                    return;
                metadata = result.success().metadata;
                add(metadata);
            }
        }
        catch (Exception e)
        {
            logger.warn("Can't replay the metadata log after epoch {} for the migration states of the tables", metadata.epoch, e);
        }
    }

    public synchronized void update(ClusterMetadata next)
    {
        // nothing executes before the start
        if (latest != null)
            add(next);
    }

    @VisibleForTesting
    synchronized void add(ClusterMetadata next)
    {
        if (latest != null && next.epoch.isEqualOrBefore(latest.epoch))
            return;

        Epoch following = latest == null ? Epoch.EMPTY : latest.epoch.nextEpoch();
        boolean isGap = latest == null || !next.epoch.is(following);
        if (isGap || latest.schema != next.schema || latest.consensusMigrationState != next.consensusMigrationState)
        {
            Set<TableId> gone = new HashSet<>(states.keySet());
            for (KeyspaceMetadata keyspace : next.schema.getKeyspaces())
            {
                for (TableMetadata table : keyspace.tables)
                {
                    gone.remove(table.id);
                    TableMigrationState migrationState = next.consensusMigrationState.tableStates.get(table.id);
                    if (table.requiresAccordSupport() || migrationState != null || states.containsKey(table.id))
                        add(table, migrationState, next, following, isGap);
                }
            }

            for (TableId id : gone)
            {
                NavigableMap<Epoch, State> tableStates = new TreeMap<>(states.get(id));
                if (!isGap && tableStates.lastEntry().getValue() == State.NOT_ON_ACCORD)
                    continue;
                if (isGap)
                    tableStates.put(following, State.UNKNOWN);
                tableStates.put(next.epoch, State.NOT_ON_ACCORD);
                states.put(id, ImmutableSortedMap.copyOfSorted(tableStates));
            }
        }

        if (isGap)
            skipped.add(new Skipped(following, next.epoch));
        latest = next;
    }

    private void add(TableMetadata table, @Nullable TableMigrationState migrationState, ClusterMetadata next, Epoch following, boolean isGap)
    {
        ImmutableSortedMap<Epoch, State> prevStates = states.getOrDefault(table.id, ImmutableSortedMap.of());
        State state = table.requiresAccordSupport() || migrationState != null ? new State(table, migrationState) : State.NOT_ON_ACCORD;
        State prev = prevStates.isEmpty() ? null : prevStates.lastEntry().getValue();
        if (!isGap && prev != null && state.isSame(prev))
            return;

        NavigableMap<Epoch, State> tableStates = new TreeMap<>(prevStates);
        Epoch since = next.epoch;
        if (isGap)
        {
            // The state applies since the last change of the table or of any migration. A migration only starts with a change of the
            // table, but finishes without one. This misses a change that has been undone in the gap by reverting the metadata to an
            // earlier epoch by hand.
            since = table.epoch;
            boolean mayHaveMigrated = table.epoch.isEqualOrAfter(following) || migrationState != null || prev != null && prev.migrationState != null;
            if (mayHaveMigrated && next.consensusMigrationState.lastModified.isAfter(since))
                since = next.consensusMigrationState.lastModified;

            if (since.isAfter(following))
                tableStates.put(following, State.UNKNOWN);
            else
                since = following;
        }
        tableStates.put(since, state);
        states.put(table.id, ImmutableSortedMap.copyOfSorted(tableStates));
    }

    /**
     * @throws UnknownMigrationStateException if this node doesn't know the state of the table in this epoch, as it skipped it
     */
    public State get(TableId tableId, long epoch)
    {
        State state = lookup(tableId, Epoch.create(epoch));
        if (state == State.UNKNOWN)
        {
            UnknownMigrationStateException failure = new UnknownMigrationStateException(tableId, Epoch.create(epoch));
            NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, tableId.toString(), 1, TimeUnit.HOURS,
                             "{}. Another node has to execute the transactions of this epoch.", failure.getMessage());
            throw failure;
        }
        return state;
    }

    public boolean isKnown(TableId tableId, long epoch)
    {
        return lookup(tableId, Epoch.create(epoch)) != State.UNKNOWN;
    }

    public State getLatest(TableId tableId)
    {
        ClusterMetadata latest = latest();
        return get(tableId, latest.epoch.getEpoch());
    }

    private State lookup(TableId tableId, Epoch epoch)
    {
        if (epoch.isAfter(latest().epoch))
            return State.UNKNOWN;

        ImmutableSortedMap<Epoch, State> tableStates = states.get(tableId);
        Map.Entry<Epoch, State> entry = tableStates == null ? null : tableStates.floorEntry(epoch);
        if (entry == null)
        {
            for (Skipped gap : skipped)
            {
                if (epoch.isEqualOrAfter(gap.from) && epoch.isBefore(gap.until))
                    return State.UNKNOWN;
            }
        }

        // read last, as truncateBefore sets it before it removes states and gaps
        if (epoch.isBefore(oldest))
            return State.UNKNOWN;
        return entry == null ? State.NOT_ON_ACCORD : entry.getValue();
    }

    private ClusterMetadata latest()
    {
        ClusterMetadata latest = this.latest;
        if (latest != null)
            return latest;

        // tools and unit tests don't start Accord
        synchronized (this)
        {
            if (this.latest == null)
                add(ClusterMetadata.current());
            return this.latest;
        }
    }

    /**
     * Accord has no transactions of the epochs before this one any more
     */
    public synchronized void truncateBefore(Epoch oldest)
    {
        if (oldest.isAfter(this.oldest))
            this.oldest = oldest;
        skipped.removeIf(gap -> gap.until.isEqualOrBefore(oldest));
        for (Map.Entry<TableId, ImmutableSortedMap<Epoch, State>> entry : states.entrySet())
        {
            ImmutableSortedMap<Epoch, State> tableStates = entry.getValue();
            Epoch first = tableStates.floorKey(oldest);
            if (first == null)
                continue;
            ImmutableSortedMap<Epoch, State> remaining = tableStates.tailMap(first, true);
            if (remaining.size() == 1 && remaining.firstEntry().getValue() == State.NOT_ON_ACCORD)
                states.remove(entry.getKey());
            else if (remaining.size() < tableStates.size())
                states.put(entry.getKey(), ImmutableSortedMap.copyOfSorted(remaining));
        }
    }

    @VisibleForTesting
    public synchronized void reset()
    {
        latest = null;
        oldest = Epoch.EMPTY;
        states.clear();
        skipped.clear();
    }
}
