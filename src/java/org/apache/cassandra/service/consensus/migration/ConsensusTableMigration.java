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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Predicate;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.FutureCallback;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.NormalizedRanges;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.repair.RepairParallelism;
import org.apache.cassandra.repair.RepairResult;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.repair.messages.RepairOption;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.repair.AccordRepair;
import org.apache.cassandra.service.accord.repair.AccordRepair.AccordRepairResult;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.service.paxos.cleanup.PaxosCleanup;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.ownership.DataPlacement;
import org.apache.cassandra.tcm.ownership.ReplicaGroups;
import org.apache.cassandra.tcm.ownership.VersionedEndpoints;
import org.apache.cassandra.tcm.serialization.MetadataSerializer;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.tcm.transformations.BeginConsensusMigrationForTableAndRange;
import org.apache.cassandra.tcm.transformations.MaybeFinishConsensusMigrationForTableAndRange;
import org.apache.cassandra.utils.FBUtilities;

import static accord.local.durability.DurabilityService.SyncRemote.All;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.lang.String.format;
import static java.util.Collections.emptyList;
import static java.util.Collections.singleton;
import static org.apache.cassandra.dht.NormalizedRanges.normalizedRanges;
import static org.apache.cassandra.dht.Range.normalize;
import static org.apache.cassandra.exceptions.ExceptionCode.INVALID;
import static org.apache.cassandra.utils.CollectionSerializers.deserializeList;
import static org.apache.cassandra.utils.CollectionSerializers.serializeCollection;
import static org.apache.cassandra.utils.CollectionSerializers.serializedCollectionSize;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;

/**
 * Track and update the migration state of individual table and ranges within those tables
 */
public abstract class ConsensusTableMigration
{
    private static final Logger logger = LoggerFactory.getLogger(ConsensusTableMigration.class);

    public static final MetadataSerializer<NormalizedRanges<Token>> rangesSerializer = new MetadataSerializer<NormalizedRanges<Token>>()
    {

        @Override
        public void serialize(NormalizedRanges<Token> t, DataOutputPlus out, Version version) throws IOException
        {
            serializeCollection(t, out, version, Range.serializer);
        }

        @Override
        public NormalizedRanges<Token> deserialize(DataInputPlus in, Version version) throws IOException
        {
            return normalizedRanges(deserializeList(in, version, Range.serializer));
        }

        @Override
        public long serializedSize(NormalizedRanges<Token> t, Version version)
        {
            return serializedCollectionSize(t, version, Range.serializer);
        }
    };

    public static final FutureCallback<RepairResult> completedRepairJobHandler = new FutureCallback<RepairResult>()
    {
        @Override
        public void onSuccess(@Nullable RepairResult repairResult)
        {
            checkNotNull(repairResult, "repairResult should not be null");
            ConsensusMigrationRepairResult migrationResult = repairResult.consensusMigrationRepairResult;
            ConsensusMigrationRepairType repairType = migrationResult.type;

            // Need to repair both Paxos and base table state
            // Could track them separately, but doesn't seem worth the effort
            if (repairType.ineligibleForMigration())
                return;

            RepairJobDesc desc = repairResult.desc;
            TableMetadata tm = Schema.instance.getTableMetadata(desc.keyspace, desc.columnFamily);
            if (tm == null)
                return;

            TableMigrationState tms = ClusterMetadata.current().consensusMigrationState.tableStates.get(tm.id);
            NormalizedRanges<Token> repairedRanges = normalizedRanges(desc.ranges).subtract(repairResult.rangesLeftOutOfMigration);
            if (tms == null || tms.normalizedIntersectionWithMigratingAtEpoch(repairResult.consensusMigrationRepairResult.minEpoch, repairedRanges).isEmpty())
                return;

            if (!tms.targetProtocol.isMigratedBy(repairResult.consensusMigrationRepairResult.type))
                return;

            if (tms.targetProtocol == ConsensusMigrationTarget.accord && repairType.repairsPaxos())
            {
                // Another repair can have ended the first phase while this one ran. Paxos went on until then, also after the Paxos
                // repair of this one.
                NormalizedRanges<Token> rangesInFirstPhase = repairedRanges.intersection(repairResult.rangesInFirstPhase);
                NormalizedRanges<Token> endedMeanwhile = rangesInFirstPhase.subtract(tms.repairPendingRanges).intersection(tms.migratingRanges);
                if (!endedMeanwhile.isEmpty())
                    logger.info("Another repair ended the first phase of the migration of {}.{} to Accord for {}, so this one doesn't count there", desc.keyspace, desc.columnFamily, endedMeanwhile);
                commitMigrationToAccord(tms, desc, migrationResult.minEpoch, repairedRanges.subtract(rangesInFirstPhase), true);
                commitMigrationToAccord(tms, desc, migrationResult.minEpoch, rangesInFirstPhase.intersection(tms.repairPendingRanges), false);
                return;
            }

            NormalizedRanges<Token> paxosRepairedRanges = NormalizedRanges.empty();
            if (repairType.migrationToAccordEligible())
                // Paxos always repairs all ranges requested by the repair although there should be nothing
                // repaired in the migrated and Accord managed ranges
                paxosRepairedRanges = repairedRanges;

            NormalizedRanges<Token> accordRepairedRanges = NormalizedRanges.empty();
            if (repairType.migrationToPaxosEligible())
                // Accord only barriers ranges it thinks it manages and repair collects which it barriered
                // precisely which doesn't have to match what the entire repair covers
                accordRepairedRanges = normalizedRanges(migrationResult.accordRepairedRanges.stream()
                                                                       .map(range -> ((TokenRange)range).toKeyspaceRange())
                                                                       .collect(toImmutableList()));
            accordRepairedRanges = normalizedRanges(accordRepairedRanges);

            ClusterMetadataService.instance().commit(
                new MaybeFinishConsensusMigrationForTableAndRange(
                    desc.keyspace, desc.columnFamily, paxosRepairedRanges, accordRepairedRanges,
                    migrationResult.minEpoch, repairType.repairedData, repairType.repairedPaxos, repairType.repairedAccord));
        }

        private void commitMigrationToAccord(TableMigrationState tms, RepairJobDesc desc, Epoch minEpoch, NormalizedRanges<Token> ranges, boolean repairedPaxos)
        {
            if (tms.normalizedIntersectionWithMigratingAtEpoch(minEpoch, ranges).isEmpty())
                return;

            ClusterMetadataService.instance().commit(
                new MaybeFinishConsensusMigrationForTableAndRange(desc.keyspace, desc.columnFamily, ranges, NormalizedRanges.empty(), minEpoch, true, repairedPaxos, false),
                metadata -> metadata,
                (code, message) -> {
                    // Another repair can have finished the migration of these ranges
                    if (code != INVALID)
                        throw new IllegalStateException(format("Can not commit the migration of %s.%s: %s", desc.keyspace, desc.columnFamily, message));
                    logger.info("The repair of {}.{} doesn't advance its migration to Accord for {}: {}", desc.keyspace, desc.columnFamily, ranges, message);
                    return null;
                });
        }

        @Override
        public void onFailure(Throwable throwable)
        {
            // Only successes drive forward progress
        }
    };

    private ConsensusTableMigration() {}

    /**
     * While the replicas of a range change, a repair leaves out the new one. It can have streamed its data from a replica that
     * lacked a write and got it only from this repair, and then lacks it too.
     *
     * @param startEpoch the epoch in which the repair started
     * @param rangesInFirstPhase the ranges that were in the first phase of the migration then
     * @param finishesMigration whether the repair can also end the second phase of the migration
     * @return the ranges whose migration to Accord the repair would advance, but that have a write replica not in endpoints,
     * or all ranges that it would advance if this can't be checked
     */
    public static NormalizedRanges<Token> migratingRangesWithOtherReplicas(RepairJobDesc desc, Collection<InetAddressAndPort> endpoints, Epoch startEpoch,
                                                                          NormalizedRanges<Token> rangesInFirstPhase, boolean finishesMigration)
    {
        NormalizedRanges<Token> migrating = rangesMigratingToAccord(ClusterMetadata.current(), desc, startEpoch, rangesInFirstPhase, finishesMigration);
        if (migrating.isEmpty())
            return migrating;

        ClusterMetadata cm;
        try
        {
            // A node can have begun to join without this one knowing it yet
            cm = ClusterMetadataService.instance().processor().fetchLogAndWait();
        }
        catch (Exception e)
        {
            logger.warn("Could not check if the replicas of {}.{} are changing, so its repair doesn't count towards the migration to Accord", desc.keyspace, desc.columnFamily, e);
            return migrating;
        }

        migrating = rangesMigratingToAccord(cm, desc, startEpoch, rangesInFirstPhase, finishesMigration);
        if (migrating.isEmpty())
            return migrating;

        List<Range<Token>> ranges = new ArrayList<>();
        for (VersionedEndpoints.ForRange replicas : cm.placement(cm.schema.getKeyspaceMetadata(desc.keyspace).params.replication).writes.endpoints)
        {
            if (!endpoints.containsAll(replicas.get().endpoints()))
                ranges.add(replicas.range());
        }
        return normalizedRanges(ranges).intersection(migrating);
    }

    /**
     * @return the ranges of a repair that are in the first phase of the migration to Accord
     */
    public static NormalizedRanges<Token> rangesInFirstPhase(ClusterMetadata cm, RepairJobDesc desc)
    {
        TableMetadata table = cm.schema.getTableMetadata(desc.keyspace, desc.columnFamily);
        TableMigrationState tms = table == null ? null : cm.consensusMigrationState.tableStates.get(table.id);
        // none are pending in a migration to Paxos
        return tms == null ? NormalizedRanges.empty() : tms.repairPendingRanges.intersection(normalizedRanges(desc.ranges));
    }

    private static NormalizedRanges<Token> rangesMigratingToAccord(ClusterMetadata cm, RepairJobDesc desc, Epoch startEpoch,
                                                                   NormalizedRanges<Token> rangesInFirstPhase, boolean finishesMigration)
    {
        TableMetadata table = cm.schema.getTableMetadata(desc.keyspace, desc.columnFamily);
        TableMigrationState tms = table == null ? null : cm.consensusMigrationState.tableStates.get(table.id);
        if (tms == null || tms.targetProtocol != ConsensusMigrationTarget.accord)
            return NormalizedRanges.empty();

        NormalizedRanges<Token> migrating = tms.normalizedIntersectionWithMigratingAtEpoch(startEpoch, desc.ranges);
        // the repair can't end the second phase of ranges that were in the first one when it started
        return finishesMigration ? migrating.subtract(rangesInFirstPhase.subtract(tms.repairPendingRanges))
                                 : migrating.intersection(tms.repairPendingRanges);
    }

    public static @Nullable TableMigrationState getTableMigrationState(TableId tableId)
    {
        ClusterMetadata cm = ClusterMetadata.current();
        return cm.consensusMigrationState.tableStates.get(tableId);
    }
    // Used by callers to avoid looking up the TMS multiple times
    public static @Nullable TableMigrationState getTableMigrationState(long epoch, TableId tableId)
    {
        ClusterMetadata cm = ClusterMetadataService.instance().fetchLogFromCMS(Epoch.create(epoch));
        return cm.consensusMigrationState.tableStates.get(tableId);
    }

    public static void startMigrationToConsensusProtocol(@Nullable List<String> keyspaceNames,
                                                         @Nonnull Optional<List<String>> maybeTables,
                                                         @Nonnull Optional<String> maybeRangesStr)
    {
        checkArgument(!maybeTables.isPresent() || !maybeTables.get().isEmpty(), "Must provide at least 1 table if Optional is not empty");
        ClusterMetadata cm = ClusterMetadata.current();

        if (keyspaceNames == null || keyspaceNames.isEmpty())
        {
            keyspaceNames = ImmutableList.copyOf(StorageService.instance.getNonLocalStrategyKeyspaces());
        }
        checkState(keyspaceNames.size() == 1 || !maybeTables.isPresent(), "Can't specify tables with multiple keyspaces");
        List<TableId> ids = keyspacesAndTablesToTableIds(cm, keyspaceNames, maybeTables);

        List<TableId> tableIds = new ArrayList<>();
        for (TableId tableId : ids)
        {
            TableMetadata metadata = cm.schema.getTableMetadata(tableId);
            if (metadata == null || !metadata.params.transactionalMigrationFrom.isMigrating())
                continue;
            tableIds.add(tableId);
        }

        if (!Paxos.useV2())
            throw new IllegalStateException("Can't do any consensus migrations to/from PaxosV1, switch to V2 first");

        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        Optional<List<Range<Token>>> maybeParsedRanges = maybeRangesStr.map(rangesStr -> ImmutableList.copyOf(RepairOption.parseRanges(rangesStr, partitioner)));
        Token minToken = partitioner.getMinimumToken();
        NormalizedRanges<Token> ranges = normalizedRanges(maybeParsedRanges.orElse(ImmutableList.of(new Range(minToken, minToken))));

        ClusterMetadataService.instance().commit(new BeginConsensusMigrationForTableAndRange(ranges, tableIds));
    }

    public static Integer finishMigrationToConsensusProtocol(@Nonnull String keyspace,
                                                             @Nonnull Optional<List<String>> maybeTables,
                                                             @Nonnull Optional<String> maybeRangesStr,
                                                             @Nonnull ConsensusMigrationTarget target)
    {
        checkArgument(!maybeTables.isPresent() || !maybeTables.get().isEmpty(), "Must provide at least 1 table if Optional is not empty");
        checkNotNull(target);
        ClusterMetadata cm = ClusterMetadata.current();

        Optional<List<Range<Token>>> localKeyspaceRanges = Optional.of(ImmutableList.copyOf(StorageService.instance.getLocalReplicas(keyspace).onlyFull().ranges()));
        List<Range<Token>> ranges = maybeRangesToRanges(maybeRangesStr, localKeyspaceRanges);
        Map<TableId, TableMigrationState> allTableMigrationStates = ClusterMetadata.current().consensusMigrationState.tableStates;
        List<TableId> tableIds = keyspacesAndTablesToTableIds(cm, ImmutableList.of(keyspace), maybeTables, Optional.of(allTableMigrationStates::containsKey));

        List<TableMigrationState> tableMigrationStates = new ArrayList<>();
        tableIds.forEach(table -> {
            TableMetadata tm = cm.schema.getTableMetadata(table);
            if (tm == null)
            {
                logger.warn("Table {} does not exist or was dropped", table);
                return;
            }
            TableMigrationState tms = allTableMigrationStates.get(table);
            if (tms == null)
            {
                logger.warn("Table {} does not have any migration state", tm.name);
                return;
            }
            if (!Range.intersects(ranges, tms.migratingRanges))
            {
                logger.warn("Table {} with migrating ranges {} does not intersect with any requested ranges {}", tm.name, tms.migratingRanges, ranges);
                return;
            }
            tableMigrationStates.add(tms);
        });

        switch (target)
        {
            case accord:
                List<TableMigrationState> migratingToAccord = tableMigrationStates.stream().filter(tms -> tms.targetProtocol == ConsensusMigrationTarget.accord).collect(toImmutableList());
                Integer accordDataRepairCmd = finishMigrationToAccordDataRepair(keyspace, migratingToAccord, ranges);
                // All ranges are already repaired and ready for Paxos repair
                // so kick that off instead
                if (accordDataRepairCmd == null)
                    return finishMigrationToAccordPaxosRepair(keyspace, currentMigrationStates(migratingToAccord), ranges);
                return accordDataRepairCmd;
            case paxos:
                List<TableMigrationState> migratingToPaxos = tableMigrationStates.stream().filter(tms -> tms.targetProtocol == ConsensusMigrationTarget.paxos).collect(toImmutableList());;
                return finishMigrationToPaxos(keyspace, migratingToPaxos, ranges);
            default:
                throw new IllegalArgumentException("Unsupported target: " + target);
        }
    }

    // ranges without other replicas don't need a data repair, so they can have become ready for Paxos repair
    private static List<TableMigrationState> currentMigrationStates(List<TableMigrationState> tables)
    {
        Map<TableId, TableMigrationState> states = ClusterMetadata.current().consensusMigrationState.tableStates;
        List<TableMigrationState> current = new ArrayList<>(tables.size());
        for (TableMigrationState table : tables)
        {
            TableMigrationState state = states.get(table.tableId);
            if (state != null && state.targetProtocol == table.targetProtocol)
                current.add(state);
        }
        return current;
    }

    private interface MigrationFinisher
    {
        Integer finish(Collection<TableMigrationState> tables, List<Range<Token>> ranges);
    }

    /**
     * Does what the repair would do for ranges that have no other replica, as a repair skips them
     */
    private interface UnreplicatedMigrationFinisher
    {
        ConsensusMigrationRepairResult finish(ColumnFamilyStore cfs, List<Range<Token>> ranges, Epoch minEpoch);
    }

    private static Integer finishMigrationTo(String name, String keyspace, List<TableMigrationState> tableMigrationStates, List<Range<Token>> requestedRanges, Function<TableMigrationState, List<Range<Token>>> migratingRanges, MigrationFinisher migrationFinisher, UnreplicatedMigrationFinisher unreplicatedFinisher)
    {
        logger.info("Begin finish migration to {} for ranges {} and tables {}", name, requestedRanges, tableMigrationStates);
        List<Range<Token>> intersectingRangesList = new ArrayList<>();
        tableMigrationStates.stream().map(migratingRanges).forEach(intersectingRangesList::addAll);
        NormalizedRanges<Token> intersectingRanges = normalizedRanges(intersectingRangesList);
        intersectingRanges = intersectingRanges.intersection(normalizedRanges(requestedRanges));
        if (intersectingRanges.isEmpty())
        {
            logger.warn("No requested ranges {} intersect any migrating ranges in any table for migration: {}", requestedRanges, name);
            return null;
        }

        // Repair requires that the ranges once again be grouped by the ranges provided originally which all
        // fall within local range boundaries. This was already checked in maybeRangesToRanges.
        List<Range<Token>> intersectingRangesGrouped = new ArrayList<>();
        for (Range<Token> r : requestedRanges)
        {
            List<Range<Token>> intersectionsForGroup = new ArrayList<>();
            for (Range<Token> intersectedRange : intersectingRanges)
                intersectionsForGroup.addAll(r.intersectionWith(intersectedRange));
            intersectingRangesGrouped.addAll(normalize(intersectionsForGroup));
        }

        List<Range<Token>> unreplicatedRanges = unreplicatedRanges(keyspace, intersectingRangesGrouped);
        if (!unreplicatedRanges.isEmpty())
        {
            for (TableMigrationState tms : tableMigrationStates)
            {
                List<Range<Token>> ranges = normalizedRanges(migratingRanges.apply(tms)).intersection(normalizedRanges(unreplicatedRanges));
                if (!ranges.isEmpty())
                    finishUnreplicated(tms, ranges, unreplicatedFinisher);
            }
            intersectingRangesGrouped.removeAll(unreplicatedRanges);
            if (intersectingRangesGrouped.isEmpty())
                return null;
        }

        Integer cmd = migrationFinisher.finish(tableMigrationStates, intersectingRangesGrouped);
        checkState(cmd > 0, "Ranges %s of keyspace %s were not repaired, so their migration can't finish", intersectingRangesGrouped, keyspace);
        return cmd;
    }

    /**
     * @return those of the given local ranges that no other node replicates
     */
    private static List<Range<Token>> unreplicatedRanges(String keyspace, List<Range<Token>> localRanges)
    {
        List<Range<Token>> unreplicated = new ArrayList<>();
        ReplicaGroups knownReads = placement(ClusterMetadata.current(), keyspace).reads;
        if (!Iterables.any(localRanges, range -> hasPartWithOneReplica(knownReads, range)))
            return unreplicated;

        // this node may not know yet that another one takes over a range
        DataPlacement placement = placement(ClusterMetadataService.instance().processor().fetchLogAndWait(), keyspace);
        for (Range<Token> range : localRanges)
        {
            if (!hasPartWithOneReplica(placement.reads, range))
                continue;

            // the other node would not take part
            if (!onlyLocalReplica(placement.reads, range) || !onlyLocalReplica(placement.writes, range))
                throw new IllegalStateException(format("Can't finish the migration of range %s of keyspace %s while its replicas are changing. " +
                                                       "Try again once the topology change has finished.", range, keyspace));
            unreplicated.add(range);
        }
        return unreplicated;
    }

    private static DataPlacement placement(ClusterMetadata metadata, String keyspace)
    {
        return metadata.placements().get(metadata.schema.getKeyspaceMetadata(keyspace).params.replication);
    }

    // a node can take over only a part of the range
    private static boolean hasPartWithOneReplica(ReplicaGroups groups, Range<Token> range)
    {
        for (int i = 0; i < groups.ranges.size(); i++)
        {
            if (groups.ranges.get(i).intersects(range) && groups.endpoints.get(i).size() < 2)
                return true;
        }
        return false;
    }

    private static boolean onlyLocalReplica(ReplicaGroups groups, Range<Token> range)
    {
        for (int i = 0; i < groups.ranges.size(); i++)
        {
            if (groups.ranges.get(i).intersects(range) && !groups.endpoints.get(i).get().endpoints().equals(singleton(FBUtilities.getBroadcastAddressAndPort())))
                return false;
        }
        return true;
    }

    private static void finishUnreplicated(TableMigrationState tms, List<Range<Token>> ranges, UnreplicatedMigrationFinisher finisher)
    {
        ColumnFamilyStore cfs = Keyspace.open(tms.keyspaceName).getColumnFamilyStore(tms.tableId);
        logger.info("Finishing the migration of ranges {} of {}.{} without a repair, as no other node replicates them", ranges, tms.keyspaceName, tms.tableName);
        ConsensusMigrationRepairResult result = finisher.finish(cfs, ranges, ClusterMetadata.current().epoch);
        checkState(unreplicatedRanges(tms.keyspaceName, ranges).size() == ranges.size(), "The replicas of ranges %s of keyspace %s have changed. Try again.", ranges, tms.keyspaceName);
        completedRepairJobHandler.onSuccess(new RepairResult(new RepairJobDesc(nextTimeUUID(), nextTimeUUID(), tms.keyspaceName, tms.tableName, ranges), emptyList(), result));
    }

    /*
     * This is basically just invoking classic Cassandra repair and is pretty redundant with invoking repair
     * directly which would also work without issue. It's include so the same interface works for both migrating to/from
     * Accord, but it's not great in that repair has a lot of options that might need to be forwarded.
     *
     * Still maybe more valuable to put this layer of abstraction in so we can change how it works later and it's less
     * tightly coupled with the Repair interface which is pretty orthogonal to consensus migration.
     *
     * This first repair is necessary to allow Accord to read data that was written non-serially because we can't do key
     * migration for those operations because there is no metadata like we have with Paxos.
     */
    private static Integer finishMigrationToAccordDataRepair(String keyspace, List<TableMigrationState> migratingToAccord, List<Range<Token>> requestedRanges)
    {
        return finishMigrationTo("Accord Data Repair", keyspace, migratingToAccord, requestedRanges, TableMigrationState::repairPendingRanges, (tables, intersectingRanges) -> {
            RepairOption repairOption = getRepairOption(tables, intersectingRanges, true, false, false);
            return StorageService.instance.repair(keyspace, repairOption, emptyList()).left;
        }, (cfs, ranges, minEpoch) -> ConsensusMigrationRepairResult.fromRepair(minEpoch, null, true, false, false, false, false));
    }

    /*
     * Need to perform a second repair that is Paxos and then data so that when migrating to FULL mode Accord can read
     * the result of any Paxos operation from any replica. This should only be done on the migrating ranges that are no longer pending data repair
     */
    private static Integer finishMigrationToAccordPaxosRepair(String keyspace, List<TableMigrationState> migratingToAccord, List<Range<Token>> requestedRanges)
    {
        return finishMigrationTo("Accord Paxos Repair", keyspace, migratingToAccord, requestedRanges, tms -> tms.migratingRanges.subtract(tms.repairPendingRanges), (tables, intersectingRanges) -> {
            RepairOption repairOption = getRepairOption(tables, intersectingRanges, true, true, false);
            return StorageService.instance.repair(keyspace, repairOption, emptyList()).left;
        }, (cfs, ranges, minEpoch) -> {
            checkState(Paxos.useV2(), "Can't do any consensus migrations to/from PaxosV1, switch to V2 first");
            checkState(DatabaseDescriptor.paxosRepairEnabled(), "Can't finish the migration to Accord while Paxos repair is disabled");
            FBUtilities.waitOnFuture(PaxosCleanup.cleanup(SharedContext.Global.instance, ImmutableList.of(FBUtilities.getBroadcastAddressAndPort()), cfs.metadata(), ranges, false, ImmediateExecutor.INSTANCE));
            return ConsensusMigrationRepairResult.fromRepair(minEpoch, null, true, true, false, false, false);
        });
    }

    /*
     * Migration back to Paxos is pretty simple since Accord can bring all replicas up to date by running barriers and
     * supports key migration immediately without any repair. Paxos doesn't have the same sensitivity to non-deterministic
     * data reads.
     */
    private static Integer finishMigrationToPaxos(String keyspace, List<TableMigrationState> migratingToPaxos, List<Range<Token>> requestedRanges)
    {
        return finishMigrationTo("Paxos", keyspace, migratingToPaxos, requestedRanges, TableMigrationState::migratingRanges, (tables, intersectingRanges) -> {
            RepairOption repairOption = getRepairOption(tables, intersectingRanges, false, false, true);
            return StorageService.instance.repair(keyspace, repairOption, emptyList()).left;
        }, (cfs, ranges, minEpoch) -> {
            AccordRepair repair = new AccordRepair(SharedContext.Global.instance, cfs, nextTimeUUID(), ranges, All, null);
            AccordRepairResult result = FBUtilities.waitOnFuture(repair.repairAndUpdatePaxos(ImmutableList.of(FBUtilities.getBroadcastAddressAndPort()), ImmediateExecutor.INSTANCE));
            return ConsensusMigrationRepairResult.fromRepair(minEpoch, result, false, false, true, false, false);
        });
    }


    private static List<TableId> keyspacesAndTablesToTableIds(@Nonnull ClusterMetadata cm, @Nonnull List<String> keyspaceNames, @Nonnull Optional<List<String>> maybeTables)
    {
        return keyspacesAndTablesToTableIds(cm, keyspaceNames, maybeTables, Optional.empty());
    }

    private static List<TableId> keyspacesAndTablesToTableIds(@Nonnull ClusterMetadata cm, @Nonnull List<String> keyspaceNames, @Nonnull Optional<List<String>> maybeTables, @Nonnull Optional<Predicate<TableId>> includeTable)
    {
        List<TableId> tableIds = new ArrayList<>();
        for (String keyspaceName : keyspaceNames)
        {
            Optional<Collection<TableId>> maybeTableIds = maybeTables.map(tableNames ->
                    tableNames
                            .stream()
                            .map(tableName -> {
                                TableMetadata tm = cm.schema.getTableMetadata(keyspaceName, tableName);
                                if (tm == null)
                                    throw new IllegalArgumentException(format("Unknown table %s.%s", keyspaceName, tableName));
                                return tm.id;
                            })
                            .collect(toImmutableList()));
            tableIds.addAll(
                    maybeTableIds.orElseGet(() ->
                            cm.schema.getKeyspace(keyspaceName).getColumnFamilyStores()
                                    .stream()
                                    .map(ColumnFamilyStore::getTableId)
                                    .filter(includeTable.orElse(Predicates.alwaysTrue())) // Filter out non-migrating so they don't generate an error
                                    .collect(toImmutableList())));
        }
        return tableIds;
    }

    @Nonnull
    private static RepairOption getRepairOption(Collection<TableMigrationState> tables, List<Range<Token>> intersectingRanges, boolean repairData, boolean repairPaxos, boolean repairAccord)
    {
        boolean primaryRange = false;
        // No need for incremental if data isn't repaired, paxos requires non-incremental for the Paxos repair to propagate at all
        boolean incremental = repairData && !repairPaxos;
        boolean trace = false;
        int numJobThreads = 1;
        boolean pullRepair = false;
        boolean forceRepair = false;
        boolean optimiseStreams = false;
        boolean ignoreUnreplicatedKeyspaces = true;
        boolean dontPurgeTombstones = false;
        RepairOption repairOption = new RepairOption(RepairParallelism.PARALLEL, primaryRange, incremental, trace, numJobThreads, intersectingRanges, pullRepair, forceRepair, PreviewKind.NONE, optimiseStreams, ignoreUnreplicatedKeyspaces, repairData, repairPaxos, dontPurgeTombstones, repairAccord, false);
        tables.forEach(table -> repairOption.getColumnFamilies().add(table.tableName));
        return repairOption;
    }


    // Repair is restricted to local ranges, but manipulating CMS migration state doesn't need to be restricted
    private static @Nonnull List<Range<Token>> maybeRangesToRanges(@Nonnull Optional<String> maybeRangesStr)
    {
        return maybeRangesToRanges(maybeRangesStr, Optional.empty());
    }

    private static @Nonnull List<Range<Token>> maybeRangesToRanges(@Nonnull Optional<String> maybeRangesStr, Optional<List<Range<Token>>> restrictToRanges)
    {
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        Optional<List<Range<Token>>> maybeParsedRanges = maybeRangesStr.map(rangesStr -> ImmutableList.copyOf(RepairOption.parseRanges(rangesStr, partitioner)));
        Token minToken = partitioner.getMinimumToken();
        List<Range<Token>> defaultRanges = restrictToRanges.orElse(ImmutableList.of(new Range(minToken, minToken)));
        List<Range<Token>> ranges = maybeParsedRanges.orElse(defaultRanges);
        checkArgument(ranges.stream().allMatch(range -> defaultRanges.stream().anyMatch(defaultRange -> defaultRange.contains(range))),
                "If ranges are specified each range must be contained within a local range (" + defaultRanges + ") for this node to allow for precise repairs. Specified " + ranges);
        return ranges;
    }
}
