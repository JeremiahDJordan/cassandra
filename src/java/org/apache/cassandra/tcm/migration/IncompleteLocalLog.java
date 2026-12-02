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
package org.apache.cassandra.tcm.migration;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.DistributedMetadataLogKeyspace;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.BallotGenerator;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.cms.Initialize;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.SyncUtil;

import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;

/**
 * A local metadata log that holds part of an initialization of the metadata service: its first entry,
 * {@code PRE_INITIALIZE_CMS}, alone, or entries after {@link Epoch#FIRST} without it and without a snapshot. From its
 * own files a node can't tell whether such an initialization committed, so it refuses to start, with the steps for its
 * role, and deletes nothing unless it is started with {@code cassandra.discard_incomplete_cms_initialization}.
 */
public final class IncompleteLocalLog
{
    private static final Logger logger = LoggerFactory.getLogger(IncompleteLocalLog.class);

    private static final Epoch INITIALIZATION = Epoch.FIRST.nextEpoch();

    /** What the local metadata log holds, read without changing it. */
    public static class Contents
    {
        public final StartupAdmission.LocalLog log;
        /** Whether the log is {@code PRE_INITIALIZE_CMS} at {@link Epoch#FIRST} alone. */
        public final boolean lonePreInitialize;
        /** The node that the {@code PRE_INITIALIZE_CMS} entry names, if there is one. */
        @Nullable
        public final InetAddressAndPort initiator;
        /** The members of the metadata service that an {@code INITIALIZE_CMS} entry names, if it is read. */
        @Nullable
        public final Set<InetAddressAndPort> initializedMembers;

        public Contents(StartupAdmission.LocalLog log,
                        boolean lonePreInitialize,
                        @Nullable InetAddressAndPort initiator,
                        @Nullable Set<InetAddressAndPort> initializedMembers)
        {
            this.log = log;
            this.lonePreInitialize = lonePreInitialize;
            this.initiator = initiator;
            this.initializedMembers = initializedMembers;
        }
    }

    private IncompleteLocalLog()
    {
    }

    public static Contents read()
    {
        if (SystemKeyspace.findLastSnapshot() != null)
            return new Contents(StartupAdmission.LocalLog.COMPLETE, false, null, null);

        // the log orders its partitions from the latest epoch
        UntypedResultSet latest = executeInternal(String.format("SELECT epoch, kind FROM %s.%s LIMIT 2",
                                                                SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.METADATA_LOG));
        if (latest.isEmpty())
            return new Contents(StartupAdmission.LocalLog.NONE, false, null, null);

        UntypedResultSet.Row first = entry(Epoch.FIRST);
        InetAddressAndPort initiator = null;
        if (first != null && kind(first) == Transformation.Kind.PRE_INITIALIZE_CMS && first.has("transformation"))
        {
            try
            {
                initiator = ((PreInitialize) Transformation.Kind.PRE_INITIALIZE_CMS.fromVersionedBytes(first.getBytes("transformation"))).addr;
            }
            catch (Throwable t)
            {
                logger.warn("Can't read the PRE_INITIALIZE_CMS entry of the local metadata log", t);
            }
        }

        boolean lonePreInitialize = latest.size() == 1 && first != null && kind(first) == Transformation.Kind.PRE_INITIALIZE_CMS;
        if (lonePreInitialize)
            return new Contents(StartupAdmission.LocalLog.INCOMPLETE, true, initiator, null);
        if (first == null)
            return new Contents(StartupAdmission.LocalLog.INCOMPLETE, false, null, initializedMembers());
        return new Contents(StartupAdmission.LocalLog.COMPLETE, false, initiator, null);
    }

    /**
     * The members of the metadata service when it was initialized, from the {@code INITIALIZE_CMS} entry, or null if
     * there is none or it can't be read.
     */
    @Nullable
    private static Set<InetAddressAndPort> initializedMembers()
    {
        UntypedResultSet.Row entry = entry(INITIALIZATION);
        if (entry == null || kind(entry) != Transformation.Kind.INITIALIZE_CMS || !entry.has("transformation"))
            return null;
        try
        {
            ClusterMetadata initialized = ((Initialize) Transformation.Kind.INITIALIZE_CMS.fromVersionedBytes(entry.getBytes("transformation"))).baseState();
            Set<InetAddressAndPort> members = new HashSet<>();
            for (NodeId member : initialized.cmsMembership.fullMembers())
                members.add(initialized.directory.endpoint(member));
            return members;
        }
        catch (Throwable t)
        {
            logger.warn("Can't read the INITIALIZE_CMS entry of the local metadata log", t);
            return null;
        }
    }

    @Nullable
    private static UntypedResultSet.Row entry(Epoch epoch)
    {
        UntypedResultSet rows = executeInternal(String.format("SELECT kind, transformation FROM %s.%s WHERE epoch = ?",
                                                              SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.METADATA_LOG),
                                                epoch.getEpoch());
        return rows.isEmpty() ? null : rows.one();
    }

    @Nullable
    private static Transformation.Kind kind(UntypedResultSet.Row row)
    {
        return row.has("kind") ? Transformation.Kind.fromId(row.getInt("kind")) : null;
    }

    /**
     * Whether the steps of {@link #refusal} still work while the log's entries are also in commit log segments that a
     * refused start kept: only the discard of a lone {@code PRE_INITIALIZE_CMS} entry naming this node, which runs before
     * the replay. Moving the log's sstables aside leaves the segments to restore the log at the next start.
     */
    public static boolean recoverableWithKeptSegments(Contents contents)
    {
        return contents.lonePreInitialize && FBUtilities.getBroadcastAddressAndPort().equals(contents.initiator);
    }

    /**
     * The startup error for an incomplete log that the commit log replay restored, whose segments the refused start
     * keeps: the steps that work while every start replays them.
     */
    public static String refusalAfterReplay(Contents contents)
    {
        if (recoverableWithKeptSegments(contents))
            return refusal(contents, true);
        StringBuilder message = describe(contents);
        message.append("Its entries are in the commit log segments that this start kept, which every start replays. ");
        boolean member = contents.initializedMembers == null || contents.initializedMembers.contains(FBUtilities.getBroadcastAddressAndPort());
        if (contents.lonePreInitialize || !member)
            return message.append("The initialization committed, since this node received it: replace this node with the ordinary " +
                                  "procedure.")
                          .toString();
        return message.append("If another node has a cluster metadata log (`nodetool cms describe` shows an epoch after 1), replace " +
                              "this node with the ordinary procedure; if no node has one, keep this node down with its files intact " +
                              "for recovery with assistance.")
                      .toString();
    }

    /**
     * The startup error for an incomplete log: what the log holds and the steps for this node's role.
     */
    public static String refusal(Contents contents, boolean bootedBefore)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        String discard = CassandraRelevantProperties.DISCARD_INCOMPLETE_CMS_INITIALIZATION.getKey();
        String unsafeBoot = CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA.getKey();
        StringBuilder message = describe(contents);

        String moveAside = "move this node's local_metadata_log and metadata_snapshots sstables (system keyspace) aside";
        String otherNode = String.format("The initialization committed, since this node received it: %s and start it, and it catches " +
                                         "up from the cluster metadata log; or replace it with the ordinary procedure.", moveAside);
        if (contents.lonePreInitialize)
        {
            if (!self.equals(contents.initiator))
                return message.append(otherNode).toString();
            if (!bootedBefore)
                return message.append(String.format("1. If any other node has finished starting, it has a cluster metadata log: run " +
                                                     "`nodetool cms dump` on it, copy to this node the file whose path it prints, then start " +
                                                     "this node once with -D%s=<the copy's path> " +
                                                     "and remove the property afterwards. " +
                                                     "2. Otherwise start this node once with -D%s=true, remove the property afterwards, " +
                                                     "and restart the other nodes.",
                                                     unsafeBoot, discard))
                              .toString();
            return message.append(String.format("1. Run `nodetool cms describe` on every other node. If any node is down or doesn't answer, " +
                                                 "start it first: nothing below applies until every node has answered. " +
                                                 "2. If any node has a cluster metadata log (an epoch after 1), the initialization committed: " +
                                                 "run `nodetool cms dump` on that node, copy to this node the file whose path it prints, " +
                                                 "then start this node once with -D%s=<the copy's path> " +
                                                 "and remove the property afterwards. " +
                                                 "3. If no node has one, the initialization took effect nowhere else: start this node once " +
                                                 "with -D%s=true and remove the property afterwards. If another node that took part hasn't " +
                                                 "restarted since, it still waits for this attempt: run `nodetool cms abortinitialization " +
                                                 "--initiator %s` once, on one such node. Then retry `nodetool cms initialize`.",
                                                 unsafeBoot, discard, self))
                          .toString();
        }

        String initiator = String.format("If another node has a cluster metadata log (`nodetool cms describe` shows an epoch after 1), " +
                                         "%s, run `nodetool cms dump` on that node, copy to this node the file whose path it prints, " +
                                         "and start this node once with -D%s=<the copy's path> " +
                                         "and remove the property afterwards. " +
                                         "If no node has one, keep this node down with its files intact for recovery with assistance.",
                                         moveAside, unsafeBoot);
        if (contents.initializedMembers == null)
            return message.append("If this node started the initialization (it is the only member of the cluster metadata service " +
                                  "that `nodetool cms describe` lists on a node with a cluster metadata log): ")
                          .append(initiator)
                          .append(" Otherwise: ")
                          .append(otherNode)
                          .toString();
        return message.append(contents.initializedMembers.contains(self) ? initiator : otherNode).toString();
    }

    private static StringBuilder describe(Contents contents)
    {
        StringBuilder message = new StringBuilder();
        message.append("The local cluster metadata log holds an incomplete initialization of the cluster metadata service: ");
        if (contents.lonePreInitialize)
            message.append("only its first entry, PRE_INITIALIZE_CMS, ")
                   .append(contents.initiator == null ? "which names no node" : "started by " + contents.initiator);
        else
            message.append("entries after epoch 1 without epoch 1");
        return message.append(". This node can't tell from its own files whether the initialization committed, so it doesn't start, " +
                              "and nothing was deleted. ");
    }

    /**
     * Discards a lone {@code PRE_INITIALIZE_CMS} entry that names this node, so that the node starts as one without a
     * log: the entry is deleted, and the entry after it and the metadata keyspace's rows in the schema tables too, so
     * that their copies in the commit log stay shadowed after replay; this node's Paxos state of the first two epochs of
     * the distributed log gets a later empty commit, so that a retry doesn't complete a proposal of this attempt; the
     * metadata keyspace's data is removed. The entry is deleted once the rest is durable, so that a discard that stopped
     * part way runs again at the next start with the property.
     */
    public static void discard(Contents contents) throws StartupException
    {
        String property = CassandraRelevantProperties.DISCARD_INCOMPLETE_CMS_INITIALIZATION.getKey();
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        if (contents.log != StartupAdmission.LocalLog.INCOMPLETE)
            throw new StartupException(StartupException.ERR_WRONG_DISK_STATE,
                                       String.format("-D%s is set, but the local cluster metadata log holds no incomplete initialization " +
                                                     "of the cluster metadata service; remove the property", property));
        if (!contents.lonePreInitialize || !self.equals(contents.initiator))
            throw new StartupException(StartupException.ERR_WRONG_DISK_STATE,
                                       String.format("-D%s discards only a local cluster metadata log that holds PRE_INITIALIZE_CMS alone, " +
                                                     "naming this node; %s",
                                                     property, refusal(contents, SystemKeyspace.getLocalHostId() != null)));

        logger.warn("Discarding the incomplete initialization of the cluster metadata service that this node started, as -D{} asks", property);
        for (Epoch epoch : new Epoch[]{ Epoch.FIRST, INITIALIZATION })
        {
            // an empty commit at a later ballot, after which a retry ignores the proposal this node accepted
            TableMetadata log = DistributedMetadataLogKeyspace.Log;
            DecoratedKey key = log.partitioner.decorateKey(LongType.instance.decompose(epoch.getEpoch()));
            SystemKeyspace.savePaxosCommit(new Commit(BallotGenerator.Global.nextBallot(Ballot.Flag.GLOBAL), PartitionUpdate.emptyUpdate(log, key)));
        }
        for (String table : SchemaKeyspaceTables.ALL)
            executeInternal(String.format("DELETE FROM %s.%s WHERE keyspace_name = ?", SchemaConstants.SCHEMA_KEYSPACE_NAME, table),
                            SchemaConstants.METADATA_KEYSPACE_NAME);
        Keyspace.open(SchemaConstants.SCHEMA_KEYSPACE_NAME).getColumnFamilyStores().forEach(cfs -> cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.INTERNALLY_FORCED));
        for (File location : DatabaseDescriptor.getAllDataFileLocations())
        {
            File directory = new File(location, SchemaConstants.METADATA_KEYSPACE_NAME);
            if (directory.exists())
            {
                logger.info("Removing {}", directory);
                directory.deleteRecursive();
                SyncUtil.trySyncDir(location);
            }
        }
        // the Paxos state is flushed later, as its uncommitted tracker isn't set up this early: until then the commit
        // log holds it
        try
        {
            CommitLog.instance.sync(true);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, DatabaseDescriptor.getCommitLogLocation());
        }
        for (Epoch epoch : new Epoch[]{ Epoch.FIRST, INITIALIZATION })
            executeInternal(String.format("DELETE FROM %s.%s WHERE epoch = ?", SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.METADATA_LOG),
                            epoch.getEpoch());
        Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.METADATA_LOG).forceBlockingFlush(ColumnFamilyStore.FlushReason.INTERNALLY_FORCED);
    }
}
