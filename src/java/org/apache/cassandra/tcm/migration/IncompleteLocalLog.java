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
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.DistributedMetadataLogKeyspace;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.BallotGenerator;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;

/**
 * A local metadata log that holds part of an initialization of the metadata service: its first entry,
 * {@code PRE_INITIALIZE_CMS}, alone, or entries after {@link Epoch#FIRST} without it and without a snapshot. From its
 * own files a node can't tell whether such an initialization committed, so it refuses to start, and deletes nothing
 * unless it is started with {@code cassandra.discard_incomplete_cms_initialization}.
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

        public Contents(StartupAdmission.LocalLog log, boolean lonePreInitialize, @Nullable InetAddressAndPort initiator)
        {
            this.log = log;
            this.lonePreInitialize = lonePreInitialize;
            this.initiator = initiator;
        }
    }

    private IncompleteLocalLog()
    {
    }

    public static Contents read()
    {
        if (SystemKeyspace.findLastSnapshot() != null)
            return new Contents(StartupAdmission.LocalLog.COMPLETE, false, null);

        // the log orders its partitions from the latest epoch
        UntypedResultSet latest = executeInternal(String.format("SELECT epoch, kind FROM %s.%s LIMIT 2",
                                                                SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.METADATA_LOG));
        if (latest.isEmpty())
            return new Contents(StartupAdmission.LocalLog.NONE, false, null);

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
            return new Contents(StartupAdmission.LocalLog.INCOMPLETE, true, initiator);
        if (first == null)
            return new Contents(StartupAdmission.LocalLog.INCOMPLETE, false, null);
        return new Contents(StartupAdmission.LocalLog.COMPLETE, false, initiator);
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
     * The startup error for an incomplete log: what the log holds, and where its steps are documented.
     */
    public static String refusal(Contents contents)
    {
        StringBuilder message = new StringBuilder();
        message.append("The local cluster metadata log holds an incomplete initialization of the cluster metadata service: ");
        if (contents.lonePreInitialize)
            message.append("only its first entry, PRE_INITIALIZE_CMS, ")
                   .append(contents.initiator == null ? "which names no node" : "started by " + contents.initiator);
        else
            message.append("entries after epoch 1 without epoch 1");
        return message.append(". This node can't tell from its own files whether the initialization committed, so it doesn't start, " +
                              "and nothing was deleted. Follow the steps for this error in the upgrade notes (NEWS.txt, " +
                              "`nodetool cms initialize`)")
                      .toString();
    }

    /**
     * Discards a lone {@code PRE_INITIALIZE_CMS} entry that names this node, so that the node starts as one without a
     * log: the entry is deleted, and the entry after it and the metadata keyspace's rows in the schema tables too, so
     * that their copies in the commit log stay shadowed after replay; this node's Paxos state of the first two epochs of
     * the distributed log gets a later empty commit, so that a retry doesn't complete a proposal of this attempt; the
     * metadata keyspace's data is removed.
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
                                                     property, refusal(contents)));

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
            }
        }
        for (Epoch epoch : new Epoch[]{ Epoch.FIRST, INITIALIZATION })
            executeInternal(String.format("DELETE FROM %s.%s WHERE epoch = ?", SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.METADATA_LOG),
                            epoch.getEpoch());
        Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.METADATA_LOG).forceBlockingFlush(ColumnFamilyStore.FlushReason.INTERNALLY_FORCED);
    }
}
