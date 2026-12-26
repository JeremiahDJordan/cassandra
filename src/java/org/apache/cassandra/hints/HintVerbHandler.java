/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cassandra.hints;

import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.WriteOrigin;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.ReplicaBehindSchemaException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.HintsServiceMetrics;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseDialectVersions;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_HINTS_HANDLER;
import static org.apache.cassandra.exceptions.RequestFailureReason.INCOMPATIBLE_SCHEMA;
import static org.apache.cassandra.exceptions.RequestFailureReason.INVALID_ROUTING;
import static org.apache.cassandra.exceptions.RequestFailureReason.REPLICA_BEHIND_SCHEMA;
import static org.apache.cassandra.exceptions.RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM;

/**
 * Verb handler used both for hint dispatch and streaming.
 *
 * With the non-sstable format, we cannot just stream hint sstables on node decommission. So sometimes, at decommission
 * time, we might have to stream hints to a non-owning host (say, if the owning host B is down during decommission of host A).
 * In that case the handler just stores the received hint in its local hint store.
 */
public final class HintVerbHandler implements IVerbHandler<HintMessage>
{
    public static final IVerbHandler<HintMessage> instance = CUSTOM_HINTS_HANDLER.isPresent()
                                                             ? FBUtilities.construct(CUSTOM_HINTS_HANDLER.getString(),
                                                                                     "Custom Hint Verb Handler")
                                                             : new HintVerbHandler();

    private static final Logger logger = LoggerFactory.getLogger(HintVerbHandler.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.SECONDS);

    @Override
    public void doVerb(Message<HintMessage> message)
    {
        UUID hostId = message.payload.hostId;
        Hint hint = message.payload.hint;
        InetAddressAndPort address = HintsEndpointProvider.instance.endpointForHost(hostId);

        // If we see an unknown table id, either the table, or one of the tables in the mutation, had been dropped, or
        // this node hadn't caught up with its creation yet. A hint is written for a table its writer knows, so a table
        // still unknown at the epoch of the sender was dropped, and there is nothing we can really do, or should do,
        // other than log it and go on. Otherwise the hint fails, and the sender sends it again later. For a sender
        // without an epoch (before 6.0, or before CMS initialization), a table still unknown is taken as dropped if
        // this node was past CMS initialization when it decoded the hint, which fences schema changes made through
        // gossip, or else if this node has the schema version the sender gossips. The version goes first, as a schema
        // change makes its tables visible before its version. Not from a DSE peer in a DSE mode, which never has this
        // node's schema version: a hint of an unknown table is then taken as dropped.
        if (message.payload.unknownTableID != null)
        {
            boolean behind = message.epoch().isBefore(Epoch.FIRST)
                             ? (message.payload.decodedAtEpoch.isBefore(Epoch.FIRST)
                                && !(DseCompat.enabled() && DseDialectVersions.isPre40(MessagingService.instance().versions, message.from()))
                                && !HintsEndpointProvider.instance.isSameSchemaVersion(message.from()))
                               || Schema.instance.getTableMetadata(message.payload.unknownTableID) != null
                             : message.payload.decodedAtEpoch.isBefore(message.epoch());
            if (behind)
            {
                NoSpamLogger.log(logger,
                                 NoSpamLogger.Level.INFO,
                                 1,
                                 TimeUnit.SECONDS,
                                 "Rejected a hint from {} for table {}, unknown when decoded (local schema version {})",
                                 message.from(),
                                 message.payload.unknownTableID,
                                 Schema.instance.getVersion());
                if (!message.epoch().isBefore(Epoch.FIRST))
                    ClusterMetadataService.instance().fetchLogFromPeerAsync(message.from(), message.epoch());
                MessagingService.instance().respondWithFailure(INCOMPATIBLE_SCHEMA, message);
                return;
            }
            NoSpamLogger.log(logger,
                             NoSpamLogger.Level.INFO,
                             1,
                             TimeUnit.SECONDS,
                             "Failed to decode and apply a hint for {}: {} - table with id {} is unknown; " +
                             "the hint's updates of other tables, if any, are lost",
                             address,
                             hostId,
                             message.payload.unknownTableID);
            respond(message);
            return;
        }

        // A hint decoded while this node was behind its sender may be from a later version of a table's schema, which
        // this node can't decode, validate (the validation would drop it) or apply with the metadata it decoded it with:
        // it fails, and the sender sends it again once this node has caught up.
        Epoch decodedAt = message.payload.decodedAtEpoch == null ? ClusterMetadata.current().epoch : message.payload.decodedAtEpoch;
        // A sender without an epoch (before 6.0) sends EMPTY, which isn't a position in the metadata log.
        if (message.epoch().isEqualOrAfter(Epoch.FIRST) && message.epoch().isAfter(decodedAt))
        {
            if (message.epoch().isAfter(ClusterMetadata.current().epoch))
                ClusterMetadataService.instance().fetchLogFromPeerAsync(message.from(), message.epoch());
            MessagingService.instance().respondWithFailure(REPLICA_BEHIND_SCHEMA, message);
            return;
        }

        ClusterMetadata metadata = ClusterMetadata.current();
        NodeState localState = metadata.myNodeState();
        // In the gossip modes the sender can be a node that deletes the hints of a node that has left.
        if ((localState == NodeState.LEAVING || localState == NodeState.LEFT) && !metadata.epoch.isBefore(Epoch.FIRST))
        {
            // The new owners may have streamed the data of this node already, and it may not get to send them the hint any
            // more. The sender keeps the hint and writes it for them when this node has left.
            MessagingService.instance().respondWithFailure(INVALID_ROUTING, message);
            return;
        }

        // We must perform validation before applying the hint, and there is no other place to do it other than here.
        // The hint can also be from a later version of a table than its sender's epoch, when the sender wrote it from
        // an update it decoded while it was behind itself, such as a coordinator that was behind committing an accepted
        // Paxos proposal, and a hint without table versions that doesn't decode or validate is taken as from a later
        // version (see PartitionUpdate#validateDecoded): it fails too, and this node catches up to the version it
        // carries. A hint with table versions that doesn't decode never will, and is skipped.
        boolean behind = false;
        try
        {
            if (message.payload.decodeFailure == null)
                hint.mutation.getPartitionUpdates().forEach(PartitionUpdate::validateDecoded);
            else if (message.payload.decodeFailureWithTableVersions)
                throw message.payload.decodeFailure;
            else
                behind = true;
        }
        catch (ReplicaBehindSchemaException e)
        {
            behind = true;
        }
        catch (MarshalException e)
        {
            logger.warn("Failed to validate a hint for {}: {} - skipped", address, hostId);
            respond(message);
            return;
        }
        if (behind)
        {
            ClusterMetadata current = ClusterMetadata.current();
            Epoch serializedAt = hint == null ? null : latestSerializedAt(hint);
            if (serializedAt != null && serializedAt.isAfter(current.epoch))
                ClusterMetadataService.instance().fetchLogFromPeerOrCMSAsync(current, message.from(), serializedAt);
            else if (serializedAt == null)
                NoSpamLogger.log(logger,
                                 NoSpamLogger.Level.INFO,
                                 1,
                                 TimeUnit.SECONDS,
                                 "Refused a hint from {} without table versions that doesn't decode or validate with this node's types; " +
                                 "it is sent again until this node has caught up or the hint expires",
                                 message.from());
            MessagingService.instance().respondWithFailure(REPLICA_BEHIND_SCHEMA, message);
            return;
        }

        metadata = ClusterMetadata.current();
        NodeId localId = metadata.myNodeId();
        if (!hostId.equals(localId.toUUID()) && !hostId.equals(metadata.directory.hostId(localId)))
        {
            // the hint may have been written prior to upgrading, in which case it would be addressing the old
            // host id for its target node. If the id in the hint matches neither the pre-upgrade host id nor the
            // post-upgrade node id for this peer, the node is not the final destination of the hint (must have gotten
            // it from a decommissioning node), so just store it locally, to be delivered later.
            if (HintsService.instance.tryWrite(Collections.singleton(hostId), hint))
                respond(message);
            else
                respondRefused(message);
        }
        else if (!StorageProxy.instance.appliesLocally(hint.mutation))
        {
            // the topology has changed, and we are no longer a replica of the mutation - since we don't know which node(s)
            // it has been handed over to, re-address the hint to all replicas; see CASSANDRA-5902.
            // a hint no replica takes is acknowledged and dropped, as the write path drops a hint for these replicas
            // (StorageProxy.shouldHint): a failure would make the sender resend the page, and hold back its later
            // hints, until the hint expires; only a hint a DSE mode refuses is answered with a failure
            List<UUID> replicas = HintsService.instance.replicasToHint(hint);
            boolean stored = replicas.isEmpty() || HintsService.instance.tryWrite(replicas, hint);
            if (replicas.isEmpty())
                warnEvery(1, TimeUnit.MINUTES,
                          "Dropping a hint from {} for token {} in {}, which this node no longer owns: no replica " +
                          "takes a hint now (hinted handoff disabled for it, down past the hint window, at its hints " +
                          "size limit or not in the ring)",
                          message.from(),
                          hint.mutation.key().getToken(),
                          hint.mutation.getKeyspaceName());

            if (stored)
                respond(message);
            else
                respondRefused(message);
        }
        else
        {
            try
            {
                // the common path - the node is both the destination and a valid replica for the hint.
                // The origin of a replayed hint is the node that held it, which is where the write was
                // coordinated from and so may well be another datacenter; Mutation.filter preserves it across
                // the filtering Hint.applyFuture does.
                hint.mutation.withOrigin(WriteOrigin.fromMessage(message));
                hint.applyFuture().addCallback(
                o -> {
                    HintsServiceMetrics.hintsApplySucceeded.mark();
                    HintsService.instance.writeForPendingReplicas(hint);
                    respond(message);
                },
                e -> {
                    HintsServiceMetrics.hintsApplyFailed.mark();
                    logger.debug("Failed to apply hint", e);
                });
            }
            catch (RetryOnDifferentSystemException e)
            {
                MessagingService.instance().respondWithFailure(RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM, message);
            }
        }
    }

    private static Epoch latestSerializedAt(Hint hint)
    {
        Epoch latest = null;
        for (PartitionUpdate update : hint.mutation.getPartitionUpdates())
        {
            Epoch serializedAt = update.serializedAtEpoch();
            if (serializedAt != null && (latest == null || serializedAt.isAfter(latest)))
                latest = serializedAt;
        }
        return latest;
    }

    private static void respond(Message<HintMessage> respondTo)
    {
        MessagingService.instance().send(respondTo.emptyResponse(), respondTo.from());
    }

    /** Each statement has its own interval: NoSpamLogger.log applies the interval of the first call on the logger. */
    private static void warnEvery(long interval, TimeUnit unit, String message, Object... arguments)
    {
        if (logger.isWarnEnabled())
            noSpamLogger.getStatement(message, unit.toNanos(interval)).warn(arguments);
    }

    /** A hint the DSE 5.1 mode refused to store: the failure keeps it at the sender. */
    private static void respondRefused(Message<HintMessage> respondTo)
    {
        MessagingService.instance().send(respondTo.failureResponse(RequestFailureReason.UNKNOWN), respondTo.from());
    }
}
