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
package org.apache.cassandra.db;

import java.util.Map;
import java.util.Set;

import com.google.common.base.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.CoordinatorBehindException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.InvalidRoutingException;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.metrics.TCMMetrics;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.SensorsCustomParams;
import org.apache.cassandra.sensors.SensorsFactory;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.exceptions.RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM;

public class ReadCommandVerbHandler implements IVerbHandler<ReadCommand>
{
    public static final ReadCommandVerbHandler instance = new ReadCommandVerbHandler();

    private static final Logger logger = LoggerFactory.getLogger(ReadCommandVerbHandler.class);

    public ReadResponse doRead(ReadCommand command, boolean trackRepairedData)
    {
        return doRead(command, trackRepairedData, MessagingService.current_version);
    }

    private static ReadResponse doRead(ReadCommand command, boolean trackRepairedData, int version)
    {
        ReadResponse response;
        try (ReadExecutionController controller = command.executionController(trackRepairedData);
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            response = version < MessagingService.VERSION_40
                       ? command.createResponse(iterator, controller.getRepairedDataInfo(), version)
                       : command.createResponse(iterator, controller.getRepairedDataInfo());
        }

        return response;
    }

    public static void checkReadiness(TableMetadata metadata)
    {
        if (metadata.isVirtual())
        {
            if (StorageService.instance.isBootstrapMode())
            {
                throw new RuntimeException("Cannot service reads while bootstrapping!");
            }
        }
        else
        {
            ColumnFamilyStore cfs = Keyspace.openAndGetStore(metadata);
            if (!cfs.isReadyToServeData())
            {
                throw new RuntimeException("Cannot service reads while bootstrapping!");
            }
        }
    }

    public void doVerb(Message<ReadCommand> message)
    {
        if (message.epoch().isAfter(Epoch.EMPTY))
        {
            ClusterMetadata metadata = ClusterMetadata.current();
            // check schema version first to make sure that keyspace exists
            metadata = checkSchemaVersion(metadata, message);
            metadata = checkTokenOwnership(metadata, message);
        }

        checkReadiness(message.payload.metadata());

        MessageParams.reset();

        ReadCommand command = message.payload;

        // Initialize the sensor and set ExecutorLocals
        RequestSensors requestSensors = SensorsFactory.instance.createRequestSensors(Set.of(command.metadata().keyspace));
        Context context = Context.from(command);
        requestSensors.registerSensor(context, Type.READ_BYTES);
        RequestTracker.instance.set(requestSensors);

        // Initialize internode bytes with the inbound message size:
        requestSensors.registerSensor(context, Type.INTERNODE_BYTES);
        requestSensors.incrementSensor(context, Type.INTERNODE_BYTES, message.payloadSize(MessagingService.current_version));

        long timeout = message.expiresAtNanos() - message.createdAtNanos();
        command.setMonitoringTime(message.createdAtNanos(), message.isCrossNode(), timeout, DatabaseDescriptor.getSlowQueryTimeout(NANOSECONDS));

        if (message.trackWarnings())
            command.trackWarnings();

        if (command.isTopK() && command instanceof PartitionRangeReadCommand)
            ((PartitionRangeReadCommand) command).setReplicatedRanges(message.header.customParams());

        // Replicas can relax the filtering of reads that need reconciliation (see RowFilter#isStrict), but only if the
        // coordinator asks for it, as it then filters the reconciled rows.
        if (!command.rowFilter().isStrict())
        {
            if (coordinatorAsksForNonStrictFiltering(message))
            {
                command.allowNonStrictFiltering();
            }
            else
            {
                command.requireStrictFiltering();
                Tracing.trace("Filtering strictly, because coordinator {} doesn't ask for non-strict filtering",
                              message.from());
            }
        }

        // Replicas return static candidates (see ReadCommand#returnsStaticCandidates) only if the coordinator asks for
        // them, as it then filters the reconciled rows and counts the candidates as the replicas do.
        if (command.rowFilter().canReturnStaticCandidates() && coordinatorAsksForStaticCandidates(message))
            command.allowStaticCandidates();

        ReadResponse response;
        long readStartNanos = Clock.Global.nanoTime();
        try
        {
            // DSE compatibility mode: the data for a pre-4.0 coordinator is built at its version
            int version = DseCompat.enabled() && !command.isDigestQuery()
                          ? MessagingService.instance().versions.get(message.from())
                          : MessagingService.current_version;
            response = doRead(command, message.trackRepairedData(), version);
        }
        catch (RejectException e)
        {
            // TombstoneOverwhelmingException should always be propagated as a failure,
            // even when tracking warnings, as it indicates a guardrail violation that
            // must be reported to the client
            if (!command.isTrackingWarnings() || e instanceof TombstoneOverwhelmingException)
                throw e;

            // make sure to log as the exception is swallowed
            logger.error(e.getMessage());

            response = command.createEmptyResponse();
            Message<ReadResponse> reply = message.responseWith(response);
            reply = MessageParams.addToMessage(reply);

            MessagingService.instance().send(reply, message.from());
            return;
        }
        catch (RetryOnDifferentSystemException e)
        {
            logger.debug("Responding with retry on different system");
            MessagingService.instance().respondWithFailure(RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM, message);
            Tracing.trace("Payload application resulted in RetryOnDifferentSysten");
            return;
        }
        catch (AssertionError t)
        {
            throw new AssertionError(String.format("Caught an error while trying to process the command: %s", command.toRedactedCQLString()), t);
        }
        catch (QueryCancelledException e)
        {
            logger.debug("Query cancelled (timeout)", e);
            response = null;
            Preconditions.checkState(!command.isCompleted(), "Read marked as completed despite being aborted by timeout to table %s", command.metadata());
        }

        if (command.complete())
        {
            long readElapsedNanos = Clock.Global.nanoTime() - readStartNanos;
            requestSensors.registerSensor(context, Type.READ_EXECUTION_TIME);
            requestSensors.incrementSensor(context, Type.READ_EXECUTION_TIME, readElapsedNanos);

            Message.Builder<ReadResponse> replyBuilder = message.responseWithBuilder(response);
            int size = replyBuilder.currentPayloadSize(MessagingService.current_version);
            requestSensors.incrementSensor(context, Type.INTERNODE_BYTES, size);
            requestSensors.syncAllSensors();
            SensorsCustomParams.addSensorsToInternodeResponse(requestSensors, replyBuilder);

            Tracing.trace("Enqueuing response to {}", message.from());
            Message<ReadResponse> reply = replyBuilder.build();
            reply = MessageParams.addToMessage(reply);
            MessagingService.instance().send(reply, message.from());
        }
        else
        {
            Tracing.trace("Discarding partial response to {} (timed out)", message.from());
            MessagingService.instance().metrics.recordDroppedMessage(message, message.elapsedSinceCreated(NANOSECONDS), NANOSECONDS);
        }
    }

    /**
     * Whether the coordinator of a read whose row filter isn't strict asks the replicas to relax it, because it filters
     * the reconciled rows (CASSANDRA-19018): with {@link ReadCommand#NON_STRICT_FILTERING_PARAM}, or, from the
     * coordinators on the Apache Cassandra versions, which don't send it, by sending a read they filter that way.
     * Coordinators on {@link MessagingService#VERSION_60} filter the reconciled rows of every read that needs
     * reconciliation, and those on {@link MessagingService#VERSION_50} of their range reads, which carry every SAI query
     * they count as non-strict. Their single-partition reads stay strict: those of the queries they count as strict
     * return a replica's rows unfiltered when the digests of the replica responses match, and the others, that fetch
     * more rows of a partition after a short read of a range read, can't be told apart from them. So do their range
     * reads with an IN, which they never relax, and whose reconciled rows they don't check against the IN when another
     * restriction uses an index with an analyzer. Other coordinators that don't send the parameter get strict filtering.
     */
    private static boolean coordinatorAsksForNonStrictFiltering(Message<ReadCommand> message)
    {
        int version = message.payload.receivedAtVersion();
        if (version == MessagingService.VERSION_60)
            return true;
        if (version == MessagingService.VERSION_50)
            return message.payload instanceof PartitionRangeReadCommand && !message.payload.rowFilter().hasInExpression();
        Map<String, byte[]> customParams = message.header.customParams();
        return customParams != null && customParams.containsKey(ReadCommand.NON_STRICT_FILTERING_PARAM);
    }

    private ClusterMetadata checkSchemaVersion(ClusterMetadata metadata, Message<ReadCommand> message)
    {
        ReadCommand readCommand = message.payload;

        if (SchemaConstants.isSystemKeyspace(readCommand.metadata().keyspace) ||
            readCommand.serializedAtEpoch() == null) // don't try to catch up with pre-5.0 nodes
            return metadata;

        Keyspace ks = metadata.schema.getKeyspace(readCommand.metadata().keyspace);
        ColumnFamilyStore cfs = ks != null ? ks.getColumnFamilyStore(readCommand.metadata().id) : null;
        Epoch localComparisonEpoch = metadata.epoch;
        if (cfs != null)
            localComparisonEpoch = cfs.metadata().epoch;

        if (localComparisonEpoch.isBefore(readCommand.serializedAtEpoch()))
            metadata = ClusterMetadataService.instance().fetchLogFromPeerOrCMS(metadata, message.from(), message.epoch());
        else if (localComparisonEpoch.isAfter(readCommand.serializedAtEpoch()))
        {
            TCMMetrics.instance.coordinatorBehindSchema.mark();
            throw new CoordinatorBehindException(String.format("Coordinator schema for %s.%s with epoch %s is behind our schema %s",
                                                               message.payload.metadata().keyspace,
                                                               message.payload.metadata().name,
                                                               readCommand.serializedAtEpoch(),
                                                               localComparisonEpoch));
        }
        ks = metadata.schema.getKeyspace(readCommand.metadata().keyspace);
        if (ks == null || ks.getColumnFamilyStore(readCommand.metadata().id) == null)
            throw new IllegalStateException("Unknown table " + readCommand.metadata().id +" after fetching remote log entries");
        return metadata;
    }

    /**
     * Whether the coordinator of a read asks the replicas for its static candidates with
     * {@link ReadCommand#STATIC_CANDIDATES_PARAM}. Other coordinators, including Apache Cassandra's and earlier
     * DataStax releases, don't send the parameter and get strict filtering.
     */
    private static boolean coordinatorAsksForStaticCandidates(Message<ReadCommand> message)
    {
        Map<String, byte[]> customParams = message.header.customParams();
        return customParams != null && customParams.containsKey(ReadCommand.STATIC_CANDIDATES_PARAM);
    }

    private ClusterMetadata checkTokenOwnership(ClusterMetadata metadata, Message<ReadCommand> message)
    {
        ReadCommand command = message.payload;

        if (command.metadata().isVirtual())
            return metadata;

        // Some read commands may be sent using an older Epoch intentionally so validating using the current Epoch
        // doesn't work
        if (command.potentialTxnConflicts().allowed)
            return metadata;

        // Top-K range reads are sent once to each node, for all ranges
        if (command.isTopK() && !(command instanceof SinglePartitionReadCommand))
            return metadata;

        if (command instanceof SinglePartitionReadCommand)
        {
            Token token = ((SinglePartitionReadCommand)command).partitionKey().getToken();
            Replica localReplica = getLocalReplica(metadata, token, command.metadata().keyspace);
            if (localReplica == null)
            {
                metadata = ClusterMetadataService.instance().fetchLogFromPeerOrCMS(metadata, message.from(), message.epoch());
                localReplica = getLocalReplica(metadata, token, command.metadata().keyspace);
            }
            if (localReplica == null)
            {
                StorageService.instance.incOutOfRangeOperationCount();
                Keyspace.open(command.metadata().keyspace).metric.outOfRangeTokenReads.inc();
                throw InvalidRoutingException.forTokenRead(message.from(), token, metadata.epoch, message.payload);
            }

            if (!command.acceptsTransient() && localReplica.isTransient())
            {
                MessagingService.instance().metrics.recordDroppedMessage(message, message.elapsedSinceCreated(NANOSECONDS), NANOSECONDS);
                throw new InvalidRequestException(String.format("Attempted to serve %s data request from %s node in %s",
                                                                command.acceptsTransient() ? "transient" : "full",
                                                                localReplica.isTransient() ? "transient" : "full",
                                                                this));
            }
        }
        else if (command instanceof MultiRangeReadCommand)
        {
            // a range checked against older metadata is checked again if a later range needed newer metadata
            Epoch checkedAt;
            do
            {
                checkedAt = metadata.epoch;
                for (DataRange dataRange : ((MultiRangeReadCommand) command).ranges())
                    metadata = checkRangeOwnership(metadata, message, dataRange.keyRange());
            }
            while (metadata.epoch.isAfter(checkedAt));
        }
        else
        {
            metadata = checkRangeOwnership(metadata, message, ((PartitionRangeReadCommand) command).dataRange().keyRange());
        }
        return metadata;
    }

    private ClusterMetadata checkRangeOwnership(ClusterMetadata metadata, Message<ReadCommand> message, AbstractBounds<PartitionPosition> range)
    {
        ReadCommand command = message.payload;

        // TODO: preexisting issue: for the range queries or queries that span multiple replicas, we can only make requests where the right token is owned, but not the left one
        Replica maxTokenLocalReplica = getLocalReplica(metadata, range.right.getToken(), command.metadata().keyspace);
        if (maxTokenLocalReplica == null)
        {
            metadata = ClusterMetadataService.instance().fetchLogFromPeerOrCMS(metadata, message.from(), message.epoch());
            maxTokenLocalReplica = getLocalReplica(metadata, range.right.getToken(), command.metadata().keyspace);
        }
        if (maxTokenLocalReplica == null)
        {
            StorageService.instance.incOutOfRangeOperationCount();
            Keyspace.open(command.metadata().keyspace).metric.outOfRangeTokenReads.inc();
            throw InvalidRoutingException.forRangeRead(message.from(), range, metadata.epoch, message.payload);
        }


        // TODO: preexisting issue: we should change the whole range for transient-ness, not just the right token
        if (command.acceptsTransient() != maxTokenLocalReplica.isTransient())
        {
            MessagingService.instance().metrics.recordDroppedMessage(message, message.elapsedSinceCreated(NANOSECONDS), NANOSECONDS);
            throw new InvalidRequestException(String.format("Attempted to serve %s data request from %s node in %s",
                                                            command.acceptsTransient() ? "transient" : "full",
                                                            maxTokenLocalReplica.isTransient() ? "transient" : "full",
                                                            this));
        }
        return metadata;
    }

    private static Replica getLocalReplica(ClusterMetadata metadata, Token token, String keyspace)
    {
        return metadata
               .placement(metadata.schema.getKeyspaces().getNullable(keyspace).params.replication)
               .reads
               .forToken(token)
               .get()
               .lookup(FBUtilities.getBroadcastAddressAndPort());
    }
}
