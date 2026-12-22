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

package org.apache.cassandra.service.reads.trie;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.SensorsCustomParams;
import org.apache.cassandra.sensors.SensorsFactory;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.NoSpamLogger;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Verb handlers for `TRIE_READ_REQ`, `TRIE_RANGE_REQ`, and `TRIE_DELETION_CHECK_REQ`.
public final class TrieReadVerbHandlers
{
    private static final Logger logger = LoggerFactory.getLogger(TrieReadVerbHandlers.class);
    private static final String OUT_OF_RANGE_LOG = "Receiving trie read(s) for token(s) neither owned nor pending. Example: from {} for token {} in {}.{}";

    public static volatile IVerbHandler<ReadCommand> readHandler = TrieReadVerbHandlers::handleRead;
    public static volatile IVerbHandler<TrieDeletionCheckRequest> deletionCheckHandler = TrieReadVerbHandlers::handleDeletionCheck;

    public static final IVerbHandler<ReadCommand> READ_DISPATCHER = msg -> readHandler.doVerb(msg);
    public static final IVerbHandler<TrieDeletionCheckRequest> DELETION_CHECK_DISPATCHER = msg -> deletionCheckHandler.doVerb(msg);

    private TrieReadVerbHandlers()
    {
    }

    private static void handleRead(Message<ReadCommand> message)
    {
        ReadCommand command = message.payload;
        TableMetadata metadata = command.metadata();
        ColumnFamilyStore cfs = Keyspace.openAndGetStore(metadata);
        if (!cfs.isReadyToServeData())
            throw new RuntimeException("Cannot service trie reads while bootstrapping!");

        if (command.isSinglePartitionRead())
        {
            DecoratedKey key = ((SinglePartitionReadCommand) command).partitionKey();
            if (!metadata.isVirtual() && isOutOfRangeRead(metadata.keyspace, key))
            {
                StorageService.instance.incOutOfRangeOperationCount();
                Keyspace.open(metadata.keyspace).metric.outOfRangeTokenReads.inc();
                if (DatabaseDescriptor.getLogOutOfTokenRangeRequests())
                {
                    NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.SECONDS, OUT_OF_RANGE_LOG,
                                     message.from(), key.getToken(), metadata.keyspace, metadata.name);
                }
                if (DatabaseDescriptor.getRejectOutOfTokenRangeRequests())
                    return;
            }
        }

        validateRowFilter(command, cfs);

        MessageParams.reset();

        RequestSensors requestSensors = SensorsFactory.instance.createRequestSensors(Set.of(metadata.keyspace));
        Context context = Context.from(command);
        requestSensors.registerSensor(context, Type.READ_BYTES);
        RequestTracker.instance.set(requestSensors);
        requestSensors.registerSensor(context, Type.INTERNODE_BYTES);
        requestSensors.incrementSensor(context, Type.INTERNODE_BYTES, message.payloadSize(MessagingService.current_version));

        long timeout = message.expiresAtNanos() - message.createdAtNanos();
        command.setMonitoringTime(message.createdAtNanos(), message.isCrossNode(), timeout, DatabaseDescriptor.getSlowQueryTimeout(NANOSECONDS));

        if (message.trackWarnings())
            command.trackWarnings();

        if (command.isTopK() && command instanceof PartitionRangeReadCommand)
            ((PartitionRangeReadCommand) command).setReplicatedRanges(message.header.customParams());

        TrieReadResponse response;
        long readStartNanos = Clock.Global.nanoTime();
        try (ReadExecutionController controller = command.executionController(false))
        {
            response = TrieLocalReadExecutor.execute(command, cfs, controller);
        }
        catch (RejectException e)
        {
            if (!command.isTrackingWarnings() || e instanceof TombstoneOverwhelmingException)
                throw e;

            logger.error(e.getMessage());
            TrieReadResponse empty = emptyResponse(command, metadata);
            Message<TrieReadResponse> reply = MessageParams.addToMessage(message.responseWith(empty));
            MessagingService.instance().send(reply, message.from());
            return;
        }
        catch (AssertionError t)
        {
            throw new AssertionError(String.format("Caught an error while trying to process trie read command: %s", command.toRedactedCQLString()), t);
        }
        catch (QueryCancelledException e)
        {
            logger.debug("Trie read query cancelled (timeout)", e);
            response = null;
            assert !command.isCompleted() : "Trie read marked as completed despite being aborted by timeout to table " + metadata;
        }

        if (command.complete())
        {
            long readElapsedNanos = Clock.Global.nanoTime() - readStartNanos;
            requestSensors.registerSensor(context, Type.READ_EXECUTION_TIME);
            requestSensors.incrementSensor(context, Type.READ_EXECUTION_TIME, readElapsedNanos);

            Message.Builder<TrieReadResponse> replyBuilder = message.responseWithBuilder(response);
            int size = replyBuilder.currentPayloadSize(MessagingService.current_version);
            requestSensors.incrementSensor(context, Type.INTERNODE_BYTES, size);
            requestSensors.syncAllSensors();
            SensorsCustomParams.addSensorsToInternodeResponse(requestSensors, replyBuilder);

            Tracing.trace("Enqueuing trie read response to {}", message.from());
            Message<TrieReadResponse> reply = MessageParams.addToMessage(replyBuilder.build());
            MessagingService.instance().send(reply, message.from());
        }
        else
        {
            Tracing.trace("Discarding partial trie read response to {} (timed out)", message.from());
            MessagingService.instance().metrics.recordDroppedMessage(message, message.elapsedSinceCreated(NANOSECONDS), NANOSECONDS);
        }
    }

    /// Trie reads evaluate row filters only through SAI, so any other filter must fail the read rather than be ignored.
    @VisibleForTesting
    static void validateRowFilter(ReadCommand command, ColumnFamilyStore cfs)
    {
        if (command.rowFilter().isEmpty())
            return;
        Index.QueryPlan indexQueryPlan = command.indexQueryPlan();
        if (!(indexQueryPlan instanceof StorageAttachedIndexQueryPlan))
            throw new InvalidRequestException("Trie reads only support row filters on storage-attached indexes: " + command.toRedactedCQLString());
        if (!indexQueryPlan.postIndexQueryFilter().isEmpty())
            throw new InvalidRequestException("Trie reads do not support post-index filters: " + command.toRedactedCQLString());
        cfs.indexManager.checkQueryability(indexQueryPlan);
    }

    private static void handleDeletionCheck(Message<TrieDeletionCheckRequest> message)
    {
        TrieDeletionCheckRequest request = message.payload;
        if (request.remainingTimeoutMs <= 0)
        {
            MessagingService.instance().metrics.recordDroppedMessage(message, message.elapsedSinceCreated(NANOSECONDS), NANOSECONDS);
            return;
        }

        ColumnFamilyStore cfs = Schema.instance.getColumnFamilyStoreInstance(request.tableId);
        if (cfs != null && !cfs.isReadyToServeData())
            throw new RuntimeException("Cannot service trie deletion checks while bootstrapping!");

        TrieDeletionCheckResponse response = cfs == null
                                             ? TrieDeletionCheckResponse.retry(TrieDeletionCheckResponse.Status.SCHEMA_CHANGED_RETRY)
                                             : TrieDeletionCheckExecutor.execute(request, cfs);

        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(message.elapsedSinceCreated(NANOSECONDS));
        if (elapsedMs > request.remainingTimeoutMs)
        {
            MessagingService.instance().metrics.recordDroppedMessage(message, message.elapsedSinceCreated(NANOSECONDS), NANOSECONDS);
            return;
        }

        MessagingService.instance().send(message.responseWith(response), message.from());
    }

    private static TrieReadResponse emptyResponse(ReadCommand command, TableMetadata metadata)
    {
        if (command.isDigestQuery())
            return new TrieReadResponse.TrieDigestResponse(TrieSummaryMode.EXACT, false, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        int flags = TrieReadResponse.FLAG_SUMMARY_IS_EXACT;
        if (command.isSinglePartitionRead())
            flags |= TrieReadResponse.FLAG_SINGLE_PARTITION;
        if (command.isReversed())
            flags |= TrieReadResponse.FLAG_REVERSED;
        ByteBuffer singlePk = command.isSinglePartitionRead()
                              ? ((SinglePartitionReadCommand) command).partitionKey().getKey()
                              : null;
        return new TrieReadResponse.TrieDataResponse(flags,
                                                     TrieReadMergeResolver.tableSchemaVersion(metadata),
                                                     TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN,
                                                     0L,
                                                     0,
                                                     0L,
                                                     singlePk,
                                                     null,
                                                     null,
                                                     Collections.emptyList(),
                                                     EncodingStats.NO_STATS,
                                                     new ByteBuffer[0],
                                                     new int[0],
                                                     new ByteBuffer[0],
                                                     new int[0],
                                                     new byte[0],
                                                     0L,
                                                     TrieReadResponse.DeletionSummary.exact(EncodingStats.NO_STATS, new byte[0], 0L, new byte[0]));
    }

    private static boolean isOutOfRangeRead(String keyspace, DecoratedKey key)
    {
        try
        {
            Replica natural = Keyspace.open(keyspace)
                                      .getReplicationStrategy()
                                      .getNaturalReplicas(key)
                                      .selfIfPresent();
            if (natural != null)
                return false;
            return StorageService.instance.getTokenMetadata()
                                          .pendingEndpointsForToken(key.getToken(), keyspace)
                                          .selfIfPresent() == null;
        }
        catch (Throwable tr)
        {
            return false;
        }
    }
}
