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
package org.apache.cassandra.net;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.Sensor;
import org.apache.cassandra.sensors.SensorsCustomParams;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.paxos.v1.AbstractPaxosCallback;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;

import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.exceptions.RequestFailureReason.COORDINATOR_BEHIND;
import static org.apache.cassandra.exceptions.RequestFailureReason.INVALID_ROUTING;
import static org.apache.cassandra.exceptions.RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

public class ResponseVerbHandler implements IVerbHandler
{
    public static final ResponseVerbHandler instance = new ResponseVerbHandler();

    private static final Logger logger = LoggerFactory.getLogger(ResponseVerbHandler.class);
    private static final Set<Verb> SKIP_CATCHUP_FOR = EnumSet.of(Verb.TCM_FETCH_CMS_LOG_RSP,
                                                                 Verb.TCM_FETCH_PEER_LOG_RSP,
                                                                 Verb.TCM_COMMIT_RSP,
                                                                 Verb.TCM_REPLICATION,
                                                                 Verb.TCM_NOTIFY_RSP,
                                                                 Verb.TCM_DISCOVER_RSP,
                                                                 Verb.TCM_DISCOVER_PEERS_RSP,
                                                                 Verb.TCM_DISCOVER_SURVEY_RSP,
                                                                 Verb.TCM_INIT_MIG_RSP);

    // We skip epoch catchup for PaxosV2 verbs, since we are using PaxosV2 to serially read the log.
    private static final Set<Verb> CMS_SKIP_CATCHUP_FOR = EnumSet.of(Verb.PAXOS2_COMMIT_REMOTE_REQ, Verb.PAXOS2_COMMIT_REMOTE_RSP, Verb.PAXOS2_PREPARE_RSP, Verb.PAXOS2_PREPARE_REQ,
                                                                     Verb.PAXOS2_PREPARE_REFRESH_RSP, Verb.PAXOS2_PREPARE_REFRESH_REQ, Verb.PAXOS2_PROPOSE_RSP, Verb.PAXOS2_PROPOSE_REQ,
                                                                     Verb.PAXOS2_COMMIT_AND_PREPARE_RSP, Verb.PAXOS2_COMMIT_AND_PREPARE_REQ, Verb.PAXOS2_REPAIR_RSP, Verb.PAXOS2_REPAIR_REQ,
                                                                     Verb.PAXOS2_CLEANUP_START_PREPARE_RSP, Verb.PAXOS2_CLEANUP_START_PREPARE_REQ, Verb.PAXOS2_CLEANUP_RSP, Verb.PAXOS2_CLEANUP_REQ,
                                                                     Verb.PAXOS2_CLEANUP_RSP2, Verb.PAXOS2_CLEANUP_FINISH_PREPARE_RSP, Verb.PAXOS2_CLEANUP_FINISH_PREPARE_REQ,
                                                                     Verb.PAXOS2_CLEANUP_COMPLETE_RSP, Verb.PAXOS2_CLEANUP_COMPLETE_REQ);
    @Override
    @SuppressWarnings("unchecked")
    public void doVerb(Message message)
    {
        RequestCallbacks.CallbackInfo callbackInfo = MessagingService.instance().callbacks.remove(message.id(), message.from());
        if (callbackInfo == null)
        {
            // Accord keeps the callbacks of its requests itself, but a failure has the same verb for all of them
            IVerbHandler accordHandler = message.isFailureResponse() ? AccordService.responseHandlerOrNoop() : null;
            if (accordHandler != null)
            {
                try
                {
                    accordHandler.doVerb(message);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
                return;
            }

            String msg = "Callback already removed for {} (from {})";
            if (logger.isTraceEnabled())
                logger.trace(msg, message.id(), message.from());
            Tracing.trace(msg, message.id(), message.from());
            return;
        }

        long latencyNanos = preciseTime.now() - callbackInfo.sentAtNanos;
        Tracing.trace("Processing response from {}", message.from());
        maybeFetchLogs(message);
        RequestCallback cb = callbackInfo.callback;
        if (message.isFailureResponse())
        {
            cb.onFailure(message.from(), (RequestFailure) message.payload);
        }
        else
        {
            MessagingService.instance().latencySubscribers.maybeAdd(cb, message.verb(), message.from(), latencyNanos, NANOSECONDS, false);
            trackReplicaSensors(callbackInfo, message);
            try
            {
                cb.addReplicaWarnings(message);
            }
            catch (Throwable e)
            {
                JVMStabilityInspector.inspectThrowable(e);
                NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, 1, MINUTES, "Error for response callback {} and message {}, no replica warnings will be kept.", cb, message, e);
            }
            cb.onResponse(message);
        }
    }

    private void maybeFetchLogs(Message<?> message)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        // Startup fetches the initialized directory itself, including retries after a failure response.
        if (metadata.epoch.is(Epoch.UPGRADE_STARTUP) || !message.epoch().isAfter(Epoch.FIRST))
            return;

        if (!message.epoch().isAfter(metadata.epoch))
            return;

        if (SKIP_CATCHUP_FOR.contains(message.verb()))
            return;

        if (metadata.isCMSMember() && CMS_SKIP_CATCHUP_FOR.contains(message.verb()))
            return;

        // Gossip stage is single-threaded, so we may end up in a deadlock with after-commit hook
        // that executes something on the gossip stage as well.
        boolean isFailureResponse = message.isFailureResponse();
        // RequestFailure is not a singleton so we need to extract and compare against the reason
        RequestFailureReason reason = isFailureResponse ? ((RequestFailure)message.payload).reason : null;
        if (isFailureResponse &&
            (reason == COORDINATOR_BEHIND || reason == INVALID_ROUTING || reason == RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM) &&
            // Gossip stage is single-threaded, so we may end up in a deadlock with after-commit hook
            // that executes something on the gossip stage as well.
            !Stage.GOSSIP.executor().inExecutor())
        {
            metadata = ClusterMetadataService.instance().fetchLogFromPeerOrCMS(metadata, message.from(), message.epoch());

            if (metadata.epoch.isEqualOrAfter(message.epoch()))
                logger.debug("Learned about next epoch {} from {} in {}", message.epoch(), message.from(), message.verb());
        }
        else
        {
            ClusterMetadataService.instance().fetchLogFromPeerAsync(message.from(), message.epoch());
            return;
        }

        // We have to perform this operation in a blocking way, since otherwise we can violate consistency. For example, by
        // missing a write to pending replica.
        // TODO: check if we can relax it again, via COORDINATOR_BEHIND
        metadata = ClusterMetadataService.instance().fetchLogFromPeerOrCMS(metadata, message.from(), message.epoch());

        if (metadata.epoch.isEqualOrAfter(message.epoch()))
            logger.debug("Learned about next epoch {} from {} in {}", message.epoch(), message.from(), message.verb());
    }

    /**
     * Accumulates sensors from a replica internode response into the coordinator's {@link RequestSensors}.
     *
     * <p><em>Bytes</em> sensors ({@link Type#WRITE_BYTES}, {@link Type#READ_BYTES},
     * {@link Type#INDEX_WRITE_BYTES}, {@link Type#INTERNODE_BYTES}) are accumulated by addition
     * because replicas execute sequentially from the coordinator's perspective and their byte
     * contributions are independent.</p>
     *
     * <p><em>Execution-time</em> sensors ({@link Type#READ_EXECUTION_TIME},
     * {@link Type#WRITE_EXECUTION_TIME}) are accumulated by {@code max} because replicas execute
     * in parallel — only the slowest replica's time is relevant.</p>
     *
     * <p>Please note {@link RequestSensors#syncAllSensors()} is not invoked here, but at the CQL statement layer:
     * this is to reduce number of calls, and because local-only requests would not go through this handler.</p>
     */
    private void trackReplicaSensors(RequestCallbacks.CallbackInfo callbackInfo, Message<?> message)
    {
        try
        {
            RequestSensors sensors = callbackInfo.callback.getRequestSensors();
            if (sensors == null)
                return;

            if (callbackInfo instanceof RequestCallbacks.WriteCallbackInfo)
            {
                RequestCallbacks.WriteCallbackInfo writerInfo = (RequestCallbacks.WriteCallbackInfo) callbackInfo;
                IMutation mutation = writerInfo.iMutation();
                if (mutation == null)
                    return;

                Collection<PartitionUpdate> nonIndexUpdates = mutation.getPartitionUpdates().stream()
                                                                      .filter(pu -> !pu.metadata().isIndex())
                                                                      .collect(Collectors.toList());
                int allTablesCount = mutation.getPartitionUpdates().size();
                double internodeBytesPerTable = allTablesCount == 0 ? 0
                                                                    : (double) writerInfo.sentPayloadSize / allTablesCount;
                for (PartitionUpdate pu : nonIndexUpdates)
                {
                    Context context = Context.from(pu.metadata());
                    incrementSensor(sensors, context, Type.WRITE_BYTES, message);
                    incrementSensor(sensors, context, Type.INDEX_WRITE_BYTES, message);
                    sensors.incrementSensor(context, Type.INTERNODE_BYTES, internodeBytesPerTable);
                    accumulateExecutionTimeSensor(callbackInfo.callback, sensors, context, Type.WRITE_EXECUTION_TIME, message);
                }
            }
            else if (callbackInfo.callback instanceof ReadRequestCallback)
            {
                ReadRequestCallback<?> readCallback = (ReadRequestCallback<?>) callbackInfo.callback;
                Context context = readCallback.sensorsContext();
                incrementSensor(sensors, context, Type.READ_BYTES, message);
                incrementSensor(sensors, context, Type.INTERNODE_BYTES, message);
                accumulateExecutionTimeSensor(callbackInfo.callback, sensors, context, Type.READ_EXECUTION_TIME, message);
            }
            // Covers Paxos V1 Prepare and Propose callbacks. Paxos V1 Commit callback is a regular WriteCallbackInfo
            // INDEX_WRITE_BYTES is not tracked here: prepare/propose only write to system.paxos, which has no indexes.
            // READ_EXECUTION_TIME tracks the system.paxos read time (loadPaxosState) measured in the verb handler.
            else if (callbackInfo.callback instanceof AbstractPaxosCallback)
            {
                AbstractPaxosCallback<?> paxosCallback = (AbstractPaxosCallback<?>) callbackInfo.callback;
                Context context = Context.from(paxosCallback.getMetadata());
                incrementSensor(sensors, context, Type.READ_BYTES, message);
                incrementSensor(sensors, context, Type.WRITE_BYTES, message);
                incrementSensor(sensors, context, Type.INTERNODE_BYTES, message);
                accumulateExecutionTimeSensor(callbackInfo.callback, sensors, context, Type.WRITE_EXECUTION_TIME, message);
                accumulateExecutionTimeSensor(callbackInfo.callback, sensors, context, Type.READ_EXECUTION_TIME, message);
            }
            // Covers Paxos V2 Prepare, Propose and Commit callbacks.
            // INDEX_WRITE_BYTES is tracked in case PaxosCommitAndPrepare executes a commit as part of a prepare
            // INTERNODE_BYTES is tracked (same as V1 and regular reads/writes) to account for the internode cost of each round-trip.
            // READ_EXECUTION_TIME tracks: for Prepare, both the system.paxos read (loadPaxosState) and the user-table
            // precondition read (request.read.executeLocally()) when present; for Propose, the system.paxos read only.
            else if (callbackInfo.callback instanceof org.apache.cassandra.service.paxos.PaxosPrepare)
            {
                org.apache.cassandra.service.paxos.PaxosPrepare paxosCallback = (org.apache.cassandra.service.paxos.PaxosPrepare) callbackInfo.callback;
                Context context = Context.from(paxosCallback.getTableMetadata());
                incrementSensor(sensors, context, Type.READ_BYTES, message);
                incrementSensor(sensors, context, Type.WRITE_BYTES, message);
                incrementSensor(sensors, context, Type.INDEX_WRITE_BYTES, message);
                incrementSensor(sensors, context, Type.INTERNODE_BYTES, message);
                accumulateExecutionTimeSensor(callbackInfo.callback, sensors, context, Type.WRITE_EXECUTION_TIME, message);
                accumulateExecutionTimeSensor(callbackInfo.callback, sensors, context, Type.READ_EXECUTION_TIME, message);
            }
            else if (callbackInfo.callback instanceof org.apache.cassandra.service.paxos.PaxosPropose)
            {
                org.apache.cassandra.service.paxos.PaxosPropose<?> paxosCallback = (org.apache.cassandra.service.paxos.PaxosPropose<?>) callbackInfo.callback;
                Context context = Context.from(paxosCallback.getTableMetadata());
                incrementSensor(sensors, context, Type.READ_BYTES, message);
                incrementSensor(sensors, context, Type.WRITE_BYTES, message);
                incrementSensor(sensors, context, Type.INTERNODE_BYTES, message);
                accumulateExecutionTimeSensor(callbackInfo.callback, sensors, context, Type.WRITE_EXECUTION_TIME, message);
                accumulateExecutionTimeSensor(callbackInfo.callback, sensors, context, Type.READ_EXECUTION_TIME, message);
            }
            // Commit writes to the user table and system.paxos but never reads system.paxos, so READ_BYTES is not tracked.
            // INDEX_WRITE_BYTES covers secondary index writes on the user-table mutation.
            else if (callbackInfo.callback instanceof org.apache.cassandra.service.paxos.PaxosCommit)
            {
                org.apache.cassandra.service.paxos.PaxosCommit<?> paxosCallback = (org.apache.cassandra.service.paxos.PaxosCommit<?>) callbackInfo.callback;
                Context context = Context.from(paxosCallback.getTableMetadata());
                incrementSensor(sensors, context, Type.WRITE_BYTES, message);
                incrementSensor(sensors, context, Type.INDEX_WRITE_BYTES, message);
                incrementSensor(sensors, context, Type.INTERNODE_BYTES, message);
                accumulateExecutionTimeSensor(callbackInfo.callback, sensors, context, Type.WRITE_EXECUTION_TIME, message);
            }
            else
                NoSpamLogger.log(logger, NoSpamLogger.Level.INFO, 1, MINUTES, "Ignored response callback {} for message {}, no sensors will be tracked.", callbackInfo.callback, message);
        }
        catch (Throwable e)
        {
            // Do not let sensor tracking break response handling:
            NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, 1, MINUTES, "Error for response callback {} and message {}, no sensors will be tracked.", callbackInfo.callback, message, e);
        }
    }

    /**
     * Increments the sensor for the given context and type by adding the value encoded in the replica response message.
     */
    private void incrementSensor(RequestSensors sensors, Context context, Type type, Message<?> message)
    {
        Optional<Sensor> sensor = sensors.getSensor(context, type);
        if (sensor.isEmpty())
            return;

        Optional<String> customParam = SensorsCustomParams.paramForRequestSensor(sensor.get());
        if (customParam.isEmpty())
            return;

        double sensorValue = SensorsCustomParams.sensorValueFromInternodeResponse(message, customParam.get());
        sensors.incrementSensor(context, type, sensorValue);
    }

    /**
     * Reads the execution-time value from the replica response message and feeds it into the
     * callback's per-context running max. The response count is incremented separately inside
     * the callback's {@code onResponse} implementation.
     */
    private void accumulateExecutionTimeSensor(RequestCallback callback, RequestSensors sensors, Context context, Type executionType, Message<?> message)
    {
        Optional<Sensor> sensor = sensors.getSensor(context, executionType);
        if (sensor.isEmpty())
            return;

        Optional<String> customParam = SensorsCustomParams.paramForRequestSensor(sensor.get());
        if (customParam.isEmpty())
            return;

        double sensorValue = SensorsCustomParams.sensorValueFromInternodeResponse(message, customParam.get());
        callback.accumulateExecutionTimeSensor(context, executionType, sensorValue);
    }
}
