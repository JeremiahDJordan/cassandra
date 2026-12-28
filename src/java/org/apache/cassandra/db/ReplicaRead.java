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

package org.apache.cassandra.db;

import java.util.Map;
import java.util.Set;

import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.SensorsCustomParams;
import org.apache.cassandra.sensors.SensorsFactory;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tracing.Tracing;

/**
 * Checks that this node is ready for a request that reads a table, and tells the coordinator what the read has used.
 */
public final class ReplicaRead
{
    private final Message<?> request;
    private final Context context;
    private final RequestSensors requestSensors;

    private ReplicaRead(Message<?> request, Context context, RequestSensors requestSensors)
    {
        this.request = request;
        this.context = context;
        this.requestSensors = requestSensors;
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

    /**
     * To be called in the thread that reads, or that hands its {@link org.apache.cassandra.concurrent.ExecutorLocals} to it.
     */
    public static ReplicaRead start(Message<?> request, TableMetadata metadata)
    {
        MessageParams.reset();

        // Initialize the sensor and set ExecutorLocals
        RequestSensors requestSensors = SensorsFactory.instance.createRequestSensors(Set.of(metadata.keyspace));
        Context context = Context.from(metadata);
        requestSensors.registerSensor(context, Type.READ_BYTES);
        RequestTracker.instance.set(requestSensors);

        // Initialize internode bytes with the inbound message size:
        requestSensors.registerSensor(context, Type.INTERNODE_BYTES);
        requestSensors.incrementSensor(context, Type.INTERNODE_BYTES, request.payloadSize(MessagingService.current_version));
        return new ReplicaRead(request, context, requestSensors);
    }

    /**
     * @param params the {@link MessageParams} of the threads that have read
     */
    public <T> void respond(T response, Map<ParamType, Object> params, long readElapsedNanos)
    {
        requestSensors.registerSensor(context, Type.READ_EXECUTION_TIME);
        requestSensors.incrementSensor(context, Type.READ_EXECUTION_TIME, readElapsedNanos);

        Message.Builder<T> replyBuilder = request.responseWithBuilder(response);
        int size = replyBuilder.currentPayloadSize(MessagingService.current_version);
        requestSensors.incrementSensor(context, Type.INTERNODE_BYTES, size);
        requestSensors.syncAllSensors();
        SensorsCustomParams.addSensorsToInternodeResponse(requestSensors, replyBuilder);

        Tracing.trace("Enqueuing response to {}", request.from());
        MessagingService.instance().send(replyBuilder.build().withParams(params), request.from());
    }
}
