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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.AbstractWriteResponseHandler;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.JVMStabilityInspector;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

public class CounterMutationVerbHandler extends AbstractMutationVerbHandler<CounterMutation>
{
    public static final CounterMutationVerbHandler instance = new CounterMutationVerbHandler();

    private static final Logger logger = LoggerFactory.getLogger(CounterMutationVerbHandler.class);

    protected void applyMutation(final Message<CounterMutation> message, InetAddressAndPort respondToAddress)
    {
        final CounterMutation cm = message.payload;
        logger.trace("Applying forwarded {}", cm);

        // We should not wait for the result of the write in this thread,
        // otherwise we could have a distributed deadlock between replicas
        // running this VerbHandler (see #4578).
        // Instead, we use a callback to send the response.
        String localDataCenter = DatabaseDescriptor.getLocator().local().datacenter;
        Epoch epoch = ClusterMetadata.current().epoch;
        StorageProxy.applyCounterMutationOnLeader(cm,
                                                  localDataCenter,
                                                  handler -> respond(message, respondToAddress, handler, localDataCenter, epoch),
                                                  Dispatcher.RequestTime.forImmediateExecution());
    }

    /**
     * Tells the coordinator whether the result has reached the consistency level. The mutation has been applied here in
     * either case, so the coordinator must not be told to retry it.
     *
     * @param sentAt the epoch of this node when it sent the result
     */
    private static void respond(Message<CounterMutation> message,
                                InetAddressAndPort respondToAddress,
                                AbstractWriteResponseHandler<?> responseHandler,
                                String localDataCenter,
                                Epoch sentAt)
    {
        RequestFailureReason failure = responseHandler.failureReason();
        if (failure == null)
        {
            MessagingService.instance().send(message.emptyResponse(), respondToAddress);
            return;
        }

        if (failure == RequestFailureReason.COORDINATOR_BEHIND)
        {
            failure = RequestFailureReason.UNKNOWN;
            // This node has caught up since. If it was as far already, the replicas would refuse the result again.
            Epoch epoch = ClusterMetadata.current().epoch;
            if (epoch.isAfter(sentAt) && approxTime.now() < message.expiresAtNanos())
            {
                try
                {
                    StorageProxy.sendAppliedCounterMutation(message.payload,
                                                            localDataCenter,
                                                            handler -> respond(message, respondToAddress, handler, localDataCenter, epoch),
                                                            Dispatcher.RequestTime.forImmediateExecution());
                    return;
                }
                catch (Throwable t)
                {
                    JVMStabilityInspector.inspectThrowable(t);
                    logger.debug("Could not send the result of a counter mutation again", t);
                }
            }
        }
        MessagingService.instance().respondWithFailure(failure, message);
    }
}
