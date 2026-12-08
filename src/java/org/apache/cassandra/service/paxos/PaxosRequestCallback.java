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

package org.apache.cassandra.service.paxos;

import java.util.List;
import java.util.function.BiFunction;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.service.FailureRecordingCallback;
import org.apache.cassandra.service.ReplicaWarnings;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.utils.TriFunction;

import static org.apache.cassandra.exceptions.RequestFailure.TIMEOUT;
import static org.apache.cassandra.exceptions.RequestFailure.UNKNOWN;
import static org.apache.cassandra.utils.FBUtilities.getBroadcastAddressAndPort;

public abstract class PaxosRequestCallback<T> extends FailureRecordingCallback<T>
{
    private static final Logger logger = LoggerFactory.getLogger(PaxosRequestCallback.class);
    private static final boolean USE_SELF_EXECUTION = CassandraRelevantProperties.PAXOS_USE_SELF_EXECUTION.getBoolean();

    protected abstract void onResponse(T response, InetAddressAndPort from);

    @Override
    public void onResponse(Message<T> message)
    {
        if (DatabaseDescriptor.getAccordTransactionsEnabled())
            ClusterMetadataService.instance().fetchLogFromPeerOrCMS(message.from(), message.epoch());
        onResponse(message.payload, message.from());
    }

    protected <I> void executeOnSelf(I parameter, BiFunction<I, InetAddressAndPort, T> execute)
    {
        executeOnSelf(parameter, execute, false);
    }

    /**
     * @param captureWarnings whether the client warnings the execution raises go to
     *                        {@link #addReplicaWarnings(List)}, before the response or failure
     */
    protected <I> void executeOnSelf(I parameter, BiFunction<I, InetAddressAndPort, T> execute, boolean captureWarnings)
    {
        T response = null;
        Exception failure = null;
        List<String> warnings = null;
        Object previousWarnings = captureWarnings ? ReplicaWarnings.capture() : null;
        try
        {
            response = execute.apply(parameter, getBroadcastAddressAndPort());
        }
        catch (RetryOnDifferentSystemException e)
        {
            onFailure(getBroadcastAddressAndPort(), RequestFailure.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM);
            return;
        }
        catch (Exception ex)
        {
            failure = ex;
        }
        finally
        {
            if (captureWarnings)
            {
                warnings = ReplicaWarnings.drain();
                ReplicaWarnings.restore(previousWarnings);
            }
        }

        if (warnings != null)
            addReplicaWarnings(warnings);

        if (failure != null)
        {
            RequestFailure reason = UNKNOWN;
            if (failure instanceof WriteTimeoutException) reason = TIMEOUT;
            else logger.error("Failed to apply {} locally", parameter, failure);

            onFailure(getBroadcastAddressAndPort(), reason);
            return;
        }

        // a replica answers a request that returns no response, e.g. for a key it doesn't replicate, with a failure
        if (response == null)
            onFailure(getBroadcastAddressAndPort(), UNKNOWN);
        else
            onResponse(response, getBroadcastAddressAndPort());
    }

    protected <I, J> void executeOnSelf(I parameter1, J parameter2, TriFunction<I, J, InetAddressAndPort, T> execute)
    {
        T response;
        try
        {
            response = execute.apply(parameter1, parameter2, getBroadcastAddressAndPort());
        }
        catch (RetryOnDifferentSystemException e)
        {
            onFailure(getBroadcastAddressAndPort(), RequestFailure.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM);
            return;
        }
        catch (Exception ex)
        {
            RequestFailure reason = UNKNOWN;
            if (ex instanceof WriteTimeoutException) reason = TIMEOUT;
            else logger.error("Failed to apply {}, {} locally", parameter1, parameter2, ex);

            onFailure(getBroadcastAddressAndPort(), reason);
            return;
        }

        // a replica answers a request that returns no response, e.g. for a key it doesn't replicate, with a failure
        if (response == null)
            onFailure(getBroadcastAddressAndPort(), UNKNOWN);
        else
            onResponse(response, getBroadcastAddressAndPort());
    }

    static boolean shouldExecuteOnSelf(InetAddressAndPort replica)
    {
        return USE_SELF_EXECUTION && replica.equals(getBroadcastAddressAndPort());
    }
}
