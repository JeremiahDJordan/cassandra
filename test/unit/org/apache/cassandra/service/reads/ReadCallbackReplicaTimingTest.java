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
package org.apache.cassandra.service.reads;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.locator.ReplicaUtils.full;
import static org.assertj.core.api.Assertions.assertThat;

public class ReadCallbackReplicaTimingTest extends AbstractReadResponseTest
{
    private SinglePartitionReadCommand command;
    private PartitionUpdate data;

    @Before
    public void setUpCommand()
    {
        command = SinglePartitionReadCommand.fullPartitionRead(cfm, nowInSec, dk);
        data = PartitionUpdate.emptyUpdate(cfm, dk);
    }

    @Test
    public void testSpeculationPermitReleasedOnceByItsReplica()
    {
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = callback();
        ReadCallback.ReplicaTiming timing = sent(callback, EP1, EP2);
        int acquired = 0;
        try
        {
            while (SpeculationBudget.instance.tryAcquire(null) != SpeculationBudget.Permit.REFUSED)
                acquired++;
            // one of the permits goes to the speculative retry
            acquired--;
            timing.speculated(EP3, true, null);

            callback.onResponse(data(EP1));
            callback.onResponse(digest(EP2));
            // the original replicas won, but the speculative retry is still in flight
            assertThat(SpeculationBudget.instance.tryAcquire(null)).isEqualTo(SpeculationBudget.Permit.REFUSED);

            callback.onFailure(EP3, RequestFailure.TIMEOUT);
            assertThat(SpeculationBudget.instance.tryAcquire(null)).isEqualTo(SpeculationBudget.Permit.WITHIN_LIMIT);
            acquired++;
            callback.onFailure(EP3, RequestFailure.TIMEOUT);
            assertThat(SpeculationBudget.instance.tryAcquire(null)).isEqualTo(SpeculationBudget.Permit.REFUSED);
        }
        finally
        {
            callback.onFailure(EP3, RequestFailure.TIMEOUT);
            for (int i = 0; i < acquired; i++)
                SpeculationBudget.instance.release(null);
        }
    }

    private static ReadCallback.ReplicaTiming sent(ReadCallback<?, ?> callback, InetAddressAndPort... to)
    {
        ReadCallback.ReplicaTiming timing = callback.startReplicaTiming();
        for (InetAddressAndPort endpoint : to)
            timing.sent(endpoint);
        return timing;
    }

    private Message<ReadResponse> data(InetAddressAndPort from)
    {
        return response(command, from, iter(data));
    }

    private Message<ReadResponse> digest(InetAddressAndPort from)
    {
        return response(command, from, iter(data), true, MessagingService.current_version, ByteBufferUtil.EMPTY_BYTE_BUFFER, false);
    }

    private ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback()
    {
        EndpointsForToken replicas = EndpointsForToken.of(dk.getToken(), full(EP1), full(EP2), full(EP3));
        ReplicaPlan.SharedForTokenRead plan = ReplicaPlan.shared(new ReplicaPlan.ForTokenRead(ks, ks.getReplicationStrategy(), ConsistencyLevel.QUORUM, replicas, replicas, replicas, null, (self) -> null, Epoch.EMPTY));
        Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();
        DigestResolver<EndpointsForToken, ReplicaPlan.ForTokenRead> resolver = new DigestResolver<>(ReadCoordinator.DEFAULT, command, plan, requestTime);
        return new ReadCallback<>(resolver, command, plan, requestTime);
    }
}
