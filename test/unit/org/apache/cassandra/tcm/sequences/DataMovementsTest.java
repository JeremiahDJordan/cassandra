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

package org.apache.cassandra.tcm.sequences;

import java.util.concurrent.ExecutionException;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.EndpointsByReplica;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.tcm.ownership.MovementMap;
import org.apache.cassandra.tcm.sequences.DataMovements.ResponseTracker;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class DataMovementsTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testResponsesAfterFailure() throws Throwable
    {
        InetAddressAndPort source = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort destination = InetAddressAndPort.getByName("127.0.0.2");
        Range<Token> range = new Range<>(new LongToken(0), new LongToken(100));
        EndpointsByReplica.Builder placement = new EndpointsByReplica.Builder();
        placement.put(Replica.fullReplica(destination, range), Replica.fullReplica(source, range));
        ResponseTracker tracker = new ResponseTracker(MovementMap.builder().put(ReplicationParams.simple(1), placement.build()).build());

        tracker.failure(destination);
        tracker.failure(destination);
        tracker.received(destination);
        assertThatThrownBy(() -> tracker.await(() -> false)).hasCauseInstanceOf(ExecutionException.class);
    }
}
