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

package org.apache.cassandra.service.accord.serializers;

import java.io.IOException;
import java.util.UUID;

import org.junit.Test;

import accord.local.Node;
import accord.messages.ApplyThenWaitUntilApplied;
import accord.messages.ReadData;
import accord.primitives.Deps;
import accord.primitives.FullRangeRoute;
import accord.primitives.PartialDeps;
import accord.primitives.PartialTxn;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.Txn;
import accord.primitives.TxnId;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.api.AccordAgent;
import org.apache.cassandra.service.accord.txn.TxnDataResult;

import static org.junit.Assert.assertEquals;

public class ReadDataSerializerTest
{
    static
    {
        DatabaseDescriptor.clientInitialization();
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    @Test
    public void testApplyThenWaitUntilAppliedInLaterEpoch() throws IOException
    {
        TxnId dep = new TxnId(5, 100, 0, Txn.Kind.ExclusiveSyncPoint, Domain.Range, new Node.Id(1));
        TxnId syncId = new TxnId(5, 200, 0, Txn.Kind.ExclusiveSyncPoint, Domain.Range, new Node.Id(1));
        Range range = TokenRange.fullRange(TableId.fromUUID(new UUID(0, 1)), Murmur3Partitioner.instance);
        FullRangeRoute route = Ranges.of(range).toRoute(range.someIntersectingRoutingKey(null));
        PartialTxn txn = new AccordAgent().emptySystemTxn(syncId.kind(), syncId.domain()).intersecting(route, true);
        PartialDeps deps = Deps.builder(true).add(range, dep).build().intersecting(route);
        ApplyThenWaitUntilApplied expected = ApplyThenWaitUntilApplied.SerializerSupport.create(syncId, route, 4, syncId, 7, route, txn, deps, null, TxnDataResult.PERSISTABLE);

        ApplyThenWaitUntilApplied actual = (ApplyThenWaitUntilApplied) roundTrip(expected);
        assertEquals(expected.txnId, actual.txnId);
        assertEquals(expected.scope, actual.scope);
        assertEquals(expected.minEpoch(), actual.minEpoch());
        assertEquals(expected.executeAt(), actual.executeAt());
        assertEquals(expected.executeAtEpoch, actual.executeAtEpoch);
        assertEquals(expected.route, actual.route);
        assertEquals(expected.deps(), actual.deps());
    }

    private static ReadData roundTrip(ReadData message) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadDataSerializer.request.serialize(message, out, Version.LATEST);
            assertEquals(out.position(), ReadDataSerializer.request.serializedSize(message, Version.LATEST));
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                ReadData read = ReadDataSerializer.request.deserialize(in, Version.LATEST);
                assertEquals(0, in.available());
                return read;
            }
        }
    }
}
