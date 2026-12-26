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
package org.apache.cassandra.service.accord.interop;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;

import accord.api.Data;
import accord.local.Node;
import accord.messages.ReadData.CommitOrReadNack;
import accord.messages.ReadData.ReadReply;
import accord.primitives.Keys;
import accord.primitives.Ranges;
import accord.primitives.RoutingKeys;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.api.PartitionKey;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.service.accord.serializers.TableMetadatas;
import org.apache.cassandra.service.accord.serializers.TableMetadatasAndKeys;
import org.apache.cassandra.service.accord.serializers.Version;
import org.apache.cassandra.service.accord.txn.TxnQuery;
import org.apache.cassandra.service.accord.txn.TxnRead;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AccordInteropReadTest extends CQLTester
{
    /**
     * A replica that has no data for the read refuses it, also if it has data for another key of the transaction
     */
    @Test
    public void testReplyWithoutData() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        AtomicReference<ReadReply> reply = new AtomicReference<>();
        AccordInteropRead read = new AccordInteropRead(TxnId.NONE, RoutingKeys.of(key(1), key(2)), 1, Util.cmd(getCurrentColumnFamilyStore(), 1).build())
        {
            @Override
            protected void reply(ReadReply success, Throwable fail)
            {
                reply.set(success);
            }
        };
        read.reply(range(1), null, 0);
        assertRefused(reply.get());

        reply.set(null);
        Keys keys = Keys.of(new PartitionKey(currentTableMetadata().id, currentTableMetadata().partitioner.decorateKey(Int32Type.instance.decompose(2))));
        Txn txn = new Txn.InMemory(Txn.Kind.Read, keys, TxnRead.createNoOpRead(keys), TxnQuery.ALL, null, new TableMetadatasAndKeys(TableMetadatas.none(), keys));
        Timestamp executeAt = Timestamp.fromValues(1, TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis()), new Node.Id(1));
        Data data = AccordService.getBlocking(read.beginRead(null, executeAt, txn.intersecting(keys.toParticipants(), true), RoutingKeys.of(key(2))));
        read.reply(range(1), data, 0);
        assertRefused(reply.get());
    }

    private static void assertRefused(ReadReply reply) throws Throwable
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            AccordInteropRead.replySerializer.serialize(reply, out, Version.LATEST);
            assertEquals(out.getLength(), AccordInteropRead.replySerializer.serializedSize(reply, Version.LATEST));
            assertEquals(CommitOrReadNack.Redundant, AccordInteropRead.replySerializer.deserialize(new DataInputBuffer(out.toByteArray()), Version.LATEST));
        }
    }

    /**
     * The transaction can read other keys, which the replica may not be able to answer for
     */
    @Test
    public void testUnavailableRangesOfOtherReads() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        AccordInteropReadCallback<ReadResponse> read = callback(Util.cmd(getCurrentColumnFamilyStore(), 1).build());
        assertTrue(read.isUnavailable(range(1)));
        assertFalse(read.isUnavailable(range(2)));

        AccordInteropReadCallback<ReadResponse> scan = callback(Util.cmd(getCurrentColumnFamilyStore()).build());
        assertTrue(scan.isUnavailable(range(2)));
    }

    private TokenKey key(int k)
    {
        return new TokenKey(currentTableMetadata().id, currentTableMetadata().partitioner.getToken(Int32Type.instance.decompose(k)));
    }

    private Ranges range(int k)
    {
        return Ranges.of(key(k).asRange());
    }

    private static AccordInteropReadCallback<ReadResponse> callback(ReadCommand command)
    {
        return new AccordInteropRead.ReadCallback(new Node.Id(1), FBUtilities.getBroadcastAddressAndPort(), Message.out(Verb.READ_REQ, command), null, null);
    }
}
