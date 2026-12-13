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

import java.io.IOException;
import java.util.Collections;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;

public class PaxosPrepareRequestSerializerTest
{
    private static final String KEYSPACE = "PaxosPrepareRequestSerializerTest";
    private static final String TABLE = "Standard1";

    private static TableMetadata metadata;

    @BeforeClass
    public static void setUpClass()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
    }

    // with and without the read, as a prepare goes to a natural and to a pending voter
    @Test
    public void testIsForWriteRoundTrip() throws IOException
    {
        SinglePartitionReadCommand read = SinglePartitionReadCommand.fullPartitionRead(metadata, FBUtilities.nowInSeconds(), Util.dk("key"));
        Paxos.Electorate electorate = new Paxos.Electorate(Collections.emptyList(), Collections.emptyList());
        for (boolean isForWrite : new boolean[]{ true, false })
        {
            PaxosPrepare.Request request = new PaxosPrepare.Request(Ballot.none(), electorate, read, isForWrite, false);
            assertEquals(isForWrite, roundTrip(request).isForWrite);
            assertEquals(isForWrite, roundTrip(request.withoutRead()).isForWrite);
        }
    }

    private static PaxosPrepare.Request roundTrip(PaxosPrepare.Request request) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            PaxosPrepare.requestSerializer.serialize(request, out, MessagingService.current_version);
            return PaxosPrepare.requestSerializer.deserialize(new DataInputBuffer(out.unsafeGetBufferAndFlip(), false), MessagingService.current_version);
        }
    }
}
