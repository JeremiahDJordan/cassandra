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

package org.apache.cassandra.tcm.membership;

import java.io.IOException;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;

import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;

public class MembershipUtils
{
    public static NodeAddresses nodeAddresses(Random random)
    {
        InetAddressAndPort endpoint = randomEndpoint(random);
        return new NodeAddresses(endpoint);
    }

    public static InetAddressAndPort randomEndpoint(Random random)
    {
        return endpoint(random.nextInt(254) + 1);
    }

    public static List<InetAddressAndPort> uniqueEndpoints(Random random, int count)
    {
        return random.ints(1, 255)
                     .distinct()
                     .limit(count)
                     .mapToObj(MembershipUtils::endpoint)
                     .collect(Collectors.toList());
    }

    public static InetAddressAndPort endpoint(int i)
    {
        return endpoint((byte)i);
    }

    public static InetAddressAndPort endpoint(byte i)
    {
        try
        {
            return InetAddressAndPort.getByAddress(new byte[]{ 127, 0, 0, i });
        }
        catch (UnknownHostException e)
        {
            throw new RuntimeException(e);
        }
    }

    public static NodeId node(Random r)
    {
        return new NodeId(r.nextInt(1000));
    }

    /**
     * A node version with a metadata serialization version later than the current one.
     */
    public static NodeVersion futureVersion() throws IOException
    {
        return futureVersion(1);
    }

    public static NodeVersion futureVersion(int versionsAhead) throws IOException
    {
        return nodeVersion("8.0.0", NodeVersion.CURRENT.serializationVersion + versionsAhead);
    }

    /**
     * A node version with a metadata serialization version that may be one this node doesn't know.
     */
    public static NodeVersion nodeVersion(String cassandraVersion, int serializationVersion) throws IOException
    {
        ByteBuffer bb;
        try (DataOutputBuffer dob = new DataOutputBuffer())
        {
            NodeVersion.Serializer.serializeHelper(dob, cassandraVersion, serializationVersion);
            bb = dob.asNewBuffer();
        }

        try (DataInputBuffer in = new DataInputBuffer(bb, false))
        {
            return NodeVersion.serializer.deserialize(in, NodeVersion.CURRENT.serializationVersion());
        }
    }
}
