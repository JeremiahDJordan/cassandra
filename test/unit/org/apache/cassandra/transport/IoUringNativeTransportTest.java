/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.transport;

import java.util.Arrays;

import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.channel.Channel;
import io.netty.channel.IoEventLoop;
import io.netty.channel.uring.IoUring;
import io.netty.channel.uring.IoUringIoHandler;
import io.netty.channel.uring.IoUringServerSocketChannel;
import io.netty.channel.uring.IoUringSocketChannel;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.transport.messages.ResultMessage;

import static org.apache.cassandra.config.CassandraRelevantProperties.NATIVE_IO_URING_ENABLED;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

public class IoUringNativeTransportTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetworkWithoutDriver();
    }

    @Test
    public void testDisabledByDefault() throws Throwable
    {
        try (WithProperties properties = new WithProperties().clear(NATIVE_IO_URING_ENABLED))
        {
            testMessages(false);
        }
    }

    @Test
    public void testEnabled() throws Throwable
    {
        assumeTrue(IoUring.isAvailable());
        try (WithProperties properties = new WithProperties().set(NATIVE_IO_URING_ENABLED, true))
        {
            testMessages(true);
        }
    }

    private void testMessages(boolean ioUring) throws Throwable
    {
        reinitializeNetwork();
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        for (ProtocolVersion version : new ProtocolVersion[]{ ProtocolVersion.V4, ProtocolVersion.V5 })
        {
            int pk = version.asInt();
            String small = "small " + version;
            String large = version + "a".repeat(1 << 20);
            try (SimpleClient client = newSimpleClient(version))
            {
                String insert = formatQuery("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)");
                client.execute(insert, Arrays.asList(bytes(pk), bytes(1), bytes(small)), ConsistencyLevel.ONE);
                client.execute(insert, Arrays.asList(bytes(pk), bytes(2), bytes(large)), ConsistencyLevel.ONE);
                ResultMessage result = client.execute(formatQuery("SELECT ck, v FROM %s WHERE pk = ?"), Arrays.asList(bytes(pk)), ConsistencyLevel.ONE);
                assertRows(UntypedResultSet.create(((ResultMessage.Rows) result).result), row(1, small), row(2, large));

                // the listening channel and those of the clients
                assertTrue(allChannels().size() >= 2);
                for (Channel channel : allChannels())
                {
                    assertEquals(ioUring, channel instanceof IoUringServerSocketChannel || channel instanceof IoUringSocketChannel);
                    assertEquals(ioUring, ((IoEventLoop) channel.eventLoop()).isIoType(IoUringIoHandler.class));
                }
            }
        }
    }
}
