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
package org.apache.cassandra.distributed.test;

import org.junit.Test;

import io.netty.channel.IoEventLoopGroup;
import io.netty.channel.uring.IoUring;
import io.netty.channel.uring.IoUringIoHandler;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.SocketFactory;

import static org.apache.cassandra.config.CassandraRelevantProperties.IO_NETTY_TRANSPORT_NONATIVE;
import static org.apache.cassandra.config.CassandraRelevantProperties.NATIVE_IO_URING_ENABLED;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.OutboundConnections.LARGE_MESSAGE_THRESHOLD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assume.assumeTrue;

public class IoUringInternodeTest extends TestBaseImpl
{
    @Test
    public void testDisabledByDefault() throws Throwable
    {
        try (WithProperties properties = new WithProperties().clear(NATIVE_IO_URING_ENABLED);
             Cluster cluster = startCluster(true))
        {
            testMessages(cluster, false);
        }
    }

    @Test
    public void testMessages() throws Throwable
    {
        assumeIoUring();
        try (WithProperties properties = new WithProperties().set(NATIVE_IO_URING_ENABLED, true);
             Cluster cluster = startCluster(true))
        {
            testMessages(cluster, true);
        }
    }

    @Test
    public void testStreaming() throws Throwable
    {
        testStreaming(true);
    }

    @Test
    public void testStreamingOfPartialSSTables() throws Throwable
    {
        testStreaming(false);
    }

    private static void assumeIoUring()
    {
        // ICluster.setup() turns off Netty's native transports until a cluster is built
        try (WithProperties properties = new WithProperties().set(IO_NETTY_TRANSPORT_NONATIVE, false))
        {
            assumeTrue(IoUring.isAvailable());
        }
    }

    private Cluster startCluster(boolean streamEntireSSTables) throws Throwable
    {
        return init(builder().withNodes(2)
                             .withConfig(c -> c.with(NETWORK, GOSSIP)
                                               .set("stream_entire_sstables", streamEntireSSTables))
                             .start());
    }

    private static void assertIoUring(Cluster cluster, boolean expected)
    {
        cluster.forEach(i -> i.runOnInstance(() -> {
            SocketFactory factory = MessagingService.instance().socketFactory;
            assertEquals(expected, ((IoEventLoopGroup) factory.defaultGroup()).isIoType(IoUringIoHandler.class));
            assertEquals(expected, ((IoEventLoopGroup) factory.outboundStreamingGroup()).isIoType(IoUringIoHandler.class));
        }));
    }

    private static void testMessages(Cluster cluster, boolean ioUring)
    {
        assertIoUring(cluster, ioUring);
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int, ck int, v text, PRIMARY KEY (pk, ck))"));
        String large = "a".repeat(LARGE_MESSAGE_THRESHOLD);
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, ck, v) VALUES (1, 1, 'a')"), ALL);
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, ck, v) VALUES (1, 2, ?)"), ALL, large);
        for (int node = 1; node <= 2; node++)
            assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT ck, v FROM %s.tbl WHERE pk = 1"), ALL),
                       row(1, "a"),
                       row(2, large));
    }

    private void testStreaming(boolean entireSSTables) throws Throwable
    {
        assumeIoUring();
        try (WithProperties properties = new WithProperties().set(NATIVE_IO_URING_ENABLED, true);
             Cluster cluster = startCluster(entireSSTables))
        {
            assertIoUring(cluster, true);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v text) WITH compression = {'enabled': false}"));
            String value = "a".repeat(1 << 10);
            for (int i = 0; i < 5000; i++)
                cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), i, value);
            cluster.get(1).flush(KEYSPACE);

            cluster.get(2).nodetoolResult("rebuild", "--keyspace", KEYSPACE).asserts().success();

            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT count(*) FROM %s.tbl WHERE v = ? ALLOW FILTERING"), value),
                       row(5000L));
        }
    }
}
