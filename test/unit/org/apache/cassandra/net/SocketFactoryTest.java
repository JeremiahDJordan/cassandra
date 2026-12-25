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
package org.apache.cassandra.net;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.TimeUnit;

import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.epoll.Epoll;
import org.apache.cassandra.net.SocketFactory.Provider;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

@RunWith(Parameterized.class)
public class SocketFactoryTest
{
    @Parameterized.Parameter
    public Provider provider;

    @Parameterized.Parameters(name = "{0}")
    public static Object[] providers()
    {
        return Provider.values();
    }

    @Test
    public void testTasksDoNotDelayReadsOfInternodeConnections() throws Exception
    {
        assumeProviderIsAvailable();
        testTasksDoNotDelayReads(provider.makeEventLoopGroup(1, "Test-EventLoop"));
    }

    @Test
    public void testTasksDoNotDelayReadsOfClientConnections() throws Exception
    {
        assumeProviderIsAvailable();
        testTasksDoNotDelayReads(provider.makeNativeTransportEventLoopGroup());
    }

    private void assumeProviderIsAvailable()
    {
        Assume.assumeTrue(provider != Provider.EPOLL || Epoll.isAvailable());
    }

    /**
     * Sends requests over a connection whose event loop always has another task to run.
     */
    private void testTasksDoNotDelayReads(EventLoopGroup group) throws Exception
    {
        BusyEchoHandler handler = new BusyEchoHandler();
        try
        {
            Channel server = new ServerBootstrap().group(group)
                                                  .channelFactory(provider.serverChannelFactory())
                                                  .childHandler(handler)
                                                  .bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                                                  .sync()
                                                  .channel();
            InetSocketAddress address = (InetSocketAddress) server.localAddress();
            try (Socket client = new Socket(address.getAddress(), address.getPort()))
            {
                client.setSoTimeout((int) TimeUnit.SECONDS.toMillis(30));
                long start = nanoTime();
                for (int i = 0; i < 10; i++)
                {
                    // the event loop polls without finding any I/O between the requests
                    Thread.sleep(10);
                    client.getOutputStream().write(i);
                    assertEquals(i, client.getInputStream().read());
                }
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(nanoTime() - start);
                assertTrue("10 requests took " + elapsedMillis + " ms", elapsedMillis < 5000);
            }
        }
        finally
        {
            // an event loop runs all its tasks before it terminates
            handler.stopped = true;
            group.shutdownGracefully(0, 2, TimeUnit.SECONDS).sync();
        }
    }

    private static class BusyEchoHandler extends ChannelInboundHandlerAdapter
    {
        private volatile boolean stopped;

        @Override
        public void channelActive(ChannelHandlerContext ctx)
        {
            runAndReschedule(ctx);
        }

        private void runAndReschedule(ChannelHandlerContext ctx)
        {
            if (!stopped)
                ctx.executor().execute(() -> runAndReschedule(ctx));
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg)
        {
            ctx.writeAndFlush(msg);
        }
    }
}
