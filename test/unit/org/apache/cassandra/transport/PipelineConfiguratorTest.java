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

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.channel.EventLoopGroup;
import io.netty.channel.epoll.Epoll;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.net.SocketFactory.Provider;

import static org.apache.cassandra.config.EncryptionOptions.TlsEncryptionPolicy.UNENCRYPTED;

public class PipelineConfiguratorTest
{
    @BeforeClass
    public static void setupDD()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testBindWithNioEventLoops() throws Exception
    {
        testBind(Provider.NIO);
    }

    @Test
    public void testBindWithEpollEventLoops() throws Exception
    {
        Assume.assumeTrue(Epoll.isAvailable());
        testBind(Provider.EPOLL);
    }

    private void testBind(Provider provider) throws Exception
    {
        EventLoopGroup group = provider.makeNativeTransportEventLoopGroup();
        try
        {
            new PipelineConfigurator(false, false, UNENCRYPTED)
            .initializeChannel(group,
                               new InetSocketAddress(InetAddress.getLoopbackAddress(), 0),
                               (channel, version) -> { throw new AssertionError(); })
            .sync();
        }
        finally
        {
            group.shutdownGracefully(0, 2, TimeUnit.SECONDS).sync();
        }
    }
}
