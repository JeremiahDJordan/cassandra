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
package org.apache.cassandra.service;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.channel.IoEventLoopGroup;
import io.netty.channel.IoHandler;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollIoHandler;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.uring.IoUring;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.IO_NETTY_TRANSPORT_NONATIVE;
import static org.apache.cassandra.config.CassandraRelevantProperties.NATIVE_EPOLL_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.NATIVE_IO_URING_ENABLED;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * io_uring is enabled, but not available, as where seccomp blocks it.
 */
public class IoUringUnavailableTest
{
    private static WithProperties ioUringEnabled;

    @BeforeClass
    public static void setupDD()
    {
        // Netty reads this once per native transport, when the class of the transport is initialized
        try (WithProperties properties = new WithProperties().set(IO_NETTY_TRANSPORT_NONATIVE, true))
        {
            assertFalse(IoUring.isAvailable());
        }
        ioUringEnabled = new WithProperties().set(NATIVE_IO_URING_ENABLED, true);
        DatabaseDescriptor.daemonInitialization();
    }

    @AfterClass
    public static void resetProperties()
    {
        ioUringEnabled.close();
    }

    @Test
    public void testFallBackToEpoll()
    {
        assumeTrue(Epoll.isAvailable());
        testTransport(EpollIoHandler.class);
    }

    @Test
    public void testFallBackToNio()
    {
        try (WithProperties properties = new WithProperties().set(NATIVE_EPOLL_ENABLED, false))
        {
            testTransport(NioIoHandler.class);
        }
    }

    private static void testTransport(Class<? extends IoHandler> expected)
    {
        NativeTransportService service = new NativeTransportService();
        try
        {
            service.start();
            assertTrue(service.isRunning());
            assertTrue(((IoEventLoopGroup) service.getWorkerGroup()).isIoType(expected));
        }
        finally
        {
            service.destroy();
        }
    }
}
