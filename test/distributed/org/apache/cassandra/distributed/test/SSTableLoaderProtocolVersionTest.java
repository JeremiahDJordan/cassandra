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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.util.concurrent.Callable;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.tools.BulkLoader;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.transport.Envelope;
import org.apache.cassandra.transport.ProtocolException;
import org.apache.cassandra.transport.ProtocolVersion;

import static net.bytebuddy.matcher.ElementMatchers.named;

public class SSTableLoaderProtocolVersionTest extends TestBaseImpl
{
    private static final String KEYSPACE = "sstableloader_protocol_version";
    private static final String TABLE = "tbl";

    @Test
    public void bulkLoaderNegotiatesProtocolVersion() throws IOException
    {
        try (Cluster cluster = Cluster.build(1)
                                      .withInstanceInitializer(BB::install)
                                      .withConfig(c -> c.with(Feature.NATIVE_PROTOCOL, Feature.NETWORK, Feature.GOSSIP))
                                      .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + '.' + TABLE + " (pk int PRIMARY KEY, val text)");

            File sstablesToUpload = new File("build/test/cassandra/sstableloader_protocol_version_empty/" + KEYSPACE, TABLE);
            sstablesToUpload.tryCreateDirectories();
            ToolRunner.ToolResult tool = ToolRunner.invokeClass(BulkLoader.class,
                                                                "--nodes", cluster.get(1).config().broadcastAddress().getHostString(),
                                                                "--port", Integer.toString(cluster.get(1).callOnInstance(DatabaseDescriptor::getNativeTransportPort)),
                                                                "--storage-port", Integer.toString(cluster.get(1).callOnInstance(DatabaseDescriptor::getStoragePort)),
                                                                sstablesToUpload.absolutePath());
            tool.assertOnCleanExit();
        }
    }

    /**
     * Makes the node's native transport behave like a server whose newest protocol version is V4.
     */
    public static class BB
    {
        public static void install(ClassLoader classLoader, Integer num)
        {
            new ByteBuddy().rebase(ProtocolVersion.class)
                           .method(named("decode"))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static ProtocolVersion decode(int versionNum, boolean allowOlderProtocols, @SuperCall Callable<ProtocolVersion> zuper) throws Exception
        {
            if (versionNum > ProtocolVersion.V4.asInt() && calledFromEnvelopeDecoder())
                throw new ProtocolException(ProtocolVersion.invalidVersionMessage(versionNum), ProtocolVersion.V4);
            return zuper.call();
        }

        private static boolean calledFromEnvelopeDecoder()
        {
            return StackWalker.getInstance().walk(frames -> frames.anyMatch(f -> f.getClassName().equals(Envelope.Decoder.class.getName())));
        }
    }
}
