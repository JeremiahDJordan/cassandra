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

package org.apache.cassandra.distributed.test.log;

import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;

import org.assertj.core.api.Assertions;
import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.MembershipUtils;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.tcm.transformations.ForceSnapshot;
import org.apache.cassandra.utils.CassandraVersion;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.tcm.membership.NodeVersion.CURRENT_METADATA_VERSION;
import static org.awaitility.Awaitility.await;

@RequiresClusterMetadataService
public class IncompatibleMetadataSerializationVersionTest extends TestBaseImpl
{
    @Test
    public void incompatibleVersionsCauseStartupFailureTest() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(2)
                                        .withInstanceInitializer(BB::install)
                                        .createWithoutStarting())
        {
            cluster.get(1).startup();
            // node1 has joined as normal so any entries committed to the metadata log will be serialized with
            // NodeVersion.CURRENT_METADATA_VERSION. We will join node2, but the BB class used as an instanceInitializer
            // will force it not to recognise this version. This simulates a node running an older, incompatible version
            // attempting to join the cluster and should fail as the metadata log and snapshots it receives at startup
            // are unreadable to it.
            // We'll also set up the uncaught exceptions filter so that errors reported by node2 do not automatically
            // trigger a failure, so that we can assert that the specific error we're expecting is thrown and logged.
            cluster.setUncaughtExceptionsFilter((i, t) -> i != 2);
            try
            {
                cluster.get(2).startup();
                Assert.fail("Node2 startup should fail due to unsupported metadata versions");
            }
            catch (Exception e)
            {
                String expectedError = String.format("Unsupported metadata version \\(%s\\)", CURRENT_METADATA_VERSION.asInt());
                Assert.assertFalse(cluster.get(2)
                                          .logs()
                                          .grep(expectedError)
                                          .getResult()
                                          .isEmpty());
            }
        }
    }

    @Test
    public void laterApacheVersionCausesStartupFailureTest() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(1).withConfig(LaterApacheVersion::configure).start())
        {
            cluster.get(1).runOnInstance(LaterApacheVersion::addApacheNodes);
            cluster.get(1).shutdown().get();

            cluster.setUncaughtExceptionsFilter((i, t) -> i != 1);
            LaterApacheVersion.assertStartupRefused(cluster.get(1));
        }
    }

    @Test
    public void laterApacheVersionRefusesRegistrationTest() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(2).withConfig(LaterApacheVersion::configure).createWithoutStarting())
        {
            cluster.get(1).startup();
            cluster.get(1).runOnInstance(LaterApacheVersion::addApacheNodes);

            cluster.setUncaughtExceptionsFilter((i, t) -> i != 2);
            LaterApacheVersion.assertStartupRefused(cluster.get(2));
            Assert.assertTrue(cluster.get(1).callOnInstance(() -> ClusterMetadata.current().directory.peerId(InetAddressAndPort.getByNameUnchecked("127.0.0.2")) == null));
        }
    }

    @Test
    public void laterApacheVersionRefusesAddressChangeTest() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(2).withConfig(LaterApacheVersion::configure).start())
        {
            cluster.get(1).runOnInstance(LaterApacheVersion::addApacheNodes);
            await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(2).callOnInstance(() -> ClusterMetadata.current().directory.peerId(InetAddressAndPort.getByNameUnchecked("127.0.0.6")) != null));
            cluster.get(2).shutdown().get();
            ClusterUtils.updateAddress(cluster.get(2), "127.0.0.4");

            cluster.setUncaughtExceptionsFilter((i, t) -> i != 2);
            LaterApacheVersion.assertStartupRefused(cluster.get(2));
            Assert.assertTrue(cluster.get(1).callOnInstance(() -> ClusterMetadata.current().directory.peerId(InetAddressAndPort.getByNameUnchecked("127.0.0.4")) == null));
        }
    }

    public static class LaterApacheVersion
    {
        static void configure(IInstanceConfig config)
        {
            // the cluster shuts down the refused node, which runs its messaging and gossip
            config.with(Feature.GOSSIP, Feature.NETWORK)
                  .set("accord.enabled", false)
                  .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
        }

        /**
         * Adds an Apache Cassandra 6.0 node that was in the cluster before the nodes of this build, and an Apache
         * Cassandra node of a release with the next metadata version.
         */
        static void addApacheNodes()
        {
            try
            {
                NodeId apache60 = ClusterMetadataTestHelper.register(InetAddressAndPort.getByName("127.0.0.5"), "datacenter0", "rack0");
                NodeId later = ClusterMetadataTestHelper.register(InetAddressAndPort.getByName("127.0.0.6"), "datacenter0", "rack0");
                ClusterMetadata metadata = ClusterMetadata.current();
                Directory directory = metadata.directory.withNodeVersion(apache60, new NodeVersion(new CassandraVersion("6.0.0"), Version.V10))
                                                        .withNodeVersion(later, MembershipUtils.nodeVersion("6.1.0", Version.V10.asInt() + 1));
                ClusterMetadataTestHelper.commit(new ForceSnapshot(metadata.transformer().with(directory).build().metadata));
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        }

        static void assertStartupRefused(IInvokableInstance instance)
        {
            Assertions.assertThatThrownBy(instance::startup)
                      .hasStackTraceContaining("advertises Apache Cassandra metadata serialization version V11, later than V10");
        }
    }

    public static class BB
    {
        static void install(ClassLoader cl, int node)
        {
            // only change behaviour of node2
            if (node == 2)
            {
                new ByteBuddy().rebase(Version.class)
                               .method(named("fromInt"))
                               .intercept(MethodDelegation.to(BB.class))
                               .make()
                               .load(cl, ClassLoadingStrategy.Default.INJECTION);

                new ByteBuddy().rebase(NodeVersion.class)
                               .method(named("serializationVersion"))
                               .intercept(MethodDelegation.to(BB.class))
                               .make()
                               .load(cl, ClassLoadingStrategy.Default.INJECTION);
            }
        }

        public static Version serializationVersion()
        {
            // This is called during node startup when initializing the LogState class and in particular its static
            // defaultMessageSerializer field. We will emulate the behaviour of a node running an old version.
            return Version.V0;
        }

        public static Version fromInt(int i)
        {
            // Behave as if the supplied version is invalid, unless it is the V0 value we are returning from the other
            // intercepted method. This will cause any other version encountered, such as when receiving versioned log
            // entries from another node, to appear unreadable.
            if (i == Version.V0.asInt())
                return Version.V0;

            throw new IllegalArgumentException("Unsupported metadata version (" + i + ")");
        }
    }

}
