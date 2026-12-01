/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.distributed.upgrade;

import java.io.File;
import java.io.IOException;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.apache.commons.io.FileUtils;

import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.migration.GossipTopologyDriver;
import org.apache.cassandra.tcm.ownership.DataPlacement;
import org.apache.cassandra.tcm.ownership.MovementMap;
import org.apache.cassandra.tcm.sequences.BootstrapAndJoin;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.config.CassandraRelevantProperties.DTEST_AVOID_SYSTEM_EXIT;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Helpers and fault injection of the tests of ring changes driven by nodes of this release in a cluster of this release
 * before the metadata service is initialized, the cluster moved from DataStax 5.0, whose dtest jar is in the directory
 * named by {@code cassandra.test.datastax_50_dtest_jar_dir}, to HCD_2.
 */
public abstract class GossipTopologyDriveTestBase extends TopologyDriveTestBase
{
    protected static final String GOSSIP_STATE_ERROR = "Cannot construct gossip state";

    protected static void assertThatStartupFails(IUpgradeableInstance node, String message)
    {
        // a refused start exits the JVM otherwise
        try (WithProperties properties = new WithProperties().set(DTEST_AVOID_SYSTEM_EXIT, true))
        {
            node.startup();
        }
        catch (Throwable t)
        {
            assertThat(t).hasStackTraceContaining(message);
            return;
        }
        throw new AssertionError("The start of " + node.config().broadcastAddress() + " wasn't refused");
    }

    // whether the writes of the test's keyspace go to replicas the reads don't, as node 1 sees the ring
    protected static boolean pendingWrites(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            DataPlacement placement = metadata.placements().get(metadata.schema.getKeyspaceMetadata(KEYSPACE).params.replication);
            return !placement.writes.equals(placement.reads);
        });
    }

    protected static void awaitState(IUpgradeableInstance node, String address, String expected) throws InterruptedException
    {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
        while (!expected.equals(state(node, address)) && System.nanoTime() < deadline)
            Thread.sleep(100);
        assertThat(state(node, address)).isEqualTo(expected);
    }

    // the state of the node at the address in the cluster metadata of the given node of this release
    protected static String state(IUpgradeableInstance node, String address)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            NodeId id = metadata.directory.peerId(InetAddressAndPort.getByNameUnchecked(address));
            return id == null ? null : metadata.directory.peerState(id).name();
        });
    }

    protected UpgradeableCluster cluster(int nodes) throws Throwable
    {
        Faults.reset();
        Version earlier = dataStax50Version();
        UpgradeableCluster.Builder builder = builder(nodes, earlier, config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(nodes + 3))
                                                                                .withInstanceInitializer(Interceptor::install);
        return gossipEraCluster(builder, "HCD_2", TopologyDriveTestBase::createTable);
    }

    protected static void wipe(IUpgradeableInstance node) throws IOException
    {
        List<String> directories = new ArrayList<>();
        for (String name : new String[]{ "saved_caches_directory", "commitlog_directory", "hints_directory", "cdc_raw_directory", "metadata_directory" })
        {
            Object directory = node.config().get(name);
            if (directory != null)
                directories.add(directory.toString());
        }
        for (String directory : (String[]) node.config().get("data_file_directories"))
            directories.add(directory);
        for (String directory : directories)
            FileUtils.deleteDirectory(new File(directory));
    }

    /**
     * The faults the nodes of this release meet, by address: bootstrap streams that fail, a stream held until
     * released, refusals of the join as if the metadata service had been initialized.
     */
    @Shared
    public static class Faults
    {
        private static final Map<String, Integer> failedStreams = new HashMap<>();
        private static final Map<String, Integer> refusedJoins = new HashMap<>();
        private static final Map<String, Integer> streams = new HashMap<>();
        private static String held;
        private static CountDownLatch released;

        public static synchronized void reset()
        {
            failedStreams.clear();
            refusedJoins.clear();
            streams.clear();
            held = null;
            released = new CountDownLatch(1);
        }

        public static synchronized void failStreams(String address, int count)
        {
            failedStreams.put(address, count);
        }

        public static synchronized void refuseJoins(String address, int count)
        {
            refusedJoins.put(address, count);
        }

        public static synchronized void hold(String address)
        {
            held = address;
        }

        public static void release()
        {
            released().countDown();
        }

        public static synchronized int streams(String address)
        {
            return streams.getOrDefault(address, 0);
        }

        public static synchronized boolean isHeld(String address)
        {
            return address.equals(held);
        }

        public static synchronized CountDownLatch released()
        {
            return released;
        }

        public static synchronized boolean failStream(String address)
        {
            return take(failedStreams, address);
        }

        public static synchronized boolean refuseJoin(String address)
        {
            return take(refusedJoins, address);
        }

        public static synchronized void streamed(String address)
        {
            streams.merge(address, 1, Integer::sum);
        }

        private static boolean take(Map<String, Integer> faults, String address)
        {
            int left = faults.getOrDefault(address, 0);
            if (left == 0)
                return false;
            faults.put(address, left - 1);
            return true;
        }
    }

    public static class Interceptor
    {
        public static void install(ClassLoader cl, int id)
        {
            // a node of the earlier release
            if (((URLClassLoader) cl).findResource("org/apache/cassandra/tcm/migration/GossipTopologyDriver.class") == null)
                return;
            new ByteBuddy().rebase(BootstrapAndJoin.class)
                           .method(named("bootstrap").and(takesArguments(6)))
                           .intercept(MethodDelegation.to(Interceptor.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(GossipTopologyDriver.class)
                           .method(named("checkNoMetadataService"))
                           .intercept(MethodDelegation.to(Interceptor.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static boolean bootstrap(Collection<Token> tokens,
                                        long bootstrapTimeoutMillis,
                                        ClusterMetadata metadata,
                                        InetAddressAndPort beingReplaced,
                                        MovementMap movements,
                                        MovementMap strictMovements,
                                        @SuperCall Callable<Boolean> zuper) throws Exception
        {
            String self = FBUtilities.getBroadcastAddressAndPort().getAddress().getHostAddress();
            if (Faults.isHeld(self) || Faults.failStream(self))
            {
                // as the real method saves them before it streams
                SystemKeyspace.updateLocalTokens(tokens);
                if (Faults.isHeld(self))
                    Uninterruptibles.awaitUninterruptibly(Faults.released());
                return false;
            }
            Faults.streamed(self);
            return zuper.call();
        }

        @SuppressWarnings("unused")
        public static void checkNoMetadataService(@SuperCall Callable<?> zuper) throws Exception
        {
            if (Faults.refuseJoin(FBUtilities.getBroadcastAddressAndPort().getAddress().getHostAddress()))
                throw new IllegalStateException("The cluster metadata service was initialized while this node joined the ring; " +
                                                "restart this node to join through the metadata service");
            zuper.call();
        }
    }
}
