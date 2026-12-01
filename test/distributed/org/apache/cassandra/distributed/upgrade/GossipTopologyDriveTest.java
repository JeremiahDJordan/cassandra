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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.apache.commons.io.FileUtils;
import org.junit.Test;

import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.migration.GossipTopologyDriver;
import org.apache.cassandra.tcm.ownership.DataPlacement;
import org.apache.cassandra.tcm.ownership.MovementMap;
import org.apache.cassandra.tcm.sequences.BootstrapAndJoin;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Shared;
import org.apache.cassandra.utils.TimeUUID;

import static java.util.concurrent.TimeUnit.DAYS;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.config.CassandraRelevantProperties.DTEST_AVOID_SYSTEM_EXIT;
import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.config.CassandraRelevantProperties.REPLACE_ADDRESS_FIRST_BOOT;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_MAX_ATTEMPTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_TIMEOUT;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ring changes driven by nodes of this release in a cluster of this release before the metadata service is
 * initialized, the cluster moved from DataStax 5.0, whose dtest jar is in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir}, to HCD_2.
 */
public class GossipTopologyDriveTest extends TopologyDriveTestBase
{
    private static final String GOSSIP_STATE_ERROR = "Cannot construct gossip state";

    @Test
    public void testBootstrapMoveAndDecommission() throws Throwable
    {
        try (UpgradeableCluster cluster = cluster(3))
        {
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            IUpgradeableInstance joiner;
            try (Workload workload = new Workload(cluster, 1000))
            {
                joiner = bootstrap(cluster, newNode(cluster, "HCD_2"));
                keys.addAll(workload.acknowledged);
            }
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            assertOnReplicas(cluster, keys);

            // a node stopped while moving is told to run the same move again, which completes it
            String token = Long.toString(Long.parseLong(ClusterUtils.getTokens(cluster.get(1)).get(0)) + 1000);
            CompletableFuture<NodeToolResult> stopped = CompletableFuture.supplyAsync(() -> joiner.nodetoolResult("move", token));
            awaitState(cluster.get(1), "127.0.0.4", "MOVING");
            joiner.shutdown().get();
            stopped.handle((r, t) -> null).get(1, TimeUnit.MINUTES);
            joiner.startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            joiner.logs().watchFor("run the same nodetool move again to complete it");
            assertThat(joiner.logs().grep(GOSSIP_STATE_ERROR).getResult()).isEmpty();
            try (Workload workload = new Workload(cluster, 10_000))
            {
                joiner.nodetoolResult("move", token).asserts().success();
                keys.addAll(workload.acknowledged);
            }
            awaitToken(cluster.get(1), "127.0.0.4", token);
            assertOnReplicas(cluster, keys);

            // a node that keeps a batch it doesn't decode refuses to leave, before it announces LEAVING
            String batch = ((IInvokableInstance) cluster.get(2)).callOnInstance(() -> {
                TimeUUID id = TimeUUID.Generator.atUnixMillis(currentTimeMillis() - DAYS.toMillis(1), 0);
                executeInternal("INSERT INTO system.batches (id, mutations, version) VALUES (?, ?, ?)",
                                id, List.of(ByteBuffer.wrap(new byte[]{ 1 })), MessagingService.maximum_version + 1);
                return id.toString();
            });
            cluster.get(2).nodetoolResult("decommission").asserts().failure().errorContains(batch);
            ((IInvokableInstance) cluster.get(2)).runOnInstance(() -> executeInternal("DELETE FROM system.batches WHERE id = ?",
                                                                                      TimeUUID.fromString(batch)));

            try (Workload workload = new Workload(cluster, 20_000))
            {
                cluster.get(2).nodetoolResult("decommission").asserts().success();
                keys.addAll(workload.acknowledged);
            }
            cluster.get(2).shutdown().get();
            assertThat(ClusterUtils.ring(cluster.get(1))).noneMatch(node -> node.getAddress().equals("127.0.0.2"));
            assertOnReplicas(cluster, keys);
        }
    }

    @Test
    public void testReplace() throws Throwable
    {
        try (UpgradeableCluster cluster = cluster(4))
        {
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));

            // another address
            IUpgradeableInstance replaced = cluster.get(3);
            replaced.shutdown().get();
            IInstanceConfig config = newNode(cluster, "HCD_2");
            IUpgradeableInstance replacement;
            try (Workload workload = new Workload(cluster, 1000);
                 WithProperties properties = new WithProperties().set(REPLACE_ADDRESS_FIRST_BOOT, "127.0.0.3"))
            {
                replacement = bootstrap(cluster, config);
                keys.addAll(workload.acknowledged);
            }
            ClusterUtils.awaitRingJoin(cluster.get(1), replacement);
            String replacedToken = ClusterUtils.getTokens(replaced).get(0);
            assertThat(ClusterUtils.ring(cluster.get(1))).anyMatch(node -> node.getAddress().equals("127.0.0.5") && node.getToken().equals(replacedToken))
                                                          .noneMatch(node -> node.getAddress().equals("127.0.0.3"));
            assertOnReplicas(cluster, keys);

            // the same address, the node's data lost; its first stream fails, and a restart completes the replacement
            Faults.failStreams("127.0.0.2", 1);
            IUpgradeableInstance lost = cluster.get(2);
            String hostId = hostId(lost);
            lost.shutdown().get();
            wipe(lost);
            try (Workload workload = new Workload(cluster, 10_000);
                 WithProperties properties = new WithProperties().set(REPLACE_ADDRESS_FIRST_BOOT, "127.0.0.2"))
            {
                lost.config().set("auto_bootstrap", true);
                lost.startup();
                ClusterUtils.recordOwnMessagingVersions(cluster);
                assertThat(lost.nodetoolResult("bootstrap", "resume", "--force").getError())
                .hasMessageContaining("resumes when the node is restarted");
                lost.shutdown().get();
                lost.startup();
                ClusterUtils.recordOwnMessagingVersions(cluster);
                keys.addAll(workload.acknowledged);
            }
            assertThat(Faults.streams("127.0.0.2")).isEqualTo(1);
            // the replacement keeps the replaced node's host id, as in DataStax 5.0
            assertThat(hostId(lost)).isEqualTo(hostId);
            assertOnReplicas(cluster, keys);
        }
    }

    @Test
    public void testRemoveNode() throws Throwable
    {
        try (UpgradeableCluster cluster = cluster(4))
        {
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            IUpgradeableInstance removed = cluster.get(4);
            String hostId = hostId(removed);
            removed.shutdown().get();
            assertThat(cluster.get(1).nodetoolResult("removenode", "force").getError()).hasMessageContaining("removenode --force <host id>");
            try (Workload workload = new Workload(cluster, 1000))
            {
                cluster.get(1).nodetoolResult("removenode", hostId).asserts().success();
                keys.addAll(workload.acknowledged);
            }
            assertThat(cluster.get(1).nodetoolResult("removenode", "status").getStdout()).contains("No token removals in process.");
            assertThat(ClusterUtils.ring(cluster.get(2))).noneMatch(node -> node.getAddress().equals("127.0.0.4"));
            assertOnReplicas(cluster, keys);

            // a gaining node that never confirms holds the removal until it is forced
            IUpgradeableInstance forced = cluster.get(3);
            String forcedId = hostId(forced);
            forced.shutdown().get();
            cluster.filters().verbs(Verb.REPLICATION_DONE_REQ.id).from(2).to(1).drop();
            CompletableFuture<Void> removal = CompletableFuture.runAsync(() -> cluster.get(1).nodetoolResult("removenode", forcedId).asserts().success());
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
            String status;
            do
            {
                Thread.sleep(500);
                status = cluster.get(1).nodetoolResult("removenode", "status").getStdout();
            }
            while (!status.contains("Waiting for replication confirmation from [/127.0.0.2]") && System.nanoTime() < deadline);
            assertThat(status).contains("Waiting for replication confirmation from [/127.0.0.2]");
            cluster.get(1).nodetoolResult("removenode", "--force", forcedId).asserts().success();
            removal.get(1, TimeUnit.MINUTES);
            cluster.filters().reset();
            assertThat(ClusterUtils.ring(cluster.get(2))).noneMatch(node -> node.getAddress().equals("127.0.0.3"));
        }
    }

    @Test
    public void testBootstrapRecovery() throws Throwable
    {
        try (UpgradeableCluster cluster = cluster(3))
        {
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));

            // the joiner's streaming fails and it is left joining; the resumed bootstrap streams, and is refused as if
            // the metadata service had been initialized meanwhile; the restart the refusal asks for streams again
            Faults.failStreams("127.0.0.4", 1);
            Faults.refuseJoins("127.0.0.4", 1);
            IUpgradeableInstance joiner = bootstrap(cluster, newNode(cluster, "HCD_2"));
            assertThat(state(cluster.get(1), "127.0.0.4")).isEqualTo("BOOTSTRAPPING");
            assertThat(joiner.nodetoolResult("bootstrap", "resume", "--force").getError())
            .hasMessageContaining("restart this node to join through the metadata service");
            assertThat(Faults.streams("127.0.0.4")).isEqualTo(1);
            assertThat(((IInvokableInstance) joiner).callOnInstance(() -> SystemKeyspace.getBootstrapState().name())).isEqualTo("IN_PROGRESS");
            joiner.shutdown().get();
            joiner.startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            assertThat(Faults.streams("127.0.0.4")).isEqualTo(2);
            assertThat(joiner.logs().grep(GOSSIP_STATE_ERROR).getResult()).isEmpty();
            assertOnReplicas(cluster, keys);

            // a new node can't start without joining the ring
            IInstanceConfig notJoining = newNode(cluster, "HCD_2").set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
            IUpgradeableInstance notJoiningNode = cluster.bootstrap(notJoining, CURRENT_VERSION);
            try (WithProperties properties = new WithProperties().set(JOIN_RING, false))
            {
                assertThatStartupFails(notJoiningNode, "can't start with -Dcassandra.join_ring=false");
            }
            notJoiningNode.shutdown().get();

            // a joiner that its peers lose while it streams is evicted, and its pending ranges go
            Faults.hold("127.0.0.6");
            IUpgradeableInstance stopped = cluster.bootstrap(newNode(cluster, "HCD_2").set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false), CURRENT_VERSION);
            CompletableFuture<Void> start = CompletableFuture.runAsync(stopped::startup);
            try
            {
                awaitState(cluster.get(1), "127.0.0.6", "BOOTSTRAPPING");
                assertThat(pendingWrites(cluster.get(1))).isTrue();
                cluster.filters().allVerbs().from(6).drop();
                cluster.filters().allVerbs().to(6).drop();
                long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
                while (state(cluster.get(1), "127.0.0.6") != null && System.nanoTime() < deadline)
                    Thread.sleep(500);
                assertThat(state(cluster.get(1), "127.0.0.6")).isNull();
                assertThat(pendingWrites(cluster.get(1))).isFalse();
            }
            finally
            {
                Faults.release();
            }
            start.handle((r, t) -> null).get(1, TimeUnit.MINUTES);
            cluster.filters().reset();

            // that joiner, whose bootstrap isn't complete, doesn't start from its stored peers when no seed answers
            stopped.shutdown().get();
            for (int node = 1; node <= 4; node++)
                cluster.get(node).shutdown().get();
            try (WithProperties properties = new WithProperties().set(TCM_SHADOW_ROUND_TIMEOUT, 2000).set(TCM_SHADOW_ROUND_MAX_ATTEMPTS, 2))
            {
                assertThatStartupFails(stopped, "starts only when a seed answers");
            }
        }
    }

    private static void assertThatStartupFails(IUpgradeableInstance node, String message)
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
    private static boolean pendingWrites(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            DataPlacement placement = metadata.placements().get(metadata.schema.getKeyspaceMetadata(KEYSPACE).params.replication);
            return !placement.writes.equals(placement.reads);
        });
    }

    private static void awaitState(IUpgradeableInstance node, String address, String expected) throws InterruptedException
    {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
        while (!expected.equals(state(node, address)) && System.nanoTime() < deadline)
            Thread.sleep(100);
        assertThat(state(node, address)).isEqualTo(expected);
    }

    // the state of the node at the address in the cluster metadata of the given node of this release
    private static String state(IUpgradeableInstance node, String address)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            NodeId id = metadata.directory.peerId(InetAddressAndPort.getByNameUnchecked(address));
            return id == null ? null : metadata.directory.peerState(id).name();
        });
    }

    private UpgradeableCluster cluster(int nodes) throws Throwable
    {
        Faults.reset();
        Version earlier = dataStax50Version();
        UpgradeableCluster.Builder builder = builder(nodes, earlier, config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(nodes + 3))
                                                                                .withInstanceInitializer(Interceptor::install);
        return gossipEraCluster(builder, "HCD_2", TopologyDriveTestBase::createTable);
    }

    private static void wipe(IUpgradeableInstance node) throws IOException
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
