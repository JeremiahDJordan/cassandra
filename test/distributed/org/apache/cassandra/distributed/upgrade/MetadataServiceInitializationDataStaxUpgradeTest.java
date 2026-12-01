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

import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import com.google.common.util.concurrent.Uninterruptibles;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Startup;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.migration.CMSInitializationException;
import org.apache.cassandra.tcm.migration.Election;
import org.apache.cassandra.tcm.migration.GossipMetadataPublisher;
import org.apache.cassandra.tcm.migration.GossipRingIdentity;
import org.apache.cassandra.tcm.migration.UpgradeSourceRecord;
import org.apache.cassandra.tcm.transformations.cms.Initialize;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.config.CassandraRelevantProperties.DISCARD_INCOMPLETE_CMS_INITIALIZATION;
import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.config.CassandraRelevantProperties.MIGRATION_DELAY;
import static org.apache.cassandra.config.CassandraRelevantProperties.SCHEMA_PULL_INTERVAL_MS;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The initialization of the metadata service of a cluster upgraded from DataStax 5.0, whose dtest jar is in the
 * directory named by {@code cassandra.test.datastax_50_dtest_jar_dir}, or 4.0: along the upgrade procedure with schema and ring
 * changes in each step, refused until every node runs in NONE, with a schema change on either side of a node's fence,
 * and retried after an aborted attempt.
 */
public class MetadataServiceInitializationDataStaxUpgradeTest extends TopologyDriveTestBase
{
    private static WithProperties properties;

    @BeforeClass
    public static void shortenSchemaPulls()
    {
        // a node that dropped a change pushed while fenced pulls it soon after the fence is cleared
        properties = new WithProperties().set(MIGRATION_DELAY, 1000).set(SCHEMA_PULL_INTERVAL_MS, 5000);
    }

    @AfterClass
    public static void restoreSchemaPulls()
    {
        if (properties != null)
            properties.close();
    }

    /**
     * DataStax 5.0 in NONE, then HCD_2, UPGRADING and NONE, with schema changes from every restarted node, from a
     * DataStax 5.0 node while one remains, and one ring change in each step; the metadata service initialized with
     * schema changes paused, then a schema change through it and a rolling restart.
     */
    @Test
    public void testInitializationAlongTheUpgrade() throws Throwable
    {
        initializeAlongTheUpgrade(dataStax50Version());
    }

    /**
     * The same from DataStax 4.0, whose dtest jar is in the directory named by
     * {@code cassandra.test.datastax_40_dtest_jar_dir}, through HCD_1; the schema changes made while DataStax 4.0 nodes
     * remain reach every node once the roll ends.
     */
    @Test
    public void testInitializationAlongTheUpgradeFromDataStax40() throws Throwable
    {
        initializeAlongTheUpgrade(dataStax40Version());
    }

    private static void initializeAlongTheUpgrade(Version earlier) throws Throwable
    {
        try (UpgradeableCluster cluster = builder(3, earlier, config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(5)).start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            createTable(cluster);
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            List<String> tables = new ArrayList<>();
            createTable(cluster, 1, tables);

            String mode = compatibilityMode(earlier);
            // DataStax 4.0 nodes and nodes of this release exchange no schema, as DataStax 5.0 and 4.0 don't: a change
            // made on one side reaches the other once the roll ends
            boolean exchanges = earlier.version.getMajor() > 4;
            rollingRestart(cluster, CURRENT_VERSION, mode, (c, n) -> {
                createTable(c, n, tables, exchanges);
                if (n > 1)
                    createTable(c, 1, tables, exchanges);
            });
            assertTables(cluster, tables);
            for (IUpgradeableInstance node : cluster)
                assertThat(node.logs().grep("incompatible schema encountered").getResult()).isEmpty();
            IUpgradeableInstance joiner = bootstrap(cluster, newNode(cluster, mode));
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            keys.addAll(write(cluster, 100, 100));

            rollingRestart(cluster, CURRENT_VERSION, "UPGRADING", (c, n) -> createTable(c, n, tables));
            String token = Long.toString(Long.parseLong(ClusterUtils.getTokens(cluster.get(2)).get(0)) + 1000);
            joiner.nodetoolResult("move", token).asserts().success();
            awaitToken(cluster.get(1), "127.0.0.4", token);
            keys.addAll(write(cluster, 200, 100));

            rollingRestart(cluster, CURRENT_VERSION, "NONE", (c, n) -> createTable(c, n, tables));
            joiner.nodetoolResult("decommission").asserts().success();
            joiner.shutdown().get();
            keys.addAll(write(cluster, 300, 100));
            createTable(cluster, 2, tables);
            assertOnReplicas(cluster, keys);

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= 3; n++)
            {
                awaitInitialized(cluster.get(n));
                // the record of the release it upgrades from goes once the node has the initialization in its log
                IInvokableInstance node = (IInvokableInstance) cluster.get(n);
                awaitTrue(() -> node.callOnInstance(() -> UpgradeSourceRecord.read() == null));
            }
            // every node has the same ring and placements
            awaitTrue(() -> {
                Set<String> rings = new HashSet<>();
                for (int n = 1; n <= 3; n++)
                    rings.add(ring(cluster.get(n)));
                return rings.size() == 1;
            });
            assertTables(cluster, tables);

            createTable(cluster, 3, tables);
            Epoch afterInitialization = epoch(cluster.get(3));
            assertThat(afterInitialization.isAfter(Epoch.FIRST.nextEpoch())).isTrue();
            keys.addAll(write(cluster, 400, 100));

            rollingRestart(cluster, CURRENT_VERSION, "NONE", (c, n) -> createTable(c, n, tables));
            assertTables(cluster, tables);
            // the schema tables have this release's layout after the restart
            assertThat(cluster.get(1).executeInternal("SELECT column_name FROM system_schema.columns WHERE keyspace_name = 'system_schema' AND table_name = 'tables' AND column_name = 'fast_path'").length).isEqualTo(1);
            assertOnReplicas(cluster, keys);
        }
    }

    /**
     * An initialization from a node not in NONE is refused by it, and one from a node in NONE is refused by the nodes
     * that aren't, which stay unfenced; with every node in NONE, an alive node can't be ignored.
     */
    @Test
    public void testRefusedUntilEveryNodeRunsInNone() throws Throwable
    {
        try (UpgradeableCluster cluster = gossipEraCluster(builder(3, dataStax50Version(), config -> {}), "UPGRADING", TopologyDriveTestBase::createTable))
        {
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("storage_compatibility_mode is UPGRADING on /127.0.0.1:7012");

            restart(cluster, 1, CURRENT_VERSION, "NONE");
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("refused the initialization of the metadata service; check their logs for the reason");
            for (int n = 2; n <= 3; n++)
            {
                cluster.get(n).logs().watchFor("Refusing election initiation message from /127.0.0.1:7012: Can't initialize the metadata service while storage_compatibility_mode is UPGRADING");
                assertThat(isMigrating(cluster.get(n))).isFalse();
            }
            List<String> tables = new ArrayList<>();
            createTable(cluster, 2, tables);

            restart(cluster, 3, CURRENT_VERSION, "NONE");
            restart(cluster, 2, CURRENT_VERSION, "NONE");
            cluster.get(1).nodetoolResult("cms", "initialize", "--ignore", "127.0.0.3").asserts().failure()
                   .errorContains("ignored node /127.0.0.3:7012 is alive; remove or replace it, or stop it, before initializing");

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
            createTable(cluster, 3, tables);
            assertTables(cluster, tables);
        }
    }

    /**
     * A schema change written on a node after the initiator's capture and before the node's prepare: the attempt is
     * started again, and the change is in the first epoch.
     */
    @Test
    public void testSchemaChangeBeforeMembersFence() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            Faults.hold("publish", "127.0.0.2");
            CompletableFuture<Void> change = CompletableFuture.runAsync(() -> execute(cluster, 2, "CREATE TABLE " + KEYSPACE + ".before_fence (k int PRIMARY KEY)"));
            Faults.awaitReached();
            CompletableFuture<NodeToolResult> initialize = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("cms", "initialize"));
            cluster.get(2).logs().watchFor("Received election initiation message");
            Faults.release();
            change.get(1, TimeUnit.MINUTES);
            initialize.get(5, TimeUnit.MINUTES).asserts().success();
            cluster.get(1).logs().watchFor("The schema changed during the initialization of the metadata service; starting again");
            assertInitializedWith(cluster, "before_fence");
        }
    }

    /**
     * A schema change on a node after its fence waits until the metadata service is initialized, and is then made
     * through it.
     */
    @Test
    public void testSchemaChangeAfterMembersFence() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            // every node prepared and fenced, the initiator held before the first metadata log entry
            Faults.hold("finish", "127.0.0.1");
            CompletableFuture<NodeToolResult> initialize = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("cms", "initialize"));
            Faults.awaitReached();
            assertThat(isMigrating(cluster.get(2))).isTrue();
            CompletableFuture<Void> change = CompletableFuture.runAsync(() -> execute(cluster, 2, "CREATE TABLE " + KEYSPACE + ".after_fence (k int PRIMARY KEY)"));
            Thread.sleep(1000);
            assertThat(change).isNotDone();
            // the fence holds it, not the publisher, which still runs tasks
            ((IInvokableInstance) cluster.get(2)).runOnInstance(() -> GossipMetadataPublisher.instance.runBlocking(publisher -> null));
            Faults.release();
            initialize.get(5, TimeUnit.MINUTES).asserts().success();
            change.get(1, TimeUnit.MINUTES);
            assertInitializedWith(cluster, "after_fence");
            // made through the metadata service, after its initialization
            assertThat(((IInvokableInstance) cluster.get(2)).callOnInstance(() -> ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE)
                                                                                                    .getTableOrViewNullable("after_fence").epoch.getEpoch()))
            .isGreaterThan(Epoch.FIRST.nextEpoch().getEpoch());
        }
    }

    /**
     * A schema change on the initiator held between its preview and its write: the initiator's fence follows it, and
     * the change is in the first epoch.
     */
    @Test
    public void testSchemaChangeOnInitiator() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            Faults.hold("publish", "127.0.0.1");
            CompletableFuture<Void> change = CompletableFuture.runAsync(() -> execute(cluster, 1, "CREATE TABLE " + KEYSPACE + ".on_initiator (k int PRIMARY KEY)"));
            Faults.awaitReached();
            CompletableFuture<NodeToolResult> initialize = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("cms", "initialize"));
            Thread.sleep(1000);
            assertThat(isMigrating(cluster.get(2))).isFalse();
            Faults.release();
            change.get(1, TimeUnit.MINUTES);
            initialize.get(5, TimeUnit.MINUTES).asserts().success();
            assertInitializedWith(cluster, "on_initiator");
        }
    }

    /**
     * An attempt with a node down since a schema change it missed fails for that node's answer. An attempt without an
     * answer from one node is aborted, which unfences the nodes it prepared; the next attempt matches every node by the
     * host id it had before.
     */
    @Test
    public void testRetryAfterAbort() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            Map<Integer, String> hostIds = new HashMap<>();
            for (int n = 1; n <= 3; n++)
                hostIds.put(n, hostId(cluster.get(n)));

            // a node down since before a schema change isn't waited for: it doesn't answer
            cluster.get(3).shutdown().get();
            List<String> tables = new ArrayList<>();
            createTable(cluster, 1, tables, false);
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("Did not get response from [/127.0.0.3:7012]");
            restart(cluster, 3, CURRENT_VERSION, "NONE");
            assertTables(cluster, tables);

            cluster.filters().verbs(Verb.TCM_INIT_MIG_RSP.id).from(3).to(1).drop();
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("Did not get response from [/127.0.0.3:7012]");
            for (int n = 1; n <= 3; n++)
            {
                IUpgradeableInstance node = cluster.get(n);
                awaitTrue(() -> !isMigrating(node));
            }
            createTable(cluster, 3, tables);
            // nothing of the aborted attempt changed how a node knows the others
            for (int n = 1; n <= 3; n++)
            {
                String expected = hostIds.get(n);
                String address = cluster.get(n).config().broadcastAddress().getAddress().getHostAddress();
                for (int m = 1; m <= 3; m++)
                {
                    String hostId = ((IInvokableInstance) cluster.get(m)).callOnInstance(() -> {
                        ClusterMetadata metadata = ClusterMetadata.current();
                        NodeId id = metadata.directory.peerId(InetAddressAndPort.getByNameUnchecked(address));
                        return metadata.directory.hostId(id).toString();
                    });
                    assertThat(hostId).describedAs("host id of node %s on node %s", n, m).isEqualTo(expected);
                }
            }

            cluster.filters().reset();
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
            assertTables(cluster, tables);
        }
    }

    /**
     * The notification of the initialization doesn't reach node 3, nor anything else from the other nodes: it stays
     * fenced, a schema change on it waits, and once it hears from them it catches up and the change is made through
     * the metadata service.
     */
    @Test
    public void testNotificationLost() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            // node 3 gets the prepare and nothing after it
            cluster.filters().inbound().to(3).messagesMatching((from, to, message) -> message.verb() != Verb.TCM_INIT_MIG_REQ.id).drop();
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            awaitInitialized(cluster.get(1));
            awaitInitialized(cluster.get(2));
            assertThat(isMigrating(cluster.get(3))).isTrue();
            assertThat(epoch(cluster.get(3)).isBefore(Epoch.EMPTY)).isTrue();
            CompletableFuture<Void> change = CompletableFuture.runAsync(() -> execute(cluster, 3, "CREATE TABLE " + KEYSPACE + ".notify_lost (k int PRIMARY KEY)"));
            Thread.sleep(1000);
            assertThat(change).isNotDone();

            cluster.filters().reset();
            change.get(1, TimeUnit.MINUTES);
            assertInitializedWith(cluster, "notify_lost");
            assertThat(((IInvokableInstance) cluster.get(3)).callOnInstance(() -> ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE)
                                                                                                    .getTableOrViewNullable("notify_lost").epoch.getEpoch()))
            .isGreaterThan(Epoch.FIRST.nextEpoch().getEpoch());
        }
    }

    /**
     * The initialization fails between its two metadata log entries: the initiator and the prepared nodes keep their
     * fences; the initiator's restart is refused, its start with the discard property, nodetool cms
     * abortinitialization and a schema change then lead to an initialization that holds the change.
     */
    @Test
    public void testFailureBetweenTheEntries() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster(config -> config.set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false)))
        {
            Faults.hold("fail-initialize", "127.0.0.1");
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("stopped between its two metadata log entries; restart this node and follow the steps it logs");
            for (int n = 1; n <= 3; n++)
                assertThat(isMigrating(cluster.get(n))).isTrue();

            IUpgradeableInstance initiator = cluster.get(1);
            initiator.shutdown().get();
            assertStartupRefused(initiator, DISCARD_INCOMPLETE_CMS_INITIALIZATION.getKey());
            try (WithProperties discard = new WithProperties().set(DISCARD_INCOMPLETE_CMS_INITIALIZATION, true))
            {
                initiator.startup();
            }
            ClusterUtils.recordOwnMessagingVersions(cluster);
            awaitPeersUp(cluster);
            cluster.get(2).nodetoolResult("cms", "abortinitialization", "--initiator", "127.0.0.1").asserts().success();
            for (int n = 1; n <= 3; n++)
            {
                IUpgradeableInstance node = cluster.get(n);
                awaitTrue(() -> !isMigrating(node));
            }
            List<String> tables = new ArrayList<>();
            createTable(cluster, 2, tables);

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
            assertInitializedWith(cluster, tables.get(0));
        }
    }

    /**
     * Schema changes made on every node, all along the initialization: it either succeeds or fails asking to pause
     * them, and every acknowledged change is there afterwards; with the changes paused, it succeeds.
     */
    @Test
    public void testSchemaChangesDuringInitialization() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            List<String> created = Collections.synchronizedList(new ArrayList<>());
            AtomicBoolean stop = new AtomicBoolean();
            AtomicBoolean paused = new AtomicBoolean();
            List<Thread> loops = new ArrayList<>();
            for (int n = 1; n <= 3; n++)
            {
                int node = n;
                Thread loop = new Thread(() -> {
                    for (int i = 0; !stop.get(); i++)
                    {
                        if (paused.get())
                        {
                            Uninterruptibles.sleepUninterruptibly(100, TimeUnit.MILLISECONDS);
                            continue;
                        }
                        String table = "loop_" + node + '_' + i;
                        try
                        {
                            execute(cluster, node, "CREATE TABLE " + KEYSPACE + '.' + table + " (k int PRIMARY KEY)");
                            created.add(table);
                        }
                        catch (Throwable t)
                        {
                            // only the retryable error of a change that waited out the initialization
                            if (!String.valueOf(t.getMessage()).contains("retry the change"))
                                throw t;
                        }
                    }
                }, "schema-loop-" + node);
                loops.add(loop);
                loop.start();
            }
            try
            {
                NodeToolResult first = cluster.get(1).nodetoolResult("cms", "initialize");
                if (first.getRc() != 0)
                {
                    first.asserts().errorContains("pause schema changes");
                    // as the error asks: changes paused, including those still waiting for the fence, and the schema agreed
                    paused.set(true);
                    Uninterruptibles.sleepUninterruptibly(15, TimeUnit.SECONDS);
                    awaitTrue(() -> {
                        Set<String> versions = new HashSet<>();
                        for (IUpgradeableInstance node : cluster)
                            versions.add(node.executeInternal("SELECT schema_version FROM system.local WHERE key = 'local'")[0][0].toString());
                        return versions.size() == 1;
                    });
                    cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
                }
            }
            finally
            {
                stop.set(true);
                for (Thread loop : loops)
                    loop.join();
            }
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
            assertTables(cluster, new ArrayList<>(created));
        }
    }

    /**
     * A move admitted after the initiator's first checks and before its fence task: the task sees it and refuses.
     */
    @Test
    public void testMoveBeforeTheFence() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            Faults.hold("checked", "127.0.0.1");
            CompletableFuture<NodeToolResult> initialize = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("cms", "initialize"));
            Faults.awaitReached();
            String token = Long.toString(Long.parseLong(ClusterUtils.getTokens(cluster.get(2)).get(0)) + 1000);
            CompletableFuture<NodeToolResult> move = CompletableFuture.supplyAsync(() -> cluster.get(2).nodetoolResult("move", token));
            awaitTrue(() -> "MOVING".equals(peerState(cluster.get(1), "127.0.0.2")));
            Faults.release();
            initialize.get(5, TimeUnit.MINUTES).asserts().failure()
                      .errorContains("Can't initialize the metadata service while nodes join, leave or move: [/127.0.0.2:7012 MOVING]");
            move.get(5, TimeUnit.MINUTES).asserts().success();
            for (int n = 1; n <= 3; n++)
                assertThat(isMigrating(cluster.get(n))).isFalse();

            for (int n = 1; n <= 3; n++)
                awaitToken(cluster.get(n), "127.0.0.2", token);
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
        }
    }

    /**
     * A node that never joined the ring (join_ring=false since DataStax 5.0) is prepared like a joined one: when it
     * doesn't answer, the initialization fails naming it; when it does, it is fenced and has the first epoch.
     */
    @Test
    public void testNonJoiningMember() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = builder(3, earlier, config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4)).start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            createTable(cluster);
            IInstanceConfig config = cluster.newInstanceConfig();
            config.networkTopology().put(config.broadcastAddress(), NetworkTopology.dcAndRack(cluster.get(1).config().localDatacenter(),
                                                                                            cluster.get(1).config().localRack()));
            IUpgradeableInstance nonJoining = cluster.bootstrap(config, earlier);
            try (WithProperties properties = new WithProperties().set(JOIN_RING, false))
            {
                nonJoining.startup();
            }
            ClusterUtils.recordOwnMessagingVersions(cluster);
            for (String mode : new String[]{ "HCD_2", "UPGRADING", "NONE" })
            {
                for (int n = 4; n >= 1; n--)
                {
                    IUpgradeableInstance node = cluster.get(n);
                    node.shutdown().get();
                    node.config().set("storage_compatibility_mode", mode);
                    node.setVersion(CURRENT_VERSION);
                    try (WithProperties properties = new WithProperties().set(JOIN_RING, n != 4))
                    {
                        node.startup();
                    }
                    ClusterUtils.recordOwnMessagingVersions(cluster);
                    // the non-joining node isn't in the ring nodetool shows
                    for (IUpgradeableInstance peer : cluster)
                    {
                        String address = node.config().broadcastAddress().getAddress().getHostAddress();
                        if (peer != node && !peer.isShutdown() && isCurrent(peer))
                            awaitTrue(() -> ((IInvokableInstance) peer).callOnInstance(() -> FailureDetector.instance.isAlive(InetAddressAndPort.getByNameUnchecked(address))));
                    }
                }
            }
            assertThat(peerState(cluster.get(1), "127.0.0.4")).isEqualTo("REGISTERED");

            cluster.filters().verbs(Verb.TCM_INIT_MIG_RSP.id).from(4).to(1).drop();
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("Did not get response from [/127.0.0.4:7012]");
            IUpgradeableInstance member = cluster.get(4);
            awaitTrue(() -> !isMigrating(member));
            cluster.filters().reset();

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            cluster.get(4).logs().watchFor("Received election initiation message");
            for (int n = 1; n <= 4; n++)
                awaitInitialized(cluster.get(n));
            assertThat(peerState(cluster.get(4), "127.0.0.4")).isEqualTo("REGISTERED");
        }
    }

    private UpgradeableCluster initializationCluster() throws Throwable
    {
        return initializationCluster(config -> {});
    }

    private UpgradeableCluster initializationCluster(Consumer<IInstanceConfig> config) throws Throwable
    {
        Faults.reset();
        // tokens for a fourth node that joins
        return gossipEraCluster(builder(3, dataStax50Version(), config).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                                                                       .withInstanceInitializer(Interceptor::install),
                                "NONE",
                                TopologyDriveTestBase::createTable);
    }

    private static void createTable(UpgradeableCluster cluster, int node, List<String> tables)
    {
        createTable(cluster, node, tables, true);
    }

    private static void createTable(UpgradeableCluster cluster, int node, List<String> tables, boolean everywhere)
    {
        String table = "t" + tables.size();
        execute(cluster, node, "CREATE TABLE " + KEYSPACE + '.' + table + " (k int PRIMARY KEY, v int)");
        tables.add(table);
        if (everywhere)
            assertTables(cluster, tables);
    }

    private static void execute(UpgradeableCluster cluster, int node, String statement)
    {
        cluster.coordinator(node).execute(statement, ConsistencyLevel.ONE);
    }

    // every running node has the tables
    private static void assertTables(UpgradeableCluster cluster, List<String> tables)
    {
        for (IUpgradeableInstance node : cluster)
        {
            if (node.isShutdown())
                continue;
            for (String table : tables)
                awaitTrue(() -> node.executeInternal("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?", KEYSPACE, table).length == 1);
        }
    }

    private static void assertInitializedWith(UpgradeableCluster cluster, String table)
    {
        for (IUpgradeableInstance node : cluster)
        {
            awaitInitialized(node);
            awaitTrue(() -> ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE).getTableOrViewNullable(table) != null));
        }
    }

    private static void awaitInitialized(IUpgradeableInstance node)
    {
        awaitTrue(() -> ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadata.current().epoch.isAfter(Epoch.FIRST)
                                                                         && !ClusterMetadataService.instance().isMigrating()));
    }

    // the state of the node at the address in the given node's cluster metadata
    private static String peerState(IUpgradeableInstance node, String address)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            NodeId id = metadata.directory.peerId(InetAddressAndPort.getByNameUnchecked(address));
            return id == null ? null : metadata.directory.peerState(id).name();
        });
    }

    // the epoch, the nodes with their tokens by host id, and the placements by replication, of the node's metadata
    private static String ring(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            Map<String, String> placements = new TreeMap<>();
            metadata.placements().forEach((params, placement) -> placements.put(params.toString(), placement.toString()));
            return metadata.epoch + " " + new TreeMap<>(GossipRingIdentity.nodes(metadata.directory, metadata.tokenMap)) + ' ' + placements;
        });
    }

    private static boolean isCurrent(IUpgradeableInstance node)
    {
        return node.getReleaseVersionString().startsWith("6.");
    }

    private static boolean isMigrating(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> Election.instance.isMigrating());
    }

    private static Epoch epoch(IUpgradeableInstance node)
    {
        long epoch = ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
        return Epoch.create(epoch);
    }

    private static void awaitTrue(Callable<Boolean> condition)
    {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
        try
        {
            while (!condition.call())
            {
                if (System.nanoTime() > deadline)
                    throw new AssertionError("Condition not met in a minute");
                Thread.sleep(100);
            }
        }
        catch (RuntimeException | AssertionError e)
        {
            throw e;
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
    }

    /**
     * Holds a node of this release at a point of the initialization until released: "publish", a schema change between
     * its preview and its write; "finish", the initiator once every node is prepared; "checked", the initiator after its
     * first checks. "fail-initialize" fails the commit of the second entry, once.
     */
    @Shared
    public static class Faults
    {
        private static String point;
        private static String address;
        private static CountDownLatch reached;
        private static CountDownLatch released;

        public static synchronized void reset()
        {
            point = null;
            address = null;
            reached = new CountDownLatch(1);
            released = new CountDownLatch(1);
        }

        public static synchronized void hold(String point, String address)
        {
            Faults.point = point;
            Faults.address = address;
        }

        // once: the hold applies to the first time the node reaches the point
        public static void holdIfAt(String point, String address)
        {
            CountDownLatch release;
            synchronized (Faults.class)
            {
                if (!Objects.equals(point, Faults.point) || !Objects.equals(address, Faults.address))
                    return;
                Faults.point = null;
                release = released;
                reached.countDown();
            }
            try
            {
                release.await(2, TimeUnit.MINUTES);
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
        }

        // once: true the first time the node reaches the point, without holding it
        public static synchronized boolean take(String point, String address)
        {
            if (!Objects.equals(point, Faults.point) || !Objects.equals(address, Faults.address))
                return false;
            Faults.point = null;
            return true;
        }

        public static void awaitReached() throws InterruptedException
        {
            CountDownLatch latch;
            synchronized (Faults.class)
            {
                latch = reached;
            }
            assertThat(latch.await(1, TimeUnit.MINUTES)).isTrue();
        }

        public static void release()
        {
            CountDownLatch latch;
            synchronized (Faults.class)
            {
                latch = released;
            }
            latch.countDown();
        }
    }

    public static class Interceptor
    {
        public static void install(ClassLoader cl, int id)
        {
            // a node of the earlier release
            if (((URLClassLoader) cl).findResource("org/apache/cassandra/tcm/migration/GossipMetadataPublisher.class") == null)
                return;
            new ByteBuddy().rebase(GossipMetadataPublisher.class)
                           .method(named("publish").and(takesArguments(2)))
                           .intercept(MethodDelegation.to(PublishInterceptor.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(ClusterMetadataService.class)
                           .method(named("commit").and(takesArguments(3)))
                           .intercept(MethodDelegation.to(CommitInterceptor.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(Election.class)
                           .method(named("checkCanInitialize"))
                           .intercept(MethodDelegation.to(CheckInterceptor.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(Startup.class)
                           .method(named("initializeAsFirstCMSNode"))
                           .intercept(MethodDelegation.to(FinishInterceptor.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }
    }

    public static class PublishInterceptor
    {
        @SuppressWarnings("unused")
        public static ClusterMetadata publish(DistributedSchema schema, Runnable beforePublish, @SuperCall Callable<ClusterMetadata> zuper) throws Exception
        {
            if (schema != null)
                Faults.holdIfAt("publish", FBUtilities.getBroadcastAddressAndPort().getAddress().getHostAddress());
            return zuper.call();
        }
    }

    public static class CommitInterceptor
    {
        @SuppressWarnings("unused")
        public static Object commit(@Argument(0) Transformation transformation, @SuperCall Callable<?> zuper) throws Exception
        {
            if (transformation instanceof Initialize)
            {
                String self = FBUtilities.getBroadcastAddressAndPort().getAddress().getHostAddress();
                if (Faults.take("fail-initialize", self))
                    throw new CMSInitializationException();
            }
            return zuper.call();
        }
    }

    public static class CheckInterceptor
    {
        @SuppressWarnings("unused")
        public static void checkCanInitialize(@SuperCall Callable<Void> zuper) throws Exception
        {
            zuper.call();
            Faults.holdIfAt("checked", FBUtilities.getBroadcastAddressAndPort().getAddress().getHostAddress());
        }
    }

    public static class FinishInterceptor
    {
        @SuppressWarnings("unused")
        public static void initializeAsFirstCMSNode(@SuperCall Callable<Void> zuper) throws Exception
        {
            Faults.holdIfAt("finish", FBUtilities.getBroadcastAddressAndPort().getAddress().getHostAddress());
            zuper.call();
        }
    }
}
