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

package org.apache.cassandra.distributed.test.hostreplacement;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.net.InetAddress;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.assertj.core.api.Assertions;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.Uninterruptibles;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.sequences.InProgressSequences;
import org.apache.cassandra.tcm.sequences.SequenceState;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_UNSAFE_REPLACE;
import static org.apache.cassandra.config.CassandraRelevantProperties.BOOTSTRAP_SKIP_SCHEMA_CHECK;
import static org.apache.cassandra.config.CassandraRelevantProperties.DTEST_ACCORD_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIPER_QUARANTINE_DELAY;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.addInstance;
import static org.apache.cassandra.distributed.shared.ClusterUtils.assertInRing;
import static org.apache.cassandra.distributed.shared.ClusterUtils.assertRingIs;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitRingHealthy;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitRingJoin;
import static org.apache.cassandra.distributed.shared.ClusterUtils.getCurrentEpoch;
import static org.apache.cassandra.distributed.shared.ClusterUtils.getTokenMetadataTokens;
import static org.apache.cassandra.distributed.shared.ClusterUtils.replaceHostAndStart;
import static org.apache.cassandra.distributed.shared.ClusterUtils.startHostReplacement;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopUnchecked;
import static org.apache.cassandra.distributed.shared.ClusterUtils.updateAddress;
import static org.apache.cassandra.tcm.Transformation.Kind.START_REPLACE;
import static org.junit.Assert.fail;

@RequiresClusterMetadataService
public class HostReplacementTest extends TestBaseImpl
{
    private static final Logger logger = LoggerFactory.getLogger(HostReplacementTest.class);

    @BeforeClass
    public static void setQuarantine()
    {
        // Gossip has a notiion of quarantine, which is used to remove "fat clients" and "gossip only members"
        // from the ring if not updated recently (recently is defined by this config).
        // The reason for setting to 0 is to make sure even under such an aggressive environment, we do NOT remove
        // nodes from the peers table. Only for this class: the classes that use its helpers start nodes through
        // gossip, which without a quarantine removes a node from gossip as a fat client while it joins
        GOSSIPER_QUARANTINE_DELAY.setInt(0);
    }

    @AfterClass
    public static void resetQuarantine()
    {
        GOSSIPER_QUARANTINE_DELAY.reset();
    }

    /**
     * Attempt to do a host replacement on a down host
     */
    @Test
    public void replaceDownedHost() throws IOException
    {
        // start with 2 nodes, stop both nodes, start the seed, host replace the down node)
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(2);
        try (Cluster cluster = Cluster.build(2)
                                      .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK))
                                      .withTokenSupplier(node -> even.token(node == 3 ? 2 : node))
                                      .start())
        {
            IInvokableInstance seed = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(2);

            setupCluster(cluster);

            // collect rows to detect issues later on if the state doesn't match
            SimpleQueryResult expectedState = seed.coordinator().executeWithResult("SELECT * FROM " + KEYSPACE + ".tbl", ConsistencyLevel.ALL);

            stopUnchecked(nodeToRemove);

            // now create a new node to replace the other node
            IInvokableInstance replacingNode = replaceHostAndStart(cluster, nodeToRemove, props -> {
                // since we have a downed host there might be a schema version which is old show up but
                // can't be fetched since the host is down...
                props.set(BOOTSTRAP_SKIP_SCHEMA_CHECK, true);
            });

            // wait till the replacing node is in the ring
            awaitRingJoin(seed, replacingNode);
            awaitRingJoin(replacingNode, seed);

            // make sure all nodes are healthy
            awaitRingHealthy(seed);

            assertRingIs(seed, seed, replacingNode);
            logger.info("Current ring is {}", assertRingIs(replacingNode, seed, replacingNode));

            assertRows(replacingNode.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl"),
                                                     expectedState.toObjectArrays());
            validateRows(seed.coordinator(), expectedState);
            validateRows(replacingNode.coordinator(), expectedState);
            String replacingNodeAddress = replacingNode.config().broadcastAddress().getHostString();
            validateGossipStatusNormal(seed, replacingNodeAddress);
            validateGossipStatusNormal(replacingNode, replacingNodeAddress);
            validatePeersTables(seed, replacingNode, even);
        }
    }

    @Test
    public void replaceDownedHostInAnotherRack() throws IOException
    {
        try (Cluster cluster = threeRackCluster())
        {
            IInvokableInstance seed = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(3);
            setupCluster(cluster);
            stopUnchecked(nodeToRemove);

            IInvokableInstance replacement = addInstance(cluster, cluster.get(2).config(), c -> c.set("auto_bootstrap", true));
            long epoch = getCurrentEpoch(seed).getEpoch();
            Assertions.assertThatThrownBy(() -> startHostReplacement(nodeToRemove, replacement))
                      .hasMessageContaining("Cannot replace " + nodeToRemove.config().broadcastAddress())
                      .hasMessageContaining("in datacenter datacenter1 and rack rack3 with a node in datacenter datacenter1 and rack rack2")
                      .hasMessageContaining("-Dcassandra.allow_unsafe_replace=true");

            Assertions.assertThat(getCurrentEpoch(seed).getEpoch()).isEqualTo(epoch);
            assertRows(seed.executeInternal("SELECT state FROM system_views.peers WHERE peer = ?",
                                            nodeToRemove.config().broadcastAddress().getAddress()),
                       row(NodeState.JOINED.toString()));

            stopUnchecked(replacement);
            IInstanceConfig config = replacement.config();
            config.networkTopology().put(config.broadcastAddress(),
                                         NetworkTopology.dcAndRack(config.localDatacenter(), nodeToRemove.config().localRack()));
            startHostReplacement(nodeToRemove, replacement);
            awaitRingJoin(seed, replacement);
            assertRingIs(seed, seed, cluster.get(2), replacement);
        }
    }

    @Test
    public void replaceDownedHostInAnotherRackWithUnsafeReplace() throws IOException
    {
        try (Cluster cluster = threeRackCluster())
        {
            IInvokableInstance seed = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(3);
            setupCluster(cluster);
            Object[][] expected = seed.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl");
            stopUnchecked(nodeToRemove);

            IInvokableInstance replacement = addInstance(cluster, cluster.get(2).config(), c -> c.set("auto_bootstrap", true));
            startHostReplacement(nodeToRemove, replacement, (inst, props) -> props.set(ALLOW_UNSAFE_REPLACE, true));
            Assertions.assertThat(replacement.logs().grep("WARN.*Replacement fails if other nodes have to take over ranges").getResult()).isNotEmpty();
            awaitRingJoin(seed, replacement);
            assertRingIs(seed, seed, cluster.get(2), replacement);
            assertRows(replacement.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl"), expected);
        }
    }

    @Test
    public void replaceDownedHostAtSameAddressWithAnotherRackConfigured() throws IOException
    {
        try (WithProperties properties = new WithProperties().set(DTEST_ACCORD_ENABLED, false);
             Cluster cluster = threeRackCluster())
        {
            IInvokableInstance seed = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(3);
            setupCluster(cluster);
            InetAddress address = nodeToRemove.config().broadcastAddress().getAddress();
            String query = "SELECT host_id, rack FROM system_views.peers WHERE peer = ?";
            Object[][] previous = seed.executeInternal(query, address);
            Object[][] expected = seed.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl");
            stopUnchecked(nodeToRemove);

            IInvokableInstance replacement = addInstance(cluster, cluster.get(2).config(), c -> c.set("auto_bootstrap", true));
            updateAddress(replacement, address.getHostAddress());
            startHostReplacement(nodeToRemove, replacement);
            awaitRingJoin(seed, replacement);
            assertRows(replacement.executeInternal(query, address), previous);
            assertRows(replacement.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl"), expected);
        }
    }

    @Test
    public void resumeReplacementInAnotherRackWithoutUnsafeReplace() throws IOException
    {
        try (Cluster cluster = threeRackCluster())
        {
            IInvokableInstance seed = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(3);
            setupCluster(cluster);
            Object[][] expected = seed.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl");
            stopUnchecked(nodeToRemove);

            IInvokableInstance replacement = addInstance(cluster, cluster.get(2).config(), c -> c.set("auto_bootstrap", true));
            replacement.runOnInstance(() -> InProgressSequences.replaceListener((sequence, state) ->
                sequence.nextStep() == START_REPLACE ? SequenceState.halted() : state));
            startHostReplacement(nodeToRemove, replacement, (inst, props) -> props.set(ALLOW_UNSAFE_REPLACE, true));
            Assertions.assertThat(replacement.callOnInstance(() -> ClusterMetadata.current().myNodeState().name()))
                      .isEqualTo(NodeState.BOOT_REPLACING.name());
            stopUnchecked(replacement);

            startHostReplacement(nodeToRemove, replacement);
            awaitRingJoin(seed, replacement);
            assertRingIs(seed, seed, cluster.get(2), replacement);
            assertRows(replacement.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl"), expected);
        }
    }

    private static Cluster threeRackCluster() throws IOException
    {
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(3);
        return Cluster.build().withRacks(1, 3, 1)
                      .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                        .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                      .withTokenSupplier(node -> even.token(node == 4 ? 3 : node))
                      .start();
    }

    /**
     * Attempt to do a host replacement on a alive host
     */
    @Test
    // TODO this might actually be safe now (though probably still undesirable),
    public void replaceAliveHost() throws IOException
    {
        // start with 2 nodes, stop both nodes, start the seed, host replace the down node)
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(2);
        try (Cluster cluster = Cluster.build(2)
                                      .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                                        .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                      .withTokenSupplier(node -> even.token(node == 3 ? 2 : node))
                                      .start())
        {
            IInvokableInstance seed = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(2);

            setupCluster(cluster);

            // collect rows to detect issues later on if the state doesn't match
            SimpleQueryResult expectedState = nodeToRemove.coordinator().executeWithResult("SELECT * FROM " + KEYSPACE + ".tbl", ConsistencyLevel.ALL);

            // now create a new node to replace the other node
            Assertions.assertThatThrownBy(() -> replaceHostAndStart(cluster, nodeToRemove))
                      .as("Startup of instance should have failed as you can not replace a alive node")
                      .hasMessageContaining("Cannot replace a live node")
                      .isInstanceOf(UnsupportedOperationException.class);

            // make sure all nodes are healthy
            awaitRingHealthy(seed);

            assertRingIs(seed, seed, nodeToRemove);
            logger.info("Current ring is {}", assertRingIs(nodeToRemove, seed, nodeToRemove));

            validateRows(seed.coordinator(), expectedState);
            validateRows(nodeToRemove.coordinator(), expectedState);
        }
    }

    /**
     * If the seed goes down, then another node, once the seed comes back, make sure host replacements still work.
     */
    @Test
    public void seedGoesDownBeforeDownHost() throws IOException
    {
        // start with 3 nodes, stop both nodes, start the seed, host replace the down node)
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(3);
        try (Cluster cluster = Cluster.build(3)
                                      .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK))
                                      .withTokenSupplier(node -> even.token(node == 4 ? 2 : node))
                                      .start())
        {
            // call early as this can't be touched on a down node
            IInvokableInstance seed = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(2);
            IInvokableInstance nodeToStayAlive = cluster.get(3);

            setupCluster(cluster);

            // collect rows/tokens to detect issues later on if the state doesn't match
            SimpleQueryResult expectedState = nodeToRemove.coordinator().executeWithResult("SELECT * FROM " + KEYSPACE + ".tbl", ConsistencyLevel.ALL);
            List<String> beforeCrashTokens = getTokenMetadataTokens(seed);

            // TODO the node acting as the CMS must flush its distributed_metadata_log table before shutdown
            //  this should be a temporary hack
            seed.flush("system");
            seed.flush(SchemaConstants.METADATA_KEYSPACE_NAME);

            // shutdown the seed, then the node to remove
            stopUnchecked(seed);
            stopUnchecked(nodeToRemove);

            // restart the seed
            seed.startup();

            // make sure the node to remove is still in the ring
            assertInRing(seed, nodeToRemove);

            // make sure node1 still has node2's tokens
            List<String> currentTokens = getTokenMetadataTokens(seed);
            Assertions.assertThat(currentTokens)
                      .as("Tokens no longer match after restarting")
                      .isEqualTo(beforeCrashTokens);

            // now create a new node to replace the other node
            IInvokableInstance replacingNode = replaceHostAndStart(cluster, nodeToRemove);

            List<IInvokableInstance> expectedRing = Arrays.asList(seed, replacingNode, nodeToStayAlive);

            // wait till the replacing node is in the ring
            awaitRingJoin(seed, replacingNode);
            awaitRingJoin(replacingNode, seed);
            awaitRingJoin(nodeToStayAlive, replacingNode);

            // make sure all nodes are healthy
            logger.info("Current ring is {}", awaitRingHealthy(seed));

            expectedRing.forEach(i -> assertRingIs(i, expectedRing));

            validateRows(seed.coordinator(), expectedState);
            validateRows(replacingNode.coordinator(), expectedState);
        }
    }

    private static final int HEALTHY_PK = 10;
    private static final int CORRUPT_PK = 11;

    /**
     * With digest validation enabled, a single corrupted sstable must fail the entire stream session, so neither
     * the corrupted sstable nor its healthy sibling should land on the replacing node.
     */
    @Test
    public void replaceHostAbortsStreamingWhenDigestValidationCatchesCorruption() throws IOException, TimeoutException
    {
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(2);
        try (Cluster cluster = Cluster.build(2)
                                      .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                                        .set("entire_sstable_stream_digest_validation_enabled", true)
                                                        // with BTI, the test default, the sender reads Data.db through the partition
                                                        // index while planning the stream and so fails on the corruption before the
                                                        // receiver's digest check can run; BIG does not
                                                        .set("sstable", Map.of("selected_format", "big")))
                                      .withTokenSupplier(node -> even.token(node == 3 ? 2 : node))
                                      .start())
        {
            IInvokableInstance node1 = cluster.get(1);
            IInvokableInstance nodeToRemove = cluster.get(2);

            setupCluster(cluster);
            writeHealthyAndCorruptSSTables(cluster, node1);

            stopUnchecked(nodeToRemove);

            IInvokableInstance replacingNode = replaceHostAndStart(cluster, nodeToRemove);

            replacingNode.logs().watchFor("Digest mismatch");

            // the whole stream session is aborted on a digest mismatch, so neither sstable should have landed
            assertRows(replacingNode.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl WHERE pk = " + HEALTHY_PK), EMPTY_ROWS);
            assertRows(replacingNode.executeInternal("SELECT * FROM " + KEYSPACE + ".tbl WHERE pk = " + CORRUPT_PK), EMPTY_ROWS);
        }
    }

    /**
     * Flushes two separate sstables on {@code node1} for {@code KEYSPACE.tbl}: one containing {@link #HEALTHY_PK}
     * left untouched, and one containing {@link #CORRUPT_PK} that gets its Data.db corrupted.
     */
    static void writeHealthyAndCorruptSSTables(Cluster cluster, IInvokableInstance node1) throws IOException
    {
        node1.nodetoolResult("disableautocompaction").asserts().success();

        cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".tbl (pk) VALUES (?)",
                                       ConsistencyLevel.ALL,
                                       HEALTHY_PK);
        node1.flush(KEYSPACE);

        cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".tbl (pk) VALUES (?)",
                                       ConsistencyLevel.ALL,
                                       CORRUPT_PK);
        node1.flush(KEYSPACE);

        corruptSSTable(node1, "tbl");
    }

    /** Flips a byte in the middle of the Data.db file of the most recently flushed sstable for the given table. */
    static void corruptSSTable(IInvokableInstance instance, String table) throws IOException
    {
        String dataFilePath = instance.callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
            SSTableReader sstable = cfs.getLiveSSTables().stream()
                                       .max(SSTableReader.maxTimestampAscending)
                                       .orElseThrow();
            return sstable.descriptor.fileFor(Components.DATA).absolutePath();
        });

        try (RandomAccessFile raf = new RandomAccessFile(dataFilePath, "rw"))
        {
            long corruptAt = raf.length() / 2;
            raf.seek(corruptAt);
            int b = raf.read();
            raf.seek(corruptAt);
            raf.write(b ^ 0xFF);
        }
    }

    static void setupCluster(Cluster cluster)
    {
        fixDistributedSchemas(cluster);
        init(cluster);

        populate(cluster);
        cluster.forEach(i -> i.flush(KEYSPACE));
    }

    static void populate(Cluster cluster)
    {
        cluster.schemaChange("CREATE TABLE IF NOT EXISTS " + KEYSPACE + ".tbl (pk int PRIMARY KEY)");
        for (int i = 0; i < 10; i++)
        {
            cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".tbl (pk) VALUES (?)",
                                           ConsistencyLevel.ALL,
                                           i);
        }
    }

    static void validateRows(ICoordinator coordinator, SimpleQueryResult expected)
    {
        expected.reset();
        SimpleQueryResult rows = coordinator.executeWithResult("SELECT * FROM " + KEYSPACE + ".tbl", ConsistencyLevel.ALL);
        assertRows(rows, expected);
    }

    static void validateGossipStatusNormal(IInvokableInstance i, String address)
    {
        i.runOnInstance(() -> {
            long start = System.nanoTime();
            while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(20))
            {
                InetAddressAndPort host = InetAddressAndPort.getByNameUnchecked(address);
                String appstate = Gossiper.instance.getApplicationState(host, ApplicationState.STATUS_WITH_PORT);
                if (appstate.startsWith("NORMAL"))
                    return;
                Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
            }
            fail("Gossip STATUS_WITH_PORT did not become NORMAL");
        });
    }

    static void validatePeersTables(IInvokableInstance seed, IInvokableInstance replacingNode, TokenSupplier tokens)
    {
        InetAddress replacementAddress = replacingNode.config().broadcastAddress().getAddress();
        NodeId replacementId = new NodeId(3);
        UUID schemaVersion = seed.callOnInstance(() -> ClusterMetadata.current().schema.getVersion());
        String releaseVersion = seed.callOnInstance(() -> ClusterMetadata.current().directory.version(ClusterMetadata.current().myNodeId()).cassandraVersion.toString());
        LinkedHashSet<String> replacementTokens = new LinkedHashSet<>(tokens.tokens(2));
        String datacenter = "datacenter0";
        String rack = "rack0";
        assertRows(seed.executeInternal("SELECT * from system.peers"),
                   row(replacementAddress, datacenter, replacementId.toUUID(),
                       replacementAddress, rack, releaseVersion, replacementAddress,
                       schemaVersion, replacementTokens));
        assertRows(seed.executeInternal("SELECT * from system.peers_v2"),
                   row(replacementAddress, 7012, datacenter, replacementId.toUUID(),
                       replacementAddress, 9042, replacementAddress, 7012, rack, releaseVersion,
                       schemaVersion, replacementTokens));
        // system_views.peers contains both remote and local node info
        InetAddress seedAddress = seed.config().broadcastAddress().getAddress();
        assertRows(seed.executeInternal("SELECT * from system_views.peers"),
                   rows(row(seedAddress, 7012, datacenter, new NodeId(1).toUUID(),
                            seedAddress, 9042, seedAddress, 7012, rack, releaseVersion,
                            schemaVersion, NodeState.JOINED.toString(), new LinkedHashSet<>(tokens.tokens(1))),
                        row(replacementAddress, 7012, datacenter, replacementId.toUUID(),
                            replacementAddress, 9042, replacementAddress, 7012, rack, releaseVersion,
                            schemaVersion, NodeState.JOINED.toString(), replacementTokens)));

    }
}
