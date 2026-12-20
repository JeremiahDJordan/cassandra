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

package org.apache.cassandra.distributed.test.dsecompat;

import java.io.IOException;
import java.net.UnknownHostException;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.regex.Pattern;

import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.GossipDigestAck;
import org.apache.cassandra.gms.GossipDigestAckVerbHandler;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.REPLACE_ADDRESS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.api.TokenSupplier.evenlyDistributedTokens;
import static org.apache.cassandra.distributed.shared.NetworkTopology.singleDcNetworkTopology;
import static org.apache.cassandra.distributed.test.dsecompat.Dse6GuardsTest.SUBNET;
import static org.apache.cassandra.distributed.test.dsecompat.Dse6GuardsTest.assertRefused;
import static org.apache.cassandra.distributed.test.dsecompat.Dse6GuardsTest.formerDseNodes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A DSE 6 node lost for good during the upgrade, a gossip state injected on node 1 as a ring member that is down (the
 * in-JVM nodes of HCD 1.2 run without gossip): in {@code DSE_6_8} removenode stays refused and assassinate removes
 * it; without the mode, gossip ignores the states of DSE nodes, which change no ring member.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse6LostDseNodeTest extends TestBaseImpl
{
    /** A DSE node lost for good: a ring member that exists only in the gossip state injected on node 1. */
    private static final String LOST_DSE_NODE = "127.0.10.98:7012";
    /** The NET_VERSION a DSE 6.8 node gossips. */
    private static final int DSE_NET_VERSION = 1536;
    /** The release a DSE 6.8 node gossips. */
    private static final String DSE_RELEASE = "4.0.0.6865";
    /** The release of a DataStax 5.0 node. */
    private static final String DATASTAX_50_RELEASE = "5.0.10.0";
    /** A node that relays the gossip states of other nodes to node 1. */
    private static final String RELAY = "127.0.10.90:7012";

    /** As in {@link Dse6GuardsTest}: the trie version of the mode is a JVM-wide property. */
    private WithProperties trieIndexFormatVersion;

    @Before
    public void setSystemProperties()
    {
        trieIndexFormatVersion = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
    }

    @After
    public void restoreSystemProperties()
    {
        trieIndexFormatVersion.close();
    }

    /** removenode of the lost DSE 6 node is refused; assassinate, which streams nothing, removes it with a WARN. */
    @Ignore("switches from HCD_1 to a DSE mode, which upgrade_source_mode refuses on this release")
    @Test
    public void aLostDseNodeIsAssassinatedDuringTheUpgrade() throws Throwable
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        try (Cluster cluster = formerDseNodes(2, builder -> {}))
        {
            IInvokableInstance node = cluster.get(1);
            String hostId = UUID.randomUUID().toString();
            node.runOnInstance(() -> injectRingMember(LOST_DSE_NODE, hostId));
            awaitStatus(node, "DN", address(LOST_DSE_NODE));
            String listed = "(?m)^  /?" + Pattern.quote(LOST_DSE_NODE) + " ";
            assertThat(node.nodetoolResult("compatstatus").getStdout()).containsPattern(listed);

            assertRefused(node.nodetoolResult("removenode", hostId),
                          "storage_compatibility_mode DSE_6_8 refuses removenode: ");
            node.nodetoolResult("assassinate", LOST_DSE_NODE).asserts().success();
            await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS)
                   .until(() -> !node.nodetoolResult("status").getStdout().contains(address(LOST_DSE_NODE)));
            String warned = "assassinate of /" + LOST_DSE_NODE + " during the DSE upgrade";
            assertThat(node.logs().grep(Pattern.quote(warned)).getResult()).hasSize(1);
            String out = node.nodetoolResult("compatstatus").getStdout();
            assertThat(out).contains("Requests refused (upgrade)   : 1\n");
            assertThat(out).containsPattern("  removenode +1\n");
            assertThat(out).doesNotContainPattern(listed);
        }
    }

    /**
     * Without the mode, gossip ignores the state of a DSE node, which is no ring member, doesn't block the operations
     * guarded during the upgrade and can't be replaced.
     */
    @Test
    public void aNodeWithoutTheModeCannotReplaceALostDseNode() throws Throwable
    {
        try (Cluster cluster = hcd2Cluster())
        {
            IInvokableInstance node = cluster.get(1);
            String hostId = UUID.randomUUID().toString();
            node.runOnInstance(() -> injectRingMember(LOST_DSE_NODE, hostId));
            assertIgnored(node, LOST_DSE_NODE);
            assertThat(node.nodetoolResult("status").getStdout()).doesNotContain(address(LOST_DSE_NODE));
            node.nodetoolResult("repair", KEYSPACE).asserts().success();

            IInstanceConfig replacement = cluster.newInstanceConfig();
            replacement.set("auto_bootstrap", true);
            IInvokableInstance replacing = cluster.bootstrap(replacement);
            Throwable failure;
            try (WithProperties properties = new WithProperties().set(REPLACE_ADDRESS, LOST_DSE_NODE))
            {
                failure = catchThrowable(() -> replacing.startup(cluster));
            }
            assertThat(failure).isNotNull();
            StringBuilder messages = new StringBuilder();
            for (Throwable cause = failure; cause != null; cause = cause.getCause())
                messages.append(cause.getMessage()).append('\n');
            assertThat(messages.toString()).contains("Cannot replace node /" + LOST_DSE_NODE + " which is not currently joined");
            if (!replacing.isShutdown())
                replacing.shutdown().get();
        }
    }

    /**
     * Without the mode, the gossip states of DSE nodes change no ring member that is down: a node with the token of
     * one, a node with the host id of another, the replacements of two that become normal or shut down, and a member
     * that restarts with a DSE release and the token of another. Every member keeps its tokens and replicas.
     */
    @Test
    public void aDseNodeShownLaterDisplacesNoRingMember() throws Throwable
    {
        String owner = "127.0.10.91:7012";
        String other = "127.0.10.92:7012";
        String replacedAtNormal = "127.0.10.93:7012";
        String replacedAtShutdown = "127.0.10.94:7012";
        String restarting = "127.0.10.95:7012";
        String later = "127.0.10.96:7012";
        String dseWithTheToken = "127.0.10.81:7012";
        String dseWithTheHostId = "127.0.10.82:7012";
        String dseReplacingAtNormal = "127.0.10.83:7012";
        String dseReplacingAtShutdown = "127.0.10.84:7012";
        String otherHostId = UUID.randomUUID().toString();
        String restartingHostId = UUID.randomUUID().toString();
        try (Cluster cluster = hcd2Cluster())
        {
            IInvokableInstance node = cluster.get(1);
            node.runOnInstance(() -> {
                injectRingMember(owner, UUID.randomUUID().toString(), DATASTAX_50_RELEASE, MessagingService.VERSION_DS_22, 1, 0L);
                injectRingMember(other, otherHostId, DATASTAX_50_RELEASE, MessagingService.VERSION_DS_22, 1, 100L);
                injectRingMember(replacedAtNormal, UUID.randomUUID().toString(), DATASTAX_50_RELEASE, MessagingService.VERSION_DS_22, 1, 200L);
                injectRingMember(replacedAtShutdown, UUID.randomUUID().toString(), DATASTAX_50_RELEASE, MessagingService.VERSION_DS_22, 1, 300L);
                injectRingMember(restarting, restartingHostId, DATASTAX_50_RELEASE, MessagingService.VERSION_DS_22, 1, 400L);
            });
            for (String member : new String[]{ owner, other, replacedAtNormal, replacedAtShutdown, restarting })
                awaitStatus(node, "DN", address(member));
            node.runOnInstance(() -> {
                injectRingMember(dseWithTheToken, UUID.randomUUID().toString(), DSE_RELEASE, DSE_NET_VERSION, 2, 0L);
                injectRingMember(dseWithTheHostId, otherHostId, DSE_RELEASE, DSE_NET_VERSION, 2, 600L);
                announceReplacement(dseReplacingAtNormal, replacedAtNormal, 200L, (values, tokens) -> values.normal(tokens));
                announceReplacement(dseReplacingAtShutdown, replacedAtShutdown, 300L, (values, tokens) -> values.shutdown(true));
                injectRingMember(restarting, restartingHostId, DSE_RELEASE, DSE_NET_VERSION, 2, 0L);
                injectRingMember(later, UUID.randomUUID().toString(), DATASTAX_50_RELEASE, MessagingService.VERSION_DS_22, 1, 700L);
            });

            // the derivation that publishes the later member comes after the DSE states
            awaitRingMember(node, later, 700L);
            assertThat(node.callOnInstance(() -> ringMember(owner, 0L) && ringMember(other, 100L) && ringMember(replacedAtNormal, 200L)
                                                 && ringMember(replacedAtShutdown, 300L) && ringMember(restarting, 400L))).isTrue();
            String status = node.nodetoolResult("status").getStdout();
            for (String dse : new String[]{ dseWithTheToken, dseWithTheHostId, dseReplacingAtNormal, dseReplacingAtShutdown })
            {
                assertIgnored(node, dse);
                assertThat(status).doesNotContain(address(dse));
            }
            assertIgnored(node, restarting);
        }
    }

    /**
     * Without the mode, a DSE node that leaves the ring with the host id of a ring member, assassinated or relayed as
     * left, removes neither member; a member that leaves is removed.
     */
    @Test
    public void aDseNodeLeavingRemovesNoRingMember() throws Throwable
    {
        String other = "127.0.10.92:7012";
        String owner = "127.0.10.93:7012";
        String leaving = "127.0.10.94:7012";
        String dseWithTheHostId = "127.0.10.82:7012";
        String dseLeftWithTheHostId = "127.0.10.83:7012";
        String otherHostId = UUID.randomUUID().toString();
        String ownerHostId = UUID.randomUUID().toString();
        String leavingHostId = UUID.randomUUID().toString();
        try (Cluster cluster = hcd2Cluster())
        {
            IInvokableInstance node = cluster.get(1);
            node.runOnInstance(() -> {
                injectRingMember(other, otherHostId, DATASTAX_50_RELEASE, MessagingService.VERSION_DS_22, 1, 100L);
                injectRingMember(owner, ownerHostId, DATASTAX_50_RELEASE, MessagingService.VERSION_DS_22, 1, 200L);
                injectRingMember(leaving, leavingHostId, DATASTAX_50_RELEASE, MessagingService.VERSION_DS_22, 1, 300L);
            });
            awaitRingMember(node, leaving, 300L);
            node.runOnInstance(() -> injectRingMember(dseWithTheHostId, otherHostId, DSE_RELEASE, DSE_NET_VERSION, 2, 600L));
            node.nodetoolResult("assassinate", dseWithTheHostId).asserts().success();
            node.runOnInstance(() -> {
                injectState(dseLeftWithTheHostId, ownerHostId, DSE_RELEASE, DSE_NET_VERSION, 3, 1, 700L,
                            (values, tokens) -> values.left(tokens, Gossiper.computeExpireTime()));
                injectState(leaving, leavingHostId, DATASTAX_50_RELEASE, MessagingService.VERSION_DS_22, 1, 2, 300L,
                            (values, tokens) -> values.left(tokens, Gossiper.computeExpireTime()));
            });

            // the derivation that removes the member that left comes after the DSE states
            await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS)
                   .until(() -> node.callOnInstance(() -> hasLeft(leaving)));
            assertThat(node.callOnInstance(() -> ringMember(other, 100L) && ringMember(owner, 200L))).isTrue();
            assertIgnored(node, dseLeftWithTheHostId);
        }
    }

    /**
     * Without the mode, the gossip state of a DSE node that a peer relays in every gossip round for a ring member that
     * stopped answering doesn't keep that member up: it is convicted, keeps its tokens and replicas, and removenode
     * removes it.
     */
    @Test
    public void anIgnoredStateKeepsNoRingMemberUp() throws Throwable
    {
        String member = "127.0.10.91:7012";
        String hostId = UUID.randomUUID().toString();
        try (Cluster cluster = hcd2Cluster())
        {
            IInvokableInstance node = cluster.get(1);
            node.runOnInstance(() -> {
                injectRingMember(member, hostId, DATASTAX_50_RELEASE, MessagingService.VERSION_DS_22, 1, 0L);
                // it answered an echo, then stopped answering
                Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.realMarkAlive(endpoint(member), Gossiper.instance.getEndpointStateForEndpoint(endpoint(member))));
            });
            awaitStatus(node, "UN", address(member));

            // the same state of the member restarted with a DSE release, in every round
            await().atMost(2, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS)
                   .until(() -> node.callOnInstance(() -> {
                       relayState(member, hostId, DSE_RELEASE, DSE_NET_VERSION, 2, 1, 0L);
                       return !Gossiper.instance.getLiveMembers().contains(endpoint(member));
                   }));
            assertIgnored(node, member);
            assertThat(node.callOnInstance(() -> ringMember(member, 0L))).isTrue();
            node.nodetoolResult("removenode", hostId).asserts().success();
            await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS)
                   .until(() -> node.callOnInstance(() -> hasLeft(member)));
        }
    }

    /** A cluster of one node in HCD_2, in gossip mode. */
    private static Cluster hcd2Cluster() throws IOException
    {
        // the storage port of every node, the one of the lost node too (a replacement names the replaced node by its
        // address, at its own storage port)
        return init(Cluster.build(1).withSubnet(SUBNET)
                           .withTokenSupplier(evenlyDistributedTokens(4, 1))
                           .withNodeIdTopology(singleDcNetworkTopology(4, "dc0", "rack0"))
                           .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                             .set("storage_compatibility_mode", "HCD_2"))
                           .start());
    }

    /**
     * Whether the endpoint is in gossip and a node of the cluster metadata that owns {@code token} alone and is the
     * replica of that token for reads and writes.
     */
    private static boolean ringMember(String address, long token)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        ReplicationParams replication = Keyspace.open(KEYSPACE).getMetadata().params.replication;
        InetAddressAndPort endpoint = endpoint(address);
        NodeId id = metadata.directory.peerId(endpoint);
        if (Gossiper.instance.getEndpointStateForEndpoint(endpoint) == null || id == null)
            return false;
        Token owned = new Murmur3Partitioner.LongToken(token);
        return metadata.tokenMap.tokens(id).equals(Collections.singletonList(owned))
               && metadata.placements().get(replication).reads.forToken(owned).get().contains(endpoint)
               && metadata.placements().get(replication).writes.forToken(owned).get().contains(endpoint);
    }

    private static boolean hasLeft(String address)
    {
        Directory directory = ClusterMetadata.current().directory;
        NodeId id = directory.peerId(endpoint(address));
        return id == null || directory.peerState(id) == NodeState.LEFT;
    }

    private static void awaitRingMember(IInvokableInstance node, String address, long token)
    {
        await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS)
               .until(() -> node.callOnInstance(() -> ringMember(address, token)));
    }

    /** Checks that {@code node} logged that it ignores the gossip state of {@code address}. */
    private static void assertIgnored(IInvokableInstance node, String address)
    {
        String ignored = "Ignoring the gossip state of /" + address + " ";
        await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS)
               .until(() -> !node.logs().grep(Pattern.quote(ignored)).getResult().isEmpty());
    }

    /**
     * Gossips a DSE node that announces the replacement of {@code replaced} with its token, as gossip relays it: first
     * hibernating, then replacing, then with the status {@code then} gives.
     */
    private static void announceReplacement(String address, String replaced, long token,
                                            BiFunction<VersionedValue.VersionedValueFactory, Collection<Token>, VersionedValue> then)
    {
        String hostId = UUID.randomUUID().toString();
        injectState(address, hostId, DSE_RELEASE, DSE_NET_VERSION, 2, 1, token, (values, tokens) -> values.hibernate(true));
        injectState(address, hostId, DSE_RELEASE, DSE_NET_VERSION, 2, 2, token,
                    (values, tokens) -> values.bootReplacingWithPort(endpoint(replaced)));
        injectState(address, hostId, DSE_RELEASE, DSE_NET_VERSION, 2, 3, token, then);
    }

    private static InetAddressAndPort endpoint(String address)
    {
        try
        {
            return InetAddressAndPort.getByName(address);
        }
        catch (UnknownHostException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static void injectRingMember(String address, String hostId)
    {
        injectRingMember(address, hostId, DSE_RELEASE, DSE_NET_VERSION, 1, 0L);
    }

    /**
     * Adds a node to the gossip state of this instance as a ring member that never answers (its address has no
     * node), marked down as the failure detector marks a node lost for good.
     */
    private static void injectRingMember(String address, String hostId, String release, int netVersion, int generation, long token)
    {
        injectState(address, hostId, release, netVersion, generation, 1, token, (values, tokens) -> values.normal(tokens));
    }

    /**
     * Gives gossip on this instance the full state of a node that never answers, with {@code status}, as another node
     * relays it, and marks the node down as the failure detector marks a node lost for good, if gossip has it.
     */
    private static void injectState(String address, String hostId, String release, int netVersion, int generation, int heartbeat,
                                    long token, BiFunction<VersionedValue.VersionedValueFactory, Collection<Token>, VersionedValue> status)
    {
        InetAddressAndPort endpoint = endpoint(address);
        EndpointState state = endpointState(address, hostId, release, netVersion, generation, heartbeat, token, status);
        Gossiper.runInGossipStageBlocking(() -> {
            Gossiper.instance.applyStateLocally(Collections.singletonMap(endpoint, state));
            // its echo is never answered (?N in nodetool status): convicted as a node that stopped answering is
            EndpointState applied = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
            if (applied != null)
                Gossiper.instance.markDead(endpoint, applied);
        });
    }

    /** Gives gossip on this instance the full normal state of a node in a gossip ack from {@link #RELAY}. */
    private static void relayState(String address, String hostId, String release, int netVersion, int generation, int heartbeat, long token)
    {
        EndpointState state = endpointState(address, hostId, release, netVersion, generation, heartbeat, token, (values, tokens) -> values.normal(tokens));
        GossipDigestAck ack = new GossipDigestAck(Collections.emptyList(), Collections.singletonMap(endpoint(address), state));
        Message<GossipDigestAck> message = Message.builder(Verb.GOSSIP_DIGEST_ACK, ack).from(endpoint(RELAY)).build();
        Gossiper.runInGossipStageBlocking(() -> GossipDigestAckVerbHandler.instance.doVerb(message));
    }

    private static EndpointState endpointState(String address, String hostId, String release, int netVersion, int generation, int heartbeat,
                                               long token, BiFunction<VersionedValue.VersionedValueFactory, Collection<Token>, VersionedValue> status)
    {
        InetAddressAndPort endpoint = endpoint(address);
        VersionedValue.VersionedValueFactory values = StorageService.instance.valueFactory;
        Collection<Token> tokens = Collections.singleton(new Murmur3Partitioner.LongToken(token));
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.NET_VERSION, values.networkVersion(netVersion));
        states.put(ApplicationState.HOST_ID, values.hostId(UUID.fromString(hostId)));
        states.put(ApplicationState.RELEASE_VERSION, values.releaseVersion(release));
        states.put(ApplicationState.DC, values.datacenter(DatabaseDescriptor.getLocalDataCenter()));
        states.put(ApplicationState.RACK, values.rack(DatabaseDescriptor.getLocator().local().rack));
        states.put(ApplicationState.INTERNAL_ADDRESS_AND_PORT, values.internalAddressAndPort(endpoint));
        states.put(ApplicationState.RPC_ADDRESS, values.rpcaddress(endpoint.getAddress()));
        states.put(ApplicationState.TOKENS, values.tokens(tokens));
        VersionedValue statusValue = status.apply(values, tokens);
        states.put(ApplicationState.STATUS_WITH_PORT, statusValue);
        states.put(ApplicationState.STATUS, statusValue);
        return new EndpointState(new HeartBeatState(generation, heartbeat), states);
    }

    private static String address(String addressAndPort)
    {
        return addressAndPort.substring(0, addressAndPort.lastIndexOf(':'));
    }

    /** Waits until {@code nodetool status} of {@code node} shows {@code address} (without port) in {@code status}. */
    private static void awaitStatus(IInvokableInstance node, String status, String address)
    {
        String line = "(?m)^" + status + " +" + Pattern.quote(address) + "\\b";
        await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS)
               .untilAsserted(() -> assertThat(node.nodetoolResult("status").getStdout()).containsPattern(line));
    }
}
