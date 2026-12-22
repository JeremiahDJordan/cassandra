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
package org.apache.cassandra.tcm.migration;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.GossipDigestAck;
import org.apache.cassandra.gms.GossipDigestAckVerbHandler;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.NewGossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.SeedProvider;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_MAX_ATTEMPTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_TIMEOUT;
import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_4;
import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_5;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_5_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_9;
import static org.apache.cassandra.utils.StorageCompatibilityMode.HCD_2;
import static org.apache.cassandra.utils.StorageCompatibilityMode.NONE;
import static org.apache.cassandra.utils.StorageCompatibilityMode.UPGRADING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class AdmissionTest
{
    private static final UUID DIGEST = UUID.nameUUIDFromBytes(new byte[]{ 1 });
    private static final UUID LOCAL_HOST_ID = UUID.randomUUID();
    private static VersionedValue.VersionedValueFactory vvf;
    private static InetAddressAndPort seed;
    private static InetAddressAndPort peer;
    private static StorageCompatibilityMode configuredMode;
    private WithProperties properties;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        vvf = new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
        seed = InetAddressAndPort.getByName("127.0.0.2");
        peer = InetAddressAndPort.getByName("127.0.0.3");
        DatabaseDescriptor.setSeedProvider(new SeedProvider()
        {
            public List<InetAddressAndPort> getSeeds()
            {
                return Collections.singletonList(seed);
            }
        });
        MessagingService.instance().outboundSink.add((message, to, type) -> false);
        SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
        configuredMode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @Before
    public void setUp()
    {
        properties = new WithProperties().set(TCM_SHADOW_ROUND_TIMEOUT, 300).set(TCM_SHADOW_ROUND_MAX_ATTEMPTS, 2);
    }

    @After
    public void tearDown()
    {
        properties.close();
        Nodes.peers().remove(peer, true, true);
        Admission.resetForTesting();
        DatabaseDescriptor.setStorageCompatibilityMode(configuredMode);
    }

    @Test
    public void testSilentSeedStartsFromStoredPeers() throws Exception
    {
        Integer generation = Nodes.local().get().getGossipGeneration();
        Admission.Admitted admitted = Admission.admit(admission(HCD_2, false), booted(null));
        assertEquals(StartupAdmission.Outcome.UPGRADE, admitted.decision.outcome);
        assertTrue(admitted.decision.fromStoredPeers);
        assertTrue(admitted.round.exhausted);
        assertTrue(admitted.round.answered.isEmpty());
        assertEquals(generation, Nodes.local().get().getGossipGeneration());
    }

    @Test
    public void testEmptyAcknowledgementCoversSeed() throws Exception
    {
        properties.set(TCM_SHADOW_ROUND_TIMEOUT, 60000);
        answerOnceInShadowRound(Collections.emptyMap());
        long start = System.nanoTime();
        Admission.Admitted admitted = Admission.admit(admission(HCD_2, false), booted(null));
        assertThat(System.nanoTime() - start).isLessThan(TimeUnit.SECONDS.toNanos(30));
        assertEquals(StartupAdmission.Outcome.UPGRADE, admitted.decision.outcome);
        assertTrue(admitted.decision.fromStoredPeers);
        assertFalse(admitted.round.exhausted);
        assertEquals(Collections.singleton(seed), admitted.round.answered);
    }

    @Test
    public void testRingAnswer() throws Exception
    {
        properties.set(TCM_SHADOW_ROUND_TIMEOUT, 60000);
        answerOnceInShadowRound(Collections.singletonMap(peer, ring("5.0.4", MessagingService.VERSION_DS_22)));
        Admission.Admitted admitted = Admission.admit(admission(HCD_2, false), booted(null));
        assertEquals(StartupAdmission.Outcome.UPGRADE, admitted.decision.outcome);
        assertFalse(admitted.decision.fromStoredPeers);
        assertEquals(Collections.singleton(peer), admitted.round.states.keySet());
    }

    @Test
    public void testOlderStoredPeerRefused()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(NONE);
        storePeer("5.0.4");
        assertThatThrownBy(() -> Admission.admit(admission(NONE, false), booted(HCD_2)))
        .isInstanceOf(StartupException.class)
        .hasMessageContaining("Nodes of an earlier release are in the cluster: [" + peer + " (release 5.0.4, stored)]")
        .hasMessageContaining("-D" + CassandraRelevantProperties.SKIP_OLDER_PEERS_CHECK.getKey() + "=true")
        .hasMessageContaining("This start wrote commit log segments in the NONE format and may have flushed tables in that format; " +
                              "start the node once in HCD_2 (it replays and then removes the segments), run nodetool upgradesstables -a");
        assertTrue(Admission.skippedOlderPeers().isEmpty());

        // a node that upgrades from Apache Cassandra can't go back to it
        assertThatThrownBy(() -> Admission.admit(admission(NONE, false), booted(CASSANDRA_5)))
        .isInstanceOf(StartupException.class)
        .hasMessageContaining("may have flushed tables in that format, which Apache Cassandra 5.0 can't read, so this node can't " +
                              "go back to that release; replace it with the replacement procedure")
        .hasMessageContaining("Start it, for this start only, with -D" + CassandraRelevantProperties.SKIP_OLDER_PEERS_CHECK.getKey())
        .hasMessageNotContaining("mode of the release the cluster upgrades from")
        .hasMessageNotContaining("start the node once in");

        // started in another source mode: one of a later major version than the Apache Cassandra release, or not
        DatabaseDescriptor.setStorageCompatibilityMode(CASSANDRA_5);
        assertThat(Admission.refusal(admission(CASSANDRA_5, false).decide(booted(CASSANDRA_4), evidence()), booted(CASSANDRA_4)))
        .hasMessageContaining("This node upgrades from CASSANDRA_4; start it in UPGRADING or NONE")
        .hasMessageContaining("which Apache Cassandra 4.x can't read, so this node can't go back to that release; replace it");
        DatabaseDescriptor.setStorageCompatibilityMode(HCD_2);
        assertThat(Admission.refusal(admission(HCD_2, false).decide(booted(CASSANDRA_5), evidence()), booted(CASSANDRA_5)))
        .hasMessageContaining("start the node once in CASSANDRA_5")
        .hasMessageNotContaining("can't go back");
        DatabaseDescriptor.setStorageCompatibilityMode(NONE);

        // without a record, the refusal names the modes the node may have upgraded from
        assertThat(Admission.refusal(admission(NONE, false).decide(booted(null), evidence()), booted(null)))
        .hasMessageContaining("start it once in the mode of the release it upgraded from")
        .hasMessageContaining("replace this node with the replacement procedure")
        .hasMessageContaining("HCD_1 from DataStax 4.0); on a node that upgraded from DSE, set metadata_directory to the one it ran with, or put the file upgrade_source_mode back in it, instead")
        .hasMessageContaining("a start in the mode of the release the node upgraded from, other than DSE, replays and then removes the segments")
        .hasMessageNotContaining("start the node once in");
    }

    /** A node that upgrades from DSE refuses to run in DSE's mode on the files of a start in another one. */
    @Test
    public void testRefusalOfANodeThatUpgradesFromDse()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(HCD_2);
        assertThat(Admission.refusal(admission(HCD_2, false).decide(booted(DSE_6_8), evidence()), booted(DSE_6_8)))
        .hasMessage("This node upgrades from DSE_6_8; start it in UPGRADING or NONE. This start may have written files in the HCD_2 " +
                    "format, which storage_compatibility_mode DSE_6_8 refuses, so this node can't go back to DSE; fix the cause " +
                    "and start it again in UPGRADING");

        // between the modes of DSE 6 the node goes back to its own, which takes the files of the other
        assertRefusalInOtherDseMode(DSE_6_8, DSE_6_9, "This node upgrades from DSE_6_8; start it in DSE_6_8");
        assertRefusalInOtherDseMode(DSE_6_9, DSE_6_8, "This node upgrades from DSE_6_9; start it in DSE_6_9");
        // between those of DSE 5.1 and DSE 6 it may not
        assertRefusalInOtherDseMode(DSE_5_1, DSE_6_8, "This node upgrades from DSE_5_1; start it in UPGRADING or NONE. This start may " +
                                                      "have written files in the DSE_6_8 format, which storage_compatibility_mode " +
                                                      "DSE_5_1 refuses, so this node can't go back to DSE; fix the cause and start " +
                                                      "it again in UPGRADING");
    }

    private static void assertRefusalInOtherDseMode(StorageCompatibilityMode source, StorageCompatibilityMode mode, String message)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        assertThat(Admission.refusal(admission(mode, false).decide(booted(source), evidence()), booted(source))).hasMessage(message);
    }

    /**
     * The peers of a node upgraded from DSE 5.1 are only in the legacy system.peers until the start is admitted: they
     * are stored peers while system.peers_v2 is empty.
     */
    @Test
    public void testLegacyPeersWhilePeersV2IsEmpty()
    {
        ColumnFamilyStore peersV2 = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.PEERS_V2);
        peersV2.truncateBlocking();
        UUID hostId = UUID.randomUUID();
        QueryProcessor.executeInternal("INSERT INTO system.peers (peer, host_id, release_version) VALUES (?, ?, ?)",
                                       peer.getAddress(), hostId, "3.11.3.5151");
        try
        {
            assertThat(Admission.storedPeers()).hasSize(1);
            StartupAdmission.StoredPeer stored = Admission.storedPeers().get(0);
            assertEquals(peer, stored.endpoint);
            assertEquals(hostId, stored.hostId);
            assertEquals("3.11.3.5151", stored.releaseVersion);
            DatabaseDescriptor.setStorageCompatibilityMode(HCD_2);
            assertThatThrownBy(() -> Admission.admit(admission(HCD_2, false), booted(HCD_2)))
            .isInstanceOf(StartupException.class)
            .hasMessageContaining("are in the cluster: [" + peer + " (release 3.11.3.5151, host id " + hostId + ", stored)]");

            // the rows of system.peers_v2 take precedence
            storePeer("6.0.0");
            assertThat(Admission.storedPeers()).extracting(p -> p.releaseVersion).containsExactly("6.0.0");
        }
        finally
        {
            QueryProcessor.executeInternal("DELETE FROM system.peers WHERE peer = ?", peer.getAddress());
        }
    }

    /**
     * The local state a start reads from the system tables: the release system.local names, which refuses a start on
     * the data of a DSE node, and the address the node replaces until its bootstrap completes.
     */
    @Test
    public void testLocalStateFromTheSystemTables()
    {
        CassandraVersion release = Nodes.local().get().getReleaseVersion();
        SystemKeyspace.BootstrapState bootstrapState = SystemKeyspace.getBootstrapState();
        try (WithProperties replacing = new WithProperties().set(CassandraRelevantProperties.REPLACE_ADDRESS, "127.0.0.3"))
        {
            Nodes.local().update(local -> local.setReleaseVersion(new CassandraVersion("4.0.0.6865")), true);
            SystemKeyspace.setBootstrapState(SystemKeyspace.BootstrapState.IN_PROGRESS);
            StartupAdmission.LocalState local = Admission.localState(StartupAdmission.LocalLog.NONE);
            assertEquals(peer, local.replacing);
            assertThatThrownBy(() -> Admission.checkLocal(admission(HCD_2, false), local))
            .isInstanceOf(StartupException.class)
            .hasMessageContaining("system.local names DSE release 4.0.0.6865");

            SystemKeyspace.setBootstrapState(SystemKeyspace.BootstrapState.COMPLETED);
            assertNull(Admission.localState(StartupAdmission.LocalLog.NONE).replacing);
        }
        finally
        {
            Nodes.local().update(local -> local.setReleaseVersion(release), true);
            SystemKeyspace.setBootstrapState(bootstrapState);
        }
    }

    /**
     * A node that saved its host id without completing its bootstrap doesn't restart: the DSE state at its address
     * with its host id is not its own, as it is once the bootstrap completed.
     */
    @Test
    public void testOwnStateOnlyAfterACompletedBootstrap()
    {
        EndpointState dseAtSelf = ring("4.0.0.6865", DseCompat.DSE_681_VERSION);
        dseAtSelf.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(LOCAL_HOST_ID));
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(FBUtilities.getBroadcastAddressAndPort(), dseAtSelf);
        states.put(peer, ring("5.0.4", MessagingService.VERSION_DS_22));
        StartupAdmission.Evidence evidence = new StartupAdmission.Evidence(states, Collections.singleton(seed), Collections.singleton(seed),
                                                                           Collections.emptySet(), Collections.emptyList(), false);
        SystemKeyspace.BootstrapState bootstrapState = SystemKeyspace.getBootstrapState();
        try
        {
            SystemKeyspace.setBootstrapState(SystemKeyspace.BootstrapState.NEEDS_BOOTSTRAP);
            StartupAdmission.Decision decision = admission(HCD_2, false).decide(Admission.localState(StartupAdmission.LocalLog.NONE), evidence);
            assertEquals(StartupAdmission.Refusal.DSE_PEERS, decision.refusal);

            SystemKeyspace.setBootstrapState(SystemKeyspace.BootstrapState.COMPLETED);
            decision = admission(HCD_2, false).decide(Admission.localState(StartupAdmission.LocalLog.NONE), evidence);
            assertEquals(StartupAdmission.Outcome.UPGRADE, decision.outcome);
        }
        finally
        {
            SystemKeyspace.setBootstrapState(bootstrapState);
        }
    }

    @Test
    public void testOlderStoredPeerSkipped() throws Exception
    {
        storePeer("5.0.4");
        Admission.Admitted admitted = Admission.admit(admission(NONE, true), booted(HCD_2));
        assertEquals(StartupAdmission.Outcome.UPGRADE, admitted.decision.outcome);
        assertEquals(Collections.singletonList(peer + " (release 5.0.4, stored)"), Admission.skippedOlderPeers());
    }

    @Test
    public void testClassifiedAgainAfterReplay() throws Exception
    {
        storePeer("6.0.0");
        StartupAdmission admission = admission(NONE, false);
        Admission.Admitted admitted = Admission.admit(admission, booted(HCD_2));
        assertEquals(StartupAdmission.Outcome.UPGRADE, admitted.decision.outcome);

        // the replay restores an earlier release version of the stored peer
        storePeer("5.0.4");
        assertThatThrownBy(() -> Admission.reclassify(admission, booted(HCD_2), admitted)).isInstanceOf(StartupException.class)
                                                                                          .hasMessageContaining("Nodes of an earlier release")
                                                                                          .hasMessageContaining("run nodetool upgradesstables -a");
    }

    @Test
    public void testFreshNodeWaitsForTheSeeds()
    {
        StartupAdmission.Evidence silent = evidence();
        StartupAdmission.Evidence covered = new StartupAdmission.Evidence(Collections.emptyMap(), Collections.singleton(seed), Collections.singleton(seed),
                                                                          Collections.emptySet(), Collections.emptyList(), false);
        StartupAdmission.Evidence exhausted = new StartupAdmission.Evidence(Collections.emptyMap(), Collections.singleton(seed), Collections.emptySet(),
                                                                            Collections.emptySet(), Collections.emptyList(), true);
        // a new node in a source mode that isn't a seed waits for a seed until the retry runs out, then is refused
        assertFalse(Admission.isDecided(admission(HCD_2, false), fresh(), covered, true));
        assertFalse(Admission.isDecided(admission(HCD_2, false), fresh(), silent, false));
        assertTrue(Admission.isDecided(admission(HCD_2, false), fresh(), exhausted, false));
        assertEquals(StartupAdmission.Refusal.NO_SEEDS, admission(HCD_2, false).decide(fresh(), exhausted).refusal);
        // a seed founds a ring once every other seed has answered
        assertFalse(Admission.isDecided(seedAdmission(HCD_2), fresh(), silent, false));
        assertTrue(Admission.isDecided(seedAdmission(HCD_2), fresh(), covered, true));
        assertEquals(StartupAdmission.Outcome.GOSSIP_FOUND, seedAdmission(HCD_2).decide(fresh(), covered).outcome);
        assertEquals(StartupAdmission.Refusal.FRESH_UPGRADING_CLUSTER, admission(UPGRADING, false).decide(fresh(), covered).refusal);
        assertFalse(Admission.isDecided(admission(UPGRADING, false), fresh(), silent, false));
        // a new node in NONE waits for every seed
        assertTrue(Admission.isDecided(admission(NONE, false), fresh(), covered, true));
        assertFalse(Admission.isDecided(admission(NONE, false), fresh(), silent, false));
        // a booted node waits for every seed before it starts from its stored peers
        assertFalse(Admission.isDecided(admission(HCD_2, false), booted(null), silent, false));
        // and for the other peers it contacts, also when the seeds have answered
        assertFalse(Admission.isDecided(admission(HCD_2, false), booted(null), covered, false));
        assertTrue(Admission.isDecided(admission(HCD_2, false), booted(null), covered, true));

        StartupAdmission.Evidence ring = new StartupAdmission.Evidence(Collections.singletonMap(peer, ring("5.0.4", MessagingService.VERSION_DS_22)),
                                                                       Collections.singleton(seed), Collections.singleton(seed),
                                                                       Collections.emptySet(), Collections.emptyList(), false);
        assertEquals(StartupAdmission.Outcome.GOSSIP_JOIN, admission(HCD_2, false).decide(fresh(), ring).outcome);
        assertTrue(Admission.isDecided(admission(HCD_2, false), fresh(), ring, true));
    }

    @Test
    public void testRefusedNextToTheMetadataService()
    {
        EndpointState cms = ring("6.0.0", MessagingService.VERSION_DS_30);
        cms.addApplicationState(ApplicationState.SCHEMA, vvf.schema(new UUID(0, Epoch.FIRST.getEpoch() + 1)));
        StartupAdmission.Evidence evidence = new StartupAdmission.Evidence(Collections.singletonMap(peer, cms),
                                                                           Collections.singleton(seed), Collections.singleton(seed),
                                                                           Collections.emptySet(), Collections.emptyList(), false);
        for (StartupAdmission.LocalState local : new StartupAdmission.LocalState[]{ fresh(), booted(HCD_2) })
        {
            StartupAdmission.Decision decision = admission(HCD_2, false).decide(local, evidence);
            StartupException refusal = Admission.refusal(decision, local);
            assertThat(refusal).hasMessageContaining("The cluster metadata service is initialized (seen on [" + peer + "])")
                               .hasMessageContaining("set it to NONE or, when upgrading from Apache Cassandra 6.0, CASSANDRA_6");
            if (local.bootedBefore())
                assertThat(refusal).hasMessageContaining("start once in CASSANDRA_6").hasMessageEndingWith("then run nodetool drain.");
            else
                assertThat(refusal).hasMessageNotContaining("nodetool drain");
        }
        StartupAdmission.LocalState withLog = new StartupAdmission.LocalState(StartupAdmission.LocalLog.COMPLETE, LOCAL_HOST_ID, false, null);
        assertThatThrownBy(() -> Admission.checkLocal(admission(HCD_2, false), withLog)).isInstanceOf(StartupException.class)
                                                                                         .hasMessageContaining("This node has a cluster metadata log")
                                                                                         .hasMessageContaining("set it to NONE or, when upgrading from Apache Cassandra 6.0, CASSANDRA_6")
                                                                                         .hasMessageContaining("start once in CASSANDRA_6")
                                                                                         .hasMessageEndingWith("then run nodetool drain.");
        assertEquals(StartupAdmission.Outcome.CATCH_UP, admission(UPGRADING, false).decide(booted(HCD_2), evidence).outcome);
    }

    @Test
    public void testFreshNodeRefusedOnASeedsLaterAnswer()
    {
        properties.set(TCM_SHADOW_ROUND_TIMEOUT, 60000);
        answerInShadowRound(seed, Collections.singletonMap(peer, ring("5.0.4", MessagingService.VERSION_DS_22)), 300);
        assertThatThrownBy(() -> Admission.admit(admission(UPGRADING, false), fresh())).isInstanceOf(StartupException.class)
                                                                                       .hasMessageContaining("This node is new to a cluster");
        answerInShadowRound(seed, Collections.singletonMap(peer, apacheGossipMode()), 300);
        assertThatThrownBy(() -> Admission.admit(admission(HCD_2, false), fresh())).isInstanceOf(StartupException.class)
                                                                                   .hasMessageContaining("Apache Cassandra 6.0 nodes");
    }

    @Test
    public void testSoleSeedWaitsForStoredPeers() throws Exception
    {
        properties.set(TCM_SHADOW_ROUND_TIMEOUT, 60000);
        DatabaseDescriptor.setSeedProvider(() -> Collections.singletonList(FBUtilities.getBroadcastAddressAndPort()));
        try
        {
            // the stored row of the peer, from before it moved to this release, which its answer shows
            storePeer("5.0.4");
            EndpointState upgraded = ring("6.0.0", MessagingService.VERSION_DS_30);
            upgraded.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(UUID.nameUUIDFromBytes(peer.getAddress().getAddress())));
            answerInShadowRound(peer, Collections.singletonMap(peer, upgraded), 300);
            Admission.Admitted admitted = Admission.admit(admission(NONE, false), booted(HCD_2));
            assertEquals(StartupAdmission.Outcome.UPGRADE, admitted.decision.outcome);
        }
        finally
        {
            DatabaseDescriptor.setSeedProvider(() -> Collections.singletonList(seed));
        }
    }

    @Test
    public void testRefusalOnAStoredRowWaitsForThatPeer() throws Exception
    {
        properties.set(TCM_SHADOW_ROUND_TIMEOUT, 60000);
        DatabaseDescriptor.setSeedProvider(() -> Collections.singletonList(FBUtilities.getBroadcastAddressAndPort()));
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.4");
        try
        {
            // the other peer answers at once with its own state only; the stored row of the peer is from before it
            // moved to this release, which its later answer shows
            storePeer("5.0.4");
            EndpointState otherState = ring("6.0.0", MessagingService.VERSION_DS_30);
            Nodes.peers().update(other, info -> info.setHostId(UUID.fromString(otherState.getApplicationState(ApplicationState.HOST_ID).value))
                                                    .setReleaseVersion(new CassandraVersion("6.0.0")), true);
            answerInShadowRound(other, Collections.singletonMap(other, otherState), 0);
            EndpointState upgraded = ring("6.0.0", MessagingService.VERSION_DS_30);
            upgraded.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(UUID.nameUUIDFromBytes(peer.getAddress().getAddress())));
            answerInShadowRound(peer, Collections.singletonMap(peer, upgraded), 300);
            Admission.Admitted admitted = Admission.admit(admission(NONE, false), booted(HCD_2));
            assertEquals(StartupAdmission.Outcome.UPGRADE, admitted.decision.outcome);
        }
        finally
        {
            DatabaseDescriptor.setSeedProvider(() -> Collections.singletonList(seed));
            Nodes.peers().remove(other, true, true);
        }
    }

    private static void answerOnceInShadowRound(Map<InetAddressAndPort, EndpointState> states)
    {
        answerInShadowRound(seed, states, 0);
    }

    private static void answerInShadowRound(InetAddressAndPort from, Map<InetAddressAndPort, EndpointState> states, long delayMillis)
    {
        Thread answer = new Thread(() -> {
            while (!NewGossiper.instance.isInShadowRound())
                Uninterruptibles.sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
            Uninterruptibles.sleepUninterruptibly(delayMillis, TimeUnit.MILLISECONDS);
            Message<GossipDigestAck> ack = Message.builder(Verb.GOSSIP_DIGEST_ACK, new GossipDigestAck(Collections.emptyList(), states))
                                                  .from(from)
                                                  .build();
            GossipDigestAckVerbHandler.instance.doVerb(ack);
        });
        answer.setDaemon(true);
        answer.start();
    }

    private static StartupAdmission admission(StorageCompatibilityMode mode, boolean skipOlderPeersCheck)
    {
        return new StartupAdmission(mode, FBUtilities.getBroadcastAddressAndPort(), false, false, skipOlderPeersCheck);
    }

    private static StartupAdmission seedAdmission(StorageCompatibilityMode mode)
    {
        return new StartupAdmission(mode, FBUtilities.getBroadcastAddressAndPort(), true, false, false);
    }

    private static StartupAdmission.LocalState booted(StorageCompatibilityMode sourceMode)
    {
        return new StartupAdmission.LocalState(StartupAdmission.LocalLog.NONE, LOCAL_HOST_ID, false, sourceMode);
    }

    private static StartupAdmission.LocalState fresh()
    {
        return new StartupAdmission.LocalState(StartupAdmission.LocalLog.NONE, null, false, null);
    }

    private static StartupAdmission.Evidence evidence()
    {
        return new StartupAdmission.Evidence(Collections.emptyMap(), Collections.singleton(seed), Collections.emptySet(),
                                             Collections.emptySet(), Collections.emptyList(), false);
    }

    private static void storePeer(String releaseVersion)
    {
        Nodes.peers().update(peer, info -> info.setHostId(UUID.nameUUIDFromBytes(peer.getAddress().getAddress()))
                                               .setReleaseVersion(new CassandraVersion(releaseVersion)), true);
    }

    private static EndpointState apacheGossipMode()
    {
        EndpointState state = ring("6.0.0", MessagingService.VERSION_60);
        state.addApplicationState(ApplicationState.SCHEMA, vvf.schema(new UUID(0, Epoch.UPGRADE_GOSSIP.getEpoch())));
        return state;
    }

    private static EndpointState ring(String releaseVersion, int messagingVersion)
    {
        Token token = DatabaseDescriptor.getPartitioner().getRandomToken();
        EndpointState state = new EndpointState(new HeartBeatState(1, 0));
        state.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(UUID.randomUUID()));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.normal(Collections.singleton(token)));
        state.addApplicationState(ApplicationState.TOKENS, vvf.tokens(Collections.singleton(token)));
        state.addApplicationState(ApplicationState.RELEASE_VERSION, vvf.releaseVersion(releaseVersion));
        state.addApplicationState(ApplicationState.SCHEMA, vvf.schema(DIGEST));
        state.addApplicationState(ApplicationState.NET_VERSION, vvf.networkVersion(messagingVersion));
        return state;
    }
}
