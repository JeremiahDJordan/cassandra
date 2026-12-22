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

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.migration.StartupAdmission.Decision;
import org.apache.cassandra.tcm.migration.StartupAdmission.Evidence;
import org.apache.cassandra.tcm.migration.StartupAdmission.LocalLog;
import org.apache.cassandra.tcm.migration.StartupAdmission.LocalState;
import org.apache.cassandra.tcm.migration.StartupAdmission.Outcome;
import org.apache.cassandra.tcm.migration.StartupAdmission.PeerKind;
import org.apache.cassandra.tcm.migration.StartupAdmission.Refusal;
import org.apache.cassandra.tcm.migration.StartupAdmission.StoredPeer;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_4;
import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_5;
import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_6;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_5_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_9;
import static org.apache.cassandra.utils.StorageCompatibilityMode.HCD_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.HCD_2;
import static org.apache.cassandra.utils.StorageCompatibilityMode.NONE;
import static org.apache.cassandra.utils.StorageCompatibilityMode.UPGRADING;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class StartupAdmissionTest
{
    private static final StorageCompatibilityMode[] SOURCE_MODES = { HCD_2, HCD_1, CASSANDRA_5, CASSANDRA_4 };
    private static final StorageCompatibilityMode[] TARGET_MODES = { UPGRADING, NONE };
    private static final UUID DIGEST = UUID.nameUUIDFromBytes(new byte[]{ 1 });
    private static final UUID LOCAL_HOST_ID = UUID.randomUUID();

    private static VersionedValue.VersionedValueFactory vvf;
    private static InetAddressAndPort self;
    private static InetAddressAndPort seed1;
    private static InetAddressAndPort seed2;
    private static InetAddressAndPort peer;

    @BeforeClass
    public static void setUpClass() throws UnknownHostException
    {
        DatabaseDescriptor.daemonInitialization();
        vvf = new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
        self = InetAddressAndPort.getByName("127.0.0.1");
        seed1 = InetAddressAndPort.getByName("127.0.0.2");
        seed2 = InetAddressAndPort.getByName("127.0.0.3");
        peer = InetAddressAndPort.getByName("127.0.0.4");
    }

    @Test
    public void testIncompleteLogRefused()
    {
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            assertRefused(Refusal.INCOMPLETE_LOG, admission(mode).checkLocal(local(LocalLog.INCOMPLETE, LOCAL_HOST_ID, null)));
            assertRefused(Refusal.INCOMPLETE_LOG, admission(mode).checkLocal(local(LocalLog.INCOMPLETE, null, null)));
        }
    }

    @Test
    public void testLog()
    {
        for (StorageCompatibilityMode mode : TARGET_MODES)
            assertEquals(Outcome.NORMAL, admission(mode).checkLocal(local(LocalLog.COMPLETE, LOCAL_HOST_ID, null)).outcome);
        for (StorageCompatibilityMode mode : SOURCE_MODES)
        {
            Decision decision = admission(mode).checkLocal(local(LocalLog.COMPLETE, LOCAL_HOST_ID, mode));
            assertRefused(Refusal.PRE_6_MODE_WITH_LOG, decision);
            assertContains(decision, "set it to NONE");
        }
    }

    @Test
    public void testBootedWithoutSourceRecord()
    {
        for (StorageCompatibilityMode mode : TARGET_MODES)
        {
            Decision decision = admission(mode).checkLocal(booted(null));
            assertRefused(Refusal.NO_SOURCE_RECORD, decision);
            assertContains(decision, "HCD_1 from DataStax 4.0); on a node that upgraded from DSE, set metadata_directory to the one it ran with, or put the file upgrade_source_mode back in it, instead;");
            assertContains(decision, "a node that upgraded from Apache Cassandra can't go back to that release");
            assertContains(decision, "ignored (nodetool cms initialize --ignore), replace this node with the replacement procedure");
        }
        for (StorageCompatibilityMode mode : SOURCE_MODES)
            assertNull(admission(mode).checkLocal(booted(null)));
    }

    @Test
    public void testSourceRecord()
    {
        for (StorageCompatibilityMode mode : TARGET_MODES)
            assertNull(admission(mode).checkLocal(booted(HCD_1)));
        assertNull(admission(HCD_1).checkLocal(booted(HCD_1)));
        Decision decision = admission(HCD_2).checkLocal(booted(HCD_1));
        assertRefused(Refusal.OTHER_SOURCE_MODE, decision);
        assertContains(decision, "start it in HCD_1, UPGRADING or NONE");
        // the local refusals come before any evidence
        assertRefused(Refusal.OTHER_SOURCE_MODE, admission(HCD_2).decide(booted(HCD_1), evidence().state(seed1, ring50()).build()));
    }

    /** The data of a DSE node, which system.local shows until a start of this release, starts in the mode of its release only. */
    @Test
    public void testDseDataRefusedOutsideItsMode()
    {
        for (String dse : new String[]{ "4.0.0.6865", "4.0.0.6926", "3.11.3.5151" })
        {
            StorageCompatibilityMode dseMode = dse.equals("4.0.0.6865") ? DSE_6_8 : dse.equals("4.0.0.6926") ? DSE_6_9 : DSE_5_1;
            for (LocalState local : new LocalState[]{ new LocalState(LocalLog.NONE, LOCAL_HOST_ID, false, null, null, dse),
                                                      new LocalState(LocalLog.NONE, null, false, null, null, dse) })
            {
                for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ HCD_2, HCD_1, CASSANDRA_4, CASSANDRA_5, UPGRADING, NONE, DSE_5_1, DSE_6_8, DSE_6_9 })
                {
                    if (mode == dseMode)
                        continue;
                    Decision decision = admission(mode).checkLocal(local);
                    assertRefused(Refusal.DSE_DATA, decision);
                    assertContains(decision, "system.local names DSE release " + dse);
                    assertContains(decision, "start this node in storage_compatibility_mode " + dseMode + ", not " + mode);
                }
                assertNull(admission(dseMode).checkLocal(local));
            }
        }
        assertNull(admission(HCD_2).checkLocal(new LocalState(LocalLog.NONE, LOCAL_HOST_ID, false, null, null, "5.0.10.0")));

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ HCD_2, DSE_6_8, DSE_6_9 })
            assertContains(admission(mode).checkLocal(new LocalState(LocalLog.NONE, LOCAL_HOST_ID, false, null, null, "4.0.0.6712")),
                           "this release upgrades in place only from DSE 5.1, 6.8 and 6.9");
    }

    /** The refusal names the files of the refused start that the mode of the DSE release refuses, and none that can be DSE's. */
    @Test
    public void testFilesToRemoveBeforeTheStartInTheDseMode()
    {
        LocalState dse51 = new LocalState(LocalLog.NONE, LOCAL_HOST_ID, false, null, null, "3.11.3.5151");
        LocalState dse69 = new LocalState(LocalLog.NONE, LOCAL_HOST_ID, false, null, null, "4.0.0.6926");
        SSTableFormat<?, ?> selected = DatabaseDescriptor.getSelectedSSTableFormat();
        try
        {
            selectBti("da");
            String indexInfo = "the files da-<id>-bti-* of system/IndexInfo-<id>. Keep every other file";
            for (LocalState dse : new LocalState[]{ dse51, dse69 })
            {
                assertContains(admission(HCD_2).checkLocal(dse), "may have written: the commit log segments CommitLog-110-<id>.log, " + indexInfo);
                assertContains(admission(HCD_1).checkLocal(dse), "may have written: " + indexInfo);
            }

            // DSE 6 writes bb too, DSE 5.1 no bti
            selectBti("bb");
            String marker = "may have written: the DSE upgrade marker " + DseUpgradeMarker.path();
            assertContains(admission(HCD_2).checkLocal(dse69), "may have written: the commit log segments CommitLog-110-<id>.log. Keep every other file");
            assertTrue(admission(HCD_1).checkLocal(dse69).message.endsWith("start this node in storage_compatibility_mode DSE_6_9, not HCD_1"));
            assertTrue(admission(DSE_6_8).checkLocal(dse69).message.endsWith("start this node in storage_compatibility_mode DSE_6_9, not DSE_6_8"));
            assertContains(admission(DSE_6_8).checkLocal(dse51), marker + ", the files bb-<id>-bti-* of system/IndexInfo-<id>. Keep every other file");
            assertContains(admission(DSE_5_1).checkLocal(dse69), marker + ". Keep every other file");
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(selected);
        }
    }

    private static void selectBti(String version)
    {
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, version))
        {
            DatabaseDescriptor.setSelectedSSTableFormat(new BtiFormat(Collections.emptyMap()));
        }
    }

    /** A node that ran this release in a DSE mode, whose metadata directory lacks the record: another directory, or a lost file. */
    @Test
    public void testDseModeWithoutSourceRecordAfterAnEarlierStart()
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ DSE_5_1, DSE_6_8, DSE_6_9 })
        {
            Decision decision = admission(mode).checkLocal(new LocalState(LocalLog.NONE, LOCAL_HOST_ID, false, null, null, "6.0.0.0"));
            assertRefused(Refusal.NO_SOURCE_RECORD, decision);
            assertContains(decision, "on a node that upgraded from DSE, set metadata_directory to the one it ran with, or put the file upgrade_source_mode back in it");
            assertNull(admission(mode).checkLocal(new LocalState(LocalLog.NONE, LOCAL_HOST_ID, false, mode, null, "6.0.0.0")));
        }
        // a first start of the other modes is not told from a later one
        assertNull(admission(HCD_2).checkLocal(new LocalState(LocalLog.NONE, LOCAL_HOST_ID, false, null, null, "6.0.0.0")));
    }

    @Test
    public void testBootedInGossipRing()
    {
        for (StorageCompatibilityMode mode : SOURCE_MODES)
            assertEquals(Outcome.UPGRADE, admission(mode).decide(booted(null), evidence().state(seed1, ring50()).build()).outcome);
        for (StorageCompatibilityMode mode : TARGET_MODES)
        {
            Decision decision = admission(mode).decide(booted(HCD_2), evidence().state(seed1, ring60()).build());
            assertEquals(Outcome.UPGRADE, decision.outcome);
            assertTrue(decision.skippedOlderPeers.isEmpty());
            assertFalse(decision.fromStoredPeers);
        }
    }

    @Test
    public void testBootstrapInProgressInGossipRing()
    {
        LocalState bootstrapping = new LocalState(LocalLog.NONE, LOCAL_HOST_ID, true, HCD_2);
        assertEquals(Outcome.RESUME_BOOTSTRAP, admission(HCD_2).decide(bootstrapping, evidence().state(seed1, ring50()).build()).outcome);
        assertEquals(Outcome.RESUME_BOOTSTRAP, admission(NONE).decide(bootstrapping, evidence().state(seed1, ring60()).build()).outcome);
        assertRefused(Refusal.OLDER_PEERS, admission(NONE).decide(bootstrapping, evidence().state(seed1, ring50()).build()));
    }

    @Test
    public void testBootstrapInProgressFromStoredPeers()
    {
        LocalState bootstrapping = new LocalState(LocalLog.NONE, LOCAL_HOST_ID, true, HCD_2);
        Decision decision = admission(HCD_2).decide(bootstrapping, evidence().seed(seed1).exhausted().build());
        assertEquals(Outcome.RESUME_BOOTSTRAP, decision.outcome);
        assertTrue(decision.fromStoredPeers);
    }

    @Test
    public void testOlderPeers()
    {
        Evidence withOlder = evidence().state(seed1, ring60()).state(peer, ring50()).build();
        for (StorageCompatibilityMode mode : TARGET_MODES)
        {
            Decision decision = admission(mode).decide(booted(HCD_2), withOlder);
            assertRefused(Refusal.OLDER_PEERS, decision);
            assertContains(decision, peer.toString());
            assertContains(decision, "cassandra.skip_older_peers_check");

            decision = new StartupAdmission(mode, self, false, false, true).decide(booted(HCD_2), withOlder);
            assertEquals(Outcome.UPGRADE, decision.outcome);
            assertEquals(1, decision.skippedOlderPeers.size());
            assertTrue(decision.skippedOlderPeers.get(0).contains(peer.toString()));
        }
        for (StorageCompatibilityMode mode : SOURCE_MODES)
            assertEquals(Outcome.UPGRADE, admission(mode).decide(booted(null), withOlder).outcome);
    }

    @Test
    public void testOldAddressOfUpgradedPeer()
    {
        UUID hostId = UUID.randomUUID();
        EndpointState oldAddress = withStatus(withHostId(ring50(), hostId), vvf.shutdown(true));
        EndpointState newAddress = withGeneration(ring60(hostId), 2);
        for (StorageCompatibilityMode mode : TARGET_MODES)
        {
            Decision decision = admission(mode).decide(booted(HCD_2), evidence().state(peer, oldAddress).state(seed2, newAddress).build());
            assertEquals(Outcome.UPGRADE, decision.outcome);
            assertTrue(decision.skippedOlderPeers.isEmpty());
        }

        // the older release started after the newer one
        Evidence restartedOlder = evidence().state(peer, withGeneration(oldAddress, 3)).state(seed2, newAddress).build();
        assertRefused(Refusal.OLDER_PEERS, admission(NONE).decide(booted(HCD_2), restartedOlder));

        Decision decision = admission(NONE).decide(booted(HCD_2), evidence().state(peer, oldAddress).state(seed2, newAddress).state(seed1, ring50()).build());
        assertRefused(Refusal.OLDER_PEERS, decision);
        assertContains(decision, seed1.toString());
        assertFalse(decision.message, decision.message.contains(peer.toString()));
    }

    @Test
    public void testRollingFromCassandra5ToUpgrading()
    {
        EndpointState upgraded = ring(DIGEST, MessagingService.VERSION_50, "6.0.0");
        EndpointState apache = ring(DIGEST, MessagingService.VERSION_50, "5.0.9");
        assertEquals(Outcome.UPGRADE, admission(UPGRADING).decide(booted(CASSANDRA_5), evidence().state(seed1, upgraded).build()).outcome);
        assertRefused(Refusal.OLDER_PEERS, admission(UPGRADING).decide(booted(CASSANDRA_5), evidence().state(seed1, upgraded).state(peer, apache).build()));
    }

    @Test
    public void testOlderPeerByReleaseVersion()
    {
        EndpointState noMessagingVersion = ring(DIGEST, null, "5.0.4");
        assertRefused(Refusal.OLDER_PEERS, admission(NONE).decide(booted(HCD_2), evidence().state(seed1, ring60()).state(peer, noMessagingVersion).build()));
        // the messaging version comes first: a 6.0 node whose new release version hasn't arrived yet
        EndpointState staleRelease = ring(DIGEST, MessagingService.VERSION_DS_30, "5.0.4");
        assertEquals(Outcome.UPGRADE, admission(NONE).decide(booted(HCD_2), evidence().state(seed1, ring60()).state(peer, staleRelease).build()).outcome);
    }

    @Test
    public void testOlderStoredPeer()
    {
        StoredPeer old = new StoredPeer(peer, UUID.randomUUID(), "5.0.4");
        for (StorageCompatibilityMode mode : TARGET_MODES)
        {
            Decision decision = admission(mode).decide(booted(HCD_2), evidence().state(seed1, ring60()).stored(old).build());
            assertRefused(Refusal.OLDER_PEERS, decision);
            assertContains(decision, peer.toString());
        }
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(booted(null), evidence().state(seed1, ring60()).stored(old).build()).outcome);
        assertEquals(Outcome.UPGRADE, admission(NONE).decide(booted(HCD_2), evidence().state(seed1, ring60()).stored(new StoredPeer(peer, UUID.randomUUID(), "6.0.0")).build()).outcome);
    }

    @Test
    public void testStoredPeerSupersededByGossip()
    {
        UUID hostId = UUID.randomUUID();
        InetAddressAndPort newAddress = seed2;
        StoredPeer stale = new StoredPeer(peer, hostId, "5.0.4");
        Evidence upgraded = evidence().state(seed1, ring60()).state(newAddress, ring60(hostId)).stored(stale).build();
        assertEquals(Outcome.UPGRADE, admission(NONE).decide(booted(HCD_2), upgraded).outcome);

        EndpointState left = ring60(hostId);
        left.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.left(Collections.singleton(token()), 0));
        Evidence leftRing = evidence().state(seed1, ring60()).state(peer, left).stored(stale).build();
        assertEquals(Outcome.UPGRADE, admission(NONE).decide(booted(HCD_2), leftRing).outcome);

        EndpointState removed = withStatus(ring60(hostId), vvf.removedNonlocal(hostId, 0));
        assertEquals(Outcome.UPGRADE, admission(NONE).decide(booted(HCD_2), evidence().state(seed1, ring60()).state(peer, removed).stored(stale).build()).outcome);

        // a removal notice that names the host id only in its status
        for (ApplicationState status : new ApplicationState[]{ ApplicationState.STATUS_WITH_PORT, ApplicationState.STATUS })
        {
            EndpointState removalNotice = new EndpointState(new HeartBeatState(1, 0));
            removalNotice.addApplicationState(status, vvf.removedNonlocal(hostId, 0));
            assertEquals(Outcome.UPGRADE, admission(NONE).decide(booted(HCD_2), evidence().state(seed1, ring60()).state(peer, removalNotice).stored(stale).build()).outcome);
        }

        EndpointState noMessagingVersion = without(ring60(hostId), ApplicationState.NET_VERSION);
        assertEquals(Outcome.UPGRADE, admission(NONE).decide(booted(HCD_2), evidence().state(seed1, ring60()).state(peer, noMessagingVersion).stored(stale).build()).outcome);

        // a node that hasn't joined the ring shows its version without a status
        EndpointState notJoined = without(ring60(hostId), ApplicationState.STATUS_WITH_PORT, ApplicationState.TOKENS);
        assertEquals(Outcome.UPGRADE, admission(NONE).decide(booted(HCD_2), evidence().state(seed1, ring60()).state(peer, notJoined).stored(stale).build()).outcome);
        EndpointState notJoined50 = without(withHostId(ring50(), hostId), ApplicationState.STATUS_WITH_PORT, ApplicationState.TOKENS);
        assertRefused(Refusal.OLDER_PEERS, admission(NONE).decide(booted(HCD_2), evidence().state(seed1, ring60()).state(peer, notJoined50).stored(stale).build()));
    }

    @Test
    public void testStoredPeerKeptWithoutGossipedVersion()
    {
        UUID hostId = UUID.randomUUID();
        StoredPeer stored = new StoredPeer(peer, hostId, "5.0.4");
        EndpointState noVersions = without(withHostId(ring50(), hostId), ApplicationState.NET_VERSION, ApplicationState.RELEASE_VERSION);
        Decision decision = admission(NONE).decide(booted(HCD_2), evidence().state(seed1, ring60()).state(peer, noVersions).stored(stored).build());
        assertRefused(Refusal.OLDER_PEERS, decision);
        assertContains(decision, "release 5.0.4, stored");
    }

    @Test
    public void testBootedFromStoredPeers()
    {
        Evidence emptyAcks = evidence().seed(seed1).answered(seed1).stored(new StoredPeer(peer, UUID.randomUUID(), "6.0.0")).build();
        Decision decision = admission(NONE).decide(booted(HCD_2), emptyAcks);
        assertEquals(Outcome.UPGRADE, decision.outcome);
        assertTrue(decision.fromStoredPeers);

        Evidence silent = evidence().seed(seed1).exhausted().build();
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(booted(null), silent).outcome);

        Evidence olderStored = evidence().seed(seed1).exhausted().stored(new StoredPeer(peer, UUID.randomUUID(), "5.0.4")).build();
        assertRefused(Refusal.OLDER_PEERS, admission(NONE).decide(booted(HCD_2), olderStored));

        Evidence waiting = evidence().seed(seed1).seed(seed2).answered(seed1).build();
        assertEquals(Outcome.WAIT, admission(HCD_2).decide(booted(null), waiting).outcome);
    }

    @Test
    public void testBootedNextToUnknown()
    {
        EndpointState noVersions = ring(null, MessagingService.VERSION_DS_30, "6.0.0");
        Decision decision = admission(HCD_2).decide(booted(null), evidence().seed(seed1).answered(seed1).state(seed1, noVersions).build());
        assertRefused(Refusal.UNKNOWN_EVIDENCE, decision);
        assertContains(decision, seed1.toString());
        assertEquals(Outcome.WAIT, admission(HCD_2).decide(booted(null), evidence().seed(seed1).seed(seed2).answered(seed1).state(seed1, noVersions).build()).outcome);
        // a gossip-mode ring is recognised next to an unclassifiable member
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(booted(null), evidence().state(seed1, noVersions).state(peer, ring50()).build()).outcome);
    }

    @Test
    public void testNoRingMember()
    {
        EndpointState joining = withStatus(ring50(), vvf.bootstrapping(Collections.singleton(token())));
        assertRefused(Refusal.UNKNOWN_EVIDENCE, admission(HCD_2).decide(booted(null), evidence().seed(seed1).answered(seed1).state(peer, joining).build()));
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(booted(null), evidence().state(seed1, ring50()).state(peer, joining).build()).outcome);
        EndpointState shutdown = withStatus(ring50(), vvf.shutdown(true));
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(booted(null), evidence().state(seed1, shutdown).build()).outcome);
        EndpointState noTokens = without(ring50(), ApplicationState.TOKENS);
        assertRefused(Refusal.UNKNOWN_EVIDENCE, admission(HCD_2).decide(booted(null), evidence().seed(seed1).answered(seed1).state(peer, noTokens).build()));
    }

    @Test
    public void testLeavingAndMovingRingMembers()
    {
        EndpointState leaving = withStatus(ring50(), vvf.leaving(Collections.singleton(token())));
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(booted(null), evidence().seed(seed1).answered(seed1).state(peer, leaving).build()).outcome);
        EndpointState moving = withStatus(ring50(), vvf.moving(token()));
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(booted(null), evidence().seed(seed1).answered(seed1).state(peer, moving).build()).outcome);
    }

    @Test
    public void testNotMembers()
    {
        // states without a host id or without a status aren't members: the node starts from its stored peers
        EndpointState noHostId = without(ring50(), ApplicationState.HOST_ID);
        EndpointState noStatus = without(ring50(), ApplicationState.STATUS_WITH_PORT);
        EndpointState removed = withStatus(ring50(), vvf.removedNonlocal(UUID.randomUUID(), 0));
        // a removal in progress whose notice is all that is known of the node
        EndpointState removing = new EndpointState(new HeartBeatState(1, 0));
        removing.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.removingNonlocal(UUID.randomUUID()));
        for (EndpointState state : new EndpointState[]{ noHostId, noStatus, removed, removing })
        {
            Decision decision = admission(NONE).decide(booted(HCD_2), evidence().seed(seed1).answered(seed1).state(peer, state).build());
            assertEquals(decision.toString(), Outcome.UPGRADE, decision.outcome);
            assertTrue(decision.fromStoredPeers);
        }
    }

    @Test
    public void testBootedNextToCms()
    {
        for (StorageCompatibilityMode mode : TARGET_MODES)
            assertEquals(Outcome.CATCH_UP, admission(mode).decide(booted(HCD_2), evidence().state(seed1, cms(5)).build()).outcome);
        for (StorageCompatibilityMode mode : SOURCE_MODES)
        {
            Decision decision = admission(mode).decide(booted(null), evidence().state(seed1, cms(5)).build());
            assertRefused(Refusal.PRE_6_MODE_WITH_CMS, decision);
            assertContains(decision, "set it to NONE");
        }
    }

    @Test
    public void testApache60RequiresInitializedMetadataService()
    {
        StartupAdmission admission = admission(CASSANDRA_6);
        assertEquals(Outcome.NORMAL, admission.checkLocal(local(LocalLog.COMPLETE, LOCAL_HOST_ID, null)).outcome);
        assertRefused(Refusal.APACHE_6_WITHOUT_CMS, admission.checkLocal(booted(null)));
        assertRefused(Refusal.APACHE_6_WITHOUT_CMS, admission.decide(fresh(), evidence().seed(seed1).answered(seed1).build()));
        assertEquals(Outcome.JOIN_CMS, admission.decide(fresh(), evidence().state(seed1, cms(5)).build()).outcome);
    }

    @Test
    public void testApacheGossipMode()
    {
        Evidence apache = evidence().seed(seed1).answered(seed1).state(seed1, apache60()).build();
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            assertRefused(mode == CASSANDRA_6 ? Refusal.APACHE_6_WITHOUT_CMS : Refusal.APACHE_GOSSIP_MODE,
                          admission(mode).decide(booted(mode.isBefore(6) ? null : HCD_2), apache));
            assertRefused(Refusal.APACHE_GOSSIP_MODE, admission(mode).decide(fresh(), apache));
        }
        // before a gossip-mode ring
        assertRefused(Refusal.APACHE_GOSSIP_MODE, admission(HCD_2).decide(booted(null), evidence().state(seed1, apache60()).state(peer, ring50()).build()));
        // Apache Cassandra 6.0 in its CASSANDRA_4 mode announces the 4.0 messaging version
        EndpointState apache4Mode = ring(new UUID(0, Epoch.UPGRADE_GOSSIP.getEpoch()), MessagingService.VERSION_40, "6.0-alpha3");
        EndpointState apache40 = ring(DIGEST, MessagingService.VERSION_40, "4.0.11");
        Evidence apache4ModeRing = evidence().state(seed1, apache4Mode).state(peer, apache40).build();
        assertRefused(Refusal.APACHE_GOSSIP_MODE, admission(CASSANDRA_4).decide(booted(null), apache4ModeRing));
        assertRefused(Refusal.APACHE_GOSSIP_MODE, admission(CASSANDRA_4).decide(fresh(), apache4ModeRing));
        assertContains(admission(CASSANDRA_4).decide(fresh(), apache4ModeRing), "nodetool cms initialize");
        // cluster metadata evidence comes first
        assertEquals(Outcome.JOIN_CMS, admission(NONE).decide(fresh(), evidence().state(seed1, apache60()).state(peer, cms(5)).build()).outcome);
        // an Apache Cassandra 6.0 node with a metadata service is cluster metadata evidence
        EndpointState apacheCms = ring(new UUID(0, 7), MessagingService.VERSION_60, "6.0-alpha3");
        assertEquals(Outcome.JOIN_CMS, admission(NONE).decide(fresh(), evidence().state(seed1, apacheCms).build()).outcome);
    }

    @Test
    public void testInitializationInProgress()
    {
        Evidence initializing = evidence().seed(seed1).answered(seed1).state(seed1, cms(1)).build();
        Evidence initializingExhausted = evidence().seed(seed1).answered(seed1).state(seed1, cms(1)).exhausted().build();
        for (LocalState local : new LocalState[]{ booted(HCD_2), fresh() })
        {
            assertEquals(Outcome.WAIT, admission(NONE).decide(local, initializing).outcome);
            Decision decision = admission(NONE).decide(local, initializingExhausted);
            assertRefused(Refusal.INITIALIZATION_IN_PROGRESS, decision);
            assertContains(decision, "in progress on [" + seed1 + "]; retry");
        }
        // ahead of cluster metadata evidence
        assertEquals(Outcome.WAIT, admission(NONE).decide(fresh(), evidence().state(seed1, cms(1)).state(peer, cms(5)).build()).outcome);
    }

    @Test
    public void testFreshNextToCms()
    {
        Evidence gossip = evidence().state(seed1, cms(5)).build();
        Evidence discovery = evidence().seed(seed1).seed(seed2).cmsAnswer(seed2).build();
        for (StorageCompatibilityMode mode : TARGET_MODES)
        {
            assertEquals(Outcome.JOIN_CMS, admission(mode).decide(fresh(), gossip).outcome);
            assertEquals(Outcome.JOIN_CMS, admission(mode).decide(fresh(), discovery).outcome);
        }
        for (StorageCompatibilityMode mode : SOURCE_MODES)
        {
            assertRefused(Refusal.PRE_6_MODE_WITH_CMS, admission(mode).decide(fresh(), gossip));
            assertRefused(Refusal.PRE_6_MODE_WITH_CMS, admission(mode).decide(fresh(), discovery));
        }
    }

    @Test
    public void testFreshNextToGossipRing()
    {
        for (StorageCompatibilityMode mode : SOURCE_MODES)
            assertEquals(Outcome.GOSSIP_JOIN, admission(mode).decide(fresh(), evidence().state(seed1, ring50()).build()).outcome);
        for (StorageCompatibilityMode mode : TARGET_MODES)
        {
            Decision decision = admission(mode).decide(fresh(), evidence().state(seed1, ring60()).build());
            assertRefused(Refusal.FRESH_INTO_GOSSIP_RING, decision);
            assertContains(decision, "Start it in the mode the cluster upgrades from");
            assertContains(decision, "in an upgrade from DSE no node joins or is replaced until then (nodetool cms initialize)");
        }
    }

    @Test
    public void testFreshNextToApache50()
    {
        for (String release : new String[]{ "5.0.9", "6.0.0" })
        {
            Evidence seen = evidence().state(seed1, ring60()).state(peer, ring(DIGEST, MessagingService.VERSION_50, release)).build();
            assertEquals(Outcome.GOSSIP_JOIN, admission(CASSANDRA_5).decide(fresh(), seen).outcome);
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ HCD_2, HCD_1, NONE, UPGRADING })
            {
                Decision decision = admission(mode).decide(fresh(), seen);
                assertRefused(Refusal.FRESH_INTO_GOSSIP_RING, decision);
                assertContains(decision, "Start it in CASSANDRA_5");
            }
        }
    }

    @Test
    public void testCassandra5NextToVersion12()
    {
        Evidence seen = evidence().state(seed1, ring(DIGEST, MessagingService.VERSION_50, "5.0.9"))
                                  .state(peer, ring(DIGEST, MessagingService.VERSION_40, "5.0.9"))
                                  .build();
        for (LocalState local : new LocalState[]{ fresh(), booted(CASSANDRA_5) })
        {
            Decision decision = admission(CASSANDRA_5).decide(local, seen);
            assertRefused(Refusal.PEERS_AT_VERSION_12, decision);
            assertContains(decision, peer.toString());
        }
        assertEquals(Outcome.UPGRADE, admission(CASSANDRA_4).decide(booted(CASSANDRA_4), seen).outcome);
    }

    @Test
    public void testFreshNone()
    {
        // fresh nodes answer each other's shadow round with empty acknowledgements and are only discovery candidates
        Evidence emptyAcks = evidence().seed(seed1).seed(seed2).answered(seed1).answered(seed2).build();
        assertEquals(Outcome.VOTE, new StartupAdmission(NONE, self, true, false, false).decide(fresh(), emptyAcks).outcome);
        assertEquals(Outcome.VOTE, admission(NONE).decide(fresh(), emptyAcks).outcome);
        assertEquals(Outcome.VOTE, admission(NONE).decide(fresh(), evidence().seed(seed1).seed(seed2).exhausted().build()).outcome);
        assertEquals(Outcome.FIRST_CMS, new StartupAdmission(NONE, self, true, true, false).decide(fresh(), evidence().build()).outcome);
    }

    @Test
    public void testFreshNoneWaitsForEverySeed()
    {
        // one seed's empty acknowledgement doesn't end the round while another seed hasn't answered
        Evidence oneEmptyAck = evidence().seed(seed1).seed(seed2).answered(seed1).build();
        assertEquals(Outcome.WAIT, admission(NONE).decide(fresh(), oneEmptyAck).outcome);
        Evidence secondAnswers = evidence().seed(seed1).seed(seed2).answered(seed1).answered(seed2).state(seed2, ring60()).build();
        assertRefused(Refusal.FRESH_INTO_GOSSIP_RING, admission(NONE).decide(fresh(), secondAnswers));
    }

    @Test
    public void testFreshUpgradingAlone()
    {
        Decision decision = admission(UPGRADING).decide(fresh(), evidence().seed(seed1).answered(seed1).build());
        assertRefused(Refusal.FRESH_UPGRADING_CLUSTER, decision);
        assertContains(decision, "start a new cluster in NONE, or in HCD_2");
        assertRefused(Refusal.FRESH_UPGRADING_CLUSTER, new StartupAdmission(UPGRADING, self, true, true, false).decide(fresh(), evidence().build()));
    }

    @Test
    public void testFreshSourceModeAlone()
    {
        Evidence emptyAck = evidence().seed(seed1).answered(seed1).build();
        Evidence exhausted = evidence().seed(seed1).answered(seed1).exhausted().build();
        for (StorageCompatibilityMode mode : SOURCE_MODES)
        {
            StartupAdmission seed = new StartupAdmission(mode, self, true, false, false);
            assertEquals(Outcome.GOSSIP_FOUND, seed.decide(fresh(), emptyAck).outcome);
            assertEquals(Outcome.WAIT, seed.decide(fresh(), evidence().seed(seed1).build()).outcome);
            assertEquals(Outcome.GOSSIP_FOUND, seed.decide(fresh(), evidence().build()).outcome);
            assertEquals(Outcome.GOSSIP_FOUND, new StartupAdmission(mode, self, true, true, false).decide(fresh(), evidence().build()).outcome);

            assertEquals(Outcome.WAIT, admission(mode).decide(fresh(), emptyAck).outcome);
            Decision decision = admission(mode).decide(fresh(), exhausted);
            assertRefused(Refusal.NO_SEEDS, decision);
            assertContains(decision, "Unable to contact any seeds");
        }
    }

    @Test
    public void testFreshNextToUnknown()
    {
        EndpointState noVersions = ring(null, MessagingService.VERSION_DS_30, "6.0.0");
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ HCD_2, NONE })
        {
            assertEquals(Outcome.WAIT, admission(mode).decide(fresh(), evidence().seed(seed1).answered(seed1).state(seed1, noVersions).build()).outcome);
            Decision decision = admission(mode).decide(fresh(), evidence().seed(seed1).answered(seed1).state(seed1, noVersions).exhausted().build());
            assertRefused(Refusal.UNKNOWN_EVIDENCE, decision);
            assertContains(decision, seed1.toString());
        }
    }

    @Test
    public void testOwnStateIgnored()
    {
        Evidence ownOldState = evidence().seed(seed1).answered(seed1).state(self, cms(5)).state(peer, withHostId(cms(5), LOCAL_HOST_ID)).build();
        assertEquals(Outcome.UPGRADE, admission(NONE).decide(booted(HCD_2), ownOldState).outcome);
        Evidence ownStored = evidence().seed(seed1).answered(seed1).stored(new StoredPeer(peer, LOCAL_HOST_ID, "5.0.4")).build();
        assertEquals(Outcome.UPGRADE, admission(NONE).decide(booted(HCD_2), ownStored).outcome);
    }

    @Test
    public void testDsePeersRefusedInEveryMode()
    {
        StorageCompatibilityMode[] modes = { HCD_1, HCD_2, CASSANDRA_4, CASSANDRA_5, CASSANDRA_6, UPGRADING, NONE, DSE_6_8 };
        for (EndpointState dse : new EndpointState[]{ dse6(), dse51(), dse6WithDseState() })
        {
            for (StorageCompatibilityMode mode : modes)
            {
                assertDseRefused(admission(mode).decide(fresh(), evidence().state(seed1, dse).build()));
                assertDseRefused(admission(mode).decide(fresh(), evidence().state(seed1, ring50()).state(peer, dse).build()));
            }
            for (StorageCompatibilityMode mode : SOURCE_MODES)
                assertDseRefused(admission(mode).decide(booted(null), evidence().state(seed1, ring50()).state(peer, dse).build()));
            for (StorageCompatibilityMode mode : TARGET_MODES)
                assertDseRefused(admission(mode).decide(booted(HCD_2), evidence().state(seed1, ring60()).state(peer, dse).build()));
            // a node in a DSE mode runs next to them
            assertEquals(Outcome.UPGRADE, admission(DSE_6_8).decide(booted(null), evidence().state(seed1, ring60()).state(peer, dse).build()).outcome);
        }
    }

    /**
     * DataStax 5.0 nodes in a DSE mode: in DSE_6_8 with DSE's gossip state, or without it
     * (-Dcassandra.storage_compatibility_mode.dse_version=none), and in DSE_5_1. Refused in every mode.
     */
    @Test
    public void testDataStax50NodesInADseModeRefusedInEveryMode()
    {
        EndpointState[] inDseMode = { withDseState(ring(DIGEST, DseCompat.NET_VERSION_PUBLISHED, "5.0.10.0"), "6.8.1"),
                                      ring(DIGEST, DseCompat.NET_VERSION_PUBLISHED, "5.0.10.0"),
                                      withDseState(ring(DIGEST, MessagingService.VERSION_DS_22, "5.0.10.0"), "5.1.51") };
        StorageCompatibilityMode[] modes = { HCD_1, HCD_2, CASSANDRA_4, CASSANDRA_5, CASSANDRA_6, UPGRADING, NONE, DSE_6_8 };
        for (EndpointState dataStax50 : inDseMode)
        {
            for (StorageCompatibilityMode mode : modes)
                assertDseRefused(admission(mode).decide(fresh(), evidence().state(seed1, ring50()).state(peer, dataStax50).build()));
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ HCD_2, HCD_1, CASSANDRA_5, CASSANDRA_4, DSE_6_8 })
                assertDseRefused(admission(mode).decide(booted(null), evidence().state(seed1, ring50()).state(peer, dataStax50).build()));
            for (StorageCompatibilityMode mode : TARGET_MODES)
            {
                assertDseRefused(admission(mode).decide(booted(HCD_2), evidence().state(seed1, ring60()).state(peer, dataStax50).build()));
                Decision decision = admission(mode).decide(booted(DSE_6_8), evidence().state(seed1, ring60()).state(peer, dataStax50).build());
                assertDseRefused(decision);
                assertContains(decision, "Finish the upgrade from DSE on HCD 2.0 (DataStax 5.0), then upgrade to this release");
            }
        }
        // 12 from Apache Cassandra 4.x, or from Apache Cassandra 5.0 in CASSANDRA_4, is no DSE mode
        for (String apache : new String[]{ "4.0.11", "5.0.9" })
            assertRefused(Refusal.OLDER_PEERS, admission(NONE).decide(booted(HCD_2), evidence().state(seed1, ring60())
                                                                                              .state(peer, ring(DIGEST, MessagingService.VERSION_40, apache))
                                                                                              .build()));
    }

    /**
     * Nodes of this release in a DSE 6 mode gossip 12, with or without DSE's gossip state, or the DSE version they sent
     * their DSE peers at a drain, and those in DSE_5_1 their own version with DSE's state: a node that upgrades from a DSE mode starts next to them in UPGRADING and NONE, as
     * they are of this release, and a node in a DSE mode too. A node of another source, and a new node, doesn't.
     */
    @Test
    public void testNodesInADseModeOfThisRelease()
    {
        EndpointState[] inDseMode = { dseMode6(), withDseState(dseMode6(), "6.8.1"), ring(DIGEST, DseCompat.DSE_681_VERSION, "6.0.0.0"),
                                      withDseState(ring60(), "5.1.51") };
        for (EndpointState dseMode : inDseMode)
        {
            Evidence seen = evidence().state(seed1, ring60()).state(peer, dseMode).build();
            for (StorageCompatibilityMode mode : TARGET_MODES)
            {
                Decision decision = admission(mode).decide(booted(DSE_6_8), seen);
                assertEquals(decision.toString(), Outcome.UPGRADE, decision.outcome);
                assertTrue(decision.skippedOlderPeers.isEmpty());
                assertDseRefused(admission(mode).decide(booted(HCD_2), seen));
            }
            assertEquals(Outcome.UPGRADE, admission(DSE_6_8).decide(booted(null), seen).outcome);
            assertDseRefused(admission(HCD_2).decide(booted(null), seen));
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ HCD_2, UPGRADING, NONE, DSE_6_8 })
                assertDseRefused(admission(mode).decide(fresh(), seen));
        }
    }

    @Test
    public void testDseNodesNextToANodeThatUpgradesFromADseMode()
    {
        for (StorageCompatibilityMode mode : TARGET_MODES)
        {
            Decision decision = admission(mode).decide(booted(DSE_6_8), evidence().state(seed1, dseMode6()).state(peer, dse6()).build());
            assertRefused(Refusal.DSE_PEERS, decision);
            assertContains(decision, "Upgrade them to this release in storage_compatibility_mode DSE_6_8 first");
            assertContains(decision, "start it again in UPGRADING");
            assertFalse(decision.message, decision.message.contains(seed1.toString()));
        }
    }

    /**
     * The node a replacement replaces is not the replacement, at the same address or another, starting or resuming,
     * also when the resumed start doesn't name the replaced address again. A resumed bootstrap or replacement, or a node
     * that saved its host id before its bootstrap completed, starts next to DSE nodes, or nodes in a DSE mode, in no
     * mode, as a new node.
     */
    @Test
    public void testReplacementOfADseNode()
    {
        UUID dseHostId = UUID.randomUUID();
        EndpointState dseAtSelf = withHostId(dse6(), dseHostId);
        assertDseRefused(admission(HCD_2).decide(fresh(), evidence().state(seed1, ring50()).state(self, dseAtSelf).build()));
        LocalState resumingSameAddress = new LocalState(LocalLog.NONE, dseHostId, true, null, self, null);
        assertDseRefused(admission(HCD_2).decide(resumingSameAddress, evidence().state(seed1, ring50()).state(self, dseAtSelf).build()));
        LocalState resumedWithoutTheAddress = new LocalState(LocalLog.NONE, dseHostId, true, null, null, null);
        assertDseRefused(admission(HCD_2).decide(resumedWithoutTheAddress, evidence().state(seed1, ring50()).state(self, dseAtSelf).build()));
        LocalState resumingOtherAddress = new LocalState(LocalLog.NONE, dseHostId, true, null, peer, null);
        assertDseRefused(admission(HCD_2).decide(resumingOtherAddress, evidence().state(seed1, ring50()).state(peer, withHostId(dse6(), dseHostId)).build()));
        assertDseRefused(admission(DSE_6_8).decide(resumingOtherAddress, evidence().state(seed1, ring50()).state(peer, withHostId(dse6(), dseHostId)).build()));
        assertContains(admission(DSE_6_8).decide(fresh(), evidence().state(seed1, dseMode6()).build()),
                       "no node joins or is replaced until every node runs this release and the cluster metadata service is " +
                       "initialized (nodetool cms initialize)");
        assertDseRefused(admission(DSE_6_8).decide(new LocalState(LocalLog.NONE, LOCAL_HOST_ID, true, null),
                                                   evidence().state(seed1, ring60()).state(peer, dse6()).build()));
        LocalState resumingFromADseMode = new LocalState(LocalLog.NONE, LOCAL_HOST_ID, true, DSE_6_8, peer, null);
        assertDseRefused(admission(UPGRADING).decide(resumingFromADseMode, evidence().state(seed1, ring60()).state(seed2, dseMode6()).build()));
        LocalState notCompleted = new LocalState(LocalLog.NONE, LOCAL_HOST_ID, false, false, DSE_6_8, null, null);
        assertDseRefused(admission(DSE_6_8).decide(notCompleted, evidence().state(seed1, ring60()).state(peer, dse6()).build()));
        assertDseRefused(admission(UPGRADING).decide(notCompleted, evidence().state(seed1, ring60()).state(seed2, dseMode6()).build()));
        // a restart: the node's own state at its address
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(new LocalState(LocalLog.NONE, dseHostId, false, null),
                                                              evidence().state(seed1, ring50()).state(self, dseAtSelf).build()).outcome);
    }

    @Test
    public void testStoredDsePeerRefused()
    {
        StoredPeer dse = new StoredPeer(peer, UUID.randomUUID(), "4.0.0.6865");
        Decision decision = admission(HCD_2).decide(booted(null), evidence().state(seed1, ring50()).stored(dse).build());
        assertDseRefused(decision);
        assertTrue(decision.fromStoredPeers);
        assertContains(decision, peer + " (release 4.0.0.6865, host id " + dse.hostId + ", stored)");
        assertContains(decision, "nodetool assassinate <address> on a live node whose nodetool gossipinfo shows its host id for that address");
        assertContains(decision, "if none shows the address, remove the stale row on this node: run that command on this node on the release it upgrades from");
        // with a DSE node in gossip too, the refusal doesn't wait for more answers
        decision = admission(HCD_2).decide(booted(null), evidence().state(seed1, ring50()).state(peer, dse6()).stored(dse).build());
        assertDseRefused(decision);
        assertFalse(decision.fromStoredPeers);
        assertFalse(decision.message, decision.message.contains("nodetool assassinate"));

        // a gossip state with the same host id that shows a version, or a removal, supersedes the stored row
        Evidence superseded = evidence().state(seed1, ring50()).state(peer, withHostId(ring50(), dse.hostId)).stored(dse).build();
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(booted(null), superseded).outcome);
        EndpointState versionless = without(withHostId(ring50(), dse.hostId), ApplicationState.NET_VERSION, ApplicationState.RELEASE_VERSION, ApplicationState.SCHEMA);
        EndpointState removed = withStatus(withGeneration(versionless, 1), vvf.removedNonlocal(dse.hostId, 0L));
        Evidence gone = evidence().state(seed1, ring50()).state(peer, removed).stored(dse).build();
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(booted(null), gone).outcome);
        // one without a version, as the shadow round can return for a node that is down, doesn't, nor one with only the
        // 12 that a node in a DSE 6 mode gossips too
        assertDseRefused(admission(HCD_2).decide(booted(null), evidence().state(seed1, ring50()).state(peer, versionless).stored(dse).build()));
        EndpointState at12 = without(withHostId(ring(DIGEST, DseCompat.NET_VERSION_PUBLISHED, "5.0.10.0"), dse.hostId), ApplicationState.RELEASE_VERSION);
        assertDseRefused(admission(HCD_2).decide(booted(null), evidence().state(seed1, ring50()).state(peer, at12).stored(dse).build()));
        // nor the state nodetool assassinate gives the address on a node that doesn't know the host id
        Token token = DatabaseDescriptor.getPartitioner().getRandomToken();
        EndpointState assassinated = withStatus(new EndpointState(new HeartBeatState(1, 9999)), vvf.left(Collections.singleton(token), 0L));
        assertDseRefused(admission(HCD_2).decide(booted(null), evidence().state(seed1, ring50()).state(peer, assassinated).stored(dse).build()));
    }

    /** The DSE state of an earlier generation at the old address of a node that now runs another release elsewhere. */
    @Test
    public void testOldAddressOfAnUpgradedDseNode()
    {
        UUID hostId = UUID.randomUUID();
        EndpointState oldAddress = withStatus(withHostId(dse6(), hostId), vvf.shutdown(true));
        EndpointState newAddress = withGeneration(withHostId(ring50(), hostId), 2);
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(booted(null), evidence().state(peer, oldAddress).state(seed2, newAddress).build()).outcome);
        // the DSE state of a later generation, or a new address that doesn't show its release, still counts
        assertDseRefused(admission(HCD_2).decide(booted(null), evidence().state(peer, withGeneration(oldAddress, 3)).state(seed2, newAddress).build()));
        EndpointState versionless = without(newAddress, ApplicationState.NET_VERSION, ApplicationState.RELEASE_VERSION);
        assertDseRefused(admission(HCD_2).decide(booted(null), evidence().state(peer, oldAddress).state(seed2, withGeneration(versionless, 2)).build()));
    }

    /** A refusal on stored rows alone waits for every peer's answer, or for the retry to run out, before it is final. */
    @Test
    public void testRefusalOnAStoredDseRowWaits()
    {
        StoredPeer dse = new StoredPeer(peer, UUID.randomUUID(), "4.0.0.6865");
        StartupAdmission admission = admission(HCD_2);
        assertFalse(Admission.isDecided(admission, booted(HCD_2), evidence().seed(seed1).stored(dse).build(), false));
        assertFalse(Admission.isDecided(admission, booted(HCD_2), evidence().seed(seed1).answered(seed1).state(seed1, ring50()).stored(dse).build(), false));
        // the peer answers with the version it now runs
        Evidence upgraded = evidence().seed(seed1).answered(seed1).state(seed1, ring50()).state(peer, withHostId(ring50(), dse.hostId)).stored(dse).build();
        assertTrue(Admission.isDecided(admission, booted(HCD_2), upgraded, false));
        assertEquals(Outcome.UPGRADE, admission.decide(booted(HCD_2), upgraded).outcome);
        // nothing supersedes the row once every peer answered, or the retry ran out
        Evidence unresolved = evidence().seed(seed1).answered(seed1).state(seed1, ring50()).stored(dse).build();
        assertTrue(Admission.isDecided(admission, booted(HCD_2), unresolved, true));
        Evidence exhausted = evidence().seed(seed1).answered(seed1).state(seed1, ring50()).stored(dse).exhausted().build();
        assertTrue(Admission.isDecided(admission, booted(HCD_2), exhausted, false));
        assertDseRefused(admission.decide(booted(HCD_2), exhausted));
    }

    @Test
    public void testDsePeerThatLeftIgnored()
    {
        EndpointState left = withStatus(dse6(), vvf.left(Collections.singleton(token()), 0L));
        assertEquals(Outcome.UPGRADE, admission(HCD_2).decide(booted(null), evidence().state(seed1, ring50()).state(peer, left).build()).outcome);
    }

    /** A node that upgrades from DSE can't go back to it after a start outside the DSE modes. */
    @Test
    public void testRefusalTextsOfADseSource()
    {
        Decision decision = admission(NONE).decide(booted(DSE_6_8), evidence().state(seed1, dseMode6()).state(peer, ring(DIGEST, MessagingService.VERSION_40, "4.0.11")).build());
        assertRefused(Refusal.OLDER_PEERS, decision);
        assertContains(decision, "Start it, for this start only, with -D");
        assertFalse(decision.message, decision.message.contains("mode of the release the cluster upgrades from"));

        decision = admission(HCD_2).checkLocal(booted(DSE_6_8));
        assertRefused(Refusal.OTHER_SOURCE_MODE, decision);
        assertContains(decision, "This node upgrades from DSE_6_8; start it in UPGRADING or NONE");

        StoredPeer stored = new StoredPeer(peer, UUID.randomUUID(), "4.0.0.6865");
        decision = admission(UPGRADING).decide(booted(DSE_6_8), evidence().state(seed1, ring60()).stored(stored).build());
        assertRefused(Refusal.DSE_PEERS, decision);
        assertContains(decision, "removed with nodetool assassinate <address> on a live node");
        assertFalse(decision.message, decision.message.contains("on the release it upgrades from"));
    }

    @Test
    public void testClassify()
    {
        assertEquals(PeerKind.GOSSIP_MODE, StartupAdmission.classify(ring50()));
        assertEquals(PeerKind.GOSSIP_MODE, StartupAdmission.classify(ring60()));
        assertEquals(PeerKind.GOSSIP_MODE, StartupAdmission.classify(ring(null, MessagingService.VERSION_50, "5.0.4")));
        assertEquals(PeerKind.GOSSIP_MODE, StartupAdmission.classify(ring(UUID.randomUUID(), MessagingService.VERSION_DS_22, "5.0.4")));
        assertEquals(PeerKind.CMS, StartupAdmission.classify(cms(2)));
        assertEquals(PeerKind.INITIALIZING, StartupAdmission.classify(cms(1)));
        assertEquals(PeerKind.APACHE_GOSSIP_MODE, StartupAdmission.classify(apache60()));
        assertEquals(PeerKind.APACHE_GOSSIP_MODE, StartupAdmission.classify(ring(new UUID(0, Epoch.UPGRADE_GOSSIP.getEpoch()), MessagingService.VERSION_40, "6.0-alpha3")));
        assertEquals(PeerKind.APACHE_GOSSIP_MODE, StartupAdmission.classify(ring(new UUID(0, Epoch.UPGRADE_GOSSIP.getEpoch()), null, "6.0-alpha3")));
        assertEquals(PeerKind.UNKNOWN, StartupAdmission.classify(ring(new UUID(0, Epoch.UPGRADE_GOSSIP.getEpoch()), MessagingService.VERSION_DS_30, "6.0.0")));
        assertEquals(PeerKind.UNKNOWN, StartupAdmission.classify(ring(DIGEST, MessagingService.VERSION_60, "6.0-alpha3")));
        assertEquals(PeerKind.UNKNOWN, StartupAdmission.classify(ring(new UUID(0, 0), MessagingService.VERSION_DS_30, "6.0.0")));
        assertEquals(PeerKind.UNKNOWN, StartupAdmission.classify(ring(UUID.randomUUID(), MessagingService.VERSION_DS_30, "6.0.0")));
    }

    private static StartupAdmission admission(StorageCompatibilityMode mode)
    {
        return new StartupAdmission(mode, self, false, false, false);
    }

    private static LocalState local(LocalLog log, UUID hostId, StorageCompatibilityMode sourceMode)
    {
        return new LocalState(log, hostId, false, sourceMode);
    }

    private static LocalState booted(StorageCompatibilityMode sourceMode)
    {
        return local(LocalLog.NONE, LOCAL_HOST_ID, sourceMode);
    }

    private static LocalState fresh()
    {
        return local(LocalLog.NONE, null, null);
    }

    private static EndpointState ring50()
    {
        return ring(DIGEST, MessagingService.VERSION_DS_22, "5.0.4");
    }

    private static EndpointState ring60()
    {
        return ring60(UUID.randomUUID());
    }

    private static EndpointState ring60(UUID hostId)
    {
        return withHostId(ring(DIGEST, MessagingService.VERSION_DS_30, "6.0.0"), hostId);
    }

    private static EndpointState cms(long epoch)
    {
        return ring(new UUID(0, epoch), MessagingService.VERSION_DS_30, "6.0.0");
    }

    private static EndpointState apache60()
    {
        return ring(new UUID(0, Epoch.UPGRADE_GOSSIP.getEpoch()), MessagingService.VERSION_60, "6.0-alpha3");
    }

    /** A DSE 6.8.65 node, at its own messaging version. */
    private static EndpointState dse6()
    {
        return ring(DIGEST, DseCompat.DSE_681_VERSION, "4.0.0.6865");
    }

    /** A DSE 6.8.65 node whose release and messaging version haven't arrived yet, only DSE's gossip state. */
    private static EndpointState dse6WithDseState()
    {
        return withDseState(without(dse6(), ApplicationState.RELEASE_VERSION, ApplicationState.NET_VERSION), "6.8.65");
    }

    /** A node of this release in a DSE 6 mode, without DSE's gossip state. */
    private static EndpointState dseMode6()
    {
        return ring(DIGEST, DseCompat.NET_VERSION_PUBLISHED, "6.0.0.0");
    }

    private static EndpointState withDseState(EndpointState state, String dseVersion)
    {
        state.addApplicationState(ApplicationState.X_11_PADDING, VersionedValue.unsafeMakeVersionedValue("{\"dse_version\":\"" + dseVersion + "\"}", 1));
        return state;
    }

    /** A DSE 5.1.51 node, at the messaging version of 3.0.14. */
    private static EndpointState dse51()
    {
        return ring(DIGEST, MessagingService.VERSION_3014, "3.11.3.5151");
    }

    private static EndpointState ring(UUID schemaVersion, Integer messagingVersion, String releaseVersion)
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 0));
        state.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(UUID.randomUUID()));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.normal(Collections.singleton(token())));
        state.addApplicationState(ApplicationState.TOKENS, vvf.tokens(Collections.singleton(token())));
        state.addApplicationState(ApplicationState.RELEASE_VERSION, vvf.releaseVersion(releaseVersion));
        if (schemaVersion != null)
            state.addApplicationState(ApplicationState.SCHEMA, vvf.schema(schemaVersion));
        if (messagingVersion != null)
            state.addApplicationState(ApplicationState.NET_VERSION, vvf.networkVersion(messagingVersion));
        return state;
    }

    private static EndpointState withHostId(EndpointState state, UUID hostId)
    {
        state.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(hostId));
        return state;
    }

    private static EndpointState without(EndpointState state, ApplicationState... missing)
    {
        EndpointState copy = new EndpointState(new HeartBeatState(1, 0));
        Set<ApplicationState> skipped = EnumSet.copyOf(Arrays.asList(missing));
        for (Map.Entry<ApplicationState, VersionedValue> entry : state.states())
        {
            if (!skipped.contains(entry.getKey()))
                copy.addApplicationState(entry.getKey(), entry.getValue());
        }
        return copy;
    }

    private static EndpointState withGeneration(EndpointState state, int generation)
    {
        EndpointState copy = new EndpointState(new HeartBeatState(generation, 0));
        for (Map.Entry<ApplicationState, VersionedValue> entry : state.states())
            copy.addApplicationState(entry.getKey(), entry.getValue());
        return copy;
    }

    private static EndpointState withStatus(EndpointState state, VersionedValue status)
    {
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, status);
        return state;
    }

    private static Token token()
    {
        return DatabaseDescriptor.getPartitioner().getRandomToken();
    }

    private static void assertRefused(Refusal refusal, Decision decision)
    {
        assertEquals(decision.toString(), Outcome.REFUSED, decision.outcome);
        assertEquals(decision.toString(), refusal, decision.refusal);
    }

    private static void assertDseRefused(Decision decision)
    {
        assertRefused(Refusal.DSE_PEERS, decision);
        assertContains(decision, "DSE nodes, or nodes in a DSE storage_compatibility_mode, are in the cluster");
    }

    private static void assertContains(Decision decision, String text)
    {
        assertTrue(decision.message, decision.message.contains(text));
    }

    private static EvidenceBuilder evidence()
    {
        return new EvidenceBuilder();
    }

    private static class EvidenceBuilder
    {
        private final Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        private final Set<InetAddressAndPort> seeds = new HashSet<>();
        private final Set<InetAddressAndPort> answered = new HashSet<>();
        private final Set<InetAddressAndPort> cmsAnswers = new HashSet<>();
        private final List<StoredPeer> stored = new ArrayList<>();
        private boolean exhausted;

        EvidenceBuilder state(InetAddressAndPort endpoint, EndpointState state)
        {
            states.put(endpoint, state);
            return this;
        }

        EvidenceBuilder seed(InetAddressAndPort seed)
        {
            seeds.add(seed);
            return this;
        }

        EvidenceBuilder answered(InetAddressAndPort seed)
        {
            answered.add(seed);
            return this;
        }

        EvidenceBuilder cmsAnswer(InetAddressAndPort endpoint)
        {
            cmsAnswers.add(endpoint);
            return this;
        }

        EvidenceBuilder stored(StoredPeer peer)
        {
            stored.add(peer);
            return this;
        }

        EvidenceBuilder exhausted()
        {
            exhausted = true;
            return this;
        }

        Evidence build()
        {
            return new Evidence(states, seeds, answered, cmsAnswers, stored, exhausted);
        }
    }
}
