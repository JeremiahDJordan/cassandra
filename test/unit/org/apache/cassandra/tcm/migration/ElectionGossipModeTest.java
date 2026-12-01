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

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.service.StorageServiceGossipModeHostIdTest;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.listeners.ChangeListener;
import org.apache.cassandra.tcm.listeners.UpgradeMigrationListener;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.log.LogState;
import org.apache.cassandra.tcm.log.SystemKeyspaceStorage;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.ownership.TokenMap;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The metadata service election as seen by a node in gossip mode, from a joined node and from a node outside the
 * directory.
 */
public class ElectionGossipModeTest
{
    private static final UUID LOCAL_HOST_ID = UUID.randomUUID();
    private static final StorageCompatibilityMode MODE = DatabaseDescriptor.getStorageCompatibilityMode();
    private static InetAddressAndPort member;
    private static InetAddressAndPort nonMember;
    private static InetAddressAndPort left;

    private final List<Message<?>> sent = new CopyOnWriteArrayList<>();
    private Map<InetAddressAndPort, EndpointState> states;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
        member = InetAddressAndPort.getByName("127.0.0.2");
        nonMember = InetAddressAndPort.getByName("127.0.0.3");
        left = InetAddressAndPort.getByName("127.0.0.4");
    }

    @Before
    public void setUp()
    {
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        EndpointState leftState = StorageServiceGossipModeHostIdTest.gossipState(left, UUID.randomUUID());
        VersionedValue.VersionedValueFactory vvf = new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
        leftState.addApplicationState(ApplicationState.STATUS_WITH_PORT,
                                      vvf.left(Collections.singleton(DatabaseDescriptor.getPartitioner().getRandomToken()), Gossiper.computeExpireTime()));
        states = ImmutableMap.of(local, StorageServiceGossipModeHostIdTest.gossipState(local, LOCAL_HOST_ID),
                                 member, StorageServiceGossipModeHostIdTest.gossipState(member, UUID.randomUUID()),
                                 left, leftState);
        StorageServiceGossipModeHostIdTest.setGossipModeMetadataFromStates(states);
        assertEquals(NodeState.LEFT, ClusterMetadata.current().directory.peerState(left));
        MessagingService.instance().outboundSink.add((message, to, type) -> {
            sent.add(message);
            return false;
        });
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    @After
    @SuppressWarnings("unchecked")
    public void tearDown() throws Exception
    {
        MessagingService.instance().outboundSink.clear();
        Field initiator = Election.class.getDeclaredField("initiator");
        initiator.setAccessible(true);
        ((AtomicReference<CMSInitializationRequest.Initiator>) initiator.get(Election.instance)).set(null);
        SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
        GossipMetadataPublisher.instance.runBlocking(publisher -> {
            publisher.unfreeze();
            return null;
        });
        DatabaseDescriptor.setStorageCompatibilityMode(MODE);
        Admission.resetForTesting();
    }

    @Test
    public void testPrepareFromMember() throws Exception
    {
        CMSInitializationRequest.Initiator initiator = prepare(member);
        assertEquals(initiator, Election.instance.initiator());
        assertTrue(Election.instance.isMigrating());
        assertEquals(1, sent.size());
        assertEquals(Verb.TCM_INIT_MIG_RSP, sent.get(0).verb());
    }

    @Test
    public void testPrepareFromNonMemberRefused() throws Exception
    {
        prepare(nonMember);
        assertNull(Election.instance.initiator());
        assertEquals(1, sent.size());
        assertEquals(Verb.FAILURE_RSP, sent.get(0).verb());

        // a joined node can still initiate
        CMSInitializationRequest.Initiator initiator = prepare(member);
        assertEquals(initiator, Election.instance.initiator());
    }

    @Test
    public void testPrepareFromLeftNodeRefused() throws Exception
    {
        prepare(left);
        assertNull(Election.instance.initiator());
        assertEquals(1, sent.size());
        assertEquals(Verb.FAILURE_RSP, sent.get(0).verb());
    }

    @Test
    public void testPrepareFromFreshNodeAtJoinedAddressRefused() throws Exception
    {
        // a node started with no data at the address of a joined node
        prepare(member, new ClusterMetadata(DatabaseDescriptor.getPartitioner()).directory);
        assertNull(Election.instance.initiator());

        // a replacement at the same address, with another host id
        Directory replacement = new Directory().withNonUpgradedNode(new NodeAddresses(member), new Location("dc1", "rack1"),
                                                                    NodeVersion.CURRENT, NodeState.JOINED, UUID.randomUUID());
        prepare(member, replacement);
        assertNull(Election.instance.initiator());
        assertEquals(2, sent.size());
        sent.forEach(message -> assertEquals(Verb.FAILURE_RSP, message.verb()));
    }

    @Test
    public void testPrepareMatchesWithOtherNodeIds() throws Exception
    {
        // the same nodes, each with another node id, at another epoch
        ClusterMetadata metadata = ClusterMetadata.current();
        List<NodeId> ids = new ArrayList<>(metadata.directory.peerIds());
        Collections.rotate(ids, 1);
        Directory directory = new Directory().withLastModified(Epoch.create(3));
        TokenMap tokenMap = new TokenMap(DatabaseDescriptor.getPartitioner()).withLastModified(Epoch.create(3));
        for (NodeId id : ids)
        {
            directory = directory.withNonUpgradedNode(metadata.directory.getNodeAddresses(id),
                                                      metadata.directory.location(id),
                                                      metadata.directory.version(id),
                                                      metadata.directory.peerState(id),
                                                      metadata.directory.hostId(id));
            tokenMap = tokenMap.assignTokens(directory.peerId(metadata.directory.endpoint(id)), metadata.tokenMap.tokens(id));
        }
        for (NodeId id : ids)
            assertFalse(id.equals(directory.peerId(metadata.directory.endpoint(id))));
        assertTrue(prepareMatches(directory, tokenMap));
    }

    @Test
    public void testPrepareMatchesWithoutLeftNode() throws Exception
    {
        // the initiator's gossip no longer has the node that left
        Map<InetAddressAndPort, EndpointState> withoutLeft = new HashMap<>(states);
        withoutLeft.remove(left);
        ClusterMetadata initiator = GossipHelper.fromEndpointStates(withoutLeft, DatabaseDescriptor.getPartitioner(), DistributedSchema.empty());
        assertNull(initiator.directory.peerId(left));
        assertTrue(prepareMatches(initiator.directory, initiator.tokenMap));
    }

    @Test
    public void testPrepareMismatchOnTokens() throws Exception
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId id = metadata.directory.peerId(member);
        TokenMap tokenMap = metadata.tokenMap.unassignTokens(id)
                                             .assignTokens(id, Collections.singleton(DatabaseDescriptor.getPartitioner().getRandomToken()));
        assertFalse(prepareMatches(metadata.directory, tokenMap));
    }

    @Test
    public void testPrepareMismatchOnNodeOnlyInitiatorHas() throws Exception
    {
        Map<InetAddressAndPort, EndpointState> withOther = new HashMap<>(states);
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.5");
        withOther.put(other, StorageServiceGossipModeHostIdTest.gossipState(other, UUID.randomUUID()));
        try
        {
            ClusterMetadata initiator = GossipHelper.fromEndpointStates(withOther, DatabaseDescriptor.getPartitioner(), DistributedSchema.empty());
            assertFalse(prepareMatches(initiator.directory, initiator.tokenMap));
        }
        finally
        {
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(other));
        }
    }

    @Test
    public void testNotificationFromNonMemberIgnored() throws Exception
    {
        CMSInitializationRequest.Initiator initiator = prepare(member);
        sent.clear();
        ClusterMetadata initialized = ClusterMetadata.current().forceEpoch(Epoch.create(5));
        for (InetAddressAndPort from : new InetAddressAndPort[]{ nonMember, left })
        {
            Message<LogState> notification = Message.builder(Verb.TCM_NOTIFY_REQ, new LogState(initialized, ImmutableList.of())).from(from).build();
            new LogState.LogNotifyHandler(ClusterMetadataService.instance().log()).doVerb(notification);
            assertFalse(ClusterMetadataService.instance().log().highestPending().isPresent());
            assertEquals(ClusterMetadataService.State.GOSSIP, ClusterMetadataService.state());
            assertEquals(initiator, Election.instance.initiator());
        }
        assertEquals(2, sent.size());
        sent.forEach(message -> assertEquals(Verb.FAILURE_RSP, message.verb()));
    }

    @Test
    public void testMigrationCompleteOnceInitializationEnacted() throws Exception
    {
        prepare(member);
        new LogState.LogNotifyHandler(ClusterMetadataService.instance().log()).doVerb(Message.builder(Verb.TCM_NOTIFY_REQ, LogState.EMPTY).from(member).build());
        assertTrue(Election.instance.isMigrating());

        // PRE_INITIALIZE_CMS, then INITIALIZE_CMS
        ClusterMetadata gossip = ClusterMetadata.current();
        ClusterMetadata preInitialized = gossip.forceEpoch(Epoch.FIRST);
        UpgradeMigrationListener listener = new UpgradeMigrationListener();
        listener.notifyPostCommit(gossip, preInitialized, false);
        assertTrue(Election.instance.isMigrating());
        listener.notifyPostCommit(preInitialized, gossip.forceEpoch(Epoch.FIRST.nextEpoch()), false);
        assertFalse(Election.instance.isMigrating());
    }

    @Test
    public void testPrepareRefusedOutsideNone() throws Exception
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_2, StorageCompatibilityMode.UPGRADING })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertRefused(mode.name());
        }
    }

    @Test
    public void testPrepareRefusedAfterStartWithOlderPeers() throws Exception
    {
        setSkippedOlderPeers(ImmutableList.of("/127.0.0.7:7012"));
        assertRefused("override");
    }

    @Test
    public void testPrepareRefusedWhileRingChanges() throws Exception
    {
        try
        {
            addBootstrappingPeer();
            assertRefused("bootstrap");
        }
        finally
        {
            removeBootstrappingPeer();
        }
    }

    @Test
    public void testInitiatorRefusals() throws Exception
    {
        Election.checkCanInitialize(ClusterMetadata.current(), Collections.emptySet());

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        assertThatThrownBy(() -> Election.checkCanInitialize(ClusterMetadata.current(), Collections.emptySet()))
            .hasMessageContaining("storage_compatibility_mode is UPGRADING");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);

        setSkippedOlderPeers(ImmutableList.of("/127.0.0.7:7012"));
        assertThatThrownBy(() -> Election.checkCanInitialize(ClusterMetadata.current(), Collections.emptySet()))
            .hasMessageContaining("cassandra.skip_older_peers_check");
        Admission.resetForTesting();

        try
        {
            addBootstrappingPeer();
            assertThatThrownBy(() -> Election.checkCanInitialize(ClusterMetadata.current(), Collections.emptySet()))
                .hasMessageContaining("127.0.0.6:7012 BOOTSTRAPPING");
        }
        finally
        {
            removeBootstrappingPeer();
        }

        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.realMarkAlive(member, Gossiper.instance.getEndpointStateForEndpoint(member)));
        try
        {
            assertThatThrownBy(() -> Election.checkCanInitialize(ClusterMetadata.current(), Collections.singleton(member)))
                .hasMessageContaining("ignored node " + member + " is alive");
        }
        finally
        {
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.markDead(member, Gossiper.instance.getEndpointStateForEndpoint(member)));
        }
    }

    @Test
    public void testPrepareFencesAfterQueuedTasks() throws Exception
    {
        CountDownLatch release = new CountDownLatch(1);
        Future<Object> held = GossipMetadataPublisher.instance.submit(publisher -> {
            Uninterruptibles.awaitUninterruptibly(release);
            publisher.checkFence();
            return null;
        });
        CMSInitializationRequest request = new CMSInitializationRequest(new CMSInitializationRequest.Initiator(member, UUID.randomUUID()),
                                                                        ClusterMetadata.current().directory,
                                                                        ClusterMetadata.current().tokenMap,
                                                                        SchemaKeyspace.calculateSchemaDigest());
        Future<Object> after;
        try
        {
            Election.instance.prepareHandler.doVerb(Message.builder(Verb.TCM_INIT_MIG_REQ, request).from(member).build());
            after = GossipMetadataPublisher.instance.submit(publisher -> {
                publisher.checkFence();
                return null;
            });
            // the task queued before the prepare isn't fenced, the one queued after it is
            assertFalse(Election.instance.isMigrating());
            assertTrue(sent.isEmpty());
        }
        finally
        {
            release.countDown();
        }
        held.get();
        assertThatThrownBy(after::get).hasCauseInstanceOf(GossipMetadataPublisher.FencedException.class);
        assertEquals(request.initiator, Election.instance.initiator());
        assertTrue(isFrozen());
        assertEquals(1, sent.size());
        assertTrue(((CMSInitializationResponse) sent.get(0).payload).metadataMatches);
    }

    @Test
    public void testAbortUnfreezesAndDerives() throws Exception
    {
        CMSInitializationRequest.Initiator initiator = prepare(member);
        assertThawedWithChangeFromFence(initiator, () -> {
            Election.instance.abortHandler.doVerb(Message.builder(Verb.TCM_ABORT_MIG, initiator).from(member).build());
            return null;
        });
    }

    @Test
    public void testAbortInitializationUnfreezesAndDerives() throws Exception
    {
        CMSInitializationRequest.Initiator initiator = prepare(member);
        assertThawedWithChangeFromFence(initiator, () -> {
            Election.instance.abortInitialization(member.getHostAddressAndPort());
            return null;
        });
        // the abort is sent to the other nodes that haven't left
        assertTrue(sent.stream().anyMatch(message -> message.verb() == Verb.TCM_ABORT_MIG));
    }

    /**
     * While fenced, a gossip change of the member's rack isn't published; once the abort runs, the fence is cleared,
     * the publisher is unfrozen and the change is published.
     */
    private void assertThawedWithChangeFromFence(CMSInitializationRequest.Initiator initiator, Callable<Void> abort) throws Exception
    {
        assertEquals(initiator, Election.instance.initiator());
        assertTrue(isFrozen());
        VersionedValue.VersionedValueFactory vvf = new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
        EndpointState memberState = Gossiper.instance.getEndpointStateForEndpoint(member);
        String rack = memberState.getApplicationState(ApplicationState.RACK).value;
        try
        {
            Gossiper.runInGossipStageBlocking(() -> memberState.addApplicationState(ApplicationState.RACK, vvf.rack("rack2")));
            GossipMetadataPublisher.instance.gossipChanged();
            awaitPublisher();
            NodeId id = ClusterMetadata.current().directory.peerId(member);
            assertEquals("rack1", ClusterMetadata.current().directory.location(id).rack);

            sent.clear();
            abort.call();
            awaitPublisher();
            awaitPublisher();
            assertNull(Election.instance.initiator());
            assertFalse(isFrozen());
            id = ClusterMetadata.current().directory.peerId(member);
            assertEquals("rack2", ClusterMetadata.current().directory.location(id).rack);
        }
        finally
        {
            Gossiper.runInGossipStageBlocking(() -> memberState.addApplicationState(ApplicationState.RACK, vvf.rack(rack)));
        }
    }

    @Test
    public void testAbortBeforeQueuedPrepare() throws Exception
    {
        CountDownLatch release = new CountDownLatch(1);
        Future<Object> held = GossipMetadataPublisher.instance.submit(publisher -> {
            Uninterruptibles.awaitUninterruptibly(release);
            return null;
        });
        CMSInitializationRequest request = new CMSInitializationRequest(new CMSInitializationRequest.Initiator(member, UUID.randomUUID()),
                                                                        ClusterMetadata.current().directory,
                                                                        ClusterMetadata.current().tokenMap,
                                                                        SchemaKeyspace.calculateSchemaDigest());
        try
        {
            Election.instance.prepareHandler.doVerb(Message.builder(Verb.TCM_INIT_MIG_REQ, request).from(member).build());
            // the initiator gave up waiting for the answer and sent its abort
            Election.instance.abortHandler.doVerb(Message.builder(Verb.TCM_ABORT_MIG, request.initiator).from(member).build());
        }
        finally
        {
            release.countDown();
        }
        held.get();
        awaitPublisher();
        awaitPublisher();
        assertNull(Election.instance.initiator());
        assertFalse(isFrozen());
    }

    @Test
    public void testExpiredPrepareDropped() throws Exception
    {
        CountDownLatch release = new CountDownLatch(1);
        Future<Object> held = GossipMetadataPublisher.instance.submit(publisher -> {
            Uninterruptibles.awaitUninterruptibly(release);
            return null;
        });
        CMSInitializationRequest request = new CMSInitializationRequest(new CMSInitializationRequest.Initiator(member, UUID.randomUUID()),
                                                                        ClusterMetadata.current().directory,
                                                                        ClusterMetadata.current().tokenMap,
                                                                        SchemaKeyspace.calculateSchemaDigest());
        try
        {
            Election.instance.prepareHandler.doVerb(Message.builder(Verb.TCM_INIT_MIG_REQ, request).from(member)
                                                           .withExpiresAt(Clock.Global.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1)).build());
            Thread.sleep(10);
        }
        finally
        {
            release.countDown();
        }
        held.get();
        awaitPublisher();
        assertNull(Election.instance.initiator());
        assertFalse(isFrozen());
        assertTrue(sent.isEmpty());
    }

    @Test
    public void testLaterAttemptOfSameInitiator() throws Exception
    {
        CMSInitializationRequest.Initiator first = new CMSInitializationRequest.Initiator(member, nextTimeUUID().asUUID());
        CMSInitializationRequest.Initiator second = new CMSInitializationRequest.Initiator(member, nextTimeUUID().asUUID());
        prepare(first);
        assertEquals(first, Election.instance.initiator());
        // the second attempt's prepare arrives before the first attempt's abort
        sent.clear();
        prepare(second);
        assertEquals(second, Election.instance.initiator());
        assertEquals(Verb.TCM_INIT_MIG_RSP, sent.get(0).verb());
        Election.instance.abortHandler.doVerb(Message.builder(Verb.TCM_ABORT_MIG, first).from(member).build());
        awaitPublisher();
        assertEquals(second, Election.instance.initiator());
        // an earlier attempt, or another node's, is still refused
        sent.clear();
        prepare(first);
        assertEquals(second, Election.instance.initiator());
        assertEquals(Verb.FAILURE_RSP, sent.get(0).verb());
    }

    @Test
    public void testRingChangeBeforeTheFence() throws Exception
    {
        markDead(member);
        CountDownLatch release = new CountDownLatch(1);
        Future<Object> held = GossipMetadataPublisher.instance.submit(publisher -> {
            Uninterruptibles.awaitUninterruptibly(release);
            return null;
        });
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread initiating = new Thread(() -> {
            try
            {
                Election.instance.initializeFromGossip(Collections.emptySet());
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        });
        try
        {
            initiating.start();
            // its first checks passed, it waits for its fence task
            Util.spinAssertEquals(true, () -> Arrays.stream(initiating.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("runBlocking")));
            addBootstrappingPeer();
        }
        finally
        {
            release.countDown();
        }
        try
        {
            held.get();
            initiating.join();
            assertThat(failure.get()).hasMessageContaining("Can't initialize the metadata service while nodes join, leave or move: [/127.0.0.6:7012 BOOTSTRAPPING]");
            // refused before its fence: nothing to prepare or abort
            assertThat(sent).isEmpty();
            assertNull(Election.instance.initiator());
            assertFalse(isFrozen());
        }
        finally
        {
            removeBootstrappingPeer();
        }
    }

    @Test
    public void testDownNodeWithOlderSchema() throws Exception
    {
        gossipSchemaDigest();
        Gossiper.instance.getEndpointStateForEndpoint(member).addApplicationState(ApplicationState.SCHEMA,
                                                                                  new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner()).schema(UUID.randomUUID()));
        markDead(member);
        assertThatThrownBy(() -> Election.instance.initializeFromGossip(Collections.emptySet()))
        .hasMessageContaining("Did not get response from [" + member + ']');
    }

    @Test
    public void testRefusalFromTheFenceTask() throws Exception
    {
        gossipSchemaDigest();
        markDead(member);
        // another node's attempt fenced this node after this node's first checks would have passed
        CMSInitializationRequest.Initiator other = prepare(member);
        AtomicReference<Throwable> uncaught = new AtomicReference<>();
        setPublisherUncaughtExceptionHandler((thread, t) -> uncaught.set(t));
        try
        {
            assertThatThrownBy(() -> Election.instance.initializeFromGossip(Collections.emptySet()))
            .hasMessageContaining("Migration already initiated by " + other);
            // the caller gets the failure, which isn't reported as uncaught
            assertNull(uncaught.get());
        }
        finally
        {
            setPublisherUncaughtExceptionHandler(null);
        }
        assertEquals(other, Election.instance.initiator());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFailureAfterFirstEntryStoredIsNotAnAbort() throws Exception
    {
        ClusterMetadataService service = ClusterMetadataService.instance();
        ClusterMetadata gossip = ClusterMetadata.current();
        SystemKeyspaceStorage storage = new SystemKeyspaceStorage(() -> MetadataSnapshots.NO_OP);
        storage.truncate();
        LocalLog log = LocalLog.logSpec()
                               .sync()
                               .withInitialState(new ClusterMetadata(DatabaseDescriptor.getPartitioner()).forceEpoch(Epoch.UPGRADE_STARTUP))
                               .withStorage(storage)
                               .createLog();
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(), MetadataSnapshots.NO_OP,
                                                                      log, new AtomicLongBackedProcessor(log, true),
                                                                      Commit.Replicator.NO_OP, false));
        try
        {
            log.readyUnchecked();
            log.unsafeSetCommittedFromGossip(gossip);
            // the first entry is stored, then enacting it fails, which the log swallows
            log.addListener(new ChangeListener()
            {
                @Override
                public void notifyPreCommit(ClusterMetadata previous, ClusterMetadata next, boolean fromSnapshot)
                {
                    if (next.epoch.is(Epoch.FIRST))
                        throw new IllegalStateException("enacting the first entry failed");
                }
            });
            CMSInitializationRequest.Initiator self = new CMSInitializationRequest.Initiator(FBUtilities.getBroadcastAddressAndPort(), UUID.randomUUID());
            Field initiator = Election.class.getDeclaredField("initiator");
            initiator.setAccessible(true);
            ((AtomicReference<CMSInitializationRequest.Initiator>) initiator.get(Election.instance)).set(self);
            Method finish = Election.class.getDeclaredMethod("finish", CMSInitializationRequest.Initiator.class, Set.class, Runnable.class);
            finish.setAccessible(true);
            AtomicBoolean aborted = new AtomicBoolean();
            assertThatThrownBy(() -> finish.invoke(Election.instance, self, Collections.emptySet(), (Runnable) () -> aborted.set(true)))
            .cause().hasMessageContaining("stopped between its two metadata log entries");
            assertEquals(Epoch.FIRST, storage.getPersistedLogState().latestEpoch());
            assertEquals(Epoch.UPGRADE_GOSSIP, log.metadata().epoch);
            assertFalse(aborted.get());
            assertTrue(Election.instance.isMigrating());
        }
        finally
        {
            storage.truncate();
            ClusterMetadataService.unsetInstance();
            ClusterMetadataService.setInstance(service);
        }
    }

    // as a node gossips its version, the digest of its schema tables
    private static void gossipSchemaDigest()
    {
        ClusterMetadata current = ClusterMetadata.current();
        DistributedSchema schema = DistributedSchema.fromSystemTables(current.schema.getKeyspaces(), SchemaKeyspace.calculateSchemaDigest());
        ClusterMetadataService.instance().log().unsafeSetCommittedFromGossip(GossipMetadataPublisher.derive(current, schema, Gossiper.instance.getEndpointStates()));
    }

    private static void markDead(InetAddressAndPort endpoint)
    {
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.markDead(endpoint, Gossiper.instance.getEndpointStateForEndpoint(endpoint)));
    }

    @Test
    public void testFirstEpochAloneNotFetched() throws Exception
    {
        assertEquals(ClusterMetadataService.State.GOSSIP, ClusterMetadataService.state());
        Future<ClusterMetadata> fetched = ClusterMetadataService.instance().fetchLogFromPeerAsync(member, Epoch.FIRST);
        assertTrue(fetched.isDone());
        assertEquals(ClusterMetadata.current(), ClusterMetadataService.instance().fetchLogFromPeerOrCMS(member, Epoch.FIRST));
        assertEquals(ClusterMetadata.current(), ClusterMetadataService.instance().fetchLogFromCMS(Epoch.FIRST));
        Message<NoPayload> stamped = Message.builder(Verb.ECHO_REQ, NoPayload.noPayload).from(member).withEpoch(Epoch.FIRST).build();
        assertFalse(ClusterMetadataService.instance().maybeFetchLogFromPeerOrCMSAsync(MessagingService.instance(), stamped, () -> {}));
        assertTrue(sent.isEmpty());
        assertEquals(ClusterMetadataService.State.GOSSIP, ClusterMetadataService.state());
    }

    /**
     * Whether a prepare from the member, carrying the given directory and token map as the initiator's and the local
     * schema digest, gets a response saying the metadata matches.
     */
    private boolean prepareMatches(Directory directory, TokenMap tokenMap) throws Exception
    {
        CMSInitializationRequest request = new CMSInitializationRequest(new CMSInitializationRequest.Initiator(member, UUID.randomUUID()),
                                                                        directory,
                                                                        tokenMap,
                                                                        SchemaKeyspace.calculateSchemaDigest());
        Election.instance.prepareHandler.doVerb(Message.builder(Verb.TCM_INIT_MIG_REQ, request).from(member).build());
        awaitPublisher();
        assertEquals(1, sent.size());
        assertEquals(Verb.TCM_INIT_MIG_RSP, sent.get(0).verb());
        return ((CMSInitializationResponse) sent.get(0).payload).metadataMatches;
    }

    private static CMSInitializationRequest.Initiator prepare(InetAddressAndPort from) throws Exception
    {
        return prepare(from, ClusterMetadata.current().directory);
    }

    private static void prepare(CMSInitializationRequest.Initiator attempt) throws Exception
    {
        CMSInitializationRequest request = new CMSInitializationRequest(attempt, ClusterMetadata.current().directory, ClusterMetadata.current().tokenMap, UUID.randomUUID());
        Election.instance.prepareHandler.doVerb(Message.builder(Verb.TCM_INIT_MIG_REQ, request).from(attempt.endpoint).build());
        awaitPublisher();
    }

    /**
     * Sends a prepare from the given endpoint carrying the given directory as the initiator's.
     */
    private static CMSInitializationRequest.Initiator prepare(InetAddressAndPort from, Directory directory) throws Exception
    {
        CMSInitializationRequest request = new CMSInitializationRequest(new CMSInitializationRequest.Initiator(from, UUID.randomUUID()),
                                                                        directory,
                                                                        ClusterMetadata.current().tokenMap,
                                                                        UUID.randomUUID());
        Election.instance.prepareHandler.doVerb(Message.builder(Verb.TCM_INIT_MIG_REQ, request).from(from).build());
        awaitPublisher();
        return request.initiator;
    }

    private static void setPublisherUncaughtExceptionHandler(Thread.UncaughtExceptionHandler handler)
    {
        GossipMetadataPublisher.instance.runBlocking(publisher -> {
            Thread.currentThread().setUncaughtExceptionHandler(handler);
            return null;
        });
    }

    // the tasks queued before this call, a prepare's included, have run
    private static void awaitPublisher()
    {
        GossipMetadataPublisher.instance.runBlocking(publisher -> null);
    }

    private static boolean isFrozen()
    {
        return GossipMetadataPublisher.instance.runBlocking(GossipMetadataPublisher::isFrozen);
    }

    private void assertRefused(String reason) throws Exception
    {
        sent.clear();
        prepare(member);
        assertNull(reason, Election.instance.initiator());
        assertFalse(reason, isFrozen());
        assertEquals(reason, 1, sent.size());
        assertEquals(reason, Verb.FAILURE_RSP, sent.get(0).verb());
    }

    @SuppressWarnings("unchecked")
    private static void setSkippedOlderPeers(List<String> peers) throws Exception
    {
        Field field = Admission.class.getDeclaredField("skippedOlderPeers");
        field.setAccessible(true);
        field.set(null, peers);
    }

    // a peer whose gossip shows it bootstrapping
    private void addBootstrappingPeer() throws Exception
    {
        InetAddressAndPort joining = InetAddressAndPort.getByName("127.0.0.6");
        EndpointState joiningState = StorageServiceGossipModeHostIdTest.gossipState(joining, UUID.randomUUID());
        VersionedValue.VersionedValueFactory vvf = new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
        joiningState.addApplicationState(ApplicationState.STATUS_WITH_PORT,
                                         vvf.bootstrapping(Collections.singleton(DatabaseDescriptor.getPartitioner().getRandomToken())));
        Map<InetAddressAndPort, EndpointState> withJoining = new HashMap<>(states);
        withJoining.put(joining, joiningState);
        StorageServiceGossipModeHostIdTest.setGossipModeMetadataFromStates(withJoining);
        assertEquals(NodeState.BOOTSTRAPPING, ClusterMetadata.current().directory.peerState(joining));
    }

    private void removeBootstrappingPeer()
    {
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(InetAddressAndPort.getByNameUnchecked("127.0.0.6")));
        StorageServiceGossipModeHostIdTest.setGossipModeMetadataFromStates(states);
    }
}
