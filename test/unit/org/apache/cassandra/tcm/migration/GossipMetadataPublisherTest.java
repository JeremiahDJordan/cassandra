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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.listeners.ChangeListener;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.ownership.DataPlacement;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.ReplicaGroups;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.Future;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class GossipMetadataPublisherTest
{
    private static VersionedValue.VersionedValueFactory vvf;
    private static InetAddressAndPort peer1;
    private static InetAddressAndPort peer2;
    private static InetAddressAndPort peer3;

    private final Map<InetAddressAndPort, EndpointState> states = new ConcurrentHashMap<>();
    private final AtomicBoolean fenced = new AtomicBoolean();
    private final AtomicInteger derivations = new AtomicInteger();
    private final CountingListener listener = new CountingListener();
    private LocalLog log;
    private GossipMetadataPublisher publisher;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        vvf = new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
        peer1 = InetAddressAndPort.getByName("127.0.0.2");
        peer2 = InetAddressAndPort.getByName("127.0.0.3");
        peer3 = InetAddressAndPort.getByName("127.0.0.4");
    }

    @Before
    public void setUp()
    {
        states.put(peer1, normalState(new UUID(0, 1), 10));
        states.put(peer2, normalState(new UUID(0, 2), 20));

        log = LocalLog.logSpec()
                      .withInitialState(new ClusterMetadata(DatabaseDescriptor.getPartitioner()).forceEpoch(Epoch.UPGRADE_STARTUP))
                      .withListener(listener)
                      .createLog();
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      MetadataSnapshots.NO_OP,
                                                                      log,
                                                                      new AtomicLongBackedProcessor(log, true),
                                                                      Commit.Replicator.NO_OP,
                                                                      false));
        log.readyUnchecked();
        log.unsafeSetCommittedFromGossip(GossipHelper.fromEndpointStates(states, DatabaseDescriptor.getPartitioner(), DistributedSchema.empty()));
        listener.reset();
        publisher = new GossipMetadataPublisher(() -> log, () -> {
            derivations.incrementAndGet();
            return states;
        }, endpoint -> false, fenced::get);
    }

    @After
    public void tearDown() throws Exception
    {
        listener.release.countDown();
        publisher.shutdownAndWait(1, TimeUnit.MINUTES);
    }

    @Test
    public void testListenersCalledOncePerPublication()
    {
        states.put(peer3, normalState(new UUID(0, 3), 30));
        ClusterMetadata published = publisher.runBlocking(p -> p.publish(null, () -> {}));

        assertSame(published, ClusterMetadata.current());
        assertEquals(Epoch.UPGRADE_GOSSIP, published.epoch);
        assertTrue(published.directory.allAddresses().contains(peer3));
        assertEquals(1, listener.preCommits.get());
        assertEquals(1, listener.postCommits.get());

        // nothing changed: nothing is published
        assertSame(published, publisher.runBlocking(p -> p.publish(null, () -> {})));
        assertEquals(1, listener.postCommits.get());
    }

    @Test
    public void testUnchangedPartsKept()
    {
        ClusterMetadata before = ClusterMetadata.current();
        states.put(peer1, normalState(new UUID(0, 1), 10, MessagingService.VERSION_DS_22));
        ClusterMetadata published = publisher.runBlocking(p -> p.publish(null, () -> {}));

        assertNotSame(before.directory, published.directory);
        assertSame(before.tokenMap, published.tokenMap);
        assertSame(before.placements(), published.placements());
        assertSame(before.schema, published.schema);
    }

    @Test
    public void testSettledPlacementsFollowMoveTarget()
    {
        // every node replicates every range, so only the settled placements show where the node moves to
        states.put(peer3, normalState(new UUID(0, 3), 30));
        KeyspaceMetadata keyspace = KeyspaceMetadata.create("ks", KeyspaceParams.simple(3));
        publisher.runBlocking(p -> p.publish(new DistributedSchema(Keyspaces.of(keyspace)), () -> {}));
        for (long target : new long[]{ 21, 25 })
        {
            EndpointState moving = normalState(new UUID(0, 2), 20);
            moving.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.moving(token(target)));
            states.put(peer2, moving);
            ClusterMetadata published = publisher.runBlocking(p -> p.publish(null, () -> {}));
            DataPlacements settled = published.placementsAllSettledForNode(published.directory.peerId(peer1));
            assertTrue(settled.get(keyspace.params.replication).reads.ranges.stream().anyMatch(range -> range.right.equals(token(target))));
        }
    }

    @Test
    public void testPlacementsAfterAddressChange()
    {
        KeyspaceMetadata keyspace = KeyspaceMetadata.create("ks", KeyspaceParams.simple(2));
        publisher.runBlocking(p -> p.publish(new DistributedSchema(Keyspaces.of(keyspace)), () -> {}));
        assertReplicas(keyspace, peer1, peer2);

        states.put(peer3, states.remove(peer2));
        publisher.runBlocking(p -> p.publish(null, () -> {}));
        assertReplicas(keyspace, peer1, peer3);
    }

    /** The old rack no longer counts even while gossip still has the replaced node's state. */
    @Test
    public void testPlacementsAfterReplacementInOtherRack() throws Exception
    {
        InetAddressAndPort replacement = InetAddressAndPort.getByName("127.0.0.5");
        states.put(peer2, normalState(new UUID(0, 2), 20, "rack2", 1));
        states.put(peer3, normalState(new UUID(0, 3), 30, "rack3", 1));
        KeyspaceMetadata keyspace = KeyspaceMetadata.create("ks", KeyspaceParams.nts("dc1", 3));
        publisher.runBlocking(p -> p.publish(new DistributedSchema(Keyspaces.of(keyspace)), () -> {}));
        assertReplicas(keyspace, peer1, peer2, peer3);

        states.put(replacement, normalState(new UUID(0, 4), 30, "rack2", 2));
        publisher.runBlocking(p -> p.publish(null, () -> {}));
        assertReplicas(keyspace, peer1, peer2, replacement);

        states.remove(peer3);
        publisher.runBlocking(p -> p.publish(null, () -> {}));
        assertReplicas(keyspace, peer1, peer2, replacement);
    }

    private static void assertReplicas(KeyspaceMetadata keyspace, InetAddressAndPort... replicas)
    {
        DataPlacement placement = ClusterMetadata.current().placement(keyspace.params.replication);
        Set<InetAddressAndPort> expected = Set.of(replicas);
        for (ReplicaGroups groups : List.of(placement.reads, placement.writes))
        {
            assertFalse(groups.ranges.isEmpty());
            groups.endpoints.forEach(endpoints -> assertEquals(expected, endpoints.get().endpoints()));
        }
    }

    @Test
    public void testHostIdOnlyChangePublished()
    {
        ClusterMetadata before = ClusterMetadata.current();
        UUID replacement = new UUID(0, 0);
        states.put(peer1, normalState(replacement, 10));
        ClusterMetadata published = publisher.runBlocking(p -> p.publish(null, () -> {}));

        assertEquals(before.directory.peerId(peer1), published.directory.peerId(peer1));
        assertEquals(replacement, published.directory.hostId(published.directory.peerId(peer1)));
    }

    @Test
    public void testBeforePublish()
    {
        // runs once the derivation changed the metadata, before the listeners and the new metadata
        ClusterMetadata before = ClusterMetadata.current();
        AtomicInteger calls = new AtomicInteger();
        states.put(peer3, normalState(new UUID(0, 3), 30));
        ClusterMetadata published = publisher.runBlocking(p -> p.publish(null, () -> {
            calls.incrementAndGet();
            assertSame(before, ClusterMetadata.current());
            assertEquals(0, listener.preCommits.get());
        }));
        assertEquals(1, calls.get());
        assertEquals(1, listener.postCommits.get());

        publisher.runBlocking(p -> p.publish(null, calls::incrementAndGet));
        assertEquals(1, calls.get());

        // a failure publishes nothing
        states.remove(peer3);
        try
        {
            publisher.runBlocking(p -> p.publish(null, () -> {
                throw new IllegalStateException("write failed");
            }));
            fail("Expected the publication to fail");
        }
        catch (IllegalStateException e)
        {
            assertEquals("write failed", e.getMessage());
        }
        assertSame(published, ClusterMetadata.current());
        assertEquals(1, listener.preCommits.get());
    }

    @Test
    public void testGossipChangesCoalesce() throws Exception
    {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        publisher.submit(p -> {
            held.countDown();
            await(release);
            return null;
        });
        assertTrue(held.await(1, TimeUnit.MINUTES));

        states.put(peer3, normalState(new UUID(0, 3), 30));
        publisher.gossipChanged();
        states.remove(peer2);
        publisher.gossipChanged();
        publisher.gossipChanged();
        release.countDown();
        publisher.runBlocking(p -> null);

        assertEquals(1, derivations.get());
        assertEquals(1, listener.postCommits.get());
        assertTrue(ClusterMetadata.current().directory.allAddresses().contains(peer3));
        assertFalse(ClusterMetadata.current().directory.allAddresses().contains(peer2));
    }

    @Test
    public void testGossipStageNotBlockedByPublication() throws Exception
    {
        // a publication whose listener waits for the gossip stage, as the schema listener does for the gossip task
        // lock, while the gossip stage reports a change
        listener.onPostCommit = () -> {
            Future<?> gossipTask = Stage.GOSSIP.submit(publisher::gossipChanged);
            try
            {
                gossipTask.get(1, TimeUnit.MINUTES);
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        };
        states.put(peer3, normalState(new UUID(0, 3), 30));
        publisher.runBlocking(p -> p.publish(null, () -> {}));
        assertEquals(1, listener.postCommits.get());
    }

    @Test
    public void testNoWaitingOnGossipStageOrPublisher() throws Exception
    {
        Future<?> fromGossipStage = Stage.GOSSIP.submit(() -> publisher.runBlocking(p -> null));
        assertRefused(fromGossipStage);
        assertRefused(publisher.submit(p -> p.runBlocking(q -> null)));
    }

    @Test
    public void testFencedTaskFailsFast()
    {
        fenced.set(true);
        try
        {
            publisher.runBlocking(p -> {
                p.checkFence();
                return p.publish(null, () -> {});
            });
            fail("Expected the task to be fenced");
        }
        catch (GossipMetadataPublisher.FencedException e)
        {
            // expected
        }
        assertEquals(0, listener.postCommits.get());
    }

    @Test
    public void testFreezeDefersPublication()
    {
        publisher.runBlocking(p -> {
            p.freeze();
            return null;
        });
        states.put(peer3, normalState(new UUID(0, 3), 30));
        publisher.gossipChanged();
        publisher.runBlocking(p -> null);
        assertEquals(0, listener.postCommits.get());

        states.remove(peer2);
        publisher.runBlocking(p -> {
            p.unfreeze();
            return null;
        });
        publisher.runBlocking(p -> null);

        assertEquals(1, listener.postCommits.get());
        assertTrue(ClusterMetadata.current().directory.allAddresses().contains(peer3));
        assertFalse(ClusterMetadata.current().directory.allAddresses().contains(peer2));
    }

    @Test
    public void testNoPublicationOnceLogEnactsAnEpoch() throws Exception
    {
        // a publication in progress when the log enacts its first entry: the entry waits for it
        CountDownLatch inPublication = new CountDownLatch(1);
        listener.onPostCommit = () -> {
            inPublication.countDown();
            await(listener.release);
        };
        states.put(peer3, normalState(new UUID(0, 3), 30));
        Future<ClusterMetadata> publication = publisher.submit(p -> p.publish(null, () -> {}));
        assertTrue(inPublication.await(1, TimeUnit.MINUTES));

        Thread initialization = new Thread(() -> log.unsafeBootstrapForTesting(FBUtilities.getBroadcastAddressAndPort()));
        initialization.start();
        initialization.join(TimeUnit.SECONDS.toMillis(1));
        assertTrue(ClusterMetadata.current().epoch.is(Epoch.UPGRADE_GOSSIP));
        listener.onPostCommit = () -> {};
        listener.release.countDown();
        assertTrue(publication.get(1, TimeUnit.MINUTES).directory.allAddresses().contains(peer3));
        initialization.join(TimeUnit.MINUTES.toMillis(1));
        assertTrue(ClusterMetadata.current().epoch.is(Epoch.FIRST));

        int notified = listener.postCommits.get();
        states.remove(peer2);
        assertNull(publisher.runBlocking(p -> p.publish(null, () -> fail("Nothing is published after the first epoch"))));
        publisher.gossipChanged();
        publisher.runBlocking(p -> null);
        assertEquals(notified, listener.postCommits.get());
        assertTrue(ClusterMetadata.current().directory.allAddresses().contains(peer2));
    }

    private static void assertRefused(Future<?> future) throws Exception
    {
        try
        {
            future.get(1, TimeUnit.MINUTES);
            fail("Expected the wait to be refused");
        }
        catch (ExecutionException e)
        {
            assertTrue(e.getCause().toString(), e.getCause() instanceof IllegalStateException);
        }
    }

    private static void await(CountDownLatch latch)
    {
        try
        {
            assertTrue(latch.await(1, TimeUnit.MINUTES));
        }
        catch (InterruptedException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static EndpointState normalState(UUID hostId, long token)
    {
        return normalState(hostId, token, MessagingService.current_version);
    }

    private static Token token(long token)
    {
        return DatabaseDescriptor.getPartitioner().getToken(ByteBufferUtil.bytes(token));
    }

    private static EndpointState normalState(UUID hostId, long token, int messagingVersion)
    {
        return normalState(hostId, token, messagingVersion, "rack1", 1);
    }

    private static EndpointState normalState(UUID hostId, long token, String rack, int generation)
    {
        return normalState(hostId, token, MessagingService.current_version, rack, generation);
    }

    private static EndpointState normalState(UUID hostId, long token, int messagingVersion, String rack, int generation)
    {
        EndpointState state = new EndpointState(new HeartBeatState(generation, 0));
        Token t = token(token);
        state.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(hostId));
        state.addApplicationState(ApplicationState.DC, vvf.datacenter("dc1"));
        state.addApplicationState(ApplicationState.RACK, vvf.rack(rack));
        state.addApplicationState(ApplicationState.RELEASE_VERSION, vvf.releaseVersion());
        state.addApplicationState(ApplicationState.NET_VERSION, vvf.networkVersion(messagingVersion));
        state.addApplicationState(ApplicationState.TOKENS, vvf.tokens(Collections.singleton(t)));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.normal(Collections.singleton(t)));
        return state;
    }

    private static class CountingListener implements ChangeListener
    {
        final AtomicInteger preCommits = new AtomicInteger();
        final AtomicInteger postCommits = new AtomicInteger();
        final CountDownLatch release = new CountDownLatch(1);
        volatile Runnable onPostCommit = () -> {};

        void reset()
        {
            preCommits.set(0);
            postCommits.set(0);
        }

        @Override
        public void notifyPreCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
        {
            if (next.epoch.is(Epoch.UPGRADE_GOSSIP))
                preCommits.incrementAndGet();
        }

        @Override
        public void notifyPostCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
        {
            if (next.epoch.is(Epoch.UPGRADE_GOSSIP))
            {
                postCommits.incrementAndGet();
                onPostCommit.run();
            }
        }

        @Override
        public boolean followsGossipMode()
        {
            return true;
        }
    }
}
