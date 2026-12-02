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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableSet;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.ReplicaLayout;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.service.IEndpointLifecycleSubscriber;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.listeners.ClientNotificationListener;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.transport.Event;
import org.apache.cassandra.transport.Server;
import org.apache.cassandra.utils.FBUtilities;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class GossipRingListenerTest
{
    private static final KeyspaceMetadata KEYSPACE = KeyspaceMetadata.create("ks", KeyspaceParams.simple(2));
    private static VersionedValue.VersionedValueFactory vvf;
    private static InetAddressAndPort peer1;
    private static InetAddressAndPort peer2;
    private static InetAddressAndPort peer3;
    private static InetAddressAndPort joiner;

    private final GossipRingListener listener = new GossipRingListener();
    private final List<String> events = Collections.synchronizedList(new ArrayList<>());
    private final IEndpointLifecycleSubscriber subscriber = new IEndpointLifecycleSubscriber()
    {
        public void onJoinCluster(InetAddressAndPort endpoint)
        {
            events.add("JOIN " + endpoint);
        }

        public void onLeaveCluster(InetAddressAndPort endpoint)
        {
            events.add("LEAVE " + endpoint);
        }

        public void onUp(InetAddressAndPort endpoint)
        {
            events.add("UP " + endpoint);
        }

        public void onDown(InetAddressAndPort endpoint) {}

        public void onMove(InetAddressAndPort endpoint)
        {
            events.add("MOVE " + endpoint);
        }
    };

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.daemonInitialization();
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServerNoRegister();
        vvf = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);
        peer1 = InetAddressAndPort.getByName("127.0.0.2");
        peer2 = InetAddressAndPort.getByName("127.0.0.3");
        peer3 = InetAddressAndPort.getByName("127.0.0.4");
        joiner = InetAddressAndPort.getByName("127.0.0.5");
    }

    @Before
    public void setUp()
    {
        Gossiper.runInGossipStageBlocking(() -> {
            for (InetAddressAndPort endpoint : new InetAddressAndPort[]{ peer1, peer2, peer3, joiner })
                Gossiper.instance.unsafeAnnulEndpoint(endpoint);
        });
        put(peer1, normal(1, new UUID(0, 1), 100));
        put(peer2, normal(1, new UUID(0, 2), 200));
        put(peer3, normal(1, new UUID(0, 3), 300));

        LocalLog log = LocalLog.logSpec()
                               .withInitialState(new ClusterMetadata(Murmur3Partitioner.instance).forceEpoch(Epoch.UPGRADE_STARTUP))
                               .withListener(new ClientNotificationListener())
                               .createLog();
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      MetadataSnapshots.NO_OP,
                                                                      log,
                                                                      new AtomicLongBackedProcessor(log, true),
                                                                      Commit.Replicator.NO_OP,
                                                                      false));
        log.readyUnchecked();
        ClusterMetadataService.instance().setFromGossip(GossipHelper.fromEndpointStates(Gossiper.instance.getEndpointStates(),
                                                                                        Murmur3Partitioner.instance,
                                                                                        new DistributedSchema(Keyspaces.of(KEYSPACE))));
        StorageService.instance.register(subscriber);
    }

    @After
    public void tearDown()
    {
        StorageService.instance.unregister(subscriber);
    }

    @Test
    public void testBootstrapFollowed()
    {
        put(joiner, withStatus(normal(1000, new UUID(0, 5), 150), vvf.bootstrapping(Collections.singleton(t(150)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertEquals(NodeState.BOOTSTRAPPING, ClusterMetadata.current().directory.peerState(joiner));
        // the joiner gains the range up to its token, which peer2 and peer3 replicate
        ReplicaLayout.ForTokenWrite layout = ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(150));
        assertEquals(Collections.singleton(joiner), layout.pending().endpoints());
        assertTrue(StorageService.instance.getJoiningNodesWithPort().contains(joiner.getHostAddressAndPort()));
        assertTrue("a joining node is a fat client until it joins", Gossiper.instance.isGossipOnlyMember(joiner));

        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(150)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(joiner));
        assertTrue(ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(150)).pending().isEmpty());
        assertEquals(Collections.singletonList("JOIN " + joiner), events);
        assertFalse(Gossiper.instance.isGossipOnlyMember(joiner));
    }

    @Test
    public void testJoinWithRpcReady()
    {
        put(joiner, withStatus(normal(1000, new UUID(0, 5), 150), vvf.bootstrapping(Collections.singleton(t(150)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        // the joiner's status and readiness arrive in one gossip update, before the derivation that adds it
        EndpointState ready = withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(150))));
        ready.addApplicationState(ApplicationState.RPC_READY, vvf.rpcReady(true));
        put(joiner, ready);
        Gossiper.runInGossipStageBlocking(() -> StorageService.instance.onChange(joiner, ApplicationState.RPC_READY, ready.getApplicationState(ApplicationState.RPC_READY)));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(joiner));
        assertEquals(Arrays.asList("JOIN " + joiner, "UP " + joiner), events);
    }

    @Test
    public void testJoinWithConcurrentRpcReadyTopologyFirst() throws Exception
    {
        assertEquals(Arrays.asList("NEW_NODE", "UP"), joinWithConcurrentRpcReady(true, false));
    }

    @Test
    public void testJoinWithConcurrentRpcReadyStatusFirst() throws Exception
    {
        assertEquals(Arrays.asList("UP", "NEW_NODE"), joinWithConcurrentRpcReady(false, false));
    }

    @Test
    public void testMetadataServiceJoinWithConcurrentRpcReadyTopologyFirst() throws Exception
    {
        assertEquals(Arrays.asList("NEW_NODE", "UP"), joinWithConcurrentRpcReady(true, true));
    }

    @Test
    public void testMetadataServiceJoinWithConcurrentRpcReadyStatusFirst() throws Exception
    {
        assertEquals(Arrays.asList("UP", "NEW_NODE"), joinWithConcurrentRpcReady(false, true));
    }

    /**
     * Notifies the clients of the joiner's join while gossip handles its readiness: both read the native transport's
     * record of the joiner before either updates it, then they update it in the given order. The join is published by
     * the gossip-mode publisher, or by the metadata service's listener.
     *
     * @return the events sent to the clients
     */
    private List<String> joinWithConcurrentRpcReady(boolean topologyFirst, boolean metadataService) throws Exception
    {
        EndpointState ready = normal(1000, new UUID(0, 5), 150);
        ready.addApplicationState(ApplicationState.RPC_READY, vvf.rpcReady(true));
        put(joiner, ready);
        Runnable publication = metadataService ? metadataServiceJoin() : () -> GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));

        InterleavedEvents records = new InterleavedEvents(topologyFirst);
        RecordingNotifier notifier = new RecordingNotifier(records);
        StorageService.instance.register(notifier);
        try
        {
            FutureTask<Void> rpcReady = start(() -> {
                await(records.publisherArrived);
                Gossiper.runInGossipStageBlocking(() -> {
                    records.gossipThread = Thread.currentThread();
                    StorageService.instance.onChange(joiner, ApplicationState.RPC_READY, ready.getApplicationState(ApplicationState.RPC_READY));
                });
            });
            publication.run();
            rpcReady.get(1, TimeUnit.MINUTES);
            return notifier.sent;
        }
        finally
        {
            StorageService.instance.unregister(notifier);
        }
    }

    @Test
    public void testMetadataServiceJoinWhileReadinessArrives() throws Exception
    {
        // the joiner becomes ready after the join's notification found it not ready, before that notification goes on
        CountDownLatch checked = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicReference<Thread> publisher = new AtomicReference<>();
        EndpointState state = new EndpointState(normal(1000, new UUID(0, 5), 150))
        {
            @Override
            public boolean isRpcReady()
            {
                boolean ready = super.isRpcReady();
                if (Thread.currentThread() == publisher.get() && !ready)
                {
                    checked.countDown();
                    await(resume);
                }
                return ready;
            }
        };
        put(joiner, state);
        Runnable join = metadataServiceJoin();
        RecordingNotifier notifier = new RecordingNotifier(null);
        StorageService.instance.register(notifier);
        try
        {
            FutureTask<Void> notification = start(() -> {
                publisher.set(Thread.currentThread());
                join.run();
            });
            await(checked);
            AtomicReference<Thread> gossip = new AtomicReference<>();
            FutureTask<Void> rpcReady = start(() -> Gossiper.runInGossipStageBlocking(() -> {
                gossip.set(Thread.currentThread());
                state.addApplicationState(ApplicationState.RPC_READY, vvf.rpcReady(true));
                StorageService.instance.onChange(joiner, ApplicationState.RPC_READY, state.getApplicationState(ApplicationState.RPC_READY));
            }));
            // until gossip has handled the readiness, or waits for the join's notification to go on
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            while (!rpcReady.isDone() && (gossip.get() == null || gossip.get().getState() != Thread.State.BLOCKED))
            {
                assertTrue(System.nanoTime() < deadline);
                Thread.sleep(10);
            }
            resume.countDown();
            notification.get(1, TimeUnit.MINUTES);
            rpcReady.get(1, TimeUnit.MINUTES);
            assertEquals(Arrays.asList("NEW_NODE", "UP"), notifier.sent);
        }
        finally
        {
            resume.countDown();
            StorageService.instance.unregister(notifier);
        }
    }

    @Test
    public void testJoinWhileReadinessIsLost() throws Exception
    {
        EndpointState state = normal(1000, new UUID(0, 5), 150);
        state.addApplicationState(ApplicationState.RPC_READY, vvf.rpcReady(true));
        put(joiner, state);
        // the publisher's UP for the join is held after its readiness check, until gossip has handled a readiness loss
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        RecordingNotifier notifier = new RecordingNotifier(null)
        {
            @Override
            protected InetAddressAndPort getNativeAddress(InetAddressAndPort endpoint)
            {
                if (Thread.currentThread().getName().contains("GossipMetadataPublisher") && sent.size() == 1)
                {
                    held.countDown();
                    await(resume);
                }
                return super.getNativeAddress(endpoint);
            }
        };
        StorageService.instance.register(notifier);
        try
        {
            FutureTask<Void> publication = start(() -> GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {})));
            await(held);
            Gossiper.runInGossipStageBlocking(() -> {
                state.addApplicationState(ApplicationState.RPC_READY, vvf.rpcReady(false));
                StorageService.instance.onChange(joiner, ApplicationState.RPC_READY, state.getApplicationState(ApplicationState.RPC_READY));
            });
            resume.countDown();
            publication.get(1, TimeUnit.MINUTES);
            assertEquals(Arrays.asList("NEW_NODE", "DOWN"), notifier.sent);
        }
        finally
        {
            resume.countDown();
            StorageService.instance.unregister(notifier);
        }
    }

    @Test
    public void testJoinAgainAfterUp() throws Exception
    {
        EndpointState state = normal(1000, new UUID(0, 5), 150);
        state.addApplicationState(ApplicationState.RPC_READY, vvf.rpcReady(true));
        put(joiner, state);
        RecordingNotifier notifier = new RecordingNotifier(null);
        notifier.onJoinCluster(joiner);
        notifier.onUp(joiner);
        notifier.onJoinCluster(joiner);
        assertEquals(Arrays.asList("NEW_NODE", "UP"), notifier.sent);
    }

    @Test
    public void testMoveAgainAfterStatusChange() throws Exception
    {
        EndpointState state = normal(1000, new UUID(0, 5), 150);
        state.addApplicationState(ApplicationState.RPC_READY, vvf.rpcReady(true));
        put(joiner, state);
        RecordingNotifier notifier = new RecordingNotifier(null);
        notifier.onJoinCluster(joiner);
        notifier.onMove(joiner);
        notifier.onDown(joiner);
        notifier.onUp(joiner);
        notifier.onMove(joiner);
        assertEquals(Arrays.asList("NEW_NODE", "MOVED_NODE", "DOWN", "UP", "MOVED_NODE"), notifier.sent);
    }

    @Test
    public void testLeaveCancelsPendingJoin() throws Exception
    {
        EndpointState state = normal(1000, new UUID(0, 5), 150);
        put(joiner, state);
        RecordingNotifier notifier = new RecordingNotifier(null);
        notifier.onJoinCluster(joiner);
        notifier.onLeaveCluster(joiner);
        state.addApplicationState(ApplicationState.RPC_READY, vvf.rpcReady(true));
        notifier.onUp(joiner);
        assertEquals(Arrays.asList("REMOVED_NODE", "UP"), notifier.sent);
    }

    @Test
    public void testSendFailureKeepsLaterEvents() throws Exception
    {
        EndpointState state = normal(1000, new UUID(0, 5), 150);
        put(joiner, state);
        RecordingNotifier notifier = new RecordingNotifier(null);
        notifier.failures = 1;
        notifier.onJoinCluster(joiner);
        state.addApplicationState(ApplicationState.RPC_READY, vvf.rpcReady(true));
        // one UP sends the pending NEW_NODE, which fails, then UP
        notifier.onUp(joiner);
        assertEquals(Arrays.asList("NEW_NODE", "UP"), notifier.sent);
    }

    /**
     * Derives the joiner's join from its gossip states, then returns the metadata service listener's notification of a
     * join of the joiner.
     */
    private Runnable metadataServiceJoin()
    {
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        ClusterMetadata current = ClusterMetadata.current().forceEpoch(Epoch.FIRST);
        NodeId id = current.directory.peerId(joiner);
        ClusterMetadata prev = current.transformer().with(current.directory.withNodeState(id, NodeState.REGISTERED)).build().metadata;
        ClusterMetadata next = prev.transformer().with(prev.directory.withNodeState(id, NodeState.JOINED)).build().metadata;
        return () -> new ClientNotificationListener().notifyPostCommit(prev, next, false);
    }

    /**
     * A native transport notifier that records the events it sends.
     */
    private static class RecordingNotifier extends Server.EventNotifier
    {
        final List<String> sent = Collections.synchronizedList(new ArrayList<>());
        // the number of sends to fail, after recording them
        volatile int failures;

        RecordingNotifier(@Nullable InterleavedEvents records) throws Exception
        {
            if (records != null)
            {
                Field latestEvents = Server.EventNotifier.class.getDeclaredField("latestEvents");
                latestEvents.setAccessible(true);
                latestEvents.set(this, records);
            }
            Method registerConnectionTracker = Server.EventNotifier.class.getDeclaredMethod("registerConnectionTracker", Server.ConnectionTracker.class);
            registerConnectionTracker.setAccessible(true);
            registerConnectionTracker.invoke(this, new Server.ConnectionTracker(() -> true)
            {
                @Override
                public void send(Event event)
                {
                    sent.add(event instanceof Event.TopologyChange ? ((Event.TopologyChange) event).change.name()
                                                                   : ((Event.StatusChange) event).status.name());
                    if (records != null)
                        records.sent();
                    if (failures > 0)
                    {
                        failures--;
                        throw new IllegalStateException("send failed");
                    }
                }
            });
        }

        @Override
        protected InetAddressAndPort getNativeAddress(InetAddressAndPort endpoint)
        {
            return InetAddressAndPort.getByAddressOverrideDefaults(endpoint.getAddress(), 9042);
        }
    }

    /**
     * Records of the events sent per endpoint, where the publisher of the join and the gossip stage both reach the
     * record before either updates it, then update it in the given order: a reader reads before it waits for the
     * other, and the second to update waits until the first has.
     */
    private static class InterleavedEvents extends ConcurrentHashMap<InetAddressAndPort, Object>
    {
        private final CountDownLatch publisherArrived = new CountDownLatch(1);
        private final CountDownLatch bothArrived = new CountDownLatch(2);
        private final CountDownLatch firstUpdated = new CountDownLatch(1);
        private final CountDownLatch bothUpdated = new CountDownLatch(2);
        private final Set<Thread> arrived = ConcurrentHashMap.newKeySet();
        private final Set<Thread> updated = ConcurrentHashMap.newKeySet();
        private final boolean publisherFirst;
        private volatile Thread gossipThread;

        private InterleavedEvents(boolean publisherFirst)
        {
            this.publisherFirst = publisherFirst;
        }

        @Override
        public Object get(Object endpoint)
        {
            if (updated.contains(Thread.currentThread()))
                await(bothUpdated);
            Object record = super.get(endpoint);
            arrive();
            return record;
        }

        @Override
        public Object put(InetAddressAndPort endpoint, Object record)
        {
            boolean first = !updated.contains(Thread.currentThread());
            if (first && !isFirst())
                await(firstUpdated);
            try
            {
                return super.put(endpoint, record);
            }
            finally
            {
                if (first)
                    updated();
            }
        }

        @Override
        public Object computeIfAbsent(InetAddressAndPort endpoint, Function<? super InetAddressAndPort, ?> create)
        {
            // the record is updated under its own lock once this returns, and the first to update sends an event
            if (arrive() && !isFirst())
                await(firstUpdated);
            return super.computeIfAbsent(endpoint, create);
        }

        private void sent()
        {
            if (isFirst())
                firstUpdated.countDown();
        }

        private boolean arrive()
        {
            Thread thread = Thread.currentThread();
            if (!arrived.add(thread))
                return false;
            if (thread != gossipThread)
                publisherArrived.countDown();
            bothArrived.countDown();
            await(bothArrived);
            return true;
        }

        private boolean isFirst()
        {
            return publisherFirst != (Thread.currentThread() == gossipThread);
        }

        private void updated()
        {
            updated.add(Thread.currentThread());
            if (isFirst())
                firstUpdated.countDown();
            bothUpdated.countDown();
        }
    }

    private static FutureTask<Void> start(Runnable task)
    {
        FutureTask<Void> future = new FutureTask<>(task, null);
        new Thread(future).start();
        return future;
    }

    private static void await(CountDownLatch latch)
    {
        try
        {
            assertTrue(latch.await(1, TimeUnit.MINUTES));
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }

    @Test
    public void testReplacedNodeEvicted()
    {
        Gossiper.instance.getEndpointStateForEndpoint(peer2).markDead();
        put(joiner, withStatus(normal(1000, new UUID(0, 5), 200), vvf.bootReplacingWithPort(peer2)));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertEquals(NodeState.BOOT_REPLACING, ClusterMetadata.current().directory.peerState(joiner));
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(peer2));
        assertTrue(ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(200)).pending().endpoints().contains(joiner));

        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(200)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertNull(Gossiper.instance.getEndpointStateForEndpoint(peer2));
        assertTrue(Gossiper.instance.isQuarantined(peer2));
        assertNull(ClusterMetadata.current().directory.peerId(peer2));
        assertEquals(Collections.singletonList("JOIN " + joiner), events);

        // the replacement moves away from the replaced node's token, which stays out of the ring
        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.moving(t(250))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        EndpointState moved = withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(250))));
        moved.addApplicationState(ApplicationState.TOKENS, vvf.tokens(Collections.singleton(t(250))));
        put(joiner, moved);
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertNull(ClusterMetadata.current().directory.peerId(peer2));
        assertEquals(t(250), ClusterMetadata.current().tokenMap.tokens(ClusterMetadata.current().directory.peerId(joiner)).get(0));
        assertEquals("JOIN " + joiner + ", MOVE " + joiner, String.join(", ", events));
    }

    @Test
    public void testReplacementStartedEarlier()
    {
        // the replaced node's generation is ahead of the replacement's, as with a clock ahead when it last started
        put(peer2, normal(500, new UUID(0, 2), 200));
        change(peer2, ApplicationState.STATUS_WITH_PORT);
        Gossiper.instance.getEndpointStateForEndpoint(peer2).markDead();
        put(joiner, withStatus(normal(300, new UUID(0, 5), 200), vvf.bootReplacingWithPort(peer2)));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        // a derivation publishes the replacement as normal before the listener sees its status
        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(200)))));
        GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(joiner));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertNull(Gossiper.instance.getEndpointStateForEndpoint(peer2));
        assertNull(ClusterMetadata.current().directory.peerId(peer2));
        assertEquals(Collections.singletonList(t(200)), ClusterMetadata.current().tokenMap.tokens(ClusterMetadata.current().directory.peerId(joiner)));
        assertEquals(ImmutableSet.of(joiner, peer3), ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(150)).all().endpoints());
    }

    @Test
    public void testReplacementLoggedWithItsTokens()
    {
        Logger logger = (Logger) LoggerFactory.getLogger(GossipRingListener.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            Gossiper.instance.getEndpointStateForEndpoint(peer2).markDead();
            put(joiner, withStatus(normal(1000, new UUID(0, 5), 200), vvf.bootReplacingWithPort(peer2)));
            change(joiner, ApplicationState.STATUS_WITH_PORT);
            // a derivation publishes the replacement as normal, removing the replaced node, before the listener sees its status
            put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(200)))));
            GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
            assertNull(ClusterMetadata.current().directory.peerId(peer2));
            change(joiner, ApplicationState.STATUS_WITH_PORT);
            assertEquals(Arrays.asList("Node " + joiner + " is replacing " + peer2 + ", tokens [200]",
                                       "Node " + joiner + " will complete replacement of " + peer2 + " for tokens [200]",
                                       "Token 200 changing ownership from " + peer2 + " to " + joiner),
                         appender.list.stream()
                                      .map(ILoggingEvent::getFormattedMessage)
                                      .filter(m -> m.contains(" is replacing ") || m.contains("will complete replacement") || m.contains("changing ownership"))
                                      .collect(Collectors.toList()));
        }
        finally
        {
            logger.detachAppender(appender);
        }
    }

    @Test
    public void testLiveReplacedNodeKept()
    {
        put(joiner, withStatus(normal(1000, new UUID(0, 5), 200), vvf.bootReplacingWithPort(peer2)));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(200)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertTrue(Gossiper.instance.isAlive(peer2));
        assertNotNull(Gossiper.instance.getEndpointStateForEndpoint(peer2));
        assertFalse(Gossiper.instance.isQuarantined(peer2));
    }

    @Test
    public void testFailedReplacementForgotten()
    {
        Gossiper.instance.getEndpointStateForEndpoint(peer2).markDead();
        put(joiner, withStatus(normal(1000, new UUID(0, 5), 200), vvf.bootReplacingWithPort(peer2)));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        // the replacement fails and is removed from gossip, then another node joins at its address
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(joiner));
        Gossiper.runInGossipStageBlocking(() -> listener.onRemove(joiner));
        put(joiner, withStatus(normal(2000, new UUID(0, 6), 250), vvf.bootstrapping(Collections.singleton(t(250)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(250)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertNotNull(Gossiper.instance.getEndpointStateForEndpoint(peer2));
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(ClusterMetadata.current().directory.peerId(peer2)));
    }

    @Test
    public void testEvictedJoinerForgotten() throws Exception
    {
        put(joiner, withStatus(normal(1000, new UUID(0, 5), 150), vvf.bootstrapping(Collections.singleton(t(150)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertEquals(NodeState.BOOTSTRAPPING, ClusterMetadata.current().directory.peerState(joiner));

        // as a fat client's eviction: the listeners hear of the removal before the state goes, in one gossip task,
        // and a derivation queued then runs before the state goes
        Gossiper.runInGossipStageBlocking(() -> {
            listener.onRemove(joiner);
            try
            {
                GossipMetadataPublisher.instance.submit(publisher -> null).get();
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
            Gossiper.instance.unsafeAnnulEndpoint(joiner);
        });
        Gossiper.runInGossipStageBlocking(() -> {});
        GossipMetadataPublisher.instance.runBlocking(publisher -> null);
        assertNull(ClusterMetadata.current().directory.peerId(joiner));
        assertTrue(ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(150)).pending().isEmpty());
    }

    @Test
    public void testRestartBeforeStatus()
    {
        // a new generation announces the node's own states first, its status later
        EndpointState restarted = new EndpointState(new HeartBeatState(2, 0));
        for (Map.Entry<ApplicationState, VersionedValue> state : normal(2, new UUID(0, 2), 200).states())
        {
            if (state.getKey() != ApplicationState.STATUS_WITH_PORT)
                restarted.addApplicationState(state.getKey(), state.getValue());
        }
        // the host id and tokens come before the datacenter and rack
        EndpointState withoutLocation = new EndpointState(restarted.getHeartBeatState());
        for (Map.Entry<ApplicationState, VersionedValue> state : restarted.states())
        {
            if (state.getKey() != ApplicationState.DC && state.getKey() != ApplicationState.RACK)
                withoutLocation.addApplicationState(state.getKey(), state.getValue());
        }
        put(peer2, withoutLocation);
        for (ApplicationState state : new ApplicationState[]{ ApplicationState.HOST_ID, ApplicationState.TOKENS })
            change(peer2, state);
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(peer2));
        assertEquals(ImmutableSet.of(peer2, peer3), ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(150)).all().endpoints());

        put(peer2, restarted);
        for (ApplicationState state : new ApplicationState[]{ ApplicationState.DC, ApplicationState.RACK })
            change(peer2, state);
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(peer2));
        assertEquals(ImmutableSet.of(peer2, peer3), ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(150)).all().endpoints());

        put(peer2, withStatus(restarted, vvf.normal(Collections.singleton(t(200)))));
        change(peer2, ApplicationState.STATUS_WITH_PORT);
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(peer2));
        assertTrue(events.isEmpty());
    }

    @Test
    public void testLeftNodeExcised() throws Throwable
    {
        // hints are dropped once writes to the node have timed out
        DatabaseDescriptor.setWriteRpcTimeout(100);
        Injections.Counter excised = Injections.newCounter("hints_excised")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(HintsService.class).onMethod("excise"))
                                               .build();
        Injections.inject(excised);
        try
        {
            Nodes.peers().update(peer3, peer -> peer.setHostId(new UUID(0, 3)), true);
            put(peer3, withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer3), vvf.leaving(Collections.singleton(t(300)))));
            change(peer3, ApplicationState.STATUS_WITH_PORT);
            assertEquals(NodeState.LEAVING, ClusterMetadata.current().directory.peerState(peer3));
            assertFalse("a leaving node isn't a fat client", Gossiper.instance.isGossipOnlyMember(peer3));

            put(peer3, withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer3), vvf.left(Collections.singleton(t(300)), Gossiper.computeExpireTime())));
            change(peer3, ApplicationState.STATUS_WITH_PORT);
            assertEquals(NodeState.LEFT, ClusterMetadata.current().directory.peerState(peer3));
            assertTrue(Gossiper.instance.isQuarantined(peer3));
            assertNotNull("its state is kept until it expires", Gossiper.instance.getEndpointStateForEndpoint(peer3));
            assertFalse("its peers row is removed", Nodes.peers().get(peer3).isExisting());
            assertEquals(Collections.singletonList("LEAVE " + peer3), events);

            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            while (excised.get() == 0 && System.nanoTime() < deadline)
                Thread.sleep(10);
            assertEquals(1, excised.get());
        }
        finally
        {
            excised.disable();
        }
    }

    @Test
    public void testLeftNodeExcisedAfterItsPublication() throws Throwable
    {
        DatabaseDescriptor.setWriteRpcTimeout(100);
        Injections.Counter excised = Injections.newCounter("hints_excised_after_publication")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(HintsService.class).onMethod("excise"))
                                               .build();
        Injections.inject(excised);
        try
        {
            put(peer3, withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer3), vvf.left(Collections.singleton(t(300)), Gossiper.computeExpireTime())));
            // a derivation queued for another change publishes the node as left before the listener sees its status
            GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
            assertEquals(NodeState.LEFT, ClusterMetadata.current().directory.peerState(peer3));
            change(peer3, ApplicationState.STATUS_WITH_PORT);

            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            while (excised.get() == 0 && System.nanoTime() < deadline)
                Thread.sleep(10);
            assertEquals(1, excised.get());
        }
        finally
        {
            excised.disable();
        }
    }

    @Test
    public void testOldAddressLeftKeepsHints() throws Throwable
    {
        DatabaseDescriptor.setWriteRpcTimeout(100);
        Injections.Counter excised = Injections.newCounter("hints_excised_old_address")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(HintsService.class).onMethod("excise"))
                                               .build();
        Injections.inject(excised);
        try
        {
            // peer2's node restarts at another address, then its old address is announced as left
            Gossiper.instance.getEndpointStateForEndpoint(peer2).markDead();
            put(joiner, normal(1000, new UUID(0, 2), 200));
            change(joiner, ApplicationState.STATUS_WITH_PORT);
            assertEquals(joiner, ClusterMetadata.current().directory.endpoint(ClusterMetadata.current().directory.nodeIdFromHostId(new UUID(0, 2))));
            put(peer2, withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer2), vvf.left(Collections.singleton(t(200)), Gossiper.computeExpireTime())));
            change(peer2, ApplicationState.STATUS_WITH_PORT);
            Thread.sleep(1000);
            assertEquals(0, excised.get());
        }
        finally
        {
            excised.disable();
        }
    }

    @Test
    public void testRemovedNodeReplicasRestored() throws Throwable
    {
        // this node, between peer2 and peer3, gains the range peer2 replicates with peer1 once peer2 is removed
        put(FBUtilities.getBroadcastAddressAndPort(), normal(1, new UUID(0, 4), 250));
        assertEquals(Collections.singleton(peer1 + " " + KEYSPACE.name + " " + Range.normalize(Collections.singleton(new Range<>(t(300), t(100))))),
                     removePeer2(false, false));
    }

    @Test
    public void testRemovedNodeWithAdjacentTokens() throws Throwable
    {
        // peer2's two ranges become one range this node gains with peer3
        put(FBUtilities.getBroadcastAddressAndPort(), normal(1, new UUID(0, 4), 400));
        put(peer2, normal(1, new UUID(0, 2), 200, 210));
        assertEquals(Collections.singleton(peer3 + " " + KEYSPACE.name + " " + Range.normalize(Collections.singleton(new Range<>(t(100), t(300))))),
                     removePeer2(false, false));
    }

    @Test
    public void testRemovalSeenWhileFrozen() throws Throwable
    {
        put(FBUtilities.getBroadcastAddressAndPort(), normal(1, new UUID(0, 4), 250));
        assertEquals(Collections.singleton(peer1 + " " + KEYSPACE.name + " " + Range.normalize(Collections.singleton(new Range<>(t(300), t(100))))),
                     removePeer2(true, false));
    }

    @Test
    public void testRemovalOfLeavingNodeSeenWhileFrozen() throws Throwable
    {
        // a node whose decommission failed is removed
        put(FBUtilities.getBroadcastAddressAndPort(), normal(1, new UUID(0, 4), 250));
        assertEquals(Collections.singleton(peer1 + " " + KEYSPACE.name + " " + Range.normalize(Collections.singleton(new Range<>(t(300), t(100))))),
                     removePeer2(true, true));
    }

    /**
     * Removes peer2 with peer1 as coordinator; with the publisher frozen until the removal is seen. The coordinator
     * answers the second confirmation, not the first.
     *
     * @return the stream requests, by source, keyspace and ranges
     */
    private Set<String> removePeer2(boolean frozen, boolean leaving) throws Throwable
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        change(self, ApplicationState.STATUS_WITH_PORT);
        if (leaving)
            put(peer2, withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer2), vvf.leaving(Collections.singleton(t(200)))));
        change(peer2, ApplicationState.STATUS_WITH_PORT);
        Gossiper.instance.getEndpointStateForEndpoint(peer1).markAlive();
        Gossiper.instance.getEndpointStateForEndpoint(peer2).markDead();
        DatabaseDescriptor.setRpcTimeout(100);
        streamRequests.clear();
        streamThreads.clear();

        List<Message<?>> confirmations = Collections.synchronizedList(new ArrayList<>());
        MessagingService.instance().outboundSink.add((message, to, type) -> {
            if (message.verb() != Verb.REPLICATION_DONE_REQ)
                return true;
            confirmations.add(message);
            if (confirmations.size() == 2)
                MessagingService.instance().callbacks.removeAndRespond(message.id(), to, message.emptyResponse());
            return false;
        });
        Injection requests = Injections.newCustom("stream_requests")
                                       .add(InvokePointBuilder.newInvokePoint().onClass(StreamPlan.class).onMethod("requestRanges").atEntry())
                                       .add(ActionBuilder.newActionBuilder().actions().doAction(GossipRingListenerTest.class.getName() + ".streamRequested($1, $2, $3)"))
                                       .build();
        Injection executions = Injections.newCustom("stream_executions")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(StreamPlan.class).onMethod("execute").atEntry())
                                         .add(ActionBuilder.newActionBuilder().actions().doAction(GossipRingListenerTest.class.getName() + ".streamExecuted()"))
                                         .build();
        Injections.inject(requests, executions);
        try
        {
            if (frozen)
                GossipMetadataPublisher.instance.runBlocking(p -> { p.freeze(); return null; });
            EndpointState removing = withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer2), vvf.removingNonlocal(new UUID(0, 2)));
            removing.addApplicationState(ApplicationState.REMOVAL_COORDINATOR, vvf.removalCoordinator(new UUID(0, 1)));
            put(peer2, removing);
            Gossiper.instance.getEndpointStateForEndpoint(peer2).markDead();
            change(peer2, ApplicationState.STATUS_WITH_PORT);
            if (frozen)
            {
                GossipMetadataPublisher.instance.runBlocking(p -> null);
                assertEquals(leaving ? NodeState.LEAVING : NodeState.JOINED, ClusterMetadata.current().directory.peerState(peer2));
                assertTrue(streamRequests.isEmpty());
                assertTrue(streamThreads.isEmpty());
                GossipMetadataPublisher.instance.runBlocking(p -> { p.unfreeze(); return null; });
                GossipMetadataPublisher.instance.runBlocking(p -> null);
            }
            assertEquals(NodeState.LEAVING, ClusterMetadata.current().directory.peerState(peer2));

            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            while (confirmations.size() < 2 && System.nanoTime() < deadline)
                Thread.sleep(10);
            // streaming fails without the source running, and the coordinator is told all the same, again after a timeout
            Thread.sleep(100);
            assertEquals(2, confirmations.size());
            assertEquals(1, streamThreads.size());
            assertTrue(streamThreads.toString(), streamThreads.get(0).startsWith("MiscStage"));
            return new HashSet<>(streamRequests);
        }
        finally
        {
            if (frozen)
                GossipMetadataPublisher.instance.runBlocking(p -> { p.unfreeze(); return null; });
            requests.disable();
            executions.disable();
            MessagingService.instance().outboundSink.clear();
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(self));
        }
    }

    // both overloads of requestRanges record the request
    private static final Set<String> streamRequests = ConcurrentHashMap.newKeySet();

    private static final List<String> streamThreads = Collections.synchronizedList(new ArrayList<>());

    @SuppressWarnings("unused")
    public static void streamExecuted()
    {
        streamThreads.add(Thread.currentThread().getName());
    }

    @SuppressWarnings("unused")
    public static void streamRequested(InetAddressAndPort from, String keyspace, RangesAtEndpoint full)
    {
        streamRequests.add(from + " " + keyspace + " " + Range.normalize(full.ranges()));
    }

    private void change(InetAddressAndPort endpoint, ApplicationState state)
    {
        Gossiper.runInGossipStageBlocking(() -> listener.onChange(endpoint, state, Gossiper.instance.getEndpointStateForEndpoint(endpoint).getApplicationState(state)));
        GossipMetadataPublisher.instance.runBlocking(publisher -> null);
    }

    private static void put(InetAddressAndPort endpoint, EndpointState state)
    {
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.endpointStateMap.put(endpoint, state));
    }

    private static EndpointState normal(int generation, UUID hostId, long... tokenValues)
    {
        List<Token> tokens = new ArrayList<>();
        for (long token : tokenValues)
            tokens.add(t(token));
        EndpointState state = new EndpointState(new HeartBeatState(generation, 0));
        state.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(hostId));
        state.addApplicationState(ApplicationState.DC, vvf.datacenter("dc1"));
        state.addApplicationState(ApplicationState.RACK, vvf.rack("rack1"));
        state.addApplicationState(ApplicationState.RELEASE_VERSION, vvf.releaseVersion("5.0.10.0"));
        state.addApplicationState(ApplicationState.NET_VERSION, vvf.networkVersion(MessagingService.VERSION_DS_20));
        state.addApplicationState(ApplicationState.TOKENS, vvf.tokens(tokens));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.normal(tokens));
        return state;
    }

    private static EndpointState withStatus(EndpointState state, VersionedValue status)
    {
        EndpointState copy = new EndpointState(state);
        copy.addApplicationState(ApplicationState.STATUS_WITH_PORT, status);
        return copy;
    }

    private static Token t(long token)
    {
        return new Murmur3Partitioner.LongToken(token);
    }
}
