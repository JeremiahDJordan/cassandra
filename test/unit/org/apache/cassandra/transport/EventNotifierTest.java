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

package org.apache.cassandra.transport;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class EventNotifierTest
{
    private static InetAddressAndPort endpoint;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        ServerTestUtils.markCMS();
        endpoint = InetAddressAndPort.getByName("127.0.0.5");
        ClusterMetadataTestHelper.register(endpoint);
    }

    @Test
    public void testConcurrentJoinAndUpJoinFirst() throws Exception
    {
        assertEquals(Arrays.asList("NEW_NODE", "UP"), concurrentJoinAndUp(true));
    }

    @Test
    public void testConcurrentJoinAndUpUpFirst() throws Exception
    {
        assertEquals(Arrays.asList("UP", "NEW_NODE"), concurrentJoinAndUp(false));
    }

    /**
     * Notifies the join of a ready node and that it is up at the same time: both read the node's record before either
     * updates it, then they update it in the given order.
     *
     * @return the events sent to the clients
     */
    private List<String> concurrentJoinAndUp(boolean joinFirst) throws Exception
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 0));
        state.addApplicationState(ApplicationState.RPC_READY, StorageService.instance.valueFactory.rpcReady(true));
        install(state);
        InterleavedEvents records = new InterleavedEvents();
        RecordingNotifier notifier = new RecordingNotifier(records);
        FutureTask<Void> join = start(e -> {
            if (joinFirst)
                records.first = Thread.currentThread();
            notifier.onJoinCluster(e);
        });
        FutureTask<Void> up = start(e -> {
            if (!joinFirst)
                records.first = Thread.currentThread();
            notifier.onUp(e);
        });
        join.get(1, TimeUnit.MINUTES);
        up.get(1, TimeUnit.MINUTES);
        return notifier.sent;
    }

    @Test
    public void testJoinWhileReadinessArrives() throws Exception
    {
        // the node becomes ready after the join's notification found it not ready, before that notification goes on
        CountDownLatch checked = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Thread[] joining = new Thread[1];
        EndpointState state = new EndpointState(new HeartBeatState(1, 0))
        {
            @Override
            public boolean isRpcReady()
            {
                boolean ready = super.isRpcReady();
                if (Thread.currentThread() == joining[0] && !ready)
                {
                    checked.countDown();
                    await(resume);
                }
                return ready;
            }
        };
        install(state);
        RecordingNotifier notifier = new RecordingNotifier(null);
        try
        {
            FutureTask<Void> join = start(e -> {
                joining[0] = Thread.currentThread();
                notifier.onJoinCluster(e);
            });
            await(checked);
            AtomicReference<Thread> readiness = new AtomicReference<>();
            // as the gossip stage does when the node's RPC_READY arrives
            FutureTask<Void> up = start(e -> {
                readiness.set(Thread.currentThread());
                state.addApplicationState(ApplicationState.RPC_READY, StorageService.instance.valueFactory.rpcReady(true));
                notifier.onUp(e);
            });
            // until the readiness is notified, or its notification waits for the join's to go on
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            while (!up.isDone() && (readiness.get() == null || readiness.get().getState() != Thread.State.BLOCKED))
            {
                assertTrue(System.nanoTime() < deadline);
                Thread.sleep(10);
            }
            resume.countDown();
            join.get(1, TimeUnit.MINUTES);
            up.get(1, TimeUnit.MINUTES);
            assertEquals(Arrays.asList("NEW_NODE", "UP"), notifier.sent);
        }
        finally
        {
            resume.countDown();
        }
    }

    @Test
    public void testJoinAgainAfterUp() throws Exception
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 0));
        state.addApplicationState(ApplicationState.RPC_READY, StorageService.instance.valueFactory.rpcReady(true));
        install(state);
        RecordingNotifier notifier = new RecordingNotifier(null);
        notifier.onJoinCluster(endpoint);
        notifier.onUp(endpoint);
        notifier.onJoinCluster(endpoint);
        assertEquals(Arrays.asList("NEW_NODE", "UP"), notifier.sent);
    }

    @Test
    public void testMoveAgainAfterStatusChange() throws Exception
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 0));
        state.addApplicationState(ApplicationState.RPC_READY, StorageService.instance.valueFactory.rpcReady(true));
        install(state);
        RecordingNotifier notifier = new RecordingNotifier(null);
        notifier.onJoinCluster(endpoint);
        notifier.onMove(endpoint);
        notifier.onDown(endpoint);
        notifier.onUp(endpoint);
        notifier.onMove(endpoint);
        assertEquals(Arrays.asList("NEW_NODE", "MOVED_NODE", "DOWN", "UP", "MOVED_NODE"), notifier.sent);
    }

    @Test
    public void testLeaveCancelsPendingJoin() throws Exception
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 0));
        install(state);
        RecordingNotifier notifier = new RecordingNotifier(null);
        notifier.onJoinCluster(endpoint);
        notifier.onLeaveCluster(endpoint);
        state.addApplicationState(ApplicationState.RPC_READY, StorageService.instance.valueFactory.rpcReady(true));
        notifier.onUp(endpoint);
        assertEquals(Arrays.asList("REMOVED_NODE", "UP"), notifier.sent);
    }

    @Test
    public void testSendFailureKeepsLaterEvents() throws Exception
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 0));
        install(state);
        RecordingNotifier notifier = new RecordingNotifier(null);
        notifier.failures = 1;
        notifier.onJoinCluster(endpoint);
        state.addApplicationState(ApplicationState.RPC_READY, StorageService.instance.valueFactory.rpcReady(true));
        // one UP sends the pending NEW_NODE, which fails, then UP
        notifier.onUp(endpoint);
        assertEquals(Arrays.asList("NEW_NODE", "UP"), notifier.sent);
    }

    private static void install(EndpointState state)
    {
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.endpointStateMap.put(endpoint, state));
    }

    private static FutureTask<Void> start(Consumer<InetAddressAndPort> notification)
    {
        FutureTask<Void> future = new FutureTask<>(() -> notification.accept(endpoint), null);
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

    /**
     * A notifier that records the events it sends.
     */
    private static class RecordingNotifier extends Server.EventNotifier
    {
        private final List<String> sent = Collections.synchronizedList(new ArrayList<>());
        // the number of sends to fail, after recording them
        private volatile int failures;

        private RecordingNotifier(InterleavedEvents records) throws Exception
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
    }

    /**
     * Records of the events sent per endpoint, where the two notifications both read the record before either updates
     * it, then update it in the given order: a reader reads before it waits for the other, and the second to update
     * waits until the first has.
     */
    private static class InterleavedEvents extends ConcurrentHashMap<InetAddressAndPort, Object>
    {
        private final CountDownLatch bothArrived = new CountDownLatch(2);
        private final CountDownLatch firstUpdated = new CountDownLatch(1);
        private final Set<Thread> arrived = ConcurrentHashMap.newKeySet();
        private volatile Thread first;

        @Override
        public Object get(Object key)
        {
            Object record = super.get(key);
            arrive();
            return record;
        }

        @Override
        public Object put(InetAddressAndPort key, Object record)
        {
            if (!isFirst())
                await(firstUpdated);
            try
            {
                return super.put(key, record);
            }
            finally
            {
                if (isFirst())
                    firstUpdated.countDown();
            }
        }

        @Override
        public Object computeIfAbsent(InetAddressAndPort key, Function<? super InetAddressAndPort, ?> create)
        {
            // the record is updated under its own lock once this returns, and the first to update sends an event
            arrive();
            if (!isFirst())
                await(firstUpdated);
            return super.computeIfAbsent(key, create);
        }

        private void sent()
        {
            if (isFirst())
                firstUpdated.countDown();
        }

        private void arrive()
        {
            if (!arrived.add(Thread.currentThread()))
                return;
            bothArrived.countDown();
            await(bothArrived);
        }

        private boolean isFirst()
        {
            return Thread.currentThread() == first;
        }
    }
}
