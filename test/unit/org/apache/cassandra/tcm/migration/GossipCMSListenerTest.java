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
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.listeners.ChangeListener;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.utils.CassandraVersion;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class GossipCMSListenerTest
{
    private static VersionedValue.VersionedValueFactory vvf;
    private static final AtomicBoolean holdArmed = new AtomicBoolean();
    private static final CountDownLatch holdReached = new CountDownLatch(1);
    private static volatile boolean heldUntilPublished;

    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.prepareServerNoRegister();
        vvf = new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
    }

    @Test
    public void testVersionFollowsMessagingVersionChange() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        registerUpgradedPeer(peer);
        EndpointState epState = Gossiper.instance.getEndpointStateForEndpoint(peer);

        GossipCMSListener listener = new GossipCMSListener();
        VersionedValue pinned = vvf.networkVersion(MessagingService.VERSION_DS_21);
        epState.addApplicationState(ApplicationState.NET_VERSION, pinned);
        listener.onChange(peer, ApplicationState.NET_VERSION, pinned);
        awaitPublication();
        assertFalse(versionOf(peer).isUpgraded());

        VersionedValue upgraded = vvf.networkVersion(MessagingService.VERSION_DS_30);
        epState.addApplicationState(ApplicationState.NET_VERSION, upgraded);
        listener.onChange(peer, ApplicationState.NET_VERSION, upgraded);
        awaitPublication();
        assertTrue(versionOf(peer).isUpgraded());
    }

    @Test
    public void testVersionFollowsMessagingVersionWithoutReleaseVersion() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.3");
        registerUpgradedPeer(peer);
        CassandraVersion releaseVersion = versionOf(peer).cassandraVersion;

        // a new gossip generation of the peer, whose release version hasn't arrived yet
        EndpointState restarted = new EndpointState(new HeartBeatState(2, 0));
        for (Map.Entry<ApplicationState, VersionedValue> state : Gossiper.instance.getEndpointStateForEndpoint(peer).states())
        {
            if (state.getKey() != ApplicationState.RELEASE_VERSION)
                restarted.addApplicationState(state.getKey(), state.getValue());
        }
        restarted.addApplicationState(ApplicationState.NET_VERSION, vvf.networkVersion(MessagingService.VERSION_DS_21));

        Gossiper.instance.endpointStateMap.put(peer, restarted);
        new GossipCMSListener().onJoin(peer, restarted);
        awaitPublication();
        NodeVersion version = versionOf(peer);
        assertFalse(version.isUpgraded());
        assertEquals(releaseVersion, version.cassandraVersion);
    }

    @Test
    public void testChangeBackDuringPublication() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.4");
        registerUpgradedPeer(peer);
        EndpointState epState = Gossiper.instance.getEndpointStateForEndpoint(peer);
        GossipCMSListener listener = new GossipCMSListener();

        // while the change to a pinned version is being published, the version changes back to the committed one
        AtomicBoolean changedBack = new AtomicBoolean();
        ClusterMetadataService.instance().log().addListener(new ChangeListener()
        {
            @Override
            public boolean followsGossipMode()
            {
                return true;
            }

            @Override
            public void notifyPreCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
            {
                if (changedBack.get() || next.directory.version(next.directory.peerId(peer)).isUpgraded())
                    return;
                Gossiper.runInGossipStageBlocking(() -> {
                    VersionedValue upgraded = vvf.networkVersion(MessagingService.VERSION_DS_30);
                    epState.addApplicationState(ApplicationState.NET_VERSION, upgraded);
                    listener.onChange(peer, ApplicationState.NET_VERSION, upgraded);
                });
                changedBack.set(true);
            }
        });

        Gossiper.runInGossipStageBlocking(() -> {
            VersionedValue pinned = vvf.networkVersion(MessagingService.VERSION_DS_21);
            epState.addApplicationState(ApplicationState.NET_VERSION, pinned);
            listener.onChange(peer, ApplicationState.NET_VERSION, pinned);
        });
        awaitPublication();
        awaitPublication();
        assertTrue(changedBack.get());
        assertTrue(versionOf(peer).isUpgraded());
    }

    @Test
    public void testChangeBackReadBeforeCommitOfPublication() throws Throwable
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.5");
        registerUpgradedPeer(peer);
        EndpointState epState = Gossiper.instance.getEndpointStateForEndpoint(peer);
        GossipCMSListener listener = new GossipCMSListener();

        // the change back reaches the listener during the publication of the change to a pinned version, and the
        // listener checks whether a derivation is running only after that publication ends
        Injection injection = Injections.newCustom("hold_listener_at_isDeriving")
                                        .add(InvokePointBuilder.newInvokePoint().onClass(GossipMetadataPublisher.class).onMethod("isDeriving").atEntry())
                                        .add(ActionBuilder.newActionBuilder().actions().doAction(GossipCMSListenerTest.class.getName() + ".holdUntilPublished()"))
                                        .build();
        Injections.inject(injection);
        try
        {
            AtomicBoolean changedBack = new AtomicBoolean();
            ClusterMetadataService.instance().log().addListener(new ChangeListener()
            {
                @Override
                public boolean followsGossipMode()
                {
                    return true;
                }

                @Override
                public void notifyPreCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
                {
                    if (changedBack.get() || next.directory.version(next.directory.peerId(peer)).isUpgraded())
                        return;
                    changedBack.set(true);
                    holdArmed.set(true);
                    Stage.GOSSIP.executor().execute(() -> {
                        VersionedValue upgraded = vvf.networkVersion(MessagingService.VERSION_DS_30);
                        epState.addApplicationState(ApplicationState.NET_VERSION, upgraded);
                        listener.onChange(peer, ApplicationState.NET_VERSION, upgraded);
                    });
                    try
                    {
                        assertTrue(holdReached.await(1, TimeUnit.MINUTES));
                    }
                    catch (InterruptedException e)
                    {
                        throw new RuntimeException(e);
                    }
                }
            });

            Gossiper.runInGossipStageBlocking(() -> {
                VersionedValue pinned = vvf.networkVersion(MessagingService.VERSION_DS_21);
                epState.addApplicationState(ApplicationState.NET_VERSION, pinned);
                listener.onChange(peer, ApplicationState.NET_VERSION, pinned);
            });
            awaitPublication();
            Gossiper.runInGossipStageBlocking(() -> {});
            awaitPublication();
            assertTrue("the listener was held until the publication ended", heldUntilPublished);
            assertTrue(versionOf(peer).isUpgraded());
        }
        finally
        {
            injection.disable();
        }
    }

    @SuppressWarnings("unused")
    public static void holdUntilPublished() throws InterruptedException
    {
        if (!Stage.GOSSIP.executor().inExecutor() || !holdArmed.compareAndSet(true, false))
            return;
        holdReached.countDown();
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
        while (GossipMetadataPublisher.instance.isDeriving() && System.nanoTime() < deadline)
            Thread.sleep(1);
        heldUntilPublished = !GossipMetadataPublisher.instance.isDeriving();
    }

    private static NodeVersion versionOf(InetAddressAndPort peer)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        return metadata.directory.versions.get(metadata.directory.peerId(peer));
    }

    private static void awaitPublication()
    {
        GossipMetadataPublisher.instance.runBlocking(publisher -> null);
    }

    private static void registerUpgradedPeer(InetAddressAndPort peer)
    {
        Gossiper.instance.initializeNodeUnsafe(peer, UUID.randomUUID(), MessagingService.VERSION_DS_30, 1);
        EndpointState epState = Gossiper.instance.getEndpointStateForEndpoint(peer);
        epState.addApplicationState(ApplicationState.DC, vvf.datacenter("dc1"));
        epState.addApplicationState(ApplicationState.RACK, vvf.rack("rack1"));

        ClusterMetadata metadata = GossipHelper.fromEndpointStates(Collections.singletonMap(peer, epState),
                                                                   DatabaseDescriptor.getPartitioner(),
                                                                   DistributedSchema.empty());
        LocalLog log = LocalLog.logSpec()
                               .withInitialState(new ClusterMetadata(DatabaseDescriptor.getPartitioner()).forceEpoch(Epoch.UPGRADE_STARTUP))
                               .createLog();
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      MetadataSnapshots.NO_OP,
                                                                      log,
                                                                      new AtomicLongBackedProcessor(log, true),
                                                                      Commit.Replicator.NO_OP,
                                                                      false));
        log.readyUnchecked();
        ClusterMetadataService.instance().setFromGossip(metadata);

        assertTrue(versionOf(peer).isUpgraded());
    }
}
