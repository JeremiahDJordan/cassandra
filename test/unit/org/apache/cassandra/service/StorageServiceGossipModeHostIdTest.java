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
package org.apache.cassandra.service;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.commitlog.CommitLogReplayer;
import org.apache.cassandra.db.commitlog.IntervalSet;
import org.apache.cassandra.db.virtual.SystemViewsKeyspace;
import org.apache.cassandra.db.virtual.VirtualKeyspaceRegistry;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.hints.HintsEndpointProvider;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.listeners.LegacyStateListener;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class StorageServiceGossipModeHostIdTest
{
    private static final UUID LOCAL_HOST_ID = UUID.randomUUID();
    private static final UUID PEER_HOST_ID = UUID.randomUUID();
    private static InetAddressAndPort peer;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
        VirtualKeyspaceRegistry.instance.register(SystemViewsKeyspace.instance);
        peer = InetAddressAndPort.getByName("127.0.0.2");
        setGossipModeMetadata(ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(), LOCAL_HOST_ID, peer, PEER_HOST_ID));
    }

    /**
     * Sets cluster metadata built from gossip states with the given host ids, as on a node in gossip mode before the
     * upgrade to TCM is complete.
     */
    public static ClusterMetadata setGossipModeMetadata(Map<InetAddressAndPort, UUID> hostIds)
    {
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        for (Map.Entry<InetAddressAndPort, UUID> entry : hostIds.entrySet())
            states.put(entry.getKey(), gossipState(entry.getKey(), entry.getValue()));

        ClusterMetadata metadata = GossipHelper.fromEndpointStates(states, DatabaseDescriptor.getPartitioner(), DistributedSchema.empty());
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
        assertEquals(ClusterMetadataService.State.GOSSIP, ClusterMetadataService.state());
        return ClusterMetadata.current();
    }

    private static EndpointState gossipState(InetAddressAndPort endpoint, UUID hostId)
    {
        VersionedValue.VersionedValueFactory vvf = new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
        Gossiper.instance.initializeNodeUnsafe(endpoint, hostId, MessagingService.VERSION_DS_21, 1);
        EndpointState epState = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
        Set<Token> tokens = Collections.singleton(DatabaseDescriptor.getPartitioner().getRandomToken());
        epState.addApplicationState(ApplicationState.DC, vvf.datacenter("dc1"));
        epState.addApplicationState(ApplicationState.RACK, vvf.rack("rack1"));
        epState.addApplicationState(ApplicationState.TOKENS, vvf.tokens(tokens));
        epState.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.normal(tokens));
        return epState;
    }

    @Test
    public void testPeerHostIdInGossipMode()
    {
        // nodes that aren't upgraded know the peer by the host id it gossips
        assertEquals(PEER_HOST_ID, StorageService.instance.getHostIdForEndpoint(peer));
        assertEquals(PEER_HOST_ID, HintsEndpointProvider.instance.hostForEndpoint(peer));
        assertEquals(PEER_HOST_ID.toString(), StorageService.instance.getEndpointWithPortToHostId().get(peer.getHostAddress(true)));
        assertEquals(peer.getHostAddress(true), StorageService.instance.getHostIdToEndpointWithPort().get(PEER_HOST_ID.toString()));
        assertEquals(peer, StorageService.instance.getEndpointForHostId(PEER_HOST_ID));
        assertNull(StorageService.hostId(ClusterMetadata.current(), null));
    }

    @Test
    public void testLocalHostIdInGossipMode()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        UUID nodeId = metadata.myNodeId().toUUID();
        assertEquals(LOCAL_HOST_ID.toString(), StorageService.instance.getLocalHostId());
        // sstables keep the pre-upgrade host id, and the commit log accepts files written under either id
        assertEquals(LOCAL_HOST_ID, StorageService.instance.getLocalHostUUID());
        assertEquals(ImmutableSet.of(nodeId, LOCAL_HOST_ID), StorageService.instance.getLocalHostUUIDs());
    }

    @Test
    public void testLocalHostIdBeforeInitializationCommits()
    {
        // PRE_INITIALIZE_CMS publishes Epoch.FIRST before INITIALIZE_CMS commits, and system.local keeps the
        // pre-upgrade host id until then
        UUID nodeId = ClusterMetadata.current().myNodeId().toUUID();
        try
        {
            ClusterMetadataService.instance().log().bootstrap(FBUtilities.getBroadcastAddressAndPort(), "dc1", preInitialize -> {});
            assertEquals(Epoch.FIRST, ClusterMetadata.current().epoch);
            assertEquals(LOCAL_HOST_ID, SystemKeyspace.getLocalHostId());
            assertEquals(LOCAL_HOST_ID, StorageService.instance.getLocalHostUUID());
            assertEquals(ImmutableSet.of(nodeId, LOCAL_HOST_ID), StorageService.instance.getLocalHostUUIDs());
        }
        finally
        {
            Gossiper.instance.clearUnsafe();
            setGossipModeMetadata(ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(), LOCAL_HOST_ID, peer, PEER_HOST_ID));
        }
    }

    @Test
    public void testLocalHostIdWithChangedNodeIdInGossipMode()
    {
        // a node id is assigned in the order of the gossiped host ids, so a new endpoint sorting first shifts it
        UUID nodeId = ClusterMetadata.current().myNodeId().toUUID();
        try
        {
            setGossipModeMetadata(ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(), LOCAL_HOST_ID,
                                                  peer, PEER_HOST_ID,
                                                  InetAddressAndPort.getByName("127.0.0.3"), new UUID(0, 0)));
            assertNotEquals(nodeId, ClusterMetadata.current().myNodeId().toUUID());
            assertEquals(LOCAL_HOST_ID, StorageService.instance.getLocalHostUUID());
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
        finally
        {
            Gossiper.instance.clearUnsafe();
            setGossipModeMetadata(ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(), LOCAL_HOST_ID, peer, PEER_HOST_ID));
        }
    }

    @Test
    public void testFlushedIntervalsSkippedOnRestartInGossipMode()
    {
        // at a restart in gossip mode the commit log replays before the node id is known, so only the host id stored
        // in system.local identifies the sstables flushed in gossip mode
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.SSTABLE_ACTIVITY_V2);
        QueryProcessor.executeInternal("INSERT INTO system.sstable_activity_v2 (keyspace_name, table_name, id, rate_120m) VALUES ('ks', 'tbl', '1', 1.0)");
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertTrue(cfs.getLiveSSTables().size() > 0);
        IntervalSet<CommitLogPosition> persisted = CommitLogReplayer.persistedIntervals(cfs.getLiveSSTables(), null, Collections.singleton(SystemKeyspace.getLocalHostId()));
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertTrue(persisted.contains(sstable.getSSTableMetadata().commitLogIntervals.upperBound().get()));
    }

    @Test
    public void testCompactionKeepsIntervalsOfEitherIdInGossipMode()
    {
        TableMetadata metadata = ColumnFamilyStore.getIfExists(SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.SSTABLE_ACTIVITY_V2).metadata();
        UUID nodeId = ClusterMetadata.current().myNodeId().toUUID();
        IntervalSet<CommitLogPosition> merged = new IntervalSet<>(new CommitLogPosition(1, 0), new CommitLogPosition(2, 100));
        StatsMetadata stats = stats(new MetadataCollector(ImmutableList.of(sstable(metadata, LOCAL_HOST_ID, new CommitLogPosition(1, 0), new CommitLogPosition(1, 100)),
                                                                           sstable(metadata, nodeId, new CommitLogPosition(2, 0), new CommitLogPosition(2, 100)),
                                                                           sstable(metadata, PEER_HOST_ID, new CommitLogPosition(3, 0), new CommitLogPosition(3, 100))),
                                                          metadata.comparator),
                                    metadata);
        assertEquals(LOCAL_HOST_ID, stats.originatingHostId);
        assertEquals(merged.lowerBound(), stats.commitLogIntervals.lowerBound());
        assertEquals(merged.upperBound(), stats.commitLogIntervals.upperBound());
    }

    private static SSTableReader sstable(TableMetadata metadata, UUID origin, CommitLogPosition start, CommitLogPosition end)
    {
        SSTableReader sstable = mock(SSTableReader.class);
        when(sstable.getSSTableMetadata()).thenReturn(stats(new MetadataCollector(metadata.comparator, origin).commitLogIntervals(new IntervalSet<>(start, end)), metadata));
        return sstable;
    }

    private static StatsMetadata stats(MetadataCollector collector, TableMetadata metadata)
    {
        return (StatsMetadata) collector.finalizeMetadata(metadata.partitioner.getClass().getCanonicalName(), 0.01, 0, null, false,
                                                          SerializationHeader.makeWithoutStats(metadata),
                                                          ByteBufferUtil.EMPTY_BYTE_BUFFER, ByteBufferUtil.EMPTY_BYTE_BUFFER)
                                        .get(MetadataType.STATS);
    }

    @Test
    public void testPeersTablesInGossipMode() throws Exception
    {
        NodeId peerId = ClusterMetadata.current().directory.peerId(peer);
        try
        {
            assertPeerRows(peer, PEER_HOST_ID);
            assertEquals(PEER_HOST_ID, QueryProcessor.executeInternal("SELECT host_id FROM system_views.peers WHERE peer = ? AND peer_port = ?", peer.getAddress(), peer.getPort()).one().getUUID("host_id"));
            assertEquals(LOCAL_HOST_ID, QueryProcessor.executeInternal("SELECT host_id FROM system_views.local").one().getUUID("host_id"));

            // the metadata service initialization rewrites the rows with the node ids
            ClusterMetadata metadata = ClusterMetadata.current();
            new LegacyStateListener().notifyPostCommit(metadata, metadata.forceEpoch(Epoch.FIRST), true);
            Util.spinAssertEquals(peerId.toUUID(), () -> peerRow(peer, true).getUUID("host_id"), 10);
            Util.spinAssertEquals(peerId.toUUID(), () -> peerRow(peer, false).getUUID("host_id"), 10);
        }
        finally
        {
            Gossiper.instance.clearUnsafe();
            setGossipModeMetadata(ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(), LOCAL_HOST_ID, peer, PEER_HOST_ID));
        }
    }

    private static void assertPeerRows(InetAddressAndPort endpoint, UUID hostId)
    {
        assertEquals(hostId, peerRow(endpoint, true).getUUID("host_id"));
        assertEquals(hostId, peerRow(endpoint, false).getUUID("host_id"));
    }

    private static UntypedResultSet.Row peerRow(InetAddressAndPort endpoint, boolean peersV2)
    {
        UntypedResultSet rows = peersV2
                                ? QueryProcessor.executeInternal("SELECT host_id FROM system.peers_v2 WHERE peer = ? AND peer_port = ?", endpoint.getAddress(), endpoint.getPort())
                                : QueryProcessor.executeInternal("SELECT host_id FROM system.peers WHERE peer = ?", endpoint.getAddress());
        assertEquals((peersV2 ? "peers_v2 " : "peers ") + endpoint, 1, rows.size());
        return rows.one();
    }

    @Test
    public void testViewBuildStatusUnderEitherId()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId nodeId = metadata.myNodeId();
        assertEquals("SUCCESS", StorageService.viewBuildStatus(ImmutableMap.of(LOCAL_HOST_ID, "SUCCESS"), metadata, nodeId));
        assertEquals("SUCCESS", StorageService.viewBuildStatus(ImmutableMap.of(nodeId.toUUID(), "SUCCESS"), metadata, nodeId));
        assertEquals("UNKNOWN", StorageService.viewBuildStatus(ImmutableMap.of(PEER_HOST_ID, "SUCCESS"), metadata, nodeId));
    }
}
