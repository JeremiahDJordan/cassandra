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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import com.google.common.collect.Iterables;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SortedLocalRanges;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaChangeListener;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationState;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.CMSMembership;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.listeners.PlacementsChangeListener;
import org.apache.cassandra.tcm.listeners.SchemaListener;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.TokenMap;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.tcm.sequences.InProgressSequences;
import org.apache.cassandra.tcm.sequences.LockedRanges;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;

/**
 * The caches of what the cluster metadata holds follow the changes a node in gossip mode publishes, which all have the
 * same epoch.
 */
public class GossipModeMetadataConsumersTest
{
    private static final String KEYSPACE = "gossip_mode_consumers";
    private static final long LOCAL_TOKEN = 0;
    private static final long PEER1_TOKEN = 4_000_000_000_000_000_000L;
    private static final long PEER2_TOKEN = -4_000_000_000_000_000_000L;

    private static VersionedValue.VersionedValueFactory vvf;
    private static InetAddressAndPort peer1;
    private static InetAddressAndPort peer2;
    private static final Map<InetAddressAndPort, EndpointState> states = new ConcurrentHashMap<>();
    private static GossipMetadataPublisher publisher;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.daemonInitialization();
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, "ring"));

        vvf = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);
        peer1 = InetAddressAndPort.getByName("127.0.0.2");
        peer2 = InetAddressAndPort.getByName("127.0.0.3");
        setRing();

        // the node in gossip mode, as it starts, with the listeners that follow it; tables read from the schema tables
        // have no epoch
        Keyspaces keyspaces = ClusterMetadata.current().schema.getKeyspaces();
        KeyspaceMetadata keyspace = keyspaces.getNullable(KEYSPACE);
        Tables tables = Tables.of(Iterables.transform(keyspace.tables, table -> table.unbuild().epoch(Epoch.EMPTY).build()));
        keyspaces = keyspaces.withAddedOrUpdated(keyspace.withSwapped(tables));
        DistributedSchema schema = DistributedSchema.fromSystemTables(keyspaces);
        LocalLog log = LocalLog.logSpec()
                               .withInitialState(new ClusterMetadata(Epoch.UPGRADE_STARTUP,
                                                                     Murmur3Partitioner.instance,
                                                                     schema,
                                                                     Directory.EMPTY,
                                                                     new TokenMap(Murmur3Partitioner.instance),
                                                                     DataPlacements.empty(),
                                                                     AccordNodeInfos.EMPTY,
                                                                     LockedRanges.EMPTY,
                                                                     InProgressSequences.EMPTY,
                                                                     ConsensusMigrationState.EMPTY,
                                                                     Collections.emptyMap(),
                                                                     CMSMembership.EMPTY))
                               .withPreviousState(ClusterMetadata.current())
                               .withListener(new SchemaListener(true))
                               .withListener(new PlacementsChangeListener())
                               .createLog();
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      MetadataSnapshots.NO_OP,
                                                                      log,
                                                                      new AtomicLongBackedProcessor(log, true),
                                                                      Commit.Replicator.NO_OP,
                                                                      false));
        log.readyUnchecked();
        log.unsafeSetCommittedFromGossip(GossipHelper.fromEndpointStates(states, Murmur3Partitioner.instance, schema));
        StorageService.instance.invalidateLocalRanges();
        publisher = new GossipMetadataPublisher(() -> log, () -> states, endpoint -> false, () -> false);
    }

    @After
    public void tearDown()
    {
        setRing();
        publish(null);
    }

    @Test
    public void testRingChange()
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("ring");
        SortedLocalRanges localRanges = cfs.getLocalRanges();
        assertSame(localRanges, cfs.getDiskBoundaries().getLocalRanges());

        states.put(peer2, normalState(new UUID(0, 3), PEER2_TOKEN));
        ClusterMetadata published = publish(null);

        assertEquals(Epoch.UPGRADE_GOSSIP, published.epoch);
        assertNotEquals(localRanges.getRanges(), cfs.getLocalRanges().getRanges());
        assertEquals(published.localWriteRanges(Keyspace.open(KEYSPACE).getMetadata()).ranges().size(), cfs.getLocalRanges().getRanges().size());
        assertSame(cfs.getLocalRanges(), cfs.getDiskBoundaries().getLocalRanges());
    }

    @Test
    public void testSchemaChangeNotified()
    {
        AtomicInteger created = new AtomicInteger();
        SchemaChangeListener listener = new SchemaChangeListener()
        {
            @Override
            public void onCreateKeyspace(KeyspaceMetadata keyspace)
            {
                created.incrementAndGet();
            }
        };
        Schema.instance.registerListener(listener);
        try
        {
            publish(withKeyspace(KeyspaceMetadata.create("gossip_mode_created", KeyspaceParams.simple(1))));
            assertNotNull(Keyspace.openIfExists("gossip_mode_created"));
            assertEquals(1, created.get());

            // a ring change keeps the schema
            states.put(peer2, normalState(new UUID(0, 3), PEER2_TOKEN));
            publish(null);
            assertEquals(1, created.get());
        }
        finally
        {
            Schema.instance.unregisterListener(listener);
        }
    }

    private static UnaryOperator<DistributedSchema> withKeyspace(KeyspaceMetadata keyspace)
    {
        return schema -> DistributedSchema.fromSystemTables(schema.getKeyspaces().withAddedOrUpdated(keyspace));
    }

    private static ClusterMetadata publish(UnaryOperator<DistributedSchema> change)
    {
        return publisher.runBlocking(p -> p.publish(change == null ? null : change.apply(ClusterMetadata.current().schema), () -> {}));
    }

    private static void setRing()
    {
        states.clear();
        states.put(FBUtilities.getBroadcastAddressAndPort(), normalState(new UUID(0, 1), LOCAL_TOKEN));
        states.put(peer1, normalState(new UUID(0, 2), PEER1_TOKEN));
    }

    private static EndpointState normalState(UUID hostId, long token)
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 0));
        Token t = new Murmur3Partitioner.LongToken(token);
        state.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(hostId));
        state.addApplicationState(ApplicationState.DC, vvf.datacenter("datacenter1"));
        state.addApplicationState(ApplicationState.RACK, vvf.rack("rack1"));
        state.addApplicationState(ApplicationState.RELEASE_VERSION, vvf.releaseVersion());
        state.addApplicationState(ApplicationState.NET_VERSION, vvf.networkVersion());
        state.addApplicationState(ApplicationState.TOKENS, vvf.tokens(Collections.singleton(t)));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.normal(Collections.singleton(t)));
        return state;
    }
}
