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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DiskBoundaryManager;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SortedLocalRanges;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.ShardBoundaries;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Locator;
import org.apache.cassandra.locator.ReplicaLayout;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaChangeListener;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.ClientState;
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
import org.apache.cassandra.tcm.RegistrationStatus;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.listeners.PlacementsChangeListener;
import org.apache.cassandra.tcm.listeners.SchemaListener;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.TokenMap;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.tcm.sequences.InProgressSequences;
import org.apache.cassandra.tcm.sequences.LockedRanges;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MD5Digest;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * The caches of what the cluster metadata holds follow the changes a node in gossip mode publishes, which all have the
 * same epoch.
 */
public class GossipModeMetadataConsumersTest
{
    private static final String KEYSPACE = "gossip_mode_consumers";
    private static final String KEYSPACE_RF = "gossip_mode_consumers_rf";
    private static final long LOCAL_TOKEN = 0;
    private static final long PEER1_TOKEN = 4_000_000_000_000_000_000L;
    private static final long PEER2_TOKEN = -4_000_000_000_000_000_000L;

    private static VersionedValue.VersionedValueFactory vvf;
    private static InetAddressAndPort peer1;
    private static InetAddressAndPort peer2;
    private static final Map<InetAddressAndPort, EndpointState> states = new ConcurrentHashMap<>();
    private static GossipMetadataPublisher publisher;
    private static final ThreadLocal<Runnable> injectedAction = new ThreadLocal<>();

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.daemonInitialization();
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, "ring"),
                                    SchemaLoader.standardCFMD(KEYSPACE, "statements"),
                                    SchemaLoader.standardCFMD(KEYSPACE, "refs"),
                                    SchemaLoader.compositeIndexCFMD(KEYSPACE, "indexed", true));
        SchemaLoader.createKeyspace(KEYSPACE_RF, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE_RF, "replicated"));

        vvf = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);
        peer1 = InetAddressAndPort.getByName("127.0.0.2");
        peer2 = InetAddressAndPort.getByName("127.0.0.3");
        setRing();

        // the node in gossip mode, as it starts, with the listeners that follow it; tables read from the schema tables
        // have no epoch
        Keyspaces keyspaces = ClusterMetadata.current().schema.getKeyspaces();
        for (String name : new String[]{ KEYSPACE, KEYSPACE_RF })
        {
            KeyspaceMetadata keyspace = keyspaces.getNullable(name);
            Tables tables = Tables.of(Iterables.transform(keyspace.tables, table -> table.unbuild().epoch(Epoch.EMPTY).build()));
            keyspaces = keyspaces.withAddedOrUpdated(keyspace.withSwapped(tables));
        }
        DistributedSchema schema = DistributedSchema.fromSystemTables(keyspaces, UUID.randomUUID());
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
        ShardBoundaries splits = cfs.localRangeSplits(4);
        assertSame(localRanges, cfs.getDiskBoundaries().getLocalRanges());
        // a token this node owns until peer2 joins
        Token token = new Murmur3Partitioner.LongToken(PEER2_TOKEN - 1);
        ReplicaPlan.ForWrite plan = writePlan(ClusterMetadata.current(), token);
        assertTrue(plan.liveAndDown().endpoints().contains(FBUtilities.getBroadcastAddressAndPort()));

        states.put(peer2, normalState(new UUID(0, 3), PEER2_TOKEN));
        ClusterMetadata published = publish(null);

        assertEquals(Epoch.UPGRADE_GOSSIP, published.epoch);
        assertNotEquals(localRanges.getRanges(), cfs.getLocalRanges().getRanges());
        assertEquals(published.localWriteRanges(Keyspace.open(KEYSPACE).getMetadata()).ranges().size(), cfs.getLocalRanges().getRanges().size());
        assertSame(cfs.getLocalRanges(), cfs.getDiskBoundaries().getLocalRanges());
        assertNotEquals(splits, cfs.localRangeSplits(4));
        assertThatThrownBy(() -> plan.stillAppliesTo(published)).isInstanceOf(IllegalStateException.class)
                                                                .hasMessageContaining("the ring has changed");
    }

    @Test
    public void testLocalRangesChangedWhileComputed() throws Throwable
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("ring");
        List<Splitter.WeightedRange> before = cfs.getLocalRanges().getRanges();
        cfs.invalidateLocalRangesAndDiskBoundaries();

        // peer2 joins after the ranges are computed from the metadata, before they are returned
        ClusterMetadata unchanged = ClusterMetadata.current();
        injectedAction.set(() -> {
            states.put(peer2, normalState(new UUID(0, 3), PEER2_TOKEN));
            publisher.submit(p -> p.publish(null, () -> {}));
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            while (ClusterMetadata.current() == unchanged && System.nanoTime() < deadline)
                Thread.yield();
        });
        Injection injection = Injections.newCustom("publish_while_computing_local_ranges")
                                        .add(InvokePointBuilder.newInvokePoint().onClass(DiskBoundaryManager.class).onMethod("getLocalRanges").atExit())
                                        .add(ActionBuilder.newActionBuilder().actions().doAction(GossipModeMetadataConsumersTest.class.getName() + ".runInjectedAction()"))
                                        .build();
        Injections.inject(injection);
        try
        {
            List<Splitter.WeightedRange> ranges = cfs.getLocalRanges().getRanges();
            assertNull("the ring didn't change while the ranges were computed", injectedAction.get());
            assertNotEquals(before, ranges);
            assertEquals(ClusterMetadata.current().localWriteRanges(Keyspace.open(KEYSPACE).getMetadata()).ranges().size(), ranges.size());
        }
        finally
        {
            injection.disable();
        }
    }

    @SuppressWarnings("unused")
    public static void runInjectedAction()
    {
        Runnable action = injectedAction.get();
        injectedAction.remove();
        if (action != null)
            action.run();
    }

    @Test
    public void testLocationOfReusedAddress()
    {
        Locator locator = new Locator(RegistrationStatus.instance, FBUtilities.getBroadcastAddressAndPort(), () -> Location.UNKNOWN);
        assertEquals("datacenter1", locator.location(peer1).datacenter);

        // another node, in another datacenter, now has peer1's address
        states.put(peer1, normalState(new UUID(0, 4), PEER1_TOKEN, "datacenter2"));
        ClusterMetadata published = publish(null);
        assertEquals("datacenter2", published.directory.location(published.directory.peerId(peer1)).datacenter);
        assertEquals("datacenter2", locator.location(peer1).datacenter);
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

    @Test
    public void testReplicationChange()
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE_RF).getColumnFamilyStore("replicated");
        SortedLocalRanges localRanges = cfs.getLocalRanges();

        KeyspaceMetadata keyspace = ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE_RF);
        ClusterMetadata published = publish(withKeyspace(keyspace.withSwapped(KeyspaceParams.simple(2))));

        assertEquals(2, Keyspace.open(KEYSPACE_RF).getReplicationStrategy().getReplicationFactor().allReplicas);
        // this node replicates the whole ring
        assertEquals(published.localWriteRanges(Keyspace.open(KEYSPACE_RF).getMetadata()).ranges(),
                     published.placement(KeyspaceParams.simple(2).replication).writes.byEndpoint().get(FBUtilities.getBroadcastAddressAndPort()).ranges());
        assertNotEquals(localRanges.getRanges(), cfs.getLocalRanges().getRanges());
    }

    @Test
    public void testPreparedStatementsOfChangedTable()
    {
        String selectAll = "SELECT * FROM " + KEYSPACE + ".statements WHERE key = ?";
        MD5Digest id = QueryProcessor.instance.prepare(selectAll, ClientState.forInternalCalls()).statementId;
        assertNotNull(QueryProcessor.instance.getPrepared(id));

        TableMetadata table = table("statements");
        publish(withTable(table.unbuild().addRegularColumn("added", Int32Type.instance).build()));
        assertNull(QueryProcessor.instance.getPrepared(id));

        String selectAdded = "SELECT added FROM " + KEYSPACE + ".statements WHERE key = ?";
        MD5Digest addedId = QueryProcessor.instance.prepare(selectAdded, ClientState.forInternalCalls()).statementId;
        assertNotNull(QueryProcessor.instance.getPrepared(addedId));
        publish(withTable(table("statements").unbuild().removeRegularOrStaticColumn(ColumnIdentifier.getInterned("added", true)).build()));
        assertNull(QueryProcessor.instance.getPrepared(addedId));
    }

    @Test
    public void testTableRefsOfChangedTable()
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("refs");
        TableMetadata table = cfs.metadata();
        cfs.setCrcCheckChance(0.5);
        assertEquals(0.5, cfs.metadata.getLocal().params.crcCheckChance, 0);

        // during the publication: the store is reloaded before the schema holds the change
        TableMetadata updated = table.unbuild().addRegularColumn("added", Int32Type.instance).build();
        assertEquals(Epoch.EMPTY, updated.epoch);
        cfs.reload(updated);
        assertSame(updated, cfs.metadata());

        publish(withTable(updated));
        assertNotNull(cfs.metadata().getColumn(ColumnIdentifier.getInterned("added", true)));
        assertNotNull(cfs.metadata.getLocal().getColumn(ColumnIdentifier.getInterned("added", true)));

        // a later change replaces the published one
        TableMetadata later = table("refs").unbuild().gcGraceSeconds(1234).build();
        publish(withTable(later));
        assertEquals(1234, cfs.metadata().params.gcGraceSeconds);
        assertEquals(1234, cfs.metadata.getLocal().params.gcGraceSeconds);
    }

    @Test
    public void testIndexTableOfChangedTable()
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("indexed");
        ColumnFamilyStore indexCfs = cfs.indexManager.getAllIndexColumnFamilyStores().iterator().next();
        TableMetadata updated = cfs.metadata().unbuild().defaultTimeToLive(4321).build();

        cfs.reload(updated);
        assertEquals(4321, indexCfs.metadata().params.defaultTimeToLive);

        publish(withTable(updated));
        assertEquals(4321, indexCfs.metadata().params.defaultTimeToLive);
    }

    @Test
    public void testSettledRangesOfRemoteLeave()
    {
        states.put(peer2, normalState(new UUID(0, 3), PEER2_TOKEN));
        publish(null);
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("ring");
        KeyspaceMetadata keyspace = Keyspace.open(KEYSPACE).getMetadata();
        Set<Range<Token>> before = ranges(cfs.getDiskBoundaries().getLocalRanges());
        // peer2's range, which this node gains once peer2 has left
        Token token = new Murmur3Partitioner.LongToken(PEER2_TOKEN - 1);
        assertFalse(ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), keyspace, token).all().endpoints().contains(FBUtilities.getBroadcastAddressAndPort()));

        states.put(peer2, leavingState(new UUID(0, 3), PEER2_TOKEN));
        ClusterMetadata leaving = publish(null);
        ReplicaLayout.ForTokenWrite layout = ReplicaLayout.forTokenWriteLiveAndDown(leaving, keyspace, token);
        assertEquals(Collections.singleton(peer2), layout.natural().endpoints());
        assertEquals(Collections.singleton(FBUtilities.getBroadcastAddressAndPort()), layout.pending().endpoints());

        Set<Range<Token>> settled = ranges(cfs.getDiskBoundaries().getLocalRanges());
        assertNotEquals(before, settled);
        states.remove(peer2);
        ClusterMetadata left = GossipHelper.fromEndpointStates(states, Murmur3Partitioner.instance, leaving.schema);
        assertEquals(left.localWriteRanges(keyspace).ranges(), leaving.localWriteRangesAllSettled(keyspace).ranges());
        assertEquals(new HashSet<>(left.localWriteRanges(keyspace).ranges()), settled);
    }

    @Test
    public void testReplicationChangeDuringLeave()
    {
        states.put(peer2, leavingState(new UUID(0, 3), PEER2_TOKEN));
        publish(null);
        KeyspaceMetadata keyspace = ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE_RF);
        ClusterMetadata published = publish(withKeyspace(keyspace.withSwapped(KeyspaceParams.simple(2))));
        try
        {
            KeyspaceMetadata altered = published.schema.getKeyspaceMetadata(KEYSPACE_RF);
            // peer1's range: peer1 and peer2 replicate it, and this node once peer2 has left
            Token token = new Murmur3Partitioner.LongToken(PEER1_TOKEN - 1);
            ReplicaLayout.ForTokenWrite layout = ReplicaLayout.forTokenWriteLiveAndDown(published, altered, token);
            assertEquals(ImmutableSet.of(peer1, peer2), layout.natural().endpoints());
            assertEquals(Collections.singleton(FBUtilities.getBroadcastAddressAndPort()), layout.pending().endpoints());
            // with two nodes left, this node replicates the whole ring
            Token minimum = published.tokenMap.partitioner().getMinimumToken();
            assertEquals(new Range<>(minimum, minimum), Iterables.getOnlyElement(Range.normalize(published.localWriteRangesAllSettled(altered).ranges())));
        }
        finally
        {
            publish(withKeyspace(keyspace));
        }
    }

    @Test
    public void testJoinerSortingFirstDuringLeave()
    {
        states.put(peer2, normalState(new UUID(0, 3), PEER2_TOKEN));
        states.put(peer1, leavingState(new UUID(0, 2), PEER1_TOKEN));
        ClusterMetadata leaving = publish(null);
        KeyspaceMetadata keyspace = Keyspace.open(KEYSPACE).getMetadata();
        Token token = new Murmur3Partitioner.LongToken(PEER1_TOKEN - 1);
        ReplicaLayout.ForTokenWrite before = ReplicaLayout.forTokenWriteLiveAndDown(leaving, keyspace, token);
        assertEquals(Collections.singleton(peer2), before.pending().endpoints());

        // a new node whose host id sorts first renumbers the others
        InetAddressAndPort joiner = InetAddressAndPort.getByNameUnchecked("127.0.0.4");
        EndpointState registered = new EndpointState(new HeartBeatState(1, 0));
        registered.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(new UUID(0, 0)));
        registered.addApplicationState(ApplicationState.DC, vvf.datacenter("datacenter1"));
        registered.addApplicationState(ApplicationState.RACK, vvf.rack("rack1"));
        states.put(joiner, registered);
        ClusterMetadata joined = publish(null);
        assertNotEquals(leaving.directory.peerId(peer1), joined.directory.peerId(peer1));
        ReplicaLayout.ForTokenWrite after = ReplicaLayout.forTokenWriteLiveAndDown(joined, keyspace, token);
        assertEquals(before.natural().endpoints(), after.natural().endpoints());
        assertEquals(before.pending().endpoints(), after.pending().endpoints());
        assertEquals(leaving.localWriteRangesAllSettled(keyspace).ranges(), joined.localWriteRangesAllSettled(keyspace).ranges());
    }

    private static Set<Range<Token>> ranges(SortedLocalRanges localRanges)
    {
        Set<Range<Token>> ranges = new HashSet<>();
        localRanges.getRanges().forEach(range -> ranges.add(range.range()));
        return ranges;
    }

    private static ReplicaPlan.ForWrite writePlan(ClusterMetadata metadata, Token token)
    {
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        return ReplicaPlans.forWrite(metadata,
                                     keyspace,
                                     ConsistencyLevel.ONE,
                                     cm -> ReplicaLayout.forTokenWriteLiveAndDown(cm, keyspace, token),
                                     replica -> true,
                                     ReplicaPlans.writeAll);
    }

    private static TableMetadata table(String name)
    {
        return ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE).getTableOrViewNullable(name);
    }

    private static UnaryOperator<DistributedSchema> withTable(TableMetadata table)
    {
        return schema -> {
            KeyspaceMetadata keyspace = schema.getKeyspaceMetadata(table.keyspace);
            return withKeyspace(keyspace.withSwapped(keyspace.tables.withSwapped(table))).apply(schema);
        };
    }

    private static UnaryOperator<DistributedSchema> withKeyspace(KeyspaceMetadata keyspace)
    {
        return schema -> DistributedSchema.fromSystemTables(schema.getKeyspaces().withAddedOrUpdated(keyspace), UUID.randomUUID());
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
        return normalState(hostId, token, "datacenter1");
    }

    private static EndpointState leavingState(UUID hostId, long token)
    {
        EndpointState state = normalState(hostId, token);
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.leaving(Collections.singleton(new Murmur3Partitioner.LongToken(token))));
        return state;
    }

    private static EndpointState normalState(UUID hostId, long token, String datacenter)
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 0));
        Token t = new Murmur3Partitioner.LongToken(token);
        state.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(hostId));
        state.addApplicationState(ApplicationState.DC, vvf.datacenter(datacenter));
        state.addApplicationState(ApplicationState.RACK, vvf.rack("rack1"));
        state.addApplicationState(ApplicationState.RELEASE_VERSION, vvf.releaseVersion());
        state.addApplicationState(ApplicationState.NET_VERSION, vvf.networkVersion());
        state.addApplicationState(ApplicationState.TOKENS, vvf.tokens(Collections.singleton(t)));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.normal(Collections.singleton(t)));
        return state;
    }
}
