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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageDelivery;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Indexes;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.MemtableParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.SchemaPullVerbHandler;
import org.apache.cassandra.schema.SchemaTransformation;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos;
import org.apache.cassandra.service.accord.topology.FastPathStrategy;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationState;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.CMSMembership;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.StubClusterMetadataService;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.listeners.PlacementsChangeListener;
import org.apache.cassandra.tcm.listeners.SchemaListener;
import org.apache.cassandra.tcm.listeners.UpgradeMigrationListener;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.TokenMap;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.tcm.sequences.InProgressSequences;
import org.apache.cassandra.tcm.sequences.LockedRanges;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.config.CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE;
import static org.apache.cassandra.config.CassandraRelevantProperties.MIGRATION_DELAY;
import static org.apache.cassandra.net.MockMessagingService.all;
import static org.apache.cassandra.net.MockMessagingService.to;
import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.apache.cassandra.net.Verb.SCHEMA_PULL_REQ;
import static org.apache.cassandra.net.Verb.SCHEMA_PUSH_REQ;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * Schema changes of a node before its first epoch: local changes and changes from peers are written to the schema
 * tables and published all or nothing, local changes are pushed to the peers this node exchanges schema with, and a
 * DataStax 5.0 peer whose schema version still differs after a pull gets the whole schema pushed.
 */
public class GossipSchemaCoordinatorTest
{
    private static final String KEYSPACE = "gossip_mode_schema";
    private static final String TABLE = "t";
    private static final long LOCAL_TOKEN = 0;

    private static VersionedValue.VersionedValueFactory vvf;
    private static final Map<InetAddressAndPort, EndpointState> states = new ConcurrentHashMap<>();
    private static final AtomicBoolean fenced = new AtomicBoolean();
    private static GossipMetadataPublisher publisher;
    private static GossipSchemaCoordinator coordinator;
    private static InetAddressAndPort datastax50;
    private static InetAddressAndPort datastax60;
    private static InetAddressAndPort apache50;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.daemonInitialization();
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        MIGRATION_DELAY.setInt(0);

        vvf = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);
        states.put(FBUtilities.getBroadcastAddressAndPort(), normalState(new UUID(0, 1), LOCAL_TOKEN));
        datastax50 = peer("127.0.0.2", MessagingService.VERSION_DS_20, 1);
        datastax60 = peer("127.0.0.3", MessagingService.VERSION_DS_30, 2);
        apache50 = peer("127.0.0.4", MessagingService.VERSION_50, 3);

        // the node in gossip mode, as it starts, with the listeners that follow it
        DistributedSchema schema = DistributedSchema.fromSystemTables();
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
        publisher = new GossipMetadataPublisher(() -> log, () -> states, endpoint -> false, fenced::get);
        coordinator = new GossipSchemaCoordinator(MessagingService.instance(), () -> publisher, 3);
    }

    @After
    public void tearDown() throws Exception
    {
        fenced.set(false);
        // pushes and pulls a test queued are sent before the next test
        Stage.MIGRATION.submit(() -> {}).get(30, TimeUnit.SECONDS);
        publisher.runBlocking(p -> null);
        MockMessagingService.cleanup();
    }

    @Test
    public void testLocalChange() throws Exception
    {
        MockMessagingSpy toDataStax50 = MockMessagingService.when(all(verb(SCHEMA_PUSH_REQ), to(datastax50))).dontReply();
        MockMessagingSpy toDataStax60 = MockMessagingService.when(all(verb(SCHEMA_PUSH_REQ), to(datastax60))).dontReply();
        MockMessagingSpy toApache50 = MockMessagingService.when(all(verb(SCHEMA_PUSH_REQ), to(apache50))).dontReply();
        TableMetadata table = SchemaLoader.standardCFMD(KEYSPACE, "created").build();

        ClusterMetadata published = submit(metadata -> metadata.schema.getKeyspaces().withAddedOrUpdated(withTable(metadata, table)));

        assertSame(published, ClusterMetadata.current());
        assertEquals(Epoch.UPGRADE_GOSSIP, published.epoch);
        assertEquals(SchemaKeyspace.calculateSchemaDigest(), published.schema.getVersion());
        assertNotNull(Keyspace.open(KEYSPACE).getColumnFamilyStore("created"));
        // the version a peer and a restart give the table they load from the schema tables
        TableMetadata loaded = SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).tables.getNullable("created");
        assertEquals(loaded.epoch, published.schema.getTableMetadata(KEYSPACE, "created").epoch);

        for (MockMessagingSpy pushes : new MockMessagingSpy[]{ toDataStax50, toDataStax60 })
        {
            @SuppressWarnings("unchecked")
            Collection<Mutation> mutations = (Collection<Mutation>) pushes.captureMessageOut().get(10, TimeUnit.SECONDS).payload;
            assertEquals(SchemaKeyspace.affectedKeyspaces(mutations), Collections.singleton(KEYSPACE));
        }
        assertThat(toApache50.interceptNoMsg(200, TimeUnit.MILLISECONDS).get(1, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    public void testNoSchemaExchangedWithDse6Nodes() throws Exception
    {
        assertNoSchemaExchangedWithDseNodes(StorageCompatibilityMode.DSE_6_8);
    }

    @Test
    public void testNoSchemaExchangedWithDse51Nodes() throws Exception
    {
        assertNoSchemaExchangedWithDseNodes(StorageCompatibilityMode.DSE_5_1);
    }

    private void assertNoSchemaExchangedWithDseNodes(StorageCompatibilityMode dseMode) throws Exception
    {
        InetAddressAndPort dse = InetAddressAndPort.getByName("127.0.0.31");
        InetAddressAndPort notNegotiated = InetAddressAndPort.getByName("127.0.0.32");
        InetAddressAndPort unknown = InetAddressAndPort.getByName("127.0.0.33");
        Map<InetAddressAndPort, Message<?>> answers = new ConcurrentHashMap<>();
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
        MessagingService.instance().versions.set(dse, MessagingService.VERSION_3014);
        MessagingService.instance().versions.set(notNegotiated, MessagingService.VERSION_40);
        MessagingService.instance().outboundSink.add((message, to, type) -> {
            answers.put(to, message);
            return false;
        });
        try
        {
            long pulls = DseCompatRefusals.count(SchemaPullVerbHandler.SCHEMA_PULL_WITHOUT_SCHEMA);
            long pushes = DseCompatRefusals.count(GossipSchemaCoordinator.SCHEMA_PUSH_IGNORED);
            for (InetAddressAndPort from : new InetAddressAndPort[]{ dse, notNegotiated, unknown, datastax60 })
                SchemaPullVerbHandler.instance.doVerb(Message.builder(SCHEMA_PULL_REQ, NoPayload.noPayload).from(from).withId(1).build());
            assertEquals(Verb.SCHEMA_PULL_RSP, answers.get(dse).verb());
            assertEquals(Collections.emptyList(), answers.get(dse).payload);
            assertEquals(Verb.FAILURE_RSP, answers.get(notNegotiated).verb());
            assertEquals(Verb.FAILURE_RSP, answers.get(unknown).verb());
            assertThat((Collection<?>) answers.get(datastax60).payload).isNotEmpty();
            assertEquals(pulls + 1, DseCompatRefusals.count(SchemaPullVerbHandler.SCHEMA_PULL_WITHOUT_SCHEMA));

            ClusterMetadata before = ClusterMetadata.current();
            TableMetadata table = before.schema.getTableMetadata(KEYSPACE, TABLE);
            String pushed = "pushed_in_" + dseMode.name().toLowerCase();
            Collection<Mutation> change = peerChange(before, SchemaLoader.standardCFMD(KEYSPACE, pushed).build(), table);
            coordinator.applyPushed(dse, change);
            assertSame(before, ClusterMetadata.current());
            assertEquals(pushes + 1, DseCompatRefusals.count(GossipSchemaCoordinator.SCHEMA_PUSH_IGNORED));
            coordinator.applyPushed(datastax60, change);
            assertNotNull(ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, pushed));
            assertEquals(pushes + 1, DseCompatRefusals.count(GossipSchemaCoordinator.SCHEMA_PUSH_IGNORED));
        }
        finally
        {
            MessagingService.instance().versions.reset(dse);
            MessagingService.instance().versions.reset(notNegotiated);
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void testInvalidChangeFromPeerChangesNothing()
    {
        ClusterMetadata before = ClusterMetadata.current();
        UUID digest = SchemaKeyspace.calculateSchemaDigest();
        TableMetadata table = before.schema.getTableMetadata(KEYSPACE, TABLE);
        TableMetadata created = SchemaLoader.standardCFMD(KEYSPACE, "from_peer").build();

        // a new table and an incompatible change of a column type
        TableMetadata incompatible = withValueType(table, Int32Type.instance);
        assertThatThrownBy(() -> coordinator.applyMutations(peerChange(before, created, incompatible), false)).isInstanceOf(ConfigurationException.class);
        assertSame(before, ClusterMetadata.current());
        assertEquals(digest, SchemaKeyspace.calculateSchemaDigest());
        assertNull(SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).tables.getNullable("from_peer"));

        TableMetadata compatible = table.unbuild().addRegularColumn("added", UTF8Type.instance).build();
        ClusterMetadata published = coordinator.applyMutations(peerChange(before, created, compatible), false);
        assertSame(published, ClusterMetadata.current());
        assertNotNull(published.schema.getTableMetadata(KEYSPACE, "from_peer"));
        assertNotNull(published.schema.getTableMetadata(KEYSPACE, TABLE).getColumn(UTF8Type.instance.decompose("added")));
        assertEquals(SchemaKeyspace.calculateSchemaDigest(), published.schema.getVersion());
    }

    @Test
    public void testTableAndViewInOneChangeFromPeer()
    {
        boolean viewsEnabled = DatabaseDescriptor.getMaterializedViewsEnabled();
        DatabaseDescriptor.setMaterializedViewsEnabled(true);
        try
        {
            Keyspaces before = ClusterMetadata.current().schema.getKeyspaces();
            execute("CREATE TABLE %s.base (k int PRIMARY KEY, v int)");
            Keyspaces after = execute("CREATE MATERIALIZED VIEW %1$s.mv AS SELECT * FROM %1$s.base WHERE v IS NOT NULL AND k IS NOT NULL PRIMARY KEY (v, k)").schema.getKeyspaces();
            execute("DROP MATERIALIZED VIEW %s.mv");
            execute("DROP TABLE %s.base");

            coordinator.applyMutations(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(before, after), FBUtilities.timestampMicros()), false);
            assertNotNull(Keyspace.open(KEYSPACE).viewManager.getByName("mv"));
            execute("DROP MATERIALIZED VIEW %s.mv");
            execute("DROP TABLE %s.base");
        }
        finally
        {
            DatabaseDescriptor.setMaterializedViewsEnabled(viewsEnabled);
        }
    }

    @Test
    public void testViewInDseFormatFromPeer()
    {
        boolean viewsEnabled = DatabaseDescriptor.getMaterializedViewsEnabled();
        DatabaseDescriptor.setMaterializedViewsEnabled(true);
        try
        {
            Keyspaces before = ClusterMetadata.current().schema.getKeyspaces();
            execute("CREATE TABLE %s.base (k int PRIMARY KEY, v int)");
            Keyspaces after = execute("CREATE MATERIALIZED VIEW %1$s.mv AS SELECT * FROM %1$s.base WHERE v IS NOT NULL AND k IS NOT NULL PRIMARY KEY (v, k)").schema.getKeyspaces();
            execute("DROP MATERIALIZED VIEW %s.mv");
            execute("DROP TABLE %s.base");

            ClusterMetadata dropped = ClusterMetadata.current();
            UUID digest = SchemaKeyspace.calculateSchemaDigest();
            long timestamp = FBUtilities.timestampMicros();
            List<Mutation> mutations = new ArrayList<>(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(before, after), timestamp));
            TableMetadata views = Schema.instance.getTableMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.VIEWS);
            mutations.add(new RowUpdateBuilder(views, timestamp, KEYSPACE).clustering("mv").add("version", 1).build());
            assertThatThrownBy(() -> coordinator.applyMutations(mutations, false))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage("Materialized view " + KEYSPACE + ".mv is in the format of DSE 6.7 and later, which this release doesn't support");
            assertSame(dropped, ClusterMetadata.current());
            assertEquals(digest, SchemaKeyspace.calculateSchemaDigest());
        }
        finally
        {
            DatabaseDescriptor.setMaterializedViewsEnabled(viewsEnabled);
        }
    }

    @Test
    public void testPeerChangeThatFailsNotPulledAgain() throws Exception
    {
        ClusterMetadata before = ClusterMetadata.current();
        TableMetadata table = before.schema.getTableMetadata(KEYSPACE, TABLE);
        TableMetadata created = SchemaLoader.standardCFMD(KEYSPACE, "pulled").build();
        Collection<Mutation> invalid = peerChange(before, created, withValueType(table, Int32Type.instance));
        Collection<Mutation> valid = peerChange(before, created, table);

        CountDownLatch firstPulled = new CountDownLatch(1);
        CountDownLatch pulled = new CountDownLatch(2);
        GossipSchemaCoordinator pulling = coordinatorCounting(datastax60, firstPulled, pulled, new ConcurrentHashMap<>(), () -> publisher);
        MockMessagingSpy pulls = MockMessagingService.when(all(verb(SCHEMA_PULL_REQ), to(datastax60))).respond((request, to) -> request.responseWith(invalid));
        UUID invalidVersion = UUID.randomUUID();
        pulling.reportEndpointVersion(datastax60, invalidVersion).get(10, TimeUnit.SECONDS);
        pulls.captureMessageOut().get(10, TimeUnit.SECONDS);
        assertTrue(firstPulled.await(10, TimeUnit.SECONDS));
        assertSame(before, ClusterMetadata.current());
        pulling.pullUnreceivedSchemaVersions();
        assertThat(pulls.interceptNoMsg(500, TimeUnit.MILLISECONDS).get(1, TimeUnit.SECONDS)).isTrue();
        assertSame(before, ClusterMetadata.current());

        MockMessagingService.cleanup();
        pulls = MockMessagingService.when(all(verb(SCHEMA_PULL_REQ), to(datastax60))).respond((request, to) -> request.responseWith(valid));
        pulling.reportEndpointVersion(datastax60, UUID.randomUUID()).get(10, TimeUnit.SECONDS);
        pulls.captureMessageOut().get(10, TimeUnit.SECONDS);
        assertTrue(pulled.await(10, TimeUnit.SECONDS));
        assertNotNull(ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, "pulled"));
    }

    @Test
    public void testQueuedChangesUseCurrentSchema() throws Exception
    {
        CountDownLatch release = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        try
        {
            holdPublisher(release);
            for (String column : new String[]{ "first", "second" })
            {
                Thread thread = new Thread(() -> {
                    try
                    {
                        submit(metadata -> {
                            TableMetadata table = metadata.schema.getTableMetadata(KEYSPACE, TABLE);
                            return metadata.schema.getKeyspaces().withAddedOrUpdated(withTable(metadata, table.unbuild().addRegularColumn(column, UTF8Type.instance).build()));
                        });
                    }
                    catch (Throwable t)
                    {
                        failures.add(t);
                    }
                });
                thread.start();
                threads.add(thread);
            }
            // both changes wait for the publisher
            await().atMost(10, TimeUnit.SECONDS).until(() -> threads.stream().allMatch(thread -> waitsIn(thread, "runBlocking")));
        }
        finally
        {
            release.countDown();
        }
        for (Thread thread : threads)
        {
            thread.join(TimeUnit.SECONDS.toMillis(30));
            assertFalse(thread.isAlive());
        }
        assertThat(failures).isEmpty();

        for (TableMetadata table : new TableMetadata[]{ ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, TABLE),
                                                        SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).tables.getNullable(TABLE) })
        {
            assertNotNull(table.getColumn(UTF8Type.instance.decompose("first")));
            assertNotNull(table.getColumn(UTF8Type.instance.decompose("second")));
        }
    }

    @Test
    public void testFencedChangeWaits() throws Exception
    {
        TableMetadata waiting = SchemaLoader.standardCFMD(KEYSPACE, "waiting").build();
        fenced.set(true);
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        Thread thread = new Thread(() -> {
            try
            {
                submit(metadata -> metadata.schema.getKeyspaces().withAddedOrUpdated(withTable(metadata, waiting)));
            }
            catch (Throwable t)
            {
                failures.add(t);
            }
        });
        thread.start();
        FBUtilities.sleepQuietly(500);
        assertTrue(thread.isAlive());
        assertNull(ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, "waiting"));
        fenced.set(false);
        thread.join(TimeUnit.SECONDS.toMillis(30));
        assertThat(failures).isEmpty();
        assertNotNull(ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, "waiting"));

        long timeout = DatabaseDescriptor.getRpcTimeout(TimeUnit.MILLISECONDS);
        DatabaseDescriptor.setRpcTimeout(500);
        fenced.set(true);
        try
        {
            TableMetadata refused = SchemaLoader.standardCFMD(KEYSPACE, "refused").build();
            assertThatThrownBy(() -> submit(metadata -> metadata.schema.getKeyspaces().withAddedOrUpdated(withTable(metadata, refused))))
            .isInstanceOf(OverloadedException.class);
            assertNull(SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).tables.getNullable("refused"));
        }
        finally
        {
            DatabaseDescriptor.setRpcTimeout(timeout);
        }
    }

    @Test
    public void testWholeSchemaPushedToDataStax50Peer() throws Exception
    {
        UntypedResultSet written = QueryProcessor.executeInternal(String.format("SELECT writetime(durable_writes) AS ts FROM %s.%s WHERE keyspace_name = ?",
                                                                                SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.KEYSPACES),
                                                                  KEYSPACE);
        long timestamp = written.one().getLong("ts");

        MockMessagingService.when(all(verb(SCHEMA_PULL_REQ), to(datastax50))).respond((request, to) -> request.responseWith(Collections.<Mutation>emptyList()));
        MockMessagingSpy pushes = MockMessagingService.when(all(verb(SCHEMA_PUSH_REQ), to(datastax50))).dontReply();
        coordinator.reportEndpointVersion(datastax50, UUID.randomUUID()).get(10, TimeUnit.SECONDS);

        @SuppressWarnings("unchecked")
        Collection<Mutation> mutations = (Collection<Mutation>) pushes.captureMessageOut().get(10, TimeUnit.SECONDS).payload;
        assertEquals(SchemaKeyspace.convertSchemaToMutations().size(), mutations.size());
        Mutation keyspace = null;
        for (Mutation mutation : mutations)
        {
            String name = UTF8Type.instance.compose(mutation.key().getKey());
            assertThat(name).isNotEqualTo(SchemaConstants.METADATA_KEYSPACE_NAME);
            if (name.equals(KEYSPACE))
                keyspace = mutation;
        }
        assertNotNull(keyspace);
        PartitionUpdate keyspaceRow = keyspace.getPartitionUpdate(SchemaKeyspace.metadata().tables.getNullable(SchemaKeyspaceTables.KEYSPACES));
        assertEquals(timestamp, keyspaceRow.maxTimestamp());
    }

    @Test
    public void testWholeSchemaPushedToDataStax50PeerOfAVersionPulledFromAnother() throws Exception
    {
        UUID version = UUID.randomUUID();
        MockMessagingService.when(all(verb(SCHEMA_PULL_REQ), to(datastax50))).dontReply();
        MockMessagingService.when(all(verb(SCHEMA_PULL_REQ), to(datastax60))).respond((request, to) -> request.responseWith(Collections.<Mutation>emptyList()));
        MockMessagingSpy pushes = MockMessagingService.when(all(verb(SCHEMA_PUSH_REQ), to(datastax50))).dontReply();
        coordinator.reportEndpointVersion(datastax50, version);
        coordinator.reportEndpointVersion(datastax60, version).get(10, TimeUnit.SECONDS);
        pushes.captureMessageOut().get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testSchemaTheLayoutHolds()
    {
        execute("CREATE TYPE %s.address (street text, zip int)");
        execute("CREATE TABLE %s.held (k int, c int, v text, a frozen<address>, l list<int>, PRIMARY KEY (k, c)) " +
                "WITH CLUSTERING ORDER BY (c DESC) AND comment = 'held' AND gc_grace_seconds = 100 AND default_time_to_live = 10 " +
                "AND compaction = {'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T4'} AND caching = {'keys': 'NONE'} " +
                "AND speculative_retry = '99p' AND compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 32}");
        execute("CREATE INDEX held_v ON %s.held(v) USING 'sai'");
        execute("CREATE INDEX held_l ON %s.held(VALUES(l)) USING 'sai'");
        execute("ALTER TABLE %s.held ADD w int");
        execute("ALTER TABLE %s.held WITH comment = 'altered'");
        execute("CREATE FUNCTION %s.twice (input int) CALLED ON NULL INPUT RETURNS int DETERMINISTIC LANGUAGE java AS 'return input == null ? null : input * 2;'");
        execute("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1} AND durable_writes = false");
        execute("ALTER KEYSPACE system_auth WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");

        ClusterMetadata current = ClusterMetadata.current();
        assertEquals(SchemaKeyspace.calculateSchemaDigest(), current.schema.getVersion());
        assertEquals(current.schema.getKeyspaces(), DistributedSchema.fromSystemTables().getKeyspaces());
        assertEquals("altered", current.schema.getTableMetadata(KEYSPACE, "held").params.comment);
    }

    @Test
    public void testFunctionThatHidesMaskingFunction()
    {
        boolean maskingEnabled = DatabaseDescriptor.getDynamicDataMaskingEnabled();
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        try
        {
            execute("CREATE FUNCTION %s.m (v text) CALLED ON NULL INPUT RETURNS ascii LANGUAGE java AS 'return null;'");
            execute("CREATE TABLE %s.masked (k int PRIMARY KEY, v ascii MASKED WITH m())");
            assertThatThrownBy(() -> execute("CREATE FUNCTION %s.m (v blob) CALLED ON NULL INPUT RETURNS ascii LANGUAGE java AS 'return null;'"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("masks column 'v' of table '" + KEYSPACE + ".masked'");
            execute("CREATE FUNCTION %s.m (v blob) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return null;'");
            execute("DROP TABLE %s.masked");
        }
        finally
        {
            DatabaseDescriptor.setDynamicDataMaskingEnabled(maskingEnabled);
        }
    }

    @Test
    public void testFeaturesBeforeInitialization()
    {
        execute("CREATE TABLE %s.features (k int PRIMARY KEY, v int, fm frozen<map<int, int>>)");

        // need the metadata service whatever the layout
        assertRefused("ALTER TABLE %s.features WITH transactional_mode = 'full'", "transactional_mode");
        assertRefused("CREATE TABLE %s.constrained (k int PRIMARY KEY, v int CHECK v > 0)", "CHECK");
        assertRefused("ALTER KEYSPACE %s WITH fast_path = {'size': 2}", "fast_path");
        assertRefused("CREATE INDEX features_fm ON %s.features(KEYS(fm)) USING 'sai'", "frozen");

        // stored, but not loaded by the release of a layout before 6.0
        String[] features = { "ALTER TABLE %s.features WITH compression = {'class': 'ZstdDictionaryCompressor'}",
                              "CREATE INDEX features_v ON %s.features(v) USING 'sai' WITH OPTIONS = {'shards': '2'}" };
        String[] names = { "ZstdDictionaryCompressor", "shards" };
        for (int i = 0; i < features.length; i++)
        {
            if (SchemaKeyspace.layoutMode().isBefore(6))
            {
                assertRefused(features[i], names[i]);
            }
            else
            {
                execute(features[i]);
                assertEquals(SchemaKeyspace.calculateSchemaDigest(), ClusterMetadata.current().schema.getVersion());
            }
        }
    }

    private static void assertRefused(String feature, String name)
    {
        ClusterMetadata before = ClusterMetadata.current();
        UUID digest = SchemaKeyspace.calculateSchemaDigest();
        assertThatThrownBy(() -> execute(feature)).as(feature)
                                                  .isInstanceOf(InvalidRequestException.class)
                                                  .hasMessageContaining(name);
        assertSame(before, ClusterMetadata.current());
        assertEquals(digest, SchemaKeyspace.calculateSchemaDigest());
    }

    @Test
    public void testValuesTheSourceReleaseCantLoad()
    {
        TableMetadata.Builder table = TableMetadata.builder(KEYSPACE, "values")
                                                   .addPartitionKeyColumn("k", Int32Type.instance)
                                                   .addRegularColumn("v", Int32Type.instance)
                                                   .addRegularColumn("fm", MapType.getInstance(Int32Type.instance, Int32Type.instance, false));
        String sai = StorageAttachedIndex.class.getName();
        TableMetadata dictionary = table.build().unbuild().compression(CompressionParams.fromMap(Map.of("class", "ZstdDictionaryCompressor"))).build();
        TableMetadata shards = withIndex(table.build(), Map.of("class_name", sai, "target", "v", "shards", "2"));
        TableMetadata frozenKeys = withIndex(table.build(), Map.of("class_name", sai, "target", "keys(fm)"));
        TableMetadata sharded = table.build().unbuild().memtable(MemtableParams.get("skiplist_sharded")).build();
        TableMetadata stage2 = table.build().unbuild().memtable(MemtableParams.get("trie_stage2")).build();
        TableMetadata stage1 = table.build().unbuild().memtable(MemtableParams.get("trie_stage1")).build();

        TableMetadata fastPath = table.build().unbuild().params(table.build().params.unbuild().fastPath(FastPathStrategy.simple()).build()).build();

        for (StorageCompatibilityMode family : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_2, StorageCompatibilityMode.HCD_1, StorageCompatibilityMode.NONE })
        {
            assertCheckRefused(family, frozenKeys, "frozen collection");
            assertCheckRefused(family, fastPath, "fast_path");
        }
        for (StorageCompatibilityMode family : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_2, StorageCompatibilityMode.HCD_1 })
        {
            assertCheckRefused(family, dictionary, "ZstdDictionaryCompressor");
            assertCheckRefused(family, shards, "shards");
        }
        // the layouts with the memtable as a map
        for (StorageCompatibilityMode layout : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_1, StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
        {
            assertCheckRefused(layout, sharded, "skiplist_sharded");
            for (TableMetadata accepted : new TableMetadata[]{ table.build(), withIndex(table.build(), Map.of("class_name", sai, "target", "v")), stage1, stage2 })
                GossipSchemaGate.checkValues(layout, created(accepted));
        }
        for (TableMetadata accepted : new TableMetadata[]{ sharded, stage2 })
            GossipSchemaGate.checkValues(StorageCompatibilityMode.HCD_2, created(accepted));
        for (TableMetadata accepted : new TableMetadata[]{ dictionary, shards, sharded, stage2 })
            GossipSchemaGate.checkValues(StorageCompatibilityMode.NONE, created(accepted));
    }

    @Test
    public void testValuesApache50CantLoad()
    {
        StorageCompatibilityMode layout = StorageCompatibilityMode.CASSANDRA_5;
        TableMetadata table = TableMetadata.builder(KEYSPACE, "apache")
                                           .addPartitionKeyColumn("k", Int32Type.instance)
                                           .addRegularColumn("v", MapType.getInstance(Int32Type.instance, BytesType.instance, true))
                                           .build();
        String sai = StorageAttachedIndex.class.getName();
        TableMetadata keys = withIndex(table, Map.of("class_name", sai, "target", "keys(v)"));
        TableMetadata values = withIndex(table, Map.of("class_name", sai, "target", "values(v)"));
        GossipSchemaGate.checkValues(layout, created(keys));
        assertCheckRefused(layout, values, "blob values");
        GossipSchemaGate.checkValues(layout, created(table.unbuild().memtable(MemtableParams.get("trie_stage1")).build()));

        CompactionParams compaction = CompactionParams.fromMap(Map.of("class", "UnifiedCompactionStrategy", "min_sstable_size", "800MiB"));
        TableMetadata largeMinimum = table.unbuild().compaction(compaction).build();
        assertCheckRefused(layout, largeMinimum, "min_sstable_size 800MiB");
        GossipSchemaGate.checkValues(StorageCompatibilityMode.HCD_2, created(largeMinimum));
    }

    @Test
    public void testDroppedColumns()
    {
        execute("CREATE TABLE %s.drops (k int PRIMARY KEY, v int, w int)");
        execute("ALTER TABLE %s.drops DROP v");
        execute("ALTER TABLE %s.drops DROP w USING TIMESTAMP 1500000000000001");

        TableMetadata table = ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, "drops");
        assertNull(table.getColumn(UTF8Type.instance.decompose("v")));
        assertEquals(1500000000000001L, table.droppedColumns.get(UTF8Type.instance.decompose("w")).droppedTime);
        // the schema tables keep drop times in milliseconds
        TableMetadata reloaded = DistributedSchema.fromSystemTables().getTableMetadata(KEYSPACE, "drops");
        assertEquals(1500000000000000L, reloaded.droppedColumns.get(UTF8Type.instance.decompose("w")).droppedTime);
    }

    @Test
    public void testValueOfDroppedColumnAfterReadd()
    {
        execute("CREATE TABLE %s.readded (k int PRIMARY KEY, v int)");
        QueryProcessor.executeInternal(String.format("INSERT INTO %s.readded (k, v) VALUES (1, 77) USING TIMESTAMP 1500000000000001", KEYSPACE));
        Keyspace.open(KEYSPACE).getColumnFamilyStore("readded").forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        execute("ALTER TABLE %s.readded DROP v USING TIMESTAMP 1500000000000002");
        execute("ALTER TABLE %s.readded ADD v int");
        UntypedResultSet.Row row = QueryProcessor.executeInternal(String.format("SELECT v FROM %s.readded WHERE k = 1", KEYSPACE)).one();
        assertFalse(row.has("v"));
    }

    @Test
    public void testCdcWhereCdcIsDisabled()
    {
        boolean cdcEnabled = DatabaseDescriptor.isCDCEnabled();
        DatabaseDescriptor.setCDCEnabled(false);
        try
        {
            execute("CREATE TABLE %s.with_cdc (k int PRIMARY KEY, v int) WITH cdc = true");
            assertTrue(ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, "with_cdc").params.cdc);
            execute("CREATE MATERIALIZED VIEW %s.with_cdc_view AS SELECT * FROM %<s.with_cdc WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
            execute("ALTER MATERIALIZED VIEW %s.with_cdc_view WITH cdc = true");
            assertTrue(ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE).views.getNullable("with_cdc_view").metadata.params.cdc);
            assertEquals(SchemaKeyspace.calculateSchemaDigest(), ClusterMetadata.current().schema.getVersion());
        }
        finally
        {
            // the other tests change the keyspace with CDC as configured, which refuses cdc = true
            execute("DROP MATERIALIZED VIEW IF EXISTS %s.with_cdc_view");
            execute("DROP TABLE IF EXISTS %s.with_cdc");
            DatabaseDescriptor.setCDCEnabled(cdcEnabled);
        }
    }

    private static void assertCheckRefused(StorageCompatibilityMode family, TableMetadata table, String name)
    {
        assertThatThrownBy(() -> GossipSchemaGate.checkValues(family, created(table))).as("%s in %s", name, family)
                                                                                    .isInstanceOf(InvalidRequestException.class)
                                                                                    .hasMessageContaining(name)
                                                                                    .hasMessageContaining("until the cluster metadata service is initialized");
    }

    private static Keyspaces.KeyspacesDiff created(TableMetadata table)
    {
        KeyspaceMetadata keyspace = ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE);
        return Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.of(keyspace.withSwapped(keyspace.tables.with(table))));
    }

    @Test
    public void testResetLocalSchema() throws Exception
    {
        Collection<Mutation> peerSchema = SchemaKeyspace.convertSchemaToMutations();
        UUID peerVersion = SchemaKeyspace.calculateSchemaDigest();
        TableMetadata localOnly = SchemaLoader.standardCFMD(KEYSPACE, "local_only").build();
        submit(metadata -> metadata.schema.getKeyspaces().withAddedOrUpdated(withTable(metadata, localOnly)));
        for (InetAddressAndPort peer : new InetAddressAndPort[]{ datastax50, datastax60 })
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.injectApplicationState(peer, ApplicationState.SCHEMA, vvf.schema(peerVersion)));

        // a peer schema that can't be applied fails the reset and changes nothing
        ClusterMetadata before = ClusterMetadata.current();
        UUID digest = SchemaKeyspace.calculateSchemaDigest();
        TableMetadata table = before.schema.getTableMetadata(KEYSPACE, TABLE);
        Collection<Mutation> invalid = new ArrayList<>(peerSchema);
        invalid.addAll(peerChange(before, SchemaLoader.standardCFMD(KEYSPACE, "reset").build(), withValueType(table, Int32Type.instance)));
        // A late second invalid reply could reach the next reset. Only one peer answers this one.
        MockMessagingService.when(all(verb(SCHEMA_PULL_REQ), to(datastax50))).dontReply();
        MockMessagingService.when(all(verb(SCHEMA_PULL_REQ), to(datastax60))).respond((request, to) -> request.responseWith(invalid));
        Future<Void> failed = coordinator.requestReset();
        assertThatThrownBy(() -> failed.get(10, TimeUnit.SECONDS)).hasRootCauseInstanceOf(ConfigurationException.class);
        assertSame(before, ClusterMetadata.current());
        assertEquals(digest, SchemaKeyspace.calculateSchemaDigest());

        // the peer's schema replaces this node's
        MockMessagingService.cleanup();
        MockMessagingService.when(verb(SCHEMA_PULL_REQ)).respond((request, to) -> request.responseWith(peerSchema));
        coordinator.requestReset().get(10, TimeUnit.SECONDS);
        assertEquals(peerVersion, SchemaKeyspace.calculateSchemaDigest());
        assertEquals(peerVersion, ClusterMetadata.current().schema.getVersion());
        assertNull(ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, "local_only"));
    }

    @Test
    public void testResetGivenUpWithoutSchemaFromPeers() throws Exception
    {
        for (InetAddressAndPort peer : new InetAddressAndPort[]{ datastax50, datastax60 })
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.injectApplicationState(peer, ApplicationState.SCHEMA, vvf.schema(UUID.randomUUID())));
        MockMessagingService.when(verb(SCHEMA_PULL_REQ)).dontReply();
        assertThatThrownBy(() -> coordinator.resetLocalSchema(500)).hasMessageContaining("no schema received");

        // the node takes pushes and answers pulls with its schema again
        assertThat(coordinator.schemaMutations()).isNotEmpty();
        KeyspaceMetadata keyspace = ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE);
        KeyspaceMetadata withTable = keyspace.withSwapped(keyspace.tables.with(SchemaLoader.standardCFMD(KEYSPACE, "pushed_after_reset").build()));
        coordinator.applyPushed(datastax60, SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.of(withTable)), FBUtilities.timestampMicros()));
        assertNotNull(ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, "pushed_after_reset"));
    }

    /** A failed pull isn't sent again for a version that a reset discarded. */
    @Test
    public void testFailedPullNotSentAgainAfterReset() throws Exception
    {
        List<RequestCallback<?>> pulls = new CopyOnWriteArrayList<>();
        MessageDelivery messaging = (MessageDelivery) Proxy.newProxyInstance(MessageDelivery.class.getClassLoader(), new Class<?>[]{ MessageDelivery.class }, (proxy, method, args) -> {
            if (method.getName().equals("sendWithCallback"))
                pulls.add((RequestCallback<?>) args[2]);
            return null;
        });
        GossipSchemaCoordinator pulling = new GossipSchemaCoordinator(messaging, () -> publisher, 1);
        UUID version = UUID.randomUUID();
        pulling.reportEndpointVersion(datastax60, version).get(10, TimeUnit.SECONDS);
        pulling.reportEndpointVersion(datastax50, version).get(10, TimeUnit.SECONDS);
        assertThat(pulls).hasSize(1);

        // the reset follows the versions the peers gossip, and sends no pull for this node's own
        for (InetAddressAndPort peer : new InetAddressAndPort[]{ datastax50, datastax60 })
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.injectApplicationState(peer, ApplicationState.SCHEMA, vvf.schema(Schema.instance.getVersion())));
        pulling.reset();

        pulls.get(0).onFailure(datastax60, RequestFailure.TIMEOUT);
        Stage.MIGRATION.submit(() -> {}).get(10, TimeUnit.SECONDS);
        assertThat(pulls).hasSize(1);
    }

    @Test
    public void testPullResponsesDuringReset() throws Exception
    {
        for (Delivery delivery : Delivery.values())
        {
            ClusterMetadata base = ClusterMetadata.current();
            Collection<Mutation> schemaA = SchemaKeyspace.convertSchemaToMutations();
            TableMetadata onlyB = SchemaLoader.standardCFMD(KEYSPACE, "only_b_" + delivery.ordinal()).build();
            List<Mutation> schemaB = new ArrayList<>(schemaA);
            schemaB.addAll(peerChange(base, onlyB, base.schema.getTableMetadata(KEYSPACE, TABLE)));
            TableMetadata localOnly = SchemaLoader.standardCFMD(KEYSPACE, "reset_local_" + delivery.ordinal()).build();
            submit(metadata -> metadata.schema.getKeyspaces().withAddedOrUpdated(withTable(metadata, localOnly)));
            Gossiper.runInGossipStageBlocking(() -> {
                Gossiper.instance.injectApplicationState(datastax50, ApplicationState.SCHEMA, vvf.schema(UUID.randomUUID()));
                Gossiper.instance.injectApplicationState(datastax60, ApplicationState.SCHEMA, vvf.schema(UUID.randomUUID()));
            });

            CountDownLatch claimedA = new CountDownLatch(1);
            CountDownLatch completedA = new CountDownLatch(1);
            CountDownLatch completed = new CountDownLatch(2);
            CountDownLatch release = new CountDownLatch(1);
            Map<InetAddressAndPort, Thread> receiving = new ConcurrentHashMap<>();
            GossipSchemaCoordinator resetting = coordinatorCounting(datastax50, completedA, completed, receiving, () -> {
                // the response claiming the reset is held until the other response waits for it, when they arrive together
                if (claimedA.getCount() > 0)
                {
                    claimedA.countDown();
                    if (delivery == Delivery.MERGE_DURING_REPLACE)
                        await().atMost(10, TimeUnit.SECONDS).until(() -> waitsForReset(receiving.get(datastax60)));
                }
                return publisher;
            });
            MockMessagingService.when(all(verb(SCHEMA_PULL_REQ), to(datastax50))).respond((request, to) -> request.responseWith(schemaA));
            MockMessagingService.when(all(verb(SCHEMA_PULL_REQ), to(datastax60))).respond((request, to) -> {
                Uninterruptibles.awaitUninterruptibly(delivery == Delivery.SEQUENTIAL ? completedA : claimedA, 10, TimeUnit.SECONDS);
                return request.responseWith(schemaB);
            });
            try
            {
                if (delivery == Delivery.APPLIED_TOGETHER)
                    holdPublisher(release);
                Future<Void> reset = resetting.requestReset();
                if (delivery == Delivery.APPLIED_TOGETHER)
                {
                    await().atMost(10, TimeUnit.SECONDS).until(() -> waitsForReset(receiving.get(datastax60)));
                    release.countDown();
                }
                reset.get(20, TimeUnit.SECONDS);
            }
            finally
            {
                release.countDown();
                // both callbacks have run, also when the test fails
                assertTrue(completed.await(30, TimeUnit.SECONDS));
            }

            ClusterMetadata after = ClusterMetadata.current();
            assertEquals(delivery.name(), SchemaKeyspace.calculateSchemaDigest(), after.schema.getVersion());
            assertNull(delivery.name(), after.schema.getTableMetadata(KEYSPACE, localOnly.name));
            assertNotNull(delivery.name(), after.schema.getTableMetadata(KEYSPACE, onlyB.name));
            assertNotNull(delivery.name(), SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).tables.getNullable(onlyB.name));
            assertNull(delivery.name(), resetting.rejectedVersion(datastax50));
            assertNull(delivery.name(), resetting.rejectedVersion(datastax60));
            MockMessagingService.cleanup();
        }
    }

    /** How the two responses of a reset reach the coordinator. */
    private enum Delivery
    {
        // the other response arrives while the one replacing the schema is yet to be applied
        MERGE_DURING_REPLACE,
        // both are being applied together, behind a held publisher
        APPLIED_TOGETHER,
        // the other one arrives once the first has been handled
        SEQUENTIAL
    }

    @Test
    public void testResetWaitsForSchemaBeingApplied() throws Exception
    {
        Collection<Mutation> peerSchema = SchemaKeyspace.convertSchemaToMutations();
        UUID peerVersion = SchemaKeyspace.calculateSchemaDigest();
        TableMetadata localOnly = SchemaLoader.standardCFMD(KEYSPACE, "applying_local").build();
        submit(metadata -> metadata.schema.getKeyspaces().withAddedOrUpdated(withTable(metadata, localOnly)));
        for (InetAddressAndPort peer : new InetAddressAndPort[]{ datastax50, datastax60 })
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.injectApplicationState(peer, ApplicationState.SCHEMA, vvf.schema(UUID.randomUUID())));
        MockMessagingService.when(verb(SCHEMA_PULL_REQ)).respond((request, to) -> request.responseWith(peerSchema));

        // the response claiming the reset is applied behind a held task, past the caller's first wait
        CountDownLatch claimed = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        GossipSchemaCoordinator resetting = coordinatorCounting(datastax50, new CountDownLatch(1), completed, new ConcurrentHashMap<>(), () -> {
            claimed.countDown();
            return publisher;
        });
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        Thread caller = new Thread(() -> {
            try
            {
                resetting.resetLocalSchema(3000);
            }
            catch (Throwable t)
            {
                failures.add(t);
            }
        });
        boolean waiting;
        try
        {
            holdPublisher(release);
            long start = System.nanoTime();
            caller.start();
            assertTrue(claimed.await(10, TimeUnit.SECONDS));
            FBUtilities.sleepQuietly(3500 - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
            waiting = caller.isAlive();
        }
        finally
        {
            release.countDown();
            caller.join(TimeUnit.SECONDS.toMillis(30));
            assertTrue(completed.await(30, TimeUnit.SECONDS));
        }
        assertFalse(caller.isAlive());
        assertTrue(waiting);
        assertThat(failures).isEmpty();
        assertEquals(peerVersion, ClusterMetadata.current().schema.getVersion());
    }

    @Test
    public void testResetRefusedWithoutLiveNodes()
    {
        InetAddressAndPort[] peers = { datastax50, datastax60, apache50 };
        Gossiper.runInGossipStageBlocking(() -> {
            for (InetAddressAndPort peer : peers)
                Gossiper.instance.markDead(peer, Gossiper.instance.getEndpointStateForEndpoint(peer));
        });
        try
        {
            long start = System.nanoTime();
            assertThatThrownBy(() -> coordinator.resetLocalSchema(10000)).isInstanceOf(InvalidRequestException.class)
                                                                          .hasMessageContaining("no other live nodes");
            assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)).isLessThan(5000);
            assertThat(coordinator.schemaMutations()).isNotEmpty();
        }
        finally
        {
            Gossiper.runInGossipStageBlocking(() -> {
                for (InetAddressAndPort peer : peers)
                    Gossiper.instance.realMarkAlive(peer, Gossiper.instance.getEndpointStateForEndpoint(peer));
            });
        }
    }

    @Test
    public void testReloadLocalSchema()
    {
        KeyspaceMetadata keyspace = ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE);
        TableMetadata written = SchemaLoader.standardCFMD(KEYSPACE, "written").build();
        KeyspaceMetadata after = keyspace.withSwapped(keyspace.tables.with(written));
        SchemaKeyspace.applyChanges(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.of(after)), FBUtilities.timestampMicros()));
        assertNull(ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, "written"));

        coordinator.reloadLocalSchema();
        assertNotNull(ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, "written"));
        assertEquals(SchemaKeyspace.calculateSchemaDigest(), ClusterMetadata.current().schema.getVersion());
    }

    @Test
    public void testChangeFromPeerWithIndexThatCantBeLoaded()
    {
        ClusterMetadata before = ClusterMetadata.current();
        UUID digest = SchemaKeyspace.calculateSchemaDigest();
        KeyspaceMetadata keyspace = before.schema.getKeyspaceMetadata(KEYSPACE);
        TableMetadata valid = SchemaLoader.standardCFMD(KEYSPACE, "peer_valid").build();
        TableMetadata unknownIndex = withIndex(SchemaLoader.standardCFMD(KEYSPACE, "peer_indexed").build(),
                                               Map.of("class_name", "org.apache.cassandra.index.NonexistentIndex", "target", "val"));
        Collection<Mutation> mutations = SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.of(keyspace.withSwapped(keyspace.tables.with(valid).with(unknownIndex)))),
                                                                                     FBUtilities.timestampMicros());

        assertThatThrownBy(() -> coordinator.applyMutations(mutations, false)).isInstanceOf(ConfigurationException.class);
        assertSame(before, ClusterMetadata.current());
        assertEquals(digest, SchemaKeyspace.calculateSchemaDigest());
        assertNull(SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).tables.getNullable("peer_valid"));
        for (ColumnFamilyStore store : Keyspace.open(KEYSPACE).getColumnFamilyStores())
            assertThat(store.name).isNotIn("peer_valid", "peer_indexed");

        // the same table in a keyspace the change creates
        KeyspaceMetadata created = KeyspaceMetadata.create("peer_keyspace", KeyspaceParams.simple(1),
                                                           Tables.of(withIndex(SchemaLoader.standardCFMD("peer_keyspace", "peer_indexed").build(),
                                                                               Map.of("class_name", "org.apache.cassandra.index.NonexistentIndex", "target", "val"))));
        Collection<Mutation> withKeyspace = SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), Keyspaces.of(created)), FBUtilities.timestampMicros());
        assertThatThrownBy(() -> coordinator.applyMutations(withKeyspace, false)).isInstanceOf(ConfigurationException.class);
        assertSame(before, ClusterMetadata.current());
        assertEquals(digest, SchemaKeyspace.calculateSchemaDigest());
        assertNull(Schema.instance.getKeyspaceInstance("peer_keyspace"));

        // an index class without the constructor creating the index uses
        TableMetadata noConstructor = withIndex(SchemaLoader.standardCFMD(KEYSPACE, "peer_indexed").build(),
                                                Map.of("class_name", NoConstructorIndex.class.getName(), "target", "val"));
        Collection<Mutation> withNoConstructor = SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.of(keyspace.withSwapped(keyspace.tables.with(valid).with(noConstructor)))),
                                                                                            FBUtilities.timestampMicros());
        assertThatThrownBy(() -> coordinator.applyMutations(withNoConstructor, false)).isInstanceOf(ConfigurationException.class)
                                                                                       .hasMessageContaining("constructor");
        assertSame(before, ClusterMetadata.current());
        assertEquals(digest, SchemaKeyspace.calculateSchemaDigest());

        TableMetadata indexed = withIndex(SchemaLoader.standardCFMD(KEYSPACE, "peer_indexed").build(),
                                          Map.of("class_name", StorageAttachedIndex.class.getName(), "target", "val"));
        Collection<Mutation> corrected = SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.of(keyspace.withSwapped(keyspace.tables.with(valid).with(indexed)))),
                                                                                     FBUtilities.timestampMicros());
        ClusterMetadata published = coordinator.applyMutations(corrected, false);
        assertSame(published, ClusterMetadata.current());
        assertNotNull(Keyspace.open(KEYSPACE).getColumnFamilyStore("peer_valid"));
        assertNotNull(Keyspace.open(KEYSPACE).getColumnFamilyStore("peer_indexed"));
        assertEquals(SchemaKeyspace.calculateSchemaDigest(), published.schema.getVersion());
    }

    @Test
    public void testChangeFromPeerNextToIgnoredIndex()
    {
        boolean ignore = INDEX_UNKNOWN_IGNORE.getBoolean();
        INDEX_UNKNOWN_IGNORE.setBoolean(true);
        try
        {
            KeyspaceMetadata keyspace = ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE);
            TableMetadata legacy = withIndex(SchemaLoader.standardCFMD(KEYSPACE, "legacy_index").build(),
                                             Map.of("class_name", "org.apache.cassandra.index.NonexistentIndex", "target", "val"));
            KeyspaceMetadata withLegacy = keyspace.withSwapped(keyspace.tables.with(legacy));
            SchemaKeyspace.applyChanges(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.of(withLegacy)), FBUtilities.timestampMicros()));
            coordinator.reloadLocalSchema();
            assertNotNull(Keyspace.open(KEYSPACE).getColumnFamilyStore("legacy_index"));

            KeyspaceMetadata withAdded = withLegacy.withSwapped(withLegacy.tables.with(SchemaLoader.standardCFMD(KEYSPACE, "next_to_legacy").build()));
            coordinator.applyMutations(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(withLegacy), Keyspaces.of(withAdded)), FBUtilities.timestampMicros()), false);
            assertNotNull(Keyspace.open(KEYSPACE).getColumnFamilyStore("next_to_legacy"));

            // a peer's table with an index of an unknown class, which the installer replaces with a no-op index
            TableMetadata unknownIndex = withIndex(SchemaLoader.standardCFMD(KEYSPACE, "unknown_index_ignored").build(),
                                                   Map.of("class_name", "org.apache.cassandra.index.NonexistentIndex", "target", "val"));
            KeyspaceMetadata withUnknown = withAdded.withSwapped(withAdded.tables.with(unknownIndex));
            coordinator.applyMutations(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(withAdded), Keyspaces.of(withUnknown)), FBUtilities.timestampMicros()), false);
            assertNotNull(Keyspace.open(KEYSPACE).getColumnFamilyStore("unknown_index_ignored"));
        }
        finally
        {
            INDEX_UNKNOWN_IGNORE.setBoolean(ignore);
        }
    }

    @Test
    public void testChangeFromPeerWithDatacentersThisNodeDoesNotKnow()
    {
        // a keyspace replicated to a datacenter this node hasn't seen yet
        KeyspaceMetadata unseen = KeyspaceMetadata.create("unseen_dc", KeyspaceParams.nts("datacenter1", "1", "other_dc", "3"),
                                                          Tables.of(SchemaLoader.standardCFMD("unseen_dc", "t").build()));
        coordinator.applyMutations(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), Keyspaces.of(unseen)), FBUtilities.timestampMicros()), false);
        assertNotNull(ClusterMetadata.current().schema.getTableMetadata("unseen_dc", "t"));

        // a table added to a keyspace still replicated to a datacenter with no nodes left
        KeyspaceMetadata removed = KeyspaceMetadata.create("removed_dc", KeyspaceParams.nts("datacenter1", "1", "removed_dc", "3"));
        SchemaKeyspace.applyChanges(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), Keyspaces.of(removed)), FBUtilities.timestampMicros()));
        coordinator.reloadLocalSchema();
        KeyspaceMetadata loaded = ClusterMetadata.current().schema.getKeyspaceMetadata("removed_dc");
        KeyspaceMetadata withTable = loaded.withSwapped(loaded.tables.with(SchemaLoader.standardCFMD("removed_dc", "t").build()));
        coordinator.applyMutations(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(loaded), Keyspaces.of(withTable)), FBUtilities.timestampMicros()), false);
        assertNotNull(ClusterMetadata.current().schema.getTableMetadata("removed_dc", "t"));
    }

    @Test
    public void testDropFromPeerBeforeItsCreate()
    {
        long createTime = FBUtilities.timestampMicros();
        KeyspaceMetadata keyspace = ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE);
        KeyspaceMetadata withTable = keyspace.withSwapped(keyspace.tables.with(SchemaLoader.standardCFMD(KEYSPACE, "dropped_first").build()));
        Collection<Mutation> create = SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.of(withTable)), createTime);
        Collection<Mutation> drop = SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(withTable), Keyspaces.of(keyspace)), createTime + 1);
        // a later change of the keyspace, whose row shadows the keyspace rows of both
        TableMetadata later = SchemaLoader.standardCFMD(KEYSPACE, "created_later").build();
        submit(metadata -> metadata.schema.getKeyspaces().withAddedOrUpdated(withTable(metadata, later)));

        ClusterMetadata before = ClusterMetadata.current();
        UUID digest = SchemaKeyspace.calculateSchemaDigest();
        assertSame(before, coordinator.applyMutations(drop, false));
        assertSame(before, ClusterMetadata.current());
        assertEquals(digest, SchemaKeyspace.calculateSchemaDigest());

        coordinator.applyMutations(create, false);
        assertNull(ClusterMetadata.current().schema.getTableMetadata(KEYSPACE, "dropped_first"));
        assertNull(SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).tables.getNullable("dropped_first"));
        assertEquals(digest, SchemaKeyspace.calculateSchemaDigest());
    }

    @Test
    public void testNoPullOnceTheLogHasAnEpoch() throws Exception
    {
        ClusterMetadataService service = ClusterMetadataService.unsetInstance();
        try
        {
            StubClusterMetadataService initialized = StubClusterMetadataService.forTesting(service.metadata().forceEpoch(Epoch.EMPTY));
            initialized.setMetadata(service.metadata().forceEpoch(Epoch.create(3)));
            ClusterMetadataService.setInstance(initialized);
            MockMessagingSpy pulls = MockMessagingService.when(all(verb(SCHEMA_PULL_REQ), to(datastax60))).dontReply();
            coordinator.reportEndpointVersion(datastax60, UUID.randomUUID()).get(10, TimeUnit.SECONDS);
            coordinator.checkPeers();
            assertThat(pulls.interceptNoMsg(500, TimeUnit.MILLISECONDS).get(1, TimeUnit.SECONDS)).isTrue();
        }
        finally
        {
            ClusterMetadataService.unsetInstance();
            ClusterMetadataService.setInstance(service);
        }
    }

    @Test
    public void testPeerOfThisReleaseComingAliveIsPulledFrom() throws Exception
    {
        // a coordinator that started following before the peer was alive
        GossipSchemaCoordinator following = new GossipSchemaCoordinator(MessagingService.instance(), () -> publisher, 3);
        EndpointState state = new EndpointState(states.get(datastax60));
        state.addApplicationState(ApplicationState.SCHEMA, vvf.schema(UUID.randomUUID()));
        MockMessagingSpy pulls = MockMessagingService.when(all(verb(SCHEMA_PULL_REQ), to(datastax60))).dontReply();
        following.onAlive(datastax60, state);
        pulls.captureMessageOut().get(10, TimeUnit.SECONDS);

        // once followed, its version changes are reported by gossip, not again when it comes alive
        following.onAlive(datastax60, state);
        assertThat(pulls.interceptNoMsg(500, TimeUnit.MILLISECONDS).get(1, TimeUnit.SECONDS)).isTrue();

        // A live peer at a removed address may already have joined when we first see it.
        following.onRemove(datastax60);
        state.addApplicationState(ApplicationState.SCHEMA, vvf.schema(UUID.randomUUID()));
        following.onAlive(datastax60, state);
        pulls.captureMessageOut().get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testStoppedOnceInitializationEnacted()
    {
        GossipSchemaCoordinator following = new GossipSchemaCoordinator(MessagingService.instance(), () -> publisher, 3);
        following.start();
        assertTrue(following.isFollowing());
        ClusterMetadata gossip = new ClusterMetadata(Murmur3Partitioner.instance).forceEpoch(Epoch.UPGRADE_GOSSIP);
        UpgradeMigrationListener listener = new UpgradeMigrationListener();
        listener.notifyPostCommit(gossip, gossip.forceEpoch(Epoch.FIRST), false);
        assertTrue(following.isFollowing());
        listener.notifyPostCommit(gossip.forceEpoch(Epoch.FIRST), gossip.forceEpoch(Epoch.FIRST.nextEpoch()), false);
        assertFalse(following.isFollowing());
    }

    @Test
    public void testNoSchemaExchangeWithDataStax40Peer() throws Exception
    {
        // alive and in gossip, but not part of the ring the publisher derives
        InetAddressAndPort datastax40 = InetAddressAndPort.getByName("127.0.0.6");
        Gossiper.instance.initializeNodeUnsafe(datastax40, new UUID(0, 9), MessagingService.VERSION_DS_10, 1);
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.realMarkAlive(datastax40, Gossiper.instance.getEndpointStateForEndpoint(datastax40)));
        MessagingService.instance().versions.set(datastax40, MessagingService.VERSION_DS_10);
        MessagingService.instance().versions.set(datastax50, MessagingService.VERSION_DS_20);
        try
        {
            assertFalse(GossipSchemaCoordinator.exchangesSchemaWith(datastax40));
            assertTrue(GossipSchemaCoordinator.exchangesSchemaWith(datastax50));

            MockMessagingSpy toDataStax40 = MockMessagingService.when(all(verb(SCHEMA_PUSH_REQ), to(datastax40))).dontReply();
            MockMessagingSpy toDataStax50 = MockMessagingService.when(all(verb(SCHEMA_PUSH_REQ), to(datastax50))).dontReply();
            TableMetadata table = SchemaLoader.standardCFMD(KEYSPACE, "not_to_datastax40").build();
            submit(metadata -> metadata.schema.getKeyspaces().withAddedOrUpdated(withTable(metadata, table)));
            toDataStax50.captureMessageOut().get(10, TimeUnit.SECONDS);
            assertThat(toDataStax40.interceptNoMsg(500, TimeUnit.MILLISECONDS).get(1, TimeUnit.SECONDS)).isTrue();

            // a push from it changes nothing
            ClusterMetadata before = ClusterMetadata.current();
            TableMetadata pushed = SchemaLoader.standardCFMD(KEYSPACE, "from_datastax40").build();
            coordinator.applyPushed(datastax40, peerChange(before, pushed, before.schema.getTableMetadata(KEYSPACE, TABLE)));
            publisher.runBlocking(p -> null);
            assertNull(ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE).tables.getNullable("from_datastax40"));
        }
        finally
        {
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(datastax40));
            MessagingService.instance().versions.reset(datastax40);
        }
    }

    @Test
    public void testRouting()
    {
        ClusterMetadata metadata = new ClusterMetadata(Murmur3Partitioner.instance);
        assertTrue(GossipSchemaCoordinator.routes(metadata.forceEpoch(Epoch.UPGRADE_GOSSIP)));
        assertTrue(GossipSchemaCoordinator.routes(metadata.forceEpoch(Epoch.UPGRADE_STARTUP)));
        assertFalse(Election.instance.isMigrating());
        assertFalse(GossipSchemaCoordinator.routes(metadata.forceEpoch(Epoch.FIRST)));
        assertFalse(GossipSchemaCoordinator.routes(metadata.forceEpoch(Epoch.EMPTY)));
        assertFalse(GossipSchemaCoordinator.routes(metadata.forceEpoch(Epoch.create(2))));
    }

    /**
     * A coordinator on the test's publisher, through {@code publisher}, whose pull callbacks put their thread in
     * {@code receiving} by the peer they pulled from, and count down {@code completed} once they have returned, and
     * {@code completedFirst} for those of {@code first}.
     */
    private static GossipSchemaCoordinator coordinatorCounting(InetAddressAndPort first, CountDownLatch completedFirst, CountDownLatch completed,
                                                               Map<InetAddressAndPort, Thread> receiving, Supplier<GossipMetadataPublisher> publisher)
    {
        MessageDelivery messaging = (MessageDelivery) Proxy.newProxyInstance(MessageDelivery.class.getClassLoader(), new Class<?>[]{ MessageDelivery.class }, (proxy, method, args) -> {
            if (method.getName().equals("sendWithCallback"))
                args[2] = counting((InetAddressAndPort) args[1], (RequestCallback<?>) args[2], first, completedFirst, completed, receiving);
            try
            {
                return method.invoke(MessagingService.instance(), args);
            }
            catch (InvocationTargetException e)
            {
                throw e.getCause();
            }
        });
        return new GossipSchemaCoordinator(messaging, publisher, 3);
    }

    private static <T> RequestCallback<T> counting(InetAddressAndPort to, RequestCallback<T> callback, InetAddressAndPort first, CountDownLatch completedFirst, CountDownLatch completed,
                                                   Map<InetAddressAndPort, Thread> receiving)
    {
        Runnable done = () -> {
            if (to.equals(first))
                completedFirst.countDown();
            completed.countDown();
        };
        return new RequestCallback<T>()
        {
            public void onResponse(Message<T> message)
            {
                receiving.put(to, Thread.currentThread());
                try
                {
                    callback.onResponse(message);
                }
                finally
                {
                    done.run();
                }
            }

            public void onFailure(InetAddressAndPort from, RequestFailure failure)
            {
                try
                {
                    callback.onFailure(from, failure);
                }
                finally
                {
                    done.run();
                }
            }

            public boolean invokeOnFailure()
            {
                return callback.invokeOnFailure();
            }
        };
    }

    // the pull callback on the thread waits for the reset claimed by another response, before it applies its schema
    private static boolean waitsForReset(Thread thread)
    {
        return thread != null && waitsIn(thread, "applyPulled") && !waitsIn(thread, "applyMutations");
    }

    // the thread waits with the method on its stack
    private static boolean waitsIn(Thread thread, String method)
    {
        return thread.getState() == Thread.State.WAITING && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals(method));
    }

    // the caller releases the hold in a finally block that covers this call
    private static void holdPublisher(CountDownLatch release) throws InterruptedException
    {
        CountDownLatch held = new CountDownLatch(1);
        publisher.submit(p -> {
            held.countDown();
            Uninterruptibles.awaitUninterruptibly(release);
            return null;
        });
        assertTrue(held.await(10, TimeUnit.SECONDS));
    }

    /** An index class without the constructor that creating an index uses. */
    public static class NoConstructorIndex extends StubIndex
    {
        private NoConstructorIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }
    }

    private static TableMetadata withIndex(TableMetadata table, Map<String, String> options)
    {
        return table.unbuild().indexes(Indexes.of(IndexMetadata.fromSchemaMetadata(table.name + "_idx", IndexMetadata.Kind.CUSTOM, options))).build();
    }

    private static ClusterMetadata submit(Function<ClusterMetadata, Keyspaces> change)
    {
        SchemaTransformation transformation = new SchemaTransformation()
        {
            public Keyspaces apply(ClusterMetadata metadata)
            {
                return change.apply(metadata);
            }

            public boolean compatibleWith(ClusterMetadata metadata)
            {
                return true;
            }
        };
        return coordinator.submit(transformation, t -> { throw new AssertionError("committed to the metadata log"); });
    }

    private static ClusterMetadata execute(String cql)
    {
        ClientState state = ClientState.forInternalCalls();
        SchemaTransformation statement = (SchemaTransformation) QueryProcessor.getStatement(String.format(cql, KEYSPACE), state);
        return coordinator.submit(statement, t -> { throw new AssertionError("committed to the metadata log"); });
    }

    /** The table with its regular column of another type. */
    private static TableMetadata withValueType(TableMetadata table, AbstractType<?> type)
    {
        return SchemaLoader.standardCFMD(KEYSPACE, TABLE, 1, AsciiType.instance, type).id(table.id).build();
    }

    private static KeyspaceMetadata withTable(ClusterMetadata metadata, TableMetadata table)
    {
        KeyspaceMetadata keyspace = metadata.schema.getKeyspaceMetadata(KEYSPACE);
        return keyspace.withSwapped(keyspace.tables.getNullable(table.name) != null ? keyspace.tables.withSwapped(table) : keyspace.tables.with(table));
    }

    /** The schema mutations of a peer that creates {@code created} and has {@code altered}. */
    private static Collection<Mutation> peerChange(ClusterMetadata metadata, TableMetadata created, TableMetadata altered)
    {
        KeyspaceMetadata keyspace = metadata.schema.getKeyspaceMetadata(KEYSPACE);
        KeyspaceMetadata after = keyspace.withSwapped(keyspace.tables.with(created).withSwapped(altered));
        return SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.of(after)), FBUtilities.timestampMicros());
    }

    /** A live ring member on the given messaging version. */
    private static InetAddressAndPort peer(String address, int messagingVersion, int n) throws Exception
    {
        InetAddressAndPort endpoint = InetAddressAndPort.getByName(address);
        UUID hostId = new UUID(0, n + 1);
        states.put(endpoint, normalState(hostId, LOCAL_TOKEN + n * 1_000_000_000L));
        Gossiper.instance.initializeNodeUnsafe(endpoint, hostId, messagingVersion, 1);
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.realMarkAlive(endpoint, Gossiper.instance.getEndpointStateForEndpoint(endpoint)));
        MessagingService.instance().versions.set(endpoint, messagingVersion);
        return endpoint;
    }

    private static EndpointState normalState(UUID hostId, long token)
    {
        return GossipStates.normal(1, hostId, "datacenter1", FBUtilities.getReleaseVersionString(), MessagingService.current_version, token);
    }
}
