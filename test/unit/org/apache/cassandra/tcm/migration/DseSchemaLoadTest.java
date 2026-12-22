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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.collect.ImmutableMap;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.locator.EverywhereStrategy;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.LocalStrategy;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.locator.SimpleStrategy;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.PercentileSpeculativeRetryPolicy;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.listeners.SchemaListener;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The schema of a node upgraded from DSE, loaded from the {@code system_schema} sstables of a DSE 6.9.26 node: DSE's
 * keyspaces load with their strategies and options; a node in a DSE mode keeps DSE's definitions of the replicated
 * system keyspaces, and its first start outside it writes the rows of the tables and columns DSE doesn't have.
 */
public class DseSchemaLoadTest
{
    private static final Map<String, Class<?>> DSE_KEYSPACES = ImmutableMap.<String, Class<?>>builder()
        .put("dse_system_local", LocalStrategy.class)
        .put("dse_insights_local", LocalStrategy.class)
        .put("dse_system", EverywhereStrategy.class)
        .put("dse_insights", EverywhereStrategy.class)
        .put("solr_admin", EverywhereStrategy.class)
        .put("system_backups", EverywhereStrategy.class)
        .put("dse_leases", SimpleStrategy.class)
        .put("dse_perf", SimpleStrategy.class)
        .put("dse_security", SimpleStrategy.class)
        .put("lab", NetworkTopologyStrategy.class)
        .build();
    private static final String[] KEYSPACES = { SchemaConstants.TRACE_KEYSPACE_NAME,
                                                SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
                                                SchemaConstants.AUTH_KEYSPACE_NAME };
    private static final String[] ADDED_COLUMNS = { "system_traces.sessions.coordinator_port",
                                                    "system_traces.events.source_port",
                                                    "system_distributed.repair_history.coordinator_port",
                                                    "system_distributed.repair_history.participants_v2" };
    private static final String[] ADDED_TABLES = { "system_auth.resource_role_permissons_index",
                                                   "system_auth.network_permissions",
                                                   "system_distributed.partition_denylist",
                                                   "system_distributed.auto_repair_history",
                                                   "system_distributed.auto_repair_priority",
                                                   "system_distributed.compression_dictionaries" };

    private StorageCompatibilityMode modeBefore;
    private GossipMetadataPublisher publisher;

    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.daemonInitialization();
        DatabaseDescriptor.getMetadataDirectory().tryCreateDirectories();
        // the source mode decides the layout of the schema tables
        if (StorageCompatibilityMode.DSE_6_9.isSupported())
            UpgradeSourceRecord.record(StorageCompatibilityMode.DSE_6_9);
        UpgradeSourceRecord.resetForTesting();
        UpgradeSourceRecord.atStartup();
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServerNoRegister();
    }

    @Before
    public void setUp()
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_9);
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void tearDown() throws Exception
    {
        if (publisher != null)
            publisher.shutdownAndWait(1, TimeUnit.MINUTES);
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void testDseKeyspacesLoad() throws Exception
    {
        loadSchemaRows();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        start();
        for (Map.Entry<String, Class<?>> keyspace : DSE_KEYSPACES.entrySet())
        {
            String name = keyspace.getKey();
            assertThat(ClusterMetadata.current().schema.getKeyspaces().containsKeyspace(name)).as(name).isTrue();
            assertThat(Keyspace.open(name).getReplicationStrategy()).as(name).isInstanceOf(keyspace.getValue());
        }
        // every table DSE has rows of
        for (UntypedResultSet.Row row : QueryProcessor.executeInternal("SELECT keyspace_name, table_name FROM system_schema.tables"))
        {
            String keyspace = row.getString("keyspace_name");
            if (!SchemaConstants.isLocalSystemKeyspace(keyspace))
                assertThat(Keyspace.open(keyspace).getMetadata().getTableOrViewNullable(row.getString("table_name"))).as(keyspace + '.' + row.getString("table_name")).isNotNull();
        }
        // DSE's option values; the option this software doesn't have (nodesync) is ignored
        TableParams solrResources = ClusterMetadata.current().schema.getTableMetadata("dse_system_local", "solr_resources").params;
        assertThat(solrResources.gcGraceSeconds).isEqualTo(7776000);
        assertThat(solrResources.memtableFlushPeriodInMs).isEqualTo(3600000);
        assertThat(solrResources.speculativeRetry).isEqualTo(new PercentileSpeculativeRetryPolicy(99.0));
        assertThat(solrResources.compaction.klass()).isEqualTo(SizeTieredCompactionStrategy.class);
        assertThat(solrResources.compression.getSstableCompressor()).isInstanceOf(LZ4Compressor.class);
        assertThat(solrResources.compression.chunkLength()).isEqualTo(64 * 1024);

        // LocalStrategy stays reserved for internal use
        try (WithProperties allowDdl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            for (String statement : new String[]{ "ALTER KEYSPACE dse_system_local WITH durable_writes = false",
                                                  "CREATE KEYSPACE other_local WITH replication = {'class': 'LocalStrategy'}" })
                assertThatThrownBy(() -> QueryProcessor.executeOnceInternal(statement))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage("Unable to use given strategy class: LocalStrategy is reserved for internal use.");
        }
    }

    @Test
    public void testSystemKeyspacesUpdate() throws Exception
    {
        loadSchemaRows();
        QueryProcessor.executeInternal("INSERT INTO system_schema.dropped_columns (keyspace_name, table_name, column_name, dropped_time, kind, type) " +
                                       "VALUES ('system_traces', 'sessions', 'dropped', 1, 'regular', 'text')");
        Keyspaces dse = SchemaKeyspace.fetchNonSystemKeyspaces();
        assertThat(missing(dse, ADDED_COLUMNS)).containsExactly(ADDED_COLUMNS);
        assertThat(missing(dse, ADDED_TABLES)).containsExactly(ADDED_TABLES);
        UUID dseDigest = SchemaKeyspace.calculateSchemaDigest();

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        GossipSchemaCoordinator inDseMode = start();
        for (String keyspace : KEYSPACES)
            assertThat(ClusterMetadata.current().schema.getKeyspaceMetadata(keyspace)).isEqualTo(dse.getNullable(keyspace));
        inDseMode.writeSystemKeyspacesAfterDse();
        assertThat(SchemaKeyspace.calculateSchemaDigest()).isEqualTo(dseDigest);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        GossipSchemaCoordinator coordinator = start();
        coordinator.writeSystemKeyspacesAfterDse();
        Keyspaces updated = SchemaKeyspace.fetchNonSystemKeyspaces();
        assertThat(missing(updated, ADDED_COLUMNS)).isEmpty();
        assertThat(missing(updated, ADDED_TABLES)).isEmpty();
        ClusterMetadata published = ClusterMetadata.current();
        assertThat(published.schema.getVersion()).isEqualTo(SchemaKeyspace.calculateSchemaDigest()).isNotEqualTo(dseDigest);
        for (String keyspace : KEYSPACES)
        {
            KeyspaceMetadata before = dse.getNullable(keyspace);
            KeyspaceMetadata after = updated.getNullable(keyspace);
            assertThat(published.schema.getKeyspaceMetadata(keyspace)).isEqualTo(after);
            assertThat(after.params).isEqualTo(before.params);
            for (TableMetadata table : before.tables)
            {
                TableMetadata kept = after.tables.getNullable(table.name);
                assertThat(kept).as(table.toString()).isNotNull();
                assertThat(kept.id).isEqualTo(table.id);
                assertThat(kept.columns()).as(table.toString()).containsAll(table.columns());
                assertThat(kept.params.compaction).as(table.toString()).isEqualTo(table.params.compaction);
                assertThat(kept.droppedColumns.keySet()).as(table.toString()).isEqualTo(table.droppedColumns.keySet());
            }
        }
        // DSE's own column and table
        assertThat(missing(updated, "system_auth.role_permissions.grantables", "system_distributed.nodesync_status")).isEmpty();

        // a later start finds nothing to write
        coordinator = start();
        ClusterMetadata restarted = ClusterMetadata.current();
        assertThat(restarted.schema.getKeyspaces()).isEqualTo(published.schema.getKeyspaces());
        Logger logger = (Logger) LoggerFactory.getLogger(GossipSchemaCoordinator.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            coordinator.writeSystemKeyspacesAfterDse();
        }
        finally
        {
            logger.detachAppender(appender);
        }
        assertThat(appender.list).extracting(ILoggingEvent::getFormattedMessage).noneMatch(message -> message.startsWith("Updating the replicated system keyspaces"));
        assertThat(ClusterMetadata.current()).isSameAs(restarted);
        assertThat(SchemaKeyspace.calculateSchemaDigest()).isEqualTo(published.schema.getVersion());
    }

    /**
     * A start that is interrupted while it writes the rows leaves some of them in the commit log: the next one replays
     * them after it has loaded the schema.
     */
    @Test
    public void testInterruptedUpdate() throws Exception
    {
        loadSchemaRows();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        start().writeSystemKeyspacesAfterDse();
        Collection<Mutation> rows = SchemaKeyspace.convertSchemaToMutations();
        Keyspaces updated = SchemaKeyspace.fetchNonSystemKeyspaces();
        UUID digest = SchemaKeyspace.calculateSchemaDigest();
        UUID session = TimeUUID.Generator.nextTimeUUID().asUUID();
        TimeUUID event = TimeUUID.Generator.nextTimeUUID();
        for (List<String> replayed : List.of(List.of(KEYSPACES), List.of(SchemaConstants.TRACE_KEYSPACE_NAME)))
        {
            loadSchemaRows();
            GossipSchemaCoordinator coordinator = start();
            ColumnFamilyStore events = Keyspace.open(SchemaConstants.TRACE_KEYSPACE_NAME).getColumnFamilyStore("events");
            assertThat(events.metadata().getColumn(ColumnIdentifier.getInterned("source_port", true))).isNull();
            QueryProcessor.executeOnceInternal("INSERT INTO system_traces.events (session_id, event_id, activity) VALUES (?, ?, 'before')", session, event);
            for (Mutation mutation : rows)
                if (replayed.contains(UTF8Type.instance.compose(mutation.key().getKey())))
                    SchemaKeyspace.applyChanges(Collections.singletonList(mutation));
            coordinator.writeSystemKeyspacesAfterDse();

            for (String keyspace : KEYSPACES)
                assertThat(ClusterMetadata.current().schema.getKeyspaceMetadata(keyspace)).as(replayed.toString()).isEqualTo(updated.getNullable(keyspace));
            assertThat(ClusterMetadata.current().schema.getVersion()).as(replayed.toString()).isEqualTo(digest);
            assertThat(SchemaKeyspace.calculateSchemaDigest()).as(replayed.toString()).isEqualTo(digest);
            // the table that was open takes the new column
            assertThat(Keyspace.open(SchemaConstants.TRACE_KEYSPACE_NAME).getColumnFamilyStore("events")).isSameAs(events);
            QueryProcessor.executeOnceInternal("UPDATE system_traces.events SET source_port = 7000 WHERE session_id = ? AND event_id = ?", session, event);
            UntypedResultSet.Row row = QueryProcessor.executeOnceInternal("SELECT activity, source_port FROM system_traces.events WHERE session_id = ?", session).one();
            assertThat(row.getString("activity")).isEqualTo("before");
            assertThat(row.getInt("source_port")).isEqualTo(7000);
            events.truncateBlockingWithoutSnapshot();
        }
    }

    /** Those of the tables ({@code ks.t}) and columns ({@code ks.t.c}) that the keyspaces don't have. */
    private static List<String> missing(Keyspaces keyspaces, String... names)
    {
        return Stream.of(names).filter(name -> {
            String[] parts = name.split("\\.");
            TableMetadata table = keyspaces.getNullable(parts[0]).tables.getNullable(parts[1]);
            return table == null || (parts.length == 3 && table.getColumn(ColumnIdentifier.getInterned(parts[2], true)) == null);
        }).collect(Collectors.toList());
    }

    /** Sets the cluster metadata a start gives this node from the schema tables, before its first epoch. */
    private GossipSchemaCoordinator start() throws Exception
    {
        if (publisher != null)
            publisher.shutdownAndWait(1, TimeUnit.MINUTES);
        LocalLog log = LocalLog.logSpec()
                               .withInitialState(GossipHelper.emptyWithSchemaFromSystemTables())
                               .withPreviousState(ClusterMetadata.current())
                               .withListener(new SchemaListener(true))
                               .createLog();
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      MetadataSnapshots.NO_OP,
                                                                      log,
                                                                      new AtomicLongBackedProcessor(log, true),
                                                                      Commit.Replicator.NO_OP,
                                                                      false));
        log.readyUnchecked();
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(FBUtilities.getBroadcastAddressAndPort(),
                   GossipStates.normal(1, new UUID(0, 1), "datacenter1", FBUtilities.getReleaseVersionString(), MessagingService.current_version, 0));
        log.unsafeSetCommittedFromGossip(GossipHelper.fromEndpointStates(states, Murmur3Partitioner.instance, ClusterMetadata.current().schema));
        assertThat(ClusterMetadata.current().epoch).isEqualTo(Epoch.UPGRADE_GOSSIP);
        publisher = new GossipMetadataPublisher(() -> log, () -> states, endpoint -> false, () -> false);
        return new GossipSchemaCoordinator(MessagingService.instance(), () -> publisher, 3);
    }

    /** Replaces the rows of the schema tables with those of a DSE node. */
    private static void loadSchemaRows() throws IOException
    {
        SchemaKeyspace.truncate();
        Path temp = Files.createTempDirectory("dse-schema");
        PathUtils.deleteRecursiveOnExit(temp);
        Path fixture = DseFixtures.schemaDataDirectory(DseVersion.DSE_6_9_26).resolve(SchemaConstants.SCHEMA_KEYSPACE_NAME);
        for (ColumnFamilyStore cfs : Keyspace.open(SchemaConstants.SCHEMA_KEYSPACE_NAME).getColumnFamilyStores())
        {
            String id = cfs.metadata.id.toHexString();
            Path source = fixture.resolve(cfs.name + '-' + id);
            if (!Files.exists(source))
                continue;
            // the importer takes the keyspace and table from the last two directories
            Path copy = Files.createDirectories(temp.resolve(SchemaConstants.SCHEMA_KEYSPACE_NAME).resolve(cfs.name));
            try (Stream<Path> files = Files.list(source))
            {
                for (Path file : (Iterable<Path>) files::iterator)
                    Files.copy(file, copy.resolve(file.getFileName()));
            }
            assertThat(cfs.importNewSSTables(Collections.singleton(copy.toString()), false, false, false, false, false, false, false)).isEmpty();
        }
    }
}
