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

package org.apache.cassandra.distributed.test.dsecompat;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.migration.UpgradeFeatures;
import org.apache.cassandra.tracing.TraceKeyspace;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_MAX_ATTEMPTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.config.DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.dsecompat.Dse6GuardsTest.restartStoppedInDse6Mode;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The upgrade of a DSE 6 cluster from the DSE mode to the cluster metadata service: DSE_6_8, a rolling restart to
 * UPGRADING, one to NONE, and {@code nodetool cms initialize}. The nodes stand for former DSE nodes: their replicated
 * system keyspaces lack what DSE's do, and they have one of DSE's {@code LocalStrategy} keyspaces.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse6ModeToMetadataServiceTest extends TestBaseImpl
{
    private static final String LOCAL_KEYSPACE = "dse_system_local";
    private static final String LOCAL_SELECT = "SELECT node FROM " + LOCAL_KEYSPACE + ".t WHERE k = 0";

    private static final Set<String> DSE_DISTRIBUTED_TABLES = Set.of(SystemDistributedKeyspace.REPAIR_HISTORY,
                                                                     SystemDistributedKeyspace.PARENT_REPAIR_HISTORY,
                                                                     SystemDistributedKeyspace.VIEW_BUILD_STATUS);

    @Test
    public void testUpgrade() throws Throwable
    {
        // the DSE 6 mode sets the trie version as a system property, which the instances share; no peer answers the shadow
        // round of a node that starts alone
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION).set(TCM_SHADOW_ROUND_MAX_ATTEMPTS, 1);
             Cluster cluster = formerDseNodes())
        {
            // as upgraded in place, then after a restart in the mode
            assertGossipOfDseMode(cluster);
            restart(cluster.get(2), "DSE_6_8");
            assertGossipOfDseMode(cluster);
            cluster.get(1).nodetoolResult("disablegossip").asserts().success();
            cluster.get(1).nodetoolResult("enablegossip").asserts().success();
            assertGossipOfDseMode(cluster);
            assertThat(traced(cluster, "SELECT * FROM system_traces.events WHERE session_id = ?")).isNotEmpty();
            for (IInvokableInstance node : cluster)
            {
                // the version it runs, not the 12 it gossips
                assertThat(node.callOnInstance(() -> MessagingService.instance().versions.get(FBUtilities.getBroadcastAddressAndPort())))
                .isEqualTo(node.callOnInstance(() -> MessagingService.current_version));
                assertThat(node.callOnInstance(Dse6ModeToMetadataServiceTest::systemSchemaWithoutRows))
                .contains(SystemDistributedKeyspace.PARTITION_DENYLIST_TABLE, "repair_history.participants_v2", "events.source_port");
            }

            // a hint for node 2 stored in the DSE mode, which node 1 delivers once it runs outside the mode
            cluster.get(2).shutdown().get();
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (1, 1)"), ConsistencyLevel.ONE);
            IMessageFilters.Filter noHints = cluster.filters().verbs(Verb.HINT_REQ.id).from(1).to(2).drop();
            cluster.get(2).startup();

            // node 1 pushes what it adds to the system keyspaces to node 2, still in the DSE mode
            IMessageFilters.Filter noPulls = cluster.filters().verbs(Verb.SCHEMA_PULL_REQ.id).drop();
            restart(cluster.get(1), "UPGRADING");
            assertThat(cluster.get(1).callOnInstance(Dse6ModeToMetadataServiceTest::systemSchemaWithoutRows)).isEmpty();
            await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(cluster.get(2).callOnInstance(Dse6ModeToMetadataServiceTest::systemSchemaWithoutRows)).isEmpty();
                assertThat(cluster.get(2).schemaVersion()).isEqualTo(cluster.get(1).schemaVersion());
            });
            noPulls.off();
            assertThat(cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.t WHERE k = 1"))).isEmpty();
            noHints.off();
            await().atMost(3, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS)
                   .until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.t WHERE k = 1")).length == 1);
            assertThat(cluster.get(1).callOnInstance(Dse6ModeToMetadataServiceTest::queryFeatureRefusal)).contains(address(cluster, 2));
            restart(cluster.get(2), "UPGRADING");
            await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(1).callOnInstance(Dse6ModeToMetadataServiceTest::queryFeatureRefusal) == null);
            for (Object[] event : traced(cluster, "SELECT source_port FROM system_traces.events WHERE session_id = ?"))
                assertThat(event[0]).isNotNull();

            // a repair of every keyspace, those with LocalStrategy left out, writes the history with the added columns
            assertThat(cluster.get(1).callOnInstance(() -> StorageService.instance.getNonLocalStrategyKeyspaces()))
            .contains(KEYSPACE, SchemaConstants.AUTH_KEYSPACE_NAME).doesNotContain(LOCAL_KEYSPACE);
            cluster.get(1).nodetoolResult("repair", "--full").asserts().success();
            Object[][] sessions = cluster.coordinator(1).execute("SELECT coordinator_port, participants_v2 FROM system_distributed.repair_history " +
                                                                 "WHERE keyspace_name = '" + KEYSPACE + "' AND columnfamily_name = 't'", ConsistencyLevel.QUORUM);
            assertThat(sessions).isNotEmpty();
            for (Object[] session : sessions)
                assertThat(session).doesNotContainNull();

            for (IInvokableInstance node : cluster)
                restart(node, "NONE");
            assertLocalRows(cluster);
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (IInvokableInstance node : cluster)
                await().atMost(1, TimeUnit.MINUTES).until(() -> node.callOnInstance(() -> ClusterMetadata.current().epoch.isAfter(Epoch.FIRST)));
            assertLocalRows(cluster);
            for (IInvokableInstance node : cluster)
            {
                node.flush(LOCAL_KEYSPACE);
                node.nodetoolResult("cleanup").asserts().success();
            }
            assertLocalRows(cluster);
            // from the replayed metadata log
            for (IInvokableInstance node : cluster)
                restart(node, "NONE");
            assertLocalRows(cluster);
            for (IInvokableInstance node : cluster)
                assertThat(node.callOnInstance(Dse6ModeToMetadataServiceTest::systemSchemaWithoutRows)).isEmpty();
            assertThat(cluster.coordinator(2).execute(withKeyspace("SELECT v FROM %s.t WHERE k = 1"), ConsistencyLevel.ALL))
            .isEqualTo(new Object[][]{ { 1 } });
        }
    }

    private static Cluster formerDseNodes() throws Throwable
    {
        Cluster cluster = Cluster.build(2)
                                 .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                   .set("storage_compatibility_mode", "HCD_1")
                                                   .set("broadcast_rpc_address", "127.0.1." + c.num())
                                                   .set("uuid_sstable_identifiers_enabled", false)
                                                   .set("paxos_variant", "v1"))
                                 .createWithoutStarting();
        try
        {
            IMessageFilters.Filter noPulls;
            try (WithProperties bb = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, DSE_6_TRIE_INDEX_FORMAT_VERSION))
            {
                cluster.startup();
                // the answer to a pull could write rows while they are replaced below
                noPulls = cluster.filters().verbs(Verb.SCHEMA_PULL_REQ.id).drop();
                init(cluster, 2);
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            }
            for (IInvokableInstance node : cluster)
            {
                node.runOnInstance(Dse6ModeToMetadataServiceTest::writeSchemaOfDse);
                node.shutdown().get();
            }
            noPulls.off();
            for (IInvokableInstance node : cluster)
            {
                restartStoppedInDse6Mode(node);
                node.executeInternal("INSERT INTO " + LOCAL_KEYSPACE + ".t (k, node) VALUES (0, ?)", node.config().num());
            }
            return cluster;
        }
        catch (Throwable t)
        {
            cluster.close();
            throw t;
        }
    }

    /** Replaces the schema rows of this node with those of the same schema without what DSE's lacks. */
    private static void writeSchemaOfDse()
    {
        List<KeyspaceMetadata> keyspaces = new ArrayList<>();
        for (KeyspaceMetadata keyspace : SchemaKeyspace.fetchNonSystemKeyspaces())
        {
            Tables tables = keyspace.tables;
            switch (keyspace.name)
            {
                case SchemaConstants.TRACE_KEYSPACE_NAME:
                    tables = withoutColumn(withoutColumn(tables, TraceKeyspace.SESSIONS, "coordinator_port"), TraceKeyspace.EVENTS, "source_port");
                    break;
                case SchemaConstants.AUTH_KEYSPACE_NAME:
                    tables = tables.without(tables.getNullable(AuthKeyspace.RESOURCE_ROLE_INDEX));
                    break;
                case SchemaConstants.DISTRIBUTED_KEYSPACE_NAME:
                    for (TableMetadata table : keyspace.tables)
                        if (!DSE_DISTRIBUTED_TABLES.contains(table.name))
                            tables = tables.without(table);
                    tables = withoutColumn(withoutColumn(tables, SystemDistributedKeyspace.REPAIR_HISTORY, "coordinator_port"),
                                           SystemDistributedKeyspace.REPAIR_HISTORY, "participants_v2");
                    break;
            }
            keyspaces.add(keyspace.withSwapped(tables));
        }
        TableMetadata local = TableMetadata.builder(LOCAL_KEYSPACE, "t", TableId.fromUUID(new UUID(0, 1)))
                                           .addPartitionKeyColumn("k", Int32Type.instance)
                                           .addRegularColumn("node", Int32Type.instance)
                                           .build();
        keyspaces.add(KeyspaceMetadata.create(LOCAL_KEYSPACE, KeyspaceParams.local(), Tables.of(local)));
        List<Mutation> rows = new ArrayList<>();
        for (KeyspaceMetadata keyspace : keyspaces)
            rows.addAll(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), Keyspaces.of(keyspace)), 1));
        SchemaKeyspace.truncate();
        SchemaKeyspace.applyChanges(rows);
    }

    private static Tables withoutColumn(Tables tables, String table, String column)
    {
        TableMetadata metadata = tables.getNullable(table);
        TableMetadata.Builder builder = TableMetadata.builder(metadata.keyspace, table, metadata.id).params(metadata.params);
        for (ColumnMetadata kept : metadata.columns())
        {
            if (kept.isPartitionKey())
                builder.addPartitionKeyColumn(kept.name, kept.type);
            else if (kept.isClusteringColumn())
                builder.addClusteringColumn(kept.name, kept.type);
            else if (!kept.name.toString().equals(column))
                builder.addRegularColumn(kept.name, kept.type);
        }
        return tables.withSwapped(builder.build());
    }

    /** The tables and columns of this software's replicated system keyspaces without rows in this node's schema tables. */
    private static String systemSchemaWithoutRows()
    {
        Keyspaces rows = SchemaKeyspace.fetchNonSystemKeyspaces();
        List<String> missing = new ArrayList<>();
        for (KeyspaceMetadata keyspace : List.of(AuthKeyspace.metadata(), SystemDistributedKeyspace.metadata(), TraceKeyspace.metadata()))
        {
            for (TableMetadata table : keyspace.tables)
            {
                TableMetadata stored = rows.getNullable(keyspace.name).tables.getNullable(table.name);
                if (stored == null)
                    missing.add(table.name);
                else
                    for (ColumnMetadata column : table.columns())
                        if (stored.getColumn(column.name) == null)
                            missing.add(table.name + '.' + column.name);
            }
        }
        return String.join(", ", missing);
    }

    private static String queryFeatureRefusal()
    {
        try
        {
            UpgradeFeatures.checkQueryFeature("BETWEEN");
            return null;
        }
        catch (InvalidRequestException e)
        {
            return e.getMessage();
        }
    }

    private static void restart(IInvokableInstance node, String mode) throws Exception
    {
        node.shutdown().get();
        if (!mode.startsWith("DSE_"))
        {
            // set by the DSE 6 mode for the whole JVM
            TRIE_INDEX_FORMAT_VERSION.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
            // the operator's sign that no DSE node is left
            Files.deleteIfExists(Paths.get(node.config().getString("metadata_directory"), DseUpgradeMarker.FILE_NAME));
        }
        node.config().set("storage_compatibility_mode", mode);
        node.startup();
    }

    /** Each node sees both nodes gossip the messaging version DSE reads as Cassandra 4.0, DSE's state and their native address. */
    private static void assertGossipOfDseMode(Cluster cluster)
    {
        for (int observer = 1; observer <= 2; observer++)
        {
            for (int node = 1; node <= 2; node++)
            {
                String address = address(cluster, node);
                String nativeAddress = "127.0.1." + node;
                int generation = cluster.get(node).callOnInstance(() -> Gossiper.instance.getCurrentGenerationNumber(endpoint(address)));
                IInvokableInstance at = cluster.get(observer);
                await().atMost(1, TimeUnit.MINUTES).untilAsserted(
                    () -> assertThat(at.callOnInstance(() -> {
                        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(endpoint(address));
                        if (state == null)
                            return "no state";
                        // DSE is sent the RPC_ADDRESS, or without it, as a node drops that of its peers, the address of the other state
                        VersionedValue rpcAddress = state.getApplicationState(ApplicationState.RPC_ADDRESS);
                        String sent = rpcAddress != null ? rpcAddress.value
                                                         : state.getApplicationState(ApplicationState.NATIVE_ADDRESS_AND_PORT).value.replaceAll(":.*", "");
                        return state.getHeartBeatState().getGeneration() + " " + DsePeers.gossipedNetVersion(state) + ' ' + DsePeers.gossipedDseRelease(state)
                               + ' ' + sent;
                    })).isEqualTo(generation + " 12 6.8.1 " + nativeAddress));
            }
        }
    }

    /** The rows {@code select} reads for the session of a traced write at ALL. */
    private static Object[][] traced(Cluster cluster, String select)
    {
        UUID session = TimeUUID.Generator.nextTimeUUID().asUUID();
        cluster.coordinator(1).executeWithTracing(session, withKeyspace("INSERT INTO %s.t (k, v) VALUES (0, 0)"), ConsistencyLevel.ALL);
        await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.coordinator(1).execute(select, ConsistencyLevel.ALL, session).length > 0);
        return cluster.coordinator(1).execute(select, ConsistencyLevel.ALL, session);
    }

    private static void assertLocalRows(Cluster cluster)
    {
        for (IInvokableInstance node : cluster)
            assertThat(node.executeInternal(LOCAL_SELECT)).isEqualTo(new Object[][]{ { node.config().num() } });
    }

    private static String address(Cluster cluster, int node)
    {
        InetSocketAddress address = cluster.get(node).config().broadcastAddress();
        return address.getAddress().getHostAddress() + ':' + address.getPort();
    }

    private static InetAddressAndPort endpoint(String address)
    {
        return InetAddressAndPort.getByNameUnchecked(address);
    }
}
