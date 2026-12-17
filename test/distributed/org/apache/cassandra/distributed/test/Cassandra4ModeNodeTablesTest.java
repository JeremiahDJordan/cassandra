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

package org.apache.cassandra.distributed.test;

import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.LocalInfo;
import org.apache.cassandra.nodes.NodeInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.nodes.PeerInfo;
import org.apache.cassandra.schema.SchemaConstants;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.DistributedTestSnitch.toCassandraInetAddressAndPort;
import static org.apache.cassandra.distributed.shared.FutureUtils.waitOn;
import static org.awaitility.Awaitility.await;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node in storage_compatibility_mode CASSANDRA_4 keeps Apache Cassandra 4.0's system.local, system.peers_v2 and
 * system.peers current, and rebuilds its node files from them.
 */
public class Cassandra4ModeNodeTablesTest extends TestBaseImpl
{
    @Test
    public void testTablesKeptCurrent() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withConfig(config -> config.with(NETWORK, GOSSIP).set("storage_compatibility_mode", "CASSANDRA_4"))
                                      .start())
        {
            InetAddressAndPort peerAddress = toCassandraInetAddressAndPort(cluster.get(2).broadcastAddress());
            cluster.get(1).runOnInstance(() -> {
                LocalInfo local = Nodes.local().get();
                UntypedResultSet.Row row = rows(SystemKeyspace.LOCAL).get(0);
                assertThat(row.getUUID("host_id")).isEqualTo(local.getHostId());
                assertThat(row.getString("bootstrapped")).isEqualTo("COMPLETED");
                assertThat(row.getString("cluster_name")).isEqualTo(local.getClusterName());
                assertThat(row.getInt("gossip_generation")).isEqualTo(local.getGossipGeneration());
                assertThat(row.getSet("tokens", UTF8Type.instance)).isEqualTo(tokens(local));

                // the peer tables are written after node 1 handles node 2's state, which can follow node 2 being live
                await().atMost(1, MINUTES).untilAsserted(() -> {
                    PeerInfo peer = Nodes.peers().get(peerAddress);
                    assertThat(peer).isNotNull();
                    assertThat(peer.getTokens()).isNotNull();
                    List<UntypedResultSet.Row> peersV2 = rows(SystemKeyspace.PEERS_V2);
                    assertThat(peersV2).hasSize(1);
                    UntypedResultSet.Row peerV2 = peersV2.get(0);
                    assertThat(peerV2.getInetAddress("peer")).isEqualTo(peerAddress.address);
                    assertThat(peerV2.getInt("peer_port")).isEqualTo(peerAddress.port);
                    assertThat(peerV2.has("host_id") ? peerV2.getUUID("host_id") : null).isEqualTo(peer.getHostId());
                    assertThat(peerV2.has("tokens") ? peerV2.getSet("tokens", UTF8Type.instance) : null).isEqualTo(tokens(peer));
                    assertThat(peerV2.has("native_address") ? peerV2.getInetAddress("native_address") : null).isEqualTo(peer.getNativeTransportAddressAndPort().address);
                    assertThat(peerV2.has("native_port") ? peerV2.getInt("native_port") : null).isEqualTo(peer.getNativeTransportAddressAndPort().port);
                    List<UntypedResultSet.Row> legacyPeers = rows(SystemKeyspace.LEGACY_PEERS);
                    assertThat(legacyPeers).hasSize(1);
                    assertThat(legacyPeers.get(0).has("host_id") ? legacyPeers.get(0).getUUID("host_id") : null).isEqualTo(peer.getHostId());
                    assertThat(legacyPeers.get(0).has("rpc_address") ? legacyPeers.get(0).getInetAddress("rpc_address") : null)
                    .isEqualTo(peer.getNativeTransportAddressAndPort().address);
                });

                // flushed before returning, as Apache Cassandra 4.0 flushes them
                InetAddressAndPort preferred = InetAddressAndPort.getByAddressOverrideDefaults(peerAddress.address, peerAddress.port + 1);
                Set<SSTableReader> before = sstables(SystemKeyspace.PEERS_V2);
                Nodes.peers().updatePreferredIP(peerAddress, preferred);
                assertThat(flushedRows(SystemKeyspace.PEERS_V2, before)).anyMatch(r -> r.has("preferred_port") && r.getInt("preferred_port") == preferred.port);

                InetAddressAndPort removed = InetAddressAndPort.getByAddressOverrideDefaults(address("127.0.0.9"), 7099);
                Nodes.peers().update(removed, UUID.randomUUID(), NodeInfo::setHostId);
                before = sstables(SystemKeyspace.LEGACY_PEERS);
                Nodes.peers().remove(removed);
                assertThat(flushedPartitionDeletions(SystemKeyspace.LEGACY_PEERS, before)).contains(removed.address);
            });

            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            String truncate = withKeyspace("TRUNCATE %s.tbl");
            cluster.get(1).runOnInstance(() -> {
                Set<SSTableReader> before = sstables(SystemKeyspace.LOCAL);
                QueryProcessor.executeInternal(truncate);
                UUID tableId = ColumnFamilyStore.getIfExists(KEYSPACE, "tbl").metadata.id.asUUID();
                assertThat(flushedRows(SystemKeyspace.LOCAL, before))
                .anyMatch(r -> r.has("truncated_at") && r.getMap("truncated_at", UUIDType.instance, BytesType.instance).containsKey(tableId));
            });
        }
    }

    @Test
    public void testNodeFilesRebuiltFromTables() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1)
                                      .withConfig(config -> config.with(NETWORK, GOSSIP).set("storage_compatibility_mode", "CASSANDRA_4"))
                                      .start())
        {
            IInvokableInstance node = cluster.get(1);
            node.schemaChangeInternal(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            node.schemaChangeInternal(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            node.executeInternal(withKeyspace("TRUNCATE %s.tbl"));
            long truncatedAt = node.callOnInstance(() -> Nodes.local().getTruncatedAt(ColumnFamilyStore.getIfExists(KEYSPACE, "tbl").metadata.id));
            UUID hostId = node.callOnInstance(() -> Nodes.local().get().getHostId());
            String nodesDirectory = node.callOnInstance(() -> DatabaseDescriptor.getMetadataDirectory().resolve("nodes").toString());

            // a peer that only commit log replay restores, as Apache Cassandra 4.0 doesn't flush peer details
            UUID peerHostId = UUID.randomUUID();
            node.runOnInstance(() -> {
                ColumnFamilyStore peers = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.PEERS_V2);
                PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(peers.metadata(), address("127.0.0.9"));
                builder.row(7099)
                       .add("host_id", peerHostId)
                       .add("data_center", "dc1")
                       .add("preferred_ip", address("127.0.0.10"))
                       .add("preferred_port", 7098)
                       .add("native_address", address("127.0.0.9"))
                       .add("native_port", 9099);
                builder.buildAsMutation().apply();
            });

            waitOn(node.shutdown());
            Files.delete(Paths.get(nodesDirectory, "local"));
            Files.deleteIfExists(Paths.get(nodesDirectory, "peers"));
            node.startup();

            assertThat(node.callOnInstance(() -> Nodes.local().get().getHostId())).isEqualTo(hostId);
            assertThat(node.callOnInstance(() -> Nodes.local().getTruncatedAt(ColumnFamilyStore.getIfExists(KEYSPACE, "tbl").metadata.id))).isEqualTo(truncatedAt);
            node.runOnInstance(() -> {
                PeerInfo peer = Nodes.peers().get(InetAddressAndPort.getByAddressOverrideDefaults(address("127.0.0.9"), 7099));
                assertThat(peer).isNotNull();
                assertThat(peer.getHostId()).isEqualTo(peerHostId);
                assertThat(peer.getPreferred()).isEqualTo(InetAddressAndPort.getByAddressOverrideDefaults(address("127.0.0.10"), 7098));
                assertThat(peer.getNativeTransportAddressAndPort()).isEqualTo(InetAddressAndPort.getByAddressOverrideDefaults(address("127.0.0.9"), 9099));
            });
        }
    }

    @Test
    public void testStartRefusedAfterRunningOutsideTheMode() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1)
                                      .withConfig(config -> config.set("enable_uuid_sstable_identifiers", false)
                                                                  // shut down by close() after the refused start
                                                                  .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                      .start())
        {
            IInvokableInstance node = cluster.get(1);
            String nodesDirectory = node.callOnInstance(() -> DatabaseDescriptor.getMetadataDirectory().resolve("nodes").toString());
            waitOn(node.shutdown());
            // the local node file as a crash during its save leaves it, which opening the node files restores
            Files.move(Paths.get(nodesDirectory, "local"), Paths.get(nodesDirectory, "local.old"));
            node.config().set("storage_compatibility_mode", "CASSANDRA_4");
            assertThatThrownBy(node::startup).hasMessageContaining("This node has run outside storage_compatibility_mode CASSANDRA_4");
        }
    }

    private static List<UntypedResultSet.Row> rows(String table)
    {
        ColumnFamilyStore cfs = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(table);
        List<UntypedResultSet.Row> rows = new ArrayList<>();
        for (FilteredPartition partition : Util.getAll(Util.cmd(cfs).build()))
        {
            try (RowIterator partitionRows = partition.rowIterator())
            {
                while (partitionRows.hasNext())
                    rows.add(UntypedResultSet.Row.fromInternalRow(cfs.metadata(), partition.partitionKey(), partitionRows.next()));
            }
        }
        return rows;
    }

    private static ColumnFamilyStore store(String table)
    {
        return Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(table);
    }

    private static Set<SSTableReader> sstables(String table)
    {
        return new HashSet<>(store(table).getLiveSSTables());
    }

    /**
     * The rows of the sstables of {@code table} that aren't in {@code before}.
     */
    private static List<UntypedResultSet.Row> flushedRows(String table, Set<SSTableReader> before)
    {
        ColumnFamilyStore cfs = store(table);
        List<UntypedResultSet.Row> rows = new ArrayList<>();
        scanFlushed(cfs, before, partition -> {
            while (partition.hasNext())
            {
                Unfiltered unfiltered = partition.next();
                if (unfiltered.isRow())
                    rows.add(UntypedResultSet.Row.fromInternalRow(cfs.metadata(), partition.partitionKey(), (Row) unfiltered));
            }
        });
        return rows;
    }

    /**
     * The partitions deleted in the sstables of {@code table}, keyed by an address, that aren't in {@code before}.
     */
    private static Set<InetAddress> flushedPartitionDeletions(String table, Set<SSTableReader> before)
    {
        Set<InetAddress> deleted = new HashSet<>();
        scanFlushed(store(table), before, partition -> {
            if (!partition.partitionLevelDeletion().isLive())
                deleted.add(InetAddressType.instance.compose(partition.partitionKey().getKey()));
        });
        return deleted;
    }

    private static void scanFlushed(ColumnFamilyStore cfs, Set<SSTableReader> before, Consumer<UnfilteredRowIterator> consumer)
    {
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            if (before.contains(sstable))
                continue;
            try (ISSTableScanner scanner = sstable.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        consumer.accept(partition);
                    }
                }
            }
        }
    }

    private static Set<String> tokens(NodeInfo node)
    {
        Set<String> tokens = new HashSet<>();
        node.getTokens().forEach(token -> tokens.add(DatabaseDescriptor.getPartitioner().getTokenFactory().toString(token)));
        return tokens;
    }

    private static InetAddress address(String address)
    {
        try
        {
            return InetAddress.getByName(address);
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
    }
}
