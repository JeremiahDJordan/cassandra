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

package org.apache.cassandra.nodes;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.virtual.NodesSystemViews;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Apache Cassandra 4.0's {@code system.local}, {@code system.peers_v2} and {@code system.peers}, from which Apache
 * Cassandra 4.0 reads what this version keeps in the node files. A node in storage_compatibility_mode CASSANDRA_4, or
 * in UPGRADING after it, keeps them current: every change to the node files is first written to them, and flushed
 * where Apache Cassandra 4.0 flushes them, and the node files are rebuilt from them at startup.
 * <p>
 * CQL reads these table names from the node files, so they are read and written through their stores.
 */
public final class ApacheNodeTables
{
    private static final TableMetadata LOCAL = NodesSystemViews.LocalMetadata;
    private static final TableMetadata PEERS_V2 = NodesSystemViews.PeersV2Metadata;
    private static final TableMetadata LEGACY_PEERS = NodesSystemViews.LegacyPeersMetadata;

    private ApacheNodeTables()
    {
    }

    /**
     * Whether this node keeps Apache Cassandra 4.0's node tables current: it runs in storage_compatibility_mode
     * CASSANDRA_4, or in UPGRADING after it (see {@link ApacheUpgradePath#hasRecord()}).
     */
    public static boolean areKept()
    {
        return ApacheUpgradePath.hasRecord();
    }

    /**
     * Writes {@code local} to {@code system.local}, and flushes it if {@code flush}.
     */
    static void writeLocal(LocalInfo local, boolean flush)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(LOCAL, SystemKeyspace.LOCAL).timestamp(ClientState.getTimestamp());
        Row.SimpleBuilder row = builder.row();
        row.add("bootstrapped", local.getBootstrapState() == null ? null : local.getBootstrapState().name())
           .add("broadcast_address", address(local.getBroadcastAddressAndPort()))
           .add("broadcast_port", port(local.getBroadcastAddressAndPort()))
           .add("cluster_name", local.getClusterName())
           .add("cql_version", local.getCqlVersion() == null ? null : local.getCqlVersion().toString())
           .add("gossip_generation", local.getGossipGeneration())
           .add("listen_address", address(local.getListenAddressAndPort()))
           .add("listen_port", port(local.getListenAddressAndPort()))
           .add("native_protocol_version", local.getNativeProtocolVersion())
           .add("partitioner", local.getPartitioner())
           .add("rpc_address", address(local.getNativeTransportAddressAndPort()))
           .add("rpc_port", port(local.getNativeTransportAddressAndPort()))
           .add("truncated_at", truncationRecordsAsMap(local.getTruncationRecords()));
        addNodeInfo(row, local);
        builder.buildAsMutation().apply();

        if (flush)
            SystemKeyspace.forceBlockingFlush(SystemKeyspace.LOCAL);
    }

    /**
     * Writes {@code peers} to {@code system.peers_v2} and {@code system.peers}, deletes {@code removed} from them, and
     * flushes them if {@code flush}.
     */
    static void writePeers(Collection<PeerInfo> peers, Collection<InetAddressAndPort> removed, boolean flush)
    {
        // each write at its own, later timestamp: peers of one address share a partition of system.peers
        for (InetAddressAndPort peer : removed)
        {
            PartitionUpdate.simpleBuilder(LEGACY_PEERS, peer.address).timestamp(ClientState.getTimestamp()).delete().buildAsMutation().apply();
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(PEERS_V2, peer.address).timestamp(ClientState.getTimestamp());
            builder.row(peer.port).delete();
            builder.buildAsMutation().apply();
        }

        for (PeerInfo peer : peers)
        {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(LEGACY_PEERS, peer.getPeer().address).timestamp(ClientState.getTimestamp());
            Row.SimpleBuilder row = builder.row();
            row.add("preferred_ip", address(peer.getPreferred()))
               .add("rpc_address", address(peer.getNativeTransportAddressAndPort()));
            addNodeInfo(row, peer);
            builder.buildAsMutation().apply();

            builder = PartitionUpdate.simpleBuilder(PEERS_V2, peer.getPeer().address).timestamp(ClientState.getTimestamp());
            row = builder.row(peer.getPeer().port);
            row.add("preferred_ip", address(peer.getPreferred()))
               .add("preferred_port", port(peer.getPreferred()))
               .add("native_address", address(peer.getNativeTransportAddressAndPort()))
               .add("native_port", port(peer.getNativeTransportAddressAndPort()));
            addNodeInfo(row, peer);
            builder.buildAsMutation().apply();
        }

        if (flush)
            SystemKeyspace.forceBlockingFlush(SystemKeyspace.LEGACY_PEERS, SystemKeyspace.PEERS_V2);
    }

    /**
     * On a node that keeps the tables, replaces the node files with their contents, and creates the host ID if
     * {@code system.local} has none.
     */
    public static void loadNodeFiles()
    {
        if (!areKept())
            return;

        Nodes nodes = Nodes.nodes();
        UntypedResultSet.Row localRow = localRow();
        nodes.replace(localRow == null ? new LocalInfo() : localInfo(localRow), peers());
        nodes.getLocal().getOrInitializeLocalHostId();
    }

    /**
     * On a node that keeps the tables, replaces the peers file with their contents, which commit log replay may have
     * changed: Apache Cassandra 4.0 doesn't flush most peer changes.
     */
    public static void loadPeersFile()
    {
        if (areKept())
            Nodes.nodes().replacePeers(peers());
    }

    private static void addNodeInfo(Row.SimpleBuilder row, NodeInfo node)
    {
        row.add("data_center", node.getDataCenter())
           .add("host_id", node.getHostId())
           .add("rack", node.getRack())
           .add("release_version", node.getReleaseVersion() == null ? null : node.getReleaseVersion().toString())
           .add("schema_version", node.getSchemaVersion())
           .add("tokens", tokensAsSet(node.getTokens()));
    }

    private static LocalInfo localInfo(UntypedResultSet.Row row)
    {
        LocalInfo local = new LocalInfo();
        if (row.has("bootstrapped"))
            local.setBootstrapState(BootstrapState.valueOf(row.getString("bootstrapped")));
        local.setBroadcastAddressAndPort(address(row, "broadcast_address", "broadcast_port", DatabaseDescriptor.getStoragePort()));
        if (row.has("cluster_name"))
            local.setClusterName(row.getString("cluster_name"));
        if (row.has("cql_version"))
            local.setCqlVersion(new CassandraVersion(row.getString("cql_version")));
        if (row.has("gossip_generation"))
            local.setGossipGeneration(row.getInt("gossip_generation"));
        local.setListenAddressAndPort(address(row, "listen_address", "listen_port", DatabaseDescriptor.getStoragePort()));
        if (row.has("native_protocol_version"))
            local.setNativeProtocolVersion(row.getString("native_protocol_version"));
        if (row.has("partitioner"))
            local.setPartitioner(row.getString("partitioner"));
        local.setNativeTransportAddressAndPort(address(row, "rpc_address", "rpc_port", DatabaseDescriptor.getNativeTransportPort()));
        if (row.has("truncated_at"))
            local.setTruncationRecords(truncationRecords(row.getMap("truncated_at", UUIDType.instance, BytesType.instance)));
        readNodeInfo(row, local);
        return local;
    }

    /**
     * The peers of {@code system.peers_v2}, or of {@code system.peers} if it has none.
     */
    private static List<PeerInfo> peers()
    {
        List<PeerInfo> peers = new ArrayList<>();
        for (UntypedResultSet.Row row : rows(PartitionRangeReadCommand.allDataRead(PEERS_V2, FBUtilities.nowInSeconds())))
        {
            PeerInfo peer = new PeerInfo(address(row, "peer", "peer_port", DatabaseDescriptor.getStoragePort()));
            peer.setPreferred(address(row, "preferred_ip", "preferred_port", DatabaseDescriptor.getStoragePort()));
            peer.setNativeTransportAddressAndPort(address(row, "native_address", "native_port", DatabaseDescriptor.getNativeTransportPort()));
            readNodeInfo(row, peer);
            peers.add(peer);
        }
        if (!peers.isEmpty())
            return peers;

        for (UntypedResultSet.Row row : rows(PartitionRangeReadCommand.allDataRead(LEGACY_PEERS, FBUtilities.nowInSeconds())))
        {
            PeerInfo peer = new PeerInfo(address(row, "peer", null, DatabaseDescriptor.getStoragePort()));
            peer.setPreferred(address(row, "preferred_ip", null, DatabaseDescriptor.getStoragePort()));
            peer.setNativeTransportAddressAndPort(address(row, "rpc_address", null, DatabaseDescriptor.getNativeTransportPort()));
            readNodeInfo(row, peer);
            peers.add(peer);
        }
        return peers;
    }

    private static void readNodeInfo(UntypedResultSet.Row row, NodeInfo node)
    {
        if (row.has("data_center"))
            node.setDataCenter(row.getString("data_center"));
        if (row.has("host_id"))
            node.setHostId(row.getUUID("host_id"));
        if (row.has("rack"))
            node.setRack(row.getString("rack"));
        if (row.has("release_version"))
            node.setReleaseVersion(new CassandraVersion(row.getString("release_version")));
        if (row.has("schema_version"))
            node.setSchemaVersion(row.getUUID("schema_version"));
        if (row.has("tokens"))
        {
            Token.TokenFactory factory = DatabaseDescriptor.getPartitioner().getTokenFactory();
            List<Token> tokens = new ArrayList<>();
            for (String token : row.getSet("tokens", UTF8Type.instance))
                tokens.add(factory.fromString(token));
            tokens.sort(Comparator.naturalOrder());
            node.setTokens(tokens);
        }
    }

    @Nullable
    private static UntypedResultSet.Row localRow()
    {
        List<UntypedResultSet.Row> rows = rows(SinglePartitionReadCommand.fullPartitionRead(LOCAL, FBUtilities.nowInSeconds(), ByteBufferUtil.bytes(SystemKeyspace.LOCAL)));
        return rows.isEmpty() ? null : rows.get(0);
    }

    private static List<UntypedResultSet.Row> rows(ReadCommand command)
    {
        List<UntypedResultSet.Row> rows = new ArrayList<>();
        try (ReadExecutionController controller = command.executionController();
             PartitionIterator partitions = UnfilteredPartitionIterators.filter(command.executeLocally(controller), command.nowInSec()))
        {
            while (partitions.hasNext())
            {
                try (RowIterator partition = partitions.next())
                {
                    while (partition.hasNext())
                        rows.add(UntypedResultSet.Row.fromInternalRow(command.metadata(), partition.partitionKey(), partition.next()));
                }
            }
        }
        return rows;
    }

    @Nullable
    private static InetAddressAndPort address(UntypedResultSet.Row row, String addressColumn, @Nullable String portColumn, int defaultPort)
    {
        if (!row.has(addressColumn))
            return null;
        InetAddress address = row.getInetAddress(addressColumn);
        return InetAddressAndPort.getByAddressOverrideDefaults(address, portColumn != null && row.has(portColumn) ? row.getInt(portColumn) : defaultPort);
    }

    @Nullable
    private static InetAddress address(@Nullable InetAddressAndPort address)
    {
        return address == null ? null : address.address;
    }

    @Nullable
    private static Integer port(@Nullable InetAddressAndPort address)
    {
        return address == null ? null : address.port;
    }

    @Nullable
    private static Set<String> tokensAsSet(@Nullable Collection<Token> tokens)
    {
        if (tokens == null)
            return null;
        Token.TokenFactory factory = DatabaseDescriptor.getPartitioner().getTokenFactory();
        Set<String> set = new HashSet<>(tokens.size());
        for (Token token : tokens)
            set.add(factory.toString(token));
        return set;
    }

    // Apache Cassandra 4.0's SystemKeyspace#truncationAsMapEntry
    private static Map<UUID, ByteBuffer> truncationRecordsAsMap(Map<UUID, LocalInfo.TruncationRecord> records)
    {
        Map<UUID, ByteBuffer> map = new HashMap<>();
        for (Map.Entry<UUID, LocalInfo.TruncationRecord> entry : records.entrySet())
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                CommitLogPosition.serializer.serialize(entry.getValue().position, out);
                out.writeLong(entry.getValue().truncatedAt);
                map.put(entry.getKey(), out.asNewBuffer());
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        }
        return map;
    }

    private static Map<UUID, LocalInfo.TruncationRecord> truncationRecords(Map<UUID, ByteBuffer> map)
    {
        Map<UUID, LocalInfo.TruncationRecord> records = new HashMap<>();
        for (Map.Entry<UUID, ByteBuffer> entry : map.entrySet())
        {
            try (DataInputBuffer in = new DataInputBuffer(entry.getValue(), true))
            {
                CommitLogPosition position = CommitLogPosition.serializer.deserialize(in);
                records.put(entry.getKey(), new LocalInfo.TruncationRecord(position, in.available() > 0 ? in.readLong() : Long.MIN_VALUE));
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        }
        return records;
    }
}
