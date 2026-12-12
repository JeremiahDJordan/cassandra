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

package org.apache.cassandra.db.virtual;

import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.dht.LocalPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.nodes.PeerInfo;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;

public class PeersTable extends AbstractVirtualTable
{

    public static String PEER = "peer";
    public static String PEER_PORT = "peer_port";
    public static String DATA_CENTER = "data_center";
    public static String HOST_ID = "host_id";
    public static String PREFERRED_IP = "preferred_ip";
    public static String PREFERRED_PORT = "preferred_port";
    public static String RACK = "rack";
    public static String RELEASE_VERSION = "release_version";
    public static String NATIVE_ADDRESS = "native_address";
    public static String NATIVE_PORT = "native_port";
    public static String SCHEMA_VERSION = "schema_version";
    public static String TOKENS = "tokens";
    public static String STATE = "state";

    public PeersTable(String keyspace)
    {
        super(TableMetadata.builder(keyspace, "peers")
                           .comment("Peers")
                           .kind(TableMetadata.Kind.VIRTUAL)
                           .partitioner(new LocalPartitioner(InetAddressType.instance))
                           .addPartitionKeyColumn(PEER, InetAddressType.instance)
                           .addClusteringColumn(PEER_PORT, Int32Type.instance)
                           .addRegularColumn(DATA_CENTER, UTF8Type.instance)
                           .addRegularColumn(RACK, UTF8Type.instance)
                           .addRegularColumn(HOST_ID, UUIDType.instance)
                           .addRegularColumn(PREFERRED_IP, InetAddressType.instance)
                           .addRegularColumn(PREFERRED_PORT, Int32Type.instance)
                           .addRegularColumn(NATIVE_ADDRESS, InetAddressType.instance)
                           .addRegularColumn(NATIVE_PORT, Int32Type.instance)
                           .addRegularColumn(RELEASE_VERSION, UTF8Type.instance)
                           .addRegularColumn(SCHEMA_VERSION, UUIDType.instance)
                           .addRegularColumn(STATE, UTF8Type.instance)
                           .addRegularColumn(TOKENS, SetType.getInstance(UTF8Type.instance, false))
                           .build());
    }

    public DataSet data()
    {
        SimpleDataSet result = new SimpleDataSet(metadata());

        ClusterMetadata metadata = ClusterMetadata.current();
        for (InetAddressAndPort addr : metadata.directory.allJoinedEndpoints())
        {
            NodeId peer = metadata.directory.peerId(addr);

            NodeAddresses addresses = metadata.directory.getNodeAddresses(peer);
            result.row(addr.getAddress(), addr.getPort())
                  .column(DATA_CENTER, metadata.directory.location(peer).datacenter)
                  .column(RACK, metadata.directory.location(peer).rack)
                  .column(HOST_ID, StorageService.hostId(metadata, peer))
                  .column(PREFERRED_IP, addresses.broadcastAddress.getAddress())
                  .column(PREFERRED_PORT, addresses.broadcastAddress.getPort())
                  .column(NATIVE_ADDRESS, addresses.nativeAddress.getAddress())
                  .column(NATIVE_PORT, addresses.nativeAddress.getPort())
                  .column(RELEASE_VERSION, metadata.directory.version(peer).cassandraVersion.toString())
                  .column(SCHEMA_VERSION, Schema.instance.getVersion()) //TODO
                  .column(STATE, metadata.directory.peerState(peer).toString())
                  .column(TOKENS, new HashSet<>(metadata.tokenMap.tokens(peer).stream().map((token) -> token.getToken().getTokenValue().toString()).collect(Collectors.toList())));
        }

        return result;
    }

    private static final Logger logger = LoggerFactory.getLogger(PeersTable.class);
    public static void updateLegacyPeerTable(NodeId nodeId, ClusterMetadata prev, ClusterMetadata next)
    {
        updateLegacyPeerTable(nodeId, prev, next, false);
    }

    /**
     * @param force save the peer even if Nodes holds the same values, for rows changed behind Nodes
     */
    public static void updateLegacyPeerTable(NodeId nodeId, ClusterMetadata prev, ClusterMetadata next, boolean force)
    {
        if (nodeId.equals(next.directory.peerId(FBUtilities.getBroadcastAddressAndPort())))
            return;

        if (next.directory.peerState(nodeId) == null || next.directory.peerState(nodeId) == NodeState.LEFT)
        {
            NodeAddresses addresses = prev.directory.getNodeAddresses(nodeId);
            if (addresses == null)
                addresses = next.directory.getNodeAddresses(nodeId);
            removeFromSystemPeersTables(addresses.broadcastAddress);
        }
        else if (NodeState.isPreJoin(next.directory.peerState(nodeId)))
        {
            logger.debug("{} is in pre-join state {}, not updating system.peers_v2 table", nodeId, next.directory.peerState(nodeId));
        }
        else
        {
            NodeAddresses addresses = next.directory.getNodeAddresses(nodeId);
            NodeAddresses oldAddresses = prev.directory.getNodeAddresses(nodeId);
            if (oldAddresses != null && !oldAddresses.broadcastAddress.equals(addresses.broadcastAddress))
                removeFromSystemPeersTables(oldAddresses.broadcastAddress);

            Location location = next.directory.location(nodeId);
            UUID hostId = StorageService.hostId(next, nodeId);
            CassandraVersion releaseVersion = next.directory.version(nodeId).cassandraVersion;
            UUID schemaVersion = next.schema.getVersion();
            List<Token> tokens = next.tokenMap.tokens(nodeId);
            // Nodes saves whole rows, so the peer's rows are written through it, not with CQL. A preferred address a
            // reconnecting snitch chose stays, a bare port doesn't. No sync: the rows only need to be readable once
            // this returns.
            Nodes.peers().updateAndAwaitPersistence(addresses.broadcastAddress, info -> {
                if (info.getPreferredAddressAndPort() == null || PeerInfo.isBarePort(info.getPreferredAddressAndPort()))
                    info.setPreferredAddressAndPort(addresses.broadcastAddress);
                return info.setNativeTransportAddressAndPort(addresses.nativeAddress)
                           .setDataCenter(location.datacenter)
                           .setRack(location.rack)
                           .setHostId(hostId)
                           .setReleaseVersion(releaseVersion)
                           .setSchemaVersion(schemaVersion)
                           .setTokens(tokens);
            }, force);
        }
    }

    public static void removeFromSystemPeersTables(InetAddressAndPort addr)
    {
        logger.debug("Purging {} from system.peers_v2 table", addr);
        Nodes.peers().removeAndAwaitPersistence(addr, true);
    }
}