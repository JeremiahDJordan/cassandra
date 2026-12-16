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

package org.apache.cassandra.nodes;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.msgpack.jackson.dataformat.MessagePackFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

public class CC4UpgradeNodesPersistenceTest extends CQLTester
{
    private Path tempDir;
    private Path nodesDir;
    private File originalMetadataDir;
    private CC4UpgradeNodesPersistence persistence;

    @Before
    public void setUp() throws Exception
    {
        tempDir = Files.createTempDirectory("cc4-upgrade-test");
        nodesDir = Files.createDirectories(tempDir.resolve("nodes"));
        originalMetadataDir = DatabaseDescriptor.getMetadataDirectory();
        DatabaseDescriptor.setMetadataDirectory(new File(tempDir));
        persistence = new CC4UpgradeNodesPersistence();
        // as on the first start after CC4, system.local has no gossip generation. Let the running node's pending saves
        // of its own local information finish first, as they would write over the changes the tests make.
        Nodes.getInstance().awaitInflightUpdateCompletion();
        QueryProcessor.executeInternal("DELETE gossip_generation FROM system.local WHERE key = 'local'");
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setMetadataDirectory(originalMetadataDir);
    }

    @Test
    public void testLoadLocalMigratesFromCC4() throws Exception
    {
        UUID hostId = UUID.randomUUID();
        Token.TokenFactory tf = StorageService.instance.getTokenFactory();
        List<Token> tokens = Arrays.asList(tf.fromString("-100"), tf.fromString("100"));
        InetAddressAndPort broadcast = InetAddressAndPort.getByNameOverrideDefaults("127.0.0.1", 7000);

        Map<String, Object> cc4Local = new LinkedHashMap<>();
        cc4Local.put("host_id", serializeUUID(hostId));
        cc4Local.put("data_center", "dc1");
        cc4Local.put("rack", "rack1");
        cc4Local.put("release_version", "4.0.11");
        cc4Local.put("tokens", serializeTokens(tokens));
        cc4Local.put("broadcast_address_and_port", serializeAddress(broadcast));
        cc4Local.put("cluster_name", "MigrateCluster");

        writeMsgpack(nodesDir.resolve("local"), cc4Local);

        LocalInfo loaded = persistence.loadLocal();
        assertThat(loaded).isNotNull();
        assertThat(loaded.getHostId()).isEqualTo(hostId);
        assertThat(loaded.getDataCenter()).isEqualTo("dc1");
        assertThat(loaded.getRack()).isEqualTo("rack1");
        assertThat(loaded.getReleaseVersion()).isEqualTo(new CassandraVersion("4.0.11"));
        assertThat(loaded.getTokens()).containsExactlyInAnyOrderElementsOf(tokens);
        assertThat(loaded.getBroadcastAddressAndPort()).isEqualTo(broadcast);
        assertThat(loaded.getClusterName()).isEqualTo("MigrateCluster");

        // Verify data was persisted to system tables by reading with base NodesPersistence
        NodesPersistence basePersistence = new NodesPersistence();
        LocalInfo fromSystemTable = basePersistence.loadLocal();
        assertThat(fromSystemTable).isNotNull();
        assertThat(fromSystemTable.getHostId()).isEqualTo(hostId);
        assertThat(fromSystemTable.getDataCenter()).isEqualTo("dc1");
        assertThat(fromSystemTable.getClusterName()).isEqualTo("MigrateCluster");
    }

    @Test
    public void testLoadSkipsCC4FilesWithoutGossipGeneration() throws Exception
    {
        QueryProcessor.executeInternal("INSERT INTO system.local (key, gossip_generation) VALUES ('local', ?)", 1234);
        UUID hostId = new NodesPersistence().loadLocal().getHostId();

        Map<String, Object> cc4Local = new LinkedHashMap<>();
        cc4Local.put("host_id", serializeUUID(UUID.randomUUID()));
        cc4Local.put("cluster_name", "MigrateCluster");
        writeMsgpack(nodesDir.resolve("local"), cc4Local);

        LocalInfo loaded = persistence.loadLocal();
        assertThat(loaded.getHostId()).isEqualTo(hostId);
        assertThat(persistence.loadGossipGeneration()).isEqualTo(1234);
    }

    @Test
    public void testLoadLocalFallsBackToSystemTablesWhenNoCC4Files() throws Exception
    {
        Files.delete(nodesDir);

        LocalInfo loaded = persistence.loadLocal();
        NodesPersistence basePersistence = new NodesPersistence();
        LocalInfo fromSystemTable = basePersistence.loadLocal();

        assertThat(loaded).isNotNull();
        assertThat(loaded.getHostId()).isEqualTo(fromSystemTable.getHostId());
        assertThat(loaded.getDataCenter()).isEqualTo(fromSystemTable.getDataCenter());
        assertThat(loaded.getRack()).isEqualTo(fromSystemTable.getRack());
        assertThat(loaded.getClusterName()).isEqualTo(fromSystemTable.getClusterName());
    }

    @Test
    public void testLoadPeersMigratesFromCC4() throws Exception
    {
        UUID hostId1 = UUID.randomUUID();
        UUID hostId2 = UUID.randomUUID();
        InetAddressAndPort peer1 = InetAddressAndPort.getByNameOverrideDefaults("10.0.0.1", 7000);
        InetAddressAndPort peer2 = InetAddressAndPort.getByNameOverrideDefaults("10.0.0.2", 7000);

        Map<String, Object> cc4Peer1 = new LinkedHashMap<>();
        cc4Peer1.put("host_id", serializeUUID(hostId1));
        cc4Peer1.put("peer", serializeAddress(peer1));
        cc4Peer1.put("data_center", "dc1");
        cc4Peer1.put("rack", "rack1");
        cc4Peer1.put("release_version", "4.0.11");

        Map<String, Object> cc4Peer2 = new LinkedHashMap<>();
        cc4Peer2.put("host_id", serializeUUID(hostId2));
        cc4Peer2.put("peer", serializeAddress(peer2));
        cc4Peer2.put("data_center", "dc2");
        cc4Peer2.put("rack", "rack2");
        cc4Peer2.put("release_version", "4.0.11");

        writeMsgpack(nodesDir.resolve("peers"), Arrays.asList(cc4Peer1, cc4Peer2));

        List<PeerInfo> loaded = persistence.loadPeers().collect(Collectors.toList());
        assertThat(loaded).hasSize(2);

        PeerInfo p1 = loaded.stream().filter(p -> p.getHostId().equals(hostId1)).findFirst().orElse(null);
        assertThat(p1).isNotNull();
        assertThat(p1.getPeerAddressAndPort()).isEqualTo(peer1);
        assertThat(p1.getDataCenter()).isEqualTo("dc1");

        PeerInfo p2 = loaded.stream().filter(p -> p.getHostId().equals(hostId2)).findFirst().orElse(null);
        assertThat(p2).isNotNull();
        assertThat(p2.getPeerAddressAndPort()).isEqualTo(peer2);
        assertThat(p2.getDataCenter()).isEqualTo("dc2");

        // Verify data was persisted to system tables by reading with base NodesPersistence
        NodesPersistence basePersistence = new NodesPersistence();
        List<PeerInfo> fromSystemTable = basePersistence.loadPeers().collect(Collectors.toList());
        assertThat(fromSystemTable).hasSize(2);
        assertThat(fromSystemTable.stream().map(PeerInfo::getHostId).collect(Collectors.toSet()))
            .containsExactlyInAnyOrder(hostId1, hostId2);
    }

    @Test
    public void testLoadPeersFallsBackToSystemTablesWhenNoCC4Files() throws Exception
    {
        UUID hostId = UUID.randomUUID();
        InetAddressAndPort peer = InetAddressAndPort.getByNameOverrideDefaults("10.0.0.99", 7000);

        PeerInfo testPeer = new PeerInfo();
        testPeer.setPeerAddressAndPort(peer);
        testPeer.setHostId(hostId);
        testPeer.setDataCenter("dc1");
        testPeer.setRack("rack1");

        NodesPersistence basePersistence = new NodesPersistence();
        basePersistence.savePeer(testPeer);

        try
        {
            Files.delete(nodesDir);

            List<PeerInfo> loaded = persistence.loadPeers().collect(Collectors.toList());
            assertThat(loaded).isNotEmpty();

            PeerInfo loadedPeer = loaded.stream().filter(p -> p.getHostId().equals(hostId)).findFirst().orElse(null);
            assertThat(loadedPeer).isNotNull();
            assertThat(loadedPeer.getPeerAddressAndPort()).isEqualTo(peer);
            assertThat(loadedPeer.getDataCenter()).isEqualTo("dc1");
            assertThat(loadedPeer.getRack()).isEqualTo("rack1");
        }
        finally
        {
            basePersistence.deletePeer(peer);
        }
    }

    @Test
    public void testLoadSkipsCC4FilesNotNewerThanSystemTables() throws Exception
    {
        QueryProcessor.executeInternal("INSERT INTO system.local (key, gossip_generation) VALUES ('local', ?)", 2000);
        UUID hostId = new NodesPersistence().loadLocal().getHostId();
        InetAddressAndPort peer = InetAddressAndPort.getByNameOverrideDefaults("10.0.0.11", 7000);
        writeCC4LocalAndPeer(UUID.randomUUID(), 2000, peer);

        assertThat(persistence.loadLocal().getHostId()).isEqualTo(hostId);
        assertThat(persistence.loadPeers()).extracting(PeerInfo::getPeerAddressAndPort).doesNotContain(peer);
        assertThat(new NodesPersistence().loadGossipGeneration()).isEqualTo(2000);
    }

    @Test
    public void testLoadMigratesCC4FilesNewerThanSystemTables() throws Exception
    {
        QueryProcessor.executeInternal("INSERT INTO system.local (key, gossip_generation) VALUES ('local', ?)", 1000);
        InetAddressAndPort removed = InetAddressAndPort.getByNameOverrideDefaults("10.0.0.12", 7000);
        PeerInfo removedPeer = new PeerInfo();
        removedPeer.setPeerAddressAndPort(removed);
        removedPeer.setHostId(UUID.randomUUID());
        NodesPersistence basePersistence = new NodesPersistence();
        basePersistence.savePeer(removedPeer);
        UUID hostId = UUID.randomUUID();
        InetAddressAndPort peer = InetAddressAndPort.getByNameOverrideDefaults("10.0.0.13", 7000);
        writeCC4LocalAndPeer(hostId, 2000, peer);

        try
        {
            assertThat(persistence.loadLocal().getHostId()).isEqualTo(hostId);
            assertThat(persistence.loadPeers()).extracting(PeerInfo::getPeerAddressAndPort).containsExactly(peer);
            LocalInfo local = basePersistence.loadLocal();
            assertThat(local.getHostId()).isEqualTo(hostId);
            assertThat(local.getGossipGeneration()).isEqualTo(2000);
            assertThat(basePersistence.loadPeers()).extracting(PeerInfo::getPeerAddressAndPort).contains(peer).doesNotContain(removed);
        }
        finally
        {
            basePersistence.deletePeer(removed);
            basePersistence.deletePeer(peer);
        }
    }

    @Test
    public void testLoadMigratesEmptyCC4Peers() throws Exception
    {
        QueryProcessor.executeInternal("INSERT INTO system.local (key, gossip_generation) VALUES ('local', ?)", 1000);
        InetAddressAndPort removed = InetAddressAndPort.getByNameOverrideDefaults("10.0.0.14", 7000);
        PeerInfo removedPeer = new PeerInfo();
        removedPeer.setPeerAddressAndPort(removed);
        removedPeer.setHostId(UUID.randomUUID());
        NodesPersistence basePersistence = new NodesPersistence();
        basePersistence.savePeer(removedPeer);
        writeCC4LocalAndPeer(UUID.randomUUID(), 2000, null);

        try
        {
            persistence.loadLocal();
            assertThat(persistence.loadPeers()).isEmpty();
        }
        finally
        {
            basePersistence.deletePeer(removed);
        }
    }

    @Test
    public void testNodesDirectoryArchivedOnceAdmitted() throws Exception
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        CC4UpgradeNodesPersistence.resetForTesting();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
            persistence.loadPeers();
            CC4UpgradeNodesPersistence.archiveIfDue();
            assertThat(nodesDir).isDirectory();

            // loading the node information in UPGRADING leaves the directory until the start is admitted
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
            persistence.loadPeers();
            assertThat(nodesDir).isDirectory();
            CC4UpgradeNodesPersistence.archiveIfDue();
            assertThat(nodesDir).doesNotExist();
            assertThat(tempDir.resolve("nodes.migrated")).isDirectory();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    // ---- Helpers to write CC4-format msgpack data ----

    private void writeCC4LocalAndPeer(UUID hostId, int gossipGeneration, InetAddressAndPort peer) throws IOException
    {
        Map<String, Object> cc4Local = new LinkedHashMap<>();
        cc4Local.put("host_id", serializeUUID(hostId));
        cc4Local.put("cluster_name", "MigrateCluster");
        cc4Local.put("gossip_generation", gossipGeneration);
        writeMsgpack(nodesDir.resolve("local"), cc4Local);

        List<Map<String, Object>> cc4Peers = new ArrayList<>();
        if (peer != null)
        {
            Map<String, Object> cc4Peer = new LinkedHashMap<>();
            cc4Peer.put("host_id", serializeUUID(UUID.randomUUID()));
            cc4Peer.put("peer", serializeAddress(peer));
            cc4Peers.add(cc4Peer);
        }
        writeMsgpack(nodesDir.resolve("peers"), cc4Peers);
    }

    private static ObjectMapper createWriteMapper()
    {
        MessagePackFactory factory = new MessagePackFactory();
        factory.disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET);
        return new ObjectMapper(factory); // checkstyle: permit this instantiation
    }

    private static void writeMsgpack(Path path, Object data) throws IOException
    {
        ObjectMapper mapper = createWriteMapper();
        try (OutputStream out = Files.newOutputStream(path))
        {
            mapper.writeValue(out, data);
        }
    }

    private static long[] serializeUUID(UUID uuid)
    {
        return new long[]{ uuid.getMostSignificantBits(), uuid.getLeastSignificantBits() };
    }

    private static Object serializeAddress(InetAddressAndPort address)
    {
        InetAddress inet = address.getAddress();
        return new Object[]{ inet.getAddress(), address.getPort() };
    }

    private static Collection<byte[]> serializeTokens(Collection<Token> tokens)
    {
        return tokens.stream()
                     .map(t -> {
                         ByteBuffer bb = t.getPartitioner().getTokenFactory().toByteArray(t);
                         byte[] bytes = new byte[bb.remaining()];
                         bb.get(bytes);
                         return bytes;
                     })
                     .collect(Collectors.toList());
    }
}
