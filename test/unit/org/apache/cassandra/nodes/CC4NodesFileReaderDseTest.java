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

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The node metadata files DSE 6.8.65 and 6.9.26 wrote, read by the CC4 reader and imported by
 * {@link CC4UpgradeNodesPersistence}, which keeps them in place in storage_compatibility_mode DSE_6_8 and DSE_6_9.
 */
public class CC4NodesFileReaderDseTest extends CQLTester
{
    private static final UUID HOST_6926 = UUID.fromString("55771b40-b5c1-4123-94e5-8af8ce644811");
    private static final UUID HOST_6865 = UUID.fromString("0c646ff5-7983-460a-9aad-b0cdd24df296");

    private Path tempDir;
    private File originalMetadataDir;
    private StorageCompatibilityMode modeBefore;

    @Before
    public void setUp() throws Exception
    {
        tempDir = Files.createTempDirectory("dse-nodes-test");
        originalMetadataDir = DatabaseDescriptor.getMetadataDirectory();
        DatabaseDescriptor.setMetadataDirectory(new File(tempDir));
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        // the fixtures' entries carry the storage port 7000, which the tests tell from the configured one
        assertThat(DatabaseDescriptor.getStoragePort()).isNotEqualTo(7000);
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setMetadataDirectory(originalMetadataDir);
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        new File(tempDir).deleteRecursive();
    }

    @Test
    public void testLocalOf6926() throws Exception
    {
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        LocalInfo info = CC4NodesFileReader.tryReadLocalInfo();
        assertThat(info.getHostId()).isEqualTo(HOST_6926);
        assertThat(info.getDataCenter()).isEqualTo("Cassandra");
        assertThat(info.getRack()).isEqualTo("rack1");
        assertThat(info.getReleaseVersion()).isEqualTo(new CassandraVersion("4.0.0.6926"));
        assertThat(info.getSchemaVersion()).isEqualTo(UUID.fromString("1a50fe72-f814-3069-b1f3-46399971119e"));
        assertThat(info.getTokens()).hasSize(8).contains(new LongToken(0x03a792a7aae0319fL));
        assertThat(info.getClusterName()).isEqualTo("Test Cluster");
        assertThat(info.getBroadcastAddressAndPort()).isEqualTo(address("127.0.0.1", 7000));
        assertThat(info.getListenAddressAndPort()).isEqualTo(address("127.0.0.1", 7000));
        assertThat(info.getNativeTransportAddressAndPort()).isEqualTo(address("127.0.0.1", 9042));
        assertThat(info.getGossipGeneration()).isNotNull();
    }

    @Test
    public void testLocalOf6865() throws Exception
    {
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_8_65, false);
        LocalInfo info = CC4NodesFileReader.tryReadLocalInfo();
        assertThat(info.getHostId()).isEqualTo(HOST_6865);
        assertThat(info.getDataCenter()).isEqualTo("dc1");
        assertThat(info.getReleaseVersion()).isEqualTo(new CassandraVersion("4.0.0.6865"));
        assertThat(info.getClusterName()).isEqualTo("dse-lab");
        assertThat(info.getTokens()).hasSize(8).contains(new LongToken(0xd1007c20b359779dL));
        assertThat(info.getBroadcastAddressAndPort()).isEqualTo(address("192.168.57.11", 7000));
        assertThat(info.getNativeTransportAddressAndPort()).isEqualTo(address("192.168.57.11", 9042));
    }

    @Test
    public void testPeers() throws Exception
    {
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_8_65, false);
        List<PeerInfo> peers = CC4NodesFileReader.tryReadPeers().collect(Collectors.toList());
        assertThat(peers).extracting(PeerInfo::getPeerAddressAndPort)
                         .containsExactlyInAnyOrder(address("192.168.57.12", 7000), address("192.168.57.13", 7000));
        for (PeerInfo peer : peers)
        {
            assertThat(peer.getDataCenter()).isEqualTo("dc1");
            assertThat(peer.getTokens()).hasSize(8);
            assertThat(peer.getPreferredAddressAndPort()).isNull();
            assertThat(peer.getNativeTransportAddressAndPort()).isEqualTo(address(peer.getPeerAddressAndPort().getHostAddress(false), 9042));
        }

        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        peers = CC4NodesFileReader.tryReadPeers().collect(Collectors.toList());
        assertThat(peers).hasSize(1);
        assertThat(peers.get(0).getPeerAddressAndPort()).isEqualTo(address("127.0.0.2", 7000));
        assertThat(peers.get(0).getHostId()).isEqualTo(UUID.fromString("c7285630-7be5-42e6-b839-1e318e32db74"));
        assertThat(peers.get(0).getNativeTransportAddressAndPort()).isEqualTo(address("127.0.0.2", 9043));

        // a DSE 6.9 node without peers writes an empty map
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, true);
        assertThat(CC4NodesFileReader.tryReadPeers()).isEmpty();
    }

    @Test
    public void testTruncationRecord() throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, true);
        Files.copy(DseFixtures.nodesLocalAfterTruncate(), nodes.resolve("local"), StandardCopyOption.REPLACE_EXISTING);
        TruncationRecord record = CC4NodesFileReader.tryReadLocalInfo().getTruncationRecords().get(UUID.fromString("467ee541-b828-11f1-9f9f-754297a7ef99"));
        assertThat(record.position).isEqualTo(new CommitLogPosition(1790256233261L, 253237));
        assertThat(record.truncatedAt).isEqualTo(1790262194516L);
    }

    @Test
    public void testImport() throws Exception
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.NONE })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_8_65, false);
            // as on the first start after DSE, system.local has no gossip generation
            Nodes.getInstance().awaitInflightUpdateCompletion();
            QueryProcessor.executeInternal("DELETE gossip_generation FROM system.local WHERE key = 'local'");

            CC4UpgradeNodesPersistence persistence = new CC4UpgradeNodesPersistence();
            assertThat(persistence.loadLocal().getHostId()).isEqualTo(HOST_6865);
            assertThat(persistence.loadPeers().map(PeerInfo::getPeerAddressAndPort))
            .contains(address("192.168.57.12", 7000), address("192.168.57.13", 7000));
            assertThat(new NodesPersistence().loadLocal().getHostId()).isEqualTo(HOST_6865);

            // a node going back to DSE restarts from its files
            assertThat(Files.isDirectory(nodes)).as(mode.name()).isEqualTo(mode.isDse());
            assertThat(Files.isDirectory(tempDir.resolve("nodes.migrated"))).as(mode.name()).isEqualTo(!mode.isDse());
            for (String directory : new String[]{ "nodes", "nodes.migrated" })
            {
                if (Files.exists(tempDir.resolve(directory)))
                    new File(tempDir.resolve(directory)).deleteRecursive();
            }
        }
    }

    private static InetAddressAndPort address(String host, int port) throws Exception
    {
        return InetAddressAndPort.getByNameOverrideDefaults(host, port);
    }
}
