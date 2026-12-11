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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.google.common.collect.ImmutableSet;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseNode;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.CQLSSTableWriter;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.msgpack.jackson.dataformat.MessagePackFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class DseNodeRecordsTest
{
    private Path metadataDir;
    private File originalMetadataDir;
    private StorageCompatibilityMode originalMode;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        // DSE's system.local and system.peers fixtures are of a cluster on Murmur3Partitioner
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        // for CQLSSTableWriter
        SchemaLoader.prepareServer();
    }

    @Before
    public void setUp() throws Exception
    {
        metadataDir = Files.createTempDirectory("dse-node-records");
        originalMetadataDir = DatabaseDescriptor.getMetadataDirectory();
        DatabaseDescriptor.setMetadataDirectory(new File(metadataDir));
        originalMode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setMetadataDirectory(originalMetadataDir);
        DatabaseDescriptor.setStorageCompatibilityMode(originalMode);
        new File(metadataDir).deleteRecursive();
    }

    @Test
    public void testRelease() throws Exception
    {
        assertAccepted(StorageCompatibilityMode.DSE_6_8);

        DseFixtures.installNodesDirectory(metadataDir, DseVersion.DSE_6_8_65, false);
        assertAccepted(StorageCompatibilityMode.DSE_6_8);
        assertAccepted(StorageCompatibilityMode.NONE);
        assertRefused(StorageCompatibilityMode.DSE_6_9, "this node ran DSE 6.8.65, not DSE 6.9");

        DseFixtures.installNodesDirectory(metadataDir, DseVersion.DSE_6_9_26, false);
        assertAccepted(StorageCompatibilityMode.DSE_6_9);
        assertRefused(StorageCompatibilityMode.DSE_6_8, "this node ran DSE 6.9.26, not DSE 6.8");

        assertThat(DseNodeRecords.releaseProblem("6.8.66", StorageCompatibilityMode.DSE_6_8)).isNull();
        assertThat(DseNodeRecords.releaseProblem(null, StorageCompatibilityMode.DSE_6_9)).isNull();
        assertThat(DseNodeRecords.releaseProblem("6.7.20", StorageCompatibilityMode.DSE_6_8)).isEqualTo("ran DSE 6.7.20, not DSE 6.8");
        assertThatThrownBy(() -> DseNodeRecords.releaseProblem("6.8.66", StorageCompatibilityMode.UPGRADING)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testGraphAndAnalytics() throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(metadataDir, DseVersion.DSE_6_9_26, false);
        assertAccepted(StorageCompatibilityMode.DSE_6_9);

        update(nodes.resolve("local"), local -> ((ObjectNode) local).put("graph", true));
        assertRefused(StorageCompatibilityMode.DSE_6_9, "this node runs DSE Graph");
        update(nodes.resolve("local"), local -> ((ObjectNode) local).put("graph", false).putArray("workloads").add("Cassandra").add("Search"));
        assertAccepted(StorageCompatibilityMode.DSE_6_9);
        update(nodes.resolve("local"), local -> ((ObjectNode) local).putArray("workloads").add("Graph"));
        assertRefused(StorageCompatibilityMode.DSE_6_9, "this node runs the workloads [Graph]");
        update(nodes.resolve("local"), local -> ((ObjectNode) local).putArray("workloads").add("Cassandra"));

        update(nodes.resolve("peers"), peers -> ((ObjectNode) peers.get(0)).putArray("workloads").add("Cassandra").add("SearchAnalytics"));
        UUID hostId = CC4NodesFileReader.tryReadPeerEntries().iterator().next().hostId;
        assertRefused(StorageCompatibilityMode.DSE_6_9, "node 127.0.0.2 (host id " + hostId + ") runs the workloads [Cassandra, SearchAnalytics]");
        assertRefused(StorageCompatibilityMode.DSE_6_9, "remove a peer that has left with nodetool removenode on a DSE node first");

        assertThat(DseNodeRecords.runningFeatures(ImmutableSet.of("Cassandra", "Search"), false)).isNull();
        assertThat(DseNodeRecords.runningFeatures(null, null)).isNull();
        assertThat(DseNodeRecords.runningFeatures(ImmutableSet.of("Analytics"), null)).isEqualTo("runs the workloads [Analytics]");
        assertThat(DseNodeRecords.runningFeatures(null, true)).isEqualTo("runs DSE Graph");
    }

    /**
     * DSE 5.1 records the release, workloads and graph flag of the node and its peers in system.local and system.peers,
     * which a node in DSE_5_1 reads before the tables open.
     */
    @Test
    public void testDse51Records() throws Exception
    {
        File local = new Directories(SystemKeyspace.Local).getDirectoryForNewSSTables();
        File peers = new Directories(SystemKeyspace.LegacyPeers).getDirectoryForNewSSTables();
        try
        {
            assertAccepted(StorageCompatibilityMode.DSE_5_1);

            // system.local of a DSE 5.1.51 node with Analytics and Graph on, in me-28, then off, in me-29 and me-30
            Path fixture;
            try (Stream<Path> tables = Files.list(DseFixtures.nodeDirectory(DseNode.DSE_5_1_51_FEATURES).resolve("system")))
            {
                fixture = tables.filter(table -> table.getFileName().toString().startsWith("local-")).findFirst().get();
            }
            copy(fixture, local, "me-28-");
            assertRefused(StorageCompatibilityMode.DSE_5_1, "this node runs the workloads [Analytics, Cassandra, Graph]");
            copy(fixture, local, "me-");
            // components a crash left without their sstable's data
            Files.copy(fixture.resolve("me-30-big-Statistics.db"), local.toPath().resolve("me-31-big-Statistics.db"));
            Files.copy(fixture.resolve("me-30-big-Statistics.db"), local.toPath().resolve("me-32-big-Statistics.db"));
            Files.write(local.toPath().resolve("me-32-big-Data.db"), new byte[0]);
            assertAccepted(StorageCompatibilityMode.DSE_5_1);
            // a newer record of another DSE 5.1 release, with graph on, which leaves workloads as they were
            File written = new File(Files.createTempDirectory("dse51-local"));
            try (CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                           .inDirectory(written)
                                                           .forTable("CREATE TABLE ks.local (key text PRIMARY KEY, dse_version text, graph boolean)")
                                                           .using("INSERT INTO ks.local (key, dse_version, graph) VALUES (?, '5.1.40', true) USING TIMESTAMP 9000000000000000")
                                                           .build())
            {
                writer.addRow("local");
            }
            copy(written.toPath(), local, "");
            assertRefused(StorageCompatibilityMode.DSE_5_1, "this node ran DSE 5.1.40, not DSE 5.1.51; upgrade DSE to 5.1.51 first; this node runs DSE Graph: " +
                                                            "start each node in the DSE mode that takes the release it ran, upgrading DSE first where said");
            for (File file : written.tryList())
                new File(local, file.name()).delete();
            written.deleteRecursive();
            assertAccepted(StorageCompatibilityMode.DSE_5_1);
            // a DSE 5.1 node in a DSE 6 mode
            assertRefused(StorageCompatibilityMode.DSE_6_8, "as DSE's records of the nodes show that this node ran DSE 5.1.51, not DSE 6.8; its mode is DSE_5_1");

            // a peer's row from when it ran Analytics, then as DSE writes it once the peer runs without, then removed
            UUID hostId = UUID.randomUUID();
            writePeers(peers, "INSERT INTO ks.peers (peer, host_id, workloads, graph) VALUES (?, " + hostId + ", {'Cassandra', 'Analytics'}, false) USING TIMESTAMP 1");
            assertRefused(StorageCompatibilityMode.DSE_5_1, "node 127.0.0.2 (host id " + hostId + ") runs the workloads [Analytics, Cassandra]");
            assertRefused(StorageCompatibilityMode.DSE_5_1, "remove a peer that has left with nodetool removenode on a DSE node first");
            writePeers(peers, "INSERT INTO ks.peers (peer, workloads) VALUES (?, {'Cassandra'}) USING TIMESTAMP 2");
            assertAccepted(StorageCompatibilityMode.DSE_5_1);
            writePeers(peers, "INSERT INTO ks.peers (peer, workloads) VALUES (?, {'Analytics'}) USING TIMESTAMP 3");
            assertRefused(StorageCompatibilityMode.DSE_5_1, "node 127.0.0.2 (host id " + hostId + ") runs the workloads [Analytics]");
            writePeers(peers, "DELETE FROM ks.peers USING TIMESTAMP 4 WHERE peer = ?");
            assertAccepted(StorageCompatibilityMode.DSE_5_1);

            DseFixtures.installNodesDirectory(metadataDir, DseVersion.DSE_6_8_65, false);
            assertRefused(StorageCompatibilityMode.DSE_5_1, "this node ran DSE 6.8.65, not DSE 5.1.51; its mode is DSE_6_8");
            // DSE 6's node files, not the system.local DSE 5.1 left before an upgrade to DSE 6
            assertAccepted(StorageCompatibilityMode.DSE_6_8);
        }
        finally
        {
            for (File directory : new File[]{ local, peers })
                Arrays.stream(directory.tryList()).forEach(File::deleteRecursive);
        }
        assertThat(DseNodeRecords.releaseProblem("5.1.51", StorageCompatibilityMode.DSE_5_1)).isNull();
        assertThat(DseNodeRecords.releaseProblem("5.1.40", StorageCompatibilityMode.DSE_5_1)).isEqualTo("ran DSE 5.1.40, not DSE 5.1.51; upgrade DSE to 5.1.51 first");
        assertThat(DseNodeRecords.releaseProblem("5.1.51.1", StorageCompatibilityMode.DSE_5_1)).isEqualTo("ran DSE 5.1.51.1, not DSE 5.1.51; upgrade DSE to 5.1.51 first");
        assertThat(DseNodeRecords.releaseProblem("5.1.40", StorageCompatibilityMode.DSE_6_8))
        .isEqualTo("ran DSE 5.1.40, not DSE 6.8; upgrade DSE to 5.1.51 first, whose mode is DSE_5_1");
        assertThat(DseNodeRecords.releaseProblem("6.8.66", StorageCompatibilityMode.DSE_5_1)).isEqualTo("ran DSE 6.8.66, not DSE 5.1.51; its mode is DSE_6_8");
    }

    // an sstable of DSE 5.1's system.peers with the columns the check reads, for peer 127.0.0.2
    private static void writePeers(File directory, String statement) throws IOException
    {
        try (CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                       .inDirectory(directory)
                                                       .forTable("CREATE TABLE ks.peers (peer inet PRIMARY KEY, host_id uuid, workloads frozen<set<text>>, graph boolean)")
                                                       .using(statement)
                                                       .build())
        {
            writer.addRow(InetAddress.getByName("127.0.0.2"));
        }
    }

    private static void copy(Path from, File to, String prefix) throws IOException
    {
        try (Stream<Path> files = Files.list(from))
        {
            for (Path file : (Iterable<Path>) files::iterator)
            {
                Path target = to.toPath().resolve(file.getFileName());
                if (file.getFileName().toString().startsWith(prefix) && !Files.exists(target))
                    Files.copy(file, target);
            }
        }
    }

    // rewrites a msgpack node file as DSE would have written it
    private static void update(Path file, Consumer<JsonNode> change) throws IOException
    {
        ObjectMapper mapper = new ObjectMapper(new MessagePackFactory()); // checkstyle: permit this instantiation
        JsonNode tree = mapper.readTree(Files.readAllBytes(file));
        change.accept(tree);
        Files.write(file, mapper.writeValueAsBytes(tree));
    }

    private static void assertAccepted(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        assertThatCode(DseNodeRecords::validate).doesNotThrowAnyException();
    }

    private static void assertRefused(StorageCompatibilityMode mode, String problem)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        assertThatThrownBy(DseNodeRecords::validate).isInstanceOf(ConfigurationException.class)
                                                    .hasMessageStartingWith("storage_compatibility_mode " + mode + " doesn't start")
                                                    .hasMessageContaining(problem);
    }
}
