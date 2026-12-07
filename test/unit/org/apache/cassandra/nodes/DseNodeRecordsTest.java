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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.function.Consumer;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.google.common.collect.ImmutableSet;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.ConfigurationException;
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
