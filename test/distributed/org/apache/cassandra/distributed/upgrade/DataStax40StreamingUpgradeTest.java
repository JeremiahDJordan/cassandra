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

package org.apache.cassandra.distributed.upgrade;

import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.BOOTSTRAP_SCHEMA_DELAY_MS;
import static org.apache.cassandra.config.CassandraRelevantProperties.BOOTSTRAP_SKIP_SCHEMA_CHECK;
import static org.apache.cassandra.config.CassandraRelevantProperties.IGNORED_SCHEMA_CHECK_ENDPOINTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.REPLACE_ADDRESS_FIRST_BOOT;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;

/**
 * Streaming between a DataStax 4.0 node and a node of this release in HCD_1, as they share a cluster during the
 * upgrade, in both directions, by entire sstables and by sections of uncompressed sstables. DataStax 4.0 sends entire
 * sstables without their index files. New nodes of this release also stream from it when they bootstrap or replace a node.
 */
public class DataStax40StreamingUpgradeTest extends TopologyDriveTestBase
{
    private static final int ROWS = 1000;

    @Test
    public void testStreamingFrom40() throws Throwable
    {
        testStreaming(true, false);
    }

    @Test
    public void testStreamingTo40() throws Throwable
    {
        testStreaming(false, false);
    }

    @Test
    public void testUncompressedStreamingFrom40() throws Throwable
    {
        testStreaming(true, true);
    }

    @Test
    public void testUncompressedStreamingTo40() throws Throwable
    {
        testStreaming(false, true);
    }

    @Test
    public void testBootstrapFromDataStax40Node() throws Throwable
    {
        // the ranges of the new node come from node 1, which is their only replica
        try (UpgradeableCluster cluster = clusterWithDataStax40Nodes(2, 1);
             WithProperties properties = new WithProperties().set(BOOTSTRAP_SKIP_SCHEMA_CHECK, true).set(BOOTSTRAP_SCHEMA_DELAY_MS, 10_000))
        {
            assertRowsOfReplica(cluster, bootstrap(cluster, newNode(cluster, "HCD_1")));
        }
    }

    @Test
    public void testReplaceNextToDataStax40Node() throws Throwable
    {
        try (UpgradeableCluster cluster = clusterWithDataStax40Nodes(3, 2);
             WithProperties properties = new WithProperties().set(REPLACE_ADDRESS_FIRST_BOOT, "127.0.0.3").set(IGNORED_SCHEMA_CHECK_ENDPOINTS, "127.0.0.1"))
        {
            cluster.get(3).shutdown().get();
            assertRowsOfReplica(cluster, bootstrap(cluster, newNode(cluster, "HCD_1")));
        }
    }

    @Test
    public void testReplaceWithoutSchemaRefused() throws Throwable
    {
        try (UpgradeableCluster cluster = clusterWithDataStax40Nodes(3, 2);
             WithProperties properties = new WithProperties().set(REPLACE_ADDRESS_FIRST_BOOT, "127.0.0.2")
                                                             .set(IGNORED_SCHEMA_CHECK_ENDPOINTS, "127.0.0.1,127.0.0.3")
                                                             .set(BOOTSTRAP_SKIP_SCHEMA_CHECK, true)
                                                             .set(BOOTSTRAP_SCHEMA_DELAY_MS, 10_000))
        {
            // the only node that can supply the schema
            cluster.get(2).shutdown().get();
            IInstanceConfig config = newNode(cluster, "HCD_1").set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
            assertStartupRefused(cluster.bootstrap(config, CURRENT_VERSION), "Could not get the schema in 10000 ms");
        }
    }

    /**
     * Node 2 runs this release in HCD_1, the others DataStax 4.0, with {@link #ROWS} rows written at ALL.
     */
    private static UpgradeableCluster clusterWithDataStax40Nodes(int nodes, int replicationFactor) throws Throwable
    {
        UpgradeableCluster cluster = builder(nodes, dataStax40Version(), config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(nodes + 1)).start();
        try
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + replicationFactor + '}'));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.cf (k text PRIMARY KEY, c1 text, c2 text)"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX cf_c1 ON %s.cf (c1) USING 'StorageAttachedIndex'"));
            for (int i = 0; i < ROWS; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.cf (k, c1, c2) VALUES (?, 'value1', 'value2')"), ConsistencyLevel.ALL, Integer.toString(i));
            cluster.forEach(node -> node.flush(KEYSPACE));
            restart(cluster, 2, CURRENT_VERSION, "HCD_1");
            return cluster;
        }
        catch (Throwable t)
        {
            cluster.close();
            throw t;
        }
    }

    /**
     * Checks that the node has the rows it replicates, and finds them through the index.
     */
    private static void assertRowsOfReplica(UpgradeableCluster cluster, IUpgradeableInstance node)
    {
        String address = node.config().broadcastAddress().getAddress().getHostAddress();
        ClusterUtils.awaitRingJoin(cluster.get(2), node);
        Set<String> expected = new HashSet<>();
        for (int i = 0; i < ROWS; i++)
        {
            String key = Integer.toString(i);
            if (cluster.get(2).nodetoolResult("getendpoints", KEYSPACE, "cf", key).getStdout().contains(address))
                expected.add(key);
        }
        assertThat(expected).isNotEmpty();
        assertThat(keys(node, "SELECT k FROM %s.cf")).isEqualTo(expected);
        assertThat(keys(node, "SELECT k FROM %s.cf WHERE c1 = 'value1'")).isEqualTo(expected);
    }

    private static Set<String> keys(IUpgradeableInstance node, String query)
    {
        Set<String> keys = new HashSet<>();
        for (Object[] row : node.executeInternal(withKeyspace(query)))
            keys.add((String) row[0]);
        return keys;
    }

    /**
     * Node 1 runs DataStax 4.0 and node 2 this release. The source node has rows that the target node lacks, which the
     * target node streams with a rebuild.
     */
    private static void testStreaming(boolean from40, boolean uncompressed) throws Throwable
    {
        Version v40 = dataStax40Version();
        try (UpgradeableCluster cluster = builder(2, v40, config -> config.set("stream_entire_sstables", !uncompressed)).start())
        {
            String compression = uncompressed ? " AND compression = {'enabled': 'false'}" : "";
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.cf (k text PRIMARY KEY, c1 text, c2 text) WITH compaction = {'class': 'LeveledCompactionStrategy'}" + compression));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX cf_c1 ON %s.cf (c1) USING 'StorageAttachedIndex'"));
            restart(cluster, 2, CURRENT_VERSION, "HCD_1");
            cluster.forEach(ClusterUtils::awaitRingHealthy);

            IUpgradeableInstance source = cluster.get(from40 ? 1 : 2);
            IUpgradeableInstance target = cluster.get(from40 ? 2 : 1);
            for (int i = 0; i < ROWS; i++)
                source.executeInternal(withKeyspace("INSERT INTO %s.cf (k, c1, c2) VALUES (?, 'value1', 'value2')"), Integer.toString(i));
            source.flush(KEYSPACE);

            target.executeInternal("TRUNCATE system.available_ranges");
            assertEquals(0, target.executeInternal(withKeyspace("SELECT k FROM %s.cf")).length);
            long mark = target.logs().mark();
            target.nodetoolResult("rebuild", "-ks", KEYSPACE).asserts().success();
            // the receiver reads entire sstables, or sections of them, as the sender streams them
            assertEquals(!uncompressed, !target.logs().grep(mark, "CassandraEntireSSTableStreamReader").getResult().isEmpty());
            assertEquals(uncompressed, !target.logs().grep(mark, "CassandraStreamReader").getResult().isEmpty());

            Object[][] rows = target.executeInternal(withKeyspace("SELECT k, c1, c2 FROM %s.cf"));
            assertEquals(ROWS, rows.length);
            Arrays.sort(rows, Comparator.comparingInt(row -> Integer.parseInt((String) row[0])));
            for (int i = 0; i < ROWS; i++)
                assertEquals(Arrays.asList(Integer.toString(i), "value1", "value2"), Arrays.asList(rows[i]));
            assertEquals(ROWS, target.executeInternal(withKeyspace("SELECT k FROM %s.cf WHERE c1 = 'value1'")).length);
        }
    }
}
