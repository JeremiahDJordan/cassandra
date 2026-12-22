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

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Clients through the upgrade of a DSE 6 cluster to the cluster metadata service, and through a rollback to DSE: at
 * every step each node coordinates writes, reads, logged batches, counter updates and lightweight transactions, and
 * reads what the earlier steps wrote. HCD 1.2 nodes stand for the DSE nodes (see {@link DseDialectTestBase}). What the
 * steps do to the system keyspaces is {@code Dse6ModeToMetadataServiceTest}'s.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse6ProcedureTest extends DseDialectTestBase
{
    private static final int NODES = 3;
    private static final String T = KEYSPACE + ".t";
    private static final String BATCHED = KEYSPACE + ".batched";
    private static final String COUNTED = KEYSPACE + ".counted";
    private static final String LWT = KEYSPACE + ".lwt";
    private static final int ADDED_KEYS = 1000;

    /** The number of times {@link #check} ran: the writes of each run have keys of their own. */
    private int checks;
    /** The number of rows {@link #checkAddedColumn} wrote, from {@link #ADDED_KEYS} on. */
    private int added;

    @Test
    public void upgrade() throws Throwable
    {
        try (WithProperties properties = harnessProperties();
             UpgradeableCluster cluster = formerDseNodes(NODES, StorageCompatibilityMode.DSE_6_8, c -> {}, this::setup))
        {
            check(cluster);
            for (String next : new String[]{ "UPGRADING", "NONE" })
            {
                for (IUpgradeableInstance node : cluster)
                {
                    node.shutdown().get();
                    // the operator's sign that no DSE node is left; the trie version is set for the whole JVM by the mode
                    Files.deleteIfExists(Paths.get(node.config().getString("metadata_directory"), DseUpgradeMarker.FILE_NAME));
                    TRIE_INDEX_FORMAT_VERSION.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
                    node.config().set("storage_compatibility_mode", next);
                    node.startup();
                    awaitRing(cluster);
                    check(cluster);
                }
            }
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (IUpgradeableInstance node : cluster)
                await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadata.current().epoch.isEqualOrAfter(Epoch.FIRST)));
            check(cluster);
            cluster.schemaChange("ALTER TABLE " + T + " ADD added int");
            check(cluster);
            checkAddedColumn(cluster);
            // from the replayed metadata log
            for (IUpgradeableInstance node : cluster)
                node.shutdown().get();
            for (IUpgradeableInstance node : cluster)
                node.startup();
            awaitRing(cluster);
            check(cluster);
            checkAddedColumn(cluster);
        }
    }

    /** One node at a time to this software, then back to HCD 1.2, on the files this software wrote. */
    @Test
    public void rollback() throws Throwable
    {
        try (WithProperties properties = harnessProperties();
             UpgradeableCluster cluster = hcd12Cluster(NODES, c -> {}))
        {
            setup(cluster);
            for (int node = 1; node <= NODES; node++)
            {
                prepareUpgrade(cluster, node, StorageCompatibilityMode.DSE_6_8);
                cluster.get(node).startup();
                check(cluster);
            }
            // HCD 1.2 reads sstables of this software and, for the writes from here on, its commit log
            for (IUpgradeableInstance node : cluster)
                node.flush(KEYSPACE);
            check(cluster);
            for (int node = 1; node <= NODES; node++)
            {
                rollBackToHcd12(cluster, node);
                checkLocally(cluster, node);
                check(cluster);
            }
        }
    }

    private void setup(UpgradeableCluster cluster)
    {
        cluster.schemaChange("CREATE TABLE " + T + " (k int PRIMARY KEY, v int)");
        cluster.schemaChange("CREATE TABLE " + BATCHED + " (k int PRIMARY KEY, v int)");
        cluster.schemaChange("CREATE TABLE " + COUNTED + " (k int PRIMARY KEY, c counter)");
        cluster.schemaChange("CREATE TABLE " + LWT + " (k int PRIMARY KEY, v int)");
        check(cluster);
    }

    private void check(UpgradeableCluster cluster)
    {
        for (int node = 1; node <= NODES; node++)
        {
            int k = checks++;
            cluster.coordinator(node).execute("INSERT INTO " + T + " (k, v) VALUES (?, ?)", ConsistencyLevel.ALL, k, k);
            cluster.coordinator(node).execute("BEGIN BATCH " +
                                              "INSERT INTO " + T + " (k, v) VALUES (" + -k + ", " + k + "); " +
                                              "INSERT INTO " + BATCHED + " (k, v) VALUES (" + k + ", " + k + "); " +
                                              "APPLY BATCH", ConsistencyLevel.ALL);
            cluster.coordinator(node).execute("UPDATE " + COUNTED + " SET c = c + 1 WHERE k = 0", ConsistencyLevel.ALL);
            Object[][] applied = checks == 1
                                 ? cluster.coordinator(node).execute("INSERT INTO " + LWT + " (k, v) VALUES (0, 1) IF NOT EXISTS", ConsistencyLevel.ALL)
                                 : cluster.coordinator(node).execute("UPDATE " + LWT + " SET v = ? WHERE k = 0 IF v = ?", ConsistencyLevel.ALL, checks, checks - 1);
            assertThat(applied[0][0]).isEqualTo(true);
        }
        for (int node = 1; node <= NODES; node++)
        {
            for (int k = 0; k < checks; k++)
            {
                assertRead(cluster, node, "SELECT v FROM " + T + " WHERE k = " + k, k);
                assertRead(cluster, node, "SELECT v FROM " + T + " WHERE k = " + -k, k);
                assertRead(cluster, node, "SELECT v FROM " + BATCHED + " WHERE k = " + k, k);
            }
            assertRead(cluster, node, "SELECT c FROM " + COUNTED + " WHERE k = 0", (long) checks);
            assertRead(cluster, node, "SELECT v FROM " + LWT + " WHERE k = 0", checks);
        }
    }

    /** Writes the added column through every node, and reads there what this and the earlier runs wrote. */
    private void checkAddedColumn(UpgradeableCluster cluster)
    {
        for (int node = 1; node <= NODES; node++, added++)
            cluster.coordinator(node).execute("INSERT INTO " + T + " (k, added) VALUES (?, ?)", ConsistencyLevel.ALL, ADDED_KEYS + added, added);
        for (int node = 1; node <= NODES; node++)
        {
            for (int k = 0; k < added; k++)
                assertRead(cluster, node, "SELECT added FROM " + T + " WHERE k = " + (ADDED_KEYS + k), k);
        }
    }

    /** What the restarted node has itself, before a read at ALL repairs it: every row is flushed or in its commit log. */
    private void checkLocally(UpgradeableCluster cluster, int node)
    {
        for (int k = 0; k < checks; k++)
            assertLocalRead(cluster, node, "SELECT v FROM " + T + " WHERE k = " + k, k);
        assertLocalRead(cluster, node, "SELECT c FROM " + COUNTED + " WHERE k = 0", (long) checks);
        assertLocalRead(cluster, node, "SELECT v FROM " + LWT + " WHERE k = 0", checks);
    }

    private static void assertLocalRead(UpgradeableCluster cluster, int node, String query, Object expected)
    {
        assertThat(cluster.get(node).executeInternal(query)).as("node %s alone: %s", node, query)
                                                            .isEqualTo(new Object[][]{ { expected } });
    }

    private static void assertRead(UpgradeableCluster cluster, int node, String query, Object expected)
    {
        assertThat(cluster.coordinator(node).execute(query, ConsistencyLevel.ALL)).as("node %s: %s", node, query)
                                                                                  .isEqualTo(new Object[][]{ { expected } });
    }

    private static void awaitRing(UpgradeableCluster cluster)
    {
        for (IUpgradeableInstance node : cluster)
            ClusterUtils.awaitRingHealthy(node);
    }
}
