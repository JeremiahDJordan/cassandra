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

package org.apache.cassandra.distributed.test.sai;

import java.util.Map;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that the {@code score()} of the rows that a coordinator merges from several replicas is the one it orders them by.
 */
public class ScoreProjectionDistributedTest extends TestBaseImpl
{
    private static final int ROWS = 30;

    private static Cluster cluster;

    @BeforeClass
    public static void setupCluster() throws Exception
    {
        cluster = Cluster.build(3).withTokenCount(1).withDataDirCount(1)
                         .withConfig(config -> config.with(GOSSIP).with(NETWORK)
                                                     .set("memtable", Map.of("configurations",
                                                                             Map.of("default",
                                                                                    Map.of("class_name", "TrieMemtable"))))
                                                     .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                     .set("sstable.selected_format", TrieTableFormat.NAME))
                         .start();
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @Test
    public void testOneReplica()
    {
        testScores("score_rf1", 1);
    }

    @Test
    public void testThreeReplicas()
    {
        testScores("score_rf3", 3);
    }

    private void testScores(String keyspace, int replicationFactor)
    {
        String table = keyspace + ".t";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + replicationFactor + '}');
        cluster.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, body text, v vector<float, 2>)");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + table + "(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + table + "(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);
        for (int k = 0; k < ROWS; k++)
            cluster.coordinator(1).execute("INSERT INTO " + table + " (k, body, v) VALUES (" + k + ", 'red" + " filler".repeat(k) + "', [1, " + k + "])", ALL);

        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                cluster.forEach(node -> node.flush(keyspace));
            for (boolean trieReads : new boolean[]{ false, true })
            {
                cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setTrieReadPathEnabled(trieReads)));
                for (boolean replicaScores : new boolean[]{ true, false })
                {
                    try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SAI_ANN_USE_SYNTHETIC_SCORE, replicaScores))
                    {
                        for (int coordinator = 1; coordinator <= 3; coordinator++)
                            assertScores(coordinator, table);
                    }
                }
            }
        }
    }

    private static void assertScores(int coordinator, String table)
    {
        // the euclidean similarity of [1, k] to [1, 0]
        assertRows(cluster.coordinator(coordinator).execute("SELECT k, score() FROM " + table + " ORDER BY v ANN OF [1, 0] LIMIT 4", ONE),
                   row(0, 1f), row(1, 0.5f), row(2, 0.2f), row(3, 0.1f));

        // the statistics of the term differ between the replicas, so only the order of the scores is known
        Object[][] rows = cluster.coordinator(coordinator).execute("SELECT k, score() FROM " + table + " ORDER BY body BM25 OF 'red' LIMIT " + ROWS, ONE);
        assertThat(rows).hasNumberOfRows(ROWS);
        for (int i = 0; i < rows.length; i++)
        {
            assertThat((Float) rows[i][1]).isPositive();
            if (i > 0)
                assertThat((Float) rows[i][1]).isLessThanOrEqualTo((Float) rows[i - 1][1]);
        }
    }
}
