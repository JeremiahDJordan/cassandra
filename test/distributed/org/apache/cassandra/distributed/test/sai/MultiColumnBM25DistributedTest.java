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

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class MultiColumnBM25DistributedTest extends TestBaseImpl
{
    private static final String OR = " WITH bm25_options = {'operator': 'OR'}";

    private static Cluster cluster;

    @BeforeClass
    public static void setupCluster() throws Exception
    {
        cluster = Cluster.build(3).withTokenCount(1).withDataDirCount(1)
                         .withConfig(config -> config.set("trie_read_path_enabled", true).with(GOSSIP).with(NETWORK)).start();
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @Test
    public void testDistributedTopK()
    {
        testDistributedTopK("ga");
        testDistributedTopK("ja");
    }

    private void testDistributedTopK(String version)
    {
        String keyspace = "rf1_" + version;
        String table = createIndexedTable(keyspace, 1, version);

        // One partition per replica with equal document frequencies and average lengths.
        int[] keys = new int[3];
        for (int i = 0; i < keys.length; i++)
        {
            keys[i] = cluster.get(i + 1).callOnInstance(() -> {
                for (int k = 0; ; k++)
                    if (StorageService.instance.getNaturalReplicasForToken(keyspace, "documents", Integer.toString(k))
                                               .endpoints().contains(FBUtilities.getBroadcastAddressAndPort()))
                        return k;
            });
            // the first row has the terms in both columns, the second one in the body, and the third one has one of them
            String[][] documents = { { "red" + " filler".repeat(i), "shoe" + " filler".repeat(i) },
                                     { "hat" + " filler".repeat(8 - i), "red shoe" + " filler".repeat(9 - i) },
                                     { "red" + " filler".repeat(8), "hat" + " filler".repeat(8) } };
            for (int c = 0; c < documents.length; c++)
            {
                cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, title, category) VALUES (?, ?, ?, ?)", ONE, keys[i], c, documents[c][0], c % 2);
                cluster.coordinator(1).execute("UPDATE " + table + " SET body = ? WHERE k = ? AND c = ?", ONE, documents[c][1], keys[i], c);
            }
        }

        String select = "SELECT k, c FROM " + table;
        String order = " ORDER BY (title ^ 2.0, body) BM25 OF 'red shoe' LIMIT ";
        for (int coordinator : new int[]{ 1, 2 })
        {
            assertRows(cluster.coordinator(coordinator).execute(select + order + 2, ONE), row(keys[0], 0), row(keys[1], 0));
            assertRows(cluster.coordinator(coordinator).execute(select + order + 10, ONE),
                       row(keys[0], 0), row(keys[1], 0), row(keys[2], 0), row(keys[2], 1), row(keys[1], 1), row(keys[0], 1));
            assertRows(cluster.coordinator(coordinator).execute(select + " WHERE category = 1" + order + 10 + OR, ONE),
                       row(keys[2], 1), row(keys[1], 1), row(keys[0], 1));
            assertRows(cluster.coordinator(coordinator).execute(select + " WHERE category = 0" + order + 10, ONE),
                       row(keys[0], 0), row(keys[1], 0), row(keys[2], 0));
            assertRows(cluster.coordinator(coordinator).execute(select + order.replace("^ 2.0, body", "^ 0.01, body ^ 100") + 1 + OR, ONE), row(keys[2], 1));
            cluster.forEach(node -> node.flush(keyspace));
        }

        cluster.coordinator(2).execute("UPDATE " + table + " SET body = 'hat' WHERE k = ? AND c = 0", ONE, keys[0]);
        cluster.coordinator(3).execute("DELETE FROM " + table + " WHERE k = ? AND c = 0", ONE, keys[1]);
        assertRows(cluster.coordinator(3).execute(select + " WHERE category = 0" + order + 10, ONE), row(keys[2], 0));
    }

    /**
     * A replica that missed the write of a column ranks the rows without it until a read repairs it.
     */
    @Test
    public void testColumnsMissingFromReplica()
    {
        testColumnsMissingFromReplica("ga");
        testColumnsMissingFromReplica("ja");
    }

    private void testColumnsMissingFromReplica(String version)
    {
        String keyspace = "rf3_" + version;
        String table = createIndexedTable(keyspace, 3, version);
        for (int k = 0; k < 4; k++)
            cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, title, body) VALUES (?, 0, ?, 'hat') USING TIMESTAMP 100", ALL, k, "red" + " filler".repeat(k));
        cluster.forEach(node -> node.flush(keyspace));

        for (int node = 1; node <= 2; node++)
        {
            cluster.get(node).executeInternal("UPDATE " + table + " USING TIMESTAMP 200 SET body = 'red shoe' WHERE k = 3 AND c = 0");
            cluster.get(node).executeInternal("DELETE title FROM " + table + " USING TIMESTAMP 200 WHERE k = 0 AND c = 0");
        }

        String and = "SELECT k FROM " + table + " ORDER BY (title, body ^ 10) BM25 OF 'red shoe' LIMIT 10";
        String or = and + OR;
        for (int node = 1; node <= 2; node++)
        {
            assertRows(cluster.get(node).executeInternal(and), row(3));
            assertRows(cluster.get(node).executeInternal(or), row(3), row(1), row(2));
        }
        assertRows(cluster.get(3).executeInternal(and));
        assertRows(cluster.get(3).executeInternal(or), row(0), row(1), row(2), row(3));

        for (int k = 0; k < 4; k++)
            cluster.coordinator(1).execute("SELECT * FROM " + table + " WHERE k = ?", ALL, k);
        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                cluster.forEach(node -> node.flush(keyspace));
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                assertRows(cluster.coordinator(coordinator).execute(and, ONE), row(3));
                assertRows(cluster.coordinator(coordinator).execute(or, ONE), row(3), row(1), row(2));
            }
        }
    }

    private static String createIndexedTable(String keyspace, int replicationFactor, String version)
    {
        String table = keyspace + ".documents";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + replicationFactor + '}');
        cluster.forEach(node -> node.runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.parse(version))));
        cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, title text, body text, category int, PRIMARY KEY (k, c))");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + table + "(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + table + "(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + table + "(category) USING 'StorageAttachedIndex'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);
        return table;
    }
}
