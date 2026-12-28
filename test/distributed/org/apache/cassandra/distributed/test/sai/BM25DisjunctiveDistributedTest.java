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
import static org.assertj.core.api.Assertions.assertThat;

public class BM25DisjunctiveDistributedTest extends TestBaseImpl
{
    private static final String ORDER = " ORDER BY body BM25 OF 'red green missing' LIMIT ";
    private static final String OR = " WITH bm25_options = {'operator': 'OR'}";
    private static final String TWO = " WITH bm25_options = {'minimum_should_match': '2'}";

    private static Cluster cluster;

    @BeforeClass
    public static void setupCluster() throws Exception
    {
        cluster = Cluster.build(3).withTokenCount(1).withDataDirCount(1)
                         .withConfig(config -> config.with(GOSSIP).with(NETWORK)).start();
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

        // One partition per replica with equal document frequencies and average length.
        int[] keys = new int[3];
        for (int i = 0; i < keys.length; i++)
        {
            keys[i] = cluster.get(i + 1).callOnInstance(() -> {
                for (int k = 0; ; k++)
                    if (StorageService.instance.getNaturalReplicasForToken(keyspace, "documents", Integer.toString(k))
                                               .endpoints().contains(FBUtilities.getBroadcastAddressAndPort()))
                        return k;
            });
            String insert = "INSERT INTO " + table + " (k, c, body, category) VALUES (?, ?, ?, ?)";
            cluster.coordinator(1).execute(insert, ONE, keys[i], 0, "red green" + " filler".repeat(i), 1);
            cluster.coordinator(1).execute(insert, ONE, keys[i], 1, "red" + " filler".repeat(8 - i), 1);
            cluster.coordinator(1).execute(insert, ONE, keys[i], 2, "green" + " filler".repeat(8), 2);
        }
        String select = "SELECT k, c FROM " + table;
        String filtered = select + " WHERE category = 1";
        for (int coordinator : new int[]{ 1, 2 })
        {
            assertRows(cluster.coordinator(coordinator).execute(select + ORDER + 2 + OR, ONE),
                       row(keys[0], 0), row(keys[1], 0));
            assertRows(cluster.coordinator(coordinator).execute(select + ORDER + 10 + TWO, ONE),
                       row(keys[0], 0), row(keys[1], 0), row(keys[2], 0));
            assertThat(cluster.coordinator(coordinator).execute(filtered + ORDER + 10 + OR, ONE)).hasNumberOfRows(6);
            assertRows(cluster.coordinator(coordinator).execute(filtered + ORDER + "10 WITH bm25_options = {'minimum_should_match': '75%'}", ONE),
                       row(keys[0], 0), row(keys[1], 0), row(keys[2], 0));
            cluster.forEach(node -> node.flush(keyspace));
        }

        cluster.coordinator(2).execute("UPDATE " + table + " SET body = 'blue' WHERE k = ? AND c = 0", ONE, keys[0]);
        cluster.coordinator(3).execute("DELETE FROM " + table + " WHERE k = ? AND c = 0", ONE, keys[1]);
        cluster.coordinator(1).execute("UPDATE " + table + " SET body = 'green' WHERE k = ? AND c = 0", ONE, keys[2]);
        assertRows(cluster.coordinator(3).execute(select + ORDER + 10 + TWO, ONE));
        assertThat(cluster.coordinator(3).execute(filtered + ORDER + 10 + OR, ONE)).hasNumberOfRows(4);
    }

    /**
     * A replica that missed some overwrites ranks its older values until a read repairs them.
     */
    @Test
    public void testStaleReplica()
    {
        testStaleReplica("ga");
        testStaleReplica("ja");
    }

    private void testStaleReplica(String version)
    {
        String keyspace = "rf3_" + version;
        String table = createIndexedTable(keyspace, 3, version);
        String insert = "INSERT INTO " + table + " (k, c, body) VALUES (?, 0, ?) USING TIMESTAMP 100";
        String[] bodies = { "red green", "red green filler", "red filler filler filler", "filler" };
        for (int k = 0; k < bodies.length; k++)
            cluster.coordinator(1).execute(insert, ALL, k, bodies[k]);
        cluster.forEach(node -> node.flush(keyspace));

        for (int node = 1; node <= 2; node++)
        {
            cluster.get(node).executeInternal("UPDATE " + table + " USING TIMESTAMP 200 SET body = 'green filler filler filler filler' WHERE k = 0 AND c = 0");
            cluster.get(node).executeInternal("DELETE FROM " + table + " USING TIMESTAMP 200 WHERE k = 1 AND c = 0");
            cluster.get(node).executeInternal("UPDATE " + table + " USING TIMESTAMP 200 SET body = 'red green' WHERE k = 3 AND c = 0");
        }

        String select = "SELECT k FROM " + table + ORDER + 10;
        for (int node = 1; node <= 2; node++)
        {
            assertRows(cluster.get(node).executeInternal(select + OR), row(3), row(2), row(0));
            assertRows(cluster.get(node).executeInternal(select + TWO), row(3));
        }
        assertRows(cluster.get(3).executeInternal(select + OR), row(0), row(1), row(2));
        assertRows(cluster.get(3).executeInternal(select + TWO), row(0), row(1));

        for (int k = 0; k < bodies.length; k++)
            cluster.coordinator(1).execute("SELECT * FROM " + table + " WHERE k = ?", ALL, k);
        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                cluster.forEach(node -> node.flush(keyspace));
            assertRows(cluster.get(3).executeInternal(select + OR), row(3), row(2), row(0));
            assertRows(cluster.get(3).executeInternal(select + TWO), row(3));
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                assertRows(cluster.coordinator(coordinator).execute(select + OR, ONE), row(3), row(2), row(0));
                assertRows(cluster.coordinator(coordinator).execute(select + TWO, ONE), row(3));
            }
        }
    }

    private static String createIndexedTable(String keyspace, int replicationFactor, String version)
    {
        String table = keyspace + ".documents";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + replicationFactor + '}');
        cluster.forEach(node -> node.runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.parse(version))));
        cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, body text, category int, PRIMARY KEY (k, c))");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + table + "(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + table + "(category) USING 'StorageAttachedIndex'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);
        return table;
    }
}
