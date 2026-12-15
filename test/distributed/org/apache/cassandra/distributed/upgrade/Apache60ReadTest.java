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

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_60_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.assertVersions;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.restart;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.assertj.core.api.Assertions.assertThat;

public class Apache60ReadTest extends UpgradeTestBase
{
    @Test
    public void testNegationsThroughoutUpgrade() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, apache, apache))
        {
            // RF one makes each coordinator ask the other node for part of every range query.
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int, m map<int, int>, s set<int>, extra int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX v_idx ON %s.tbl (v) USING 'sai'"));
            for (int k = 0; k < 16; k++)
            {
                String map = new String[]{ "null", "{1:1}", "{2:2}", "{1:2}" }[k % 4];
                String set = new String[]{ "null", "{1}", "{2}", "{2}" }[k % 4];
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v, m, s) VALUES (?, 0, " + map + ", " + set + ")"), ALL, k);
            }
            writeTTL(cluster, 1, 1);
            checkRows(cluster);

            // Leave the Apache CMS member until last.
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 10, 10);
            checkRows(cluster);
            writeTTL(cluster, 2, 2);
            restart(cluster, 1, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 10, 10);
            checkRows(cluster);

            restart(cluster, 1, CURRENT_VERSION, "UPGRADING");
            assertVersions(cluster, 10, 1010);
            checkRows(cluster);
            writeTTL(cluster, 1, 3);
            restart(cluster, 2, CURRENT_VERSION, "UPGRADING");
            assertVersions(cluster, 1010, 1010);
            checkRows(cluster);
            for (int n = 1; n <= 2; n++)
            {
                restart(cluster, n, CURRENT_VERSION, "NONE");
                checkRows(cluster);
                for (int key = 1; key <= 3; key++)
                    checkTTL(cluster, n, key);
            }
        }
    }

    private static void writeTTL(UpgradeableCluster cluster, int coordinator, int key)
    {
        cluster.coordinator(coordinator).execute(withKeyspace("UPDATE %s.tbl USING TTL 630720000 SET extra = 42 WHERE k = ?"), ALL, key);
        cluster.forEach(node -> node.flush(KEYSPACE));
        checkTTL(cluster, coordinator, key);
    }

    private static void checkTTL(UpgradeableCluster cluster, int coordinator, int key)
    {
        Object[][] rows = cluster.coordinator(coordinator).execute(withKeyspace("SELECT extra, ttl(extra) FROM %s.tbl WHERE k = ?"), ALL, key);
        assertThat((int) rows[0][1]).isGreaterThan(600000000);
        assertThat(rows[0][0]).isEqualTo(42);
    }

    private static void checkRows(UpgradeableCluster cluster)
    {
        for (int n = 1; n <= 2; n++)
        {
            checkRows(cluster, n, "m[1] != 1", 3);
            checkRows(cluster, n, "s NOT CONTAINS 1", 2, 3);
            checkRows(cluster, n, "v = 0 AND s NOT CONTAINS 1", 2, 3);
            checkRows(cluster, n, "m NOT CONTAINS KEY 1", 2);
        }
    }

    private static void checkRows(UpgradeableCluster cluster, int node, String restriction, int... matches)
    {
        List<Integer> keys = new ArrayList<>();
        List<Integer> expected = new ArrayList<>();
        for (int k = 0; k < 16; k += 4)
            for (int match : matches)
                expected.add(k + match);
        String query = withKeyspace("SELECT k FROM %s.tbl WHERE " + restriction + " ALLOW FILTERING");
        cluster.coordinator(node).executeWithPaging(query, ALL, 2).forEachRemaining(row -> keys.add((Integer) row[0]));
        assertThat(keys).as("%s on node %s", query, node).containsExactlyInAnyOrderElementsOf(expected);
    }
}
