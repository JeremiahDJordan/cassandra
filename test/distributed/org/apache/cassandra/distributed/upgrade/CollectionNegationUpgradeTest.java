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
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.metrics.ReadRepairMetrics;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * With one replica per partition, each coordinator reads some rows locally and others from the peer in the
 * other mode. With two replicas, verify digest reads and repair in both directions. Only the older
 * coordinator returns rows with a missing entry or collection for a negation.
 */
public class CollectionNegationUpgradeTest extends DataStaxUpgradeTestBase
{
    @Test
    public void testFromHcd1() throws Throwable
    {
        testNegations(dataStax40Version(), "HCD_1", 1);
    }

    @Test
    public void testFromHcd2() throws Throwable
    {
        testNegations(dataStax50Version(), "HCD_2", 1);
    }

    static void testNegations(Version earlier, String mode, int rf) throws Throwable
    {
        try (UpgradeableCluster cluster = builder(2, earlier, config -> {}).start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + rf + "}"));
            rollingRestart(cluster, CURRENT_VERSION, mode, (c, n) -> {});
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int, m map<int, int>, s set<int>, u map<int, int>)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX m_idx ON %s.tbl(entries(m)) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX s_idx ON %s.tbl(s) USING 'sai'"));
            for (int k = 0; k < 16; k++)
            {
                String map = new String[]{ "null", "{1:1}", "{2:2}", "{1:2}" }[k % 4];
                String set = new String[]{ "null", "{1}", "{2}", "{2}" }[k % 4];
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v, m, s, u) VALUES (?, 0, " + map + ", " + set + ", " + map + ")"), ALL, k);
            }
            cluster.forEach(node -> node.flush(KEYSPACE));

            restart(cluster, 1, CURRENT_VERSION, "UPGRADING");
            if (mode.equals("CASSANDRA_5"))
            {
                for (int node = 1; node <= 2; node++)
                    checkRefused(cluster, node);
            }
            else
            {
                checkRows(cluster, 1, true);
                checkRows(cluster, 2, false);
                if (rf == 2)
                {
                    checkReadRepair(cluster, 1, 2, true);
                    checkReadRepair(cluster, 2, 1, false);
                }
            }

            restart(cluster, 2, CURRENT_VERSION, "UPGRADING");
            checkRows(cluster, 2, true);
            rollingRestart(cluster, CURRENT_VERSION, "NONE", (c, n) -> checkRows(c, n, true));
        }
    }

    private static void checkReadRepair(UpgradeableCluster cluster, int coordinator, int replica, boolean threeValued)
    {
        IInvokableInstance reader = (IInvokableInstance) cluster.get(coordinator);
        long repairs = reader.callOnInstance(() -> ReadRepairMetrics.repairedBlocking.getCount());
        String missing = withKeyspace("SELECT v FROM %s.tbl WHERE k = 0 AND u[1] != 1 ALLOW FILTERING");
        assertThat(cluster.coordinator(coordinator).execute(missing, ALL).length).isEqualTo(threeValued ? 0 : 1);
        assertThat(reader.callOnInstance(() -> ReadRepairMetrics.repairedBlocking.getCount())).isEqualTo(repairs);

        // Both replicas match the predicate, but only one has the new value. ALL must repair the other one.
        int key = coordinator == 1 ? 3 : 7;
        cluster.get(replica).executeInternal(withKeyspace("UPDATE %s.tbl SET v = 42 WHERE k = ?"), key);
        String read = withKeyspace("SELECT v FROM %s.tbl WHERE k = ?");
        assertThat(cluster.get(coordinator).executeInternal(read, key)[0][0]).isEqualTo(0);
        assertThat(cluster.coordinator(coordinator).execute(read + " AND u[1] != 1 ALLOW FILTERING", ALL, key)[0][0]).isEqualTo(42);
        assertThat(cluster.get(coordinator).executeInternal(read, key)[0][0]).isEqualTo(42);
    }

    private static void checkRefused(UpgradeableCluster cluster, int node)
    {
        for (String restriction : new String[]{ "m[1] != 1", "u[1] != 1 ALLOW FILTERING", "s NOT CONTAINS 1", "u NOT CONTAINS KEY 1 ALLOW FILTERING" })
        {
            String query = withKeyspace("SELECT k FROM %s.tbl WHERE " + restriction);
            assertThatThrownBy(() -> cluster.coordinator(node).execute(query, ALL))
            .hasMessageContaining(restriction.contains("!=") ? "!=" : "NOT CONTAINS");
        }
    }

    private static void checkRows(UpgradeableCluster cluster, int node, boolean threeValued)
    {
        cluster.forEach(instance -> {
            for (String index : new String[]{ "m_idx", "s_idx" })
                SAIUtil.awaitIndexQueryableQuietly((IInvokableInstance) instance, KEYSPACE, "tbl", index);
        });
        for (String restriction : new String[]{ "m[1] != 1", "u[1] != 1 ALLOW FILTERING", "s NOT CONTAINS 1", "u NOT CONTAINS KEY 1 ALLOW FILTERING" })
        {
            String query = withKeyspace("SELECT k FROM %s.tbl WHERE " + restriction);
            List<Integer> keys = new ArrayList<>();
            cluster.coordinator(node).executeWithPaging(query, ALL, 2).forEachRemaining(row -> keys.add((Integer) row[0]));
            List<Integer> expected = new ArrayList<>();
            for (int k = 0; k < 16; k++)
            {
                boolean matches = restriction.startsWith("u NOT") ? k % 4 == 2 : k % 4 == 3 || (k % 4 == 2 && restriction.startsWith("s"));
                if (matches || (!threeValued && (k % 4 == 0 || k % 4 == 2)))
                    expected.add(k);
            }
            assertThat(keys).as("%s on node %s", query, node).containsExactlyInAnyOrderElementsOf(expected);
        }
    }
}
