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

import java.util.Arrays;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class BetweenRegexFuzzyDistributedTest extends TestBaseImpl
{
    @Test
    public void testPatternsAndRangesAcrossReplicas() throws Throwable
    {
        try (Cluster cluster = Cluster.build(3).withConfig(config -> config.with(GOSSIP).with(NETWORK)).start())
        {
            for (int rf : new int[]{ 3, 1 })
            {
                String ks = "patterns_rf" + rf;
                String table = ks + ".items";
                cluster.schemaChange("CREATE KEYSPACE " + ks + " WITH replication = " +
                                     "{'class': 'SimpleStrategy', 'replication_factor': " + rf + "}");
                cluster.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, n int, v text, body text, raw text)");
                cluster.schemaChange("CREATE INDEX ON " + table + "(n) USING 'sai'");
                cluster.schemaChange("CREATE INDEX ON " + table + "(v) USING 'sai'");
                cluster.schemaChange("CREATE INDEX ON " + table + "(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
                SAIUtil.waitForIndexQueryableOnAllNodes(cluster, ks);

                String insert = "INSERT INTO " + table + " (k,n,v,body,raw) VALUES (?,?,?,?,?)";
                cluster.coordinator(1).execute(insert, ALL, 1, 10, "the", "THE cat", "the");
                cluster.coordinator(2).execute(insert, ALL, 2, 20, "then", "and then", "then");
                cluster.coordinator(3).execute(insert, ALL, 3, 30, "hat", "the hat", "hat");
                cluster.forEach(node -> node.flush(ks));

                String select = "SELECT k FROM " + table + " WHERE ";
                for (int i = 1; i <= cluster.size(); i++)
                {
                    ICoordinator coordinator = cluster.coordinator(i);
                    Object[][] rows = coordinator.execute(select + "n BETWEEN ? AND ? AND v RLIKE 'th.*'", ALL, 10, 20);
                    assertThat(Arrays.asList(rows)).extracting(r -> r[0]).containsExactlyInAnyOrder(1, 2);
                    assertRows(coordinator.execute(select + "v FUZZY ?~?", ALL, "teh", 1), row(1));
                    assertRows(coordinator.execute(select + "raw REGEX 'th.' ALLOW FILTERING", ALL), row(1));
                    rows = coordinator.execute(select + "body FUZZY 'TEH'~1", ALL);
                    assertThat(Arrays.asList(rows)).extracting(r -> r[0]).containsExactlyInAnyOrder(1, 3);
                    rows = coordinator.execute(select + "body TOKEN_FUZZY 'TEH'~1", ALL);
                    assertThat(Arrays.asList(rows)).extracting(r -> r[0]).containsExactlyInAnyOrder(1, 3);
                    rows = coordinator.execute(select + "body TOKEN_REGEX 'th(e|en)'", ALL);
                    assertThat(Arrays.asList(rows)).extracting(r -> r[0]).containsExactlyInAnyOrder(1, 2, 3);
                    assertRows(coordinator.execute(select + "body TOKEN_RLIKE 'ca.'", ALL), row(1));
                    assertRows(coordinator.execute(select + "v REGEX 'th.*' ORDER BY n DESC LIMIT 2", ALL), row(2), row(1));
                }

                cluster.coordinator(2).execute("UPDATE " + table + " SET v = 'dog', body = 'one dog' WHERE k = 1", ALL);
                cluster.coordinator(1).execute("DELETE FROM " + table + " WHERE k = 3", ALL);
                cluster.coordinator(3).execute(insert, ALL, 4, 40, "the", "THE dog", "the");
                for (int i = 1; i <= cluster.size(); i++)
                {
                    ICoordinator coordinator = cluster.coordinator(i);
                    assertRows(coordinator.execute(select + "v REGEX 'th.' OR body FUZZY 'teh'~1", ALL), row(4));
                    assertRows(coordinator.execute(select + "v REGEX 'th.' OR body TOKEN_FUZZY 'teh'~1", ALL), row(4));
                    assertRows(coordinator.execute(select + "body TOKEN_REGEX 'do.' AND body TOKEN_FUZZY 'teh'~1", ALL), row(4));
                    assertRows(coordinator.execute(select + "v FUZZY 'teh'~1", ALL), row(4));
                    assertRows(coordinator.execute(select + "n BETWEEN 30 AND 40", ALL), row(4));
                }

                testLargestFuzzyTerm(cluster, select);
                if (rf == 3)
                    testDivergentReplicas(cluster, table);
            }
        }
    }

    private static void testLargestFuzzyTerm(Cluster cluster, String select)
    {
        String accepted = " ".repeat(65531) + "the";
        for (int i = 1; i <= cluster.size(); i++)
        {
            ICoordinator coordinator = cluster.coordinator(i);
            for (String restriction : new String[]{ "body FUZZY ?~0", "k = 4 AND body FUZZY ?~0" })
            {
                assertRows(coordinator.execute(select + restriction, ALL, accepted), row(4));
                assertThatThrownBy(() -> coordinator.execute(select + restriction, ALL, ' ' + accepted))
                    .hasMessageContaining("on column body: The term exceeds 65534 bytes");
            }
        }
    }

    private static void testDivergentReplicas(Cluster cluster, String table)
    {
        // keep the replicas divergent for all the queries
        cluster.schemaChange("ALTER TABLE " + table + " WITH read_repair = 'NONE'");
        cluster.coordinator(1).execute("TRUNCATE " + table, ALL);
        String insert = "INSERT INTO " + table + " (k,n,v,body,raw) VALUES (?,?,?,?,?) USING TIMESTAMP ?";
        for (int k = 1; k <= 3; k++)
            cluster.coordinator(1).execute(insert, ALL, k, 10, "the", "THE cat", "the", 1L);

        // one replica alone has a newer value that doesn't match, a deletion, and a value that matches
        cluster.get(1).executeInternal(insert, 1, 90, "dog", "one dog", "dog", 2L);
        cluster.get(2).executeInternal("DELETE FROM " + table + " USING TIMESTAMP 2 WHERE k = 2");
        cluster.get(3).executeInternal(insert, 4, 10, "teh", "teh cat", "teh", 2L);

        String[] restrictions = { "v REGEX 't[eh]{2}'", "v FUZZY 'the'~1", "body FUZZY 'the'~1",
                                  "body TOKEN_REGEX 't[eh]{2}'", "body TOKEN_FUZZY 'the'~1", "n BETWEEN 5 AND 20",
                                  "raw REGEX 't[eh]{2}' ALLOW FILTERING", "raw FUZZY 'the'~1 ALLOW FILTERING" };
        for (String restriction : restrictions)
        {
            for (int i = 1; i <= cluster.size(); i++)
            {
                Object[][] rows = cluster.coordinator(i).execute("SELECT k FROM " + table + " WHERE " + restriction, ALL);
                assertThat(Arrays.asList(rows)).as(restriction).extracting(r -> r[0]).containsExactlyInAnyOrder(3, 4);
            }
        }
    }
}
