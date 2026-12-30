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
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

public class NegatedPatternsDistributedTest extends TestBaseImpl
{
    private static final String INSERT = "INSERT INTO %s (k, n, v, body, raw) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?";

    @Test
    public void testNegatedPatternsAcrossReplicas() throws Throwable
    {
        try (Cluster cluster = Cluster.build(3).withConfig(config -> config.with(GOSSIP).with(NETWORK)).start())
        {
            for (int rf : new int[]{ 3, 1 })
            {
                String ks = "negations_rf" + rf;
                String table = ks + ".items";
                cluster.schemaChange("CREATE KEYSPACE " + ks + " WITH replication = " +
                                     "{'class': 'SimpleStrategy', 'replication_factor': " + rf + "}");
                cluster.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, n int, v text, body text, raw text) WITH read_repair = 'NONE'");
                cluster.schemaChange("CREATE INDEX ON " + table + "(n) USING 'sai'");
                cluster.schemaChange("CREATE INDEX ON " + table + "(v) USING 'sai'");
                cluster.schemaChange("CREATE INDEX ON " + table + "(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
                SAIUtil.waitForIndexQueryableOnAllNodes(cluster, ks);

                String insert = String.format(INSERT, table);
                cluster.coordinator(1).execute(insert, ALL, 1, 10, "the", "THE cat", "the", 1L);
                cluster.coordinator(2).execute(insert, ALL, 2, 10, "hat", "!!!", "hat", 1L);
                cluster.coordinator(3).execute("INSERT INTO " + table + " (k, n) VALUES (3, 20) USING TIMESTAMP 1", ALL);
                checkRows(cluster, table, 2, 3);
                cluster.forEach(node -> node.flush(ks));
                checkRows(cluster, table, 2, 3);
                assertSelects(cluster, table, "n = 20 AND v NOT LIKE 'th%'", 3);
                assertSelects(cluster, table, "n = 20 OR NOT (body TOKEN_LIKE '_%')", 2, 3);

                cluster.coordinator(2).execute("DELETE v, body, raw FROM " + table + " USING TIMESTAMP 2 WHERE k = 1", ALL);
                cluster.coordinator(1).execute(insert, ALL, 3, 20, "the", "the dog", "the", 2L);
                checkRows(cluster, table, 1, 2);

                if (rf == 3)
                    testDivergentReplicas(cluster, table);
            }
        }
    }

    private static void testDivergentReplicas(Cluster cluster, String table)
    {
        cluster.coordinator(1).execute("TRUNCATE " + table, ALL);
        String insert = String.format(INSERT, table);
        for (int k = 1; k <= 3; k++)
            cluster.coordinator(1).execute(insert, ALL, k, 10, "the", "THE cat", "the", 1L);
        cluster.coordinator(1).execute(insert, ALL, 4, 10, "dog", "!!!", "dog", 1L);

        // one replica alone has a newer value that the patterns don't match, a deletion, and a newer value that they match
        cluster.get(1).executeInternal(insert, 1, 10, "dog", "!!!", "dog", 2L);
        cluster.get(2).executeInternal("DELETE v, body, raw FROM " + table + " USING TIMESTAMP 2 WHERE k = 2");
        cluster.get(3).executeInternal(insert, 4, 10, "the", "the", "the", 2L);
        checkRows(cluster, table, 1, 2);
        cluster.forEach(node -> node.flush(table.substring(0, table.indexOf('.'))));
        checkRows(cluster, table, 1, 2);
    }

    private static void checkRows(Cluster cluster, String table, Integer... keys)
    {
        String[] restrictions = { "v NOT LIKE 'th%'", "NOT (v LIKE '%he')", "NOT (v REGEX 't[eh]{2}')", "NOT (v FUZZY 'teh'~1)",
                                  "NOT (body TOKEN_LIKE '_%')", "NOT (body TOKEN_REGEX '.*')", "NOT (body TOKEN_RLIKE 't[eh]{2}')",
                                  "NOT (body TOKEN_FUZZY 'teh'~1)", "NOT (body FUZZY 'teh'~1)",
                                  "raw NOT LIKE 'th%' ALLOW FILTERING", "NOT (raw RLIKE 'th.') ALLOW FILTERING" };
        for (String restriction : restrictions)
            assertSelects(cluster, table, restriction, keys);
    }

    private static void assertSelects(Cluster cluster, String table, String restriction, Integer... keys)
    {
        for (int i = 1; i <= cluster.size(); i++)
        {
            Object[][] rows = cluster.coordinator(i).execute("SELECT k FROM " + table + " WHERE " + restriction, ALL);
            assertThat(Arrays.asList(rows)).as(restriction).extracting(r -> r[0]).containsExactlyInAnyOrder((Object[]) keys);
        }
    }
}
