/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test.accord;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;

/**
 * Columns that were dropped and added again keep what Accord writes to them after that, and nothing from before.
 */
@RequiresClusterMetadataService
public class AccordColumnAddedAgainTest extends TestBaseImpl
{
    private static final String[] MODES = { "off", "full", "mixed_reads" };
    private static final String COLUMNS = " (k, c, v, a, w, x, m, u, s, l) VALUES (?, 1, 1, 'a', 1, {1}, {1: 1}, {a: 1, b: 1}, 1, [1])";
    private static final String WITHOUT_LIST = " (k, c, v, a, w, x, m, u, s) VALUES (?, 1, 1, 'a', 1, {1}, {1: 1}, {a: 1, b: 1}, 1)";

    @Test
    public void testWrites() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.with(NETWORK, GOSSIP)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TYPE %s.udt (a int, b int)"));
            for (String mode : MODES)
            {
                createTable(cluster, mode);
                execute(cluster, "INSERT INTO " + table(mode) + COLUMNS, 0);
                dropAndAddColumns(cluster, mode);
                int key = 1;
                for (String columns : new String[]{ COLUMNS, WITHOUT_LIST })
                {
                    for (String using : new String[]{ "", " USING TTL 100000" })
                    {
                        String insert = "INSERT INTO " + table(mode) + columns;
                        execute(cluster, insert + using, key++);
                        execute(cluster, insert + " IF NOT EXISTS" + using, key++);
                        execute(cluster, mode.equals("off") ? insert + using
                                                            : "BEGIN TRANSACTION " + insert + "; COMMIT TRANSACTION", key++);
                    }
                }

                String where = " WHERE k = ? AND c = 1";
                for (String change : new String[]{ "UPDATE " + table(mode) + " SET v = 2, a = 'b', x = {2}, m[1] = 2, s = 2, l = l + [2]" + where,
                                                   "DELETE v, a, x, m[1], u, s, l[0] FROM " + table(mode) + where })
                {
                    for (String format : new String[]{ "%s", "%s IF w = 1", mode.equals("off") ? "%s" : "BEGIN TRANSACTION %s; COMMIT TRANSACTION" })
                    {
                        long timestamp = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
                        execute(cluster, "INSERT INTO " + table(mode) + COLUMNS + " USING TIMESTAMP " + timestamp, key);
                        execute(cluster, String.format(format, change), key++);
                    }
                }
            }
            assertSameRows(cluster);

            for (int node = 1; node <= 2; node++)
            {
                cluster.get(node).shutdown().get();
                cluster.get(node).startup();
            }
            assertSameRows(cluster);
        }
    }

    @Test
    public void testWriteFromBeforeTheDropAppliedAfter() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.with(NETWORK, GOSSIP)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TYPE %s.udt (a int, b int)"));
            createTable(cluster, "full");
            IMessageFilters.Filter filter = cluster.filters().outbound()
                                                   .verbs(Verb.ACCORD_APPLY_REQ.id, Verb.ACCORD_APPLY_AND_WAIT_REQ.id)
                                                   .from(1).to(2).drop();
            execute(cluster, "INSERT INTO " + table("full") + COLUMNS, 0);
            dropAndAddColumns(cluster, "full");
            filter.off();

            String select = "SELECT c, v, a, w, x, m, u, s, l FROM " + table("full") + " WHERE k = 0";
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .ignoreExceptions()
                      .untilAsserted(() -> assertRows(cluster.coordinator(2).execute(select, ConsistencyLevel.SERIAL), row(1, null, null, 1, null, null, null, null, null)));
            assertRows(cluster.get(2).executeInternal(select), row(1, null, null, 1, null, null, null, null, null));
        }
    }

    private static void createTable(Cluster cluster, String mode)
    {
        cluster.schemaChange("CREATE TABLE " + table(mode) + " (k int, c int, v int, a ascii, w int, x set<int>, m map<int, int>, " +
                             "u " + KEYSPACE + ".udt, s int static, l list<int>, PRIMARY KEY (k, c)) WITH transactional_mode = '" + mode + '\'');
    }

    private static void dropAndAddColumns(Cluster cluster, String mode)
    {
        cluster.schemaChange("ALTER TABLE " + table(mode) + " DROP (v, a, x, m, u, s, l)");
        cluster.schemaChange("ALTER TABLE " + table(mode) + " ADD (v int, a text, x set<int>, m map<int, int>, u " + KEYSPACE + ".udt, l list<int>)");
        cluster.schemaChange("ALTER TABLE " + table(mode) + " ADD s int static");
    }

    private static void execute(Cluster cluster, String query, int key)
    {
        cluster.coordinator(1).execute(query.replace("?", Integer.toString(key)), ConsistencyLevel.QUORUM);
    }

    private static void assertSameRows(Cluster cluster)
    {
        for (int node = 1; node <= 2; node++)
        {
            String expected = rows(cluster, node, "off");
            assertEquals(expected, rows(cluster, node, "full"));
            assertEquals(expected, rows(cluster, node, "mixed_reads"));
        }
    }

    private static String rows(Cluster cluster, int node, String mode)
    {
        StringBuilder rows = new StringBuilder();
        for (int key = 0; key <= 18; key++)
            rows.append(Arrays.deepToString(cluster.coordinator(node).execute("SELECT k, c, v, a, w, x, m, u, s, l FROM " + table(mode) + " WHERE k = ?", ConsistencyLevel.SERIAL, key))).append('\n');
        return rows.toString();
    }

    private static String table(String mode)
    {
        return KEYSPACE + ".tbl_" + mode;
    }
}
