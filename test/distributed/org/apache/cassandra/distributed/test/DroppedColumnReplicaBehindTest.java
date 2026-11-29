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

package org.apache.cassandra.distributed.test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.ClusterUtils;

import static org.apache.cassandra.distributed.api.Feature.NETWORK;

/**
 * A column is dropped and re-added while clients write to the table and one replica is behind on the cluster metadata
 * log: first without the drop, then with the drop but not the re-add. A replica doesn't apply a write serialized at a
 * later version of the table than its own until it has caught up, and refuses the write while it can't. The value
 * written to the column before the drop stays dropped on every replica, whatever its memtable, before and after the
 * behind replica catches up and flushes, and the writes it refused don't appear on it.
 */
@RequiresClusterMetadataService
public class DroppedColumnReplicaBehindTest extends TestBaseImpl
{
    private static final String[] MEMTABLES = { "skiplist", "trie" };
    // name, type, static, value before the drop, value after the re-add
    private static final Object[][] KINDS = {
        { "simple", "int", false, "1", "3" },
        { "complex", "set<int>", false, "{1}", "{3}" },
        { "static_simple", "int", true, "1", "3" },
        { "static_complex", "set<int>", true, "{1}", "{3}" },
    };

    private static String describe(Object[][] rows)
    {
        StringBuilder sb = new StringBuilder();
        for (Object[] row : rows)
            sb.append(Arrays.toString(row));
        return sb.length() == 0 ? "(no rows)" : sb.toString();
    }

    @Test
    public void replicaBehindOnTheDropAndTheReAdd() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withConfig(config -> config.with(NETWORK)
                                                                         .set("memtable", Map.of("configurations",
                                                                                                 Map.of("skiplist", Map.of("class_name", "SkipListMemtable"),
                                                                                                        "trie", Map.of("class_name", "TrieMemtable")))))
                                             .start()))
        {
            // node 3 can't catch up while it is held behind, and says so
            cluster.setUncaughtExceptionsFilter((node, t) -> node == 3 && t.getMessage() != null &&
                                                             (t.getMessage().toLowerCase().contains("could not catch up") || t.getMessage().contains("still ahead after fetching log")));

            List<String> tables = new ArrayList<>();
            List<Object[]> kinds = new ArrayList<>();
            for (String memtable : MEMTABLES)
            {
                for (Object[] kind : KINDS)
                {
                    for (boolean flushBehind : BOOLEANS)
                    {
                        String table = KEYSPACE + ".t_" + memtable + '_' + kind[0] + (flushBehind ? "_flush" : "");
                        tables.add(table);
                        kinds.add(new Object[]{ kind[1], kind[2], kind[4], flushBehind });
                        cluster.schemaChange("CREATE TABLE " + table + " (pk int, ck int, v int, s int static, c " + kind[1] + ((boolean) kind[2] ? " static" : "") +
                                             ", PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + "' AND read_repair = 'NONE'");
                        cluster.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, v, c) VALUES (0, 0, 1, " + kind[3] + ')', ConsistencyLevel.ALL);
                    }
                }
            }
            // the drop is newer than the inserts, and the re-add newer than the drop
            Thread.sleep(5);

            List<String> failures = new ArrayList<>();

            // Node 3 is behind on the drop.
            holdNodeThreeBehind(cluster);
            for (String table : tables)
                cluster.get(1).schemaChangeInternal("ALTER TABLE " + table + " DROP c");
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 3);
            for (int t = 0; t < tables.size(); t++)
            {
                String table = tables.get(t);
                expectRefusedByNodeThree(cluster, "INSERT INTO " + table + " (pk, ck, v) VALUES (0, 2, 3)", table + ", node 3 behind on the drop", failures);
                if ((boolean) kinds.get(t)[3])
                    flush(cluster, table);
            }
            catchUp(cluster);
            for (String table : tables)
            {
                String name = table.substring(table.indexOf('.') + 1);
                for (int node = 1; node <= 3; node++)
                {
                    if (cluster.get(node).executeInternal("SELECT column_name FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ? AND column_name = 'c'", KEYSPACE, name).length != 0)
                        failures.add(name + ": node " + node + " still has the column after the drop");
                }
            }
            Thread.sleep(5);

            // Node 3 has the drop, but not the re-add.
            holdNodeThreeBehind(cluster);
            for (int t = 0; t < tables.size(); t++)
                cluster.get(1).schemaChangeInternal("ALTER TABLE " + tables.get(t) + " ADD c " + kinds.get(t)[0] + ((boolean) kinds.get(t)[1] ? " static" : ""));
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 3);
            for (int t = 0; t < tables.size(); t++)
            {
                String table = tables.get(t);
                String name = table.substring(table.indexOf('.') + 1);
                Object[][] columns = cluster.get(3).executeInternal("SELECT column_name FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ? AND column_name = 'c'", KEYSPACE, name);
                if (columns.length != 0)
                    failures.add(name + ": node 3 has the re-added column, the test does not test what it says");
                // the write to the re-added column, from a coordinator that has the re-add
                expectRefusedByNodeThree(cluster, "INSERT INTO " + table + " (pk, ck, v, c) VALUES (0, 1, 2, " + kinds.get(t)[2] + ')', table + ", node 3 behind on the re-add", failures);
                if ((boolean) kinds.get(t)[3])
                    flush(cluster, table);
            }
            catchUp(cluster);

            for (int t = 0; t < tables.size(); t++)
            {
                String table = tables.get(t);
                String name = table.substring(table.indexOf('.') + 1);
                String value = (String) kinds.get(t)[2];
                boolean isStatic = (boolean) kinds.get(t)[1];
                String expectedC = value.startsWith("{") ? "[3]" : "3";
                for (int node = 1; node <= 3; node++)
                {
                    // a static c is the partition's, so nodes 1 and 2 return the re-added column's value
                    checkDropped(cluster, node, table, isStatic && node < 3 ? expectedC : null, name + ": node " + node, failures);
                    Object[][] rows = cluster.get(node).executeInternal("SELECT pk, ck, v, c FROM " + table + " WHERE pk = 0 AND ck = 1");
                    String c = rows.length == 1 && rows[0][3] != null ? String.valueOf(rows[0][3]) : null;
                    if (node < 3 && (rows.length != 1 || !expectedC.equals(c)))
                        failures.add(name + ": node " + node + " returns " + describe(rows) + " for the write to the re-added column, expected c = " + expectedC);
                    if (node == 3 && rows.length != 0)
                        failures.add(name + ": node 3 returns " + describe(rows) + " for the write to the re-added column it refused");
                    if (node == 3 && cluster.get(3).executeInternal("SELECT pk FROM " + table + " WHERE pk = 0 AND ck = 2").length != 0)
                        failures.add(name + ": node 3 returns the write it refused while behind on the drop");
                }
                flush(cluster, table);
                checkDropped(cluster, 3, table, null, name + ": node 3 after a flush", failures);
            }

            Assert.assertTrue(String.join("\n", failures), failures.isEmpty());
        }
    }

    private static void holdNodeThreeBehind(Cluster cluster)
    {
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
        ClusterUtils.dropAllEntriesBeginningAt(cluster.get(3), ClusterUtils.getCurrentEpoch(cluster.get(1)).nextEpoch());
    }

    private static void catchUp(Cluster cluster)
    {
        ClusterUtils.clearEntryFilters(cluster.get(3));
        ClusterUtils.waitForCMSToQuiesce(cluster, ClusterUtils.getCurrentEpoch(cluster.get(1)), true);
    }

    private static void flush(Cluster cluster, String table)
    {
        cluster.get(3).nodetoolResult("flush", KEYSPACE, table.substring(table.indexOf('.') + 1)).asserts().success();
    }

    private static void expectRefusedByNodeThree(Cluster cluster, String write, String what, List<String> failures)
    {
        try
        {
            cluster.coordinator(1).execute(write, ConsistencyLevel.ALL);
            failures.add(what + ": the write succeeded at ALL, expected node 3 to refuse it");
        }
        catch (Throwable e)
        {
            if (e.getMessage() == null || !e.getMessage().contains("received 2 responses and 1 failures") || !e.getMessage().contains("from /127.0.0.3"))
                failures.add(what + ": the write failed at ALL, but not only on node 3: " + e);
        }
    }

    /**
     * The row written before the drop returns the expected c, null unless it is a static column written after the
     * re-add: never the value written before the drop.
     */
    private static void checkDropped(Cluster cluster, int node, String table, String expectedC, String what, List<String> failures)
    {
        Object[][] old = cluster.get(node).executeInternal("SELECT pk, ck, v, c FROM " + table + " WHERE pk = 0 AND ck = 0");
        String c = old.length == 1 && old[0][3] != null ? String.valueOf(old[0][3]) : null;
        if (old.length != 1 || (expectedC == null ? c != null : !expectedC.equals(c)))
            failures.add(what + " returns " + describe(old) + " for the row written before the drop, expected c = " + expectedC);
    }
}
