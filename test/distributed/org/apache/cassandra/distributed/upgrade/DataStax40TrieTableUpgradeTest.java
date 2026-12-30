/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.upgrade;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.apache.commons.lang3.StringUtils;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.impl.InstanceConfig;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * DataStax 4.0 nodes moved along the upgrade procedure with the trie read path on, which write trie sstables once every
 * node runs in NONE.
 */
public class DataStax40TrieTableUpgradeTest extends DataStax40UpgradeTestBase
{
    private static final int NODES = 2;
    private static final String[] TABLES = { "compressed", "uncompressed" };
    private static final Map<Integer, String> SMALL = elements(4, 10);
    private static final Map<Integer, String> LARGE = elements(40, 500);
    // 4.0 nodes don't take maps as the values of queries
    private static final String MAPS = literal(SMALL) + ", " + literal(LARGE);

    /** The number of partitions written, whose keys are the integers below it. */
    private int partitions;
    /** The number of trie reads sent to the other node. */
    private final AtomicInteger trieReads = new AtomicInteger();

    @Test
    public void testForwardToTrieSSTables() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(dataStax40Version()))
        {
            countTrieReads(cluster);
            check(cluster, false);
            upgradeToHcd1(cluster);
            for (String mode : new String[]{ "UPGRADING", "NONE" })
            {
                for (int node = NODES; node >= 1; node--)
                {
                    restartWithTrieReads(cluster, node, mode);
                    check(cluster, true);
                }
            }
            moveToFormat(cluster, "trie", "trie-aa");
            moveToFormat(cluster, "bti", "bti-da");
        }
    }

    @Test
    public void testRollbackFromHcd1WithTrieReads() throws Throwable
    {
        Version v40 = dataStax40Version();
        try (UpgradeableCluster cluster = startCluster(v40))
        {
            countTrieReads(cluster);
            check(cluster, false);
            upgradeToHcd1(cluster);
            for (int node = NODES; node >= 1; node--)
            {
                ((InstanceConfig) cluster.get(node).config()).remove("trie_read_path_enabled");
                restart(cluster, node, v40, null);
                check(cluster, false);
            }
        }
    }

    private static UpgradeableCluster startCluster(Version v40) throws Throwable
    {
        UpgradeableCluster cluster = init(clusterBuilder(NODES, v40).start());
        String table = " (pk int, ck int, s text static, v text, small map<int, text>, large map<int, text>, PRIMARY KEY (pk, ck))";
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.compressed" + table));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.uncompressed" + table + " WITH compression = {'enabled': 'false'}"));
        return cluster;
    }

    private void countTrieReads(UpgradeableCluster cluster)
    {
        cluster.filters().outbound().verbs(Verb.TRIE_READ_REQ.id, Verb.TRIE_RANGE_REQ.id).messagesMatching((from, to, message) -> {
            trieReads.incrementAndGet();
            return false;
        }).drop();
    }

    private void upgradeToHcd1(UpgradeableCluster cluster) throws Exception
    {
        for (int node = NODES; node >= 1; node--)
        {
            restartWithTrieReads(cluster, node, "HCD_1");
            // a 4.0 node doesn't know the verbs of trie reads
            check(cluster, node == 1);
        }
    }

    private static void restartWithTrieReads(UpgradeableCluster cluster, int node, String mode) throws Exception
    {
        cluster.get(node).config().set("trie_read_path_enabled", true);
        restart(cluster, node, CURRENT_VERSION, mode);
    }

    /**
     * Moves the nodes, which run in NONE, to another sstable format one at a time.
     */
    private void moveToFormat(UpgradeableCluster cluster, String format, String version) throws Exception
    {
        for (int node = NODES; node >= 1; node--)
        {
            cluster.get(node).config().set("sstable", Map.of("selected_format", format));
            restart(cluster, node, CURRENT_VERSION, "NONE");
            rewriteSSTables(cluster, node, version);
            check(cluster, true);
            checkRepair(cluster, node);
        }
        // repair streams whole sstables, so the node moved first has some in the format of the other one
        for (int node = 1; node <= NODES; node++)
            rewriteSSTables(cluster, node, version);
        for (int node = 1; node <= NODES; node++)
            assertSSTableVersion(cluster, node, version);
        check(cluster, true);
    }

    private static void rewriteSSTables(UpgradeableCluster cluster, int node, String version)
    {
        cluster.get(node).nodetoolResult("upgradesstables", "-a", KEYSPACE).asserts().success();
        assertSSTableVersion(cluster, node, version);
    }

    private static void assertSSTableVersion(UpgradeableCluster cluster, int node, String version)
    {
        for (String table : TABLES)
            assertThat(liveVersions((IInvokableInstance) cluster.get(node), table)).containsExactly(version);
    }

    private static Set<String> liveVersions(IInvokableInstance node, String table)
    {
        return node.callOnInstance(() -> {
            Set<String> versions = new HashSet<>();
            for (SSTableReader sstable : Keyspace.open(KEYSPACE).getColumnFamilyStore(table).getLiveSSTables())
                versions.add(sstable.descriptor.version.toFormatAndVersionString());
            return versions;
        });
    }

    /**
     * Checks what each node has, and then writes and reads through each node. The reads repair partitions that only one of
     * the nodes has, in its sstables.
     */
    private void check(UpgradeableCluster cluster, boolean sendsTrieReads)
    {
        // before the reads at ALL, which would repair what a node has lost
        assertPartitionsOfEachNode(cluster);

        trieReads.set(0);
        for (int node = 1; node <= NODES; node++)
        {
            int coordinator = node;
            Executor executor = (query, values) -> cluster.coordinator(coordinator).execute(query, ALL, values);
            write(executor, partitions++);
            writeToOneNodeEach(cluster);
            assertPartitions(executor);
            assertPartitionsOfEachNode(cluster);
        }
        assertThat(trieReads.get() > 0).isEqualTo(sendsTrieReads);
    }

    /**
     * Repairs partitions that only one node has, through {@code node}. Replicas with the same data in sstables of different
     * formats are in sync.
     */
    private void checkRepair(UpgradeableCluster cluster, int node)
    {
        cluster.get(node).nodetoolResult("repair", "--preview", "--full", KEYSPACE).asserts().success().stdoutContains("Previewed data was in sync");
        writeToOneNodeEach(cluster);
        cluster.get(node).nodetoolResult("repair", "--full", KEYSPACE).asserts().success();
        assertPartitionsOfEachNode(cluster);
    }

    /**
     * Writes a partition to each node that the other one doesn't get, and flushes it.
     */
    private void writeToOneNodeEach(UpgradeableCluster cluster)
    {
        cluster.forEach(instance -> {
            write(instance::executeInternal, partitions++);
            instance.flush(KEYSPACE);
        });
    }

    private interface Executor
    {
        Object[][] execute(String query, Object... values);
    }

    private static void write(Executor executor, int pk)
    {
        for (String table : TABLES)
        {
            for (int ck = 0; ck < 6; ck++)
                executor.execute(withKeyspace("INSERT INTO %s." + table + " (pk, ck, s, v, small, large) VALUES (?, ?, ?, ?, " + MAPS + ") USING TIMESTAMP 10"),
                                 pk, ck, "static " + pk, "value " + ck);
            executor.execute(withKeyspace("DELETE small[1], large[1] FROM %s." + table + " USING TIMESTAMP 20 WHERE pk = ? AND ck = 0"), pk);
            executor.execute(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 20 WHERE pk = ? AND ck = 1"), pk);
            executor.execute(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 20 WHERE pk = ? AND ck >= 4"), pk);
        }
    }

    private void assertPartitionsOfEachNode(UpgradeableCluster cluster)
    {
        cluster.forEach(instance -> assertPartitions(instance::executeInternal));
    }

    private void assertPartitions(Executor executor)
    {
        Map<Integer, String> smallWithoutDeleted = new HashMap<>(SMALL);
        Map<Integer, String> largeWithoutDeleted = new HashMap<>(LARGE);
        smallWithoutDeleted.remove(1);
        largeWithoutDeleted.remove(1);
        for (String table : TABLES)
        {
            List<Object[]> rows = new ArrayList<>();
            for (int pk = 0; pk < partitions; pk++)
            {
                String s = "static " + pk;
                assertRows(executor.execute(withKeyspace("SELECT ck, s, v, small, large FROM %s." + table + " WHERE pk = ?"), pk),
                           row(0, s, "value 0", smallWithoutDeleted, largeWithoutDeleted),
                           row(2, s, "value 2", SMALL, LARGE),
                           row(3, s, "value 3", SMALL, LARGE));
                assertRows(executor.execute(withKeyspace("SELECT ck, small[1], large[2] FROM %s." + table + " WHERE pk = ?"), pk),
                           row(0, null, LARGE.get(2)), row(2, SMALL.get(1), LARGE.get(2)), row(3, SMALL.get(1), LARGE.get(2)));
                for (int ck : new int[]{ 0, 2, 3 })
                    rows.add(row(pk, ck, "value " + ck));
            }
            assertThat(Arrays.asList(executor.execute(withKeyspace("SELECT pk, ck, v FROM %s." + table))))
            .containsExactlyInAnyOrder(rows.toArray(new Object[0][]));
        }
    }

    private static String literal(Map<Integer, String> elements)
    {
        return elements.entrySet().stream()
                       .map(element -> element.getKey() + ": '" + element.getValue() + '\'')
                       .collect(Collectors.joining(", ", "{", "}"));
    }

    private static Map<Integer, String> elements(int count, int length)
    {
        Map<Integer, String> elements = new HashMap<>();
        for (int i = 0; i < count; i++)
            elements.put(i, StringUtils.repeat((char) ('a' + i % 26), length));
        return elements;
    }
}
