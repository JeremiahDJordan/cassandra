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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentSkipListSet;

import com.google.common.collect.Sets;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.net.Verb;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pages of ORDER BY a column while the replicas have missed different writes. Each page has its own coordinator and level.
 */
public class SortedReadMissedWritesTest extends SortedReadTester
{
    private static final int NODES = 3;
    private static final int PARTITIONS = 4;
    private static final int ROWS = 3;

    private static Cluster cluster;
    /** The nodes that the coordinator of a page has asked beside itself. */
    private static final Set<Integer> asked = new ConcurrentSkipListSet<>();

    /** What each node has written. */
    private final List<Map<String, Cell>> writes = new ArrayList<>();
    private long timestamp;

    private static class Cell
    {
        private final long timestamp;
        private final Integer value;

        private Cell(long timestamp, Integer value)
        {
            this.timestamp = timestamp;
            this.value = value;
        }
    }

    private static class Query
    {
        /** The one that the query names, or {@code null}. */
        private final Integer partition;
        private final boolean filtersX;
        private final boolean filtersS;
        private final boolean isDescending;
        private final Comparator<Integer[]> order;

        private Query(Integer partition, boolean filtersX, boolean filtersS, boolean isDescending)
        {
            this.partition = partition;
            this.filtersX = filtersX;
            this.filtersS = filtersS;
            this.isDescending = isDescending;
            Comparator<Integer[]> value = Comparator.comparing(row -> row[2]);
            this.order = (isDescending ? value.reversed() : value).thenComparing(row -> Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(row[0])))
                                                                  .thenComparing(row -> row[1]);
        }

        private boolean matches(Integer[] row)
        {
            return (partition == null || partition.equals(row[0])) && row[2] != null && (!filtersX || Integer.valueOf(1).equals(row[3])) && (!filtersS || Integer.valueOf(1).equals(row[4]));
        }

        /**
         * @return whether the two are the same in all that the filter and the order use
         */
        private boolean isSame(Integer[] row, Integer[] other)
        {
            return row[2].equals(other[2]) && matches(other);
        }

        private String cql(String table)
        {
            List<String> conditions = new ArrayList<>();
            if (partition != null)
                conditions.add("k = " + partition);
            if (filtersX)
                conditions.add("x = 1");
            if (filtersS)
                conditions.add("s = 1");
            String where = conditions.isEmpty() ? "" : " WHERE " + String.join(" AND ", conditions);
            return "SELECT k, c, v, x, s FROM " + table + where + " ORDER BY v" + (isDescending ? " DESC" : "");
        }
    }

    @BeforeClass
    public static void startCluster() throws IOException
    {
        cluster = init(start(NODES));
    }

    @AfterClass
    public static void stopCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @Before
    public void createTable()
    {
        createTable(cluster, "NONE");
        String index = table.substring(KEYSPACE.length() + 1) + "_s";
        cluster.schemaChange("CREATE CUSTOM INDEX " + index + " ON " + table + "(s) USING 'StorageAttachedIndex'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, index);
        for (int node = 0; node < NODES; node++)
            writes.add(new HashMap<>());
        cluster.filters().reset();
        cluster.filters().outbound().verbs(Verb.SORTED_READ_REQ.id).messagesMatching((from, to, message) -> {
            asked.add(to);
            return false;
        }).drop();
    }

    @Test
    public void testRandomWrites()
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        for (int round = 0; round < 250; round++)
        {
            for (int i = random.nextInt(8); i >= 0; i--)
                writeRandomly(random);
            if (random.nextInt(4) == 0)
                cluster.get(1 + random.nextInt(NODES)).flush(KEYSPACE);
            for (int i = 0; i < 3; i++)
                assertPages(new Query(random.nextInt(3) == 0 ? random.nextInt(PARTITIONS) : null, random.nextBoolean(), random.nextInt(3) == 0, random.nextBoolean()), random, "seed " + seed + ", round " + round);
        }
    }

    /**
     * One node has the newest value of the order, and the others that of the filter. The row is found only while the page
     * comes to its old place, and isn't shown if its real one is before the start of the page.
     */
    @Test
    public void testRowThatNoNodeHasWhole()
    {
        int[] one = { 1 };
        int[] others = { 2, 3 };
        int[] all = { 1, 2, 3 };
        write(all, 1, 0, 5, 1, 1);
        assertGap(0, () -> {
            write(all, 0, 0, 9, 0, 1);
            set(one, 0, 0, "v", 1);
            set(others, 0, 0, "x", 1);
        }, "x = 1");
        assertGap(2, () -> {
            write(all, 2, 0, 9, 1, 0);
            set(one, 2, 0, "v", 1);
            setStatic(others, 2, 1);
        }, "s = 1");
        assertGap(3, () -> {
            write(all, 3, 0, 9, 1, 1);
            deletePartition(one, 3);
            set(one, 3, 0, "v", 1);
            set(others, 3, 0, "x", 1);
        }, "x = 1");
    }

    private void assertGap(int key, Runnable writes, String filter)
    {
        writes.run();
        String query = "SELECT k FROM " + table + " WHERE " + filter + " ORDER BY v";
        for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
        {
            assertThat(keysOfPages(query, level, 10)).containsExactly(key, 1);
            assertThat(keysOfPages(query, level, 1)).containsExactly(1);
        }
        deletePartition(new int[]{ 1, 2, 3 }, key);
    }

    private List<Integer> keysOfPages(String query, ConsistencyLevel level, int pageSize)
    {
        List<Integer> keys = new ArrayList<>();
        byte[] state = null;
        do
        {
            // node 1 is always asked, as the coordinator
            Object[] page = fetchPage(cluster, 1, query, level, pageSize, state);
            for (Integer[] row : (Integer[][]) page[0])
                keys.add(row[0]);
            state = (byte[]) page[1];
        }
        while (state != null);
        return keys;
    }

    private void assertPages(Query query, Random random, String message)
    {
        String cql = query.cql(table);
        StringBuilder pages = new StringBuilder(message).append(", ").append(cql);
        Integer[] last = null;
        byte[] state = null;
        do
        {
            int coordinator = 1 + random.nextInt(NODES);
            int chance = random.nextInt(10);
            ConsistencyLevel level = chance == 0 ? ConsistencyLevel.ONE : chance == 1 ? ConsistencyLevel.ALL : ConsistencyLevel.QUORUM;
            int pageSize = 1 + random.nextInt(5);
            // another node stands in
            int failing = level == ConsistencyLevel.QUORUM && random.nextInt(6) == 0 ? 1 + (coordinator + random.nextInt(NODES - 1)) % NODES : 0;
            asked.clear();
            if (failing != 0)
                failSortedReads(cluster, failing, true, random.nextBoolean());
            Object[] page = fetchPage(cluster, coordinator, cql, level, pageSize, state);
            if (failing != 0)
                failSortedReads(cluster, failing, false);
            Integer[][] rows = (Integer[][]) page[0];
            state = (byte[]) page[1];
            pages.append("; ").append(pageSize).append(" from node ").append(coordinator).append(" at ").append(level).append(" with ").append(asked).append(" without ").append(failing)
                 .append(": ").append(Arrays.deepToString(rows));
            assertPage(pages.toString(), query, possibleReplicas(coordinator, level), last, rows, state == null);
            if (rows.length > 0)
                last = rows[rows.length - 1];
        }
        while (state != null);
    }

    /**
     * The coordinator is the nearest replica, but a read of one partition can ask one more than it needs.
     *
     * @return each group of nodes that can have answered for a token range
     */
    private static List<Set<Integer>> possibleReplicas(int coordinator, ConsistencyLevel level)
    {
        Set<Integer> nodes = new TreeSet<>(asked);
        nodes.add(coordinator);
        int needed = level == ConsistencyLevel.ONE ? 1 : level == ConsistencyLevel.QUORUM ? 2 : 3;
        return nodes.size() == needed ? List.of(nodes) : List.copyOf(Sets.combinations(nodes, needed));
    }

    /**
     * Each row is as its replicas have it together, and matches the query. A row can be missing only if none of them has
     * by itself all that the query uses of it.
     */
    private void assertPage(String message, Query query, List<Set<Integer>> replicas, Integer[] last, Integer[][] found, boolean isLast)
    {
        Set<List<Integer>> keys = new TreeSet<>(Comparator.comparing(List::toString));
        Integer[] before = last;
        for (Integer[] row : found)
        {
            assertThat(query.matches(row)).as(message).isTrue();
            assertThat(before == null || query.order.compare(before, row) < 0).as(message).isTrue();
            assertThat(replicas).as(message).anyMatch(nodes -> Arrays.equals(row, rowOf(nodes, row[0], row[1])));
            keys.add(List.of(row[0], row[1]));
            before = row;
        }

        for (int k = 0; k < PARTITIONS; k++)
        {
            for (int c = 0; c < ROWS; c++)
            {
                if (keys.contains(List.of(k, c)))
                    continue;
                boolean isMissing = true;
                for (Set<Integer> nodes : replicas)
                {
                    Integer[] row = rowOf(nodes, k, c);
                    isMissing &= query.matches(row)
                                 && (last == null || query.order.compare(row, last) > 0)
                                 && (isLast || query.order.compare(row, before) < 0)
                                 && isKnownToOne(query, nodes, row);
                }
                assertThat(isMissing).as("%s lacks %s, %s", message, k, c).isFalse();
            }
        }
    }

    private boolean isKnownToOne(Query query, Set<Integer> nodes, Integer[] row)
    {
        for (int node : nodes)
        {
            if (query.isSame(row, rowOf(Set.of(node), row[0], row[1])))
                return true;
        }
        return false;
    }

    private Integer[] rowOf(Set<Integer> nodes, int k, int c)
    {
        long ofPartition = newest(nodes, k + " deletion").timestamp;
        long ofRow = Math.max(ofPartition, newest(nodes, k + " " + c + " deletion").timestamp);
        return new Integer[]{ k, c, value(nodes, k + " " + c + " v", ofRow), value(nodes, k + " " + c + " x", ofRow), value(nodes, k + " s", ofPartition) };
    }

    private Integer value(Set<Integer> nodes, String name, long deletion)
    {
        Cell cell = newest(nodes, name);
        return cell.timestamp > deletion ? cell.value : null;
    }

    private Cell newest(Set<Integer> nodes, String name)
    {
        Cell newest = new Cell(0, null);
        for (int node : nodes)
        {
            Cell cell = writes.get(node - 1).get(name);
            if (cell != null && cell.timestamp > newest.timestamp)
                newest = cell;
        }
        return newest;
    }

    private void writeRandomly(Random random)
    {
        int missing = random.nextInt(NODES + 1);
        int[] nodes = missing == 0 ? new int[]{ 1, 2, 3 } : new int[]{ missing, missing % NODES + 1 };
        int k = random.nextInt(PARTITIONS);
        int c = random.nextInt(ROWS);
        int kind = random.nextInt(20);
        if (kind < 7)
            write(nodes, k, c, random.nextInt(6), random.nextInt(2), null);
        else if (kind < 10)
            set(nodes, k, c, "x", random.nextInt(5) == 0 ? null : random.nextInt(2));
        else if (kind < 13)
            set(nodes, k, c, "v", random.nextInt(7) == 0 ? null : random.nextInt(6));
        else if (kind < 16)
            setStatic(nodes, k, random.nextInt(2));
        else if (kind < 18)
            deleteRows(nodes, k, c, c);
        else if (kind < 19)
            deleteRows(nodes, k, c, ROWS - 1);
        else
            deletePartition(nodes, k);
    }

    private void write(int[] nodes, int k, int c, Integer v, Integer x, Integer s)
    {
        timestamp++;
        execute(nodes, "INSERT INTO " + table + " (k, c, v, x) VALUES (" + k + ", " + c + ", " + v + ", " + x + ") USING TIMESTAMP " + timestamp);
        put(nodes, k + " " + c + " v", v);
        put(nodes, k + " " + c + " x", x);
        if (s != null)
            setStatic(nodes, k, s);
    }

    private void set(int[] nodes, int k, int c, String column, Integer value)
    {
        timestamp++;
        execute(nodes, "UPDATE " + table + " USING TIMESTAMP " + timestamp + " SET " + column + " = " + value + " WHERE k = " + k + " AND c = " + c);
        put(nodes, k + " " + c + ' ' + column, value);
    }

    private void setStatic(int[] nodes, int k, Integer value)
    {
        timestamp++;
        execute(nodes, "UPDATE " + table + " USING TIMESTAMP " + timestamp + " SET s = " + value + " WHERE k = " + k);
        put(nodes, k + " s", value);
    }

    private void deleteRows(int[] nodes, int k, int first, int last)
    {
        timestamp++;
        execute(nodes, "DELETE FROM " + table + " USING TIMESTAMP " + timestamp + " WHERE k = " + k
                       + (first == last ? " AND c = " + first : " AND c >= " + first + " AND c <= " + last));
        for (int c = first; c <= last; c++)
            put(nodes, k + " " + c + " deletion", null);
    }

    private void deletePartition(int[] nodes, int k)
    {
        timestamp++;
        execute(nodes, "DELETE FROM " + table + " USING TIMESTAMP " + timestamp + " WHERE k = " + k);
        put(nodes, k + " deletion", null);
    }

    private static void execute(int[] nodes, String statement)
    {
        for (int node : nodes)
            cluster.get(node).executeInternal(statement);
    }

    private void put(int[] nodes, String name, Integer value)
    {
        for (int node : nodes)
            writes.get(node - 1).put(name, new Cell(timestamp, value));
    }
}
