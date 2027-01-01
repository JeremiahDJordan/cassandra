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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonIndexSettings;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.RandomJsonTable;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The behaviour of a JSON index across restarts, replicas and writes between pages.
 */
public class JsonIndexDistributedTest extends JsonIndexTestBase
{
    private static final int[] PAGE_SIZES = { 1, 3, 7, 5000 };

    private static Cluster cluster;

    @BeforeClass
    public static void startCluster() throws IOException
    {
        cluster = start(3, 0);
    }

    @AfterClass
    public static void stopCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    protected String indexClass()
    {
        return JsonIndex.class.getName();
    }

    protected static Cluster start(int nodes, int subnet) throws IOException
    {
        return init(Cluster.build(nodes)
                           .withSubnet(subnet)
                           .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                       .set("hinted_handoff_enabled", false))
                           .start());
    }

    private void createTable(Cluster target, String table, String readRepair, String indexOptions)
    {
        target.schemaChange("CREATE TABLE " + KEYSPACE + '.' + table + ' ' + JsonTableModel.COLUMNS +
                            " WITH read_repair = '" + readRepair + "' AND compaction = {'class': 'UnifiedCompactionStrategy', 'enabled': false}");
        target.schemaChange("CREATE CUSTOM INDEX " + table + "_idx ON " + KEYSPACE + '.' + table + " (doc) USING '" + indexClass() +
                            "' WITH OPTIONS = " + indexOptions);
        SAIUtil.waitForIndexQueryableOnAllNodes(target, KEYSPACE, table + "_idx");
    }

    private static List<Row> select(IInvokableInstance coordinator, String table, Query query, ConsistencyLevel consistency, int pageSize)
    {
        Iterator<Object[]> result = SortedJsonQueryTester.searchRows(coordinator, String.format(query.cql(table + "_idx"), KEYSPACE + '.' + table),
                                                                                consistency, pageSize);
        List<Row> rows = new ArrayList<>();
        result.forEachRemaining(row -> rows.add(new Row((String) row[0], (String) row[1], (String) row[2])));
        return rows;
    }

    private static void execute(IInvokableInstance coordinator, String table, Write write, ConsistencyLevel consistency)
    {
        coordinator.coordinator().execute(write.withLiterals(KEYSPACE + '.' + table), consistency);
    }

    /**
     * The segments on disk, damaged or missing files, and what the commit log replays.
     */
    @Test
    public void testRestart() throws Throwable
    {
        try (Cluster single = start(1, 1))
        {
            createTable(single, "t", "BLOCKING", "{}");
            Random random = new Random(0);
            RandomJsonTable table = new RandomJsonTable(random, 40);
            JsonTableModel model = new JsonTableModel();
            for (int round = 0; round < 4; round++)
            {
                for (int i = 0; i < 100; i++)
                {
                    Write write = table.write();
                    execute(single.get(1), "t", write, ConsistencyLevel.ONE);
                    model.apply(write);
                    if (i == 35 || i == 70)
                        single.get(1).flush(KEYSPACE);
                }
                // the last writes are in the commit log only
                beforeRestart(single.get(1), "t", round);
                single.get(1).shutdown(round % 2 == 0).get();
                single.get(1).startup();
                SAIUtil.waitForIndexQueryableOnAllNodes(single, KEYSPACE, "t_idx");
                compare(single, "t", table, model, random, "round " + round, 25, ConsistencyLevel.ONE);
            }
        }
    }

    /**
     * As while the limits are changed on one node after the other. Only the coordinator refuses a document.
     */
    @Test
    public void testCoordinatorsWithOtherLimits()
    {
        createTable(cluster, "limits", "BLOCKING", "{}");
        String insert = "INSERT INTO " + KEYSPACE + ".limits (id, doc) VALUES (?, '{\"n\": 1, \"list\": [1, 2, 3, 4, 5, 77]}')";
        cluster.get(1).runOnInstance(() -> AbstractJsonIndex.settings = new LowLimits());
        try
        {
            assertThatThrownBy(() -> cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, "refused")).hasMessageContaining("Array of 6 elements, more than 5");
            cluster.coordinator(2).execute(insert, ConsistencyLevel.ALL, "k");
            for (int pass = 0; pass < 2; pass++)
            {
                for (int node = 1; node <= 3; node++)
                {
                    assertRows(cluster.coordinator(node).execute("SELECT id FROM " + KEYSPACE + ".limits WHERE expr(limits_idx, '{\"query\": {\"term\": {\"list\": 77}}}')", ConsistencyLevel.ALL), row("k"));
                    assertRows(cluster.get(node).executeInternal("SELECT id FROM " + KEYSPACE + ".limits WHERE expr(limits_idx, '{\"query\": {\"term\": {\"list\": 77}}}')"), row("k"));
                }
                cluster.forEach(node -> node.flush(KEYSPACE));
            }
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> AbstractJsonIndex.settings = JsonIndexSettings.OF_NODE);
        }
    }

    private static final class LowLimits implements JsonIndexSettings
    {
        @Override
        public DocumentLimits documentLimits(String keyspace)
        {
            return DocumentLimits.ofWrites(10, 5, 10);
        }
    }

    /**
     * Each write is acknowledged by two of three replicas or by all, so any two of them have it.
     */
    @Test
    public void testRandomWritesThatAReplicaMisses()
    {
        for (long seed = 0; seed < 2; seed++)
        {
            String name = "missed" + seed;
            // without a repair the replicas differ for all queries that follow
            createTable(cluster, name, seed == 0 ? "BLOCKING" : "NONE", "{}");
            Random random = new Random(seed);
            RandomJsonTable table = new RandomJsonTable(random, 5 + random.nextInt(60));
            JsonTableModel model = new JsonTableModel();
            for (int round = 0; round < 8; round++)
            {
                writeSome(name, table, model, random, random.nextInt(80));
                ConsistencyLevel consistency = random.nextInt(4) == 0 ? ConsistencyLevel.ALL : ConsistencyLevel.QUORUM;
                compare(cluster, name, table, model, random, "seed " + seed + ", round " + round, 15, consistency);
            }
        }
    }

    /**
     * Writes happen between pages while a replica misses some, and the next page is read through another coordinator.
     */
    @Test
    public void testWritesBetweenPages()
    {
        String[][] cases = {
            { "pages_blocking", "BLOCKING", "{}" },
            { "pages_blocking_grams", "BLOCKING", "{'pattern_paths': 'status, name.first, tags'}" },
            { "pages_none", "NONE", "{}" },
            { "pages_none_grams", "NONE", "{'pattern_paths': 'status, name.first, tags'}" }
        };
        for (int c = 0; c < cases.length; c++)
        {
            String name = cases[c][0];
            createTable(cluster, name, cases[c][1], cases[c][2]);
            Random random = new Random(c + 10);
            RandomJsonTable table = new RandomJsonTable(random, 50);
            JsonTableModel model = new JsonTableModel();
            writeSome(name, table, model, random, 80);
            for (int q = 0; q < 15; q++)
            {
                Query raw = table.query();
                Query query = new Query(raw.filter, raw.sort, 0);
                int pageSize = 1 + random.nextInt(7);
                String cql = String.format(query.cql(name + "_idx"), KEYSPACE + '.' + name);
                Comparator<Row> order = JsonTableModel.order(query);
                Row last = null;
                byte[] state = null;
                for (int page = 0; ; page++)
                {
                    Row after = last;
                    List<Row> remaining = model.select(query);
                    if (after != null)
                        remaining = remaining.stream().filter(row -> order.compare(row, after) > 0).collect(Collectors.toList());
                    List<Row> expected = remaining.size() <= pageSize ? remaining : remaining.subList(0, pageSize);
                    int coordinator = 1 + (q + page) % 3;
                    Object[] result = SortedJsonQueryTester.pageRows(cluster, coordinator, cql, ConsistencyLevel.QUORUM, pageSize, state);
                    List<Row> found = (List<Row>) result[0];
                    JsonTableModel.assertSameRows(name + ", query " + q + ", page " + page + " of " + pageSize + ", node " + coordinator + ", " + query,
                                                  expected, found);
                    state = (byte[]) result[1];
                    if (state == null)
                    {
                        assertThat(found).as("%s, last page of %s", name, query).hasSameSizeAs(remaining);
                        break;
                    }
                    if (!found.isEmpty())
                        last = found.get(found.size() - 1);
                    writeSome(name, table, model, random, random.nextInt(6));
                }
            }
        }
    }

    @Test
    public void testReplicaDown() throws Throwable
    {
        String name = "down";
        createTable(cluster, name, "BLOCKING", "{}");
        Random random = new Random(0);
        RandomJsonTable table = new RandomJsonTable(random, 40);
        JsonTableModel model = new JsonTableModel();
        // the second replica has missed writes when the third one goes down
        IMessageFilters.Filter filter = cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).to(2).drop();
        try
        {
            write(cluster, name, table, model, 100, ConsistencyLevel.QUORUM);
        }
        finally
        {
            filter.off();
        }
        cluster.get(2).flush(KEYSPACE);
        cluster.get(3).shutdown().get();
        try
        {
            write(cluster, name, table, model, 50, ConsistencyLevel.QUORUM);
            for (int i = 0; i < 40; i++)
                compareOne(cluster.get(1 + random.nextInt(2)), name, table, model, random, "third replica down", ConsistencyLevel.QUORUM);
        }
        finally
        {
            cluster.get(3).startup();
            ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(3), "Up");
        }
    }

    private static void writeSome(String name, RandomJsonTable table, JsonTableModel model, Random random, int count)
    {
        int missing = random.nextInt(4);
        IMessageFilters.Filter filter = missing == 0 ? null : cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).to(missing).drop();
        try
        {
            for (int i = 0; i < count; i++)
            {
                Write write = table.write();
                int coordinator = missing == 0 ? 1 + random.nextInt(3) : 1 + (missing + random.nextInt(2)) % 3;
                execute(cluster.get(coordinator), name, write, ConsistencyLevel.QUORUM);
                model.apply(write);
            }
        }
        finally
        {
            if (filter != null)
                filter.off();
        }
        for (int node = 1; node <= 3; node++)
        {
            int step = random.nextInt(6);
            if (step == 0)
                cluster.get(node).flush(KEYSPACE);
            else if (step == 1)
                cluster.get(node).forceCompact(KEYSPACE, name);
        }
    }

    /**
     * Some segments can't be opened after the restart, or their build was stopped by a crash, and are built again.
     */
    protected void beforeRestart(IInvokableInstance node, String table, int round)
    {
        if (round == 0)
            return;
        String keyspace = KEYSPACE;
        node.runOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
            Set<SSTableReader> sstables = cfs.getLiveSSTables();
            assertThat(sstables).hasSizeGreaterThan(1);
            int number = 0;
            for (SSTableReader sstable : sstables)
            {
                if (number++ % 2 == 0)
                    damage(sstable, round);
            }
        });
    }

    private static void damage(SSTableReader sstable, int round)
    {
        try
        {
            for (Component component : sstable.components())
            {
                Path file = sstable.descriptor.fileFor(component).toPath();
                if (round == 1 && component.name().endsWith("+JsonMeta.db"))
                {
                    byte[] bytes = Files.readAllBytes(file);
                    // in the head
                    bytes[30] ^= 1;
                    Files.write(file, bytes);
                }
                else if (round == 2 && component.name().endsWith("+Keys.db"))
                {
                    byte[] bytes = Files.readAllBytes(file);
                    Files.write(file, Arrays.copyOf(bytes, bytes.length / 2));
                }
                else if (round == 3 && component.name().endsWith("+JsonMeta.db"))
                    Files.delete(file);
            }
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    private static void write(Cluster target, String name, RandomJsonTable table, JsonTableModel model, int count, ConsistencyLevel consistency)
    {
        for (int i = 0; i < count; i++)
        {
            Write write = table.write();
            execute(target.get(1), name, write, consistency);
            model.apply(write);
        }
    }

    private static void compare(Cluster target, String name, RandomJsonTable table, JsonTableModel model, Random random, String message,
                                int queries, ConsistencyLevel consistency)
    {
        for (int i = 0; i < queries; i++)
            compareOne(target.get(1 + random.nextInt(target.size())), name, table, model, random, message, consistency);
    }

    private static void compareOne(IInvokableInstance coordinator, String name, RandomJsonTable table, JsonTableModel model, Random random,
                                   String message, ConsistencyLevel consistency)
    {
        Query query = table.query();
        int pageSize = PAGE_SIZES[random.nextInt(PAGE_SIZES.length)];
        JsonTableModel.assertSameRows(message + ", " + consistency + " at node " + coordinator.config().num() + ", pages of " + pageSize + ", " + query,
                                      model.select(query), select(coordinator, name, query, consistency, pageSize));
    }
}
