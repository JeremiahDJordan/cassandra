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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.sai.IndexCreatedDuringStreamingTest.BBHelper;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.RandomTenantTable;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Entire and partial sstable streaming of JSON indexes, including rebuilds on unusable files and clustered repairs.
 */
public class JsonIndexStreamingTest extends JsonIndexTestBase
{
    private static final int ROWS = 100;
    private static final int REPAIR_QUERIES = 15;

    private static Cluster cluster;
    private static WithProperties properties;
    private static IInvokableInstance sender;
    private static IInvokableInstance receiver;

    @BeforeClass
    public static void setupCluster() throws IOException
    {
        properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true);
        cluster = init(Cluster.build(2)
                              .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                          .set("hinted_handoff_enabled", false)
                                                          .set("dynamic_snitch", false))
                              .withInstanceInitializer((loader, number) -> {
                                  if (number == 2)
                                      BBHelper.install(loader);
                              })
                              .start());
        cluster.disableAutoCompaction(KEYSPACE);
        cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setStreamEntireSSTables(true)));
        sender = cluster.get(1);
        receiver = cluster.get(2);
    }

    @AfterClass
    public static void closeCluster()
    {
        try (WithProperties restore = properties)
        {
            if (cluster != null)
                cluster.close();
        }
    }

    @After
    public void resetCluster()
    {
        cluster.filters().reset();
        cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setStreamEntireSSTables(true)));
    }

    @Test
    public void testDamagedFile()
    {
        for (String name : new String[]{ "Keys.db", "TextRows.db" })
        {
            String table = "damaged_" + name.replace('.', '_').toLowerCase();
            createTable(table);
            createIndex(table);
            write(table);
            sender.runOnInstance(() -> damage(file(table, name)));

            repair(table).asserts().success();
            assertRowsThroughIndex(table);
        }
    }

    @Test
    public void testIndexCreatedDuringStream()
    {
        createTable("created");
        write("created");
        repairWhile("created", () -> createIndex("created")).asserts().success();
        assertRowsThroughIndex("created");
    }

    /**
     * The index of JSON documents doesn't change what a missing SAI index does.
     */
    @Test
    public void testSAIIndexCreatedDuringStream()
    {
        createTable("both");
        createIndex("both");
        write("both");
        sender.runOnInstance(() -> damage(file("both", "TextRows.db")));
        NodeToolResult result = repairWhile("both", () -> {
            cluster.schemaChange(withKeyspace("CREATE INDEX both_note ON %s.both(note) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(cluster, KEYSPACE, "both_note");
        });
        result.asserts().failure();
        assertThat(result.getError()).hasStackTraceContaining("Incomplete per-SSTable index build");
        assertThat(receiver.executeInternal(withKeyspace("SELECT * FROM %s.both"))).isEmpty();

        repair("both").asserts().success();
        assertRowsThroughIndex("both");
        assertThat(receiver.executeInternal(withKeyspace("SELECT id FROM %s.both WHERE note = 'n1'"))).hasDimensions(ROWS / 2, 1);
    }

    @Test
    public void testRepairWithEntireSSTables()
    {
        assertRowsAfterRepairs(true);
    }

    @Test
    public void testRepairWithPartsOfSSTables()
    {
        assertRowsAfterRepairs(false);
    }

    private static void assertRowsAfterRepairs(boolean isEntire)
    {
        cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setStreamEntireSSTables(isEntire)));
        String prefix = isEntire ? "entire_" : "parts_";
        for (boolean isIncremental : new boolean[]{ false, true })
        {
            String name = prefix + (isIncremental ? "repaired_incrementally" : "repaired_fully");
            cluster.schemaChange(withKeyspace("CREATE TABLE %s." + name + ' ' + RandomTenantTable.COLUMNS + " WITH read_repair = 'NONE'"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX " + name + "_idx ON %s." + name + " (body) USING '" + JsonIndex.class.getName() + '\''));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, name + "_idx");
            Random random = new Random(isIncremental ? 1 : 2);
            RandomTenantTable tenants = new RandomTenantTable(random);
            for (int round = 0; round < 2; round++)
            {
                // each node misses the writes of the other one
                for (int node = 1; node <= 2; node++)
                {
                    IMessageFilters.Filter filter = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(node).to(3 - node).drop();
                    try
                    {
                        for (int i = 0, count = 20 + random.nextInt(60); i < count; i++)
                            cluster.coordinator(node).execute(String.format(tenants.write(), KEYSPACE + '.' + name), ConsistencyLevel.ONE);
                    }
                    finally
                    {
                        filter.off();
                    }
                    if (random.nextBoolean())
                        cluster.get(node).flush(KEYSPACE);
                }
                int repairing = 1 + round % 2;
                if (isIncremental)
                    cluster.get(repairing).nodetoolResult("repair", KEYSPACE, name).asserts().success();
                else
                    cluster.get(repairing).nodetoolResult("repair", "--full", KEYSPACE, name).asserts().success();
                for (int node = 1; node <= 2; node++)
                {
                    for (int i = 0; i < REPAIR_QUERIES; i++)
                    {
                        RandomTenantTable.Query query = tenants.query();
                        List<Row> rows = new ArrayList<>();
                        cluster.coordinator(node).executeWithPaging(String.format(query.cql(name + "_idx"), KEYSPACE + '.' + name), ConsistencyLevel.ONE, 1 + i)
                               .forEachRemaining(row -> rows.add(RandomTenantTable.row(row)));
                        JsonTableModel.assertSameRows(name + ", round " + round + ", node " + node + ", " + query, tenants.select(query), rows);
                    }
                }
            }
        }
    }

    private static void createTable(String table)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + ' ' + JsonTableModel.COLUMNS));
    }

    private static void createIndex(String table)
    {
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX " + table + "_doc ON %s." + table + " (doc) USING '" + JsonIndex.class.getName() +
                                          "' WITH OPTIONS = {'text_paths': 'title', 'index_analyzer': 'whitespace'}"));
        SAIUtil.waitForIndexQueryableOnFirstNode(cluster, KEYSPACE, table + "_doc");
    }

    private static void write(String table)
    {
        for (int i = 0; i < ROWS; i++)
            sender.executeInternal(withKeyspace("INSERT INTO %s." + table + " (id, doc, note) VALUES (?, ?, ?)"), "k" + i,
                                   "{\"price\": " + i + ", \"title\": \"red shoes\"}", "n" + i % 2);
        sender.flush(KEYSPACE);
    }

    private static NodeToolResult repair(String table)
    {
        return receiver.nodetoolResult("repair", "--full", KEYSPACE, table);
    }

    /**
     * @param action to run when the receiver has all sstables and before it adds them to the table
     */
    private static NodeToolResult repairWhile(String table, Runnable action)
    {
        receiver.runOnInstance(() -> BBHelper.FINISHED.hold(table));
        CompletableFuture<NodeToolResult> repair = CompletableFuture.supplyAsync(() -> repair(table));
        try
        {
            await().atMost(1, TimeUnit.MINUTES).until(() -> repair.isDone() || receiver.callOnInstance(() -> BBHelper.FINISHED.isHeld()));
            assertThat(receiver.callOnInstance(() -> BBHelper.FINISHED.isHeld())).isTrue();
            action.run();
        }
        finally
        {
            receiver.runOnInstance(() -> BBHelper.FINISHED.release());
        }
        return repair.join();
    }

    private static void assertRowsThroughIndex(String table)
    {
        for (String filter : new String[]{ "{\"price\": {\"$lt\": 1000}}", "{\"title\": {\"$match\": \"shoes\"}}" })
            assertThat(receiver.executeInternal(withKeyspace("SELECT id FROM %s." + table + " WHERE expr(" + table + "_doc, '{\"filter\": " + filter + "}')"))).as(filter).hasDimensions(ROWS, 1);
    }

    private static Path file(String table, String name)
    {
        for (File directory : Keyspace.open(KEYSPACE).getColumnFamilyStore(table).getDirectories().getCFDirectories())
        {
            for (File file : directory.tryList())
            {
                if (file.name().endsWith('+' + table + "_doc+" + name))
                    return file.toPath();
            }
        }
        throw new AssertionError("No file " + name);
    }

    /**
     * In place, as the file is mapped.
     */
    private static void damage(Path path)
    {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE))
        {
            long position = channel.size() / 2;
            ByteBuffer one = ByteBuffer.allocate(1);
            channel.read(one, position);
            one.put(0, (byte) (one.get(0) ^ 0x55)).rewind();
            channel.write(one, position);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }
}
