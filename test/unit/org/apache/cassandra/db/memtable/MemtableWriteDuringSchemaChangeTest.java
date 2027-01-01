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
package org.apache.cassandra.db.memtable;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Indexes;
import org.apache.cassandra.schema.MemtableParams;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;

/**
 * A write in flight during a schema change can be built with another version of the table's metadata than the
 * memtable it is applied to: it is decoded (or built by its statement) before the change and applied after the
 * memtable switch, or built with a newer version than the memtable's. Each cell has to end up in its own column
 * whatever the memtable. {@code ColumnFamilyStore.reload} switches the memtable before the schema change is published,
 * so a statement can't name a new column while the memtable from before the change is current.
 */
@RunWith(Parameterized.class)
public class MemtableWriteDuringSchemaChangeTest extends CQLTester
{
    private static final AtomicInteger barriers = new AtomicInteger();

    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object> parameters()
    {
        return Arrays.asList("skiplist", "trie", "trie_stage1", "trie_stage2", "trie_stage3");
    }

    private TableMetadata createTable()
    {
        createTable("CREATE TABLE %s (pk int, ck int, b int, d int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + '\'');
        return currentTableMetadata();
    }

    /** Applies b = 2 and d = 4 to (pk 0, ck 1), with the columns of the given version of the table's metadata. */
    private static void write(TableMetadata metadata, boolean b, boolean d)
    {
        new Mutation(update(metadata, b, d)).apply();
    }

    private static PartitionUpdate update(TableMetadata metadata, boolean b, boolean d)
    {
        long timestamp = FBUtilities.timestampMicros() + 1000;
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.make(Int32Type.instance.decompose(1)));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(timestamp));
        if (b)
            builder.addCell(BufferCell.live(column(metadata, "b"), timestamp, Int32Type.instance.decompose(2)));
        if (d)
            builder.addCell(BufferCell.live(column(metadata, "d"), timestamp, Int32Type.instance.decompose(4)));
        return PartitionUpdate.singleRowUpdate(metadata, Util.makeKey(metadata, 0), builder.build());
    }

    private static ColumnMetadata column(TableMetadata metadata, String name)
    {
        return metadata.getColumn(ColumnIdentifier.getInterned(name, false));
    }

    @Test
    public void testWriteBuiltBeforeAnAddAndAppliedAfter() throws Throwable
    {
        TableMetadata before = createTable();
        execute("ALTER TABLE %s ADD a int");
        write(before, true, true);

        assertRows(execute("SELECT pk, ck, a, b, d FROM %s"), row(0, 1, null, 2, 4));
        flush();
        assertRows(execute("SELECT pk, ck, a, b, d FROM %s"), row(0, 1, null, 2, 4));
    }

    @Test
    public void testWriteBuiltBeforeADropAndAppliedAfter() throws Throwable
    {
        TableMetadata before = createTable();
        execute("ALTER TABLE %s DROP b");
        write(before, true, true);

        assertRows(execute("SELECT pk, ck, d FROM %s"), row(0, 1, 4));
        flush();
        assertRows(execute("SELECT pk, ck, d FROM %s"), row(0, 1, 4));
    }

    @Test
    public void testWriteBuiltAfterAnAddAndAppliedBeforeTheMemtableSwitch() throws Throwable
    {
        TableMetadata before = createTable();
        TableMetadata after = before.unbuild().addRegularColumn("a", Int32Type.instance).build();
        write(after, true, true);

        assertRows(execute("SELECT pk, ck, b, d FROM %s"), row(0, 1, 2, 4));
        flush();
        assertRows(execute("SELECT pk, ck, b, d FROM %s"), row(0, 1, 2, 4));
    }

    @Test
    public void testWriteBuiltAfterADropAndAppliedBeforeTheMemtableSwitch() throws Throwable
    {
        TableMetadata before = createTable();
        TableMetadata after = before.unbuild()
                                    .removeRegularOrStaticColumn(column(before, "b").name)
                                    .recordColumnDrop(column(before, "b"), FBUtilities.timestampMicros())
                                    .build();
        write(after, false, true);

        assertRows(execute("SELECT pk, ck, b, d FROM %s"), row(0, 1, null, 4));
        flush();
        assertRows(execute("SELECT pk, ck, b, d FROM %s"), row(0, 1, null, 4));
    }

    @Test
    public void testWriteToTheAddedColumnBeforeTheMemtableSwitch() throws Throwable
    {
        checkWriteToTheAddedColumnBeforeTheMemtableSwitch("int", "1", 1, false);
        checkWriteToTheAddedColumnBeforeTheMemtableSwitch("int static", "1", 1, true);
        checkWriteToTheAddedColumnBeforeTheMemtableSwitch("set<int>", "{1}", set(1), false);
    }

    private void checkWriteToTheAddedColumnBeforeTheMemtableSwitch(String type, String literal, Object value, boolean isStatic) throws Throwable
    {
        createTable();
        execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 0, 20, 40)");

        beforeTheMemtableSwitchOf("ALTER TABLE %s ADD a " + type, writeBeforeAndAfterTheColumnIsPublished(literal));

        assertRows(execute("SELECT pk, ck, a, b, d FROM %s"), row(0, 0, isStatic ? value : null, 20, 40), row(0, 1, value, 2, 4));
        flush();
        assertRows(execute("SELECT pk, ck, a, b, d FROM %s"), row(0, 0, isStatic ? value : null, 20, 40), row(0, 1, value, 2, 4));
    }

    /** Writes b and d of (pk 0, ck 1) while column a is being added, and a once the schema change is published. */
    private Write writeBeforeAndAfterTheColumnIsPublished(String literal)
    {
        return new Write()
        {
            public void run() throws Throwable
            {
                assertInvalidMessage("Undefined column name a", "INSERT INTO %s (pk, ck, a, b, d) VALUES (0, 1, " + literal + ", 2, 4)");
                execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 1, 2, 4)");
            }

            public void after() throws Throwable
            {
                execute("INSERT INTO %s (pk, ck, a) VALUES (0, 1, " + literal + ')');
            }
        };
    }

    /** A clustering, a set element or a map key with the new field, which a trie memtable keys by its byte-comparable form. */
    @Test
    public void testWriteOfAFieldAddedToAType() throws Throwable
    {
        checkWriteOfAFieldAddedToAType("frozen<%s>", true, "{a: 1, b: 2, c: 3}",
                                       userType("a", 1, "b", 2, "c", 3));
        checkWriteOfAFieldAddedToAType("frozen<list<frozen<%s>>>", true, "[{a: 1, b: 2, c: 3}]",
                                       list(userType("a", 1, "b", 2, "c", 3)));
        checkWriteOfAFieldAddedToAType("frozen<tuple<int, frozen<%s>>>", true, "(5, {a: 1, b: 2, c: 3})",
                                       tuple(5, userType("a", 1, "b", 2, "c", 3)));
        checkWriteOfAFieldAddedToAType("set<frozen<%s>>", false, "{{a: 1, b: 2, c: 3}}",
                                       set(userType("a", 1, "b", 2, "c", 3)));
        checkWriteOfAFieldAddedToAType("map<frozen<%s>, int>", false, "{{a: 1, b: 2, c: 3}: 7}",
                                       map(userType("a", 1, "b", 2, "c", 3), 7));
    }

    /**
     * Writes the given literal without its field c, then the literal once the ALTER TYPE that adds c is published, and
     * reads the second write back as the given value. A write can't be built with the new field before: the table is
     * reloaded before the change is published (see writeBeforeAndAfterTheColumnIsPublished).
     */
    private void checkWriteOfAFieldAddedToAType(String type, boolean clustering, String literal, Object value) throws Throwable
    {
        String udt = createType("CREATE TYPE %s (a int, b int)");
        String column = String.format(type, udt);
        String alter = "ALTER TYPE " + KEYSPACE + '.' + udt + " ADD c int";
        String withoutC = literal.replace(", c: 3", "");
        if (clustering)
        {
            createTable("CREATE TABLE %s (pk int, ck " + column + ", x int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + '\'');
            execute("INSERT INTO %s (pk, ck, x) VALUES (0, " + withoutC + ", 0)");
            execute(alter);
            execute("INSERT INTO %s (pk, ck, x) VALUES (0, " + literal + ", 1)");
            beforeAndAfterFlush(() -> {
                assertRows(execute("SELECT ck FROM %s WHERE x = 1 ALLOW FILTERING"), row(value));
                assertRows(execute("SELECT x FROM %s"), row(0), row(1));
            });
        }
        else
        {
            createTable("CREATE TABLE %s (pk int, ck int, v " + column + ", PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + '\'');
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, " + withoutC + ")");
            execute(alter);
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, " + literal + ")");
            beforeAndAfterFlush(() -> {
                assertRows(execute("SELECT v FROM %s WHERE pk = 0 AND ck = 1"), row(value));
                assertRows(execute("SELECT ck FROM %s"), row(0), row(1));
            });
        }
    }

    /** With a column added in the same schema change, as a node that is behind on the schema can get them. */
    @Test
    public void testWriteOfAChangeOfTheMemtableClass() throws Throwable
    {
        String other = memtable.equals("trie") ? "skiplist" : "trie";
        TableMetadata before = createTable();
        TableMetadata after = before.unbuild().addRegularColumn("a", Int32Type.instance).memtable(MemtableParams.get(other)).build();

        SchemaTestUtil.announceTableUpdate(after);
        execute("INSERT INTO %s (pk, ck, a, b, d) VALUES (0, 1, 1, 2, 4)");

        assertCurrentMemtableIs(other);
        assertRows(execute("SELECT pk, ck, a, b, d FROM %s"), row(0, 1, 1, 2, 4));
    }

    @Test
    public void testFlushBeforeTheMemtableSwitchOfAChangeOfTheMemtableClass() throws Throwable
    {
        String other = memtable.equals("trie") ? "skiplist" : "trie";
        createTable();
        execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 1, 2, 4)");

        beforeTheMemtableSwitchOf("ALTER TABLE %s WITH memtable = '" + other + '\'', this::flush);

        assertCurrentMemtableIs(other);
        assertRows(execute("SELECT pk, ck, b, d FROM %s"), row(0, 1, 2, 4));
    }

    /** A flush that creates its new memtable before the change, and installs it before the change can switch it. */
    @Test
    public void testFlushDuringAChangeOfTheMemtableClass() throws Throwable
    {
        String other = memtable.equals("trie") ? "skiplist" : "trie";
        createTable();
        execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 1, 2, 4)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        Injections.Hold beforeInstall = Injections.newHold("before_install")
                                                  .add(InvokePointBuilder.newInvokePoint().onClass(Tracker.class).onMethod("switchMemtable"))
                                                  .build();
        Injections.inject(beforeInstall);
        try
        {
            CompletableFuture<Void> flush = CompletableFuture.runAsync(this::flush);
            beforeInstall.awaitHeld();
            CompletableFuture<Void> change = CompletableFuture.runAsync(() -> execute("ALTER TABLE %s WITH memtable = '" + other + '\''));
            await().atMost(30, TimeUnit.SECONDS).until(() -> isWaitedFor(cfs.getTracker()));
            beforeInstall.release();
            flush.get(1, TimeUnit.MINUTES);
            change.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            Injections.Hold.releaseAll();
            beforeInstall.disable();
        }

        assertCurrentMemtableIs(other);
        assertRows(execute("SELECT pk, ck, b, d FROM %s"), row(0, 1, 2, 4));
    }

    /** Whether a thread is blocked on the monitor of the given object. */
    private static boolean isWaitedFor(Object monitor)
    {
        return Arrays.stream(ManagementFactory.getThreadMXBean().dumpAllThreads(false, false))
                     .anyMatch(thread -> thread.getThreadState() == Thread.State.BLOCKED
                                         && thread.getLockInfo() != null
                                         && thread.getLockInfo().getIdentityHashCode() == System.identityHashCode(monitor));
    }

    private void assertCurrentMemtableIs(String memtable)
    {
        Memtable current = getCurrentColumnFamilyStore().getTracker().getView().getCurrentMemtable();
        assertEquals(memtable.equals("trie") ? TrieMemtable.class : SkipListMemtable.class, current.getClass());
    }

    /**
     * A write to a column that this node gets added and dropped in one schema change, because it was behind on the
     * schema, from a coordinator that had the ADD. The memtable from before that schema change does not know the
     * column, not even as a dropped one. The node can decode the write only once it has the schema change.
     */
    @Test
    public void testWriteToAColumnAddedAndDroppedInOneSchemaChange() throws Throwable
    {
        TableMetadata before = createTable();
        execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 0, 20, 40)");
        TableMetadata added = before.unbuild().addRegularColumn("a", Int32Type.instance).build();
        TableMetadata dropped = before.unbuild().recordColumnDrop(column(added, "a"), FBUtilities.timestampMicros()).build();

        SchemaTestUtil.announceTableUpdate(dropped);
        long timestamp = FBUtilities.timestampMicros() + 1000;
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.make(Int32Type.instance.decompose(1)));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(timestamp));
        builder.addCell(BufferCell.live(column(added, "a"), timestamp, Int32Type.instance.decompose(1)));
        builder.addCell(BufferCell.live(column(added, "b"), timestamp, Int32Type.instance.decompose(2)));
        builder.addCell(BufferCell.live(column(added, "d"), timestamp, Int32Type.instance.decompose(4)));
        new Mutation(PartitionUpdate.singleRowUpdate(added, Util.makeKey(added, 0), builder.build())).apply();

        assertRows(execute("SELECT pk, ck, b, d FROM %s"), row(0, 0, 20, 40), row(0, 1, 2, 4));
        flush();
        assertRows(execute("SELECT pk, ck, b, d FROM %s"), row(0, 0, 20, 40), row(0, 1, 2, 4));
    }

    @Test
    public void testBatchOfTwoTablesBeforeTheMemtableSwitch() throws Throwable
    {
        String other = createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + '\'');
        createTable();

        String batch = "BEGIN UNLOGGED BATCH " +
                       "INSERT INTO " + KEYSPACE + '.' + other + " (pk, ck, v) VALUES (0, 1, 7); " +
                       "INSERT INTO %s (pk, ck, a, b, d) VALUES (0, 1, 1, 2, 4); " +
                       "APPLY BATCH";
        beforeTheMemtableSwitchOf("ALTER TABLE %s ADD a int", () -> {
            assertInvalidMessage("Undefined column name a", batch);
            assertEmpty(execute("SELECT * FROM " + KEYSPACE + '.' + other));
        });
        execute(batch);

        assertRows(execute("SELECT pk, ck, a, b, d FROM %s"), row(0, 1, 1, 2, 4));
        assertRows(execute("SELECT pk, ck, v FROM " + KEYSPACE + '.' + other), row(0, 1, 7));
        flush();
        assertRows(execute("SELECT pk, ck, a, b, d FROM %s"), row(0, 1, 1, 2, 4));
    }

    /** A counter update goes through {@code CounterMutation}, which applies the mutation it builds while it holds its locks. */
    @Test
    public void testCounterUpdateBeforeTheMemtableSwitch() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, c1 counter, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + '\'');
        execute("UPDATE %s SET c1 = c1 + 1 WHERE pk = 0 AND ck = 0");

        beforeTheMemtableSwitchOf("ALTER TABLE %s ADD c2 counter", () -> {
            assertInvalidMessage("Undefined column name c2", "UPDATE %s SET c1 = c1 + 1, c2 = c2 + 5 WHERE pk = 0 AND ck = 0");
            execute("UPDATE %s SET c1 = c1 + 1 WHERE pk = 0 AND ck = 0");
            execute("UPDATE %s SET c1 = c1 + 1 WHERE pk = 0 AND ck = 0");
        });
        execute("UPDATE %s SET c2 = c2 + 5 WHERE pk = 0 AND ck = 0");
        execute("UPDATE %s SET c2 = c2 + 5 WHERE pk = 0 AND ck = 0");

        assertRows(execute("SELECT pk, ck, c1, c2 FROM %s"), row(0, 0, 3L, 10L));
        flush();
        assertRows(execute("SELECT pk, ck, c1, c2 FROM %s"), row(0, 0, 3L, 10L));
    }

    @Test
    public void testWritesBeforeTheMemtableSwitchDoNotSwitch() throws Throwable
    {
        createTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable before = cfs.getTracker().getView().getCurrentMemtable();

        beforeTheMemtableSwitchOf("ALTER TABLE %s ADD a int", () -> {
            for (int ck = 0; ck < 100; ck++)
                execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, ?, 2, 4)", ck);
            assertSame(before, cfs.getTracker().getView().getCurrentMemtable());
        });

        assertNotSame(before, cfs.getTracker().getView().getCurrentMemtable());
        for (int ck = 0; ck < 100; ck++)
            execute("INSERT INTO %s (pk, ck, a) VALUES (0, ?, 1)", ck);
        assertEquals(100, execute("SELECT * FROM %s WHERE a = 1 AND b = 2 ALLOW FILTERING").size());
    }

    /** A memtable switched in by a flush on another thread after the reload, before the schema change is published. */
    @Test
    public void testFlushAfterTheReloadOfATypeChange() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int)");
        createTable("CREATE TABLE %s (pk int, ck frozen<" + type + ">, v int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + '\'');
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, {a: 1}, 1)");

        afterTheReloadOf("ALTER TYPE " + KEYSPACE + '.' + type + " ADD b int", () -> {
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, {a: 2}, 2)");
            flush();
        });
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, {a: 3, b: 3}, 3)");

        Object[][] expected = { row(0, 1, null, 1), row(0, 2, null, 2), row(0, 3, 3, 3) };
        assertRows(execute("SELECT pk, ck.a, ck.b, v FROM %s"), expected);
        flush();
        assertRows(execute("SELECT pk, ck.a, ck.b, v FROM %s"), expected);
    }

    /** A memtable switched in by a flush on another thread while the table is reloaded with another memtable configuration. */
    @Test
    public void testFlushDuringTheReloadOfAMemtableChange() throws Throwable
    {
        createTable();
        String other = memtable.equals("skiplist") ? "trie" : "skiplist";
        execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 0, 20, 40)");

        holdingTheReload(() -> execute("ALTER TABLE %s WITH memtable = '" + other + '\''),
                         InvokePointBuilder.newInvokePoint().onClass(SecondaryIndexManager.class).onMethod("reload"),
                         () -> {
                             execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 1, 2, 4)");
                             flush();
                         });

        Memtable current = getCurrentColumnFamilyStore().getTracker().getView().getCurrentMemtable();
        assertSame(other.equals("trie") ? TrieMemtable.class : SkipListMemtable.class, current.getClass());
        assertRows(execute("SELECT pk, ck, b, d FROM %s"), row(0, 0, 20, 40), row(0, 1, 2, 4));
    }

    /** A write to a legacy index while the index is replaced by one with the same name on another column. */
    @Test
    public void testWriteToALegacyIndexReplacedByOneWithTheSameName() throws Throwable
    {
        createTable();
        String index = createIndex("CREATE INDEX ON %s (d) USING 'legacy_local_table'");
        execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 0, 20, 40)");

        TableMetadata replaced = withIndexOn(index, "ck");
        holdingTheReload(() -> SchemaTestUtil.announceTableUpdate(replaced),
                         InvokePointBuilder.newInvokePoint().onClass(SecondaryIndexManager.class).onMethod("reload"),
                         () -> execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 1, 2, 4)"));

        assertRows(execute("SELECT pk, ck, b, d FROM %s"), row(0, 0, 20, 40), row(0, 1, 2, 4));
        flush();
        assertRows(execute("SELECT pk, ck, b, d FROM %s"), row(0, 0, 20, 40), row(0, 1, 2, 4));
    }

    /** The replacing index's table has one more clustering column than the replaced one's. */
    @Test
    public void testLegacyIndexReplacedByOneWithTheSameNameOnAnEmptyTable() throws Throwable
    {
        createTable();
        String index = createIndex("CREATE INDEX ON %s (ck) USING 'legacy_local_table'");

        SchemaTestUtil.announceTableUpdate(withIndexOn(index, "d"));
        waitForIndexQueryable(index);
        execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 1, 2, 4)");

        assertRows(execute("SELECT pk, ck, b, d FROM %s WHERE d = 4"), row(0, 1, 2, 4));
        flush();
        assertRows(execute("SELECT pk, ck, b, d FROM %s WHERE d = 4"), row(0, 1, 2, 4));
    }

    /** A write to the replacing index after the reload, before the schema change is published. */
    @Test
    public void testWriteToALegacyIndexReplacingOneWithTheSameName() throws Throwable
    {
        createTable();
        String index = createIndex("CREATE INDEX ON %s (ck) USING 'legacy_local_table'");
        execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 0, 20, 40)");

        TableMetadata replaced = withIndexOn(index, "d");
        afterTheReloadOf(() -> SchemaTestUtil.announceTableUpdate(replaced),
                         () -> execute("INSERT INTO %s (pk, ck, b, d) VALUES (0, 1, 2, 4)"));
        waitForIndexQueryable(index);

        assertRows(execute("SELECT pk, ck, b, d FROM %s WHERE d = 4"), row(0, 1, 2, 4));
        assertRows(execute("SELECT pk, ck, b, d FROM %s WHERE d = 40"), row(0, 0, 20, 40));
        flush();
        assertRows(execute("SELECT pk, ck, b, d FROM %s WHERE d = 4"), row(0, 1, 2, 4));
        assertRows(execute("SELECT pk, ck, b, d FROM %s WHERE d = 40"), row(0, 0, 20, 40));
    }

    /** The current table with the given legacy index replaced by one with the same name on the given column. */
    private TableMetadata withIndexOn(String index, String column)
    {
        IndexMetadata replaced = currentTableMetadata().indexes.get(index).get();
        Map<String, String> options = new HashMap<>(replaced.options);
        options.put(IndexTarget.TARGET_OPTION_NAME, column);
        return currentTableMetadata().unbuild()
                                     .indexes(Indexes.of(IndexMetadata.fromSchemaMetadata(index, replaced.kind, options)))
                                     .build();
    }

    private interface Write
    {
        void run() throws Throwable;

        /** Runs once the schema change is published. */
        default void after() throws Throwable
        {
        }
    }

    /**
     * Runs the given schema change of the current table and, once it is about to reload the table, which is held back,
     * the given write. The write's {@link Write#after} runs once the schema change is published.
     */
    private void beforeTheMemtableSwitchOf(String alter, Write write) throws Throwable
    {
        beforeTheMemtableSwitchOf(() -> execute(alter), write);
    }

    private void beforeTheMemtableSwitchOf(Write schemaChange, Write write) throws Throwable
    {
        holdingTheReload(schemaChange, InvokePointBuilder.newInvokePoint().onClass(ColumnFamilyStore.class).onMethod("reload"), write);
    }

    /**
     * Runs the given schema change of the current table and, once it has reloaded the table, which is held back before
     * the change is published, the given write.
     */
    private void afterTheReloadOf(String schemaChange, Write write) throws Throwable
    {
        afterTheReloadOf(() -> execute(schemaChange), write);
    }

    private void afterTheReloadOf(Write schemaChange, Write write) throws Throwable
    {
        holdingTheReload(schemaChange, InvokePointBuilder.newInvokePoint().onClass(ColumnFamilyStore.class).onMethod("reload").atExit(), write);
    }

    private void holdingTheReload(Write schemaChange, InvokePointBuilder holdPoint, Write write) throws Throwable
    {
        holding(schemaChange, holdPoint, "TRUE", write);
    }

    /**
     * Runs the given operation on another thread and, once it is held at the given point where the given condition
     * holds, the given write. The write's {@link Write#after} runs once the operation is done.
     */
    private void holding(Write operation, InvokePointBuilder holdPoint, String condition, Write write) throws Throwable
    {
        Injections.Barrier held = Injections.newBarrier("hold_" + barriers.incrementAndGet(), 2, false)
                                                    .add(holdPoint)
                                                    .withLastActionBuilder(action -> action.conditions().when(condition))
                                                    .build();
        Injections.inject(held);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(() -> {
            try
            {
                operation.run();
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        });
        try
        {
            thread.start();
            // wait for the operation to reach the held point
            await().atMost(30, TimeUnit.SECONDS).until(() -> held.getCount() == 1);

            write.run();
        }
        finally
        {
            held.countDown();
            thread.join();
            held.disable();
        }
        if (failure.get() != null)
            throw failure.get();
        write.after();
    }
}
