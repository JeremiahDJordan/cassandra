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

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.CounterMutation;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.partitions.BTreePartitionUpdate;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdateSerializer;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A trie partition update keys each column by its index among the static or regular columns of the metadata it was
 * built or read with, and a trie memtable keys its contents by those of the metadata it was created with. A schema
 * change between building or reading an update and applying it can leave the two numbering the columns differently,
 * and the update must still land in the columns it was written for.
 * <p>
 * Each test makes updates under one schema, changes the schema, which switches the memtable, applies the updates to the
 * new memtable, and reads them back from it and from the sstable it flushes.
 */
@RunWith(BMUnitRunner.class)
@BMRule(name = "Run a test's action when a schema change reaches a table, before the table switches its memtable",
        targetClass = "ColumnFamilyStore",
        targetMethod = "reload",
        action = "org.apache.cassandra.db.memtable.TrieMemtableSchemaChangeTest.reloading($0)")
public class TrieMemtableSchemaChangeTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        // For the writes made through the coordinator, which needs the node up as a replica.
        requireNetworkWithoutDriver();
    }

    /** See {@link #reloading}. */
    private static volatile Consumer<ColumnFamilyStore> beforeMemtableSwitch;

    /**
     * Called at the start of {@link ColumnFamilyStore#reload}, which a schema change calls after it has published the
     * table's new metadata, and which switches the memtable if the change requires it.
     */
    public static void reloading(ColumnFamilyStore cfs)
    {
        Consumer<ColumnFamilyStore> action = beforeMemtableSwitch;
        if (action != null)
            action.accept(cfs);
    }

    /** See {@link #installingMemtable}. */
    private static volatile HeldSwitch heldSwitch;

    /**
     * The next switch of a table's memtable, which {@link #installingMemtable} holds after it has created the new
     * memtable, and before it has installed it.
     */
    private static class HeldSwitch
    {
        final String table;
        final AtomicBoolean held = new AtomicBoolean();
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch released = new CountDownLatch(1);

        HeldSwitch(String table)
        {
            this.table = table;
        }
    }

    /**
     * Called at the start of {@link org.apache.cassandra.db.lifecycle.Tracker#switchMemtable}, which a switch of a
     * table's memtable calls with the table's lock taken, after it has created the new memtable with the table's
     * metadata, and before it installs it.
     */
    public static void installingMemtable(ColumnFamilyStore cfs)
    {
        HeldSwitch hold = heldSwitch;
        if (hold == null || !cfs.name.equals(hold.table) || !hold.held.compareAndSet(false, true))
            return;
        hold.started.countDown();
        Uninterruptibles.awaitUninterruptibly(hold.released, 1, TimeUnit.MINUTES);
    }

    /** A column that sorts first moves every regular column up by one, the complex ones as well. */
    @Test
    public void testRegularColumnsMoved() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, b int, d int, m map<text, text>, PRIMARY KEY(k, c)) WITH memtable = 'trie'");

        applyAfterSchemaChange(builder -> {
                                   builder.row(1).add("b", 1).add("d", 2).add("m", ImmutableMap.of("x", "1"));
                                   builder.row(2).add("b", 3).delete("m");
                               },
                               "ALTER TABLE %s ADD a int");

        assertRowsOfEachPartition("SELECT c, a, b, d, m FROM %s WHERE k = ?",
                                  row(1, null, 1, 2, map("x", "1")),
                                  row(2, null, 3, null, null));
    }

    /** A static column that sorts first moves every static column up by one, the complex ones as well. */
    @Test
    public void testStaticColumnsMoved() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, sb int static, sd int static, ss set<text> static, v int, PRIMARY KEY(k, c)) WITH memtable = 'trie'");

        applyAfterSchemaChange(builder -> {
                                   builder.row().add("sb", 1).add("sd", 2).add("ss", ImmutableSet.of("x"));
                                   builder.row(1).add("v", 3);
                               },
                               "ALTER TABLE %s ADD sa int static");

        assertRowsOfEachPartition("SELECT c, sa, sb, sd, ss, v FROM %s WHERE k = ?",
                                  row(1, null, 1, 2, set("x"), 3));
    }

    /**
     * Partition, range and row deletions, a collection deletion, and cells and a row with a TTL, in updates whose
     * regular and static columns move, over what the table held before the schema change.
     */
    @Test
    public void testDeletionsAndTtlsMoved() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, b int, d int, m map<text, text>, s int static, PRIMARY KEY(k, c)) WITH memtable = 'trie'");
        // For the partition, collection, row and range deletions to delete, and a row none of them covers.
        for (int key = 0; key < 3; ++key)
        {
            execute("INSERT INTO %s (k, c, b) VALUES (?, 0, 0) USING TIMESTAMP 500", key);
            execute("INSERT INTO %s (k, c, b, m) VALUES (?, 2, 20, {'y': '2'}) USING TIMESTAMP 1500", key);
            execute("INSERT INTO %s (k, c, b) VALUES (?, 3, 30) USING TIMESTAMP 1500", key);
            execute("INSERT INTO %s (k, c, b) VALUES (?, 6, 60) USING TIMESTAMP 1500", key);
            execute("INSERT INTO %s (k, c, b) VALUES (?, 10, 100) USING TIMESTAMP 1500", key);
        }
        long now = FBUtilities.nowInSeconds();

        applyAfterSchemaChange(builder -> {
                                   builder.timestamp(1000).delete();
                                   builder.timestamp(2000);
                                   builder.row().add("s", 7);
                                   builder.row(1).add("b", 1).add("d", 2).add("m", ImmutableMap.of("x", "1"));
                                   builder.row(2).delete("m");
                                   builder.row(3).delete();
                                   builder.addRangeTombstone().start(5).end(9).inclStart().exclEnd();
                                   builder.nowInSec(now).row(4).ttl(3600).add("b", 4).add("d", 44);
                               },
                               "ALTER TABLE %s ADD a int",
                               "ALTER TABLE %s ADD a_s int static");

        assertRowsOfEachPartition("SELECT c, a, a_s, b, d, m, s FROM %s WHERE k = ?",
                                  row(1, null, null, 1, 2, map("x", "1"), 7),
                                  row(2, null, null, 20, null, null, 7),
                                  row(4, null, null, 4, 44, null, 7),
                                  row(10, null, null, 100, null, null, 7));
        beforeAndAfterFlush(() -> {
            for (int key = 0; key < 3; ++key)
            {
                int ttl = execute("SELECT ttl(d) FROM %s WHERE k = ? AND c = 4", key).one().getInt("ttl(d)");
                assertTrue(String.valueOf(ttl), ttl > 0 && ttl <= 3600);
            }
        });
    }

    /**
     * A counter column that sorts first moves the counter columns. The counter leader collects the counter cells of an
     * update and rewrites them with their new values, which it reads from the table (CounterMutation), under the
     * update's numbering, before the memtable rebuilds the update with its own.
     */
    @Test
    public void testCounterColumnsMoved() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, b counter, d counter, PRIMARY KEY(k, c)) WITH memtable = 'trie'");
        for (int key = 0; key < 3; ++key)
            execute("UPDATE %s SET b = b + 10, d = d + 20 WHERE k = ? AND c = 1", key);

        applyAfterSchemaChange(builder -> builder.row(1)
                                                 .add("b", CounterContext.instance().createUpdate(1L))
                                                 .add("d", CounterContext.instance().createUpdate(2L)),
                               update -> new CounterMutation(new Mutation(update), ConsistencyLevel.ONE).applyCounterMutation(),
                               "ALTER TABLE %s ADD a counter");

        assertRowsOfEachPartition("SELECT c, a, b, d FROM %s WHERE k = ?", row(1, null, 11L, 22L));
    }

    /**
     * An indexed column that moves, which a legacy secondary index finds in the rows the memtable hands it as it merges
     * them, keyed by the memtable's numbering.
     */
    @Test
    public void testIndexedColumnMoved() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, b int, d int, PRIMARY KEY(k, c)) WITH memtable = 'trie'");
        createIndex("CREATE INDEX ON %s(d) USING 'legacy_local_table'");

        applyAfterSchemaChange(builder -> builder.row(1).add("b", 1).add("d", 2),
                               "ALTER TABLE %s ADD a int");

        beforeAndAfterFlush(() -> assertRowsIgnoringOrder(execute("SELECT k, c, a, b, d FROM %s WHERE d = 2"),
                                                          row(0, 1, null, 1, 2),
                                                          row(1, 1, null, 1, 2),
                                                          row(2, 1, null, 1, 2)));
    }

    /**
     * A column dropped and added again after an update was built, with another column added in between that moves it.
     * What the update holds for the column is kept if it is newer than the drop and left out if it is not.
     */
    @Test
    public void testDroppedAndReAddedColumnMoved() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, b int, v int, PRIMARY KEY(k, c)) WITH memtable = 'trie'");

        applyAfterSchemaChange(builder -> {
                                   builder.timestamp(1000).row(1).add("b", 1).add("v", 2);
                                   builder.timestamp(3000).row(2).add("b", 3).add("v", 4);
                               },
                               "ALTER TABLE %s DROP v USING TIMESTAMP 2000",
                               "ALTER TABLE %s ADD a int",
                               "ALTER TABLE %s ADD v int");

        assertRowsOfEachPartition("SELECT c, a, b, v FROM %s WHERE k = ?",
                                  row(1, null, 1, null),
                                  row(2, null, 3, 4));
    }

    /** A column dropped, added again, and dropped again after the update was made. */
    @Test
    public void testUpdateBetweenDropsOfColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, b int, v int, PRIMARY KEY(k, c)) WITH memtable = 'trie'");
        alterTable("ALTER TABLE %s DROP v USING TIMESTAMP 1000");
        alterTable("ALTER TABLE %s ADD v int");

        applyAfterSchemaChange(builder -> builder.row(1).add("b", 1).add("v", 2),
                               "ALTER TABLE %s DROP v USING TIMESTAMP 2000");

        assertRowsOfEachPartition("SELECT c, b FROM %s WHERE k = ?", row(1, 1));
    }

    /**
     * A column dropped and added again in the same place, which leaves the column lists equal. What an update made
     * before the drop holds for the column is kept if it is newer than the drop and left out if it is not.
     */
    @Test
    public void testDroppedAndReAddedColumnInPlace() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, b int, v int, PRIMARY KEY(k, c)) WITH memtable = 'trie'");

        applyAfterSchemaChange(builder -> {
                                   builder.timestamp(1000).row(1).add("b", 1).add("v", 2);
                                   builder.timestamp(3000).row(2).add("b", 3).add("v", 4);
                               },
                               "ALTER TABLE %s DROP v USING TIMESTAMP 2000",
                               "ALTER TABLE %s ADD v int");

        assertRowsOfEachPartition("SELECT c, b, v FROM %s WHERE k = ?",
                                  row(1, 1, null),
                                  row(2, 3, 4));
    }

    /**
     * A switch for the memtable size limit has created the next memtable with the table's metadata when a schema change
     * adding a column publishes the new metadata, and installs it while the schema change waits for the table's lock
     * to switch the memtable. The schema change decides on the memtable that is current once it holds the lock, and
     * switches the one installed with the old metadata, so that the writes made with the new metadata do not fail.
     */
    @Test
    @BMRule(name = "Hold a switch of a table's memtable after it has created the new memtable, and before it installs it",
            targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
            targetMethod = "switchMemtable",
            action = "org.apache.cassandra.db.memtable.TrieMemtableSchemaChangeTest.installingMemtable($0.cfstore)")
    public void testSchemaChangeSwitchesMemtableCreatedByConcurrentSwitch() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, b int, PRIMARY KEY(k, c)) WITH memtable = 'trie'");

        schemaChangeDuringConcurrentSwitch("ALTER TABLE %s ADD a int");

        Memtable memtable = getCurrentColumnFamilyStore().getCurrentMemtable();
        assertFalse("The memtable is older than the table's metadata", memtable.shouldSwitch(ColumnFamilyStore.FlushReason.SCHEMA_CHANGE));
        assertMemtableHasCurrentColumns();
        execute("INSERT INTO %s (k, c, a, b) VALUES (0, 1, 2, 3)");
        beforeAndAfterFlush(() -> assertRows(execute("SELECT c, a, b FROM %s WHERE k = 0"), row(1, 2, 3)));
    }

    /**
     * As {@link #testSchemaChangeSwitchesMemtableCreatedByConcurrentSwitch}, for a memtable that is not a trie
     * memtable: ColumnFamilyStore decides on the memtable that is current for every memtable, and a skip list memtable
     * created with the old metadata asks to be switched as its comparator is not the table's.
     */
    @Test
    @BMRule(name = "Hold a switch of a table's memtable after it has created the new memtable, and before it installs it",
            targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
            targetMethod = "switchMemtable",
            action = "org.apache.cassandra.db.memtable.TrieMemtableSchemaChangeTest.installingMemtable($0.cfstore)")
    public void testSchemaChangeSwitchesSkipListMemtableCreatedByConcurrentSwitch() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, b int, PRIMARY KEY(k, c)) WITH memtable = 'skiplist'");

        schemaChangeDuringConcurrentSwitch("ALTER TABLE %s ADD a int");

        Memtable memtable = getCurrentColumnFamilyStore().getCurrentMemtable();
        assertTrue(String.valueOf(memtable), memtable instanceof SkipListMemtable);
        assertFalse("The memtable is older than the table's metadata", memtable.shouldSwitch(ColumnFamilyStore.FlushReason.SCHEMA_CHANGE));
        execute("INSERT INTO %s (k, c, a, b) VALUES (0, 1, 2, 3)");
        beforeAndAfterFlush(() -> assertRows(execute("SELECT c, a, b FROM %s WHERE k = 0"), row(1, 2, 3)));
    }

    /**
     * Makes the schema change while a switch for the memtable size limit, which the memtable pool's cleaner asks the
     * table for, holds the table's lock after it has created the next memtable with the old metadata (see
     * {@link #installingMemtable}). The held switch goes on once the thread that makes the change waits for the
     * table's lock to switch the memtable for the change.
     */
    private void schemaChangeDuringConcurrentSwitch(String schemaChange) throws Throwable
    {
        String table = currentTable();
        ColumnFamilyStore store = getCurrentColumnFamilyStore();
        Memtable memtable = store.getCurrentMemtable();
        HeldSwitch hold = new HeldSwitch(table);
        AtomicReference<FutureTask<Throwable>> release = new AtomicReference<>();
        heldSwitch = hold;
        beforeMemtableSwitch = cfs -> {
            if (!cfs.name.equals(table))
                return;
            beforeMemtableSwitch = null;
            release.set(releaseOnceBlocked(hold, Thread.currentThread(), cfs, "switchMemtableOrNotify"));
        };
        try
        {
            FutureTask<Throwable> limitSwitch = new FutureTask<>(() -> failureOf(() -> store.signalFlushRequired(memtable, ColumnFamilyStore.FlushReason.MEMTABLE_LIMIT)));
            new Thread(limitSwitch).start();
            assertTrue("The switch for the memtable size limit did not start", hold.started.await(1, TimeUnit.MINUTES));
            alterTable(schemaChange);
            assertNull(release.get().get(1, TimeUnit.MINUTES));
            assertNull(limitSwitch.get(1, TimeUnit.MINUTES));
        }
        finally
        {
            beforeMemtableSwitch = null;
            heldSwitch = null;
            hold.released.countDown();
        }
    }

    /**
     * Lets the held switch go once the thread waits for the table's lock, which the switch holds, in the
     * ColumnFamilyStore method {@code waitingIn}, or after a minute if it does not, in which case the task fails.
     */
    private static FutureTask<Throwable> releaseOnceBlocked(HeldSwitch hold, Thread thread, ColumnFamilyStore cfs, String waitingIn)
    {
        FutureTask<Throwable> release = new FutureTask<>(() -> {
            try
            {
                return failureOf(() -> Util.spinAssertEquals("The thread did not wait for the table's lock in " + waitingIn,
                                                             true,
                                                             () -> isBlockedOn(thread, cfs.getTracker(), waitingIn),
                                                             1, TimeUnit.MINUTES));
            }
            finally
            {
                hold.released.countDown();
            }
        });
        new Thread(release).start();
        return release;
    }

    /**
     * Whether the thread is waiting to take the lock of the object with the ColumnFamilyStore method {@code method} on
     * its stack, which a wait for the same lock elsewhere does not pass for.
     */
    private static boolean isBlockedOn(Thread thread, Object lock, String method)
    {
        ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.getId(), Integer.MAX_VALUE);
        if (info == null
            || info.getThreadState() != Thread.State.BLOCKED
            || info.getLockInfo().getIdentityHashCode() != System.identityHashCode(lock))
            return false;
        for (StackTraceElement frame : info.getStackTrace())
        {
            if (frame.getClassName().equals(ColumnFamilyStore.class.getName()) && frame.getMethodName().equals(method))
                return true;
        }
        return false;
    }

    private static Throwable failureOf(Runnable action)
    {
        try
        {
            action.run();
            return null;
        }
        catch (Throwable t)
        {
            return t;
        }
    }

    /**
     * Make the content under the current schema three times: as a trie update of partition 0; as a BTree update of
     * partition 1, which the memtable converts to a trie update keyed by the update's schema; and as a trie update of
     * partition 2 written and read back, which the reader reads in place, as the schema it reads under numbers the
     * columns as the writer did, unless the table is a counter table, whose updates the reader copies to memory for the
     * counter leader to rewrite. Then make the schema changes and apply the three updates.
     */
    private void applyAfterSchemaChange(Consumer<PartitionUpdate.SimpleBuilder> content, String... schemaChanges) throws Throwable
    {
        applyAfterSchemaChange(content, update -> new Mutation(update).apply(), schemaChanges);
    }

    /** As above, applying each update with {@code apply}. */
    private void applyAfterSchemaChange(Consumer<PartitionUpdate.SimpleBuilder> content,
                                        Consumer<PartitionUpdate> apply,
                                        String... schemaChanges) throws Throwable
    {
        TableMetadata before = currentTableMetadata();
        PartitionUpdate trieUpdate = TriePartitionUpdate.asTrieUpdate(build(before, 0, content));
        PartitionUpdate btreeUpdate = BTreePartitionUpdate.asBTreeUpdate(build(before, 1, content));
        TriePartitionUpdate readUpdate = writeAndRead(TriePartitionUpdate.asTrieUpdate(build(before, 2, content)), before);
        assertTrue(before.isCounter() || TriePartitionUpdate.asMergableTrieWithoutPartitionPrefix(readUpdate) instanceof OnDiskDeletionAwareTrie);

        for (String schemaChange : schemaChanges)
            alterTable(schemaChange);
        assertMemtableHasCurrentColumns();

        apply.accept(trieUpdate);
        apply.accept(btreeUpdate);
        apply.accept(readUpdate);
    }

    private static TriePartitionUpdate writeAndRead(TriePartitionUpdate update, TableMetadata metadata) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TriePartitionUpdateSerializer.serialize(update, out, MessagingService.VERSION_DS_21);
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                return TriePartitionUpdateSerializer.deserialize(in, MessagingService.VERSION_DS_21, DeserializationHelper.Flag.FROM_REMOTE, metadata);
            }
        }
    }

    private static PartitionUpdate build(TableMetadata metadata, int key, Consumer<PartitionUpdate.SimpleBuilder> content)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, key);
        builder.timestamp(2000).nowInSec(1500);
        content.accept(builder);
        return builder.build();
    }

    /** The memtable the updates go to was created with the current schema. */
    private void assertMemtableHasCurrentColumns()
    {
        Memtable memtable = getCurrentColumnFamilyStore().getTracker().getView().getCurrentMemtable();
        assertTrue(memtable instanceof TrieMemtable);
        assertFalse(memtable.shouldSwitch(ColumnFamilyStore.FlushReason.SCHEMA_CHANGE));
    }

    private void assertRowsOfEachPartition(String query, Object[]... rows) throws Throwable
    {
        beforeAndAfterFlush(() -> {
            for (int key = 0; key < 3; ++key)
                assertRows(execute(query, key), rows);
        });
    }
}
