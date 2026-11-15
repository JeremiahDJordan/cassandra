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

package org.apache.cassandra.db.compaction;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Future;
import java.util.function.Predicate;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Compaction and reads of a collection column dropped and re-added with a type that this version considers unrelated
 * to the original one, {@code map<int, frozen<map<int, text>>>} then {@code map<int, frozen<map<blob, text>>>}, which
 * earlier releases allowed. This version's {@code ALTER TABLE} rejects that re-add, so the tests apply it directly to
 * the schema. The values of the re-added column are not valid for the original type, so a compaction that stores them
 * under that type loses them to {@code scrub}.
 * <p>
 * Each test runs with cursor and iterator compaction, and with the sstables kept open from before the schema changes
 * or reopened after them, as after a restart.
 */
@RunWith(Parameterized.class)
public class CompactionDroppedColumnVersionsTest extends CQLTester
{
    private static final ColumnIdentifier COLUMN_C = ColumnIdentifier.getInterned("c", false);
    private static final AbstractType<?> OLD_TYPE = mapOfFrozenMaps(Int32Type.instance);
    private static final AbstractType<?> NEW_TYPE = mapOfFrozenMaps(BytesType.instance);
    // Cells of the re-added column whose values are not valid for OLD_TYPE (see newTypeValues for what they read as).
    private static final String NEW_TYPE_CELLS = "c[1] = {0x01: 'x'}, c[2] = {0x0203: 'y'}, c[3] = {0x04: 'z'}";

    @Parameterized.Parameter(0)
    public boolean useCursors;

    @Parameterized.Parameter(1)
    public boolean reopenSSTables;

    private WithProperties properties;

    @Parameterized.Parameters(name = "cursors={0}, reopen={1}")
    public static Collection<Object[]> parameters()
    {
        return Arrays.asList(new Object[][]{ { true, false }, { true, true }, { false, false }, { false, true } });
    }

    @Before
    public void setCompactionPath()
    {
        properties = new WithProperties().set(ALLOW_CURSOR_COMPACTION, useCursors);
    }

    @After
    public void resetCompactionPath()
    {
        properties.close();
    }

    /**
     * {@code ALTER TYPE ... ADD} twice on the type of a live column, with the sstables kept open from before the
     * changes. The sstables written before them are compacted together first, so they end up with the highest id, and
     * their header still has the earliest type; no sstable has the current type. The final compaction must store the
     * column under the current type, from the schema, as the newest values have the first added field.
     */
    @Test
    public void testAlterTypeAddTwiceOnLiveColumn() throws Throwable
    {
        for (boolean frozen : new boolean[]{ false, true })
        {
            String type = createTableWithUserTypeColumn(frozen);
            execute("ALTER TYPE " + KEYSPACE + '.' + type + " ADD x text");
            execute("INSERT INTO %s (pk, ck, v, c) VALUES (2, 1, 2, {a: 5, b: 6, x: 'new'})");
            execute("INSERT INTO %s (pk, ck, v, c) VALUES (1, 1, 2, {a: 7, b: 8, x: 'newer'})");
            flush();
            execute("ALTER TYPE " + KEYSPACE + '.' + type + " ADD y text");
            checkUserTypeColumnAfterCompaction();
        }
    }

    /**
     * A regular column is dropped, and a clustering column is then renamed to its name, which earlier versions of
     * {@code ALTER TABLE} allowed. The sstables that have the dropped column must still open and compact, with the
     * dropped column among the regular columns of the output header, and the clustering column kept out of them.
     */
    @Test
    public void testClusteringColumnRenamedToDroppedColumnName() throws Throwable
    {
        for (AbstractType<?> type : Arrays.asList(Int32Type.instance, UTF8Type.instance))
        {
            createTable("CREATE TABLE %s (pk int, ck int, v int, w int, c " + type.asCQL3Type() +
                        ", PRIMARY KEY (pk, ck))");
            disableCompaction();
            String value = type == Int32Type.instance ? "7" : "'a'";
            execute("INSERT INTO %s (pk, ck, v, w, c) VALUES (1, 1, 1, 10, " + value + ')');
            execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 1)");
            flush();
            execute("INSERT INTO %s (pk, ck, v, w, c) VALUES (1, 2, 1, 20, " + value + ')');
            execute("INSERT INTO %s (pk, ck, w) VALUES (3, 1, 30)");
            flush();
            execute("ALTER TABLE %s DROP c");
            SchemaTestUtil.announceTableUpdate(currentTableMetadata().unbuild()
                                                                     .renamePrimaryKeyColumn(ColumnIdentifier.getInterned("ck", false),
                                                                                             ColumnIdentifier.getInterned("c", false))
                                                                     .build());
            maybeReopenSSTables();

            Object[][] expected = { row(1, 1, 1, 10), row(1, 2, 1, 20), row(2, 1, 1, null), row(3, 1, null, 30) };
            assertRowsIgnoringOrder(execute("SELECT pk, c, v, w FROM %s"), expected);
            compactAll();
            assertTypeOfCInAllSSTables(type);
            assertRowsIgnoringOrder(execute("SELECT pk, c, v, w FROM %s"), expected);
            maybeReopenSSTables();
            assertRowsIgnoringOrder(execute("SELECT pk, c, v, w FROM %s"), expected);
        }
    }

    /**
     * The column is dropped, re-added with an unrelated type, written to, and dropped again, with the second drop older
     * than that write: as for a write that reached a replica before the drop did, or that has a client-supplied
     * timestamp. Those cells are not dropped.
     * <p>
     * The sstables of the original column are rewritten on their own first, as by {@code upgradesstables}, so they end
     * up with the highest ids and keep the original type. The final compaction must still store the surviving cells
     * under the type the column was last dropped with.
     */
    @Test
    public void testSurvivingDataKeepsTypeOfLastDrop() throws Throwable
    {
        createTableWithUnrelatedColumnVersions();
        long writeTimestamp = FBUtilities.timestampMicros();
        execute("UPDATE %s USING TIMESTAMP " + writeTimestamp +
                " SET v = 2, " + NEW_TYPE_CELLS + " WHERE pk = 1 AND ck = 1");
        flush();
        execute("ALTER TABLE %s DROP c USING TIMESTAMP " + (writeTimestamp - 1));
        maybeReopenSSTables();

        rewriteEachAlone(sstable -> typeOfC(sstable).equals(OLD_TYPE));
        assertEquals(OLD_TYPE, typeOfC(newestSSTable()));
        compactAll();
        assertTypeOfCInAllSSTables(NEW_TYPE);
        assertRowsSurviveScrub();

        execute("ALTER TABLE %s ADD c " + NEW_TYPE.asCQL3Type());
        assertRows(execute("SELECT pk, ck, v, c FROM %s"),
                   row(1, 1, 2, newTypeValues()),
                   row(1, 2, 1, null));
    }

    /**
     * As above, with an {@code ascii} column dropped and re-added as {@code text}, a cell that is not valid
     * {@code ascii}, and the column dropped, re-added as {@code blob} and dropped again, both drops older than that
     * cell. The final compaction must store the column as {@code blob}, not {@code ascii}.
     */
    @Test
    public void testDroppedColumnReAddedTwice() throws Throwable
    {
        checkDroppedColumnReAddedTwice("", "%s", new String[]{ "'a'", "'b'", "'\u00e9'", "'\u00e9\u00e8'" },
                                       bytes(0xc3, 0xa9, 0xc3, 0xa8), null, bytes(0xc3, 0xa9));
    }

    /**
     * The column is dropped, re-added with an unrelated type, written to, and dropped again, so that none of its data
     * survives. Compaction must neither fail nor bring any of that data back.
     */
    @Test
    public void testDroppedColumnWithUnrelatedVersions() throws Throwable
    {
        createTableWithUnrelatedColumnVersions();
        execute("UPDATE %s SET v = 2, " + NEW_TYPE_CELLS + " WHERE pk = 1 AND ck = 1");
        flush();
        execute("ALTER TABLE %s DROP c");
        maybeReopenSSTables();

        assertRows(execute("SELECT * FROM %s"), row(1, 1, 2), row(1, 2, 1));
        compactAll();
        assertTypeOfCInAllSSTables(NEW_TYPE);
        assertRowsSurviveScrub();

        // Re-adding the column with the type it was last dropped with is legal here: none of the dropped data returns.
        execute("ALTER TABLE %s ADD c " + NEW_TYPE.asCQL3Type());
        assertRows(execute("SELECT pk, ck, v, c FROM %s"), row(1, 1, 2, null), row(1, 2, 1, null));
    }

    /**
     * As above, but the second drop is older than the writes to the re-added column, as for writes that reached a
     * replica before the drop did, or that have a client-supplied timestamp. Those cells are not dropped; compaction
     * must keep them under the type of the last drop, which is the type they were written with, and still discard
     * the data of the original column.
     */
    @Test
    public void testDroppedColumnWithDataWrittenAfterDrop() throws Throwable
    {
        createTableWithUnrelatedColumnVersions();
        long writeTimestamp = FBUtilities.timestampMicros();
        execute("UPDATE %s USING TIMESTAMP " + writeTimestamp +
                " SET v = 2, " + NEW_TYPE_CELLS + " WHERE pk = 1 AND ck = 1");
        flush();
        execute("ALTER TABLE %s DROP c USING TIMESTAMP " + (writeTimestamp - 1));
        maybeReopenSSTables();

        assertRows(execute("SELECT pk, ck, v FROM %s"), row(1, 1, 2), row(1, 2, 1));
        compactAll();
        assertTypeOfCInAllSSTables(NEW_TYPE);
        assertRowsSurviveScrub();

        // The surviving cells come back when the column is re-added, and the cells from before the drops do not.
        execute("ALTER TABLE %s ADD c " + NEW_TYPE.asCQL3Type());
        assertRows(execute("SELECT pk, ck, v, c FROM %s"),
                   row(1, 1, 2, newTypeValues()),
                   row(1, 2, 1, null));
    }

    /**
     * Creates column {@code c} of type {@code typeFormat} applied to {@code ascii}, with {@code otherColumns}, and
     * writes {@code values[0]} and {@code values[1]} to it, in rows (1, 1) and (1, 2) of two sstables. Then drops it,
     * re-adds it with {@code text}, writes {@code values[2]} and {@code values[3]}, in rows (2, 1) and (1, 1) of a
     * third sstable, and drops it, re-adds it with {@code blob} and drops it again, both drops older than those two
     * writes. Rewrites the sstables of the {@code ascii} type alone, so that they have the highest ids, compacts all
     * the sstables, and checks {@code scrub}, the {@code blob} type in the header, and, once the column is re-added
     * with {@code blob}, its values in rows (1, 1), (1, 2) and (2, 1).
     */
    private void checkDroppedColumnReAddedTwice(String otherColumns, String typeFormat, String[] values,
                                                Object... expected) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, " + otherColumns + "c " +
                    String.format(typeFormat, "ascii") + ", PRIMARY KEY (pk, ck))");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, v, c) VALUES (1, 1, 1, " + values[0] + ')');
        flush();
        execute("INSERT INTO %s (pk, ck, v, c) VALUES (1, 2, 1, " + values[1] + ')');
        flush();
        execute("ALTER TABLE %s DROP c");
        execute("ALTER TABLE %s ADD c " + String.format(typeFormat, "text"));
        long writeTimestamp = FBUtilities.timestampMicros();
        String using = ") USING TIMESTAMP " + writeTimestamp;
        execute("INSERT INTO %s (pk, ck, v, c) VALUES (2, 1, 2, " + values[2] + using);
        execute("INSERT INTO %s (pk, ck, v, c) VALUES (1, 1, 2, " + values[3] + using);
        flush();
        execute("ALTER TABLE %s DROP c USING TIMESTAMP " + (writeTimestamp - 2));
        execute("ALTER TABLE %s ADD c " + String.format(typeFormat, "blob"));
        execute("ALTER TABLE %s DROP c USING TIMESTAMP " + (writeTimestamp - 1));
        AbstractType<?> typeOfDrop = currentTableMetadata().getDroppedColumn(COLUMN_C.bytes).type;
        String originalType = String.format(typeFormat.replace(" static", ""), "ascii");
        maybeReopenSSTables();

        rewriteEachAlone(sstable -> typeOfC(sstable).asCQL3Type().toString().equals(originalType));
        assertEquals(originalType, typeOfC(newestSSTable()).asCQL3Type().toString());
        compactAll();
        assertRowsSurviveScrub(row(1, 1, 2), row(1, 2, 1), row(2, 1, 2));
        assertTypeOfCInAllSSTables(typeOfDrop);
        assertEquals(String.format(typeFormat.replace(" static", ""), "blob"), typeOfDrop.asCQL3Type().toString());

        execute("ALTER TABLE %s ADD c " + String.format(typeFormat, "blob"));
        assertRows(execute("SELECT pk, ck, v, c FROM %s"),
                   row(1, 1, 2, expected[0]),
                   row(1, 2, 1, expected[1]),
                   row(2, 1, 2, expected[2]));
    }

    /**
     * Creates the table with column {@code c} of a user type with fields {@code a} and {@code b}, frozen or not, and
     * writes two rows to it, in two sstables.
     *
     * @return the name of the user type
     */
    private String createTableWithUserTypeColumn(boolean frozen)
    {
        String type = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (pk int, ck int, v int, c " + (frozen ? "frozen<" + type + '>' : type) +
                    ", PRIMARY KEY (pk, ck))");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, v, c) VALUES (1, 1, 1, {a: 1, b: 2})");
        flush();
        execute("INSERT INTO %s (pk, ck, v, c) VALUES (1, 2, 1, {a: 3, b: 4})");
        flush();
        return type;
    }

    /**
     * For a table made by {@link #createTableWithUserTypeColumn} whose type got the field {@code x} (and maybe more),
     * then three more rows: compacts the sstables with the original type, then all of them, and checks the type of
     * {@code c}, the rows and {@code scrub}.
     */
    private void checkUserTypeColumnAfterCompaction() throws Throwable
    {
        maybeReopenSSTables();
        compactOnly(sstable -> typeOfC(sstable).subTypes().size() == 2);
        compactAll();
        assertTypeOfCInAllSSTables(currentTableMetadata().getColumn(COLUMN_C).type);
        String query = "SELECT pk, ck, v, c.a, c.b, c.x FROM %s";
        Object[][] expected = { row(1, 1, 2, 7, 8, "newer"), row(1, 2, 1, 3, 4, null), row(2, 1, 2, 5, 6, "new") };
        assertRows(execute(query), expected);
        assertEquals(CompactionManager.AllSSTableOpStatus.SUCCESSFUL,
                     getCurrentColumnFamilyStore().scrub(true, IScrubber.options().checkData().build(), 1));
        assertRows(execute(query), expected);
    }

    /**
     * Creates the table with column {@code c} of {@link #OLD_TYPE} and writes two rows to it, in two sstables. Then
     * drops the column and re-adds it as {@link #NEW_TYPE}, as earlier releases allowed.
     */
    private void createTableWithUnrelatedColumnVersions() throws Throwable
    {
        createTableWithUnrelatedColumnVersions("");
    }

    /**
     * As {@link #createTableWithUnrelatedColumnVersions()}, with {@code writeOptions}, such as a timestamp, for the
     * writes.
     */
    private void createTableWithUnrelatedColumnVersions(String writeOptions) throws Throwable
    {
        assertFalse(NEW_TYPE.isValueCompatibleWith(OLD_TYPE));
        assertFalse(OLD_TYPE.isValueCompatibleWith(NEW_TYPE));

        createTable("CREATE TABLE %s (pk int, ck int, v int, c " + OLD_TYPE.asCQL3Type() +
                    ", PRIMARY KEY (pk, ck))");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, v, c) VALUES (1, 1, 1, {1: {1: 'a'}, 2: {2: 'b'}})" + writeOptions);
        flush();
        execute("INSERT INTO %s (pk, ck, v, c) VALUES (1, 2, 1, {1: {1: 'a'}, 3: {3: 'c'}})" + writeOptions);
        flush();
        execute("ALTER TABLE %s DROP c");
        assertInvalidMessage("incompatible with previously dropped column 'c'",
                             "ALTER TABLE %s ADD c " + NEW_TYPE.asCQL3Type());
        SchemaTestUtil.announceTableUpdate(currentTableMetadata().unbuild().addRegularColumn("c", NEW_TYPE).build());
    }

    private void maybeReopenSSTables()
    {
        if (reopenSSTables)
            reopenSSTables();
    }

    private void reopenSSTables()
    {
        // The obsolete inputs of a compaction are deleted asynchronously; loadNewSSTables must not find them.
        LifecycleTransaction.waitForDeletions();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        int count = cfs.getLiveSSTables().size();
        cfs.clearUnsafe();
        cfs.loadNewSSTables();
        assertEquals(count, cfs.getLiveSSTables().size());
    }

    private static AbstractType<?> typeOfC(SSTableReader sstable)
    {
        for (ColumnMetadata column : sstable.header.columns())
        {
            if (column.name.toString().equals("c"))
                return sstable.header.getType(column);
        }
        throw new AssertionError("No column c in " + sstable);
    }

    private void assertTypeOfCInAllSSTables(AbstractType<?> expected)
    {
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            assertEquals("Type of c in " + sstable, expected, typeOfC(sstable));
    }

    /**
     * Compacts the sstables that match {@code predicate}, of which there must be at least one, into one sstable, and
     * checks that compaction took the path that the test is for.
     */
    private void compactOnly(Predicate<SSTableReader> predicate) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Collection<Descriptor> descriptors = new ArrayList<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            if (predicate.test(sstable))
                descriptors.add(sstable.descriptor);
        }
        assertFalse(descriptors.isEmpty());
        int expected = cfs.getLiveSSTables().size() - descriptors.size() + 1;
        withCompactionPathCheck(() -> {
            Future<?> future = CompactionManager.instance.submitUserDefined(cfs, descriptors, CompactionManager.NO_GC);
            FBUtilities.waitOnFuture(future);
        });
        assertEquals(expected, cfs.getLiveSSTables().size());
    }

    /**
     * Compacts each sstable that matches {@code predicate}, of which there must be at least one, on its own, as
     * {@code upgradesstables} or a single-sstable tombstone compaction does. It then has a higher id than the other
     * sstables, and keeps its header: a compaction of one sstable writes the columns of its header as they are.
     */
    private void rewriteEachAlone(Predicate<SSTableReader> predicate) throws Throwable
    {
        List<SSTableReader> matching = new ArrayList<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            if (predicate.test(sstable))
                matching.add(sstable);
        }
        assertFalse(matching.isEmpty());
        for (SSTableReader sstable : matching)
            compactOnly(candidate -> candidate == sstable);
    }

    private SSTableReader newestSSTable()
    {
        return Collections.max(getCurrentColumnFamilyStore().getLiveSSTables(), CompactionSSTable.idComparator);
    }

    /**
     * Compacts all the sstables, of which there must be several, into one, and checks that compaction took the path
     * that the test is for.
     */
    private void compactAll() throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertTrue(cfs.getLiveSSTables().size() > 1);
        withCompactionPathCheck(this::compact);
        assertEquals(1, cfs.getLiveSSTables().size());
    }

    /**
     * Runs {@code compaction} and checks that it took the path that the test is for.
     */
    private void withCompactionPathCheck(Runnable compaction) throws Throwable
    {
        withLogAppender(CompactionTask.class, appender -> {
            compaction.run();
            String path = useCursors ? " by cursors" : " by iterators";
            assertTrue("Compaction did not run" + path,
                       appender.list.stream().anyMatch(event -> event.getFormattedMessage().contains(path)));
        });
    }

    /**
     * Checks that {@code scrub}, validating the data, keeps both rows: it discards a partition that has data invalid
     * for the type that its sstable's header gives.
     */
    private void assertRowsSurviveScrub() throws Throwable
    {
        assertRowsSurviveScrub(row(1, 1, 2), row(1, 2, 1));
    }

    /**
     * Checks that {@code scrub}, validating the data, keeps the {@code expected} rows, as {@code (pk, ck, v)}.
     */
    private void assertRowsSurviveScrub(Object[]... expected) throws Throwable
    {
        assertRows(execute("SELECT pk, ck, v FROM %s"), expected);
        getCurrentColumnFamilyStore().scrub(true, IScrubber.options().checkData().build(), 1);
        assertRows(execute("SELECT pk, ck, v FROM %s"), expected);
    }

    private Object newTypeValues()
    {
        return map(1, map(bytes(0x01), "x"), 2, map(bytes(0x02, 0x03), "y"), 3, map(bytes(0x04), "z"));
    }

    private static AbstractType<?> mapOfFrozenMaps(AbstractType<?> innerKeys)
    {
        return MapType.getInstance(Int32Type.instance, MapType.getInstance(innerKeys, UTF8Type.instance, false), true);
    }

    private static ByteBuffer bytes(int... values)
    {
        ByteBuffer buffer = ByteBuffer.allocate(values.length);
        for (int value : values)
            buffer.put((byte) value);
        buffer.flip();
        return buffer;
    }
}
