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
import java.util.function.Consumer;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.BeforeClass;
import org.junit.Test;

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

import static org.junit.Assert.assertFalse;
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
public class TrieMemtableSchemaChangeTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        // For the writes made through the coordinator, which needs the node up as a replica.
        requireNetworkWithoutDriver();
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
