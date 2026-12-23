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

import java.util.Arrays;
import java.util.Collection;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.memory.NativePool;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Rows read from a memtable with offheap_objects must not refer to its memory, which is freed after the flush.
 */
@RunWith(Parameterized.class)
public class MemtableRowsOnHeapTest extends CQLTester
{
    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object> parameters()
    {
        return Arrays.asList("skiplist", "trie", "trie_stage1", "trie_stage2", "trie_stage3");
    }

    // Overrides CQLTester.setUpClass to run before it
    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.daemonInitialization();
        DatabaseDescriptor.getRawConfig().memtable_allocation_type = Config.MemtableAllocationType.offheap_objects;
        CQLTester.prepareServer();
        assertTrue(AbstractAllocatorMemtable.MEMORY_POOL instanceof NativePool);
    }

    @Test
    public void testRow()
    {
        createTable();
        execute("INSERT INTO %s (pk, c, v) VALUES (0, 1, 2)");

        assertRowOnHeap(false);
    }

    @Test
    public void testRowWithDeletion()
    {
        createTable();
        execute("DELETE FROM %s USING TIMESTAMP 1 WHERE pk = 0 AND c = 1");
        execute("INSERT INTO %s (pk, c, v) VALUES (0, 1, 2) USING TIMESTAMP 2");

        assertRowOnHeap(true);
    }

    @Test
    public void testStaticRow()
    {
        createTable();
        execute("INSERT INTO %s (pk, s) VALUES (0, 2)");

        Partition partition = partition();
        assertCellOnHeap(partition.staticRow(), "s");
        try (UnfilteredRowIterator iterator = partition.unfilteredIterator())
        {
            assertCellOnHeap(iterator.staticRow(), "s");
        }
    }

    private void createTable()
    {
        createTable("CREATE TABLE %s (pk int, c int, s int static, v int, PRIMARY KEY (pk, c)) " +
                    "WITH memtable = '" + memtable + '\'');
    }

    private Partition partition()
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        return cfs.getCurrentMemtable().getPartition(cfs.decorateKey(ByteBufferUtil.bytes(0)));
    }

    private void assertRowOnHeap(boolean hasDeletion)
    {
        Partition partition = partition();
        assertRowOnHeap(partition.getRow(Clustering.make(ByteBufferUtil.bytes(1))), hasDeletion);
        assertRowOnHeap(partition.rowIterator().next(), hasDeletion);
        try (UnfilteredRowIterator iterator = partition.unfilteredIterator())
        {
            assertRowOnHeap((Row) iterator.next(), hasDeletion);
        }
    }

    private void assertRowOnHeap(Row row, boolean hasDeletion)
    {
        assertEquals(hasDeletion, !row.deletion().isLive());
        assertEquals(1, Int32Type.instance.compose(row.clustering().bufferAt(0)).intValue());
        assertFalse(row.clustering().bufferAt(0).isDirect());
        assertCellOnHeap(row, "v");
    }

    private void assertCellOnHeap(Row row, String column)
    {
        Cell<?> cell = row.getCell(getCurrentColumnFamilyStore().metadata().getColumn(ByteBufferUtil.bytes(column)));
        assertEquals(2, Int32Type.instance.compose(cell.buffer()).intValue());
        assertFalse(cell.buffer().isDirect());
    }
}
