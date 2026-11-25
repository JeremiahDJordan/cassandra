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
package org.apache.cassandra.index.sai.cql;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.utils.memory.NativePool;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Ordering an sstable index's rows by the keys of the matching rows, which include the keys a skiplist memtable's
 * indexes got from updates of its rows: with the memtables allocating off heap, those keys hold the memtable's
 * NativeClustering.
 */
public class OrderByUpdatedRowsOffheapObjectsTest extends SAITester
{
    private static final String FILTER_THEN_SORT = " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}";

    // Hides SAITester.setUpClass, so that the allocation type is set before the server and its memtable pool start.
    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.daemonInitialization();
        DatabaseDescriptor.getRawConfig().memtable_allocation_type = Config.MemtableAllocationType.offheap_objects;
        SAITester.setUpClass();
        assertTrue(AbstractAllocatorMemtable.MEMORY_POOL instanceof NativePool);
    }

    @Before
    public void createData()
    {
        createTable("CREATE TABLE %s (pk int, ck int, x int, y int, t text, PRIMARY KEY (pk, ck)) WITH memtable = 'skiplist'");
        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(y) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        disableCompaction();
        for (int pk = 0; pk < 10; pk++)
            execute("INSERT INTO %s (pk, ck, x, y, t) VALUES (?, 0, 1, ?, 'apple')", pk, pk);
        flush();
        for (int pk = 0; pk < 10; pk++)
        {
            execute("INSERT INTO %s (pk, ck) VALUES (?, 1)", pk);
            execute("UPDATE %s SET x = 1, y = ?, t = 'apple pie' WHERE pk = ? AND ck = 1", 100 + pk, pk);
        }
    }

    @Test
    public void testOrderBy()
    {
        assertRows(execute("SELECT pk, ck FROM %s WHERE x = 1 ORDER BY y LIMIT 3" + FILTER_THEN_SORT),
                   row(0, 0), row(1, 0), row(2, 0));
    }

    @Test
    public void testOrderByBM25()
    {
        assertEquals(3, execute("SELECT pk FROM %s WHERE x = 1 ORDER BY t BM25 OF 'apple' LIMIT 3" + FILTER_THEN_SORT).size());
    }
}
