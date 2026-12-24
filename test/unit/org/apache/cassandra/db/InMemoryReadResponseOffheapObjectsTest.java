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
package org.apache.cassandra.db;

import java.util.List;

import com.google.common.collect.ImmutableList;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.metrics.ReadResponseMetrics;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.memory.NativePool;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Local read responses kept in memory, read from each memtable implementation and from sstables, with memtables that
 * allocate off heap ({@code offheap_objects}), so that a response that outlives the memtable memory shows.
 */
@RunWith(Parameterized.class)
public class InMemoryReadResponseOffheapObjectsTest extends CQLTester
{
    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static List<Object> parameters()
    {
        return ImmutableList.of("skiplist", "trie_stage1", "trie_stage2", "trie_stage3", "trie");
    }

    // Hides CQLTester.setUpClass, so that the allocation type is set before the server and its memtable pool start.
    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.daemonInitialization();
        DatabaseDescriptor.getRawConfig().memtable_allocation_type = Config.MemtableAllocationType.offheap_objects;
        CQLTester.setUpClass();
        assertTrue(AbstractAllocatorMemtable.MEMORY_POOL instanceof NativePool);
    }

    @Test
    public void testResponseOutlivesMemtableAndSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s text static, v text, m map<int, text>, PRIMARY KEY (k, c)) " +
                    "WITH memtable = '" + memtable + "'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        disableCompaction();

        for (int c = 0; c < 5; c++)
            execute("INSERT INTO %s (k, c, s, v, m) VALUES (1, ?, 'static', ?, {1: 'a', 2: 'b'})", c, "sstable" + c);
        flush();

        // Values too long to be embedded in a trie cell, and empty values.
        for (int c = 3; c < 8; c++)
            execute("INSERT INTO %s (k, c, v, m) VALUES (1, ?, ?, {3: 'c', 5: ''})", c, "a memtable value stored outside the trie cell " + c);
        execute("UPDATE %s SET s = 'static2', m = m + {4: 'd'} WHERE k = 1 AND c = 6");
        execute("DELETE FROM %s WHERE k = 1 AND c > 0 AND c < 3");
        execute("DELETE FROM %s WHERE k = 1 AND c = 5");
        execute("DELETE m FROM %s WHERE k = 1 AND c = 7");

        assertRows(execute("SELECT v, m FROM %s WHERE k = 1 AND c = 4"),
                   row("a memtable value stored outside the trie cell 4", map(3, "c", 5, "")));

        ReadCommand command = Util.cmd(cfs, 1).build();
        ReadResponse response = localResponse(command, true);
        ReadResponse serialized = localResponse(command, false);
        assertTrue(response.inMemoryUnfilteredCount() > 0);
        assertSameContent(command, serialized, response);

        AbstractAllocatorMemtable flushed = (AbstractAllocatorMemtable) cfs.getCurrentMemtable();
        // Hold the read order so that the flushed memtable is overwritten before it is discarded.
        try (OpOrder.Group group = cfs.readOrdering.start())
        {
            flush();
            flushed.overwriteAllData();
        }
        compact();

        assertSameContent(command, serialized, response);
    }

    @Test
    public void testCqlReadKeepsLocalResponseInMemory() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c)) WITH memtable = '" + memtable + "'");
        for (int c = 0; c < 3; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (1, ?, ?)", c, "v" + c);

        long inMemoryResponses = ReadResponseMetrics.inMemoryResponses.getCount();
        assertRowsNet(executeNet("SELECT c, v FROM %s WHERE k = 1"), row(0, "v0"), row(1, "v1"), row(2, "v2"));
        assertTrue(ReadResponseMetrics.inMemoryResponses.getCount() > inMemoryResponses);
    }

    private static ReadResponse localResponse(ReadCommand command, boolean inMemory)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            return inMemory ? command.createLocalObjectResponse(iterator, controller.getRepairedDataInfo(), false)
                            : command.createResponse(iterator, controller.getRepairedDataInfo());
        }
    }

    private static void assertSameContent(ReadCommand command, ReadResponse expected, ReadResponse actual)
    {
        DecoratedKey key = ((SinglePartitionReadCommand) command).partitionKey();
        assertEquals(expected.toDebugString(command, key) + "\n" + actual.toDebugString(command, key),
                     expected.digest(command), actual.digest(command));
    }
}
