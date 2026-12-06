/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.memtable;

import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Reads of a skip-list memtable partition see an update applied while they run either whole or not at all.
 */
@RunWith(BMUnitRunner.class)
public class SkipListMemtableBytemanTest extends CQLTester
{
    private static volatile Thread updatingThread;
    private static volatile String update;

    public static void applyUpdate()
    {
        String query = update;
        if (query == null || Thread.currentThread() != updatingThread)
            return;
        update = null;
        QueryProcessor.executeInternal(query);
    }

    @After
    public void clearUpdate()
    {
        update = null;
        updatingThread = null;
    }

    @Test
    @BMRule(name = "Update the partition after the static row is read",
            targetClass = "AbstractBTreePartition",
            targetMethod = "unfilteredIterator(org.apache.cassandra.db.filter.ColumnFilter, java.util.NavigableSet, boolean)",
            targetLocation = "AFTER INVOKE staticRow",
            action = "org.apache.cassandra.db.memtable.SkipListMemtableBytemanTest.applyUpdate()")
    public void testNamesRangeRead() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH memtable = {'class': 'SkipListMemtable'}");
        execute("INSERT INTO %s (k, c, s, v) VALUES (0, 0, 0, 0)");
        updateDuringRead("INSERT INTO %s (k, c, s, v) VALUES (0, 0, 1, 1)");

        UntypedResultSet.Row row = execute("SELECT s, v FROM %s WHERE c = 0 ALLOW FILTERING").one();
        assertNull(update);
        assertEquals("static and regular column of one update", row.getInt("s"), row.getInt("v"));
    }

    @Test
    @BMRule(name = "Update the partition after the static row is read",
            targetClass = "AbstractBTreePartition",
            targetMethod = "unfilteredIterator(org.apache.cassandra.db.filter.ColumnFilter, java.util.NavigableSet, boolean)",
            targetLocation = "AFTER INVOKE staticRow",
            action = "org.apache.cassandra.db.memtable.SkipListMemtableBytemanTest.applyUpdate()")
    public void testNamesRead() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH memtable = {'class': 'SkipListMemtable'}");
        execute("INSERT INTO %s (k, c, s, v) VALUES (0, 0, 0, 0)");
        updateDuringRead("INSERT INTO %s (k, c, s, v) VALUES (0, 0, 1, 1)");

        UntypedResultSet.Row row = execute("SELECT s, v FROM %s WHERE k = 0 AND c = 0").one();
        assertNull(update);
        assertEquals("static and regular column of one update", row.getInt("s"), row.getInt("v"));
    }

    @Test
    @BMRule(name = "Update the partition after the column filter is built",
            targetClass = "AbstractBTreePartition",
            targetMethod = "getRow",
            targetLocation = "AFTER INVOKE ColumnFilter.selection",
            action = "org.apache.cassandra.db.memtable.SkipListMemtableBytemanTest.applyUpdate()")
    public void testGetRow() throws Throwable
    {
        createTableWithRow();
        Partition partition = ((SkipListMemtable) getCurrentColumnFamilyStore().getCurrentMemtable()).getPartition(Util.dk(ByteBufferUtil.bytes(0)));
        updateDuringRead("INSERT INTO %s (k, c, a, b) VALUES (0, 0, 1, 1)");

        assertWholeUpdate(partition.getRow(getCurrentColumnFamilyStore().getComparator().make(0)));
    }

    @Test
    @BMRule(name = "Update the partition after the column filter is built",
            targetClass = "AbstractBTreePartition",
            targetMethod = "unfilteredIterator()",
            targetLocation = "AFTER INVOKE ColumnFilter.selection",
            action = "org.apache.cassandra.db.memtable.SkipListMemtableBytemanTest.applyUpdate()")
    public void testUnfilteredIterator() throws Throwable
    {
        createTableWithRow();
        Partition partition = ((SkipListMemtable) getCurrentColumnFamilyStore().getCurrentMemtable()).getPartition(Util.dk(ByteBufferUtil.bytes(0)));
        updateDuringRead("INSERT INTO %s (k, c, a, b) VALUES (0, 0, 1, 1)");

        try (UnfilteredRowIterator iterator = partition.unfilteredIterator())
        {
            Row row = (Row) iterator.next();
            assertWholeUpdate(row);
            assertTrue("iterator columns hold the row's columns", iterator.columns().regulars.containsAll(row.columns()));
        }
    }

    private void createTableWithRow() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH memtable = {'class': 'SkipListMemtable'}");
        execute("INSERT INTO %s (k, c, a) VALUES (0, 0, 0)");
    }

    private void updateDuringRead(String query)
    {
        updatingThread = Thread.currentThread();
        update = formatQuery(query);
    }

    /**
     * The update sets a = 1 and adds column b to the partition: b must be in the row if and only if a is 1.
     */
    private void assertWholeUpdate(Row row)
    {
        assertNull(update);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        ColumnMetadata a = cfs.metadata().getColumn(ByteBufferUtil.bytes("a"));
        ColumnMetadata b = cfs.metadata().getColumn(ByteBufferUtil.bytes("b"));
        assertEquals("b written with a = 1", Int32Type.instance.compose(row.getCell(a).buffer()) == 1, row.getCell(b) != null);
    }
}
