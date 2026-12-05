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

package org.apache.cassandra.index.sasi;

import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertEquals;

@RunWith(BMUnitRunner.class)
public class SASIBytemanTest extends CQLTester
{
    private static volatile ColumnFamilyStore tableToFlush;
    private static volatile String queryDuringSwitch;
    private static volatile int rowsDuringSwitch;

    @Test
    @BMRule(name = "Flush the table when its memtable index is searched",
            targetClass = "org.apache.cassandra.index.sasi.conf.ColumnIndex",
            targetMethod = "searchMemtable",
            action = "org.apache.cassandra.index.sasi.SASIBytemanTest.flushOnce()")
    public void testFlushDuringRead() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'org.apache.cassandra.index.sasi.SASIIndex'");
        execute("INSERT INTO %s (pk, v) VALUES (0, 1)");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        tableToFlush = cfs;
        assertRows(execute("SELECT pk FROM %s WHERE v = 1"), row(0));
        assertEquals(1, cfs.getLiveSSTables().size());
    }

    @Test
    @BMRule(name = "Query the table while its memtable index is switched",
            targetClass = "org.apache.cassandra.index.sasi.conf.ColumnIndex",
            targetMethod = "switchMemtable",
            targetLocation = "AT INVOKE java.util.concurrent.ConcurrentMap.putIfAbsent",
            action = "org.apache.cassandra.index.sasi.SASIBytemanTest.queryOnce()")
    public void testReadDuringMemtableSwitch() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'org.apache.cassandra.index.sasi.SASIIndex'");
        execute("INSERT INTO %s (pk, v) VALUES (0, 1)");

        rowsDuringSwitch = -1;
        queryDuringSwitch = formatQuery("SELECT pk FROM %s WHERE v = 1");
        flush();
        assertEquals(1, rowsDuringSwitch);
    }

    public static void flushOnce()
    {
        ColumnFamilyStore cfs = tableToFlush;
        tableToFlush = null;
        if (cfs != null)
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
    }

    public static void queryOnce()
    {
        String query = queryDuringSwitch;
        queryDuringSwitch = null;
        if (query != null)
            rowsDuringSwitch = QueryProcessor.executeInternal(query).size();
    }
}
