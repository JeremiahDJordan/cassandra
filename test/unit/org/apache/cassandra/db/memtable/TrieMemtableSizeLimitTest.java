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

import java.util.HashMap;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;

public class TrieMemtableSizeLimitTest extends CQLTester
{
    @BeforeClass
    public static void setUpClass()
    {
        // read once, when the first trie is created
        CassandraRelevantProperties.MEMTABLE_TRIE_SIZE_LIMIT.setInt(1);
        CQLTester.setUpClass();
    }

    @Test
    public void testFlushAtSizeLimit() throws Throwable
    {
        createTable("CREATE TABLE %s (k text PRIMARY KEY, v int) WITH memtable = 'trie'");
        for (int i = 0; i < 20000; i++)
            execute("INSERT INTO %s (k, v) VALUES (?, 0)", String.format("%0200d", i));
        assertFlushed(getCurrentColumnFamilyStore());
    }

    /**
     * The base table has a single row, so only the table of the index reaches the limit.
     */
    @Test
    public void testIndexTableIsFlushedWithBaseTable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<int, int>) WITH memtable = 'trie'");
        createIndex("CREATE INDEX ON %s (KEYS(m)) USING 'legacy_local_table'");
        for (int i = 0; i < 50; i++)
        {
            Map<Integer, Integer> map = new HashMap<>();
            for (int j = 0; j < 1000; j++)
                map.put(i * 1000 + j, j);
            execute("UPDATE %s SET m = m + ? WHERE k = 0", map);
        }
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertFlushed(cfs.indexManager.getAllIndexColumnFamilyStores().iterator().next());
        assertFlushed(cfs);
    }

    private static void assertFlushed(ColumnFamilyStore cfs)
    {
        Util.spinAssertEquals(true, () -> !cfs.getLiveSSTables().isEmpty(), 60);
    }
}
