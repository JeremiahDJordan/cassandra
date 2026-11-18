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

import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;

import static org.junit.Assert.assertEquals;

/**
 * A filter with a disjunction of static and other columns returns a partition whose static row doesn't satisfy it on
 * its own only from its first live row, after many deleted rows or range tombstones, with and without indexes, from
 * memtables and SSTables.
 */
public class StaticDisjunctionHeldDeletionsTest extends SAITester
{
    private static final int DELETIONS = 2000;

    @Test
    public void testWithoutIndexes() throws Throwable
    {
        test(false);
    }

    @Test
    public void testWithIndexes() throws Throwable
    {
        test(true);
    }

    private void test(boolean indexed) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, r set<int>, st int static, PRIMARY KEY (pk, ck))");
        if (indexed)
            for (String column : new String[]{ "ck", "v", "r", "st" })
                createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex'");
        disableCompaction();
        // 1: deleted rows before the live match; 2: range tombstones before it; both with a static row that doesn't match
        execute("INSERT INTO %s (pk, st) VALUES (1, 0)");
        execute("INSERT INTO %s (pk, st) VALUES (2, 0)");
        for (int i = 0; i < DELETIONS; i++)
        {
            execute("DELETE FROM %s WHERE pk = 1 AND ck = ?", i);
            execute("DELETE FROM %s WHERE pk = 2 AND ck >= ? AND ck < ?", 2 * i, 2 * i + 1);
        }
        for (int pk = 1; pk <= 2; pk++)
            execute("INSERT INTO %s (pk, ck, v, r) VALUES (?, ?, 1, {1})", pk, 2 * DELETIONS + 1);

        String[] queries = { "SELECT pk, ck FROM %s WHERE pk = 1 AND (st = 5 OR ck >= 0) ALLOW FILTERING",
                             "SELECT pk, ck FROM %s WHERE pk = 1 AND (st = 5 OR r NOT CONTAINS 3) ALLOW FILTERING",
                             "SELECT pk, ck FROM %s WHERE pk = 2 AND (st = 5 OR v = 1) ALLOW FILTERING",
                             "SELECT pk, ck FROM %s WHERE st = 5 OR v = 1 ALLOW FILTERING" };
        for (String source : new String[]{ "memtable", "sstable" })
        {
            if (source.equals("sstable"))
                flush();
            for (String query : queries)
                assertEquals(source + ": " + query, query.contains("pk =") ? 1 : 2, execute(query).size());
        }
    }
}
