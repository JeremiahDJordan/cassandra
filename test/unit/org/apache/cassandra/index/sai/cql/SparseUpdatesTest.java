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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.index.sai.SAITester;

/**
 * Updates of single columns and deletions in a table with several indexes, of which most aren't concerned.
 */
public class SparseUpdatesTest extends SAITester
{
    private static final String[] FILTERS = { "a = %d", "a > %d", "b = 'b%d'", "c = %d", "s = %d", "l CONTAINS %d", "m CONTAINS %d",
                                              "m CONTAINS KEY 'k%d'", "m['k1'] = %d", "f = {%d}", "ck = %d", "a = %d AND c = 1", "b = 'b%d' AND l CONTAINS 1",
                                              // the index leaves out rows for these, and the others are read again
                                              "a != %d", "b != 'b%d'" };
    private static final int VALUES = 4;

    private final Random random = new Random(21);

    @Test
    public void testTrieMemtable() throws Throwable
    {
        testRandomUpdates("trie");
    }

    @Test
    public void testStagesOfTrieMemtable() throws Throwable
    {
        for (String memtable : new String[]{ "trie_stage1", "trie_stage2", "trie_stage3" })
            testRandomUpdates(memtable);
    }

    @Test
    public void testSkipListMemtable() throws Throwable
    {
        testRandomUpdates("skiplist");
    }

    private void testRandomUpdates(String memtable) throws Throwable
    {
        int rounds = 12;
        for (int round = 0; round < rounds; round++)
        {
            String columns = "CREATE TABLE %s (pk int, ck int, s int static, a int, b text, c int, l set<int>, m map<text, int>, f frozen<set<int>>, " +
                             "t text, v vector<float, 2>, pad int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + '\'';
            String unindexed = createTable(columns);
            String indexed = createTable(columns);
            disableCompaction();
            // without an index on a key column, an update of pad concerns none
            if (round % 2 == 0)
                createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
            for (String column : new String[]{ "s", "a", "b", "c", "l", "values(m)", "keys(m)", "entries(m)", "full(f)", "v" })
                createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

            boolean expires = round == rounds - 1;
            for (int step = 0; step < 4; step++)
            {
                for (int i = 0; i < 60; i++)
                {
                    String update = randomUpdate(expires ? 1 : 100000);
                    execute(update.replace("%s", KEYSPACE + '.' + unindexed));
                    execute(update.replace("%s", KEYSPACE + '.' + indexed));
                }
                if (expires)
                    Thread.sleep(1100);
                assertSameResults(unindexed, indexed);
                if (step % 2 == 1)
                {
                    flush(KEYSPACE, indexed);
                    assertSameResults(unindexed, indexed);
                }
            }
        }
    }

    private void assertSameResults(String unindexed, String indexed) throws Throwable
    {
        for (String filter : FILTERS)
        {
            for (int value = 0; value < VALUES; value++)
            {
                String query = "SELECT pk, ck FROM " + KEYSPACE + ".%s WHERE " + String.format(filter, value) + " ALLOW FILTERING";
                assertRowsIgnoringOrder(execute(String.format(query, indexed)), getRows(execute(String.format(query, unindexed))));
            }
        }

        List<Object[]> all = Arrays.asList(getRows(execute("SELECT pk, ck, a, t, v FROM " + KEYSPACE + '.' + unindexed)));
        List<Integer> ordered = new ArrayList<>();
        List<Object[]> withWord = new ArrayList<>();
        List<Object[]> withVector = new ArrayList<>();
        for (Object[] row : all)
        {
            if (row[2] != null)
                ordered.add((Integer) row[2]);
            if (row[3] != null && ((String) row[3]).contains("word1"))
                withWord.add(row(row[0], row[1]));
            if (row[4] != null)
                withVector.add(row(row[0], row[1]));
        }
        Collections.sort(ordered);
        assertRows(execute("SELECT a FROM " + KEYSPACE + '.' + indexed + " ORDER BY a LIMIT 1000"), ordered.stream().map(CQLTester::row).toArray(Object[][]::new));
        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM " + KEYSPACE + '.' + indexed + " WHERE t : 'word1'"), withWord.toArray(new Object[0][]));
        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM " + KEYSPACE + '.' + indexed + " ORDER BY v ANN OF [1, 1] LIMIT 1000"), withVector.toArray(new Object[0][]));
    }

    private int value()
    {
        return random.nextInt(VALUES);
    }

    /**
     * @return an update of few rows, with %s for the table, and a timestamp that can be older than those before
     */
    private String randomUpdate(int ttlSeconds)
    {
        int time = 1000 + random.nextInt(50);
        String timestamp = " USING TIMESTAMP " + time;
        String ttl = random.nextInt(8) == 0 ? " AND TTL " + ttlSeconds : "";
        String partition = " WHERE pk = " + value();
        String row = partition + " AND ck = " + value();
        switch (random.nextInt(21))
        {
            case 0: return "UPDATE %s" + timestamp + ttl + " SET a = " + value() + row;
            case 1: return "UPDATE %s" + timestamp + ttl + " SET b = 'b" + value() + '\'' + row;
            case 2: return "UPDATE %s" + timestamp + ttl + " SET c = " + value() + ", pad = 1" + row;
            case 3: return "UPDATE %s" + timestamp + ttl + " SET pad = " + value() + row;
            case 4: return "UPDATE %s" + timestamp + ttl + " SET s = " + value() + partition;
            case 5: return "UPDATE %s" + timestamp + ttl + " SET l = l + {" + value() + '}' + row;
            case 6: return "UPDATE %s" + timestamp + ttl + " SET l = {" + value() + '}' + row;
            case 7: return "UPDATE %s" + timestamp + ttl + " SET m['k" + value() + "'] = " + value() + row;
            case 8: return "UPDATE %s" + timestamp + ttl + " SET m = {'k" + value() + "': " + value() + '}' + row;
            case 9: return "UPDATE %s" + timestamp + ttl + " SET f = {" + value() + '}' + row;
            case 10: return "UPDATE %s" + timestamp + ttl + " SET t = 'word" + value() + " word" + value() + '\'' + row;
            case 11: return "UPDATE %s" + timestamp + ttl + " SET v = [1, " + value() + ']' + row;
            case 12: return "DELETE " + new String[]{ "a", "b", "c", "l", "m", "f", "t", "v", "pad", "m['k1']" }[random.nextInt(10)] + " FROM %s" + timestamp + row;
            case 13: return "DELETE s FROM %s" + timestamp + partition;
            case 14: return "DELETE FROM %s" + timestamp + row;
            case 15: return "DELETE FROM %s" + timestamp + partition + " AND ck >= " + value();
            case 16: return "DELETE FROM %s" + timestamp + partition;
            case 17: return "BEGIN UNLOGGED BATCH DELETE FROM %s" + timestamp + row + "; UPDATE %s USING TIMESTAMP " + (time + 1) + " SET c = " + value() + row + "; APPLY BATCH";
            default: return String.format("INSERT INTO %%s (pk, ck, s, a, b, c, l, m, f, t, v, pad) VALUES (%d, %d, %d, %d, 'b%d', %d, {%d}, {'k%d': %d}, {%d}, 'word%d', [1, %d], 0)",
                                          value(), value(), value(), value(), value(), value(), value(), value(), value(), value(), value(), value()) + timestamp + ttl;
        }
    }

    /**
     * The batch only has c, and its deletion of the row removes values of the other indexes.
     */
    @Test
    public void testDeletionAndNewValueInOneBatch() throws Throwable
    {
        for (String memtable : new String[]{ "trie", "trie_stage1", "trie_stage2", "trie_stage3", "skiplist" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, a int, c int, t text, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + '\'');
            createIndex("CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            execute("INSERT INTO %s (pk, ck, a, t) VALUES (1, 1, 1, 'old words') USING TIMESTAMP 1");
            execute("BEGIN UNLOGGED BATCH " +
                    "DELETE FROM %1$s USING TIMESTAMP 2 WHERE pk = 1 AND ck = 1; " +
                    "UPDATE %1$s USING TIMESTAMP 3 SET c = 1 WHERE pk = 1 AND ck = 1; " +
                    "APPLY BATCH");
            execute("UPDATE %s USING TIMESTAMP 4 SET a = 2, t = 'new words' WHERE pk = 1 AND ck = 1");
            beforeAndAfterFlush(() -> {
                // an entry left for the old value would leave out the row
                assertRows(execute("SELECT pk FROM %s WHERE a != 1"), row(1));
                assertRows(execute("SELECT pk FROM %s WHERE a = 2"), row(1));
                assertEmpty(execute("SELECT pk FROM %s ORDER BY t BM25 OF 'old' LIMIT 10"));
                assertRows(execute("SELECT pk FROM %s ORDER BY t BM25 OF 'new' LIMIT 10"), row(1));
            });
        }
    }

    @Test
    public void testNewRowWithoutTheColumnOfAnIndex() throws Throwable
    {
        for (String memtable : new String[]{ "trie", "skiplist" })
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, a int, b int) WITH memtable = '" + memtable + '\'');
            createIndex("CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
            execute("INSERT INTO %s (pk, a) VALUES (1, 2)");
            beforeAndAfterFlush(() -> {
                assertRows(execute("SELECT pk FROM %s WHERE b IS NULL ALLOW FILTERING"), row(1));
                assertRows(execute("SELECT pk FROM %s WHERE a = 2 AND b IS NULL ALLOW FILTERING"), row(1));
            });
        }
    }
}
