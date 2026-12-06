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

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.utils.ByteBufferUtil;

/// Updates merged into a trie memtable through their cursor give the same content and timestamp bound as their
/// conversion to a trie; [TriePartitionUpdate#asMergable] compares the two on every write of these tests.
public class TrieMemtableUpdateCursorTest extends CQLTester
{
    @BeforeClass
    public static void enableComparison()
    {
        TriePartitionUpdate.compareUpdateCursorWithConversion = true;
    }

    @AfterClass
    public static void disableComparison()
    {
        TriePartitionUpdate.compareUpdateCursorWithConversion = false;
    }

    @Test
    public void testCollectionWrites() throws Throwable
    {
        createTable("CREATE TABLE %s (user_id bigint PRIMARY KEY, name text, email text, attributes map<text, text>, " +
                    "tags set<text>, devices set<bigint>, last_seen bigint) WITH memtable = 'trie'");
        execute("INSERT INTO %s (user_id, name, email, attributes, tags, devices, last_seen) " +
                "VALUES (1, 'n', 'e', {'a': '1', 'b': '2'}, {'t1', 't2'}, {10, 20}, 100)");
        execute("UPDATE %s SET attributes['c'] = '3' WHERE user_id = 1");
        execute("UPDATE %s SET tags = tags + {'t3'} WHERE user_id = 1");
        execute("UPDATE %s SET tags = tags - {'t1'} WHERE user_id = 1");
        execute("UPDATE %s SET attributes = {'x': '1', 'y': '2', 'z': '3'} WHERE user_id = 1");
        execute("UPDATE %s SET attributes['w'] = '0', last_seen = 101 WHERE user_id = 1");
        execute("UPDATE %s SET devices = devices - {10}, tags = {} WHERE user_id = 1");
        execute("DELETE attributes['x'], name FROM %s WHERE user_id = 1");
        execute("UPDATE %s USING TTL 1000 SET email = 'f', attributes['v'] = '9' WHERE user_id = 1");
        execute("UPDATE %s SET attributes['old'] = 'o' WHERE user_id = 2");
        execute("DELETE attributes FROM %s WHERE user_id = 2");

        assertRows(execute("SELECT name, email, attributes, tags, devices, last_seen FROM %s WHERE user_id = 1"),
                   row(null, "f", map("v", "9", "w", "0", "y", "2", "z", "3"), null, set(20L), 101L));
        assertRows(execute("SELECT attributes FROM %s WHERE user_id = 2"));
    }

    @Test
    public void testRowsAndDeletions() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c text, s int static, sm map<int, int> static, v int, l list<int>, " +
                    "PRIMARY KEY (k, c)) WITH memtable = 'trie'");
        execute("BEGIN UNLOGGED BATCH " +
                "INSERT INTO %1$s (k, c, s, v) VALUES (1, 'a', 1, 1); " +
                "INSERT INTO %1$s (k, c, v, l) VALUES (1, 'b', 2, [1, 2]); " +
                "UPDATE %1$s SET sm = {1: 1} WHERE k = 1; " +
                "DELETE FROM %1$s WHERE k = 1 AND c = 'c'; " +
                "APPLY BATCH");
        execute("UPDATE %s SET l = l + [3], s = 2 WHERE k = 1 AND c = 'b'");
        execute("DELETE FROM %s WHERE k = 1 AND c = 'a'");
        execute("INSERT INTO %s (k, c) VALUES (1, 'd')");
        execute("UPDATE %s SET v = null WHERE k = 1 AND c = 'e'");
        execute("BEGIN UNLOGGED BATCH " +
                "INSERT INTO %1$s (k, c, v) VALUES (1, 'f', 1) USING TIMESTAMP 5; " +
                "DELETE FROM %1$s USING TIMESTAMP 6 WHERE k = 1 AND c = 'f'; " +
                "APPLY BATCH");
        execute("UPDATE %s SET sm = {2: 2} WHERE k = 1");
        // partition and range deletions are converted
        execute("DELETE FROM %s WHERE k = 1 AND c >= 'x' AND c < 'z'");
        execute("DELETE FROM %s WHERE k = 2");
        execute("INSERT INTO %s (k, c, v) VALUES (2, 'a', 1)");

        assertRows(execute("SELECT c, s, sm, v, l FROM %s WHERE k = 1"),
                   row("b", 2, map(2, 2), 2, list(1, 2, 3)),
                   row("d", 2, map(2, 2), null, null));
        assertRows(execute("SELECT c, v FROM %s WHERE k = 2"), row("a", 1));
    }

    @Test
    public void testLongKeys() throws Throwable
    {
        createTable("CREATE TABLE %s (k blob, c blob, v int, m map<blob, int>, PRIMARY KEY (k, c)) WITH memtable = 'trie'");
        String longKey = "0x" + "ab".repeat(300);
        String longClustering = "0x" + "cd".repeat(200);
        String longMapKey = "0x" + "ef".repeat(250);
        execute("INSERT INTO %s (k, c, v, m) VALUES (" + longKey + ", " + longClustering + ", 1, {" + longMapKey + ": 1, 0x00: 2})");
        execute("UPDATE %s SET m[" + longMapKey + "01] = 3 WHERE k = " + longKey + " AND c = " + longClustering);
        execute("UPDATE %s SET m = {" + longMapKey + ": 4} WHERE k = " + longKey + " AND c = 0x01");

        assertRows(execute("SELECT v, m FROM %s WHERE k = " + longKey + " AND c = " + longClustering),
                   row(1, map(ByteBufferUtil.hexToBytes("00"), 2,
                              ByteBufferUtil.hexToBytes("ef".repeat(250)), 1,
                              ByteBufferUtil.hexToBytes("ef".repeat(250) + "01"), 3)));
    }
}
