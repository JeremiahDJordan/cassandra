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

import java.util.Arrays;
import java.util.List;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.index.sai.SAITester;

/**
 * Negations when the memtable only has column deletions, of rows that are in an SSTable.
 */
@RunWith(Parameterized.class)
public class ColumnDeletionNegationTest extends SAITester
{
    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "memtable={0}")
    public static List<Object[]> parameters()
    {
        return Arrays.asList(new Object[]{ "skiplist" }, new Object[]{ "trie" });
    }

    @Test
    public void testCollection() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, attr map<text, text>) WITH memtable = '" + memtable + '\'');
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(attr)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(VALUES(attr)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(attr)) USING 'StorageAttachedIndex'");
        disableCompaction();
        execute("INSERT INTO %s (k, attr) VALUES (1, {'a': '1'})");
        execute("INSERT INTO %s (k, attr) VALUES (2, {'b': '2'})");
        execute("INSERT INTO %s (k, attr) VALUES (3, {'a': '1'})");
        flush();

        execute("DELETE attr FROM %s WHERE k = 1");
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE attr NOT CONTAINS KEY 'a'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE attr NOT CONTAINS '1'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE attr['a'] != '1'"), row(1), row(2));
        });
    }

    @Test
    public void testStaticCollection() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, attr map<text, text> static, PRIMARY KEY (k, c)) " +
                    "WITH memtable = '" + memtable + '\'');
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(attr)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(VALUES(attr)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(attr)) USING 'StorageAttachedIndex'");
        disableCompaction();
        execute("INSERT INTO %s (k, c, v, attr) VALUES (1, 0, 0, {'a': '1'})");
        execute("INSERT INTO %s (k, c, v, attr) VALUES (2, 0, 0, {'b': '2'})");
        execute("INSERT INTO %s (k, c, v, attr) VALUES (3, 0, 0, {'a': '1'})");
        flush();

        execute("DELETE attr FROM %s WHERE k = 1");
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE attr NOT CONTAINS KEY 'a'"), row(1, 0), row(2, 0));
            assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE attr NOT CONTAINS '1'"), row(1, 0), row(2, 0));
            assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE attr['a'] != '1'"), row(1, 0), row(2, 0));
        });
    }
}
