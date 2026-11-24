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
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * NOT CONTAINS, NOT CONTAINS KEY and {@code m[k] != v} on indexed collections, and on unindexed frozen collections and
 * static collections of an indexed query, for rows without the collection or the entry. They match such rows unless
 * negations are three-valued (see {@link StorageCompatibilityMode#threeValuedNegations()}). The queries run on the
 * replica too, which filters without the coordinator's recheck.
 */
public class NegationsOnMissingCollectionsTest extends SAITester
{
    @Test
    public void testNegationsOnMissingCollections() throws Throwable
    {
        createTableWithMissingCollections();

        beforeAndAfterFlush(() -> {
            assertRowKeys("l NOT CONTAINS 1", 2, 3, 4);
            assertRowKeys("s NOT CONTAINS 1", 2, 3, 4);
            assertRowKeys("mk NOT CONTAINS KEY 1", 2, 3, 4);
            assertRowKeys("mv NOT CONTAINS 1", 2, 3, 4);
            assertRowKeys("me[1] != 2", 1, 2, 3, 4);
            assertRowKeys("v = 0 AND fs NOT CONTAINS 1", 2, 3, 4);
            assertRowKeys("v = 0 AND fm NOT CONTAINS 1", 2, 3, 4);
            assertRowKeys("v = 0 AND fm NOT CONTAINS KEY 1", 2, 3, 4);
            assertRowKeys("v = 0 AND fm[1] != 2", 1, 2, 3, 4);
        });
    }

    @Test
    public void testThreeValuedNegationsOnMissingCollections() throws Throwable
    {
        createTableWithMissingCollections();

        // an empty frozen collection is a value
        withThreeValuedNegations(() -> beforeAndAfterFlush(() -> {
            assertRowKeys("l NOT CONTAINS 1", 2);
            assertRowKeys("s NOT CONTAINS 1", 2);
            assertRowKeys("mk NOT CONTAINS KEY 1", 2);
            assertRowKeys("mv NOT CONTAINS 1", 2);
            assertRowKeys("me[1] != 2", 1);
            assertRowKeys("v = 0 AND fs NOT CONTAINS 1", 2, 4);
            assertRowKeys("v = 0 AND fm NOT CONTAINS 1", 2, 4);
            assertRowKeys("v = 0 AND fm NOT CONTAINS KEY 1", 2, 4);
            assertRowKeys("v = 0 AND fm[1] != 2", 1);
        }));
    }

    @Test
    public void testNegationsOnMissingStaticCollections() throws Throwable
    {
        createTableWithMissingStaticCollections();

        beforeAndAfterFlush(() -> {
            assertRowKeys("s NOT CONTAINS 1", 2, 3);
            assertRowKeys("v = 0 AND s NOT CONTAINS 1", 2, 3);
            assertRowKeys("v = 0 AND sm NOT CONTAINS KEY 1", 2, 3);
            assertRowKeys("v = 0 AND sm[1] != 2", 1, 2, 3);
        });
    }

    @Test
    public void testThreeValuedNegationsOnMissingStaticCollections() throws Throwable
    {
        createTableWithMissingStaticCollections();

        withThreeValuedNegations(() -> beforeAndAfterFlush(() -> {
            assertRowKeys("s NOT CONTAINS 1", 2);
            assertRowKeys("v = 0 AND s NOT CONTAINS 1", 2);
            assertRowKeys("v = 0 AND sm NOT CONTAINS KEY 1", 2);
            assertRowKeys("v = 0 AND sm[1] != 2", 1);
        }));
    }

    /**
     * Rows 1 and 2 hold 1 and 2 in every collection, row 3 has no collection, and row 4 has empty frozen collections
     * and non-frozen collections whose only elements are deleted.
     */
    private void createTableWithMissingCollections()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, l list<int>, s set<int>, " +
                    "mk map<int, int>, mv map<int, int>, me map<int, int>, fs frozen<set<int>>, fm frozen<map<int, int>>)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(l) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(mk)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(VALUES(mv)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(me)) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (k, v, l, s, mk, mv, me, fs, fm) VALUES (1, 0, [1], {1}, {1: 1}, {1: 1}, {1: 1}, {1}, {1: 1})");
        execute("INSERT INTO %s (k, v, l, s, mk, mv, me, fs, fm) VALUES (2, 0, [2], {2}, {2: 2}, {2: 2}, {2: 2}, {2}, {2: 2})");
        execute("INSERT INTO %s (k, v) VALUES (3, 0)");
        execute("INSERT INTO %s (k, v, l, s, mk, mv, me, fs, fm) VALUES (4, 0, [1], {1}, {1: 1}, {1: 1}, {1: 1}, {}, {})");
        execute("UPDATE %s SET l = l - [1], s = s - {1} WHERE k = 4");
        execute("DELETE mk[1], mv[1], me[1] FROM %s WHERE k = 4");
    }

    /**
     * The static collections of partitions 1 and 2 hold 1 and 2, partition 3 has none; each partition has a row.
     */
    private void createTableWithMissingStaticCollections()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, s set<int> static, sm map<int, int> static, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (k, c, v, s, sm) VALUES (1, 0, 0, {1}, {1: 1})");
        execute("INSERT INTO %s (k, c, v, s, sm) VALUES (2, 0, 0, {2}, {2: 2})");
        execute("INSERT INTO %s (k, c, v) VALUES (3, 0, 0)");
    }

    private void assertRowKeys(String restrictions, Object... keys)
    {
        Object[][] rows = new Object[keys.length][];
        for (int i = 0; i < keys.length; i++)
            rows[i] = row(keys[i]);

        String query = "SELECT k FROM %s WHERE " + restrictions + " ALLOW FILTERING";
        assertRowsIgnoringOrder(execute(query), rows);
        assertRowsIgnoringOrder(executeInternal(query), rows);
    }
}
