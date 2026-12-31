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

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

public class BM25DisjunctiveTest extends SAITester
{
    private static final String OR = " WITH bm25_options = {'operator': 'oR'}";
    private static final String TWO = " WITH bm25_options = {'minimum_should_match': '2'}";
    private static final String SELECT = "SELECT k FROM %s ORDER BY body BM25 OF 'red green blue' LIMIT 10";
    private StorageCompatibilityMode savedMode;

    @Before
    public void setUp()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.GA);
    }

    @After
    public void tearDown()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        ChunksInUse.assertNone();
    }

    private void createIndexes()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, category int)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
    }

    @Test
    public void testDistinctTermsAndRounding() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createIndexes();
            execute("INSERT INTO %s (k, body, category) VALUES (1, 'red red', 1)");
            execute("INSERT INTO %s (k, body, category) VALUES (2, 'green blue', 1)");
            execute("INSERT INTO %s (k, body, category) VALUES (3, 'red green blue', 2)");
            execute("INSERT INTO %s (k, body, category) VALUES (4, 'blue', 1)");
            execute("INSERT INTO %s (k, body, category) VALUES (5, 'black', 1)");
            beforeAndAfterFlush(() -> {
                assertRows(execute(SELECT), row(3));
                assertRows(execute(SELECT + " WITH bm25_options = {'operator': 'and'}"), row(3));
                assertRowsIgnoringOrder(execute(SELECT + OR), row(1), row(2), row(3), row(4));
                assertRowsIgnoringOrder(execute(SELECT + TWO), row(2), row(3));
                assertRowsIgnoringOrder(execute(SELECT + " WITH bm25_options = {'minimum_should_match': '1%%'}"),
                                        row(1), row(2), row(3), row(4));
                assertRowsIgnoringOrder(execute(SELECT + " WITH bm25_options = {'operator': 'OR', 'minimum_should_match': '75%%'}"),
                                        row(2), row(3));
                assertRows(execute(SELECT + " WITH bm25_options = {'minimum_should_match': '100%%'}"), row(3));
                assertEmpty(execute(SELECT + " WITH bm25_options = {'minimum_should_match': '4'}"));
                String repeated = SELECT.replace("red green blue", "red RED the green green");
                assertRows(execute(repeated + TWO), row(3));
                assertRows(execute(repeated + OR), getRows(execute(SELECT.replace("red green blue", "red green") + OR)));
                assertRowsIgnoringOrder(execute(SELECT.replace("red green blue", "green") + OR), row(2), row(3));
                assertRowsIgnoringOrder(execute(SELECT.replace("red green blue", "green missing") + OR), row(2), row(3));
                assertRowsIgnoringOrder(execute(SELECT.replace("FROM %s", "FROM %s WHERE body : 'red'") + OR), row(1), row(3));
                assertFiltered("red green blue", OR, row(1), row(2), row(4));
                assertFiltered("red green blue", TWO, row(2));
                assertFiltered("red missing", TWO);
            });
        }
    }

    private void assertFiltered(String terms, String options, Object[]... expected) throws Throwable
    {
        String query = "SELECT k FROM %s WHERE category = 1 ORDER BY body BM25 OF '" + terms + "' LIMIT 10";
        assertRowsIgnoringOrder(execute(query + options), expected);
        String andOptions = options.replace(" WITH ", " AND ");
        assertRowsIgnoringOrder(execute(query + FILTER_THEN_SORT + andOptions), expected);
        assertRowsIgnoringOrder(execute(query + SORT_THEN_FILTER + andOptions), expected);
    }

    @Test
    public void testLiveValueAcrossSources() throws Throwable
    {
        createIndexes();
        execute("INSERT INTO %s (k, body, category) VALUES (1, 'red', 1)");
        execute("INSERT INTO %s (k, body, category) VALUES (2, 'red', 1)");
        execute("INSERT INTO %s (k, body, category) VALUES (3, 'green', 1)");
        execute("INSERT INTO %s (k, body, category) VALUES (4, 'red green', 1)");
        execute("INSERT INTO %s (k, body, category) VALUES (5, 'green', 2)");
        execute("INSERT INTO %s (k, body, category) VALUES (6, 'red green', 1)");
        flush();

        SAIUtil.setCurrentVersion(Version.JA);
        execute("UPDATE %s SET body = 'blue' WHERE k = 1");
        execute("UPDATE %s SET body = 'red green' WHERE k = 2");
        execute("DELETE FROM %s WHERE k = 4");
        execute("UPDATE %s SET category = 1 WHERE k = 5");
        long expired = FBUtilities.nowInSeconds() - 10;
        new RowUpdateBuilder(currentTableMetadata(), expired, FBUtilities.timestampMicros(), 1, 6).noRowMarker()
                                                                                              .add("body", "red")
                                                                                              .build()
                                                                                              .applyUnsafe();
        String query = SELECT.replace("red green blue", "red green");
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute(query + OR), row(2), row(3), row(5));
            assertRows(execute(query.replace("LIMIT 10", "LIMIT 1") + OR), row(2));
            assertRows(execute(query + TWO), row(2));
            assertFiltered("red green", OR, row(2), row(3), row(5));
            assertFiltered("red green", TWO, row(2));
        });

        execute("UPDATE %s SET body = 'green' WHERE k = 2");
        execute("INSERT INTO %s (k, body, category) VALUES (7, 'red green', 1)");
        assertFiltered("red green", TWO, row(7));
        assertRows(execute(query.replace("LIMIT 10", "LIMIT 1") + OR), row(7));
    }

    @Test
    public void testStaleRowsInOtherSources() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        for (String positions : new String[]{ "false", "true" })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, category int)");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english', 'positions': '" + positions + "'}");
            createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
            // rows 1 to 5 have the best scores as long as their first values are used
            for (int k = 1; k <= 5; k++)
                execute("INSERT INTO %s (k, body, category) VALUES (?, 'red green blue', 1)", k);
            execute("INSERT INTO %s (k, body, category) VALUES (6, 'red green black white', 1)");
            execute("INSERT INTO %s (k, body, category) VALUES (7, 'red black white yellow', 1)");
            execute("INSERT INTO %s (k, body, category) VALUES (8, 'red green blue', 1) USING TTL 1");
            flush();

            execute("UPDATE %s SET body = 'blue black white yellow brown purple orange' WHERE k = 1");
            execute("DELETE FROM %s WHERE k = 2");
            execute("DELETE body FROM %s WHERE k = 3");
            execute("UPDATE %s USING TTL 1 SET body = 'red green' WHERE k = 4");
            execute("UPDATE %s SET body = 'black' WHERE k = 5");
            Util.spinAssertEquals(0, () -> execute("SELECT k FROM %s WHERE k IN (4, 8) AND body : 'red' ALLOW FILTERING").size(), 10);

            String query = SELECT.replace("SELECT k", "SELECT k, score()");
            beforeAndAfterFlush(() -> {
                Object[][] any = getRows(execute(query + OR));
                assertRowsIgnoringOrder(execute(SELECT + OR), row(1), row(6), row(7));
                assertRows(execute(SELECT.replace("LIMIT 10", "LIMIT 1") + OR), row(6));
                assertRows(execute(SELECT + TWO), row(6));
                assertRows(execute(query + TWO), any[0]);
                assertFiltered("red green blue", OR, row(1), row(6), row(7));
                assertFiltered("red green blue", TWO, row(6));
            });
        }
    }

    @Test
    public void testTopKAcrossBlocks() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createIndexes();
            String[] pairs = { "red green", "green blue", "red blue" };
            for (int k = 0; k < 1800; k++)
            {
                String body = k < 20 ? "red green blue" + " filler".repeat(k) : pairs[k % 3] + " filler".repeat(40);
                execute("INSERT INTO %s (k, body, category) VALUES (?, ?, ?)", k, body, k % 2);
            }
            beforeAndAfterFlush(() -> {
                String query = SELECT.replace("LIMIT 10", "LIMIT 5");
                String filtered = query.replace("FROM %s", "FROM %s WHERE category = 1");
                for (String options : new String[]{ OR, TWO })
                {
                    assertRows(execute(query + options), row(0), row(1), row(2), row(3), row(4));
                    assertRows(execute(filtered + FILTER_THEN_SORT + options.replace(" WITH ", " AND ")),
                               row(1), row(3), row(5), row(7), row(9));
                }
            });
        }
    }

    @Test
    public void testInvalidOptions() throws Throwable
    {
        createIndexes();
        assertInvalidMessage("bm25_options requires ORDER BY", "SELECT * FROM %s" + OR);
        assertInvalidMessage("bm25_options requires ORDER BY", "SELECT * FROM %s WHERE category = 1" + TWO);
        assertInvalidMessage("operator must be AND or OR", SELECT + " WITH bm25_options = {'operator': 'xor'}");
        assertInvalidMessage("operator must be AND or OR", SELECT + " WITH bm25_options = {'operator': ' OR '}");
        assertInvalidMessage("Unknown bm25_options", SELECT + " WITH bm25_options = {'unknown': '1'}");
        assertInvalidMessage("Cannot combine minimum_should_match", SELECT + " WITH bm25_options = {'operator': 'AND', 'minimum_should_match': '1'}");
        for (String value : new String[]{ "0", "-1", "0%%", "101%%", "1.5", "two", "", "%%", "2147483648", "+2", "+50%%", " 2 " })
            assertInvalidMessage("minimum_should_match must be", SELECT + " WITH bm25_options = {'minimum_should_match': '" + value + "'}");
        for (String terms : new String[]{ "", "the and" })
            assertInvalidMessage("BM25 query must contain at least one term", SELECT.replace("red green blue", terms) + OR);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        assertInvalidMessage("bm25_options requires ORDER BY", "SELECT k FROM %s ORDER BY v ANN OF [1, 1] LIMIT 10" + OR);
    }
}
