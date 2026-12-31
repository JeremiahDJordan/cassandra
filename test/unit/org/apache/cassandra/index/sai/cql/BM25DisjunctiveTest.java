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
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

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
                assertRowsIgnoringOrder(execute(repeated + TWO), row(1), row(2), row(3));
                assertRows(execute(repeated + " WITH bm25_options = {'minimum_should_match': '3'}"), row(3));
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

    private static String minimum(String minimum)
    {
        return " WITH bm25_options = {'minimum_should_match': '" + minimum + "'}";
    }

    @Test
    public void testRepeatedWordsCountEachTime() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createIndexes();
            String[] bodies = { "new york", "new jersey", "york jersey", "new", "new york jersey", "york" };
            for (int i = 0; i < bodies.length; i++)
                execute("INSERT INTO %s (k, body, category) VALUES (?, ?, 1)", i + 1, bodies[i]);
            String words = "new york new jersey";
            String query = SELECT.replace("red green blue", words);
            beforeAndAfterFlush(() -> {
                assertRowsIgnoringOrder(execute(query + OR), row(1), row(2), row(3), row(4), row(5), row(6));
                assertRowsIgnoringOrder(execute(query + TWO), row(1), row(2), row(3), row(4), row(5));
                assertRowsIgnoringOrder(execute(query + minimum("3")), row(1), row(2), row(5));
                assertRowsIgnoringOrder(execute(query + minimum("75%%")), row(1), row(2), row(5));
                assertRows(execute(query + minimum("4")), row(5));
                assertRows(execute(query + minimum("100%%")), row(5));
                assertRows(execute(query), row(5));
                assertEmpty(execute(query + minimum("5")));
                assertFiltered(words, minimum("75%%"), row(1), row(2), row(5));
                assertFiltered(words, minimum("4"), row(5));
            });
        }
    }

    /**
     * The analyzer gives two terms for each word with an accent, which are one word for the minimum.
     */
    @Test
    public void testTermsAtTheSamePositionCountOnce() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, category int)");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': " +
                        "'{\"tokenizer\": {\"name\": \"standard\"}, \"filters\": [{\"name\": \"lowercase\"}, " +
                        "{\"name\": \"asciifolding\", \"args\": {\"preserveOriginal\": \"true\"}}]}'}");
            createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
            String[] bodies = { "caf\u00e9 th\u00e9", "cafe the", "caf\u00e9", "other" };
            for (int i = 0; i < bodies.length; i++)
                execute("INSERT INTO %s (k, body, category) VALUES (?, ?, 1)", i + 1, bodies[i]);
            String words = "caf\u00e9 th\u00e9";
            String query = SELECT.replace("red green blue", words);
            beforeAndAfterFlush(() -> {
                assertRowsIgnoringOrder(execute(query + minimum("1")), row(1), row(2), row(3));
                assertRowsIgnoringOrder(execute(query + minimum("50%%")), row(1), row(2), row(3));
                assertRowsIgnoringOrder(execute(query + minimum("2")), row(1), row(2));
                assertRowsIgnoringOrder(execute(query + minimum("100%%")), row(1), row(2));
                assertEmpty(execute(query + minimum("3")));
                assertEmpty(execute(query + minimum("4")));
                assertFiltered(words, minimum("2"), row(1), row(2));
                assertRows(execute(query), row(1));
            });
        }
    }

    /**
     * The analyzer replaces some of the terms with empty ones, which are left out and keep their positions.
     */
    @Test
    public void testEmptyTerms() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, category int)");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard', 'query_analyzer': " +
                        "'{\"tokenizer\": {\"name\": \"whitespace\"}, \"filters\": [" +
                        "{\"name\": \"asciifolding\", \"args\": {\"preserveOriginal\": \"true\"}}, " +
                        "{\"name\": \"patternReplace\", \"args\": {\"pattern\": \"^(x|cafe)$\", \"replacement\": \"\"}}]}'}");
            execute("INSERT INTO %s (k, body) VALUES (1, 'red')");
            execute("INSERT INTO %s (k, body) VALUES (2, 'caf\u00e9')");
            execute("INSERT INTO %s (k, body) VALUES (3, 'blue')");
            beforeAndAfterFlush(() -> {
                assertRows(execute(SELECT.replace("red green blue", "red x") + OR), row(1));
                assertRows(execute(SELECT.replace("red green blue", "x red") + minimum("100%%")), row(1));
                String query = SELECT.replace("red green blue", "red caf\u00e9 caf\u00e9");
                assertRowsIgnoringOrder(execute(query + OR), row(1), row(2));
                assertRows(execute(query + TWO), row(2));
            });
        }
    }

    @Test
    public void testRepeatedWordsMatchCountedWords() throws Throwable
    {
        String[] vocabulary = { "alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta" };
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createIndexes();
            Random random = new Random(7);
            List<Set<String>> rows = new ArrayList<>();
            for (int k = 0; k < 1000; k++)
            {
                Set<String> words = new HashSet<>();
                StringBuilder body = new StringBuilder("filler");
                for (int w = 0; w < vocabulary.length; w++)
                {
                    // from 7 rows in 8 to one in 30
                    if (random.nextInt(8 << w) >= 7)
                        continue;
                    words.add(vocabulary[w]);
                    body.append((' ' + vocabulary[w]).repeat(1 + random.nextInt(3)));
                }
                body.append(" filler".repeat(random.nextInt(30)));
                rows.add(words);
                execute("INSERT INTO %s (k, body, category) VALUES (?, ?, ?)", k, body.toString(), k % 3);
            }

            beforeAndAfterFlush(() -> {
                Random queries = new Random(11);
                for (int q = 0; q < 80; q++)
                {
                    List<String> typed = new ArrayList<>();
                    int different = 1 + queries.nextInt(4);
                    for (int w = 0; w < different; w++)
                        typed.add(vocabulary[queries.nextInt(vocabulary.length)]);
                    for (int repeated = queries.nextInt(4); repeated > 0; repeated--)
                        typed.add(typed.get(queries.nextInt(different)));
                    Collections.shuffle(typed, queries);
                    int minimum = 1 + queries.nextInt(typed.size() + 1);
                    boolean isFiltered = q % 4 == 0;

                    Set<Integer> expected = new HashSet<>();
                    for (int k = 0; k < rows.size(); k++)
                    {
                        int found = 0;
                        for (String word : typed)
                            found += rows.get(k).contains(word) ? 1 : 0;
                        if (found >= minimum && (!isFiltered || k % 3 == 1))
                            expected.add(k);
                    }

                    String query = "SELECT k, score() FROM %s" + (isFiltered ? " WHERE category = 1" : "") +
                                   " ORDER BY body BM25 OF '" + String.join(" ", typed) + "' LIMIT ";
                    Object[][] all = getRows(execute(query + 1000 + minimum(Integer.toString(minimum))));
                    Set<Integer> found = new HashSet<>();
                    for (Object[] r : all)
                        assertTrue(query, found.add((Integer) r[0]));
                    assertEquals(query + minimum, expected, found);

                    // the best rows of a search that can skip others
                    Object[][] best = getRows(execute(query + 5 + minimum(Integer.toString(minimum))));
                    assertEquals(query + minimum, Math.min(5, all.length), best.length);
                    for (int i = 0; i < best.length; i++)
                        assertEquals(query + minimum, (Float) all[i][1], (Float) best[i][1], 0f);
                }
            });
        }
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
