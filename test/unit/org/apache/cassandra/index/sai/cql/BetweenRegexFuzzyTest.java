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

import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;

public class BetweenRegexFuzzyTest extends SAITester
{
    private StorageCompatibilityMode savedMode;

    @Before
    public void setupPatterns()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        forcePreparedValues();
    }

    @After
    public void restoreDefaults()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    @Test
    public void testBetween() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (p int, k int, c int, n int, v text, d date, ts timestamp, PRIMARY KEY ((p, k), c)) " +
                        "WITH CLUSTERING ORDER BY (c DESC)");
            for (String column : new String[]{ "k", "n", "v", "d", "ts" })
                createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai'");

            execute("INSERT INTO %s (p,k,c,n,v,d,ts) VALUES (0,1,1,10,'a','2024-01-01',1000)");
            execute("INSERT INTO %s (p,k,c,n,v,d,ts) VALUES (0,1,2,20,'b','2024-01-02',2000)");
            execute("INSERT INTO %s (p,k,c,n,v,d,ts) VALUES (0,1,3,30,'c','2024-01-03',3000)");
            execute("INSERT INTO %s (p,k,c,n,v,d,ts) VALUES (0,2,4,40,'d','2024-01-04',4000)");

            beforeAndAfterFlush(() -> {
                assertRows(execute("SELECT n FROM %s WHERE p = 0 AND k = 1 AND c BETWEEN ? AND ?", 1, 2), row(20), row(10));
                assertRowsIgnoringOrder(execute("SELECT n FROM %s WHERE k BETWEEN 2 AND 2"), row(40));
                assertRows(execute("SELECT n FROM %s WHERE n BETWEEN ? AND ? ORDER BY n DESC LIMIT 3", 20, 30), row(30), row(20));
                assertRowsIgnoringOrder(execute("SELECT n FROM %s WHERE v BETWEEN 'a' AND 'b'"), row(10), row(20));
                assertRowsIgnoringOrder(execute("SELECT n FROM %s WHERE d BETWEEN '2024-01-02' AND '2024-01-03'"),
                                        row(20), row(30));
                assertRowsIgnoringOrder(execute("SELECT n FROM %s WHERE ts BETWEEN 3000 AND 4000"), row(30), row(40));
                assertRowsIgnoringOrder(execute("SELECT n FROM %s WHERE v = 'a' OR n BETWEEN 20 AND 30 AND v = 'c'"),
                                        row(10), row(30));
                assertRowsIgnoringOrder(execute("SELECT n FROM %s WHERE n BETWEEN 10 AND 20 OR n BETWEEN 35 AND 40"),
                                        row(10), row(20), row(40));
                assertRowsIgnoringOrder(execute("SELECT n FROM %s WHERE (v = 'd' OR (n BETWEEN 10 AND 30)) AND v BETWEEN 'b' AND 'd'"),
                                        row(20), row(30), row(40));
                assertEmpty(execute("SELECT n FROM %s WHERE n BETWEEN 30 AND 20"));
                assertEmpty(execute("SELECT n FROM %s WHERE p = 0 AND k = 1 AND c BETWEEN 3 AND 2"));
            });
        }
    }

    @Test
    public void testBetweenOnAnalyzedClusteringColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c text, v int, PRIMARY KEY (k, c))");
        createIndex("CREATE INDEX ON %s(c) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (String c : new String[]{ "a", "f", "m", "z" })
            execute("INSERT INTO %s (k,c,v) VALUES (0,?,1)", c);

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT c FROM %s WHERE k = 0 AND c >= 'a' AND c <= 'm'"), row("a"), row("f"), row("m"));
            assertRows(execute("SELECT c FROM %s WHERE k = 0 AND c BETWEEN 'a' AND 'm'"), row("a"), row("f"), row("m"));
            assertRowsIgnoringOrder(execute("SELECT c FROM %s WHERE v = 2 OR c BETWEEN 'b' AND 'n' ALLOW FILTERING"), row("f"), row("m"));
            assertInvalidMessage("FUZZY is not supported on column c",
                                 "SELECT c FROM %s WHERE c FUZZY 'F!'~0");
            assertInvalidMessage("TOKEN_FUZZY is not supported on primary key column c",
                                 "SELECT c FROM %s WHERE k = 0 AND c TOKEN_FUZZY 'fm'~1");
        });

        execute("DELETE FROM %s WHERE k = 0 AND c BETWEEN 'b' AND 'm'");
        assertRows(execute("SELECT c FROM %s WHERE k = 0"), row("a"), row("z"));
    }

    @Test
    public void testBetweenInView() throws Throwable
    {
        requireNetwork();
        createTable("CREATE TABLE %s (k int, c int, PRIMARY KEY (k, c))");
        createView("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s " +
                   "WHERE c BETWEEN 2 AND 3 AND k IS NOT NULL PRIMARY KEY (c, k)");
        for (int i = 1; i <= 4; i++)
            updateView("INSERT INTO %s (k,c) VALUES (?,?)", i, i);
        assertRowsIgnoringOrder(executeView("SELECT k FROM %s"), row(2), row(3));

        // the schema stores the WHERE clause as text
        WhereClause whereClause = Schema.instance.getView(KEYSPACE, currentView()).whereClause;
        List<Relation> relations = whereClause.root().relations();
        List<Relation> reloaded = WhereClause.parse(whereClause.toCQLString()).root().relations();
        assertEquals(3, relations.size());
        assertEquals(relations, reloaded);
        assertEquals(relations.hashCode(), reloaded.hashCode());
    }

    @Test
    public void testPatterns() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (k int, c text, v text, raw text, a ascii, n int, PRIMARY KEY (k, c)) " +
                        "WITH CLUSTERING ORDER BY (c DESC)");
            for (String column : new String[]{ "v", "c", "a", "n" })
                createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai'");

            String[] values = { "the", "teh", "these", "other", "ca", "é😀", "café", "the~1" };
            for (int i = 0; i < values.length; i++)
                execute("INSERT INTO %s (k,c,v,raw,a,n) VALUES (?,?,?,?,?,?)",
                        i, values[i], values[i], values[i], "x" + i, i);

            beforeAndAfterFlush(() -> {
                for (String column : new String[]{ "v", "c", "raw" })
                {
                    String query = "SELECT k FROM %s WHERE " + column;
                    String suffix = column.equals("raw") ? " ALLOW FILTERING" : "";
                    assertRows(execute(query + " REGEX 'the'" + suffix), row(0));
                    assertRowsIgnoringOrder(execute(query + " RLIKE ?" + suffix, "t[eh]{2}|caf."), row(0), row(1), row(6));
                    assertRows(execute(query + " REGEX 'é.'" + suffix), row(5));
                    assertRows(execute(query + " FUZZY 'teh'~0" + suffix), row(1));
                    assertRowsIgnoringOrder(execute(query + " FUZZY ?~?" + suffix, "teh", 1), row(0), row(1));
                    assertRows(execute(query + " FUZZY 'ac'~1" + suffix), row(4));
                    assertRows(execute(query + " FUZZY '😀é'~1" + suffix), row(5));
                    assertRows(execute(query + " FUZZY 'the~1'~0" + suffix), row(7));
                    assertRowsIgnoringOrder(execute(query + " FUZZY ?" + suffix, "the"), row(0), row(1), row(2), row(3), row(7));
                    assertRowsIgnoringOrder(execute(query + " FUZZY 'the'~2" + suffix), row(0), row(1), row(2), row(3), row(7));
                    assertRowsIgnoringOrder(execute(query + " BETWEEN 'ca' AND 'café'" + suffix), row(4), row(6));
                }
                assertRows(execute("SELECT k FROM %s WHERE a REGEX 'x[3-4]' AND n BETWEEN 4 AND 6"), row(4));
                assertRows(execute("SELECT k FROM %s WHERE a FUZZY '3x'~1"), row(3));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v REGEX 'caf.+' OR a FUZZY 'x1'~0"), row(1), row(6));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v REGEX 'caf.' OR v > 'thf'"), row(5), row(6));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v FUZZY 'teh'~0 OR v BETWEEN 'thee' AND 'thf'"),
                                        row(1), row(2), row(7));
                assertRows(execute("SELECT k FROM %s WHERE v REGEX 'th.*' ORDER BY v ASC LIMIT 2"), row(0), row(2));
                assertRows(execute("SELECT k FROM %s WHERE v FUZZY 'teh'~1 ORDER BY v DESC LIMIT 2"), row(0), row(1));
            });
        }
    }

    @Test
    public void testRegexSyntax() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, raw text)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        String[] literals = { "alice@example.com", "C#", "R&D", "the~1", "<tag>", "<1-9>", "^a$" };
        for (int i = 0; i < literals.length; i++)
            execute("INSERT INTO %s (k,v,raw) VALUES (?,?,?)", i, literals[i], literals[i]);
        execute("INSERT INTO %s (k,v,raw) VALUES (10,'a.b','a.b')");
        execute("INSERT INTO %s (k,v,raw) VALUES (11,'a b1','a b1')");
        execute("INSERT INTO %s (k,v,raw) VALUES (13,'axb','axb')");
        execute("INSERT INTO %s (k,v,raw) VALUES (14,'ab','ab')");
        execute("INSERT INTO %s (k,v,raw) VALUES (12,'say \"hi\"','say \"hi\"')");

        beforeAndAfterFlush(() -> {
            for (String column : new String[]{ "v", "raw" })
            {
                String query = "SELECT k FROM %s WHERE " + column + " REGEX ?" + (column.equals("raw") ? " ALLOW FILTERING" : "");
                for (int i = 0; i < literals.length; i++)
                    assertRows(execute(query, literals[i]), row(i));
                assertRows(execute(query, "a\\.b"), row(10));
                assertRows(execute(query, "a\\sb\\d"), row(11));
                assertRows(execute(query, "\"a.b\""), row(10));
                assertRows(execute(query, "\\w+ \\\"hi\\\""), row(12));
                assertRowsIgnoringOrder(execute(query, "[^a-zA-Z^]\\w.*|R.D"), row(4), row(5), row(2));
                assertRows(execute(query, "([a-z]{2,5}@?)+\\.(com|org)"), row(0));
                assertEmpty(execute(query, "[^\\w\\W]"));
                assertRowsIgnoringOrder(execute(query, "a.b|a[^\\w\\W]"), row(10), row(13));
                assertRows(execute(query, "a[^\\w\\W]*b"), row(14));
                assertRows(execute(query, "a[^\\w\\W]{0,}b"), row(14));
                assertRowsIgnoringOrder(execute(query, "ax??b"), row(13), row(14));
            }
        });
    }

    @Test
    public void testInvalidRegexSyntax() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, raw text)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (k,v,raw) VALUES (1,'(?1','(?1')");

        for (String query : new String[]{ "SELECT k FROM %s WHERE v REGEX ?", "SELECT k FROM %s WHERE raw REGEX ? ALLOW FILTERING" })
        {
            for (String pattern : new String[]{ "[z-a]", "[z-ab]", "[z-a]|b", "[^z-ab]" })
                assertInvalidMessage("invalid range", query, pattern);
            assertInvalidMessage("expected ']'", query, "[abc");
            assertInvalidMessage("REGEX repetition has a minimum of 3 and a maximum of 2", query, "a{3,2}");
            for (String pattern : new String[]{ "(?:ab)+", "(?i)abc", "a(?=b)", "[]a](?!b)", "\"[\"(?<!b)",
                                                "[\uD83D\uDE00-\uD83D\uDE4F-](?i)a" })
                assertInvalidMessage("REGEX doesn't support (? groups", query, pattern);
            for (String pattern : new String[]{ "(a)\\1", "[\\d-](a)\\1", "[\uD83D\uDE00-\uD83D\uDE4F-]\\1" })
                assertInvalidMessage("REGEX doesn't support backreferences", query, pattern);
            for (String pattern : new String[]{ "\\(\\?1", "\"(?\"1", "[(?]{2}[\\1]", "[(?a]{2}." })
                assertRows(execute(query, pattern), row(1));
        }
    }

    @Test
    public void testRegexSize() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        StringBuilder distinct = new StringBuilder();
        for (int i = 0; i < 980; i++)
            distinct.append((char) (0x4E00 + i));
        execute("INSERT INTO %s (k,v) VALUES (1,?)", "x".repeat(1100));
        execute("INSERT INTO %s (k,v) VALUES (2,?)", "x".repeat(1100) + 'y');
        execute("INSERT INTO %s (k,v) VALUES (3,?)", "a".repeat(1001));
        execute("INSERT INTO %s (k,v) VALUES (4,'b')");
        execute("INSERT INTO %s (k,v) VALUES (5,?)", distinct.toString());

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v REGEX 'x{1100}y?'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v REGEX 'a{1001}|b'"), row(3), row(4));
            assertRows(execute("SELECT k FROM %s WHERE v REGEX ?", distinct + ".*"), row(5));
        });

        for (String pattern : new String[]{ "a{10001}", "a{2147483647}", "a{5000,10000}", "a{9999}b{9999}c{9999}d{9999}",
                                            "((a{99}){99}){99}", "(a*){9999}", "(a?){4999}", "(){0,2147483647}" })
            assertInvalidMessage("on column v: REGEX exceeds 10000 states", "SELECT * FROM %s WHERE v REGEX ?", pattern);
        assertInvalidMessage("REGEX exceeds 100000 transitions", "SELECT * FROM %s WHERE v REGEX ?", "a?".repeat(500));
        for (String character : new String[]{ "a", "\uD83D\uDE00" })
        {
            assertEmpty(execute("SELECT * FROM %s WHERE v REGEX ?", character.repeat(1000)));
            assertInvalidMessage("REGEX exceeds 1000 characters", "SELECT * FROM %s WHERE v REGEX ?", character.repeat(1001));
        }
        StringBuilder characterClass = new StringBuilder("[");
        for (int i = 0; i < 900; i++)
            characterClass.append((char) (0x4E00 + 2 * i));
        for (String pattern : new String[]{ "(a|b)*a(a|b){20}", "((a?){15}){0,110}", characterClass + "]*\u4E00.{12}" })
            assertInvalidMessage("Determinizing automaton", "SELECT * FROM %s WHERE v REGEX ?", pattern);
    }

    @Test
    public void testLongFuzzyTerms() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        int[][] alphabets = { { 'a', 26 }, { 0x4E00, 255 }, { 0x1F300, 255 } };
        for (int i = 0; i < alphabets.length; i++)
        {
            int[] term = new int[256];
            for (int j = 0; j < term.length; j++)
                term[j] = alphabets[i][0] + j % alphabets[i][1];
            String exact = new String(term, 0, 255);
            for (int edits = 0; edits <= 3; edits++)
            {
                execute("INSERT INTO %s (k,v) VALUES (?,?)", 10 * i + edits, new String(term, 0, 255));
                term[50 + 60 * edits] = '-';
            }

            int k = 10 * i;
            beforeAndAfterFlush(() -> {
                assertRows(execute("SELECT k FROM %s WHERE v FUZZY ?~0", exact), row(k));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v FUZZY ?~1", exact), row(k), row(k + 1));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v FUZZY ?~2", exact), row(k), row(k + 1), row(k + 2));
            });
            for (int edits = 1; edits <= 2; edits++)
                assertInvalidMessage("on column v: FUZZY term exceeds 255 characters",
                                     "SELECT * FROM %s WHERE v FUZZY ?~?", new String(term, 0, 256), edits);

            String character = new String(term, 0, 1);
            assertEmpty(execute("SELECT * FROM %s WHERE v FUZZY ?~0", character.repeat(9999)));
            assertInvalidMessage("on column v: FUZZY term exceeds 9999 characters",
                                 "SELECT * FROM %s WHERE v FUZZY ?~0", character.repeat(10000));
        }
    }

    @Test
    public void testEmptyStrings() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, raw text)");
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
            String[] values = { "", "a", "ab", "abc" };
            for (int i = 0; i < values.length; i++)
                execute("INSERT INTO %s (k,v,raw) VALUES (?,?,?)", i, values[i], values[i]);
            execute("INSERT INTO %s (k) VALUES (4)");

            beforeAndAfterFlush(() -> {
                for (String column : new String[]{ "v", "raw" })
                {
                    String query = "SELECT k FROM %s WHERE " + column;
                    String suffix = column.equals("raw") ? " ALLOW FILTERING" : "";
                    assertRows(execute(query + " REGEX ''" + suffix), row(0));
                    assertRowsIgnoringOrder(execute(query + " REGEX '.*'" + suffix), row(0), row(1), row(2), row(3));
                    assertRows(execute(query + " FUZZY ''~0" + suffix), row(0));
                    assertRowsIgnoringOrder(execute(query + " FUZZY ''~1" + suffix), row(0), row(1));
                    assertRowsIgnoringOrder(execute(query + " FUZZY ''~2" + suffix), row(0), row(1), row(2));
                    assertRowsIgnoringOrder(execute(query + " FUZZY 'a'~1" + suffix), row(0), row(1), row(2));
                }
            });
        }
    }

    @Test
    public void testPatternsAcrossDictionaryBlocksAndVersions() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.GA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        disableCompaction();
        execute("INSERT INTO %s (k,v) VALUES (1,'acorn')");
        flush();

        SAIUtil.setCurrentVersion(Version.JA);
        for (int i = 1000; i < 1600; i++)
            execute("INSERT INTO %s (k,v) VALUES (?,?)", i, "item" + i);
        execute("INSERT INTO %s (k,v) VALUES (2,'acorns')");
        execute("INSERT INTO %s (k,v) VALUES (3,'zcorn')");
        flush();
        execute("INSERT INTO %s (k,v) VALUES (4,'acron')");
        execute("DELETE FROM %s WHERE k = 1130");

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v FUZZY 'acorn'~1"), row(1), row(2), row(3), row(4));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v REGEX '[az]corns?|item1[135]30'"),
                                row(1), row(2), row(3), row(1330), row(1530));
        assertRows(execute("SELECT k FROM %s WHERE v REGEX 'item1[135]30' ORDER BY v DESC LIMIT 2"), row(1530), row(1330));
    }

    @Test
    public void testAnalyzedAndStaleTerms() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, body text, folded text)");
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
            createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE INDEX ON %s(folded) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");

            execute("INSERT INTO %s (k,v,body,folded) VALUES (1,'shoe','Red SHOE','SHOE')");
            execute("INSERT INTO %s (k,v,body,folded) VALUES (2,'shoes','Blue shoes','Red SHOE')");
            execute("INSERT INTO %s (k,v,body) VALUES (3,'shoe','one shoe')");
            beforeAndAfterFlush(() -> {
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'SOHE'~1"), row(1), row(3));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'shoe'~1"), row(1), row(2), row(3));
                assertRows(execute("SELECT k FROM %s WHERE folded TOKEN_FUZZY 'sohe'~1"), row(1));
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'SHOE'~1 AND v REGEX 'shoes'"), row(2));
                assertInvalidMessage("FUZZY is not supported on column body. Use TOKEN_FUZZY to match analyzed tokens.",
                                     "SELECT k FROM %s WHERE body FUZZY 'SOHE'~1 ALLOW FILTERING");
            });

            execute("UPDATE %s SET body = 'Red boot', v = 'boot' WHERE k = 1");
            execute("DELETE FROM %s WHERE k = 3");
            beforeAndAfterFlush(() -> {
                assertEmpty(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'sohe'~1"));
                assertEmpty(execute("SELECT k FROM %s WHERE v REGEX 'shoe'"));
                assertEmpty(execute("SELECT k FROM %s WHERE v FUZZY 'shoe'~0"));
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'sohe'~1 OR v REGEX 'boo.'"), row(1));
            });
        }
    }

    @Test
    public void testFuzzyWithQueryAnalyzer() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, prefixes text, stems text)");
        createIndex("CREATE INDEX ON %s(prefixes) USING 'sai' WITH OPTIONS = {" +
                    "'index_analyzer': '{\"tokenizer\": {\"name\": \"standard\"}, \"filters\": [{\"name\": \"lowercase\"}, " +
                    "{\"name\": \"edgengram\", \"args\": {\"minGramSize\": \"1\", \"maxGramSize\": \"30\"}}]}', " +
                    "'query_analyzer': 'standard'}");
        createIndex("CREATE INDEX ON %s(stems) USING 'sai' WITH OPTIONS = {'index_analyzer': 'english'}");
        execute("INSERT INTO %s (k,prefixes,stems) VALUES (1,'Red SHOES','running')");
        execute("INSERT INTO %s (k,prefixes,stems) VALUES (2,'boot','the shoe')");

        beforeAndAfterFlush(() -> {
            for (String term : new String[]{ "shoe", "SHOE!", " shoe ", "\"Shoe\"." })
            {
                assertRows(execute("SELECT k FROM %s WHERE prefixes TOKEN_FUZZY ?~0", term), row(1));
                assertRows(execute("SELECT k FROM %s WHERE stems TOKEN_FUZZY ?~0", term), row(2));
            }
            assertRows(execute("SELECT k FROM %s WHERE prefixes TOKEN_FUZZY 'sheo.'~1"), row(1));
            assertRows(execute("SELECT k FROM %s WHERE stems TOKEN_FUZZY 'RUN!'~0"), row(1));
            assertEmpty(execute("SELECT k FROM %s WHERE stems TOKEN_FUZZY 'running'~0"));
        });
    }

    @Test
    public void testFuzzyWithCharacterFilters() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, html text, mapped text)");
        createIndex("CREATE INDEX ON %s(html) USING 'sai' WITH OPTIONS = {'index_analyzer': '{" +
                    "\"tokenizer\": {\"name\": \"keyword\"}, \"filters\": [{\"name\": \"lowercase\"}, {\"name\": \"porterstem\"}], " +
                    "\"charFilters\": [{\"name\": \"htmlstrip\"}]}'}");
        createIndex("CREATE INDEX ON %s(mapped) USING 'sai' WITH OPTIONS = {'index_analyzer': '{" +
                    "\"tokenizer\": {\"name\": \"standard\"}, " +
                    "\"charFilters\": [{\"name\": \"patternreplace\", \"args\": {\"pattern\": \"o\", \"replacement\": \"oo\"}}]}'}");
        execute("INSERT INTO %s (k,html,mapped) VALUES (1,'he<b>ll</b>o','red shoe')");
        execute("INSERT INTO %s (k,html,mapped) VALUES (2,'<i>run</i>ning','boot')");
        beforeAndAfterFlush(() -> {
            for (String term : new String[]{ "hello", "he<b>ll</b>o", "<i>HELLO</i>" })
                assertRows(execute("SELECT k FROM %s WHERE html TOKEN_FUZZY ?~0", term), row(1));
            assertRows(execute("SELECT k FROM %s WHERE html TOKEN_FUZZY 'h<b>lelo</b>'~1"), row(1));
            assertEmpty(execute("SELECT k FROM %s WHERE html TOKEN_FUZZY '<i>run</i>ning'~0"));
            assertRows(execute("SELECT k FROM %s WHERE html TOKEN_FUZZY 'run'~0"), row(2));
            assertRows(execute("SELECT k FROM %s WHERE mapped TOKEN_FUZZY 'shoe'~0"), row(1));
        });
    }

    @Test
    public void testIndexChoice() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE INDEX plain_value ON %s(v) USING 'sai'");
        createIndex("CREATE INDEX tokens ON %s(v) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k,v) VALUES (1,'the')");
        execute("INSERT INTO %s (k,v) VALUES (2,'The cat')");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k FROM %s WHERE v FUZZY 'teh'~1"), row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v TOKEN_FUZZY 'teh'~1"), row(1), row(2));
            assertInvalidMessage("It's not possible to use all the specified included indexes with this query.",
                                 "SELECT k FROM %s WHERE v FUZZY 'teh'~1 WITH included_indexes = {tokens}");
            assertInvalidMessage("FUZZY is not supported on column v. Use TOKEN_FUZZY to match analyzed tokens.",
                                 "SELECT k FROM %s WHERE v FUZZY 'teh'~1 WITH excluded_indexes = {plain_value}");
            assertInvalidMessage("It's not possible to use all the specified included indexes with this query.",
                                 "SELECT k FROM %s WHERE v TOKEN_FUZZY 'teh'~1 WITH included_indexes = {plain_value}");
            assertInvalidMessage("TOKEN_FUZZY requires an analyzed text index on v. Use FUZZY to match whole values.",
                                 "SELECT k FROM %s WHERE v TOKEN_FUZZY 'teh'~1 WITH excluded_indexes = {tokens}");
            assertRows(execute("SELECT k FROM %s WHERE v REGEX 'The.*'"), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v TOKEN_REGEX 'the'"), row(1), row(2));
        });
    }

    @Test
    public void testApacheTerms() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, a text)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        createIndex("CREATE INDEX ON %s(a) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
        execute("INSERT INTO %s (k,v,a) VALUES (1,'the','THE')");
        execute("INSERT INTO %s (k,v,a) VALUES (2,'then','THEN')");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_5);
        flush();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertRows(execute("SELECT k FROM %s WHERE v REGEX 'th.'"), row(1));
        assertRows(execute("SELECT k FROM %s WHERE v FUZZY 'teh'~1"), row(1));
        assertRows(execute("SELECT k FROM %s WHERE a TOKEN_FUZZY 'teh'~1"), row(1));
        assertRows(execute("SELECT k FROM %s WHERE a TOKEN_REGEX 'th.'"), row(1));
    }

    @Test
    public void testExpiredTerms() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, a text)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        createIndex("CREATE INDEX ON %s(a) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        QueryProcessor.executeInternalWithNowInSec(formatQuery("INSERT INTO %s (k,v,a) VALUES (1,'the','THE cat') USING TTL 1"),
                                                   FBUtilities.nowInSeconds() - 10);
        flush();
        assertEmpty(execute("SELECT k FROM %s WHERE v REGEX 'th.'"));
        assertEmpty(execute("SELECT k FROM %s WHERE v FUZZY 'teh'~1"));
        assertEmpty(execute("SELECT k FROM %s WHERE a TOKEN_FUZZY 'teh'~1"));
        assertEmpty(execute("SELECT k FROM %s WHERE a TOKEN_REGEX 'th.'"));
    }

    @Test
    public void testInvalidRestrictions() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, a text, raw text, n int, b blob, l list<text>)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        createIndex("CREATE INDEX ON %s(a) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE INDEX ON %s(b) USING 'sai'");

        assertInvalidMessage("BETWEEN is not supported on blob columns", "SELECT * FROM %s WHERE b BETWEEN 0x00 AND 0x01 ALLOW FILTERING");
        assertInvalidMessage("BETWEEN is not supported on analyzed column a", "SELECT * FROM %s WHERE a BETWEEN 'a' AND 'z' ALLOW FILTERING");
        assertInvalidMessage("BETWEEN is not supported on list<text> columns", "SELECT * FROM %s WHERE l BETWEEN ['a'] AND ['b'] ALLOW FILTERING");
        assertInvalidMessage("REGEX is not supported on column a. Use TOKEN_REGEX to match analyzed tokens.",
                             "SELECT * FROM %s WHERE a REGEX 'abc' ALLOW FILTERING");
        assertInvalidMessage("FUZZY is not supported on column a. Use TOKEN_FUZZY to match analyzed tokens.",
                             "SELECT * FROM %s WHERE a FUZZY 'abc' ALLOW FILTERING");
        assertInvalidMessage("TOKEN_REGEX requires an analyzed text index on v. Use REGEX to match whole values.",
                             "SELECT * FROM %s WHERE v TOKEN_REGEX 'abc' ALLOW FILTERING");
        assertInvalidMessage("TOKEN_REGEX requires an analyzed text index on raw. Use REGEX to match whole values.",
                             "SELECT * FROM %s WHERE raw TOKEN_RLIKE 'abc' ALLOW FILTERING");
        assertInvalidMessage("TOKEN_FUZZY requires an analyzed text index on v. Use FUZZY to match whole values.",
                             "SELECT * FROM %s WHERE v TOKEN_FUZZY 'abc'~1 ALLOW FILTERING");
        assertInvalidMessage("TOKEN_FUZZY requires an analyzed text index on raw. Use FUZZY to match whole values.",
                             "SELECT * FROM %s WHERE raw TOKEN_FUZZY 'abc'~1 ALLOW FILTERING");
        assertInvalidMessage("TOKEN_FUZZY requires a single analyzed term", "SELECT * FROM %s WHERE a TOKEN_FUZZY 'red shoe'");
        assertInvalidMessage("TOKEN_FUZZY requires a single analyzed term", "SELECT * FROM %s WHERE a TOKEN_FUZZY '!'");
        assertInvalidMessage("on column v: The edit limit must be between 0 and 2", "SELECT * FROM %s WHERE v FUZZY 'abc'~-1");
        assertInvalidMessage("on column v: The edit limit must be between 0 and 2", "SELECT * FROM %s WHERE v FUZZY ?~?", "abc", 3);
        assertInvalidMessage("on column a: The edit limit must be between 0 and 2", "SELECT * FROM %s WHERE a TOKEN_FUZZY 'abc'~-1");
        assertInvalidMessage("on column a: The edit limit must be between 0 and 2", "SELECT * FROM %s WHERE a TOKEN_FUZZY ?~?", "abc", 3);
        assertInvalidMessage("Invalid null, empty or unset edit limit for FUZZY on column v",
                             "SELECT * FROM %s WHERE v FUZZY ?~?", "abc", unset());
        assertInvalidMessage("Invalid null, empty or unset edit limit for TOKEN_FUZZY on column a",
                             "SELECT * FROM %s WHERE a TOKEN_FUZZY ?~?", "abc", unset());
        for (String op : new String[]{ "TOKEN_REGEX", "TOKEN_FUZZY" })
        {
            assertInvalidMessage(op + " requires a text or ascii column", "SELECT * FROM %s WHERE n " + op + " 1 ALLOW FILTERING");
            assertInvalidMessage(op + " requires a text or ascii column", "SELECT * FROM %s WHERE l " + op + " 'a' ALLOW FILTERING");
            assertInvalidMessage("Invalid null or unset value for " + op + " on column a",
                                 "SELECT * FROM %s WHERE a " + op + " ?", (Object) null);
            assertInvalidExactMessage(op + " requires an analyzed text index on a",
                                      "UPDATE %s SET n = 1 WHERE k = 1 AND a " + op + " 'a'");
            assertInvalidExactMessage(op + " requires an analyzed text index on a",
                                      "DELETE FROM %s WHERE k = 1 AND a " + op + " 'a'");
            assertInvalidExactMessage(op + " requires an analyzed text index on a",
                                      "CREATE MATERIALIZED VIEW " + KEYSPACE + ".token_pattern_view AS SELECT * FROM %s " +
                                      "WHERE k IS NOT NULL AND a " + op + " 'a' PRIMARY KEY (k)");
        }
        assertInvalidMessage("TOKEN_REGEX is not supported on primary key column k",
                             "SELECT * FROM %s WHERE k TOKEN_REGEX 'a' ALLOW FILTERING");
        assertInvalidMessage("TOKEN_FUZZY is not supported on primary key column k",
                             "SELECT * FROM %s WHERE k TOKEN_FUZZY 'a' ALLOW FILTERING");
        for (String op : new String[]{ "REGEX", "FUZZY" })
        {
            assertInvalidMessage(op + " requires a text or ascii column", "SELECT * FROM %s WHERE n " + op + " 1 ALLOW FILTERING");
            assertInvalidMessage(op + " requires a text or ascii column", "SELECT * FROM %s WHERE l " + op + " 'a' ALLOW FILTERING");
            assertInvalidMessage("Invalid null or unset value for " + op + " on column v",
                                 "SELECT * FROM %s WHERE v " + op + " ?", (Object) null);
            assertInvalidMessage("v cannot be restricted by more than one relation if it includes a " + op,
                                 "SELECT * FROM %s WHERE v " + op + " 'a' AND v != 'b'");
            assertInvalidMessage("ALLOW FILTERING", "SELECT * FROM %s WHERE raw " + op + " 'a'");
            assertInvalidMessage(op + " is not supported on column v", "UPDATE %s SET n = 1 WHERE k = 1 AND v " + op + " 'a'");
            assertInvalidMessage(op + " is not supported on column v", "DELETE FROM %s WHERE k = 1 AND v " + op + " 'a'");
            assertInvalidMessage("is not supported in the filter of a materialized view",
                                 "CREATE MATERIALIZED VIEW " + KEYSPACE + ".pattern_view AS SELECT * FROM %s " +
                                 "WHERE k IS NOT NULL AND v " + op + " 'a' PRIMARY KEY (k)");
        }
    }

    @Test
    public void testTokenRegexAndTokenFuzzy() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, folded text, a ascii)");
            createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE INDEX ON %s(folded) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
            createIndex("CREATE INDEX ON %s(a) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");

            execute("INSERT INTO %s (k, body, folded, a) VALUES (1, 'Error err101 and error202', 'Error', 'Alpha')");
            execute("INSERT INTO %s (k, body, folded, a) VALUES (2, 'warning a', 'a', 'Beta')");
            execute("INSERT INTO %s (k, body, folded, a) VALUES (3, '!!!', '', '')");
            execute("INSERT INTO %s (k, body, folded, a) VALUES (4, '', 'emptyish', 'Gamma')");
            execute("INSERT INTO %s (k) VALUES (5)");

            beforeAndAfterFlush(() -> {
                // TOKEN_REGEX compares the expression as written against stored tokens with no case folding.
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_REGEX 'err.*'"), row(1));
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_RLIKE 'err(or)?[0-9]{3}'"), row(1));
                assertEmpty(execute("SELECT k FROM %s WHERE body TOKEN_REGEX 'Err.*'"));
                assertEmpty(execute("SELECT k FROM %s WHERE body TOKEN_RLIKE 'ERR.*'"));
                assertRows(execute("SELECT k FROM %s WHERE folded TOKEN_REGEX 'err.*'"), row(1));
                assertEmpty(execute("SELECT k FROM %s WHERE folded TOKEN_REGEX 'Err.*'"));
                assertRows(execute("SELECT k FROM %s WHERE a TOKEN_REGEX 'alp.*'"), row(1));
                assertEmpty(execute("SELECT k FROM %s WHERE a TOKEN_REGEX 'Alp.*'"));

                // Empty string never counts as a token, even when the regex accepts "".
                for (String col : new String[]{ "body", "folded", "a" })
                {
                    assertEmpty(execute("SELECT k FROM %s WHERE " + col + " TOKEN_REGEX ''"));
                    assertEmpty(execute("SELECT k FROM %s WHERE " + col + " TOKEN_REGEX '[^\\w\\W]'"));
                }
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE body TOKEN_REGEX '.*'"), row(1), row(2));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body TOKEN_REGEX '.*')"), row(3), row(4), row(5));
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_REGEX 'a?'"), row(2));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body TOKEN_REGEX 'a?')"), row(1), row(3), row(4), row(5));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body TOKEN_REGEX '')"), row(1), row(2), row(3), row(4), row(5));

                // Non-tokenizing index stores '' for row 3, which must not match TOKEN_REGEX.
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE folded TOKEN_REGEX '.*'"), row(1), row(2), row(4));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (folded TOKEN_REGEX '.*')"), row(3), row(5));
                assertRows(execute("SELECT k FROM %s WHERE folded TOKEN_REGEX 'a?'"), row(2));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (folded TOKEN_REGEX 'a?')"), row(1), row(3), row(4), row(5));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE a TOKEN_REGEX '.*'"), row(1), row(2), row(4));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (a TOKEN_REGEX '.*')"), row(3), row(5));

                // TOKEN_FUZZY normalizes the query term and matches any indexed token within the edit limit.
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'EROR'~1"), row(1));
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY ?~?", "wrnaing", 2), row(2));
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'err102'~1"), row(1));
                assertEmpty(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'eror'~0"));
                assertRows(execute("SELECT k FROM %s WHERE folded TOKEN_FUZZY 'eror'~1"), row(1));
                assertRows(execute("SELECT k FROM %s WHERE a TOKEN_FUZZY 'alpa'~1"), row(1));

                // Multiple predicates on the same column and BM25 composition.
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_REGEX 'err[0-9]+' AND body TOKEN_FUZZY 'eror'~1"), row(1));
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_REGEX 'err.*' AND body TOKEN_LIKE 'and'"), row(1));
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_REGEX 'err.*' ORDER BY body BM25 OF 'error' LIMIT 5"), row(1));
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'eror'~1 ORDER BY body BM25 OF 'error' LIMIT 5"), row(1));
            });

            // Updates and deletes remove stale tokens.
            execute("UPDATE %s SET body = 'clean' WHERE k = 1");
            execute("DELETE FROM %s WHERE k = 2");
            beforeAndAfterFlush(() -> {
                assertEmpty(execute("SELECT k FROM %s WHERE body TOKEN_REGEX 'err.*'"));
                assertEmpty(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'eror'~1"));
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_REGEX 'cle.*'"), row(1));
                assertRows(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'clena'~1"), row(1));
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body TOKEN_REGEX '.*')"), row(3), row(4), row(5));
            });
        }
    }

    @Test
    public void testDualIndexTokenOrdering() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
            createIndex("CREATE INDEX ON %s(v) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");

            execute("INSERT INTO %s (k, v) VALUES (1, 'zebra err101')");
            execute("INSERT INTO %s (k, v) VALUES (2, 'alpha err202')");
            execute("INSERT INTO %s (k, v) VALUES (3, 'middle error')");
            execute("INSERT INTO %s (k, v) VALUES (4, 'beta warning')");

            beforeAndAfterFlush(() -> {
                assertRows(execute("SELECT k FROM %s WHERE v TOKEN_LIKE 'err%%' ORDER BY v ASC LIMIT 5"), row(2), row(3), row(1));
                assertRows(execute("SELECT k FROM %s WHERE v TOKEN_REGEX 'err.*' ORDER BY v ASC LIMIT 5"), row(2), row(3), row(1));
                assertRows(execute("SELECT k FROM %s WHERE v TOKEN_RLIKE 'err[0-9]+' ORDER BY v ASC LIMIT 5"), row(2), row(1));
                assertRows(execute("SELECT k FROM %s WHERE v TOKEN_FUZZY 'eror'~1 ORDER BY v ASC LIMIT 5"), row(3));
                assertRows(execute("SELECT k FROM %s WHERE v TOKEN_REGEX 'err.*' ORDER BY v DESC LIMIT 2"), row(1), row(3));
                assertRows(execute("SELECT k FROM %s WHERE v TOKEN_REGEX 'err.*' AND v TOKEN_FUZZY 'alpha'~0 ORDER BY v ASC LIMIT 5"), row(2));
                assertInvalidMessage("v cannot be restricted by more than one relation",
                                     "SELECT k FROM %s WHERE v TOKEN_REGEX 'err.*' AND v > 'a' ORDER BY v ASC LIMIT 5");
                assertInvalidMessage("cannot be restricted by both an equality and an inequality relation",
                                     "SELECT k FROM %s WHERE v > 'a' AND v TOKEN_REGEX 'err.*' ORDER BY v ASC LIMIT 5");
            });
        }
    }

    private void assertInvalidExactMessage(String expected, String query) throws Throwable
    {
        try
        {
            execute(query);
            throw new AssertionError("Expected InvalidRequestException for: " + query);
        }
        catch (InvalidRequestException e)
        {
            assertEquals(expected, e.getMessage());
        }
    }
}
