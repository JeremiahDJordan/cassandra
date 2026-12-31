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

import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.gms.FakePeer;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.analyzer.PhraseModel;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.io.filesystem.NetworkFileSystem;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.lucene.index.CorruptIndexException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertTrue;

public class FormatJAPhraseTest extends SAITester
{
    private static final String CREATE_INDEX = "CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = ";
    private static final String OPTIONS = "{'index_analyzer': 'standard', 'positions': 'true'}";
    private static final String SELECT = "SELECT id FROM %s WHERE body : ?";
    private StorageCompatibilityMode savedMode;

    @Before
    public void setUp()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void tearDown()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        ChunksInUse.assertNone();
    }

    @Test
    public void testPhraseAndProximity() throws Throwable
    {
        createTable("CREATE TABLE %s (bucket int, id int, body text, PRIMARY KEY (bucket, id))");
        disableCompaction();
        createIndex(CREATE_INDEX + "{'index_analyzer': 'standard', 'positions': 'true', 'compression': '{\"class\":\"LZ4Compressor\"}'}");

        Random random = new Random(712391);
        String[] words = { "red", "shoe", "blue", "sand", "tree" };
        String[] bodies = new String[640];
        for (int i = 0; i < bodies.length; i++)
        {
            StringBuilder text = new StringBuilder();
            for (int j = 0; j < 14; j++)
                text.append(words[random.nextInt(words.length)]).append(' ');
            if (i < 96)
                text.append("rare rare rare ");
            if (i == 150)
                text.append("unique suffix");
            bodies[i] = text.toString();
            execute("INSERT INTO %s (bucket, id, body) VALUES (0, ?, ?)", i, bodies[i]);
        }
        assertPhrases(bodies);
        flush();
        assertPhrases(bodies);

        for (int i = 0; i < 40; i++)
        {
            bodies[i] = i % 2 == 0 ? "red shoe" : "shoe red";
            execute("UPDATE %s SET body = ? WHERE bucket = 0 AND id = ?", bodies[i], i);
        }
        execute("DELETE FROM %s WHERE bucket = 0 AND id >= 41 AND id <= 55");
        for (int i = 41; i <= 55; i++)
            bodies[i] = null;
        execute("DELETE body FROM %s WHERE bucket = 0 AND id = 80");
        bodies[80] = null;
        execute("DELETE FROM %s WHERE bucket = 0 AND id = 150");
        bodies[150] = null;
        assertPhrases(bodies);
        flush();
        assertPhrases(bodies);
        FormatJAParityTest.compactWithMode(this, savedMode);
        assertPhrases(bodies);
    }

    private void assertPhrases(String[] bodies)
    {
        for (String phrase : new String[]{ "red shoe", "red red shoe", "rare rare", "unique suffix" })
        {
            List<String> terms = List.of(phrase.split(" "));
            for (int slop : new int[]{ 0, 1, 2, 5 })
            {
                List<Object[]> expected = new ArrayList<>();
                for (int i = 0; i < bodies.length; i++)
                {
                    if (bodies[i] != null && PhraseModel.contains(List.of(bodies[i].split(" ")), terms, slop))
                        expected.add(row(i));
                }
                String query = "\"" + phrase + "\"~" + slop;
                assertRowsIgnoringOrder(execute(SELECT, query), expected.toArray(new Object[0][]));
                assertRows(execute("SELECT COUNT(*) FROM %s WHERE body : ?", query), row((long) expected.size()));
            }
        }
    }

    @Test
    public void testSlopWithReorderedAndRepeatedTerms() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        createIndex(CREATE_INDEX + OPTIONS);
        String[] bodies = { "red shoe", "red leather shoe", "c b a", "b a c", "a b", "a b a", "a x b a", "b a a" };
        for (int i = 0; i < bodies.length; i++)
            execute("INSERT INTO %s (id, body) VALUES (?, ?)", i, bodies[i]);
        execute("INSERT INTO %s (id) VALUES (8)");

        beforeAndAfterFlush(() -> {
            assertEmpty(execute(SELECT, "\"shoe red\"~1"));
            assertRows(execute(SELECT, "\"shoe red\"~2"), row(0));
            assertRowsIgnoringOrder(execute(SELECT, "\"shoe red\"~3"), row(0), row(1));
            assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE NOT (body : '\"shoe red\"~2')"),
                                    row(1), row(2), row(3), row(4), row(5), row(6), row(7), row(8));

            assertRows(execute(SELECT, "\"a b c\"~2"), row(3));
            assertRows(execute(SELECT, "\"a b c\"~3"), row(3));
            assertRowsIgnoringOrder(execute(SELECT, "\"a b c\"~4"), row(2), row(3));

            assertRows(execute(SELECT, "\"a b a\""), row(5));
            assertRowsIgnoringOrder(execute(SELECT, "\"a b a\"~1"), row(5), row(6));
            assertRowsIgnoringOrder(execute(SELECT, "\"a b a\"~2"), row(5), row(6), row(7));
            assertRowsIgnoringOrder(execute(SELECT, "\"a b a\"~65535"), row(5), row(6), row(7));
        });
    }

    @Test
    public void testZeroIncrementAnalyzer() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        createIndex(CREATE_INDEX + "{'index_analyzer': '{\"tokenizer\":{\"name\":\"whitespace\"}," +
                    "\"filters\":[{\"name\":\"keywordrepeat\"},{\"name\":\"porterstem\"}]}', 'positions': 'true'}");
        execute("INSERT INTO %s (id, body) VALUES (0, 'run')");
        execute("INSERT INTO %s (id, body) VALUES (1, 'run run')");
        execute("INSERT INTO %s (id, body) VALUES (2, 'running running')");
        execute("INSERT INTO %s (id, body) VALUES (3, 'red running')");
        execute("INSERT INTO %s (id, body) VALUES (4, 'red running running')");
        execute("INSERT INTO %s (id, body) VALUES (5, 'run red run')");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute(SELECT, "\"run\""), row(0), row(1), row(2), row(3), row(4), row(5));
            assertRowsIgnoringOrder(execute(SELECT, "\"run run\""), row(1), row(2), row(4));
            assertRowsIgnoringOrder(execute(SELECT, "\"run run\"~1"), row(1), row(2), row(4), row(5));
            assertRowsIgnoringOrder(execute(SELECT, "\"run run\"~3"), row(1), row(2), row(4), row(5));
            assertRows(execute(SELECT, "\"run red run\""), row(5));
            assertRows(execute(SELECT, "\"run red run\"~1"), row(5));
            assertRowsIgnoringOrder(execute(SELECT, "\"run red run\"~2"), row(4), row(5));
            assertRowsIgnoringOrder(execute(SELECT, "\"run red run\"~3"), row(4), row(5));
            assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE NOT (body : '\"run red run\"~2')"),
                                    row(0), row(1), row(2), row(3));
        });
    }

    @Test
    public void testSameMemtableUpdatesAndRanking()
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text, tag int)");
        createIndex(CREATE_INDEX + OPTIONS);
        createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (id, body, tag) VALUES (1, 'red shoe', 1)");
        execute("INSERT INTO %s (id, body, tag) VALUES (2, 'red leather shoe', 2)");
        execute("INSERT INTO %s (id, body, tag) VALUES (3, 'RED shoe in a shop', 2)");
        execute("INSERT INTO %s (id, body, tag) VALUES (4, 'shoe red', 1)");
        assertRowsIgnoringOrder(execute(SELECT, "\"red shoe\""), row(1), row(3));
        execute("UPDATE %s SET body = 'shoe red' WHERE id = 1");
        execute("UPDATE %s SET body = 'red shoe' WHERE id = 4");
        execute("INSERT INTO %s (id, body, tag) VALUES (5, 'to be or not to be', 3)");
        execute("INSERT INTO %s (id, body, tag) VALUES (6, 'to be or not', 3)");

        for (int i = 0; i < 2; i++)
        {
            if (i == 1)
                flush();
            assertRowsIgnoringOrder(execute(SELECT, "red shoe"), row(1), row(2), row(3), row(4));
            assertRows(execute(SELECT, "\"to be or not to be\""), row(5));
            assertRows(execute("SELECT id FROM %s WHERE body : '\"red shoe\"' AND tag = 2"), row(3));
            assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body : '\"red shoe\"' OR tag = 1"), row(1), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body : '\"red shoe\"' OR body : '\"red leather\"'"), row(2), row(3), row(4));
            String ordered = "SELECT id FROM %s WHERE body : '\"red shoe\"' ORDER BY body BM25 OF 'red' LIMIT 2";
            assertRows(execute(ordered), row(4), row(3));
            assertRows(execute(ordered + FILTER_THEN_SORT), row(4), row(3));
            assertRows(execute(ordered + SORT_THEN_FILTER), row(4), row(3));
        }
    }

    @Test
    public void testStopWordGaps()
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body varchar)");
        createIndex(CREATE_INDEX + "{'index_analyzer': 'english', 'positions': 'true'}");
        execute("INSERT INTO %s (id, body) VALUES (1, 'red the shoe')");
        execute("INSERT INTO %s (id, body) VALUES (2, 'red shoe')");
        execute("INSERT INTO %s (id, body) VALUES (3, 'red leather shoe')");
        for (int i = 0; i < 2; i++)
        {
            if (i == 1)
                flush();
            assertRows(execute(SELECT, "\"red shoe\""), row(2));
            assertRowsIgnoringOrder(execute(SELECT, "\"red the shoe\""), row(1), row(3));
            assertRowsIgnoringOrder(execute(SELECT, "\"red shoe\"~1"), row(1), row(2), row(3));
            assertRowsIgnoringOrder(execute(SELECT, "\"red the shoe\"~1"), row(1), row(2), row(3));
            assertRows(execute(SELECT, "\"the\""));
        }
    }

    @Test
    public void testSeparateQueryAnalyzer()
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        execute("INSERT INTO %s (id, body) VALUES (1, 'RED, shoe')");
        execute("INSERT INTO %s (id, body) VALUES (2, 'RED leather shoe')");
        flush();
        createIndex(CREATE_INDEX + "{'index_analyzer': 'standard', 'query_analyzer': 'whitespace', 'positions': 'true'}");
        assertRows(execute(SELECT, "\"red shoe\""), row(1));
        assertRows(execute(SELECT, "\"RED shoe\""));
        assertRowsIgnoringOrder(execute(SELECT, "\"red shoe\"~1"), row(1), row(2));
    }

    @Test
    public void testExistingOlderComponents()
    {
        SAIUtil.setCurrentVersion(Version.GA);
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text, tag int)");
        createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (id, body, tag) VALUES (0, 'red shoe', 1)");
        flush();
        SAIUtil.setCurrentVersion(Version.JA);
        assertInvalidMessage("Rewrite existing SAI indexes", CREATE_INDEX + OPTIONS);
    }

    @Test
    public void testInvalidOptionsAndQueries()
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text, number int, tags list<text>, vec vector<float, 3>)");
        assertInvalidMessage("true or false", CREATE_INDEX + "{'positions': 'yes'}");
        assertInvalidMessage("analyzed text", CREATE_INDEX + "{'positions': 'true'}");
        for (String column : new String[]{ "number", "tags", "vec" })
            assertInvalidMessage("analyzed text", CREATE_INDEX.replace("(body)", "(" + column + ")") + OPTIONS);

        SAIUtil.setCurrentVersion(Version.GA);
        assertInvalidMessage("format JA", CREATE_INDEX + OPTIONS);
        createIndex(CREATE_INDEX + "{'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (id, body) VALUES (0, 'shoe red')");
        flush();
        assertRows(execute(SELECT, "\"red shoe\""), row(0));
        assertRows(execute(SELECT, "red shoe"), row(0));

        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        createIndex(CREATE_INDEX + OPTIONS);
        for (String slop : new String[]{ "-1", "65536", "99999999999999", "1.2", "x", "" })
            assertInvalidMessage("slop", SELECT, "\"red shoe\"~" + slop);
        assertInvalidMessage("Missing closing quote", SELECT, "\"red shoe");
        assertInvalidMessage("Unexpected text after the closing quote", SELECT, "\"red shoe\" sale");
    }

    @Test
    public void testQuotesOnAnalyzedIndexWithoutPositions() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            for (String options : new String[]{ "{'index_analyzer': 'standard'}",
                                                "{'index_analyzer': 'standard', 'positions': 'false'}",
                                                "{'index_analyzer': 'standard', 'equals_behaviour_when_analyzed': 'match'}" })
            {
                createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
                createIndex(CREATE_INDEX + options);
                execute("INSERT INTO %s (id, body) VALUES (1, 'red shoe')");
                execute("INSERT INTO %s (id, body) VALUES (2, 'shoe red')");
                execute("INSERT INTO %s (id, body) VALUES (3, 'red leather')");
                beforeAndAfterFlush(() -> {
                    for (String value : new String[]{ "\"red shoe\"", "\"red shoe", "\"red\" shoe" })
                    {
                        assertRowsIgnoringOrder(execute(SELECT, value), row(1), row(2));
                        assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body = ?", value), row(1), row(2));
                        assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body IN (?, 'blue')", value), row(1), row(2));
                        assertRows(execute("SELECT id FROM %s WHERE body != ? ALLOW FILTERING", value), row(3));
                    }
                });
            }

            createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
            createIndex(CREATE_INDEX + "{'case_sensitive': 'false'}");
            execute("INSERT INTO %s (id, body) VALUES (1, '\"Bob\"')");
            execute("INSERT INTO %s (id, body) VALUES (2, '\"BOB\"')");
            execute("INSERT INTO %s (id, body) VALUES (3, 'Bob')");
            beforeAndAfterFlush(() -> {
                assertRowsIgnoringOrder(execute(SELECT, "\"Bob\""), row(1), row(2));
                assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body = '\"Bob\"'"), row(1), row(2));
                assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body IN ('\"Bob\"', 'red')"), row(1), row(2));
                assertRows(execute("SELECT id FROM %s WHERE body != '\"Bob\"' ALLOW FILTERING"), row(3));
            });
        }
    }

    @Test
    public void testEqualityOnPhrases() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text, tag int)");
        createIndex(CREATE_INDEX + "{'index_analyzer': 'standard', 'positions': 'true', 'equals_behaviour_when_analyzed': 'match'}");
        execute("INSERT INTO %s (id, body, tag) VALUES (1, 'red shoe', 1)");
        execute("INSERT INTO %s (id, body, tag) VALUES (2, 'shoe red', 2)");
        execute("INSERT INTO %s (id, body, tag) VALUES (3, 'red leather shoe', 3)");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT id FROM %s WHERE body = '\"red shoe\"'"), row(1));
            assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body = '\"red shoe\"~1'"), row(1), row(3));
            assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body = 'red shoe'"), row(1), row(2), row(3));

            assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body IN ('\"red shoe\"', '\"shoe red\"')"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body IN ('\"red shoe\"', 'blue') OR tag = 2 ALLOW FILTERING"), row(1), row(2));

            assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE body != '\"red shoe\"' ALLOW FILTERING"), row(2), row(3));
            assertRowsIgnoringOrder(executeInternal("SELECT id FROM %s WHERE body != '\"red shoe\"' ALLOW FILTERING"), row(2), row(3));
            assertRows(execute("SELECT id FROM %s WHERE body != '\"red shoe\"~1' ALLOW FILTERING"), row(2));
            assertEmpty(execute("SELECT id FROM %s WHERE body != 'red shoe' ALLOW FILTERING"));
            assertRows(execute("SELECT id FROM %s WHERE body NOT IN ('\"red shoe\"', '\"red leather\"') ALLOW FILTERING"), row(2));
        });
    }

    @Test
    public void testPrimaryKeyColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (body text, k int, c text, PRIMARY KEY ((body, k), c))");
        createIndex(CREATE_INDEX + OPTIONS);
        createIndex(CREATE_INDEX.replace("(body)", "(c)") + OPTIONS);
        for (String value : new String[]{ "red shoe", "shoe red", "\"red shoe\"" })
            execute("INSERT INTO %s (body, k, c) VALUES (?, 0, ?)", value, value);
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT body FROM %s WHERE body : '\"red shoe\"'"), row("red shoe"), row("\"red shoe\""));
            assertRows(execute("SELECT body FROM %s WHERE body = '\"red shoe\"' AND k = 0"), row("\"red shoe\""));
            assertRowsIgnoringOrder(execute("SELECT body FROM %s WHERE body = '\"red shoe\"'"),
                                    row("red shoe"), row("shoe red"), row("\"red shoe\""));
            assertInvalidMessage("because it is a clustering column", "SELECT body FROM %s WHERE c : '\"red shoe\"'");
            assertRows(execute("SELECT body FROM %s WHERE c = '\"red shoe\"'"), row("\"red shoe\""));
        });
    }

    @Test
    public void testPostingListsLargerThanInlineLimit() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        createIndex(CREATE_INDEX + OPTIONS);
        // more occurrences in a row than an inline list has bytes
        execute("INSERT INTO %s (id, body) VALUES (0, ?)", "blue ".repeat(V10PostingsWriter.MAX_INLINE_BYTES + 1) + "sand");
        // fewer occurrences, whose position deltas take two bytes each
        int rows = V10PostingsWriter.MAX_INLINE_BYTES / 2 + 1;
        Object[][] expected = new Object[rows][];
        for (int i = 0; i < rows; i++)
        {
            execute("INSERT INTO %s (id, body) VALUES (?, ?)", i + 1, "filler ".repeat(200) + "red shoe");
            expected[i] = row(i + 1);
        }
        beforeAndAfterFlush(() -> {
            assertRows(execute(SELECT, "\"blue blue sand\""), row(0));
            assertEmpty(execute(SELECT, "\"sand blue\""));
            assertRowsIgnoringOrder(execute(SELECT, "\"red shoe\""), expected);
            assertRowsIgnoringOrder(execute(SELECT, "\"filler red shoe\""), expected);
            assertEmpty(execute(SELECT, "\"shoe red\""));
        });
    }

    /**
     * The words of a union are looked up together, and their posting lists are too long to be kept beside the terms.
     */
    @Test
    public void testUnionsOfWordsWithLongPostingLists() throws Throwable
    {
        for (boolean hasPositions : new boolean[]{ true, false })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, body text, tag int)");
            disableCompaction();
            createIndex(CREATE_INDEX + "{'index_analyzer': 'standard', 'equals_behaviour_when_analyzed': 'match', 'positions': '" + hasPositions + "'}");
            createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");
            String[] bodies = { "red shoe", "blue shoe", "red hat", "green hat" };
            int rows = 4 * (V10PostingsWriter.MAX_INLINE_ROWS + 45);
            // the second SSTable has the same words
            for (int sstable = 0; sstable < 2; sstable++)
            {
                for (int i = 0; i < rows; i++)
                    execute("INSERT INTO %s (id, body, tag) VALUES (?, ?, ?)", i, bodies[i % 4], i % 8);
                beforeAndAfterFlush(() -> assertUnions(rows));
            }
            FormatJAParityTest.compactWithMode(this, savedMode);
            assertUnions(rows);
        }
    }

    private void assertUnions(int rows)
    {
        assertUnion("body : 'red' OR body : 'blue'", rows, i -> i % 4 != 3);
        assertUnion("body IN ('red', 'blue')", rows, i -> i % 4 != 3);
        assertUnion("body : 'red' OR body : 'missing'", rows, i -> i % 2 == 0);
        assertUnion("body : 'red' OR body : 'blue' OR body : 'green'", rows, i -> true);
        assertUnion("body : 'red shoe' OR body : 'green hat'", rows, i -> i % 4 == 0 || i % 4 == 3);
        assertUnion("body : 'blue' OR body TOKEN_LIKE 'gr%%'", rows, i -> i % 4 == 1 || i % 4 == 3);
        assertUnion("(body : 'red' OR body : 'blue') AND tag = 1", rows, i -> i % 8 == 1);
        assertUnion("body : 'blue' OR tag IN (0, 3)", rows, i -> i % 4 == 1 || i % 8 == 0 || i % 8 == 3);
        assertThat(execute("SELECT id FROM %s WHERE body : 'red' OR body : 'blue' ORDER BY body BM25 OF 'shoe' LIMIT 5").size()).isEqualTo(5);
    }

    private void assertUnion(String condition, int rows, IntPredicate isWanted)
    {
        Object[][] expected = IntStream.range(0, rows).filter(isWanted).mapToObj(i -> row(i)).toArray(Object[][]::new);
        assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE " + condition), expected);
        assertRows(execute("SELECT COUNT(*) FROM %s WHERE " + condition), row((long) expected.length));
        assertThat(execute("SELECT id FROM %s WHERE " + condition + " LIMIT 3").size()).isEqualTo(3);
    }

    @Test
    public void testRankingBySingleRowTerms() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        disableCompaction();
        createIndex(CREATE_INDEX + OPTIONS);
        execute("INSERT INTO %s (id, body) VALUES (1, 'red shoe blue sand')");
        flush();
        execute("INSERT INTO %s (id, body) VALUES (2, 'red red red sand')");
        flush();
        execute("INSERT INTO %s (id, body) VALUES (3, 'red red shoe sand')");
        flush();
        assertRows(execute("SELECT id FROM %s ORDER BY body BM25 OF 'red' LIMIT 3"), row(2), row(3), row(1));
    }

    @Test
    public void testSearchDuringOverwrites() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        createIndex(CREATE_INDEX + OPTIONS);
        String phrase = "one two three four five six seven eight nine ten eleven twelve";
        execute("INSERT INTO %s (id, body) VALUES (1, ?)", phrase);

        // both values hold the phrase, at different positions
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            Future<?> writes = executor.submit(() -> {
                for (int i = 0; i < 10000; i++)
                    execute("INSERT INTO %s (id, body) VALUES (1, ?)", i % 2 == 0 ? "zero " + phrase : phrase);
            });
            while (!writes.isDone())
                assertRows(execute(SELECT, '"' + phrase + '"'), row(1));
            writes.get();
        }
        finally
        {
            executor.shutdown();
            assertTrue(executor.awaitTermination(1, TimeUnit.MINUTES));
        }
    }

    /**
     * BM25 searches the terms of a quoted value, and the facets of its rows would search the phrase.
     */
    @Test
    public void testFacetsOfBM25() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        createIndex(CREATE_INDEX + OPTIONS);
        execute("INSERT INTO %s (id, body) VALUES (1, 'red shoe')");
        execute("INSERT INTO %s (id, body) VALUES (2, 'shoe red')");

        String query = "SELECT id FROM %s ORDER BY body BM25 OF '\"red shoe\"' LIMIT 5";
        assertRowCount(execute(query), 2);
        assertInvalidMessage(SelectStatement.FACET_BY_BM25_PHRASE_ERROR, query + " FACET BY id");
        assertRowCount(execute(query.replace("\"", "") + " FACET BY id"), 2);
    }

    @Test
    public void testCompatibilityModesAndPeers() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        String withPositions = CREATE_INDEX.replace("INDEX ON", "INDEX body_idx ON") + OPTIONS;
        String withoutPositions = withPositions.replace("true", "false");

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_1, StorageCompatibilityMode.CASSANDRA_5 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            String message = String.format(StorageAttachedIndex.POSITIONS_OPTION_UNSUPPORTED_IN_COMPATIBILITY_MODE_MESSAGE, mode);
            assertInvalidMessage(message, withPositions);
            assertInvalidMessage(message, withoutPositions);
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        createAndDrop(withPositions);
        createAndDrop(withoutPositions);

        try (FakePeer peer = new FakePeer("127.0.0.2"))
        {
            Set<InetAddressAndPort> peers = Collections.singleton(peer.address);
            String positionsMessage = String.format(StorageAttachedIndex.POSITIONS_UNSUPPORTED_BY_NODES_MESSAGE, "body", peers);
            String optionMessage = String.format(StorageAttachedIndex.POSITIONS_OPTION_UNSUPPORTED_BY_NODES_MESSAGE, "body", peers);

            // unknown to gossip, then on a release without the option
            assertInvalidMessage(positionsMessage, withPositions);
            assertInvalidMessage(optionMessage, withoutPositions);
            peer.alive(true);
            assertInvalidMessage(positionsMessage, withPositions);
            assertInvalidMessage(optionMessage, withoutPositions);

            // a release with the option that writes an older format
            peer.saiPositions(false);
            assertInvalidMessage(positionsMessage, withPositions);
            createAndDrop(withoutPositions);

            peer.saiPositions(true);
            createAndDrop(withPositions);
            createAndDrop(withoutPositions);
        }
    }

    private void createAndDrop(String createIndex)
    {
        createIndex(createIndex);
        dropIndex("DROP INDEX %s.body_idx");
    }

    @Test
    public void testMultiSegmentSSTableWithPositions() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        int rows = 600;
        for (int i = 0; i < rows; i++)
        {
            String body = (i % 3 == 0) ? "red shoe fast"
                                       : (i % 3 == 1) ? "red blue shoe" : "shoe red slow";
            execute("INSERT INTO %s (id, body) VALUES (?, ?)", i, body);
        }
        flush();

        String idxName;
        long original = SegmentBuilder.updateLastValidSegmentRowId(299);
        try
        {
            idxName = createIndex(CREATE_INDEX + OPTIONS);
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(original);
        }

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        IndexContext ctx = ((StorageAttachedIndex) cfs.indexManager.getIndexByName(idxName)).getIndexContext();
        SSTableIndex sstableIndex = ctx.getView().getIndexes().iterator().next();
        List<Segment> segments = sstableIndex.getSegments();
        assertThat(segments.size()).isGreaterThanOrEqualTo(2);

        // Second segment must sit at a non-zero page-aligned offset in POSTING_POSITIONS.
        SegmentMetadata.ComponentMetadata seg0Pos = segments.get(0).metadata.componentMetadatas.getOptional(IndexComponentType.POSTING_POSITIONS);
        SegmentMetadata.ComponentMetadata seg1Pos = segments.get(1).metadata.componentMetadatas.getOptional(IndexComponentType.POSTING_POSITIONS);
        assertThat(seg0Pos).isNotNull();
        assertThat(seg1Pos).isNotNull();
        assertThat(seg1Pos.offset).isGreaterThan(0L);

        // Verify exact phrase, slop phrase, and non-phrase queries across all segments.
        assertThat(execute(SELECT, "\"red shoe\"").size()).isEqualTo(200);
        assertThat(execute(SELECT, "\"red shoe\"~1").size()).isEqualTo(400);
        assertThat(execute(SELECT, "red shoe").size()).isEqualTo(600);

        // Full checksum validation across all components including POSTING_POSITIONS.
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        IndexComponents.ForRead comps = IndexDescriptor.load(sstable, Collections.singleton(ctx)).perIndexComponents(ctx);
        assertThat(comps.isValid(true)).isTrue();
    }

    @Test
    public void testOptionalPostingPositionsComponentAndCorruption() throws Throwable
    {
        // 1. Small table where all terms are freq-1 singletons stored in the leaf trailer so no POSTING_POSITIONS file is created.
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        String idxName = createIndex(CREATE_INDEX + OPTIONS);
        execute("INSERT INTO %s (id, body) VALUES (1, 'red shoe')");
        execute("INSERT INTO %s (id, body) VALUES (2, 'green hat')");
        execute("INSERT INTO %s (id, body) VALUES (3, 'blue sand')");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        IndexContext ctx = ((StorageAttachedIndex) cfs.indexManager.getIndexByName(idxName)).getIndexContext();
        assertThat(V10OnDiskFormat.instance.openFilesPerIndex(ctx)).isEqualTo(5);

        SSTableReader smallSstable = cfs.getLiveSSTables().iterator().next();
        IndexDescriptor smallDesc = IndexDescriptor.load(smallSstable, Collections.singleton(ctx));
        IndexComponents.ForRead smallComps = smallDesc.perIndexComponents(ctx);
        assertThat(smallComps.has(IndexComponentType.POSTING_POSITIONS)).isFalse();
        assertThat(smallComps.isValid(true)).isTrue();
        assertRows(execute(SELECT, "\"red shoe\""), row(1));

        // 2. All-inline multi-occurrence table where rows stay inline in TERMS_DATA while positions
        //    stream to POSTING_POSITIONS and phrase search prefetches both inline ranges.
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        String inlineIdx = createIndex(CREATE_INDEX + OPTIONS);
        for (int i = 0; i < 12; i++)
            execute("INSERT INTO %s (id, body) VALUES (?, ?)", i, i % 2 == 0 ? "amber fox" : "fox amber");
        flush();

        ColumnFamilyStore inlCfs = getCurrentColumnFamilyStore();
        IndexContext inlCtx = ((StorageAttachedIndex) inlCfs.indexManager.getIndexByName(inlineIdx)).getIndexContext();
        SSTableReader inlSstable = inlCfs.getLiveSSTables().iterator().next();
        IndexComponents.ForRead inlComps = IndexDescriptor.load(inlSstable, Collections.singleton(inlCtx)).perIndexComponents(inlCtx);
        assertThat(inlComps.has(IndexComponentType.POSTING_POSITIONS)).isTrue();
        assertThat(inlComps.isValid(true)).isTrue();
        assertThat(execute(SELECT, "\"amber fox\"").size()).isEqualTo(6);

        // 3. Larger table exceeding inline row limit so POSTING_POSITIONS is created and validated.
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        String bigIdx = createIndex(CREATE_INDEX + OPTIONS);
        for (int i = 0; i < 320; i++)
            execute("INSERT INTO %s (id, body) VALUES (?, ?)", i, i % 2 == 0 ? "red shoe" : "shoe red");
        flush();

        ColumnFamilyStore bigCfs = getCurrentColumnFamilyStore();
        IndexContext bigCtx = ((StorageAttachedIndex) bigCfs.indexManager.getIndexByName(bigIdx)).getIndexContext();
        SSTableReader bigSstable = bigCfs.getLiveSSTables().iterator().next();
        IndexDescriptor bigDesc = IndexDescriptor.load(bigSstable, Collections.singleton(bigCtx));
        IndexComponents.ForRead bigComps = bigDesc.perIndexComponents(bigCtx);
        assertThat(bigComps.has(IndexComponentType.POSTING_POSITIONS)).isTrue();
        assertThat(bigComps.isValid(true)).isTrue();
        assertThat(execute(SELECT, "\"red shoe\"").size()).isEqualTo(160);

        // 4. Truncating POSTING_POSITIONS fails validation and openPerIndexFiles naming the file.
        File posFile = bigComps.get(IndexComponentType.POSTING_POSITIONS).file();
        NetworkFileSystem networkFs = StorageProvider.instance instanceof NetworkStorageProvider
                                      ? NetworkStorageProvider.fileSystem()
                                      : null;
        Path localPosPath = networkFs != null ? networkFs.local(posFile.toPath()) : posFile.toPath();
        byte[] origPos = Files.readAllBytes(localPosPath);
        try
        {
            Files.write(localPosPath, new byte[128], StandardOpenOption.TRUNCATE_EXISTING);
            if (networkFs != null)
                networkFs.emptyFasterLayers();
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            IndexDescriptor truncDesc = IndexDescriptor.load(bigSstable, Collections.singleton(bigCtx));
            IndexComponents.ForRead truncComps = truncDesc.perIndexComponents(bigCtx);
            assertThat(truncComps.isValid(false)).isFalse();
            assertThatThrownBy(() -> V10OnDiskFormat.instance.openPerIndexFiles(truncComps, null))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(CorruptIndexException.class)
                .hasStackTraceContaining(posFile.path());

            // 5. Deleting POSTING_POSITIONS fails validation and openPerIndexFiles naming the missing file.
            Files.delete(localPosPath);
            if (networkFs != null)
                networkFs.emptyFasterLayers();
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            IndexDescriptor missingDesc = IndexDescriptor.load(bigSstable, Collections.singleton(bigCtx));
            IndexComponents.ForRead missingComps = missingDesc.perIndexComponents(bigCtx);
            assertThat(missingComps.has(IndexComponentType.POSTING_POSITIONS)).isFalse();
            assertThat(missingComps.isValid(false)).isFalse();
            assertThatThrownBy(() -> V10OnDiskFormat.instance.openPerIndexFiles(missingComps, null))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(CorruptIndexException.class)
                .hasStackTraceContaining(posFile.path());
        }
        finally
        {
            Files.write(localPosPath, origPos, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            if (networkFs != null)
                networkFs.emptyFasterLayers();
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
        }
    }
}
