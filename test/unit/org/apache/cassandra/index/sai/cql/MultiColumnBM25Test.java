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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.BM25Options;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextScorer;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.json.text.Texts;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SaiSharedRows;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.json.SharedRows;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.plan.MultiColumnBM25Executor;
import org.apache.cassandra.index.sai.plan.QueryView;
import org.apache.cassandra.index.sai.plan.TopKProcessor;
import org.apache.cassandra.index.sai.utils.MultiColumnBM25Query;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithMultiColumnScore;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests multi-column weighted BM25 ordering across memtables, single and multi-SSTable format GA/JA
 * segments, {@code best_fields} vs {@code cross_fields} parity with {@link RankedText}, mixed
 * analyzers, tombstones, live-table hybrid reads, {@code score()}, {@code WHERE} filters,
 * pagination, dropped indexes, and validation.
 */
public class MultiColumnBM25Test extends SAITester
{
    private static final String[] MEMTABLES = { "skiplist", "trie" };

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
        Injections.Hold.releaseAll();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        ChunksInUse.assertNone();
    }

    private void compactWithSavedMode()
    {
        StorageCompatibilityMode current = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        try
        {
            compact();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(current);
        }
    }

    private void createProductTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, brand text, description text, category int, tag text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE CUSTOM INDEX ON %s(brand) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE CUSTOM INDEX ON %s(description) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
    }

    /**
     * Verifies bit-for-bit float score and ordering parity against {@link RankedText} and {@link TextScorer}
     * for both default ({@code best_fields}) and {@code cross_fields} modes, across GA and JA, memtable and SSTable.
     */
    @Test
    public void testExactScoreParityWithRankedText() throws Throwable
    {
        String[][] rows = new String[][]
        {
            { "Velo Air running shoes", "Velo", "Light red shoe for the road" },
            { "Red leather shoes", "Acme", "Classic comfortable wear" },
            { "Shoe polish, red", "Lustre", "Care for leather shoes" },
            { "Running socks", "Velo", "Two red pairs for marathon" },
            { null, "Acme", "Red running shoes without title" },
            { "Red red velo", null, null }
        };

        TextPaths paths = Texts.paths("english", "title", "brand", "description");
        List<TextDocument> jsonDocs = buildJsonDocs(paths, new String[]{ "title", "brand", "description" }, rows);

        Map<String, Float> weighted = new LinkedHashMap<>();
        weighted.put("title", 3.0f);
        weighted.put("brand", 2.0f);
        weighted.put("description", 1.0f);

        Map<String, Float> equalWeights = new LinkedHashMap<>();
        equalWeights.put("title", 1.0f);
        equalWeights.put("brand", 1.0f);
        equalWeights.put("description", 1.0f);

        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createProductTable();
            for (int k = 0; k < rows.length; k++)
            {
                execute("INSERT INTO %s (k, title, brand, description, category) VALUES (?, ?, ?, ?, ?)",
                        k, rows[k][0], rows[k][1], rows[k][2], k % 2);
            }

            beforeAndAfterFlush(() -> {
                assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", true, false,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10");
                assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", true, true,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'type': 'cross_fields'}");
                assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", false, false,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'operator': 'OR'}");
                assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", false, true,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}");
                assertParityWithRankedText(paths, jsonDocs, weighted, "velo running", true, false,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3, brand ^ 2, description) BM25 OF 'velo running' LIMIT 10");
                assertParityWithRankedText(paths, jsonDocs, equalWeights, "red shoes", false, false,
                                           "SELECT k, score() FROM %s ORDER BY (title, brand, description) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'operator': 'OR', 'type': 'best_fields_per_word'}");
                assertParityWithRankedText(paths, jsonDocs, equalWeights, "red shoes", false, true,
                                           "SELECT k, score() FROM %s ORDER BY (title, brand, description) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}");

                // Parity across all four scoring types and tie_breaker against RankedText.
                assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", true, false, 0.3f, false,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'type': 'best_fields_per_word', 'tie_breaker': '0.3'}");
                assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", false, false, 0.5f, false,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'operator': 'OR', 'type': 'best_fields_per_word', 'tie_breaker': '0.5'}");
                assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", true, true, 0.3f, false,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'type': 'cross_fields', 'tie_breaker': '0.3'}");
                assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", false, true, 0.4f, false,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields', 'tie_breaker': '0.4'}");
                assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", true, false, 0.0f, true,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'type': 'best_fields'}");
                assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", false, false, 0.0f, true,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'operator': 'OR', 'type': 'best_fields'}");
                assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", false, false, 1.0f, false,
                                           "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'operator': 'OR', 'type': 'most_fields'}");

                // With tie_breaker 1.0 the best column still adds its smallest part if the matched words are counted.
                for (boolean crossFields : new boolean[]{ false, true })
                {
                    String type = crossFields ? "cross_fields" : "best_fields_per_word";
                    assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", true, crossFields, 1.0f, false,
                                               "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'type': '" + type + "', 'tie_breaker': '1.0'}");
                    assertParityWithRankedText(paths, jsonDocs, weighted, "red", true, crossFields, 1.0f, false,
                                               "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red' LIMIT 10 WITH bm25_options = {'type': '" + type + "', 'tie_breaker': '1.0'}");
                    assertParityWithRankedText(paths, jsonDocs, weighted, "red shoes", false, crossFields, 1.0f, false,
                                               "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red shoes' LIMIT 10 WITH bm25_options = {'operator': 'OR', 'type': '" + type + "', 'tie_breaker': '1.0'}");
                    assertParityWithRankedText(paths, jsonDocs, weighted, "red running shoes",
                                               new TextQuery.Options(false, words -> 2, 0, 1, false, false, null, crossFields, 1.0f, false),
                                               "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, brand ^ 2.0, description ^ 1.0) BM25 OF 'red running shoes' LIMIT 10 WITH bm25_options = {'minimum_should_match': '2', 'type': '" + type + "', 'tie_breaker': '1.0'}");
                }
            });
        }
    }

    /**
     * Verifies bit-for-bit parity with {@link RankedText} across heterogeneous column analyzers
     * ({@code keyword} + {@code standard}, {@code whitespace} + {@code standard}, {@code ngram} + {@code standard},
     * stemmed {@code english} + unstemmed {@code standard}), repeated query words, and non-offset analyzers.
     */
    @Test
    public void testMixedAnalyzerParityAndRepeatedWords() throws Throwable
    {
        Map<String, Float> weights = new LinkedHashMap<>();
        weights.put("title", 2.5f);
        weights.put("body", 1.0f);

        // 1. keyword + standard on a multi-word query ("red apple")
        verifyTwoColumnParity("keyword", "standard",
                              new String[][]
                              {
                                  { "red apple", "green pear" },
                                  { "other", "red apple pie" },
                                  { "red", "apple" },
                                  { null, "red apple" },
                                  { "red apple", null }
                              },
                              weights,
                              new String[]{ "red apple", "red red" });

        // 2. whitespace + standard on hyphenated text ("foo-bar")
        verifyTwoColumnParity("whitespace", "standard",
                              new String[][]
                              {
                                  { "foo-bar baz", "unrelated" },
                                  { "other", "foo bar baz" },
                                  { "foo-bar", "foo bar" },
                                  { "foo", "bar" },
                                  { null, "foo-bar" }
                              },
                              weights,
                              new String[]{ "foo-bar", "foo-bar baz" });

        // 3. ngram + standard
        String ngram = "{\"tokenizer\": {\"name\": \"ngram\", \"args\": {\"minGramSize\": \"2\", \"maxGramSize\": \"3\"}}}";
        verifyTwoColumnParity(ngram, "standard",
                              new String[][]
                              {
                                  { "cat", "catalog dog" },
                                  { "bat", "cat" },
                                  { "catalog", "other" },
                                  { null, "cat" }
                              },
                              weights,
                              new String[]{ "cat" });

        // 4. english (stemmed) + standard (unstemmed) verifying distinct-term-rarity and repeated query words
        verifyTwoColumnParity("english", "standard",
                              new String[][]
                              {
                                  { "run fast", "sprint" },
                                  { "other", "running fast" },
                                  { "running shoes", "running track" },
                                  { "run", "run" },
                                  { "filler", "running" },
                                  { "filler", "running" },
                                  { "filler", "running" }
                              },
                              weights,
                              new String[]{ "running", "running running", "the running fast" });

        // 5. NonTokenizingAnalyzer (no offsets) + standard
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'Red Apple', 'green')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'other', 'red apple pie')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'red', 'apple')");
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'red apple' LIMIT 10"),
                                    row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'red apple' LIMIT 10 WITH bm25_options = {'operator': 'OR'}"),
                                    row(1), row(2), row(3));
        });
    }

    private void verifyTwoColumnParity(String titleAnalyzer,
                                       String bodyAnalyzer,
                                       String[][] rows,
                                       Map<String, Float> weights,
                                       String[] queries) throws Throwable
    {
        TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("title", titleAnalyzer, null),
                                                new TextPaths.Definition("body", bodyAnalyzer, null)));
        List<TextDocument> jsonDocs = buildJsonDocs(paths, new String[]{ "title", "body" }, rows);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': '" + titleAnalyzer + "'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': '" + bodyAnalyzer + "'}");

        for (int k = 0; k < rows.length; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)", k, rows[k][0], rows[k][1]);

        beforeAndAfterFlush(() -> {
            for (String q : queries)
            {
                String escaped = q.replace("'", "''");
                String base = "SELECT k, score() FROM %s ORDER BY (title ^ 2.5, body ^ 1.0) BM25 OF '" + escaped + "' LIMIT 20";
                assertParityWithRankedText(paths, jsonDocs, weights, q, true, false, base);
                assertParityWithRankedText(paths, jsonDocs, weights, q, true, true, base + " WITH bm25_options = {'type': 'cross_fields'}");
                assertParityWithRankedText(paths, jsonDocs, weights, q, false, false, base + " WITH bm25_options = {'operator': 'OR'}");
                assertParityWithRankedText(paths, jsonDocs, weights, q, false, true, base + " WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}");
            }
        });
    }

    private static List<TextDocument> buildJsonDocs(TextPaths paths, String[] names, String[][] rows)
    {
        List<TextDocument> jsonDocs = new ArrayList<>(rows.length);
        for (String[] r : rows)
        {
            StringBuilder json = new StringBuilder("{");
            boolean first = true;
            for (int f = 0; f < names.length; f++)
            {
                if (r[f] == null)
                    continue;
                if (!first)
                    json.append(", ");
                first = false;
                json.append('"').append(names[f]).append("\": \"").append(r[f]).append('"');
            }
            json.append('}');
            jsonDocs.add(Texts.document(paths, json.toString()));
        }
        return jsonDocs;
    }

    private void assertParityWithRankedText(TextPaths paths,
                                            List<TextDocument> jsonDocs,
                                            Map<String, Float> weights,
                                            String queryText,
                                            boolean isAll,
                                            boolean crossFields,
                                            String cql) throws Exception
    {
        assertParityWithRankedText(paths, jsonDocs, weights, queryText, isAll, crossFields, 0.0f, false, cql);
    }

    private void assertParityWithRankedText(TextPaths paths,
                                            List<TextDocument> jsonDocs,
                                            Map<String, Float> weights,
                                            String queryText,
                                            boolean isAll,
                                            boolean crossFields,
                                            float shareOfOtherPaths,
                                            boolean isOfOnePath,
                                            String cql) throws Exception
    {
        TextQuery.Options opts = new TextQuery.Options(isAll, 0, 1, false, false, null, crossFields, shareOfOtherPaths, isOfOnePath);
        assertParityWithRankedText(paths, jsonDocs, weights, queryText, opts, cql);
    }

    private void assertParityWithRankedText(TextPaths paths,
                                            List<TextDocument> jsonDocs,
                                            Map<String, Float> weights,
                                            String queryText,
                                            TextQuery.Options opts,
                                            String cql) throws Exception
    {
        TextQuery query = paths.query(queryText, weights, opts);
        TextScorer scorer = new TextScorer(RankedText.of(query, Texts.statistics(query, jsonDocs), false));

        List<ScoredDoc> expected = new ArrayList<>();
        for (int k = 0; k < jsonDocs.size(); k++)
        {
            float score = scorer.score(jsonDocs.get(k));
            if (!Float.isNaN(score))
                expected.add(new ScoredDoc(k, score));
        }
        expected.sort(ScoredDoc.COMPARATOR);

        UntypedResultSet actual = execute(cql);
        assertThat(actual.size()).as(cql).isEqualTo(expected.size());
        int idx = 0;
        for (UntypedResultSet.Row row : actual)
        {
            ScoredDoc exp = expected.get(idx++);
            assertThat(row.getInt("k")).as(cql + " rank " + idx).isEqualTo(exp.k);
            assertThat(Float.floatToIntBits(row.getFloat("score()")))
                .as(cql + " key " + exp.k + " expected=" + exp.score + " actual=" + row.getFloat("score()"))
                .isEqualTo(Float.floatToIntBits(exp.score));
        }
    }

    /**
     * A word rare in {@code title} and common in {@code body} receives a high title IDF under default
     * {@code best_fields}, whereas {@code cross_fields} shares the body's high count and lowers its score.
     */
    @Test
    public void testBestFieldsVsCrossFieldsRankingDivergence() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
            createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

            // 'common' is in 1 title and 20 bodies; 'rare' is in 1 body and 0 titles.
            execute("INSERT INTO %s (k, title, body) VALUES (1, 'common', 'filler')");
            execute("INSERT INTO %s (k, title, body) VALUES (2, 'filler', 'rare')");
            for (int k = 3; k <= 22; k++)
                execute("INSERT INTO %s (k, title, body) VALUES (?, 'other', 'common')", k);

            beforeAndAfterFlush(() -> {
                String base = "SELECT k, score() FROM %s ORDER BY (title ^ 1.5, body ^ 1.0) BM25 OF 'common rare' LIMIT 2";
                UntypedResultSet bestFields = execute(base + " WITH bm25_options = {'operator': 'OR'}");
                UntypedResultSet crossFields = execute(base + " WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}");

                List<UntypedResultSet.Row> bfRows = new ArrayList<>();
                bestFields.forEach(bfRows::add);
                List<UntypedResultSet.Row> cfRows = new ArrayList<>();
                crossFields.forEach(cfRows::add);

                // Under best_fields, k=1 has high title IDF (df=1/22) * 1.5 and beats k=2 (df=1/22) * 1.0.
                assertThat(bfRows.get(0).getInt("k")).isEqualTo(1);
                assertThat(bfRows.get(1).getInt("k")).isEqualTo(2);

                // Under cross_fields, 'common' shares df=20 across fields so its IDF collapses and k=2 wins.
                assertThat(cfRows.get(0).getInt("k")).isEqualTo(2);
                assertThat(cfRows.get(1).getInt("k")).isEqualTo(1);
                assertThat(bfRows.get(0).getFloat("score()")).isGreaterThan(cfRows.get(1).getFloat("score()"));
            });
        }
    }

    @Test
    public void testPerWordBestFieldWinsAndCrossColumnAnd() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // k=1 has 'alpha' in title and 'beta' in body (cross-column AND match).
        // k=2 has 'alpha' in both title and body, and 'beta' in body (best field wins for 'alpha', not sum).
        // k=3 has null title and both terms in body.
        // k=4 has only 'alpha' (fails AND, passes OR).
        // k=5 has null body and both terms in title.
        // Background rows keep 'alpha' rare in both title and body so title^3.0 wins for 'alpha'.
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'alpha', 'beta')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'alpha', 'alpha beta')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, null, 'alpha beta')");
        execute("INSERT INTO %s (k, title, body) VALUES (4, 'alpha', 'gamma')");
        execute("INSERT INTO %s (k, title, body) VALUES (5, 'alpha beta', null)");
        for (int k = 6; k <= 10; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'filler', 'filler')", k);

        beforeAndAfterFlush(() -> {
            UntypedResultSet andRes = execute("SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10");
            List<UntypedResultSet.Row> rows = new ArrayList<>();
            andRes.forEach(rows::add);
            assertThat(rows).hasSize(4);
            // k=5 has both terms in weighted title; k=1 has shorter body than k=2; k=3 has null title.
            assertThat(rows.get(0).getInt("k")).isEqualTo(5);
            assertThat(rows.get(1).getInt("k")).isEqualTo(1);
            assertThat(rows.get(2).getInt("k")).isEqualTo(2);
            assertThat(rows.get(3).getInt("k")).isEqualTo(3);

            UntypedResultSet orRes = execute("SELECT k FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'operator': 'OR'}");
            assertRowsIgnoringOrder(orRes, row(1), row(2), row(3), row(4), row(5));
        });
    }

    @Test
    public void testMinimumShouldMatchIntegerAndPercentage() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        execute("INSERT INTO %s (k, title, body) VALUES (1, 'alpha', 'other')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'alpha', 'beta')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'alpha beta', 'gamma')");
        execute("INSERT INTO %s (k, title, body) VALUES (4, null, 'beta gamma')");
        execute("INSERT INTO %s (k, title, body) VALUES (5, 'other', 'other')");

        beforeAndAfterFlush(() -> {
            String base = "SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta gamma' LIMIT 10";
            assertRowsIgnoringOrder(execute(base + " WITH bm25_options = {'minimum_should_match': 2}"), row(2), row(3), row(4));
            assertRowsIgnoringOrder(execute(base + " WITH bm25_options = {'minimum_should_match': 3}"), row(3));
            assertEmpty(execute(base + " WITH bm25_options = {'minimum_should_match': 4}"));

            // Percentages of 3 distinct words resolve to 34% -> 1, 67% -> 2, and 100% -> 3.
            assertRowsIgnoringOrder(execute(base + " WITH bm25_options = {'minimum_should_match': '34%%'}"), row(1), row(2), row(3), row(4));
            assertRowsIgnoringOrder(execute(base + " WITH bm25_options = {'minimum_should_match': '67%%'}"), row(2), row(3), row(4));
            assertRowsIgnoringOrder(execute(base + " WITH bm25_options = {'minimum_should_match': '100%%'}"), row(3));

            // A repeated query word counts each time.
            assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha alpha beta' LIMIT 10 WITH bm25_options = {'minimum_should_match': 2}"),
                                    row(1), row(2), row(3));
        });
    }

    @Test
    public void testStaticFilterWithNullLeadingColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, title text, body text, PRIMARY KEY (pk, ck)) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        execute("INSERT INTO %s (pk, ck, s, title, body) VALUES (1, 1, 1, null, 'apple')");
        execute("INSERT INTO %s (pk, ck, s, title, body) VALUES (1, 2, 1, 'apple', null)");
        execute("INSERT INTO %s (pk, ck, s, title, body) VALUES (2, 1, 2, null, 'apple')");

        beforeAndAfterFlush(() -> {
            String query = "SELECT pk, ck FROM %s WHERE s = 1 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'apple' LIMIT 10";
            assertRows(execute(query + FILTER_THEN_SORT), row(1, 2), row(1, 1));
            assertRows(execute(query + SORT_THEN_FILTER), row(1, 2), row(1, 1));
        });
    }

    @Test
    public void testFlushedTombstoneDoesNotShadowLiveRowInFastPath() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Write term 'ghost' at ts=10, delete cell at ts=20, write 'live' at ts=30 in one memtable, then flush to one JA SSTable.
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'ghost', 'keep') USING TIMESTAMP 10");
        execute("DELETE title FROM %s USING TIMESTAMP 20 WHERE k = 1");
        execute("UPDATE %s USING TIMESTAMP 30 SET title = 'live' WHERE k = 1");

        // Write and delete an entire row in the same memtable before flushing.
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'ghost', 'ghost') USING TIMESTAMP 10");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE k = 2");

        // Live control row.
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'live', 'keep') USING TIMESTAMP 30");

        flush();

        assertEmpty(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'ghost' LIMIT 10"));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'live keep' LIMIT 10"),
                                row(1), row(3));
    }

    @Test
    public void testDisjointMultiSstableAndHybridLiveMemtable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, cat int) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");

        int total = 60;
        String[][] rows = new String[total][2];
        List<Integer> lowTokenKeys = new ArrayList<>();
        List<Integer> highTokenKeys = new ArrayList<>();
        for (int k = 0; k < total; k++)
        {
            long token = (Long) Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k)).getTokenValue();
            if (token < 0L)
                lowTokenKeys.add(k);
            else
                highTokenKeys.add(k);
        }
        assertThat(lowTokenKeys).isNotEmpty();
        assertThat(highTokenKeys).isNotEmpty();

        // Flush keys with token < 0 into SSTable 1 and keys with token >= 0 into SSTable 2 (pairwise disjoint).
        // Omit null columns instead of binding null so zero cell tombstones are written and V10 fast path runs.
        for (int k : lowTokenKeys)
        {
            rows[k][0] = k % 3 == 0 ? "alpha beta" : (k % 3 == 1 ? "alpha" : null);
            rows[k][1] = k % 2 == 0 ? "beta gamma" : "alpha beta";
            if (rows[k][0] == null)
                execute("INSERT INTO %s (k, body, cat) VALUES (?, ?, ?)", k, rows[k][1], k % 2);
            else
                execute("INSERT INTO %s (k, title, body, cat) VALUES (?, ?, ?, ?)", k, rows[k][0], rows[k][1], k % 2);
        }
        flush();

        for (int k : highTokenKeys)
        {
            rows[k][0] = k % 4 == 0 ? "alpha alpha" : "other";
            rows[k][1] = k % 3 == 0 ? "alpha beta gamma" : "beta";
            execute("INSERT INTO %s (k, title, body, cat) VALUES (?, ?, ?, ?)", k, rows[k][0], rows[k][1], k % 2);
        }
        flush();
        assertLiveSstablesHaveNoTombstones();

        TextPaths paths = Texts.paths("standard", "title", "body");
        Map<String, Float> weights = new LinkedHashMap<>();
        weights.put("title", 3.0f);
        weights.put("body", 1.0f);

        List<TextDocument> disjointDocs = buildJsonDocs(paths, new String[]{ "title", "body" }, rows);
        assertTopKParity(paths, disjointDocs, weights, "alpha beta", true, false, 15,
                         "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 15");
        assertTopKParity(paths, disjointDocs, weights, "alpha beta", false, true, 15,
                         "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 15 WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}");

        // Now mutate a few rows in the live memtable (partial-column update, overwrite, delete, and brand new insert)
        // on top of the two clean disjoint JA SSTables to exercise the hybrid V10 + dirty-memtable path.
        int updateKey = lowTokenKeys.get(0);
        int deleteKey = highTokenKeys.get(0);
        int overwriteKey = lowTokenKeys.get(1);
        int newKey = total;

        execute("UPDATE %s SET title = 'alpha alpha beta' WHERE k = ?", updateKey);
        execute("DELETE FROM %s WHERE k = ?", deleteKey);
        execute("UPDATE %s SET title = 'unrelated', body = 'unrelated' WHERE k = ?", overwriteKey);
        execute("INSERT INTO %s (k, title, body, cat) VALUES (?, 'alpha alpha beta beta', 'beta', 0)", newKey);

        // Verify live correctness across memtable + 2 disjoint JA SSTables.
        UntypedResultSet topRes = execute("SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 20");
        List<Integer> keys = new ArrayList<>();
        topRes.forEach(r -> keys.add(r.getInt("k")));
        assertThat(keys).contains(updateKey, newKey);
        assertThat(keys).doesNotContain(deleteKey, overwriteKey);
        // The brand-new memtable row with 2x 'alpha' and 2x 'beta' in weighted title must rank first.
        assertThat(keys.get(0)).isEqualTo(newKey);
    }

    @Test
    public void testMemtableMultiSstablePartialUpdatesDeletesAndTtl() throws Throwable
    {
        createProductTable();
        execute("INSERT INTO %s (k, title, brand, description, category) VALUES (1, 'old title', 'Acme', 'consensus protocol', 1)");
        execute("INSERT INTO %s (k, title, brand, description, category) VALUES (2, 'distributed consensus', 'Acme', 'paper', 1)");
        execute("INSERT INTO %s (k, title, brand, description, category) VALUES (3, 'distributed systems', 'Acme', 'consensus', 1)");
        execute("INSERT INTO %s (k, title, brand, description, category) VALUES (4, 'distributed', 'Acme', 'consensus', 1)");
        execute("INSERT INTO %s (k, title, brand, description, category) VALUES (5, 'other', 'Acme', 'consensus', 1)");
        flush();

        // Update only title on k=1 while body stays in SSTable 1 so k=1 matches AND across sources.
        execute("UPDATE %s SET title = 'distributed' WHERE k = 1");
        // Overwrite title on k=2 so it no longer contains 'distributed' or 'consensus'.
        execute("UPDATE %s SET title = 'unrelated' WHERE k = 2");
        // Delete entire row k=3.
        execute("DELETE FROM %s WHERE k = 3");
        // Delete only title on k=4 while body still has 'consensus'.
        execute("DELETE title FROM %s WHERE k = 4");
        // Write an already-expired title on k=5 so only its live description remains.
        long expired = FBUtilities.nowInSeconds() - 10;
        new RowUpdateBuilder(currentTableMetadata(), expired, FBUtilities.timestampMicros(), 1, 5)
            .noRowMarker()
            .add("title", "distributed")
            .build()
            .applyUnsafe();

        String andQuery = "SELECT k FROM %s ORDER BY (title ^ 3.0, description ^ 1.0) BM25 OF 'distributed consensus' LIMIT 10";
        String orQuery = andQuery + " WITH bm25_options = {'operator': 'OR'}";

        // Verify with SSTable 1 + Memtable, then after flushing to SSTable 2 (overlapping SSTables without compaction).
        beforeAndAfterFlush(() -> {
            assertRows(execute(andQuery), row(1));
            assertRowsIgnoringOrder(execute(orQuery), row(1), row(4), row(5));
        });

        // After compaction into a single SSTable, results stay identical.
        compactWithSavedMode();
        assertRows(execute(andQuery), row(1));
        assertRowsIgnoringOrder(execute(orQuery), row(1), row(4), row(5));
    }

    @Test
    public void testWhereFiltersPaginationSelectStarPerPartitionLimitAndOr() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, title text, body text, category int, unindexed int, PRIMARY KEY (k, c)) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");

        // Insert 12 rows with identical text so scores tie exactly, forcing deterministic PrimaryKey tie-breaking.
        List<int[]> expectedCat1 = new ArrayList<>();
        for (int k = 1; k <= 4; k++)
        {
            for (int c = 1; c <= 3; c++)
            {
                execute("INSERT INTO %s (k, c, title, body, category, unindexed) VALUES (?, ?, 'alpha', 'beta', ?, ?)", k, c, c % 2, k);
                if (c % 2 == 1)
                    expectedCat1.add(new int[]{ k, c });
            }
        }
        expectedCat1.sort((a, b) -> {
            int cmpToken = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(a[0]))
                                                      .compareTo(Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(b[0])));
            return cmpToken != 0 ? cmpToken : Integer.compare(a[1], b[1]);
        });
        Object[][] expectedCat1Rows = new Object[expectedCat1.size()][];
        for (int i = 0; i < expectedCat1.size(); i++)
            expectedCat1Rows[i] = row(expectedCat1.get(i)[0], expectedCat1.get(i)[1]);

        beforeAndAfterFlush(() -> {
            String query = "SELECT k, c, score() FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 12";
            Object[][] allRows = getRows(execute(query));
            assertThat(allRows).hasNumberOfRows(12);

            // Tied scores must be ordered by (token(k), k, c) ascending.
            for (int i = 1; i < allRows.length; i++)
            {
                assertThat(allRows[i][2]).isEqualTo(allRows[0][2]);
                int prevK = (Integer) allRows[i - 1][0];
                int curK = (Integer) allRows[i][0];
                int cmpToken = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(prevK))
                                                          .compareTo(Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(curK)));
                if (cmpToken == 0)
                    assertThat((Integer) allRows[i - 1][1]).isLessThan((Integer) allRows[i][1]);
                else
                    assertThat(cmpToken).isLessThan(0);
            }

            // SELECT * works cleanly.
            Object[][] starRows = getRows(execute("SELECT * FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5"));
            assertThat(starRows).hasNumberOfRows(5);
            for (int i = 0; i < 5; i++)
            {
                assertThat(starRows[i][0]).isEqualTo(allRows[i][0]);
                assertThat(starRows[i][1]).isEqualTo(allRows[i][1]);
            }

            // Pagination through native driver returns the exact same rows.
            ResultSet paged = executeNetWithPaging("SELECT k, c, score() FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10", 3);
            List<Row> pagedRows = paged.all();
            assertThat(pagedRows).hasSize(10);
            for (int i = 0; i < 10; i++)
            {
                assertThat(pagedRows.get(i).getInt("k")).isEqualTo(allRows[i][0]);
                assertThat(pagedRows.get(i).getInt("c")).isEqualTo(allRows[i][1]);
                assertThat(pagedRows.get(i).getFloat("score()")).isEqualTo(allRows[i][2]);
            }

            // Indexed WHERE filter under both hybrid plans matches expectedCat1Rows computed from data.
            String filtered = "SELECT k, c FROM %s WHERE category = 1 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10";
            assertRows(execute(filtered + FILTER_THEN_SORT), expectedCat1Rows);
            assertRows(execute(filtered + SORT_THEN_FILTER), expectedCat1Rows);

            // WHERE ... OR ... combined with multi-column BM25.
            assertRows(execute("SELECT k, c FROM %s WHERE category = 1 OR category = 0 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 12"),
                       getRows(execute("SELECT k, c FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 12")));

            // PER PARTITION LIMIT keeps at most 1 row per partition across all 4 partitions.
            UntypedResultSet pplRes = execute("SELECT k, c FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' PER PARTITION LIMIT 1 LIMIT 4");
            assertThat(pplRes.size()).isEqualTo(4);
            Set<Integer> seenPartitions = new HashSet<>();
            for (UntypedResultSet.Row r : pplRes)
                assertThat(seenPartitions.add(r.getInt("k"))).isTrue();

            assertRows(execute("SELECT c FROM %s WHERE k = 2 AND c >= 2 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5"),
                       row(2), row(3));
            assertRows(execute("SELECT k, c FROM %s WHERE title : 'alpha' AND category = 1 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10"),
                       expectedCat1Rows);
            // Patterns for single words can restrict any of the ordered columns.
            for (String restriction : List.of("title TOKEN_REGEX 'al.*'", "body TOKEN_FUZZY 'bata'~1",
                                              "title TOKEN_LIKE 'al%%' AND body TOKEN_REGEX 'be.a'"))
                assertRows(execute("SELECT k, c FROM %s WHERE " + restriction + " AND category = 1 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10"),
                           expectedCat1Rows);
            assertEmpty(execute("SELECT k, c FROM %s WHERE body TOKEN_REGEX 'al.*' ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10"));
            assertInvalidMessage("Ordering on non-clustering column requires each restricted column to be indexed",
                                 "SELECT k, c FROM %s WHERE unindexed = 3 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5 ALLOW FILTERING");
        });
    }

    /**
     * Verifies Format JA {@code V10MultiColumnBm25Scorer} exact parity with {@link RankedText} on
     * late winners (top docs at the tail of the token ring), staggered segment boundaries across
     * columns, and lazy refill after selective post-filtering.
     */
    @Test
    public void testLateWinnersStaggeredSegmentsAndLazyRefill() throws Throwable
    {
        int numRows = 3_200;
        Random rng = new Random(20261229L);
        String[] fillerPool = new String[]{ "pad0", "pad1", "pad2", "pad3", "pad4", "pad5", "pad6", "pad7" };

        TextPaths paths = Texts.paths("standard", "title", "body");
        List<TextDocument> jsonDocs = new ArrayList<>(numRows);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, cat int) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");

        // Place early high scorers at the start of the token ring (cat=1) and even higher late winners
        // at the tail of the token ring (cat=0), with sparse title (null on ~70% of rows) to force
        // staggered segment boundaries between title and body.
        for (int k = 0; k < numRows; k++)
        {
            long token = (Long) Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k)).getTokenValue();
            boolean earlyWinner = token < Long.MIN_VALUE + (Long.MAX_VALUE / 60L);
            boolean lateWinner = token > Long.MAX_VALUE - (Long.MAX_VALUE / 80L);
            String title;
            String body;
            int cat;
            if (lateWinner)
            {
                title = "alpha alpha alpha beta";
                body = "alpha beta gamma";
                cat = 0;
            }
            else if (earlyWinner)
            {
                title = "alpha alpha beta";
                body = "alpha beta gamma";
                cat = 1;
            }
            else
            {
                cat = (k % 50 == 0) ? 0 : 2;
                if (k % 3 == 0)
                {
                    StringBuilder tb = new StringBuilder();
                    int tFill = 10 + rng.nextInt(14);
                    if (k % 5 != 0)
                        tb.append("alpha ");
                    if (k % 4 != 0)
                        tb.append("beta ");
                    for (int i = 0; i < tFill; i++)
                        tb.append(fillerPool[rng.nextInt(fillerPool.length)]).append(' ');
                    title = tb.toString().trim();
                }
                else
                {
                    title = null;
                }

                StringBuilder bb = new StringBuilder();
                int bFill = 14 + rng.nextInt(16);
                if (k % 5 != 1)
                    bb.append("alpha ");
                if (k % 4 != 1)
                    bb.append("beta ");
                if (k % 5 == 0)
                    bb.append("gamma ");
                for (int i = 0; i < bFill; i++)
                    bb.append(fillerPool[rng.nextInt(fillerPool.length)]).append(' ');
                body = bb.toString().trim();
            }

            // Omit null title instead of binding explicit null so SSTable remains tombstone-free for the V10 fast path.
            if (title == null)
                execute("INSERT INTO %s (k, body, cat) VALUES (?, ?, ?)", k, body, cat);
            else
                execute("INSERT INTO %s (k, title, body, cat) VALUES (?, ?, ?, ?)", k, title, body, cat);
            StringBuilder json = new StringBuilder("{");
            if (title != null)
                json.append("\"title\": \"").append(title).append("\", ");
            json.append("\"body\": \"").append(body).append("\"}");
            jsonDocs.add(Texts.document(paths, json.toString()));
        }
        flush();
        assertLiveSstablesHaveNoTombstones();

        Map<String, Float> weights = new LinkedHashMap<>();
        weights.put("title", 3.0f);
        weights.put("body", 1.0f);

        // In single-segment JA, late winners must beat early winners in exact RankedText order.
        assertTopKParity(paths, jsonDocs, weights, "alpha beta", true, false, 15,
                         "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 15");
        assertTopKParity(paths, jsonDocs, weights, "alpha beta", false, false, 15,
                         "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 15 WITH bm25_options = {'operator': 'OR'}");
        assertTopKParity(paths, jsonDocs, weights, "alpha beta gamma", false, true, 15,
                         "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta gamma' LIMIT 15 WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}");

        // Lazy refill after selective post-filtering (SORT_THEN_FILTER drains past cat=0 and cat=1 rows to reach cat=2).
        UntypedResultSet refilled = execute("SELECT k, cat FROM %s WHERE cat = 2 ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 20" + SORT_THEN_FILTER);
        assertThat(refilled.size()).isEqualTo(20);
        for (UntypedResultSet.Row r : refilled)
            assertThat(r.getInt("cat")).isEqualTo(2);

        // Sparse (~2.6% cat=0), clustered (~0.8% cat=1), and dense (~96.6% cat=2) FILTER_THEN_SORT parity on external blocks.
        for (int cat : new int[]{ 0, 1, 2 })
        {
            String qAnd = "SELECT k, score() FROM %s WHERE cat = " + cat + " ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 20";
            assertSameKeyScoreResults(execute(qAnd + FILTER_THEN_SORT), execute(qAnd + SORT_THEN_FILTER));
            String qOr = "SELECT k, score() FROM %s WHERE cat = " + cat + " ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 20 WITH bm25_options = {'operator': 'OR'}";
            assertSameKeyScoreResults(execute(qOr + " AND optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}"),
                                      execute(qOr + " AND optimizer_options = {'hybrid_sort_order': 'sort_then_filter'}"));
        }

        // Refill and paging past the first batch with per-column matching and tie_breaker.
        for (String options : new String[]{ "'type': 'best_fields'",
                                            "'type': 'best_fields', 'tie_breaker': '0.5'",
                                            "'type': 'most_fields'",
                                            "'operator': 'OR', 'type': 'most_fields'",
                                            "'type': 'best_fields_per_word', 'tie_breaker': '0.5'" })
        {
            String order = " ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 150 WITH bm25_options = {" + options + '}';
            for (int cat : new int[]{ 0, 1, 2 })
            {
                String query = "SELECT k, score() FROM %s WHERE cat = " + cat + order + " AND optimizer_options = {'hybrid_sort_order': ";
                assertSameKeyScoreResults(execute(query + "'sort_then_filter'}"), execute(query + "'filter_then_sort'}"));
            }

            List<Integer> pagedKeys = new ArrayList<>();
            for (Row row : executeNetWithPaging("SELECT k FROM %s" + order, 7))
                pagedKeys.add(row.getInt("k"));
            assertThat(pagedKeys).as(options).hasSize(150).isEqualTo(keysOf(execute("SELECT k FROM %s" + order)));
        }

        // In a staggered multi-segment Format JA SSTable, title is sparse while body splits across multiple segments.
        SegmentBuilder.updateLastValidSegmentRowId(400L);
        compactWithSavedMode();
        assertTopKParity(paths, jsonDocs, weights, "alpha beta", true, false, 20,
                         "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 20");
        assertTopKParity(paths, jsonDocs, weights, "alpha beta gamma", false, true, 20,
                         "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta gamma' LIMIT 20 WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}");
    }

    /**
     * The first SSTable has 16 good rows, one for its share of a LIMIT of 20 and the row that the merge reads ahead. After them, each block has better rows than the one before.
     * The second one has the best rows, more than its share.
     */
    @Test
    public void testShareOfEachSSTable() throws Throwable
    {
        Map<String, UntypedResultSet> expected = new LinkedHashMap<>();
        for (boolean isFlushed : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (p int, k int, title text, body text, PRIMARY KEY (p, k)) WITH allow_multi_column_bm25 = true");
            disableCompaction();
            createTitleAndBodyIndexes();
            for (int k = 0; k < 4000; k++)
            {
                int length = k < 16 ? 30 : k < 3000 ? 400 - k / 10 : k < 3020 ? k - 2998 : 200;
                String text = "alpha beta" + " other".repeat(length - 2);
                execute("INSERT INTO %s (p, k, title, body) VALUES (0, ?, ?, ?)", k, text, text);
                if (isFlushed && (k == 2999 || k == 3999))
                    flush();
            }
            awaitSharedRows();
            // per word, and per column
            for (String order : new String[]{ "body BM25 OF 'alpha beta' LIMIT 20 WITH bm25_options = {'operator': 'OR'}",
                                              "(title, body) BM25 OF 'alpha beta' LIMIT 20 WITH bm25_options = {'type': 'best_fields'}" })
            {
                UntypedResultSet rows = execute("SELECT k, score() FROM %s ORDER BY " + order);
                if (isFlushed)
                    assertSameKeyScoreResults(rows, expected.get(order));
                else
                    expected.put(order, rows);
            }
        }
        assertThat(StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                            .queryMetrics()
                                            .perQueryMetrics
                                            .get(TableQueryMetrics.QueryKind.ALL)
                                            .postingsDecodes
                                            .getSnapshot()
                                            .getMax()).isBetween(1L, 3000L);
    }

    /**
     * The index of a memtable with positions doesn't give the scores, so the rows that match there are read, and only these.
     */
    @Test
    public void testUnflushedRowsWithPositions() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        for (String column : new String[]{ "title", "body" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard', 'positions': 'true'}");
        for (int k = 0; k < 1000; k++)
        {
            execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)", k, "red" + " other".repeat(k < 10 ? k : 50), "blue" + " other".repeat(k < 10 ? k : 50));
            if (k % 500 == 499)
                flush();
        }
        awaitSharedRows();
        String query = "SELECT k FROM %s ORDER BY (title, body) BM25 OF 'red blue' LIMIT 4";
        assertRows(execute(query), row(0), row(1), row(2), row(3));

        // the old versions of these neither come back nor take a place of the page
        execute("UPDATE %s SET title = 'green' WHERE k = 0");
        execute("DELETE FROM %s WHERE k = 1");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'green', 'green') USING TTL 1");
        execute("DELETE body FROM %s WHERE k = 3");
        // one that is better with its new title, and a new one
        execute("UPDATE %s SET title = 'red' WHERE k = 7");
        execute("INSERT INTO %s (k, title, body) VALUES (1000, 'red', 'blue')");
        Thread.sleep(2100);
        beforeAndAfterFlush(() -> {
            awaitSharedRows();
            long before = rowsFetched();
            assertRows(execute(query), row(1000), row(7), row(4), row(5));
            assertThat(rowsFetched() - before).isLessThan(20);
        });
    }

    /**
     * The word of the query that is left is in the SSTable, and the other column in the memtable.
     */
    @Test
    public void testUnflushedUpdateWithoutWordOfQuery() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        for (String column : new String[]{ "title", "body" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard', 'positions': 'true'}");
        for (int k = 0; k < 10; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'red', 'blue')", k);
        flush();
        execute("UPDATE %s SET title = 'green' WHERE k = 0");
        execute("UPDATE %s SET body = 'green' WHERE k = 1");
        beforeAndAfterFlush(() -> {
            awaitSharedRows();
            for (BM25Options.Type type : BM25Options.Type.values())
                assertThat(execute("SELECT k FROM %s ORDER BY (title, body) BM25 OF 'red blue' LIMIT 100 WITH bm25_options = {'type': '" + type.name().toLowerCase(Locale.ROOT) + "', 'operator': 'OR'}").size()).isEqualTo(10);
        });
    }

    @Test
    public void testRowsReadForUnflushedRowsWithPositions() throws Throwable
    {
        createTable("CREATE TABLE %s (p int, c int, title text, body text, cat int, PRIMARY KEY (p, c)) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        for (String column : new String[]{ "title", "body" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard', 'positions': 'true'}");
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
        for (int c = 0; c < 1000; c++)
            execute("INSERT INTO %s (p, c, title, body, cat) VALUES (1, ?, ?, 'blue', 1)", c, c < 300 ? "red" : "red" + " other".repeat(c % 50 + 1));
        flush();
        // a filter with many rows of a partition that has one unflushed row
        execute("INSERT INTO %s (p, c, title, body, cat) VALUES (1, 5000, 'green', 'green', 2)");
        assertRowsRead(100, "SELECT c FROM %s WHERE cat = 1 ORDER BY (title, body) BM25 OF 'red blue' LIMIT 3 WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}");
        // rows that still match, but worse than before
        for (int c = 0; c < 300; c++)
            execute("UPDATE %s SET title = ? WHERE p = 1 AND c = ?", "red" + " other".repeat(100), c);
        assertRowsRead(350, "SELECT c FROM %s ORDER BY (title, body) BM25 OF 'red' LIMIT 3");
        // rows that have only one of the words
        for (int c = 0; c < 300; c++)
            execute("INSERT INTO %s (p, c, title, body) VALUES (2, ?, 'yellow', ?)", c, c < 3 ? "purple" : "other");
        assertRowsRead(50, "SELECT c FROM %s ORDER BY (title, body) BM25 OF 'yellow purple' LIMIT 3 WITH bm25_options = {'operator': 'AND'}");
    }

    private void assertRowsRead(int lessThan, String query)
    {
        long before = rowsFetched();
        assertThat(execute(query).size()).isEqualTo(3);
        assertThat(rowsFetched() - before).as(query).isLessThan(lessThan);
    }

    /**
     * A search that begins before the SSTables are compared waits for that instead of reading all rows that match.
     */
    @Test
    public void testSearchDuringComparisonOfSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createTitleAndBodyIndexes();
        String query = "SELECT k FROM %s ORDER BY (title, body) BM25 OF 'red blue' LIMIT 2";
        for (boolean fails : new boolean[]{ false, true })
        {
            for (int k = 0; k < 500; k++)
                execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)", k, "red" + " other".repeat(Math.min(k + 1, 250)), "blue" + " other".repeat(Math.min(k + 1, 250)));
            flush();
            awaitSharedRows();

            Injections.Hold hold = Injections.newHold("compare").add(InvokePointBuilder.newInvokePoint().onClass(SaiSharedRows.class).onMethod("runBackgroundCompare")).build();
            Injections.inject(hold);
            Injection failure = newFailureOnEntry("fail_compare", SharedRows.class, "compareAll", RuntimeException.class);
            try
            {
                execute("INSERT INTO %s (k, title, body) VALUES (1000, 'red', 'blue')");
                flush();
                hold.awaitHeld();
                if (fails)
                    Injections.inject(failure);
                long before = rowsFetched();
                CompletableFuture<UntypedResultSet> search = CompletableFuture.supplyAsync(() -> execute(query));
                assertThatThrownBy(() -> search.get(300, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                hold.release();
                assertRows(search.get(1, TimeUnit.MINUTES), row(1000), row(0));
                if (!fails)
                    assertThat(rowsFetched() - before).isLessThan(20);
            }
            finally
            {
                Injections.deleteAll();
            }
            execute("TRUNCATE %s");
        }
    }

    /**
     * Searches don't wait so long for the comparison that they time out.
     */
    @Test
    public void testSearchDuringLongComparisonOfSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createTitleAndBodyIndexes();
        for (int k = 0; k < 10; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'red', 'blue')", k);
        flush();
        awaitSharedRows();
        Injections.Hold hold = Injections.newHold("long_compare").add(InvokePointBuilder.newInvokePoint().onClass(SaiSharedRows.class).onMethod("runBackgroundCompare")).build();
        Injections.inject(hold);
        try
        {
            for (int k = 10; k < 20; k++)
                execute("INSERT INTO %s (k, title, body) VALUES (?, 'red', 'blue')", k);
            flush();
            hold.awaitHeld();
            for (int i = 0; i < 2; i++)
                assertThat(CompletableFuture.supplyAsync(() -> execute("SELECT k FROM %s ORDER BY (title, body) BM25 OF 'red blue' LIMIT 100")).get(30, TimeUnit.SECONDS).size()).isEqualTo(20);
        }
        finally
        {
            hold.release();
            Injections.deleteAll();
        }
    }

    /**
     * A search of which a memtable and the SSTables are gone before it ranks the rows goes on with the current ones.
     */
    @Test
    public void testFlushAndCompactionBeforeRanking() throws Throwable
    {
        InvokePointBuilder afterFirstColumn = InvokePointBuilder.newInvokePoint().onClass(QueryView.class, "Builder").onMethod("build").atExit();
        InvokePointBuilder beforeRanking = InvokePointBuilder.newInvokePoint().onClass(MultiColumnBM25Executor.class).onMethod("execute");
        for (InvokePointBuilder point : new InvokePointBuilder[]{ afterFirstColumn, beforeRanking })
        {
            for (boolean hasPositions : new boolean[]{ false, true })
            {
                for (String filter : new String[]{ "", "WHERE cat = 1 " })
                {
                    DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                    createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, cat int) WITH allow_multi_column_bm25 = true");
                    disableCompaction();
                    for (String column : new String[]{ "title", "body" })
                        createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard', 'positions': '" + hasPositions + "'}");
                    createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
                    for (int k = 0; k < 500; k++)
                    {
                        execute("INSERT INTO %s (k, title, body, cat) VALUES (?, ?, ?, ?)", k, "red" + " other".repeat(Math.min(k + 1, 100)), "blue" + " other".repeat(Math.min(k + 1, 100)), k % 100 < 5 ? 1 : 0);
                        if (k == 250)
                            flush();
                    }
                    flush();
                    execute("INSERT INTO %s (k, title, body, cat) VALUES (1000, 'red', 'blue', 1)");
                    execute("DELETE FROM %s WHERE k = 1");
                    awaitSharedRows();

                    Injections.Hold hold = Injections.newHold("views").add(point).build();
                    Injections.inject(hold);
                    try
                    {
                        long before = rowsFetched();
                        CompletableFuture<UntypedResultSet> search = CompletableFuture.supplyAsync(() -> execute("SELECT k FROM %s " + filter + "ORDER BY (title, body) BM25 OF 'red blue' LIMIT 3"));
                        hold.awaitHeld();
                        flush();
                        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
                        compact();
                        awaitSharedRows();
                        hold.release();
                        assertRows(search.get(1, TimeUnit.MINUTES), row(1000), row(0), row(2));
                        assertThat(rowsFetched() - before).isLessThan(30);
                    }
                    finally
                    {
                        Injections.deleteAll();
                    }
                }
            }
        }
    }

    @Test
    public void testDroppedSecondaryIndexAfterPrepare() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, cat int) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        String bodyIdx = createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, title, body, cat) VALUES (1, 'alpha', 'beta', 1)");

        SelectStatement plain = (SelectStatement) QueryProcessor.parseStatement(formatQuery("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5"))
                                                                .prepare(ClientState.forInternalCalls());
        SelectStatement filtered = (SelectStatement) QueryProcessor.parseStatement(formatQuery("SELECT k FROM %s WHERE cat = 1 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5"))
                                                                   .prepare(ClientState.forInternalCalls());
        assertThat(plain.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT).result.rows).hasSize(1);
        assertThat(filtered.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT).result.rows).hasSize(1);

        dropIndex("DROP INDEX %s." + bodyIdx);

        assertThatThrownBy(() -> plain.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(TopKProcessor.INDEX_MAY_HAVE_BEEN_DROPPED);
        assertThatThrownBy(() -> filtered.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(TopKProcessor.INDEX_MAY_HAVE_BEEN_DROPPED);
    }

    @Test
    public void testOversizedAnalyzedCellSkippedConsistently() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, cat int) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (k, title, body, cat) VALUES (1, 'alpha', 'beta', 1)");

        // Build a body cell whose analyzed token bytes cleanly exceed IndexContext.maxAnalyzedSize(Version.JA)
        // (even after excluding whitespace separators) so indexing skips its analyzed tokens.
        long maxAnalyzedSize = IndexContext.maxAnalyzedSize(Version.JA);
        String chunk = "fillerword ".repeat(64);
        StringBuilder oversizedBody = new StringBuilder((int) maxAnalyzedSize + (int) (maxAnalyzedSize / 4) + 4096);
        oversizedBody.append("beta ");
        while (oversizedBody.length() <= maxAnalyzedSize + (maxAnalyzedSize / 5) + 4096)
            oversizedBody.append(chunk);
        new RowUpdateBuilder(currentTableMetadata(), FBUtilities.timestampMicros(), 2)
            .add("title", "alpha")
            .add("body", oversizedBody.toString())
            .add("cat", 1)
            .build()
            .applyUnsafe();

        beforeAndAfterFlush(() -> {
            String query = "SELECT k FROM %s WHERE cat = 1 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10";
            assertRows(execute(query + FILTER_THEN_SORT), row(1));
            assertRows(execute(query + SORT_THEN_FILTER), row(1));
        });
    }

    @Test
    public void testPreEdVersionRejected() throws Throwable
    {
        // Both columns at Version.EC must fail coordinator validation with a rebuild message naming ed.
        SAIUtil.setCurrentVersion(Version.EC);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        String titleIdx = createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        String bodyIdx = createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'alpha', 'beta')");

        beforeAndAfterFlush(() -> assertThatThrownBy(() -> execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5"))
                                      .isInstanceOf(InvalidRequestException.class)
                                      .hasMessageContaining("older than ed")
                                      .hasMessageContaining("Select version ed"));

        // After raising the keyspace version to JA and flushing a new JA SSTable, the legacy EC SSTable
        // still on disk must cause replica execution to fail with FeatureNeedsIndexRebuildException naming ed.
        SAIUtil.setCurrentVersion(Version.JA);
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'alpha', 'beta')");
        flush();

        SelectStatement titleFirst = (SelectStatement) QueryProcessor.parseStatement(formatQuery("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5"))
                                                                     .prepare(ClientState.forInternalCalls());
        assertThatThrownBy(() -> titleFirst.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT))
            .isInstanceOf(FeatureNeedsIndexRebuildException.class)
            .hasMessageContaining(titleIdx)
            .hasMessageContaining("older than ed")
            .hasMessageContaining("Select version ed");

        SelectStatement bodyFirst = (SelectStatement) QueryProcessor.parseStatement(formatQuery("SELECT k FROM %s ORDER BY (body ^ 2.0, title ^ 1.0) BM25 OF 'alpha beta' LIMIT 5"))
                                                                    .prepare(ClientState.forInternalCalls());
        assertThatThrownBy(() -> bodyFirst.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT))
            .isInstanceOf(FeatureNeedsIndexRebuildException.class)
            .hasMessageContaining(bodyIdx)
            .hasMessageContaining("older than ed")
            .hasMessageContaining("Select version ed");
    }

    @Test
    public void testAllParticipatingIndexQueryMetricsIncremented() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, cat int) WITH allow_multi_column_bm25 = true");
        String titleIdx = createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        String bodyIdx = createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, title, body, cat) VALUES (1, 'alpha', 'beta', 1)");
        flush();

        StorageAttachedIndex titleSai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(titleIdx);
        StorageAttachedIndex bodySai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(bodyIdx);

        long titleBefore = titleSai.getIndexContext().getIndexMetrics().get().queriesCount.getCount();
        long bodyBefore = bodySai.getIndexContext().getIndexMetrics().get().queriesCount.getCount();
        assertRows(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5"), row(1));
        assertThat(titleSai.getIndexContext().getIndexMetrics().get().queriesCount.getCount()).isEqualTo(titleBefore + 1);
        assertThat(bodySai.getIndexContext().getIndexMetrics().get().queriesCount.getCount()).isEqualTo(bodyBefore + 1);

        assertRows(execute("SELECT k FROM %s WHERE cat = 1 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5" + FILTER_THEN_SORT), row(1));
        assertThat(titleSai.getIndexContext().getIndexMetrics().get().queriesCount.getCount()).isEqualTo(titleBefore + 2);
        assertThat(bodySai.getIndexContext().getIndexMetrics().get().queriesCount.getCount()).isEqualTo(bodyBefore + 2);
    }

    /**
     * Verifies bit-identical scores across memtable, flushed format JA (1-byte SmallFloat DOC_LENGTHS),
     * compacted format JA, and JSON {@link RankedText} for long documents (50 to 220 tokens) where
     * 1-byte SmallFloat document-length quantization is active.
     */
    @Test
    public void testLongDocumentsSmallFloatDocLengthParity() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, tag text, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        int numDocs = 40;
        String[][] rows = new String[numDocs][2];
        long[] exactTotalLengths = new long[2];
        Random rng = new Random(20261230L);
        String[] fillers = new String[]{ "pad0", "pad1", "pad2", "pad3", "pad4", "pad5", "pad6", "pad7" };

        for (int k = 0; k < numDocs; k++)
        {
            int titleLen = 50 + (k * 4);
            int bodyLen = 65 + (k * 5);
            StringBuilder tb = new StringBuilder();
            StringBuilder bb = new StringBuilder();
            if (k % 2 == 0)
                tb.append("alpha ");
            if (k % 3 == 0)
                tb.append("alpha beta ");
            for (int i = 0; i < titleLen; i++)
                tb.append(fillers[rng.nextInt(fillers.length)]).append(' ');
            if (k % 2 == 1)
                bb.append("beta ");
            if (k % 4 == 0)
                bb.append("alpha beta ");
            else if (k % 5 == 0)
                bb.append("alpha ");
            for (int i = 0; i < bodyLen; i++)
                bb.append(fillers[rng.nextInt(fillers.length)]).append(' ');

            rows[k][0] = tb.toString().trim();
            rows[k][1] = bb.toString().trim();
            exactTotalLengths[0] += rows[k][0].split(" ").length;
            exactTotalLengths[1] += rows[k][1].split(" ").length;
            execute("INSERT INTO %s (k, tag, title, body) VALUES (?, 'all', ?, ?)", k, rows[k][0], rows[k][1]);
        }

        TextPaths paths = Texts.paths("standard", "title", "body");
        List<TextDocument> jsonDocs = buildJsonDocs(paths, new String[]{ "title", "body" }, rows);
        long quantizedTitleTotal = 0L;
        for (TextDocument doc : jsonDocs)
            quantizedTitleTotal += doc.text(0).length();
        // Verify lengths > 40 actually quantize under SmallFloat so exact avgdl differs from quantized sum.
        assertThat(quantizedTitleTotal).isLessThan(exactTotalLengths[0]);

        Map<String, Float> weights = new LinkedHashMap<>();
        weights.put("title", 2.5f);
        weights.put("body", 1.0f);

        Runnable verify = () -> {
            try
            {
                assertTopKParityWithExactTotalLengths(paths, jsonDocs, exactTotalLengths, weights, "alpha beta", true, false, 15,
                                                      "SELECT k, score() FROM %s ORDER BY (title ^ 2.5, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 15");
                assertTopKParityWithExactTotalLengths(paths, jsonDocs, exactTotalLengths, weights, "alpha beta", true, true, 15,
                                                      "SELECT k, score() FROM %s ORDER BY (title ^ 2.5, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 15 WITH bm25_options = {'type': 'cross_fields'}");
                assertTopKParityWithExactTotalLengths(paths, jsonDocs, exactTotalLengths, weights, "alpha beta", false, false, 15,
                                                      "SELECT k, score() FROM %s ORDER BY (title ^ 2.5, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 15 WITH bm25_options = {'operator': 'OR'}");
                assertTopKParityWithExactTotalLengths(paths, jsonDocs, exactTotalLengths, weights, "alpha beta", false, true, 15,
                                                      "SELECT k, score() FROM %s ORDER BY (title ^ 2.5, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 15 WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}");
                // Filtered query exercises live-cell scoring alongside the V10 fast path.
                assertTopKParityWithExactTotalLengths(paths, jsonDocs, exactTotalLengths, weights, "alpha beta", true, false, 15,
                                                      "SELECT k, score() FROM %s WHERE tag = 'all' ORDER BY (title ^ 2.5, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 15");
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        };

        // Memtable vs flushed format JA (tombstone-free 1-byte SmallFloat DOC_LENGTHS) vs compacted format JA.
        verify.run();
        flush();
        assertLiveSstablesHaveNoTombstones();
        verify.run();
        compactWithSavedMode();
        assertLiveSstablesHaveNoTombstones();
        verify.run();
    }

    /**
     * Regression test for a dirty memtable partition owning hundreds of high-scoring SSTable rows on
     * {@code LIMIT 1}. Dirty rows must be excluded inside {@code V10MultiColumnBm25Scorer} before
     * entering its heap so clean rows win directly without unbounded draining.
     */
    @Test
    public void testDirtyWidePartitionWithLimitOne() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, title text, body text, PRIMARY KEY (pk, ck)) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Flush 600 high-scoring rows in pk=1 plus 150 clean rows in pk=2..151 into one clean JA SSTable.
        for (int ck = 0; ck < 600; ck++)
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, ?, 'alpha beta beta', 'beta')", ck);
        execute("INSERT INTO %s (pk, ck, title, body) VALUES (2, 0, 'alpha beta', 'beta')");
        for (int pk = 3; pk <= 151; pk++)
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (?, 0, 'alpha filler one two', 'beta filler one two')", pk);
        flush();
        assertLiveSstablesHaveNoTombstones();

        // Confirm pk=1 outscores the clean winner before pk=1 is deleted in the memtable.
        UntypedResultSet beforeDelete = execute("SELECT pk, ck FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 1");
        assertThat(beforeDelete.one().getInt("pk")).isEqualTo(1);

        // Delete the entire wide partition pk=1 in the live memtable so all 600 SSTable rows of pk=1 are dirty.
        execute("DELETE FROM %s WHERE pk = 1");

        assertRows(execute("SELECT pk, ck FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 1"),
                   row(2, 0));

        // Insert a brand-new row in pk=1 that outscores pk=2 while the other 599 rows stay deleted.
        execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, 999, 'alpha alpha alpha beta beta', 'beta')");
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 2"),
                   row(1, 999),
                   row(2, 0));
    }

    @Test
    public void testWithOnCloseIdempotentAndConcurrentScoreDecreaseRejected() throws Throwable
    {
        AtomicInteger closeCount = new AtomicInteger();
        CloseableIterator<Integer> wrapped = CloseableIterator.withOnClose(CloseableIterator.emptyIterator(), closeCount::incrementAndGet);
        wrapped.close();
        wrapped.close();
        assertThat(closeCount.get()).isEqualTo(1);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        String titleIdx = createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        String bodyIdx = createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        IndexContext titleCtx = ((StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(titleIdx)).getIndexContext();
        IndexContext bodyCtx = ((StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(bodyIdx)).getIndexContext();

        List<IndexContext> contexts = List.of(titleCtx, bodyCtx);
        MultiColumnBM25Query query = MultiColumnBM25Query.analyze(contexts, new float[]{ 2.0f, 1.0f }, ByteBufferUtil.bytes("alpha"), BM25Options.NONE);
        @SuppressWarnings("unchecked")
        Map<ByteBuffer, Long>[] dfs = new Map[]{ Collections.singletonMap(ByteBufferUtil.bytes("alpha"), Long.valueOf(2L)),
                                                 Collections.singletonMap(ByteBufferUtil.bytes("alpha"), Long.valueOf(2L)) };
        MultiColumnBM25Query.Prepared prepared = query.prepare(new long[]{ 10L, 10L }, new long[]{ 20L, 20L }, dfs);

        DecoratedKey dk = Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(1));
        PrimaryKey pk = titleCtx.keyFactory().createPartitionKeyOnly(dk);
        long nowInSec = FBUtilities.nowInSeconds();
        ColumnMetadata titleCol = titleCtx.getDefinition();
        ColumnMetadata bodyCol = bodyCtx.getDefinition();

        org.apache.cassandra.db.rows.Row originalRow = buildTwoColumnRow(titleCol, "alpha alpha", bodyCol, "filler", nowInSec);
        float originalScore = prepared.scoreRow(dk, originalRow, nowInSec, prepared.createDocAnalyzers());
        assertThat(originalScore).isGreaterThan(0.0f);

        // Unchanged row validates with exact original score.
        PrimaryKeyWithMultiColumnScore unchanged = new PrimaryKeyWithMultiColumnScore(titleCtx, contexts, pk, originalScore, prepared);
        assertThat(unchanged.isIndexDataValid(originalRow, nowInSec)).isTrue();
        assertThat(unchanged.getExactScore(null, originalRow)).isEqualTo(originalScore);

        // Concurrent update that lowers the row's live score must be rejected so it cannot hold a stale rank.
        org.apache.cassandra.db.rows.Row lowerRow = buildTwoColumnRow(titleCol, "alpha filler filler filler", bodyCol, "filler", nowInSec);
        PrimaryKeyWithMultiColumnScore decreased = new PrimaryKeyWithMultiColumnScore(titleCtx, contexts, pk, originalScore, prepared);
        assertThat(decreased.isIndexDataValid(lowerRow, nowInSec)).isFalse();

        // Concurrent update that removes the matched term must also be rejected.
        org.apache.cassandra.db.rows.Row nonMatchingRow = buildTwoColumnRow(titleCol, "unrelated", bodyCol, "filler", nowInSec);
        PrimaryKeyWithMultiColumnScore nonMatching = new PrimaryKeyWithMultiColumnScore(titleCtx, contexts, pk, originalScore, prepared);
        assertThat(nonMatching.isIndexDataValid(nonMatchingRow, nowInSec)).isFalse();

        // Concurrent update that increases the row's live score remains valid with its updated live score.
        org.apache.cassandra.db.rows.Row higherRow = buildTwoColumnRow(titleCol, "alpha alpha alpha", bodyCol, "filler", nowInSec);
        PrimaryKeyWithMultiColumnScore increased = new PrimaryKeyWithMultiColumnScore(titleCtx, contexts, pk, originalScore, prepared);
        assertThat(increased.isIndexDataValid(higherRow, nowInSec)).isTrue();
        assertThat(increased.getExactScore(null, higherRow)).isGreaterThan(originalScore);
    }

    private static org.apache.cassandra.db.rows.Row buildTwoColumnRow(ColumnMetadata c1, String v1, ColumnMetadata c2, String v2, long nowInSec)
    {
        org.apache.cassandra.db.rows.Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(org.apache.cassandra.db.Clustering.EMPTY);
        long ts = nowInSec * 1_000_000L;
        builder.addCell(BufferCell.live(c1, ts, ByteBufferUtil.bytes(v1)));
        builder.addCell(BufferCell.live(c2, ts, ByteBufferUtil.bytes(v2)));
        return builder.build();
    }

    private void assertLiveSstablesHaveNoTombstones()
    {
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).isNotEmpty();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            assertThat(sstable.mayHaveTombstones()).as("Expected tombstone-free SSTable " + sstable).isFalse();
    }

    @Test
    public void testDifferentColumnAnalyzersAndBoundParameters() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // 'english' stems 'running' -> 'run' and drops stopword 'the'; 'standard' keeps 'running' and 'the'.
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'run fast', 'sprint')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'other', 'running fast')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'other', 'walking slow')");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'the running' LIMIT 10"),
                       row(1), row(2));

            // Bound weights and query string flip ranking between title-heavy and body-heavy weights.
            assertRows(execute("SELECT k FROM %s ORDER BY (title ^ ?, body ^ ?) BM25 OF ? LIMIT 10", 5.0f, 1.0f, "the running"),
                       row(1), row(2));
            assertRows(execute("SELECT k FROM %s ORDER BY (title ^ ?, body ^ ?) BM25 OF ? LIMIT 10", 1.0f, 5.0f, "the running"),
                       row(2), row(1));

            // Null and unset bound parameters for query and weight must be rejected cleanly.
            assertInvalidMessage("cannot be null",
                                 "SELECT k FROM %s ORDER BY (title ^ ?, body ^ 1.0) BM25 OF 'running' LIMIT 10", (Object) null);
            assertInvalidMessage("cannot be unset",
                                 "SELECT k FROM %s ORDER BY (title ^ ?, body ^ 1.0) BM25 OF 'running' LIMIT 10", ByteBufferUtil.UNSET_BYTE_BUFFER);
            assertInvalidMessage("Unsupported null value for BM25 ordering",
                                 "SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF ? LIMIT 10", (Object) null);
            assertInvalidMessage("Unsupported unset value for BM25 ordering",
                                 "SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF ? LIMIT 10", ByteBufferUtil.UNSET_BYTE_BUFFER);
        });
    }

    private void assertTopKParity(TextPaths paths,
                                  List<TextDocument> jsonDocs,
                                  Map<String, Float> weights,
                                  String queryText,
                                  boolean isAll,
                                  boolean crossFields,
                                  int limit,
                                  String cql) throws Exception
    {
        assertTopKParityWithExactTotalLengths(paths, jsonDocs, null, weights, queryText, isAll, crossFields, limit, cql);
    }

    private void assertTopKParityWithExactTotalLengths(TextPaths paths,
                                                       List<TextDocument> jsonDocs,
                                                       long[] exactTotalLengths,
                                                       Map<String, Float> weights,
                                                       String queryText,
                                                       boolean isAll,
                                                       boolean crossFields,
                                                       int limit,
                                                       String cql) throws Exception
    {
        TextQuery.Options opts = new TextQuery.Options(isAll, 0, 1, false, false, null, crossFields, 0, false);
        TextQuery query = paths.query(queryText, weights, opts);
        TextStatistics stats;
        if (exactTotalLengths == null)
        {
            stats = Texts.statistics(query, jsonDocs);
        }
        else
        {
            Texts.CountedWords counted = new Texts.CountedWords(jsonDocs)
            {
                @Override
                public void addPath(TextStatistics statistics, int i, int path)
                {
                    long docs = 0L;
                    for (TextDocument doc : jsonDocs)
                    {
                        if (doc.text(path) != null)
                            docs++;
                    }
                    statistics.addPath(i, docs, exactTotalLengths[path]);
                }
            };
            stats = TextStatistics.of(query, Collections.singletonList(counted), steps -> {});
        }
        TextScorer scorer = new TextScorer(RankedText.of(query, stats, false));

        List<ScoredDoc> expected = new ArrayList<>();
        for (int k = 0; k < jsonDocs.size(); k++)
        {
            float score = scorer.score(jsonDocs.get(k));
            if (!Float.isNaN(score))
                expected.add(new ScoredDoc(k, score));
        }
        expected.sort(ScoredDoc.COMPARATOR);
        List<ScoredDoc> topK = expected.subList(0, Math.min(limit, expected.size()));

        UntypedResultSet actual = execute(cql);
        assertThat(actual.size()).as(cql).isEqualTo(topK.size());
        int i = 0;
        for (UntypedResultSet.Row row : actual)
        {
            ScoredDoc exp = topK.get(i++);
            assertThat(row.getInt("k")).as(cql + " rank " + i).isEqualTo(exp.k);
            assertThat(Float.floatToIntBits(row.getFloat("score()")))
                .as(cql + " key " + exp.k)
                .isEqualTo(Float.floatToIntBits(exp.score));
        }
    }

    @Test
    public void testValidationErrors() throws Throwable
    {
        createTable("CREATE TABLE %s (pk text, ck text, st text static, title text, body text, plain text, unindexed text, tags list<text>, cat int, PRIMARY KEY (pk, ck)) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE CUSTOM INDEX ON %s(plain) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");

        // Single column in parens and duplicate columns.
        assertInvalidMessage("Multi-column BM25 ordering requires at least two columns",
                             "SELECT pk FROM %s ORDER BY (title ^ 2.0) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("Duplicate column title in BM25 ordering",
                             "SELECT pk FROM %s ORDER BY (title ^ 2.0, title ^ 1.0) BM25 OF 'hello' LIMIT 5");

        // Missing or unanalyzed indexes and unsupported column kinds.
        assertInvalidMessage("BM25 ordering on column unindexed requires an analyzed index",
                             "SELECT pk FROM %s ORDER BY (title, unindexed) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("BM25 ordering on column plain requires an analyzed index",
                             "SELECT pk FROM %s ORDER BY (title, plain) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("BM25 ordering on column tags requires an analyzed index",
                             "SELECT pk FROM %s ORDER BY (title, tags) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("BM25 ordering on partition key column pk is not supported",
                             "SELECT pk FROM %s ORDER BY (pk, title) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("BM25 ordering on clustering column ck is not supported",
                             "SELECT pk FROM %s ORDER BY (title, ck) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("BM25 ordering on static column st is not supported",
                             "SELECT pk FROM %s ORDER BY (title, st) BM25 OF 'hello' LIMIT 5");

        // Weight bounds [0.01, 100.0] on both sides, literal and bound.
        assertEmpty(execute("SELECT pk FROM %s ORDER BY (title ^ 0.01, body ^ 100.0) BM25 OF 'hello' LIMIT 5"));
        assertEmpty(execute("SELECT pk FROM %s ORDER BY (title ^ ?, body ^ ?) BM25 OF 'hello' LIMIT 5", 0.01f, 100.0f));
        assertInvalidMessage("between",
                             "SELECT pk FROM %s ORDER BY (title ^ 0.0099, body ^ 1.0) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("between",
                             "SELECT pk FROM %s ORDER BY (title ^ 100.01, body ^ 1.0) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("between",
                             "SELECT pk FROM %s ORDER BY (title ^ 0, body ^ 1.0) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("between",
                             "SELECT pk FROM %s ORDER BY (title ^ -1.5, body ^ 1.0) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("between",
                             "SELECT pk FROM %s ORDER BY (title ^ NaN, body ^ 1.0) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("between",
                             "SELECT pk FROM %s ORDER BY (title ^ Infinity, body ^ 1.0) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("between",
                             "SELECT pk FROM %s ORDER BY (title ^ -Infinity, body ^ 1.0) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("cannot be null",
                             "SELECT pk FROM %s ORDER BY (title ^ null, body ^ 1.0) BM25 OF 'hello' LIMIT 5");
        assertInvalidMessage("between",
                             "SELECT pk FROM %s ORDER BY (title ^ ?, body ^ 1.0) BM25 OF 'hello' LIMIT 5", 0.0099f);
        assertInvalidMessage("between",
                             "SELECT pk FROM %s ORDER BY (title ^ ?, body ^ 1.0) BM25 OF 'hello' LIMIT 5", 100.01f);
        assertInvalidMessage("between",
                             "SELECT pk FROM %s ORDER BY (title ^ ?, body ^ 1.0) BM25 OF 'hello' LIMIT 5", Float.NaN);
        assertInvalidMessage("between",
                             "SELECT pk FROM %s ORDER BY (title ^ ?, body ^ 1.0) BM25 OF 'hello' LIMIT 5", Float.POSITIVE_INFINITY);

        // Query length boundary (65535 bytes accepted, 65536 bytes rejected).
        StringBuilder maxQuery = new StringBuilder(65535);
        maxQuery.append("hello");
        while (maxQuery.length() < 65535)
            maxQuery.append(' ');
        assertEmpty(execute("SELECT pk FROM %s ORDER BY (title, body) BM25 OF ? LIMIT 5", maxQuery.toString()));
        maxQuery.append(' ');
        assertInvalidMessage("is too large to be sent to the replicas",
                             "SELECT pk FROM %s ORDER BY (title, body) BM25 OF ? LIMIT 5", maxQuery.toString());

        // Direction, options, single-column type/tie_breaker refusal, fuzzy/prefix option rules, empty/stopword query, combining orderings, and FACET BY.
        assertInvalidMessage("Descending BM25 ordering is not supported",
                             "SELECT pk FROM %s ORDER BY (title, body) BM25 OF 'hello' DESC LIMIT 5");
        assertInvalidMessage("bm25_options type must be best_fields_per_word, best_fields, most_fields, or cross_fields",
                             "SELECT pk FROM %s ORDER BY (title, body) BM25 OF 'hello' LIMIT 5 WITH bm25_options = {'type': 'phrase'}");
        assertInvalidMessage("bm25_options type is only supported for multi-column BM25 ordering",
                             "SELECT pk FROM %s ORDER BY title BM25 OF 'hello' LIMIT 5 WITH bm25_options = {'type': 'cross_fields'}");
        assertInvalidMessage("bm25_options tie_breaker is only supported for multi-column BM25 ordering",
                             "SELECT pk FROM %s ORDER BY title BM25 OF 'hello' LIMIT 5 WITH bm25_options = {'tie_breaker': '0.3'}");
        assertInvalidMessage("bm25_options prefix_length requires a non-zero fuzziness",
                             "SELECT pk FROM %s ORDER BY (title, body) BM25 OF 'hello' LIMIT 5 WITH bm25_options = {'prefix_length': '1'}");
        assertInvalidMessage("bm25_options max_expansions requires fuzziness or prefix",
                             "SELECT pk FROM %s ORDER BY title BM25 OF 'hello' LIMIT 5 WITH bm25_options = {'max_expansions': '10'}");
        assertInvalidMessage("FACET BY is not supported with fuzziness or prefix in bm25_options",
                             "SELECT pk FROM %s ORDER BY title BM25 OF 'hello' LIMIT 5 FACET BY cat WITH bm25_options = {'fuzziness': 'AUTO'}");
        assertInvalidMessage("FACET BY is not supported with fuzziness or prefix in bm25_options",
                             "SELECT pk FROM %s ORDER BY title BM25 OF 'hello' LIMIT 5 FACET BY cat WITH bm25_options = {'prefix': 'true'}");
        assertInvalidMessage("Unknown bm25_options key 'mode'",
                             "SELECT pk FROM %s ORDER BY (title, body) BM25 OF 'hello' LIMIT 5 WITH bm25_options = {'mode': 'cross_fields'}");
        execute("INSERT INTO %s (pk, ck, title, body) VALUES ('p', 'c', 'hello world', 'hello world')");
        for (BM25Options.Type type : BM25Options.Type.values())
        {
            for (String query : new String[]{ "", "the and" })
                assertInvalidMessage("BM25 query must contain at least one term",
                                     "SELECT pk FROM %s ORDER BY (title, body) BM25 OF '" + query + "' LIMIT 5 WITH bm25_options = {'type': '" + type.cqlName + "'}");
            assertEmpty(execute("SELECT pk FROM %s ORDER BY (title, body) BM25 OF 'hello world' LIMIT 5 WITH bm25_options = {'type': '" + type.cqlName + "', 'minimum_should_match': '3'}"));
        }
        assertInvalidMessage("doesn't support other ordering columns",
                             "SELECT pk FROM %s ORDER BY (title, body) BM25 OF 'hello', ck LIMIT 5");
        assertInvalidMessage("FACET BY is not supported with multi-column BM25 ordering",
                             "SELECT pk FROM %s ORDER BY (title, body) BM25 OF 'hello' LIMIT 5 FACET BY cat");

        // Exceeding MAX_COLUMNS (17 columns) must be rejected.
        StringBuilder create17 = new StringBuilder("CREATE TABLE %s (k int PRIMARY KEY");
        StringBuilder order17 = new StringBuilder();
        for (int i = 0; i < 17; i++)
        {
            create17.append(", c").append(i).append(" text");
            if (i > 0)
                order17.append(", ");
            order17.append('c').append(i);
        }
        create17.append(") WITH allow_multi_column_bm25 = true");
        createTable(create17.toString());
        for (int i = 0; i < 17; i++)
            createIndex("CREATE CUSTOM INDEX ON %s(c" + i + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        assertInvalidMessage("at most 16 columns",
                             "SELECT k FROM %s ORDER BY (" + order17 + ") BM25 OF 'hello' LIMIT 5");
    }

    private static void assertSameKeyScoreResults(UntypedResultSet actual, UntypedResultSet expected)
    {
        List<UntypedResultSet.Row> actualRows = new ArrayList<>();
        for (UntypedResultSet.Row r : actual)
            actualRows.add(r);
        List<UntypedResultSet.Row> expectedRows = new ArrayList<>();
        for (UntypedResultSet.Row r : expected)
            expectedRows.add(r);
        assertThat(actualRows).hasSize(expectedRows.size());
        assertThat(actualRows).isNotEmpty();
        for (int i = 0; i < expectedRows.size(); i++)
        {
            assertThat(actualRows.get(i).getInt("k")).isEqualTo(expectedRows.get(i).getInt("k"));
            assertThat(actualRows.get(i).getFloat("score()")).isEqualTo(expectedRows.get(i).getFloat("score()"));
        }
    }

    /**
     * Verifies overlapping Format JA SSTables with split-column rows, overwritten rows, cross-SSTable
     * partition and cell tombstones, and clustered range tombstones match live state across
     * {@code best_fields}, {@code cross_fields}, AND, OR, and {@code minimum_should_match}.
     */
    @Test
    public void testOverlappingSstablesSplitColumnsAndTombstones() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, tags text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        String titleIdx = createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        String bodyIdx = createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Flush 4 overlapping SSTables containing clean rows, split-column rows, overwrites, and tombstones.
        // SSTable 1
        for (int k = 0; k < 40; k++)
            execute("INSERT INTO %s (k, title, body, tags) VALUES (?, ?, ?, ?)",
                    k, "alpha doc" + k, "beta filler" + k, "gamma tag" + k);
        // Split-column rows (title only in SSTable 1, body written in SSTable 2, tags in SSTable 3).
        execute("INSERT INTO %s (k, title) VALUES (100, 'alpha alpha')");
        execute("INSERT INTO %s (k, title) VALUES (101, 'alpha')");
        // Overwritten row that starts very high-scoring in SSTable 1.
        execute("INSERT INTO %s (k, title, body, tags) VALUES (200, 'alpha alpha alpha beta beta', 'beta beta', 'gamma gamma')");
        // Row that will be deleted in SSTable 3.
        execute("INSERT INTO %s (k, title, body, tags) VALUES (201, 'alpha alpha alpha', 'beta beta beta', 'gamma')");
        // Row whose title cell will be tombstoned in SSTable 4.
        execute("INSERT INTO %s (k, title, body, tags) VALUES (202, 'alpha alpha alpha', 'beta', 'gamma')");
        flush();

        // SSTable 2 (overlaps token range of SSTable 1)
        for (int k = 40; k < 80; k++)
            execute("INSERT INTO %s (k, title, body, tags) VALUES (?, ?, ?, ?)",
                    k, "filler" + k, "alpha beta doc" + k, "tag" + k);
        execute("INSERT INTO %s (k, body) VALUES (100, 'beta beta')");
        execute("INSERT INTO %s (k, body) VALUES (101, 'beta')");
        // Overwrite key 200 to a much weaker match.
        execute("INSERT INTO %s (k, title, body, tags) VALUES (200, 'filler one two three', 'alpha beta filler', 'other')");
        flush();

        // SSTable 3 (adds clean rows, finishes split-column rows, and deletes key 201)
        for (int k = 80; k < 95; k++)
            execute("INSERT INTO %s (k, title, body, tags) VALUES (?, ?, ?, ?)",
                    k, "alpha beta", "gamma doc" + k, "alpha");
        execute("INSERT INTO %s (k, tags) VALUES (100, 'gamma gamma')");
        execute("INSERT INTO %s (k, tags) VALUES (101, 'other')");
        execute("DELETE FROM %s WHERE k = 201");
        flush();

        // SSTable 4 (cell tombstone on key 202's title + fresh clean winner)
        execute("DELETE title FROM %s WHERE k = 202");
        execute("INSERT INTO %s (k, title, body, tags) VALUES (300, 'alpha alpha beta', 'beta gamma', 'gamma')");
        flush();

        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(4);
        awaitSharedRows();

        // Deleted key 201 must never appear; cell-tombstoned key 202 must not match AND on 'alpha beta';
        // split-column key 100 must match AND on 'alpha beta gamma'; overwritten key 200 must not outrank 300.
        String[] queries = {
            "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0, tags ^ 2.0) BM25 OF 'alpha beta gamma' LIMIT 20",
            "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0, tags ^ 2.0) BM25 OF 'alpha beta gamma' LIMIT 20 WITH bm25_options = {'type': 'cross_fields'}",
            "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0, tags ^ 2.0) BM25 OF 'alpha beta' LIMIT 25",
            "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0, tags ^ 2.0) BM25 OF 'alpha beta gamma' LIMIT 25 WITH bm25_options = {'operator': 'OR'}",
            "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0, tags ^ 2.0) BM25 OF 'alpha beta gamma' LIMIT 25 WITH bm25_options = {'minimum_should_match': '2'}"
        };

        for (String q : queries)
        {
            UntypedResultSet rs = execute(q);
            List<Integer> keys = new ArrayList<>();
            float prevScore = Float.POSITIVE_INFINITY;
            for (UntypedResultSet.Row row : rs)
            {
                int k = row.getInt("k");
                float score = row.getFloat("score()");
                assertThat(k).as("deleted key 201 must not appear for " + q).isNotEqualTo(201);
                assertThat(score).isLessThanOrEqualTo(prevScore);
                prevScore = score;
                keys.add(k);
            }
            assertThat(keys).as("split-column key 100 must match " + q).contains(100);
            assertThat(keys).as("clean winner 300 must match " + q).contains(300);
            if (!q.contains("'operator': 'OR'") && !q.contains("minimum_should_match"))
                assertThat(keys).as("cell-tombstoned key 202 lacks alpha for " + q).doesNotContain(202);
        }

        // Dropping indexes down to one analyzed text index keeps single-column BM25 working.
        dropIndex("DROP INDEX %s." + titleIdx);
        dropIndex("DROP INDEX %s." + bodyIdx);
        assertThat(execute("SELECT k FROM %s ORDER BY tags BM25 OF 'gamma' LIMIT 5")).isNotEmpty();
    }

    /**
     * Verifies clustered tables with range tombstones across overlapping Format JA SSTables exclude
     * deleted clustering slices while keeping live siblings scored accurately.
     */
    @Test
    public void testOverlappingSstablesWithRangeTombstones() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int, ck int, title text, body text, PRIMARY KEY (pk, ck)) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        for (int ck = 0; ck < 20; ck++)
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, ?, 'alpha alpha', 'beta')", ck);
        for (int pk = 2; pk <= 15; pk++)
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (?, 0, 'alpha', 'beta')", pk);
        flush();

        // Range-delete ck 5..14 of pk=1 in a second SSTable and update ck=19.
        execute("DELETE FROM %s WHERE pk = 1 AND ck >= 5 AND ck <= 14");
        execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, 19, 'alpha alpha alpha', 'beta beta')");
        flush();
        awaitSharedRows();

        UntypedResultSet rs = execute("SELECT pk, ck, score() FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 50");
        assertThat(rs.size()).isEqualTo(24);
        UntypedResultSet.Row first = rs.iterator().next();
        assertThat(first.getInt("pk")).isEqualTo(1);
        assertThat(first.getInt("ck")).isEqualTo(19);
        for (UntypedResultSet.Row row : rs)
        {
            if (row.getInt("pk") == 1)
            {
                int ck = row.getInt("ck");
                assertThat(ck < 5 || ck > 14).as("deleted clustering " + ck).isTrue();
            }
        }
    }

    /**
     * Verifies large live memtables (more than 5,000 partitions) over overlapping SSTables score
     * memtable-only rows directly from {@code CompactTextMemtableIndex} and reconcile shared,
     * overwritten, and deleted rows identically before and after flush.
     */
    @Test
    public void testLargeMemtableOverFiveThousandPartitions() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Flush two overlapping SSTables of 200 rows each.
        for (int k = 0; k < 200; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)",
                    k, (k % 5 == 0 ? "alpha beta " : "alpha ") + "s1_" + k, "beta common " + k);
        flush();
        for (int k = 200; k < 400; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)",
                    k, "s2_" + k, (k % 4 == 0 ? "alpha beta " : "beta ") + "common " + k);
        flush();
        awaitSharedRows();

        // Insert 5,200 brand-new partitions into the live memtable without flushing.
        for (int k = 1000; k < 6200; k++)
        {
            String title = k == 5500 ? "alpha alpha alpha beta beta beta"
                                     : (k % 100 == 0 ? "alpha beta" : "filler" + k);
            String body = k == 5501 ? "alpha alpha beta beta"
                                    : (k % 50 == 0 ? "alpha beta" : "noise" + (k % 17));
            execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)", k, title, body);
        }
        // Mutate and delete flushed SSTable rows inside the same large memtable.
        for (int k = 0; k < 10; k++)
            execute("DELETE FROM %s WHERE k = ?", k);
        for (int k = 10; k < 20; k++)
            execute("DELETE title FROM %s WHERE k = ?", k);
        for (int k = 20; k < 30; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'alpha beta filler', 'beta')", k);

        String[] queries = {
            "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 1",
            "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 15",
            "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 40 WITH bm25_options = {'type': 'cross_fields'}",
            "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 25 WITH bm25_options = {'operator': 'OR'}"
        };

        List<List<long[]>> beforeFlushResults = new ArrayList<>();
        for (String q : queries)
        {
            UntypedResultSet rs = execute(q);
            List<long[]> rows = new ArrayList<>();
            for (UntypedResultSet.Row r : rs)
            {
                int k = r.getInt("k");
                assertThat(k < 0 || k > 9).as("deleted key " + k + " must not appear").isTrue();
                rows.add(new long[]{ k, Float.floatToIntBits(r.getFloat("score()")) });
            }
            assertThat(rows).isNotEmpty();
            assertThat(rows.get(0)[0]).as("top memtable winner 5500 for " + q).isEqualTo(5500);
            beforeFlushResults.add(rows);
        }

        // Flush the 5,200-partition memtable and assert bit-identical results and scores after flush.
        flush();
        awaitSharedRows();
        for (int i = 0; i < queries.length; i++)
        {
            UntypedResultSet after = execute(queries[i]);
            List<long[]> expected = beforeFlushResults.get(i);
            assertThat(after.size()).as("after flush size for " + queries[i]).isEqualTo(expected.size());
            int idx = 0;
            for (UntypedResultSet.Row r : after)
            {
                long[] exp = expected.get(idx++);
                assertThat(r.getInt("k")).as("after flush rank " + idx + " for " + queries[i]).isEqualTo((int) exp[0]);
                assertThat(Float.floatToIntBits(r.getFloat("score()")))
                    .as("after flush score key " + exp[0] + " for " + queries[i])
                    .isEqualTo((int) exp[1]);
            }
        }
    }

    /**
     * Verifies per-SSTable TTL fallback when one SSTable has no TTLs and another carries expiring TTL cells.
     */
    @Test
    public void testMixedTtlAndCleanSstables() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Clean non-TTL SSTable
        for (int k = 0; k < 40; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'alpha filler', 'beta filler')", k);
        execute("INSERT INTO %s (k, title, body) VALUES (50, 'alpha alpha', 'beta')");
        flush();

        // TTL SSTable with short-lived and long-lived winners.
        execute("INSERT INTO %s (k, title, body) VALUES (100, 'alpha alpha alpha alpha', 'beta beta') USING TTL 1");
        execute("INSERT INTO %s (k, title, body) VALUES (101, 'alpha alpha alpha', 'beta beta') USING TTL 3600");
        execute("INSERT INTO %s (k, title, body) VALUES (102, 'alpha alpha alpha alpha', 'beta') USING TTL 1");
        flush();
        awaitSharedRows();

        List<SSTableReader> sstables = new ArrayList<>(getCurrentColumnFamilyStore().getLiveSSTables());
        assertThat(sstables).hasSize(2);
        int noTtlCount = 0;
        int ttlCount = 0;
        for (SSTableReader r : sstables)
        {
            if (r.getMaxTTL() == Cell.NO_TTL)
                noTtlCount++;
            else
                ttlCount++;
        }
        assertThat(noTtlCount).isEqualTo(1);
        assertThat(ttlCount).isEqualTo(1);

        // Wait until the 1-second TTL expires, polling instead of a fixed sleep.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        List<Integer> afterKeys = Collections.emptyList();
        while (System.nanoTime() < deadline)
        {
            UntypedResultSet rs = execute("SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10");
            afterKeys = new ArrayList<>();
            for (UntypedResultSet.Row r : rs)
                afterKeys.add(r.getInt("k"));
            if (!afterKeys.contains(100) && !afterKeys.contains(102))
                break;
            Thread.sleep(100L);
        }
        assertThat(afterKeys).doesNotContain(100, 102);
        assertThat(afterKeys.get(0)).isEqualTo(101);
        assertThat(afterKeys.get(1)).isEqualTo(50);
    }

    /**
     * Verifies upper-bound divided-row ordering stops early on low-ceiling divided rows while still
     * surfacing high-scoring divided rows accurately.
     */
    @Test
    public void testDividedRowsUpperBoundEarlyStop() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // 30 clean high-scoring rows in SSTable 1 + 200 divided rows that start weak + 70 noise rows.
        for (int k = 0; k < 30; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'alpha beta filler', 'beta filler')", k);
        for (int k = 30; k < 100; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'noise one two', 'noise three four')", k);
        for (int k = 100; k < 300; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'alpha filler one two three four', 'beta filler one two three four')", k);
        flush();

        // Overwrite all 200 divided rows in SSTable 2, making 5 of them top winners and 195 weak.
        for (int k = 100; k < 300; k++)
        {
            String t = k < 105 ? "alpha alpha beta beta beta" : "alpha filler one two three four five six";
            String b = k < 105 ? "alpha beta beta" : "beta filler one two three four five six";
            execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)", k, t, b);
        }
        flush();
        awaitSharedRows();

        UntypedResultSet top5 = execute("SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5");
        assertThat(top5.size()).isEqualTo(5);
        Set<Integer> top5Keys = new HashSet<>();
        for (UntypedResultSet.Row r : top5)
            top5Keys.add(r.getInt("k"));
        assertThat(top5Keys).containsExactlyInAnyOrder(100, 101, 102, 103, 104);

        UntypedResultSet top15 = execute("SELECT k FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 15");
        assertThat(top15.size()).isEqualTo(15);
        int idx = 0;
        for (UntypedResultSet.Row r : top15)
        {
            int k = r.getInt("k");
            if (idx < 5)
                assertThat(k).isBetween(100, 104);
            else
                assertThat(k).isBetween(0, 29);
            idx++;
        }
    }

    /**
     * Verifies overlapping Format JA SSTables serve top-K queries from the index fast path without
     * reading every matching row from base SSTables.
     */
    @Test
    public void testFastPathReadCountOverOverlappingSstables() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Flush 1,200 matching rows interleaved across 4 overlapping SSTables.
        for (int s = 0; s < 4; s++)
        {
            for (int i = 0; i < 300; i++)
            {
                int k = i * 4 + s;
                String title = k < 12 ? "alpha alpha beta beta" : "alpha filler one two";
                execute("INSERT INTO %s (k, title, body) VALUES (?, ?, 'beta filler three four')", k, title);
            }
            flush();
        }
        awaitSharedRows();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThat(cfs.getLiveSSTables()).hasSize(4);

        long readsBefore = partitionReads();
        UntypedResultSet rs = execute("SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10");
        long readsDelta = partitionReads() - readsBefore;

        assertThat(rs.size()).isEqualTo(10);
        for (UntypedResultSet.Row r : rs)
            assertThat(r.getInt("k")).isBetween(0, 11);
        assertThat(readsDelta).as("fast path must not read all 1,200 matching rows").isBetween(1L, 30L);
    }

    /**
     * Verifies live-memtable delete watermarks, partition deletions, and surviving newer cells on
     * both skiplist and trie memtables over flushed Format JA SSTables.
     */
    @Test
    public void testLiveMemtableDeletesAndSurvivingCellsOnBothMemtables() throws Throwable
    {
        verifyLiveMemtableDeletesAndSurvivingCells(" WITH memtable = 'skiplist'");
        verifyLiveMemtableDeletesAndSurvivingCells(" WITH memtable = 'trie'");
    }

    private void verifyLiveMemtableDeletesAndSurvivingCells(String memtableClause) throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text)" + memtableClause + " AND allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        long baseTs = FBUtilities.timestampMicros();
        // Flush rows across two overlapping SSTables, including k=3 written at a higher timestamp.
        for (int k = 1; k <= 20; k++)
        {
            long ts = k == 3 ? baseTs + 10_000L : baseTs;
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'alpha alpha', 'beta') USING TIMESTAMP ?", k, ts);
        }
        flush();
        for (int k = 21; k <= 40; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'alpha filler', 'beta filler') USING TIMESTAMP ?", k, baseTs);
        flush();
        awaitSharedRows();

        // Insert then delete rows/cells inside the same live memtable to produce delete watermarks.
        execute("INSERT INTO %s (k, title, body) VALUES (100, 'alpha alpha', 'beta')");
        execute("DELETE title FROM %s WHERE k = 100");
        execute("INSERT INTO %s (k, title, body) VALUES (101, 'alpha alpha', 'beta')");
        execute("DELETE FROM %s WHERE k = 101");

        // Partition deletion on SSTable row k=1.
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE k = 1", baseTs + 5_000L);

        // Partition deletion on k=2 followed by a newer surviving live cell in the memtable.
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE k = 2", baseTs + 5_000L);
        execute("INSERT INTO %s (k, body) VALUES (2, 'alpha beta') USING TIMESTAMP ?", baseTs + 6_000L);

        // Older partition deletion on k=3 whose SSTable cells have a higher timestamp and must survive.
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE k = 3", baseTs + 5_000L);

        UntypedResultSet andRs = execute("SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 50");
        Set<Integer> andKeys = new HashSet<>();
        for (UntypedResultSet.Row r : andRs)
            andKeys.add(r.getInt("k"));
        assertThat(andKeys).doesNotContain(1, 100, 101);
        assertThat(andKeys).contains(2, 3);

        UntypedResultSet orRs = execute("SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 50 WITH bm25_options = {'operator': 'OR'}");
        Set<Integer> orKeys = new HashSet<>();
        for (UntypedResultSet.Row r : orRs)
            orKeys.add(r.getInt("k"));
        assertThat(orKeys).doesNotContain(1, 101);
        assertThat(orKeys).contains(2, 3, 100);
    }

    /**
     * Verifies batch refill after post-filtering does not drop a row whose live score was lowered
     * below the previous batch ceiling by a live memtable cell tombstone.
     */
    @Test
    public void testRefillWithMemtableCellTombstoneLoweringScore() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, keep int, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(keep) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // 80 filtered-out high-scoring rows force SORT_THEN_FILTER to refill beyond its initial batch,
        // while 250 keep=1 rows keep the filter unselective so BM25 ordering drives execution.
        for (int k = 1; k <= 80; k++)
            execute("INSERT INTO %s (k, keep, title, body) VALUES (?, 0, 'alpha alpha alpha alpha', 'beta beta')", k);
        // Key 100 starts with the highest SSTable score, then loses title via a memtable cell tombstone
        // so its true live score falls below keys 1..80 and must be returned during refill.
        execute("INSERT INTO %s (k, keep, title, body) VALUES (100, 1, 'alpha alpha alpha alpha alpha', 'alpha beta')");
        for (int k = 200; k < 450; k++)
            execute("INSERT INTO %s (k, keep, title, body) VALUES (?, 1, 'filler one two three', 'alpha beta filler one two three four')", k);
        flush();

        // Cell tombstone lowers key 100's live score below the initial batch ceiling without deleting the row.
        execute("DELETE title FROM %s WHERE k = 100");

        UntypedResultSet rs = execute("SELECT k, score() FROM %s WHERE keep = 1 ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 3");
        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row r : rs)
            keys.add(r.getInt("k"));
        assertThat(keys).hasSize(3);
        assertThat(keys.get(0)).isEqualTo(100);
    }

    /**
     * Verifies two overlapping tombstone-only (0-row) SSTables alongside data SSTables keep
     * shared-row views usable on the fast path while excluding every deleted key.
     */
    @Test
    public void testTwoOverlappingTombstoneOnlySstables() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        for (int k = 0; k < 400; k += 2)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'alpha filler', 'beta filler')", k);
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'alpha alpha alpha', 'beta beta')");
        execute("INSERT INTO %s (k, title, body) VALUES (4, 'alpha alpha alpha', 'beta beta')");
        flush();

        for (int k = 1; k < 400; k += 2)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'alpha filler', 'beta filler')", k);
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'alpha alpha', 'beta beta')");
        flush();

        // Two overlapping tombstone-only SSTables (0 indexed rows each).
        execute("DELETE FROM %s WHERE k = 2");
        execute("DELETE FROM %s WHERE k = 200");
        flush();
        execute("DELETE FROM %s WHERE k = 4");
        execute("DELETE FROM %s WHERE k = 202");
        flush();
        awaitSharedRows();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThat(cfs.getLiveSSTables()).hasSize(4);

        long readsBefore = partitionReads();
        UntypedResultSet rs = execute("SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10");
        long readsDelta = partitionReads() - readsBefore;

        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row r : rs)
            keys.add(r.getInt("k"));
        assertThat(keys).hasSize(10);
        assertThat(keys).doesNotContain(2, 4, 200, 202);
        assertThat(keys.get(0)).isEqualTo(3);
        assertThat(readsDelta).as("fast path must stay active with two tombstone-only SSTables").isBetween(1L, 30L);
    }

    /**
     * Verifies two concurrent dirty memtables with split-column updates and deletions reconcile
     * accurately before and after flushing both memtables.
     */
    @Test
    public void testMultipleConcurrentDirtyMemtables() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        for (int k = 1; k <= 20; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'alpha filler', 'beta filler')", k);
        flush();

        // Write into first live memtable.
        execute("INSERT INTO %s (k, title) VALUES (100, 'alpha alpha alpha')");
        execute("INSERT INTO %s (k, title, body) VALUES (101, 'alpha alpha', 'beta')");
        execute("INSERT INTO %s (k, title, body) VALUES (102, 'alpha alpha alpha', 'beta beta')");

        withFlushWaitingForWrites(() -> {
            // Write split-column completion for 100 and delete 102 in the second live memtable.
            execute("INSERT INTO %s (k, body) VALUES (100, 'beta beta')");
            execute("DELETE FROM %s WHERE k = 102");
            execute("INSERT INTO %s (k, title, body) VALUES (103, 'alpha', 'beta')");
            assertTwoDirtyMemtables();

            List<Integer> keys = keysOf(execute("SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10"));
            assertThat(keys).contains(100, 101, 103);
            assertThat(keys).doesNotContain(102);
            assertThat(keys.get(0)).isEqualTo(100);
        });
    }

    /**
     * Verifies aborted compaction (replacing reader clones) and full compaction leave shared-row
     * tracking consistent with identical results and zero self-overlap.
     */
    @Test
    public void testCompactionAndReaderCloneSwap() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        for (int s = 0; s < 3; s++)
        {
            for (int i = 0; i < 60; i++)
            {
                int k = i * 3 + s;
                String t = k < 6 ? "alpha alpha beta" : "alpha filler";
                execute("INSERT INTO %s (k, title, body) VALUES (?, ?, 'beta filler')", k, t);
            }
            flush();
        }
        awaitSharedRows();

        String cql = "SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10";
        List<Integer> baseline = new ArrayList<>();
        for (UntypedResultSet.Row r : execute(cql))
            baseline.add(r.getInt("k"));
        assertThat(baseline).hasSize(10);

        // Replace a live reader with an identical-Descriptor clone (as on aborted compaction or
        // summary rebuild) and verify cached shared-row lists stay usable without re-comparing.
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader original = cfs.getLiveSSTables().iterator().next();
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(original, OperationType.INDEX_SUMMARY))
        {
            assertThat(txn).isNotNull();
            txn.update(original.cloneWithRestoredStart(original.getFirst()), true);
            txn.finish();
        }

        long readsBefore = partitionReads();
        List<Integer> afterCloneSwap = new ArrayList<>();
        for (UntypedResultSet.Row r : execute(cql))
            afterCloneSwap.add(r.getInt("k"));
        long readsDelta = partitionReads() - readsBefore;
        assertThat(afterCloneSwap).isEqualTo(baseline);
        assertThat(readsDelta).as("shared-row runs must stay cached across identical-Descriptor clone swap").isBetween(1L, 30L);

        // Full compaction produces the same ranking.
        compactWithSavedMode();
        List<Integer> afterCompact = new ArrayList<>();
        for (UntypedResultSet.Row r : execute(cql))
            afterCompact.add(r.getInt("k"));
        assertThat(afterCompact).isEqualTo(baseline);
    }

    /**
     * Verifies a partition or range deletion followed by a newer surviving cell in another column
     * returns the surviving row with its exact live score both before and after flush on skiplist
     * and trie memtables.
     */
    @Test
    public void testFlushedPartitionAndRangeDeletionWithSurvivingCell() throws Throwable
    {
        verifyFlushedPartitionDeletionWithSurvivingCell(" WITH memtable = 'skiplist'");
        verifyFlushedPartitionDeletionWithSurvivingCell(" WITH memtable = 'trie'");
        verifyFlushedRangeDeletionWithSurvivingCell(" WITH memtable = 'skiplist'");
        verifyFlushedRangeDeletionWithSurvivingCell(" WITH memtable = 'trie'");
    }

    private void verifyFlushedPartitionDeletionWithSurvivingCell(String memtableClause) throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text)" + memtableClause + " AND allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        for (int k = 10; k < 30; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'filler one', 'filler two')", k);

        long ts = FBUtilities.timestampMicros();
        // Write both columns, partition-delete the row, then re-insert only body in the same memtable.
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'alpha alpha', 'beta') USING TIMESTAMP ?", ts);
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE k = 1", ts + 1L);
        execute("INSERT INTO %s (k, body) VALUES (1, 'alpha beta') USING TIMESTAMP ?", ts + 2L);
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'alpha', 'beta') USING TIMESTAMP ?", ts);

        beforeAndAfterFlush(() -> {
            UntypedResultSet andRs = execute("SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10");
            List<Integer> andKeys = new ArrayList<>();
            for (UntypedResultSet.Row r : andRs)
                andKeys.add(r.getInt("k"));
            assertThat(andKeys).containsExactly(2, 1);

            UntypedResultSet orRs = execute("SELECT k, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'operator': 'OR'}");
            List<Integer> orKeys = new ArrayList<>();
            for (UntypedResultSet.Row r : orRs)
                orKeys.add(r.getInt("k"));
            assertThat(orKeys).containsExactly(2, 1);
        });
    }

    private void verifyFlushedRangeDeletionWithSurvivingCell(String memtableClause) throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int, ck int, title text, body text, PRIMARY KEY (pk, ck))" + memtableClause + " AND allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        for (int pk = 10; pk < 50; pk++)
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (?, 0, 'filler one', 'filler two')", pk);

        long ts = FBUtilities.timestampMicros();
        for (int ck = 0; ck <= 5; ck++)
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, ?, 'alpha alpha', 'beta') USING TIMESTAMP ?", ck, ts);
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 1 AND ck >= 0 AND ck <= 5", ts + 1L);
        execute("INSERT INTO %s (pk, ck, body) VALUES (1, 2, 'alpha beta') USING TIMESTAMP ?", ts + 2L);
        execute("INSERT INTO %s (pk, ck, title, body) VALUES (2, 0, 'alpha', 'beta') USING TIMESTAMP ?", ts);

        beforeAndAfterFlush(() -> {
            UntypedResultSet andRs = execute("SELECT pk, ck, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10");
            List<String> andKeys = new ArrayList<>();
            for (UntypedResultSet.Row r : andRs)
                andKeys.add(r.getInt("pk") + ":" + r.getInt("ck"));
            assertThat(andKeys).containsExactly("2:0", "1:2");

            UntypedResultSet orRs = execute("SELECT pk, ck, score() FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'operator': 'OR'}");
            List<String> orKeys = new ArrayList<>();
            for (UntypedResultSet.Row r : orRs)
                orKeys.add(r.getInt("pk") + ":" + r.getInt("ck"));
            assertThat(orKeys).containsExactly("2:0", "1:2");
        });
    }

    /**
     * Verifies saved shared-row lists survive a reload even when the first query after reload
     * touches only a single partition and SSTable.
     */
    @Test
    public void testSavedCacheReloadAfterNarrowInitialQuery() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        for (int s = 0; s < 3; s++)
        {
            for (int i = 0; i < 80; i++)
            {
                int k = i * 3 + s;
                execute("INSERT INTO %s (k, title, body) VALUES (?, 'alpha filler', 'beta filler')", k);
            }
            flush();
        }
        awaitSharedRows();

        // Reload a fresh SaiSharedRows from saved caches without running background comparison.
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        assertThat(group).isNotNull();
        assertThat(cfs.getLiveSSTables()).hasSize(3);
        group.reloadSharedRowsForTesting();

        // A narrow single-partition query followed immediately by a full multi-SSTable query must
        // keep saved shared-row lists intact so the full query runs on the fast path right away.
        assertThat(execute("SELECT k FROM %s WHERE k = 0 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5")).hasSize(1);
        long readsBefore = partitionReads();
        UntypedResultSet full = execute("SELECT k, score() FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10");
        long readsDelta = partitionReads() - readsBefore;
        assertThat(full).hasSize(10);
        assertThat(readsDelta).as("saved shared-row lists must survive narrow initial query").isBetween(1L, 30L);
    }

    @Test
    public void testAllowMultiColumnBm25OptInAndLifecycle() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, unindexed text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        assertThat(group).isNotNull();
        TableId tableId = cfs.metadata().id;

        // Default allow_multi_column_bm25 is false.
        assertThat(cfs.metadata().params.allowMultiColumnBm25()).isFalse();

        // Flush two overlapping SSTables and verify no SaiSharedRows or saved_caches files are created.
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'alpha alpha', 'beta')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'alpha', 'filler')");
        flush();
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'alpha', 'beta')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'alpha', 'beta beta')");
        flush();

        assertThat(group.getOrCreateSharedRows()).isNull();
        assertThat(sharedRowsFiles(tableId)).isEmpty();

        // Single-column BM25 works with allow_multi_column_bm25 = false.
        assertThat(execute("SELECT k FROM %s ORDER BY title BM25 OF 'alpha' LIMIT 5")).hasSize(3);

        // Missing-index validation runs before the allow_multi_column_bm25 check.
        assertThatThrownBy(() -> execute("SELECT k FROM %s ORDER BY (title, unindexed) BM25 OF 'alpha' LIMIT 5"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("BM25 ordering on column unindexed requires an analyzed index");

        // Multi-column BM25 is rejected until allow_multi_column_bm25 = true.
        String multiQuery = "SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5";
        assertThatThrownBy(() -> execute(multiQuery))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("allow_multi_column_bm25 = true")
            .hasMessageContaining("ALTER TABLE");

        // Enabling allow_multi_column_bm25 automatically initializes SaiSharedRows and compares existing SSTables.
        alterTable("ALTER TABLE %s WITH allow_multi_column_bm25 = true");
        assertThat(cfs.metadata().params.allowMultiColumnBm25()).isTrue();
        assertThat(awaitSharedRowsFiles(tableId)).isNotEmpty();

        assertThat(execute(multiQuery)).hasSize(3);
        SelectStatement retained = (SelectStatement) QueryProcessor.parseStatement(formatQuery(multiQuery))
                                                                   .prepare(ClientState.forInternalCalls());
        assertThat(retained.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT).result.rows).hasSize(3);
        PreparedStatement prepared = sessionNet().prepare(formatQuery(multiQuery));
        assertThat(sessionNet().execute(prepared.bind()).all()).hasSize(3);

        // Disabling allow_multi_column_bm25 closes SaiSharedRows, deletes saved_caches files, and rejects queries,
        // including retained prepared statements executed directly without going through the prepared cache.
        alterTable("ALTER TABLE %s WITH allow_multi_column_bm25 = false");
        assertThat(cfs.metadata().params.allowMultiColumnBm25()).isFalse();
        assertThat(group.getOrCreateSharedRows()).isNull();
        assertThat(sharedRowsFiles(tableId)).isEmpty();

        assertThatThrownBy(() -> execute(multiQuery))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("allow_multi_column_bm25 = true");
        assertThatThrownBy(() -> retained.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("allow_multi_column_bm25 = true");
        assertThatThrownBy(() -> sessionNet().execute(prepared.bind()))
            .hasMessageContaining("allow_multi_column_bm25 = true");
        assertThatThrownBy(() -> sessionNet().prepare(formatQuery(multiQuery)))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("allow_multi_column_bm25 = true");
        assertThat(execute("SELECT k FROM %s ORDER BY title BM25 OF 'alpha' LIMIT 5")).hasSize(3);

        // Re-enabling allow_multi_column_bm25 automatically re-initializes SaiSharedRows and restores multi-column BM25.
        alterTable("ALTER TABLE %s WITH allow_multi_column_bm25 = true");
        assertThat(awaitSharedRowsFiles(tableId)).isNotEmpty();
        assertThat(execute(multiQuery)).hasSize(3);

        // Mixed-case table names produce valid quoted ALTER TABLE guidance in the error message.
        String quotedTable = KEYSPACE + ".\"MixedCaseBm25\"";
        execute("CREATE TABLE " + quotedTable + " (k int PRIMARY KEY, title text, body text)");
        execute("CREATE CUSTOM INDEX ON " + quotedTable + "(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("CREATE CUSTOM INDEX ON " + quotedTable + "(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        assertThatThrownBy(() -> execute("SELECT k FROM " + quotedTable + " ORDER BY (title, body) BM25 OF 'alpha' LIMIT 5"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("ALTER TABLE " + quotedTable + " WITH allow_multi_column_bm25 = true");
    }

    /**
     * Verifies OpenSearch-aligned {@code best_fields}, {@code most_fields}, {@code best_fields_per_word},
     * and {@code cross_fields} with {@code tie_breaker}, {@code AND}, {@code OR}, and
     * {@code minimum_should_match} across GA (reconciled live), JA memtable, clean JA SSTable, and
     * overlapping JA SSTables with divided rows.
     */
    @Test
    public void testAllScoringTypesTieBreakerAndIndependentPerColumnMatching() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, tags text) WITH allow_multi_column_bm25 = true");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

            // k=1: has all 3 words in BOTH title and body (benefits from tie_breaker and most_fields).
            // k=2: has all 3 words in title only (shorter title than k=1, beats k=1 when tie_breaker=0).
            // k=3: has 'alpha beta' in title and 'gamma' in body (cross-column match only for AND; 2-word match in title for msm=2).
            // k=4: has 'alpha' in title, 'beta' in body, 'gamma' in tags (cross-column match for bfpw AND; fails best_fields/most_fields for msm>=2).
            // k=5: has 'alpha beta' in body and 'alpha beta' in tags (matches msm=2 in TWO fields; fails AND).
            execute("INSERT INTO %s (k, title, body, tags) VALUES (1, 'alpha beta gamma pad', 'alpha beta gamma', 'pad')");
            execute("INSERT INTO %s (k, title, body, tags) VALUES (2, 'alpha beta gamma', 'pad', 'pad')");
            execute("INSERT INTO %s (k, title, body, tags) VALUES (3, 'alpha beta pad pad', 'gamma pad pad', 'pad')");
            execute("INSERT INTO %s (k, title, body, tags) VALUES (4, 'alpha pad pad', 'beta pad pad', 'gamma pad pad')");
            execute("INSERT INTO %s (k, title, body, tags) VALUES (5, 'pad', 'alpha beta', 'alpha beta')");
            for (int k = 10; k < 20; k++)
                execute("INSERT INTO %s (k, title, body, tags) VALUES (?, 'noise one', 'noise two', 'noise three')", k);

            beforeAndAfterFlush(() -> {
                String base = "SELECT k, score() FROM %s ORDER BY (title ^ 2.0, body ^ 1.5, tags ^ 1.0) BM25 OF 'alpha beta gamma' LIMIT 10";

                // best_fields_per_word AND without tie_breaker: k=1,2,3,4 all match; k=2 beats k=1 due to shorter title.
                List<Integer> bfpw0 = keysOf(execute(base + " WITH bm25_options = {'type': 'best_fields_per_word'}"));
                assertThat(bfpw0).containsExactlyInAnyOrder(1, 2, 3, 4);
                assertThat(bfpw0.get(0)).isEqualTo(2);

                // best_fields_per_word AND with tie_breaker=0.8: k=1 gains body credit and overtakes k=2.
                List<Integer> bfpwTb = keysOf(execute(base + " WITH bm25_options = {'type': 'best_fields_per_word', 'tie_breaker': '0.8'}"));
                assertThat(bfpwTb).containsExactlyInAnyOrder(1, 2, 3, 4);
                assertThat(bfpwTb.get(0)).isEqualTo(1);

                // best_fields AND: only k=1 and k=2 have all 3 words in a single column; k=2 wins without tie_breaker.
                List<Integer> bfAnd0 = keysOf(execute(base + " WITH bm25_options = {'type': 'best_fields'}"));
                assertThat(bfAnd0).containsExactly(2, 1);

                // best_fields AND with tie_breaker=0.8: k=1 gains 0.8 * bodyScore and beats k=2.
                List<Integer> bfAndTb = keysOf(execute(base + " WITH bm25_options = {'type': 'best_fields', 'tie_breaker': '0.8'}"));
                assertThat(bfAndTb).containsExactly(1, 2);

                // best_fields with minimum_should_match=2 (and 67%): k=1, 2, 3, 5 match (k=4 has at most 1 word per column).
                List<Integer> bfMsm2 = keysOf(execute(base + " WITH bm25_options = {'type': 'best_fields', 'minimum_should_match': '2'}"));
                assertThat(bfMsm2).containsExactlyInAnyOrder(1, 2, 3, 5);
                List<Integer> bfPct = keysOf(execute(base + " WITH bm25_options = {'type': 'best_fields', 'minimum_should_match': '67%%'}"));
                assertThat(bfPct).isEqualTo(bfMsm2);

                // most_fields AND: only k=1 and k=2 match; k=1 sums title + body and beats k=2.
                List<Integer> mfAnd = keysOf(execute(base + " WITH bm25_options = {'type': 'most_fields'}"));
                assertThat(mfAnd).containsExactly(1, 2);

                // most_fields with minimum_should_match=2: k=1, 2, 3, 5 match; k=4 excluded.
                List<Integer> mfMsm2 = keysOf(execute(base + " WITH bm25_options = {'type': 'most_fields', 'minimum_should_match': '2'}"));
                assertThat(mfMsm2).containsExactlyInAnyOrder(1, 2, 3, 5);
                assertThat(mfMsm2.get(0)).isEqualTo(1);

                // most_fields OR: all 5 rows match, k=1 wins.
                List<Integer> mfOr = keysOf(execute(base + " WITH bm25_options = {'type': 'most_fields', 'operator': 'OR'}"));
                assertThat(mfOr).containsExactlyInAnyOrder(1, 2, 3, 4, 5);
                assertThat(mfOr.get(0)).isEqualTo(1);
            });
        }

        // Heterogeneous analyzers under best_fields and most_fields evaluate each column's own analyzed words.
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Query 'the running fast':
        //   title (english): ['run', 'fast'] (2 words)
        //   body (standard): ['the', 'running', 'fast'] (3 words)
        // k=1: title has 'running fast' (matches english AND), body has 'running fast' (missing 'the' for standard AND).
        // k=2: title has 'other', body has 'the running fast' (matches standard AND).
        // k=3: title has 'other', body has 'running fast' (only 2 of 3 words in standard -> fails AND, passes msm=2).
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'running fast', 'running fast')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'other', 'the running fast')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'other', 'running fast')");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'the running fast' LIMIT 10 WITH bm25_options = {'type': 'best_fields'}"),
                                    row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'the running fast' LIMIT 10 WITH bm25_options = {'type': 'most_fields'}"),
                                    row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'the running fast' LIMIT 10 WITH bm25_options = {'type': 'best_fields', 'minimum_should_match': '2'}"),
                                    row(1), row(2), row(3));
            // Stopword-only query for english ('the') leaves title with 0 words and matches only via standard body.
            assertRows(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'the' LIMIT 10 WITH bm25_options = {'type': 'best_fields'}"),
                       row(2));
            assertRows(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'the' LIMIT 10 WITH bm25_options = {'type': 'most_fields'}"),
                       row(2));
        });

        // Verify divided rows across overlapping SSTables for tie_breaker > 0, best_fields, and most_fields.
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // k=1 split across SSTable 1 (title) and SSTable 2 (body); k=2 clean in SSTable 1.
        execute("INSERT INTO %s (k, title) VALUES (1, 'alpha beta pad')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'alpha beta', 'pad')");
        for (int k = 10; k < 30; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'noise one', 'noise two')", k);
        flush();

        execute("INSERT INTO %s (k, body) VALUES (1, 'alpha beta')");
        flush();
        awaitSharedRows();

        // With tie_breaker=0.8 or most_fields, divided row k=1 must outscore clean row k=2 on the fast path.
        assertRows(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 1 WITH bm25_options = {'type': 'best_fields_per_word', 'tie_breaker': '0.8'}"),
                   row(1));
        assertRows(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 1 WITH bm25_options = {'type': 'cross_fields', 'tie_breaker': '0.8'}"),
                   row(1));
        assertRows(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 1 WITH bm25_options = {'type': 'best_fields', 'tie_breaker': '0.8'}"),
                   row(1));
        assertRows(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 1 WITH bm25_options = {'type': 'most_fields'}"),
                   row(1));
    }

    /**
     * The best row is late, in a block of a dense column that ends long before the blocks of the sparse columns.
     */
    @Test
    public void testPerColumnTypesWithSkewedColumnDensities() throws Throwable
    {
        int lateRow = 3520;
        List<Integer> keys = new ArrayList<>();
        for (int k = 0; k < 8000; k++)
            keys.add(k);
        keys.sort(Comparator.comparing(k -> Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(k))));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, tags text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        for (String column : new String[]{ "title", "body", "tags" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int i = 0; i < keys.size(); i++)
        {
            String title = i == 0 ? "alpha ".repeat(20) : i % 16 == 0 ? "alpha " + "pad ".repeat(12) : "pad pad pad";
            String body = i == 0 ? "pad" : i == lateRow ? "alpha ".repeat(6) : i % 2 == 0 ? "alpha " + "pad ".repeat(30) : "pad pad pad";
            execute("INSERT INTO %s (k, title, body, tags) VALUES (?, ?, ?, ?)", keys.get(i), title, body, "pad");
        }
        assertSkewedTopK("title, body ^ 3", keys.get(lateRow),
                         "'type': 'most_fields'",
                         "'type': 'best_fields', 'tie_breaker': '0.9'");

        // Many rows tie with the best score of tags, so that their blocks are read without raising the threshold.
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, tags text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        for (String column : new String[]{ "title", "body", "tags" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int i = 0; i < keys.size(); i++)
        {
            String body = i == lateRow ? "alpha ".repeat(20) : i % 2 == 0 ? "alpha " + "pad ".repeat(60) : "pad";
            String other = i % 16 == 0 ? "alpha" : "pad";
            execute("INSERT INTO %s (k, title, body, tags) VALUES (?, ?, ?, ?)", keys.get(i), other, body, other);
        }
        assertSkewedTopK("title ^ 0.9, body ^ 3, tags", keys.get(lateRow), "'type': 'best_fields'");
    }

    /**
     * The scores of the memtable, which scores all rows, are the expected ones of the SSTable.
     */
    private void assertSkewedTopK(String columns, int bestKey, String... options) throws Throwable
    {
        int[] limits = { 1, 2, 10 };
        List<UntypedResultSet> expected = new ArrayList<>();
        for (String option : options)
        {
            for (int limit : limits)
                expected.add(execute("SELECT k, score() FROM %s ORDER BY (" + columns + ") BM25 OF 'alpha' LIMIT " + limit + " WITH bm25_options = {" + option + '}'));
        }
        flush();
        assertLiveSstablesHaveNoTombstones();

        int i = 0;
        for (String option : options)
        {
            for (int limit : limits)
            {
                UntypedResultSet actual = execute("SELECT k, score() FROM %s ORDER BY (" + columns + ") BM25 OF 'alpha' LIMIT " + limit + " WITH bm25_options = {" + option + '}');
                assertThat(keysOf(actual).get(0)).as(option + " LIMIT " + limit).isEqualTo(bestKey);
                assertSameKeyScoreResults(actual, expected.get(i++));
            }
        }
    }

    /**
     * Verifies sources with partition and range deletions over rows that were partially written again. A skiplist
     * memtable leaves the postings of the deleted values, a compaction drops them, and hits of the compacted SSTable
     * aren't read a second time.
     */
    @Test
    public void testSkipListCoveringDeletionRescoreBeforeAndAfterCompaction() throws Throwable
    {
        createClusteredTable("skiplist");

        long baseTs = FBUtilities.timestampMicros();
        execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, 1, 'ghost', 'init') USING TIMESTAMP ?", baseTs);
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 1", baseTs + 10L);
        execute("INSERT INTO %s (pk, ck, body) VALUES (1, 1, 'live') USING TIMESTAMP ?", baseTs + 20L);

        for (int ck = 1; ck <= 5; ck++)
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (2, ?, 'ghost', 'init') USING TIMESTAMP ?", ck, baseTs);
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 2 AND ck >= 1 AND ck <= 5", baseTs + 10L);
        execute("INSERT INTO %s (pk, ck, body) VALUES (2, 3, 'live') USING TIMESTAMP ?", baseTs + 20L);

        execute("INSERT INTO %s (pk, ck, title, body) VALUES (3, 1, 'ghost', 'live') USING TIMESTAMP ?", baseTs + 20L);
        insertAlphaBetaPartitions(1000, 1100, baseTs + 20L);
        flush();
        assertGhostQueries("1:1", "2:3", "3:1");

        insertAlphaBetaPartitions(2000, 2100, baseTs + 20L);
        flush();
        compactWithSavedMode();
        assertGhostQueries("1:1", "2:3", "3:1");
        assertHitsReadOnce();
    }

    /**
     * Verifies hits of an SSTable with tombstones aren't read a second time if its postings have no deleted values. It
     * comes from a trie memtable with all kinds of deletions, or a skiplist memtable with only cell and row deletions.
     */
    @Test
    public void testTrieMemtableAndRowCellDeletionsSkipTombstoneRescore() throws Throwable
    {
        verifyDeletionsWithoutRescore("trie", true);
        verifyDeletionsWithoutRescore("skiplist", false);
    }

    private void verifyDeletionsWithoutRescore(String memtable, boolean includeCoveringDeletions) throws Throwable
    {
        createClusteredTable(memtable);

        long baseTs = FBUtilities.timestampMicros();
        execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, 1, 'ghost', 'live') USING TIMESTAMP ?", baseTs);
        execute("DELETE title FROM %s USING TIMESTAMP ? WHERE pk = 1 AND ck = 1", baseTs + 10L);

        execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, 2, 'ghost', 'init') USING TIMESTAMP ?", baseTs);
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 1 AND ck = 2", baseTs + 10L);
        execute("INSERT INTO %s (pk, ck, body) VALUES (1, 2, 'live') USING TIMESTAMP ?", baseTs + 20L);

        List<String> live = new ArrayList<>(List.of("1:1", "1:2", "3:1"));
        if (includeCoveringDeletions)
        {
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (2, 1, 'ghost', 'init') USING TIMESTAMP ?", baseTs);
            execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 2", baseTs + 10L);
            execute("INSERT INTO %s (pk, ck, body) VALUES (2, 1, 'live') USING TIMESTAMP ?", baseTs + 20L);
            live.add("2:1");

            for (int ck = 1; ck <= 4; ck++)
                execute("INSERT INTO %s (pk, ck, title, body) VALUES (4, ?, 'ghost', 'init') USING TIMESTAMP ?", ck, baseTs);
            execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 4 AND ck >= 1 AND ck <= 4", baseTs + 10L);
            execute("INSERT INTO %s (pk, ck, body) VALUES (4, 2, 'live') USING TIMESTAMP ?", baseTs + 20L);
            live.add("4:2");
        }
        execute("INSERT INTO %s (pk, ck, title, body) VALUES (3, 1, 'ghost', 'live') USING TIMESTAMP ?", baseTs + 20L);
        insertAlphaBetaPartitions(1000, 1100, baseTs + 20L);
        flush();

        String[] expected = live.toArray(new String[0]);
        assertGhostQueries(expected);
        assertHitsReadOnce();
        compactWithSavedMode();
        assertGhostQueries(expected);
        assertHitsReadOnce();
    }

    private void createClusteredTable(String memtable)
    {
        createTable("CREATE TABLE %s (pk int, ck int, other int, title text, body text, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = '" + memtable + "' AND allow_multi_column_bm25 = true");
        disableCompaction();
        createTitleAndBodyIndexes();
    }

    private void createTitleAndBodyIndexes()
    {
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
    }

    private void insertAlphaBetaPartitions(int first, int end, long timestamp)
    {
        for (int pk = first; pk < end; pk++)
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (?, 1, 'alpha filler', 'beta filler') USING TIMESTAMP ?", pk, timestamp);
    }

    /**
     * Only row 3:1 still has the title 'ghost'.
     */
    private void assertGhostQueries(String... live)
    {
        assertThat(pkCkRows(execute("SELECT pk, ck FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'ghost' LIMIT 20")))
            .containsExactly("3:1");
        assertThat(pkCkRows(execute("SELECT pk, ck FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'ghost live' LIMIT 20")))
            .containsExactly("3:1");
        assertThat(pkCkRows(execute("SELECT pk, ck FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'live' LIMIT 20")))
            .containsExactlyInAnyOrder(live);
    }

    private void assertHitsReadOnce()
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThat(cfs.getLiveSSTables()).hasSize(1);
        assertThat(cfs.getLiveSSTables().iterator().next().mayHaveTombstones()).isTrue();
        long readsBefore = partitionReads();
        assertThat(execute("SELECT pk, ck FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 50")).hasSize(50);
        assertThat(partitionReads() - readsBefore).isBetween(1L, 60L);
    }

    /**
     * @return the number of partition reads so far, with those that queries make to score rows
     */
    private long partitionReads()
    {
        return getCurrentColumnFamilyStore().metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram().getCount();
    }

    /**
     * Verifies queries with a common word that matches more divided rows than the cap don't fall back to reading every
     * matching row, across all scoring types under AND and minimum_should_match.
     */
    @Test
    public void testDividedCollectionRarestFirstAvoidsCapFallback() throws Throwable
    {
        try (WithProperties props = new WithProperties().set(CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS, 1024))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
            disableCompaction();
            createTitleAndBodyIndexes();

            // 1,250 divided rows match 'common', 300 rows of only the first SSTable match everything with a low score.
            for (int k = 0; k < 1250; k++)
                execute("INSERT INTO %s (k, title) VALUES (?, 'common filler one')", k);
            Set<Integer> undivided = new HashSet<>();
            for (int k = 3000; k < 3300; k++)
            {
                execute("INSERT INTO %s (k, title) VALUES (?, 'common rareone filler one two three four five six')", k);
                undivided.add(k);
            }
            execute("INSERT INTO %s (k, title) VALUES (11, 'common rareone')");
            execute("INSERT INTO %s (k, title) VALUES (14, 'rareone')");
            execute("INSERT INTO %s (k, title) VALUES (15, 'common raretwo')");
            flush();

            for (int k = 0; k < 1250; k++)
                execute("INSERT INTO %s (k, body) VALUES (?, 'common filler two')", k);
            execute("INSERT INTO %s (k, body) VALUES (10, 'rareone')");
            execute("INSERT INTO %s (k, body) VALUES (12, 'common rareone raretwo')");
            flush();
            awaitSharedRows();

            execute("INSERT INTO %s (k, title) VALUES (13, 'common rareone')");
            execute("INSERT INTO %s (k, body) VALUES (14, 'raretwo')");
            execute("INSERT INTO %s (k, title, body) VALUES (2000, 'common rareone', 'common raretwo')");

            for (String type : new String[]{ "best_fields_per_word", "cross_fields" })
            {
                assertMatchesWithoutFallback("common rareone", "{'type': '" + type + "'}", undivided, 10, 11, 12, 13, 2000);
                assertMatchesWithoutFallback("common rareone raretwo", "{'minimum_should_match': '2', 'type': '" + type + "'}",
                                             undivided, 10, 11, 12, 13, 14, 15, 2000);
            }
            for (String type : new String[]{ "best_fields", "most_fields" })
            {
                assertMatchesWithoutFallback("common rareone", "{'type': '" + type + "'}", undivided, 11, 12, 13, 2000);
                assertMatchesWithoutFallback("common rareone raretwo", "{'minimum_should_match': '2', 'type': '" + type + "'}",
                                             undivided, 11, 12, 13, 15, 2000);
            }
        }
    }

    private void assertMatchesWithoutFallback(String words, String options, Set<Integer> undivided, Integer... others)
    {
        String cql = "SELECT k FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF '" + words + "' LIMIT ";
        Set<Integer> expected = new HashSet<>(undivided);
        Collections.addAll(expected, others);
        assertThat(keysOf(execute(cql + "400 WITH bm25_options = " + options))).as(options).containsExactlyInAnyOrderElementsOf(expected);

        long readsBefore = partitionReads();
        assertThat(execute(cql + "5 WITH bm25_options = " + options)).hasSize(5);
        assertThat(partitionReads() - readsBefore).as(options).isBetween(1L, 50L);
    }

    /**
     * Verifies a divided row whose column starts later in the SSTable than the next column of the query.
     */
    @Test
    public void testDividedRowBeforeFirstRowOfFirstColumn() throws Throwable
    {
        createClusteredTable("trie");
        execute("INSERT INTO %s (pk, ck, body) VALUES (0, 0, 'beta')");
        execute("INSERT INTO %s (pk, ck, title) VALUES (0, 1, 'alpha')");
        flush();
        execute("INSERT INTO %s (pk, ck, title) VALUES (0, 0, 'alpha')");
        flush();
        awaitSharedRows();

        assertThat(pkCkRows(execute("SELECT pk, ck FROM %s ORDER BY (title, body) BM25 OF 'alpha beta' LIMIT 10"))).containsExactly("0:0");
    }

    /**
     * Verifies rows whose words are split across two SSTables, one of them with TTLs or not, and a memtable, with other
     * rows that have too few of the words.
     */
    @Test
    public void testManyWordsSplitAcrossSources() throws Throwable
    {
        for (String ttl : new String[]{ "", " USING TTL 86400" })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, tags text) WITH allow_multi_column_bm25 = true");
            disableCompaction();
            createTitleAndBodyIndexes();
            createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

            // Words from the rarest to the most common: one, two, three, four
            for (int k = 100; k < 140; k++)
                execute("INSERT INTO %s (k, title) VALUES (?, ?)", k, k < 110 ? "two" : k < 120 ? "three four" : "four");
            execute("INSERT INTO %s (k, title) VALUES (1, 'one')");
            execute("INSERT INTO %s (k, title) VALUES (2, 'one two')");
            execute("INSERT INTO %s (k, title) VALUES (3, 'four')");
            execute("INSERT INTO %s (k, title) VALUES (4, 'one')");
            execute("INSERT INTO %s (k, title) VALUES (5, 'two')");
            execute("INSERT INTO %s (k, title, body) VALUES (6, 'one two', 'three four')");
            flush();

            for (int k = 110; k < 140; k++)
                execute("INSERT INTO %s (k, body) VALUES (?, ?)" + ttl, k, k < 120 ? "three" : "four");
            execute("INSERT INTO %s (k, body) VALUES (1, 'two')" + ttl);
            execute("INSERT INTO %s (k, body) VALUES (2, 'four')" + ttl);
            execute("INSERT INTO %s (k, body) VALUES (3, 'two three')" + ttl);
            execute("INSERT INTO %s (k, body) VALUES (4, 'four')" + ttl);
            execute("INSERT INTO %s (k, body) VALUES (5, 'three')" + ttl);
            execute("INSERT INTO %s (k, title, body) VALUES (7, 'one three', 'two')" + ttl);
            flush();
            awaitSharedRows();

            execute("INSERT INTO %s (k, tags) VALUES (1, 'three')");
            execute("INSERT INTO %s (k, tags) VALUES (5, 'one')");
            execute("INSERT INTO %s (k, tags) VALUES (4, 'one four')");

            for (String type : new String[]{ "best_fields_per_word", "cross_fields" })
            {
                for (String tieBreaker : new String[]{ "0.0", "1.0" })
                {
                    String options = "'type': '" + type + "', 'tie_breaker': '" + tieBreaker + "'}";
                    assertThat(keysOf(execute("SELECT k FROM %s ORDER BY (title ^ 3.0, body, tags) BM25 OF 'four three two one' LIMIT 20 " +
                                              "WITH bm25_options = {'minimum_should_match': '3', " + options)))
                        .as(options + ttl).containsExactlyInAnyOrder(1, 2, 3, 5, 6, 7);
                    assertThat(keysOf(execute("SELECT k FROM %s ORDER BY (title ^ 3.0, body, tags) BM25 OF 'three two one' LIMIT 20 " +
                                              "WITH bm25_options = {" + options)))
                        .as(options + ttl).containsExactlyInAnyOrder(1, 5, 6, 7);
                }
            }
        }
    }

    /**
     * Verifies types that match each column by itself, with divided rows that match only a part of the words in the first
     * column and all in the second, or all in both.
     */
    @Test
    public void testPerColumnTypesWithColumnsSplitAcrossSources() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createTitleAndBodyIndexes();

        for (int k = 100; k < 130; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'filler one', 'filler one')", k);
        execute("INSERT INTO %s (k, title) VALUES (1, 'alpha gamma')");
        execute("INSERT INTO %s (k, title) VALUES (2, 'alpha beta')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'alpha alpha beta beta', 'filler one')");
        execute("INSERT INTO %s (k, title) VALUES (4, 'alpha gamma')");
        flush();
        execute("INSERT INTO %s (k, body) VALUES (1, 'alpha beta')");
        execute("INSERT INTO %s (k, body) VALUES (2, 'alpha beta')");
        execute("INSERT INTO %s (k, body) VALUES (4, 'beta gamma')");
        flush();
        awaitSharedRows();

        assertThat(keysOf(execute("SELECT k FROM %s ORDER BY title BM25 OF 'alpha beta' LIMIT 2"))).containsExactly(3, 2);
        for (String options : new String[]{ "{'type': 'best_fields', 'tie_breaker': '0.5'}", "{'type': 'most_fields'}" })
        {
            String cql = "SELECT k FROM %s ORDER BY (title ^ 3.0, body) BM25 OF 'alpha beta' LIMIT ";
            assertThat(keysOf(execute(cql + "10 WITH bm25_options = " + options))).as(options).containsExactly(2, 3, 1);
            // The bound of the divided row has to include both columns to be above the score of the other.
            assertThat(keysOf(execute(cql + "1 WITH bm25_options = " + options))).as(options).containsExactly(2);
        }
    }

    /**
     * Verifies concurrent dirty memtables on a clustered table reconcile shared rows, row deletions, range tombstones and
     * partition deletions without reading the other rows of the same partition.
     */
    @Test
    public void testMultiMemtableRowLevelExclusionOnClusteredTable() throws Throwable
    {
        for (String memtable : MEMTABLES)
        {
            createClusteredTable(memtable);
            for (int ck = 1; ck <= 200; ck++)
                execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, ?, 'alpha filler', 'beta filler')", ck);
            execute("INSERT INTO %s (pk, ck, title) VALUES (1, 500, 'alpha alpha alpha')");
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, 501, 'alpha alpha alpha', 'beta beta')");
            for (int ck = 502; ck <= 505; ck++)
                execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, ?, 'alpha alpha', 'beta beta')", ck);
            for (int ck = 1; ck <= 10; ck++)
                execute("INSERT INTO %s (pk, ck, title, body) VALUES (2, ?, 'alpha alpha', 'beta beta')", ck);

            withFlushWaitingForWrites(() -> {
                execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, 999, 'gamma', 'delta')");
                execute("INSERT INTO %s (pk, ck, body) VALUES (1, 500, 'beta beta')");
                execute("DELETE FROM %s WHERE pk = 1 AND ck = 501");
                execute("DELETE FROM %s WHERE pk = 1 AND ck >= 502 AND ck <= 505");
                execute("DELETE FROM %s WHERE pk = 2");
                assertTwoDirtyMemtables();

                long readsBefore = partitionReads();
                List<String> top = pkCkRows(execute("SELECT pk, ck FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10"));
                long reads = partitionReads() - readsBefore;

                assertThat(top).as(memtable).hasSize(10);
                assertThat(top.get(0)).as(memtable).isEqualTo("1:500");
                assertThat(top).as(memtable).doesNotContain("1:501", "1:502", "1:503", "1:504", "1:505");
                assertThat(top).as(memtable).allMatch(row -> row.startsWith("1:"));
                assertThat(reads).as(memtable).isBetween(1L, 40L);
            });
        }
    }

    /**
     * Verifies a query with a word that matches more memtable rows than the cap reads the matching rows while there are
     * two memtables, with the same results.
     */
    @Test
    public void testCommonWordOverCapInTwoMemtables() throws Throwable
    {
        try (WithProperties props = new WithProperties().set(CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS, 1024))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
            disableCompaction();
            createTitleAndBodyIndexes();
            for (int k = 100; k < 1200; k++)
                execute("INSERT INTO %s (k, title, body) VALUES (?, 'common filler one', 'filler one two')", k);
            execute("INSERT INTO %s (k, title) VALUES (1, 'common common')");
            execute("INSERT INTO %s (k, title, body) VALUES (2, 'common common', 'filler one two')");
            execute("INSERT INTO %s (k, title) VALUES (3, 'common common common')");

            withFlushWaitingForWrites(() -> {
                execute("INSERT INTO %s (k, body) VALUES (1, 'common common')");
                execute("DELETE FROM %s WHERE k = 3");
                assertTwoDirtyMemtables();

                long readsBefore = partitionReads();
                assertThat(keysOf(execute("SELECT k FROM %s ORDER BY (title, body) BM25 OF 'common' LIMIT 2 " +
                                          "WITH bm25_options = {'type': 'most_fields'}"))).containsExactly(1, 2);
                assertThat(partitionReads() - readsBefore).isGreaterThan(1100L);
            });
        }
    }

    /**
     * Verifies the best row is returned if another memtable gets a write to it while the query looks for rows that are in
     * several memtables, or after that.
     */
    @Test
    public void testWriteToOtherMemtableDuringQuery() throws Throwable
    {
        InvokePointBuilder betweenWords = InvokePointBuilder.newInvokePoint()
                                                            .onClass(MultiColumnBM25Executor.class.getName())
                                                            .onMethod("collectDividedWordAcrossSources")
                                                            .atExit();
        InvokePointBuilder beforeScoring = InvokePointBuilder.newInvokePoint()
                                                             .onClass(MultiColumnBM25Executor.class.getName() + "$CompactMemtableIterator")
                                                             .onMethod("scoreAll")
                                                             .atEntry();
        for (String memtable : MEMTABLES)
        {
            for (InvokePointBuilder point : new InvokePointBuilder[]{ betweenWords, beforeScoring })
            {
                createTable("CREATE TABLE %s (k int PRIMARY KEY, other int, title text, body text) " +
                            "WITH memtable = '" + memtable + "' AND allow_multi_column_bm25 = true");
                disableCompaction();
                createTitleAndBodyIndexes();
                execute("INSERT INTO %s (k, title, body) VALUES (1, 'alpha filler', 'beta filler')");
                execute("INSERT INTO %s (k, title, body) VALUES (2, 'alpha filler', 'gamma filler')");
                for (int k = 10; k < 50; k++)
                    execute("INSERT INTO %s (k, title, body) VALUES (?, 'gamma filler', 'beta filler')", k);

                assertThat(keysWithWriteDuringQuery("SELECT k FROM %s ORDER BY (title, body) BM25 OF 'alpha beta' LIMIT 1 " +
                                                    "WITH bm25_options = {'operator': 'OR'}", point, 1))
                    .as(memtable).containsExactly(1);
            }
        }
    }

    /**
     * Verifies a row that only a second batch of the memtable's rows has is returned if another memtable gets a write to
     * it after the first batch.
     */
    @Test
    public void testWriteToOtherMemtableBeforeRefill() throws Throwable
    {
        for (String memtable : MEMTABLES)
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, keep int, other int, title text, body text) " +
                        "WITH memtable = '" + memtable + "' AND allow_multi_column_bm25 = true");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX ON %s(keep) USING 'StorageAttachedIndex'");
            createTitleAndBodyIndexes();
            for (int k = 1; k <= 80; k++)
                execute("INSERT INTO %s (k, keep, title, body) VALUES (?, 0, 'alpha alpha alpha alpha', 'beta beta')", k);
            execute("INSERT INTO %s (k, keep, title, body) VALUES (100, 1, 'alpha filler', 'beta filler')");
            for (int k = 200; k < 450; k++)
                execute("INSERT INTO %s (k, keep, title, body) VALUES (?, 1, 'filler one two three', 'alpha beta filler one two three four')", k);

            InvokePointBuilder afterFirstBatch = InvokePointBuilder.newInvokePoint()
                                                                   .onClass(MultiColumnBM25Executor.class.getName() + "$CompactMemtableIterator")
                                                                   .onMethod("scoreAll")
                                                                   .atExit();
            List<Integer> keys = keysWithWriteDuringQuery("SELECT k FROM %s WHERE keep = 1 ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 3",
                                                          afterFirstBatch, 100);
            assertThat(keys).as(memtable).hasSize(3);
            assertThat(keys.get(0)).as(memtable).isEqualTo(100);
        }
    }

    /**
     * @return the results of a query that waits at the point until the second of two memtables has the row
     */
    private List<Integer> keysWithWriteDuringQuery(String cql, InvokePointBuilder point, int k) throws Throwable
    {
        List<Integer> keys = new ArrayList<>();
        withFlushWaitingForWrites(() -> {
            execute("INSERT INTO %s (k, title, body) VALUES (999, 'gamma', 'gamma')");
            assertTwoDirtyMemtables();
            Injections.Hold hold = Injections.newHold("multi_column_bm25").add(point).build();
            Injections.inject(hold);
            CompletableFuture<UntypedResultSet> results = CompletableFuture.supplyAsync(() -> execute(cql));
            hold.awaitHeld();
            execute("INSERT INTO %s (k, other) VALUES (?, 1)", k);
            hold.release();
            keys.addAll(keysOf(results.get(60, TimeUnit.SECONDS)));
        });
        return keys;
    }

    /**
     * Runs the action while a flush waits for an earlier write, so that its writes go to a second memtable.
     */
    private void withFlushWaitingForWrites(CheckedFunction action) throws Throwable
    {
        Future<?> flush;
        try (OpOrder.Group write = Keyspace.writeOrder.start())
        {
            flush = getCurrentColumnFamilyStore().forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            action.apply();
        }
        FBUtilities.waitOnFuture(flush);
    }

    private void assertTwoDirtyMemtables()
    {
        int dirty = 0;
        for (Memtable memtable : getCurrentColumnFamilyStore().getTracker().getView().getAllMemtables())
        {
            if (!memtable.isClean())
                dirty++;
        }
        assertThat(dirty).isEqualTo(2);
    }

    @Test
    public void testTieBreakerWithMostFields() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createTitleAndBodyIndexes();
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'red', 'filler one two')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'red filler', 'red one two')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'filler', 'red red')");
        String query = "SELECT k, score() FROM %s ORDER BY (title, body) BM25 OF 'red' LIMIT 10 WITH bm25_options = ";
        beforeAndAfterFlush(() -> {
            for (String share : new String[]{ "0", "0.4", "1" })
            {
                assertRows(execute(query + "{'type': 'most_fields', 'tie_breaker': '" + share + "'}"),
                           getRows(execute(query + "{'type': 'best_fields', 'tie_breaker': '" + share + "'}")));
            }
            assertRows(execute(query + "{'type': 'most_fields', 'tie_breaker': '0'}"), getRows(execute(query + "{'type': 'best_fields'}")));
            assertRows(execute(query + "{'type': 'most_fields', 'tie_breaker': '1'}"), getRows(execute(query + "{'type': 'most_fields'}")));
        });

        // The scores of the two rows differ by less than they are rounded to.
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createTitleAndBodyIndexes();
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'red', 'blue')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'blue', 'red')");
        String close = "SELECT k FROM %s ORDER BY (title ^ 0.01, body ^ 0.01000001) BM25 OF 'red' LIMIT 10 WITH bm25_options = ";
        beforeAndAfterFlush(() -> {
            assertRows(execute(close + "{'type': 'most_fields'}"), row(1), row(2));
            assertRows(execute(close + "{'type': 'most_fields', 'tie_breaker': '1'}"), row(1), row(2));
        });
    }

    @Test
    public void testRowsReadForScoresAreCounted() throws Throwable
    {
        for (Version version : List.of(Version.GA, Version.JA))
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
            disableCompaction();
            createTitleAndBodyIndexes();
            for (int k = 0; k < 20; k++)
                execute("INSERT INTO %s (k, title, body) VALUES (?, 'red', 'blue')", k);
            execute("INSERT INTO %s (k, title, body) VALUES (20, 'red and some more', 'blue and some more')");
            flush();
            // the first index still has the old values, so only a read tells that these rows don't match
            for (int k = 0; k < 20; k++)
                execute("INSERT INTO %s (k, body) VALUES (?, 'green')", k);

            String query = "SELECT k FROM %s ORDER BY (title, body) BM25 OF 'red blue' LIMIT 1";
            beforeAndAfterFlush(() -> {
                long before = rowsFetched();
                assertRows(execute(query), row(20));
                assertThat(rowsFetched() - before).isGreaterThanOrEqualTo(20);
            });
        }

        // An index with positions scores the matches of a pattern by the rows in the memtable.
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text)");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard', 'positions': 'true'}");
        for (int k = 0; k < 20; k++)
            execute("INSERT INTO %s (k, title) VALUES (?, ?)", k, "red" + k);
        long before = rowsFetched();
        assertThat(execute("SELECT k FROM %s ORDER BY title BM25 OF 'red' LIMIT 1 WITH bm25_options = {'prefix': 'true'}")).hasSize(1);
        // the best row is read once more for the result
        assertThat(rowsFetched() - before).isEqualTo(21);

        // A row with a deleted value is scored again.
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createTitleAndBodyIndexes();
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'red', 'blue')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'red', 'blue')");
        execute("DELETE body FROM %s WHERE k = 2");
        before = rowsFetched();
        assertThat(execute("SELECT k FROM %s ORDER BY (title, body) BM25 OF 'red' LIMIT 2")).hasSize(2);
        assertThat(rowsFetched() - before).isEqualTo(3);
    }

    private long rowsFetched()
    {
        return StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                        .queryMetrics()
                                        .perTableMetrics
                                        .get(TableQueryMetrics.QueryKind.ALL)
                                        .totalRowsFetched
                                        .getCount();
    }

    @Test
    public void testRepeatedWordsCountEachTime() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createTitleAndBodyIndexes();
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'new york', 'filler')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'filler', 'new jersey')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'york jersey', 'york jersey')");
        execute("INSERT INTO %s (k, title, body) VALUES (4, 'new', 'york')");
        String words = " BM25 OF 'new york new jersey' LIMIT 10 WITH bm25_options = {'minimum_should_match': '75%%'";
        beforeAndAfterFlush(() -> {
            for (String pattern : new String[]{ "", ", 'fuzziness': '1'", ", 'prefix': 'true'" })
            {
                for (String type : new String[]{ "best_fields_per_word", "cross_fields" })
                {
                    assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY (title, body)" + words + ", 'type': '" + type + '\'' + pattern + '}'),
                                            row(1), row(2), row(4));
                }
                for (String type : new String[]{ "best_fields", "most_fields" })
                {
                    assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY (title, body)" + words + ", 'type': '" + type + '\'' + pattern + '}'),
                                            row(1), row(2));
                }
                assertRows(execute("SELECT k FROM %s ORDER BY title" + words + pattern + '}'), row(1));
            }
        });
    }

    /**
     * The new value is in the same memtable as the one that was ranked.
     */
    @Test
    public void testRowOverwrittenBetweenRankingAndRead() throws Throwable
    {
        for (String options : new String[]{ "{'prefix': 'true'}", "{'fuzziness': '1'}" })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, body text)");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            execute("INSERT INTO %s (k, body) VALUES (1, 'apple')");
            execute("INSERT INTO %s (k, body) VALUES (2, 'apple filler one two three')");

            String query = "SELECT k FROM %s ORDER BY body BM25 OF 'appl' LIMIT 1 WITH bm25_options = " + options;
            assertRows(execute(query), row(1));

            Injections.Hold hold = Injections.newHold("ranked_row")
                                             .add(InvokePointBuilder.newInvokePoint()
                                                                    .onClass("org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher$ScoreOrderedResultRetriever")
                                                                    .onMethod("readAndValidatePartition")
                                                                    .atEntry())
                                             .build();
            Injections.inject(hold);
            CompletableFuture<UntypedResultSet> results = CompletableFuture.supplyAsync(() -> execute(query));
            hold.awaitHeld();
            execute("INSERT INTO %s (k, body) VALUES (1, 'pear')");
            hold.release();
            assertRows(results.get(60, TimeUnit.SECONDS), row(2));
        }
    }

    @Test
    public void testSingleColumnFuzzyAndPrefixRankedTextParity() throws Throwable
    {
        // Default allow_multi_column_bm25 = false must allow single-column fuzzy and prefix BM25.
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        String longWord65 = "a".repeat(65);
        String longWord65Neighbor = "a".repeat(64) + "b";
        String[] docs = {
            "cat dog bird",                  // k=0: exact 'cat'
            "cats cart caterpillar",         // k=1: prefix + fuzzy + multiple expansions of 'cat' (MAX not sum)
            "cta from bird",                 // k=2: transposition 'cta'->'cat', 'from'->'form'
            "car bat hat",                   // k=3: edit distance 1 from 'cat'
            "at an in a s",                  // k=4: short 1/2-char words
            "abc123 abc124 a1b a2b",         // k=5: digits
            "cafe café naïve naive",         // k=6: multi-byte accented UTF-8
            "red shoe red shirt red 中",     // k=7: trailing single letter
            "search searching searcher",     // k=8: 6-char word + prefix expansions
            "serch sarch sxxxch",            // k=9: edit distance 1 and 2 from 'search'
            "🚀🔥⭐ 🚀🔥🌟 検索 検索エンジン",   // k=10: emoji and CJK
            longWord65 + " " + longWord65Neighbor, // k=11: > 64 code points (fuzzy skipped)
            "cat filler one two",            // k=12: boost exact DF of 'cat'
            "cat filler three four",         // k=13: boost exact DF of 'cat'
            "caterpillar filler five",       // k=14
            "form normal text"               // k=15
        };

        TextPaths paths = Texts.paths("standard", "body");
        List<TextDocument> textDocs = new ArrayList<>(docs.length);
        for (int k = 0; k < docs.length; k++)
        {
            execute("INSERT INTO %s (k, body) VALUES (?, ?)", k, docs[k]);
            textDocs.add(Texts.document(paths, "{\"body\": \"" + docs[k] + "\"}"));
        }

        beforeAndAfterFlush(() -> {
            // fuzziness = 0 behaves like exact BM25 (returns only rows with exact 'cat').
            assertThat(keysOf(execute("SELECT k FROM %s ORDER BY body BM25 OF 'cat' LIMIT 20 WITH bm25_options = {'fuzziness': '0'}")))
                .containsExactlyInAnyOrder(0, 12, 13);

            // Bit-for-bit RankedText parity across fuzziness modes, transpositions, prefix_length, digits, UTF-8, short words, and prefix.
            assertSinglePatternParity(paths, textDocs, "cat", 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            assertSinglePatternParity(paths, textDocs, "cat", 0, 1, 0, true, false, null, "{'fuzziness': '1'}");
            assertSinglePatternParity(paths, textDocs, "cat", 0, 2, 0, true, false, null, "{'fuzziness': '2'}");
            assertSinglePatternParity(paths, textDocs, "cat", 0, 2, 1, false, false, null, "{'fuzziness': 'AUTO', 'prefix_length': '1'}");
            assertSinglePatternParity(paths, textDocs, "cat", 0, 2, 2, false, false, null, "{'fuzziness': 'AUTO', 'prefix_length': '2'}");
            assertSinglePatternParity(paths, textDocs, "cat", 0, 2, 5, false, false, null, "{'fuzziness': 'AUTO', 'prefix_length': '5'}");
            assertSinglePatternParity(paths, textDocs, "cta", 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            assertSinglePatternParity(paths, textDocs, "form", 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            assertSinglePatternParity(paths, textDocs, "search", 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            assertSinglePatternParity(paths, textDocs, "search", 0, 1, 0, true, false, null, "{'fuzziness': '1'}");
            assertSinglePatternParity(paths, textDocs, "search", 0, 2, 2, false, false, null, "{'fuzziness': 'AUTO', 'prefix_length': '2'}");

            // Short words: 1-char 'a' and 2-char 'at' preserve distance < Math.min(typed, found).
            assertSinglePatternParity(paths, textDocs, "a", 0, 2, 0, true, false, null, "{'fuzziness': '2'}");
            assertSinglePatternParity(paths, textDocs, "at", 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            assertSinglePatternParity(paths, textDocs, "at", 0, 1, 0, true, false, null, "{'fuzziness': '1'}");
            assertSinglePatternParity(paths, textDocs, "at", 0, 2, 0, true, false, null, "{'fuzziness': '2'}");

            // Words with digits have edits like any other.
            assertSinglePatternParity(paths, textDocs, "abc123", 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            assertSinglePatternParity(paths, textDocs, "abc125", 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            assertThat(keysOf(execute("SELECT k FROM %s ORDER BY body BM25 OF 'abc125' LIMIT 10 WITH bm25_options = {'fuzziness': 'AUTO'}")))
                .containsExactly(5);

            // > 64 code points stays EXACT.
            assertSinglePatternParity(paths, textDocs, longWord65, 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            assertThat(keysOf(execute("SELECT k FROM %s ORDER BY body BM25 OF ? LIMIT 10 WITH bm25_options = {'fuzziness': 'AUTO'}", longWord65 + "x")))
                .isEmpty();

            // Multi-byte UTF-8, accented characters, emoji, CJK.
            assertSinglePatternParity(paths, textDocs, "café", 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            assertSinglePatternParity(paths, textDocs, "naïve", 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            assertSinglePatternParity(paths, textDocs, "🚀🔥⭐", 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            assertSinglePatternParity(paths, textDocs, "検索", 0, 0, 0, false, true, null, "{'prefix': 'true'}");

            // Prefix only (last token) and combined fuzziness + prefix (earlier fuzzy, last prefix).
            assertSinglePatternParity(paths, textDocs, "cat", 0, 0, 0, false, true, null, "{'prefix': 'true'}");
            assertSinglePatternParity(paths, textDocs, "bird cat", 0, 0, 0, false, true, null, "{'prefix': 'true'}");
            assertSinglePatternParity(paths, textDocs, "birt cat", 0, 2, 0, false, true, null, "{'fuzziness': 'AUTO', 'prefix': 'true'}");
            assertSinglePatternParity(paths, textDocs, "sarch sear", 0, 2, 0, false, true, null, "{'fuzziness': 'AUTO', 'prefix': 'true'}");

            // A trailing single letter is the start of a word.
            assertSinglePatternParity(paths, textDocs, "red s", 0, 0, 0, false, true, null, "{'prefix': 'true'}");
            assertSinglePatternParity(paths, textDocs, "red 中", 0, 0, 0, false, true, null, "{'prefix': 'true'}");
            assertThat(keysOf(execute("SELECT k FROM %s ORDER BY body BM25 OF 'red x' LIMIT 10 WITH bm25_options = {'prefix': 'true'}")))
                .isEmpty();
            assertSinglePatternParity(paths, textDocs, "s", 0, 0, 0, false, true, null, "{'prefix': 'true'}");
            assertSinglePatternParity(paths, textDocs, "a s", 0, 0, 0, false, true, null, "{'prefix': 'true'}");

            // Repeated word with prefix: word 0 is EXACT, word 1 is PREFIX (not collapsed).
            assertSinglePatternParity(paths, textDocs, "cat cat", 0, 0, 0, false, true, null, "{'prefix': 'true'}");
            assertSinglePatternParity(paths, textDocs, "cat cat", 1, 0, 0, false, true, null, "{'operator': 'OR', 'prefix': 'true'}");

            // Multiple expanded terms of one word ('cat cats cart' in k=1) count as at most 1 toward minimum_should_match.
            assertSinglePatternParity(paths, textDocs, "cat nonexistent", 2, 2, 0, false, false, null, "{'minimum_should_match': '2', 'fuzziness': 'AUTO'}");
            assertThat(keysOf(execute("SELECT k FROM %s ORDER BY body BM25 OF 'cat nonexistent' LIMIT 10 WITH bm25_options = {'minimum_should_match': '2', 'fuzziness': 'AUTO'}")))
                .isEmpty();

            // Rare / absent exact word ('catt' has DF=0) gets 1.0x otherWeight vs usual exact word ('cat' has DF=3, most=3) getting 0.25x.
            assertSinglePatternParity(paths, textDocs, "catt", 0, 2, 0, false, false, null, "{'fuzziness': 'AUTO'}");
            UntypedResultSet usual = execute("SELECT k, score() FROM %s ORDER BY body BM25 OF 'cat' LIMIT 10 WITH bm25_options = {'fuzziness': 'AUTO'}");
            UntypedResultSet absent = execute("SELECT k, score() FROM %s ORDER BY body BM25 OF 'catt' LIMIT 10 WITH bm25_options = {'fuzziness': 'AUTO'}");
            float scoreK1Usual = scoreOfKey(usual, 1);
            float scoreK1Absent = scoreOfKey(absent, 1);
            assertThat(scoreK1Absent).isGreaterThan(scoreK1Usual * 3.0f);
        });
    }

    @Test
    public void testMultiColumnFuzzyAndPrefixAllTypesAndTieBreakerParity() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createTitleAndBodyIndexes();

        String[][] rows = {
            { "cat", "dog running" },
            { "cats", "dogs runner" },
            { "car", "cat run" },
            { "cart", "doggy ran" },
            { "cat dog", "cat dog" },
            { "filler one", "cat running fast" },
            { "caterpillar", "filler two" },
            { "filler three", "filler four" },
            { "filler five", "filler six" },
            { "filler seven", "filler eight" }
        };

        TextPaths paths = Texts.paths("standard", "title", "body");
        List<TextDocument> textDocs = new ArrayList<>(rows.length);
        for (int k = 0; k < rows.length; k++)
        {
            execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)", k, rows[k][0], rows[k][1]);
            textDocs.add(Texts.document(paths, "{\"title\": \"" + rows[k][0] + "\", \"body\": \"" + rows[k][1] + "\"}"));
        }

        beforeAndAfterFlush(() -> {
            // best_fields_per_word and cross_fields with and without tie_breaker
            assertMultiPatternParity(paths, textDocs, "cat run", 0, 2, 0, false, true, null, false, 0.0f, false,
                                     "{'type': 'best_fields_per_word', 'fuzziness': 'AUTO', 'prefix': 'true'}");
            assertMultiPatternParity(paths, textDocs, "cat run", 1, 2, 0, false, true, null, false, 0.35f, false,
                                     "{'operator': 'OR', 'type': 'best_fields_per_word', 'tie_breaker': '0.35', 'fuzziness': 'AUTO', 'prefix': 'true'}");
            assertMultiPatternParity(paths, textDocs, "cat run", 0, 2, 1, false, true, null, true, 0.0f, false,
                                     "{'type': 'cross_fields', 'fuzziness': 'AUTO', 'prefix_length': '1', 'prefix': 'true'}");
            assertMultiPatternParity(paths, textDocs, "cat run", 1, 2, 0, false, false, null, true, 0.5f, false,
                                     "{'operator': 'OR', 'type': 'cross_fields', 'tie_breaker': '0.5', 'fuzziness': 'AUTO'}");
            // best_fields with tie_breaker = 0.0 (direct TextScorer isOfOnePath parity)
            assertMultiPatternParity(paths, textDocs, "cat dog", 0, 2, 0, false, false, null, false, 0.0f, true,
                                     "{'type': 'best_fields', 'fuzziness': 'AUTO'}");
            assertMultiPatternParity(paths, textDocs, "cat dog", 1, 2, 0, false, false, null, false, 0.0f, true,
                                     "{'operator': 'OR', 'type': 'best_fields', 'fuzziness': 'AUTO'}");
            // most_fields under OR (direct TextScorer shareOfOtherPaths = 1.0 parity)
            assertMultiPatternParity(paths, textDocs, "cat dog", 1, 2, 0, false, false, null, false, 1.0f, false,
                                     "{'operator': 'OR', 'type': 'most_fields', 'fuzziness': 'AUTO'}");

            // best_fields with non-zero tie_breaker and most_fields under AND: k=4 matches both columns and leads.
            assertThat(keysOf(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'cat dog' LIMIT 10 " +
                                      "WITH bm25_options = {'type': 'best_fields', 'tie_breaker': '0.4', 'fuzziness': 'AUTO'}")))
                .startsWith(4);
            assertThat(keysOf(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'cat dog' LIMIT 10 " +
                                      "WITH bm25_options = {'type': 'most_fields', 'fuzziness': 'AUTO'}")))
                .startsWith(4);
        });
    }

    @Test
    public void testMaxExpansionsTieBreakingAndIsCutConsistency() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createTitleAndBodyIndexes();

        // Prefix 'pre' matches:
        //   'preb' -> DF 3 (keys 1, 2, 3)
        //   'prea' -> DF 2 (keys 4, 5)
        //   'prec' -> DF 2 (keys 6, 7)  -- tied DF with 'prea', loses byte-order tiebreak
        //   'pred' -> DF 1 (key 8)
        // With max_expansions = 2, chosen set MUST be ['preb', 'prea'] (+ exact 'pre').
        // Keys 6, 7 ('prec') and 8 ('pred') MUST NOT match, even when divided across SSTables so scoreRow runs!
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'preb', 'noise')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'preb', 'noise')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'preb', 'noise')");
        execute("INSERT INTO %s (k, title, body) VALUES (4, 'prea', 'noise')");
        execute("INSERT INTO %s (k, title, body) VALUES (5, 'prea', 'noise')");
        execute("INSERT INTO %s (k, title, body) VALUES (6, 'prec', 'noise')");
        execute("INSERT INTO %s (k, title, body) VALUES (7, 'prec', 'noise')");
        execute("INSERT INTO %s (k, title, body) VALUES (8, 'pred', 'noise')");
        // Key 9 has exact 'pre' (always included alongside chosen expansions).
        execute("INSERT INTO %s (k, title, body) VALUES (9, 'pre', 'noise')");
        flush();

        // Write a second SSTable updating body of keys 4 and 6 so both become divided rows scored by scoreRow.
        execute("INSERT INTO %s (k, body) VALUES (4, 'extra')");
        execute("INSERT INTO %s (k, body) VALUES (6, 'extra')");
        flush();
        awaitSharedRows();

        // Multi-column check: exact 'pre' (9), 'preb' (1,2,3), 'prea' (4,5) match; 'prec' (6,7) and 'pred' (8) excluded.
        assertThat(keysOf(execute("SELECT k FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'pre' LIMIT 20 " +
                                  "WITH bm25_options = {'prefix': 'true', 'max_expansions': '2'}")))
            .containsExactlyInAnyOrder(1, 2, 3, 4, 5, 9);

        // Single-column check on title: same deterministic top-2 chosen set + exact 'pre'.
        assertThat(keysOf(execute("SELECT k FROM %s ORDER BY title BM25 OF 'pre' LIMIT 20 " +
                                  "WITH bm25_options = {'prefix': 'true', 'max_expansions': '2'}")))
            .containsExactlyInAnyOrder(1, 2, 3, 4, 5, 9);
    }

    @Test
    public void testFuzzyAndPrefixWithPositionsTrieMemtableIndex() throws Throwable
    {
        // positions = true uses TrieMemtableIndex instead of CompactTextMemtableIndex.
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard', 'positions': 'true'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard', 'positions': 'true'}");

        String[][] docs = {
            { "cassandra", "search engine" },
            { "cassndra", "searching guide" },
            { "cassiopeia", "starry sky" },
            { "database", "filler text" },
            { "other", "noise words" }
        };
        TextPaths paths = Texts.paths("standard", "title", "body");
        List<TextDocument> textDocs = new ArrayList<>(docs.length);
        for (int k = 0; k < docs.length; k++)
        {
            execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)", k, docs[k][0], docs[k][1]);
            textDocs.add(Texts.document(paths, "{\"title\": \"" + docs[k][0] + "\", \"body\": \"" + docs[k][1] + "\"}"));
        }

        beforeAndAfterFlush(() -> {
            assertMultiPatternParity(paths, textDocs, "casandra sear", 0, 2, 1, false, true, null, false, 0.0f, false,
                                     "{'fuzziness': 'AUTO', 'prefix_length': '1', 'prefix': 'true'}");
            assertThat(keysOf(execute("SELECT k FROM %s ORDER BY title BM25 OF 'cass' LIMIT 10 WITH bm25_options = {'prefix': 'true'}")))
                .containsExactlyInAnyOrder(0, 1, 2);
            assertThat(keysOf(execute("SELECT k FROM %s ORDER BY title BM25 OF 'cassandra' LIMIT 10 WITH bm25_options = {'fuzziness': 'AUTO'}")))
                .containsExactly(0, 1);
        });

        // Update and delete in TrieMemtableIndex after flush.
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'cassandra', 'search')");
        execute("DELETE FROM %s WHERE k = 0");
        assertThat(keysOf(execute("SELECT k FROM %s ORDER BY title BM25 OF 'cassandra' LIMIT 10 WITH bm25_options = {'fuzziness': 'AUTO'}")))
            .containsExactly(2, 1);
    }

    @Test
    public void testSingleColumnFuzzyPrefixLifecycleOverwritesDeletesTTLsWhereAndRefill() throws Throwable
    {
        // Single-column without allow_multi_column_bm25 = true.
        createTable("CREATE TABLE %s (k int PRIMARY KEY, cat int, body text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // SSTable 1: initial rows (1..60 in cat=0, 61..100 in cat=1).
        for (int k = 1; k <= 60; k++)
            execute("INSERT INTO %s (k, cat, body) VALUES (?, 0, 'cat cat cat')", k);
        for (int k = 61; k <= 100; k++)
            execute("INSERT INTO %s (k, cat, body) VALUES (?, 1, ?)", k, (k % 2 == 0) ? "cats filler" : "car filler");
        flush();

        // SSTable 2: overwrites and deletions of SSTable 1 rows.
        execute("INSERT INTO %s (k, cat, body) VALUES (62, 1, 'cat')");       // score rises
        execute("INSERT INTO %s (k, cat, body) VALUES (64, 1, 'unrelated')"); // no longer matches
        execute("DELETE FROM %s WHERE k = 66");                               // deleted
        flush();

        // SSTable 3: TTL-bearing rows (one expired quickly, one live).
        execute("INSERT INTO %s (k, cat, body) VALUES (200, 1, 'cat') USING TTL 1");
        execute("INSERT INTO %s (k, cat, body) VALUES (201, 1, 'cat') USING TTL 3600");
        flush();
        Thread.sleep(1500L);

        // Live memtable: overwrite an SSTable row, delete another, add a fresh match.
        execute("INSERT INTO %s (k, cat, body) VALUES (68, 1, 'unrelated')");
        execute("DELETE FROM %s WHERE k = 70");
        execute("INSERT INTO %s (k, cat, body) VALUES (300, 1, 'cat')");

        // Sort-then-filter (lazy refill past the 60 cat=0 higher-scoring rows) and filter-then-sort must agree.
        UntypedResultSet sortThenFilter = execute(
            "SELECT k, score() FROM %s WHERE cat = 1 ORDER BY body BM25 OF 'cat' LIMIT 5 " +
            "WITH bm25_options = {'fuzziness': 'AUTO'} AND optimizer_options = {'hybrid_sort_order': 'sort_then_filter'}");
        UntypedResultSet filterThenSort = execute(
            "SELECT k, score() FROM %s WHERE cat = 1 ORDER BY body BM25 OF 'cat' LIMIT 5 " +
            "WITH bm25_options = {'fuzziness': 'AUTO'} AND optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}");

        List<Integer> stfKeys = keysOf(sortThenFilter);
        List<Integer> ftsKeys = keysOf(filterThenSort);
        assertThat(stfKeys).hasSize(5).isEqualTo(ftsKeys);
        // Exact 'cat' live matches in cat=1 (62, 201, 300) must all rank in the top 3; expired 200 and deleted/overwritten 64, 66, 68, 70 must not appear.
        assertThat(stfKeys.subList(0, 3)).containsExactlyInAnyOrder(62, 201, 300);
        assertThat(stfKeys).doesNotContain(64, 66, 68, 70, 200);

        // WHERE body : 'cat' MUST NOT be collapsed into fuzzy/prefix ORDER BY body BM25 OF 'cat'.
        UntypedResultSet exactWhereWithPrefixOrder = execute(
            "SELECT k FROM %s WHERE body : 'cat' ORDER BY body BM25 OF 'cat' LIMIT 100 WITH bm25_options = {'prefix': 'true'}");
        List<Integer> exactWhereKeys = keysOf(exactWhereWithPrefixOrder);
        assertThat(exactWhereKeys).contains(62, 201, 300).doesNotContain(61, 63, 64, 66, 68, 70, 200);
    }

    @Test
    public void testFuzzyAndPrefixPreJaVersionRejected() throws Throwable
    {
        for (Version preJa : new Version[]{ Version.ED, Version.GA })
        {
            SAIUtil.setCurrentVersion(preJa);
            createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
            disableCompaction();
            String titleIdx = createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            execute("INSERT INTO %s (k, title, body) VALUES (1, 'alpha', 'beta')");

            beforeAndAfterFlush(() -> {
                for (String q : new String[]{
                    "SELECT k FROM %s ORDER BY title BM25 OF 'alpha' LIMIT 5 WITH bm25_options = {'fuzziness': 'AUTO'}",
                    "SELECT k FROM %s ORDER BY title BM25 OF 'alph' LIMIT 5 WITH bm25_options = {'prefix': 'true'}",
                    "SELECT k FROM %s ORDER BY (title ^ 2.0, body) BM25 OF 'alpha' LIMIT 5 WITH bm25_options = {'fuzziness': '1'}",
                    "SELECT k FROM %s ORDER BY (title ^ 2.0, body) BM25 OF 'alph' LIMIT 5 WITH bm25_options = {'prefix': 'true'}"
                })
                {
                    assertThatThrownBy(() -> execute(q))
                        .as(preJa + " " + q)
                        .isInstanceOf(InvalidRequestException.class)
                        .hasMessageContaining("older than ja")
                        .hasMessageContaining("Select version ja");
                }
            });

            // After raising version to JA with a pre-JA SSTable still on disk, replica execution must throw FeatureNeedsIndexRebuildException.
            SAIUtil.setCurrentVersion(Version.JA);
            execute("INSERT INTO %s (k, title, body) VALUES (2, 'alpha', 'beta')");
            flush();

            for (String q : new String[]{
                "SELECT k FROM %s ORDER BY title BM25 OF 'alpha' LIMIT 5 WITH bm25_options = {'fuzziness': 'AUTO'}",
                "SELECT k FROM %s ORDER BY title BM25 OF 'alph' LIMIT 5 WITH bm25_options = {'prefix': 'true'}",
                "SELECT k FROM %s ORDER BY (title ^ 2.0, body) BM25 OF 'alpha' LIMIT 5 WITH bm25_options = {'fuzziness': 'AUTO'}",
                "SELECT k FROM %s ORDER BY (title ^ 2.0, body) BM25 OF 'alph' LIMIT 5 WITH bm25_options = {'prefix': 'true'}"
            })
            {
                SelectStatement stmt = (SelectStatement) QueryProcessor.parseStatement(formatQuery(q))
                                                                       .prepare(ClientState.forInternalCalls());
                assertThatThrownBy(() -> stmt.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT))
                    .as(preJa + " rebuild " + q)
                    .isInstanceOf(FeatureNeedsIndexRebuildException.class)
                    .hasMessageContaining(titleIdx)
                    .hasMessageContaining("older than ja")
                    .hasMessageContaining("Select version ja");
            }
        }
    }

    @Test
    public void testTooManyWordsOrExpansionsRefused() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createTitleAndBodyIndexes();
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'aa ab', 'aa')");

        String single = "SELECT k FROM %s ORDER BY title BM25 OF ? LIMIT 5 WITH bm25_options = ";
        String multi = "SELECT k FROM %s ORDER BY (title, body) BM25 OF ? LIMIT 5 WITH bm25_options = ";
        String tooManyTerms = "are more than 8000";

        assertRows(execute(single + "{'operator': 'OR', 'fuzziness': '1', 'max_expansions': '200'}", distinctWords(40)), row(1));
        assertInvalidMessage(tooManyTerms, single + "{'operator': 'OR', 'fuzziness': '1', 'max_expansions': '200'}", distinctWords(41));
        assertInvalidMessage(tooManyTerms, single + "{'operator': 'OR', 'fuzziness': '1', 'prefix': 'true', 'max_expansions': '1000'}", distinctWords(37));
        for (String type : new String[]{ "best_fields_per_word", "best_fields", "most_fields" })
        {
            String options = "{'operator': 'OR', 'type': '" + type + "', 'fuzziness': '1', 'max_expansions': '200'}";
            assertRows(execute(multi + options, distinctWords(20)), row(1));
            assertInvalidMessage(tooManyTerms, multi + options, distinctWords(21));
        }
        // The default expansions are lowered instead.
        assertRows(execute(multi + "{'operator': 'OR', 'fuzziness': '1'}", distinctWords(300)), row(1));

        assertRows(execute(multi + "{'operator': 'OR'}", distinctWords(512)), row(1));
        assertInvalidMessage("can't have more than 512 words", multi + "{'operator': 'OR'}", distinctWords(513));
        assertInvalidMessage("can't have more than 512 words", single + "{'operator': 'OR', 'prefix': 'true'}", distinctWords(513));
        assertRows(execute(single + "{'operator': 'OR'}", distinctWords(512)), row(1));
        assertInvalidMessage("can't have more than 512 words", single + "{'operator': 'OR'}", distinctWords(513));
        assertInvalidMessage("can't have more than 512 words", single + "{'minimum_should_match': '2'}", distinctWords(513));
        // A search of one column for all words has no limit.
        execute("INSERT INTO %s (k, title) VALUES (2, ?)", distinctWords(600));
        assertRows(execute("SELECT k FROM %s ORDER BY title BM25 OF ? LIMIT 5", distinctWords(600)), row(2));
        assertInvalidMessage("can't have more than 512 words", single + "{'minimum_should_match': '100%%'}", distinctWords(513));
        // The last letter counts, although the search leaves it out.
        assertInvalidMessage("can't have more than 512 words", single + "{'operator': 'OR', 'prefix': 'true'}", distinctWords(512) + 'z');
    }

    private static String distinctWords(int count)
    {
        StringBuilder words = new StringBuilder();
        for (int i = 0; i < count; i++)
            words.append((char) ('a' + i / 26)).append((char) ('a' + i % 26)).append(' ');
        return words.toString();
    }

    @Test
    public void testExpansionsSharedAcrossAsymmetricColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createTitleAndBodyIndexes();

        // The title never has 'cat', which the body often has, and the frequent expansions of each column are rare in the other one.
        String[][] rows = {
            { "cats", "cat" }, { "cats dig", "cat dog" }, { "cats", "cat" }, { "cats dog", "cat" },
            { "cart", "cat dogs" }, { "cart", "bat" }, { "car", "bat" }, { "filler", "bat dot" },
            { "cast", "bat" }, { "coat", "cats" }, { "filler one", "cart cat" }, { "catalog", "filler two" },
            { "category", "catalog" }, { "dogs", "catalog" }, { "dig", "catalog" }, { "filler", "filler" }
        };
        assertMixedPatternParity("standard", "standard", rows, new String[]{ "cat", "cat dog", "ca", "dog cat" });
    }

    @Test
    public void testFuzzyAndPrefixWithMixedAnalyzers() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        String[][] rows = {
            { "cas", "the cas" }, { "case", "theory" }, { "casing", "cas then" }, { "castle", "case the" },
            { "running", "run" }, { "run", "running" }, { "runner", "runner runs" }, { "rung", "run the race" },
            { "cat runs", "the cat" }, { "cats", "running cats" }, { "other", "the" }, { "filler", "theme" },
            { "rune", "run" }, { "filler", "run" }, { "filler", "run" }, { "filler", "filler" }
        };
        assertMixedPatternParity("english", "standard", rows, new String[]{ "cas the", "run", "running", "the run", "cat run", "the running cat" });

        // A stop word of one column isn't one of the words that a row needs across the columns.
        TextPaths paths = mixedPaths("english", "standard");
        List<TextDocument> textDocs = buildJsonDocs(paths, new String[]{ "title", "body" }, rows);
        for (int minWords : new int[]{ 0, 2 })
        {
            String minimum = minWords == 0 ? "" : ", 'minimum_should_match': '2'";
            assertMultiPatternParity(paths, textDocs, "the running cat", minWords, 2, 0, false, false, null, false, 0.0f, false, "{'fuzziness': 'AUTO'" + minimum + '}');
            assertMultiPatternParity(paths, textDocs, "the running cat", minWords, 0, 0, false, true, null, true, 0.0f, false, "{'type': 'cross_fields', 'prefix': 'true'" + minimum + '}');
        }
    }

    @Test
    public void testExpansionsDontDependOnOrderOfWords() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // The english analyzer makes 'cat' of both words. Its best expansion is 'car' in the title and 'cap' in both columns.
        String[][] rows = {
            { "car", "filler" }, { "car", "filler" }, { "car", "filler" }, { "cap", "filler" },
            { "filler", "cap" }, { "filler", "cap" }, { "filler", "cap" }, { "filler", "cap" }, { "filler", "bats" }
        };
        for (int k = 0; k < rows.length; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)", k, rows[k][0], rows[k][1]);

        beforeAndAfterFlush(() -> {
            for (String type : new String[]{ "best_fields", "most_fields" })
            {
                String query = "SELECT k, score() FROM %s ORDER BY (title ^ 2.0, body) BM25 OF ? LIMIT 20 WITH bm25_options = " +
                               "{'operator': 'OR', 'type': '" + type + "', 'fuzziness': '1', 'max_expansions': '1'}";
                UntypedResultSet results = execute(query, "cats cat");
                assertThat(keysOf(results)).containsExactlyInAnyOrder(3, 4, 5, 6, 7, 8);
                assertSameKeyScoreResults(execute(query, "cat cats"), results);
            }
        });
    }

    @Test
    public void testPrefixWithDefaultsInIndexOptions() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'FALSE', 'normalize': 'false'}");
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'abx', 'other')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'abx', 'other')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'aby', 'aby')");
        execute("INSERT INTO %s (k, title, body) VALUES (4, 'other', 'aby')");

        // The same analyzer on both columns gives one group of expansions, with 'aby' as the best one.
        beforeAndAfterFlush(() -> assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY (title, body) BM25 OF 'ab' LIMIT 10 " +
                                                                  "WITH bm25_options = {'prefix': 'true', 'max_expansions': '1'}"),
                                                          row(3), row(4)));
    }

    @Test
    public void testNonAsciiQueryOnAsciiAndTextColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, code ascii, title text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(code) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        execute("INSERT INTO %s (k, code, title) VALUES (1, 'cafe', 'Café')");
        execute("INSERT INTO %s (k, code, title) VALUES (2, 'cafe', 'cafe')");
        execute("INSERT INTO %s (k, code, title) VALUES (3, 'cafe', 'cafés')");

        beforeAndAfterFlush(() -> {
            for (String columns : new String[]{ "(code, title)", "(title, code)" })
            {
                String query = "SELECT k FROM %s ORDER BY " + columns + " BM25 OF 'café' LIMIT 10";
                assertRows(execute(query), row(1));
                assertRowsIgnoringOrder(execute(query + " WITH bm25_options = {'prefix': 'true'}"), row(1), row(3));
            }
        });
    }

    private static TextPaths mixedPaths(String titleAnalyzer, String bodyAnalyzer)
    {
        return new TextPaths(List.of(new TextPaths.Definition("title", titleAnalyzer, null),
                                     new TextPaths.Definition("body", bodyAnalyzer, null)));
    }

    private void assertMixedPatternParity(String titleAnalyzer, String bodyAnalyzer, String[][] rows, String[] queries) throws Throwable
    {
        TextPaths paths = mixedPaths(titleAnalyzer, bodyAnalyzer);
        List<TextDocument> textDocs = buildJsonDocs(paths, new String[]{ "title", "body" }, rows);
        for (int k = 0; k < rows.length; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)", k, rows[k][0], rows[k][1]);

        beforeAndAfterFlush(() -> {
            for (String query : queries)
            {
                for (Integer maxExpansions : new Integer[]{ null, 1, 2, 3 })
                {
                    String limit = maxExpansions == null ? "" : ", 'max_expansions': '" + maxExpansions + '\'';
                    for (boolean hasPrefix : new boolean[]{ false, true })
                    {
                        String options = "{'operator': 'OR', 'fuzziness': 'AUTO', 'prefix': '" + hasPrefix + '\'' + limit;
                        assertMultiPatternParity(paths, textDocs, query, 1, 2, 0, false, hasPrefix, maxExpansions, false, 0.0f, false, options + '}');
                        assertMultiPatternParity(paths, textDocs, query, 1, 2, 0, false, hasPrefix, maxExpansions, false, 0.0f, true, options + ", 'type': 'best_fields'}");
                        assertMultiPatternParity(paths, textDocs, query, 1, 2, 0, false, hasPrefix, maxExpansions, false, 1.0f, true, options + ", 'type': 'most_fields'}");
                    }
                }
            }
        });
    }

    @Test
    public void testPrefixOnTruncatedValues() throws Throwable
    {
        try (WithProperties props = new WithProperties().set(CassandraRelevantProperties.SAI_LITERAL_PREFIX_BYTES, 32))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");

            String cut = "abc" + "x".repeat(29);
            String typed = cut + "yy";
            execute("INSERT INTO %s (k, v) VALUES (1, ?)", typed + "one");
            execute("INSERT INTO %s (k, v) VALUES (2, ?)", typed.toUpperCase() + "TWO THREE");
            execute("INSERT INTO %s (k, v) VALUES (3, ?)", "abc" + "z".repeat(29));
            execute("INSERT INTO %s (k, v) VALUES (4, 'abc')");
            execute("INSERT INTO %s (k, v) VALUES (5, 'abd')");

            String query = "SELECT k, score() FROM %s ORDER BY v BM25 OF ? LIMIT 10 WITH bm25_options = ";
            beforeAndAfterFlush(() -> {
                // A long value is as near as the 32 bytes that the index has of it.
                UntypedResultSet all = execute(query + "{'prefix': 'true'}", "abc");
                assertThat(keysOf(all)).containsExactlyInAnyOrder(1, 2, 3, 4);
                assertThat(scoreOfKey(all, 1)).isEqualTo(scoreOfKey(all, 3));
                assertThat(scoreOfKey(all, 2)).isEqualTo(scoreOfKey(all, 3));

                assertThat(keysOf(execute(query + "{'prefix': 'true', 'max_expansions': '1'}", "abc"))).containsExactlyInAnyOrder(1, 2, 4);

                assertThat(keysOf(execute(query + "{'prefix': 'true'}", typed))).containsExactlyInAnyOrder(1, 2);

                // Without the prefix option the whole value has to match.
                assertThat(keysOf(execute(query + "{'fuzziness': '1'}", cut))).isEmpty();
                assertThat(keysOf(execute(query + "{'fuzziness': '1'}", typed + "one"))).containsExactly(1);
            });
        }
    }

    private void assertSinglePatternParity(TextPaths paths,
                                           List<TextDocument> textDocs,
                                           String queryText,
                                           int minWords,
                                           int maxEdits,
                                           int prefixLength,
                                           boolean areEditsExact,
                                           boolean hasPrefix,
                                           Integer maxExpansions,
                                           String cqlOptions) throws Throwable
    {
        TextQuery.Options opts = new TextQuery.Options(minWords == 0, minWords == 0 ? null : words -> minWords,
                                                       maxEdits, prefixLength, areEditsExact, hasPrefix, maxExpansions,
                                                       false, 0.0f, false);
        TextQuery tq = paths.query(queryText, Collections.singletonMap("body", 1.0f), opts);
        TextStatistics stats = TextStatistics.of(tq, Collections.singletonList(new Texts.CountedWords(textDocs)), steps -> {});
        TextScorer scorer = new TextScorer(RankedText.of(tq, stats, false));

        List<ScoredDoc> expected = new ArrayList<>();
        for (int k = 0; k < textDocs.size(); k++)
        {
            float score = scorer.score(textDocs.get(k));
            if (!Float.isNaN(score))
                expected.add(new ScoredDoc(k, score));
        }
        expected.sort(ScoredDoc.COMPARATOR);

        UntypedResultSet actual = execute("SELECT k, score() FROM %s ORDER BY body BM25 OF ? LIMIT 50 WITH bm25_options = " + cqlOptions, queryText);
        assertThat(actual.size()).as(queryText + " " + cqlOptions).isEqualTo(expected.size());
        int rank = 0;
        for (UntypedResultSet.Row row : actual)
        {
            ScoredDoc exp = expected.get(rank++);
            assertThat(row.getInt("k")).as(queryText + " " + cqlOptions + " rank " + rank).isEqualTo(exp.k);
            assertThat(Float.floatToIntBits(row.getFloat("score()")))
                .as(queryText + " " + cqlOptions + " key " + exp.k)
                .isEqualTo(Float.floatToIntBits(exp.score));
        }
    }

    private void assertMultiPatternParity(TextPaths paths,
                                          List<TextDocument> textDocs,
                                          String queryText,
                                          int minWords,
                                          int maxEdits,
                                          int prefixLength,
                                          boolean areEditsExact,
                                          boolean hasPrefix,
                                          Integer maxExpansions,
                                          boolean isCrossFields,
                                          float shareOfOtherPaths,
                                          boolean isOfOnePath,
                                          String cqlOptions) throws Throwable
    {
        Map<String, Float> pathWeights = new LinkedHashMap<>();
        pathWeights.put("title", 2.0f);
        pathWeights.put("body", 1.0f);
        TextQuery.Options opts = new TextQuery.Options(minWords == 0, minWords <= 1 ? null : words -> minWords,
                                                       maxEdits, prefixLength, areEditsExact, hasPrefix, maxExpansions,
                                                       isCrossFields, shareOfOtherPaths, isOfOnePath);
        TextQuery tq = paths.query(queryText, pathWeights, opts);
        TextStatistics stats = TextStatistics.of(tq, Collections.singletonList(new Texts.CountedWords(textDocs)), steps -> {});
        TextScorer scorer = new TextScorer(RankedText.of(tq, stats, false));

        List<ScoredDoc> expected = new ArrayList<>();
        for (int k = 0; k < textDocs.size(); k++)
        {
            float score = scorer.score(textDocs.get(k));
            if (!Float.isNaN(score))
                expected.add(new ScoredDoc(k, score));
        }
        expected.sort(ScoredDoc.COMPARATOR);

        UntypedResultSet actual = execute("SELECT k, score() FROM %s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF ? LIMIT 50 WITH bm25_options = " + cqlOptions, queryText);
        assertThat(actual.size()).as(queryText + " " + cqlOptions).isEqualTo(expected.size());
        int rank = 0;
        for (UntypedResultSet.Row row : actual)
        {
            ScoredDoc exp = expected.get(rank++);
            assertThat(row.getInt("k")).as(queryText + " " + cqlOptions + " rank " + rank).isEqualTo(exp.k);
            assertThat(Float.floatToIntBits(row.getFloat("score()")))
                .as(queryText + " " + cqlOptions + " key " + exp.k)
                .isEqualTo(Float.floatToIntBits(exp.score));
        }
    }

    private static float scoreOfKey(UntypedResultSet rs, int targetKey)
    {
        for (UntypedResultSet.Row r : rs)
        {
            if (r.getInt("k") == targetKey)
                return r.getFloat("score()");
        }
        throw new AssertionError("Key " + targetKey + " not found in result set");
    }

    private static List<String> pkCkRows(UntypedResultSet rs)
    {
        List<String> rows = new ArrayList<>();
        for (UntypedResultSet.Row r : rs)
            rows.add(r.getInt("pk") + ":" + r.getInt("ck"));
        return rows;
    }

    private static List<Integer> keysOf(UntypedResultSet rs)
    {
        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row r : rs)
            keys.add(r.getInt("k"));
        return keys;
    }

    private static List<File> awaitSharedRowsFiles(TableId tableId) throws InterruptedException
    {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
        List<File> files = sharedRowsFiles(tableId);
        while (files.isEmpty() && System.nanoTime() < deadlineNanos)
        {
            Thread.sleep(25L);
            files = sharedRowsFiles(tableId);
        }
        return files;
    }

    private static List<File> sharedRowsFiles(TableId tableId)
    {
        File savedDir = DatabaseDescriptor.getSavedCachesLocation();
        if (savedDir == null || !savedDir.exists())
            return Collections.emptyList();
        String prefix = tableId.toHexString() + '-' + SharedRows.SAI_GROUP_INDEX + "-SharedRows-";
        File[] files = savedDir.tryList((dir, name) -> name.startsWith(prefix) && name.endsWith(".rows"));
        if (files == null || files.length == 0)
            return Collections.emptyList();
        List<File> result = new ArrayList<>(files.length);
        Collections.addAll(result, files);
        return result;
    }

    private void awaitSharedRows() throws InterruptedException
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore());
        SaiSharedRows sharedRows = group == null ? null : group.getOrCreateSharedRows();
        if (sharedRows != null)
            sharedRows.awaitBackgroundCompare();
    }

    private static final class ScoredDoc
    {
        static final Comparator<ScoredDoc> COMPARATOR = (a, b) -> {
            int cmp = Float.compare(b.score, a.score);
            if (cmp != 0)
                return cmp;
            return Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(a.k))
                                              .compareTo(Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(b.k)));
        };

        final int k;
        final float score;

        ScoredDoc(int k, float score)
        {
            this.k = k;
            this.score = score;
        }
    }
}
