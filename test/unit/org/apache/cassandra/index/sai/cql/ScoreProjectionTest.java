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

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.reads.trie.TrieCoordinatorExecutor;
import org.apache.cassandra.service.reads.trie.TrieReadResult;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.offset;

/**
 * Tests {@code score()} in the selection of queries ordered by {@code BM25 OF} and {@code ANN OF}.
 */
@RunWith(Parameterized.class)
public class ScoreProjectionTest extends SAITester
{
    private static final String NO_SCORES = "score() can only be selected in queries with ORDER BY ... BM25 OF or ORDER BY ... ANN OF";
    private static final String OR = " WITH bm25_options = {'operator': 'OR'}";

    @Parameterized.Parameter
    public Version version;

    @Parameterized.Parameters(name = "version={0}")
    public static List<Object[]> data()
    {
        return Arrays.asList(new Object[]{ Version.GA }, new Object[]{ Version.JA });
    }

    private StorageCompatibilityMode savedMode;
    private boolean savedTrieReadPath;

    @Before
    public void setVersion()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        savedTrieReadPath = DatabaseDescriptor.isTrieReadPathEnabled();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(version);
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setTrieReadPathEnabled(savedTrieReadPath);
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    private void createTextTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, score int, category int)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, body, score, category) VALUES (1, 'red red green', 10, 1)");
        execute("INSERT INTO %s (k, body, score, category) VALUES (2, 'red green blue', 20, 1)");
        execute("INSERT INTO %s (k, body, score, category) VALUES (3, 'red black white', 30, 2)");
        execute("INSERT INTO %s (k, body, score, category) VALUES (4, 'yellow black white', 40, 1)");
    }

    private void createVectorTable(String columns)
    {
        createTable("CREATE TABLE %s (" + columns + ')');
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
    }

    /**
     * Inserts vectors whose euclidean similarities to [1, 0] are 1, 1/2, 1/5 and 1/10.
     */
    private void insertVectors()
    {
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (k, v, n) VALUES (?, ?, ?)", i, vector(1f, (float) i), i % 2);
    }

    @Test
    public void testBm25() throws Throwable
    {
        createTextTable();
        beforeAndAfterFlush(() -> {
            assertBm25Scores("SELECT k, score() FROM %s ORDER BY body BM25 OF 'red green' LIMIT 10", 1, 2);
            assertBm25Scores("SELECT k, score() FROM %s ORDER BY body BM25 OF 'red green' LIMIT 1", 1);
            assertBm25Scores("SELECT k, score() FROM %s ORDER BY body BM25 OF 'red green' LIMIT 10" + OR, 1, 2, 3);
            assertBm25Scores("SELECT k, score() FROM %s ORDER BY body BM25 OF 'red green blue' LIMIT 10 WITH bm25_options = {'minimum_should_match': '2'}", 2, 1);
            assertBm25Scores("SELECT k, score() FROM %s WHERE category = 1 ORDER BY body BM25 OF 'red' LIMIT 10", 1, 2);
            assertBm25Scores("SELECT k, score() FROM %s WHERE body : 'black' ORDER BY body BM25 OF 'red' LIMIT 10", 3);
        });
    }

    private void assertBm25Scores(String query, int... keys)
    {
        UntypedResultSet rows = execute(query);
        assertThat(rows.metadata().get(1).type).isEqualTo(FloatType.instance);
        float previous = Float.POSITIVE_INFINITY;
        int i = 0;
        for (UntypedResultSet.Row row : rows)
        {
            assertThat(row.getInt("k")).as(query).isEqualTo(keys[i++]);
            float score = row.getFloat("score()");
            assertThat(score).as(query).isPositive().isLessThan(previous);
            previous = score;
        }
        assertThat(i).as(query).isEqualTo(keys.length);
    }

    @Test
    public void testAnn() throws Throwable
    {
        createVectorTable("k int PRIMARY KEY, v vector<float, 2>, n int");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        insertVectors();
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k, score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 3"), row(0, 1f), row(1, 0.5f), row(2, 0.2f));
            assertRows(execute("SELECT score(), v FROM %s ORDER BY v ANN OF ? LIMIT 1", vector(1f, 0f)), row(1f, vector(1f, 0f)));
            assertRows(execute("SELECT k, score() FROM %s WHERE n = 1 ORDER BY v ANN OF [1, 0] LIMIT 3"), row(1, 0.5f), row(3, 0.1f));
            assertRows(execute("SELECT k, score() FROM %s WHERE k = 2 ORDER BY v ANN OF [1, 0] LIMIT 3"), row(2, 0.2f));
        });

        execute("UPDATE %s SET v = [1, 1] WHERE k = 0");
        execute("DELETE FROM %s WHERE k = 1");
        execute("INSERT INTO %s (k, v) VALUES (1, [1, 2])");
        beforeAndAfterFlush(() ->
            assertRowsIgnoringOrder(execute("SELECT k, score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 3"), row(0, 0.5f), row(1, 0.2f), row(2, 0.2f)));
    }

    @Test
    public void testAnnWithoutScoresOfReplicas() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SAI_ANN_USE_SYNTHETIC_SCORE, false))
        {
            testAnn();
        }
    }

    /**
     * The search of a quantized index without reranking ranks its candidates by approximate scores.
     */
    @Test
    public void testAnnWithoutReranking()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 32>)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        for (int i = 0; i < CassandraOnHeapGraph.MIN_PQ_ROWS; i++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", i, randomVectorBoxed(32));
        flush();

        List<Float> query = randomVectorBoxed(32);
        UntypedResultSet rows = execute("SELECT v, score() FROM %s ORDER BY v ANN OF ? LIMIT 20 WITH ann_options = {'rerank_k': 0}", query);
        assertThat(rows.size()).isEqualTo(20);
        float previous = Float.POSITIVE_INFINITY;
        for (UntypedResultSet.Row row : rows)
        {
            double squareDistance = 0;
            List<Float> vector = row.getVector("v", FloatType.instance, 32);
            for (int i = 0; i < vector.size(); i++)
                squareDistance += Math.pow(vector.get(i) - query.get(i), 2);
            float score = row.getFloat("score()");
            assertThat((double) score).isCloseTo(1 / (1 + squareDistance), offset(1e-5));
            assertThat(score).isLessThanOrEqualTo(previous);
            previous = score;
        }
    }

    @Test
    public void testAnnOnStaticColumn() throws Throwable
    {
        createVectorTable("k int, c int, v vector<float, 2> static, s int static, PRIMARY KEY (k, c)");
        execute("INSERT INTO %s (k, c, v) VALUES (1, 1, [1, 0])");
        execute("INSERT INTO %s (k, c) VALUES (1, 2)");
        execute("INSERT INTO %s (k, v) VALUES (2, [1, 1])");
        execute("INSERT INTO %s (k, c, v) VALUES (3, 1, [1, 2])");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k, c, score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 10"),
                       row(1, 1, 1f), row(1, 2, 1f), row(2, null, 0.5f), row(3, 1, 0.2f));
            assertRows(execute("SELECT k, score() FROM %s WHERE k = 2 ORDER BY v ANN OF [1, 0] LIMIT 10"), row(2, 0.5f));
        });
    }

    @Test
    public void testCollectionsOfScoredRows() throws Throwable
    {
        for (String memtable : new String[]{ "skiplist", "trie" })
        {
            createTable("CREATE TABLE %s (k int, c int, v vector<float, 2> static, sm map<int, int> static, m map<int, int>, l list<int>, PRIMARY KEY (k, c)) " +
                        "WITH memtable = '" + memtable + '\'');
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
            execute("INSERT INTO %s (k, c, v, m, l) VALUES (1, 1, [1, 0], {1: 10, 2: 20}, [3, 4])");
            execute("INSERT INTO %s (k, v, sm) VALUES (2, [1, 1], {5: 50})");
            beforeAndAfterFlush(() ->
                assertRows(execute("SELECT k, sm, m, l, score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 10"),
                           row(1, null, map(1, 10, 2, 20), list(3, 4), 1f), row(2, map(5, 50), null, null, 0.5f)));
        }
    }

    @Test
    public void testAnnOnPrimaryKeyColumns() throws Throwable
    {
        createVectorTable("k int, v vector<float, 2>, c int, s int static, PRIMARY KEY ((k, v), c)");
        execute("INSERT INTO %s (k, v, c) VALUES (1, [1, 0], 1)");
        execute("INSERT INTO %s (k, v, s) VALUES (2, [1, 1], 1)");
        execute("INSERT INTO %s (k, v, c, s) VALUES (3, [1, 2], 1, 1)");
        beforeAndAfterFlush(() ->
            assertRows(execute("SELECT k, c, score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 10"), row(1, 1, 1f), row(2, null, 0.5f), row(3, 1, 0.2f)));

        createVectorTable("k int, v vector<float, 2>, n int, PRIMARY KEY (k, v)");
        insertVectors();
        beforeAndAfterFlush(() ->
            assertRows(execute("SELECT k, score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 3"), row(0, 1f), row(1, 0.5f), row(2, 0.2f)));
    }

    @Test
    public void testTrieReadPath() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, body text, v vector<float, 2>, PRIMARY KEY (k, c)) WITH memtable = 'trie'");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (k, c, body, v) VALUES (?, ?, ?, ?)", i % 2, i, "red" + " filler".repeat(i), vector(1f, (float) i));

        String ann = "SELECT c, score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 3";
        String bm25 = "SELECT c, score() FROM %s ORDER BY body BM25 OF 'red' LIMIT 3";
        DatabaseDescriptor.setTrieReadPathEnabled(false);
        Object[][] bm25Rows = getRows(execute(bm25));
        assertThat(bm25Rows).hasNumberOfRows(3);
        DatabaseDescriptor.setTrieReadPathEnabled(true);
        for (String query : new String[]{ ann, bm25 })
        {
            try (TrieReadResult result = TrieCoordinatorExecutor.tryExecuteTopKRange((PartitionRangeReadCommand) parseReadCommand(query),
                                                                                     ConsistencyLevel.ONE,
                                                                                     Dispatcher.RequestTime.forImmediateExecution()))
            {
                assertThat(result).as(query).isNotNull();
            }
        }
        assertRowsNet(executeNet(ann), row(0, 1f), row(1, 0.5f), row(2, 0.2f));
        assertRowsNet(executeNet(ann.replace("ORDER BY", "WHERE k = 0 ORDER BY")), row(0, 1f), row(2, 0.2f));
        assertRowsNet(executeNet(bm25), bm25Rows);
    }

    @Test
    public void testSelectionForms() throws Throwable
    {
        createVectorTable("k int PRIMARY KEY, v vector<float, 2>, n int, m map<text, int>");
        insertVectors();
        execute("UPDATE %s SET m = {'a': 7} WHERE k = 1");
        String order = " FROM %s ORDER BY v ANN OF [1, 0] LIMIT 2";
        for (boolean replicaScores : new boolean[]{ true, false })
        {
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SAI_ANN_USE_SYNTHETIC_SCORE, replicaScores))
            {
                assertColumnNames(execute("SELECT k, score() AS relevance" + order), "k", "relevance");
                assertRows(execute("SELECT score() AS relevance" + order), row(1f), row(0.5f));
                assertRows(execute("SELECT score(), k, score(), system.score() AS s" + order), row(1f, 0, 1f, 1f), row(0.5f, 1, 0.5f, 0.5f));
                assertRows(execute("SELECT score() + score(), CAST(score() AS double)" + order), row(2f, 1d), row(1f, 0.5d));
                assertThat(execute("SELECT CAST(score() AS double)" + order).metadata().get(0).type).isEqualTo(DoubleType.instance);
                assertRows(execute("SELECT m[?], score()" + order, "a"), row(null, 1f), row(7, 0.5f));
                assertRows(execute("SELECT JSON k, score()" + order), row("{\"k\": 0, \"score()\": 1.0}"), row("{\"k\": 1, \"score()\": 0.5}"));

                assertColumnNames(execute("SELECT *" + order), "k", "m", "n", "v");
                assertColumnNames(execute("SELECT k" + order), "k");
            }
        }
        ResultSet all = executeNet("SELECT *" + order);
        assertThat(all.getColumnDefinitions().size()).isEqualTo(4);
        for (Row row : all)
            assertThat(row.getColumnDefinitions().contains("score()")).isFalse();
    }

    @Test
    public void testBoundCollectionElement() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, m map<text, int>)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, body, m) VALUES (1, 'red', {'a': 10, 'b': 11})");
        execute("INSERT INTO %s (k, body, m) VALUES (2, 'red green', {'b': 20})");
        String order = ", score() FROM %s ORDER BY body BM25 OF 'red' LIMIT 10";
        beforeAndAfterFlush(() -> {
            Object[][] expected = getRows(execute("SELECT k, m['a']" + order));
            assertThat(expected).hasNumberOfRows(2);
            assertRows(execute("SELECT k, m[?]" + order, "a"), expected);
        });
    }

    @Test
    public void testNameOfScoreColumn() throws Throwable
    {
        createVectorTable("k int PRIMARY KEY, v vector<float, 2>, n int");
        for (String selection : new String[]{ "\"+:!score\"", "WRITETIME(\"+:!score\")", "TTL(\"+:!score\")" })
            assertInvalidMessage("Undefined column name \"+:!score\"", "SELECT " + selection + " FROM %s ORDER BY v ANN OF [1, 0] LIMIT 1");
    }

    @Test
    public void testCompactStorage() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>, n int) WITH COMPACT STORAGE");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        insertVectors();
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k FROM %s ORDER BY v ANN OF [1, 0] LIMIT 2"), row(0), row(1));
            assertRows(execute("SELECT k, score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 2"), row(0, 1f), row(1, 0.5f));
        });
    }

    /**
     * A vector that expires after the time of the read still gives the score, also if the coordinator computes it later.
     */
    @Test
    public void testVectorExpiringAfterRead() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SAI_ANN_USE_SYNTHETIC_SCORE, false))
        {
            createVectorTable("k int PRIMARY KEY, v vector<float, 2>, n int");
            long nowInSec = FBUtilities.nowInSeconds();
            // with a TTL of 1 it could expire before it is indexed
            execute("INSERT INTO %s (k, v) VALUES (1, [1, 0]) USING TTL 2");
            execute("INSERT INTO %s (k, v) VALUES (2, [1, 1])");
            waitForAssert(() -> assertThat(execute("SELECT k FROM %s").size()).isEqualTo(1));

            String query = formatQuery("SELECT k, score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 2");
            assertRows(QueryProcessor.executeInternalWithNow(nowInSec, Dispatcher.RequestTime.forImmediateExecution(), query),
                       row(1, 1f), row(2, 0.5f));
        }
    }

    @Test
    public void testRowWithoutScore() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SAI_ANN_USE_SYNTHETIC_SCORE, false))
        {
            createVectorTable("k int PRIMARY KEY, v vector<float, 2>, n int");
            insertVectors();
            String query = "SELECT k, score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 2";
            SelectStatement statement = (SelectStatement) QueryProcessor.parseStatement(formatQuery(query), ClientState.forInternalCalls());
            ReadCommand command = parseReadCommand(query);
            // the rows as the replica returns them, before the coordinator scores them
            try (ReadExecutionController controller = command.executionController();
                 PartitionIterator rows = UnfilteredPartitionIterators.filter(command.executeLocally(controller), command.nowInSec()))
            {
                assertThatThrownBy(() -> statement.process(rows, command.nowInSec(), true, ClientState.forInternalCalls()))
                    .isInstanceOf(InvalidRequestException.class)
                    .hasMessage("The index that orders the query doesn't provide a score for score()");
            }
        }
    }

    @Test
    public void testColumnNamedScore() throws Throwable
    {
        createTextTable();
        beforeAndAfterFlush(() -> {
            UntypedResultSet rows = execute("SELECT score, score() FROM %s ORDER BY body BM25 OF 'red green' LIMIT 5");
            assertColumnNames(rows, "score", "score()");
            UntypedResultSet.Row first = rows.iterator().next();
            assertThat(first.getInt("score")).isEqualTo(10);
            assertThat(first.getFloat("score()")).isPositive().isNotEqualTo(10f);
            assertRows(execute("SELECT score FROM %s ORDER BY body BM25 OF 'red green' LIMIT 5"), row(10), row(20));
        });
    }

    @Test
    public void testUserFunctionNamedScore() throws Throwable
    {
        createVectorTable("k int PRIMARY KEY, v vector<float, 2>, n int");
        insertVectors();
        String order = " FROM %s ORDER BY v ANN OF [1, 0] LIMIT 1";

        // an overload with other arguments doesn't hide score()
        createFunctionOverload(KEYSPACE + ".score", "int", "CREATE FUNCTION %s (a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return a + 40;'");
        assertRows(execute("SELECT score(2), score()" + order), row(42, 1f));
        assertRows(execute("SELECT score(2) FROM %s WHERE k = 0"), row(42));

        createFunctionOverload(KEYSPACE + ".score", "", "CREATE FUNCTION %s () CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 42;'");
        assertRows(execute("SELECT score() FROM %s WHERE k = 0"), row(42));
        assertRows(execute("SELECT k FROM %s WHERE k = 0 AND n < score() ALLOW FILTERING"), row(0));
        assertRows(execute("SELECT score(), " + KEYSPACE + ".score(), system.score()" + order), row(42, 42, 1f));

        execute("DROP FUNCTION " + KEYSPACE + ".score()");
        assertRows(execute("SELECT score()" + order), row(1f));
    }

    @Test
    public void testPreparedBeforeUserFunction() throws Throwable
    {
        createVectorTable("k int PRIMARY KEY, v vector<float, 2>, n int");
        String before = "SELECT score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 1";
        String after = "SELECT score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 2";
        assertPreparedType(before, FloatType.instance);

        // the cached statement is returned for the same text
        createFunctionOverload(KEYSPACE + ".score", "", "CREATE FUNCTION %s () CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 42;'");
        assertPreparedType(before, FloatType.instance);
        assertPreparedType(after, Int32Type.instance);

        execute("DROP FUNCTION " + KEYSPACE + ".score()");
        assertPreparedType(after, FloatType.instance);
    }

    private void assertPreparedType(String query, AbstractType<?> type) throws Throwable
    {
        assertThat(prepare(query).resultMetadata.names.get(0).type).isEqualTo(type);
    }

    @Test
    public void testWithFacets() throws Throwable
    {
        createTextTable();
        ResultSet rows = executeNet("SELECT k, score() FROM %s ORDER BY body BM25 OF 'red green' LIMIT 1 FACET BY category");
        assertThat(rows.getExecutionInfo().getIncomingPayload()).containsKey("facets");
        Row row = rows.one();
        assertThat(row.getInt("k")).isEqualTo(1);
        assertThat(row.getFloat("score()")).isPositive();
    }

    @Test
    public void testQueriesWithoutScores() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, body text, n int, x int, v vector<float, 2>, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String custom = createIndex("CREATE CUSTOM INDEX ON %s(x) USING '" + StubIndex.class.getName() + '\'');

        assertInvalidMessage(NO_SCORES, "SELECT k, score() FROM %s");
        assertInvalidMessage(NO_SCORES, "SELECT k, score() FROM %s WHERE body : 'red'");
        assertInvalidMessage(NO_SCORES, "SELECT k, score() FROM %s WHERE k = 1 ORDER BY c DESC");
        assertInvalidMessage(NO_SCORES, "SELECT k, score() FROM %s ORDER BY n LIMIT 10");
        assertInvalidMessage(NO_SCORES, "SELECT k, score() FROM %s ORDER BY n DESC LIMIT 10");
        assertInvalidMessage(NO_SCORES, "SELECT score() FROM %s WHERE expr(" + custom + ", 'red')");
        assertInvalidMessage(NO_SCORES, "SELECT count(*), score() FROM %s");
        assertInvalidMessage(NO_SCORES, "SELECT k FROM %s WHERE k = 1 GROUP BY k, score()");

        for (String order : new String[]{ " ORDER BY body BM25 OF 'red' LIMIT 10", " ORDER BY v ANN OF [1, 0] LIMIT 10" })
        {
            assertInvalidMessage("score() is not supported with aggregate functions", "SELECT max(score()) FROM %s" + order);
            assertInvalidMessage("score() is not supported with aggregate functions", "SELECT count(*), score() FROM %s" + order);
            assertInvalidMessage("score() is not supported with GROUP BY", "SELECT k, score() FROM %s GROUP BY k" + order);
            assertInvalidMessage("score() is not supported with SELECT DISTINCT", "SELECT DISTINCT k, score() FROM %s" + order);
            assertInvalidMessage("score() doesn't accept arguments", "SELECT score(k) FROM %s" + order);
        }
    }

    @Test
    public void testOutsideOfSelection() throws Throwable
    {
        createTextTable();
        assertInvalidMessage("Unknown function score called", "SELECT k FROM %s WHERE category = score() ORDER BY body BM25 OF 'red' LIMIT 10");
        assertInvalidMessage("Unknown function score called", "INSERT INTO %s (k, category) VALUES (1, score())");
        assertInvalidMessage("Unknown function score called", "UPDATE %s SET category = score() WHERE k = 1");
        assertInvalidMessage("Unknown function score called", "DELETE FROM %s WHERE k = score()");
        assertInvalidSyntax("SELECT k FROM %s ORDER BY score() LIMIT 10");
        assertInvalidSyntax("SELECT FACET(score()) FROM %s");
        assertInvalidMessage("Can only select columns by name when defining a materialized view",
                             "CREATE MATERIALIZED VIEW " + KEYSPACE + ".score_view AS SELECT k, category, score() FROM %s " +
                             "WHERE k IS NOT NULL AND category IS NOT NULL PRIMARY KEY (category, k)");
    }
}
