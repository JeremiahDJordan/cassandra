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

package org.apache.cassandra.distributed.test.sai;

import java.util.concurrent.atomic.AtomicInteger;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Multi-node distributed tests for multi-column weighted BM25 ordering, verifying wire serialization,
 * {@code score()} projection, replica merging when leading columns are null, all four scoring
 * {@code type}s ({@code best_fields_per_word}, {@code cross_fields}, {@code best_fields}, and
 * {@code most_fields}), {@code tie_breaker}, {@code OR} / {@code minimum_should_match}, and
 * {@code WHERE} filters.
 */
public class MultiColumnBM25DistributedTest extends TestBaseImpl
{
    private static final String KS_RF3 = "multi_bm25_rf3";
    private static final String KS_RF1 = "multi_bm25_rf1";
    private static final int NUM_NODES = 3;

    private static Cluster cluster;
    private static final AtomicInteger seq = new AtomicInteger();

    @BeforeClass
    public static void setupCluster() throws Exception
    {
        cluster = Cluster.build(NUM_NODES)
                         .withTokenCount(1)
                         .withDataDirCount(1)
                         .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                         .start();

        cluster.schemaChange("CREATE KEYSPACE " + KS_RF3 + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        cluster.schemaChange("CREATE KEYSPACE " + KS_RF1 + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        cluster.forEach(i -> i.runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.JA)));
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    private String createTable(String keyspace)
    {
        String tbl = keyspace + ".t_" + seq.getAndIncrement();
        cluster.schemaChange("CREATE TABLE " + tbl + " (k int PRIMARY KEY, title text, body text, cat int) WITH allow_multi_column_bm25 = true");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + tbl + "(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + tbl + "(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + tbl + "(cat) USING 'StorageAttachedIndex'");
        SAIUtil.waitForIndexQueryableOnFirstNode(cluster, keyspace);
        return tbl;
    }

    @Test
    public void testRemoteReadScoreProjectionAndNullLeadingColumnRF1()
    {
        String tbl = createTable(KS_RF1);

        // Spread rows across all 3 nodes at RF=1 so coordinator 1 must perform remote reads on nodes 2 and 3.
        for (int k = 1; k <= 30; k++)
        {
            if (k % 3 == 0)
            {
                // Leading column (title) is null; only secondary column (body) matches.
                cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (?, null, 'apple banana', ?)",
                                               ConsistencyLevel.ALL, k, k % 2);
            }
            else if (k % 3 == 1)
            {
                cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (?, 'apple banana', 'filler text', ?)",
                                               ConsistencyLevel.ALL, k, k % 2);
            }
            else
            {
                cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (?, 'apple', 'banana', ?)",
                                               ConsistencyLevel.ALL, k, k % 2);
            }
        }

        Runnable verify = () -> {
            // Query from every node so remote deserialization and TopKProcessor merging run across all replicas.
            for (int node = 1; node <= NUM_NODES; node++)
            {
                Object[][] rows = cluster.coordinator(node).execute(
                    "SELECT k, score() FROM " + tbl + " ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'apple banana' LIMIT 30",
                    ConsistencyLevel.ALL);
                assertThat(rows).hasNumberOfRows(30);

                // Every row must carry a positive finite score and rows must be sorted by score descending.
                boolean sawNullTitleRow = false;
                float prevScore = Float.POSITIVE_INFINITY;
                for (Object[] r : rows)
                {
                    int k = (Integer) r[0];
                    float score = (Float) r[1];
                    assertThat(score).isGreaterThan(0.0f).isLessThanOrEqualTo(prevScore);
                    prevScore = score;
                    if (k % 3 == 0)
                        sawNullTitleRow = true;
                }
                assertThat(sawNullTitleRow).isTrue();

                // WHERE filter combined with multi-column BM25 and score().
                Object[][] filtered = cluster.coordinator(node).execute(
                    "SELECT k, score() FROM " + tbl + " WHERE cat = 0 ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'apple banana' LIMIT 20",
                    ConsistencyLevel.ALL);
                assertThat(filtered).hasNumberOfRows(15);
                for (Object[] r : filtered)
                    assertThat((Integer) r[0] % 2).isEqualTo(0);
            }
        };

        verify.run();
        cluster.forEach(n -> n.flush(KS_RF1));
        verify.run();
    }

    @Test
    public void testBestFieldsVsCrossFieldsAndMinimumShouldMatchRF3()
    {
        String tbl = createTable(KS_RF3);

        // 'common' appears in 1 title and 20 bodies; 'rare' appears in 1 body and 0 titles.
        cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (1, 'common', 'filler', 1)", ConsistencyLevel.QUORUM);
        cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (2, 'filler', 'rare', 1)", ConsistencyLevel.QUORUM);
        cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (3, 'alpha', 'beta gamma', 1)", ConsistencyLevel.QUORUM);
        cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (4, null, 'alpha beta', 1)", ConsistencyLevel.QUORUM);
        cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (5, 'alpha', 'other', 1)", ConsistencyLevel.QUORUM);
        for (int k = 10; k < 30; k++)
        {
            cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (?, 'other', 'common', 2)",
                                           ConsistencyLevel.QUORUM, k);
        }

        Runnable verify = () -> {
            Object[][] bestFields = cluster.coordinator(2).execute(
                "SELECT k, score() FROM " + tbl + " ORDER BY (title ^ 1.5, body ^ 1.0) BM25 OF 'common rare' LIMIT 2 WITH bm25_options = {'operator': 'OR'}",
                ConsistencyLevel.QUORUM);
            assertThat(bestFields).hasNumberOfRows(2);
            assertThat((Integer) bestFields[0][0]).isEqualTo(1);
            assertThat((Integer) bestFields[1][0]).isEqualTo(2);

            Object[][] crossFields = cluster.coordinator(2).execute(
                "SELECT k, score() FROM " + tbl + " ORDER BY (title ^ 1.5, body ^ 1.0) BM25 OF 'common rare' LIMIT 2 WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}",
                ConsistencyLevel.QUORUM);
            assertThat(crossFields).hasNumberOfRows(2);
            assertThat((Integer) crossFields[0][0]).isEqualTo(2);
            assertThat((Integer) crossFields[1][0]).isEqualTo(1);

            Object[][] msm = cluster.coordinator(3).execute(
                "SELECT k FROM " + tbl + " ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta gamma' LIMIT 10 WITH bm25_options = {'minimum_should_match': 2}",
                ConsistencyLevel.QUORUM);
            assertThat(msm).hasNumberOfRows(2);
            assertThat((Integer) msm[0][0]).isEqualTo(3);
            assertThat((Integer) msm[1][0]).isEqualTo(4);
        };

        verify.run();
        cluster.forEach(n -> n.flush(KS_RF3));
        verify.run();
    }

    @Test
    public void testAllTypesAndTieBreakerAcrossNodesRF3()
    {
        String tbl = createTable(KS_RF3);

        // k=1: both 'alpha' and 'beta' in BOTH title and body (benefits from tie_breaker and most_fields).
        // k=2: both 'alpha' and 'beta' in title only (strong title match, no body boost).
        // k=3: 'alpha' in title, 'beta' in body (matches best_fields_per_word/cross_fields AND, fails best_fields/most_fields AND).
        // k=4: both 'alpha' and 'beta' in body only.
        cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (1, 'alpha beta filler', 'alpha beta', 1)", ConsistencyLevel.QUORUM);
        cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (2, 'alpha beta', 'filler', 1)", ConsistencyLevel.QUORUM);
        cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (3, 'alpha', 'beta', 1)", ConsistencyLevel.QUORUM);
        cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (4, 'filler', 'alpha beta', 1)", ConsistencyLevel.QUORUM);
        for (int k = 10; k < 20; k++)
            cluster.coordinator(1).execute("INSERT INTO " + tbl + " (k, title, body, cat) VALUES (?, 'noise one', 'noise two', 2)", ConsistencyLevel.QUORUM, k);

        Runnable verify = () -> {
            // best_fields_per_word without tie_breaker: k=2 (shorter title) beats k=1, and k=3 matches cross-column AND.
            Object[][] bfpw0 = cluster.coordinator(2).execute(
                "SELECT k, score() FROM " + tbl + " ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'type': 'best_fields_per_word'}",
                ConsistencyLevel.QUORUM);
            assertThat(bfpw0).hasNumberOfRows(4);
            assertThat((Integer) bfpw0[0][0]).isEqualTo(2);

            // best_fields_per_word with tie_breaker=0.8: k=1 gains body credit and overtakes k=2.
            Object[][] bfpwTb = cluster.coordinator(3).execute(
                "SELECT k, score() FROM " + tbl + " ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'type': 'best_fields_per_word', 'tie_breaker': '0.8'}",
                ConsistencyLevel.QUORUM);
            assertThat(bfpwTb).hasNumberOfRows(4);
            assertThat((Integer) bfpwTb[0][0]).isEqualTo(1);

            // cross_fields with tie_breaker=0.8: k=1 also overtakes k=2.
            Object[][] crossTb = cluster.coordinator(1).execute(
                "SELECT k, score() FROM " + tbl + " ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'type': 'cross_fields', 'tie_breaker': '0.8'}",
                ConsistencyLevel.QUORUM);
            assertThat(crossTb).hasNumberOfRows(4);
            assertThat((Integer) crossTb[0][0]).isEqualTo(1);

            // best_fields under AND: k=3 is excluded because neither column alone has both words; k=2 wins without tie_breaker.
            Object[][] bf0 = cluster.coordinator(2).execute(
                "SELECT k, score() FROM " + tbl + " ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'type': 'best_fields'}",
                ConsistencyLevel.QUORUM);
            assertThat(bf0).hasNumberOfRows(3);
            assertThat((Integer) bf0[0][0]).isEqualTo(2);

            // best_fields with tie_breaker=0.8 under AND: k=1 gains body credit and wins, k=3 still excluded.
            Object[][] bfTb = cluster.coordinator(3).execute(
                "SELECT k, score() FROM " + tbl + " ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'type': 'best_fields', 'tie_breaker': '0.8'}",
                ConsistencyLevel.QUORUM);
            assertThat(bfTb).hasNumberOfRows(3);
            assertThat((Integer) bfTb[0][0]).isEqualTo(1);

            // most_fields under AND: k=3 excluded; k=1 sums both matching columns and beats k=2.
            Object[][] mfAnd = cluster.coordinator(1).execute(
                "SELECT k, score() FROM " + tbl + " ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'type': 'most_fields'}",
                ConsistencyLevel.QUORUM);
            assertThat(mfAnd).hasNumberOfRows(3);
            assertThat((Integer) mfAnd[0][0]).isEqualTo(1);

            // most_fields under OR: all 4 rows match.
            Object[][] mfOr = cluster.coordinator(2).execute(
                "SELECT k, score() FROM " + tbl + " ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'operator': 'OR', 'type': 'most_fields'}",
                ConsistencyLevel.QUORUM);
            assertThat(mfOr).hasNumberOfRows(4);
            assertThat((Integer) mfOr[0][0]).isEqualTo(1);
        };

        verify.run();
        cluster.forEach(n -> n.flush(KS_RF3));
        verify.run();
    }

    @Test
    public void testSingleAndMultiColumnFuzzyAndPrefixAcrossNodes()
    {
        // Single-column table without allow_multi_column_bm25 = true (default false) at RF=1 so remote reads occur.
        String singleTbl = KS_RF1 + ".t_single_" + seq.getAndIncrement();
        cluster.schemaChange("CREATE TABLE " + singleTbl + " (k int PRIMARY KEY, body text)");
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + singleTbl + "(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        SAIUtil.waitForIndexQueryableOnFirstNode(cluster, KS_RF1);

        cluster.coordinator(1).execute("INSERT INTO " + singleTbl + " (k, body) VALUES (1, 'cassandra search')", ConsistencyLevel.ALL);
        cluster.coordinator(1).execute("INSERT INTO " + singleTbl + " (k, body) VALUES (2, 'cassndra engine')", ConsistencyLevel.ALL);
        cluster.coordinator(1).execute("INSERT INTO " + singleTbl + " (k, body) VALUES (3, 'cassiopeia star')", ConsistencyLevel.ALL);
        cluster.coordinator(1).execute("INSERT INTO " + singleTbl + " (k, body) VALUES (4, 'searching database')", ConsistencyLevel.ALL);
        for (int k = 10; k < 25; k++)
            cluster.coordinator(1).execute("INSERT INTO " + singleTbl + " (k, body) VALUES (?, 'unrelated filler text')", ConsistencyLevel.ALL, k);

        // Multi-column table at RF=3.
        String multiTbl = createTable(KS_RF3);
        cluster.coordinator(1).execute("INSERT INTO " + multiTbl + " (k, title, body, cat) VALUES (1, 'cassandra', 'search engine', 1)", ConsistencyLevel.QUORUM);
        cluster.coordinator(1).execute("INSERT INTO " + multiTbl + " (k, title, body, cat) VALUES (2, 'cassndra', 'searching guide', 1)", ConsistencyLevel.QUORUM);
        cluster.coordinator(1).execute("INSERT INTO " + multiTbl + " (k, title, body, cat) VALUES (3, null, 'cassiopeia search', 1)", ConsistencyLevel.QUORUM);
        for (int k = 10; k < 25; k++)
            cluster.coordinator(1).execute("INSERT INTO " + multiTbl + " (k, title, body, cat) VALUES (?, 'other', 'noise text', 2)", ConsistencyLevel.QUORUM, k);

        Runnable verify = () -> {
            for (int node = 1; node <= NUM_NODES; node++)
            {
                // Single-column fuzzy AUTO with prefix_length and score() projection.
                Object[][] singleFuzzy = cluster.coordinator(node).execute(
                    "SELECT k, score() FROM " + singleTbl + " ORDER BY body BM25 OF 'cassandra' LIMIT 10 " +
                    "WITH bm25_options = {'fuzziness': 'AUTO', 'prefix_length': '2', 'max_expansions': '20'}",
                    ConsistencyLevel.ALL);
                assertThat(singleFuzzy).hasNumberOfRows(2);
                assertThat((Integer) singleFuzzy[0][0]).isEqualTo(1);
                assertThat((Integer) singleFuzzy[1][0]).isEqualTo(2);
                assertThat((Float) singleFuzzy[0][1]).isGreaterThan((Float) singleFuzzy[1][1]).isGreaterThan(0.0f);

                // Single-column prefix matching 'cass*' -> keys 1, 2, 3.
                Object[][] singlePrefix = cluster.coordinator(node).execute(
                    "SELECT k, score() FROM " + singleTbl + " ORDER BY body BM25 OF 'cass' LIMIT 10 " +
                    "WITH bm25_options = {'prefix': 'true', 'max_expansions': '50'}",
                    ConsistencyLevel.ALL);
                assertThat(singlePrefix).hasNumberOfRows(3);
                float prev = Float.POSITIVE_INFINITY;
                for (Object[] r : singlePrefix)
                {
                    float s = (Float) r[1];
                    assertThat(s).isGreaterThan(0.0f).isLessThanOrEqualTo(prev);
                    prev = s;
                }

                // Multi-column combined fuzziness + prefix: 'casandra' (fuzzy) + 'search' (prefix).
                Object[][] multiCombined = cluster.coordinator(node).execute(
                    "SELECT k, score() FROM " + multiTbl + " ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'casandra search' LIMIT 10 " +
                    "WITH bm25_options = {'fuzziness': 'AUTO', 'prefix_length': '1', 'prefix': 'true', 'max_expansions': '50'}",
                    ConsistencyLevel.QUORUM);
                assertThat(multiCombined).hasNumberOfRows(2);
                assertThat((Integer) multiCombined[0][0]).isEqualTo(1);
                assertThat((Integer) multiCombined[1][0]).isEqualTo(2);
                assertThat((Float) multiCombined[0][1]).isGreaterThan((Float) multiCombined[1][1]).isGreaterThan(0.0f);
            }
        };

        verify.run();
        cluster.forEach(n -> n.flush(KS_RF1));
        cluster.forEach(n -> n.flush(KS_RF3));
        verify.run();
    }
}
