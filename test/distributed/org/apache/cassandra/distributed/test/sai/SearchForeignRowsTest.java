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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import com.google.common.collect.ImmutableList;
import org.junit.AfterClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_ROWS;
import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assume.assumeTrue;

/**
 * Searches while each node also has the SSTables of the others, with rows of token ranges that it doesn't replicate. These are old
 * copies, as only the replicas get later writes. Each search has to give the same as in a table without them.
 */
@RunWith(Parameterized.class)
public class SearchForeignRowsTest extends JsonIndexTestBase
{
    private static final int ROWS = 300;
    /** Fewer than the foreign rows of a node, whose old copies come first in each order, and more than there are rows. */
    private static final int[] LIMITS = { 7, 1000 };

    /** With %1$s for the table. The rows and their order are the same as without foreign rows. */
    private static final String[] SAI =
    {
        "SELECT k, c, n FROM %1$s WHERE a = 1",
        "SELECT k, c, n FROM %1$s WHERE a = 1 AND kind = 'x1'",
        "SELECT k, c, n FROM %1$s WHERE a = 1 OR kind = 'x1'",
        "SELECT k, c, n FROM %1$s WHERE n < 200",
        "SELECT k, c, n FROM %1$s WHERE a != 1",
        "SELECT k, c, n FROM %1$s WHERE title : 'red'",
        "SELECT k, c, n FROM %1$s WHERE k IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15) AND a = 1",
        "SELECT k, c, n FROM %1$s WHERE token(k) > token(3) AND a = 1",
        "SELECT k, c, n FROM %1$s WHERE GEO_DISTANCE(loc, 'POINT(0 1)') < 1200000",
        "SELECT k, c, n FROM %1$s ORDER BY n",
        "SELECT k, c, n FROM %1$s ORDER BY n DESC",
        "SELECT k, c, n FROM %1$s ORDER BY kind, n",
        "SELECT k, c, n FROM %1$s WHERE token(k) > token(3) ORDER BY n",
        "SELECT k, c, n FROM %1$s WHERE k IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15) ORDER BY v ANN OF [0, 1]",
        "SELECT k, c, n FROM %1$s WHERE a = 1 ORDER BY n",
        "SELECT k, c, n FROM %1$s WHERE a = 1 ORDER BY a",
        "SELECT k, c, n FROM %1$s ORDER BY v ANN OF [0, 1]",
        "SELECT k, c, n FROM %1$s WHERE a = 1 ORDER BY v ANN OF [0, 1]",
        "SELECT k, c, n FROM %1$s WHERE token(k) > token(3) ORDER BY v ANN OF [0, 1]",
        "SELECT k, c, n FROM %1$s ORDER BY GEO_DISTANCE(loc, 'POINT(0 1)')",
    };

    /** The scores depend on counts of whole index files. */
    private static final String[] SAI_RANKED =
    {
        "SELECT k, c, n, score() FROM %1$s ORDER BY title BM25 OF 'red'",
        "SELECT k, c, n, score() FROM %1$s WHERE a = 1 ORDER BY title BM25 OF 'red'",
        "SELECT k, c, n, score() FROM %1$s WHERE token(k) > token(3) ORDER BY title BM25 OF 'red'",
        "SELECT k, c, n, score() FROM %1$s ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'red green'",
        "SELECT k, c, n, score() FROM %1$s WHERE a = 1 ORDER BY (title ^ 2.0, body ^ 1.0) BM25 OF 'red green'",
    };

    private static final String[] SAI_AGGREGATES =
    {
        "SELECT count(*) FROM %1$s",
        "SELECT count(*) FROM %1$s WHERE a = 1",
        "SELECT count(*), min(n), max(n), sum(n) FROM %1$s WHERE a = 1",
        "SELECT FACET(kind) FROM %1$s WHERE a = 1",
    };

    /** With %2$s for the index. */
    private static final String[] JSON =
    {
        "{\"filter\": {\"a\": 1}}",
        "{\"filter\": {\"n\": {\"$lt\": 200}}}",
        "{\"filter\": {\"a\": {\"$ne\": 1}}}",
        "{\"query\": {\"bool\": {\"filter\": {\"match\": {\"title\": \"red\"}}}}}",
        "{\"sort\": {\"n\": 1}}",
        "{\"sort\": {\"n\": -1}}",
        "{\"sort\": {\"kind\": 1, \"n\": 1}}",
        "{\"filter\": {\"a\": 1}, \"sort\": {\"n\": 1}}",
        "{\"filter\": {\"a\": 1}, \"sort\": {\"$vector\": [0, 1]}}",
    };

    private static final String[] JSON_RANKED =
    {
        "{\"query\": {\"match\": {\"title\": \"red\"}}}",
        "{\"query\": {\"match\": {\"title\": {\"query\": \"rad\", \"fuzziness\": 1}}}}",
        "{\"query\": {\"match_bool_prefix\": {\"title\": \"re\"}}}",
        "{\"query\": {\"multi_match\": {\"query\": \"red green\", \"fields\": [\"title^2\", \"body\"]}}}",
        "{\"query\": {\"bool\": {\"filter\": {\"term\": {\"a\": 1}}, \"must\": {\"match\": {\"title\": \"red\"}}}}}",
    };

    private static WithProperties properties;
    private static Cluster cluster;
    private static int startedTokens;

    @Parameterized.Parameter
    public int tokens;

    @Parameterized.Parameter(1)
    public int replicationFactor;

    @Parameterized.Parameters(name = "tokens={0}, replicationFactor={1}")
    public static List<Object[]> parameters()
    {
        return List.of(new Object[]{ 1, 2 }, new Object[]{ 8, 1 }, new Object[]{ 8, 2 });
    }

    private void startCluster() throws Exception
    {
        if (cluster != null && startedTokens == tokens)
            return;
        stopCluster();
        properties = new WithProperties().set(JSON_INDEX_ROWS, true).set(JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0);
        cluster = Cluster.build(3)
                         .withTokenCount(tokens)
                         .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3, tokens))
                         .withConfig(config -> config.with(GOSSIP, NETWORK).set("dynamic_snitch", false))
                         .start();
        for (int copies = 1; copies <= 2; copies++)
            cluster.schemaChange("CREATE KEYSPACE copies" + copies + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + copies + '}');
        startedTokens = tokens;
    }

    @AfterClass
    public static void stopCluster()
    {
        if (cluster != null)
            cluster.close();
        if (properties != null)
            properties.close();
        cluster = null;
        properties = null;
    }

    private String table(String name)
    {
        return "copies" + replicationFactor + '.' + name;
    }

    private void createSai(String name)
    {
        cluster.schemaChange("CREATE TABLE " + table(name) + " (k int, c int, a int, n int, kind text, title text, body text, loc 'PointType', v vector<float, 2>, PRIMARY KEY (k, c)) " +
                             "WITH allow_multi_column_bm25 = true AND read_repair = 'NONE' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}");
        for (String column : new String[]{ "a", "n", "kind", "loc" })
            cluster.schemaChange("CREATE INDEX ON " + table(name) + "(" + column + ") USING 'sai'");
        for (String column : new String[]{ "title", "body" })
            cluster.schemaChange("CREATE INDEX ON " + table(name) + "(" + column + ") USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        cluster.schemaChange("CREATE INDEX ON " + table(name) + "(v) USING 'sai' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, "copies" + replicationFactor);
    }

    private void createJson(String name, boolean isOfRows)
    {
        cluster.schemaChange("CREATE TABLE " + table(name) + " (id int PRIMARY KEY, " + (isOfRows ? "a int, n int, kind text, title text, body text" : "doc text") + ", v vector<float, 2>) " +
                             "WITH read_repair = 'NONE' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}");
        cluster.schemaChange("CREATE CUSTOM INDEX " + name + "_idx ON " + table(name) + " (" + (isOfRows ? "" : "doc") + ") USING '" + JsonIndex.class.getName() +
                             "' WITH OPTIONS = {'text_paths': 'title, body'}");
        cluster.schemaChange("CREATE INDEX ON " + table(name) + "(v) USING 'sai' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, "copies" + replicationFactor);
    }

    private static int n(int id)
    {
        return id * 37 % 307;
    }

    private static String title(int id)
    {
        return "red ".repeat(1 + (306 - n(id)) / 40) + "blue ".repeat(id % 4);
    }

    /** @param added to n, so that the changed rows come last in each order */
    private void write(String type, String name, int id, int added, String title)
    {
        int n = n(id) + added;
        int a = (id + (added > 0 ? 1 : 0)) % 5;
        String kind = "x" + (id + (added > 0 ? 1 : 0)) % 3;
        String body = "green ".repeat(1 + id % 3) + "red";
        if (type.equals("sai"))
            execute("INSERT INTO " + table(name) + " (k, c, a, n, kind, title, body, loc, v) VALUES (?, ?, ?, ?, ?, ?, ?, 'POINT(" + n * 0.05 + " 1)', [" + n + ", 1])",
                    id / 2, id % 2, a, n, kind, title, body);
        else if (type.equals("rows"))
            execute("INSERT INTO " + table(name) + " (id, a, n, kind, title, body, v) VALUES (?, ?, ?, ?, ?, ?, [" + n + ", 1])", id, a, n, kind, title, body);
        else
            execute("INSERT INTO " + table(name) + " (id, doc, v) VALUES (?, ?, [" + n + ", 1])", id,
                    String.format("{\"a\": %d, \"n\": %d, \"kind\": \"%s\", \"title\": \"%s\", \"body\": \"%s\"}", a, n, kind, title, body));
    }

    private void execute(String query, Object... values)
    {
        cluster.coordinator(1).execute(query, ConsistencyLevel.ALL, values);
    }

    /** Overwrites or deletes the first half of the rows in each order. */
    private void change(String type, String name)
    {
        for (int id = 0; id < ROWS; id++)
        {
            if (n(id) >= 150)
                continue;
            if (id % 2 == 0)
                write(type, name, id, 1000, "blue");
            else if (type.equals("sai"))
                execute("DELETE FROM " + table(name) + " WHERE k = ? AND c = ?", id / 2, id % 2);
            else
                execute("DELETE FROM " + table(name) + " WHERE id = ?", id);
        }
    }

    private void flush()
    {
        cluster.forEach(node -> node.flush("copies" + replicationFactor));
    }

    /** @return by node the directories with what it has now */
    private List<Set<String>> snapshot(String name)
    {
        String keyspace = "copies" + replicationFactor;
        List<Set<String>> all = new ArrayList<>();
        cluster.forEach(node -> all.add(node.callOnInstance(() -> {
            Set<String> directories = new HashSet<>();
            ColumnFamilyStore.getIfExists(keyspace, name).snapshot("old").getDirectories().forEach(directory -> directories.add(directory.absolutePath()));
            return directories;
        })));
        return all;
    }

    private void give(String name, int node, Set<String> directories)
    {
        String keyspace = "copies" + replicationFactor;
        cluster.get(node).runOnInstance(() -> assertThat(Keyspace.open(keyspace).getColumnFamilyStore(name).importNewSSTables(directories, false, false, false, false, false, false, true)).isEmpty());
    }

    private void giveToOthers(String name, List<Set<String>> directories)
    {
        for (int node = 1; node <= 3; node++)
        {
            Set<String> ofOthers = new HashSet<>();
            for (int other = 1; other <= 3; other++)
            {
                if (other != node)
                    ofOthers.addAll(directories.get(other - 1));
            }
            give(name, node, ofOthers);
            assertThat(cluster.get(node).executeInternal("SELECT * FROM " + table(name)).length).isEqualTo(ROWS);
        }
    }

    @Test
    public void testSai() throws Exception
    {
        startCluster();
        createSai("sai");
        createSai("sai_foreign");
        for (String name : new String[]{ "sai", "sai_foreign" })
        {
            for (int id = 0; id < ROWS; id++)
                write("sai", name, id, 0, title(id));
        }
        flush();
        giveToOthers("sai_foreign", snapshot("sai_foreign"));
        change("sai", "sai");
        change("sai", "sai_foreign");
        assertSai();
        flush();
        assertSai();
    }

    private void assertSai()
    {
        for (String query : SAI)
        {
            for (int limit : LIMITS)
                assertSameRows(query + " LIMIT " + limit, "sai");
            if (query.contains("ORDER BY n") || !query.contains("ORDER BY"))
                assertSamePages(query + " LIMIT 40", "sai");
        }
        for (String order : new String[]{ "filter_then_sort", "sort_then_filter" })
        {
            for (String query : SAI)
            {
                if (query.contains("a = 1 ORDER BY"))
                    assertSameRows(query + " LIMIT 7 WITH optimizer_options = {'hybrid_sort_order': '" + order + "'}", "sai");
            }
        }
        for (String query : SAI_AGGREGATES)
            assertSameRows(query, "sai");
        for (String query : SAI_RANKED)
            assertSameRankedRows(query, "sai");
    }

    @Test
    public void testJson() throws Exception
    {
        testJson("json");
    }

    @Test
    public void testRowIndex() throws Exception
    {
        testJson("rows");
    }

    private void testJson(String type) throws Exception
    {
        startCluster();
        createJson(type, type.equals("rows"));
        createJson(type + "_foreign", type.equals("rows"));
        for (String name : new String[]{ type, type + "_foreign" })
        {
            for (int id = 0; id < ROWS; id++)
                write(type, name, id, 0, title(id));
        }
        flush();
        giveToOthers(type + "_foreign", snapshot(type + "_foreign"));
        change(type, type);
        change(type, type + "_foreign");
        assertJson(type);
        flush();
        assertJson(type);
        if (type.equals("rows"))
        {
            // rows with columns in several SSTables
            for (String name : new String[]{ type, type + "_foreign" })
            {
                for (int id = 1; id < ROWS; id += 6)
                    execute("UPDATE " + table(name) + " SET a = 1 WHERE id = ?", id);
            }
            flush();
            assertJson(type);
        }
    }

    private void assertJson(String type)
    {
        for (String expression : JSON)
        {
            String where = " FROM %1$s WHERE expr(%2$s, '" + expression + "')";
            for (int limit : LIMITS)
                assertSameRows("SELECT *" + where + " LIMIT " + limit, type);
            if (expression.contains("$vector"))
                continue;
            assertSamePages("SELECT *" + where + " LIMIT 40", type);
            assertSameRows("SELECT count(*)" + where, type);
            assertSameRows("SELECT count(*), min(id), max(id)" + where, type);
        }
        for (String expression : new String[]{ JSON[0], JSON[7], JSON[8], JSON_RANKED[0] })
            assertSameRows("SELECT id FROM %1$s WHERE id IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15) AND expr(%2$s, '" + expression + "') LIMIT 7", type);
        for (String expression : JSON_RANKED)
        {
            String where = " FROM %1$s WHERE expr(%2$s, '" + expression + "')";
            for (int limit : LIMITS)
                assertSameOrder("SELECT id, score()" + where + " LIMIT " + limit, type);
            assertSamePages("SELECT id" + where + " LIMIT 40", type);
            assertSameRows("SELECT count(*)" + where, type);
        }
    }

    /**
     * Only the best words that match a pattern count. Those that only old copies have don't hide the rows with the others.
     */
    @Test
    public void testWordsOfPatterns() throws Exception
    {
        startCluster();
        createJson("words", false);
        createJson("words_foreign", false);
        writeWords("words");
        for (String expression : new String[]{ "{\"query\": {\"match\": {\"title\": {\"query\": \"zorb\", \"fuzziness\": 1, \"max_expansions\": 2}}}}",
                                               "{\"query\": {\"match_bool_prefix\": {\"title\": {\"query\": \"zorb\", \"max_expansions\": 2}}}}" })
            assertSameOrder("SELECT id, score() FROM %1$s WHERE expr(%2$s, '" + expression + "') LIMIT 1000", "words");
    }

    /**
     * The coordinator says which token ranges a node has. So the words have the same weights when the node has SSTables of others, and when it learns first that its range has moved.
     */
    @Test
    public void testScoresWithForeignSSTables() throws Exception
    {
        // with more tokens or replicas each SSTable has rows of every node
        assumeTrue(tokens == 1);
        replicationFactor = 1;
        startCluster();
        createJson("scores", false);
        for (int id = 0; id < ROWS; id++)
            write("json", "scores", id, 0, title(id));
        flush();
        List<List<String>> expected = scores();

        // those of the first node are from both ends of the ring
        List<Set<String>> directories = snapshot("scores");
        give("scores", 1, directories.get(1));
        give("scores", 1, directories.get(2));
        give("scores", 2, directories.get(2));
        give("scores", 3, directories.get(1));
        assertThat(scores()).isEqualTo(expected);

        long start = Long.parseLong(cluster.get(1).config().getString("initial_token"));
        long end = Long.parseLong(cluster.get(2).config().getString("initial_token"));
        assertThat(start).isLessThan(end);
        try
        {
            setToken(2, start + 1);
            assertThat(scores()).isEqualTo(expected);
        }
        finally
        {
            setToken(2, end);
        }
    }

    private List<List<String>> scores()
    {
        List<List<String>> scores = new ArrayList<>();
        for (String expression : JSON_RANKED)
        {
            List<String> ofSearch = new ArrayList<>();
            for (Object[] row : select(1, "SELECT id, score() FROM %1$s WHERE expr(%2$s, '" + expression + "') LIMIT 1000", "scores"))
                ofSearch.add(Arrays.toString(row));
            assertThat(ofSearch).as(expression).isNotEmpty();
            scores.add(ofSearch);
        }
        return scores;
    }

    /** Only for the node itself. */
    private static void setToken(int node, long token)
    {
        cluster.get(node).runOnInstance(() -> StorageService.instance.getTokenMetadata().updateNormalTokens(List.of(new Murmur3Partitioner.LongToken(token)), FBUtilities.getBroadcastAddressAndPort()));
    }

    /** Four words are only in rows that were overwritten, another one is in 60 rows. */
    private void writeWords(String name)
    {
        String keyspace = "copies" + replicationFactor;
        String[] tables = { name, name + "_foreign" };
        for (String table : tables)
        {
            for (int id = 0; id < ROWS; id++)
                write("json", table, id, 0, id < 240 ? "zorb" + (char) ('a' + id % 4) : "blue");
        }
        flush();
        List<Set<String>> old = snapshot(name + "_foreign");
        for (String table : tables)
        {
            for (int id = 0; id < ROWS; id++)
                write("json", table, id, 1000, id < 240 ? "blue" : "zorby");
        }
        flush();
        for (String table : tables)
            cluster.forEach(node -> node.forceCompact(keyspace, table));
        giveToOthers(name + "_foreign", old);
    }

    private Object[][] select(int node, String query, String name)
    {
        return cluster.coordinator(node).execute(String.format(query, table(name), name + "_idx"), ConsistencyLevel.ONE);
    }

    private void assertSameRows(String query, String name)
    {
        Object[][] expected = select(1, query, name);
        assertThat(expected).as(query).isNotEmpty();
        for (int node = 1; node <= 3; node++)
            assertThat(select(node, query, name + "_foreign")).as(query + ", node " + node).isEqualTo(expected);
    }

    private void assertSamePages(String query, String name)
    {
        List<Object[]> expected = pages(1, query, name);
        assertThat(expected).as(query).isNotEmpty();
        for (int node = 1; node <= 3; node++)
            assertThat(pages(node, query, name + "_foreign").toArray()).as(query + " in pages, node " + node).isEqualTo(expected.toArray());
    }

    private List<Object[]> pages(int node, String query, String name)
    {
        return ImmutableList.copyOf(cluster.coordinator(node).executeWithPaging(String.format(query, table(name), name + "_idx"), ConsistencyLevel.ONE, 15));
    }

    /**
     * Each node has its own counts, which differ without foreign rows too, so only a search without a small limit has to find the same rows.
     */
    private void assertSameRankedRows(String query, String name)
    {
        for (int node = 1; node <= 3; node++)
        {
            List<String> expected = keys(select(node, query + " LIMIT 1000", name));
            assertThat(expected).as(query).isNotEmpty();
            assertThat(keys(select(node, query + " LIMIT 1000", name + "_foreign"))).as(query + ", node " + node).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(keys(select(node, query + " LIMIT 7", name + "_foreign"))).as(query + " LIMIT 7, node " + node)
                                                                              .hasSize(Math.min(7, expected.size())).doesNotHaveDuplicates().isSubsetOf(expected);
        }
    }

    /**
     * @param query with the score in the last column. All nodes weigh the words of a search on a JSON index alike, so foreign rows don't change the order
     */
    private void assertSameOrder(String query, String name)
    {
        List<String> expected = keys(select(1, query, name));
        assertThat(expected).as(query).isNotEmpty();
        for (int node = 1; node <= 3; node++)
            assertThat(keys(select(node, query, name + "_foreign"))).as(query + ", node " + node).isEqualTo(expected);
    }

    private static List<String> keys(Object[][] rows)
    {
        List<String> keys = new ArrayList<>();
        for (Object[] row : rows)
            keys.add(Arrays.toString(Arrays.copyOf(row, row.length - 1)));
        return keys;
    }
}
