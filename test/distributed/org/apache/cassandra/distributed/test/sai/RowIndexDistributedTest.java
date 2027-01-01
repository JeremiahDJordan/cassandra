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

import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.collect.ImmutableList;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.ClassFileLocator;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.RuntimeType;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.pool.TypePool;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A JSON index of whole rows on several nodes.
 */
public class RowIndexDistributedTest extends JsonIndexTestBase
{
    @BeforeClass
    public static void setUpClient()
    {
        DatabaseDescriptor.clientInitialization();
    }

    /** Installed in each node. */
    public static class Comparisons
    {
        static volatile boolean isGoingOn;
        static final AtomicInteger views = new AtomicInteger();

        static void install(ClassLoader loader)
        {
            ClassFileLocator files = ClassFileLocator.ForClassLoader.of(loader);
            new ByteBuddy().rebase(TypePool.Default.of(files).describe("org.apache.cassandra.index.sai.json.SharedRows").resolve(), files)
                           .method(named("view"))
                           .intercept(MethodDelegation.to(Comparisons.class))
                           .make()
                           .load(loader, ClassLoadingStrategy.Default.INJECTION);
        }

        @RuntimeType
        public static Object view(@SuperCall Callable<Object> real) throws Exception
        {
            views.incrementAndGet();
            return isGoingOn ? null : real.call();
        }
    }

    @Test
    public void testNodeThatComparesSSTables() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_ROWS, true);
             Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK).set("dynamic_snitch", false))
                                           .withInstanceInitializer((loader, node) -> Comparisons.install(loader))
                                           .start()))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (id int PRIMARY KEY, a int, title text)");
            cluster.schemaChange("CREATE CUSTOM INDEX t_idx ON " + KEYSPACE + ".t () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, "t_idx");
            for (int id = 0; id < 20; id++)
                cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".t (id, title) VALUES (?, 'red')", ConsistencyLevel.ALL, id);
            cluster.forEach(node -> node.flush(KEYSPACE));
            // before it has the next SSTable
            cluster.get(2).runOnInstance(() -> Comparisons.isGoingOn = true);
            update(cluster, 1);

            String[] sorted = { "{\"filter\": {\"title\": \"red\"}, \"sort\": {\"a\": 1}}", "{\"query\":{\"bool\":{\"filter\":{\"term\":{\"a\":1}},\"must\":{\"match\":{\"title\":\"red\"}}}}}" };
            for (String expression : sorted)
            {
                for (int node = 1; node <= 3; node++)
                    assertThat(cluster.coordinator(node).execute(select(expression), ConsistencyLevel.ONE).length).as(expression + ", node " + node).isEqualTo(20);
            }
            assertThat(cluster.get(2).callOnInstance(() -> JsonSearchMetrics.notCompared.getCount())).isPositive();

            cluster.forEach(node -> node.runOnInstance(() -> Comparisons.isGoingOn = true));
            update(cluster, 2);
            for (String expression : new String[]{ sorted[0], sorted[1], "{\"filter\": {\"title\": \"red\", \"a\": 2}}" })
                assertThatThrownBy(() -> cluster.coordinator(1).execute(select(expression), ConsistencyLevel.ONE)).as(expression).hasMessageContaining("INDEX_COMPARING_SSTABLES");
            // the comparison doesn't ask for itself again without a pause
            int before = cluster.get(2).callOnInstance(() -> Comparisons.views.get());
            Thread.sleep(1000);
            assertThat(cluster.get(2).callOnInstance(() -> Comparisons.views.get()) - before).isLessThan(10);
        }
    }

    private static void update(Cluster cluster, int value)
    {
        for (int id = 0; id < 20; id++)
            cluster.coordinator(1).execute("UPDATE " + KEYSPACE + ".t SET a = ? WHERE id = ?", ConsistencyLevel.ALL, value, id);
        cluster.forEach(node -> node.flush(KEYSPACE));
    }

    private static String select(String expression)
    {
        return "SELECT id FROM " + KEYSPACE + ".t WHERE expr(t_idx, '" + expression + "') LIMIT 100";
    }

    private static SimpleQueryResult search(Cluster cluster, String columns, String where, String expression, ConsistencyLevel level)
    {
        String limit = columns.startsWith("count") ? "" : " LIMIT 100";
        return cluster.coordinator(1).executeWithResult("SELECT " + columns + " FROM " + KEYSPACE + ".t WHERE " + where + "expr(t_idx, '" + expression + "')" + limit, level);
    }

    private static List<String> loweredLevels(SimpleQueryResult result)
    {
        return result.warnings().stream().filter(warning -> warning.contains("Consistency level")).collect(Collectors.toList());
    }

    /**
     * Only searches sorted by a vector read one replica, as top-K queries do.
     */
    @Test
    public void testConsistencyLevels() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_ROWS, true)
                                                                .set(CassandraRelevantProperties.ENABLE_NODELOCAL_QUERIES, true);
             Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK, Feature.NATIVE_PROTOCOL).set("dynamic_snitch", false))
                                           .start(), 2))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (id int PRIMARY KEY, a int, b int, title text, doc text, v vector<float, 2>) WITH read_repair = 'NONE'");
            cluster.schemaChange("CREATE CUSTOM INDEX t_idx ON " + KEYSPACE + ".t () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
            cluster.schemaChange("CREATE CUSTOM INDEX doc_idx ON " + KEYSPACE + ".t (doc) USING '" + JsonIndex.class.getName() + "'");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, "t_idx");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, "doc_idx");
            cluster.schemaChange("CREATE CUSTOM INDEX v_idx ON " + KEYSPACE + ".t (v) USING 'StorageAttachedIndex'");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, "v_idx");
            for (int id = 0; id < 5; id++)
                cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".t (id, a, b, title, doc, v) VALUES (?, ?, 1, 'red', '{\"x\": 1}', [1, 1])",
                                               ConsistencyLevel.ALL, id, id);
            // only the second node has the newer values
            cluster.get(2).executeInternal("UPDATE " + KEYSPACE + ".t SET b = 2, doc = '{\"x\": 2}' WHERE id = 1");

            String isOne = "{\"filter\": {\"b\": 1}}";
            String[] sorted = { "{\"filter\": {\"b\": 1}, \"sort\": {\"a\": -1}}",
                                "{\"query\":{\"bool\":{\"filter\":{\"term\":{\"b\":1}},\"must\":{\"match\":{\"title\":\"red\"}}}}}",
                                "{\"filter\": {\"b\": 1}, \"sort\": {\"$vector\": [1, 1]}}" };
            for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ConsistencyLevel.ALL, ConsistencyLevel.LOCAL_QUORUM })
            {
                for (String where : new String[]{ "", "id = 1 AND ", "id IN (0, 1) AND " })
                {
                    long expected = where.isEmpty() ? 4 : where.contains("IN") ? 1 : 0;
                    // the other replica tells that the row doesn't match any more
                    SimpleQueryResult result = search(cluster, "id", where, isOne, level);
                    assertThat(result.toObjectArrays().length).as(where + level).isEqualTo((int) expected);
                    assertThat(loweredLevels(result)).isEmpty();
                    result = search(cluster, "count(*)", where, isOne, level);
                    assertThat(result.toObjectArrays()[0][0]).as(where + level).isEqualTo(expected);
                    assertThat(loweredLevels(result)).isEmpty();

                    String lowered = String.format(SelectStatement.TOPK_CONSISTENCY_LEVEL_WARNING, level, level == ConsistencyLevel.LOCAL_QUORUM ? "LOCAL_ONE" : "ONE");
                    for (String sort : sorted)
                    {
                        boolean isByVector = sort.equals(sorted[2]);
                        result = search(cluster, "id", where, sort, level);
                        // by a vector the first node answers alone, which doesn't know the newer value
                        assertThat(result.toObjectArrays().length).as(where + sort + level).isEqualTo((int) expected + (isByVector ? 1 : 0));
                        if (isByVector)
                            assertThat(loweredLevels(result)).as(where + sort).containsExactly(lowered);
                        else
                            assertThat(loweredLevels(result)).as(where + sort).isEmpty();
                    }
                }
                String query = "SELECT id FROM " + KEYSPACE + ".t WHERE expr(t_idx, '%s')";
                assertThat(ImmutableList.copyOf(cluster.coordinator(1).executeWithPaging(String.format(query, isOne), level, 2))).hasSize(4);
                assertThat(ImmutableList.copyOf(cluster.coordinator(1).executeWithPaging(String.format(query, sorted[0]), level, 2))).hasSize(4);

                String facets = "SELECT FACET(b) FROM " + KEYSPACE + ".t WHERE expr(t_idx, '" + isOne + "')";
                SimpleQueryResult counts = cluster.coordinator(1).executeWithResult(facets, level);
                Object[][] expectedFacets = cluster.get(2).executeInternal(facets);
                assertThat(counts.toObjectArrays()).isEqualTo(expectedFacets);
                assertThat(loweredLevels(counts)).isEmpty();
                // the order of the rows means nothing to them
                counts = cluster.coordinator(1).executeWithResult(facets.replace(isOne, sorted[0]), level);
                assertThat(counts.toObjectArrays()).isEqualTo(expectedFacets);
                assertThat(loweredLevels(counts)).isEmpty();
                counts = search(cluster, "count(*)", "", sorted[0], level);
                assertThat(counts.toObjectArrays()[0][0]).isEqualTo(4L);
                assertThat(loweredLevels(counts)).isEmpty();
                assertThat(search(cluster, "CAST(count(*) AS text)", "", sorted[0], level).toObjectArrays()[0][0]).isEqualTo("4");
                for (String columns : new String[]{ "CAST(count(*) AS text)", "count(*) + 1", "max(a), (int) 7" })
                    assertThat(loweredLevels(search(cluster, columns, "", sorted[0], level))).as(columns).isEmpty();
                // a column has the value of the first row
                assertThat(loweredLevels(search(cluster, "a, count(*)", "", sorted[0], level))).isEmpty();
                String withFacets = "SELECT id FROM " + KEYSPACE + ".t WHERE expr(t_idx, '" + sorted[0] + "') LIMIT 100 FACET BY b";
                try (SimpleClient client = SimpleClient.builder("127.0.0.1", 9042).protocolVersion(ProtocolVersion.V5).build())
                {
                    client.connect(false);
                    ResultMessage<?> response = client.execute(withFacets, org.apache.cassandra.db.ConsistencyLevel.valueOf(level.name()));
                    assertThat(((ResultMessage.Rows) response).result.size()).isEqualTo(4);
                    assertThat(response.getWarnings()).isNullOrEmpty();
                    assertThat(ByteBufferUtil.string(response.getCustomPayload().get("facets"))).isEqualTo("{\"b\": [{\"value\": 1, \"count\": 4}]}");
                }

                // an index of a column with documents
                String documents = "SELECT id FROM " + KEYSPACE + ".t WHERE expr(doc_idx, '{\"filter\": {\"x\": 1}, \"sort\": {%s}}') LIMIT 100";
                SimpleQueryResult ofDocuments = cluster.coordinator(1).executeWithResult(String.format(documents, "\"x\": 1"), level);
                assertThat(ofDocuments.toObjectArrays().length).isEqualTo(4);
                assertThat(loweredLevels(ofDocuments)).isEmpty();
                // the order of a vector index is always that of one replica
                String byVector = String.format(documents, "\"$vector\": [1, 1]");
                assertThat(loweredLevels(cluster.coordinator(1).executeWithResult(byVector, level))).hasSize(1);
                assertThat(ImmutableList.copyOf(cluster.coordinator(1).executeWithPaging(byVector, level, 2))).hasSize(5);
            }
            for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_ONE })
                assertThat(loweredLevels(search(cluster, "id", "", sorted[0], level))).as(level.toString()).isEmpty();
            // read by the node itself, without a coordinator
            String local = "SELECT id FROM " + KEYSPACE + ".t WHERE expr(t_idx, '" + sorted[0] + "') LIMIT 100";
            for (int node = 1; node <= 2; node++)
                assertThat(cluster.get(node).callOnInstance(() -> QueryProcessor.process(local, org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL).size())).isEqualTo(6 - node);
            for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.SERIAL, ConsistencyLevel.LOCAL_SERIAL })
            {
                for (String expression : new String[]{ isOne, sorted[0], sorted[1], sorted[2] })
                {
                    for (String where : new String[]{ "", "id = 1 AND " })
                        assertThatThrownBy(() -> search(cluster, "id", where, expression, level)).hasMessageContaining(String.format(SelectStatement.SERIAL_INDEX_SEARCH_ERROR, level));
                }
            }
        }
    }

    /**
     * For each row one of the nodes has missed some writes of single columns, so two of them always have a replica that knows all.
     */
    @Test
    public void testColumnsThatOneReplicaHasMissed() throws Exception
    {
        int rows = 60;
        String[] columns = { "a", "b", "title", "note" };
        String[] titles = { "'red'", "'blue'", "'red shoe'", "'a blue shoe and a red one'", "'red red hat'" };
        String[] searches = { "{\"sort\": [{\"a\": \"asc\"}]}",
                              "{\"query\": {\"range\": {\"b\": {\"gte\": 2}}}, \"sort\": [{\"a\": \"desc\"}]}",
                              "{\"query\": {\"bool\": {\"must_not\": {\"term\": {\"title\": \"red\"}}}}, \"sort\": [{\"b\": \"asc\"}, {\"a\": \"asc\"}]}",
                              "{\"query\": {\"match\": {\"title\": \"red\"}}}",
                              "{\"query\": {\"bool\": {\"filter\": {\"term\": {\"b\": 1}}, \"must\": {\"match\": {\"title\": \"red\"}}}}}" };
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_ROWS, true)
                                                                .set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0);
             Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK).set("dynamic_snitch", false).set("hinted_handoff_enabled", false))
                                           .start(), 3))
        {
            for (String table : new String[]{ "t", "complete" })
            {
                cluster.schemaChange("CREATE TABLE " + KEYSPACE + '.' + table + " (id int PRIMARY KEY, a int, b int, title text, note text) WITH read_repair = 'NONE'");
                cluster.schemaChange("CREATE CUSTOM INDEX " + table + "_idx ON " + KEYSPACE + '.' + table + " () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
                SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, table + "_idx");
            }
            Random random = new Random(1);
            for (int i = 0; i < 600; i++)
            {
                int id = random.nextInt(rows);
                String column = columns[random.nextInt(columns.length)];
                String value = random.nextInt(5) == 0 ? "null" : column.equals("a") ? "" + random.nextInt(20) : column.equals("b") ? "" + random.nextInt(4) : titles[random.nextInt(titles.length)];
                boolean isMissed = random.nextInt(3) == 0;
                for (int node = 1; node <= 3; node++)
                {
                    for (String table : new String[]{ "t", "complete" })
                    {
                        if (table.equals("complete") || !isMissed || node != 1 + id % 3)
                            cluster.get(node).executeInternal("UPDATE " + KEYSPACE + '.' + table + " USING TIMESTAMP " + (i + 1) + " SET " + column + " = " + value + " WHERE id = " + id);
                    }
                }
                if (i % 150 == 149)
                    cluster.get(1 + i / 150 % 3).flush(KEYSPACE);
            }
            for (String search : searches)
            {
                // the replicas also compare the columns that aren't selected
                String selected = search.contains("sort") ? "id" : "id, score()";
                String query = "SELECT " + selected + " FROM " + KEYSPACE + ".%s WHERE expr(%1$s_idx, '" + search + "') LIMIT 100";
                Object[][] expected = cluster.coordinator(1).execute(String.format(query, "complete"), ConsistencyLevel.ALL);
                assertThat(expected.length).as(search).isPositive();
                for (int coordinator = 1; coordinator <= 3; coordinator++)
                {
                    for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
                    {
                        for (int pageSize : new int[]{ 7, 100 })
                        {
                            List<Object[]> found = ImmutableList.copyOf(cluster.coordinator(coordinator).executeWithPaging(String.format(query, "t"), level, pageSize));
                            String as = search + " at " + level + ", coordinator " + coordinator + ", pages of " + pageSize;
                            if (search.contains("sort"))
                            {
                                assertThat(found.toArray(new Object[0][])).as(as).isEqualTo(expected);
                                continue;
                            }
                            // the weights of the words depend on what the nodes have
                            assertThat(found).as(as).extracting(row -> row[0]).containsExactlyInAnyOrderElementsOf(Stream.of(expected).map(row -> row[0]).collect(Collectors.toList()));
                            assertThat(found).as(as).extracting(row -> (Float) row[1]).isSortedAccordingTo(Comparator.reverseOrder());
                        }
                    }
                }
            }
        }
    }
}
