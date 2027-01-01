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
package org.apache.cassandra.index.sai.json;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.management.ObjectName;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.InternalSearch;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.MemtableSwitch;
import org.apache.cassandra.index.json.RandomJsonTable;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The number of all matches that a search gives with its first page.
 */
public class TotalHitsTest extends JsonIndexTester
{
    private static final String[] WORDS = { "red", "blue", "shoe", "shoes", "shop", "show", "short", "run" };

    /** Of a table with clusterings, each with the rows that match. */
    private static final Map<String, Predicate<UntypedResultSet.Row>> SEARCHES = new HashMap<>();
    static
    {
        SEARCHES.put("\"query\": {\"match_all\": {}}", row -> true);
        SEARCHES.put("\"query\": {\"range\": {\"price\": {\"lt\": 5}}}", row -> row.has("price") && row.getInt("price") < 5);
        SEARCHES.put("\"query\": {\"term\": {\"price\": 3}}", row -> row.has("price") && row.getInt("price") == 3);
        SEARCHES.put("\"query\": {\"bool\": {\"must_not\": {\"term\": {\"price\": 3}}}}", row -> !row.has("price") || row.getInt("price") != 3);
        SEARCHES.put("\"query\": {\"bool\": {\"filter\": [{\"term\": {\"brand\": \"b1\"}}, {\"range\": {\"price\": {\"gte\": 4}}}]}}",
                     row -> row.has("brand") && row.getString("brand").equals("b1") && row.has("price") && row.getInt("price") >= 4);
        SEARCHES.put("\"query\": {\"bool\": {\"filter\": {\"match\": {\"title\": \"shoe\"}}}}", row -> hasWord(row, "shoe"));
        SEARCHES.put("\"query\": {\"match\": {\"title\": \"shoe\"}}", row -> hasWord(row, "shoe"));
        SEARCHES.put("\"query\": {\"match\": {\"title\": \"red shoe\"}}", row -> hasWord(row, "shoe") || hasWord(row, "red"));
        SEARCHES.put("\"query\": {\"match_bool_prefix\": {\"title\": {\"query\": \"sho\", \"max_expansions\": 2}}}", TotalHitsTest::hasPrefix);
        SEARCHES.put("\"query\": {\"match_bool_prefix\": {\"title\": {\"query\": \"sho\"}}}", TotalHitsTest::hasPrefix);
        SEARCHES.put("\"query\": {\"bool\": {\"must\": {\"match\": {\"title\": \"shoe\"}}, \"filter\": {\"range\": {\"price\": {\"lt\": 5}}}}}",
                     row -> hasWord(row, "shoe") && row.has("price") && row.getInt("price") < 5);
        // words that are in the order and in the filter, where they mean the same or not
        SEARCHES.put(both("{\"match\": {\"title\": \"red shoe\"}}", "{\"bool\": {\"should\": [{\"match\": {\"title\": \"shoe\"}}, {\"match\": {\"title\": \"red\"}}]}}"),
                     row -> hasWord(row, "shoe") || hasWord(row, "red"));
        SEARCHES.put(both("{\"match\": {\"title\": \"red shoe\"}}", "{\"match\": {\"title\": \"shoe\"}}"), row -> hasWord(row, "shoe"));
        SEARCHES.put(both("{\"match\": {\"title\": \"red shoe\"}}", "{\"match\": {\"title\": {\"query\": \"red shoe\", \"operator\": \"and\"}}}"),
                     row -> hasWord(row, "shoe") && hasWord(row, "red"));
        SEARCHES.put(both("{\"match_bool_prefix\": {\"title\": {\"query\": \"sho\", \"max_expansions\": 2}}}", "{\"match_bool_prefix\": {\"title\": {\"query\": \"sho\"}}}"),
                     TotalHitsTest::hasPrefix);
        SEARCHES.put(both(near(2), near(2)), row -> isNear(row, 2));
        SEARCHES.put(both(near(2), near(1)), row -> isNear(row, 1));
        SEARCHES.put(both(near(1), near(2)), row -> isNear(row, 1));
        SEARCHES.put("\"query\": {\"match\": {\"title\": \"green\"}}", row -> false);
        SEARCHES.put("\"query\": {\"match_none\": {}}", row -> false);
    }
    /** Of an index of whole rows, beside the others. */
    private static final Map<String, Predicate<UntypedResultSet.Row>> SEARCHES_OF_COLLECTIONS = Map.of(
        "\"query\": {\"term\": {\"tags\": \"t1\"}}", row -> row.has("tags") && row.getSet("tags", UTF8Type.instance).contains("t1"),
        "\"query\": {\"bool\": {\"must_not\": {\"exists\": {\"field\": \"tags\"}}}}", row -> !row.has("tags"),
        "\"query\": {\"range\": {\"sizes.a\": {\"gte\": 5}}}", row -> row.has("sizes") && row.getMap("sizes", UTF8Type.instance, Int32Type.instance).getOrDefault("a", 0) >= 5);
    private static final String[] SORTS = { "", ", \"sort\": [{\"price\": \"asc\"}]", ", \"sort\": [{\"price\": \"desc\"}, {\"brand\": \"asc\"}]" };

    private static WithProperties properties;

    private static final class Answer
    {
        private final List<List<ByteBuffer>> rows;
        private final PagingState state;
        private final Map<String, ByteBuffer> payload;

        private Answer(ResultMessage.Rows message)
        {
            this.rows = message.result.rows;
            this.state = message.result.metadata.getPagingState();
            this.payload = message.getCustomPayload() == null ? Map.of() : message.getCustomPayload();
        }

        private Long total()
        {
            ByteBuffer total = payload.get("total_hits");
            return total == null ? null : LongType.instance.compose(total);
        }
    }

    @BeforeClass
    public static void allowRows()
    {
        // the counts of a search before the last writes could choose other words than those of the next search
        properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_ROWS, true)
                                         .set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0);
        requireNetwork();
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    @Override
    protected String indexOptions()
    {
        return "{'text_paths': 'title'}";
    }

    private static boolean hasWord(UntypedResultSet.Row row, String word)
    {
        return row.has("title") && List.of(row.getString("title").split(" ")).contains(word);
    }

    private static String both(String order, String filter)
    {
        return "\"query\": {\"bool\": {\"must\": " + order + ", \"filter\": " + filter + "}}";
    }

    private static String near(int edits)
    {
        return "{\"match\": {\"title\": {\"query\": \"shoe\", \"fuzziness\": " + edits + ", \"prefix_length\": 0}}}";
    }

    private static boolean isNear(UntypedResultSet.Row row, int edits)
    {
        return Stream.of("shoe", "shoes", "shop", "show").anyMatch(word -> hasWord(row, word)) || edits == 2 && hasWord(row, "short");
    }

    private static boolean hasPrefix(UntypedResultSet.Row row)
    {
        return row.has("title") && (' ' + row.getString("title")).contains(" sho");
    }

    /** Only a ranked search can have a limit for the words of a prefix. */
    private static List<String> sorts(String search)
    {
        return search.contains("max_expansions") ? List.of("") : List.of(SORTS);
    }

    private static Answer answer(CQLStatement statement, ConsistencyLevel consistency, PageSize pageSize, PagingState state, ProtocolVersion version)
    {
        ClientState client = ClientState.forExternalCalls(new InetSocketAddress(FBUtilities.getJustLocalAddress(), 9042));
        QueryOptions options = QueryOptions.create(consistency, List.of(), false, pageSize, state, ConsistencyLevel.SERIAL, version, null);
        // as the server runs it
        ResultMessage message = consistency == ConsistencyLevel.NODE_LOCAL ? statement.executeLocally(new QueryState(client), options)
                                                                           : statement.execute(new QueryState(client), options, Dispatcher.RequestTime.forImmediateExecution());
        return new Answer((ResultMessage.Rows) message);
    }

    private Answer search(String query, ConsistencyLevel consistency, PageSize pageSize, PagingState state)
    {
        return answer(QueryProcessor.getStatement(formatQuery(query), ClientState.forInternalCalls()), consistency, pageSize, state, ProtocolVersion.CURRENT);
    }

    private Answer search(String query)
    {
        return search(query, ConsistencyLevel.ONE, PageSize.NONE, null);
    }

    private String cql(String conditions, String search, String end)
    {
        return "SELECT * FROM %s WHERE " + conditions + "expr(" + index + ", '{" + search + "}')" + end;
    }

    /** The search in the form that callers in the server use. */
    private Answer searchOfCaller(Query query, PageSize pageSize, PagingState state)
    {
        String cql = query.cql(index).replace("}')", ("{}".equals(query.expression()) ? "" : ", ") + "\"track_total_hits\": true}')");
        return answer(InternalSearch.prepare(formatQuery(cql), ClientState.forInternalCalls()), ConsistencyLevel.LOCAL_ONE, pageSize, state, ProtocolVersion.CURRENT);
    }

    @Test
    public void testRandomDocuments()
    {
        for (long seed = 0; seed < 4; seed++)
        {
            JsonTableModel model = createTableForRandomQueries(seed % 3 == 0);
            createJsonIndex();
            Random random = new Random(seed);
            RandomJsonTable table = new RandomJsonTable(random, 5 + random.nextInt(60));
            for (int round = 0; round < 8; round++)
            {
                boolean expires = round == 4;
                for (int i = random.nextInt(60); i >= 0; i--)
                {
                    Write write = expires && i == 0 ? table.expiringWrite(1) : table.write();
                    execute(write.cql, write.values);
                    model.apply(write);
                }
                if (random.nextBoolean())
                    flush();
                if (expires)
                    sleepUninterruptibly(2, TimeUnit.SECONDS);
                for (int i = 0; i < 15; i++)
                {
                    Query query = table.query();
                    Query all = new Query(query.filter, null, 0);
                    String message = "seed " + seed + ", round " + round + ", " + query;
                    long matches = model.select(all).size();
                    PageSize pageSize = random.nextBoolean() ? PageSize.NONE : PageSize.inRows(1 + random.nextInt(10));
                    Answer first = searchOfCaller(query, pageSize, null);
                    assertThat(first.total()).as(message).isEqualTo(matches);
                    assertThat(executeLocalSearch(all.cql(index).replace("SELECT id, doc, note", "SELECT count(*)")).one().getLong("count")).as(message).isEqualTo(matches);

                    List<List<ByteBuffer>> rows = new ArrayList<>(first.rows);
                    for (Answer page = first; page.state != null; )
                    {
                        page = searchOfCaller(query, pageSize, page.state);
                        assertThat(page.total()).as(message).isNull();
                        rows.addAll(page.rows);
                    }
                    assertThat(rows).as(message).isEqualTo(answer(InternalSearch.prepare(formatQuery(query.cql(index)), ClientState.forInternalCalls()),
                                                                  ConsistencyLevel.ONE, PageSize.NONE, null, ProtocolVersion.CURRENT).rows);
                }
            }
        }
    }

    private void writeRowWithClustering(Random random)
    {
        int pk = random.nextInt(6);
        int ck = random.nextInt(30);
        int price = random.nextInt(10);
        String brand = "b" + random.nextInt(3);
        String title = WORDS[random.nextInt(WORDS.length)] + ' ' + WORDS[random.nextInt(WORDS.length)];
        String document = "{\"price\": " + price + ", \"brand\": \"" + brand + "\", \"title\": \"" + title + "\"}";
        String insert = "INSERT INTO %s (pk, ck, price, brand, title, doc) VALUES (?, ?, ?, ?, ?, ?)";
        switch (random.nextInt(14))
        {
            case 0:
                execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);
                break;
            case 1:
                execute("DELETE FROM %s WHERE pk = ? AND ck > ? AND ck < ?", pk, ck, ck + 4);
                break;
            case 2:
                execute("UPDATE %s SET owner = ? WHERE pk = ?", "o" + price, random.nextInt(8));
                break;
            case 3:
                execute(insert + " USING TTL 1", pk, ck, price, brand, title, document);
                break;
            case 4:
                if (price == 0)
                    execute("DELETE FROM %s WHERE pk = ?", pk);
                break;
            default:
                execute(insert, pk, ck, price, brand, title, document);
        }
    }

    private void writeRow(Random random, boolean expires)
    {
        int pk = random.nextInt(150);
        int price = random.nextInt(10);
        String brand = "b" + random.nextInt(3);
        String title = WORDS[random.nextInt(WORDS.length)] + ' ' + WORDS[random.nextInt(WORDS.length)];
        String tag = "t" + random.nextInt(4);
        switch (random.nextInt(18))
        {
            case 0:
                execute("DELETE FROM %s WHERE pk = ?", pk);
                break;
            case 1:
                execute("UPDATE %s SET price = ? WHERE pk = ?", price, pk);
                break;
            case 2:
                execute("UPDATE %s SET title = ? WHERE pk = ?", title, pk);
                break;
            case 3:
                execute("UPDATE %s SET brand = ? WHERE pk = ?", brand, pk);
                break;
            case 4:
                execute("DELETE price FROM %s WHERE pk = ?", pk);
                break;
            case 5:
                execute("DELETE title, tags FROM %s WHERE pk = ?", pk);
                break;
            case 6:
                execute("UPDATE %s SET tags = tags + ? WHERE pk = ?", set(tag), pk);
                break;
            case 7:
                execute("UPDATE %s SET tags = tags - ? WHERE pk = ?", set(tag), pk);
                break;
            case 8:
                execute("UPDATE %s SET sizes['a'] = ? WHERE pk = ?", price, pk);
                break;
            case 9:
                execute("DELETE sizes['a'] FROM %s WHERE pk = ?", pk);
                break;
            case 10:
                execute("INSERT INTO %s (pk, price, brand, title) VALUES (?, ?, ?, ?)" + (expires ? " USING TTL 1" : ""), pk, price, brand, title);
                break;
            case 11:
                execute("UPDATE %s " + (expires ? "USING TTL 1 " : "") + "SET price = ? WHERE pk = ?", price, pk);
                break;
            default:
                execute("INSERT INTO %s (pk, price, brand, title, tags, sizes) VALUES (?, ?, ?, ?, ?, ?)", pk, price, brand, title, set(tag, "t1"), map("a", price, "b", 1));
        }
    }

    /**
     * @return combinations of two or three of the searches
     */
    private static Map<String, Predicate<UntypedResultSet.Row>> combined(Map<String, Predicate<UntypedResultSet.Row>> searches, Random random)
    {
        List<String> queries = new ArrayList<>(searches.keySet());
        queries.removeIf(query -> query.contains("max_expansions"));
        Collections.sort(queries);
        Map<String, Predicate<UntypedResultSet.Row>> combined = new HashMap<>();
        for (int i = 0; i < 8; i++)
        {
            String first = queries.get(random.nextInt(queries.size()));
            String second = queries.get(random.nextInt(queries.size()));
            String third = queries.get(random.nextInt(queries.size()));
            String either = clause(first) + ", " + clause(second);
            Predicate<UntypedResultSet.Row> not = searches.get(third).negate();
            if (random.nextBoolean())
                combined.put("\"query\": {\"bool\": {\"filter\": [" + either + "], \"must_not\": " + clause(third) + "}}", searches.get(first).and(searches.get(second)).and(not));
            else
                combined.put("\"query\": {\"bool\": {\"filter\": {\"bool\": {\"should\": [" + either + "]}}, \"must_not\": " + clause(third) + "}}",
                             searches.get(first).or(searches.get(second)).and(not));
        }
        return combined;
    }

    private static String clause(String search)
    {
        return search.substring("\"query\": ".length());
    }

    private void assertTotals(Map<String, Predicate<UntypedResultSet.Row>> searches, String partitions, String message, boolean expires)
    {
        List<UntypedResultSet.Row> rows = new ArrayList<>();
        execute("SELECT * FROM %s" + (partitions.isEmpty() ? "" : " WHERE " + partitions.replace(" AND ", ""))).forEach(rows::add);
        // those of partitions that have only static values
        if (!currentTableMetadata().clusteringColumns().isEmpty())
            rows.removeIf(row -> !row.has("ck"));
        for (Map.Entry<String, Predicate<UntypedResultSet.Row>> search : searches.entrySet())
        {
            long matches = rows.stream().filter(search.getValue()).count();
            for (String sort : sorts(search.getKey()))
            {
                String as = message + partitions + search.getKey() + sort;
                String tracked = search.getKey() + sort + ", \"track_total_hits\": true";
                long count = executeNet(cql(partitions, search.getKey() + sort, "").replace("*", "count(*)")).one().getLong(0);
                assertThat(count).as(as).isEqualTo(matches);
                for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.NODE_LOCAL })
                {
                    Answer answer = search(cql(partitions, tracked, " LIMIT 7"), consistency, PageSize.NONE, null);
                    assertThat(answer.total()).as(as).isEqualTo(matches);
                    // without an order, several named partitions come in the order of their tokens
                    if (!partitions.contains("IN") || !sort.isEmpty())
                        assertThat(answer.rows).as(as).isEqualTo(search(cql(partitions, search.getKey() + sort, " LIMIT 7"), consistency, PageSize.NONE, null).rows);
                }
                Answer all = search(cql(partitions, tracked, " LIMIT 1000"));
                assertThat(all.total()).as(as).isEqualTo(matches);
                Answer plain = search(cql(partitions, search.getKey() + sort, " LIMIT 1000"));
                assertThat(all.rows).as(as).hasSameSizeAs(plain.rows);
                // a sort lacks the rows whose value has expired
                if (!expires || sort.isEmpty())
                    assertThat(all.rows).as(as).hasSize((int) matches);
            }
        }
    }

    private void checkRandomRows(Consumer<Random> write, Map<String, Predicate<UntypedResultSet.Row>> searches, boolean expires)
    {
        Random random = new Random(1);
        for (int round = 0; round < 6; round++)
        {
            for (int i = 0; i < 120; i++)
            {
                write.accept(random);
                // the parts of a row are in several files and the memtable
                if (random.nextInt(60) == 0)
                    flush();
            }
            if (expires)
                sleepUninterruptibly(2, TimeUnit.SECONDS);
            if (round >= 4)
                compact();
            Map<String, Predicate<UntypedResultSet.Row>> all = new HashMap<>(searches);
            all.putAll(combined(searches, random));
            for (String partitions : new String[]{ "", "pk = 2 AND ", "pk IN (1, 3, 5, 200) AND " })
                assertTotals(all, partitions, "round " + round + ' ', expires);
        }
    }

    @Test
    public void testRandomDocumentsWithClusterings()
    {
        createTable("CREATE TABLE %s (pk int, ck int, owner text static, price int, brand text, title text, doc text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createJsonIndex();
        checkRandomRows(this::writeRowWithClustering, SEARCHES, true);
    }

    private static Map<String, Predicate<UntypedResultSet.Row>> searchesOfRows()
    {
        Map<String, Predicate<UntypedResultSet.Row>> searches = new HashMap<>(SEARCHES);
        searches.putAll(SEARCHES_OF_COLLECTIONS);
        return searches;
    }

    private void createRows()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, price int, brand text, title text, tags set<text>, sizes map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
    }

    @Test
    public void testRandomRows()
    {
        createRows();
        checkRandomRows(random -> writeRow(random, false), searchesOfRows(), false);
    }

    /** With these the lists of the index can't give the number. */
    @Test
    public void testRandomRowsThatExpire()
    {
        createRows();
        checkRandomRows(random -> writeRow(random, true), searchesOfRows(), true);
    }

    /**
     * The index still has the value by which the row was sorted, and the page can lack the row.
     */
    @Test
    public void testSortValueThatHasExpired() throws Throwable
    {
        createRows();
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (pk, price, brand) VALUES (?, ?, 'b1')", i, i);
        execute("UPDATE %s USING TTL 1 SET price = 9 WHERE pk = 2");
        sleepUninterruptibly(2, TimeUnit.SECONDS);
        beforeAndAfterFlush(() -> {
            for (String sort : SORTS)
            {
                String search = "\"query\": {\"match_all\": {}}" + sort;
                assertThat(executeNet(cql("", search, "").replace("*", "count(*)")).one().getLong(0)).as(sort).isEqualTo(4);
                assertThat(search(cql("", search + ", \"track_total_hits\": true", " LIMIT 10")).total()).as(sort).isEqualTo(4);
            }
        });
    }

    /**
     * The values by which the filter would leave the rows out are gone.
     */
    @Test
    public void testFilterOfValuesThatHaveExpired() throws Throwable
    {
        String cheap = "{\"range\": {\"price\": {\"lt\": 5}}}";
        String search = "\"query\": {\"bool\": {\"filter\": {\"bool\": {\"should\": [" + cheap + ", {\"match\": {\"title\": \"red shoe\"}}]}}, \"must_not\": " + cheap + "}}";
        for (boolean isInParts : new boolean[]{ false, true })
        {
            createRows();
            for (int i = 0; i < 20; i++)
                execute("INSERT INTO %s (pk, price, title) VALUES (?, ?, ?)", i, i % 10, i % 4 == 0 ? "red run" : i % 4 == 1 ? "blue shoe" : "blue");
            if (isInParts)
                flush();
            // without a price before, over a price that matches, over one that doesn't, and a row that has nothing else
            execute("INSERT INTO %s (pk, title) VALUES (20, 'red')");
            for (int pk : new int[]{ 20, 0, 5, 16, 21 })
                execute("UPDATE %s USING TTL 1 SET price = 1 WHERE pk = ?", pk);
            execute("INSERT INTO %s (pk, title, price) VALUES (22, 'shoe', 2) USING TTL 1");
            execute("UPDATE %s SET title = 'shoe' WHERE pk = 22");
            sleepUninterruptibly(2, TimeUnit.SECONDS);
            String message = "in parts: " + isInParts;
            beforeAndAfterFlush(() -> {
                long matches = 0;
                for (UntypedResultSet.Row row : execute("SELECT * FROM %s"))
                    matches += (hasWord(row, "red") || hasWord(row, "shoe")) && !(row.has("price") && row.getInt("price") < 5) ? 1 : 0;
                for (String sort : SORTS)
                {
                    long count = executeNet(cql("", search + sort, "").replace("*", "count(*)")).one().getLong(0);
                    Answer answer = search(cql("", search + sort + ", \"track_total_hits\": true", " LIMIT 100"));
                    int rows = search(cql("", search + sort, " LIMIT 100")).rows.size();
                    assertThat(List.of(count, answer.total(), (long) answer.rows.size(), (long) rows)).as(message + sort).isEqualTo(List.of(matches, matches, matches, matches));
                }
            });
        }
    }

    /**
     * The page takes the rows that the count has found, and the count reads those of which something has expired.
     */
    @Test
    public void testPagesAfterSomeRowsHaveExpired() throws Throwable
    {
        createRows();
        Random random = new Random(7);
        for (int pk = 0; pk < 300; pk++)
        {
            String title = WORDS[random.nextInt(WORDS.length)] + ' ' + WORDS[random.nextInt(WORDS.length)];
            execute("INSERT INTO %s (pk, price, brand, title) VALUES (?, ?, ?, ?)" + (pk % 10 == 0 ? " USING TTL 10000" : ""), pk, random.nextInt(10), "b" + random.nextInt(3), title);
            if (pk % 10 == 1)
                execute("UPDATE %s USING TTL 40000 SET price = ? WHERE pk = ?", random.nextInt(10), pk);
        }
        Map<String, Predicate<UntypedResultSet.Row>> searches = new HashMap<>(SEARCHES);
        // for so many values the rows are counted first
        String values = IntStream.range(3, 30).mapToObj(String::valueOf).collect(Collectors.joining(", "));
        searches.put("\"query\": {\"bool\": {\"filter\": {\"terms\": {\"price\": [" + values + "]}}}}", row -> row.has("price") && row.getInt("price") >= 3);
        searches.put("\"query\": {\"bool\": {\"must_not\": {\"terms\": {\"price\": [" + values + "]}}}}", row -> !row.has("price") || row.getInt("price") < 3);
        searches.put("\"query\": {\"bool\": {\"filter\": {\"exists\": {\"field\": \"price\"}}}}", row -> row.has("price"));
        searches.put("\"query\": {\"bool\": {\"must_not\": {\"exists\": {\"field\": \"price\"}}}}", row -> !row.has("price"));
        long written = FBUtilities.nowInSeconds();
        beforeAndAfterFlush(() -> {
            for (long later : new long[]{ 0, 20_000, 60_000 })
            {
                QueryState state = new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, written + later);
                List<UntypedResultSet.Row> rows = new ArrayList<>();
                QueryProcessor.executeInternalWithNowInSec(formatQuery("SELECT * FROM %s"), written + later).forEach(rows::add);
                for (Map.Entry<String, Predicate<UntypedResultSet.Row>> search : searches.entrySet())
                {
                    int matches = (int) rows.stream().filter(search.getValue()).count();
                    for (String sort : sorts(search.getKey()))
                    {
                        for (int limit : new int[]{ 7, 1000 })
                        {
                            String query = cql("", search.getKey() + sort + ", \"track_total_hits\": true", " LIMIT " + limit);
                            QueryOptions options = QueryOptions.create(ConsistencyLevel.NODE_LOCAL, List.of(), false, PageSize.NONE, null, ConsistencyLevel.SERIAL, ProtocolVersion.CURRENT, null);
                            Answer answer = new Answer((ResultMessage.Rows) QueryProcessor.getStatement(formatQuery(query), ClientState.forInternalCalls()).executeLocally(state, options));
                            assertThat(answer.total()).as(later + query).isEqualTo(matches);
                            assertThat(answer.rows).as(later + query).hasSize(Math.min(limit, matches));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testNumberFromLists() throws Exception
    {
        startJMXServer();
        createMBeanServerConnection();
        createDocuments();
        for (String sort : SORTS)
        {
            long before = countedFromLists();
            assertThat(search(cql("", "\"query\": {\"range\": {\"price\": {\"lt\": 20}}}" + sort + ", \"track_total_hits\": true", " LIMIT 5")).total()).isEqualTo(20);
            assertThat(countedFromLists() - before).as(sort).isOne();
        }
    }

    /**
     * All rows that match are on the page, in the order in which they are found.
     */
    @Test
    public void testPageWithAllRowsIsNotCounted() throws Exception
    {
        startJMXServer();
        createMBeanServerConnection();
        createRows();
        for (int i = 0; i < 30; i++)
            execute("INSERT INTO %s (pk, price) VALUES (?, ?)", i, i);
        flush();
        long before = countedFromLists();
        for (String condition : new String[]{ "{\"term\": {\"price\": 7}}", "{\"range\": {\"price\": {\"lt\": 20}}}" })
        {
            Answer page = search(cql("", "\"query\": " + condition + ", \"track_total_hits\": true", " LIMIT 21"));
            assertThat(page.total()).as(condition).isEqualTo(page.rows.size());
            assertThat(page.rows).as(condition).isNotEmpty();
        }
        assertThat(countedFromLists()).isEqualTo(before);
    }

    /**
     * The page and its number come from one view, and neither waits for the write that holds up the switch.
     */
    @Test
    public void testNumberDuringAMemtableSwitch() throws Exception
    {
        startJMXServer();
        createMBeanServerConnection();
        for (boolean isOfRows : new boolean[]{ false, true })
        {
            if (isOfRows)
                createRows();
            else
                createDocuments();
            String insert = formatQuery(isOfRows ? "INSERT INTO %s (pk, price) VALUES (#, ?)" : "INSERT INTO %s (id, doc) VALUES ('k#', '{\"price\": ?}')");
            for (int i = 1000; i <= 1400; i++)
            {
                // the last one is in the memtable that is switched
                if (i == 1400)
                    flush();
                execute(insert.replace("#", "" + i).replace("?", "" + i % 2));
            }
            String query = cql("", "\"query\": {\"bool\": {\"filter\": [{\"range\": {\"price\": {\"lt\": 2}}}, {\"exists\": {\"field\": \"price\"}}]}}, \"track_total_hits\": true", " LIMIT 5");
            long matches = search(query).total();
            try (MemtableSwitch memtables = new MemtableSwitch(getCurrentColumnFamilyStore()))
            {
                execute(insert.replace("#", "1400").replace("?", "1"));
                execute(insert.replace("#", "1401").replace("?", "1"));
                memtables.writeToOld(insert.replace("#", "1001").replace("?", "0"));
                long before = countedFromLists();
                Answer page = search(query);
                assertThat(page.total()).isEqualTo(matches + 1);
                assertThat(page.rows).hasSize(5);
                assertThat(countedFromLists() - before).as("rows: " + isOfRows).isOne();
            }
        }
    }

    private long countedFromLists() throws Exception
    {
        ObjectName name = new ObjectName(String.format("org.apache.cassandra.metrics:type=StorageAttachedIndex,keyspace=%s,table=%s,index=%s,scope=TableQueryMetrics,name=CountedFromLists",
                                                       KEYSPACE, currentTable(), index));
        return ((Number) jmxConnection.getAttribute(name, "Count")).longValue();
    }

    /**
     * The rows of a long list are looked up once for the number and the page. In the last rounds some rows have their values in several sources.
     */
    @Test
    public void testLongListsOfValues()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, price int, brand text, title text, tags set<text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        Random random = new Random(3);
        List<String> tags = IntStream.range(0, 60).filter(tag -> tag % 3 > 0).mapToObj(tag -> "t" + tag).collect(Collectors.toList());
        String list = "{\"terms\": {\"tags\": [\"" + String.join("\", \"", tags) + "\"]}}";
        String prices = "{\"terms\": {\"price\": [" + IntStream.range(0, 30).mapToObj(String::valueOf).collect(Collectors.joining(", ")) + "]}}";
        Predicate<UntypedResultSet.Row> hasTag = row -> row.has("tags") && !Collections.disjoint(row.getSet("tags", UTF8Type.instance), tags);
        Map<String, Predicate<UntypedResultSet.Row>> searches = new LinkedHashMap<>();
        searches.put("\"query\": " + list, hasTag);
        searches.put("\"query\": {\"bool\": {\"filter\": [" + list + ", {\"term\": {\"brand\": \"b1\"}}]}}", hasTag.and(row -> row.has("brand") && row.getString("brand").equals("b1")));
        searches.put("\"query\": {\"bool\": {\"filter\": [" + list + ", {\"range\": {\"price\": {\"lt\": 40}}}]}}", hasTag.and(row -> row.has("price") && row.getInt("price") < 40));
        searches.put("\"query\": {\"bool\": {\"filter\": [" + list + ", " + prices + "]}}", hasTag.and(row -> row.has("price") && row.getInt("price") < 30));
        searches.put("\"query\": {\"bool\": {\"must_not\": " + list + "}}", hasTag.negate());
        searches.put("\"query\": {\"bool\": {\"must\": {\"match\": {\"title\": \"red shoe\"}}, \"filter\": " + list + "}}", hasTag.and(row -> hasWord(row, "red") || hasWord(row, "shoe")));
        searches.put("\"query\": {\"bool\": {\"must\": {\"match_bool_prefix\": {\"title\": \"sho\"}}, \"filter\": " + list + "}}", hasTag.and(TotalHitsTest::hasPrefix));
        for (int round = 0; round < 8; round++)
        {
            for (int i = 0; i < 150; i++)
            {
                int pk = random.nextInt(1200);
                // a row that is written once has all values in one place
                if (round < 5)
                    pk += 1200 * round;
                else if (random.nextInt(4) == 0)
                {
                    execute("UPDATE %s SET " + (random.nextBoolean() ? "price = " + random.nextInt(60) : "tags = tags + {'t" + random.nextInt(90) + "'}") + " WHERE pk = ?", pk);
                    continue;
                }
                if (random.nextInt(10) == 0)
                    execute("DELETE FROM %s WHERE pk = ?", pk);
                else
                    execute("INSERT INTO %s (pk, price, brand, title, tags) VALUES (?, ?, ?, ?, ?)", pk, random.nextInt(10) == 0 ? null : random.nextInt(60), "b" + random.nextInt(3),
                            WORDS[random.nextInt(WORDS.length)] + ' ' + WORDS[random.nextInt(WORDS.length)], set("t" + random.nextInt(90), "t" + random.nextInt(90)));
            }
            if (round % 3 != 2)
                flush();
            List<UntypedResultSet.Row> rows = new ArrayList<>();
            execute("SELECT * FROM %s").forEach(rows::add);
            for (Map.Entry<String, Predicate<UntypedResultSet.Row>> search : searches.entrySet())
            {
                long matches = rows.stream().filter(search.getValue()).count();
                for (String sort : SORTS)
                {
                    for (int limit : new int[]{ 7, 1000 })
                    {
                        String as = "round " + round + ' ' + search.getKey() + sort + ' ' + limit;
                        PageSize pageSize = limit == 7 ? PageSize.NONE : PageSize.inRows(100);
                        Answer first = search(cql("", search.getKey() + sort + ", \"track_total_hits\": true", " LIMIT " + limit), ConsistencyLevel.ONE, pageSize, null);
                        assertThat(first.total()).as(as).isEqualTo(matches);
                        List<List<ByteBuffer>> found = new ArrayList<>(first.rows);
                        for (Answer page = first; page.state != null; found.addAll(page.rows))
                            page = search(cql("", search.getKey() + sort + ", \"track_total_hits\": true", " LIMIT " + limit), ConsistencyLevel.ONE, pageSize, page.state);
                        assertThat(found).as(as).isEqualTo(search(cql("", search.getKey() + sort, " LIMIT " + limit)).rows);
                        assertThat(found).as(as).hasSize((int) Math.min(limit, matches));
                    }
                }
            }
        }
    }

    private void createDocuments()
    {
        createTableWithIndex();
        for (int i = 0; i < 30; i++)
            insert("k" + i, "{\"price\": " + i + ", \"title\": \"shoe\"}");
        flush();
    }

    @Test
    public void testOffsetAndFacets()
    {
        createDocuments();
        Answer last = search(cql("", "\"query\": {\"range\": {\"price\": {\"lt\": 10}}}, \"track_total_hits\": true", " LIMIT 5 OFFSET 20"));
        assertThat(last.rows).isEmpty();
        assertThat(last.total()).isEqualTo(10);

        Answer facets = search(cql("", "\"query\": {\"range\": {\"price\": {\"lt\": 10}}}, \"track_total_hits\": true", " LIMIT 5 FACET BY note"));
        assertThat(facets.total()).isEqualTo(10);
        assertThat(facets.payload).containsKey("facets");
    }

    @Test
    public void testQueryThatReadsNothing()
    {
        createDocuments();
        for (String conditions : new String[]{ "id IN () AND ", "token(id) > 5 AND token(id) < 5 AND " })
        {
            for (String sort : SORTS)
            {
                for (String end : new String[]{ "", " LIMIT 5", " LIMIT 5 OFFSET 2" })
                {
                    String query = cql(conditions, "\"query\": {\"match_all\": {}}" + sort + ", \"track_total_hits\": true", end);
                    for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.NODE_LOCAL })
                    {
                        Answer answer = search(query, consistency, PageSize.inRows(5), null);
                        assertThat(answer.rows).as(query).isEmpty();
                        assertThat(answer.total()).as(query).isZero();
                    }
                }
            }
        }
    }

    @Test
    public void testOnlyOnRequest()
    {
        createDocuments();
        assertThat(search(cql("", "\"query\": {\"match_all\": {}}, \"track_total_hits\": false", "")).payload).doesNotContainKey("total_hits");
        assertRefused(ConsistencyLevel.ONE, cql("", "\"query\": {\"match_all\": {}}, \"track_total_hits\": 100", ""), "true for the exact number");
    }

    private void assertRefused(ConsistencyLevel consistency, String query, String message)
    {
        assertThatThrownBy(() -> search(query, consistency, PageSize.NONE, null)).as(query).hasMessageContaining(message);
    }

    @Test
    public void testRefusals()
    {
        createDocuments();
        String tracked = "\"query\": {\"match_all\": {}}, \"track_total_hits\": true";
        for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ConsistencyLevel.ALL, ConsistencyLevel.SERIAL })
            assertRefused(consistency, cql("", tracked, ""), "ONE, LOCAL_ONE or NODE_LOCAL");
        assertRefused(ConsistencyLevel.ONE, cql("", tracked, "").replace("*", "count(*)"), "aggregate");
        assertRefused(ConsistencyLevel.ONE, cql("", tracked, " GROUP BY id").replace("*", "id, count(*)"), "GROUP BY");
        assertRefused(ConsistencyLevel.ONE, cql("", tracked, "").replace("*", "DISTINCT id"), "DISTINCT");
        assertRefused(ConsistencyLevel.ONE, cql("", tracked, " PER PARTITION LIMIT 1"), "PER PARTITION LIMIT");
        CQLStatement statement = QueryProcessor.getStatement(formatQuery(cql("", tracked, "")), ClientState.forInternalCalls());
        assertThatThrownBy(() -> answer(statement, ConsistencyLevel.ONE, PageSize.NONE, null, ProtocolVersion.V3)).hasMessageContaining("protocol v4");
    }

    @Test
    public void testVectorSearch()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, v vector<float, 2>)");
        createJsonIndex();
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (id, doc, v) VALUES ('a', '{}', [1, 2])");
        assertRefused(ConsistencyLevel.ONE, cql("", "\"query\": {\"match_all\": {}}, \"track_total_hits\": true", " ORDER BY v ANN OF [1, 1] LIMIT 5"), "vector search");
        assertRefused(ConsistencyLevel.ONE, cql("", "\"query\": {\"knn\": {\"v\": {\"vector\": [1, 1], \"k\": 5}}}, \"track_total_hits\": true", " LIMIT 5"), "vector search");
    }
}
