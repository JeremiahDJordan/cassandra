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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.TextModel;
import org.apache.cassandra.index.json.search.NarrowSearches;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsonPartitionsTest extends JsonPartitionsTester
{
    private static final String BY_PRICE = "{\"sort\": {\"price\": 1}}";

    private void insert(String id, String doc)
    {
        execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, doc);
    }

    private String select(String restriction, String expression)
    {
        return "SELECT id, doc, note FROM %s WHERE " + restriction + " AND expr(" + index + ", '" + expression + "')";
    }

    private List<String> ids(String query, int pageSize)
    {
        return pages(query, () -> pageSize).stream().map(row -> row.id).collect(Collectors.toList());
    }

    /**
     * Without an order the partitions are read one after the other, as in every query with an IN.
     */
    @Test
    public void testRandomPartitions()
    {
        checkRandomPartitions();
    }

    @Test
    public void testRandomSearches()
    {
        checkRandomSearches();
    }

    /**
     * More words begin so than a search in all rows has, and those of the others are more frequent.
     */
    @Test
    public void testAllWordsOfFewRows()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 300; i++)
        {
            ids.add("k" + i);
            insert("k" + i, "{\"title\": \"shoe" + (char) ('a' + i % 26) + (char) ('a' + i / 26) + "\"}");
            insert("other" + i, "{\"title\": \"shoes shoezz" + i % 9 + "\"}");
            if (i == 150)
                flush();
        }
        String query = "SELECT id, doc, note FROM %s" + in(ids) + "expr(" + index + ", '{\"query\":{\"match_bool_prefix\":{\"title\":{\"query\":\"shoe\",\"max_expansions\":5}}}}') LIMIT 500";
        assertThat(ids(query, 100)).containsExactlyInAnyOrderElementsOf(ids);
    }

    private List<Row> createRowsWithRareWords()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        List<Row> rows = new ArrayList<>();
        // more than count as few
        for (int i = 0; i < 1100; i++)
        {
            String word = i < 4 ? "zorba" : i < 8 ? "zorbb" : i < 32 ? "zorb" + (char) ('a' + i - 6) : i < 38 ? "red" : "other";
            rows.add(new Row("k" + i, "{\"title\": \"" + word + (i % 3 == 0 ? " red" : "") + " x".repeat(i % 4) + "\"}", null));
            insert("k" + i, rows.get(i).doc);
        }
        return rows;
    }

    /**
     * The rows that have only words that aren't among the best ones follow the others, also within a page.
     */
    @Test
    public void testRowsOfOtherWords()
    {
        List<Row> rows = createRowsWithRareWords();
        String ids = in(rows.stream().map(row -> row.id).collect(Collectors.toList()));
        for (int state = 0; state < 2; state++)
        {
            for (TextModel.Search search : List.of(new TextModel.Search("zorb", Map.of("title", 1.0), false, 0, 0, true, 2),
                                                   new TextModel.Search("zorbq", Map.of("title", 1.0), false, 1, 0, false, 2),
                                                   new TextModel.Search("red zorb", Map.of("title", 1.0), false, 0, 0, true, 2),
                                                   new TextModel.Search("red zorb", Map.of("title", 1.0), true, 0, 0, true, 2),
                                                   new TextModel.Search("zorbq red", Map.of("title", 1.0), true, 1, 0, false, 2)))
            {
                TextModel model = new TextModel(search, TextModel.Counts.of(search, rows), true);
                String kind = search.hasPrefix ? "match_bool_prefix" : "match";
                String options = "\"operator\":\"" + (search.isAll ? "and" : "or") + "\",\"max_expansions\":2" + (search.hasPrefix ? "" : ",\"fuzziness\":1");
                String expression = "{\"query\":{\"" + kind + "\":{\"title\":{\"query\":\"" + search.text + "\"," + options + "}}}}";
                for (String where : new String[]{ " WHERE ", ids })
                {
                    String query = "SELECT id, doc, note FROM %s" + where + "expr(" + index + ", '" + expression + "') LIMIT 100";
                    warnings.clear();
                    List<Row> found = pages(query, () -> 5000);
                    model.assertPage(search.sort(), rows, null, 100, found);
                    for (int pageSize : new int[]{ 1, 10 })
                        assertThat(pages(query, () -> pageSize)).as("%s, pages of %s", search.sort(), pageSize).isEqualTo(found);
                    assertThat(warnings).isEmpty();
                }
            }
            flush();
        }
    }

    /**
     * A client learns once that rows can be missing, and not at all as long as its pages are full.
     */
    @Test
    public void testTooManyOtherWords()
    {
        createRowsWithRareWords();
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_700_000))
        {
            for (int state = 0; state < 2; state++)
            {
                for (String words : new String[]{ "\"match_bool_prefix\":{\"title\":{\"query\":\"zorb\"", "\"match\":{\"title\":{\"query\":\"zorbq\",\"fuzziness\":1" })
                {
                    String query = "SELECT id, doc, note FROM %s WHERE expr(" + index + ", '{\"query\":{" + words + ",\"max_expansions\":2}}}}') LIMIT ";
                    int best = words.contains("zorbq") ? 5 : 8;
                    warnings.clear();
                    for (int pageSize : new int[]{ 1, best, 5000 })
                        assertThat(ids(query + best, pageSize)).hasSize(best);
                    assertThat(warnings).isEmpty();
                    for (int pageSize : new int[]{ 1, 3, best, 5000 })
                    {
                        warnings.clear();
                        assertThat(ids(query + 100, pageSize)).as("pages of %s", pageSize).hasSize(best).doesNotHaveDuplicates();
                        assertThat(warnings).as("pages of %s", pageSize).singleElement().asString()
                                            .contains("Not all words that match '" + (best == 5 ? "zorbq" : "zorb") + "' were searched, so rows can be missing");
                    }
                }
                flush();
            }
        }
    }

    private String startingWith(List<String> ids, String start)
    {
        return "SELECT id, doc, note FROM %s" + in(ids) + "expr(" + index + ", '{\"query\":{\"match_bool_prefix\":{\"title\":\"" + start + "\"}}}') LIMIT 50";
    }

    /**
     * The words of the others don't matter, also if the partitions have none that begins so.
     */
    @Test
    public void testWordsOfOtherPartitions()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 1000; i++)
            insert("k" + i, "{\"title\": \"" + (i < 5 ? "boot" + i : "shoe" + i) + "\"}");
        for (int i = 0; i < 2; i++)
        {
            assertThat(ids(startingWith(List.of("k1", "k3", "k7"), "sho"), 2)).containsExactly("k7");
            assertThat(ids(startingWith(List.of("k1", "k3", "k7"), "boo"), 1)).containsExactlyInAnyOrder("k1", "k3");
            assertThat(ids(startingWith(List.of("k1", "k3"), "sho"), 2)).isEmpty();
            assertThat(ids(startingWith(List.of("k1", "k3", "k7"), "hat"), 2)).isEmpty();
            flush();
        }
    }

    /**
     * A node that reads the few rows of the partitions finds the same as in the lists, in the same order.
     */
    @Test
    public void testRowsInPlaceOfLists()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 300; i++)
        {
            insert("k" + i, "{\"title\": \"shoe" + i % 90 + " x".repeat(i % 7) + (i % 5 == 0 ? " shop" : "") + "\", \"n\": " + i + '}');
            if (i % 5 < 2)
                ids.add("k" + i);
            if (i == 150)
                flush();
        }
        ids.add(100, "missing");
        String all = startingWith(ids, "sho");
        String some = all.replace("{\"sort\"", "{\"filter\": {\"n\": {\"$in\": " + IntStream.range(0, 100).boxed().collect(Collectors.toList()) + "}}, \"sort\"");
        try
        {
            for (String query : new String[]{ all, some })
            {
                NarrowSearches.reset();
                List<String> ofLists = ids(query, 7);
                assertThat(ofLists).hasSize(query.equals(all) ? 50 : 40).doesNotHaveDuplicates();
                NarrowSearches.readRows();
                assertThat(ids(query, 7)).isEqualTo(ofLists);
                assertThat(ids(query, 100)).isEqualTo(ofLists);
            }
        }
        finally
        {
            NarrowSearches.reset();
        }
    }

    /**
     * A row that was written is found by the next search, also if its word is new and the counts are those from before.
     */
    @Test
    public void testNewWordsWhileCountsAreKept()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 300; i++)
            insert("other" + i, "{\"title\": \"belt" + i + "\"}");
        flush();
        List<String> named = List.of("k0", "k1", "k2", "k3");
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 600_000))
        {
            assertThat(ids(startingWith(named, "be"), 100)).isEmpty();
            insert("k0", "{\"title\": \"beta\"}");
            assertThat(ids(startingWith(named, "be"), 100)).containsExactly("k0");
            flush();
            insert("k1", "{\"title\": \"best beginning\"}");
            assertThat(ids(startingWith(named, "be"), 1)).containsExactlyInAnyOrder("k0", "k1");
            insert("k0", "{\"title\": \"bench\"}");
            insert("k2", "{\"title\": \"other\"}");
            flush();
            assertThat(ids(startingWith(named, "be"), 1)).containsExactlyInAnyOrder("k0", "k1");
        }
    }

    /**
     * The words of the partitions can be after those that were looked at, so a search has all of them or fails. In few rows it finds all of them without the index.
     */
    @Test
    public void testMoreWordsThanASearchLooksAt()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        List<String> ids = new ArrayList<>();
        // more rows than those in which all words count
        for (int i = 0; i < 1001; i++)
        {
            StringBuilder title = new StringBuilder();
            for (int j = 0; j < 13; j++)
                title.append("zz").append((char) ('a' + j)).append((char) ('a' + i % 26)).append((char) ('a' + i / 26)).append("qq ");
            ids.add("k" + i);
            insert("k" + i, "{\"title\": \"" + title + "\"}");
        }
        String all = "SELECT id, doc, note FROM %s WHERE expr(" + index + ", '{\"query\":{\"match_bool_prefix\":{\"title\":\"zz\"}}}') LIMIT 10";
        String named = all.replace(" WHERE ", in(ids));
        assertThat(page(named, 100, null)).hasSize(10);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_000_000))
        {
            assertThat(page(all, 100, null)).hasSize(10);
            assertThat(page(all.replace(" WHERE ", in(ids.subList(980, 1000))), 100, null)).hasSize(10);
            assertThatThrownBy(() -> page(named, 100, null)).isInstanceOf(InvalidQueryException.class).hasMessageContaining("is too expensive.");
        }
    }

    /**
     * All words count in the few rows of a filter. If a search can't read them it is refused, as with the best words alone it would lack the row with the rare one.
     */
    @Test
    public void testFewRowsThatAreTooDear()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 40; i++)
            insert("k" + i, "{\"tenant\": \"big\", \"title\": \"shoe" + i % 4 + "\"}");
        insert("usual", "{\"tenant\": \"small\", \"title\": \"shoe1\"}");
        // to judge it takes 1.5 million steps
        insert("rare", "{\"tenant\": \"small\", \"title\": \"shoehorn" + IntStream.range(0, 5000).mapToObj(i -> " w" + i).collect(Collectors.joining()) + "\"}");
        String search = "{\"query\":{\"bool\":{\"filter\":{\"term\":{\"tenant\":\"small\"}},\"must\":{\"match_bool_prefix\":{\"title\":{\"query\":\"shoe\",\"max_expansions\":3}}}}}}";
        for (int i = 0; i < 2; i++)
        {
            for (List<String> named : Arrays.asList(null, List.of("k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7", "usual", "rare")))
            {
                String query = "SELECT id, doc, note FROM %s" + (named == null ? " WHERE " : in(named)) + "expr(" + index + ", '" + search + "') LIMIT 10";
                assertThat(ids(query, 100)).containsExactlyInAnyOrder("usual", "rare");
                try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_000_000))
                {
                    assertThatThrownBy(() -> ids(query, 100)).isInstanceOf(InvalidQueryException.class)
                                                             .hasMessageContaining("is too expensive. The filter may keep many more rows than a replica has counted, or the search took too long.");
                }
            }
            flush();
        }
    }

    @Test
    public void testPagingStates()
    {
        createTableWithIndex("{}");
        for (int i = 0; i < 10; i++)
            insert("k" + i, "{\"price\": " + i + '}');
        String query = select("id IN ('k1', 'k3', 'k5', 'k7')", BY_PRICE);
        assertThat(page(query, 2, null)).extracting(row -> row.id).containsExactly("k1", "k3");
        byte[] state = lastState;
        assertThat(page(query, 2, state)).extracting(row -> row.id).containsExactly("k5", "k7");
        // the same partitions
        assertThat(page(select("id IN ('k7', 'k1', 'k5', 'k3', 'k1')", BY_PRICE), 2, state)).extracting(row -> row.id).containsExactly("k5", "k7");
        // a page above the limit, and none
        for (int pageSize : new int[]{ 100, Integer.MAX_VALUE })
            assertThat(page(query + " LIMIT 3", pageSize, state)).extracting(row -> row.id).containsExactly("k5", "k7");
        assertThat(page(query + " LIMIT 3", 2, null)).hasSize(2);
        assertThat(page(query + " LIMIT 3", 100, lastState)).extracting(row -> row.id).containsExactly("k5");

        String all = query.replace("id IN ('k1', 'k3', 'k5', 'k7') AND ", "");
        for (String other : new String[]{ select("id IN ('k1', 'k3', 'k5')", BY_PRICE), select("id IN ('k1', 'k3', 'k5', 'k7', 'k9')", BY_PRICE), select("id = 'k1'", BY_PRICE), all })
            assertThatThrownBy(() -> page(other, 2, state)).as(other).isInstanceOf(InvalidQueryException.class).hasMessage("Invalid paging state for this ORDER BY query. It can be from another query or from before a change of the index");
        page(all, 2, null);
        byte[] ofAll = lastState;
        assertThatThrownBy(() -> page(query, 2, ofAll)).isInstanceOf(InvalidQueryException.class).hasMessage("Invalid paging state for this ORDER BY query. It can be from another query or from before a change of the index");
    }

    /**
     * The decimals 1.1 and 1.10 are equal, but are the keys of two partitions.
     */
    @Test
    public void testKeysThatAreEqualInDifferentBytes()
    {
        createTable("CREATE TABLE %s (a int, b decimal, doc text, note text, PRIMARY KEY ((a, b)))");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + '\'');
        String[] keys = { "1.1", "1.10", "1.100", "2" };
        for (int i = 0; i < keys.length; i++)
            execute("INSERT INTO %s (a, b, doc, note) VALUES (0, " + keys[i] + ", '{\"price\": " + i + "}', '" + keys[i] + "')");
        for (String expression : new String[]{ BY_PRICE, "{\"filter\": {\"price\": {\"$lt\": 3}}}" })
        {
            for (int pageSize : new int[]{ 1, 100 })
            {
                String query = select("a IN (0, 1) AND b IN (1.10, 1.1, 2)", expression).replace("id, doc, note", "note");
                List<String> notes = new ArrayList<>();
                for (com.datastax.driver.core.Row row : executeNetWithPaging(query, pageSize))
                    notes.add(row.getString(0));
                if (expression.equals(BY_PRICE))
                    assertThat(notes).containsExactly("1.1", "1.10", "2");
                else
                    assertThat(notes).containsExactlyInAnyOrder("1.1", "1.10");
            }
        }
        for (String restriction : new String[]{ "a = 0", "b = 2" })
            assertThatThrownBy(() -> executeNet(select(restriction, BY_PRICE).replace("id, doc, note", "note") + " ALLOW FILTERING")).as(restriction)
                                                                                                                                      .isInstanceOf(InvalidQueryException.class);
    }

    @Test
    public void testListsWithoutPartitionsAndTooLongOnes()
    {
        createTableWithIndex("{}");
        insert("a", "{\"price\": 1}");
        for (String expression : new String[]{ BY_PRICE, "{\"filter\": {\"price\": 1}}", "{}" })
        {
            assertThat(ids(select("id IN ()", expression), 10)).isEmpty();
            assertThat(ids(select("id = 'a'", expression), 10)).containsExactly("a");
            assertThat(ids(select("id = 'b'", expression), 10)).isEmpty();
            int warn = Guardrails.instance.getPartitionKeysInSelectWarnThreshold();
            int fail = Guardrails.instance.getPartitionKeysInSelectFailThreshold();
            try
            {
                Guardrails.instance.setPartitionKeysInSelectThreshold(-1, 3);
                assertThat(ids(select("id IN ('a', 'b', 'c', 'c')", expression), 10)).containsExactly("a");
                assertThatThrownBy(() -> ids(select("id IN ('a', 'b', 'c', 'd')", expression), 10)).isInstanceOf(InvalidQueryException.class)
                                                                                                    .hasMessageContaining("partition keys");
            }
            finally
            {
                Guardrails.instance.setPartitionKeysInSelectThreshold(warn, fail);
            }
        }
    }

    @Test
    public void testSerialReads()
    {
        createTableWithIndex("{}");
        insert("a", "{\"price\": 1}");
        for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.SERIAL, ConsistencyLevel.LOCAL_SERIAL })
        {
            SimpleStatement sorted = new SimpleStatement(formatQuery(select("id = 'a'", BY_PRICE)));
            assertThatThrownBy(() -> executeNet(sorted.setConsistencyLevel(consistency))).isInstanceOf(InvalidQueryException.class).hasMessageContaining("can't be read at " + consistency);
            SimpleStatement filtered = new SimpleStatement(formatQuery(select("id = 'a'", "{\"filter\": {\"price\": 1}}")));
            assertThat(executeNet(filtered.setConsistencyLevel(consistency)).all()).hasSize(1);
        }
    }


/**
     * A table with one row for each partition, some without a vector.
     */
    @Test
    public void testVectors()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, v vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        String index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'vector_column': 'v'}");
        execute("INSERT INTO %s (id, doc, v) VALUES ('a', '{}', [1, 0])");
        String expression = "expr(" + index + ", '{\"sort\": {\"$vector\": [1, 0]}}') LIMIT 1";
        assertThat(executeNet("SELECT id FROM %s WHERE " + expression).all()).hasSize(1);
        execute("INSERT INTO %s (id, doc, v) VALUES ('b', '{}', [0, 1])");
        execute("INSERT INTO %s (id, doc) VALUES ('c', '{}')");
        assertThat(executeNet("SELECT id FROM %s WHERE id IN ('b', 'c', 'd') AND " + expression).one().getString(0)).isEqualTo("b");
        assertThat(executeNet("SELECT id FROM %s WHERE id = 'c' AND " + expression).all()).isEmpty();
    }

    /**
     * Every SSTable is searched for a key then.
     */
    @Test
    public void testTableWithoutABloomFilter()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text) WITH bloom_filter_fp_chance = 1");
        disableCompaction();
        String index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + '\'');
        for (int sstable = 0; sstable < 5; sstable++)
        {
            for (int i = 0; i < 100; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + sstable + '_' + i, "{\"n\": " + i + '}');
            if (sstable == 2)
                execute("INSERT INTO %s (id, doc) VALUES ('wanted', '{\"n\": 7}')");
            flush();
        }
        for (String expression : new String[]{ "{\"filter\": {\"n\": {\"$gte\": 0}}}", "{\"sort\": {\"n\": 1}}" })
        {
            String query = "SELECT id FROM %s WHERE id IN ('wanted', 'missing') AND expr(" + index + ", '" + expression + "') LIMIT 10";
            assertThat(executeNet(query).all()).as(expression).extracting(row -> row.getString("id")).containsExactly("wanted");
        }
    }

    /**
     * Counts kept for one set of partitions are not reused for another set or for the whole table.
     */
    @Test
    public void testCountsKeptAreForTheSamePartitions()
    {
        for (boolean isFlushed : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
            String index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
            for (String id : new String[]{ "p0", "p2", "p3" })
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"title\": \"red\"}')", id);
            for (String id : new String[]{ "p1", "p4", "p5", "p6" })
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"title\": \"blue\"}')", id);
            if (isFlushed)
                flush();

            String sort = "expr(" + index + ", '{\"query\":{\"match\":{\"title\":\"red blue\"}}}') LIMIT 10";
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 600_000))
            {
                // p1 ("blue") is rarer than "red" in p0..p3
                List<String> blueRare = orderedIds("SELECT id FROM %s WHERE id IN ('p0', 'p1', 'p2', 'p3') AND " + sort);
                assertThat(blueRare).hasSize(4).startsWith("p1");
                // p0 ("red") is rarer than "blue" in p0, p1, p4, p5
                List<String> redRare = orderedIds("SELECT id FROM %s WHERE id IN ('p0', 'p1', 'p4', 'p5') AND " + sort);
                assertThat(redRare).hasSize(4).startsWith("p0");
                // same set as the first query in another order
                assertThat(orderedIds("SELECT id FROM %s WHERE id IN ('p1', 'p0', 'p2', 'p3') AND " + sort)).hasSize(4).startsWith("p1");
                // whole table has 3 "red" and 4 "blue", so "red" ranks first
                List<String> whole = orderedIds("SELECT id FROM %s WHERE " + sort);
                assertThat(whole).hasSize(7);
                assertThat(whole.subList(0, 3)).containsExactlyInAnyOrder("p0", "p2", "p3");
                // named partitions after whole table still use their own counts
                assertThat(orderedIds("SELECT id FROM %s WHERE id IN ('p0', 'p1', 'p2', 'p3') AND " + sort)).hasSize(4).startsWith("p1");
            }
        }
    }

    private List<String> orderedIds(String query)
    {
        return executeNet(query).all().stream().map(row -> row.getString("id")).collect(Collectors.toList());
    }
}
