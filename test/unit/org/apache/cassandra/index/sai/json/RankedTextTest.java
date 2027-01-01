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
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.WriteFailureException;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.memtable.AbstractShardedMemtable;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.TextModel;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;
import org.apache.cassandra.index.json.text.FilterCache;
import org.apache.cassandra.index.json.text.MemoryText;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.SegmentWriter;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Searches for words among more documents than fit in a block of rows, ranked and as a filter, from the memtable, sstables, after compactions and a start. The expected results
 * come from a scan of the documents that has its own idea of words and scores.
 */
public class RankedTextTest extends JsonSAITester
{
    private static final int KINDS = 400;
    private static final int GROUPS = 10;
    /** The most rows that a ranked search gives. */
    private static final int LIMIT = 1000;

    private static final int[] PAGE_SIZES = { 48, 333, 5000 };

    private String index;

    private static WithProperties withoutStatistics;

    /** The scan has the counts of the moment. */
    @BeforeClass
    public static void forgetStatistics()
    {
        withoutStatistics = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0);
    }

    @AfterClass
    public static void keepStatistics()
    {
        withoutStatistics.close();
    }

    @After
    public void chooseAsUsual()
    {
        ConditionChoice.readsWithoutIndex = -1;
    }

    List<String> ids(String expression, int pageSize)
    {
        List<String> ids = new ArrayList<>();
        // a % is one of a format otherwise
        for (UntypedResultSet.Row row : searchRows("SELECT id FROM %s WHERE expr(" + index + ", '" + expression.replace("%", "%%") + "')" + (expression.contains("$search") ? " LIMIT " + LIMIT : ""), pageSize))
            ids.add(row.getString("id"));
        return ids;
    }

    static String search(String filter, String query, String paths, String criteria)
    {
        return "{\"filter\": " + filter + ", \"sort\": {\"$search\": {\"query\": \"" + query + "\", \"path\": " + paths + ", \"matchCriteria\": \"" + criteria + "\"}}}";
    }

    private static final class Document
    {
        private final String id;
        private final String[] title;
        private final String[] body;
        private final int kind;

        private Document(String id, String[] title, String[] body, int kind)
        {
            this.id = id;
            this.title = title;
            this.body = body;
            this.kind = kind;
        }

        private String json()
        {
            // the body is an array, and its elements are one text
            return "{\"title\": \"" + String.join(" ", title) + "\", \"body\": [\"" + String.join("\", \"", body) + "\"], \"kind\": " + kind + ", \"group\": " + group() + '}';
        }

        private int group()
        {
            return kind % GROUPS;
        }

        private boolean has(String word, boolean inTitle)
        {
            return Arrays.asList(inTitle ? title : body).contains(word);
        }

        private boolean has(String word)
        {
            return has(word, true) || has(word, false);
        }
    }

    /**
     * The scores that a table without an index would give.
     */
    private static final class Scan
    {
        private final String[] words;
        private final double[] idfsInTitles;
        private final double[] idfsInBodies;
        private final double titleWeight;
        private final double shareOfOther;
        private final double averageTitle;
        private final double averageBody;

        /**
         * @param isCrossFields whether a word has the largest count for both paths
         * @param shareOfOther what counts of the path that isn't the best one for a word
         */
        private Scan(Collection<Document> documents, String[] words, double titleWeight, boolean isCrossFields, double shareOfOther)
        {
            this.words = words;
            this.titleWeight = titleWeight;
            this.shareOfOther = shareOfOther;
            averageTitle = average(documents, document -> document.title);
            averageBody = average(documents, document -> document.body);
            double titles = documents.stream().filter(document -> !document.title[0].isEmpty()).count();
            double bodies = documents.stream().filter(document -> !document.body[0].isEmpty()).count();
            idfsInTitles = new double[words.length];
            idfsInBodies = new double[words.length];
            for (int i = 0; i < words.length; i++)
            {
                String word = words[i];
                double inTitles = documents.stream().filter(document -> document.has(word, true)).count();
                double inBodies = documents.stream().filter(document -> document.has(word, false)).count();
                double ofBoth = idf(Math.max(titles, bodies), Math.max(inTitles, inBodies));
                idfsInTitles[i] = isCrossFields ? ofBoth : idf(titles, inTitles);
                idfsInBodies[i] = isCrossFields ? ofBoth : idf(bodies, inBodies);
            }
        }

        private static double idf(double all, double with)
        {
            return Math.max(0.001, Math.log(1 + (all - with + 0.5) / (with + 0.5)));
        }

        private static double average(Collection<Document> documents, Function<Document, String[]> text)
        {
            return documents.stream().map(text).filter(words -> !words[0].isEmpty()).mapToInt(words -> words.length).average().orElse(1);
        }

        /**
         * No text has more than 40 words, up to which a length is exact.
         */
        private static double tf(String[] text, String word, double average)
        {
            double frequency = Arrays.stream(text).filter(word::equals).count();
            return frequency / (frequency + 1.2 * (0.25 + 0.75 * text.length / average));
        }

        private double phrase(String[] text, double[] idfs, double average, int slop)
        {
            double frequency = 0;
            // Scan the two words side by side with the second one place ahead. At a tie Lucene takes the
            // word it was following first, leaving the other available for an overlapping match.
            boolean lastWasFirst = !words[1].equals(text[0]);
            for (int i = 0; i + 1 < text.length; i++)
            {
                boolean first = words[0].equals(text[i]);
                boolean second = words[1].equals(text[i + 1]);
                if (first && second)
                {
                    frequency++;
                    lastWasFirst = !lastWasFirst;
                }
                else if (first || second)
                    lastWasFirst = first;
                if (slop == 1 && first && lastWasFirst && !words[0].equals(text[i + 1]) && i + 2 < text.length && words[1].equals(text[i + 2]))
                    frequency += 0.5;
            }
            return (idfs[0] + idfs[1]) * frequency / (frequency + 1.2 * (0.25 + 0.75 * text.length / average));
        }

        private double phrase(Document document, int slop)
        {
            return Math.max(titleWeight * phrase(document.title, idfsInTitles, averageTitle, slop),
                            phrase(document.body, idfsInBodies, averageBody, slop));
        }

        private double score(Document document)
        {
            double score = 0;
            for (int i = 0; i < words.length; i++)
            {
                double inTitle = idfsInTitles[i] * titleWeight * tf(document.title, words[i], averageTitle);
                double inBody = idfsInBodies[i] * tf(document.body, words[i], averageBody);
                score += Math.max(inTitle, inBody) + shareOfOther * Math.min(inTitle, inBody);
            }
            return score;
        }
    }

    private static long token(String id)
    {
        return (long) Murmur3Partitioner.instance.getToken(UTF8Type.instance.decompose(id)).getTokenValue();
    }

    @Test
    public void testRandomRankedPhrases() throws Throwable
    {
        Random random = new Random(27);
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        Map<String, Document> documents = new TreeMap<>();
        List<String> vocabulary = List.of("river", "walk", "blue", "park", "tree");
        for (int i = 0; i < 900; i++)
        {
            String id = "d" + i;
            String[] title = random.ints(1 + random.nextInt(8), 0, 4).mapToObj(vocabulary::get).toArray(String[]::new);
            String[] body = random.ints(1 + random.nextInt(30), 0, 5).mapToObj(vocabulary::get).toArray(String[]::new);
            Document doc = new Document(id, title, body, random.nextInt(5));
            documents.put(id, doc);
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, "{\"title\": \"" + String.join(" ", title) + "\", \"body\": \"" + String.join(" ", body) + "\", \"kind\": " + doc.kind + '}');
            if (i == 299 || i == 599)
                flush();
        }
        beforeAndAfterFlush(() -> {
            for (String query : List.of("river walk", "river river"))
            {
                Scan scan = new Scan(documents.values(), query.split(" "), 1.5, false, 0);
                for (int slop : new int[]{ 0, 1 })
                {
                    String expression = "{\"filter\":{\"kind\":{\"$lt\":4}},\"sort\":{\"$search\":{\"phrase\":\"" + query +
                                        "\",\"slop\":" + slop + ",\"path\":{\"title\":1.5,\"body\":1}}}}";
                    String where = " FROM %s WHERE expr(" + index + ", ?)";
                    List<Double> expected = documents.values().stream().filter(doc -> doc.kind < 4).map(doc -> scan.phrase(doc, slop))
                                                     .filter(score -> score > 0).sorted(Comparator.reverseOrder()).collect(Collectors.toList());
                    assertRows(executeSearch("SELECT count(*)" + where, expression), row((long) expected.size()));
                    Set<String> found = new HashSet<>();
                    int limit = 100;
                    for (UntypedResultSet.Row row : searchRows("SELECT id, score()" + where + " LIMIT " + limit, 11, expression))
                    {
                        String id = row.getString("id");
                        Document doc = documents.get(id);
                        assertThat(doc.kind).isLessThan(4);
                        double score = scan.phrase(doc, slop);
                        assertThat(Math.abs(score - expected.get(found.size()))).as(expression).isLessThan(1e-5);
                        assertThat(Math.abs(score - row.getFloat("score()"))).as(id).isLessThan(1e-5);
                        assertThat(found.add(id)).as(id).isTrue();
                    }
                    assertThat(found).hasSize(Math.min(limit, expected.size()));
                }
            }
        });
    }

    /**
     * The filters keep from a few rows to all, so that some are given to the search for words as a list and others test its rows.
     */
    @Test
    public void testRandomSearches() throws Exception
    {
        Random random = new Random(11);
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        Map<String, Document> documents = new TreeMap<>();
        for (int place = 0; place < 4; place++)
        {
            writeRandomDocuments(random, documents);
            if (place > 0)
                flush();
            if (place == 3)
                compact();
            for (int i = 0; i < 40; i++)
                assertRandomSearch(random, documents, place == 3);
        }

        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Index stopped = table.indexManager.getIndexByName(index);
        table.indexManager.unloadAllIndexes();
        stopped.unregister(table.indexManager);
        Index started = new JsonIndex(table, stopped.getIndexMetadata());
        started.register(table.indexManager);
        table.indexManager.buildIndex(started).get();
        for (int i = 0; i < 25; i++)
            assertRandomSearch(random, documents, true);
    }

    private void writeRandomDocuments(Random random, Map<String, Document> documents)
    {
        // more after a compaction than a set of rows has as a list
        for (int i = 0; i < 3000; i++)
        {
            String id = "d" + random.nextInt(10_000);
            if (random.nextInt(8) == 0)
            {
                execute(random.nextBoolean() ? "DELETE FROM %s WHERE id = ?" : "DELETE doc FROM %s WHERE id = ?", id);
                documents.remove(id);
                continue;
            }
            Document document = new Document(id, words(random, 6), words(random, 40), random.nextInt(KINDS));
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, document.json());
            documents.put(id, document);
        }
    }

    /**
     * Some words are in nearly all documents, some in few.
     */
    private static String word(Random random)
    {
        return "w" + (int) Math.exp(random.nextDouble() * 6);
    }

    private static String[] words(Random random, int limit)
    {
        String[] words = new String[Math.max(1, random.nextInt(limit + 1))];
        for (int i = 0; i < words.length; i++)
            words[i] = word(random);
        return random.nextInt(6) == 0 ? new String[]{ "" } : words;
    }

    /**
     * @param isCompacted whether the index has no other documents, so that a scan knows the counts that the scores depend on
     */
    private void assertRandomSearch(Random random, Map<String, Document> documents, boolean isCompacted)
    {
        String[] words = random.ints(1 + random.nextInt(4), 0, 1).mapToObj(i -> word(random)).distinct().toArray(String[]::new);
        boolean isAll = random.nextBoolean();
        int kinds = random.nextInt(3) == 0 ? KINDS : 1 + random.nextInt(random.nextBoolean() ? 2 : KINDS / 2);
        String title = random.nextBoolean() ? "3" : "0.5";
        // the rows of one list, of several or all
        int groups = random.nextBoolean() ? GROUPS : 1 + random.nextInt(3);
        String ofGroups = groups == GROUPS ? "" : "\"group\": {\"$in\": " + Arrays.toString(IntStream.range(0, groups).toArray()) + '}';
        String ofKinds = kinds == KINDS ? "" : "\"kind\": {\"$lt\": " + kinds + '}';
        String filter = '{' + ofKinds + (ofKinds.isEmpty() || ofGroups.isEmpty() ? "" : ", ") + ofGroups + '}';
        Predicate<Document> matches = document -> document.kind < kinds && document.group() < groups && (isAll ? Arrays.stream(words).allMatch(document::has) : Arrays.stream(words).anyMatch(document::has));
        Set<String> expected = documents.values().stream().filter(matches).map(document -> document.id).collect(Collectors.toSet());

        String query = String.join(" ", words);
        String criteria = isAll ? "all" : "any";
        boolean isCrossFields = kinds % 3 == 0;
        double tieBreaker = kinds % 3 == 1 ? 0.3 : 0;
        String expression = search(filter, query, "{\"title\": " + title + ", \"body\": 1}", criteria + "\", \"tie_breaker\": " + tieBreaker + ", \"type\": \"" + (isCrossFields ? "cross_fields" : "best_fields_per_word"));
        List<String> found = ids(expression, PAGE_SIZES[random.nextInt(PAGE_SIZES.length)]);
        assertThat(found).as(expression).doesNotHaveDuplicates();
        if (expected.size() <= LIMIT)
            assertThat(new HashSet<>(found)).as(expression).isEqualTo(expected);
        else
            assertThat(found).as(expression).hasSize(LIMIT).allMatch(expected::contains);

        String match = "{\"title, body\": {\"$match\": {\"query\": \"" + query + "\", \"matchCriteria\": \"" + criteria + "\"}}, \"kind\": {\"$lt\": " + kinds + '}' + (ofGroups.isEmpty() ? "" : ", " + ofGroups) + '}';
        List<String> matching = ids("{\"filter\": " + match + '}', 100);
        assertThat(matching).as(match).doesNotHaveDuplicates();
        assertThat(new HashSet<>(matching)).as(match).isEqualTo(expected);

        if (!isCompacted)
            return;
        Scan scan = new Scan(documents.values(), words, Double.parseDouble(title), isCrossFields, tieBreaker);
        double last = found.size() < LIMIT ? 0 : scan.score(documents.get(found.get(LIMIT - 1)));
        for (String id : expected)
        {
            if (found.size() == LIMIT && !found.contains(id))
                assertThat(scan.score(documents.get(id))).as(expression + ", without " + id).isLessThan(last + 1e-5);
        }
        for (int i = 1; i < found.size(); i++)
        {
            Document before = documents.get(found.get(i - 1));
            Document after = documents.get(found.get(i));
            double difference = scan.score(before) - scan.score(after);
            assertThat(difference).as("%s: %s before %s", expression, before.json(), after.json()).isGreaterThan(-1e-5);
            if (Math.abs(difference) < 1e-12)
                assertThat(token(before.id)).as(expression).isLessThan(token(after.id));
        }
    }

    /**
     * @return the words of three sstables, most of them in one document
     */
    List<String> writeManyWords()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        Random random = new Random(1);
        List<String> words = new ArrayList<>();
        for (int i = 0; i < 6000; i++)
        {
            StringBuilder body = new StringBuilder();
            for (int j = 0; j < 10; j++)
            {
                // of four letters or digits
                words.add(Integer.toString(36 * 36 * 36 + random.nextInt(35 * 36 * 36 * 36), 36));
                body.append(words.get(words.size() - 1)).append(' ');
            }
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"shoe" + Integer.toString(i % 5000, 26) + "\", \"body\": \"" + body + "w" + i % 700 + "\"}");
            if (i % 2000 == 1999)
                flush();
        }
        return words;
    }

    /**
     * A search waits for the parts of the files that aren't in the cache, whichever file they are of.
     */
    @Test
    public void testSearchesWithAnEmptyCache() throws Exception
    {
        writeManyWords();
        String prefix = "{\"sort\": {\"$search\": {\"prefix\": true, \"query\": \"";
        List<String> expressions = new ArrayList<>(List.of(search("{}", "w5 w77", "\"body\"", "any"), search("{}", "shoe1a", "[\"title\", \"body\"]", "any")));
        for (String start : new String[]{ "sh", "sho", "k3", "ab", "zz", "w12" })
            expressions.add(prefix + start + "\", \"path\": [\"title\", \"body\"]}}}");
        List<List<String>> expected = new ArrayList<>();
        for (String expression : expressions)
            expected.add(ids(expression, 5000));
        assertThat(expected).noneMatch(List::isEmpty);

        ExecutorService threads = Executors.newFixedThreadPool(expressions.size());
        try
        {
            for (int round = 0; round < 10; round++)
            {
                ChunkCache.instance.clear();
                List<Future<List<String>>> found = new ArrayList<>();
                for (String expression : expressions)
                    found.add(threads.submit(() -> ids(expression, 5000)));
                for (int i = 0; i < expressions.size(); i++)
                    assertThat(found.get(i).get()).as(expressions.get(i)).isEqualTo(expected.get(i));
            }
        }
        finally
        {
            threads.shutdown();
        }
    }

    /**
     * The filter keeps few rows, so all words with the prefix count and not only the best ones. Each row has all values of the list.
     */
    @Test
    public void testPrefixBesideAListWithSeveralValuesOfEachRow()
    {
        String groups = "[" + IntStream.range(0, 20).mapToObj(String::valueOf).collect(Collectors.joining(", ")) + "]";
        String search = "{\"filter\": {\"groups\": {\"$in\": " + groups + "}}, \"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}";
        for (int sstables : new int[]{ 0, 1, 3 })
        {
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
            for (int part = 0; part < 3; part++)
            {
                for (int i = part; i < 600; i += 3)
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"groups\": " + groups + ", \"title\": \"zor" + (char) ('a' + i % 20) + "\"}");
                // so that there are more documents than the groups have entries
                for (int i = part; i < 12_500; i += 3)
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "other" + i, "{\"title\": \"zora\"}");
                if (sstables == 3 || sstables == 1 && part == 2)
                    flush();
            }
            assertThat(ids(search, 5000)).as("%d sstables", sstables).hasSize(600);
        }
    }

    /**
     * The tenant has few rows in each SSTable, so few that a search would read them rather than look up all groups, but too many together.
     */
    @Test
    public void testPrefixBesideATenantAndManyGroups()
    {
        createTitles();
        for (int i = 0; i < 3000; i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"tenant\": \"t\", \"groups\": [" + (i % 10 == 0 ? i % 500 : 1000 + i) + "], \"title\": \"zor" + (char) ('a' + i / 10 % 20) + "\"}");
            if (i % 50 == 49)
                flush();
        }
        String groups = "{\"groups\": {\"$in\": [" + IntStream.range(0, 500).mapToObj(String::valueOf).collect(Collectors.joining(", ")) + "]}}";
        String[] filters = { "{\"$and\": [{\"tenant\": \"t\"}, " + groups + "]}",
                             "{\"$or\": [{\"$and\": [{\"tenant\": \"t\"}, " + groups + "]}, {\"tenant\": \"other\"}]}" };
        for (String filter : filters)
            assertThat(ids("{\"filter\": " + filter + ", \"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}", 5000)).as(filter).hasSize(300);
    }

    /**
     * No row matches both conditions of the group, so nothing is found in any batch.
     */
    @Test
    public void testLimitOfStepsOfAGroupWithoutRows()
    {
        createTitles();
        for (int i = 0; i < 20_000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "d" + i, "{\"title\": \"red\", \"half\": " + i % 2 + ", \"other\": " + (i + 1) % 2 + '}');
        flush();
        String both = "{\"$and\": [{\"half\": 1}, {\"other\": 1}]}";
        for (String filter : new String[]{ both, "{\"$or\": [" + both + ", {\"n\": 1}]}" })
        {
            String expression = "{\"filter\": " + filter + '}';
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 20_000))
            {
                assertThatThrownBy(() -> executeNetWithPaging("SELECT id FROM %s WHERE expr(" + index + ", ?)", 10, expression)).as(filter).isInstanceOf(InvalidQueryException.class).hasMessageContaining("is too expensive.");
            }
            assertThat(ids(expression, 10)).isEmpty();
        }
    }

    /**
     * The rows with words within a group are read further than the search asks for, and can't be read again.
     */
    @Test
    public void testWordsOfAGroupWithinAnOr()
    {
        createTitles();
        Random random = new Random(11);
        String[] words = { "red", "blue", "green", "shoe" };
        Map<String, String> titles = new TreeMap<>();
        Map<String, Integer> kinds = new TreeMap<>();
        for (int i = 0; i < 6000; i++)
        {
            String title = Arrays.stream(words).filter(word -> random.nextInt(3) == 0).collect(Collectors.joining(" "));
            titles.put("k" + i, title);
            kinds.put("k" + i, random.nextInt(40));
            writeTitle("k" + i, title, kinds.get("k" + i));
            if (i % 2500 == 2499)
                flush();
        }
        for (int i = 0; i < 40; i++)
        {
            String word = words[random.nextInt(2)];
            int from = random.nextInt(40);
            int other = random.nextInt(40);
            String filter = "{\"$or\": [{\"$and\": [{\"title\": {\"$match\": \"" + word + "\"}}, {\"kind\": {\"$gte\": " + from + "}}]}, {\"kind\": " + other + "}]}";
            Predicate<String> isKept = id -> titles.get(id).contains(word) && kinds.get(id) >= from || kinds.get(id) == other;
            Set<String> expected = kinds.keySet().stream().filter(isKept).collect(Collectors.toSet());
            assertThat(ids("{\"filter\": " + filter + '}', 48)).as(filter).doesNotHaveDuplicates().containsExactlyInAnyOrderElementsOf(expected);
            Set<String> expectedShoes = expected.stream().filter(id -> titles.get(id).contains("shoe") && kinds.get(id) < 8).collect(Collectors.toSet());
            String few = "{\"$and\": [" + filter + ", {\"kind\": {\"$lt\": 8}}]}";
            assertThat(ids(search(few, "shoe", "\"title\"", "any"), 48)).as(few).doesNotHaveDuplicates().containsExactlyInAnyOrderElementsOf(expectedShoes);
        }
    }

    /**
     * Each writer looks for its own words as soon as they are acknowledged, while others write and flush.
     */
    @Test
    public void testFoundWhenAcknowledged() throws Exception
    {
        createTitles();
        // a session isn't made by several threads
        sessionNet();
        AtomicBoolean isOver = new AtomicBoolean();
        ExecutorService threads = Executors.newFixedThreadPool(9);
        try
        {
            List<Future<?>> results = new ArrayList<>();
            for (int i = 0; i < 8; i++)
            {
                int writer = i;
                results.add(threads.submit(() -> {
                    for (int n = 0; n <= 20 || !isOver.get(); n++)
                    {
                        String id = "w" + writer + '-' + n % 20;
                        String word = "own" + writer + 'x' + n;
                        String filter = "{\"kind\": " + writer + '}';
                        executeNet("INSERT INTO %s (id, doc) VALUES (?, ?)", id, "{\"title\": \"common " + word + "\", \"kind\": " + writer + '}');
                        assertThat(ids(search("{}", word, "\"title\"", "any"), 10)).containsExactly(id);
                        assertThat(ids(search(filter, "common " + word, "\"title\"", "all"), 10)).containsExactly(id);
                        assertThat(ids(search(filter, "common", "\"title\"", "any"), 100)).hasSize(Math.min(n + 1, 20)).contains(id);
                        assertThat(ids("{\"filter\": {\"title\": {\"$match\": \"" + word + "\"}}}", 10)).containsExactly(id);
                        // the document that this one has replaced
                        if (n >= 20)
                            assertThat(ids(search("{}", "own" + writer + 'x' + (n - 20), "\"title\"", "any"), 10)).isEmpty();
                    }
                }));
            }
            results.add(threads.submit(() -> {
                for (int n = 1; n <= 8 || !isOver.get(); n++)
                {
                    Uninterruptibles.sleepUninterruptibly(50, TimeUnit.MILLISECONDS);
                    if (n % 8 == 0)
                        flush();
                }
            }));
            Uninterruptibles.sleepUninterruptibly(1500, TimeUnit.MILLISECONDS);
            isOver.set(true);
            for (Future<?> result : results)
                result.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            isOver.set(true);
            threads.shutdown();
            assertThat(threads.awaitTermination(1, TimeUnit.MINUTES)).isTrue();
        }
    }

    /**
     * Rows with the same score are in the order of their tokens and keys, wherever they are.
     */
    @Test
    public void testManyEqualScores() throws Throwable
    {
        createTitles();
        Map<String, Integer> lengths = new TreeMap<>();
        for (int part = 0; part < 4; part++)
        {
            // some rows of the parts before are written again, with another score or the same one
            for (int i = 100 * part; i < 100 * part + 300; i++)
            {
                int length = 1 + (i + part) % 7 / 3;
                writeTitle("k" + i, "red" + " shoe".repeat(length - 1), 1);
                lengths.put("k" + i, length);
            }
            if (part < 3)
                flush();
        }
        List<String> expected = new ArrayList<>(lengths.keySet());
        expected.sort(Comparator.<String>comparingInt(lengths::get).thenComparingLong(RankedTextTest::token));
        for (int pageSize : new int[]{ 1, 3, 25, 5000 })
            assertThat(ids(search("{}", "red", "\"title\"", "any"), pageSize)).as("pages of %d", pageSize).isEqualTo(expected);
    }

    /**
     * A page of ten needs the keys of ten hits and of the next one of each sstable, though hundreds have the same score.
     */
    @Test
    public void testKeysOfHitsThatAreNotReturned() throws Throwable
    {
        createTitles();
        for (int i = 0; i < 9000; i++)
        {
            writeTitle("k" + i, "red", 1);
            if (i % 3000 == 2999)
                flush();
        }
        Injections.Counter keys = Injections.newCounter("keys_of_rows")
                                            .add(InvokePointBuilder.newInvokePoint().onClass("org.apache.cassandra.index.sai.disk.json.RowKeysReader$Cursor").onMethod("key", "int"))
                                            .build();
        Injections.inject(keys);
        List<String> found = new ArrayList<>();
        for (UntypedResultSet.Row row : executeSearch("SELECT id FROM %s WHERE expr(" + index + ", '" + search("{}", "red", "\"title\"", "any") + "') LIMIT 10"))
            found.add(row.getString("id"));
        assertThat(found).hasSize(10);
        assertThat(keys.get()).isBetween(10L, 20L);
    }

    /** Of the words in memory, for the injections. */
    private static volatile long nearlyFullAt = Long.MAX_VALUE;
    private static volatile long fullAt = Long.MAX_VALUE;

    public static boolean isNearlyFull(long usedBytes)
    {
        return usedBytes > nearlyFullAt;
    }

    public static boolean isFull(long usedBytes)
    {
        // a flush that reads the documents again can begin before the write has failed
        return usedBytes > fullAt && !Thread.currentThread().getName().contains("MemtableFlushWriter");
    }

    private static ActionBuilder.ConditionsBuilder when(String method)
    {
        return ActionBuilder.newActionBuilder().conditions().when(Expression.expr(RankedTextTest.class.getName()).method(method).args("$0.usedBytes()"));
    }

    private static Injections.Counter limitSpaceOfWords() throws Throwable
    {
        Injections.Counter flushes = Injections.newCounter("flushes_of_full_words")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(ColumnFamilyStore.class).onMethod("signalFlushRequired"))
                                               .withLastActionBuilder(action -> action.conditions().when("$2.name().equals(\"INDEX_MEMTABLE_LIMIT\")"))
                                               .build();
        Injections.inject(flushes,
                          // else each part has the words of some rows only, the fewer the more cores there are
                          Injections.newCustom("one_part")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(MemoryText.class).onMethod("partCount"))
                                    .add(ActionBuilder.newActionBuilder().actions().doReturn(1))
                                    .build(),
                          Injections.newCustom("words_nearly_full")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(MemoryText.class).onMethod("isNearlyFull"))
                                    .add(when("isNearlyFull").actions().doReturn(true))
                                    .build(),
                          Injections.newCustom("words_full")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(MemoryText.class).onMethod("checkSpace"))
                                    .add(when("isFull").actions().doThrow(IllegalStateException.class, Expression.quote("No space")))
                                    .build());
        return flushes;
    }

    private void createTitles(String memtable)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        // sharded memtables need storage compatibility with Cassandra 5.0
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        try
        {
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text) WITH memtable = '" + memtable + "' AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    private void writeTitleNet(int id, String title)
    {
        executeNet("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + id, "{\"title\": \"common " + title + "\", \"kind\": " + id % 10 + '}');
    }

    private void assertTitles(int count)
    {
        List<String> all = IntStream.range(0, count).mapToObj(i -> "k" + i).collect(Collectors.toList());
        assertThat(ids(search("{}", "common", "\"title\"", "any"), 5000)).containsExactlyInAnyOrderElementsOf(all);
        assertThat(ids("{\"filter\": {\"title\": {\"$match\": \"common\"}, \"kind\": {\"$gte\": 0}}}", 5000)).containsExactlyInAnyOrderElementsOf(all);
    }

    /**
     * The words of all rows need several times the space of a memtable.
     */
    @Test
    public void testFlushBeforeWordsHaveNoSpace() throws Throwable
    {
        Injections.Counter flushes = limitSpaceOfWords();
        try
        {
            for (String memtable : new String[]{ "skiplist", "skiplist_sharded", "trie" })
            {
                createTitles(memtable);
                nearlyFullAt = 150_000;
                fullAt = 200_000;
                flushes.reset();
                for (int i = 0; i < 900; i++)
                {
                    int row = i;
                    writeTitleNet(i, IntStream.range(0, 20).mapToObj(word -> "w" + row + 'x' + word).collect(Collectors.joining(" ")));
                }
                assertTitles(900);
                int asked = (int) flushes.get();
                assertThat(asked).as(memtable).isGreaterThan(2);
                waitForAssert(() -> assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(asked));
                assertTitles(900);
            }
        }
        finally
        {
            nearlyFullAt = fullAt = Long.MAX_VALUE;
        }
    }

    /**
     * The table has a document whose words had no space, though its write has failed.
     */
    @Test
    public void testFlushAfterADocumentHadNoSpace() throws Throwable
    {
        Injections.Counter flushes = limitSpaceOfWords();
        for (String memtable : new String[]{ "skiplist", "skiplist_sharded", "trie" })
        {
            createTitles(memtable);
            flushes.reset();
            for (int i = 0; i < 100; i++)
                writeTitleNet(i, "red");
            fullAt = 0;
            try
            {
                assertThatThrownBy(() -> writeTitleNet(100, "blue")).isInstanceOf(WriteFailureException.class);
            }
            finally
            {
                fullAt = Long.MAX_VALUE;
            }
            assertThat(flushes.get()).as(memtable).isEqualTo(1);
            waitForAssert(() -> assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1));
            assertTitles(101);
            assertThat(ids(search("{\"kind\": 0}", "blue", "\"title\"", "any"), 10)).containsExactly("k100");
        }
    }

    /**
     * The rows of the memtable that is flushed are deleted in the next one.
     */
    @Test
    public void testPrefixBesideRowsDeletedDuringAFlush() throws Throwable
    {
        createTitles();
        for (int i = 0; i < 1900; i++)
            writeTitle("k" + i, "zor" + (char) ('a' + i % 20), 1);
        Injections.Hold hold = Injections.newHold("hold_flush")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(SegmentWriter.class).onMethod("finish"))
                                         .build();
        Injections.inject(hold);
        Future<?> flush = CompletableFuture.runAsync(this::flush);
        try
        {
            hold.awaitHeld();
            for (int i = 0; i < 1500; i++)
                execute("DELETE FROM %s WHERE id = ?", "k" + i);
            assertThat(ids("{\"filter\": {\"kind\": 1}, \"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}", 5000)).hasSize(400);
        }
        finally
        {
            hold.release();
            flush.get(1, TimeUnit.MINUTES);
        }
    }

    /**
     * The rows that are left are few, and those that were deleted don't count.
     */
    @Test
    public void testPrefixBesideDeletedRows()
    {
        createTitles();
        for (int i = 0; i < 1900; i++)
            writeTitle("k" + i, "zor" + (char) ('a' + i % 20), 1);
        flush();
        for (int i = 0; i < 1500; i++)
            execute("DELETE FROM %s WHERE id = ?", "k" + i);
        for (int i = 0; i < 2; i++)
        {
            assertThat(ids("{\"filter\": {\"kind\": 1}, \"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}", 5000)).hasSize(400);
            flush();
        }
    }

    /**
     * A search for frequent words ends with an error after its steps, and others go on.
     */
    @Test
    public void testLimitOfSteps()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        for (int i = 0; i < 20_000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "d" + i, "{\"title\": \"every row" + i + "\", \"body\": \"this is in every document\", \"half\": " + i % 2 + '}');
        String[] dear = { search("{}", "every document this", "{\"title\": 1, \"body\": 1}", "all"),
                          search("{\"half\": {\"$gt\": 1}, \"$not\": {\"none\": 1}}", "every document this", "\"body\"", "all"),
                          "{\"filter\": {\"title, body\": {\"$match\": \"every row19999\"}}}" };
        String cheap = search("{}", "row19999", "\"title\"", "all");
        for (int i = 0; i < 2; i++)
        {
            // each part of the words of the memtable and each segment is asked for each word
            int sources = i == 0 ? MemoryText.partCount(AbstractShardedMemtable.getDefaultShardCount()) : 1;
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 12_000 + 3 * SearchSteps.LOOKUP * sources))
            {
                String select = "SELECT id FROM %s WHERE expr(" + index + ", '{}') ORDER BY (doc.title, doc.body) BM25 OF 'every document this' LIMIT " + LIMIT;
                assertThatThrownBy(() -> executeNetWithPaging(select, 10)).isInstanceOf(InvalidQueryException.class).hasMessageContaining("is too expensive.");
                assertThat(ids(cheap, 10)).containsExactly("d19999");
            }
            assertThat(ids(dear[0], 100)).hasSize(LIMIT);
            assertThat(ids(dear[1], 100)).isEmpty();
            assertThat(ids(dear[2], 100)).containsExactly("d19999");
            flush();
        }
    }

    /**
     * The rows that a filter reads in a memtable count for a page by score and for one in an order, and for the latter also those on the disk.
     */
    @Test
    public void testLimitOfStepsOfAFilter()
    {
        createTitles();
        for (int i = 0; i < 20_000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "d" + i, "{\"title\": \"row" + i + "\", \"n\": " + i + ", \"groups\": [0, 1, 2, 3, 4]}");
        String all = "{\"groups\": {\"$in\": [0, 1, 2, 3, 4]}}";
        String none = "{\"groups\": {\"$nin\": [0, 1, 2, 3, 4]}}";
        String[] dear = { search(all, "row7", "\"title\"", "all"), search(none, "row7", "\"title\"", "all"), "{\"filter\": " + none + ", \"sort\": {\"n\": -1}}" };
        String[] cheap = { search("{}", "row7", "\"title\"", "all"), "{\"filter\": {\"n\": 7}, \"sort\": {\"n\": -1}}" };
        // each filter reads 100,000 entries
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 90_000))
        {
            String select = "SELECT id FROM %s WHERE expr(" + index + ", ?)";
            for (String filter : new String[]{ all, none })
                assertThatThrownBy(() -> executeNetWithPaging(select + " ORDER BY doc.title BM25 OF 'row7' LIMIT " + LIMIT, 10, "{\"filter\":" + filter + '}'))
                .as(filter).isInstanceOf(InvalidQueryException.class).hasMessageContaining("is too expensive.");
            assertThatThrownBy(() -> executeNetWithPaging(select, 10, dear[2])).isInstanceOf(InvalidQueryException.class).hasMessageContaining("is too expensive.");
            for (String expression : cheap)
                assertThat(ids(expression, 10)).as(expression).containsExactly("d7");
        }
        for (int i = 0; i < 2; i++)
        {
            assertThat(ids(dear[0], 10)).containsExactly("d7");
            assertThat(ids(dear[1], 10)).isEmpty();
            assertThat(ids(dear[2], 10)).isEmpty();
            flush();
        }
        // the filters came before, and the rows of their conditions are kept
        long capacity = FilterCache.instance.capacity();
        FilterCache.instance.setCapacity(0);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 90_000))
        {
            assertThatThrownBy(() -> executeNetWithPaging("SELECT id FROM %s WHERE expr(" + index + ", ?)", 10, dear[2])).isInstanceOf(InvalidQueryException.class).hasMessageContaining("is too expensive.");
            for (String expression : cheap)
                assertThat(ids(expression, 10)).as(expression).containsExactly("d7");
        }
        finally
        {
            FilterCache.instance.setCapacity(capacity);
        }
    }

    private void createTitles()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
    }

    private void writeTitle(String id, String title, int kind)
    {
        execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, "{\"title\": \"" + title + "\", \"kind\": " + kind + '}');
    }

    private void assertSameInPages(String filter, int rows)
    {
        for (String query : new String[]{ "red", "red shoe" })
        {
            List<String> all = ids(search(filter, query, "\"title\"", "any"), 5000);
            assertThat(all).hasSize(rows).doesNotHaveDuplicates();
            for (int pageSize : new int[]{ 2, 7, 48, 100 })
                assertThat(ids(search(filter, query, "\"title\"", "any"), pageSize)).as(query + ", pages of " + pageSize).isEqualTo(all);
        }
    }

    @Test
    public void testEqualScoresInPages()
    {
        createTitles();
        for (int i = 0; i < 240; i++)
        {
            writeTitle("r" + i, i % 3 == 0 ? "red shoe" : "red", i % 2);
            if (i % 60 == 59 && i < 200)
                flush();
        }
        assertSameInPages("{}", 240);
        assertSameInPages("{\"kind\": 1}", 120);

        // replaced by the same, and deleted
        for (int i = 0; i < 240; i += 3)
            writeTitle("r" + i, "red shoe", i % 2);
        for (int i = 1; i < 240; i += 12)
            execute("DELETE FROM %s WHERE id = ?", "r" + i);
        assertSameInPages("{}", 220);
        flush();
        assertSameInPages("{}", 220);
        compact();
        assertSameInPages("{}", 220);
        assertSameInPages("{\"kind\": 1}", 100);
    }

    /**
     * More words begin with the letters than a search with several words takes, and all of them count.
     */
    @Test
    public void testAllWordsOfATypedStart()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        Random random = new Random(7);
        Map<String, JsonTableModel.Row> rows = new TreeMap<>();
        for (int state = 0; state < 5; state++)
        {
            for (int i = 0; i < 700; i++)
            {
                String id = "r" + random.nextInt(2000);
                if (random.nextInt(6) == 0)
                {
                    execute("DELETE FROM %s WHERE id = ?", id);
                    rows.remove(id);
                    continue;
                }
                String doc = "{\"title\": \"" + startedWords(random, 3) + "\", \"body\": \"" + startedWords(random, 12) + "\", \"kind\": " + i % 50 + '}';
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, doc);
                rows.put(id, new JsonTableModel.Row(id, doc, null));
            }
            // the last ones stay in memory
            if (state < 4)
                flush();
            for (Map<String, Double> paths : List.of(Map.of("title", 1.0), Map.of("title", 3.0, "body", 1.0)))
            {
                TextModel.Search search = new TextModel.Search("co", paths, true, 0, 0, true);
                TextModel.Counts counts = TextModel.Counts.of(search, (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index), currentTableMetadata());
                TextModel model = new TextModel(search, counts);
                // all, a tenth and a fiftieth of the rows
                for (int kinds : new int[]{ 50, 5, 1 })
                {
                    List<JsonTableModel.Row> kept = rows.values().stream().filter(row -> kind(row) < kinds).collect(Collectors.toList());
                    String expression = "{\"filter\": " + (kinds == 50 ? "{}" : "{\"kind\": {\"$lt\": " + kinds + "}}") + ", \"sort\": " + search.sort() + '}';
                    for (int pageSize : new int[]{ 7, 48, 5000 })
                    {
                        List<JsonTableModel.Row> found = ids(expression, pageSize).stream().map(rows::get).collect(Collectors.toList());
                        model.assertPage(expression + ", state " + state + ", pages of " + pageSize, kept, null, LIMIT, found);
                    }
                }
            }
        }
    }

    /**
     * The most frequent word of a path is in fewer documents than others that are at both paths.
     */
    @Test
    public void testWeightsOfAWordAtOnePath()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        Map<String, JsonTableModel.Row> rows = new TreeMap<>();
        List<String> docs = new ArrayList<>();
        for (int i = 0; i < 1260; i++)
            docs.add("{\"title\": \"co" + (100 + i / 3) + "\", \"body\": \"co" + (100 + i / 3) + "\"}");
        docs.addAll(Collections.nCopies(5, "{\"title\": \"coz\"}"));
        docs.add("{\"title\": \"co x x x x\"}");
        for (int i = 0; i < docs.size(); i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "r" + i, docs.get(i));
            rows.put("r" + i, new JsonTableModel.Row("r" + i, docs.get(i), null));
        }
        TextModel.Search search = new TextModel.Search("co", Map.of("title", 2.0, "body", 1.0), true, 0, 0, true);
        TextModel model = new TextModel(search, TextModel.Counts.of(search, rows.values()));
        for (int i = 0; i < 2; i++)
        {
            List<JsonTableModel.Row> found = ids("{\"sort\": " + search.sort() + '}', 5000).stream().map(rows::get).collect(Collectors.toList());
            model.assertPage("state " + i, rows.values(), null, LIMIT, found);
            flush();
        }
    }

    private static int kind(JsonTableModel.Row row)
    {
        return Integer.parseInt(row.doc.replaceAll(".*\"kind\": (\\d+).*", "$1"));
    }

    private static String startedWords(Random random, int most)
    {
        StringBuilder words = new StringBuilder("other");
        for (int i = random.nextInt(most + 1); i > 0; i--)
        {
            words.append(random.nextInt(3) == 0 ? " x" : " co");
            for (int more = random.nextInt(4); more > 0; more--)
                words.append((char) ('a' + 9 * random.nextDouble() * random.nextDouble()));
        }
        return words.toString();
    }

    /**
     * Rows that are written again or deleted after the first page.
     */
    @Test
    public void testChangesBetweenPagesOfATypedStart() throws Throwable
    {
        createTitles();
        for (int i = 0; i < 1200; i++)
        {
            writeTitle("r" + i, "sho" + Integer.toString(i % 400, 26) + " x".repeat(i % 3), i % 2);
            if (i % 300 == 299 && i < 1000)
                flush();
        }
        String expression = "{\"sort\": {\"$search\": {\"query\": \"sho\", \"path\": \"title\", \"prefix\": true}}}";
        List<String> all = ids(expression, 5000);
        assertThat(all).hasSize(LIMIT).doesNotHaveDuplicates();

        List<String> found = new ArrayList<>();
        Iterator<UntypedResultSet.Row> rows = searchRows("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT " + LIMIT, 50).iterator();
        for (int i = 0; i < 50; i++)
            found.add(rows.next().getString("id"));
        Set<String> deleted = new HashSet<>();
        for (int i = 150; i < 600; i += 9)
        {
            String id = all.get(i);
            int number = Integer.parseInt(id.substring(1));
            if (i % 2 == 0)
                writeTitle(id, "sho" + Integer.toString(number % 400, 26) + " x".repeat(number % 3), number % 2);
            else
            {
                execute("DELETE FROM %s WHERE id = ?", id);
                deleted.add(id);
            }
        }
        flush();
        while (found.size() < 900)
            found.add(rows.next().getString("id"));
        assertThat(found).isEqualTo(all.stream().filter(id -> !deleted.contains(id)).limit(900).collect(Collectors.toList()));
    }

    /**
     * The most frequent word is counted from the stored counts and from a memtable. After a compaction it has fewer rows, which would weigh the words in another way, but
     * not for the pages that follow.
     */
    @Test
    public void testStoredCountsChangeBetweenPages() throws Throwable
    {
        createTitles();
        for (int i = 0; i < 6000; i++)
            writeTitle("k" + i, i < 40 ? "sho" : i < 500 ? "sho" + " x".repeat(20) : i < 1950 ? "shoe" : i < 2200 ? "shoe" + i : "y", 0);
        flush();
        for (int i = 500; i < 800; i++)
            writeTitle("k" + i, "shoe", 0);
        String expression = "{\"sort\": {\"$search\": {\"query\": \"sho\", \"path\": \"title\", \"prefix\": true}}}";
        List<String> expected = pages(expression, () -> {});
        assertThat(pages(expression, () -> {
            flush();
            compact();
        })).isEqualTo(expected);
        assertThat(pages(expression, () -> {})).isNotEqualTo(expected);
    }

    /**
     * Whether all words count is decided for the first page. Later the rows of these words can become too many, or the limit of the steps another one.
     */
    @Test
    public void testChoiceOfWordsStaysTheSameInAllPages() throws Throwable
    {
        createTitles();
        Random random = new Random(9);
        // more than count as few
        for (int i = 0; i < 1040; i++)
            writeManyStartedWords("r" + i, random, 1);
        flush();
        String expression = "{\"filter\": {\"kind\": 1}, \"sort\": {\"$search\": {\"query\": \"sho\", \"path\": \"title\", \"prefix\": true}}}";
        List<String> ofAllWords;
        // half of them are enough for 2,000 words with 50,000 rows, which a later page looks at twice
        try (WithProperties limit = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 2_700_000))
        {
            long before = JsonSearchMetrics.bestWordsOfPrefix.getCount();
            ofAllWords = pages(expression, () -> {});
            assertThat(pages(expression, () -> {
                for (int i = 0; i < 100; i++)
                    writeManyStartedWords("later" + i, random, 2);
            })).isEqualTo(ofAllWords);
            assertThat(JsonSearchMetrics.bestWordsOfPrefix.getCount()).isEqualTo(before);

            List<String> ofBestWords = pages(expression, () -> {});
            assertThat(JsonSearchMetrics.bestWordsOfPrefix.getCount()).isEqualTo(before + 1);
            assertThat(pages(expression, () -> CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT.setLong(20_000_000))).isEqualTo(ofBestWords);
            assertThat(pages(expression, () -> {})).isNotEqualTo(ofBestWords);
            assertThat(JsonSearchMetrics.bestWordsOfPrefix.getCount()).isEqualTo(before + 2);
        }
    }

    /**
     * 48 of 2,000 words, of which the shorter ones are rare.
     */
    private void writeManyStartedWords(String id, Random random, int kind)
    {
        Set<String> words = new TreeSet<>();
        while (words.size() < 48)
            words.add("sho" + Integer.toString((int) (2000 * Math.sqrt(random.nextDouble())), 26));
        writeTitle(id, String.join(" ", words), kind);
    }

    /**
     * @param afterFirst runs between the first page and the others
     */
    private List<String> pages(String expression, Runnable afterFirst)
    {
        List<String> found = new ArrayList<>();
        for (UntypedResultSet.Row row : searchRows("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT 100", 20))
        {
            found.add(row.getString("id"));
            if (found.size() == 20)
                afterFirst.run();
        }
        assertThat(found).hasSize(100).doesNotHaveDuplicates();
        return found;
    }

    private void assertPassingRowsInOrder(String filter, Set<String> passing)
    {
        String query = "red blue";
        ConditionChoice.readsWithoutIndex = -1;
        List<String> expected = ids(search("{}", query, "\"title\"", "any"), 5000).stream().filter(passing::contains).collect(Collectors.toList());
        assertThat(expected).hasSameSizeAs(passing);
        for (long reads : new long[]{ -1, 0, 1, 40, Long.MAX_VALUE })
        {
            ConditionChoice.readsWithoutIndex = reads;
            for (int pageSize : new int[]{ 3, 48, 5000 })
                assertThat(ids(search(filter, query, "\"title\"", "any"), pageSize)).as("%d reads, pages of %d", reads, pageSize).isEqualTo(expected);
        }
    }

    /**
     * Nearly all rows with the best scores have none of the groups of the filter, and many rows have equal scores.
     */
    @Test
    public void testFilterRefusesTheBestRows()
    {
        createTitles();
        Set<String> inGroups = new HashSet<>();
        Set<String> inStock = new HashSet<>();
        for (int i = 0; i < 600; i++)
        {
            String id = "r" + i;
            boolean isBest = i % 2 == 0;
            boolean isInGroups = isBest ? i % 100 == 38 : i % 3 == 0;
            int stock = i % 5;
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id,
                    "{\"title\": \"" + (isBest ? "red blue" : "red shoe") + "\", \"group\": \"" + (isInGroups ? "in" + i % 400 : "out" + i) + "\", \"stock\": " + stock + '}');
            if (isInGroups)
                inGroups.add(id);
            if (isInGroups && stock > 0)
                inStock.add(id);
            if (i == 199 || i == 399)
                flush();
        }
        String groups = "\"group\": {\"$in\": " + IntStream.range(0, 400).mapToObj(i -> "\"in" + i + '"').collect(Collectors.joining(", ", "[", "]")) + '}';
        for (int state = 0; state < 3; state++)
        {
            String phrase = "{\"filter\":{\"group\":\"in38\"},\"sort\":{\"$search\":{\"phrase\":\"red blue\",\"path\":\"title\"}}}";
            assertThat(ids(phrase, 1)).containsExactlyInAnyOrder("r38", "r438");
            assertPassingRowsInOrder('{' + groups + '}', inGroups);
            assertPassingRowsInOrder('{' + groups + ", \"stock\": {\"$gt\": 0}}", inStock);
            if (state == 0)
                flush();
            else
                compact();
        }
    }

    /**
     * The words of a document that is too large for the index don't count.
     */
    @Test
    public void testOrderBesideLargeDocuments()
    {
        createTitles();
        writeTitle("A", "red", 0);
        String large = "{\"title\": \"zzz\", \"a\": [1" + ",1".repeat(DocumentLimits.MOST_VALUES) + "]}";
        for (int i = 0; i < 10; i++)
            new RowUpdateBuilder(currentTableMetadata(), System.currentTimeMillis() * 1000, "large" + i).add("doc", large).build().applyUnsafe();
        writeTitle("B", "green", 0);
        writeTitle("C", "green", 0);
        for (int i = 0; i < 5; i++)
            writeTitle("other" + i, "other", 0);
        String search = search("{}", "red green", "\"title\"", "any");
        // they are read to see that they don't match, which is more than the tests let a read have
        boolean areEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DatabaseDescriptor.setReadThresholdsEnabled(false);
        try
        {
            // fewer documents have red
            assertThat(ids(search, 100)).hasSize(3).startsWith("A");
            flush();
            assertThat(ids(search, 100)).hasSize(3).startsWith("A");
        }
        finally
        {
            DatabaseDescriptor.setReadThresholdsEnabled(areEnabled);
        }
    }

    /**
     * Many names have all three characters after each other that a pattern has, but few match it, so all words that begin like the query count for these.
     */
    @Test
    public void testFewRowsOfAPattern()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title', 'pattern_paths': 'name'}");
        for (int i = 0; i < 2100; i++)
        {
            String name = i < 2000 ? "abc" + i + "bcd" : i + "abcd";
            // some are in arrays
            String names = i < 1900 || i % 2 == 0 ? '"' + name + '"' : "[\"x\", \"" + name + "\"]";
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"name\": " + names + ", \"kind\": " + i % 4 + ", \"title\": \"zor" + (char) ('a' + i % 20) + "\"}");
        }
        String sort = ", \"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}";
        for (int state = 0; state < 2; state++)
        {
            assertThat(ids("{\"filter\": {\"name\": {\"$like\": \"%abcd%\"}}" + sort, 5000)).hasSize(100);
            assertThat(ids("{\"filter\": {\"$or\": [{\"name\": {\"$like\": \"%abcd%\"}, \"kind\": {\"$lt\": 3}}, {\"kind\": 9}]}" + sort, 5000)).hasSize(75);
            flush();
        }
    }

    /**
     * The conditions on the key count for the rows that a filter keeps. A list of keys keeps no more rows than it has keys.
     */
    @Test
    public void testFewRowsByTheirKeys()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 12_000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"tenant\": " + (i <= 1000 ? 1 : 2) + ", \"title\": \"zor" + (char) ('a' + i % 20) + "\"}");
        String listed = IntStream.range(0, 500).mapToObj(i -> "\"k" + 7 * i + '"').collect(Collectors.joining(", ", "{\"$in\": [", "]}"));
        String sort = ", \"sort\": {\"$search\": {\"query\": \"zor\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}";
        for (int state = 0; state < 2; state++)
        {
            // one row more would be too many
            assertThat(ids("{\"filter\": {\"tenant\": 1, \"_id\": {\"$ne\": \"k1000\"}}" + sort, 5000)).hasSize(1000);
            assertThat(ids("{\"filter\": {\"_id\": " + listed + '}' + sort, 5000)).hasSize(500);
            assertThat(ids("{\"filter\": {\"_id\": " + listed + ", \"tenant\": 1}" + sort, 5000)).hasSize(143);
            flush();
        }
    }

    /**
     * A search for several words waits for the parts of the files that have them together, and not for each alone.
     */
    @Test
    public void testWordsAreAskedForAhead() throws Throwable
    {
        Config.DiskAccessMode accessMode = DatabaseDescriptor.getIndexAccessMode();
        DatabaseDescriptor.setIndexAccessMode(Config.DiskAccessMode.standard);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false))
        {
            List<String> words = writeManyWords();
            List<String> some = words.subList(0, 20);
            String wanted = search("{}", String.join(" ", some), "\"body\"", "any");
            List<String> expected = ids(wanted, 5000);
            // on a busy host the search would come before the threads that load ahead
            Injections.inject(Injections.newPause("loads_come_first", 100)
                                        .add(InvokePointBuilder.newInvokePoint().onClass(Prefetches.class).onMethod("start").atExit())
                                        .build());
            ChunkCache.instance.clear();
            // this one needs the tree of the words, too, and others of them
            ids(search("{}", words.get(100), "\"body\"", "any"), 5000);
            long before = ChunkCache.instance.metrics.misses();
            assertThat(ids(wanted, 5000)).isEqualTo(expected);
            // each of the three sstables has nearly all of the words in parts of their own
            assertThat(ChunkCache.instance.metrics.misses() - before).isLessThan(some.size());
        }
        finally
        {
            Injections.deleteAll();
            DatabaseDescriptor.setIndexAccessMode(accessMode);
        }
    }

    /**
     * Versions of a document in several SSTables have the same place, and the search goes on with other conditions before it comes to that of the last one.
     */
    @Test
    public void testVersionsBehindDocumentThatIsNotWhole() throws Throwable
    {
        try
        {
            ConditionChoice.readsWithoutIndex = 0;
            for (int newest = 0; newest < 5; newest++)
            {
                createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
                disableCompaction();
                index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 't'}");
                for (int version = 0; version < 5; version++)
                {
                    execute("INSERT INTO %s (id, doc) VALUES ('versions', '{\"t\": \"fox dog\", \"c\": 1}') USING TIMESTAMP " + (version == newest ? 10 : version + 1));
                    flush();
                }
                new RowUpdateBuilder(currentTableMetadata(), 20, "large").add("doc", "{\"t\": \"fox fox\", \"c\": 1, \"" + "p".repeat(1100) + "\": 1}").build().applyUnsafe();
                flush();
                assertThat(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10", "{\"filter\": {\"c\": 1}, \"sort\": {\"$search\": {\"query\": \"fox\", \"path\": \"t\"}}}"))
                .extracting(row -> row.getString("id")).as("version %d", newest).containsExactly("large", "versions");
            }
        }
        finally
        {
            ConditionChoice.readsWithoutIndex = -1;
        }
    }

    /**
     * Versions of a few documents in several SSTables and the memtable, some of which aren't indexed whole. The conditions of the filter are looked up after some reads.
     */
    @Test
    public void testRandomVersions() throws Throwable
    {
        String[] titles = { "fox", "fox dog", "fox fox", "dog" };
        try
        {
            for (int seed = 0; seed < 30; seed++)
            {
                Random random = new Random(seed);
                createTable("CREATE TABLE %s (id int PRIMARY KEY, doc text)");
                disableCompaction();
                index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
                Map<Integer, Integer> newest = new HashMap<>();
                Set<Integer> matching = new TreeSet<>();
                List<Integer> times = IntStream.range(0, 40).boxed().collect(Collectors.toList());
                Collections.shuffle(times, random);
                for (int time : times)
                {
                    int id = random.nextInt(6);
                    String title = titles[random.nextInt(4)];
                    int kind = random.nextInt(4) == 0 ? 0 : 1;
                    String large = random.nextInt(5) == 0 ? ", \"" + "p".repeat(1100) + "\": 1" : "";
                    new RowUpdateBuilder(currentTableMetadata(), time, id).add("doc", "{\"title\": \"" + title + "\", \"kind\": " + kind + large + '}').build().applyUnsafe();
                    if (newest.merge(id, time, Math::max) == time)
                    {
                        matching.remove(id);
                        if (kind == 1 && title.contains("fox"))
                            matching.add(id);
                    }
                    if (random.nextInt(5) == 0)
                        flush();
                }
                for (int reads = -1; reads < 6; reads++)
                {
                    ConditionChoice.readsWithoutIndex = reads;
                    String search = "{\"filter\": {\"kind\": 1}, \"sort\": {\"$search\": {\"query\": \"fox\", \"path\": \"title\"}}}";
                    List<Integer> found = new ArrayList<>();
                    for (UntypedResultSet.Row row : executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10", search))
                        found.add(row.getInt("id"));
                    assertThat(found).as("seed %d, reads %d", seed, reads).containsExactlyInAnyOrderElementsOf(matching);
                }
            }
        }
        finally
        {
            ConditionChoice.readsWithoutIndex = -1;
        }
    }
}
