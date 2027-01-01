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
package org.apache.cassandra.index.json.text;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongPredicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.lucene.util.SmallFloat;

import static org.apache.cassandra.index.json.text.Texts.bytes;
import static org.apache.cassandra.index.json.text.Texts.copy;
import static org.apache.cassandra.index.json.text.Texts.document;
import static org.apache.cassandra.index.json.text.Texts.options;
import static org.apache.cassandra.index.json.text.Texts.paths;
import static org.apache.cassandra.index.json.text.Texts.statistics;
import static org.apache.cassandra.index.json.text.Texts.typingPaths;
import static org.apache.cassandra.index.json.text.Texts.words;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.within;

public class TextScorerTest
{
    private static final int VERSION = MessagingService.current_version;

    private static Map<String, Float> weights(Object... pathsAndWeights)
    {
        Map<String, Float> weights = new LinkedHashMap<>();
        for (int i = 0; i < pathsAndWeights.length; i += 2)
            weights.put((String) pathsAndWeights[i], ((Number) pathsAndWeights[i + 1]).floatValue());
        return weights;
    }

    /**
     * Results that were worked out apart from this code, with the analyzer {@code english}.
     */
    private static void assertScores(TextPaths paths, List<TextDocument> documents, String text, Map<String, Float> weights,
                                     TextQuery.Options options, double... scores) throws Exception
    {
        TextQuery query = paths.query(text, weights, options);
        TextScorer scorer = new TextScorer(RankedText.of(query, statistics(query, documents), false));
        for (int i = 0; i < scores.length; i++)
        {
            float score = scorer.score(documents.get(i));
            if (Double.isNaN(scores[i]))
                assertThat(score).as("document " + (i + 1) + " for " + text).isNaN();
            else
                assertThat((double) score).as("document " + (i + 1) + " for " + text).isCloseTo(scores[i], within(0.00006));
        }
    }

    @Test
    public void testChunks() throws Exception
    {
        TextPaths paths = paths("english", "text");
        List<TextDocument> chunks = documents(paths, "{\"text\": \"Parental leave is 16 weeks. Use form HR-204.\"}",
                                              "{\"text\": \"Unpaid leave needs the approval of a manager.\"}",
                                              "{\"text\": \"Travel costs are paid back within 30 days.\"}",
                                              "{\"text\": \"Parental leave is 20 weeks.\"}",
                                              "{\"text\": \"Error ERR-01555: snapshot too old. Raise retention_period.\"}");
        double none = Double.NaN;
        assertScores(paths, chunks, "parental leave weeks", weights("text", 1), words(false), 0.9443, 0.2691, none);
        assertScores(paths, chunks, "how long is parental leave", weights("text", 1), words(false), 0.5833, 0.2691, none);
    }

    @Test
    public void testStatisticsOfVeryManyWords() throws Exception
    {
        TextPaths paths = paths("standard", "t");
        // more documents have any of the others than the word itself
        List<TextDocument> documents = new ArrayList<>();
        for (int i = 0; i < 300; i++)
            documents.add(document(paths, "{\"t\": \"sh" + i + "\"}"));
        documents.addAll(documents);
        documents.add(document(paths, "{\"t\": \"sh\"}"));
        TextIndex segment = new Texts.CountedWords(documents);
        TextQuery query = paths.query("sh", weights("t", 1), new TextQuery.Options(false, 0, 1, true, 50));
        TextStatistics statistics = copy(TextStatistics.of(query, List.of(segment), steps -> {}), TextStatistics.serializer);
        assertThat(statistics.terms(0)).hasSize(101).containsKey("sh".getBytes());
        assertThat(statistics.isCut(0)).isTrue();
        TextStatistics sum = new TextStatistics(query);
        sum.add(statistics);
        assertThat(sum.isCut(0)).isTrue();
        assertThat(terms(RankedText.of(query, sum, false), segment)).hasSize(51).startsWith("sh");

        // a list for each of very many words, and long ones
        String longWord = Strings.repeat("w", 60);
        String[] all = new String[2000];
        for (int i = 0; i < all.length; i++)
            all[i] = longWord + (char) ('a' + i % 26) + (char) ('a' + i / 26 % 26) + (char) ('a' + i / 676);
        segment = segment(paths, all);
        String text = Stream.generate(() -> longWord + "aa").limit(100).collect(Collectors.joining(" "));
        query = paths.query(text, weights("t", 1), new TextQuery.Options(false, 2, 1, false, 50));
        statistics = TextStatistics.of(query, List.of(segment), steps -> {});
        assertThat(bytes(statistics, TextStatistics.serializer).length).isBetween(TextStatistics.MAX_BYTES / 4, TextStatistics.MAX_BYTES);
        for (int i = 0; i < query.words().size(); i++)
        {
            assertThat(statistics.isCut(i)).isTrue();
            assertThat(statistics.terms(i)).hasSizeBetween(2, 41);
        }
    }

    @Test
    public void testProducts() throws Exception
    {
        TextPaths paths = paths("english", "title", "brand", "description");
        List<TextDocument> products = documents(paths, "{\"title\": \"Velo Air running shoes\", \"brand\": \"Velo\", "
                                                       + "\"description\": \"Light red shoe for the road\"}",
                                                "{\"title\": \"Red leather shoes\", \"brand\": \"Acme\", \"description\": \"Classic\"}",
                                                "{\"title\": \"Shoe polish, red\", \"brand\": \"Lustre\", \"description\": \"Care for leather\"}",
                                                "{\"title\": \"Running socks\", \"brand\": \"Velo\", \"description\": \"Two pairs\"}");
        Map<String, Float> weights = weights("title", 3, "brand", 2, "description", 1);
        double none = Double.NaN;
        // by the counts of each path, and then by one count for all
        assertScores(paths, products, "red shoes", weights, words(false), 0.8432, 1.4316, 1.4316, none);
        assertScores(paths, products, "red shoes", weights, crossFields(false, 0), 0.6670, 1.4316, 1.4316, none);
        assertScores(paths, products, "velo running", weights, crossFields(true, 0), 1.6636, none, none, 1.7246);
        assertScores(paths, products, "vleo runing shoos", weights, crossFields(false, 2), 1.4994, 0.3648, 0.3648, 1.2022);
        assertScores(paths, products, "tablet", weights, crossFields(false, 0), none, none, none, none);

        // a misspelling that another document has as well
        products.add(document(paths, "{\"title\": \"Wool socks\", \"brand\": \"Acme\", \"description\": \"Looks like Vleo\"}"));
        assertScores(paths, products, "vleo runing shoos", weights, crossFields(false, 2), 1.3366, 0.5356, 0.5356, 1.0504, 0.5717);
    }

    /**
     * The other paths of a word add a share of what they would add as its best one.
     */
    @Test
    public void testShareOfOtherPaths() throws Exception
    {
        TextPaths paths = paths("standard", "title", "body");
        List<TextDocument> documents = documents(paths, "{\"title\": \"red shoes\", \"body\": \"red red socks\"}",
                                                 "{\"title\": \"red\"}",
                                                 "{\"title\": \"blue\", \"body\": \"shoes in blue\"}",
                                                 "{\"body\": \"green\"}");
        Map<String, Float> weights = weights("title", 2, "body", 1);
        double none = Double.NaN;
        double redInTitle = 2 * partOf(3, 2, 1, 2, 4 / 3.0);
        double redInBody = partOf(3, 1, 2, 3, 7 / 3.0);
        double shoesInTitle = 2 * partOf(3, 1, 1, 2, 4 / 3.0);
        double onlyRed = 2 * partOf(3, 2, 1, 1, 4 / 3.0);
        double onlyShoes = partOf(3, 1, 1, 3, 7 / 3.0);
        for (float share : new float[]{ 0, 0.25f, 1 })
        {
            double red = Math.max(redInTitle, redInBody) + share * Math.min(redInTitle, redInBody);
            assertScores(paths, documents, "red shoes", weights, new TextQuery.Options(false, 0, 1, false, false, null, false, share, false),
                         red + shoesInTitle, onlyRed, onlyShoes, none);
            assertScores(paths, documents, "red shoes", weights, new TextQuery.Options(true, 0, 1, false, false, null, false, share, false),
                         red + shoesInTitle, none, none, none);
        }
    }

    /**
     * The words count together at the path where they add the most.
     */
    @Test
    public void testScoreOfOnePath() throws Exception
    {
        TextPaths paths = paths("standard", "title", "body");
        List<TextDocument> documents = documents(paths, "{\"title\": \"red shoes\", \"body\": \"red red socks\"}",
                                                 "{\"title\": \"red\", \"body\": \"shoes\"}",
                                                 "{\"title\": \"blue\", \"body\": \"red shoes in blue\"}",
                                                 "{\"body\": \"green\"}");
        Map<String, Float> weights = weights("title", 2, "body", 1);
        double none = Double.NaN;
        double inTitle = 2 * partOf(3, 2, 1, 2, 4 / 3.0) + 2 * partOf(3, 1, 1, 2, 4 / 3.0);
        double onlyRed = 2 * partOf(3, 2, 1, 1, 4 / 3.0);
        double onlyShoes = partOf(4, 2, 1, 1, 9 / 4.0);
        double inBody = 2 * partOf(4, 2, 1, 4, 9 / 4.0);
        assertScores(paths, documents, "red shoes", weights, new TextQuery.Options(false, 0, 1, false, false, null, false, 0, true),
                     inTitle, Math.max(onlyRed, onlyShoes), inBody, none);
        assertScores(paths, documents, "red shoes", weights, new TextQuery.Options(true, 0, 1, false, false, null, false, 0, true),
                     inTitle, none, inBody, none);
        // most_fields with all words adds only paths that have all words themselves
        List<TextDocument> both = documents(paths, "{\"title\": \"red shoes\", \"body\": \"red shoes\"}",
                                            "{\"title\": \"red shoes\", \"body\": \"red\"}",
                                            "{\"title\": \"red\", \"body\": \"shoes\"}",
                                            "{\"title\": \"blue\", \"body\": \"red shoes\"}");
        double titleBoth = 2 * partOf(4, 3, 1, 2, 6 / 4.0) + 2 * partOf(4, 2, 1, 2, 6 / 4.0);
        double bodyBoth = partOf(4, 3, 1, 2, 6 / 4.0) + partOf(4, 3, 1, 2, 6 / 4.0);
        assertScores(paths, both, "red shoes", weights, new TextQuery.Options(true, 0, 1, false, false, null, false, 1, true),
                     titleBoth + bodyBoth, titleBoth, none, bodyBoth);
        assertScores(paths, both, "red shoes", weights, new TextQuery.Options(true, 0, 1, false, false, null, false, 0.3f, true),
                     Math.max(titleBoth, bodyBoth) + 0.3f * Math.min(titleBoth, bodyBoth), titleBoth, none, bodyBoth);
    }

    /**
     * Each path needs the words of its own query analyzer in best_fields and most_fields.
     */
    @Test
    public void testPerPathWithDifferentAnalyzers() throws Exception
    {
        TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("title", "english", null), new TextPaths.Definition("body", "standard", null)));
        List<TextDocument> documents = documents(paths, "{\"title\": \"river\", \"body\": \"the river\"}",
                                                 "{\"title\": \"river\", \"body\": \"the\"}",
                                                 "{\"title\": \"blue\", \"body\": \"river\"}",
                                                 "{\"title\": \"blue\", \"body\": \"the river\"}");
        Map<String, Float> weights = weights("title", 2, "body", 1);
        double titleRiver = 2 * partOf(4, 2, 1, 1, 1);
        double bodyTheRiver = partOf(4, 3, 1, 2, 6 / 4.0) + partOf(4, 3, 1, 2, 6 / 4.0);
        double none = Double.NaN;
        assertScores(paths, documents, "the river", weights, new TextQuery.Options(true, 0, 0, false, false, null, false, 0, true),
                     Math.max(titleRiver, bodyTheRiver), titleRiver, none, bodyTheRiver);
        assertScores(paths, documents, "the river", weights, new TextQuery.Options(true, 0, 0, false, false, null, false, 1, true),
                     titleRiver + bodyTheRiver, titleRiver, none, bodyTheRiver);
    }

    private static double partOf(double texts, double withWord, double frequency, double length, double averageLength)
    {
        return Math.log(1 + (texts - withWord + 0.5) / (withWord + 0.5)) * frequency / (frequency + 1.2 * (0.25 + 0.75 * length / averageLength));
    }

    /**
     * The field for typing isn't another path.
     */
    @Test
    public void testShareOfOtherPathsWhileTyping() throws Exception
    {
        TextPaths paths = typingPaths("english", List.of("title", "body"), "title", "body");
        List<TextDocument> documents = documents(paths, "{\"title\": \"shoes\"}", "{\"title\": \"hat\", \"body\": \"hat\"}");
        for (String text : List.of("sho", "shoe", "shoes"))
        {
            TextQuery none = paths.query(text, weights("title", 1, "body", 1), options(false, 0, true));
            TextQuery most = paths.query(text, weights("title", 1, "body", 1), new TextQuery.Options(false, 0, 1, false, true, null, false, 1, false));
            float score = new TextScorer(RankedText.of(none, statistics(none, documents), false)).score(documents.get(0));
            assertThat(new TextScorer(RankedText.of(most, statistics(most, documents), false)).score(documents.get(0))).as(text).isEqualTo(score);
        }
    }

    private static TextQuery.Options crossFields(boolean isAll, int maxEdits) throws Exception
    {
        return new TextQuery.Options(isAll, maxEdits, 1, false, false, null, true, 0, false);
    }

    @Test
    public void testWhileTyping() throws Exception
    {
        checkWhileTyping(paths("standard", "title"));
        TextPaths paths = typingPaths("english", List.of("title"), "title");
        checkWhileTyping(paths);

        // each letter more finds the same, though the first field has only "run"
        List<TextDocument> products = documents(paths, "{\"title\": \"Velo Air running shoes\"}", "{\"title\": \"Red leather shoes\"}",
                                                "{\"title\": \"Shoe polish, red\"}", "{\"title\": \"Running socks\"}");
        for (String text : List.of("ru", "run", "runn", "runni", "runnin", "running"))
            assertScores(paths, products, text, weights("title", 3), options(true, 0, true),
                         0.8318 * text.length() / 7, Double.NaN, Double.NaN, 1.0944 * text.length() / 7);
        assertScores(paths, products, "runnin", weights("title", 3), words(true), Double.NaN, Double.NaN, Double.NaN, Double.NaN);
    }

    private void checkWhileTyping(TextPaths paths) throws Exception
    {
        List<TextDocument> products = documents(paths, "{\"title\": \"Velo Air running shoes\"}", "{\"title\": \"Red leather shoes\"}",
                                                "{\"title\": \"Shoe polish, red\"}", "{\"title\": \"Running socks\"}");
        double none = Double.NaN;
        assertScores(paths, products, "running sho", weights("title", 3), options(true, 0, true), 1.3308, none, none, none);
        assertScores(paths, products, "runn", weights("title", 3), options(true, 0, true), 0.4753, none, none, 0.6254);
        assertScores(paths, products, "running s", weights("title", 3), options(true, 0, true), 0.9981, none, none, 1.3133);
    }

    private static List<TextDocument> documents(TextPaths paths, String... json)
    {
        List<TextDocument> documents = new ArrayList<>();
        for (String text : json)
            documents.add(document(paths, text));
        return documents;
    }

    @Test
    public void testCountsAboveTheNumberOfDocuments() throws Exception
    {
        TextPaths paths = paths("standard", "t");
        TextQuery query = paths.query("a b", weights("t", 1), words(false));
        TextStatistics statistics = new TextStatistics(query);
        statistics.addPath(0, 10, 20);
        statistics.addTerm(0, "a".getBytes(), 0, 1000);
        statistics.addTerm(1, "b".getBytes(), 0, 10);
        RankedText ranked = RankedText.of(query, statistics, false);
        List<List<RankedText.Term>> terms = ranked.termsIn(new Texts.CountedWords(List.of()), steps -> {});
        assertThat(terms.get(0).get(0).weight()).isPositive().isEqualTo(terms.get(1).get(0).weight());
    }

    /**
     * The words of a text are only sorted when somebody needs their order.
     */
    @Test
    public void testScoreOfUnsortedText() throws Exception
    {
        TextPaths paths = paths("whitespace", "t");
        Random random = new Random(7);
        int found = 0;
        for (int round = 0; round < 500; round++)
        {
            int vocabulary = 1 + random.nextInt(200);
            String[] texts = Stream.generate(() -> random.ints(1 + random.nextInt(100), 0, vocabulary).mapToObj(w -> "w" + w * w / vocabulary).collect(Collectors.joining(" ")))
                                   .limit(5)
                                   .toArray(String[]::new);
            List<TextDocument> documents = Stream.of(texts).map(text -> document(paths, "{\"t\": \"" + text + "\"}")).collect(Collectors.toList());
            documents.forEach(document -> document.text(0).size());
            TextQuery query = paths.query("w" + random.nextInt(vocabulary) + " w1", weights("t", 1),
                                          new TextQuery.Options(random.nextBoolean(), 0, 1, random.nextBoolean(), 1 + random.nextInt(100)));
            TextScorer scorer = new TextScorer(RankedText.of(query, statistics(query, documents), random.nextBoolean()));
            for (int i = 0; i < texts.length; i++)
            {
                TextDocument unsorted = document(paths, "{\"t\": \"" + texts[i] + "\"}");
                assertThat(query.matches(unsorted)).isEqualTo(query.matches(documents.get(i)));
                float score = scorer.score(documents.get(i));
                assertThat(Float.floatToIntBits(scorer.score(unsorted))).as("round " + round).isEqualTo(Float.floatToIntBits(score));
                found += Float.isNaN(score) ? 0 : 1;
            }
        }
        assertThat(found).isGreaterThan(1000);
    }

    @Test
    public void testScoresWithoutStatistics() throws Exception
    {
        TextPaths paths = paths("standard", "t");
        TextQuery query = paths.query("a", weights("t", 1), words(false));
        TextStatistics statistics = new TextStatistics(query);
        for (int i = 0; i < 2; i++)
        {
            RankedText ranked = copy(RankedText.of(query, statistics, false), RankedText.stateSerializer);
            assertThat(new TextScorer(ranked).score(document(paths, "{\"t\": \"a b\"}"))).isPositive().isFinite();
            // texts without words
            statistics.addPath(0, 100, 1);
        }
    }

    /**
     * Words in every document of very many have weights near 0, and rare ones the largest. A float added in one order and
     * in another gives another sum, unless it is a multiple of what all of them are.
     */
    @Test
    public void testSumDoesNotDependOnTheOrder() throws Exception
    {
        TextPaths paths = paths("whitespace", "t");
        Random random = new Random(5);
        for (int round = 0; round < 50; round++)
        {
            List<String> texts = IntStream.range(0, TextQuery.MAX_WORDS).mapToObj(i -> "w" + i).collect(Collectors.toList());
            long documents = 1L << (10 + random.nextInt(50));
            Map<String, Long> counts = new TreeMap<>();
            for (String word : texts)
                counts.put(word, random.nextBoolean() ? documents : random.nextInt(3) == 0 ? 0 : (long) (documents * Math.pow(random.nextDouble(), 20)));
            TextDocument document = document(paths, "{\"t\": \"" + String.join(" ", texts) + "\"}");

            Float expected = null;
            for (int order = 0; order < 5; order++)
            {
                TextQuery query = paths.query(String.join(" ", texts), weights("t", 100), words(false));
                TextStatistics statistics = new TextStatistics(query);
                statistics.addPath(0, documents, documents * 100);
                for (int i = 0; i < texts.size(); i++)
                    statistics.addTerm(i, texts.get(i).getBytes(), 0, counts.get(texts.get(i)));
                float score = new TextScorer(RankedText.of(query, statistics, false)).score(document);
                if (expected == null)
                    expected = score;
                assertThat(score).isEqualTo(expected);
                Collections.shuffle(texts, random);
            }
        }
    }

    /**
     * What the skipping of blocks relies on.
     */
    @Test
    public void testPartIsMonotonic() throws Exception
    {
        TextPaths paths = paths("standard", "t");
        TextQuery query = paths.query("a", weights("t", 1), words(false));
        TextStatistics statistics = new TextStatistics(query);
        statistics.addPath(0, 1000, 77_777);
        RankedText ranked = RankedText.of(query, statistics, false);
        for (float weight : new float[]{ 1e-9f, 1e-4f, 0.37f, 4400 })
        {
            for (int length = 0; length < 256; length++)
            {
                for (int frequency = 1; frequency < 300; frequency++)
                {
                    float part = ranked.part(0, weight, frequency, (byte) length);
                    assertThat(part).isBetween(0x1p-31f, weight * 1.0001f + 1e-9f);
                    assertThat(ranked.part(0, weight, frequency + 1, (byte) length)).isGreaterThanOrEqualTo(part);
                    if (length < 255)
                        assertThat(ranked.part(0, weight, frequency, (byte) (length + 1))).isLessThanOrEqualTo(part);
                }
            }
        }
    }

    /**
     * Compares with the formula, computed in doubles from the words of the documents.
     */
    @Test
    public void testRandomSearches() throws Exception
    {
        String[] names = { "a", "b", "c" };
        TextPaths paths = paths("whitespace", names);
        int found = 0;
        for (int seed = 0; seed < 300; seed++)
        {
            Random random = new Random(seed * 0x9E3779B97F4A7C15L);
            int vocabulary = 2 + random.nextInt(30);
            List<Map<String, List<String>>> texts = new ArrayList<>();
            List<TextDocument> documents = new ArrayList<>();
            for (int i = 0; i < 1 + random.nextInt(40); i++)
            {
                Map<String, List<String>> text = new TreeMap<>();
                for (String name : names)
                {
                    if (random.nextInt(4) > 0)
                        text.put(name, random.ints(1 + random.nextInt(60), 0, vocabulary)
                                             .mapToObj(w -> "w" + w * w / vocabulary)
                                             .collect(Collectors.toList()));
                }
                texts.add(text);
                documents.add(document(paths, text.entrySet().stream().map(e -> '"' + e.getKey() + "\": \"" + String.join(" ", e.getValue()) + '"')
                                                  .collect(Collectors.joining(", ", "{", "}"))));
            }
            Map<String, Float> weights = new LinkedHashMap<>();
            for (String name : names)
            {
                if (weights.isEmpty() || random.nextBoolean())
                    weights.put(name, 0.5f + random.nextInt(5));
            }
            List<String> words = random.ints(1 + random.nextInt(5), 0, vocabulary).mapToObj(w -> "w" + w).collect(Collectors.toList());
            boolean isAll = random.nextInt(3) == 0;

            TextQuery query = paths.query(String.join(" ", words), weights, words(isAll));
            // counted by two nodes
            int half = documents.size() / 2;
            TextStatistics statistics = statistics(query, documents.subList(0, half));
            statistics.add(copy(statistics(query, documents.subList(half, documents.size())), TextStatistics.serializer));
            TextScorer scorer = new TextScorer(copy(RankedText.of(query, statistics, false), RankedText.serializer));
            for (int i = 0; i < documents.size(); i++)
            {
                double expected = expected(texts, texts.get(i), weights, words, isAll);
                float score = scorer.score(documents.get(i));
                assertThat(query.matches(documents.get(i))).as("seed " + seed).isEqualTo(!Double.isNaN(expected));
                if (Double.isNaN(expected))
                    assertThat(score).as("seed " + seed).isNaN();
                else
                    assertThat((double) score).as("seed " + seed).isCloseTo(expected, within(1e-5 * expected + 1e-8));
                found += Double.isNaN(expected) ? 0 : 1;
            }
        }
        assertThat(found).isGreaterThan(1000);
    }

    /**
     * A word that is common at one path and rare at another counts more there, but not in a search over cross fields.
     */
    @Test
    public void testRarityAtEachPath() throws Exception
    {
        TextPaths paths = paths("standard", "title", "body", "attr.*");
        List<TextDocument> documents = new ArrayList<>();
        for (int i = 0; i < 100; i++)
            documents.add(document(paths, "{\"body\": \"solara a\", \"title\": \"" + (i == 0 ? "a" : "b") + "\", \"attr\": {\"x\": \"a\"" + (i == 0 ? ", \"y\": \"a\"" : "") + "}}"));
        float ofAll = weight(paths, documents, "a", true, "title", "body");
        assertThat(ofAll).isEqualTo(weight(paths, documents, "a", true, "body", "title")).isLessThan(0.01f);
        assertThat(weight(paths, documents, "a", false, "body", "title")).isEqualTo(ofAll);
        float inTitles = weight(paths, documents, "a", false, "title", "body");
        assertThat(inTitles).isGreaterThan(4).isEqualTo(weight(paths, documents, "a", true, "title"));

        // the members of an object are one path
        assertThat(weight(paths, documents, "a", false, "attr.y", "attr.x")).isEqualTo(weight(paths, documents, "a", false, "attr.x", "attr.y")).isLessThan(0.01f);
        assertThat(weight(paths, documents, "a", false, "title", "attr.x", "attr.y")).isEqualTo(inTitles);
        // the texts of each path are counted by themselves
        for (int i = 0; i < 900; i++)
            documents.add(document(paths, "{\"body\": \"b\"}"));
        assertThat(weight(paths, documents, "a", false, "title", "body")).isEqualTo(inTitles);
        assertThat((double) weight(paths, documents, "a", false, "body", "title")).isCloseTo(Math.log(1 + 900.5 / 100.5), within(1e-5));
        // no document has a text there
        assertThat(weight(paths("standard", "title", "other"), List.of(document(paths("standard", "title", "other"), "{\"title\": \"a\"}")), "a", false, "other", "title")).isPositive().isLessThan(1);
    }

    /**
     * A word with many documents is no misspelling at the path where it is missing.
     */
    @Test
    public void testNearWordsAtPathWithoutTheWord() throws Exception
    {
        TextPaths paths = paths("standard", "title", "body");
        List<TextDocument> documents = new ArrayList<>();
        for (int i = 0; i < 100; i++)
            documents.add(document(paths, "{\"title\": \"" + (i < 5 ? "solara" : "other") + "\", \"body\": \"" + (i < 50 ? "sollara" : "other") + "\"}"));
        TextQuery query = paths.query("sollara", weights("title", 1, "body", 1), new TextQuery.Options(false, 1, 1, false, null));
        List<RankedText.Term> terms = RankedText.of(query, statistics(query, documents), true).termsIn(new Texts.CountedWords(documents), steps -> {}).get(0);
        double rarity = Math.log(1 + 95.5 / 5.5);
        // one edit of six letters, and a quarter beside the word
        assertThat(terms).filteredOn(term -> term.path() == 0 && new String(term.bytes(), StandardCharsets.UTF_8).equals("solara"))
                         .singleElement().satisfies(term -> assertThat((double) term.weight()).isCloseTo(rarity * 5 / 6 / 4, within(1e-4)));
    }

    /**
     * The nodes name only the best words of each path, with their counts at all of them.
     */
    @Test
    public void testCountsOfNearWordsAtOtherPaths() throws Exception
    {
        TextPaths paths = paths("standard", "title", "body");
        List<TextDocument> documents = new ArrayList<>();
        for (int i = 0; i < 100; i++)
        {
            StringBuilder body = new StringBuilder(i < 10 ? "coffee" : "other");
            for (int j = 0; i < 11 && j < 65; j++)
                body.append(" co").append((char) ('a' + j / 26)).append((char) ('a' + j % 26));
            documents.add(document(paths, "{\"title\": \"coffee\", \"body\": \"" + body + "\"}"));
        }
        TextQuery query = copy(paths.query("co", weights("body", 1, "title", 1), new TextQuery.Options(false, 0, 0, true, 1)), TextQuery.serializer);
        TextStatistics statistics = TextStatistics.of(query, List.of(new Texts.CountedWords(documents)), steps -> {});
        assertThat(statistics.terms(0).get("coffee".getBytes(StandardCharsets.UTF_8))).containsExactly(10, 100);
        assertThat(TextStatistics.of(copy(paths.query("co", weights("body", 1, "title", 1), new TextQuery.Options(false, 0, 0, false, true, 1, true, 0, false)), TextQuery.serializer),
                                     List.of(new Texts.CountedWords(documents)), steps -> {}).terms(0).get("coffee".getBytes(StandardCharsets.UTF_8))).containsExactly(0, 100);
    }

    /**
     * A word whose counts are all known isn't cut off when another one takes the last steps.
     */
    @Test
    public void testLimitReachedByAnotherWord() throws Exception
    {
        TextPaths paths = paths("standard", "title", "body");
        List<TextDocument> documents = new ArrayList<>();
        for (int i = 0; i < 2000; i++)
            documents.add(document(paths, "{\"title\": \"rad co" + (char) ('a' + i / 676) + (char) ('a' + i / 26 % 26) + (char) ('a' + i % 26) + "\"}"));
        TextQuery query = paths.query("red co", weights("title", 1, "body", 1), new TextQuery.Options(false, 1, 1, true, 1));
        AtomicLong left = new AtomicLong(20_000);
        TextStatistics statistics = TextStatistics.of(query, List.of(new Texts.CountedWords(documents)), limitOnWords(steps -> left.addAndGet(-steps) >= 0));
        assertThat(statistics.isStopped(0)).isFalse();
        assertThat(statistics.isStopped(1)).isTrue();
    }

    /**
     * Each path has less to look up than what is counted at once, and all together have the limit.
     */
    @Test
    public void testLimitOfLookupsAtAllPaths() throws Exception
    {
        String[] names = IntStream.range(0, 16).mapToObj(i -> "p" + i).toArray(String[]::new);
        TextPaths paths = paths("standard", names);
        StringBuilder many = new StringBuilder();
        for (int i = 0; i < 65; i++)
            many.append(" co").append((char) ('a' + i / 26)).append((char) ('a' + i % 26));
        List<TextDocument> documents = new ArrayList<>();
        for (int i = 0; i < 3; i++)
            documents.add(document(paths, Stream.of(names).skip(1).map(name -> '"' + name + "\": \"" + many + '"').collect(Collectors.joining(", ", "{\"p0\": \"coz\", ", "}"))));
        Map<String, Float> weights = Stream.of(names).collect(Collectors.toMap(name -> name, name -> 1f));
        TextIndex index = new Texts.CountedWords(documents);
        long[] spent = new long[2];
        for (int way = 0; way < 2; way++)
        {
            int isPerPath = way;
            TextQuery query = paths.query("co", weights, new TextQuery.Options(false, 0, 1, false, true, 1, way == 0, 0, false));
            TextStatistics.of(query, List.of(index), limitOnWords(steps -> { spent[isPerPath] += steps; return true; }));
        }
        AtomicLong left = new AtomicLong(spent[0] + 1);
        TextQuery query = paths.query("co", weights, new TextQuery.Options(false, 0, 1, false, true, 1, false, 0, false));
        AtomicLong after = new AtomicLong();
        TextStatistics statistics = TextStatistics.of(query, List.of(index), limitOnWords(steps -> {
            if (left.addAndGet(-steps) < 0)
                after.addAndGet(steps);
            return left.get() >= 0;
        }));
        assertThat(spent[1] - spent[0]).isGreaterThan(10_000);
        assertThat(statistics.isStopped(0)).isTrue();
        assertThat(after.get()).isLessThan(5000);
    }

    private static SearchLimit limitOnWords(LongPredicate limit)
    {
        return new SearchLimit()
        {
            @Override
            public void spend(int steps)
            {
            }

            @Override
            public boolean spendOnWords(int steps, int matching)
            {
                return limit.test(steps);
            }
        };
    }

    /**
     * @return the weight of a word at the first path
     */
    private static float weight(TextPaths paths, List<TextDocument> documents, String word, boolean isCrossFields, String... names) throws Exception
    {
        Map<String, Float> weights = new LinkedHashMap<>();
        for (String name : names)
            weights.put(name, 1f);
        TextQuery query = paths.query(word, weights, new TextQuery.Options(false, 0, 0, false, false, null, isCrossFields, 0, false));
        RankedText ranked = copy(RankedText.of(query, statistics(query, documents), false), RankedText.serializer);
        return ranked.termsIn(new Texts.CountedWords(documents), steps -> {}).stream().flatMap(List::stream)
                     .filter(term -> term.path() == query.path(0)).findFirst().orElseThrow().weight();
    }

    private static double expected(List<Map<String, List<String>>> all, Map<String, List<String>> text, Map<String, Float> weights,
                                   List<String> words, boolean isAll)
    {
        double score = 0;
        int found = 0;
        for (String word : words)
        {
            double best = -1;
            for (String path : weights.keySet())
            {
                if (!text.containsKey(path) || !text.get(path).contains(word))
                    continue;
                double average = all.stream().filter(t -> t.containsKey(path)).mapToInt(t -> rounded(t.get(path).size())).average().getAsDouble();
                int length = rounded(text.get(path).size());
                double frequency = Collections.frequency(text.get(path), word);
                double documents = all.stream().filter(t -> t.containsKey(path)).count();
                double count = all.stream().filter(t -> t.containsKey(path) && t.get(path).contains(word)).count();
                double rarity = Math.max(0.001, Math.log(1 + (documents - count + 0.5) / (count + 0.5)));
                best = Math.max(best, rarity * weights.get(path) * frequency / (frequency + 1.2 * (0.25 + 0.75 * length / average)));
            }
            if (best < 0)
                continue;
            found++;
            score += best;
        }
        return found == 0 || isAll && found < words.size() ? Double.NaN : score;
    }

    /** As Lucene keeps a length in one byte. */
    private static int rounded(int length)
    {
        return SmallFloat.byte4ToInt(SmallFloat.intToByte4(length));
    }

    private static TextIndex segment(TextPaths paths, String... words)
    {
        return new Texts.CountedWords(Stream.of(words).map(word -> document(paths, "{\"t\": \"" + word + "\"}")).collect(Collectors.toList()));
    }

    private static List<String> terms(RankedText ranked, TextIndex segment) throws Exception
    {
        return ranked.termsIn(segment, steps -> {}).get(0).stream().map(term -> new String(term.bytes(), StandardCharsets.UTF_8)).collect(Collectors.toList());
    }

    /**
     * A replica that has a word that no other one had when the statistics were taken finds it.
     */
    @Test
    public void testWordsThatMatchAPatternAreFoundEverywhere() throws Exception
    {
        TextPaths paths = paths("standard", "t");
        TextQuery query = paths.query("shoes", weights("t", 1), new TextQuery.Options(false, 1, 1, false, 2));
        TextStatistics statistics = TextStatistics.of(query, List.of(segment(paths, "shoe", "shoe", "shows", "red")), steps -> {});
        RankedText ranked = copy(RankedText.of(query, statistics, false), RankedText.serializer);
        TextIndex segment = segment(paths, "shoos", "red", "shoes", "shoe", "shes");
        assertThat(terms(ranked, segment)).containsExactly("shoes", "shes", "shoe", "shoos");
        // no document had the word itself, and the others have the count of the most frequent one
        double idf = Math.log(1 + 2.5 / 2.5);
        assertThat((double) ranked.termsIn(segment, steps -> {}).get(0).get(0).weight()).isCloseTo(Math.log(1 + 4.5 / 0.5), within(1e-6));
        assertThat((double) ranked.termsIn(segment, steps -> {}).get(0).get(1).weight()).isCloseTo(idf * 0.75, within(1e-6));

        TextScorer scorer = new TextScorer(ranked);
        assertThat((double) scorer.score(document(paths, "{\"t\": \"shes\"}"))).isCloseTo(idf * 0.75 / 2.2, within(1e-6));
        assertThat(scorer.score(document(paths, "{\"t\": \"red\"}"))).isNaN();
    }

    @Test
    public void testWordsFoundWithTheStatistics() throws Exception
    {
        TextPaths paths = paths("standard", "t");
        TextIndex segment = segment(paths, "shoe", "shoe", "shows", "red", "shoes red");
        for (TextQuery.Options options : List.of(new TextQuery.Options(false, 1, 1, false, 3), new TextQuery.Options(true, 1, 1, false, 3)))
        {
            TextQuery query = paths.query("shoes red", weights("t", 1), options);
            TextStatistics statistics = TextStatistics.of(query, List.of(segment), steps -> {});
            RankedText ranked = RankedText.of(query, statistics, false);
            RankedText found = copy(ranked.withFoundWords(query, statistics, true), RankedText.serializer);
            assertThat(ranked.needsSegment()).isTrue();
            assertThat(found.needsSegment()).isFalse();
            assertThat(found.isOf(query)).isTrue();
            assertThat(terms(found, segment)).containsExactlyInAnyOrderElementsOf(terms(ranked, segment));
            // it isn't in the paging state
            assertThat(bytes(found, RankedText.stateSerializer)).isEqualTo(bytes(ranked, RankedText.stateSerializer));

            TextQuery filter = found.filter(query);
            assertThat(ranked.filter(query)).isSameAs(query);
            assertThat(query.hasPatterns()).isTrue();
            assertThat(filter.hasPatterns()).isFalse();
            for (String text : new String[]{ "shoe", "shoes", "shows red", "red", "shoe red", "green", "shop" })
            {
                TextDocument document = document(paths, "{\"t\": \"" + text + "\"}");
                assertThat(filter.matches(document)).as(text).isEqualTo(query.matches(document) && !text.contains("shop"));
                assertThat(new TextScorer(found).score(document)).as(text).isEqualTo(Float.valueOf(new TextScorer(ranked).score(document)));
            }
        }
    }

    /**
     * A filter gets all words that match, and none if a node has left some out.
     */
    @Test
    public void testAllWordsBesideTheChosenOnes() throws Exception
    {
        TextPaths paths = paths("standard", "t");
        TreeSet<String> words = new TreeSet<>();
        for (char letter = 'a'; letter <= 'z'; letter++)
            words.addAll(List.of("shoe" + letter, "sho" + letter + "s", "sh" + letter + "es", "s" + letter + "oes"));
        TextIndex many = segment(paths, words.toArray(new String[0]));
        TextIndex few = segment(paths, "shoe", "red");
        TextQuery query = paths.query("shoes", weights("t", 1), new TextQuery.Options(false, 1, 1, false, 2));
        int maxForCount = TextStatistics.maxForCount;
        try
        {
            for (boolean isCut : new boolean[]{ false, true })
            {
                TextStatistics.maxForCount = isCut ? words.size() - 1 : maxForCount;
                TextStatistics statistics = copy(TextStatistics.of(query, List.of(few), null, true, steps -> {}), TextStatistics.serializer);
                statistics.add(copy(TextStatistics.of(query, List.of(many), null, true, steps -> {}), TextStatistics.serializer));
                RankedText ranked = RankedText.of(query, statistics, false);
                RankedText found = copy(ranked.withFoundWords(query, statistics, true), RankedText.serializer);
                assertThat(found.hasChosenWords()).isTrue();
                assertThat(terms(found, many)).isEqualTo(terms(ranked, many)).containsExactly("shoes", "saoes");

                TextQuery filter = found.filter(query);
                assertThat(filter.hasPatterns()).isEqualTo(isCut);
                for (String word : words)
                    assertThat(filter.matches(document(paths, "{\"t\": \"" + word + "\"}"))).as(word).isTrue();
                assertThat(filter.matches(document(paths, "{\"t\": \"shirt\"}"))).isFalse();
                // the search for the other words looks for them itself
                assertThat(found.withOtherWords().needsSegment()).isTrue();
            }
        }
        finally
        {
            TextStatistics.maxForCount = maxForCount;
        }
    }

    /**
     * The words for a count change neither the best words nor their weights, also when nodes and paths have others among their best ones.
     */
    @Test
    public void testSameBestWordsWithAndWithoutTheCount() throws Exception
    {
        TextPaths paths = paths("standard", "a", "b");
        Random random = new Random(3);
        int chosen = 0;
        int named = 0;
        for (int round = 0; round < 30; round++)
        {
            List<List<TextIndex>> nodes = new ArrayList<>();
            for (int node = 0; node < 3; node++)
            {
                List<TextDocument> documents = new ArrayList<>();
                for (int i = 0; i < 300; i++)
                    documents.add(document(paths, "{\"a\": \"" + near(random) + ' ' + near(random) + "\", \"b\": \"" + near(random) + "\"}"));
                nodes.add(List.of(new Texts.CountedWords(documents)));
            }
            TextQuery query = paths.query("shoes", weights("a", 2, "b", 1), new TextQuery.Options(false, 2, 1, false, 5));
            TextStatistics.maxForCount = 20 + random.nextInt(1000);
            try
            {
                byte[][] ranked = new byte[2][];
                byte[][] sums = new byte[2][];
                for (boolean isForCount : new boolean[]{ false, true })
                {
                    TextStatistics sum = null;
                    for (List<TextIndex> node : nodes)
                    {
                        TextStatistics ofNode = copy(TextStatistics.of(query, node, null, isForCount, steps -> {}), TextStatistics.serializer);
                        if (sum == null)
                            sum = ofNode;
                        else
                            sum.add(ofNode);
                    }
                    RankedText weights = RankedText.of(query, sum, false);
                    chosen += weights.hasChosenWords() ? 1 : 0;
                    ranked[isForCount ? 1 : 0] = bytes(weights, RankedText.serializer);
                    named += sum.allTerms(0) != null ? 1 : 0;
                    sum.leaveOutAllTerms();
                    sums[isForCount ? 1 : 0] = bytes(sum, TextStatistics.serializer);
                }
                assertThat(ranked[1]).as("round %d", round).isEqualTo(ranked[0]);
                assertThat(sums[1]).as("round %d", round).isEqualTo(sums[0]);
            }
            finally
            {
                TextStatistics.maxForCount = TextQuery.MAX_EXPANSIONS;
            }
        }
        assertThat(chosen).isPositive();
        assertThat(named).isBetween(1, 29);
    }

    /**
     * @return a word with one or two other letters than "shoes", some of them much more often than others
     */
    private static String near(Random random)
    {
        char[] word = "shoes".toCharArray();
        for (int i = 0; i < 2; i++)
            word[1 + random.nextInt(4)] = (char) ('a' + (int) (26 * random.nextDouble() * random.nextDouble()));
        return new String(word);
    }

    @Test
    public void testBestWordsAreChosenWhenTooManyMatch() throws Exception
    {
        TextPaths paths = paths("standard", "t");
        TextQuery query = paths.query("shoes", weights("t", 1), new TextQuery.Options(false, 1, 1, false, 2));
        TextIndex segment = segment(paths, "shoe", "shoe", "shows", "shows", "shoos", "red", "red");
        TextStatistics statistics = TextStatistics.of(query, List.of(segment), steps -> {});
        RankedText ranked = RankedText.of(query, statistics, false);
        assertThat(terms(copy(ranked, RankedText.serializer), segment)).containsExactly("shoes", "shoe", "shows");
        // no word of a document is in what a client can see
        assertThat(new String(bytes(ranked, RankedText.stateSerializer), StandardCharsets.ISO_8859_1)).contains("shoes").doesNotContain("shows");
        RankedText next = copy(ranked, RankedText.stateSerializer);
        assertThat(next.needsWords()).isTrue();
        assertThatIllegalStateException().isThrownBy(() -> terms(next, segment));
        assertThat(bytes(next, RankedText.stateSerializer)).isEqualTo(bytes(ranked, RankedText.stateSerializer));
        // two nodes have one of the words each
        ChosenWords chosen = copy(ChosenWords.of(next, List.of(segment(paths, "shoe", "shoos")), steps -> {}), ChosenWords.serializer);
        chosen.add(ChosenWords.of(next, List.of(segment(paths, "red"), segment(paths, "shows")), steps -> {}));
        ranked = next.withWords(chosen);
        assertThat(ranked.needsWords()).isFalse();
        assertThat(ranked.isOf(query)).isTrue();
        assertThat(terms(ranked, segment)).containsExactly("shoes", "shoe", "shows");
        TextScorer scorer = new TextScorer(ranked);
        assertThat(scorer.score(document(paths, "{\"t\": \"shoos\"}"))).isNaN();
        assertThat(scorer.score(document(paths, "{\"t\": \"shows\"}"))).isPositive();
        // the word itself always counts
        assertThat(scorer.score(document(paths, "{\"t\": \"shoes\"}"))).isGreaterThan(scorer.score(document(paths, "{\"t\": \"shows\"}")));

        // with few rows all words can count
        assertThat(terms(copy(RankedText.of(query, statistics, true), RankedText.serializer), segment)).containsExactlyInAnyOrder("shoe", "shows", "shoos");
    }

    /**
     * A frequent neighbour takes neither the rarity of the word that was meant nor its place.
     */
    @Test
    public void testNearWordsBesideTheWordItself() throws Exception
    {
        TextPaths paths = paths("english", "title");
        double none = Double.NaN;
        List<TextDocument> clothes = documents(paths, "{\"title\": \"Red cotton shirt long sleeves slim fit men\"}", "{\"title\": \"Red skirt\"}",
                                               "{\"title\": \"Blue jeans regular fit\"}", "{\"title\": \"Green hat\"}",
                                               "{\"title\": \"Wool coat for winter days\"}");
        assertScores(paths, clothes, "red shirt", weights("title", 1), words(false), 0.7296, 0.5003, none);
        assertScores(paths, clothes, "red shirt", weights("title", 1), options(false, 2, false), 0.7296, 0.6587, none);

        List<TextDocument> audio = new ArrayList<>();
        audio.add(document(paths, "{\"title\": \"Kora headphones\"}"));
        for (int i = 0; i < 35; i++)
            audio.add(document(paths, i < 5 ? "{\"title\": \"Taro headphones\"}" : "{\"title\": \"Kola plate\"}"));
        assertScores(paths, audio, "kora headphones", weights("title", 1), options(false, 2, false), 2.2475, 0.7905, 0.7905, 0.7905, 0.7905, 0.7905, 0.0659);
    }

    @Test
    public void testWordInAllOfVeryManyDocuments() throws Exception
    {
        TextPaths paths = paths("standard", "t");
        TextQuery query = paths.query("a", weights("t", 0.01), words(false));
        TextStatistics statistics = new TextStatistics(query);
        statistics.addPath(0, 10_000_000_000L, 1_000_000_000_000L);
        statistics.addTerm(0, "a".getBytes(), 0, 10_000_000_000L);
        RankedText ranked = RankedText.of(query, statistics, false);
        assertThat(new TextScorer(ranked).score(document(paths, "{\"t\": \"a b\"}"))).isGreaterThan(1e-6f);
        assertThat(ranked.part(0, Float.MIN_VALUE, 1, (byte) 255)).isEqualTo(0x1p-31f);
    }

    /**
     * The best words are those of the node, though each of its segments has better ones for itself.
     */
    @Test
    public void testExpansionsAreChosenFromAllSegments() throws Exception
    {
        TextPaths paths = paths("standard", "t");
        List<Texts.CountedWords> segments = new ArrayList<>();
        for (int segment = 0; segment < 3; segment++)
        {
            List<TextDocument> documents = new ArrayList<>();
            // two documents for each of its own words, and one for the word that all segments have
            for (int i = 0; i < 6; i++)
                documents.add(document(paths, "{\"t\": \"sho" + (char) ('a' + 3 * segment + i / 2) + "\"}"));
            documents.add(document(paths, "{\"t\": \"shoz\"}"));
            segments.add(new Texts.CountedWords(documents));
        }
        TextQuery query = paths.query("sho", weights("t", 1), new TextQuery.Options(false, 0, 1, true, 1));
        TextStatistics statistics = TextStatistics.of(query, segments, steps -> {});
        assertThat(statistics.documents(0)).isEqualTo(21);
        assertThat(terms(RankedText.of(query, statistics, false), segments.get(0))).containsExactly("sho", "shoz");
    }

    @Test
    public void testTooLargeToSend() throws Exception
    {
        TextPaths paths = paths("whitespace", "t");
        String word = Strings.repeat("w", 100);
        String text = Stream.generate(() -> word).limit(400).collect(Collectors.joining(" "));
        TextQuery query = paths.query(text, weights("t", 1), words(false));
        assertThatExceptionOfType(InvalidTextQueryException.class).isThrownBy(() -> RankedText.of(query, new TextStatistics(query), false))
                                                                  .withMessageContaining("too large");
        TextQuery smaller = paths.query(text.substring(0, text.length() / 2), weights("t", 1), words(false));
        assertThat(bytes(RankedText.of(smaller, new TextStatistics(smaller), false), RankedText.serializer).length).isLessThan(RankedText.MAX_BYTES);
    }

    /**
     * A paging state comes back from the client.
     */
    @Test
    public void testDamagedBytesAreRefused() throws Exception
    {
        TextPaths paths = paths("standard", "a", "t");
        TextQuery query = paths.query("red shoes sho", weights("a", 1, "t", 2), new TextQuery.Options(false, 1, 1, true, 2));
        RankedText ranked = RankedText.of(query, TextStatistics.of(query, List.of(segment(paths, "shoe", "shows", "shoos")), steps -> {}), false);
        TextDocument document = document(paths, "{\"t\": \"red shoes\"}");
        Random random = new Random(1);
        for (IVersionedSerializer<RankedText> serializer : List.of(RankedText.stateSerializer, RankedText.serializer))
        {
            byte[] bytes = bytes(ranked, serializer);
            for (int i = 0; i < 10_000; i++)
            {
                byte[] damaged = bytes.clone();
                for (int j = 0; j <= random.nextInt(3); j++)
                    damaged[random.nextInt(damaged.length)] = (byte) random.nextInt(256);
                try
                {
                    RankedText read = serializer.deserialize(new DataInputBuffer(damaged), VERSION);
                    if (read.needsWords())
                        read = read.withWords(ChosenWords.of(read, List.of(), steps -> {}));
                    float score = new TextScorer(read).score(document);
                    assertThat(Float.isNaN(score) || score >= 0 && score < 1 << 22).isTrue();
                }
                catch (IOException e)
                {
                    // refused, or too short
                }
            }
        }
    }
}
