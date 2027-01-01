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

package org.apache.cassandra.index.json;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.ToDoubleBiFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.annotation.Nullable;

import com.fasterxml.jackson.databind.JsonNode;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.sai.analyzer.PhraseModel;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JsonUtils;

/**
 * Searches for words in rows without an index, with a cut into words, counts and scores of its own. The texts have letters,
 * digits, ideographs, spaces, commas and hyphens, for which the analyzer {@code standard} is as simple as {@link #words}.
 */
public final class TextModel
{
    /** What the rounding to floats can change. */
    private static final double TOLERANCE = 1e-5;

    interface Condition
    {
        String match();

        boolean matches(Row row);

        boolean isEmpty();
    }

    static final class Phrase implements Condition
    {
        private final List<String> paths;
        private final List<String> terms;
        private final int slop;

        Phrase(List<String> paths, List<String> terms, int slop)
        {
            this.paths = paths;
            this.terms = terms;
            this.slop = slop;
        }

        @Override
        public String match()
        {
            return "{\"" + String.join(", ", paths) + "\": {\"$phrase\": {\"query\": \"" + String.join(" ", terms) + "\", \"slop\": " + slop + "}}}";
        }

        @Override
        public boolean matches(Row row)
        {
            for (String path : paths)
            {
                for (JsonNode value : values(row, path))
                {
                    if (contains(value))
                        return true;
                    if (value.isArray())
                        for (JsonNode element : value)
                            if (contains(element))
                                return true;
                }
            }
            return false;
        }

        @Override
        public boolean isEmpty()
        {
            return terms.isEmpty();
        }

        private boolean contains(JsonNode value)
        {
            return value.isTextual() && PhraseModel.contains(words(value.textValue()), terms, slop);
        }
    }

    /**
     * What a client searches for, in the language of the index.
     */
    public static final class Search implements Serializable, Condition
    {
        public final String text;
        public final Map<String, Double> paths;
        public final boolean isAll;
        /** 0 for no typing errors. */
        public final int maxEdits;
        public final int prefixLength;
        public final boolean hasPrefix;
        /** 0 for the default. */
        private final int maxExpansions;
        public final String type;
        public final double tieBreaker;
        /** As in the request, {@code null} if {@link #isAll} tells. */
        @Nullable
        private final String minimum;

        public Search(String text, Map<String, Double> paths, boolean isAll, int maxEdits, int prefixLength, boolean hasPrefix)
        {
            this(text, paths, isAll, maxEdits, prefixLength, hasPrefix, 0);
        }

        public Search(String text, Map<String, Double> paths, boolean isAll, int maxEdits, int prefixLength, boolean hasPrefix, int maxExpansions)
        {
            this(text, paths, isAll, maxEdits, prefixLength, hasPrefix, maxExpansions, "best_fields_per_word", 0);
        }

        public Search(String text, Map<String, Double> paths, boolean isAll, int maxEdits, int prefixLength, boolean hasPrefix, int maxExpansions, String type, double tieBreaker)
        {
            this(text, paths, isAll, maxEdits, prefixLength, hasPrefix, maxExpansions, type, tieBreaker, null);
        }

        private Search(String text, Map<String, Double> paths, boolean isAll, int maxEdits, int prefixLength, boolean hasPrefix, int maxExpansions, String type, double tieBreaker, @Nullable String minimum)
        {
            this.text = text;
            this.paths = paths;
            this.isAll = isAll;
            this.maxEdits = maxEdits;
            this.prefixLength = prefixLength;
            this.hasPrefix = hasPrefix;
            this.maxExpansions = maxExpansions;
            this.type = type;
            this.tieBreaker = tieBreaker;
            this.minimum = minimum;
        }

        /**
         * @param number of the words that a row needs, or a share as in "75%"
         */
        public Search withMinimum(@Nullable String number)
        {
            return new Search(text, paths, isAll, maxEdits, prefixLength, hasPrefix, maxExpansions, type, tieBreaker, number);
        }

        /**
         * @return the same number for other options of the search
         */
        public Search withMinimumOf(Search other)
        {
            return withMinimum(other.minimum);
        }

        @Override
        public boolean isEmpty()
        {
            int count = words(text).size();
            return !isFound(count, count);
        }

        private boolean isFound(int found, int words)
        {
            if (minimum == null)
                return found > 0 && (!isAll || found == words);
            int value = Integer.parseInt(minimum.endsWith("%") ? minimum.substring(0, minimum.length() - 1) : minimum);
            int least = minimum.endsWith("%") ? (value < 0 ? words + words * value / 100 : words * value / 100)
                                              : (value < 0 ? words + value : value);
            return found > 0 && found >= Math.max(1, least);
        }

        /** For the counts, which don't depend on how the paths are put together. */
        private Search withAllWords()
        {
            return new Search(text, paths, isAll, maxEdits, prefixLength, hasPrefix, maxEdits == 0 && !hasPrefix ? 0 : hasPrefix ? 1000 : 200, type.equals("cross_fields") ? type : "best_fields_per_word", 0, minimum);
        }

        private String members()
        {
            return "\"query\": \"" + text + "\", " + (minimum == null ? "\"matchCriteria\": \"" + (isAll ? "all" : "any") + '"' : "\"minimumShouldMatch\": " + (minimum.endsWith("%") ? '"' + minimum + '"' : minimum)) +
                   (maxEdits == 0 ? "" : ", \"fuzzy\": {\"maxEdits\": " + maxEdits + ", \"prefixLength\": " + prefixLength + '}') +
                   (hasPrefix ? ", \"prefix\": true" : "");
        }

        @Override
        public boolean matches(Row row)
        {
            return TextModel.matches(this, row);
        }

        @Override
        public String match()
        {
            return "{\"" + String.join(", ", paths.keySet()) + "\": {\"$match\": {" + members() + "}}}";
        }

        /** @return the value of {@code sort} */
        public String sort()
        {
            String weights = paths.entrySet().stream().map(path -> '"' + path.getKey() + "\": " + path.getValue()).collect(Collectors.joining(", "));
            return "{\"$search\": {" + members() + (maxExpansions == 0 ? "" : ", \"maxExpansions\": " + maxExpansions) + ", \"type\": \"" + type + '"' + (tieBreaker == 0 ? "" : ", \"tie_breaker\": " + tieBreaker) + ", \"path\": {" + weights + "}}}";
        }
    }

    /**
     * How frequent the words of a search are.
     */
    public static final class Counts
    {
        /** In the maps for a test, where no word can have these characters. */
        private static final String DOCUMENTS = "#documents";
        private static final String LENGTHS = "#lengths";

        private final Map<String, Long> documents = new TreeMap<>();
        private final Map<String, Long> lengths = new TreeMap<>();
        /** By word, then by path. */
        private final Map<String, Map<String, Long>> documentsWithWord = new TreeMap<>();

        /**
         * @return how often some rows have the words that stand for those of the search
         */
        public static Counts of(Search search, Collection<Row> rows)
        {
            Counts counts = new Counts();
            TextModel model = new TextModel(search, counts);
            for (Row row : rows)
            {
                for (String path : search.paths.keySet())
                {
                    List<String> text = text(row, path);
                    if (text.isEmpty())
                        continue;
                    counts.documents.merge(path, 1L, Long::sum);
                    counts.lengths.merge(path, (long) rounded(text.size()), Long::sum);
                    for (String word : new HashSet<>(text))
                    {
                        if (IntStream.range(0, model.words.size()).anyMatch(position -> model.near(position, word) > 0))
                            counts.documentsWithWord.computeIfAbsent(word, w -> new TreeMap<>()).merge(path, 1L, Long::sum);
                    }
                }
            }
            return counts;
        }

        /**
         * @return those of an index for all words that match, which can have the documents that were replaced in them
         */
        public static Counts of(Search search, AbstractJsonIndex index, TableMetadata table)
        {
            TextQuery query = index.customExpressionFor(table, ByteBufferUtil.bytes("{\"sort\": " + search.withAllWords().sort() + '}')).query().sort().search();
            TextStatistics statistics = index.statistics(query, null, null, steps -> {});
            Counts counts = new Counts();
            for (int path = 0; path < query.pathCount(); path++)
            {
                String name = index.textPaths().path(query.path(path));
                counts.put(counts.documents, name, statistics.documents(path));
                counts.put(counts.lengths, name, statistics.length(path));
                for (int word = 0; word < query.words().size(); word++)
                {
                    for (Map.Entry<byte[], long[]> term : statistics.terms(word).entrySet())
                    {
                        if (term.getValue()[path] > 0)
                            counts.documentsWithWord.computeIfAbsent(new String(term.getKey(), StandardCharsets.UTF_8), w -> new TreeMap<>())
                                                    .put(name, term.getValue()[path]);
                    }
                }
            }
            return counts;
        }

        /**
         * @param others of nodes that have the same rows, or some that this one lacks
         * @return these, with the words that only the others have, each as the first of them counts it
         */
        public Counts withUnknownWords(List<Counts> others)
        {
            Counts all = new Counts();
            all.documents.putAll(documents);
            all.lengths.putAll(lengths);
            all.documentsWithWord.putAll(documentsWithWord);
            for (Counts other : others)
                other.documentsWithWord.forEach(all.documentsWithWord::putIfAbsent);
            return all;
        }

        /**
         * @param maps of {@link #toMaps}
         */
        public static Counts of(Map<String, Map<String, Long>> maps)
        {
            Counts counts = new Counts();
            counts.documentsWithWord.putAll(maps);
            counts.documents.putAll(counts.documentsWithWord.remove(DOCUMENTS));
            counts.lengths.putAll(counts.documentsWithWord.remove(LENGTHS));
            return counts;
        }

        /**
         * @return what a node of an in-JVM cluster can hand over, as it has other classes than the test
         */
        public Map<String, Map<String, Long>> toMaps()
        {
            Map<String, Map<String, Long>> maps = new TreeMap<>(documentsWithWord);
            maps.put(DOCUMENTS, documents);
            maps.put(LENGTHS, lengths);
            return maps;
        }

        private void put(Map<String, Long> counts, String path, long count)
        {
            if (count > 0)
                counts.put(path, count);
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof Counts && toString().equals(other.toString());
        }

        @Override
        public int hashCode()
        {
            return toString().hashCode();
        }

        @Override
        public String toString()
        {
            return "documents " + documents + ", lengths " + lengths + ", words " + documentsWithWord;
        }
    }

    private final Search search;
    private final List<String> words;
    private final boolean hasPrefix;
    /** By word of the search: the weight of any word at a path, 0 when it doesn't stand for the one of the search. */
    private final List<ToDoubleBiFunction<String, String>> weights = new ArrayList<>();
    private final Map<String, Double> averageLengths = new HashMap<>();
    /** By word of the search: those that stand for it in the first part of the rows, {@code null} for all that match. */
    private final List<Set<String>> best = new ArrayList<>();

    /**
     * All words that match count, as in a search with few rows.
     *
     * @param counts from which the weights of the words come
     */
    public TextModel(Search search, Counts counts)
    {
        this(search, counts, false);
    }

    /**
     * @param isInParts whether the rows with the best words come first, if more match than {@code maxExpansions}, and then those that have only others
     */
    public TextModel(Search search, Counts counts, boolean isInParts)
    {
        this.search = search;
        this.words = search.isEmpty() ? Collections.emptyList() : words(search.text);
        hasPrefix = search.hasPrefix && !words.isEmpty();
        counts.documents.forEach((path, documents) -> averageLengths.put(path, counts.lengths.get(path) / (double) documents));
        long all = most(counts.documents);
        for (int i = 0; i < words.size(); i++)
        {
            int position = i;
            best.add(isInParts ? bestWords(position, counts) : null);
            long count = most(counts.documentsWithWord.get(words.get(i)));
            long most = counts.documentsWithWord.entrySet().stream()
                                               .filter(entry -> near(position, entry.getKey()) > 0 && isBest(position, entry.getKey()))
                                               .mapToLong(entry -> most(entry.getValue()))
                                               .max().orElse(0);
            double ofOthers = count > 0 && 3 * count >= most ? 0.25 : 1;
            Map<String, Long> ofWord = new HashMap<>();
            Map<String, Long> ofBest = new HashMap<>();
            for (String path : search.paths.keySet())
            {
                counts.documentsWithWord.forEach((word, byPath) -> {
                    if (word.equals(words.get(position)))
                        ofWord.put(path, byPath.getOrDefault(path, 0L));
                    if (near(position, word) > 0 && isBest(position, word))
                        ofBest.merge(path, byPath.getOrDefault(path, 0L), Math::max);
                });
            }
            weights.add((path, word) -> {
                boolean isItself = word.equals(words.get(position));
                double rarity = search.type.equals("cross_fields") ? rarity(isItself ? count : most, all)
                                                         : rarity((isItself ? ofWord : ofBest).getOrDefault(path, 0L), counts.documents.getOrDefault(path, 0L));
                return isItself ? rarity : rarity * ofOthers * near(position, word);
            });
        }
    }

    /**
     * @return the nearest words, of these the most frequent ones, and then the first ones, with the word itself; {@code null} if no more match
     */
    @Nullable
    private Set<String> bestWords(int position, Counts counts)
    {
        // all count if somebody types a single word
        if (search.maxExpansions == 0 && isPrefix(position) && words.size() == 1)
            return null;
        int limit = search.maxExpansions > 0 ? search.maxExpansions : isPrefix(position) ? 200 : 50;
        String wanted = words.get(position);
        Map<String, Long> documents = new HashMap<>();
        counts.documentsWithWord.forEach((word, byPath) -> {
            if (near(position, word) > 0)
                documents.put(word, byPath.values().stream().mapToLong(Long::longValue).sum());
        });
        if (documents.size() <= limit)
            return null;
        Set<String> chosen = documents.keySet().stream()
                                      .sorted(Comparator.<String>comparingInt(word -> isPrefix(position) ? 0 : distance(wanted.codePoints().toArray(), word.codePoints().toArray()))
                                                        .thenComparing(documents::get, Comparator.reverseOrder())
                                                        .thenComparing(TextModel::bytes, Arrays::compareUnsigned))
                                      .limit(limit).collect(Collectors.toCollection(HashSet::new));
        chosen.add(wanted);
        return chosen;
    }

    private boolean isBest(int position, String word)
    {
        return best.get(position) == null || best.get(position).contains(word);
    }

    private static long most(@Nullable Map<String, Long> byPath)
    {
        return byPath == null || byPath.isEmpty() ? 0 : Collections.max(byPath.values());
    }

    private static double rarity(long count, long all)
    {
        // replaced rows count too
        double capped = Math.min(count, all);
        return Math.max(0.001, Math.log(1 + (all - capped + 0.5) / (capped + 0.5)));
    }

    private static byte[] bytes(String word)
    {
        return word.getBytes(StandardCharsets.UTF_8);
    }

    static List<String> words(String text)
    {
        List<String> words = new ArrayList<>();
        StringBuilder word = new StringBuilder();
        for (int character : (text + ' ').codePoints().toArray())
        {
            if (Character.isLetterOrDigit(character) && !Character.isIdeographic(character))
            {
                word.appendCodePoint(Character.toLowerCase(character));
                continue;
            }
            if (word.length() > 0)
                words.add(word.toString());
            word.setLength(0);
            if (Character.isIdeographic(character))
                words.add(new String(Character.toChars(character)));
        }
        return words;
    }

    private static List<JsonNode> values(Row row, String path)
    {
        if (row.doc == null)
            return List.of();
        try
        {
            List<JsonNode> found = new ArrayList<>();
            collect(JsonUtils.JSON_OBJECT_MAPPER.readTree(row.doc), path.split("\\."), 0, found);
            return found;
        }
        catch (IOException e)
        {
            throw new AssertionError(row.doc, e);
        }
    }

    private static void collect(@Nullable JsonNode node, String[] segments, int from, List<JsonNode> found)
    {
        for (int i = from; i < segments.length && node != null; i++)
        {
            if (node.isObject())
                node = node.get(segments[i]);
            else if (node.isArray())
            {
                for (JsonNode element : node)
                {
                    if (element.isObject())
                        collect(element.get(segments[i]), segments, i + 1, found);
                }
                return;
            }
            else
                return;
        }
        if (node != null)
            found.add(node);
    }

    private static List<String> text(Row row, String path)
    {
        List<String> words = new ArrayList<>();
        for (JsonNode node : values(row, path))
        {
            if (node.isTextual())
                words.addAll(words(node.textValue()));
            else if (node.isArray())
                for (JsonNode element : node)
                    if (element.isTextual())
                        words.addAll(words(element.textValue()));
        }
        return words;
    }

    private boolean isPrefix(int position)
    {
        return hasPrefix && position == words.size() - 1;
    }

    /**
     * @return how well a word stands for one of the search, 1 for the word itself and 0 when it doesn't
     */
    private double near(int position, String word)
    {
        String wanted = words.get(position);
        int[] typed = wanted.codePoints().toArray();
        int[] found = word.codePoints().toArray();
        if (isPrefix(position))
            return word.startsWith(wanted) ? typed.length / (double) found.length : 0;
        if (word.equals(wanted))
            return 1;
        if (search.maxEdits == 0)
            return 0;
        int allowed = Math.min(search.maxEdits, typed.length <= 2 ? 0 : typed.length <= 5 ? 1 : 2);
        int common = Math.min(search.prefixLength, typed.length);
        if (found.length < common || !Arrays.equals(typed, 0, common, found, 0, common))
            return 0;
        int edits = distance(typed, found);
        return edits > allowed ? 0 : 1 - edits / (double) Math.min(typed.length, found.length);
    }

    /** Insertions, deletions, replacements and swaps of neighbours. */
    private static int distance(int[] a, int[] b)
    {
        int[][] d = new int[a.length + 1][b.length + 1];
        for (int i = 0; i <= a.length; i++)
        {
            for (int j = 0; j <= b.length; j++)
            {
                if (i == 0 || j == 0)
                {
                    d[i][j] = i + j;
                    continue;
                }
                d[i][j] = Math.min(d[i - 1][j - 1] + (a[i - 1] == b[j - 1] ? 0 : 1), 1 + Math.min(d[i - 1][j], d[i][j - 1]));
                if (i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1])
                    d[i][j] = Math.min(d[i][j], d[i - 2][j - 2] + 1);
            }
        }
        return d[a.length][b.length];
    }

    /**
     * @return whether a row satisfies the search as the condition of a filter
     */
    public static boolean matches(Search search, Row row)
    {
        TextModel model = new TextModel(search, new Counts());
        if (search.type.equals("best_fields") || search.type.equals("most_fields"))
            return search.paths.keySet().stream().anyMatch(path -> matches(model, text(row, path)));
        return matches(model, search.paths.keySet().stream().flatMap(path -> text(row, path).stream()).collect(Collectors.toList()));
    }

    private static boolean matches(TextModel model, List<String> text)
    {
        int found = 0;
        for (int i = 0; i < model.words.size(); i++)
        {
            int position = i;
            if (text.stream().anyMatch(word -> model.near(position, word) > 0))
                found++;
        }
        return model.search.isFound(found, model.words.size());
    }

    /**
     * @return {@code null} when the row isn't found
     */
    @Nullable
    public Double score(Row row)
    {
        Double ofBest = score(row, true);
        return ofBest == null ? score(row, false) : ofBest;
    }

    private boolean isInFirstPart(Row row)
    {
        return score(row, true) != null;
    }

    @Nullable
    private Double score(Row row, boolean isOfBestWords)
    {
        Map<String, List<String>> texts = new LinkedHashMap<>();
        for (String path : search.paths.keySet())
            texts.put(path, text(row, path));

        double score = 0;
        int found = 0;
        Map<String, Double> scores = new HashMap<>();
        Map<String, Integer> foundAtPath = new HashMap<>();
        for (int position = 0; position < weights.size(); position++)
        {
            ToDoubleBiFunction<String, String> weightOf = weights.get(position);
            double best = 0;
            double all = 0;
            for (Map.Entry<String, List<String>> text : texts.entrySet())
            {
                // a row can have a path that none of the counted ones has
                double average = averageLengths.getOrDefault(text.getKey(), 1.0);
                double atPath = 0;
                for (String word : new HashSet<>(text.getValue()))
                {
                    if (isOfBestWords && !isBest(position, word))
                        continue;
                    long frequency = text.getValue().stream().filter(word::equals).count();
                    double tf = frequency / (frequency + 1.2 * (0.25 + 0.75 * rounded(text.getValue().size()) / average));
                    atPath = Math.max(atPath, weightOf.applyAsDouble(text.getKey(), word) * search.paths.get(text.getKey()) * tf);
                }
                scores.merge(text.getKey(), atPath, Double::sum);
                foundAtPath.merge(text.getKey(), atPath > 0 ? 1 : 0, Integer::sum);
                best = Math.max(best, atPath);
                all += atPath;
            }
            if (best > 0)
                found++;
            score += search.type.equals("most_fields") ? all : best + search.tieBreaker * (all - best);
        }
        if (search.type.equals("best_fields") || search.type.equals("most_fields"))
        {
            double share = search.type.equals("most_fields") && search.tieBreaker == 0 ? 1 : search.tieBreaker;
            double best = 0;
            double total = 0;
            boolean any = false;
            for (Map.Entry<String, Double> entry : scores.entrySet())
            {
                if (!search.isFound(foundAtPath.get(entry.getKey()), words.size()))
                    continue;
                best = Math.max(best, entry.getValue());
                total += entry.getValue();
                any = true;
            }
            return any ? best + share * (total - best) : null;
        }
        return search.isFound(found, words.size()) ? score : null;
    }

    /** The length of a text in one byte: above 39 only the first four bits of what is over 24. */
    private static int rounded(int length)
    {
        if (length < 40)
            return length;
        int step = Integer.highestOneBit(length - 24) / 8;
        return length - (length - 24) % step;
    }

    /**
     * @return below 0 when the first row comes first, 0 when both orders are right as the scores are too near
     */
    private int compare(Row left, Row right)
    {
        if (isInFirstPart(left) != isInFirstPart(right))
            return isInFirstPart(left) ? -1 : 1;
        double leftScore = score(left);
        double rightScore = score(right);
        // others can be equal here and not after the rounding to floats
        if (texts(left).equals(texts(right)))
            return compareKeys(left, right);
        return Math.abs(leftScore - rightScore) <= TOLERANCE * Math.max(leftScore, rightScore) ? 0 : Double.compare(rightScore, leftScore);
    }

    /** What a score is made from, without the order of the words. */
    private List<List<String>> texts(Row row)
    {
        return search.paths.keySet().stream().map(path -> text(row, path).stream().sorted().collect(Collectors.toList())).collect(Collectors.toList());
    }

    private static int compareKeys(Row left, Row right)
    {
        int order = Long.compare(token(left), token(right));
        return order != 0 ? order : Arrays.compareUnsigned(bytes(left.id), bytes(right.id));
    }

    private static long token(Row row)
    {
        return Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes(row.id)).getLongValue();
    }

    /**
     * Checks a page of the ranked rows. A row that was changed since it was on the page before can be there again.
     *
     * @param rows that satisfy the filter of the query
     * @param after the last row of the page before, as it was returned, {@code null} for the first page
     * @param limit of the page
     */
    public void assertPage(String message, Collection<Row> rows, @Nullable Row after, int limit, List<Row> page)
    {
        Map<String, Row> left = new TreeMap<>();
        for (Row row : rows)
        {
            if (score(row) != null)
                left.put(row.id, row);
        }
        Row before = after;
        for (Row row : page)
        {
            if (!row.equals(left.remove(row.id)))
                throw new AssertionError(message + ": unexpected or repeated " + row + " in " + describe(page));
            if (before != null && (compare(before, row) > 0 || before.equals(row)))
                throw new AssertionError(message + ": " + row + " after " + before + " in " + describe(page));
            before = row;
        }
        if (page.size() > limit)
            throw new AssertionError(message + ": more than " + limit + " rows: " + describe(page));
        for (Row row : left.values())
        {
            boolean isAfter = after == null || compare(after, row) < 0;
            if (isAfter && (page.size() < limit || compare(row, page.get(page.size() - 1)) < 0))
                throw new AssertionError(message + ": missing " + row + " with " + score(row) + " in " + describe(page));
        }
    }

    private String describe(List<Row> page)
    {
        return page.stream().map(row -> row.id + '=' + score(row)).collect(Collectors.joining(", ", "[", "]"));
    }
}
