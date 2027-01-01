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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.primitives.Bytes;

import org.junit.Test;

import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;

import static org.assertj.core.api.Assertions.assertThat;

public class StartCountsTest
{
    private static final String[] CHARACTERS = { "a", "b", "c", "é", "ж", "字", "\uD83D\uDE00" };

    /** A prime number, so that the rows of a word are different ones. */
    private static final int ROWS = 10_007;

    private static StartCounts write(List<Map<String, Integer>> paths) throws Exception
    {
        ByteBuffersDirectory directory = new ByteBuffersDirectory();
        StartCounts.Writer writer;
        try (IndexOutput output = directory.createOutput("starts", IOContext.DEFAULT); IndexOutput meta = directory.createOutput("meta", IOContext.DEFAULT))
        {
            writer = new StartCounts.Writer(output, ROWS);
            for (int path = 0; path < paths.size(); path++)
            {
                for (Map.Entry<String, Integer> word : inOrder(paths.get(path)))
                {
                    byte[] bytes = ("--" + word.getKey() + "-").getBytes(StandardCharsets.UTF_8);
                    writer.startWord(path, bytes, 2, 2, bytes.length - 3);
                    for (int i = 0; i < word.getValue(); i++)
                        writer.addRow(row(word.getKey(), i));
                    writer.endWord(bytes, 2, bytes.length - 3, word.getValue());
                }
            }
            writer.finish();
            writer.writeFirstKeys(meta);
        }
        try (IndexInput meta = directory.openInput("meta", IOContext.DEFAULT))
        {
            return new StartCounts(directory.openInput("starts", IOContext.DEFAULT), StartCounts.readFirstKeys(meta));
        }
    }

    private static int row(String word, int i)
    {
        return (int) ((Math.abs((long) word.hashCode()) + 31L * i) % ROWS);
    }

    private static List<Map.Entry<String, Integer>> inOrder(Map<String, Integer> words)
    {
        return words.entrySet().stream()
                    .sorted((left, right) -> Arrays.compareUnsigned(utf8(left.getKey()), utf8(right.getKey())))
                    .collect(Collectors.toList());
    }

    private static byte[] utf8(String word)
    {
        return word.getBytes(StandardCharsets.UTF_8);
    }

    private static void assertCounts(StartCounts counts, int path, Map<String, Integer> words, String start) throws Exception
    {
        List<Map.Entry<String, Integer>> found = inOrder(words).stream().filter(word -> word.getKey().startsWith(start)).collect(Collectors.toList());
        long entries = found.stream().mapToLong(Map.Entry::getValue).sum();
        StartCounts.Counts stored = counts.find(path, utf8(start));
        if (entries < StartCounts.MIN_ENTRIES)
        {
            assertThat(stored).as(start).isNull();
            return;
        }
        assertThat(stored).as(start).isNotNull();
        assertThat(stored.found).as(start).isEqualTo(found.size());
        assertThat(stored.rowsOfRare).as(start).isEqualTo(found.stream().mapToLong(Map.Entry::getValue).filter(count -> count <= 128).sum());
        BitSet rows = new BitSet(ROWS);
        for (Map.Entry<String, Integer> word : found)
        {
            for (int i = 0; i < word.getValue(); i++)
                rows.set(row(word.getKey(), i));
        }
        assertThat(stored.rows).as(start).isEqualTo(rows.cardinality());
        for (int i = 0; i < stored.words.size(); i++)
            assertThat(stored.documents[i]).as(start).isEqualTo(words.get(new String(stored.words.get(i), StandardCharsets.UTF_8)));
        List<String> kept = stored.words.stream().map(word -> new String(word, StandardCharsets.UTF_8)).collect(Collectors.toList());
        int next = found.stream().filter(word -> !kept.contains(word.getKey())).mapToInt(Map.Entry::getValue).max().orElse(0);
        assertThat(stored.next).as(start).isEqualTo(next);
        // beside a word that is too long to be stored, those with fewer rows needn't be there
        if (found.stream().allMatch(word -> utf8(word.getKey()).length <= StartCounts.MAX_WORD_BYTES))
        {
            assertThat(kept).as(start).isEqualTo(found.stream()
                                                      .sorted(Collections.reverseOrder(Map.Entry.comparingByValue()))
                                                      .limit(StartCounts.WORDS)
                                                      .map(Map.Entry::getKey)
                                                      .collect(Collectors.toList()));
        }
    }

    private static void addWord(StartCounts.Writer writer, byte[] bytes, int start, int rows) throws Exception
    {
        writer.startWord(0, bytes, 0, start, bytes.length);
        for (int row = 0; row < rows; row++)
            writer.addRow(row);
        writer.endWord(bytes, 0, bytes.length, rows);
    }

    @Test
    public void testWordsOfMembers() throws Exception
    {
        ByteBuffersDirectory directory = new ByteBuffersDirectory();
        try (IndexOutput output = directory.createOutput("starts", IOContext.DEFAULT); IndexOutput meta = directory.createOutput("meta", IOContext.DEFAULT))
        {
            StartCounts.Writer writer = new StartCounts.Writer(output, 100_000);
            for (String member : new String[]{ "color", "colors", "x".repeat(300) })
            {
                byte[] key = MemberWords.key(member);
                addWord(writer, key, key.length, 100_000);
                for (String word : new String[]{ "red", "rose" })
                {
                    byte[] bytes = Bytes.concat(key, word.getBytes(StandardCharsets.UTF_8));
                    addWord(writer, bytes, key.length, 1000 * member.length());
                }
            }
            writer.finish();
            writer.writeFirstKeys(meta);
        }
        try (IndexInput meta = directory.openInput("meta", IOContext.DEFAULT);
             StartCounts counts = new StartCounts(directory.openInput("starts", IOContext.DEFAULT), StartCounts.readFirstKeys(meta)))
        {
            assertThat(counts.find(0, Bytes.concat(MemberWords.key("color"), new byte[]{ 'r' })).documents).containsExactly(5000, 5000);
            assertThat(counts.find(0, Bytes.concat(MemberWords.key("color"), new byte[]{ 'r' })).rows).isEqualTo(5000);
            assertThat(counts.find(0, Bytes.concat(MemberWords.key("colors"), new byte[]{ 'r', 'e' })).documents).containsExactly(6000);
            assertThat(counts.find(0, new byte[]{ 'c' })).isNull();
            assertThat(counts.find(0, Bytes.concat(MemberWords.key("x".repeat(300)), new byte[]{ 'r' }))).isNull();
        }
    }

    @Test
    public void testRandomWords() throws Exception
    {
        Random random = new Random(3);
        for (int round = 0; round < 60; round++)
        {
            List<Map<String, Integer>> paths = List.of(new TreeMap<>(), new TreeMap<>(), new TreeMap<>());
            int most = round % 3 == 0 ? 50 : 5000;
            for (Map<String, Integer> words : paths)
            {
                for (int i = random.nextInt(round % 4 == 0 ? 20 : 3000); i > 0; i--)
                {
                    StringBuilder word = new StringBuilder();
                    for (int letters = 1 + random.nextInt(6); letters > 0; letters--)
                        word.append(CHARACTERS[random.nextInt(CHARACTERS.length)]);
                    if (random.nextInt(50) == 0)
                        word.append("x".repeat(random.nextInt(600)));
                    // with many equal counts
                    words.put(word.toString(), 1 + (int) (most * Math.pow(random.nextDouble(), 6)));
                }
            }
            try (StartCounts counts = write(paths))
            {
                for (int path = 0; path < paths.size(); path++)
                {
                    for (String first : CHARACTERS)
                    {
                        assertCounts(counts, path, paths.get(path), first);
                        for (String second : CHARACTERS)
                        {
                            assertCounts(counts, path, paths.get(path), first + second);
                            for (String third : CHARACTERS)
                                assertCounts(counts, path, paths.get(path), first + second + third);
                        }
                    }
                }
                assertThat(counts.find(3, utf8("ab"))).isNull();
            }
        }
    }

    /**
     * The words have just enough rows, or one too few.
     */
    @Test
    public void testFewestEntries() throws Exception
    {
        Map<String, Integer> words = new TreeMap<>(Map.of("aba", 1000, "abb", 1047, "bba", 1000, "bbb", 1048, "c", 9000, "cc", 9000));
        try (StartCounts counts = write(List.of(words)))
        {
            for (String start : List.of("ab", "bb", "cc", "aba", "bbb"))
                assertCounts(counts, 0, words, start);
            assertThat(counts.find(0, utf8("ab"))).isNull();
            assertThat(counts.find(0, utf8("bb")).found).isEqualTo(2);
            assertThat(counts.find(0, utf8("cc")).next).isZero();
        }
    }

    /**
     * The best words of some nodes, each with segments and words in memory, give the weights that all words give, or it is known that they may not.
     */
    @Test
    public void testNodesWithOtherWords() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "a", "b");
        Random random = new Random(8);
        int known = 0;
        for (int round = 0; round < 120; round++)
        {
            TextQuery query = paths.query("co", Map.of("a", 2f, "b", 1f), new TextQuery.Options(true, 0, 1, false, true, null, round % 3 == 0, 0, false));
            assertThat(query.hasStoredCounts()).isTrue();
            int words = 1 + random.nextInt(round % 2 == 0 ? 12 : round % 4 == 1 ? 200 : 1500);
            // in some rounds each part has its own frequent words
            boolean isEven = random.nextInt(3) > 0;
            List<TextIndex> opened = new ArrayList<>();
            TextStatistics ofAll = null;
            TextStatistics ofBest = null;
            // of replicas with the same rows, except for some that these lack
            List<TextStatistics> othersOfAll = new ArrayList<>();
            List<TextStatistics> othersOfBest = new ArrayList<>();
            boolean hasReplicas = random.nextInt(3) == 0;
            for (int node = 1 + random.nextInt(4); node > 0; node--)
            {
                List<TextIndex> all = new ArrayList<>();
                List<TextIndex> replica = new ArrayList<>();
                for (int part = 1 + random.nextInt(4); part > 0; part--)
                {
                    int shift = isEven ? 0 : random.nextInt(words);
                    TextBatch batch = new TextBatch(paths);
                    List<TextDocument> documents = new ArrayList<>();
                    int rows = 1 + random.nextInt(random.nextInt(3) == 0 ? 3000 : 300);
                    for (int row = 0; row < rows; row++)
                    {
                        StringBuilder text = new StringBuilder("x");
                        for (int i = random.nextInt(6); i > 0; i--)
                            text.append(" co").append(Integer.toString((shift + (int) (words * Math.pow(random.nextDouble(), 2))) % words, 26));
                        documents.add(Texts.document(paths, "{\"" + (random.nextInt(4) == 0 ? "b" : "a") + "\": \"" + text + "\"}"));
                        batch.add(row, documents.get(row));
                    }
                    all.add(random.nextInt(4) == 0 ? new Texts.CountedWords(documents) : segment(paths, batch));
                    if (hasReplicas)
                    {
                        TextBatch some = new TextBatch(paths);
                        for (int row = 0; row < rows; row++)
                            some.add(row, documents.get(random.nextInt(10) == 0 ? 0 : row));
                        replica.add(segment(paths, some));
                    }
                }
                opened.addAll(all);
                opened.addAll(replica);
                TextStatistics walked = TextStatistics.of(query, all, steps -> {});
                TextStatistics best = bestWords(query, all);
                if (hasReplicas)
                {
                    othersOfAll.add(TextStatistics.of(query, replica, steps -> {}));
                    othersOfBest.add(bestWords(query, replica));
                }
                if (ofAll == null)
                {
                    ofAll = walked;
                    ofBest = best;
                }
                else
                {
                    ofAll.add(walked);
                    ofBest.add(best);
                }
            }
            for (int i = 0; i < othersOfAll.size(); i++)
            {
                ofAll.addUnknownTerms(othersOfAll.get(i));
                ofBest.addUnknownTerms(othersOfBest.get(i));
            }
            assertThat(ofBest.stepsOfAllWords()).isEqualTo(ofAll.stepsOfAllWords());
            // the words of several segments can be more than those of each one
            if (ofBest.needsChoice(query))
                assertThat(ofAll.needsChoice(query)).as("round " + round).isTrue();
            if (ofBest.isBestKnown(!query.isCrossFields()))
            {
                known++;
                RankedText expected = RankedText.of(query, ofAll, true);
                RankedText found = RankedText.of(query, ofBest, true);
                for (TextIndex index : opened)
                    assertThat(weights(found, index)).as("round " + round).isEqualTo(weights(expected, index));
            }
            for (TextIndex index : opened)
            {
                if (index instanceof TextSegment)
                    ((TextSegment) index).close();
            }
        }
        // in the others the nodes have too different words
        assertThat(known).isBetween(60, 119);
    }

    /**
     * A word that only another replica has named changes nothing at a path where neither has it.
     */
    @Test
    public void testWordOfAnotherReplicaAtOnePath() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "a", "b");
        TextQuery query = paths.query("co", Map.of("a", 1f, "b", 1f), Texts.options(true, 0, true));
        TextStatistics all = null;
        for (int replica = 0; replica < 2; replica++)
        {
            TextBatch batch = new TextBatch(paths);
            for (int row = 0; row < 1000; row++)
            {
                StringBuilder text = new StringBuilder(row < 900 ? "cola" : "x");
                for (int word = 0; row < 20 && word < 20; word++)
                    text.append(" co").append((char) ('a' + word)).append('y');
                if (replica == 1 && row < 60)
                    text.append(" cozy");
                batch.add(row, Texts.document(paths, "{\"a\": \"x\", \"b\": \"" + text + "\"}"));
            }
            try (TextSegment segment = segment(paths, batch))
            {
                TextStatistics ofReplica = TextStatistics.ofStart(query, List.of(segment), new WordsAhead(List.of(), null, new RepeatableWork(steps -> {})), steps -> {});
                if (all == null)
                    all = ofReplica;
                else
                    all.addUnknownTerms(ofReplica);
            }
        }
        assertThat(all.terms(0)).containsKey(utf8("cozy"));
        assertThat(all.isBestKnown(true)).isTrue();
    }

    /**
     * The best word of all is known, but not the best one of the second path.
     */
    @Test
    public void testBestWordOfEachPath() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "a", "b");
        TextQuery query = paths.query("co", Map.of("a", 1f, "b", 1f), Texts.options(true, 0, true));
        TextStatistics all = null;
        for (String best : new String[]{ "cold", "cook" })
        {
            List<TextDocument> documents = new ArrayList<>();
            for (int i = 0; i < 1000; i++)
            {
                StringBuilder text = new StringBuilder("x");
                // more words than a node names, of which each has fewer documents
                for (int word = 0; i < 20 && word < 20; word++)
                    text.append(" co").append((char) ('a' + word)).append(best);
                documents.add(Texts.document(paths, "{\"a\": \"coat\", \"b\": \"" + text + (i < 50 ? " " + best : "") + "\"}"));
            }
            TextBatch batch = new TextBatch(paths);
            for (int row = 0; row < documents.size(); row++)
                batch.add(row, documents.get(row));
            try (TextSegment segment = segment(paths, batch))
            {
                TextStatistics ofNode = TextStatistics.ofStart(query, List.of(segment), new WordsAhead(List.of(), null, new RepeatableWork(steps -> {})), steps -> {});
                assertThat(ofNode.isBestKnown(true)).isTrue();
                if (all == null)
                    all = ofNode;
                else
                    all.add(ofNode);
            }
        }
        assertThat(all.isBestKnown(false)).isTrue();
        assertThat(all.isBestKnown(true)).isFalse();
    }

    private static TextStatistics bestWords(TextQuery query, List<TextIndex> all) throws Exception
    {
        TextStatistics best = TextStatistics.ofStart(query, all, new WordsAhead(List.of(), null, new RepeatableWork(steps -> {})), steps -> {});
        return Texts.copy(best == null ? TextStatistics.of(query, all, steps -> {}) : best, TextStatistics.serializer);
    }

    /**
     * The node that counts has a word at one path, too rare to be named. Another replica has more rows with it at the other path, which don't count.
     */
    @Test
    public void testWordOfAnotherReplica() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "a", "b");
        TextQuery query = paths.query("co", Map.of("a", 1f, "b", 1f), Texts.options(true, 0, true));
        List<TextBatch> replicas = List.of(new TextBatch(paths), new TextBatch(paths));
        for (int replica = 0; replica < 2; replica++)
        {
            for (int row = 0; row < 1000; row++)
            {
                String ofA = replica == 1 && row < 900 ? "cozy" : "x";
                String ofB = row == 0 ? "cozy" : row < 500 ? "cola corn cost code" : "x";
                replicas.get(replica).add(row, Texts.document(paths, "{\"a\": \"" + ofA + "\", \"b\": \"" + ofB + "\"}"));
            }
        }
        try (TextSegment counted = segment(paths, replicas.get(0)); TextSegment other = segment(paths, replicas.get(1)))
        {
            TextStatistics all = TextStatistics.of(query, List.of(counted), steps -> {});
            all.addUnknownTerms(TextStatistics.of(query, List.of(other), steps -> {}));
            assertThat(all.terms(0).get(utf8("cozy"))).containsExactlyInAnyOrder(0, 1);

            WordsAhead ahead = new WordsAhead(List.of(), null, new RepeatableWork(steps -> {}));
            TextStatistics best = TextStatistics.ofStart(query, List.of(counted), ahead, steps -> {});
            assertThat(best.isBestKnown(false)).isTrue();
            best.addUnknownTerms(TextStatistics.ofStart(query, List.of(other), ahead, steps -> {}));
            assertThat(best.isBestKnown(false)).isFalse();
        }
    }

    /**
     * Each path has frequent words of its own, which would have to be looked up at all others.
     */
    @Test
    public void testManyPathsWithOtherWords() throws Exception
    {
        String[] names = IntStream.range(0, 16).mapToObj(path -> "p" + (char) ('a' + path)).toArray(String[]::new);
        TextPaths paths = Texts.paths("whitespace", names);
        TextQuery query = paths.query("co", Arrays.stream(names).collect(Collectors.toMap(name -> name, name -> 1f)), Texts.options(true, 0, true));
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < 200; row++)
        {
            // four frequent ones, and fifty others
            int number = row < 100 ? row % 4 : row % 50 + 4;
            batch.add(row, Texts.document(paths, Arrays.stream(names).map(name -> "\"" + name + "\": \"co" + name + number + "\"").collect(Collectors.joining(", ", "{", "}"))));
        }
        try (TextSegment segment = segment(paths, batch))
        {
            List<TextIndex> all = Collections.nCopies(20, segment);
            long[] steps = new long[1];
            assertThat(TextStatistics.ofStart(query, all, new WordsAhead(List.of(), null, new RepeatableWork(more -> {})), more -> steps[0] += more)).isNull();
            // a look-up of what was typed, one of the counts, and a few others in each segment at each path
            assertThat(steps[0]).isLessThan(20 * 16 * 12 * SearchSteps.LOOKUP);

            // they end at the limit for words, and not with an error at the one of the search
            long[] spent = new long[1];
            SearchLimit limit = new SearchLimit()
            {
                @Override
                public void spend(int more)
                {
                    spent[0] += more;
                    assertThat(spent[0]).isLessThan(steps[0] * 9 / 10);
                }

                @Override
                public boolean spendOnWords(int more, int matching)
                {
                    spend(more);
                    return spent[0] < steps[0] * 2 / 3;
                }
            };
            assertThat(TextStatistics.ofStart(query, all, new WordsAhead(List.of(), null, new RepeatableWork(limit)), limit)).isNull();
        }
    }

    /**
     * Each segment has words of its own, so the best ones of all would have to be looked up in all others.
     */
    @Test
    public void testManySegmentsWithOtherWords() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "a");
        TextQuery query = paths.query("co", Map.of("a", 1f), Texts.options(true, 0, true));
        List<TextIndex> all = new ArrayList<>();
        try
        {
            for (int segment = 0; segment < 60; segment++)
            {
                TextBatch batch = new TextBatch(paths);
                for (int row = 0; row < 2100; row++)
                    batch.add(row, Texts.document(paths, "{\"a\": \"co" + segment + "x" + row % 10 + "\"}"));
                all.add(segment(paths, batch));
            }
            long[] steps = new long[2];
            TextStatistics.of(query, all, more -> steps[0] += more);
            assertThat(TextStatistics.ofStart(query, all, new WordsAhead(List.of(), null, new RepeatableWork(more -> {})), more -> steps[1] += more)).isNull();
            assertThat(steps[1]).isLessThan(steps[0]);
        }
        finally
        {
            for (TextIndex segment : all)
                ((TextSegment) segment).close();
        }
    }

    private static TextSegment segment(TextPaths paths, TextBatch batch) throws Exception
    {
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, batch.rows(), CheckedSources.of(List.of(batch), steps -> {}), List.of(row -> row), steps -> {});
        return TextSegment.open(files, paths);
    }

    private static List<String> weights(RankedText ranked, TextIndex index) throws Exception
    {
        return ranked.termsIn(index, steps -> {}).get(0).stream()
                     .map(term -> term.path() + new String(term.bytes(), StandardCharsets.UTF_8) + '=' + term.weight())
                     .collect(Collectors.toList());
    }

    @Test
    public void testStartsThatAreStored()
    {
        for (String start : List.of("a", "字", "ab", "字字", "abc", "\uD83D\uDE00é\uD83D\uDE00"))
            assertThat(StartCounts.canHave(utf8(start), 0)).as(start).isTrue();
        for (String start : List.of("", "abcd"))
            assertThat(StartCounts.canHave(utf8(start), 0)).as(start).isFalse();
    }
}
