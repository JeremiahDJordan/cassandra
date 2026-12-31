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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.annotation.Nullable;

import org.junit.Test;

import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.text.TextPaths.Definition;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares the rows that the positions of the words give with those whose documents have the phrase.
 */
public class PhraseSearchTest
{
    private static final SearchLimit UNLIMITED = steps -> {};
    /** Two forms of a word with a hyphen at one place. */
    private static final String SYNONYMS = "{\"tokenizer\": {\"name\": \"whitespace\"}, \"filters\": [{\"name\": \"wordDelimiterGraph\", " +
                                           "\"args\": {\"generateWordParts\": \"0\", \"catenateAll\": \"1\", \"preserveOriginal\": \"1\"}}]}";
    private static final String[] WORDS = { "red", "red", "shoe", "shoes", "the", "and", "wi-fi", "wifi", "new" };

    private final long seed = System.nanoTime();
    private final Random random = new Random(seed);

    @Test
    public void testRandomPhrases() throws Exception
    {
        for (String analyzer : List.of("standard", "english", SYNONYMS))
        {
            TextPaths paths = new TextPaths(List.of(new Definition("title", analyzer, null).withPositions(),
                                                    new Definition("plain", analyzer, null),
                                                    new Definition("attr.*", analyzer, null).withPositions(),
                                                    new Definition("all", analyzer, null, false, List.of("title", "attr.a")).withPositions()));
            for (int rows : new int[]{ 1, 40, 3000 })
            {
                List<JsonValue> documents = new ArrayList<>();
                for (int i = 0; i < rows; i++)
                    documents.add(document("{\"title\": " + texts() + ", \"plain\": " + texts() + ", \"attr\": {\"a\": " + texts() + ", \"b\": " + texts() + "}}"));
                List<Phrase> phrases = new ArrayList<>();
                for (int i = 0; i < 60; i++)
                    phrases.add(new Phrase(List.of("title", "attr.a", "attr.b", "all").get(random.nextInt(4)), words(1 + random.nextInt(4)), random.nextInt(4)));
                check(paths, documents, phrases);
            }
            assertThat(paths.phrase("red shoe", "plain", 0).exact()).isNull();
            for (String path : List.of("title", "attr.a", "attr.b", "all"))
                assertThat(paths.phrase("red shoe", path, 3).exact()).as(path).isNotNull();
        }
    }

    /**
     * Two strings of an array are 256 places apart, so a phrase that is as wide could go from one into the next.
     */
    @Test
    public void testPhrasesAsWideAsTheGapBetweenStrings() throws Exception
    {
        TextPaths paths = Texts.paths("english", "title");
        List<JsonValue> documents = new ArrayList<>();
        for (int between : new int[]{ 0, 1, 153, 154, 155, 156, 254, 255, 256, 257 })
            documents.add(document("{\"title\": \"red" + " the".repeat(between) + " shoes\"}"));
        documents.add(document("{\"title\": [\"red\", \"shoes\"]}"));
        documents.add(document("{\"title\": [\"red the\", \"the shoes\"]}"));
        documents.add(document("{\"title\": [\"red\", \"\", 1, \"shoes\"]}"));
        documents.add(document("{\"title\": [\"shoes\", \"red\"]}"));
        List<Phrase> phrases = new ArrayList<>();
        for (int width : new int[]{ 254, 255, 256, 257 })
        {
            for (int slop : new int[]{ 0, 1, 99, 100 })
            {
                Phrase phrase = new Phrase("title", "red" + " the".repeat(width - slop - 1) + " shoes", slop);
                assertThat(paths.phrase(phrase.words, "title", slop).exact() != null).as("%s places, slop %s", width - slop, slop).isEqualTo(width < 256);
                phrases.add(phrase);
            }
        }
        check(paths, documents, phrases);
    }

    /**
     * Their positions don't fit beside the rows.
     */
    @Test
    public void testManyOccurrences() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "title");
        List<JsonValue> documents = new ArrayList<>();
        for (int row = 0; row < 400; row++)
            documents.add(document("{\"title\": \"" + "red x ".repeat(row % 5 == 0 ? 3000 : row % 7) + (row % 3 == 0 ? "red shoes" : "shoes red") + "\"}"));
        // so far from the start that the only position of a word takes four bytes
        documents.add(document("{\"title\": [" + "\"x\", ".repeat(8300) + "\"far red shoes\"]}"));
        check(paths, documents, List.of(new Phrase("title", "far red shoes", 0), new Phrase("title", "red far", 0), new Phrase("title", "red shoes", 0), new Phrase("title", "x red shoes", 0), new Phrase("title", "x shoes red", 0), new Phrase("title", "x x", 1)));
    }

    /**
     * A filter stops at the first match, so a long phrase takes no more of the limit on work with slop than without.
     */
    @Test
    public void testWorkOfLongPhrases() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "title");
        MemoryText text = new MemoryText(paths);
        for (int row = 0; row < 3; row++)
            text.add(paths.document(document("{\"title\": \"" + "red ".repeat(2000) + "\"}")));
        try (TextSegment flushed = write(paths, 3, List.of(text), List.of(row -> row)))
        {
            for (boolean isFlushed : new boolean[]{ false, true })
            {
                long[] steps = new long[2];
                for (int slop = 0; slop < 2; slop++)
                {
                    int place = slop;
                    TextQuery phrase = paths.phrase("red ".repeat(200), "title", slop).exact();
                    SearchLimit counted = spent -> steps[place] += spent;
                    checkRows(() -> isFlushed ? flushed.rows(phrase, counted) : text.rows(phrase, counted), List.of(0, 1, 2), isFlushed ? "on disk" : "in memory");
                }
                assertThat(steps[1]).isLessThan(2 * steps[0]);
            }
        }
    }

    /**
     * Phrases inside arrays of objects match within one element and never across two elements.
     */
    @Test
    public void testPhrasesInArraysOfObjects() throws Exception
    {
        TextPaths paths = new TextPaths(List.of(new Definition("reviews.text", "english", null).withPositions(),
                                                new Definition("orders.items.note", "english", null).withPositions(),
                                                new Definition("attrs.*", "english", null).withPositions(),
                                                new Definition("all", "english", null, false, List.of("reviews.text", "orders.items.*")).withPositions()));
        List<JsonValue> documents = List.of(
            document("{\"reviews\": [{\"text\": \"red shoes\"}, {\"text\": \"blue hat\"}]}"),
            document("{\"reviews\": [{\"text\": \"red\"}, {\"text\": \"shoes\"}]}"),
            document("{\"reviews\": [{\"text\": [\"red\", \"shoes\"]}, {\"text\": \"red running shoes\"}]}"),
            document("{\"orders\": [{\"items\": [{\"note\": \"red\"}, {\"note\": \"shoes\"}]}, {\"items\": [{\"note\": \"red shoes\"}]}]}"),
            document("{\"orders\": [{\"items\": [{\"note\": \"red\"}]}, {\"items\": [{\"note\": \"shoes\"}]}]}"),
            document("{\"attrs\": [{\"text\": \"red\"}, {\"text\": \"shoes\"}]}"),
            document("{\"attrs\": [{\"text\": \"red shoes\"}, {\"text\": \"blue\"}]}"),
            document("{\"attrs\": [{\"0\": \"other\"}, {\"0\": \"red shoes\"}]}")
        );
        List<Phrase> phrases = List.of(
            new Phrase("reviews.text", "red shoes", 0, List.of(0)),
            new Phrase("reviews.text", "red shoes", 1, List.of(0, 2)),
            new Phrase("reviews.text", "red shoes", 100, List.of(0, 2)),
            new Phrase("reviews.text", "shoes blue", 100, List.of()),
            new Phrase("orders.items.note", "red shoes", 0, List.of(3)),
            new Phrase("orders.items.note", "red shoes", 100, List.of(3)),
            new Phrase("attrs.text", "red shoes", 0, List.of(6)),
            new Phrase("attrs.text", "red shoes", 100, List.of(6)),
            new Phrase("attrs.0", "red shoes", 0, List.of(7)),
            new Phrase("all", "red shoes", 0, List.of(0, 3)),
            new Phrase("all", "red shoes", 100, List.of(0, 2, 3))
        );
        check(paths, documents, phrases);
    }

    private void check(TextPaths paths, List<JsonValue> documents, List<Phrase> phrases) throws Exception
    {
        MemoryText text = new MemoryText(paths);
        for (JsonValue document : documents)
            text.add(paths.document(document));
        int rows = documents.size();
        List<Integer> order = IntStream.range(0, rows).boxed().collect(Collectors.toList());
        Collections.shuffle(order, random);
        try (TextSegment flushed = write(paths, rows, List.of(text), List.of(row -> row));
             TextSegment shuffled = write(paths, rows, List.of(flushed), List.of(new RowMap()
             {
                 @Override
                 public int outputRow(int row)
                 {
                     return order.get(row);
                 }

                 @Override
                 public boolean isAscending()
                 {
                     return false;
                 }
             }));
             TextSegment merged = write(paths, 2 * rows, List.of(shuffled, flushed), List.of(row -> 2 * row, row -> row % 5 == 0 ? RowMap.DROPPED : 2 * row + 1)))
        {
            for (Phrase of : phrases)
            {
                String description = of + ", seed " + seed;
                TextPhrase phrase = paths.phrase(of.words, of.path, of.slop);
                if (phrase == null || phrase.exact() == null)
                    continue;
                List<Integer> expected = new ArrayList<>();
                List<Integer> expectedAfterShuffle = new ArrayList<>();
                List<Integer> expectedAfterMerge = new ArrayList<>();
                for (int row = 0; row < rows; row++)
                {
                    if (!paths.hasPhrase(documents.get(row), phrase, words -> {}))
                        continue;
                    expected.add(row);
                    expectedAfterShuffle.add(order.get(row));
                    expectedAfterMerge.add(2 * order.get(row));
                    if (row % 5 != 0)
                        expectedAfterMerge.add(2 * row + 1);
                }
                if (of.expected != null)
                    assertThat(expected).as("hasPhrase, " + description).isEqualTo(of.expected);
                Collections.sort(expectedAfterShuffle);
                Collections.sort(expectedAfterMerge);
                checkRows(() -> text.rows(phrase.exact(), UNLIMITED), expected, "in memory, " + description);
                checkRows(() -> flushed.rows(phrase.exact(), UNLIMITED), expected, "on disk, " + description);
                checkRows(() -> shuffled.rows(phrase.exact(), UNLIMITED), expectedAfterShuffle, "in another order, " + description);
                checkRows(() -> merged.rows(phrase.exact(), UNLIMITED), expectedAfterMerge, "merged, " + description);
            }
        }
    }

    private interface Rows
    {
        RowIterator open() throws Exception;
    }

    private void checkRows(Rows rows, List<Integer> expected, String description) throws Exception
    {
        List<Integer> found = new ArrayList<>();
        RowIterator all = rows.open();
        for (int row = all.next(); row != RowIterator.END; row = all.next())
            found.add(row);
        assertThat(found).as(description).isEqualTo(expected);

        RowIterator some = rows.open();
        for (int target = random.nextInt(10); ; target += 1 + random.nextInt(300))
        {
            int from = target;
            int next = expected.stream().filter(row -> row >= from).findFirst().orElse(RowIterator.END);
            assertThat(some.advance(target)).as(description).isEqualTo(next);
            if (next == RowIterator.END)
                break;
            target = next;
        }
    }

    private static TextSegment write(TextPaths paths, int rows, List<TextSource> sources, List<RowMap> maps) throws Exception
    {
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(sources, UNLIMITED), maps, UNLIMITED);
        return TextSegment.open(files, paths);
    }

    private static JsonValue document(String json) throws Exception
    {
        return DocumentParser.parse(ByteBufferUtil.bytes(json), 100, DocumentParser.UNLIMITED_VALUES).root();
    }

    /**
     * @return a string or an array of them
     */
    private String texts()
    {
        if (random.nextInt(3) > 0)
            return '"' + words(random.nextInt(8)) + '"';
        return Stream.generate(() -> '"' + words(random.nextInt(4)) + '"').limit(random.nextInt(5)).collect(Collectors.joining(", 1, ", "[", "]"));
    }

    private String words(int count)
    {
        return Stream.generate(() -> WORDS[random.nextInt(WORDS.length)]).limit(count).collect(Collectors.joining(" "));
    }

    private static final class Phrase
    {
        private final String path;
        private final String words;
        private final int slop;
        @Nullable
        private final List<Integer> expected;

        private Phrase(String path, String words, int slop)
        {
            this(path, words, slop, null);
        }

        private Phrase(String path, String words, int slop, @Nullable List<Integer> expected)
        {
            this.path = path;
            this.words = words;
            this.slop = slop;
            this.expected = expected;
        }

        @Override
        public String toString()
        {
            return path + ": " + words + ", slop " + slop;
        }
    }
}
