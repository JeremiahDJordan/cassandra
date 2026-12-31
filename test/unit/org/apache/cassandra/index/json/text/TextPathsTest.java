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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.text.TextPaths.Definition;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ObjectSizes;
import org.apache.lucene.util.SmallFloat;

import static org.apache.cassandra.index.json.text.Texts.document;
import static org.apache.cassandra.index.json.text.Texts.paths;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class TextPathsTest
{
    private final TextPaths standard = paths("standard", "t", "a.b", "a.0.c");

    private static void assertText(TextDocument.Text text, int length, String... wordsWithFrequency)
    {
        assertThat(IntStream.range(0, text.size())
                            .mapToObj(i -> new String(text.word(i), StandardCharsets.UTF_8) + ':' + text.frequency(i))
                            .collect(Collectors.toList())).containsExactly(wordsWithFrequency);
        assertThat(text.length()).isEqualTo(length);
    }

    @Test
    public void testWords()
    {
        TextDocument document = document(standard, "{\"t\": \"Red shoes, RED laces\", \"a\": {\"b\": \"x\"}}");
        assertText(document.text(0), 4, "laces:1", "red:2", "shoes:1");
        assertText(document.text(1), 1, "x:1");
        assertThat(document.text(2)).isNull();
        assertThat(document.text(0).frequency("red".getBytes())).isEqualTo(2);
        assertThat(document.text(0).frequency("green".getBytes())).isZero();
    }

    @Test
    public void testOrderIsThatOfTheBytes()
    {
        // as UTF-16 the letter outside of the basic plane comes before the one from the private use area
        TextDocument document = document(paths("whitespace", "t"), "{\"t\": \"\uE000 \uD835\uDD38 \u00e9 z\"}");
        assertText(document.text(0), 4, "z:1", "\u00e9:1", "\uE000:1", "\uD835\uDD38:1");
    }

    @Test
    public void testDocumentsWithoutAWord()
    {
        for (String json : List.of("{}", "{\"t\": \"\"}", "{\"t\": \"!? ,\"}", "{\"t\": null}", "{\"t\": 12}", "{\"t\": true}",
                                   "{\"t\": {\"b\": \"x\"}}", "{\"t\": []}", "{\"t\": [1, null, [\"x\"], {\"t\": \"x\"}]}", "{\"a\": \"x\"}",
                                   "{\"t\": {\"$date\": 1}}", "{\"t\": {\"$uuid\": \"8f3e5b9a-1c2d-4e5f-8a9b-0c1d2e3f4a5b\"}}"))
            assertThat(document(standard, json)).as(json).isNull();
        assertThat(document(paths("english", "t"), "{\"t\": \"the and of\"}")).isNull();
        // the keyword analyzer makes a word of an empty string
        assertThat(document(paths("keyword", "t"), "{\"t\": \"\"}")).isNull();
    }

    @Test
    public void testArrays()
    {
        assertText(document(standard, "{\"t\": [\"red shoes\", 1, \"red\", [\"no\"], \"\"]}").text(0), 3, "red:2", "shoes:1");
        TextDocument both = document(standard, "{\"a\": [{\"c\": \"x y\", \"b\": \"no\"}]}");
        assertText(both.text(1), 1, "no:1");
        assertText(both.text(2), 2, "x:1", "y:1");
        assertText(document(standard, "{\"a\": [{\"b\": \"x\"}]}").text(1), 1, "x:1");
        assertThat(document(standard, "{\"a\": [{\"b\": \"x\"}]}").text(2)).isNull();
    }

    @Test
    public void testArraysOfObjects() throws Exception
    {
        TextPaths paths = new TextPaths(List.of(new Definition("reviews.text", "standard", null).withPositions(),
                                                new Definition("reviews.0.text", "standard", null).withPositions(),
                                                new Definition("orders.items.note", "standard", null).withPositions(),
                                                new Definition("attrs.*", "standard", null).withPositions(),
                                                new Definition("all", "standard", null, false, List.of("reviews.text", "orders.items.note", "attrs.*")).withPositions()));

        // single element, several elements, mixed types, nested array of objects ignored, array of strings kept
        TextDocument one = document(paths, "{\"reviews\": [{\"text\": \"nice shoe\"}]}");
        assertText(one.text(0), 2, "nice:1", "shoe:1");
        assertText(one.text(1), 2, "nice:1", "shoe:1");

        TextDocument several = document(paths, "{\"reviews\": [null, \"plain\", 5, [{\"text\": \"ignored\"}], {\"text\": \"nice\"}, {\"text\": [\"very\", \"bad\"]}, {\"other\": \"skip\"}]}");
        assertText(several.text(0), 3, "bad:1", "nice:1", "very:1");
        // reviews.0.text inspects only element 0 (which is null)
        assertThat(several.text(1)).isNull();

        TextDocument firstOnly = document(paths, "{\"reviews\": [{\"text\": \"first\"}, {\"text\": \"second\"}]}");
        assertText(firstOnly.text(0), 2, "first:1", "second:1");
        assertText(firstOnly.text(1), 1, "first:1");

        // empty array and arrays without matching objects
        for (String json : List.of("{\"reviews\": []}", "{\"reviews\": [null, \"text\", 1, []]}", "{\"reviews\": [{\"other\": \"x\"}]}"))
            assertThat(document(paths, json)).as(json).isNull();
        // nested array of objects is skipped by reviews.text and all, while reviews.0.text selects element 0 and traverses it
        TextDocument nested = document(paths, "{\"reviews\": [[{\"text\": \"nested\"}]]}");
        assertThat(nested.text(0)).isNull();
        assertText(nested.text(1), 1, "nested:1");
        assertThat(nested.text(4)).isNull();

        // two levels of arrays of objects
        TextDocument twoLevels = document(paths, "{\"orders\": [{\"items\": [{\"note\": \"fast\"}, null, {\"note\": [\"safe\", \"clean\"]}]}, {\"items\": {\"note\": \"packed\"}}]}");
        assertText(twoLevels.text(2), 4, "clean:1", "fast:1", "packed:1", "safe:1");

        // wildcard below an array of objects: same member across elements shares one key, recorded once
        TextDocument wildcard = document(paths, "{\"attrs\": [{\"text\": \"red\", \"size\": \"large\"}, {\"text\": \"blue\"}, null, \"skip\", [{\"text\": \"nested\"}]]}");
        assertText(wildcard.text(3), 3, "size\0:1", "size\0large:1", "text\0:1", "text\0blue:1", "text\0red:1");
        assertText(wildcard.text(4), 3, "blue:1", "large:1", "red:1");

        // wildcard below an array of objects skips members with a path of their own
        TextPaths withSibling = new TextPaths(List.of(new Definition("attrs.*", "english", null).withPositions(),
                                                      new Definition("attrs.own", "whitespace", null).withPositions()));
        TextDocument sibling = document(withSibling, "{\"attrs\": [{\"own\": \"Running\", \"text\": \"shoes\"}, {\"own\": \"Fast\", \"text\": \"red\"}]}");
        assertText(sibling.text(0), 2, "text\0:1", "text\0red:1", "text\0shoe:1");
        assertText(sibling.text(1), 2, "Fast:1", "Running:1");

        // sources collect scalars including numbers and booleans from array elements
        TextDocument collected = document(paths, "{\"reviews\": [{\"text\": \"nice\"}, {\"text\": 42}], \"attrs\": [{\"ok\": true, \"note\": \"fast\"}]}");
        assertText(collected.text(0), 1, "nice:1");
        assertText(collected.text(4), 4, "42:1", "fast:1", "nice:1", "true:1");

        // phrases match within one element and do not cross element boundaries
        JsonValue pair = DocumentParser.parse(ByteBufferUtil.bytes("{\"reviews\": [{\"text\": \"red shoes\"}, {\"text\": \"blue hat\"}], \"attrs\": [{\"text\": \"red shoes\"}, {\"text\": \"blue hat\"}]}"),
                                              100, DocumentParser.UNLIMITED_VALUES).root();
        assertThat(paths.hasPhrase(pair, paths.phrase("red shoes", "reviews.text", 0), n -> {})).isTrue();
        assertThat(paths.hasPhrase(pair, paths.phrase("blue hat", "reviews.text", 0), n -> {})).isTrue();
        assertThat(paths.hasPhrase(pair, paths.phrase("shoes blue", "reviews.text", 100), n -> {})).isFalse();
        assertThat(paths.hasPhrase(pair, paths.phrase("red shoes", "reviews.0.text", 0), n -> {})).isTrue();
        assertThat(paths.hasPhrase(pair, paths.phrase("blue hat", "reviews.0.text", 0), n -> {})).isFalse();
        assertThat(paths.hasPhrase(pair, paths.phrase("red shoes", "attrs.text", 0), n -> {})).isTrue();
        assertThat(paths.hasPhrase(pair, paths.phrase("blue hat", "attrs.text", 0), n -> {})).isTrue();
        assertThat(paths.hasPhrase(pair, paths.phrase("shoes blue", "attrs.text", 100), n -> {})).isFalse();
        assertThat(paths.hasPhrase(pair, paths.phrase("red shoes", "all", 0), n -> {})).isTrue();
        assertThat(paths.hasPhrase(pair, paths.phrase("shoes blue", "all", 100), n -> {})).isFalse();

        // repeated named steps through arrays of objects fit on a small stack
        int depth = 450;
        String deepPath = "a.".repeat(depth) + "text";
        TextPaths deepPaths = paths("standard", deepPath);
        String deep = "{\"a\":[".repeat(depth) + "{\"text\":\"deep\"}" + "]}".repeat(depth);
        JsonValue deepDoc = DocumentParser.parse(ByteBufferUtil.bytes(deep), 100, DocumentParser.UNLIMITED_VALUES).root();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(null, () -> {
            try
            {
                assertText(deepPaths.document(deepDoc).text(0), 1, "deep:1");
                assertThat(deepPaths.hasPhrase(deepDoc, deepPaths.phrase("deep", deepPath, 0), n -> {})).isTrue();
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        }, "small-stack", 256 << 10);
        thread.start();
        thread.join();
        assertThat(failure.get()).isNull();
    }

    @Test
    public void testLongWords()
    {
        TextPaths paths = paths("whitespace", "t");
        String longest = Strings.repeat("\u00e9", TextPaths.MAX_WORD_BYTES / 2);
        // whitespace cuts at 255 characters, keyword doesn't
        TextPaths keyword = paths("keyword", "t");
        assertText(document(keyword, "{\"t\": \"" + longest + "\"}").text(0), 1, longest + ":1");
        assertThat(document(keyword, "{\"t\": \"" + longest + "a\"}")).isNull();
        assertText(document(keyword, "{\"t\": [\"" + longest + "a\", \"b\"]}").text(0), 1, "b:1");
        assertThat(document(paths, "{\"t\": \"" + longest + "\"}").text(0).size()).isGreaterThan(1);
    }

    @Test
    public void testWordsAtOnePlaceCountOnceInTheLength()
    {
        TextPaths paths = paths("{\"tokenizer\": {\"name\": \"whitespace\"}, \"filters\": [{\"name\": \"wordDelimiterGraph\", "
                                + "\"args\": {\"generateWordParts\": \"0\", \"catenateAll\": \"1\", \"preserveOriginal\": \"1\"}}]}", "t");
        assertText(document(paths, "{\"t\": \"wi-fi router\"}").text(0), 2, "router:1", "wi-fi:1", "wifi:1");
    }

    /**
     * Each word is there once, with its frequency.
     */
    @Test
    public void testRepeatedWordsTakeNoMemory()
    {
        TextPaths paths = new TextPaths(List.of(new Definition("t", "whitespace", null)));
        long[] bytes = new long[2];
        for (int i = 0; i < 2; i++)
        {
            int repeats = i == 0 ? 1 : 50_000;
            TextDocument document = Texts.document(paths, "{\"t\": \"" + "red green blue red ".repeat(repeats) + "\"}");
            // before the look-ups, which put the words in order
            bytes[i] = ObjectSizes.measureDeep(document);
            assertThat(document.bytes()).isBetween(bytes[i] / 3, bytes[i]);
            TextDocument.Text text = document.text(0);
            assertThat(text.size()).isEqualTo(3);
            assertThat(text.frequency("red".getBytes(StandardCharsets.UTF_8))).isEqualTo(2 * repeats);
            assertThat(text.frequency("blue".getBytes(StandardCharsets.UTF_8))).isEqualTo(repeats);
            assertThat(text.length()).isEqualTo(TextDocument.decodedLength(SmallFloat.intToByte4(4 * repeats)));
        }
        assertThat(bytes[1]).isEqualTo(bytes[0]);
    }

    @Test
    public void testDifferentWordsWithTheSameHash()
    {
        Map<Integer, String> byHash = new HashMap<>();
        String[] same = null;
        for (int i = 0; same == null; i++)
        {
            String word = "w" + i;
            String other = byHash.put(MemoryText.hash(0, word.getBytes(StandardCharsets.UTF_8), 0, word.length()), word);
            if (other != null)
                same = new String[]{ other, word };
        }
        TextPaths paths = new TextPaths(List.of(new Definition("t", "whitespace", null)));
        TextDocument.Text text = document(paths, "{\"t\": \"" + same[0] + ' ' + same[1] + ' ' + same[1] + "\"}").text(0);
        assertThat(text.size()).isEqualTo(2);
        assertThat(text.frequency(same[0].getBytes(StandardCharsets.UTF_8))).isEqualTo(1);
        assertThat(text.frequency(same[1].getBytes(StandardCharsets.UTF_8))).isEqualTo(2);
    }

    /**
     * The table of the words grows several times.
     */
    @Test
    public void testManyDifferentWords()
    {
        TextPaths paths = new TextPaths(List.of(new Definition("t", "whitespace", null), new Definition("u", "whitespace", null)));
        StringBuilder all = new StringBuilder();
        for (int i = 0; i < 30_000; i++)
            all.append("word").append(i * 7919 % 10_000).append(' ');
        TextDocument document = Texts.document(paths, "{\"t\": \"" + all + "\", \"u\": \"word1 other\"}");
        long bytes = ObjectSizes.measureDeep(document);
        assertThat(document.bytes()).isBetween(bytes / 10 * 9, bytes);
        assertThat(document.text(0).size()).isEqualTo(10_000);
        for (int i = 0; i < 10_000; i++)
            assertThat(document.text(0).frequency(i)).isEqualTo(3);
        assertThat(document.text(1).size()).isEqualTo(2);
    }

    @Test
    public void testLength()
    {
        for (int length : new int[]{ 1, 40, 41, 155, 1000 })
        {
            TextDocument.Text text = document(standard, "{\"t\": \"" + Strings.repeat("w ", length) + "\"}").text(0);
            if (length <= 40)
                assertThat(text.length()).isEqualTo(length);
            else
                assertThat(text.length()).isBetween(length * 7 / 8, length);
            assertThat(TextDocument.decodedLength(text.encodedLength())).isEqualTo(text.length());
        }
    }

    @Test
    public void testHash()
    {
        byte[] hash = new TextPaths(List.of(new Definition("a", "standard", null), new Definition("b", "english", null))).hash();
        assertThat(new TextPaths(List.of(new Definition("a", null, "english"), new Definition("b", "english", "standard"))).hash()).isEqualTo(hash);
        assertThat(paths("standard", "a", "b").hash()).isNotEqualTo(hash);
        assertThat(new TextPaths(List.of(new Definition("b", "english", null), new Definition("a", "standard", null))).hash()).isNotEqualTo(hash);
        assertThat(paths("standard", "a").hash()).isNotEqualTo(paths("standard", "a", "b").hash());
    }

    /**
     * Each path uses the words of its own query analyzer in best_fields and most_fields, and endsInWord uses the typing analyzer when present.
     */
    @Test
    public void testSearchOfOnePathWithDifferentAnalyzers() throws Exception
    {
        TextPaths paths = new TextPaths(List.of(new Definition("title", "english", null, true, List.of()), new Definition("body", "standard", null)));
        assertThat(paths.endsInWord(0, "red a")).isTrue();
        assertThat(paths.endsInWord(0, "red a ")).isFalse();
        assertThat(paths.endsInWord(1, "red a")).isTrue();

        Map<String, Float> weights = new LinkedHashMap<>();
        weights.put("title", 1f);
        weights.put("body", 1f);
        List<TextDocument> docs = List.of(document(paths, "{\"title\": \"river\", \"body\": \"the river\"}"),
                                          document(paths, "{\"title\": \"river\", \"body\": \"the\"}"),
                                          document(paths, "{\"title\": \"blue\", \"body\": \"river\"}"));
        for (float share : new float[]{ 0, 1 })
        {
            TextQuery query = paths.query("the river", weights, new TextQuery.Options(true, 0, 0, false, false, null, false, share, true));
            TextScorer scorer = new TextScorer(RankedText.of(query, TextStatistics.of(query, List.of(new Texts.CountedWords(docs)), steps -> {}), false));
            assertThat(scorer.score(docs.get(0))).isNotNaN();
            assertThat(scorer.score(docs.get(1))).isNotNaN();
            assertThat(scorer.score(docs.get(2))).isNaN();
            if (share == 1)
                assertThat(scorer.score(docs.get(0))).isGreaterThan(scorer.score(docs.get(1)));
        }
    }

    @Test
    public void testInvalidOptions()
    {
        assertThatExceptionOfType(InvalidRequestException.class).isThrownBy(() -> paths("nonsense", "t"));
        assertThatExceptionOfType(InvalidRequestException.class).isThrownBy(() -> paths("{\"tokenizer\": {\"name\": \"nonsense\"}}", "t"));
    }
}
