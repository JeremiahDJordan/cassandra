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
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.json.text.TextPaths.Definition;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ObjectSizes;

import static org.apache.cassandra.index.json.text.Texts.document;
import static org.apache.cassandra.index.json.text.Texts.options;
import static org.apache.cassandra.index.json.text.Texts.paths;
import static org.apache.cassandra.index.json.text.Texts.typingPaths;
import static org.apache.cassandra.index.json.text.Texts.words;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

public class TextQueryTest
{
    private static final String SYNONYMS = "{\"tokenizer\": {\"name\": \"whitespace\"}, \"filters\": [{\"name\": \"wordDelimiterGraph\", "
                                           + "\"args\": {\"generateWordParts\": \"0\", \"catenateAll\": \"1\", \"preserveOriginal\": \"1\"}}]}";

    private final TextPaths paths = paths("standard", "title", "brand");

    private static List<List<String>> terms(TextQuery query)
    {
        return query.words()
                    .stream()
                    .map(word -> strings(word.terms()))
                    .collect(Collectors.toList());
    }

    private static List<String> strings(List<byte[]> terms)
    {
        return terms.stream().map(term -> new String(term, StandardCharsets.UTF_8)).collect(Collectors.toList());
    }

    private static Map<String, Float> weights(String... paths)
    {
        Map<String, Float> weights = new LinkedHashMap<>();
        for (String path : paths)
            weights.put(path, 1f);
        return weights;
    }

    private void assertMatches(String text, TextQuery.Options options, String document, boolean isMatch) throws Exception
    {
        TextQuery query = paths.query(text, weights("title", "brand"), options);
        assertThat(query.matches(document(paths, document))).as(text + " in " + document).isEqualTo(isMatch);

        // as a replica has it
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TextQuery.serializer.serialize(query, out, MessagingService.current_version);
            assertThat((long) out.getLength()).isEqualTo(TextQuery.serializer.serializedSize(query, MessagingService.current_version));
            TextQuery copy = TextQuery.serializer.deserialize(new DataInputBuffer(out.toByteArray()), MessagingService.current_version);
            assertThat(terms(copy)).isEqualTo(terms(query));
            assertThat(copy.matches(document(paths, document))).as("copy of " + text).isEqualTo(isMatch);
        }
    }

    @Test
    public void testAllAndAny() throws Exception
    {
        String document = "{\"title\": \"Red running shoes\", \"brand\": \"Velo\"}";
        assertMatches("velo RED", words(true), document, true);
        assertMatches("velo blue", words(true), document, false);
        assertMatches("velo blue", words(false), document, true);
        assertMatches("solara blue", words(false), document, false);
        assertMatches("red red", words(true), document, true);
        assertMatches("shoe", words(true), document, false);
        assertMatches("velo", words(true), "{}", false);
    }

    private static TextPaths differentAnalyzers()
    {
        return new TextPaths(List.of(new Definition("title", "english", null),
                                     new Definition("body", "standard", null),
                                     new Definition("tags", "whitespace", null)));
    }

    @Test
    public void testWordsWithDifferentAnalyzers() throws Exception
    {
        TextPaths mixed = differentAnalyzers();
        Map<String, Float> paths = weights("title", "body", "tags");
        TextQuery query = mixed.query("the Running foo-bar shoes", paths, words(true));
        assertThat(terms(query)).containsExactly(List.of("run"), List.of("running"), List.of("Running"),
                                                List.of("foo-bar"), List.of("foo"), List.of("foo-bar"), List.of("bar"),
                                                List.of("shoe"), List.of("shoes"));
        for (TextQuery each : List.of(query, Texts.copy(query, TextQuery.serializer)))
        {
            assertThat(each.matches(document(mixed, "{\"title\": \"run\", \"body\": \"shoes\", \"tags\": \"foo-bar\"}"))).isTrue();
            assertThat(each.matches(document(mixed, "{\"title\": \"foo shoe\", \"body\": \"bar\", \"tags\": \"Running\"}"))).isTrue();
            assertThat(each.matches(document(mixed, "{\"title\": \"foo shoe\", \"body\": \"bar\", \"tags\": \"running\"}"))).isFalse();
            assertThat(each.matches(document(mixed, "{\"title\": \"foo shoe\", \"body\": \"running\", \"tags\": \"bar\"}"))).isFalse();
        }

        assertThat(terms(mixed.query("the red shoes", paths, words(true)))).containsExactly(List.of("red"), List.of("shoe"), List.of("shoes"));
        assertThat(terms(mixed.query("the red shoes", paths, words(false)))).containsExactly(List.of("the"), List.of("red"), List.of("shoe"), List.of("shoes"));
        assertThat(terms(mixed.query("the who", paths, words(true)))).containsExactly(List.of("who"));
        assertThat(terms(mixed.query("the and", paths, words(true)))).containsExactly(List.of("the"), List.of("and"));
    }

    @Test
    public void testMostWordsWithDifferentAnalyzers() throws Exception
    {
        TextPaths mixed = differentAnalyzers();
        Map<String, Float> paths = weights("title", "body", "tags");
        String text = "Running ".repeat(512);
        assertInvalid(mixed, text + "shoes", paths, "more than 512 words");
        TextQuery query = mixed.query(text, paths, words(true));
        assertThat(Texts.copy(query, TextQuery.serializer).matches(document(mixed, "{\"title\": \"run\"}"))).isTrue();
    }

    /**
     * The whole text is one word of the last path, and the others cut it at different places.
     */
    @Test
    public void testWordsBesideOneOfTheWholeText() throws Exception
    {
        TextPaths mixed = new TextPaths(List.of(new Definition("title", "english", null), new Definition("body", "standard", null),
                                                new Definition("tags", "whitespace", null), new Definition("sku", "keyword", null)));
        Map<String, Float> paths = weights("title", "body", "tags", "sku");
        TextQuery colours = mixed.query("red-blue green", paths, words(true));
        for (String found : List.of("{\"body\": \"red blue\", \"tags\": \"green\"}", "{\"tags\": \"red-blue\", \"body\": \"green\"}", "{\"sku\": \"red-blue green\"}"))
            assertThat(colours.matches(document(mixed, found))).as(found).isTrue();
        for (String other : List.of("{\"body\": \"red\", \"tags\": \"green\"}", "{\"tags\": \"red-blue\"}", "{\"sku\": \"red-blue\"}"))
            assertThat(colours.matches(document(mixed, other))).as(other).isFalse();

        TextQuery shoes = mixed.query("the red shoes", paths, words(true));
        assertThat(shoes.matches(document(mixed, "{\"title\": \"shoe\", \"body\": \"red\"}"))).isTrue();
        assertThat(shoes.matches(document(mixed, "{\"title\": \"shoe\", \"body\": \"the\"}"))).isFalse();
        assertThat(mixed.query("the red", paths, words(true)).matches(document(mixed, "{\"body\": \"red\"}"))).isTrue();
    }

    /**
     * Two paths have one word each, at different places of the text, which is one word of the last path.
     */
    @Test
    public void testDifferentWordsBesideOneOfTheWholeText() throws Exception
    {
        TextPaths mixed = new TextPaths(List.of(new Definition("title", "english", null), new Definition("body", "simple", null), new Definition("sku", "keyword", null)));
        TextQuery query = mixed.query("the 123", weights("title", "body", "sku"), words(true));
        assertThat(query.matches(document(mixed, "{\"title\": \"123\", \"body\": \"the\"}"))).isTrue();
        assertThat(query.matches(document(mixed, "{\"sku\": \"the 123\"}"))).isTrue();
        for (String one : List.of("{\"title\": \"123\"}", "{\"body\": \"the\"}"))
            assertThat(query.matches(document(mixed, one))).as(one).isFalse();
    }

    @Test
    public void testLetterAfterWordsOfOnePath() throws Exception
    {
        TextPaths mixed = differentAnalyzers();
        // the title has no word of the text
        TextQuery all = mixed.query("the or a", weights("title", "body"), options(true, 0, true));
        assertThat(terms(all)).containsExactly(List.of("the"), List.of("or"), List.of("a"));
        assertThat(all.matches(document(mixed, "{\"body\": \"the or apple\"}"))).isTrue();
        assertThat(all.matches(document(mixed, "{\"body\": \"the or\"}"))).isFalse();
        TextQuery any = mixed.query("red the-s", weights("title", "body", "tags"), options(false, 0, true));
        assertThat(terms(any)).containsExactlyInAnyOrder(List.of("red"), List.of("the-s"), List.of("the"), List.of("the-s"), List.of("s"), List.of("s"));
        assertThat(any.matches(document(mixed, "{\"title\": \"shoes\"}"))).isTrue();
        assertThat(any.matches(document(mixed, "{\"tags\": \"the-shoes\"}"))).isTrue();
        assertThat(any.matches(document(mixed, "{\"title\": \"blue\"}"))).isFalse();
    }

    /**
     * Each path cuts the text alone, but what is typed last is the same for all of them.
     */
    @Test
    public void testTypedWordWithDifferentAnalyzers() throws Exception
    {
        for (boolean hasTyping : new boolean[]{ false, true })
        {
            TextPaths mixed = new TextPaths(List.of(new Definition("title", "english", null, hasTyping, List.of()), new Definition("body", "standard", null),
                                                    new Definition("sku", "keyword", null)));
            // "red" is no start of a word when another one follows, though one path leaves that out
            TextQuery query = mixed.query("red the", weights("title", "body"), options(true, 0, true));
            for (String path : List.of("title", "body"))
                assertThat(query.matches(document(mixed, "{\"" + path + "\": \"redirect\"}"))).as(path).isFalse();
            // the stop word isn't needed, so the letter is all there is
            query = mixed.query("the s", weights("title", "body"), options(true, 0, true));
            for (String path : List.of("title", "body"))
                assertThat(query.matches(document(mixed, "{\"" + path + "\": \"the shoes\"}"))).as(path).isTrue();
            query = mixed.query("the s", weights("title", "body"), options(false, 0, true));
            assertThat(query.matches(document(mixed, "{\"title\": \"shoes\"}"))).isTrue();
            // the words of the title are stemmed, though the whole text is one word of another path
            query = mixed.query("running shoes", weights("title", "sku"), options(true, 0, true));
            assertThat(query.matches(document(mixed, "{\"title\": \"runs shoes\"}"))).isTrue();
            assertThat(query.matches(document(mixed, "{\"sku\": \"running shoes 42\"}"))).isTrue();
            assertThat(query.matches(document(mixed, "{\"title\": \"runs\"}"))).isFalse();
        }
    }

    @Test
    public void testTypedWordAmongOverlappingOnes() throws Exception
    {
        TextPaths pairs = new TextPaths(List.of(new Definition("title", "whitespace", "{\"tokenizer\": {\"name\": \"ngram\", \"args\": {\"minGramSize\": \"2\", \"maxGramSize\": \"2\"}}}")));
        TextQuery query = pairs.query("abcd", weights("title"), options(true, 0, true));
        assertThat(query.matches(document(pairs, "{\"title\": \"ab bc cdx\"}"))).isTrue();
        assertThat(query.matches(document(pairs, "{\"title\": \"ab bcx cd\"}"))).isFalse();

        // each analyzer has its own words when a letter follows another word
        TextPaths typing = typingPaths("whitespace", List.of("title"), "title", "brand");
        assertThat(terms(typing.query("foo-a", weights("title", "brand"), options(false, 0, true)))).containsExactlyInAnyOrder(List.of("foo"), List.of("foo-a"), List.of("a"), List.of("foo-a"));

        // the letter is beside another one, though both are one word of the other path
        TextPaths keyword = typingPaths("{\"tokenizer\": {\"name\": \"keyword\"}}", List.of("title"), "title", "brand");
        query = keyword.query("a b", weights("title", "brand"), options(true, 0, true));
        assertThat(query.matches(document(keyword, "{\"title\": \"a\"}"))).isFalse();
        assertThat(query.matches(document(keyword, "{\"title\": \"a boat\"}"))).isTrue();
    }

    @Test
    public void testMostFormsOfAWord() throws Exception
    {
        String pieces = "{\"tokenizer\": {\"name\": \"whitespace\"}, \"filters\": [{\"name\": \"ngram\", \"args\": {\"minGramSize\": \"1\", \"maxGramSize\": \"50\"}}]}";
        String different = IntStream.range(0, 60).mapToObj(i -> String.valueOf((char) ('A' + i))).collect(Collectors.joining());
        assertInvalid(paths(pieces, "title"), different, weights("title"), "more than 1024 forms");
        TextPaths same = paths(pieces, "title");
        assertThat(same.query("w".repeat(60), weights("title"), words(true)).matches(document(same, "{\"title\": \"w\"}"))).isTrue();
    }

    @Test
    public void testTypingAfterManyStopWords() throws Exception
    {
        TextPaths typed = new TextPaths(List.of(new Definition("title", "english", null, true, List.of())));
        TextQuery query = typed.query("the ".repeat(TextQuery.MAX_WORDS) + "sho", weights("title"), options(true, 0, true));
        assertThat(query.matches(document(typed, "{\"title\": \"red shoes\"}"))).isTrue();
        assertThat(query.matches(document(typed, "{\"title\": \"red\"}"))).isFalse();
    }

    /**
     * The bytes can come from a client, and a key that isn't one could match the words of other members.
     */
    @Test
    public void testChangedKeyOfAMember() throws Exception
    {
        TextQuery query = paths("standard", "m.*").query("shoes", weights("m.color"), options(false, 1, false));
        DataOutputBuffer out = new DataOutputBuffer();
        TextQuery.serializer.serialize(query, out, MessagingService.current_version);
        String bytes = new String(out.toByteArray(), StandardCharsets.ISO_8859_1);
        for (String key : new String[]{ "colorx", "co\0or\0", "\0olor\0" })
        {
            String changed = bytes.replace("color\0", key);
            assertThat(changed).isNotEqualTo(bytes);
            assertThatExceptionOfType(IOException.class).isThrownBy(() -> TextQuery.serializer.deserialize(new DataInputBuffer(changed.getBytes(StandardCharsets.ISO_8859_1)), MessagingService.current_version));
        }
    }

    @Test
    public void testQueryWithoutAWordMatchesNothing() throws Exception
    {
        for (String text : List.of("", " ", "?!"))
        {
            assertMatches(text, words(true), "{\"title\": \"red\"}", false);
            assertMatches(text, words(false), "{\"title\": \"red\"}", false);
        }
    }

    private static void assertPhrase(TextPaths paths, String query, int slop, String json, boolean expected) throws Exception
    {
        TextPhrase phrase = paths.phrase(query, "title", slop);
        JsonValue document = DocumentParser.parse(ByteBufferUtil.bytes(json), 100, DocumentParser.UNLIMITED_VALUES).root();
        assertThat(paths.hasPhrase(document, phrase, words -> {})).as("%s, slop %s in %s", query, slop, json).isEqualTo(expected);
    }

    @Test
    public void testPhraseSlop() throws Exception
    {
        for (int slop = 0; slop <= 3; slop++)
        {
            assertPhrase(paths, "red shoes", slop, "{\"title\": \"two RED shoes here\"}", true);
            assertPhrase(paths, "red shoes", slop, "{\"title\": \"red running shoes\"}", slop >= 1);
            assertPhrase(paths, "red shoes", slop, "{\"title\": \"shoes red\"}", slop >= 2);
            assertPhrase(paths, "red shoes", slop, "{\"title\": \"shoes in red\"}", slop >= 3);
            assertPhrase(paths, "a b a", slop, "{\"title\": \"a a b a\"}", true);
            assertPhrase(paths, "a b a", slop, "{\"title\": \"a b\"}", false);
            assertPhrase(paths, "a b a", slop, "{\"title\": \"b a a\"}", slop >= 2);
        }
    }

    @Test
    public void testStopWordsInAPhrase() throws Exception
    {
        TextPaths english = paths("english", "title");
        assertPhrase(english, "the shoes for men and", 0, "{\"title\": \"shoe and men\"}", true);
        assertPhrase(english, "shoes for men", 0, "{\"title\": \"the shoes and men the\"}", true);
        assertPhrase(english, "shoes for men", 0, "{\"title\": \"shoes men\"}", false);
        assertPhrase(english, "shoes men", 0, "{\"title\": \"shoes for men\"}", false);
        assertPhrase(english, "shoes men", 1, "{\"title\": \"shoes for men\"}", true);
        assertThat(english.phrase("the and", "title", 0)).isNull();
        // to leave a word out takes as long as to keep it
        int[] words = new int[1];
        JsonValue document = DocumentParser.parse(ByteBufferUtil.bytes("{\"title\": \"the red and the\"}"), 100, DocumentParser.UNLIMITED_VALUES).root();
        english.hasPhrase(document, english.phrase("red shoes", "title", 0), count -> words[0] += count);
        assertThat(words[0]).isEqualTo(4);
    }

    @Test
    public void testPhraseInOneString() throws Exception
    {
        for (String json : List.of("{}", "{\"title\": null}", "{\"title\": 42}", "{\"title\": {\"name\": \"red shoes\"}}",
                                   "{\"title\": [\"red\", \"shoes\"]}", "{\"title\": [\"red\", null, 7, [\"red shoes\"], \"shoes\"]}"))
            for (int slop : new int[]{ 0, 100 })
                assertPhrase(paths, "red shoes", slop, json, false);
        assertPhrase(paths, "red shoes", 0, "{\"title\": [\"blue\", \"red shoes\"]}", true);
        assertPhrase(paths, "red shoes", 0, "{\"title\": [\"blue\", 3, {}, \"red shoes\"]}", true);
    }

    @Test
    public void testStopWordsBetweenArrayElements() throws Exception
    {
        assertPhrase(paths("english", "title"), "red " + "the ".repeat(128) + "shoes", 0, "{\"title\": [\"red\", \"shoes\"]}", false);
    }

    @Test
    public void testSynonymsInAPhrase() throws Exception
    {
        for (String analyzer : List.of("whitespace", SYNONYMS))
        {
            TextPaths synonyms = new TextPaths(List.of(new Definition("title", analyzer, SYNONYMS)));
            assertPhrase(synonyms, "wi-fi router", 0, "{\"title\": \"wifi router\"}", true);
            assertPhrase(synonyms, "wi-fi router", 0, "{\"title\": \"wi-fi router\"}", true);
            assertPhrase(synonyms, "wi-fi router", 0, "{\"title\": \"wifi new router\"}", false);
            assertPhrase(synonyms, "wi-fi wi-fi", 1, "{\"title\": \"wi-fi\"}", false);
        }
        assertPhrase(paths(SYNONYMS, "title"), "wifi router", 0, "{\"title\": \"wi-fi router\"}", true);
    }

    @Test
    public void testLongWordBetweenWordsOfAPhrase() throws Exception
    {
        TextPaths letters = paths("{\"tokenizer\": {\"name\": \"simplePattern\", \"args\": {\"pattern\": \"[a-z]+\"}}}", "title");
        String json = "{\"title\": \"red " + "x".repeat(1025) + " shoes\"}";
        assertPhrase(letters, "red shoes", 0, json, false);
        assertPhrase(letters, "red shoes", 1, json, true);
    }

    @Test
    public void testPhraseLimits()
    {
        for (int slop : new int[]{ -1, 101 })
            assertThatExceptionOfType(InvalidTextQueryException.class).isThrownBy(() -> paths.phrase("red shoes", "title", slop)).withMessageContaining("0 to 100");
        assertThatExceptionOfType(InvalidTextQueryException.class).isThrownBy(() -> paths.phrase("red ".repeat(513), "title", 0)).withMessageContaining("512 words");
        TextPaths keyword = paths("keyword", "title");
        assertThatExceptionOfType(InvalidTextQueryException.class).isThrownBy(() -> keyword.phrase("w".repeat(1025), "title", 0)).withMessageContaining("1024 bytes");
    }

    @Test
    public void testFuzzyWords() throws Exception
    {
        String document = "{\"title\": \"running shoes 4410 \uD835\uDD38\uD835\uDD39\uD835\uDD3B\uD835\uDD3C\"}";
        assertMatches("runing shoos", options(true, 2, false), document, true);
        assertMatches("urnning", options(true, 2, false), document, false);
        assertMatches("rnnuing", options(true, 1, false), document, false);
        assertMatches("rnnuing", options(true, 2, false), document, true);
        // five characters have one edit
        assertMatches("shose", options(true, 2, false), document, true);
        assertMatches("ssoos", options(true, 2, false), document, false);
        assertMatches("4411", options(true, 2, false), document, true);
        assertMatches("4410", options(true, 2, false), document, true);
        assertMatches("4422", options(true, 2, false), document, false);
        TextQuery.Options exact = new TextQuery.Options(true, 2, 0, true, false, null, false, 0, false);
        assertMatches("shirt", exact, "{\"title\": \"shot\"}", true);
        assertMatches("shirt", options(true, 2, false), "{\"title\": \"shot\"}", false);
        assertMatches("mx", exact, "{\"title\": \"my\"}", true);
        assertMatches("mx", exact, "{\"title\": \"ny\"}", false);
        // the longest word that has edits, and one that is longer
        String longest = Strings.repeat("ab", 32);
        assertMatches(longest.substring(2), options(true, 2, false), "{\"title\": \"" + longest + "\"}", true);
        assertMatches(longest, options(true, 2, false), "{\"title\": \"" + longest.substring(2) + "\"}", true);
        assertMatches(longest + 'a', options(true, 2, false), "{\"title\": \"" + longest + "\"}", false);
        // an edit is of a character, not of a UTF-16 unit or a byte
        assertMatches("\uD835\uDD38\uD835\uDD39\uD835\uDD3B\uD835\uDD3D", options(true, 1, false), document, true);
    }

    /**
     * It takes longer to walk over long words that share little than over as many short ones.
     */
    @Test
    public void testLimitOfTheWalkThroughLongWords() throws Exception
    {
        TextQuery query = paths.query("zorbex", weights("title"), new TextQuery.Options(false, 2, 0, false, null));
        for (boolean areLong : new boolean[]{ false, true })
        {
            StringBuilder title = new StringBuilder("zorbex");
            for (int i = 0; i < 26 * 26; i++)
                title.append(' ').append((char) ('a' + i / 26)).append((char) ('a' + i % 26)).append("bexqqqq").append(areLong ? Strings.repeat("abcd", 50) : "");
            TextIndex index = new Texts.CountedWords(List.of(document(paths, "{\"title\": \"" + title + "\"}")));
            AtomicInteger spent = new AtomicInteger();
            TextStatistics.of(query, List.of(index), spent::addAndGet);
            // more than 30 ns for each long word
            assertThat(spent.get() > 676 * 100).as("%d steps", spent.get()).isEqualTo(areLong);
        }
    }

    /**
     * The walk for the counts ends with the words that it has seen. One for the rows can't leave out a word.
     */
    @Test
    public void testLimitOfTheWalkThroughWords() throws Exception
    {
        TextQuery query = paths.query("zorbex", weights("title"), new TextQuery.Options(false, 2, 0, false, null));
        StringBuilder title = new StringBuilder("zorbex zorbez");
        for (int i = 0; i < 6 * 26 * 26; i++)
            title.append(' ').append((char) ('a' + i / 26 % 26)).append((char) ('a' + i % 26)).append("bexqqqq").append((char) ('a' + i / 676));
        TextIndex index = new Texts.CountedWords(List.of(document(paths, "{\"title\": \"" + title + "\"}")));
        SearchLimit limited = new SearchLimit()
        {
            private int left = 4_000;

            @Override
            public void spend(int steps)
            {
            }

            @Override
            public boolean spendOnWords(int steps, int matching)
            {
                left -= steps;
                return left >= 0;
            }
        };

        TextStatistics all = TextStatistics.of(query, List.of(index), steps -> {});
        assertThat(all.isCut(0)).isFalse();
        assertThat(strings(new ArrayList<>(all.terms(0).keySet()))).containsExactly("zorbex", "zorbez");
        TextStatistics cut = TextStatistics.of(query, List.of(index), limited);
        assertThat(cut.isCut(0)).isTrue();
        assertThat(cut.isStopped(0)).isTrue();
        assertThat(strings(new ArrayList<>(cut.terms(0).keySet()))).containsExactly("zorbex");
        assertThat(cut.terms(0).values()).allMatch(counts -> counts[0] == 1);

        assertThat(RankedText.of(query, cut, false).hasChosenWords(0)).isTrue();
        assertThat(RankedText.of(query, cut, true).hasChosenWords(0)).isFalse();
        RankedText ofPattern = RankedText.of(query, all, false);
        assertThat(ofPattern.termsIn(index, steps -> {}).get(0)).hasSize(2);
        assertThatExceptionOfType(SearchTooExpensiveException.class).isThrownBy(() -> ofPattern.termsIn(index, limited));

        // the hashes of a paging state, for the best one of two words
        TextQuery one = paths.query("zorbey", weights("title"), new TextQuery.Options(false, 2, 0, false, 1));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RankedText.stateSerializer.serialize(RankedText.of(one, TextStatistics.of(one, List.of(index), steps -> {}), false), out, MessagingService.current_version);
            RankedText state = RankedText.stateSerializer.deserialize(new DataInputBuffer(out.toByteArray()), MessagingService.current_version);
            assertThat(state.needsWords()).isTrue();
            // the smaller limit of a walk doesn't hold here
            RankedText search = state.withWords(ChosenWords.of(state, List.of(index), limited));
            assertThat(strings(List.of(search.termsIn(index, steps -> {}).get(0).get(1).bytes()))).containsAnyOf("zorbex", "zorbez");
            assertThatExceptionOfType(SearchTooExpensiveException.class).isThrownBy(() -> ChosenWords.of(state, List.of(index), steps -> {
                throw new SearchTooExpensiveException("no steps left");
            }));
        }
    }

    /**
     * The start of a word stands for 200 words and one with typing errors for 50. If they are so long that they don't fit
     * into a message, only some of them do.
     */
    @Test
    public void testManyLongWords() throws Exception
    {
        for (int length : new int[]{ 10, 300, 1000 })
        {
            StringBuilder[] texts = { new StringBuilder(), new StringBuilder() };
            for (int i = 0; i < 500; i++)
            {
                String number = "" + (char) ('a' + i / 26) + (char) ('a' + i % 26);
                texts[0].append(" zorb").append(number).append("q".repeat(length - 6));
                texts[1].append(" zorb").append(number).append("q".repeat(length - 6)).append(" shoe").append(number.charAt(0)).append(' ').append(number.charAt(1)).append("shoe");
            }
            TextIndex index = new Texts.CountedWords(List.of(document(paths, "{\"title\": \"" + texts[0] + "\", \"brand\": \"" + texts[1] + "\"}")));
            for (Integer given : new Integer[]{ null, 200 })
            {
                TextQuery query = paths.query("shoe zorb", weights("title", "brand"), new TextQuery.Options(false, 1, 0, true, given));
                assertThat(query.maxExpansions(query.words().get(0))).isEqualTo(given == null ? 50 : given);
                assertThat(query.maxExpansions(query.words().get(1))).isEqualTo(200);

                TextStatistics statistics = TextStatistics.of(query, List.of(index), steps -> {});
                assertThat(TextStatistics.serializer.serializedSize(statistics, MessagingService.current_version)).isLessThanOrEqualTo(TextStatistics.MAX_BYTES);
                assertThat(statistics.isCut(1)).isTrue();
                RankedText ranked = RankedText.of(query, statistics, false);
                assertThat(RankedText.serializer.serializedSize(ranked, MessagingService.current_version)).isLessThanOrEqualTo(RankedText.MAX_BYTES);
                assertThat(ranked.hasChosenWords(1)).isTrue();
                assertThat(ranked.isOf(query)).isTrue();
                // each at both paths, and the word itself
                int terms = ranked.termsIn(index, steps -> {}).get(1).size() / 2 - 1;
                if (length == 10)
                    assertThat(terms).isEqualTo(200);
                else
                    assertThat(terms).isBetween(10, 199);
            }
        }
    }

    /**
     * As many words as a client can ask for fit into the messages, and into the paging state.
     */
    @Test
    public void testMostWordsOfAPrefix() throws Exception
    {
        TextPaths three = paths("standard", "title", "brand", "text");
        StringBuilder text = new StringBuilder();
        for (int i = 0; i < 2500; i++)
            text.append("zorb").append((char) ('a' + i / 676)).append((char) ('a' + i / 26 % 26)).append((char) ('a' + i % 26)).append("q".repeat(23)).append(' ');
        TextIndex index = new Texts.CountedWords(List.of(document(three, String.format("{\"title\": \"%s\", \"brand\": \"%s\", \"text\": \"%s\"}", text, text, text))));
        for (String[] searched : List.of(new String[]{ "title" }, new String[]{ "title", "brand", "text" }))
        {
            int most = 1000;
            TextQuery query = three.query("zorb", weights(searched), new TextQuery.Options(false, 0, 0, true, most));
            RankedText ranked = RankedText.of(query, TextStatistics.of(query, List.of(index), steps -> {}), false);
            assertThat(ranked.termsIn(index, steps -> {}).get(0)).hasSize(searched.length * (most + 1));
            for (IVersionedSerializer<RankedText> serializer : List.of(RankedText.serializer, RankedText.stateSerializer))
            {
                assertThat(serializer.serializedSize(ranked, MessagingService.current_version)).isLessThanOrEqualTo(RankedText.MAX_BYTES);
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    serializer.serialize(ranked, out, MessagingService.current_version);
                    RankedText copy = serializer.deserialize(new DataInputBuffer(out.toByteArray()), MessagingService.current_version);
                    assertThat(copy.isOf(query)).isTrue();
                    if (copy.needsWords())
                        copy = copy.withWords(ChosenWords.of(copy, List.of(index), steps -> {}));
                    // and the word itself
                    assertThat(copy.termsIn(index, steps -> {}).get(0)).hasSize(searched.length * (most + 1));
                }
            }
        }
    }

    /**
     * A node gives fewer than 50 words for each fuzzy one when the query has many, which doesn't mean that no others match.
     */
    @Test
    public void testManyFuzzyWords() throws Exception
    {
        StringBuilder title = new StringBuilder();
        for (int i = 0; i < 60; i++)
            title.append("zor").append((char) ('a' + i % 26)).append((char) ('a' + i / 26)).append("ex ");
        TextIndex index = new Texts.CountedWords(List.of(document(paths, "{\"title\": \"" + title + "\"}")));
        TextQuery query = paths.query("zorbbex ".repeat(90), weights("title"), new TextQuery.Options(false, 2, 0, false, null));
        TextStatistics statistics = TextStatistics.of(query, List.of(index), steps -> {});
        RankedText ranked = RankedText.of(query, statistics, false);
        for (int i = 0; i < 90; i++)
        {
            assertThat(statistics.terms(i).size()).isLessThan(50);
            assertThat(ranked.hasChosenWords(i)).isTrue();
            assertThat(ranked.termsIn(index, steps -> {}).get(i)).hasSizeLessThan(50);
        }
    }

    @Test
    public void testListsOfASearch() throws Exception
    {
        TextPaths many = paths("standard", IntStream.range(0, 16).mapToObj(i -> "p" + i).toArray(String[]::new));
        assertThat(lists(many, 2, 4, 0, false, null)).isEqualTo(2 * 4);
        // 50 for each fuzzy word, 200 for the start of a word
        assertThat(lists(many, 3, 2, 1, true, null)).isEqualTo((50 + 50 + 200) * 2);
        assertThat(lists(many, 3, 2, 1, true, 1000)).isEqualTo((200 + 200 + 1000) * 2);
        assertThat(lists(many, 1, 8, 0, true, 1000)).isEqualTo(TextQuery.MAX_LISTS);
        assertThat(lists(many, 10, 16, 1, false, null)).isEqualTo(TextQuery.MAX_LISTS);
        // the defaults are lowered, a number of the client isn't
        assertThat(lists(many, 60, 3, 1, false, null)).isEqualTo(60 * 44 * 3);
        assertThat(lists(many, 60, 3, 1, false, 50)).isEqualTo(60 * 50 * 3);
        assertThat(lists(many, 61, 3, 1, true, null)).isBetween(7000L, 8000L);
        // with one for each word at least
        assertThat(lists(many, 500, 16, 1, true, null)).isEqualTo((499 + 3) * 16);
        // the best path and the share of each path are read apart
        for (int maxExpansions : new int[]{ 0, 50 })
        {
            long lists = lists(many, 20, 3, false, maxExpansions, 0);
            assertThat(lists(many, 20, 3, false, maxExpansions, 0.3f)).isEqualTo(2 * lists);
            assertThat(lists(many, 20, 3, false, maxExpansions, 1)).isEqualTo(lists);
            assertThat(lists(many, 20, 3, true, maxExpansions, 1)).isEqualTo(2 * lists);
        }
        assertThat(lists(many, 10, 16, false, 0, 0.3f)).isBetween(7000L, 8000L);
    }

    private static long lists(TextPaths paths, int words, int pathCount, boolean isAll, int maxExpansions, float shareOfOtherPaths) throws Exception
    {
        String[] names = IntStream.range(0, pathCount).mapToObj(i -> "p" + i).toArray(String[]::new);
        TextQuery.Options options = new TextQuery.Options(isAll, 1, 0, false, false, maxExpansions == 0 ? null : maxExpansions, false, shareOfOtherPaths, false);
        return paths.query("zorbex ".repeat(words), weights(names), options).maxLists();
    }

    private static long lists(TextPaths paths, int words, int pathCount, int maxEdits, boolean hasPrefix, Integer maxExpansions) throws Exception
    {
        String[] names = IntStream.range(0, pathCount).mapToObj(i -> "p" + i).toArray(String[]::new);
        return paths.query("zorbex ".repeat(words), weights(names), new TextQuery.Options(false, maxEdits, 0, hasPrefix, maxExpansions)).maxLists();
    }

    /**
     * A paging state is refused if its paths are put together in another way.
     */
    @Test
    public void testPagingStateOfAnotherType() throws Exception
    {
        TextPaths paths = paths("standard", "title", "body");
        List<TextQuery> queries = new ArrayList<>();
        for (float share : new float[]{ 0, 0.3f, 1 })
            queries.add(paths.query("red shoes", weights("title", "body"), new TextQuery.Options(false, 0, 0, false, false, null, false, share, false)));
        queries.add(paths.query("red shoes", weights("title", "body"), new TextQuery.Options(false, 0, 0, false, false, null, false, 0, true)));
        for (TextQuery query : queries)
        {
            RankedText copy = Texts.copy(RankedText.of(query, new TextStatistics(query), false), RankedText.stateSerializer);
            for (TextQuery other : queries)
                assertThat(copy.isOf(other)).isEqualTo(other == query);
        }
        queries.add(paths.query("red shoes hat", weights("title", "body"), new TextQuery.Options(false, words -> 2, 0, 0, false, false, null, false, 0, false)));
        queries.add(paths.query("red shoes hat", weights("title", "body"), new TextQuery.Options(false, 0, 0, false, null)));
        for (TextQuery query : queries.subList(4, 6))
            assertThat(Texts.copy(RankedText.of(query, new TextStatistics(query), false), RankedText.stateSerializer).isOf(queries.get(query == queries.get(4) ? 5 : 4))).isFalse();
        // only the per-path minima differ
        TextPaths mixed = new TextPaths(List.of(new Definition("title", "english", null), new Definition("body", "standard", null)));
        TextQuery twoEach = mixed.query("the river blue", weights("title", "body"), new TextQuery.Options(false, words -> 2, 0, 0, false, false, null, false, 1, true));
        TextQuery minusOne = mixed.query("the river blue", weights("title", "body"), new TextQuery.Options(false, words -> Math.max(1, words - 1), 0, 0, false, false, null, false, 1, true));
        RankedText ofTwoEach = Texts.copy(RankedText.of(twoEach, new TextStatistics(twoEach), false), RankedText.stateSerializer);
        assertThat(ofTwoEach.isOf(twoEach)).isTrue();
        assertThat(ofTwoEach.isOf(minusOne)).isFalse();
        TextQuery ofNone = paths.query("red shoes", weights("title", "body"), new TextQuery.Options(false, words -> 0, 0, 0, false, false, null, false, 0, false));
        RankedText withoutWords = RankedText.of(ofNone, new TextStatistics(ofNone), false);
        assertThatExceptionOfType(IOException.class).isThrownBy(() -> Texts.copy(ofNone, TextQuery.serializer));
        assertThatExceptionOfType(IOException.class).isThrownBy(() -> Texts.copy(withoutWords, RankedText.stateSerializer));
        for (float share : new float[]{ -0.1f, 1.1f, Float.NaN })
        {
            RankedText wrong = RankedText.of(paths.query("red shoes", weights("title", "body"), new TextQuery.Options(false, 0, 0, false, false, null, false, share, false)),
                                             new TextStatistics(queries.get(0)), false);
            assertThatExceptionOfType(IOException.class).isThrownBy(() -> Texts.copy(wrong, RankedText.stateSerializer));
        }
    }

    @Test
    public void testPrefix() throws Exception
    {
        String document = "{\"title\": \"running shoes\"}";
        assertMatches("running sho", options(true, 0, true), document, true);
        assertMatches("sho running", options(true, 0, true), document, false);
        assertMatches("running sho ", options(true, 0, true), document, true);
        // one letter after another word is a start of a word
        assertMatches("running s", options(true, 0, true), document, true);
        assertMatches("running x", options(true, 0, true), document, false);
        assertMatches("s", options(true, 0, true), document, true);
        assertMatches("x", options(true, 0, true), document, false);
        assertMatches("runing sho", options(true, 1, true), document, true);
        // the start of a word has no edits
        assertMatches("sjo", options(true, 1, true), document, false);
    }

    /**
     * The guard is for the numbers of orders and not for a text, however many words and rows that has.
     */
    @Test
    public void testAllWordsOfALargeTextCount() throws Exception
    {
        int many = TextQuery.MANY_ROWS_OF_SHORT_WORDS;
        for (Map<String, Float> weights : List.of(weights("title"), weights("title", "brand")))
        {
            TextQuery query = paths.query("sh", weights, options(true, 0, true));
            for (String word : List.of("sh", "shoe", "shoes", "sh10001"))
            {
                for (int rows : new int[]{ many - 1, many })
                {
                    TextStatistics statistics = new TextStatistics(query);
                    statistics.addTerm(0, word.getBytes(StandardCharsets.UTF_8), weights.size() - 1, rows);
                    assertThat(query.countsAllWords(statistics, -1)).as("%s, %d rows", word, rows).isEqualTo(word.length() <= 4 && rows == many);
                }
            }
        }
    }

    /**
     * Many words on one node and many rows of rare words on another aren't added up.
     */
    @Test
    public void testStepsOfTheNodeWithTheMost() throws Exception
    {
        TextPaths ofNumbers = Texts.paths("whitespace", "a");
        TextQuery query = ofNumbers.query("1", Map.of("a", 1f), Texts.options(true, 0, true));
        TextStatistics sum = new TextStatistics(query);
        long most = 0;
        for (int rowsOfWord : new int[]{ 1, 100 })
        {
            TextBatch batch = new TextBatch(ofNumbers);
            for (int row = 0; row < 1000; row++)
                batch.add(row, Texts.document(ofNumbers, "{\"a\": \"" + (100_000 + row / rowsOfWord) + "\"}"));
            MemoryFiles files = new MemoryFiles();
            TextSegmentWriter.write(files, ofNumbers, batch.rows(), CheckedSources.of(List.of(batch), more -> {}), List.of(row -> row), more -> {});
            try (TextSegment segment = TextSegment.open(files, ofNumbers))
            {
                TextStatistics ofNode = TextStatistics.of(query, List.of(segment), more -> {});
                most = Math.max(most, ofNode.stepsOfAllWords());
                sum.add(ofNode);
            }
        }
        assertThat(sum.stepsOfAllWords()).isEqualTo(most);
    }

    /**
     * In memory no row of a frequent word is passed over if all words have one length.
     */
    @Test
    public void testStepsOfFrequentWordsInMemory() throws Exception
    {
        TextPaths ofNumbers = Texts.paths("whitespace", "a");
        MemoryText memory = new MemoryText(ofNumbers);
        for (int row = 0; row < 50_000; row++)
            memory.add(Texts.document(ofNumbers, "{\"a\": \"" + (100_000 + row % 250) + "\"}"));
        for (String start : new String[]{ "1", "1000" })
        {
            TextQuery query = ofNumbers.query(start, Map.of("a", 1f), Texts.options(true, 0, true));
            TextStatistics statistics = TextStatistics.of(query, List.of(memory), more -> {});
            if (query.hasStoredCounts())
                statistics = TextStatistics.ofStart(query, List.of(memory), new WordsAhead(List.of(), null, new RepeatableWork(more -> {})), more -> {});
            long[] spent = new long[1];
            memory.ranked(RankedText.of(query, statistics, true), Integer::compare).best(10, null, null, new WorstScore(), more -> spent[0] += more);
            assertThat(spent[0]).as(start).isGreaterThan(200_000).isLessThanOrEqualTo(statistics.stepsOfAllWords());
            assertThat(query.countsAllWords(statistics, spent[0])).as(start).isFalse();
        }
    }

    /**
     * Numbers that are each in one segment take the same steps in one segment and in many.
     */
    @Test
    public void testNumbersInOneOrManySegments() throws Exception
    {
        TextPaths ofNumbers = Texts.paths("whitespace", "a");
        TextQuery query = ofNumbers.query("1", Map.of("a", 1f), Texts.options(true, 0, true));
        int rows = 3300;
        long[] steps = new long[2];
        for (int i = 0; i < 2; i++)
        {
            int segments = i == 0 ? 1 : 11;
            List<TextSegment> all = new ArrayList<>();
            for (int segment = 0; segment < segments; segment++)
            {
                TextBatch batch = new TextBatch(ofNumbers);
                for (int row = 0; row < rows / segments; row++)
                    batch.add(row, Texts.document(ofNumbers, "{\"a\": \"" + (100_000 + segment * rows / segments + row) + "\"}"));
                MemoryFiles files = new MemoryFiles();
                TextSegmentWriter.write(files, ofNumbers, batch.rows(), CheckedSources.of(List.of(batch), more -> {}), List.of(row -> row), more -> {});
                all.add(TextSegment.open(files, ofNumbers));
            }
            steps[i] = TextStatistics.of(query, all, more -> {}).stepsOfAllWords();
            if (segments == 1)
                assertThat(TextStatistics.ofStart(query, all, new WordsAhead(List.of(), null, new RepeatableWork(more -> {})), more -> {}).stepsOfAllWords()).isEqualTo(steps[i]);
            for (TextSegment segment : all)
                segment.close();
        }
        assertThat(steps[0]).isPositive().isEqualTo(steps[1]);
    }

    /**
     * A single character after another word is a start of a word, in every script.
     */
    @Test
    public void testSingleCharactersAfterAWord() throws Exception
    {
        for (String character : List.of("s", "é", "ж", "7", "\uD835\uDD38"))
        {
            TextQuery query = paths.query("running " + character, weights("title"), options(true, 0, true));
            assertThat(terms(query)).as(character).containsExactly(List.of("running"), List.of(character));
            assertThat(query.words().get(1).pattern().isPrefix()).isTrue();
            assertThat(terms(paths.query(character, weights("title"), options(true, 0, true)))).as(character).hasSize(1);
        }
        TextPaths cut = Texts.paths("whitespace", "a");
        for (String character : List.of("字", "\uD840\uDC00", "か", "カ", "한"))
        {
            for (String text : List.of("running " + character, character))
            {
                TextQuery query = cut.query(text, Map.of("a", 1f), options(true, 0, true));
                assertThat(query.words()).as(text).hasSize(text.length() > 2 ? 2 : 1);
                assertThat(query.words().get(query.words().size() - 1).pattern().isPrefix()).isTrue();
            }
        }
    }

    @Test
    public void testWordsAtOnePlaceStandForEachOther() throws Exception
    {
        TextPaths synonyms = new TextPaths(List.of(new Definition("t", "standard", SYNONYMS)));
        TextQuery query = synonyms.query("wi-fi router", weights("t"), options(true, 2, false));
        assertThat(terms(query)).containsExactly(List.of("wi-fi", "wifi"), List.of("router"));
        assertThat(query.words().get(0).pattern()).isNull();
        assertThat(query.matches(document(synonyms, "{\"t\": \"router wifi\"}"))).isTrue();
        assertThat(query.matches(document(synonyms, "{\"t\": \"router\"}"))).isFalse();
    }

    /**
     * Only the last word is looked for in the field for typing, and at the other paths as their analyzer has it.
     */
    @Test
    public void testFieldForTyping() throws Exception
    {
        TextPaths typing = typingPaths("english", List.of("title"), "brand", "title");
        assertThat(typing.size()).isEqualTo(3);
        assertThat(typing.indexOf("title")).isEqualTo(1);
        assertThat(typing.path(2)).isEqualTo("title");
        assertThat(typing.hash()).isNotEqualTo(paths("english", "brand", "title").hash());
        // the default analyzer has these words already
        assertThat(typingPaths("standard", List.of("title"), "brand", "title").hash()).isEqualTo(paths("standard", "brand", "title").hash());

        TextQuery query = typing.query("red running", weights("title"), options(true, 0, true));
        assertThat(terms(query)).containsExactly(List.of("red"), List.of("running"));
        assertThat(query.pathCount()).isEqualTo(2);
        assertThat(query.words().get(0).isAt(0)).isTrue();
        assertThat(query.words().get(0).isAt(1)).isFalse();
        assertThat(query.words().get(1).isAt(0)).isFalse();
        assertThat(query.words().get(1).isAt(1)).isTrue();

        query = typing.query("red running", weights("title", "brand"), options(true, 0, true));
        assertThat(terms(query)).containsExactly(List.of("red"), List.of("running"), List.of("run"));
        assertThat(query.words().get(1).isAlternative()).isFalse();
        assertThat(query.words().get(2).isAlternative()).isTrue();
        for (TextQuery each : List.of(query, Texts.copy(query, TextQuery.serializer)))
        {
            assertThat(each.matches(document(typing, "{\"title\": \"Running, red\"}"))).isTrue();
            assertThat(each.matches(document(typing, "{\"title\": \"Red\", \"brand\": \"Runs\"}"))).isTrue();
            // the title has "runs", which doesn't begin with "running"
            assertThat(each.matches(document(typing, "{\"title\": \"Runs, red\"}"))).isFalse();
            assertThat(each.matches(document(typing, "{\"title\": \"Running\"}"))).isFalse();
        }

        // a stop word can be the start of another one
        query = typing.query("red the", weights("title"), options(true, 0, true));
        assertThat(terms(query)).containsExactly(List.of("red"), List.of("the"));
        assertThat(query.matches(document(typing, "{\"title\": \"Red theme\"}"))).isTrue();
        // but at a path without the field it is lost, so not all documents that have it are known
        query = typing.query("red the", weights("title", "brand"), options(true, 0, true));
        assertThat(query.matches(document(typing, "{\"brand\": \"Red by the river\"}"))).isTrue();
        query = typing.query("red the", weights("title", "brand"), options(false, 0, true));
        assertThat(query.matches(document(typing, "{\"title\": \"theme\"}"))).isTrue();
        // one letter after another word is a start of a word in the field for typing
        assertThat(terms(typing.query("running s", weights("title", "brand"), options(true, 0, true)))).containsExactly(List.of("run"), List.of("s"), List.of("s"));
        assertThat(terms(typing.query("running", weights("title", "brand"), words(true)))).containsExactly(List.of("run"));
        assertThat(typing.query(" .", weights("title"), options(true, 0, true)).words()).isEmpty();
    }

    /**
     * The analyzer of the path can cut words elsewhere than the field for typing does.
     */
    @Test
    public void testFieldForTypingWithOtherWords() throws Exception
    {
        TextPaths typing = typingPaths("whitespace", List.of("title"), "title", "brand");
        String[] texts = { "foo-bar", "a foo-bar", "foo-barn door", "bar-foo", "foo", "bar" };
        for (String path : List.of("title", "brand"))
        {
            for (boolean isAll : new boolean[]{ true, false })
            {
                for (String text : List.of("foo-bar", "foo-ba"))
                {
                    TextQuery query = typing.query(text, weights("title", "brand"), options(isAll, 0, true));
                    for (int i = 0; i < 3; i++)
                        assertThat(query.matches(document(typing, "{\"" + path + "\": \"" + texts[i] + "\"}"))).as(text + " in " + texts[i]).isTrue();
                    assertThat(query.matches(document(typing, "{\"" + path + "\": \"foo\"}"))).isEqualTo(!isAll && path.equals("title"));
                }
            }
        }
        TextQuery query = typing.query("foo-ba", weights("title"), options(true, 0, true));
        for (int i = 0; i < texts.length; i++)
            assertThat(query.matches(document(typing, "{\"title\": \"" + texts[i] + "\"}"))).as(texts[i]).isEqualTo(i < 4);
        // a finished word is looked for as the path has it
        assertThat(terms(typing.query("foo-bar do", weights("title"), options(true, 0, true)))).containsExactly(List.of("foo-bar"), List.of("do"));
        assertThat(terms(typing.query("x foo-ba", weights("title"), options(true, 0, true)))).containsExactly(List.of("x"), List.of("foo"), List.of("ba"));

        // the whole text is one word of the path
        TextPaths keyword = typingPaths("{\"tokenizer\": {\"name\": \"keyword\"}}", List.of("title"), "title");
        assertThat(keyword.query("red running sh", weights("title"), options(true, 0, true)).matches(document(keyword, "{\"title\": \"running red shoes\"}"))).isTrue();
    }

    /**
     * Whatever somebody has typed so far of a title finds it, and a search over several paths what each of them finds alone.
     */
    @Test
    public void testBeginningsOfATextFindIt() throws Exception
    {
        Random random = new Random(11);
        int[] found = new int[2];
        for (String analyzer : List.of("whitespace", "english", "standard", "{\"tokenizer\": {\"name\": \"keyword\"}}"))
        {
            TextPaths[] alone = { typingPaths(analyzer, List.of("title"), "title"), paths(analyzer, "brand") };
            TextPaths both = typingPaths(analyzer, List.of("title"), "title", "brand");
            for (int round = 0; round < 200; round++)
            {
                String text = random.ints(1 + random.nextInt(25), 0, 12).mapToObj(i -> "abcdefg-, .-".substring(i, i + 1)).collect(Collectors.joining());
                for (int end = 1; end <= text.length(); end++)
                {
                    String typed = text.substring(0, end);
                    TextQuery.Options options = options(random.nextBoolean(), 0, true);
                    TextQuery ofBoth = both.query(typed, weights("title", "brand"), options);
                    for (int path = 0; path < 2; path++)
                    {
                        String name = path == 0 ? "title" : "brand";
                        String json = "{\"" + name + "\": \"" + text + "\"}";
                        TextQuery ofPath = alone[path].query(typed, weights(name), options);
                        boolean isFound = ofPath.matches(document(alone[path], json));
                        if (path == 0)
                            assertThat(isFound).as(analyzer + ": " + typed + " of " + text).isEqualTo(!ofPath.words().isEmpty());
                        if (!isFound)
                            continue;
                        found[path]++;
                        assertThat(ofBoth.matches(document(both, json))).as(analyzer + ", " + name + " of both: " + typed + " of " + text).isTrue();
                    }
                }
            }
        }
        assertThat(found[0]).isGreaterThan(5000);
        assertThat(found[1]).isGreaterThan(5000);
    }

    /**
     * The second form of the last word isn't another word.
     */
    @Test
    public void testMostWordsWithTwoForms() throws Exception
    {
        TextPaths typing = typingPaths("english", List.of("title"), "title", "brand");
        String text = Strings.repeat("w ", TextQuery.MAX_WORDS - 1) + "running";
        TextQuery query = typing.query(text, weights("title", "brand"), options(false, 0, true));
        assertThat(query.words()).hasSize(TextQuery.MAX_WORDS + 1);
        assertThat(Texts.copy(query, TextQuery.serializer).words()).hasSize(TextQuery.MAX_WORDS + 1);
        RankedText ranked = RankedText.of(query, new TextStatistics(query), false);
        for (IVersionedSerializer<RankedText> serializer : List.of(RankedText.serializer, RankedText.stateSerializer))
            assertThat(Texts.copy(ranked, serializer).isOf(query)).isTrue();
        assertThatExceptionOfType(InvalidTextQueryException.class).isThrownBy(() -> typing.query("w " + text, weights("title", "brand"), options(false, 0, true)));
    }

    @Test
    public void testTermsInASegment() throws Exception
    {
        List<TextDocument> documents = List.of(document(paths, "{\"title\": \"shoe shoes\", \"brand\": \"shop\"}"),
                                               document(paths, "{\"title\": \"shirt\"}"));
        TextIndex index = new Texts.CountedWords(documents);
        TextQuery query = paths.query("red sho", weights("title", "brand"), options(true, 0, true));
        assertThat(strings(query.termsIn(index, query.words().get(0), new HeldTerms(index, query, steps -> {})))).containsExactly("red");
        assertThat(strings(query.termsIn(index, query.words().get(1), new HeldTerms(index, query, steps -> {})))).containsExactlyInAnyOrder("shoe", "shoes", "shop");
        TextQuery ofTitle = paths.query("sho", weights("title"), options(true, 0, true));
        assertThat(strings(ofTitle.termsIn(index, ofTitle.words().get(0), new HeldTerms(index, ofTitle, steps -> {})))).containsExactlyInAnyOrder("shoe", "shoes");

        // there is no limit but that of the work
        String many = IntStream.range(0, 5000).mapToObj(i -> "sho" + i).collect(Collectors.joining(" "));
        TextIndex large = new Texts.CountedWords(List.of(document(paths, "{\"title\": \"" + many + "\"}")));
        int[] spent = new int[1];
        assertThat(query.termsIn(large, query.words().get(1), new HeldTerms(large, query, steps -> spent[0] += steps))).hasSize(5000);
        int ofWord = SearchSteps.wordsWalked(1, "sho4999".length()) + SearchSteps.MATCH;
        assertThat(spent[0]).isBetween(4900 * ofWord, 5100 * ofWord);
        assertThatIllegalStateException().isThrownBy(() -> query.termsIn(large, query.words().get(1), new HeldTerms(large, query, steps -> {
            throw new IllegalStateException();
        })));
    }

    @Test
    public void testLimits() throws Exception
    {
        assertThat(paths.query(Strings.repeat("w ", TextQuery.MAX_WORDS), weights("title"), words(true)).words()).hasSize(TextQuery.MAX_WORDS);
        assertInvalid(paths, Strings.repeat("w ", TextQuery.MAX_WORDS + 1), weights("title"), "more than 512 words");
        assertInvalid(paths("keyword", "title"), Strings.repeat("w", TextPaths.MAX_WORD_BYTES + 1), weights("title"), "more than 1024 bytes");
        assertInvalid(paths, "w", weights("title", "colour"), "No index analyzes the path 'colour'");
        assertInvalid(paths, "w", Map.of(), "1 to 16 paths");
        for (float weight : new float[]{ 0, -1, 0.009f, 100.1f, Float.NaN, Float.POSITIVE_INFINITY })
            assertInvalid(paths, "w", Map.of("title", weight), "The weight of the path 'title'");

        assertThatExceptionOfType(InvalidTextQueryException.class).isThrownBy(() -> new TextQuery.Options(true, 3, 1, false, 50));
        assertThatExceptionOfType(InvalidTextQueryException.class).isThrownBy(() -> new TextQuery.Options(true, 1, 21, false, 50));
        assertThatExceptionOfType(InvalidTextQueryException.class).isThrownBy(() -> new TextQuery.Options(true, 1, 1, false, 201));
    }

    private static void assertInvalid(TextPaths paths, String text, Map<String, Float> weights, String message)
    {
        assertThatExceptionOfType(InvalidTextQueryException.class).isThrownBy(() -> paths.query(text, weights, words(true)))
                                                                  .withMessageContaining(message);
    }

    /**
     * All words that begin with what was typed count, but not if the segments of a node have too many of them.
     */
    @Test
    public void testWhenAllWordsCount() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "a", "b");
        for (int words : new int[]{ 0, 1, 300 })
        {
            TextBatch batch = new TextBatch(paths);
            for (int row = 0; row <= words / 100; row++)
            {
                String text = IntStream.range(100 * row, Math.min(words, 100 * row + 100)).mapToObj(word -> "sho" + word).collect(Collectors.joining(" "));
                batch.add(row, Texts.document(paths, "{\"a\": \"other " + text + "\", \"b\": \"" + text + "\"}"));
            }
            MemoryFiles files = new MemoryFiles();
            TextSegmentWriter.write(files, paths, batch.rows(), CheckedSources.of(List.of(batch), steps -> {}), List.of(row -> row), steps -> {});
            try (TextSegment segment = TextSegment.open(files, paths))
            {
                for (String text : List.of("sho", "other sho"))
                {
                    for (Map<String, Float> weights : List.of(Map.of("a", 1f), Map.of("a", 1f, "b", 1f)))
                    {
                        TextQuery query = paths.query(text, weights, Texts.options(true, 0, true));
                        // two nodes with the same words don't make them more
                        TextStatistics statistics = TextStatistics.of(query, List.of(segment, segment), steps -> {});
                        statistics.add(TextStatistics.of(query, List.of(segment, segment), steps -> {}));
                        // a later page looks at each word and its row twice
                        int steps = 2 * 2 * words * weights.size() * (SearchSteps.WORD_WALKED + SearchSteps.MATCH + SearchSteps.RANKED_ENTRY);
                        assertThat(query.countsAllWords(statistics, steps)).as("%s, %d words", text, words).isEqualTo(text.equals("sho"));
                        assertThat(query.countsAllWords(statistics, steps - 1)).isFalse();
                    }
                }
                TextQuery withNumber = paths.query("sho", Map.of("a", 1f), new TextQuery.Options(true, 0, 1, true, 1000));
                assertThat(withNumber.countsAllWords(TextStatistics.of(withNumber, List.of(segment), steps -> {}), Long.MAX_VALUE)).isFalse();
            }
        }
    }

    /**
     * @param differing what equals the other object but for one field
     * @param others the fields that say nothing of their own, or that the caller looks at
     */
    private static void checkEachField(Class<?> type, Supplier<Object> differing, Function<Object, TextQuery> queryOf, Set<String> others) throws Exception
    {
        byte[] definition = queryOf.apply(differing.get()).definition();
        assertThat(queryOf.apply(differing.get()).definition()).isEqualTo(definition);
        Set<String> names = new HashSet<>();
        for (Field field : type.getDeclaredFields())
        {
            names.add(field.getName());
            if (Modifier.isStatic(field.getModifiers()) || others.contains(field.getName()))
                continue;
            Object changed = differing.get();
            field.setAccessible(true);
            field.set(changed, otherValue(field, field.get(changed)));
            assertThat(queryOf.apply(changed).definition()).as("The definition of a query lacks " + field).isNotEqualTo(definition);
        }
        assertThat(names).containsAll(others);
    }

    private static Object otherValue(Field field, Object value)
    {
        if (field.getType() == int.class)
            return (int) value + 1;
        if (field.getType() == long.class)
            return (long) value + 1;
        if (field.getType() == float.class)
            return (float) value + 0.5f;
        if (field.getType() == boolean.class)
            return !(boolean) value;
        if (field.getType() == int[].class)
            return value == null ? new int[]{ 1 } : new int[]{ ((int[]) value)[0] + 1 };
        if (field.getType() == float[].class)
            return new float[]{ ((float[]) value)[0] + 1 };
        if (field.getType() == byte[].class)
            return new byte[]{ 1 };
        if (field.getType().isEnum())
            return field.getType().getEnumConstants()[((Enum<?>) value).ordinal() + 1];
        if (field.getName().equals("terms"))
            return List.of(ByteBufferUtil.getArray(ByteBufferUtil.bytes("other")));
        throw new AssertionError("Say here or in the caller what " + field + " means for the rows that match");
    }

    /**
     * The rows of a filter are kept by its definition, so a field that it lacks would give the rows of another filter.
     */
    @Test
    public void testDefinitionHasEachField() throws Exception
    {
        Supplier<Object> query = () -> new TextQuery(new int[]{ 0 }, new float[]{ 1 }, List.of(TextQuery.Word.written("shoe".getBytes(StandardCharsets.UTF_8), 1, 1, false, 1)), true, 0);
        // the words are looked at below, a phrase has no definition, the share is computed from the others, and the words of the patterns are kept for one search
        checkEachField(TextQuery.class, query, changed -> (TextQuery) changed, Set.of("words", "phrase", "rankedPhrases", "shareOfDefaults", "termsOfPatterns"));
        // made from the others, or that of a client, see below
        checkEachField(TextQuery.Word.class,
                       () -> TextQuery.Word.written("shoe".getBytes(StandardCharsets.UTF_8), 1, 1, false, 1),
                       word -> new TextQuery(new int[]{ 0 }, new float[]{ 1 }, List.of((TextQuery.Word) word), true, 0),
                       Set.of("pattern"));

        List<TextQuery> ofPatterns = List.of(paths.wordNear("cat", 0, List.of("title")), paths.wordNear("cat", 1, List.of("title")), paths.wordNear("cat", 2, List.of("title")));
        assertThat(ofPatterns.stream().map(near -> ByteBuffer.wrap(near.definition())).distinct()).hasSize(3);
    }

    /**
     * A coordinator keeps the counts of many searches, and its limit is for the heap that they take.
     */
    @Test
    public void testHeapOfStatistics()
    {
        TextQuery query = new TextQuery(new int[]{ 0, 1 }, new float[]{ 1, 1 }, List.of(TextQuery.Word.written("s".getBytes(StandardCharsets.UTF_8), 1, 0, false, 3)), true, 0);
        for (int words : new int[]{ 0, 10, 2000 })
        {
            TextStatistics statistics = new TextStatistics(query);
            for (int i = 0; i < words; i++)
                statistics.addTerm(0, ("s" + i).getBytes(StandardCharsets.UTF_8), i % 2, i);
            assertThat(statistics.bytesOnHeap()).as(words + " words").isBetween(ObjectSizes.measureDeep(statistics) * 9 / 10, 1000 + ObjectSizes.measureDeep(statistics) * 3 / 2);
        }
    }
}
