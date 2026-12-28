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
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.text.TextPaths.Definition;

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
        assertText(document(standard, "{\"a\": [{\"c\": \"x y\", \"b\": \"no\"}]}").text(2), 2, "x:1", "y:1");
        assertThat(document(standard, "{\"a\": [{\"b\": \"x\"}]}")).isNull();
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

    @Test
    public void testInvalidOptions()
    {
        assertThatExceptionOfType(InvalidRequestException.class).isThrownBy(() -> paths("nonsense", "t"));
        assertThatExceptionOfType(InvalidRequestException.class).isThrownBy(() -> paths("{\"tokenizer\": {\"name\": \"nonsense\"}}", "t"));
    }
}
