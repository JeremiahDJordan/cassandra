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

import java.util.List;

import org.junit.Test;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.text.TextPaths.Definition;
import org.apache.cassandra.index.sai.analyzer.filter.BuiltInAnalyzers;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class KeyCountTest
{
    private static JsonValue root(String document)
    {
        try
        {
            return DocumentParser.parse(ByteBufferUtil.bytes(document), 100, 100).root();
        }
        catch (InvalidJsonException e)
        {
            throw new AssertionError(e);
        }
    }

    @Test
    public void testBytesFromWhichOnDocumentsAreCounted()
    {
        for (BuiltInAnalyzers analyzer : BuiltInAnalyzers.values())
        {
            assertThat(KeyCount.minBytesToCount(paths(analyzer.name(), false), false)).isEqualTo(1_000_000);
            assertThat(KeyCount.minBytesToCount(paths(analyzer.name(), false), true)).isEqualTo(500_000);
        }
        assertThat(KeyCount.minBytesToCount(paths("english", true), false)).isEqualTo(500_000);
        assertThat(KeyCount.minBytesToCount(paths("english", true), true)).isEqualTo(333_333);
        assertThat(KeyCount.minBytesToCount(new TextPaths(List.of(new TextPaths.Definition("m.*", null, null))), false)).isEqualTo(20_000);
        assertThat(KeyCount.minBytesToCount(null, true)).isEqualTo(1_000_000);
        assertThat(KeyCount.minBytesToCount(null, false)).isEqualTo(Integer.MAX_VALUE);
        String custom = " {\"tokenizer\": {\"name\": \"whitespace\"}, \"filters\": [{\"name\": \"synonym\", \"args\": {\"synonyms\": \"a, b, c\"}}]}";
        assertThat(KeyCount.minBytesToCount(paths(custom, false), false)).isEqualTo(20_000);
        assertThat(KeyCount.minBytesToCount(paths(custom, true), true)).isEqualTo(20_000);
    }

    /**
     * The sizes for the analyzers that are built in need that.
     */
    @Test
    public void testWordsOfACharacter()
    {
        for (char first : new char[]{ '!', '\u00c0', '\u0400', '\u0600', '\u0900', '\u0e01', '\u3041', '\u4e00', '\uac00' })
        {
            for (String between : new String[]{ "", " ", "'" })
            {
                StringBuilder text = new StringBuilder();
                for (char c = first; c < first + 90; c++)
                    text.append(c == '"' || c == '\\' ? ' ' : c).append(between);
                JsonValue root = root("{\"t\": [\"" + text + "\"]}");
                for (BuiltInAnalyzers analyzer : BuiltInAnalyzers.values())
                {
                    paths(analyzer.name(), false).document(root, () -> {}, new KeyCount("doc", text.length(), Integer.MAX_VALUE));
                    paths(analyzer.name(), true).document(root, () -> {}, new KeyCount("doc", 2 * text.length(), Integer.MAX_VALUE));
                }
            }
        }
    }

    private static TextPaths paths(String analyzer, boolean hasTyping)
    {
        return new TextPaths(List.of(new Definition("t", analyzer, null, hasTyping)));
    }

    @Test
    public void testLimits()
    {
        TextPaths paths = new TextPaths(List.of(new Definition("a", "whitespace", null), new Definition("b.c", "whitespace", null)));
        String document = "{\"a\": \"one two two two three\", \"b\": {\"c\": \"one four one\"}}";
        // the words of one path count apart from those of another one
        paths.document(root(document), () -> {}, new KeyCount("doc", 5, 1000));
        assertThatThrownBy(() -> paths.document(root(document), () -> {}, new KeyCount("doc", 4, 1000)))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining("Invalid document in column doc: it has more than 4 different words").hasMessageContaining("b.c");
        paths.document(root(document), () -> {}, new KeyCount("doc", 1000, 18));
        assertThatThrownBy(() -> paths.document(root(document), () -> {}, new KeyCount("doc", 1000, 17)))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining("more than 17 bytes");
        assertThat(paths.document(root(document), () -> {}, null).text(0).size()).isEqualTo(3);
    }
}
