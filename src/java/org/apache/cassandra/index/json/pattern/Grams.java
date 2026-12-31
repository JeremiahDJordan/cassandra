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

package org.apache.cassandra.index.json.pattern;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.IntConsumer;

import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.index.json.model.Utf8;

/**
 * Three characters after each other of a string and a mark after its end. An index that has the documents with each of them finds the strings that a pattern
 * can match, wherever its wildcards are.
 */
public final class Grams
{
    private static final int LENGTH = 3;
    public static final int MAX_BYTES = LENGTH * 4;
    /** Not a character, so that few documents have it. */
    private static final char END = '\uFFFF';

    private Grams()
    {
    }

    /**
     * Writes each gram at the same offset and passes its end to the consumer. A short string and the mark make one gram.
     */
    public static void of(String value, byte[] bytes, int offset, IntConsumer consumer)
    {
        int from = 0;
        int to = 0;
        for (int i = 1; i < LENGTH && to < value.length(); i++)
            to += Character.charCount(value.codePointAt(to));
        while (to < value.length())
        {
            to += Character.charCount(value.codePointAt(to));
            consumer.accept(Utf8.write(value, from, to, bytes, offset, bytes.length));
            from += Character.charCount(value.codePointAt(from));
        }
        int end = Utf8.write(value, from, to, bytes, offset, bytes.length);
        consumer.accept(Utf8.write("" + END, 0, 1, bytes, end, bytes.length));
    }

    /**
     * @param pattern in the form of {@link LikePatterns}
     * @return those that all strings have that match, in the order of the pattern and each once, none if the pattern has only short parts between its wildcards
     */
    static List<byte[]> ofPattern(String pattern)
    {
        int[] characters = StringPattern.characters(pattern);
        Set<String> grams = new LinkedHashSet<>();
        int[] part = new int[characters.length];
        int length = 0;
        for (int i = 0; i < characters.length; i++)
        {
            int next = characters[i];
            if (next == '%' || next == '_')
            {
                addGrams(part, length, grams);
                length = 0;
                continue;
            }
            part[length++] = next == LikePatterns.ESCAPE ? characters[++i] : next;
        }
        if (length > 0)
            addGrams(withEnd(Arrays.copyOf(part, length)), length + 1, grams);
        List<byte[]> once = new ArrayList<>(grams.size());
        for (String gram : grams)
            once.add(gram.getBytes(StandardCharsets.UTF_8));
        return once;
    }

    private static void addGrams(int[] part, int length, Set<String> grams)
    {
        for (int i = 0; i + LENGTH <= length; i++)
            grams.add(new String(part, i, LENGTH));
    }

    private static int[] withEnd(int[] characters)
    {
        int[] withEnd = Arrays.copyOf(characters, characters.length + 1);
        withEnd[characters.length] = END;
        return withEnd;
    }
}
