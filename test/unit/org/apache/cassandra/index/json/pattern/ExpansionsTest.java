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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.index.json.pattern.Expansions.Expansion;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

public class ExpansionsTest
{
    private static final class MapWords implements Words
    {
        private final TreeMap<byte[], Integer> words = new TreeMap<>(Arrays::compareUnsigned);
        /** By word the documents that don't count. */
        private final Map<String, Integer> others;
        private Map.Entry<byte[], Integer> current;

        private MapWords(TreeMap<String, Integer> words, Map<String, Integer> others)
        {
            words.forEach((word, documents) -> this.words.put(word.getBytes(StandardCharsets.UTF_8), documents));
            this.others = others;
        }

        @Override
        public boolean seek(ByteBuffer from)
        {
            current = words.ceilingEntry(ByteBufferUtil.getArray(from));
            return current != null;
        }

        @Override
        public boolean next()
        {
            current = words.higherEntry(current.getKey());
            return current != null;
        }

        @Override
        public ByteBuffer word()
        {
            return ByteBuffer.wrap(current.getKey());
        }

        @Override
        public long documents()
        {
            return current.getValue();
        }

        @Override
        public long documentsCounted()
        {
            return current.getValue() - others.getOrDefault(new String(current.getKey(), StandardCharsets.UTF_8), 0);
        }
    }

    private static Words words(Object... wordsAndDocuments)
    {
        TreeMap<String, Integer> words = new TreeMap<>();
        for (int i = 0; i < wordsAndDocuments.length; i += 2)
            words.put((String) wordsAndDocuments[i], (Integer) wordsAndDocuments[i + 1]);
        return new MapWords(words, Map.of());
    }

    private static List<String> text(List<Expansion> expansions)
    {
        return expansions.stream()
                         .map(e -> new String(e.word, StandardCharsets.UTF_8) + ' ' + e.distance + ' ' + e.documents)
                         .collect(Collectors.toList());
    }

    @Test
    public void testOrder() throws IOException
    {
        List<Words> sources = List.of(words("velar", 5, "velo", 1, "veld", 20, "veto", 7, "taro", 900),
                                      words("melo", 9, "veld", 1, "veto", 14, "velos", 3));
        StringPattern velo = StringPattern.fuzzy("velo", 1, 0);
        assertThat(text(Expansions.best(velo, sources, 10))).containsExactly("velo 0 1", "veld 1 21", "veto 1 21", "melo 1 9", "velos 1 3");
        assertThat(text(Expansions.best(velo, sources, Integer.MAX_VALUE))).containsExactly("velo 0 1", "veld 1 21", "veto 1 21", "melo 1 9", "velos 1 3");
        assertThat(text(Expansions.best(velo, sources, 2))).containsExactly("velo 0 1", "veld 1 21");
        assertThat(Expansions.best(velo, sources, 0)).isEmpty();
        assertThat(text(Expansions.best(StringPattern.startingWith("ve"), sources, 3))).containsExactly("veld 0 21", "veto 0 21", "velar 0 5");
        assertThat(Expansions.best(velo, List.<Words>of(), 10)).isEmpty();
    }

    @Test
    public void testRandomWords() throws IOException
    {
        Random random = new Random(1);
        for (int i = 0; i < 500; i++)
        {
            // words that differ only after many bytes
            String before = random.nextBoolean() ? "" : "cabbages".substring(random.nextInt(3));
            StringPattern pattern = random.nextBoolean() ? StringPattern.fuzzy(before + word(random) + 'a', random.nextInt(3), random.nextInt(2))
                                                         : random.nextBoolean() ? StringPattern.like(before + word(random) + "a%" + word(random), null)
                                                                                : StringPattern.startingWith(before + word(random));
            TreeMap<String, Integer> all = new TreeMap<>();
            List<Words> sources = new ArrayList<>();
            for (int source = random.nextInt(random.nextBoolean() ? 4 : 30); source >= 0; source--)
            {
                TreeMap<String, Integer> words = new TreeMap<>();
                for (int j = random.nextInt(200); j > 0; j--)
                    words.put(before + word(random), 1 + random.nextInt(5));
                Map<String, Integer> others = new HashMap<>();
                if (random.nextBoolean())
                    words.forEach((word, documents) -> others.put(word, random.nextInt(documents + 1)));
                words.forEach((word, documents) -> {
                    int counted = documents - others.getOrDefault(word, 0);
                    if (counted > 0)
                        all.merge(word, counted, Integer::sum);
                });
                sources.add(new MapWords(words, others));
            }
            List<Expansion> expected = new ArrayList<>();
            all.forEach((word, documents) -> {
                if (pattern.matches(word))
                    expected.add(new Expansion(word.getBytes(StandardCharsets.UTF_8), pattern.distance(word.getBytes(StandardCharsets.UTF_8)), documents));
            });
            expected.sort(null);
            int limit = 1 + random.nextInt(20);
            assertThat(text(Expansions.best(pattern, sources, limit))).isEqualTo(text(expected.subList(0, Math.min(limit, expected.size()))));
        }
    }

    private static String word(Random random)
    {
        StringBuilder word = new StringBuilder();
        for (int i = random.nextInt(6); i > 0; i--)
            word.append("abc\u00e9".charAt(random.nextInt(4)));
        return word.toString();
    }
}
