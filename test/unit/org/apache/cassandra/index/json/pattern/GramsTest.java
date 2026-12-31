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
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class GramsTest
{
    private static final char END = '\uFFFF';

    private static List<String> text(List<byte[]> grams)
    {
        return grams.stream().map(gram -> new String(gram, StandardCharsets.UTF_8)).collect(Collectors.toList());
    }

    private static List<String> of(String value)
    {
        List<String> grams = new ArrayList<>();
        byte[] bytes = new byte[Grams.MAX_BYTES];
        Grams.of(value, bytes, 0, end -> grams.add(new String(bytes, 0, end, StandardCharsets.UTF_8)));
        return grams;
    }

    private static List<String> ofPattern(String pattern)
    {
        return text(StringPattern.like(pattern, "!").grams());
    }

    @Test
    public void testOfStrings()
    {
        assertThat(of("4410-")).containsExactly("441", "410", "10-", "0-" + END);
        assertThat(of("a😀é")).containsExactly("a😀é", "😀é" + END);
        assertThat(of("ab")).containsExactly("ab" + END);
        assertThat(of("a")).containsExactly("a" + END);
        assertThat(of("")).containsExactly("" + END);
    }

    @Test
    public void testOfPatterns()
    {
        assertThat(ofPattern("%-4410-%")).containsExactly("-44", "441", "410", "10-");
        assertThat(ofPattern("%-44%")).containsExactly("-44");
        assertThat(ofPattern("%garden%")).containsExactly("gar", "ard", "rde", "den");
        assertThat(ofPattern("%-83")).containsExactly("-83", "83" + END);
        assertThat(ofPattern("%83")).containsExactly("83" + END);
        assertThat(ofPattern("%3")).isEmpty();
        assertThat(ofPattern("ab%cde_f!%%")).containsExactly("cde");
        assertThat(ofPattern("%a!%b%")).containsExactly("a%b");
        assertThat(ofPattern("%a!!b%")).containsExactly("a!b");
        assertThat(ofPattern("%abcabcab")).containsExactly("abc", "bca", "cab", "ab" + END);
        assertThat(StringPattern.fuzzy("lantern", 2, 1).grams()).isEmpty();
    }

    @Test
    public void testOfRegularExpressions()
    {
        assertThat(ofRegex(".*-4410-.*")).containsExactly("-44", "441", "410", "10-");
        assertThat(ofRegex("(a|b)+card[0-9]?en")).containsExactly("car", "ard", "en" + END);
        assertThat(ofRegex(".*a%b_c\\.\"d*\".*")).containsExactly("a%b", "%b_", "b_c", "_c.", "c.d", ".d*");
        assertThat(ofRegex("abcd*")).containsExactly("abc");
        // no part is in all strings
        for (String regex : List.of(".*", "", "(card)?.*", "card|.*", "(card){0}.*", "[^card].*", "abc|abd"))
            assertThat(ofRegex(regex)).as(regex).isEmpty();
    }

    private static List<String> ofRegex(String expression)
    {
        return text(StringPattern.regex(expression).grams());
    }

    /**
     * Whatever matches a pattern has all its grams.
     */
    @Test
    public void testRandomStrings()
    {
        Random random = new Random(1);
        String[] letters = { "a", "b", "é", "😀", "\uFFFF" };
        int matches = 0;
        for (int i = 0; i < 100_000; i++)
        {
            StringBuilder value = new StringBuilder();
            StringBuilder pattern = new StringBuilder();
            for (int j = random.nextInt(12); j >= 0; j--)
            {
                String letter = letters[random.nextInt(letters.length)];
                value.append(letter);
                int wildcard = random.nextInt(8);
                pattern.append(wildcard == 0 ? "%" : wildcard == 1 ? "_" : letter);
            }
            pattern.append('a');
            StringPattern like = StringPattern.like(pattern.toString(), null);
            String wanted = value + "a";
            assertThat(like.matches(wanted)).isTrue();
            Set<String> grams = Set.copyOf(of(wanted));
            assertThat(grams).as(pattern + " and " + wanted).containsAll(text(like.grams()));
            matches += like.grams().isEmpty() ? 0 : 1;

            StringBuilder regex = new StringBuilder();
            pattern.codePoints().forEach(c -> regex.append(c == '%' ? ".*" : c == '_' ? "[^x]" : Character.toString(c)).append(random.nextInt(8) == 0 ? "+" : ""));
            StringPattern regular = StringPattern.regex(regex.toString());
            assertThat(regular.matches(wanted)).isTrue();
            assertThat(grams).as(regex + " and " + wanted).containsAll(text(regular.grams()));
        }
        assertThat(matches).isGreaterThan(50_000);
    }
}
