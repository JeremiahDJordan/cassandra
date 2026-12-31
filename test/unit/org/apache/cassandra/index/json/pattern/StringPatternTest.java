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
import java.util.List;
import java.util.Random;
import java.util.regex.Pattern;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.Test;

import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class StringPatternTest
{
    /** Characters of one to four bytes, some of which share their first bytes. */
    private static final String[] CHARACTERS = { "a", "b", "-", "%", "_", "\\", "é", "è", "ß", "€", "ﬀ", "😀", "😁", "\uFFFF" };

    private static String randomString(Random random, int maxLength, int characters)
    {
        StringBuilder string = new StringBuilder();
        for (int i = random.nextInt(maxLength + 1); i > 0; i--)
            string.append(CHARACTERS[random.nextInt(characters)]);
        return string.toString();
    }

    private static String escaped(String literal)
    {
        return literal.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }

    private static String randomPattern(Random random, int maxParts, int characters)
    {
        StringBuilder pattern = new StringBuilder();
        for (int i = random.nextInt(maxParts + 1); i > 0; i--)
        {
            int part = random.nextInt(6);
            pattern.append(part == 0 ? "_" : part < 3 ? "%" : escaped(randomString(random, 2, characters)));
        }
        // one without another character is refused
        return pattern.toString().replace("%", "").isEmpty() ? pattern + "a" : pattern.toString();
    }

    /** By the definition, one character of the pattern after the other. The escape is a backslash. */
    private static boolean isLike(int[] pattern, int i, int[] value, int j)
    {
        if (i == pattern.length)
            return j == value.length;
        if (pattern[i] == '%')
            return isLike(pattern, i + 1, value, j) || j < value.length && isLike(pattern, i, value, j + 1);
        if (j == value.length)
            return false;
        if (pattern[i] == '_')
            return isLike(pattern, i + 1, value, j + 1);
        int next = pattern[i] == '\\' ? i + 1 : i;
        return pattern[next] == value[j] && isLike(pattern, next + 1, value, j + 1);
    }

    private static boolean isLike(String pattern, String value)
    {
        return isLike(pattern.codePoints().toArray(), 0, value.codePoints().toArray(), 0);
    }

    private static int edits(int[] a, int[] b)
    {
        int[][] edits = new int[a.length + 1][b.length + 1];
        for (int i = 0; i <= a.length; i++)
        {
            for (int j = 0; j <= b.length; j++)
            {
                if (i == 0 || j == 0)
                {
                    edits[i][j] = i + j;
                    continue;
                }
                int best = Math.min(edits[i - 1][j], edits[i][j - 1]) + 1;
                best = Math.min(best, edits[i - 1][j - 1] + (a[i - 1] == b[j - 1] ? 0 : 1));
                if (i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1])
                    best = Math.min(best, edits[i - 2][j - 2] + 1);
                edits[i][j] = best;
            }
        }
        return edits[a.length][b.length];
    }

    private static String withEdits(Random random, String word, int edits, int characters)
    {
        List<String> letters = new ArrayList<>();
        word.codePoints().forEach(c -> letters.add(Character.toString(c)));
        for (int i = 0; i < edits; i++)
        {
            int place = random.nextInt(letters.size() + 1);
            int edit = random.nextInt(4);
            if (edit == 0 || place == letters.size())
                letters.add(place, CHARACTERS[random.nextInt(characters)]);
            else if (edit == 1)
                letters.set(place, CHARACTERS[random.nextInt(characters)]);
            else if (edit == 2 && place > 0)
                letters.add(place - 1, letters.remove(place));
            else
                letters.remove(place);
        }
        return String.join("", letters);
    }

    private static byte[] utf8(String string)
    {
        return string.getBytes(StandardCharsets.UTF_8);
    }

    private static int state(StringPattern pattern, byte[] bytes, int length)
    {
        int state = pattern.start();
        for (int i = 0; i < length && state != StringPattern.NONE; i++)
            state = pattern.step(state, bytes[i]);
        return state;
    }

    private static void assertLike(String pattern, String[] matching, String[] others)
    {
        assertLike(pattern, null, matching, others);
    }

    private static void assertLike(String pattern, String escape, String[] matching, String[] others)
    {
        StringPattern like = StringPattern.like(pattern, escape);
        for (String value : matching)
            assertThat(like.matches(value)).as(pattern + " and " + value).isTrue();
        for (String value : others)
            assertThat(like.matches(value)).as(pattern + " and " + value).isFalse();
    }

    @Test
    public void testLike()
    {
        assertLike("abc%", new String[]{ "abc", "abcd", "abc%" }, new String[]{ "ab", "Abc", "xabc", "" });
        assertLike("%abc", new String[]{ "abc", "xabc", "abcabc" }, new String[]{ "abcx", "ab" });
        assertLike("%-4410-%", new String[]{ "4711-4410-83", "-4410-" }, new String[]{ "4410-83", "4711-441-83" });
        assertLike("a%b%c", new String[]{ "abc", "axxbxxc", "abcbc" }, new String[]{ "acb", "abcd", "ac" });
        assertLike("a_c", new String[]{ "abc", "a😀c", "aéc", "a_c" }, new String[]{ "ac", "abbc" });
        assertLike("100!%", "!", new String[]{ "100%" }, new String[]{ "100", "1000", "100!%" });
        assertLike("a!_c", "!", new String[]{ "a_c" }, new String[]{ "abc" });
        assertLike("a!!%", "!", new String[]{ "a!", "a!b" }, new String[]{ "a", "ab" });
        assertLike("😀%a%", "😀", new String[]{ "%a", "%ab" }, new String[]{ "a", "😀a" });
        assertLike("%%", "%", new String[]{ "%" }, new String[]{ "", "a", "%%" });
        // without an escape a backslash is any character
        assertLike("a\\%", new String[]{ "a\\", "a\\b", "a\\%" }, new String[]{ "a", "a%", "ab" });
        assertLike("a\\_", new String[]{ "a\\b" }, new String[]{ "a_" });
        assertLike("%_", new String[]{ "a", "😀b" }, new String[]{ "" });
        assertLike("_%", new String[]{ "a", "ab", "\n" }, new String[]{ "" });
    }

    @Test
    public void testPatternsThatAreRefused()
    {
        for (String pattern : new String[]{ "%", "%%" })
            assertRefused(() -> StringPattern.like(pattern, null), "a character other than %");
        for (String escape : new String[]{ null, "%" })
            assertRefused(() -> StringPattern.like("", escape), "The pattern is empty");
        for (String pattern : new String[]{ "abc!", "a!bc", "a!" })
            assertRefused(() -> StringPattern.like(pattern, "!"), "must be before");
        assertRefused(() -> StringPattern.like("abc", ""), "must be one character");
        assertRefused(() -> StringPattern.like("abc", "ab"), "must be one character");
        assertRefused(() -> StringPattern.like("a".repeat(1001), null), "more than 1000 characters");
        assertRefused(() -> StringPattern.like("%a" + "_".repeat(40), null), "too complex");
        assertRefused(() -> StringPattern.like("%" + "x".repeat(900), null), "too complex");
        assertRefused(() -> StringPattern.fuzzy("", 1, 0), "1 to 64 characters");
        assertRefused(() -> StringPattern.fuzzy("a".repeat(65), 1, 0), "1 to 64 characters");
        assertRefused(() -> StringPattern.fuzzy("abc", 3, 0), "between 0 and 2");
        assertRefused(() -> StringPattern.fuzzy("abc", 1, -1), "0 or more");
    }

    private static void assertRefused(ThrowingCallable call, String message)
    {
        assertThatThrownBy(call).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(message);
    }

    @Test
    public void testPrefix()
    {
        assertPrefix(StringPattern.like("abc%", null), "abc", true, false);
        assertPrefix(StringPattern.like("abc%%", null), "abc", true, false);
        assertPrefix(StringPattern.like("10!%%", "!"), "10%", true, false);
        assertPrefix(StringPattern.like("a\\%", null), "a\\", true, false);
        assertPrefix(StringPattern.like("abc", null), "abc", false, true);
        assertPrefix(StringPattern.like("a!_c", "!"), "a_c", false, true);
        assertPrefix(StringPattern.like("ab%c", null), "ab", false, false);
        assertPrefix(StringPattern.like("ab_%", null), "ab", false, false);
        assertPrefix(StringPattern.like("%abc", null), "", false, false);
        assertPrefix(StringPattern.startingWith("a%_\\"), "a%_\\", true, false);
        assertPrefix(StringPattern.startingWith(""), "", true, false);
        assertThat(StringPattern.startingWith("").matches("")).isTrue();
        assertThat(StringPattern.startingWith("a%").matches("a%b")).isTrue();
        assertThat(StringPattern.startingWith("a%").matches("ab")).isFalse();
    }

    private static void assertPrefix(StringPattern pattern, String prefix, boolean isPrefix, boolean isOneString)
    {
        assertThat(pattern.prefix()).isEqualTo(utf8(prefix));
        assertThat(pattern.isPrefix()).isEqualTo(isPrefix);
        assertThat(pattern.isOneString()).isEqualTo(isOneString);
    }

    @Test
    public void testFuzzy()
    {
        StringPattern word = StringPattern.fuzzy("lantern", 2, 1);
        assertThat(word.distance(utf8("lantern"))).isEqualTo(0);
        assertThat(word.distance(utf8("latnern"))).isEqualTo(1);
        assertThat(word.distance(utf8("lanter"))).isEqualTo(1);
        assertThat(word.distance(utf8("lanterns"))).isEqualTo(1);
        assertThat(word.distance(utf8("lamterm"))).isEqualTo(2);
        assertThat(word.distance(utf8("antern"))).isEqualTo(-1);
        assertThat(word.distance(utf8("Lantern"))).isEqualTo(-1);
        assertThat(word.distance(utf8("taro"))).isEqualTo(-1);
        assertThat(StringPattern.fuzzy("abc", 1, 5).matches("abc")).isTrue();
        assertThat(StringPattern.fuzzy("abc", 1, 5).matches("abd")).isFalse();
        // short words have fewer edits
        assertThat(StringPattern.fuzzy("ab", 2, 0).distance(utf8("ac"))).isEqualTo(-1);
        assertThat(StringPattern.fuzzy("abcde", 2, 0).distance(utf8("abcxe"))).isEqualTo(1);
        assertThat(StringPattern.fuzzy("abcde", 2, 0).distance(utf8("abxxe"))).isEqualTo(-1);
        assertThat(StringPattern.fuzzy("abcdef", 2, 0).distance(utf8("abxxef"))).isEqualTo(2);
        // or as many as long ones, if a character stays
        StringPattern two = StringPattern.fuzzy("ab", 2, 0, true, true, "");
        assertThat(two.distance(utf8("ac"))).isEqualTo(1);
        assertThat(two.distance(utf8("abc"))).isEqualTo(1);
        assertThat(two.distance(utf8("abcd"))).isEqualTo(-1);
        assertThat(two.distance(utf8("a"))).isEqualTo(-1);
        assertThat(two.distance(utf8("cd"))).isEqualTo(-1);
        StringPattern three = StringPattern.fuzzy("the", 2, 0, true, true, "");
        assertThat(three.distance(utf8("they're"))).isEqualTo(-1);
        assertThat(three.distance(utf8("there"))).isEqualTo(2);
        assertThat(three.distance(utf8("e"))).isEqualTo(-1);
        // the largest automaton
        assertThat(StringPattern.fuzzy("😀é€a".repeat(16), 2, 0).distance(utf8("é😀€a".repeat(1) + "😀é€a".repeat(15)))).isEqualTo(1);
    }

    @Test
    public void testNear()
    {
        String[] texts = { "", "a", "ab", "ba", "abc", "Abc", "abcdef", "a1", "\u00e9b", "\ud834\udd1eb", "a".repeat(255) };
        for (Operator operator : new Operator[]{ Operator.FUZZY, Operator.TOKEN_FUZZY })
        {
            for (String text : texts)
            {
                for (int edits = 0; edits <= 2; edits++)
                {
                    CompiledAutomaton inCql = LikePatterns.forPatternOperator(operator, LikePatterns.fuzzyValue(operator, ByteBufferUtil.bytes(text), edits, null), null);
                    StringPattern near = StringPattern.near(operator, text, edits, "");
                    StringPattern ofMember = StringPattern.near(operator, text, edits, "x.");
                    for (String other : texts)
                    {
                        boolean isNear = edits == 0 ? other.equals(text) && (operator == Operator.FUZZY || !other.isEmpty()) : inCql.runAutomaton.run(utf8(other), 0, utf8(other).length);
                        assertThat(near.matches(other)).as("%s '%s' ~%s '%s'", operator, text, edits, other).isEqualTo(isNear);
                        assertThat(ofMember.matches("x." + other)).isEqualTo(isNear);
                        assertThat(ofMember.matches("y." + other)).isFalse();
                    }
                }
            }
        }
        assertThat(StringPattern.near(Operator.FUZZY, "ab", 1, "").matches("ba")).isTrue();
        assertThat(StringPattern.near(Operator.FUZZY, "ab", 0, "").matches("ba")).isFalse();
        assertThat(StringPattern.near(Operator.FUZZY, "abc", 1, "").matches("cab")).isFalse();
        // unlike with typing errors no character has to stay
        assertThat(StringPattern.near(Operator.FUZZY, "ab", 2, "").matches("cd")).isTrue();
        assertThatThrownBy(() -> StringPattern.near(Operator.FUZZY, "a".repeat(256), 1, "")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> StringPattern.near(Operator.FUZZY, "a", 3, "")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testEquals()
    {
        StringPattern near = StringPattern.near(Operator.FUZZY, "bc", 1, "a");
        assertThat(near).isEqualTo(StringPattern.near(Operator.FUZZY, "bc", 1, "a"))
                        .isNotEqualTo(StringPattern.near(Operator.FUZZY, "c", 1, "ab"))
                        .isNotEqualTo(StringPattern.near(Operator.FUZZY, "bc", 2, "a"))
                        .isNotEqualTo(StringPattern.near(Operator.TOKEN_FUZZY, "bc", 1, "a"));
        assertThat(StringPattern.like("a!%%", "!")).isEqualTo(StringPattern.like("a#%%", "#")).isEqualTo(StringPattern.startingWith("a%"));
        assertThat(StringPattern.like("a%", null)).isNotEqualTo(StringPattern.like("a_", null)).isNotEqualTo(StringPattern.startingWith("a%"));
        assertThat(StringPattern.fuzzy("abcdef", 2, 1)).isEqualTo(StringPattern.fuzzy("abcdef", 2, 1));
        assertThat(StringPattern.fuzzy("abcdef", 2, 1)).isNotEqualTo(StringPattern.fuzzy("abcdef", 1, 1)).isNotEqualTo(StringPattern.fuzzy("abcdef", 2, 0));
        // the characters before the word have no edits and don't count for its length
        assertThat(StringPattern.fuzzy("bcd", 2, 1, true, true, "a")).isNotEqualTo(StringPattern.fuzzy("abcd", 2, 2, true, true, ""));
        assertThat(StringPattern.fuzzy("bcd", 1, 1, false, true, "😀")).isNotEqualTo(StringPattern.fuzzy("😀bcd", 1, 3));
    }

    @Test
    public void testRandomLike()
    {
        Random random = new Random(1);
        int matching = 0;
        for (int i = 0; i < 3000; i++)
        {
            int characters = 2 + random.nextInt(CHARACTERS.length - 1);
            String pattern = randomPattern(random, 7, characters);
            StringPattern like = StringPattern.like(pattern, "\\");
            for (int j = 0; j < 30; j++)
            {
                String value = randomString(random, 8, characters);
                boolean expected = isLike(pattern, value);
                matching += expected ? 1 : 0;
                assertThat(like.matches(value)).as(pattern + " and " + value).isEqualTo(expected);
            }
        }
        assertThat(matching).isGreaterThan(5000);
    }

    @Test
    public void testRandomFuzzy()
    {
        Random random = new Random(2);
        int[] found = new int[4];
        for (int i = 0; i < 2000; i++)
        {
            int characters = 2 + random.nextInt(CHARACTERS.length - 1);
            String word = CHARACTERS[random.nextInt(characters)] + randomString(random, 9, characters);
            int maxEdits = random.nextInt(3);
            int prefixLength = random.nextInt(3);
            boolean areExact = random.nextBoolean();
            // characters before the word, which don't count for its length
            String before = areExact && random.nextBoolean() ? "😀é " : "";
            StringPattern fuzzy = areExact ? StringPattern.fuzzy(word, maxEdits, prefixLength, true, true, before) : StringPattern.fuzzy(word, maxEdits, prefixLength);
            int[] wanted = word.codePoints().toArray();
            int same = Math.min(prefixLength, wanted.length);
            int allowed = Math.min(maxEdits, areExact ? 2 : wanted.length <= 2 ? 0 : wanted.length <= 5 ? 1 : 2);
            for (int j = 0; j < 30; j++)
            {
                String value = random.nextInt(4) == 0 ? randomString(random, 8, characters) : withEdits(random, word, random.nextInt(4), characters);
                int[] other = value.codePoints().toArray();
                int expected = -1;
                if (other.length >= same && Arrays.equals(wanted, 0, same, other, 0, same))
                {
                    int edits = edits(Arrays.copyOfRange(wanted, same, wanted.length), Arrays.copyOfRange(other, same, other.length));
                    expected = edits > allowed ? -1 : edits;
                    if (areExact && edits > 0 && edits >= Math.min(wanted.length, other.length))
                        expected = -1;
                }
                found[expected + 1]++;
                assertThat(fuzzy.distance(utf8(before + value))).as(word + " and " + value + ", " + maxEdits + " edits after " + prefixLength + (areExact ? ", exact" : "")).isEqualTo(expected);
                assertThat(fuzzy.matches(before + value)).isEqualTo(expected >= 0);
            }
        }
        for (int count : found)
            assertThat(count).isGreaterThan(100);
    }

    /**
     * In the syntax that {@link Pattern} has, too.
     */
    private static String randomRegex(Random random, int depth, int characters)
    {
        String character = CHARACTERS[random.nextInt(characters)];
        boolean isLetter = Character.isLetter(character.codePointAt(0));
        switch (random.nextInt(depth == 0 ? 4 : 8))
        {
            case 0:
                return ".";
            case 1:
                return "[" + (random.nextBoolean() ? "^" : "") + (isLetter ? character : "a") + "é]";
            case 2:
            case 3:
                return isLetter ? character : "\\" + character;
            case 4:
                return '(' + randomRegex(random, depth - 1, characters) + '|' + randomRegex(random, depth - 1, characters) + ')';
            case 5:
                return '(' + randomRegex(random, depth - 1, characters) + ')' + new String[]{ "*", "+", "?", "{2}", "{1,2}" }[random.nextInt(5)];
            default:
                return randomRegex(random, depth - 1, characters) + randomRegex(random, depth - 1, characters);
        }
    }

    private static StringPattern regex(String expression, String before)
    {
        return StringPattern.regex(expression, LikePatterns.regexAutomaton(expression), before);
    }

    @Test
    public void testRandomRegex()
    {
        Random random = new Random(4);
        int matching = 0;
        int empty = 0;
        for (int i = 0; i < 3000; i++)
        {
            int characters = 2 + random.nextInt(CHARACTERS.length - 1);
            String regex = randomRegex(random, 4, characters);
            String before = random.nextBoolean() ? "" : "é ";
            StringPattern pattern = regex(regex, before);
            StringPattern whole = StringPattern.regex(regex);
            Pattern expected = Pattern.compile(regex, Pattern.DOTALL);
            for (int j = 0; j < 30; j++)
            {
                String value = randomString(random, 5, characters);
                boolean isMatch = !value.isEmpty() && expected.matcher(value).matches();
                matching += isMatch ? 1 : 0;
                assertThat(pattern.matches(utf8(before + value))).as(regex + " and " + value).isEqualTo(isMatch);
                assertThat(pattern.matches(before + value)).isEqualTo(isMatch);
                boolean isWholeMatch = expected.matcher(value).matches();
                assertThat(whole.matches(utf8(value))).as(regex + " and " + value).isEqualTo(isWholeMatch);
                assertThat(whole.matches(value)).isEqualTo(isWholeMatch);
                empty += isWholeMatch && value.isEmpty() ? 1 : 0;
            }
        }
        assertThat(matching).isGreaterThan(5000);
        assertThat(empty).isGreaterThan(500);
    }

    @Test
    public void testRegex()
    {
        assertThat(utf8("err")).isEqualTo(regex("err(or)?[0-9]*", "").prefix());
        assertThat(utf8("a b")).isEqualTo(regex("b.*", "a ").prefix());
        // one that matches nothing
        StringPattern none = regex("[^\\w\\W]", "a ");
        assertThat(none.matches(utf8("a b"))).isFalse();
        assertThat(state(none, utf8("a"), 1)).isEqualTo(StringPattern.NONE);
        assertThat(none.next(utf8("a"), 1)).isNull();

        assertThat(regex("a+", "")).isEqualTo(regex("a+", "")).isNotEqualTo(regex("a+", "a")).isNotEqualTo(StringPattern.like("a+", null));
        for (String refused : new String[]{ "(a", "[a", "(?i)a", "(a)\\1", "a".repeat(1001), "(a|b)*a(a|b){20}", "a{100000}" })
            assertThatThrownBy(() -> regex(refused, "")).as(refused).isInstanceOfAny(IllegalArgumentException.class, TooComplexToDeterminizeException.class);
    }

    @Test
    public void testRegexOfWholeStrings()
    {
        for (String all : new String[]{ ".*", "(.|a)*", "a*|.+" })
        {
            for (String value : new String[]{ "", "a", "\n", "😀 b" })
                assertThat(StringPattern.regex(all).matches(value)).as(all + " and " + value).isTrue();
        }
        for (String empty : new String[]{ "", "()", "a{0}" })
        {
            assertThat(StringPattern.regex(empty).matches("")).as(empty).isTrue();
            assertThat(StringPattern.regex(empty).matches("a")).as(empty).isFalse();
        }
        for (String none : new String[]{ "[^\\w\\W]", "a[^\\w\\W]", ".*[^\\w\\W]abc" })
        {
            for (String value : new String[]{ "", "a", "abc" })
                assertThat(StringPattern.regex(none).matches(value)).as(none + " and " + value).isFalse();
        }
        assertThat(StringPattern.regex("err(or)?[0-9]*").prefix()).isEqualTo(utf8("err"));
        assertThat(StringPattern.regex("(err)?").prefix()).isEmpty();
        assertThat(StringPattern.regex("a[.]b").isOneString()).isTrue();
        assertThat(StringPattern.regex("a*")).isEqualTo(StringPattern.regex("a*")).isNotEqualTo(regex("a*", "")).isNotEqualTo(StringPattern.like("a*", null));

        assertRefused(() -> StringPattern.regex("(a|b)*a(a|b){20}"), "The regular expression is too complex");
        assertRefused(() -> StringPattern.regex("a".repeat(1001)), "1000 characters");
        for (String refused : new String[]{ "(a", "[a", "(?i)a", "(a)\\1", "a{100000}" })
            assertThatThrownBy(() -> StringPattern.regex(refused)).as(refused).isInstanceOf(IllegalArgumentException.class);
    }

    private static StringPattern random(Random random, int characters)
    {
        if (random.nextInt(4) == 0)
        {
            String regex = randomRegex(random, 3, characters);
            return random.nextBoolean() ? regex(regex, "") : StringPattern.regex(regex);
        }
        return random.nextInt(3) == 0 ? StringPattern.fuzzy("a" + randomString(random, 5, characters), random.nextInt(3), random.nextInt(3))
                                      : StringPattern.like(randomPattern(random, 6, characters), "\\");
    }

    /**
     * The matches found by jumps over sorted keys are all that there are, and no jump goes back.
     */
    @Test
    public void testNext()
    {
        Random random = new Random(3);
        int jumps = 0;
        for (int i = 0; i < 2000; i++)
        {
            int characters = 2 + random.nextInt(CHARACTERS.length - 1);
            StringPattern pattern = random(random, characters);
            List<byte[]> keys = new ArrayList<>();
            for (int j = 0; j < 60; j++)
                keys.add(utf8(randomString(random, 7, characters)));
            keys.sort(Arrays::compareUnsigned);
            List<byte[]> expected = new ArrayList<>();
            for (byte[] key : keys)
            {
                if (pattern.matches(key))
                    expected.add(key);
            }

            List<byte[]> found = new ArrayList<>();
            byte[] from = pattern.prefix();
            for (byte[] key : keys)
            {
                if (from == null || Arrays.compareUnsigned(key, from) < 0)
                    continue;
                if (state(pattern, key, key.length) == StringPattern.NONE)
                {
                    from = pattern.next(key, key.length);
                    jumps++;
                    if (from == null)
                        continue;
                    assertThat(Arrays.compareUnsigned(from, key)).isPositive();
                    assertThat(Arrays.equals(from, Arrays.copyOf(key, from.length))).isFalse();
                    assertThat(state(pattern, from, from.length)).isNotEqualTo(StringPattern.NONE);
                }
                else if (pattern.matches(key))
                    found.add(key);
            }
            assertThat(found).usingElementComparator(Arrays::compareUnsigned).containsExactlyElementsOf(expected);
        }
        assertThat(jumps).isGreaterThan(5000);
    }

    @Test
    public void testPart()
    {
        assertPart("%word%", "word");
        assertPart("%a%longer%bc", "longer");
        assertPart("%_ab_cde", "cde");
        assertPart("%é€%", "é€");
        assertPart("%_%_", "");
        // these begin with known characters or have a first one
        assertPart("word%", "");
        assertPart("_word%", "");
        assertThat(StringPattern.like("%a!%b!_c%d", "!").part()).isEqualTo("a%b_c".getBytes(StandardCharsets.UTF_8));
        assertThat(StringPattern.like("%a\\b%", null).part()).isEqualTo("a\\b".getBytes(StandardCharsets.UTF_8));
        assertThat(StringPattern.fuzzy("word", 1, 0).part()).isEmpty();
        assertThat(StringPattern.regex(".*a[0-9]+longer(b|c)").part()).isEqualTo(utf8("longer"));
        assertThat(StringPattern.regex(".*a%b_c.*").part()).isEqualTo(utf8("a%b_c"));
        // these can't begin with any bytes, or have no part in all strings
        for (String regex : new String[]{ "word.*", "[0-9]word.*", ".*(word)?", ".*word|a" })
            assertThat(StringPattern.regex(regex).part()).as(regex).isEmpty();
    }

    private static void assertPart(String pattern, String part)
    {
        assertThat(StringPattern.like(pattern, null).part()).as(pattern).isEqualTo(part.getBytes(StandardCharsets.UTF_8));
    }
}
