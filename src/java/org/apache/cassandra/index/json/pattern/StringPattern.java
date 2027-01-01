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
import java.util.Collections;
import java.util.List;
import java.util.function.UnaryOperator;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.CharMatcher;

import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.disk.v10.dict.V10UpperTrie.DfaLiveTable;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.apache.lucene.util.automaton.LevenshteinAutomata;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.apache.lucene.util.automaton.Transition;

/**
 * The strings that a condition wants, matched by their UTF-8 bytes. A search goes through sorted keys with {@link #step} and leaves out those
 * between two that can match with {@link #next}.
 * <p>
 * Immutable, and safe to share between threads.
 */
public final class StringPattern
{
    /** The state after bytes with which no match begins. From every other state a match can be reached. */
    public static final int NONE = -1;
    public static final int MAX_EDITS = LevenshteinAutomata.MAXIMUM_SUPPORTED_DISTANCE;
    /** Of a pattern. */
    public static final int MAX_CHARACTERS = 1000;
    /** Of a word that is looked for with edits. */
    public static final int MAX_WORD_CHARACTERS = 64;

    private static final byte[] NO_PART = new byte[0];
    /** Words with fewer characters have no edits, or one. */
    private static final int CHARACTERS_FOR_ONE_EDIT = 3;
    private static final int CHARACTERS_FOR_TWO_EDITS = 6;

    /** Has all that tells which strings match, as the rows of a pattern are kept by it, see {@link org.apache.cassandra.index.json.text.FilterCache}. */
    private final String definition;
    /** Deterministic, on bytes and without dead states. */
    private final Automaton automaton;
    /** The same with the same states. */
    private final ByteRunAutomaton run;
    /** Of {@link #run}, made when it is first asked for. */
    @Nullable
    private volatile DfaLiveTable liveTable;
    private final byte[] prefix;
    /** A single literal with optional wildcards at the ends, or null for an automaton. */
    @Nullable
    private final String literal;
    private final boolean trailing;
    /** For a leading wildcard, the length of the longest proper prefix that ends at each byte. */
    private final int[] borders;
    private final boolean isPrefix;
    private final boolean isOneString;
    private final boolean isLengthLimited;
    /** The same word with fewer edits, from none on; empty for a pattern with wildcards, {@code null} when distances aren't needed. */
    @Nullable
    private final StringPattern[] nearer;

    private final List<byte[]> grams;
    private final byte[] part;
    /** For each byte at the end of as many bytes as the part has, how far the next place is where the part can end. */
    private final int[] shifts;

    private StringPattern(String definition, CompiledAutomaton compiled, List<byte[]> grams, byte[] part, @Nullable StringPattern... nearer)
    {
        this.definition = definition;
        this.isOneString = compiled.type == CompiledAutomaton.AUTOMATON_TYPE.SINGLE;
        if (isOneString)
            automaton = Automata.makeBinary(compiled.term);
        else
            automaton = compiled.type == CompiledAutomaton.AUTOMATON_TYPE.ALL ? Automata.makeAnyBinary() : compiled.type == CompiledAutomaton.AUTOMATON_TYPE.NONE ? none() : compiled.automaton;
        this.run = isOneString || compiled.runAutomaton == null ? new ByteRunAutomaton(automaton, true, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT) : compiled.runAutomaton;
        this.prefix = AutomatonQueries.commonPrefixBytes(compiled);
        this.isLengthLimited = isOneString || Boolean.TRUE.equals(compiled.finite);
        this.isPrefix = false;
        this.literal = null;
        this.trailing = false;
        this.borders = null;
        this.grams = grams;
        this.part = part;
        this.shifts = part.length == 0 ? null : shifts(part);
        this.nearer = nearer;
    }

    private StringPattern(String definition, String literal, boolean leading, boolean trailing, List<byte[]> grams)
    {
        this.definition = definition;
        this.literal = literal;
        this.trailing = trailing;
        this.grams = grams;
        this.isPrefix = !leading && trailing;
        this.isOneString = !leading && !trailing;
        this.isLengthLimited = isOneString;
        this.automaton = null;
        this.run = null;
        this.nearer = new StringPattern[0];
        byte[] bytes = literal.getBytes(StandardCharsets.UTF_8);
        this.prefix = leading ? NO_PART : bytes;
        this.part = leading ? bytes : NO_PART;
        this.shifts = leading ? shifts(part) : null;
        this.borders = leading ? new int[part.length] : null;
        if (leading)
        {
            for (int i = 1; i < part.length; i++)
                borders[i] = step(borders[i - 1], part[i]);
        }
    }

    /**
     * @param pattern as of {@code LIKE}, where {@code %} stands for any string and {@code _} for any character
     * @param escape one character, which takes the special meaning from the one after it, {@code null} for none
     * @throws IllegalArgumentException if there is no such pattern, or it needs too large an automaton. The message is for the client
     */
    public static StringPattern like(String pattern, @Nullable String escape)
    {
        return like(checkedForm(pattern, escape));
    }

    /**
     * @param normalizer of the parts between the wildcards
     * @param before the characters that all strings begin with, before those of the pattern
     * @throws IllegalArgumentException as {@link #like(String, String)}
     */
    public static StringPattern like(String pattern, @Nullable String escape, UnaryOperator<String> normalizer, String before)
    {
        String internal = UTF8Type.instance.compose(LikePatterns.normalize(ByteBufferUtil.bytes(checkedForm(pattern, escape)), normalizer));
        if (CharMatcher.is('%').matchesAllOf(internal))
            throw new IllegalArgumentException("The analyzer leaves no letter of the pattern");
        return like(LikePatterns.escape(before) + internal);
    }

    private static String checkedForm(String pattern, @Nullable String escape)
    {
        if (pattern.codePointCount(0, pattern.length()) > MAX_CHARACTERS)
            throw new IllegalArgumentException("The pattern has more than " + MAX_CHARACTERS + " characters");
        if (escape != null && escape.codePointCount(0, escape.length()) != 1)
            throw new IllegalArgumentException("The escape must be one character");
        if (pattern.isEmpty())
            throw new IllegalArgumentException("The pattern is empty");
        if (!"%".equals(escape) && CharMatcher.is('%').matchesAllOf(pattern))
            throw new IllegalArgumentException("The pattern must have a character other than %");
        return internalForm(pattern, escape == null ? -1 : escape.codePointAt(0));
    }

    /**
     * @param internal in the form of {@link LikePatterns}
     */
    private static StringPattern like(String internal)
    {
        boolean leading = internal.startsWith("%");
        // A long part after a % can reach the determinization limit. Keep the same check for those patterns.
        if (!leading || internal.length() <= MAX_WORD_CHARACTERS)
        {
            int i = 0;
            while (i < internal.length() && internal.charAt(i) == '%')
                i++;
            StringBuilder literal = new StringBuilder();
            while (i < internal.length() && internal.charAt(i) != '%' && internal.charAt(i) != '_')
            {
                char c = internal.charAt(i++);
                literal.append(c == LikePatterns.ESCAPE ? internal.charAt(i++) : c);
            }
            boolean trailing = i < internal.length();
            while (i < internal.length() && internal.charAt(i) == '%')
                i++;
            if (i == internal.length())
                return new StringPattern(internal, literal.toString(), leading, trailing, Grams.ofPattern(internal));
        }

        CompiledAutomaton compiled;
        try
        {
            compiled = LikePatterns.patternAutomaton(internal);
        }
        catch (TooComplexToDeterminizeException e)
        {
            throw new IllegalArgumentException("The pattern is too complex, it has too many _ or repeated characters after a %");
        }
        return new StringPattern(internal, compiled, Grams.ofPattern(internal), longestPart(internal));
    }

    private static Automaton none()
    {
        Automaton none = new Automaton();
        none.createState();
        none.finishState();
        return none;
    }

    /**
     * @param expression as of {@code REGEX} in CQL. It matches a whole string, which can be the empty one
     * @throws IllegalArgumentException if the expression is invalid or needs too large an automaton. The message is for the client
     */
    public static StringPattern regex(String expression)
    {
        CompiledAutomaton compiled;
        try
        {
            compiled = LikePatterns.compileRegex(LikePatterns.regexAutomaton(expression));
        }
        catch (TooComplexToDeterminizeException e)
        {
            throw new IllegalArgumentException("The regular expression is too complex");
        }
        String like = LikePatterns.regexToLike(expression);
        // not the internal form of a pattern, as in the one of a word with edits
        return new StringPattern(LikePatterns.ESCAPE + "^" + expression, compiled, Grams.ofPattern(like), expression.startsWith(".*") ? longestPart(like) : NO_PART);
    }

    /**
     * For a word, among others that have more characters before it.
     *
     * @param expression as of {@code REGEX} in CQL. It matches a whole string, and never the empty one
     * @param automaton of the expression, from {@link LikePatterns#regexAutomaton}
     * @param before the characters that all strings begin with, before those that match the expression
     * @throws IllegalArgumentException if the expression needs too large an automaton. The message is for the client
     */
    public static StringPattern regex(String expression, Automaton automaton, String before)
    {
        CompiledAutomaton compiled;
        try
        {
            compiled = LikePatterns.compileRegex(automaton, before);
        }
        catch (TooComplexToDeterminizeException e)
        {
            throw new IllegalArgumentException("The regular expression is too complex");
        }
        // not the internal form of a pattern, as in the one of a word with edits
        return new StringPattern(LikePatterns.ESCAPE + "/" + before.length() + ' ' + before + expression, compiled, Collections.emptyList(), NO_PART);
    }

    /**
     * @return the pattern with {@link LikePatterns#ESCAPE} for the escape of the client
     */
    private static String internalForm(String pattern, int escape)
    {
        StringBuilder internal = new StringBuilder(pattern.length());
        int next;
        for (int i = 0; i < pattern.length(); i += Character.charCount(next))
        {
            next = pattern.codePointAt(i);
            boolean isEscaped = next == escape;
            if (isEscaped)
            {
                i += Character.charCount(next);
                next = i == pattern.length() ? -1 : pattern.codePointAt(i);
                if (next != '%' && next != '_' && next != escape)
                    throw new IllegalArgumentException("The escape must be before a %, a _ or another escape");
            }
            if (next == LikePatterns.ESCAPE || isEscaped && (next == '%' || next == '_'))
                internal.append(LikePatterns.ESCAPE);
            internal.appendCodePoint(next);
        }
        return internal.toString();
    }

    /**
     * The strings that begin with this one, which can be empty.
     */
    public static StringPattern startingWith(String start)
    {
        String internal = LikePatterns.escape(start) + '%';
        return new StringPattern(internal, start, false, true, Collections.emptyList());
    }

    /**
     * @param pattern in the internal form
     */
    private static byte[] longestPart(String pattern)
    {
        if (!pattern.startsWith("%"))
            return NO_PART;
        String longest = "";
        StringBuilder part = new StringBuilder();
        for (int i = 0; i <= pattern.length(); i++)
        {
            char next = i == pattern.length() ? '%' : pattern.charAt(i);
            if (next != '%' && next != '_')
            {
                part.append(next == LikePatterns.ESCAPE ? pattern.charAt(++i) : next);
                continue;
            }
            if (part.length() > longest.length())
                longest = part.toString();
            part.setLength(0);
        }
        return longest.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * The strings that are at most so many edits away from a word. An edit adds, removes or changes a character, or swaps two neighbours, and no
     * character is edited twice. A short word has fewer edits: none below three characters, one below six.
     *
     * @param prefixLength of the first characters, which have to be equal
     * @throws IllegalArgumentException if the word or a number isn't accepted. The message is for the client
     */
    public static StringPattern fuzzy(String word, int maxEdits, int prefixLength)
    {
        return fuzzy(word, maxEdits, prefixLength, false, true, "");
    }

    /**
     * @param areExact whether a short word has as many edits as a long one. At least one character of both words has to stay then
     * @param withDistance whether {@link #distance(byte[])} will be called on the pattern
     * @param before the characters that all strings begin with, before those of the word
     */
    public static StringPattern fuzzy(String word, int maxEdits, int prefixLength, boolean areExact, boolean withDistance, String before)
    {
        int[] characters = characters(word);
        if (characters.length == 0 || characters.length > MAX_WORD_CHARACTERS)
            throw new IllegalArgumentException("The word must have 1 to " + MAX_WORD_CHARACTERS + " characters");
        if (maxEdits < 0 || maxEdits > MAX_EDITS)
            throw new IllegalArgumentException("The number of edits must be between 0 and " + MAX_EDITS);
        if (prefixLength < 0)
            throw new IllegalArgumentException("The length of the prefix must be 0 or more");

        int most = areExact ? characters.length - 1 : characters.length < CHARACTERS_FOR_ONE_EDIT ? 0 : characters.length < CHARACTERS_FOR_TWO_EDITS ? 1 : 2;
        int edits = Math.min(maxEdits, most);
        int same = Math.min(prefixLength, characters.length);
        String prefix = before + new String(characters, 0, same);
        LevenshteinAutomata automata = new LevenshteinAutomata(Arrays.copyOfRange(characters, same, characters.length), Character.MAX_CODE_POINT, true);
        // with more characters some stay after any of the edits
        String counted = areExact && characters.length <= 2 * edits ? before : null;
        StringPattern[] nearer = null;
        if (withDistance)
        {
            nearer = new StringPattern[edits];
            for (int i = 0; i < edits; i++)
                nearer[i] = new StringPattern(definition(before + word, i, prefix.length(), counted), compile(near(automata, i, prefix, counted)), Collections.emptyList(), NO_PART);
        }
        return new StringPattern(definition(before + word, edits, prefix.length(), counted), compile(near(automata, edits, prefix, counted)), Collections.emptyList(), NO_PART, nearer);
    }

    /**
     * As the operators FUZZY and TOKEN_FUZZY of CQL. All characters can change, also those of a short text.
     *
     * @param operator one of these two
     * @param before the characters that all strings begin with, before those of the text
     * @throws IllegalArgumentException if the text is too long. The message is for the client
     */
    public static StringPattern near(Operator operator, String text, int maxEdits, String before)
    {
        if (maxEdits < 0 || maxEdits > MAX_EDITS)
            throw new IllegalArgumentException("The number of edits must be between 0 and " + MAX_EDITS);
        if (maxEdits == 0 && !text.isEmpty())
            return new StringPattern(LikePatterns.escape(before + text), before + text, false, false, Collections.emptyList());
        try
        {
            // not the internal form of a pattern, as in the one of a word with edits
            String definition = LikePatterns.ESCAPE + "=" + operator + ' ' + maxEdits + ' ' + before.length() + ' ' + before + text;
            // the automata can be large, and CQL keeps the last ones
            CompiledAutomaton compiled = before.isEmpty() ? LikePatterns.forPatternOperator(operator, LikePatterns.fuzzyValue(operator, ByteBufferUtil.bytes(text), maxEdits, null), null)
                                                          : LikePatterns.compileFuzzy(operator, text, maxEdits, before);
            return new StringPattern(definition, compiled, Collections.emptyList(), NO_PART);
        }
        catch (TooComplexToDeterminizeException | InvalidRequestException e)
        {
            throw new IllegalArgumentException("The text is too long for so many edits");
        }
    }

    /**
     * @param before the characters that don't count for the length of a string, or {@code null} if a string can have as many edits as characters
     */
    private static Automaton near(LevenshteinAutomata automata, int edits, String prefix, @Nullable String before)
    {
        Automaton all = automata.toAutomaton(edits, prefix);
        if (before == null || edits == 0)
            return all;
        List<Automaton> byLength = new ArrayList<>(edits + 1);
        Automaton length = Automata.makeString(before);
        for (int i = 1; i <= edits; i++)
        {
            length = Operations.concatenate(length, Automata.makeAnyChar());
            byLength.add(Operations.intersection(automata.toAutomaton(i - 1, prefix), length));
        }
        Automaton longer = Operations.concatenate(List.of(length, Automata.makeAnyChar(), Automata.makeAnyString()));
        byLength.add(Operations.intersection(all, longer));
        return Operations.union(byLength);
    }

    private static String definition(String word, int edits, int same, @Nullable String before)
    {
        // not the internal form of a pattern, where one of the wildcards or itself is after each escape
        return LikePatterns.ESCAPE + "~" + edits + (before == null ? " " : "!" + before.length() + ' ') + same + ' ' + word;
    }

    static int[] characters(String string)
    {
        int[] characters = new int[string.codePointCount(0, string.length())];
        for (int i = 0, from = 0; i < characters.length; i++, from += Character.charCount(characters[i - 1]))
            characters[i] = string.codePointAt(from);
        return characters;
    }

    private static CompiledAutomaton compile(Automaton automaton)
    {
        try
        {
            return LikePatterns.compile(automaton);
        }
        catch (TooComplexToDeterminizeException e)
        {
            throw new IllegalArgumentException("The word is too long for so many edits");
        }
    }

    public boolean matches(String value)
    {
        if (literal != null)
        {
            if (part.length > 0)
                return trailing ? value.contains(literal) : value.endsWith(literal);
            return trailing ? value.startsWith(literal) : value.equals(literal);
        }
        int state = 0;
        int length = value.length();
        for (int i = 0; i < length; i++)
        {
            char c = value.charAt(i);
            if (c < 0x80)
            {
                state = run.step(state, c);
            }
            else if (c < 0x800)
            {
                state = run.step(state, 0xC0 | (c >> 6));
                if (state != NONE)
                    state = run.step(state, 0x80 | (c & 0x3F));
            }
            else if (Character.isHighSurrogate(c) && i + 1 < length && Character.isLowSurrogate(value.charAt(i + 1)))
            {
                int cp = Character.toCodePoint(c, value.charAt(++i));
                state = run.step(state, 0xF0 | (cp >> 18));
                if (state != NONE)
                    state = run.step(state, 0x80 | ((cp >> 12) & 0x3F));
                if (state != NONE)
                    state = run.step(state, 0x80 | ((cp >> 6) & 0x3F));
                if (state != NONE)
                    state = run.step(state, 0x80 | (cp & 0x3F));
            }
            else if (Character.isSurrogate(c))
            {
                // match String.getBytes(UTF_8) replacement for a lone surrogate
                state = run.step(state, '?');
            }
            else
            {
                state = run.step(state, 0xE0 | (c >> 12));
                if (state != NONE)
                    state = run.step(state, 0x80 | ((c >> 6) & 0x3F));
                if (state != NONE)
                    state = run.step(state, 0x80 | (c & 0x3F));
            }
            if (state == NONE)
                return false;
        }
        return run.isAccept(state);
    }

    public boolean matches(byte[] utf8)
    {
        return matches(utf8, 0, utf8.length);
    }

    public boolean matches(byte[] utf8, int from, int end)
    {
        int length = end - from;
        if (run != null)
            return run.run(utf8, from, length);
        if (part.length > 0)
            return trailing ? endOfPart(utf8, from, end) > 0
                            : length >= part.length && Arrays.equals(utf8, end - part.length, end, part, 0, part.length);
        return (trailing ? length >= prefix.length : length == prefix.length)
               && Arrays.equals(utf8, from, from + prefix.length, prefix, 0, prefix.length);
    }

    /**
     * @return the number of edits, always 0 for a pattern with wildcards, or -1 if the value doesn't match
     */
    public int distance(byte[] utf8)
    {
        if (nearer == null)
            throw new UnsupportedOperationException("Pattern built without distance automata");
        for (int i = 0; i < nearer.length; i++)
        {
            if (nearer[i].matches(utf8))
                return i;
        }
        return matches(utf8) ? nearer.length : -1;
    }

    /**
     * @return the bytes with which all strings that match begin
     */
    public byte[] prefix()
    {
        return prefix.clone();
    }

    /**
     * @return the longest bytes that are somewhere in each string that matches, if a match can begin with any bytes; otherwise none, as strings can be left
     * out by their first bytes then
     */
    @VisibleForTesting
    byte[] part()
    {
        return part.clone();
    }

    /**
     * @return the number of bytes that are somewhere in each string that matches, if a match can begin with any bytes; otherwise 0, as strings can be left out by
     * their first bytes then
     */
    public int partLength()
    {
        return part.length;
    }

    /**
     * To look for the part takes less than to go through all bytes of a string with {@link #step}, and few strings have it.
     *
     * @return where the part ends that begins first from this place on, or 0
     */
    public int endOfPart(byte[] bytes, int from, int end)
    {
        byte[] part = this.part;
        int last = part.length - 1;
        for (int i = from + last; i < end; i += shifts[bytes[i] & 0xFF])
        {
            int j = 0;
            while (j <= last && bytes[i - j] == part[last - j])
                j++;
            if (j > last)
                return i + 1;
        }
        return 0;
    }

    private static int[] shifts(byte[] part)
    {
        int[] shifts = new int[256];
        Arrays.fill(shifts, part.length);
        for (int i = 0; i < part.length - 1; i++)
            shifts[part[i] & 0xFF] = part.length - 1 - i;
        return shifts;
    }

    /**
     * @return the {@link Grams} that all strings have that match, maybe none, for a search in an index that has them
     */
    public List<byte[]> grams()
    {
        return grams;
    }

    /**
     * @return whether all strings that begin with the {@link #prefix} match
     */
    public boolean isPrefix()
    {
        return isPrefix;
    }

    /**
     * @return whether the only string that matches is the {@link #prefix}
     */
    public boolean isOneString()
    {
        return isOneString;
    }

    /**
     * @return the automaton for a walk through a dictionary on disk, or {@code null} if this has none or one with too many states
     */
    @Nullable
    public DfaLiveTable liveTable()
    {
        DfaLiveTable table = liveTable;
        if (table == null && run != null)
        {
            table = DfaLiveTable.forAutomaton(run);
            liveTable = table;
        }
        return table;
    }

    /**
     * @return whether only strings up to some length match, as those with a few edits. Most others are then ruled out by a few of their first bytes
     */
    public boolean isLengthLimited()
    {
        return isLengthLimited;
    }

    /**
     * @return the state before the first byte
     */
    public int start()
    {
        return 0;
    }

    public int step(int state, byte next)
    {
        if (run != null)
            return run.step(state, next & 0xFF);
        if (part.length == 0)
        {
            if (state == prefix.length)
                return trailing ? state : NONE;
            return prefix[state] == next ? state + 1 : NONE;
        }
        if (trailing && state == part.length)
            return state;
        while (state > 0 && (state == part.length || part[state] != next))
            state = borders[state - 1];
        return part[state] == next ? state + 1 : 0;
    }

    /**
     * @return whether the bytes that led to the state are a whole string that matches
     */
    public boolean isMatch(int state)
    {
        return run != null ? run.isAccept(state) : state == prefix.length + part.length;
    }

    /**
     * @return whether all strings that begin with the bytes that led to the state are known to match
     */
    public boolean isMatchWithAnyEnd(int state)
    {
        return run == null && trailing && isMatch(state);
    }

    /**
     * @param bytes with which no match begins
     * @return the first bytes after these, in their unsigned order, with which a match can begin, or {@code null} if there are none. They can end
     * inside of a character
     */
    public byte[] next(byte[] bytes, int length)
    {
        int[] states = new int[length + 1];
        int read = 0;
        while (read < length && (states[read + 1] = step(states[read], bytes[read])) != NONE)
            read++;
        if (read == length)
            throw new IllegalArgumentException("A match can begin with the bytes");

        if (run == null)
            return read < prefix.length && Byte.compareUnsigned(bytes[read], prefix[read]) < 0 ? Arrays.copyOf(prefix, read + 1) : null;

        Transition transition = new Transition();
        for (int i = read; i >= 0; i--)
        {
            int next = (bytes[i] & 0xFF) + 1;
            int count = automaton.initTransition(states[i], transition);
            while (count-- > 0)
            {
                automaton.getNextTransition(transition);
                if (transition.max < next)
                    continue;
                byte[] found = Arrays.copyOf(bytes, i + 1);
                found[i] = (byte) Math.max(next, transition.min);
                return found;
            }
        }
        return null;
    }

    /**
     * @return what only patterns have that match the same strings
     */
    public String definition()
    {
        return definition;
    }

    /**
     * @return whether both are made in the same way, so that the same strings match
     */
    @Override
    public boolean equals(Object other)
    {
        return other instanceof StringPattern && definition.equals(((StringPattern) other).definition);
    }

    @Override
    public int hashCode()
    {
        return definition.hashCode();
    }
}
