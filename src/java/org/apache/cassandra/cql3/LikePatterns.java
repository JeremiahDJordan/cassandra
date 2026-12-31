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

package org.apache.cassandra.cql3;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.UnaryOperator;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.primitives.Ints;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import org.apache.cassandra.exceptions.InvalidPatternException;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.apache.lucene.util.automaton.LevenshteinAutomata;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.apache.lucene.util.automaton.Transition;
import org.apache.lucene.util.automaton.UTF32ToUTF8;

/**
 * The CQL pattern engine: compiles the patterns of the {@code LIKE}, {@code REGEX} and {@code FUZZY} operators into
 * Lucene {@link CompiledAutomaton}s and runs them over values.
 * <p>
 * CQL LIKE semantics (see {@code SingleColumnRestriction.LikeRestriction#makeSpecific}): {@code %} matches any
 * (possibly empty) character sequence and {@code _} any single character, wherever they appear in the pattern. The
 * patterns of {@link Operator#LIKE_MATCHES} are in an internal form, where {@link #ESCAPE} escapes the literal
 * occurrences of the wildcards and its own: the coordinator translates the {@code ESCAPE} clause of the query, if
 * any, into it.
 * <p>
 * All automata produced here are defined over Unicode code points and are then compiled into UTF-8 byte automata
 * (via {@code CompiledAutomaton(automaton, null, true, workLimit, false /* not binary *&#47;)}), matching how Lucene
 * itself matches its UTF-8 encoded terms, so the resulting {@link org.apache.lucene.util.automaton.ByteRunAutomaton}
 * can be run directly over the raw bytes of {@code text}/{@code ascii} values. The same compiled automaton serves the
 * post-filtering of the pattern operators ({@link Operator#isSatisfiedBy}, including replica filtering protection) and
 * the index implementations intersecting it with their term dictionaries (SAI, see
 * {@code org.apache.cassandra.index.sai.utils.AutomatonQueries}), keeping both in exact agreement.
 * <p>
 * {@link #forPatternOperator} is the entry point, and the only cached one; the builders it uses are public for tests.
 */
public final class LikePatterns
{
    /**
     * A small bounded compile cache for pattern automatons, keyed by (operator, pattern bytes). Post-filtering
     * ({@link Operator#isSatisfiedBy}) evaluates the same pattern against every candidate row, so caching the
     * compiled automaton makes replica filtering protection and index post-filtering O(1) per row instead of
     * recompiling per row. The cache is a bounded lock-free Caffeine cache: lookups run per candidate row from
     * concurrent queries, so they must not contend on a shared monitor (compilation is idempotent, so a lost
     * insertion race only costs a recompile).
     * <p>
     * Thread-safety of the cached values: the {@link CompiledAutomaton} instances are shared across queries and
     * threads. All operations used on them here are read-only and safe to share ({@code runAutomaton.run},
     * {@code term} comparisons, common-prefix extraction), but {@code CompiledAutomaton#floor()} must NEVER be
     * called on a shared instance: it mutates a private {@code Transition} scratch field and is not thread-safe.
     */
    // Weight-bounded rather than entry-bounded: a near-determinize-limit pattern
    // can retain several MB of RunAutomaton transition tables, so 128 arbitrary entries could otherwise pin
    // hundreds of MB of untracked static heap. Typical patterns weigh a few KB, so the budget still caches
    // thousands of them, and it has room for two of the largest FUZZY terms, of about 30 MB each.
    private static final long COMPILE_CACHE_MAX_WEIGHT_BYTES = 64 << 20;

    private static final Cache<CacheKey, CompiledAutomaton> COMPILE_CACHE =
        Caffeine.newBuilder()
                .maximumWeight(COMPILE_CACHE_MAX_WEIGHT_BYTES)
                .<CacheKey, CompiledAutomaton>weigher((key, automaton) -> {
                    // the run automaton holds the automaton too; ALL, NONE and SINGLE have neither, and SINGLE has
                    // the bytes of its term instead. 256 bytes stand for the objects around them.
                    long weight = 256 + key.value.remaining();
                    if (automaton.runAutomaton != null)
                        weight += automaton.runAutomaton.ramBytesUsed();
                    if (automaton.term != null)
                        weight += automaton.term.bytes.length;
                    return Ints.saturatedCast(weight);
                })
                .build();

    /**
     * The escape character of the internal form of {@link Operator#LIKE_MATCHES} patterns: followed by {@code %},
     * {@code _} or itself, it stands for that character literally. It is never followed by anything else.
     */
    public static final char ESCAPE = '\\';

    public static final int MAX_EDITS = LevenshteinAutomata.MAXIMUM_SUPPORTED_DISTANCE;
    static final int MAX_STATES = Operations.DEFAULT_DETERMINIZE_WORK_LIMIT;
    private static final int MAX_FUZZY_TERM_LENGTH = 255;
    // a term of 255 characters with 2 edits can take almost 100,000 states, if its characters have four bytes
    private static final int MAX_FUZZY_STATES = 120_000;

    private LikePatterns()
    {
    }

    /**
     * Returns whether a {@link Operator#LIKE_MATCHES} pattern, in internal form, contains a wildcard.
     */
    public static boolean hasWildcard(ByteBuffer pattern)
    {
        // '%', '_' and the escape are single bytes in UTF-8 (and ASCII), never part of a multibyte character
        for (int i = pattern.position(); i < pattern.limit(); i++)
        {
            byte b = pattern.get(i);
            if (b == ESCAPE)
                i++;
            else if (b == '%' || b == '_')
                return true;
        }
        return false;
    }

    /**
     * Returns the pattern, in internal form, that matches the given literal: its {@code %}, {@code _} and
     * {@link #ESCAPE} characters escaped.
     */
    public static String escape(String literal)
    {
        StringBuilder pattern = new StringBuilder(literal.length());
        for (int i = 0; i < literal.length(); i++)
        {
            char c = literal.charAt(i);
            if (c == '%' || c == '_' || c == ESCAPE)
                pattern.append(ESCAPE);
            pattern.append(c);
        }
        return pattern.toString();
    }

    /** Normalizes the literal runs of a pattern in internal form without introducing new wildcards. */
    public static ByteBuffer normalize(ByteBuffer value, UnaryOperator<String> normalizer)
    {
        String pattern = utf8(value);
        StringBuilder result = new StringBuilder(pattern.length());
        StringBuilder literal = new StringBuilder();
        boolean lastWasPercent = false;
        for (int i = 0; i <= pattern.length(); i++)
        {
            if (i < pattern.length())
            {
                char c = pattern.charAt(i);
                if (c != '%' && c != '_')
                {
                    if (c == ESCAPE)
                    {
                        if (++i == pattern.length())
                            throw new IllegalArgumentException("LIKE pattern ends with an escape: " + pattern);
                        c = pattern.charAt(i);
                    }
                    literal.append(c);
                    continue;
                }
            }
            if (literal.length() > 0)
            {
                String normalized = normalizer.apply(literal.toString());
                if (!normalized.isEmpty())
                {
                    result.append(escape(normalized));
                    lastWasPercent = false;
                }
                literal.setLength(0);
            }
            if (i < pattern.length())
            {
                char wildcard = pattern.charAt(i);
                if (wildcard != '%' || !lastWasPercent)
                    result.append(wildcard);
                lastWasPercent = wildcard == '%';
            }
        }
        return ByteBufferUtil.bytes(result.toString());
    }

    /**
     * Returns the literal of a wildcard-free {@link Operator#LIKE_MATCHES} pattern in internal form, i.e. the
     * pattern without its escapes.
     */
    public static ByteBuffer unescape(ByteBuffer pattern)
    {
        ByteBuffer literal = ByteBuffer.allocate(pattern.remaining());
        for (int i = pattern.position(); i < pattern.limit(); i++)
        {
            byte b = pattern.get(i);
            if (b == ESCAPE && i + 1 < pattern.limit())
                b = pattern.get(++i);
            literal.put(b);
        }
        literal.flip();
        return literal;
    }

    /**
     * Builds a byte-level automaton for a CQL {@code LIKE} pattern in internal form (see {@link #ESCAPE}). This
     * method accepts the full pattern, so it serves {@code x%} (prefix), {@code %x} (suffix), {@code %x%}
     * (contains) and generic patterns such as {@code a%b}, {@code a%b%}, {@code %a%b} or {@code a_c%} alike.
     * {@code _} matches a single Unicode character, whatever the length of its UTF-8 encoding. Not cached.
     *
     * @param pattern the LIKE pattern, with {@code %} and {@code _} wildcards and {@link #ESCAPE} escapes
     * @return the compiled automaton
     * @throws IllegalArgumentException if the pattern ends with a lone escape, or escapes another character
     */
    @VisibleForTesting
    public static CompiledAutomaton patternAutomaton(String pattern)
    {
        List<Automaton> parts = new ArrayList<>();
        StringBuilder literal = new StringBuilder();
        boolean lastWasAnyString = false;
        boolean finite = true;
        for (int i = 0; i < pattern.length(); i++)
        {
            char c = pattern.charAt(i);
            if (c == ESCAPE)
            {
                if (++i == pattern.length())
                    throw new IllegalArgumentException("LIKE pattern ends with an escape: " + pattern);
                char escaped = pattern.charAt(i);
                if (escaped != '%' && escaped != '_' && escaped != ESCAPE)
                    throw new IllegalArgumentException("LIKE pattern escapes a character other than '%', '_' or '\\': " + pattern);
                literal.append(escaped);
                lastWasAnyString = false;
                continue;
            }
            if (c != '%' && c != '_')
            {
                literal.append(c);
                lastWasAnyString = false;
                continue;
            }

            if (literal.length() > 0)
            {
                parts.add(Automata.makeString(literal.toString()));
                literal.setLength(0);
            }
            if (c == '_')
            {
                parts.add(Automata.makeAnyChar());
                lastWasAnyString = false;
            }
            // Collapse runs of consecutive wildcards into a single any-string.
            else if (!lastWasAnyString)
            {
                parts.add(Automata.makeAnyString());
                lastWasAnyString = true;
                finite = false;
            }
        }
        // an empty pattern matches the empty string
        if (literal.length() > 0 || parts.isEmpty())
            parts.add(Automata.makeString(literal.toString()));
        // a pattern without '%' accepts finitely many strings; with one, infinitely many
        return compile(Operations.concatenate(parts), finite);
    }

    /**
     * Compiles a Unicode code point automaton into its UTF-8 byte form, determinizing it within
     * {@link Operations#DEFAULT_DETERMINIZE_WORK_LIMIT}. Not cached.
     *
     * @param automaton an automaton over Unicode code points
     * @return the compiled byte-level automaton
     * @throws org.apache.lucene.util.automaton.TooComplexToDeterminizeException if determinization is too costly
     */
    @VisibleForTesting
    public static CompiledAutomaton compile(Automaton automaton)
    {
        return new CompiledAutomaton(automaton, null, true, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT, false);
    }

    /**
     * As {@link #compile(Automaton)}, for an automaton whose finiteness is known: Lucene would otherwise compute
     * it by a recursive walk of the automaton that gives up (with an {@code IllegalArgumentException}) past 1000
     * states, i.e. on a pattern whose first literal is longer than that.
     *
     * @param finite whether the automaton accepts a finite language
     */
    private static CompiledAutomaton compile(Automaton automaton, boolean finite)
    {
        return new CompiledAutomaton(automaton, finite, true, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT, false);
    }

    /**
     * Returns whether the automaton accepts the given value bytes, handling all
     * {@link CompiledAutomaton.AUTOMATON_TYPE}s (the {@code ALL}/{@code NONE}/{@code SINGLE} simplifications have
     * no {@link org.apache.lucene.util.automaton.ByteRunAutomaton}).
     */
    public static boolean accepts(CompiledAutomaton automaton, byte[] valueBytes)
    {
        return accepts(automaton, valueBytes, 0, valueBytes.length);
    }

    /**
     * Zero-copy variant for the per-row post-filter paths (including replica filtering protection): cell
     * values are almost always slices of a larger row buffer, so materializing a fresh {@code byte[]} per
     * candidate row is pure garbage; array-backed buffers are run in place, only direct buffers are copied.
     */
    public static boolean accepts(CompiledAutomaton automaton, ByteBuffer value)
    {
        if (value.hasArray())
            return accepts(automaton, value.array(), value.arrayOffset() + value.position(), value.remaining());
        return accepts(automaton, ByteBufferUtil.getArray(value));
    }

    public static boolean accepts(CompiledAutomaton automaton, byte[] valueBytes, int offset, int length)
    {
        switch (automaton.type)
        {
            case NONE:
                return false;
            case ALL:
                return true;
            case SINGLE:
                return Arrays.equals(automaton.term.bytes, automaton.term.offset, automaton.term.offset + automaton.term.length,
                                     valueBytes, offset, offset + length);
            case NORMAL:
                return automaton.runAutomaton.run(valueBytes, offset, length);
            default:
                throw new AssertionError("Unknown automaton type: " + automaton.type);
        }
    }

    /**
     * Builds a byte-level automaton accepting all values that end with the given literal suffix
     * ({@code LIKE '%<term>'}). The CQL layer never produces a suffix containing {@code %} (a pattern with an inner
     * wildcard is a {@link Operator#LIKE_MATCHES} pattern, see {@code LikeRestriction#makeSpecific}); any
     * {@code %} in the value is matched literally, like by the {@link Operator#LIKE_SUFFIX} post-filter. Not cached.
     */
    @VisibleForTesting
    public static CompiledAutomaton suffixAutomaton(String suffix)
    {
        return compile(Operations.concatenate(Automata.makeAnyString(), Automata.makeString(suffix)), false);
    }

    /**
     * Builds a byte-level automaton accepting all values that contain the given literal substring
     * ({@code LIKE '%<term>%'}). As for {@link #suffixAutomaton}, any {@code %} in the value is matched literally.
     * Not cached.
     */
    @VisibleForTesting
    public static CompiledAutomaton containsAutomaton(String substring)
    {
        return compile(Operations.concatenate(List.of(Automata.makeAnyString(),
                                                      Automata.makeString(substring),
                                                      Automata.makeAnyString())), false);
    }

    /**
     * The entry point of the pattern operators: returns the {@link CompiledAutomaton} for a pattern-matching
     * operator and its restriction value, from the compile cache when it holds it, translating the CQL-level
     * semantics of each operator:
     * <ul>
     *   <li>{@link Operator#LIKE_SUFFIX} / {@link Operator#LIKE_CONTAINS}: the value is the literal left once
     *       {@code LikeRestriction#makeSpecific} trimmed the leading/trailing {@code %} wildcards of a pattern
     *       without inner wildcards; it is matched literally;</li>
     *   <li>{@link Operator#LIKE_MATCHES}: the value is a pattern in internal form (see {@link #ESCAPE}), either
     *       wildcard-free (exact match) or the whole pattern of a LIKE with an inner wildcard (including any
     *       leading/trailing ones), see {@link #patternAutomaton};</li>
     *   <li>{@link Operator#TOKEN_LIKE}: the same as {@link Operator#LIKE_MATCHES}, whose cache entries it shares;</li>
     *   <li>{@link Operator#REGEX}: the value is a regular expression matching whole values, see
     *       {@link RegexAutomaton};</li>
     *   <li>{@link Operator#TOKEN_REGEX}: as {@link Operator#REGEX}, excluding the empty string;</li>
     *   <li>{@link Operator#FUZZY} / {@link Operator#TOKEN_FUZZY}: the value is an edit limit and a term, see
     *       {@link #fuzzyValue}.</li>
     * </ul>
     *
     * @param operator the pattern operator
     * @param value the restriction value, as stored in the {@code RowFilter} expression
     * @param column the restricted column name, only used in error messages; {@code null} if unknown
     * @return the compiled automaton
     * @throws InvalidPatternException if the pattern is syntactically invalid or too complex to determinize
     */
    public static CompiledAutomaton forPatternOperator(Operator operator, ByteBuffer value, Object column)
    {
        // Zero-copy, lock-free probe: this runs per candidate row from the Operator#isSatisfiedBy post-filters,
        // so it must neither copy the pattern buffer nor contend on a shared monitor. ByteBuffer#equals/hashCode
        // compare content, so the caller's buffer can key the lookup directly.
        Operator cacheOperator = operator.isTokenPattern() && operator != Operator.TOKEN_LIKE ? operator : operator.termOperator();
        CacheKey probe = new CacheKey(cacheOperator, value);
        CompiledAutomaton cached = COMPILE_CACHE.getIfPresent(probe);
        if (cached != null)
            return cached;

        CompiledAutomaton automaton;
        try
        {
            automaton = buildForPatternOperator(cacheOperator, value);
        }
        catch (TooComplexToDeterminizeException | IllegalArgumentException e)
        {
            // not cached: the query fails on the first evaluation
            throw new InvalidPatternException(operator, column, String.valueOf(e.getMessage()));
        }

        // Store under a defensive copy of the pattern bytes: the static cache must not retain (and potentially
        // pin) a buffer owned by the caller. A concurrent compile of the same pattern just replaces the entry
        // with an equivalent value.
        COMPILE_CACHE.put(new CacheKey(cacheOperator, ByteBufferUtil.clone(value)), automaton);
        return automaton;
    }

    private static CompiledAutomaton buildForPatternOperator(Operator operator, ByteBuffer value)
    {
        switch (operator)
        {
            case REGEX:
                return compileRegex(regexAutomaton(utf8(value)));
            case TOKEN_REGEX:
                return compileRegex(regexAutomaton(utf8(value)), "");
            case FUZZY:
            case TOKEN_FUZZY:
                return compileFuzzy(operator, utf8(fuzzyTerm(value)), maxEdits(value), "");
            case LIKE_SUFFIX:
                return suffixAutomaton(utf8(value));
            case LIKE_CONTAINS:
                return containsAutomaton(utf8(value));
            case LIKE_MATCHES:
                return patternAutomaton(utf8(value));
            default:
                throw new AssertionError("Not a pattern operator: " + operator);
        }
    }

    /**
     * @param operator FUZZY, or TOKEN_FUZZY to leave out the empty string
     * @param edits from 0 to {@link #MAX_EDITS}
     * @param before what each string has before the part that has to match
     * @throws IllegalArgumentException if the term is too long
     * @throws TooComplexToDeterminizeException if the automaton is too large
     */
    public static CompiledAutomaton compileFuzzy(Operator operator, String term, int edits, String before)
    {
        // The Levenshtein construction visits every distinct character for every state, before determinization.
        int limit = edits == 0 ? MAX_STATES - 1 : MAX_FUZZY_TERM_LENGTH;
        if (term.codePointCount(0, term.length()) > limit)
            throw new IllegalArgumentException(operator + " term exceeds " + limit + " characters");
        Automaton fuzzy = new LevenshteinAutomata(term, true).toAutomaton(edits);
        if (operator == Operator.TOKEN_FUZZY)
            fuzzy = nonEmpty(fuzzy);
        return boundedCompile(before.isEmpty() ? fuzzy : Operations.concatenate(Automata.makeString(before), fuzzy), true, MAX_FUZZY_STATES);
    }

    /** FUZZY and TOKEN_FUZZY store the edit limit in the first byte of the row filter value, followed by the UTF-8 term. */
    public static ByteBuffer fuzzyValue(Operator operator, ByteBuffer term, int edits, Object column)
    {
        if (edits < 0 || edits > MAX_EDITS)
            throw new InvalidPatternException(operator, column, "The edit limit must be between 0 and " + MAX_EDITS);
        // read commands serialize the value with an unsigned short length
        if (term.remaining() >= FBUtilities.MAX_UNSIGNED_SHORT)
            throw new InvalidPatternException(operator, column, "The term exceeds " + (FBUtilities.MAX_UNSIGNED_SHORT - 1) + " bytes");
        return ByteBuffer.allocate(1 + term.remaining()).put((byte) edits).put(term.duplicate()).flip();
    }

    public static int maxEdits(ByteBuffer value)
    {
        if (!value.hasRemaining() || Byte.toUnsignedInt(value.get(value.position())) > MAX_EDITS)
            throw new IllegalArgumentException("Invalid FUZZY edit limit");
        return value.get(value.position());
    }

    public static ByteBuffer fuzzyTerm(ByteBuffer value)
    {
        if (!value.hasRemaining())
            throw new IllegalArgumentException("Invalid FUZZY term");
        return value.duplicate().position(value.position() + 1);
    }

    /**
     * @param pattern as of {@link Operator#REGEX}
     * @return the deterministic automaton, on characters
     * @throws IllegalArgumentException if the pattern is invalid or too large
     * @throws TooComplexToDeterminizeException if the pattern is too large
     */
    public static Automaton regexAutomaton(String pattern)
    {
        return RegexAutomaton.build(pattern);
    }

    /**
     * @param pattern that {@link #regexAutomaton} accepts
     * @return a pattern in internal form that matches all strings that this one does, and maybe others
     */
    public static String regexToLike(String pattern)
    {
        return RegexAutomaton.toLike(pattern);
    }

    /**
     * @param automaton of {@link #regexAutomaton}
     * @throws IllegalArgumentException if the automaton is too large
     * @throws TooComplexToDeterminizeException if the automaton is too large
     */
    public static CompiledAutomaton compileRegex(Automaton automaton)
    {
        // Lucene would compute the finiteness by a recursive walk that gives up past 1000 states. It is only
        // used to optimize the automata of infinite languages.
        return boundedCompile(automaton, false, MAX_STATES);
    }

    /**
     * For a search that has more in its index than the strings themselves.
     *
     * @param automaton of {@link #regexAutomaton}. The empty string is left out
     * @param before what each string has before the part that has to match
     * @throws IllegalArgumentException if the automaton is too large
     * @throws TooComplexToDeterminizeException if the automaton is too large
     */
    public static CompiledAutomaton compileRegex(Automaton automaton, String before)
    {
        Automaton matching = acceptsAll(automaton) ? nonEmptyAnyString() : nonEmpty(automaton);
        return compileRegex(before.isEmpty() ? matching : Operations.concatenate(Automata.makeString(before), matching));
    }

    private static Automaton nonEmpty(Automaton automaton)
    {
        if (automaton.getNumStates() == 0 || !automaton.isAccept(0))
            return automaton;
        return Operations.intersection(automaton, nonEmptyAnyString());
    }

    private static Automaton nonEmptyAnyString()
    {
        Automaton notEmpty = new Automaton();
        int start = notEmpty.createState();
        int end = notEmpty.createState();
        notEmpty.setAccept(end, true);
        notEmpty.addTransition(start, end, Character.MIN_CODE_POINT, Character.MAX_CODE_POINT);
        notEmpty.addTransition(end, end, Character.MIN_CODE_POINT, Character.MAX_CODE_POINT);
        notEmpty.finishState();
        return notEmpty;
    }

    /**
     * @param automaton of {@link #regexAutomaton}
     * @return whether it accepts all strings, maybe without the empty one
     */
    public static boolean acceptsAll(Automaton automaton)
    {
        Transition transition = new Transition();
        for (int state = 0; state < automaton.getNumStates(); state++)
        {
            int next = Character.MIN_CODE_POINT;
            int count = automaton.initTransition(state, transition);
            for (int i = 0; i < count; i++)
            {
                automaton.getNextTransition(transition);
                if (transition.min > next || !automaton.isAccept(transition.dest))
                    return false;
                next = transition.max + 1;
            }
            if (next <= Character.MAX_CODE_POINT)
                return false;
        }
        return automaton.getNumStates() > 0;
    }

    private static CompiledAutomaton boundedCompile(Automaton automaton, boolean finite, int maxStates)
    {
        // CompiledAutomaton would do this conversion too, but build the transition table before the size is known
        Automaton utf8 = Operations.determinize(new UTF32ToUTF8().convert(automaton), maxStates);
        if (utf8.getNumStates() > maxStates)
            throw new IllegalArgumentException("UTF-8 pattern exceeds " + maxStates + " states");
        return new CompiledAutomaton(utf8, finite, true, maxStates, true);
    }

    private static String utf8(ByteBuffer value)
    {
        return StandardCharsets.UTF_8.decode(value.duplicate()).toString();
    }

    /**
     * Compile-cache key: (operator, pattern buffer), compared and hashed by buffer content.
     * {@link ByteBuffer#equals}/{@link ByteBuffer#hashCode} are content-based over the remaining bytes, so lookup
     * keys can wrap the caller's buffer without copying it; only keys actually stored in the cache hold a
     * defensive copy (see {@link #forPatternOperator}).
     */
    private static final class CacheKey
    {
        private final Operator operator;
        private final ByteBuffer value;

        CacheKey(Operator operator, ByteBuffer value)
        {
            this.operator = operator;
            this.value = value;
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof CacheKey))
                return false;
            CacheKey other = (CacheKey) o;
            return operator == other.operator && value.equals(other.value);
        }

        @Override
        public int hashCode()
        {
            return 31 * operator.hashCode() + value.hashCode();
        }
    }
}
