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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.IntUnaryOperator;
import javax.annotation.Nullable;

import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.index.json.pattern.Expansions;
import org.apache.cassandra.index.json.pattern.Expansions.Expansion;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.CheckedInput;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The words that a client searches for, as {@link TextPaths#query} finds them in its text. Without a word it matches no
 * document.
 */
public final class TextQuery
{
    public static final int MAX_WORDS = 512;
    public static final int MAX_PATHS = 16;
    /** With the other forms of each, at most one for each path. */
    static final int MAX_FORMS = MAX_PATHS * MAX_WORDS;
    /** With a second one for each path. */
    static final int MAX_FIELDS = 2 * MAX_PATHS;
    public static final float MIN_WEIGHT = 0.01f;
    public static final float MAX_WEIGHT = 100;
    public static final int MAX_PREFIX_LENGTH = 20;
    /** For the start of a word. */
    public static final int MAX_EXPANSIONS = 1000;
    /** Of a ranked search, which has a list of rows open for each word that it searches for at each path. */
    public static final int MAX_LISTS = 8000;
    public static final int MAX_EXPANSIONS_OF_FUZZY = 200;
    private static final int DEFAULT_EXPANSIONS_OF_FUZZY = 50;
    /** The start of a word matches many more words than one with typing errors. */
    private static final int DEFAULT_EXPANSIONS_OF_PREFIX = 200;

    public static final IVersionedSerializer<TextQuery> serializer = new Serializer();

    /**
     * How the words of a query are looked for.
     */
    public static final class Options
    {
        final boolean isAll;
        /** By the number of words, how many of them a document needs, or {@code null} for all or any. */
        @Nullable
        final IntUnaryOperator minWords;
        final int maxEdits;
        final int prefixLength;
        final boolean areEditsExact;
        final boolean hasPrefix;
        /** 0 for the default, which each kind of word has for itself. */
        final int maxExpansions;
        final boolean isCrossFields;
        final float shareOfOtherPaths;
        final boolean isOfOnePath;

        public Options(boolean isAll, int maxEdits, int prefixLength, boolean hasPrefix, @Nullable Integer maxExpansions) throws InvalidTextQueryException
        {
            this(isAll, maxEdits, prefixLength, false, hasPrefix, maxExpansions, false, 0, false);
        }

        /**
         * @param isAll whether a document needs all words, each at one of the paths, or any of them
         * @param maxEdits up to which another word stands for one of the query, 0 for none
         * @param prefixLength the first characters that such a word has in common with it
         * @param areEditsExact whether a short word has as many edits as a long one
         * @param hasPrefix whether the last word of the query can be the start of a word
         * @param maxExpansions the words that stand for one of the query in a ranked search. In a filter all of them do.
         * {@code null} for the default
         * @param isCrossFields whether a word is equally rare at all paths, by the largest of its counts there, and not by the one of each path
         * @param shareOfOtherPaths from 0 to 1, the part of what a word adds at a path that isn't its best one that counts too
         * @param isOfOnePath whether each path needs its own words, and a document has the score of its best path or the sum of them
         */
        public Options(boolean isAll, int maxEdits, int prefixLength, boolean areEditsExact, boolean hasPrefix, @Nullable Integer maxExpansions,
                       boolean isCrossFields, float shareOfOtherPaths, boolean isOfOnePath) throws InvalidTextQueryException
        {
            this(isAll, null, maxEdits, prefixLength, areEditsExact, hasPrefix, maxExpansions, isCrossFields, shareOfOtherPaths, isOfOnePath);
        }

        /**
         * @param minWords by the number of words, how many of them a document needs. {@code null} if {@code isAll} tells
         */
        public Options(boolean isAll, @Nullable IntUnaryOperator minWords, int maxEdits, int prefixLength, boolean areEditsExact, boolean hasPrefix,
                       @Nullable Integer maxExpansions, boolean isCrossFields, float shareOfOtherPaths, boolean isOfOnePath) throws InvalidTextQueryException
        {
            check("number of edits", maxEdits, 0, StringPattern.MAX_EDITS);
            check("length of the prefix", prefixLength, 0, MAX_PREFIX_LENGTH);
            if (maxExpansions != null)
                check("number of expansions", maxExpansions, 1, hasPrefix ? MAX_EXPANSIONS : MAX_EXPANSIONS_OF_FUZZY);
            this.isAll = isAll && minWords == null;
            this.minWords = minWords;
            this.maxEdits = maxEdits;
            this.prefixLength = prefixLength;
            this.areEditsExact = areEditsExact;
            this.hasPrefix = hasPrefix;
            this.maxExpansions = maxExpansions == null ? 0 : maxExpansions;
            this.isCrossFields = isCrossFields;
            this.shareOfOtherPaths = shareOfOtherPaths;
            this.isOfOnePath = isOfOnePath;
        }

        private static void check(String what, int value, int min, int max) throws InvalidTextQueryException
        {
            if (value < min || value > max)
                throw new InvalidTextQueryException("The " + what + " of a text search must be from " + min + " to " + max);
        }
    }

    private enum Kind
    {
        EXACT, FUZZY,
        /** With as many edits for a short word as for a long one. */
        FUZZY_WITH_EXACT_EDITS,
        PREFIX,
        /** Only in a filter. The term is the pattern as the client has written it. */
        LIKE,
        /** Only in a filter. The term is the regular expression. */
        REGEX,
        /** Only in a filter. */
        ANY
    }

    /**
     * One word, with the others that the analyzer gives at its place. Each of them stands for the word, and so do the words
     * of the index that match its pattern.
     * <p>
     * A word is there in several forms if the paths have different query analyzers, or if only some of them have a second field
     * for typing, as this field has other words. Each form after the first one {@link #isAlternative} then.
     */
    public static final class Word
    {
        private static final byte[] NO_KEY = new byte[0];

        /** With the {@link #key} before each, but for a pattern of the client. */
        private final List<byte[]> terms;
        /** What the index has before the words of a member of an object, see {@link MemberWords}. */
        private final byte[] key;
        private final Kind kind;
        private final int maxEdits;
        private final int prefixLength;
        /** A bit for each path of the query where the word is looked for. */
        private final long places;
        private final boolean isAlternative;
        /** Made when it is first asked for. */
        private volatile StringPattern pattern;

        private Word(List<byte[]> terms, byte[] key, Kind kind, int maxEdits, int prefixLength, long places, boolean isAlternative)
        {
            TreeSet<byte[]> sorted = new TreeSet<>(Arrays::compareUnsigned);
            sorted.addAll(terms);
            this.terms = Collections.unmodifiableList(new ArrayList<>(sorted));
            this.key = key;
            this.kind = kind;
            this.maxEdits = maxEdits;
            this.prefixLength = prefixLength;
            this.places = places;
            this.isAlternative = isAlternative;
        }

        /**
         * @param i the number of a path of the query
         * @return whether the word is looked for there
         */
        public boolean isAt(int i)
        {
            return (places >>> i & 1) != 0;
        }

        /**
         * @return whether it stands for the same word as the one before it, so that a document needs only one of them
         */
        public boolean isAlternative()
        {
            return isAlternative;
        }

        Word asAlternative()
        {
            Word word = new Word(terms, key, kind, maxEdits, prefixLength, places, true);
            word.pattern = pattern;
            return word;
        }

        /**
         * @param key as of {@link MemberWords}
         * @return the word in a member of an object, at those of the paths
         */
        Word ofMember(byte[] key, long places) throws InvalidTextQueryException
        {
            if (isFuzzy(kind))
                MemberWords.checkIsShort(key);
            List<byte[]> ofMember = new ArrayList<>(terms.size());
            for (byte[] term : terms)
            {
                if (key.length + term.length > TextPaths.MAX_WORD_BYTES)
                    throw new InvalidTextQueryException("A word of a text search has more than " + TextPaths.MAX_WORD_BYTES + " bytes, with the name of the member before it");
                ofMember.add(Bytes.concat(key, term));
            }
            return new Word(ofMember, key, kind, maxEdits, prefixLength, places, isAlternative);
        }

        boolean isOfMember()
        {
            return key.length > 0;
        }

        /**
         * @return the paths that the word is looked for at, a bit for each
         */
        long places()
        {
            return places;
        }

        Word at(long places)
        {
            Word word = new Word(terms, key, kind, maxEdits, prefixLength, places, isAlternative);
            word.pattern = pattern;
            return word;
        }

        /**
         * @return the word, one of them if the analyzer gives several, or the pattern as the client has written it
         */
        public String text()
        {
            byte[] term = terms.get(0);
            int from = isLike() ? 0 : key.length;
            return new String(term, from, term.length - from, StandardCharsets.UTF_8);
        }

        /**
         * @return the number of characters of a word of the index
         */
        int characters(byte[] term)
        {
            return RankedText.characters(ByteBuffer.wrap(term, key.length, term.length - key.length));
        }

        /**
         * @param characters of a word of the index, with those of the key
         */
        int withoutKey(int characters)
        {
            return characters - RankedText.characters(ByteBuffer.wrap(key));
        }

        /**
         * @return this word at the paths of the other one too, or {@code null} if that is another word. Starts of words stay apart, as fields for typing have others
         */
        @Nullable
        Word join(Word other)
        {
            if (kind == Kind.PREFIX || kind != other.kind || !haveSameTerms(other))
                return null;
            return new Word(terms, key, kind, maxEdits, prefixLength, places | other.places, isAlternative);
        }

        /**
         * @return whether the other one is this word, in any member or none
         */
        boolean hasSameText(Word other)
        {
            if (kind != other.kind || terms.size() != other.terms.size())
                return false;
            for (int i = 0; i < terms.size(); i++)
            {
                byte[] term = terms.get(i);
                byte[] ofOther = other.terms.get(i);
                if (!Arrays.equals(term, key.length, term.length, ofOther, other.key.length, ofOther.length))
                    return false;
            }
            return true;
        }

        private boolean haveSameTerms(Word other)
        {
            if (terms.size() != other.terms.size())
                return false;
            for (int i = 0; i < terms.size(); i++)
            {
                if (!Arrays.equals(terms.get(i), other.terms.get(i)))
                    return false;
            }
            return true;
        }

        boolean isSame(Word other)
        {
            if (places != other.places || isAlternative != other.isAlternative)
                return false;
            return hasSamePattern(other);
        }

        /**
         * @return whether the same terms stand for both, wherever they are looked for
         */
        boolean hasSamePattern(Word other)
        {
            return kind == other.kind && maxEdits == other.maxEdits && prefixLength == other.prefixLength && Arrays.equals(key, other.key) && haveSameTerms(other);
        }

        /**
         * @param others that match the pattern, beside the word itself
         */
        Word withTerms(List<byte[]> others)
        {
            List<byte[]> all = new ArrayList<>(others);
            all.addAll(terms);
            return new Word(all, key, Kind.EXACT, 0, 0, places, isAlternative);
        }

        /**
         * @param isLast whether somebody may still be typing it
         */
        static Word of(List<byte[]> terms, Options options, boolean isLast, long places)
        {
            Kind kind = Kind.EXACT;
            if (terms.size() == 1)
            {
                if (options.hasPrefix && isLast)
                    kind = Kind.PREFIX;
                else if (options.maxEdits > 0 && canHaveEdits(new String(terms.get(0), StandardCharsets.UTF_8)))
                    kind = options.areEditsExact ? Kind.FUZZY_WITH_EXACT_EDITS : Kind.FUZZY;
            }
            return new Word(terms, NO_KEY, kind, options.maxEdits, options.prefixLength, places, false);
        }

        /**
         * One that no analyzer has seen.
         */
        static Word written(byte[] term, int maxEdits, int prefixLength, boolean areEditsExact, long places)
        {
            Kind kind = maxEdits == 0 ? Kind.EXACT : areEditsExact ? Kind.FUZZY_WITH_EXACT_EDITS : Kind.FUZZY;
            return new Word(Collections.singletonList(term), NO_KEY, kind, maxEdits, prefixLength, places, false);
        }

        /**
         * Any word that matches the pattern.
         *
         * @param key that the pattern begins with
         */
        static Word like(String written, StringPattern pattern, byte[] key, long places)
        {
            Word word = new Word(Collections.singletonList(written.getBytes(StandardCharsets.UTF_8)), key, Kind.LIKE, 0, 0, places, false);
            word.pattern = pattern;
            return word;
        }

        /**
         * Any word that matches the regular expression.
         *
         * @param pattern of the expression, after the key
         */
        static Word regex(String expression, StringPattern pattern, byte[] key, long places)
        {
            Word word = new Word(Collections.singletonList(expression.getBytes(StandardCharsets.UTF_8)), key, Kind.REGEX, 0, 0, places, false);
            word.pattern = pattern;
            return word;
        }

        /**
         * Any word at the paths, or of a member of the objects there.
         */
        static Word any(String written, byte[] key, long places)
        {
            Word word = new Word(Collections.singletonList(written.getBytes(StandardCharsets.UTF_8)), key, Kind.ANY, 0, 0, places, false);
            word.pattern = StringPattern.startingWith(new String(key, StandardCharsets.UTF_8));
            return word;
        }

        private static boolean isFuzzy(Kind kind)
        {
            return kind == Kind.FUZZY || kind == Kind.FUZZY_WITH_EXACT_EDITS;
        }

        /**
         * @return whether the pattern is one of the client
         */
        public boolean isLike()
        {
            return kind == Kind.LIKE || kind == Kind.REGEX || kind == Kind.ANY;
        }

        /**
         * @return whether there is a {@link #pattern}, without making it
         */
        boolean hasPattern()
        {
            return kind != Kind.EXACT;
        }

        /**
         * @return {@code null} when only the terms stand for the word. If there is a pattern, there is one term
         */
        @Nullable
        public StringPattern pattern()
        {
            if (kind == Kind.EXACT)
                return null;
            StringPattern result = pattern;
            if (result == null)
            {
                String before = new String(key, StandardCharsets.UTF_8);
                result = kind == Kind.PREFIX ? StringPattern.startingWith(before + text()) : StringPattern.fuzzy(text(), maxEdits, prefixLength, kind == Kind.FUZZY_WITH_EXACT_EDITS, true, before);
                pattern = result;
            }
            return result;
        }

        /**
         * @return the best terms that match the pattern
         */
        List<Expansion> expansions(List<Words> sources, int limit, LimitedWords.Steps steps) throws IOException
        {
            List<Words> limited = new ArrayList<>(sources.size());
            for (Words words : sources)
                limited.add(new LimitedWords(words, steps));
            List<Expansion> expansions = Expansions.best(pattern(), limited, limit);
            steps.spend();
            return expansions;
        }

        void serialize(DataOutputPlus out) throws IOException
        {
            out.writeByte(kind.ordinal());
            out.writeBoolean(isAlternative);
            out.writeUnsignedVInt(places);
            out.writeUnsignedVInt32(maxEdits);
            out.writeUnsignedVInt32(prefixLength);
            ByteArrayUtil.writeWithVIntLength(key, out);
            out.writeUnsignedVInt32(terms.size());
            for (byte[] term : terms)
                ByteArrayUtil.writeWithVIntLength(term, out);
        }

        long serializedSize()
        {
            long size = 1 + TypeSizes.sizeof(isAlternative) + TypeSizes.sizeofUnsignedVInt(places) + TypeSizes.sizeofUnsignedVInt(maxEdits) + TypeSizes.sizeofUnsignedVInt(prefixLength)
                        + ByteArrayUtil.serializedSizeWithVIntLength(key) + TypeSizes.sizeofUnsignedVInt(terms.size());
            for (byte[] term : terms)
                size += ByteArrayUtil.serializedSizeWithVIntLength(term);
            return size;
        }

        /**
         * The bytes can come from a client, in a paging state.
         */
        static Word deserialize(DataInputPlus in) throws IOException
        {
            int ordinal = in.readUnsignedByte();
            check(ordinal < Kind.LIKE.ordinal());
            Kind kind = Kind.values()[ordinal];
            boolean isAlternative = in.readBoolean();
            long places = in.readUnsignedVInt();
            int maxEdits = CheckedInput.readNumber(in, StringPattern.MAX_EDITS);
            int prefixLength = CheckedInput.readNumber(in, MAX_PREFIX_LENGTH);
            byte[] key = readTerm(in);
            check(MemberWords.isKey(key) && (!isFuzzy(kind) || key.length <= MemberWords.MAX_KEY_BYTES_OF_PATTERN));
            int count = CheckedInput.readCount(in, MAX_TERMS_OF_WORD);
            check(kind == Kind.EXACT ? count > 0 : count == 1);
            List<byte[]> terms = new ArrayList<>(count);
            for (int i = 0; i < count; i++)
            {
                byte[] term = readTerm(in);
                check(term.length >= key.length && Arrays.equals(term, 0, key.length, key, 0, key.length));
                terms.add(term);
            }
            Word word = new Word(terms, key, kind, maxEdits, prefixLength, places, isAlternative);
            if (isFuzzy(kind))
            {
                String text = word.text();
                check(!text.isEmpty() && text.codePointCount(0, text.length()) <= StringPattern.MAX_WORD_CHARACTERS);
            }
            return word;
        }

        private boolean isIn(TextDocument.Text text)
        {
            for (int i = 0; !isLike() && i < terms.size(); i++)
            {
                if (text.frequency(terms.get(i)) > 0)
                    return true;
            }
            StringPattern pattern = pattern();
            if (pattern == null)
                return false;
            for (int i = 0; i < text.size(); i++)
            {
                if (text.matches(i, pattern))
                    return true;
            }
            return false;
        }

        /**
         * @return each once, in the order of the bytes
         */
        public List<byte[]> terms()
        {
            return terms;
        }
    }

    static final int MAX_TERMS_OF_WORD = 1024;
    /** A filter can keep one of a thousand, and they still fill a page. */
    static final int MANY_ROWS_OF_SHORT_WORDS = 1 << 17;

    private final int[] paths;
    private final float[] weights;
    /** By path, its number among those of the client. A second field of a path has the same as the path. */
    private final int[] fields;
    private final List<Word> words;
    private final boolean isAll;
    private final int minWords;
    /** 0 for the default. */
    private final int maxExpansions;
    private final boolean isCrossFields;
    private final float shareOfOtherPaths;
    /** By field, how many of its words it needs when each path needs its own words, 0 if it has none, {@code null} otherwise. */
    @Nullable
    private final int[] minWordsOfField;
    @Nullable
    private final TextPhrase phrase;
    /** One per path for an order by a phrase. The statistics request needs only the words. */
    final List<TextPhrase> rankedPhrases;
    /** Of the defaults, so that a client that has given no number gets no error for too many lists. */
    private final double shareOfDefaults;
    /** The words that a pattern stands for in a segment at a path, by the three, {@code null} if they aren't kept. */
    @Nullable
    private Map<List<Object>, List<byte[]>> termsOfPatterns;

    TextQuery(int[] paths, float[] weights, List<Word> words, boolean isAll, int maxExpansions)
    {
        this(paths, weights, new int[paths.length], words, isAll, 1, maxExpansions, false, 0, null, null, List.of());
    }

    /**
     * @param phrase that the rows with all words must have, {@code null} for none
     */
    TextQuery(int path, List<Word> words, @Nullable TextPhrase phrase)
    {
        this(new int[]{ path }, new float[]{ 1 }, new int[1], words, true, 1, 0, false, 0, null, phrase, List.of());
    }

    TextQuery(int[] paths, float[] weights, int[] fields, List<Word> words, boolean isAll, int minWords, int maxExpansions, boolean isCrossFields, float shareOfOtherPaths,
              @Nullable int[] minWordsOfField)
    {
        this(paths, weights, fields, words, isAll, minWords, maxExpansions, isCrossFields, shareOfOtherPaths, minWordsOfField, null, List.of());
    }

    TextQuery(int[] paths, float[] weights, int[] fields, List<Word> words, boolean isAll, int minWords, int maxExpansions, boolean isCrossFields, float shareOfOtherPaths,
              @Nullable int[] minWordsOfField, @Nullable TextPhrase phrase, List<TextPhrase> rankedPhrases)
    {
        this.phrase = phrase;
        this.rankedPhrases = rankedPhrases;
        this.paths = paths;
        this.weights = weights;
        this.fields = fields;
        this.words = Collections.unmodifiableList(words);
        this.isAll = isAll;
        this.minWords = minWords;
        this.maxExpansions = maxExpansions;
        this.isCrossFields = isCrossFields;
        this.shareOfOtherPaths = shareOfOtherPaths;
        this.minWordsOfField = minWordsOfField;
        long ofTerms = 0;
        long ofPatterns = 0;
        for (Word word : words)
        {
            ofTerms += word.kind == Kind.EXACT ? (long) word.terms.size() * Long.bitCount(word.places) : 0;
            ofPatterns += word.kind == Kind.EXACT ? 0 : (long) defaultExpansions(word) * Long.bitCount(word.places);
        }
        shareOfDefaults = shareOfDefaults(listsOfTerm(isAll || minWords > 1, shareOfOtherPaths, isOfOnePath()), ofTerms, ofPatterns);
    }

    private static int defaultExpansions(Word word)
    {
        return defaultExpansions(word.kind == Kind.PREFIX);
    }

    public static int defaultExpansions(boolean isPrefix)
    {
        return isPrefix ? DEFAULT_EXPANSIONS_OF_PREFIX : DEFAULT_EXPANSIONS_OF_FUZZY;
    }

    /**
     * @param ofTerms the lists of all words without a pattern
     * @param ofPatterns those of the others, with the default number of expansions for each
     */
    public static double shareOfDefaults(int listsOfTerm, long ofTerms, long ofPatterns)
    {
        return Math.min(1, Math.max(0, MAX_LISTS / listsOfTerm - ofTerms) / (double) Math.max(1, ofPatterns));
    }

    /**
     * A longer word is only looked for as written.
     */
    public static boolean canHaveEdits(String word)
    {
        return word.codePointCount(0, word.length()) <= StringPattern.MAX_WORD_CHARACTERS;
    }

    /**
     * @return the number of paths that are searched. A second field of a path is one of them
     */
    public int pathCount()
    {
        return paths.length;
    }

    /**
     * @return the place in the {@link TextPaths} of a path that is searched
     */
    public int path(int i)
    {
        return paths[i];
    }

    int field(int i)
    {
        return fields[i];
    }

    public float weight(int i)
    {
        return weights[i];
    }

    /**
     * @return in the order of the text; one that it has twice is there twice
     */
    public List<Word> words()
    {
        return words;
    }

    /**
     * @return the number of words, without the other forms of each
     */
    public int wordCount()
    {
        int count = 0;
        for (Word word : words)
            count += word.isAlternative() ? 0 : 1;
        return count;
    }

    public boolean isAll()
    {
        return isAll;
    }

    /**
     * @return how many of the words a document needs if it doesn't need all, 1 for any of them. The forms of a word are one
     */
    public int minWords()
    {
        return minWords;
    }

    TextQuery withWords(List<Word> changed)
    {
        return new TextQuery(paths, weights, fields, changed, isAll, minWords, maxExpansions, isCrossFields, shareOfOtherPaths, minWordsOfField, phrase, rankedPhrases);
    }

    public TextQuery copy()
    {
        TextQuery copy = new TextQuery(paths, weights, fields, words, isAll, minWords, maxExpansions, isCrossFields, shareOfOtherPaths, minWordsOfField, phrase, rankedPhrases);
        copy.termsOfPatterns = termsOfPatterns;
        return copy;
    }

    /**
     * @return a copy for one search, which goes through all words of a segment only once for a pattern, also in its own copies
     */
    public TextQuery ofOneSearch()
    {
        TextQuery copy = copy();
        copy.termsOfPatterns = new ConcurrentHashMap<>();
        return copy;
    }

    /**
     * @return the words of the segment that match, ascending, {@code null} if nobody has found all of them
     */
    @Nullable
    List<byte[]> knownTerms(TextSegment segment, int path, Word pattern)
    {
        return termsOfPatterns == null ? null : termsOfPatterns.get(List.of(segment, path, pattern));
    }

    void keepTerms(TextSegment segment, int path, Word pattern, List<byte[]> terms)
    {
        if (termsOfPatterns != null)
            termsOfPatterns.put(List.of(segment, path, pattern), terms);
    }

    /**
     * @return a query that finds each text with one of the words, {@code null} if some of them stand for others
     */
    @Nullable
    public TextQuery ofAnyWord()
    {
        for (Word word : words)
        {
            if (word.kind != Kind.EXACT)
                return null;
        }
        return new TextQuery(paths, weights, fields, words, false, 1, maxExpansions, isCrossFields, shareOfOtherPaths, null);
    }

    /**
     * @return each word with its other forms
     */
    private List<List<Word>> wordsWithForms()
    {
        List<List<Word>> all = new ArrayList<>();
        for (Word word : words)
        {
            if (!word.isAlternative())
                all.add(new ArrayList<>());
            all.get(all.size() - 1).add(word);
        }
        return all;
    }

    /**
     * Takes the query apart, for texts that aren't in one place.
     *
     * @param partOfPath by the number of a path in this query, which part of the texts it belongs to
     * @return for each word that a document needs a query for each part that it can be in, {@code null} if the document needs more than one of the words and not all of them,
     * or if their places or paths matter
     */
    @Nullable
    public List<List<TextQuery>> byWordAndPart(List<?> partOfPath)
    {
        if (!isOfWordsAlone() || !isAll && minWords > 1)
            return null;
        List<List<TextQuery>> all = new ArrayList<>();
        for (List<Word> word : wordsWithForms())
        {
            List<TextQuery> ofWord = new ArrayList<>();
            for (Object part : new LinkedHashSet<>(partOfPath))
            {
                TextQuery inPart = anyOf(word, partOfPath, part);
                if (inPart != null)
                    ofWord.add(inPart);
            }
            all.add(ofWord);
        }
        return all;
    }

    /**
     * @return a query for one of the forms at the paths of the part, {@code null} if none of them is looked for there
     */
    @Nullable
    private TextQuery anyOf(List<Word> forms, List<?> partOfPath, Object part)
    {
        int[] kept = new int[paths.length];
        int size = 0;
        for (int i = 0; i < paths.length; i++)
        {
            if (partOfPath.get(i).equals(part))
                kept[size++] = i;
        }
        List<Word> inPart = new ArrayList<>();
        for (Word form : forms)
        {
            long places = 0;
            for (int i = 0; i < size; i++)
                places |= form.isAt(kept[i]) ? 1L << i : 0;
            if (places != 0)
                inPart.add(form.at(places));
        }
        if (inPart.isEmpty())
            return null;
        int[] pathsOfPart = new int[size];
        float[] weightsOfPart = new float[size];
        for (int i = 0; i < size; i++)
        {
            pathsOfPart[i] = paths[kept[i]];
            weightsOfPart[i] = weights[kept[i]];
        }
        return new TextQuery(pathsOfPart, weightsOfPart, inPart, false, maxExpansions);
    }

    /**
     * @return whether {@link #isAll}, {@link #minWords} and the words with their paths say all about the documents that match
     */
    public boolean isOfWordsAlone()
    {
        return phrase == null && rankedPhrases.isEmpty() && minWordsOfField == null && !words.isEmpty();
    }

    /**
     * @return the phrase that the rows with all words must have, whose places are the words, or {@code null}. Only for a filter
     */
    @Nullable
    TextPhrase phrase()
    {
        return phrase;
    }

    /**
     * @return whether a word is equally rare at all paths, by the largest of its counts there. Otherwise its count at each path has to be known
     */
    public boolean isCrossFields()
    {
        return isCrossFields;
    }

    /**
     * @return the part of what a word adds at a path that isn't its best one that counts too, 1 if it counts in full at each path
     */
    public float shareOfOtherPaths()
    {
        return shareOfOtherPaths;
    }

    /**
     * @return whether each path needs its own words
     */
    public boolean isOfOnePath()
    {
        return minWordsOfField != null;
    }

    @Nullable
    int[] minWordsOfField()
    {
        return minWordsOfField;
    }

    /**
     * @return the most lists of rows that a ranked search can need: the words that can stand for those of the query, each at
     * the paths where it is looked for
     */
    public long maxLists()
    {
        long lists = 0;
        for (Word word : words)
            lists += (long) (word.kind == Kind.EXACT ? word.terms.size() : maxExpansions(word)) * Long.bitCount(word.places);
        return lists * listsOfTerm(isAll || minWords > 1, shareOfOtherPaths, isOfOnePath());
    }

    /**
     * @return how often the rows of a term are read: for the best path of the word and for the share of its own one. If all paths count in full, only a search that
     * counts the words of a document needs the best one too
     */
    public static int listsOfTerm(boolean countsWords, float shareOfOtherPaths, boolean isOfOnePath)
    {
        return !isOfOnePath && shareOfOtherPaths > 0 && (shareOfOtherPaths < 1 || countsWords) ? 2 : 1;
    }

    /**
     * @param word one of the query
     * @return how many words can stand for it in a ranked search
     */
    public int maxExpansions(Word word)
    {
        return maxExpansions(word.kind == Kind.PREFIX, maxExpansions, shareOfDefaults);
    }

    /**
     * @param maxExpansions 0 for the default
     */
    public static int maxExpansions(boolean isPrefix, int maxExpansions, double shareOfDefaults)
    {
        if (maxExpansions == 0)
            return Math.max(1, (int) (defaultExpansions(isPrefix) * shareOfDefaults));
        return isPrefix ? maxExpansions : Math.min(maxExpansions, MAX_EXPANSIONS_OF_FUZZY);
    }

    /**
     * The rows with the best scores are found soon if a word that somebody is typing stands alone, so all words that begin with it can count in a ranked search, unless the
     * query gives a number.
     *
     * @param maxSteps for all words in the segments of a node, if a search can have to look at each of them
     */
    public boolean countsAllWords(TextStatistics statistics, long maxSteps)
    {
        for (int i = 0; i < words.size(); i++)
        {
            if (statistics.isStopped(i))
                return false;
        }
        return isStartOfWord() && (statistics.stepsOfAllWords() <= maxSteps || hasManyRowsOfShortWords(statistics));
    }

    /**
     * @return whether the words that are hardly longer than what was typed have so many rows that these fill a page before all others are looked at, as in any text. None of the
     * numbers of orders is so short.
     */
    private boolean hasManyRowsOfShortWords(TextStatistics statistics)
    {
        long rows = 0;
        for (int i = 0; i < words.size(); i++)
        {
            int most = RankedText.characters(ByteBuffer.wrap(words.get(i).terms().get(0))) + TextSearch.LETTERS_AFTER_START[0];
            for (Map.Entry<byte[], long[]> term : statistics.terms(i).entrySet())
            {
                for (long count : term.getValue())
                    rows += RankedText.characters(ByteBuffer.wrap(term.getKey())) <= most ? count : 0;
            }
        }
        return rows >= MANY_ROWS_OF_SHORT_WORDS;
    }

    /**
     * @return the start that a word at the only path has to have, or {@code null} if that isn't all or its rows can't be stored, see {@link StartCounts}
     */
    @Nullable
    byte[] onlyStart()
    {
        if (isAnyWord() || phrase != null || paths.length != 1 || words.size() != 1 || minWords() != 1)
            return null;
        Word word = words.get(0);
        if (word.pattern() == null || !word.pattern().isPrefix())
            return null;
        byte[] start = word.pattern().prefix();
        return StartCounts.canHave(start, word.key.length) ? start : null;
    }

    /**
     * The serialized form is all that the other replicas know of a query, but for the patterns of the client, which aren't sent. Of these it has only the text.
     *
     * @return bytes that only queries have for which the same rows match, {@code null} if the rows are those of one word, or for a phrase
     */
    @Nullable
    public byte[] definition()
    {
        if (phrase != null || !rankedPhrases.isEmpty() || paths.length == 1 && words.size() == 1 && !words.get(0).hasPattern() && words.get(0).terms().size() == 1)
            return null;
        byte[] query = FBUtilities.serialize(this, serializer, 0);
        StringBuilder patterns = new StringBuilder();
        for (Word word : words)
        {
            String pattern = word.hasPattern() ? word.pattern().definition() : "";
            patterns.append(pattern.length()).append(' ').append(pattern);
        }
        return Bytes.concat(Ints.toByteArray(query.length), query, patterns.toString().getBytes(StandardCharsets.UTF_8));
    }

    /**
     * @return whether the counts of the words are stored for what somebody has typed, see {@link StartCounts}
     */
    public boolean hasStoredCounts()
    {
        if (!isStartOfWord())
            return false;
        for (int i = 0; i < words.size(); i++)
        {
            if (!StartCounts.canHave(words.get(i).terms().get(0), words.get(i).key.length))
                return false;
        }
        return true;
    }

    private boolean isStartOfWord()
    {
        // what a word adds at other paths isn't known when its best one is found
        if (maxExpansions != 0 || shareOfOtherPaths > 0 || words.isEmpty())
            return false;
        for (int i = 0; i < words.size(); i++)
        {
            if (words.get(i).kind != Kind.PREFIX || i > 0 && !words.get(i).isAlternative())
                return false;
        }
        return true;
    }

    public boolean matches(@Nullable TextDocument document)
    {
        if (document == null || words.isEmpty())
            return false;
        int found = 0;
        for (int i = 0; i < words.size(); )
        {
            boolean isFound = false;
            do
                isFound |= hasWord(document, words.get(i++));
            while (i < words.size() && words.get(i).isAlternative());
            if (isAll && !isFound)
                return false;
            found += isFound ? 1 : 0;
            if (!isAll && found == minWords)
                return true;
        }
        return isAll;
    }

    public boolean hasPatterns()
    {
        for (Word word : words)
        {
            if (word.pattern() != null)
                return true;
        }
        return false;
    }

    /**
     * A row can have any of several words, one of which is needed.
     *
     * @param first the number of a word
     * @return that of the first one after those that stand for it, too
     */
    int afterAlternatives(int first)
    {
        int next = first + 1;
        while (next < words.size() && (!isAll() && minWords() == 1 || words.get(next).isAlternative()))
            next++;
        return next;
    }

    /**
     * @return whether each row with a word at one of the paths matches
     */
    public boolean isAnyWord()
    {
        return !words.isEmpty() && words.get(0).kind == Kind.ANY;
    }

    /**
     * @param i the number of a path
     * @return what the words that are looked for there begin with, see {@link MemberWords}, empty if the path has no members
     */
    byte[] key(int i)
    {
        for (Word word : words)
        {
            if (word.isAt(i))
                return word.key;
        }
        return Word.NO_KEY;
    }

    /**
     * @return whether a pattern has to be compared with all words
     */
    public boolean isLongWalk()
    {
        for (Word word : words)
        {
            if ((word.kind == Kind.LIKE || word.kind == Kind.REGEX) && word.pattern().prefix().length == word.key.length)
                return true;
        }
        return false;
    }

    /**
     * @param held by the query in the segment, to which the words are added
     * @return the words of a segment that stand for one of the query at the paths where it is looked for. A term that has no pattern is there
     * whether the segment has it or not
     */
    List<byte[]> termsIn(TextIndex index, Word word, HeldTerms held) throws IOException
    {
        if (word.pattern() == null)
        {
            held.addTerms(word.terms.size() * Long.bitCount(word.places));
            return word.terms;
        }

        List<Words> sources = new ArrayList<>(paths.length);
        for (int i = 0; i < paths.length; i++)
        {
            if (word.isAt(i))
                sources.add(index.wordList(paths[i]));
        }
        List<byte[]> terms = new ArrayList<>();
        for (Expansion expansion : word.expansions(sources, Integer.MAX_VALUE, new LimitedWords.Steps(held)))
            terms.add(expansion.word);
        return terms;
    }

    /**
     * @param rows of the index
     * @return at least the number of rows that match, from the counts of the words, unless any word matches
     */
    long expectedRows(TextIndex index, TextIndex.WordCounts counts, long rows, SearchLimit work) throws IOException
    {
        long expected = isAll() && !words.isEmpty() ? rows : 0;
        for (int i = 0; i < words.size(); )
        {
            long ofWord = documentsIn(index, counts, words.get(i++), work);
            for (; i < words.size() && words.get(i).isAlternative(); i++)
                ofWord += documentsIn(index, counts, words.get(i), work);
            expected = isAll() ? Math.min(expected, ofWord) : expected + ofWord;
        }
        return Math.min(rows, expected / minWords());
    }

    /**
     * @return the number of rows of a segment that have a word that stands for one of the query, more than once for a row
     * that has several
     */
    long documentsIn(TextIndex index, TextIndex.WordCounts counts, Word word, SearchLimit work) throws IOException
    {
        long documents = 0;
        for (int i = 0; i < paths.length; i++)
        {
            int path = paths[i];
            if (!word.isAt(i))
                continue;
            if (word.pattern() == null)
            {
                for (byte[] term : word.terms)
                {
                    work.spend(SearchSteps.LOOKUP);
                    documents += counts.documents(path, term);
                }
                continue;
            }
            LimitedWords.Steps steps = new LimitedWords.Steps(work, false);
            documents += Expansions.documents(word.pattern(), new LimitedWords(index.wordList(path), steps));
            steps.spend();
        }
        return documents;
    }

    static byte[] readTerm(DataInputPlus in) throws IOException
    {
        return CheckedInput.readBytes(in, TextPaths.MAX_WORD_BYTES);
    }

    static void check(boolean isValid) throws IOException
    {
        if (!isValid)
            throw new IOException("Not a text search");
    }

    static int readMinWords(DataInputPlus in, boolean isAll) throws IOException
    {
        int minWords = CheckedInput.readNumber(in, MAX_WORDS);
        check(minWords == 1 || minWords > 1 && !isAll);
        return minWords;
    }

    static float readShare(DataInputPlus in) throws IOException
    {
        float share = in.readFloat();
        check(share >= 0 && share <= 1);
        return share;
    }

    static void writeMinWordsOfField(@Nullable int[] minWordsOfField, DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt32(minWordsOfField == null ? 0 : minWordsOfField.length);
        if (minWordsOfField != null)
        {
            for (int count : minWordsOfField)
                out.writeUnsignedVInt32(count);
        }
    }

    @Nullable
    static int[] readMinWordsOfField(DataInputPlus in) throws IOException
    {
        int length = CheckedInput.readNumber(in, MAX_PATHS);
        if (length == 0)
            return null;
        int[] minWordsOfField = new int[length];
        for (int i = 0; i < length; i++)
            minWordsOfField[i] = CheckedInput.readNumber(in, MAX_WORDS);
        return minWordsOfField;
    }

    static long minWordsOfFieldSize(@Nullable int[] minWordsOfField)
    {
        long size = TypeSizes.sizeofUnsignedVInt(minWordsOfField == null ? 0 : minWordsOfField.length);
        if (minWordsOfField != null)
        {
            for (int count : minWordsOfField)
                size += TypeSizes.sizeofUnsignedVInt(count);
        }
        return size;
    }

    private boolean hasWord(TextDocument document, Word word)
    {
        for (int i = 0; i < paths.length; i++)
        {
            TextDocument.Text text = word.isAt(i) ? document.text(paths[i]) : null;
            if (text != null && word.isIn(text))
                return true;
        }
        return false;
    }

    private static final class Serializer implements IVersionedSerializer<TextQuery>
    {
        @Override
        public void serialize(TextQuery query, DataOutputPlus out, int version) throws IOException
        {
            out.writeBoolean(query.isAll);
            out.writeUnsignedVInt32(query.minWords);
            out.writeBoolean(query.isCrossFields);
            out.writeFloat(query.shareOfOtherPaths);
            writeMinWordsOfField(query.minWordsOfField, out);
            out.writeUnsignedVInt32(query.maxExpansions);
            out.writeUnsignedVInt32(query.paths.length);
            for (int i = 0; i < query.paths.length; i++)
            {
                out.writeUnsignedVInt32(query.paths[i]);
                out.writeFloat(query.weights[i]);
                out.writeUnsignedVInt32(query.fields[i]);
            }
            out.writeUnsignedVInt32(query.words.size());
            for (Word word : query.words)
                word.serialize(out);
        }

        @Override
        public TextQuery deserialize(DataInputPlus in, int version) throws IOException
        {
            boolean isAll = in.readBoolean();
            int minWords = readMinWords(in, isAll);
            boolean isCrossFields = in.readBoolean();
            float shareOfOtherPaths = readShare(in);
            int[] minWordsOfField = readMinWordsOfField(in);
            int maxExpansions = CheckedInput.readNumber(in, MAX_EXPANSIONS);
            int[] paths = new int[CheckedInput.readCount(in, MAX_FIELDS)];
            float[] weights = new float[paths.length];
            int[] fields = new int[paths.length];
            for (int i = 0; i < paths.length; i++)
            {
                paths[i] = CheckedInput.readNumber(in, Short.MAX_VALUE);
                weights[i] = in.readFloat();
                fields[i] = CheckedInput.readNumber(in, minWordsOfField == null ? paths.length - 1 : minWordsOfField.length - 1);
            }
            int wordCount = CheckedInput.readCount(in, MAX_FORMS);
            List<Word> words = new ArrayList<>(wordCount);
            for (int i = 0; i < wordCount; i++)
                words.add(Word.deserialize(in));
            return new TextQuery(paths, weights, fields, words, isAll, minWords, maxExpansions, isCrossFields, shareOfOtherPaths, minWordsOfField);
        }

        @Override
        public long serializedSize(TextQuery query, int version)
        {
            long size = TypeSizes.sizeof(query.isAll) + TypeSizes.sizeofUnsignedVInt(query.minWords) + TypeSizes.sizeof(query.isCrossFields) + TypeSizes.sizeof(query.shareOfOtherPaths)
                        + minWordsOfFieldSize(query.minWordsOfField) + TypeSizes.sizeofUnsignedVInt(query.maxExpansions)
                        + TypeSizes.sizeofUnsignedVInt(query.paths.length) + TypeSizes.sizeofUnsignedVInt(query.words.size());
            for (int i = 0; i < query.paths.length; i++)
                size += TypeSizes.sizeofUnsignedVInt(query.paths[i]) + TypeSizes.sizeof(query.weights[i]) + TypeSizes.sizeofUnsignedVInt(query.fields[i]);
            for (Word word : query.words)
                size += word.serializedSize();
            return size;
        }
    }
}
