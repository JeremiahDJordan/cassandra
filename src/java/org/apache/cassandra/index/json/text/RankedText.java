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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntToDoubleFunction;
import java.util.function.ToIntFunction;
import javax.annotation.Nullable;

import com.google.common.hash.Hashing;
import com.google.common.primitives.Longs;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.index.json.pattern.Expansions.Expansion;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.CheckedInput;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteArrayUtil;

/**
 * A ranked search as the coordinator sends it to the replicas and keeps it for the next pages: the words of the query with
 * a weight for each path, and the average length of the texts of each path.
 * <p>
 * The score of a document is the sum over the words of the best {@link #part} of the terms that stand for them. A part is a
 * multiple of 2^-31 and the sum is below 2^22, so it is exact as a double, whatever the order of the words, and is rounded
 * to a float once. If the other paths count too, these are 2^-27 and 2^26. With the weights given, every segment and every replica has the same score for a document, in every bit.
 * <p>
 * If too many terms match the pattern of a word, some are chosen. The replicas get them, but a client gets only their
 * hashes, so what comes back in a paging state {@link #needsWords} before it can be used.
 */
public final class RankedText
{
    /** Of each serialized form. */
    public static final int MAX_BYTES = 32 << 10;

    /** For a request to a replica. */
    public static final IVersionedSerializer<RankedText> serializer = new Serializer(false);
    /** For a paging state, and for the question to a node for its {@link ChosenWords}. */
    public static final IVersionedSerializer<RankedText> stateSerializer = new Serializer(true);

    // BM25 as in Lucene
    private static final float K1 = 1.2f;
    private static final float B = 0.75f;

    /** More than the rarity of any word, with a count of documents that is a long. */
    private static final float MAX_IDF = 45;
    private static final float WEIGHT_LIMIT = MAX_IDF * TextQuery.MAX_WEIGHT;
    private static final int LENGTHS = 256;

    /** Of a word in nearly every document, so that finding it still counts for something. */
    private static final double MIN_IDF = 0.001;
    /** What another term weighs beside a word that is a usual one. */
    private static final double BESIDE_THE_WORD = 0.25;
    /** A term that so many times the documents have as the word itself makes it a rare one. */
    private static final int MUCH_RARER = 3;

    /**
     * A term that stands for a word at one path.
     */
    public static final class Term
    {
        private final int path;
        private final int field;
        private final byte[] bytes;
        private final float weight;

        private Term(int path, int field, byte[] bytes, float weight)
        {
            this.path = path;
            this.field = field;
            this.bytes = bytes;
            this.weight = weight;
        }

        /**
         * @return the place of the path in the {@link TextPaths}
         */
        public int path()
        {
            return path;
        }

        /**
         * @return the number of the path among those of the client. The second field of a path has the same as the path
         */
        int field()
        {
            return field;
        }

        public byte[] bytes()
        {
            return bytes;
        }

        public float weight()
        {
            return weight;
        }
    }

    /**
     * A word of the query. Every term that matches its pattern stands for it, so a replica also finds those that the
     * coordinator hasn't seen. If there are too many, only the word itself and the chosen ones do.
     */
    private static final class Word
    {
        private final TextQuery.Word word;
        /** The paths where it is looked for. */
        private final int[] paths;
        /** Of these paths, see {@link Term#field}. */
        private final int[] fields;
        /** By path, of the word itself. */
        private final float[] weights;
        /** By path, of another term that is as near as the word itself; empty without a pattern. */
        private final float[] otherWeights;
        /** {@code null} when all terms that match stand for the word. */
        @Nullable
        private final List<byte[]> chosen;
        /** All other terms of the nodes that match, in ascending order, {@code null} when only a segment tells them. They can be more than the chosen ones. */
        @Nullable
        private final List<byte[]> found;
        /** Of the chosen terms, in ascending order, as long as these aren't known. */
        @Nullable
        private final long[] hashes;
        /** Made when it is first asked for, as it has every term for each path. */
        @Nullable
        private volatile List<Term> terms;

        private Word(TextQuery.Word word, int[] paths, int[] fields, float[] weights, float[] otherWeights, @Nullable List<byte[]> chosen,
                     @Nullable long[] hashes)
        {
            this(word, paths, fields, weights, otherWeights, chosen, hashes, null);
        }

        private Word(TextQuery.Word word, int[] paths, int[] fields, float[] weights, float[] otherWeights, @Nullable List<byte[]> chosen,
                     @Nullable long[] hashes, @Nullable List<byte[]> found)
        {
            this.word = word;
            this.paths = paths;
            this.fields = fields;
            this.weights = weights;
            this.otherWeights = otherWeights;
            this.chosen = chosen;
            this.hashes = hashes;
            this.found = found;
        }

        /**
         * @return the terms beside the word itself, or {@code null} if they aren't known
         */
        @Nullable
        private List<byte[]> others()
        {
            return chosen == null ? found : chosen;
        }

        private boolean needsSegment()
        {
            return word.hasPattern() && others() == null;
        }

        /**
         * @return the terms at all paths, or {@code null} when only a segment tells which ones there are
         */
        @Nullable
        private List<Term> terms()
        {
            if (terms != null || needsSegment())
                return terms;
            List<byte[]> others = others();
            List<Term> all = new ArrayList<>();
            for (int i = 0; i < paths.length; i++)
            {
                for (byte[] term : word.terms())
                    all.add(new Term(paths[i], fields[i], term, weights[i]));
                for (int j = 0; others != null && j < others.size(); j++)
                    all.add(new Term(paths[i], fields[i], others.get(j), weight(i, others.get(j))));
            }
            all = Collections.unmodifiableList(all);
            terms = all;
            return all;
        }

        /**
         * @param found in ascending order
         */
        private Word withChosen(List<byte[]> found)
        {
            return new Word(word, paths, fields, weights, otherWeights, found, null);
        }

        /**
         * @param found in ascending order
         */
        private Word withFound(List<byte[]> found)
        {
            return new Word(word, paths, fields, weights, otherWeights, chosen, null, found);
        }

        /**
         * @return whether these are the same word or pattern, and this one is looked for at all paths of the other
         */
        private boolean covers(TextQuery query, TextQuery.Word other)
        {
            if (!word.hasSamePattern(other))
                return false;
            for (int i = 0; i < query.pathCount(); i++)
            {
                if (other.isAt(i) && !contains(paths, query.path(i)))
                    return false;
            }
            return true;
        }

        private boolean isChosen(byte[] term)
        {
            return isItself(term) || Collections.binarySearch(chosen, term, Arrays::compareUnsigned) >= 0;
        }

        private boolean isItself(byte[] term)
        {
            return Arrays.equals(term, word.terms().get(0));
        }

        private long[] hashes()
        {
            if (hashes != null)
                return hashes;
            long[] ofChosen = new long[chosen.size()];
            for (int i = 0; i < ofChosen.length; i++)
                ofChosen[i] = hash(chosen.get(i));
            Arrays.sort(ofChosen);
            return ofChosen;
        }

        /**
         * A term that matches the pattern weighs less the more it differs from the word.
         */
        private float weight(int i, byte[] term)
        {
            if (isItself(term))
                return weights[i];
            boolean isPrefix = word.pattern().isPrefix();
            double near = near(isPrefix, word.characters(word.terms().get(0)), word.characters(term), isPrefix ? 0 : word.pattern().distance(term));
            return (float) (otherWeights[i] * near);
        }

        /**
         * The same for a word with so many characters that begins with this one, or for the word itself if they are 0.
         */
        private float weight(int i, int found)
        {
            return found == 0 ? weights[i] : (float) (otherWeights[i] * (word.characters(word.terms().get(0)) / (double) word.withoutKey(found)));
        }

        private static long hash(byte[] term)
        {
            return Longs.fromByteArray(Hashing.sha256().hashBytes(term).asBytes());
        }
    }

    private final int[] paths;
    private final float[] averageLengths;
    private final List<Word> words;
    private final boolean isAll;
    /** See {@link TextQuery#minWords}. */
    private final int minWords;
    /** The part of what a word adds at a path that isn't its best one that counts too. */
    private final float shareOfOtherPaths;
    /** By field, how many of its words it needs when each path needs its own words, 0 if it has none, {@code null} otherwise. */
    @Nullable
    private final int[] minWordsOfField;
    /** One more than the largest number of a field. */
    private final int fieldCount;
    /** Whose documents aren't found by this one, {@code null} if it isn't a search for the other words. */
    @Nullable
    private final RankedText best;
    /** By path and encoded length: what a frequency is multiplied with. */
    private final float[][] lengthFactors;
    final List<TextPhrase> phrases;
    private final float[] phraseWeights;

    private RankedText(int[] paths, float[] averageLengths, List<Word> words, boolean isAll, int minWords, float shareOfOtherPaths, @Nullable int[] minWordsOfField)
    {
        this(paths, averageLengths, words, isAll, minWords, shareOfOtherPaths, minWordsOfField, null, List.of());
    }

    private RankedText(int[] paths, float[] averageLengths, List<Word> words, boolean isAll, int minWords, float shareOfOtherPaths, @Nullable int[] minWordsOfField,
                       @Nullable RankedText best, List<TextPhrase> phrases)
    {
        this.best = best;
        this.paths = paths;
        this.averageLengths = averageLengths;
        this.words = words;
        this.isAll = isAll;
        this.minWords = minWords;
        this.shareOfOtherPaths = shareOfOtherPaths;
        this.minWordsOfField = minWordsOfField;
        int lastField = minWordsOfField == null ? 0 : minWordsOfField.length - 1;
        for (Word word : words)
        {
            for (int field : word.fields)
                lastField = Math.max(lastField, field);
        }
        fieldCount = lastField + 1;
        int last = 0;
        for (int path : paths)
            last = Math.max(last, path);
        lengthFactors = new float[last + 1][];
        for (int i = 0; i < paths.length; i++)
            lengthFactors[paths[i]] = lengthFactors(averageLengths[i]);
        this.phrases = phrases;
        phraseWeights = new float[phrases.size()];
        int next = 0;
        for (int i = 0; i < phrases.size(); i++)
        {
            TextPhrase phrase = phrases.get(i);
            double weight = 0;
            for (int word = 0; word < phrase.words().words().size(); word++)
                weight += words.get(next++).weights[0] * phrase.repetitions(word);
            phraseWeights[i] = (float) weight;
        }
    }

    /** The request and paging state carry the weights. The expression gives the positions of the words. */
    public RankedText withPhrases(TextQuery query)
    {
        return query.rankedPhrases.isEmpty() && phrases.isEmpty() ? this
               : new RankedText(paths, averageLengths, words, isAll, minWords, shareOfOtherPaths, minWordsOfField, best, query.rankedPhrases);
    }

    /**
     * @return at least what the phrase can add to a score
     */
    double phraseLimit(int i)
    {
        return phraseWeights[i] + TextSearch.ROUNDING;
    }

    float phraseScore(int i, float frequency, byte length)
    {
        return frequency == 0 ? 0 : part(phrases.get(i).path(), phraseWeights[i], frequency, length);
    }

    /**
     * Computes the average document length for a field, clamped to at least 1.
     */
    public static float averageLength(long documents, long totalLength)
    {
        return documents > 0 && totalLength > 0 ? (float) Math.max(1, totalLength / (double) documents) : 1f;
    }

    /**
     * Precomputes the per-encoded-length normalization factor table for a field.
     */
    public static float[] lengthFactors(float averageLength)
    {
        float[] factors = new float[LENGTHS];
        for (int length = 0; length < LENGTHS; length++)
            factors[length] = 1f / (K1 * ((1 - B) + B * TextDocument.decodedLength((byte) length) / averageLength));
        return factors;
    }

    /**
     * At each path the word itself has the rarity of its own count. All other terms have the one of the largest count among
     * them and the word, so that a rare misspelling doesn't outrank what was meant, and they weigh a quarter beside a word
     * that is about as frequent as they are. A word that is much rarer at all paths is probably a misspelling that somebody
     * else has made, too.
     * <p>
     * No count is above the number of texts at the path, as counts come from several nodes and include replaced rows. In a
     * search over cross fields, the largest count of a word and the largest number of texts are those of all paths. A word
     * without a document stays in the search, as a replica that wasn't asked can have one.
     *
     * @param isNarrow whether so few rows are left that all terms that match can stand for a word
     * @throws InvalidTextQueryException if the search is too large to be sent
     */
    public static RankedText of(TextQuery query, TextStatistics statistics, boolean isNarrow) throws InvalidTextQueryException
    {
        int[] paths = new int[query.pathCount()];
        float[] averageLengths = new float[paths.length];
        long[] documents = new long[paths.length];
        long largest = 0;
        for (int i = 0; i < paths.length; i++)
        {
            paths[i] = query.path(i);
            documents[i] = statistics.documents(i);
            averageLengths[i] = averageLength(statistics.documents(i), statistics.length(i));
            largest = Math.max(largest, documents[i]);
        }
        if (query.isCrossFields())
            Arrays.fill(documents, largest);

        // fewer of the words that were chosen for a pattern if they are so long that they don't fit
        for (int maxChosen = TextQuery.MAX_EXPANSIONS; maxChosen > 0; maxChosen /= 2)
        {
            List<Found> found = new ArrayList<>(query.words().size());
            for (int i = 0; i < query.words().size(); i++)
                found.add(new Found(query, query.words().get(i), statistics.terms(i), statistics.isCut(i), isNarrow, maxChosen));
            shareCounts(found, query.isCrossFields() ? new int[0] : paths);
            List<Word> words = new ArrayList<>(found.size());
            for (Found word : found)
                words.add(weighted(query, word, paths, documents));
            RankedText ranked = new RankedText(paths, averageLengths, Collections.unmodifiableList(words), query.isAll(), query.minWords(), query.shareOfOtherPaths(), query.minWordsOfField(), null, query.rankedPhrases);
            if (serializer.serializedSize(ranked, MessagingService.current_version) <= MAX_BYTES
                && stateSerializer.serializedSize(ranked, MessagingService.current_version) <= MAX_BYTES)
                return ranked;
        }
        throw new InvalidTextQueryException("The text search is too large. Use fewer words or paths");
    }

    /**
     * The terms for a word of a query, and how many documents have them.
     */
    private static final class Found
    {
        private final TextQuery.Word word;
        /** Those that match the pattern, with the word itself. */
        private final List<Expansion> terms;
        private final boolean isChosen;
        /** Of the word itself, and of the most frequent one of all. */
        private long count;
        private long most;
        /** The same by path. */
        private final long[] counts;
        private final long[] mosts;

        private Found(TextQuery query, TextQuery.Word word, Map<byte[], long[]> counts, boolean isCut, boolean isNarrow, int maxChosen)
        {
            this.word = word;
            this.counts = new long[query.pathCount()];
            for (byte[] term : word.terms())
                addLargest(this.counts, counts.get(term));
            count = largest(this.counts);
            List<Expansion> found = word.pattern() == null ? Collections.emptyList() : found(word, counts);
            isChosen = word.pattern() != null && !isNarrow && (isCut || found.size() > query.maxExpansions(word));
            int limit = Math.min(maxChosen, query.maxExpansions(word));
            if (isChosen && found.size() > limit)
            {
                Collections.sort(found);
                found = found.subList(0, limit);
            }
            terms = found;
            mosts = this.counts.clone();
            for (Expansion expansion : terms)
                addLargest(mosts, counts.get(expansion.word));
            most = largest(mosts);
        }

        /**
         * @param paths of the query if their counts are needed. Members of one object have the same
         */
        private void addLargest(Found other, int[] paths)
        {
            count = Math.max(count, other.count);
            most = Math.max(most, other.most);
            for (int i = 0; i < paths.length; i++)
            {
                for (int j = 0; j < paths.length; j++)
                {
                    if (paths[i] != paths[j])
                        continue;
                    counts[i] = Math.max(counts[i], other.counts[j]);
                    mosts[i] = Math.max(mosts[i], other.mosts[j]);
                }
            }
        }

        private static void addLargest(long[] counts, long[] others)
        {
            for (int i = 0; i < counts.length; i++)
                counts[i] = Math.max(counts[i], others[i]);
        }
    }

    /**
     * A word that is looked for in several members of objects is one word, as it is at several paths.
     */
    private static void shareCounts(List<Found> all, int[] paths)
    {
        boolean hasMember = false;
        for (Found found : all)
            hasMember |= found.word.isOfMember();
        if (!hasMember)
            return;
        for (int i = 0; i < all.size(); i++)
        {
            Found first = all.get(i);
            List<Found> same = new ArrayList<>();
            for (int j = i + 1; j < all.size() && all.get(j).word.isAlternative(); j++)
            {
                if (first.word.hasSameText(all.get(j).word))
                    same.add(all.get(j));
            }
            for (Found other : same)
                first.addLargest(other, paths);
            for (Found other : same)
                other.addLargest(first, paths);
        }
    }

    private static Word weighted(TextQuery query, Found found, int[] paths, long[] documents)
    {
        TextQuery.Word word = found.word;
        int[] places = new int[paths.length];
        int size = 0;
        for (int i = 0; i < paths.length; i++)
        {
            if (word.isAt(i))
                places[size++] = i;
        }
        int[] pathsOf = new int[size];
        int[] fields = new int[size];
        float[] weights = new float[size];
        for (int i = 0; i < size; i++)
        {
            pathsOf[i] = paths[places[i]];
            fields[i] = query.field(places[i]);
            long count = query.isCrossFields() ? found.count : found.counts[places[i]];
            weights[i] = wordWeight(count, documents[places[i]], query.weight(places[i]));
        }
        if (word.pattern() == null)
            return new Word(word, pathsOf, fields, weights, new float[0], null, null);

        boolean isUsual = isUsual(found.count, found.most);
        float[] otherWeights = new float[size];
        for (int i = 0; i < size; i++)
        {
            long most = query.isCrossFields() ? found.most : found.mosts[places[i]];
            otherWeights[i] = otherWeight(most, documents[places[i]], query.weight(places[i]), isUsual);
        }
        return new Word(word, pathsOf, fields, weights, otherWeights, found.isChosen ? besideTheWord(word, found.terms) : null, null);
    }

    /**
     * @return the other terms in ascending order
     */
    private static List<byte[]> besideTheWord(TextQuery.Word word, List<Expansion> terms)
    {
        List<byte[]> others = new ArrayList<>(terms.size());
        for (Expansion expansion : terms)
        {
            if (!Arrays.equals(expansion.word, word.terms().get(0)))
                others.add(expansion.word);
        }
        others.sort(Arrays::compareUnsigned);
        return others;
    }

    /**
     * For a node whose words are in the statistics, as another one can have words that these lack.
     *
     * @param query whose weights these are
     * @param statistics that were just taken
     * @param isForCount whether {@link #filter} needs all terms, also of the words with chosen ones
     * @return this search with the terms that the nodes have found for its patterns, so that no segment has to look for them, or this one if they
     * are too large for a request
     */
    public RankedText withFoundWords(TextQuery query, TextStatistics statistics, boolean isForCount)
    {
        RankedText all = foundWords(query, statistics, isForCount);
        return all == this && isForCount && hasChosenWords() ? foundWords(query, statistics, false) : all;
    }

    private RankedText foundWords(TextQuery query, TextStatistics statistics, boolean besideChosen)
    {
        // a segment goes through these from the most frequent one on, and mostly ends early
        if (isOfAllStartedWords())
            return this;
        List<Word> all = new ArrayList<>(words.size());
        boolean hasFound = false;
        for (int i = 0; i < words.size(); i++)
        {
            Word word = words.get(i);
            List<byte[]> found = null;
            if (word.needsSegment() && statistics.hasAllTerms(i))
            {
                List<Expansion> terms = found(word.word, statistics.terms(i));
                found = terms.size() <= query.maxExpansions(word.word) ? besideTheWord(word.word, terms) : null;
            }
            else if (besideChosen && word.chosen != null && statistics.allTerms(i) != null)
            {
                found = new ArrayList<>(statistics.allTerms(i));
                found.removeIf(word::isItself);
            }
            hasFound |= found != null;
            all.add(found == null ? word : word.withFound(found));
        }
        if (!hasFound)
            return this;
        RankedText ranked = withWords(all).withPhrases(query);
        return serializer.serializedSize(ranked, MessagingService.current_version) <= MAX_BYTES ? ranked : this;
    }

    /**
     * @param query a filter for the documents of this search
     * @return the same filter with the terms in place of those patterns whose terms are all known here
     */
    public TextQuery filter(TextQuery query)
    {
        List<TextQuery.Word> all = new ArrayList<>(query.words().size());
        boolean hasFound = false;
        for (TextQuery.Word word : query.words())
        {
            TextQuery.Word exact = word;
            for (int i = 0; i < words.size() && exact == word && word.hasPattern(); i++)
            {
                Word ranked = words.get(i);
                if (ranked.found != null && ranked.covers(query, word))
                    exact = word.withTerms(ranked.found);
            }
            hasFound |= exact != word;
            all.add(exact);
        }
        return hasFound ? query.withWords(all) : query;
    }

    public static double idf(long count, long documents)
    {
        double capped = Math.min(count, documents);
        return Math.max(MIN_IDF, Math.log(1 + (documents - capped + 0.5) / (capped + 0.5)));
    }

    public static float wordWeight(long count, long documents, float fieldWeight)
    {
        return (float) (idf(count, documents) * fieldWeight);
    }

    /**
     * @param count of the word itself, at the path that has the most
     * @param most of the word and all terms that stand for it, at the path that has the most
     */
    public static boolean isUsual(long count, long most)
    {
        return count > 0 && MUCH_RARER * count >= most;
    }

    /**
     * @return what a term that stands for a word weighs if it is as near as the word itself
     */
    public static float otherWeight(long most, long documents, float fieldWeight, boolean isUsual)
    {
        return (float) (idf(most, documents) * fieldWeight * (isUsual ? BESIDE_THE_WORD : 1));
    }

    /**
     * @param typed the characters of the word
     * @param found those of the term that stands for it
     * @param distance the edits between them, not used for the start of a word
     */
    public static double near(boolean isPrefix, double typed, double found, int distance)
    {
        return isPrefix ? typed / found : 1 - distance / Math.min(typed, found);
    }

    private static long largest(long[] counts)
    {
        long largest = 0;
        for (long count : counts)
            largest = Math.max(largest, count);
        return largest;
    }

    /**
     * @return the terms that match the pattern and that a document has
     */
    private static List<Expansion> found(TextQuery.Word word, Map<byte[], long[]> counts)
    {
        List<Expansion> found = new ArrayList<>(counts.size());
        for (Map.Entry<byte[], long[]> entry : counts.entrySet())
        {
            long documents = 0;
            for (long atPath : entry.getValue())
                documents += atPath;
            if (documents > 0)
                found.add(new Expansion(entry.getKey(), word.pattern().distance(entry.getKey()), documents));
        }
        return found;
    }

    private RankedText withWords(List<Word> changed)
    {
        return new RankedText(paths, averageLengths, Collections.unmodifiableList(changed), isAll, minWords, shareOfOtherPaths, minWordsOfField);
    }

    public boolean hasChosenWords()
    {
        for (int i = 0; i < words.size(); i++)
        {
            if (hasChosenWords(i))
                return true;
        }
        return false;
    }

    /**
     * @return a search with all terms that match, for the documents that this one doesn't find. The weights don't depend on how frequent a term is, so no node has
     * to count them
     */
    public RankedText withOtherWords()
    {
        if (best != null || !hasChosenWords())
            throw new IllegalStateException("There are no other words to search for");
        List<Word> all = new ArrayList<>(words.size());
        for (Word word : words)
            all.add(new Word(word.word, word.paths, word.fields, word.weights, word.otherWeights, null, null, word.chosen == null ? word.found : null));
        return new RankedText(paths, averageLengths, Collections.unmodifiableList(all), isAll, minWords, shareOfOtherPaths, minWordsOfField, this, List.of());
    }

    /**
     * @return the search for the best words if this one is {@link #withOtherWords}, or else {@code null}
     */
    @Nullable
    public RankedText best()
    {
        return best;
    }

    /**
     * @return whether too many terms match the pattern of a word, so that only the best ones stand for it
     */
    public boolean hasChosenWords(int word)
    {
        return words.get(word).chosen != null || words.get(word).hashes != null;
    }

    /**
     * @param query whose weights these are
     * @return the most terms, at all paths, that the query lets stand for the words whose terms only a segment tells
     */
    public long maxFoundTerms(TextQuery query)
    {
        long terms = 0;
        for (Word word : words)
            terms += word.needsSegment() ? (long) query.maxExpansions(word.word) * word.paths.length : 0;
        return terms;
    }

    /**
     * @param found the most terms, at all paths, of the words whose terms only a segment tells
     * @return the most lists of rows that a search opens beside each other
     */
    public int maxLists(long found)
    {
        long lists = found;
        for (Word word : words)
        {
            if (!word.needsSegment())
                lists += (long) (word.word.terms().size() + (word.others() == null ? 0 : word.others().size())) * word.paths.length;
        }
        lists *= TextQuery.listsOfTerm(isAll || minWords > 1, shareOfOtherPaths, isOfOnePath());
        return (int) Math.min(lists, TextSearch.MAX_OPEN_TERMS);
    }

    /**
     * @return whether terms were chosen of which only the hashes are known
     */
    public boolean needsWords()
    {
        if (best != null)
            return best.needsWords();
        for (Word word : words)
        {
            if (word.hashes != null)
                return true;
        }
        return false;
    }

    /**
     * @return whether the nodes have found a term for each hash
     */
    public boolean areKnown(ChosenWords chosen)
    {
        for (int i = 0; i < words.size(); i++)
        {
            long[] hashes = words.get(i).hashes;
            if (hashes == null)
                continue;
            Set<Long> found = new HashSet<>();
            for (byte[] term : chosen.of(i))
                found.add(Word.hash(term));
            for (long hash : hashes)
            {
                if (!found.contains(hash))
                    return false;
            }
        }
        return true;
    }

    /**
     * @param chosen what the nodes have found for the hashes. One that none has found is left out
     */
    public RankedText withWords(ChosenWords chosen)
    {
        if (best != null)
            return best.withWords(chosen).withOtherWords();
        List<Word> all = new ArrayList<>(words.size());
        for (int i = 0; i < words.size(); i++)
            all.add(words.get(i).hashes == null ? words.get(i) : words.get(i).withChosen(chosen.of(i)));
        return withWords(all);
    }

    /**
     * @return the terms of a node whose hashes are those of a word of the query, or none if the word has no hashes
     */
    List<byte[]> termsOfHashes(int i, List<? extends TextIndex> all, SearchLimit work) throws IOException
    {
        Word word = words.get(i);
        List<byte[]> found = new ArrayList<>();
        if (word.hashes == null)
            return found;
        List<Words> sources = new ArrayList<>();
        for (TextIndex index : all)
        {
            for (int path : word.paths)
                sources.add(index.wordList(path));
        }
        // the page can't be made without all of them, so this walk can take as much as the page
        for (Expansion expansion : word.word.expansions(sources, Integer.MAX_VALUE, new LimitedWords.Steps(work, false)))
        {
            if (Arrays.binarySearch(word.hashes, Word.hash(expansion.word)) >= 0)
                found.add(expansion.word);
        }
        return found;
    }

    /**
     * @return whether only a segment tells which terms stand for a word
     */
    public boolean needsSegment()
    {
        for (Word word : words)
        {
            if (word.needsSegment())
                return true;
        }
        return false;
    }

    /**
     * Gets a word that begins with what was typed.
     */
    interface StartedWords
    {
        /**
         * @param path in the {@link TextPaths}
         * @param start of the words, in UTF-8
         * @param weights by the letters of a word, 0 for the start itself
         */
        void visit(int path, byte[] start, IntToDoubleFunction weights) throws IOException;
    }

    /**
     * @return whether all words that begin with a single one count, so that a segment can walk through them once
     */
    public boolean isOfAllStartedWords()
    {
        for (int i = 0; i < words.size(); i++)
        {
            Word word = words.get(i);
            if (word.others() != null || word.hashes != null || !word.word.hasPattern() || !word.word.pattern().isPrefix() || i > 0 && !word.word.isAlternative())
                return false;
        }
        return best == null && shareOfOtherPaths == 0 && !words.isEmpty();
    }

    void visitStarts(StartedWords visitor) throws IOException
    {
        for (Word word : words)
        {
            for (int i = 0; i < word.paths.length; i++)
            {
                int place = i;
                visitor.visit(word.paths[i], word.word.terms().get(0), letters -> word.weight(place, letters));
            }
        }
    }

    /**
     * @param rows that are searched, {@code null} for all. Many more words can match in the others
     * @param loads as of {@link PartialText}
     */
    List<List<Term>> termsIn(TextSegment segment, @Nullable int[] rows, SearchLimit work, @Nullable Prefetches loads) throws IOException
    {
        return termsIn(rows != null && needsSegment() ? new PartialText(segment, rows, work, loads) : segment, work);
    }

    /**
     * @return by word of the query, the terms that stand for it in one segment. One that the search names is there whether
     * the segment has it or not
     */
    public List<List<Term>> termsIn(TextIndex index, SearchLimit work) throws IOException
    {
        checkHasWords();
        int leftOut = best == null ? -1 : best.onlyWordWithChosen();
        List<List<Term>> all = new ArrayList<>(words.size());
        for (int position = 0; position < words.size(); position++)
        {
            Word word = words.get(position);
            // a document with one of these is among those of the best words
            if (leftOut >= 0 && leftOut != position && !needsSeveralWords())
            {
                all.add(Collections.emptyList());
                continue;
            }
            List<Term> terms = word.terms();
            if (terms == null)
            {
                terms = new ArrayList<>();
                for (int i = 0; i < word.paths.length; i++)
                {
                    List<Words> words = Collections.singletonList(index.wordList(word.paths[i]));
                    LimitedWords.Steps steps = new LimitedWords.Steps(work, true);
                    for (Expansion expansion : word.word.expansions(words, Integer.MAX_VALUE, steps))
                    {
                        if (leftOut != position || !best.words.get(position).isChosen(expansion.word))
                            terms.add(new Term(word.paths[i], word.fields[i], expansion.word, word.weight(i, expansion.word)));
                    }
                    // the nodes that gave the counts have fewer words, and no row can be left out without a warning
                    if (steps.isStopped())
                        throw tooManyWords();
                }
            }
            if (word.word.isAlternative())
            {
                List<Term> both = new ArrayList<>(all.remove(all.size() - 1));
                both.addAll(terms);
                terms = both;
            }
            all.add(terms);
        }
        return all;
    }

    static SearchTooExpensiveException tooManyWords()
    {
        return new SearchTooExpensiveException("This node has too many words to look for those that match a search");
    }

    /**
     * @param most the characters are only counted up to one more than these
     * @return the characters of the word after the start, or -1 if it doesn't begin so
     */
    static int charactersAfter(byte[] start, byte[] word, int offset, int end, int most)
    {
        int from = offset + start.length;
        if (end < from || !Arrays.equals(word, offset, from, start, 0, start.length))
            return -1;
        int characters = 0;
        for (int i = from; i < end && characters <= most; i++)
            characters += (word[i] & 0xC0) != 0x80 ? 1 : 0;
        return characters;
    }

    public static int characters(ByteBuffer utf8)
    {
        int characters = 0;
        for (int i = utf8.position(); i < utf8.limit(); i++)
            characters += (utf8.get(i) & 0xC0) != 0x80 ? 1 : 0;
        return characters;
    }

    /**
     * @return the place of the word if there is one and no other stands beside it, or -1
     */
    private int onlyWordWithChosen()
    {
        int only = -1;
        for (int i = 0; i < words.size(); i++)
        {
            if (words.get(i).word.isAlternative() || only >= 0 && hasChosenWords(i))
                return -1;
            only = hasChosenWords(i) ? i : only;
        }
        return only;
    }

    private void checkHasWords()
    {
        if (needsWords())
            throw new IllegalStateException("Only the hashes of the words are known");
    }

    /**
     * @return whether these are weights for the words of a query at its paths, as large and for as many terms as it can have
     */
    public boolean isOf(TextQuery query)
    {
        if (best != null)
            return best.isOf(query);
        if (isAll != query.isAll() || minWords != query.minWords() || shareOfOtherPaths != query.shareOfOtherPaths()
            || !Arrays.equals(minWordsOfField, query.minWordsOfField()) || words.size() != query.words().size() || paths.length != query.pathCount())
            return false;
        for (int i = 0; i < paths.length; i++)
        {
            if (paths[i] != query.path(i))
                return false;
        }
        for (int i = 0; i < words.size(); i++)
        {
            Word word = words.get(i);
            if (!word.word.isSame(query.words().get(i)))
                return false;
            int size = 0;
            for (int j = 0; j < paths.length; j++)
            {
                if (!word.word.isAt(j))
                    continue;
                float most = MAX_IDF * query.weight(j);
                if (size == word.paths.length || word.paths[size] != paths[j] || hasFields() && word.fields[size] != query.field(j) || word.weights[size] > most
                    || (word.otherWeights.length > 0 && word.otherWeights[size] > most))
                    return false;
                size++;
            }
            if (size < word.paths.length)
                return false;
            if (Math.max(word.others() == null ? 0 : word.others().size(), word.hashes == null ? 0 : word.hashes.length) > query.maxExpansions(query.words().get(i)))
                return false;
        }
        return true;
    }

    /**
     * @return the words that a document has at the paths of the search on average
     */
    public float averageLength()
    {
        float length = 0;
        for (float ofPath : averageLengths)
            length += ofPath;
        return length;
    }

    /**
     * @return whether a document needs a term of every word, or of any
     */
    public boolean isAll()
    {
        return isAll;
    }

    /**
     * @return see {@link TextQuery#minWords}
     */
    int minWords()
    {
        return minWords;
    }

    /**
     * It never falls with the frequency and never rises with the length, and it is above 0.
     *
     * @param path of a term of this search
     * @param frequency of the term in the text of the path
     * @param encodedLength of this text, see {@link TextDocument.Text#encodedLength}
     * @return what the term adds to the score if it is the best one of its word
     */
    public float part(int path, float weight, float frequency, byte encodedLength)
    {
        if (shareOfOtherPaths > 0)
            return partWithShare(weight, frequency, lengthFactors[path][encodedLength & 0xFF]);
        return part(weight, frequency, lengthFactors[path][encodedLength & 0xFF]);
    }

    public static float part(float weight, float frequency, float lengthFactor)
    {
        float part = weight - weight / (1f + frequency * lengthFactor);
        return (float) (Math.max(1, Math.rint(part * 0x1p31)) * 0x1p-31);
    }

    public static float partWithShare(float weight, float frequency, float lengthFactor)
    {
        float part = weight - weight / (1f + frequency * lengthFactor);
        return (float) (Math.max(1, Math.rint(part * 0x1p27)) * 0x1p-27);
    }

    boolean isAlternative(int i)
    {
        return words.get(i).word.isAlternative();
    }

    int wordCount()
    {
        return words.size();
    }

    /**
     * The words of one path and how many of them a document needs there.
     */
    static final class PathSearch
    {
        final List<List<Term>> words;
        final boolean isAll;
        final int minWords;

        PathSearch(List<List<Term>> words, boolean isAll, int minWords)
        {
            this.words = words;
            this.isAll = isAll;
            this.minWords = minWords;
        }
    }

    /**
     * @param wordTerms of the search, with the terms of each
     * @return the searches of each path when {@link TextQuery#isOfOnePath} is set, else this search alone
     */
    List<PathSearch> ofEachPath(List<List<Term>> wordTerms)
    {
        if (!isOfOnePath())
            return Collections.singletonList(new PathSearch(wordTerms, isAll, minWords));
        List<PathSearch> paths = new ArrayList<>(fieldCount);
        for (int field = 0; field < fieldCount; field++)
        {
            int required = minWordsOfField[field];
            if (required == 0)
                continue;
            List<List<Term>> ofField = new ArrayList<>(wordTerms.size());
            int group = 0;
            for (int i = 0; i < words.size(); group++)
            {
                boolean belongs = false;
                do
                    belongs |= hasField(words.get(i++), field);
                while (i < words.size() && words.get(i).word.isAlternative());
                if (!belongs)
                    continue;
                List<Term> terms = new ArrayList<>();
                for (Term term : wordTerms.get(group))
                {
                    if (term.field == field)
                        terms.add(term);
                }
                ofField.add(terms);
            }
            if (!ofField.isEmpty())
            {
                boolean fieldIsAll = required == ofField.size();
                paths.add(new PathSearch(ofField, fieldIsAll, fieldIsAll ? 1 : required));
            }
        }
        return paths;
    }

    private static boolean hasField(Word word, int field)
    {
        for (int f : word.fields)
        {
            if (f == field)
                return true;
        }
        return false;
    }

    /**
     * Gets one of the sums that make up what a word adds to a score. Each is the largest part of a term.
     */
    interface PartVisitor<T>
    {
        /**
         * @param terms that count here
         * @param factor of their weights
         * @param isShare whether it is what a path adds to that of the best one, so that no document needs it
         */
        void visit(List<T> terms, float factor, boolean isShare);
    }

    /**
     * @param terms that stand for one word, maybe not all of them
     * @param fieldOf see {@link Term#field}
     */
    <T> void visitParts(List<T> terms, ToIntFunction<T> fieldOf, PartVisitor<T> visitor)
    {
        if (isOfOnePath())
        {
            visitor.visit(terms, 1, false);
            return;
        }
        if (hasBestPath())
            visitor.visit(terms, 1 - shareOfOtherPaths, false);
        if (shareOfOtherPaths == 0)
            return;
        // the best path has its share here too, so that no path needs the parts of the others
        for (int field = 0; field < fieldCount; field++)
        {
            List<T> ofField = new ArrayList<>();
            for (T term : terms)
            {
                if (fieldOf.applyAsInt(term) == field)
                    ofField.add(term);
            }
            if (!ofField.isEmpty())
                visitor.visit(ofField, shareOfOtherPaths, hasBestPath());
        }
    }

    /**
     * @return by {@link Term#field}, the largest weight of the terms of a word
     */
    float[] largestWeights(List<Term> word)
    {
        float[] largest = new float[fieldCount];
        for (Term term : word)
            largest[term.field] = Math.max(largest[term.field], term.weight);
        return largest;
    }

    /**
     * @param largest of the word, see {@link #largestWeights}
     * @param term {@code null} for any
     * @return more than what the word can add to a score if this is the best term at its path, or the best one of all if no other path counts
     */
    double limit(float[] largest, @Nullable Term term)
    {
        if (isOfOnePath())
        {
            if (term != null)
                return term.weight + TextSearch.ROUNDING;
            float best = 0;
            for (float weight : largest)
                best = Math.max(best, weight);
            return best > 0 ? best + TextSearch.ROUNDING : 0;
        }
        if (term != null && shareOfOtherPaths == 0)
            return term.weight + TextSearch.ROUNDING;
        float best = 0;
        double limit = 0;
        for (int field = 0; field < largest.length; field++)
        {
            float weight = term != null && term.field == field ? term.weight : largest[field];
            best = Math.max(best, weight);
            // rounded as the weights are
            if (shareOfOtherPaths > 0 && weight > 0)
                limit += weight * shareOfOtherPaths + TextSearch.ROUNDING;
        }
        if (best > 0 && hasBestPath())
            limit += best * (1 - shareOfOtherPaths) + TextSearch.ROUNDING;
        return limit;
    }

    /**
     * @return whether the messages have the numbers of the paths. Without them all are 0
     */
    private boolean hasFields()
    {
        return hasFields(shareOfOtherPaths, isOfOnePath());
    }

    private static boolean hasFields(float shareOfOtherPaths, boolean isOfOnePath)
    {
        return shareOfOtherPaths > 0 || isOfOnePath;
    }

    /**
     * @return whether the best path of a word counts for more than the others, or shows that a document has the word
     */
    private boolean hasBestPath()
    {
        return !isOfOnePath() && (shareOfOtherPaths == 0 || TextQuery.listsOfTerm(isAll || minWords > 1, shareOfOtherPaths, false) > 1);
    }

    boolean isOfOnePath()
    {
        return minWordsOfField != null;
    }

    /**
     * @return whether the scores of the paths that have their words are combined beyond the best one
     */
    boolean isSumOfPaths()
    {
        return isOfOnePath() && shareOfOtherPaths > 0;
    }

    float shareOfOtherPaths()
    {
        return shareOfOtherPaths;
    }

    double scoreOfPaths(double best, double sum)
    {
        return best + shareOfOtherPaths * (sum - best);
    }

    /**
     * @return how many of its words a path needs if {@link #isOfOnePath} is set, 0 if it has none
     */
    int minWords(int field)
    {
        return minWordsOfField[field];
    }

    private boolean needsSeveralWords()
    {
        if (isAll || minWords > 1)
            return true;
        if (minWordsOfField != null)
        {
            for (int min : minWordsOfField)
            {
                if (min > 1)
                    return true;
            }
        }
        return false;
    }

    /**
     * @return one more than the largest number of a path, see {@link Term#field}
     */
    int fieldCount()
    {
        return fieldCount;
    }

    /**
     * What a word adds to the score of a document.
     */
    final class Parts
    {
        private float ofBest;
        /** The share of each path, or all of it with {@link #isOfOnePath()}. */
        @Nullable
        private final float[] ofFields = shareOfOtherPaths == 0 && !isOfOnePath() ? null : new float[fieldCount];

        private void add(Term term, @Nullable TextDocument.Text text, int frequency)
        {
            if (frequency == 0)
                return;
            byte length = text.encodedLength();
            if (isOfOnePath())
            {
                ofFields[term.field] = Math.max(ofFields[term.field], part(term.path, term.weight, frequency, length));
                return;
            }
            if (hasBestPath())
                ofBest = Math.max(ofBest, part(term.path, term.weight * (1 - shareOfOtherPaths), frequency, length));
            if (ofFields != null)
                ofFields[term.field] = Math.max(ofFields[term.field], part(term.path, term.weight * shareOfOtherPaths, frequency, length));
        }

        float ofField(int field)
        {
            return ofFields[field];
        }

        /**
         * @return 0 if the document has no term of the word
         */
        double sum()
        {
            double sum = ofBest;
            for (int i = 0; ofFields != null && i < ofFields.length; i++)
                sum += ofFields[i];
            return sum;
        }
    }

    /**
     * @return what the word at this place adds to the score of the document, with the forms after it that are {@link #isAlternative}
     */
    Parts parts(int i, TextDocument document)
    {
        Parts parts = new Parts();
        do
            addTerms(words.get(i++), document, parts);
        while (i < words.size() && isAlternative(i));
        return parts;
    }

    private void addTerms(Word word, TextDocument document, Parts parts)
    {
        if (word.hashes != null)
            checkHasWords();
        List<Term> terms = word.terms();
        if (terms != null)
        {
            for (Term term : terms)
            {
                TextDocument.Text text = document.text(term.path);
                parts.add(term, text, text == null ? 0 : text.frequency(term.bytes));
            }
            return;
        }

        for (int j = 0; j < word.paths.length; j++)
        {
            TextDocument.Text text = document.text(word.paths[j]);
            if (text == null)
                continue;
            for (int k = 0; k < text.size(); k++)
            {
                if (!text.matches(k, word.word.pattern()))
                    continue;
                byte[] term = text.unsorted(k);
                parts.add(new Term(word.paths[j], word.fields[j], term, word.weight(j, term)), text, text.frequencies()[k]);
            }
        }
    }

    private static boolean contains(int[] paths, int path)
    {
        for (int other : paths)
        {
            if (other == path)
                return true;
        }
        return false;
    }

    private static final class Serializer implements IVersionedSerializer<RankedText>
    {
        private final boolean isState;

        private Serializer(boolean isState)
        {
            this.isState = isState;
        }

        @Override
        public void serialize(RankedText all, DataOutputPlus out, int version) throws IOException
        {
            RankedText ranked = all.best == null ? all : all.best;
            if (!isState)
                ranked.checkHasWords();
            out.writeBoolean(all.best != null);
            out.writeBoolean(ranked.isAll);
            out.writeUnsignedVInt32(ranked.minWords);
            out.writeFloat(ranked.shareOfOtherPaths);
            TextQuery.writeMinWordsOfField(ranked.minWordsOfField, out);
            out.writeUnsignedVInt32(ranked.paths.length);
            for (int i = 0; i < ranked.paths.length; i++)
            {
                out.writeUnsignedVInt32(ranked.paths[i]);
                out.writeFloat(ranked.averageLengths[i]);
            }
            out.writeUnsignedVInt32(ranked.words.size());
            for (Word word : ranked.words)
            {
                word.word.serialize(out);
                out.writeUnsignedVInt32(word.paths.length);
                for (int i = 0; i < word.paths.length; i++)
                {
                    out.writeUnsignedVInt32(word.paths[i]);
                    if (ranked.hasFields())
                        out.writeUnsignedVInt32(word.fields[i]);
                    out.writeFloat(word.weights[i]);
                    if (word.word.pattern() != null)
                        out.writeFloat(word.otherWeights[i]);
                }
                boolean isChosen = word.chosen != null || word.hashes != null;
                out.writeBoolean(isChosen);
                if (isChosen && isState)
                {
                    long[] hashes = word.hashes();
                    out.writeUnsignedVInt32(hashes.length);
                    for (long hash : hashes)
                        out.writeLong(hash);
                }
                else if (isChosen)
                {
                    writeTerms(word.chosen, out);
                }
                if (!isState)
                {
                    out.writeBoolean(word.found != null);
                    if (word.found != null)
                        writeTerms(word.found, out);
                }
            }
        }

        private static void writeTerms(List<byte[]> terms, DataOutputPlus out) throws IOException
        {
            out.writeUnsignedVInt32(terms.size());
            for (byte[] term : terms)
                ByteArrayUtil.writeWithVIntLength(term, out);
        }

        /**
         * @param bytesLeft for these terms and their number
         */
        private static List<byte[]> readTerms(DataInputPlus in, long bytesLeft) throws IOException
        {
            int count = CheckedInput.readCount(in, TextQuery.MAX_EXPANSIONS);
            List<byte[]> terms = new ArrayList<>();
            bytesLeft -= TypeSizes.sizeofUnsignedVInt(count);
            for (int i = 0; i < count; i++)
            {
                byte[] term = TextQuery.readTerm(in);
                bytesLeft -= ByteArrayUtil.serializedSizeWithVIntLength(term);
                TextQuery.check(bytesLeft >= 0);
                terms.add(term);
            }
            return terms;
        }

        private static long termsSize(List<byte[]> terms)
        {
            long size = TypeSizes.sizeofUnsignedVInt(terms.size());
            for (byte[] term : terms)
                size += ByteArrayUtil.serializedSizeWithVIntLength(term);
            return size;
        }

        /**
         * The bytes can come from a client, in a paging state.
         */
        @Override
        public RankedText deserialize(DataInputPlus in, int version) throws IOException
        {
            boolean hasOtherWords = in.readBoolean();
            boolean isAll = in.readBoolean();
            int minWords = TextQuery.readMinWords(in, isAll);
            float shareOfOtherPaths = TextQuery.readShare(in);
            int[] minWordsOfField = TextQuery.readMinWordsOfField(in);
            int[] paths = new int[CheckedInput.readCount(in, TextQuery.MAX_FIELDS)];
            float[] averageLengths = new float[paths.length];
            for (int i = 0; i < paths.length; i++)
            {
                paths[i] = CheckedInput.readNumber(in, Short.MAX_VALUE);
                averageLengths[i] = in.readFloat();
                TextQuery.check(averageLengths[i] >= 1 && averageLengths[i] < Float.POSITIVE_INFINITY);
            }
            int wordCount = CheckedInput.readCount(in, TextQuery.MAX_FORMS);
            List<Word> words = new ArrayList<>(wordCount);
            long bytesLeft = MAX_BYTES;
            for (int i = 0; i < wordCount; i++)
            {
                TextQuery.Word word = TextQuery.Word.deserialize(in);
                int[] pathsOf = new int[CheckedInput.readCount(in, paths.length)];
                int[] fields = new int[pathsOf.length];
                float[] weights = new float[pathsOf.length];
                float[] otherWeights = new float[word.hasPattern() ? pathsOf.length : 0];
                for (int j = 0; j < pathsOf.length; j++)
                {
                    pathsOf[j] = CheckedInput.readNumber(in, Short.MAX_VALUE);
                    TextQuery.check(contains(paths, pathsOf[j]));
                    if (hasFields(shareOfOtherPaths, minWordsOfField != null))
                        fields[j] = CheckedInput.readNumber(in, minWordsOfField == null ? paths.length - 1 : minWordsOfField.length - 1);
                    weights[j] = readWeight(in);
                    if (word.hasPattern())
                        otherWeights[j] = readWeight(in);
                }
                List<byte[]> chosen = null;
                long[] hashes = null;
                List<byte[]> found = null;
                if (in.readBoolean())
                {
                    TextQuery.check(word.hasPattern());
                    if (isState)
                    {
                        int count = CheckedInput.readCount(in, TextQuery.MAX_EXPANSIONS);
                        hashes = new long[count];
                        for (int j = 0; j < count; j++)
                            hashes[j] = in.readLong();
                        Arrays.sort(hashes);
                    }
                    else
                    {
                        chosen = readTerms(in, bytesLeft);
                        bytesLeft -= termsSize(chosen);
                    }
                }
                if (!isState && in.readBoolean())
                {
                    TextQuery.check(word.hasPattern());
                    found = readTerms(in, bytesLeft);
                    bytesLeft -= termsSize(found);
                }
                words.add(new Word(word, pathsOf, fields, weights, otherWeights, chosen, hashes, found));
            }
            RankedText ranked = new RankedText(paths, averageLengths, Collections.unmodifiableList(words), isAll, minWords, shareOfOtherPaths, minWordsOfField);
            TextQuery.check(!hasOtherWords || ranked.hasChosenWords());
            return hasOtherWords ? ranked.withOtherWords() : ranked;
        }

        private static float readWeight(DataInputPlus in) throws IOException
        {
            float weight = in.readFloat();
            TextQuery.check(weight > 0 && weight <= WEIGHT_LIMIT);
            return weight;
        }

        @Override
        public long serializedSize(RankedText all, int version)
        {
            RankedText ranked = all.best == null ? all : all.best;
            long size = TypeSizes.sizeof(all.best != null) + TypeSizes.sizeof(ranked.isAll) + TypeSizes.sizeofUnsignedVInt(ranked.minWords) + TypeSizes.sizeof(ranked.shareOfOtherPaths)
                        + TextQuery.minWordsOfFieldSize(ranked.minWordsOfField) + TypeSizes.sizeofUnsignedVInt(ranked.paths.length)
                        + TypeSizes.sizeofUnsignedVInt(ranked.words.size());
            for (int i = 0; i < ranked.paths.length; i++)
                size += TypeSizes.sizeofUnsignedVInt(ranked.paths[i]) + TypeSizes.sizeof(ranked.averageLengths[i]);
            for (Word word : ranked.words)
            {
                size += TypeSizes.sizeof(false) + word.word.serializedSize() + TypeSizes.sizeofUnsignedVInt(word.paths.length)
                        + (long) (word.weights.length + word.otherWeights.length) * Float.BYTES;
                for (int path : word.paths)
                    size += TypeSizes.sizeofUnsignedVInt(path);
                for (int i = 0; i < word.fields.length && ranked.hasFields(); i++)
                    size += TypeSizes.sizeofUnsignedVInt(word.fields[i]);
                if (!isState)
                {
                    size += TypeSizes.sizeof(false) + (word.found == null ? 0 : termsSize(word.found)) + (word.chosen == null ? 0 : termsSize(word.chosen));
                }
                else if (word.chosen != null || word.hashes != null)
                {
                    int count = word.chosen == null ? word.hashes.length : word.chosen.size();
                    size += TypeSizes.sizeofUnsignedVInt(count) + (long) count * Long.BYTES;
                }
            }
            return size;
        }
    }
}
