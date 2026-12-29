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
import javax.annotation.Nullable;

import com.google.common.hash.Hashing;
import com.google.common.primitives.Longs;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.index.json.CheckedInput;
import org.apache.cassandra.index.json.pattern.Expansions.Expansion;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.io.IVersionedSerializer;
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
 * to a float once. With the weights given, every segment and every replica has the same score for a document, in every bit.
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
        private final byte[] bytes;
        private final float weight;

        private Term(int path, byte[] bytes, float weight)
        {
            this.path = path;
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
        /** By path, of the word itself. */
        private final float[] weights;
        /** By path, of another term that is as near as the word itself; empty without a pattern. */
        private final float[] otherWeights;
        /** {@code null} when all terms that match stand for the word. */
        @Nullable
        private final List<byte[]> chosen;
        /** Of the chosen terms, in ascending order, as long as these aren't known. */
        @Nullable
        private final long[] hashes;
        /** Made when it is first asked for, as it has every term for each path. */
        @Nullable
        private volatile List<Term> terms;

        private Word(TextQuery.Word word, int[] paths, float[] weights, float[] otherWeights, @Nullable List<byte[]> chosen,
                     @Nullable long[] hashes)
        {
            this.word = word;
            this.paths = paths;
            this.weights = weights;
            this.otherWeights = otherWeights;
            this.chosen = chosen;
            this.hashes = hashes;
        }

        /**
         * @return the terms at all paths, or {@code null} when only a segment tells which ones there are
         */
        @Nullable
        private List<Term> terms()
        {
            if (terms != null || (word.hasPattern() && chosen == null))
                return terms;
            List<Term> all = new ArrayList<>();
            for (int i = 0; i < paths.length; i++)
            {
                for (byte[] term : word.terms())
                    all.add(new Term(paths[i], term, weights[i]));
                for (int j = 0; chosen != null && j < chosen.size(); j++)
                    all.add(new Term(paths[i], chosen.get(j), weight(i, chosen.get(j))));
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
            return new Word(word, paths, weights, otherWeights, found, null);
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
            double typed = word.characters(word.terms().get(0));
            double found = word.characters(term);
            double near = word.pattern().isPrefix() ? typed / found : 1 - word.pattern().distance(term) / Math.min(typed, found);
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
    /** Whose documents aren't found by this one, {@code null} if it isn't a search for the other words. */
    @Nullable
    private final RankedText best;
    /** By path and encoded length: what a frequency is multiplied with. */
    private final float[][] lengthFactors;

    private RankedText(int[] paths, float[] averageLengths, List<Word> words, boolean isAll)
    {
        this(paths, averageLengths, words, isAll, null);
    }

    private RankedText(int[] paths, float[] averageLengths, List<Word> words, boolean isAll, @Nullable RankedText best)
    {
        this.best = best;
        this.paths = paths;
        this.averageLengths = averageLengths;
        this.words = words;
        this.isAll = isAll;
        int last = 0;
        for (int path : paths)
            last = Math.max(last, path);
        lengthFactors = new float[last + 1][];
        for (int i = 0; i < paths.length; i++)
        {
            float[] factors = new float[LENGTHS];
            for (int length = 0; length < LENGTHS; length++)
                factors[length] = 1f / (K1 * ((1 - B) + B * TextDocument.decodedLength((byte) length) / averageLengths[i]));
            lengthFactors[paths[i]] = factors;
        }
    }

    /**
     * The word itself has the rarity of its own count, which is the largest one that it has at a path. All other terms
     * have the one of the largest count among them and the word, so that a rare misspelling doesn't outrank what was
     * meant, and they weigh a quarter beside a word that is about as frequent as they are. A word that is much rarer is
     * probably a misspelling that somebody else has made, too. With a rarity for each path, the counts are those of the
     * path. Whether a word is a misspelling still depends on all of them.
     * <p>
     * The number of documents is that of the path with the most texts, and no count is above it, as counts come from
     * several nodes and include replaced rows. A word without a document stays in the search, as a replica that wasn't
     * asked can have one.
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
            boolean hasTexts = statistics.documents(i) > 0 && statistics.length(i) > 0;
            averageLengths[i] = hasTexts ? (float) Math.max(1, statistics.length(i) / (double) statistics.documents(i)) : 1;
            largest = Math.max(largest, documents[i]);
        }
        if (!query.hasRarityPerPath())
            Arrays.fill(documents, largest);

        // fewer of the words that were chosen for a pattern if they are so long that they don't fit
        for (int maxChosen = TextQuery.MAX_EXPANSIONS; maxChosen > 0; maxChosen /= 2)
        {
            List<Found> found = new ArrayList<>(query.words().size());
            for (int i = 0; i < query.words().size(); i++)
                found.add(new Found(query, query.words().get(i), statistics.terms(i), statistics.isCut(i), isNarrow, maxChosen));
            shareCounts(found, query.hasRarityPerPath() ? paths : new int[0]);
            List<Word> words = new ArrayList<>(found.size());
            for (Found word : found)
                words.add(weighted(query, word, paths, documents));
            RankedText ranked = new RankedText(paths, averageLengths, Collections.unmodifiableList(words), query.isAll());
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
        float[] weights = new float[size];
        for (int i = 0; i < size; i++)
        {
            pathsOf[i] = paths[places[i]];
            long count = query.hasRarityPerPath() ? found.counts[places[i]] : found.count;
            weights[i] = (float) (idf(count, documents[places[i]]) * query.weight(places[i]));
        }
        if (word.pattern() == null)
            return new Word(word, pathsOf, weights, new float[0], null, null);

        List<byte[]> others = new ArrayList<>(found.terms.size());
        for (Expansion expansion : found.terms)
        {
            if (!Arrays.equals(expansion.word, word.terms().get(0)))
                others.add(expansion.word);
        }
        others.sort(Arrays::compareUnsigned);
        boolean isUsual = found.count > 0 && MUCH_RARER * found.count >= found.most;
        float[] otherWeights = new float[size];
        for (int i = 0; i < size; i++)
        {
            long most = query.hasRarityPerPath() ? found.mosts[places[i]] : found.most;
            otherWeights[i] = (float) (idf(most, documents[places[i]]) * query.weight(places[i]) * (isUsual ? BESIDE_THE_WORD : 1));
        }
        return new Word(word, pathsOf, weights, otherWeights, found.isChosen ? others : null, null);
    }

    private static double idf(long count, long documents)
    {
        double capped = Math.min(count, documents);
        return Math.max(MIN_IDF, Math.log(1 + (documents - capped + 0.5) / (capped + 0.5)));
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
        return new RankedText(paths, averageLengths, Collections.unmodifiableList(changed), isAll);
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
            all.add(new Word(word.word, word.paths, word.weights, word.otherWeights, null, null));
        return new RankedText(paths, averageLengths, Collections.unmodifiableList(all), isAll, this);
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
            terms += word.chosen == null && word.word.hasPattern() ? (long) query.maxExpansions(word.word) * word.paths.length : 0;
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
            if (word.chosen != null || !word.word.hasPattern())
                lists += (long) (word.word.terms().size() + (word.chosen == null ? 0 : word.chosen.size())) * word.paths.length;
        }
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
            if (word.chosen == null && word.word.hasPattern())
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
            if (word.chosen != null || word.hashes != null || !word.word.hasPattern() || !word.word.pattern().isPrefix() || i > 0 && !word.word.isAlternative())
                return false;
        }
        return best == null && !words.isEmpty();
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
            if (leftOut >= 0 && leftOut != position && !isAll)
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
                            terms.add(new Term(word.paths[i], expansion.word, word.weight(i, expansion.word)));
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

    static int characters(ByteBuffer utf8)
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
        if (isAll != query.isAll() || words.size() != query.words().size() || paths.length != query.pathCount())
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
                if (size == word.paths.length || word.paths[size] != paths[j] || word.weights[size] > most
                    || (word.otherWeights.length > 0 && word.otherWeights[size] > most))
                    return false;
                size++;
            }
            if (size < word.paths.length)
                return false;
            if (Math.max(word.chosen == null ? 0 : word.chosen.size(), word.hashes == null ? 0 : word.hashes.length) > query.maxExpansions(query.words().get(i)))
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
     * It never falls with the frequency and never rises with the length, and it is above 0.
     *
     * @param path of a term of this search
     * @param frequency of the term in the text of the path
     * @param encodedLength of this text, see {@link TextDocument.Text#encodedLength}
     * @return what the term adds to the score if it is the best one of its word
     */
    public float part(int path, float weight, float frequency, byte encodedLength)
    {
        float part = weight - weight / (1f + frequency * lengthFactors[path][encodedLength & 0xFF]);
        return (float) (Math.max(1, Math.rint(part * 0x1p31)) * 0x1p-31);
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
     * @return the largest part of a term that stands for the word, or {@link Float#NaN} when the document has none
     */
    float bestPart(int i, TextDocument document)
    {
        Word word = words.get(i);
        if (word.hashes != null)
            checkHasWords();
        float best = Float.NaN;
        List<Term> terms = word.terms();
        if (terms != null)
        {
            for (Term term : terms)
            {
                TextDocument.Text text = document.text(term.path);
                best = larger(best, term, text, text == null ? 0 : text.frequency(term.bytes));
            }
            return best;
        }

        for (int j = 0; j < word.paths.length; j++)
        {
            TextDocument.Text text = document.text(word.paths[j]);
            if (text == null)
                continue;
            for (byte[] term : text.unsorted())
            {
                if (word.word.pattern().matches(term))
                    best = larger(best, new Term(word.paths[j], term, word.weight(j, term)), text, text.frequency(term));
            }
        }
        return best;
    }

    private float larger(float best, Term term, @Nullable TextDocument.Text text, int frequency)
    {
        if (frequency == 0)
            return best;
        float part = part(term.path, term.weight, frequency, text.encodedLength());
        return best >= part ? best : part;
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
                    out.writeUnsignedVInt32(word.chosen.size());
                    for (byte[] term : word.chosen)
                        ByteArrayUtil.writeWithVIntLength(term, out);
                }
            }
        }

        /**
         * The bytes can come from a client, in a paging state.
         */
        @Override
        public RankedText deserialize(DataInputPlus in, int version) throws IOException
        {
            boolean hasOtherWords = in.readBoolean();
            boolean isAll = in.readBoolean();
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
            for (int i = 0; i < wordCount; i++)
            {
                TextQuery.Word word = TextQuery.Word.deserialize(in);
                int[] pathsOf = new int[CheckedInput.readCount(in, paths.length)];
                float[] weights = new float[pathsOf.length];
                float[] otherWeights = new float[word.hasPattern() ? pathsOf.length : 0];
                for (int j = 0; j < pathsOf.length; j++)
                {
                    pathsOf[j] = CheckedInput.readNumber(in, Short.MAX_VALUE);
                    TextQuery.check(contains(paths, pathsOf[j]));
                    weights[j] = readWeight(in);
                    if (word.hasPattern())
                        otherWeights[j] = readWeight(in);
                }
                List<byte[]> chosen = null;
                long[] hashes = null;
                if (in.readBoolean())
                {
                    TextQuery.check(word.hasPattern());
                    int count = CheckedInput.readCount(in, TextQuery.MAX_EXPANSIONS);
                    if (isState)
                    {
                        hashes = new long[count];
                        for (int j = 0; j < count; j++)
                            hashes[j] = in.readLong();
                        Arrays.sort(hashes);
                    }
                    else
                    {
                        chosen = new ArrayList<>(count);
                        for (int j = 0; j < count; j++)
                            chosen.add(TextQuery.readTerm(in));
                    }
                }
                words.add(new Word(word, pathsOf, weights, otherWeights, chosen, hashes));
            }
            RankedText ranked = new RankedText(paths, averageLengths, Collections.unmodifiableList(words), isAll);
            TextQuery.check(!hasOtherWords || ranked.hasChosenWords());
            return hasOtherWords ? ranked.withOtherWords() : ranked;
        }

        private static float readWeight(DataInputPlus in) throws IOException
        {
            float weight = in.readFloat();
            TextQuery.check(weight > 0 && weight <= WEIGHT_LIMIT);
            return weight;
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

        @Override
        public long serializedSize(RankedText all, int version)
        {
            RankedText ranked = all.best == null ? all : all.best;
            long size = TypeSizes.sizeof(all.best != null) + TypeSizes.sizeof(ranked.isAll) + TypeSizes.sizeofUnsignedVInt(ranked.paths.length)
                        + TypeSizes.sizeofUnsignedVInt(ranked.words.size());
            for (int i = 0; i < ranked.paths.length; i++)
                size += TypeSizes.sizeofUnsignedVInt(ranked.paths[i]) + TypeSizes.sizeof(ranked.averageLengths[i]);
            for (Word word : ranked.words)
            {
                size += TypeSizes.sizeof(false) + word.word.serializedSize() + TypeSizes.sizeofUnsignedVInt(word.paths.length)
                        + (long) (word.weights.length + word.otherWeights.length) * Float.BYTES;
                for (int path : word.paths)
                    size += TypeSizes.sizeofUnsignedVInt(path);
                if (word.chosen == null && word.hashes == null)
                    continue;
                int count = word.chosen == null ? word.hashes.length : word.chosen.size();
                size += TypeSizes.sizeofUnsignedVInt(count);
                if (isState)
                {
                    size += (long) count * Long.BYTES;
                    continue;
                }
                for (byte[] term : word.chosen)
                    size += ByteArrayUtil.serializedSizeWithVIntLength(term);
            }
            return size;
        }
    }
}
