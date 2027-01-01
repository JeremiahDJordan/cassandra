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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.index.json.pattern.Expansions.Expansion;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.CheckedInput;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteArrayUtil;

/**
 * What the weights of a search depend on, of one segment or of many together. Rows that were replaced count until they are
 * compacted away. Paths are numbered as in the {@link TextQuery}. Not thread-safe.
 */
public final class TextStatistics
{
    public static final IVersionedSerializer<TextStatistics> serializer = new Serializer();

    /** That a node gives for a word, as the best ones are chosen among those of all nodes. */
    private static final int MIN_EXPANSIONS = 64;
    /** That a node gives for all words together. */
    private static final int MAX_EXPANSIONS = 4096;
    /** That a node names for a count, for a word with typing errors if no others match it. */
    @VisibleForTesting
    static volatile int maxForCount = TextQuery.MAX_EXPANSIONS;
    /** That a node gives for what somebody types. */
    private static final int WORDS_OF_START = 8;
    /** Of what a node answers, if the terms of the query alone don't take more. */
    static final int MAX_BYTES = 256 << 10;

    /** On the heap, without the term and its counts: the two arrays and the entry of the map. */
    private static final int BYTES_OF_TERM = 88;
    /** The maps and arrays of a word of the query. */
    static final int BYTES_OF_WORD = 400;

    private final long[] documents;
    private final long[] lengths;
    /** By word of the query: the terms that stand for it, with the documents of each path that have them. */
    private final List<SortedMap<byte[], long[]>> terms;
    /** By word of the query, all terms that match it, for a count alone. {@code null} if that isn't wanted or some are left out. */
    private final List<SortedSet<byte[]>> allTerms;
    /** By word of the query. */
    private final boolean[] isCut;
    /** By word of the query, whether a node didn't look at all of its words. */
    private final boolean[] isStopped;
    private long foundWords;
    /** What a page can take if all these words count, on the node with the most. */
    private long stepsOfAllWords;
    /** By word of the query and path, no word that isn't among the terms is in more documents. */
    private final long[][] rests;
    /** By word of the query: for terms that a node hasn't named, how many documents it can have with them by path. */
    @Nullable
    private List<SortedMap<byte[], long[]>> unknown;
    /** Bytes of the terms and counts alone. Kept up to date while replies are merged. */
    private long termBytes = -1;

    /**
     * Nothing yet, with every term of the query. A word that has a pattern gets the words of the index that match it by
     * {@link #addTerm}.
     */
    public TextStatistics(TextQuery query)
    {
        this(query.pathCount(), query.words().size());
        for (int word = 0; word < terms.size(); word++)
        {
            for (byte[] term : query.words().get(word).terms())
                terms.get(word).put(term, new long[documents.length]);
        }
    }

    private TextStatistics(int paths, int words)
    {
        documents = new long[paths];
        lengths = new long[paths];
        isCut = new boolean[words];
        isStopped = new boolean[words];
        rests = new long[words][paths];
        allTerms = new ArrayList<>(Collections.nCopies(words, null));
        terms = new ArrayList<>(words);
        for (int i = 0; i < words; i++)
            terms.add(new TreeMap<>(Arrays::compareUnsigned));
    }

    /**
     * @return about how much heap it takes
     */
    public long bytesOnHeap()
    {
        long bytes = 0;
        for (SortedMap<byte[], long[]> ofWord : terms)
            bytes += bytesOnHeap(ofWord.keySet(), documents.length);
        for (SortedSet<byte[]> ofWord : allTerms)
            bytes += ofWord == null ? 0 : bytesOnHeap(ofWord, 0);
        for (int i = 0; unknown != null && i < unknown.size(); i++)
            bytes += bytesOnHeap(unknown.get(i).keySet(), documents.length);
        return bytes + (long) terms.size() * (BYTES_OF_WORD + (long) documents.length * Long.BYTES);
    }

    /**
     * @param counts of each term
     */
    static long bytesOnHeap(Collection<byte[]> terms, int counts)
    {
        long bytes = (long) terms.size() * (BYTES_OF_TERM + (long) counts * Long.BYTES);
        for (byte[] term : terms)
            bytes += term.length;
        return bytes;
    }

    /**
     * What a node answers. Of the words that match a pattern it has the best ones, more than the search takes, as they are
     * chosen again when the answers of all nodes are added up. The word itself is always there.
     *
     * @param all the segments of the node, on disk and in memory
     */
    public static TextStatistics of(TextQuery query, List<? extends TextIndex> all, SearchLimit work) throws IOException
    {
        return of(query, all, null, false, work);
    }

    /**
     * @param found words of some of the segments, {@code null} for none
     * @param isForCount whether all words that match one with typing errors are wanted as well. That changes nothing else
     */
    public static TextStatistics of(TextQuery query, List<? extends TextIndex> all, @Nullable PatternWords found, boolean isForCount, SearchLimit work) throws IOException
    {
        TextStatistics statistics = new TextStatistics(query);
        int patterns = 0;
        for (TextQuery.Word word : query.words())
            patterns += word.pattern() == null ? 0 : 1;
        int[] limits = new int[query.words().size()];
        int largest = 0;
        for (int word = 0; word < limits.length; word++)
        {
            limits[word] = Math.min(Math.max(MIN_EXPANSIONS, 2 * query.maxExpansions(query.words().get(word))), Math.max(1, MAX_EXPANSIONS / Math.max(1, patterns)));
            largest = Math.max(largest, limits[word]);
        }
        for (int word = 0; word < limits.length && isForCount; word++)
        {
            StringPattern pattern = query.words().get(word).pattern();
            if (pattern != null && !pattern.isPrefix())
                statistics.allTerms.set(word, new TreeSet<>(Arrays::compareUnsigned));
        }
        for (TextIndex index : all)
            statistics.addTerms(query, index, work);
        boolean[][] namedAll = new boolean[limits.length][query.pathCount()];
        for (int i = 0; patterns > 0 && i < query.pathCount(); i++)
        {
            for (int word = 0; word < query.words().size(); word++)
            {
                if (query.words().get(word).isAt(i) && query.words().get(word).pattern() != null)
                    namedAll[word][i] = statistics.addExpansions(query, word, i, all, found, limits[word], work);
            }
        }
        for (int word = 0; patterns > 0 && !query.isCrossFields() && word < query.words().size(); word++)
        {
            if (query.words().get(word).pattern() != null)
                statistics.addAtOtherPaths(query, word, namedAll[word], all, limits[word], work);
        }
        do
        {
            for (int word = 0; word < query.words().size(); word++)
            {
                statistics.keepBest(query.words().get(word), word, limits[word]);
                limits[word] /= 2;
            }
            largest /= 2;
        }
        while (largest > 0 && serializer.serializedSize(statistics, MessagingService.current_version) - statistics.allTermsSize() > MAX_BYTES);
        for (int word = 0; word < limits.length && serializer.serializedSize(statistics, MessagingService.current_version) > MAX_BYTES; word++)
            statistics.allTerms.set(word, null);
        return statistics;
    }

    /**
     * The same for what somebody types, if the counts of the best words of each segment show how frequent the words can be.
     *
     * @param ahead gets the words that are looked up in all segments
     * @return {@code null} if they don't
     */
    @Nullable
    public static TextStatistics ofStart(TextQuery query, List<? extends TextIndex> all, WordsAhead ahead, SearchLimit work) throws IOException
    {
        TextStatistics statistics = new TextStatistics(query);
        LimitedWords.Steps steps = new LimitedWords.Steps(work, true);
        for (int i = 0; i < query.pathCount(); i++)
        {
            for (TextIndex index : all)
                index.addPath(statistics, i, query.path(i));
        }
        for (int word = 0; word < query.words().size(); word++)
        {
            List<SortedMap<byte[], Long>> known = new ArrayList<>(query.pathCount());
            for (int i = 0; i < query.pathCount(); i++)
            {
                SortedMap<byte[], Long> ofPath = query.words().get(word).isAt(i) ? statistics.addStart(query, word, i, all, ahead, steps) : new TreeMap<>(Arrays::compareUnsigned);
                if (ofPath == null)
                    return null;
                known.add(ofPath);
            }
            if (!statistics.addAtOtherPaths(query, word, known, all, ahead, steps))
                return null;
        }
        steps.spend();
        return steps.isStopped() ? null : statistics;
    }

    /**
     * A word that is one of the best at one path counts at the others as well, however rare it is there.
     *
     * @return whether this costs less than to go through all words
     */
    private boolean addAtOtherPaths(TextQuery query, int word, List<SortedMap<byte[], Long>> known, List<? extends TextIndex> all, WordsAhead ahead, LimitedWords.Steps steps) throws IOException
    {
        long lookups = 0;
        for (int i = 0; i < known.size(); i++)
        {
            if (!query.words().get(word).isAt(i))
                continue;
            List<byte[]> others = new ArrayList<>(terms.get(word).keySet());
            others.removeIf(known.get(i)::containsKey);
            lookups += (long) others.size() * all.size();
            if (!isCheaperThanWalk(lookups, all.size(), foundWords))
                return false;
            ahead.askForTerms(query.path(i), others);
            for (byte[] term : others)
                addTerm(word, term, i, documents(all, query.path(i), term, steps));
            if (steps.isStopped())
                return false;
            for (Map.Entry<byte[], Long> ofPath : known.get(i).entrySet())
            {
                long[] counts = terms.get(word).get(ofPath.getKey());
                if (counts != null && counts[i] == 0)
                    addTerm(word, ofPath.getKey(), i, ofPath.getValue());
            }
        }
        return true;
    }

    /**
     * Many segments with words of their own would look up more words than all of them have. A few in each segment cost little.
     */
    private static boolean isCheaperThanWalk(long lookups, int segments, long words)
    {
        return (lookups - (long) WORDS_OF_START * segments) * SearchSteps.LOOKUP <= words * SearchSteps.MATCH;
    }

    private static long documents(List<? extends TextIndex> all, int path, byte[] term, LimitedWords.Steps steps) throws IOException
    {
        long sum = 0;
        for (int index = 0; index < all.size() && !steps.isStopped(); index++)
        {
            steps.add(SearchSteps.LOOKUP);
            sum += all.get(index).documents(path, term);
        }
        return sum;
    }

    /**
     * @return the counts of the best words of all segments at the path, or {@code null} if another word can be in more documents
     */
    @Nullable
    private SortedMap<byte[], Long> addStart(TextQuery query, int word, int i, List<? extends TextIndex> all, WordsAhead ahead, LimitedWords.Steps steps) throws IOException
    {
        int path = query.path(i);
        byte[] start = query.words().get(word).terms().get(0);
        List<StartCounts.Counts> counts = new ArrayList<>(all.size());
        SortedMap<byte[], Long> candidates = new TreeMap<>(Arrays::compareUnsigned);
        candidates.put(start, 0L);
        long rest = 0;
        int mostFound = 0;
        long found = 0;
        long named = 0;
        for (TextIndex index : all)
        {
            StartCounts.Counts ofIndex = index.countsOfStart(path, start, steps);
            counts.add(ofIndex);
            rest += ofIndex.next;
            mostFound = Math.max(mostFound, ofIndex.found);
            stepsOfAllWords += stepsOf(ofIndex.found, ofIndex.rowsOfRare);
            found += ofIndex.found;
            named += ofIndex.words.size();
            for (byte[] term : ofIndex.words)
                candidates.put(term, 0L);
        }
        steps.spend();
        if (steps.isStopped())
            return null;
        foundWords += found;
        if (!isCheaperThanWalk((long) candidates.size() * all.size() - named, all.size(), found))
            return null;
        isCut[word] |= mostFound > query.maxExpansions(query.words().get(word));

        ahead.askForTerms(path, candidates.keySet());
        for (Map.Entry<byte[], Long> candidate : candidates.entrySet())
        {
            long sum = 0;
            for (int index = 0; index < all.size() && !steps.isStopped(); index++)
            {
                int known = counts.get(index).documents(candidate.getKey());
                if (known >= 0)
                {
                    sum += known;
                    continue;
                }
                steps.add(SearchSteps.LOOKUP);
                sum += all.get(index).documents(path, candidate.getKey());
            }
            candidate.setValue(sum);
        }
        if (steps.isStopped())
            return null;
        List<Map.Entry<byte[], Long>> best = new ArrayList<>(candidates.entrySet());
        best.sort(Map.Entry.comparingByValue(Comparator.reverseOrder()));
        if (best.get(0).getValue() < rest)
            return null;
        for (int place = 0; place < best.size(); place++)
        {
            byte[] term = best.get(place).getKey();
            if (place < WORDS_OF_START || Arrays.equals(term, start))
                addTerm(word, term, i, best.get(place).getValue());
            else
                rest = Math.max(rest, best.get(place).getValue());
        }
        rests[word][i] = rest;
        return candidates;
    }

    /**
     * @param isPerPath whether that has to be known for each path, and not only for all together
     * @return whether no other word of any node can be in more documents than the best one that all of them have named
     */
    public boolean isBestKnown(boolean isPerPath)
    {
        if (!isPerPath)
            return isBestKnown(0, documents.length);
        for (int path = 0; path < documents.length; path++)
        {
            if (!isBestKnown(path, path + 1))
                return false;
        }
        return true;
    }

    private boolean isBestKnown(int firstPath, int endPath)
    {
        for (int word = 0; word < rests.length; word++)
        {
            long best = 0;
            long possible = 0;
            for (int path = firstPath; path < endPath; path++)
                possible = Math.max(possible, rests[word][path]);
            for (Map.Entry<byte[], long[]> term : terms.get(word).entrySet())
            {
                long[] unknownOfTerm = unknown == null ? null : unknown.get(word).get(term.getKey());
                for (int path = firstPath; path < endPath; path++)
                {
                    long unnamed = unknownOfTerm == null ? 0 : unknownOfTerm[path];
                    if (unnamed == 0)
                        best = Math.max(best, term.getValue()[path]);
                    possible = Math.max(possible, term.getValue()[path] + unnamed);
                }
            }
            if (best < possible || isStopped[word])
                return false;
        }
        return true;
    }

    /**
     * @param ofOther the counts of a node that has the same rows, which only count if this one doesn't have the term at all, or {@code null}
     */
    private void addUnknown(int word, byte[] term, long[] rest, @Nullable long[] ofOther)
    {
        if (unknown == null)
        {
            unknown = new ArrayList<>(terms.size());
            for (int i = 0; i < terms.size(); i++)
                unknown.add(new TreeMap<>(Arrays::compareUnsigned));
        }
        long[] ofTerm = unknown.get(word).computeIfAbsent(term, t -> new long[documents.length]);
        for (int path = 0; path < ofTerm.length; path++)
            ofTerm[path] += rest[path] == 0 && ofOther != null && ofOther[path] > 0 ? 1 : rest[path];
    }

    private void addTerms(TextQuery query, TextIndex index, SearchLimit work) throws IOException
    {
        try (TextInput.Chunks chunks = index instanceof TextSegment ? TextInput.chunksOfSearch() : null)
        {
            TextIndex.WordCounts counts = index.wordCounts();
            for (int i = 0; i < query.pathCount(); i++)
            {
                int path = query.path(i);
                index.addPath(this, i, path);
                for (int word = 0; word < query.words().size(); word++)
                {
                    if (!query.words().get(word).isAt(i))
                        continue;
                    for (byte[] term : query.words().get(word).terms())
                    {
                        work.spend(SearchSteps.LOOKUP);
                        addTerm(word, term, i, counts.documents(path, term));
                    }
                }
            }
        }
    }

    /**
     * @return whether these are all words at the path that match
     */
    private boolean addExpansions(TextQuery query, int word, int i, List<? extends TextIndex> all, @Nullable PatternWords found, int limit, SearchLimit work) throws IOException
    {
        byte[] itself = query.words().get(word).terms().get(0);
        List<Words> sources = new ArrayList<>(all.size());
        for (TextIndex index : all)
            sources.add(found == null ? index.wordList(query.path(i)) : found.wordList(index, query.path(i), query.words().get(word).pattern()));
        // one more shows that there are others
        LimitedWords.Steps steps = new LimitedWords.Steps(work, true);
        int most = Math.max(limit, allTerms.get(word) == null ? 0 : maxForCount);
        List<Expansion> expansions = query.words().get(word).expansions(sources, most + 1, steps);
        addAllTerms(word, expansions.size() <= most && !steps.hasLeftOut() ? expansions : null);
        expansions = expansions.subList(0, Math.min(expansions.size(), limit + 1));
        isCut[word] |= expansions.size() > limit;
        if (expansions.size() > limit)
            rests[word][i] = Math.max(rests[word][i], expansions.get(limit).documents);
        isStopped[word] |= steps.hasLeftOut();
        foundWords += !all.isEmpty() && all.get(0) instanceof PartialText ? steps.counted() : steps.found();
        stepsOfAllWords += stepsOf(steps.found(), steps.rowsOfRare());
        for (Expansion expansion : expansions)
        {
            if (!Arrays.equals(expansion.word, itself))
                addTerm(word, expansion.word, i, expansion.documents);
        }
        return expansions.size() <= limit && !steps.hasLeftOut();
    }

    /**
     * @param expansions at one path, {@code null} if some are left out
     */
    private void addAllTerms(int word, @Nullable List<Expansion> expansions)
    {
        SortedSet<byte[]> ofWord = allTerms.get(word);
        if (ofWord == null)
            return;
        for (int i = 0; expansions != null && i < expansions.size(); i++)
            ofWord.add(expansions.get(i).word);
        if (expansions == null || ofWord.size() > maxForCount)
            allTerms.set(word, null);
    }

    private void addAllTerms(TextStatistics other)
    {
        for (int word = 0; word < allTerms.size(); word++)
        {
            SortedSet<byte[]> ofWord = allTerms.get(word);
            if (ofWord != null && other.allTerms.get(word) != null)
                ofWord.addAll(other.allTerms.get(word));
            if (ofWord != null && (other.allTerms.get(word) == null || ofWord.size() > maxForCount))
                allTerms.set(word, null);
        }
    }

    /**
     * @return all terms of the nodes that match the word, {@code null} if they aren't known
     */
    @Nullable
    SortedSet<byte[]> allTerms(int word)
    {
        return allTerms.get(word);
    }

    /**
     * The count looks for them itself then.
     */
    public void leaveOutAllTerms()
    {
        Collections.fill(allTerms, null);
    }

    private long allTermsSize()
    {
        long size = 0;
        for (SortedSet<byte[]> ofWord : allTerms)
        {
            size += TypeSizes.sizeof(ofWord != null);
            if (ofWord == null)
                continue;
            size += TypeSizes.sizeofUnsignedVInt(ofWord.size());
            for (byte[] term : ofWord)
                size += ByteArrayUtil.serializedSizeWithVIntLength(term);
        }
        return size;
    }

    /**
     * Drops the terms after the best ones. The others get their counts at the paths where they aren't among the best.
     *
     * @param namedAll by path, whether all words that it has are there
     */
    private void addAtOtherPaths(TextQuery query, int word, boolean[] namedAll, List<? extends TextIndex> all, int limit, SearchLimit work) throws IOException
    {
        keepBest(query.words().get(word), word, limit);
        termBytes = -1;
        byte[] itself = query.words().get(word).terms().get(0);
        LimitedWords.Steps steps = new LimitedWords.Steps(work, true);
        for (int i = 0; i < namedAll.length && !isStopped[word]; i++)
        {
            if (namedAll[i] || !query.words().get(word).isAt(i))
                continue;
            List<Map.Entry<byte[], long[]>> missing = new ArrayList<>();
            for (Map.Entry<byte[], long[]> entry : terms.get(word).entrySet())
            {
                // the word itself was looked up at each path
                if (entry.getValue()[i] == 0 && !Arrays.equals(entry.getKey(), itself))
                    missing.add(entry);
            }
            if (!missing.isEmpty() && !addCounts(missing, query.path(i), i, all, steps))
                isStopped[word] = true;
        }
    }

    /**
     * @return whether the limit has let it count all of them
     */
    private static boolean addCounts(List<Map.Entry<byte[], long[]>> words, int path, int i, List<? extends TextIndex> all, LimitedWords.Steps steps) throws IOException
    {
        for (TextIndex index : all)
        {
            try (TextInput.Chunks chunks = index instanceof TextSegment ? TextInput.chunksOfSearch() : null)
            {
                TextIndex.WordCounts counts = index.wordCounts(steps);
                for (Map.Entry<byte[], long[]> word : words)
                {
                    if (steps.isStopped())
                        return false;
                    steps.add(SearchSteps.LOOKUP);
                    word.getValue()[i] += counts.documents(path, word.getKey());
                }
            }
        }
        steps.spend();
        return true;
    }

    /**
     * Drops the terms after the best ones, but not the word itself.
     */
    private void keepBest(TextQuery.Word word, int i, int limit)
    {
        SortedMap<byte[], long[]> all = terms.get(i);
        if (word.pattern() == null || all.size() <= limit + 1)
            return;
        byte[] itself = word.terms().get(0);
        List<Expansion> expansions = new ArrayList<>(all.size());
        for (Map.Entry<byte[], long[]> entry : all.entrySet())
        {
            if (!Arrays.equals(entry.getKey(), itself))
                expansions.add(new Expansion(entry.getKey(), word.pattern().distance(entry.getKey()), sum(entry.getValue())));
        }
        Collections.sort(expansions);
        List<byte[]> mostFrequent = mostFrequentAtPaths(all);
        for (Expansion expansion : expansions.subList(limit, expansions.size()))
        {
            // if all words count, the weights depend on it
            if (mostFrequent.contains(expansion.word))
                continue;
            long[] counts = all.remove(expansion.word);
            for (int path = 0; path < counts.length; path++)
                rests[i][path] = Math.max(rests[i][path], counts[path]);
        }
        termBytes = -1;
        isCut[i] = true;
    }

    /**
     * @return for each path the keys of the first word with the largest count
     */
    private List<byte[]> mostFrequentAtPaths(SortedMap<byte[], long[]> all)
    {
        List<byte[]> words = new ArrayList<>(documents.length);
        for (int path = 0; path < documents.length; path++)
        {
            byte[] most = null;
            for (Map.Entry<byte[], long[]> entry : all.entrySet())
            {
                if (most == null || entry.getValue()[path] > all.get(most)[path])
                    most = entry.getKey();
            }
            words.add(most);
        }
        return words;
    }

    private static long sum(long[] counts)
    {
        long sum = 0;
        for (long count : counts)
            sum += count;
        return sum;
    }

    /**
     * @param documents with a text at the path
     * @param length of these texts together
     */
    public void addPath(int path, long documents, long length)
    {
        this.documents[path] += documents;
        this.lengths[path] += length;
    }

    /**
     * @param term one that stands for the word
     * @param documents with it at the path
     */
    public void addTerm(int word, byte[] term, int path, long documents)
    {
        termBytes = -1;
        terms.get(word).computeIfAbsent(term, t -> new long[this.documents.length])[path] += documents;
    }

    /** A single node can already prove that the merged answer will need to choose terms. */
    public boolean needsChoice(TextQuery query)
    {
        for (int i = 0; i < terms.size(); i++)
        {
            TextQuery.Word word = query.words().get(i);
            if (!word.hasPattern())
                continue;
            if (isCut(i))
                return true;
            int left = query.maxExpansions(word);
            if (terms.get(i).size() > left)
            {
                for (long[] counts : terms.get(i).values())
                {
                    if (sum(counts) > 0 && --left < 0)
                        return true;
                }
            }
        }
        return false;
    }

    public void add(TextStatistics other)
    {
        addAllTerms(other);
        foundWords = Math.max(foundWords, other.foundWords);
        stepsOfAllWords = Math.max(stepsOfAllWords, other.stepsOfAllWords);
        for (int path = 0; path < documents.length; path++)
            addPath(path, other.documents[path], other.lengths[path]);
        for (int word = 0; word < terms.size(); word++)
        {
            for (byte[] term : terms.get(word).keySet())
            {
                if (hasRest(other.rests[word]) && !other.terms.get(word).containsKey(term))
                    addUnknown(word, term, other.rests[word], null);
            }
            for (byte[] term : other.terms.get(word).keySet())
            {
                if (hasRest(rests[word]) && !terms.get(word).containsKey(term))
                    addUnknown(word, term, rests[word], null);
            }
            for (int path = 0; path < documents.length; path++)
                rests[word][path] += other.rests[word][path];
            isCut[word] |= other.isCut[word];
            isStopped[word] |= other.isStopped[word];
            for (Map.Entry<byte[], long[]> entry : other.terms.get(word).entrySet())
            {
                long[] counts = terms.get(word).computeIfAbsent(entry.getKey(), term -> {
                    if (termBytes >= 0)
                        termBytes += ByteArrayUtil.serializedSizeWithVIntLength(term) + documents.length;
                    return new long[documents.length];
                });
                for (int path = 0; path < documents.length; path++)
                {
                    long before = counts[path];
                    counts[path] += entry.getValue()[path];
                    if (termBytes >= 0)
                        termBytes += TypeSizes.sizeofUnsignedVInt(counts[path]) - TypeSizes.sizeofUnsignedVInt(before);
                }
            }
        }
    }

    /**
     * Adds the terms that no node of these counts has, with the documents of another node, whose counts are of the same rows.
     */
    public void addUnknownTerms(TextStatistics other)
    {
        addAllTerms(other);
        foundWords = Math.max(foundWords, other.foundWords);
        stepsOfAllWords = Math.max(stepsOfAllWords, other.stepsOfAllWords);
        for (int word = 0; word < terms.size(); word++)
        {
            isCut[word] |= other.isCut[word];
            isStopped[word] |= other.isStopped[word];
            SortedMap<byte[], long[]> known = terms.get(word);
            for (Map.Entry<byte[], long[]> entry : other.terms.get(word).entrySet())
            {
                long[] counts = known.get(entry.getKey());
                if (counts == null || sum(counts) == 0)
                {
                    // a node of these counts can have the word at any path, and then those of the other node don't count
                    if (counts == null && hasRest(rests[word]))
                        addUnknown(word, entry.getKey(), rests[word], entry.getValue());
                    if (termBytes >= 0)
                        termBytes += countsSize(entry.getValue()) + (counts == null ? ByteArrayUtil.serializedSizeWithVIntLength(entry.getKey()) : -counts.length);
                    known.put(entry.getKey(), entry.getValue());
                }
            }
            for (int path = 0; path < documents.length; path++)
                rests[word][path] = Math.max(rests[word][path], other.rests[word][path]);
        }
    }

    private static boolean hasRest(long[] rest)
    {
        return sum(rest) > 0;
    }

    public long documents(int path)
    {
        return documents[path];
    }

    public long length(int path)
    {
        return lengths[path];
    }

    /**
     * @return the documents by path, by the terms that stand for the word
     */
    public SortedMap<byte[], long[]> terms(int word)
    {
        return Collections.unmodifiableSortedMap(terms.get(word));
    }

    /**
     * @return whether more terms stand for the word than there are here
     */
    public boolean isCut(int word)
    {
        return isCut[word] || isStopped[word];
    }

    /**
     * @return whether the nodes have no other terms that stand for the word
     */
    boolean hasAllTerms(int word)
    {
        return !isCut(word) && !hasRest(rests[word]);
    }

    /**
     * @return about how many words match on the node that has the most, each once for a segment and path that has it. Of some partitions it can be fewer
     */
    public long foundWords()
    {
        return foundWords;
    }

    /**
     * @return what a page can take on the node with the most if all words count, see {@link #stepsOf}
     */
    long stepsOfAllWords()
    {
        return stepsOfAllWords;
    }

    /**
     * @return what a later page can take, which looks at each word and at the rows of the rare ones twice, first for the rows before it. In memory
     * it looks at the rows of all words
     */
    private static long stepsOf(long words, long rowsOfRare)
    {
        return 2 * (words * (SearchSteps.WORD_WALKED + SearchSteps.MATCH) + rowsOfRare * SearchSteps.RANKED_ENTRY);
    }

    /**
     * @return whether a node has ended its walk through the words before the last one, so that better ones can be missing
     */
    public boolean isStopped(int word)
    {
        return isStopped[word];
    }

    private static long countsSize(long[] counts)
    {
        long size = 0;
        for (long count : counts)
            size += TypeSizes.sizeofUnsignedVInt(count);
        return size;
    }

    private long termBytes()
    {
        if (termBytes < 0)
        {
            termBytes = 0;
            for (SortedMap<byte[], long[]> ofWord : terms)
            {
                for (Map.Entry<byte[], long[]> entry : ofWord.entrySet())
                    termBytes += ByteArrayUtil.serializedSizeWithVIntLength(entry.getKey()) + countsSize(entry.getValue());
            }
        }
        return termBytes;
    }

    private static final class Serializer implements IVersionedSerializer<TextStatistics>
    {
        @Override
        public void serialize(TextStatistics statistics, DataOutputPlus out, int version) throws IOException
        {
            out.writeUnsignedVInt32(statistics.documents.length);
            for (int path = 0; path < statistics.documents.length; path++)
            {
                out.writeUnsignedVInt(statistics.documents[path]);
                out.writeUnsignedVInt(statistics.lengths[path]);
            }
            out.writeUnsignedVInt(statistics.foundWords);
            out.writeUnsignedVInt(statistics.stepsOfAllWords);
            out.writeUnsignedVInt32(statistics.terms.size());
            for (int word = 0; word < statistics.terms.size(); word++)
            {
                SortedMap<byte[], long[]> ofWord = statistics.terms.get(word);
                out.writeBoolean(statistics.isCut[word]);
                out.writeBoolean(statistics.isStopped[word]);
                for (long rest : statistics.rests[word])
                    out.writeUnsignedVInt(rest);
                out.writeUnsignedVInt32(ofWord.size());
                for (Map.Entry<byte[], long[]> entry : ofWord.entrySet())
                {
                    ByteArrayUtil.writeWithVIntLength(entry.getKey(), out);
                    for (long count : entry.getValue())
                        out.writeUnsignedVInt(count);
                }
                SortedSet<byte[]> allOfWord = statistics.allTerms.get(word);
                out.writeBoolean(allOfWord != null);
                if (allOfWord == null)
                    continue;
                out.writeUnsignedVInt32(allOfWord.size());
                for (byte[] term : allOfWord)
                    ByteArrayUtil.writeWithVIntLength(term, out);
            }
        }

        @Override
        public TextStatistics deserialize(DataInputPlus in, int version) throws IOException
        {
            int paths = CheckedInput.readCount(in, TextQuery.MAX_FIELDS);
            long[] documents = new long[paths];
            long[] lengths = new long[paths];
            for (int path = 0; path < paths; path++)
            {
                documents[path] = in.readUnsignedVInt();
                lengths[path] = in.readUnsignedVInt();
            }
            long foundWords = in.readUnsignedVInt();
            long stepsOfAllWords = in.readUnsignedVInt();
            TextStatistics statistics = new TextStatistics(paths, CheckedInput.readCount(in, TextQuery.MAX_FORMS));
            statistics.foundWords = foundWords;
            statistics.stepsOfAllWords = stepsOfAllWords;
            statistics.termBytes = 0;
            for (int path = 0; path < paths; path++)
                statistics.addPath(path, documents[path], lengths[path]);
            for (int word = 0; word < statistics.terms.size(); word++)
            {
                statistics.isCut[word] = in.readBoolean();
                statistics.isStopped[word] = in.readBoolean();
                for (int path = 0; path < paths; path++)
                    statistics.rests[word][path] = in.readUnsignedVInt();
                for (int remaining = CheckedInput.readCount(in, Integer.MAX_VALUE); remaining > 0; remaining--)
                {
                    byte[] term = TextQuery.readTerm(in);
                    long[] counts = new long[paths];
                    for (int path = 0; path < paths; path++)
                        counts[path] = in.readUnsignedVInt();
                    statistics.terms.get(word).put(term, counts);
                    statistics.termBytes += ByteArrayUtil.serializedSizeWithVIntLength(term) + countsSize(counts);
                }
                if (!in.readBoolean())
                    continue;
                SortedSet<byte[]> allOfWord = new TreeSet<>(Arrays::compareUnsigned);
                for (int remaining = CheckedInput.readCount(in, TextQuery.MAX_EXPANSIONS); remaining > 0; remaining--)
                    allOfWord.add(TextQuery.readTerm(in));
                statistics.allTerms.set(word, allOfWord);
            }
            return statistics;
        }

        @Override
        public long serializedSize(TextStatistics statistics, int version)
        {
            long size = TypeSizes.sizeofUnsignedVInt(statistics.documents.length) + TypeSizes.sizeofUnsignedVInt(statistics.foundWords) + TypeSizes.sizeofUnsignedVInt(statistics.stepsOfAllWords)
                        + TypeSizes.sizeofUnsignedVInt(statistics.terms.size());
            for (int path = 0; path < statistics.documents.length; path++)
                size += TypeSizes.sizeofUnsignedVInt(statistics.documents[path])
                        + TypeSizes.sizeofUnsignedVInt(statistics.lengths[path]);
            for (int word = 0; word < statistics.terms.size(); word++)
                size += 2 * TypeSizes.sizeof(true) + countsSize(statistics.rests[word]) + TypeSizes.sizeofUnsignedVInt(statistics.terms.get(word).size());
            return size + statistics.termBytes() + statistics.allTermsSize();
        }
    }
}
