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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.index.json.CheckedInput;
import org.apache.cassandra.index.json.pattern.Expansions.Expansion;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.io.IVersionedSerializer;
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
    /** Of what a node answers, if the terms of the query alone don't take more. */
    static final int MAX_BYTES = 256 << 10;

    private final long[] documents;
    private final long[] lengths;
    /** By word of the query: the terms that stand for it, with the documents of each path that have them. */
    private final List<SortedMap<byte[], long[]>> terms;
    /** By word of the query. */
    private final boolean[] isCut;
    /** By word of the query, whether a node didn't look at all of its words. */
    private final boolean[] isStopped;
    private long foundWords;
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
        terms = new ArrayList<>(words);
        for (int i = 0; i < words; i++)
            terms.add(new TreeMap<>(Arrays::compareUnsigned));
    }

    /**
     * What a node answers. Of the words that match a pattern it has the best ones, more than the search takes, as they are
     * chosen again when the answers of all nodes are added up. The word itself is always there.
     *
     * @param all the segments of the node, on disk and in memory
     */
    public static TextStatistics of(TextQuery query, List<? extends TextIndex> all, SearchLimit work) throws IOException
    {
        TextStatistics statistics = new TextStatistics(query);
        int patterns = 0;
        for (TextQuery.Word word : query.words())
            patterns += word.pattern() == null ? 0 : 1;
        int[] limits = new int[query.words().size()];
        int largest = 0;
        for (int word = 0; word < limits.length; word++)
        {
            limits[word] = Math.min(Math.max(MIN_EXPANSIONS, 2 * query.maxExpansions(query.words().get(word))), MAX_EXPANSIONS / Math.max(1, patterns));
            largest = Math.max(largest, limits[word]);
        }
        for (int i = 0; i < query.pathCount(); i++)
        {
            int path = query.path(i);
            for (TextIndex index : all)
                statistics.addPath(i, index.documents(path), index.length(path));
            for (int word = 0; word < query.words().size(); word++)
            {
                if (!query.words().get(word).isAt(i))
                    continue;
                statistics.addTerms(query, word, i, all, work);
                if (query.words().get(word).pattern() != null)
                    statistics.addExpansions(query, word, i, all, limits[word], work);
            }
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
        while (largest > 0 && serializer.serializedSize(statistics, MessagingService.current_version) > MAX_BYTES);
        return statistics;
    }

    private void addTerms(TextQuery query, int word, int i, List<? extends TextIndex> all, SearchLimit work) throws IOException
    {
        for (byte[] term : query.words().get(word).terms())
        {
            for (TextIndex index : all)
            {
                work.spend(SearchSteps.LOOKUP);
                addTerm(word, term, i, index.documents(query.path(i), term));
            }
        }
    }

    private void addExpansions(TextQuery query, int word, int i, List<? extends TextIndex> all, int limit, SearchLimit work) throws IOException
    {
        byte[] itself = query.words().get(word).terms().get(0);
        List<Words> sources = new ArrayList<>(all.size());
        for (TextIndex index : all)
            sources.add(index.wordList(query.path(i)));
        // one more shows that there are others
        LimitedWords.Steps steps = new LimitedWords.Steps(work, true);
        List<Expansion> expansions = query.words().get(word).expansions(sources, limit + 1, steps);
        isCut[word] |= expansions.size() > limit;
        isStopped[word] |= steps.isStopped();
        // of some rows only it isn't known which of the other words these have
        foundWords += !all.isEmpty() && all.get(0) instanceof PartialText ? steps.counted() : steps.found();
        for (Expansion expansion : expansions)
        {
            if (!Arrays.equals(expansion.word, itself))
                addTerm(word, expansion.word, i, expansion.documents);
        }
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
        for (Expansion expansion : expansions.subList(limit, expansions.size()))
            all.remove(expansion.word);
        termBytes = -1;
        isCut[i] = true;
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
        foundWords = Math.max(foundWords, other.foundWords);
        for (int path = 0; path < documents.length; path++)
            addPath(path, other.documents[path], other.lengths[path]);
        for (int word = 0; word < terms.size(); word++)
        {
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
        foundWords = Math.max(foundWords, other.foundWords);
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
                    if (termBytes >= 0)
                        termBytes += countsSize(entry.getValue()) + (counts == null ? ByteArrayUtil.serializedSizeWithVIntLength(entry.getKey()) : -counts.length);
                    known.put(entry.getKey(), entry.getValue());
                }
            }
        }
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
     * @return about how many words match on the node that has the most, each once for a segment and path that has it. Of some partitions it can be fewer
     */
    public long foundWords()
    {
        return foundWords;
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
            out.writeUnsignedVInt32(statistics.terms.size());
            for (int word = 0; word < statistics.terms.size(); word++)
            {
                SortedMap<byte[], long[]> ofWord = statistics.terms.get(word);
                out.writeBoolean(statistics.isCut[word]);
                out.writeBoolean(statistics.isStopped[word]);
                out.writeUnsignedVInt32(ofWord.size());
                for (Map.Entry<byte[], long[]> entry : ofWord.entrySet())
                {
                    ByteArrayUtil.writeWithVIntLength(entry.getKey(), out);
                    for (long count : entry.getValue())
                        out.writeUnsignedVInt(count);
                }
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
            TextStatistics statistics = new TextStatistics(paths, CheckedInput.readCount(in, TextQuery.MAX_FORMS));
            statistics.foundWords = foundWords;
            statistics.termBytes = 0;
            for (int path = 0; path < paths; path++)
                statistics.addPath(path, documents[path], lengths[path]);
            for (int word = 0; word < statistics.terms.size(); word++)
            {
                statistics.isCut[word] = in.readBoolean();
                statistics.isStopped[word] = in.readBoolean();
                for (int remaining = CheckedInput.readCount(in, Integer.MAX_VALUE); remaining > 0; remaining--)
                {
                    byte[] term = TextQuery.readTerm(in);
                    long[] counts = new long[paths];
                    for (int path = 0; path < paths; path++)
                        counts[path] = in.readUnsignedVInt();
                    statistics.terms.get(word).put(term, counts);
                    statistics.termBytes += ByteArrayUtil.serializedSizeWithVIntLength(term) + countsSize(counts);
                }
            }
            return statistics;
        }

        @Override
        public long serializedSize(TextStatistics statistics, int version)
        {
            long size = TypeSizes.sizeofUnsignedVInt(statistics.documents.length) + TypeSizes.sizeofUnsignedVInt(statistics.foundWords)
                        + TypeSizes.sizeofUnsignedVInt(statistics.terms.size());
            for (int path = 0; path < statistics.documents.length; path++)
                size += TypeSizes.sizeofUnsignedVInt(statistics.documents[path])
                        + TypeSizes.sizeofUnsignedVInt(statistics.lengths[path]);
            for (SortedMap<byte[], long[]> ofWord : statistics.terms)
                size += 2 * TypeSizes.sizeof(true) + TypeSizes.sizeofUnsignedVInt(ofWord.size());
            return size + statistics.termBytes();
        }
    }
}
