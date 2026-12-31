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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.agrona.collections.IntArrayList;
import org.apache.cassandra.index.sai.analyzer.PhraseMatcher;
import org.apache.lucene.store.ByteArrayDataInput;

/**
 * Words in the order of a phrase at one analyzed path, as {@link TextPaths#phrase} finds them in the text of a client. The analyzer can have several words at one place, as
 * synonyms, of which a document needs one. If two places share only some of their words, one word of a document can stand for both with a slop.
 */
public final class TextPhrase
{
    public static final int MAX_SLOP = 100;

    private final int path;
    @Nullable
    private final String member;
    private final TextQuery words;
    /** {@code null} if the index can't tell which rows have the phrase. */
    @Nullable
    private final TextQuery exact;
    private final PhraseMatcher matcher;
    /** The numbers of the places that have a word. */
    private final Map<ByteBuffer, IntArrayList> places = new HashMap<>();
    private final int placeCount;
    /** By number, how often the phrase has the place. */
    private final int[] repetitions;
    private final boolean isOneWord;

    /**
     * @param path the place in the {@link TextPaths}
     * @param member the one of the object there that has the text, or {@code null}
     * @param hasPositions whether the index has the positions of the words there
     * @param terms by place, at least one
     * @param offsets of the places in the phrase, ascending from 0
     */
    TextPhrase(int path, @Nullable String member, boolean hasPositions, List<TreeSet<byte[]>> terms, IntArrayList offsets, int slop, TextQuery.Options options) throws InvalidTextQueryException
    {
        this.path = path;
        this.member = member;
        byte[] key = member == null ? null : MemberWords.key(member);
        this.matcher = new PhraseMatcher(slop);
        List<TextQuery.Word> different = new ArrayList<>();
        Map<List<ByteBuffer>, Integer> numbers = new HashMap<>();
        List<Integer> ofPlaces = new ArrayList<>();
        for (int i = 0; i < terms.size(); i++)
        {
            List<ByteBuffer> ofPlace = new ArrayList<>();
            for (byte[] term : terms.get(i))
                ofPlace.add(ByteBuffer.wrap(term));
            Integer number = numbers.get(ofPlace);
            if (number == null)
            {
                number = numbers.size();
                numbers.put(ofPlace, number);
                TextQuery.Word word = TextQuery.Word.of(new ArrayList<>(terms.get(i)), options, false, 1);
                different.add(key == null ? word : word.ofMember(key, 1));
                for (ByteBuffer term : ofPlace)
                    places.computeIfAbsent(term, ofTerm -> new IntArrayList()).addInt(number);
            }
            matcher.add(number, offsets.getInt(i));
            ofPlaces.add(number);
        }
        this.placeCount = numbers.size();
        this.repetitions = new int[placeCount];
        for (int number : ofPlaces)
            repetitions[number]++;
        this.isOneWord = terms.size() == 1;
        this.words = new TextQuery(path, different, null);
        // with a wider phrase the words can be of several strings of an array
        this.exact = hasPositions && !matcher.exceedsMultiValueGap() ? new TextQuery(path, different, this) : null;
    }

    /**
     * @return the place of the path in the {@link TextPaths}
     */
    public int path()
    {
        return path;
    }

    @Nullable
    String member()
    {
        return member;
    }

    /**
     * @return whether {@link #words} finds only the documents with the phrase
     */
    public boolean isOneWord()
    {
        return isOneWord;
    }

    /**
     * @return a search that finds each document with the phrase, and others with all of its words
     */
    public TextQuery words()
    {
        return words;
    }

    /**
     * @return a search that finds exactly the documents with the phrase, or {@code null} if they have to be read for that
     */
    @Nullable
    public TextQuery exact()
    {
        return exact;
    }

    int repetitions(int word)
    {
        return repetitions[word];
    }

    boolean isSingleTerm()
    {
        return isOneWord && words.words().get(0).terms().size() == 1;
    }

    float frequency(TextDocument.Text text)
    {
        if (isSingleTerm())
            return text.frequency(words.words().get(0).terms().get(0));

        int[][] all = new int[placeCount][];
        int[] counts = new int[placeCount];
        WordPositions places = text.positions();
        for (int word = 0; word < placeCount; word++)
        {
            IntArrayList found = new IntArrayList();
            for (byte[] term : words.words().get(word).terms())
            {
                int i = text.find(term);
                if (i < 0)
                    continue;
                ByteArrayDataInput in = new ByteArrayDataInput(places.bytes, places.offsets[i], places.offsets[i + 1] - places.offsets[i]);
                int position = 0;
                while (!in.eof())
                    found.addInt(position += in.readVInt());
            }
            if (found.isEmpty())
                return 0;
            all[word] = found.toIntArray();
            counts[word] = found.size();
            if (words.words().get(word).terms().size() > 1)
                Arrays.sort(all[word]);
        }
        return matcher.frequency(all, counts, false);
    }

    /** The rows with a word, whose current one has the positions. */
    interface RowsOfWord
    {
        int row();

        int frequency() throws IOException;

        /**
         * Once for a row at most, after {@link #frequency}, which is the number of its positions.
         *
         * @param from the place in the array for the first one
         */
        void readPositions(int[] to, int from) throws IOException;
    }

    /**
     * Compares the positions of the words in the rows that have all of them. For one thread.
     */
    final class Positions
    {
        private static final int FIRST_LENGTH = 16;

        private final int[][] positions = new int[placeCount][FIRST_LENGTH];
        private final int[] counts = new int[placeCount];
        /** Of the current row, those with positions of several terms. */
        private final boolean[] areMixed = new boolean[placeCount];
        private final HeldTerms held;

        /**
         * @param held counts the memory
         */
        Positions(HeldTerms held)
        {
            this.held = held;
            held.add((long) FIRST_LENGTH * Integer.BYTES * placeCount);
        }

        void startRow()
        {
            Arrays.fill(counts, 0);
            Arrays.fill(areMixed, false);
        }

        void count(int word, RowsOfWord rows) throws IOException
        {
            counts[word] = Math.addExact(counts[word], rows.frequency());
        }

        /** With slop one occurrence can belong to several matches, and to one for each time that the phrase has the word. */
        float bound()
        {
            long sum = 0;
            int least = Integer.MAX_VALUE;
            for (int word = 0; word < counts.length; word++)
            {
                sum += (long) counts[word] * repetitions[word];
                least = Math.min(least, counts[word]);
            }
            return matcher.slop() == 0 ? least : sum;
        }

        /**
         * @param word in {@link #words}
         * @param rows with one of its terms
         */
        void add(int word, RowsOfWord rows) throws IOException
        {
            int before = counts[word];
            int size = Math.addExact(before, rows.frequency());
            int length = positions[word].length;
            if (size > length)
            {
                int longer = (int) Math.min(Integer.MAX_VALUE - 8, Math.max(2L * length, size));
                held.add((long) (longer - length) * Integer.BYTES);
                positions[word] = Arrays.copyOf(positions[word], longer);
            }
            rows.readPositions(positions[word], before);
            areMixed[word] |= before > 0;
            counts[word] = size;
        }

        /**
         * After {@link #add} for all terms that the row has.
         */
        float frequency(boolean firstOnly)
        {
            for (int word = 0; word < placeCount; word++)
            {
                if (areMixed[word])
                    Arrays.sort(positions[word], 0, counts[word]);
            }
            return matcher.frequency(positions, counts, firstOnly);
        }

        /**
         * @return for {@link #frequency}, which can go over the positions once for each time that the phrase has the word. To count the matches with slop it looks at all words for each of them
         */
        long steps(int word, RowsOfWord rows, boolean firstOnly) throws IOException
        {
            return (long) SearchSteps.ENTRY * rows.frequency() * repetitions[word] * (firstOnly || matcher.slop() == 0 ? 1 : matcher.size());
        }
    }

    /** The places of the words of one string. */
    final class Occurrences
    {
        private final IntArrayList[] positions = new IntArrayList[placeCount];

        /**
         * @param position not before that of the word before it
         */
        void add(ByteBuffer word, int position)
        {
            IntArrayList numbers = places.get(word);
            if (numbers == null)
                return;
            for (int i = 0; i < numbers.size(); i++)
            {
                int number = numbers.getInt(i);
                IntArrayList ofPlace = positions[number];
                if (ofPlace == null)
                    ofPlace = positions[number] = new IntArrayList();
                // another word for the same place of the phrase
                if (ofPlace.isEmpty() || ofPlace.getInt(ofPlace.size() - 1) != position)
                    ofPlace.addInt(position);
            }
        }

        boolean havePhrase()
        {
            int[][] all = new int[placeCount][];
            for (int i = 0; i < all.length; i++)
            {
                if (positions[i] == null)
                    return false;
                all[i] = positions[i].toIntArray();
            }
            return matcher.matches(all);
        }
    }
}
