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

import java.util.Arrays;
import javax.annotation.Nullable;

/**
 * Collects the different words of the text at one path, with how often it has each of them.
 */
public final class WordCollector
{
    /** A text of 30 KB has about as many. */
    private static final int MAX_KEPT_WORDS = 4096;
    private static final int MAX_KEPT_BYTES = 128 * 1024;

    /** The bytes of all words, one after the other. */
    byte[] bytes = new byte[1024];
    /** Where each word begins, and where the last one ends. */
    int[] offsets = new int[33];
    /** As {@link MemoryText#hash} gives them for the path. */
    int[] hashes = new int[32];
    int[] frequencies = new int[32];
    /** For {@link MemoryText}, which looks the words up in it. */
    int[] numbers = new int[32];
    /** 1 more than the place of a word, by its hash, or 0. At most half of the places are used. */
    private int[] table = new int[64];
    private int size;
    /** The word that was added last. */
    private int last;
    /** By occurrence, the word and its position. Empty if the path keeps no positions. */
    private int[] wordsOfOccurrences = new int[0];
    private int[] positions = new int[0];
    private int occurrences;

    /**
     * @param path the same one for all words until {@link #clear}
     * @param word has the bytes of the word, which are copied
     * @return whether the text didn't have the word before
     */
    public boolean add(int path, byte[] word, int offset, int length)
    {
        return add(path, word, offset, length, true);
    }

    /**
     * Adds the word if it isn't there yet, without changing its frequency if it is.
     */
    boolean addOnce(int path, byte[] word, int offset, int length)
    {
        return add(path, word, offset, length, false);
    }

    private boolean add(int path, byte[] word, int offset, int length, boolean countDuplicates)
    {
        int hash = MemoryText.hash(path, word, offset, length);
        int place = place(hash);
        while (table[place] != 0)
        {
            int i = table[place] - 1;
            if (hashes[i] == hash && Arrays.equals(bytes, offsets[i], offsets[i + 1], word, offset, offset + length))
            {
                if (countDuplicates)
                    frequencies[i]++;
                last = i;
                return false;
            }
            place = place + 1 & table.length - 1;
        }
        if (size == hashes.length)
        {
            grow();
            place = freePlace(hash);
        }
        int start = offsets[size];
        if (start + length > bytes.length)
            bytes = Arrays.copyOf(bytes, Math.max(start + length, 2 * bytes.length));
        System.arraycopy(word, offset, bytes, start, length);
        hashes[size] = hash;
        frequencies[size] = 1;
        last = size;
        table[place] = ++size;
        offsets[size] = start + length;
        return true;
    }

    /**
     * Called after each {@link #add} for a path that keeps the positions of its words.
     *
     * @param position not before that of the word before it
     */
    void addPosition(int position)
    {
        if (occurrences == positions.length)
        {
            int length = Math.max(64, 2 * occurrences);
            wordsOfOccurrences = Arrays.copyOf(wordsOfOccurrences, length);
            positions = Arrays.copyOf(positions, length);
        }
        wordsOfOccurrences[occurrences] = last;
        positions[occurrences++] = position;
    }

    /**
     * @return the positions by word, or {@code null} if there are none
     */
    @Nullable
    private WordPositions wordPositions()
    {
        if (occurrences == 0)
            return null;
        int[] ends = new int[size + 1];
        for (int i = 0; i < size; i++)
            ends[i + 1] = ends[i] + frequencies[i];
        int[] byWord = new int[occurrences];
        int[] next = Arrays.copyOf(ends, size);
        for (int i = 0; i < occurrences; i++)
            byWord[next[wordsOfOccurrences[i]]++] = positions[i];
        return WordPositions.of(byWord, ends);
    }

    private int place(int hash)
    {
        return hash & table.length - 1;
    }

    private int freePlace(int hash)
    {
        int place = place(hash);
        while (table[place] != 0)
            place = place + 1 & table.length - 1;
        return place;
    }

    private void grow()
    {
        offsets = Arrays.copyOf(offsets, 2 * size + 1);
        hashes = Arrays.copyOf(hashes, 2 * size);
        frequencies = Arrays.copyOf(frequencies, 2 * size);
        numbers = new int[2 * size];
        table = new int[4 * size];
        for (int i = 0; i < size; i++)
            table[freePlace(hashes[i])] = i + 1;
    }

    /**
     * @return the number of different words
     */
    public int size()
    {
        return size;
    }

    /**
     * @param length without the words that share the place of another one
     * @return a copy of the words, of which there has to be one
     */
    TextDocument.Text text(int length)
    {
        return new TextDocument.Text(Arrays.copyOf(bytes, offsets[size]), Arrays.copyOf(offsets, size + 1), Arrays.copyOf(hashes, size), Arrays.copyOf(frequencies, size), wordPositions(), length);
    }

    public void clear()
    {
        // most texts have far fewer words than the table has places
        for (int i = 0; i < size; i++)
        {
            int place = place(hashes[i]);
            while (table[place] != i + 1)
                place = place + 1 & table.length - 1;
            table[place] = 0;
        }
        size = 0;
        occurrences = 0;
    }

    /**
     * @return whether it takes so little memory that a thread can keep it for the next text
     */
    public boolean isSmall()
    {
        return hashes.length <= MAX_KEPT_WORDS && bytes.length <= MAX_KEPT_BYTES && positions.length <= MAX_KEPT_BYTES / Integer.BYTES;
    }
}
