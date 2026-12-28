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

import io.netty.util.concurrent.FastThreadLocal;

import org.apache.lucene.util.SmallFloat;

/**
 * The words of one document at the analyzed paths of an index.
 */
public final class TextDocument
{
    /**
     * The words of the text at one path. They are sorted when they are first asked for in their order, as that takes longer
     * than all else that the score of a document needs.
     */
    public static final class Text
    {
        /** Linear looks allowed before sorting the words. */
        private static final int MAX_LOOKS = 16;

        private final byte[][] words;
        private final byte encodedLength;
        private volatile Sorted sorted;
        private int looks;

        /**
         * @param words of the text in any order, at least one; the array is kept
         * @param length without the words that share the place of another one
         */
        Text(byte[][] words, int length)
        {
            this.words = words;
            this.encodedLength = SmallFloat.intToByte4(length);
        }

        /**
         * The different words with their frequencies.
         */
        private static final class Sorted
        {
            private final byte[][] words;
            private final int[] frequencies;

            private Sorted(byte[][] all)
            {
                byte[][] ordered = all.clone();
                Arrays.sort(ordered, Arrays::compareUnsigned);
                int[] counts = new int[ordered.length];
                int size = 0;
                for (int i = 0; i < ordered.length; i++)
                {
                    if (size == 0 || !Arrays.equals(ordered[size - 1], ordered[i]))
                        ordered[size++] = ordered[i];
                    counts[size - 1]++;
                }
                words = Arrays.copyOf(ordered, size);
                frequencies = Arrays.copyOf(counts, size);
            }
        }

        private Sorted sorted()
        {
            Sorted result = sorted;
            if (result == null)
            {
                result = new Sorted(words);
                sorted = result;
            }
            return result;
        }

        /**
         * @return all words as the text has them, some more than once
         */
        byte[][] unsorted()
        {
            return words;
        }

        /**
         * @return the number of different words
         */
        public int size()
        {
            return sorted().words.length;
        }

        /**
         * @param i the words are in the order of their unsigned bytes
         */
        public byte[] word(int i)
        {
            return sorted().words[i];
        }

        public int frequency(int i)
        {
            return sorted().frequencies[i];
        }

        /**
         * @return how often the text has the word, or 0
         */
        public int frequency(byte[] word)
        {
            if (sorted == null && looks++ < MAX_LOOKS)
            {
                int frequency = 0;
                for (byte[] other : words)
                    frequency += Arrays.equals(word, other) ? 1 : 0;
                return frequency;
            }
            Sorted all = sorted();
            int i = Arrays.binarySearch(all.words, word, Arrays::compareUnsigned);
            return i < 0 ? 0 : all.frequencies[i];
        }

        /**
         * @return the number of words, of those at one place one: exact up to 40, and rounded down above, as a segment keeps
         * it in a byte
         */
        public int length()
        {
            return decodedLength(encodedLength);
        }

        public byte encodedLength()
        {
            return encodedLength;
        }
    }

    private static final FastThreadLocal<int[]> TABLE = new FastThreadLocal<>();
    private final Text[] texts;
    @Nullable
    private volatile int[] counts;

    /**
     * For a write, the frequency and hash of the first occurrence of each word, in path order. Later occurrences have
     * frequency zero. The memtable needs no ordering of the words.
     */
    public void prepare()
    {
        counts();
    }

    int[] counts()
    {
        int[] result = counts;
        if (result != null)
            return result;
        int size = 0;
        int longest = 0;
        for (Text text : texts)
        {
            if (text == null)
                continue;
            size += text.words.length;
            longest = Math.max(longest, text.words.length);
        }
        result = new int[2 * size];
        int[] table = TABLE.get();
        if (table == null || table.length < 2 * longest)
        {
            table = new int[Integer.highestOneBit(2 * longest - 1) << 1];
            if (table.length <= 4096)
                TABLE.set(table);
        }
        int next = 0;
        for (int path = 0; path < texts.length; path++)
        {
            if (texts[path] == null)
                continue;
            byte[][] words = texts[path].words;
            int mask = (Integer.highestOneBit(2 * words.length - 1) << 1) - 1;
            Arrays.fill(table, 0, mask + 1, 0);
            for (int i = 0; i < words.length; i++)
            {
                byte[] word = words[i];
                int hash = MemoryText.hash(path, word, 0, word.length);
                int place = hash & mask;
                while (table[place] != 0 && !Arrays.equals(word, words[table[place] - 1]))
                    place = (place + 1) & mask;
                if (table[place] == 0)
                {
                    table[place] = i + 1;
                    result[next + 2 * i + 1] = hash;
                }
                result[next + 2 * (table[place] - 1)]++;
            }
            next += 2 * words.length;
        }
        counts = result;
        return result;
    }

    /**
     * @return the {@link Text#length} for its form in a byte
     */
    public static int decodedLength(byte encodedLength)
    {
        return SmallFloat.byte4ToInt(encodedLength);
    }

    /**
     * @param texts by path, {@code null} for a path without a word
     */
    TextDocument(Text[] texts)
    {
        this.texts = texts;
    }

    /**
     * @param path its place in the {@link TextPaths}
     * @return {@code null} when the document has no word at the path, or there is no such path
     */
    @Nullable
    public Text text(int path)
    {
        return path < texts.length ? texts[path] : null;
    }

    /**
     * @return the words of all texts, as {@link Text#length} has them
     */
    public int length()
    {
        int length = 0;
        for (Text text : texts)
            length += text == null ? 0 : text.length();
        return length;
    }
}
