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

import com.carrotsearch.hppc.sorting.IndirectSort;
import org.apache.cassandra.utils.ObjectSizes;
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
        private final int[] hashes;
        private final int[] frequencies;
        private final byte encodedLength;
        private volatile Sorted sorted;
        private int looks;

        /**
         * @param words the different words of the text in any order, at least one; the arrays are kept
         * @param hashes as {@link MemoryText#hash} gives them for the path
         * @param length without the words that share the place of another one
         */
        Text(byte[][] words, int[] hashes, int[] frequencies, int length)
        {
            this.words = words;
            this.hashes = hashes;
            this.frequencies = frequencies;
            this.encodedLength = SmallFloat.intToByte4(length);
        }

        /**
         * The words in the order of their bytes, with their frequencies.
         */
        private static final class Sorted
        {
            private final byte[][] words;
            private final int[] frequencies;

            private Sorted(Text text)
            {
                int[] order = IndirectSort.mergesort(0, text.words.length, (a, b) -> Arrays.compareUnsigned(text.words[a], text.words[b]));
                words = new byte[order.length][];
                frequencies = new int[order.length];
                for (int i = 0; i < order.length; i++)
                {
                    words[i] = text.words[order[i]];
                    frequencies[i] = text.frequencies[order[i]];
                }
            }
        }

        private Sorted sorted()
        {
            Sorted result = sorted;
            if (result == null)
            {
                result = new Sorted(this);
                sorted = result;
            }
            return result;
        }

        /**
         * @return the different words, each at the place where {@link #hashes} and {@link #frequencies} have its hash and frequency
         */
        byte[][] unsorted()
        {
            return words;
        }

        int[] hashes()
        {
            return hashes;
        }

        int[] frequencies()
        {
            return frequencies;
        }

        private long bytes()
        {
            long bytes = 0;
            for (byte[] word : words)
                bytes += ObjectSizes.sizeOfArray(word);
            return bytes + ObjectSizes.sizeOfReferenceArray(words.length) + ObjectSizes.sizeOfArray(hashes) + ObjectSizes.sizeOfArray(frequencies);
        }

        /**
         * @return the number of different words
         */
        public int size()
        {
            return words.length;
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
                for (int i = 0; i < words.length; i++)
                {
                    if (Arrays.equals(word, words[i]))
                        return frequencies[i];
                }
                return 0;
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

    private final Text[] texts;

    /**
     * @return about how much memory the words take
     */
    public long bytes()
    {
        long bytes = 0;
        for (Text text : texts)
            bytes += text == null ? 0 : text.bytes();
        return bytes;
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
