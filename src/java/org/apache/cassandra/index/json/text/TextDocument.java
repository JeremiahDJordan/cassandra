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
import org.apache.cassandra.index.json.pattern.StringPattern;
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

        private final byte[] bytes;
        private final int[] offsets;
        private final int[] hashes;
        private final int[] frequencies;
        @Nullable
        private final WordPositions positions;
        private final byte encodedLength;
        /** The places of the words in the order of their bytes. */
        private volatile int[] sorted;
        private int looks;

        /**
         * @param bytes of the different words of the text in any order, at least one; the arrays are kept
         * @param offsets where each word begins, and where the last one ends
         * @param hashes as {@link MemoryText#hash} gives them for the path
         * @param positions {@code null} if the path keeps none
         * @param length without the words that share the place of another one
         */
        Text(byte[] bytes, int[] offsets, int[] hashes, int[] frequencies, @Nullable WordPositions positions, int length)
        {
            this.bytes = bytes;
            this.offsets = offsets;
            this.hashes = hashes;
            this.frequencies = frequencies;
            this.positions = positions;
            this.encodedLength = SmallFloat.intToByte4(length);
        }

        private int[] sorted()
        {
            int[] result = sorted;
            if (result == null)
            {
                result = IndirectSort.mergesort(0, size(), (a, b) -> Arrays.compareUnsigned(bytes, offsets[a], offsets[a + 1], bytes, offsets[b], offsets[b + 1]));
                sorted = result;
            }
            return result;
        }

        /**
         * @return the bytes of all words, each from its place in {@link #offsets} to the next one
         */
        byte[] bytes()
        {
            return bytes;
        }

        int[] offsets()
        {
            return offsets;
        }

        int[] hashes()
        {
            return hashes;
        }

        int[] frequencies()
        {
            return frequencies;
        }

        @Nullable
        WordPositions positions()
        {
            return positions;
        }

        /**
         * @param i the place of the word in {@link #hashes} and {@link #frequencies}
         */
        boolean matches(int i, StringPattern pattern)
        {
            return pattern.matches(bytes, offsets[i], offsets[i + 1]);
        }

        /**
         * @param i as in {@link #matches}
         */
        byte[] unsorted(int i)
        {
            return Arrays.copyOfRange(bytes, offsets[i], offsets[i + 1]);
        }

        private long memory()
        {
            return ObjectSizes.sizeOfArray(bytes) + ObjectSizes.sizeOfArray(offsets) + ObjectSizes.sizeOfArray(hashes) + ObjectSizes.sizeOfArray(frequencies) + (positions == null ? 0 : positions.memory());
        }

        /**
         * @return the number of different words
         */
        public int size()
        {
            return hashes.length;
        }

        /**
         * @param i the words are in the order of their unsigned bytes
         */
        public byte[] word(int i)
        {
            return unsorted(sorted()[i]);
        }

        public int frequency(int i)
        {
            return frequencies[sorted()[i]];
        }

        /**
         * @return how often the text has the word, or 0
         */
        public int frequency(byte[] word)
        {
            int i = find(word);
            return i < 0 ? 0 : frequencies[i];
        }

        int find(byte[] word)
        {
            if (sorted == null && looks++ < MAX_LOOKS)
            {
                for (int i = 0; i < hashes.length; i++)
                {
                    if (Arrays.equals(bytes, offsets[i], offsets[i + 1], word, 0, word.length))
                        return i;
                }
                return -1;
            }
            int[] order = sorted();
            int from = 0;
            int to = order.length;
            while (from < to)
            {
                int middle = from + to >>> 1;
                int i = order[middle];
                int compared = Arrays.compareUnsigned(bytes, offsets[i], offsets[i + 1], word, 0, word.length);
                if (compared == 0)
                    return i;
                if (compared < 0)
                    from = middle + 1;
                else
                    to = middle;
            }
            return -1;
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
            bytes += text == null ? 0 : text.memory();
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
