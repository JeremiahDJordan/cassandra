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
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.lucene.util.ByteBlockPool;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefHash;
import org.apache.lucene.util.Counter;

/**
 * The texts of rows, collected in memory to be written into a segment. After the first read no row can be added. Not
 * thread-safe.
 */
public final class TextBatch implements TextSource
{
    private final Path[] paths;
    private final Counter used = Counter.newCounter();
    private int rows;

    public TextBatch(TextPaths paths)
    {
        this.paths = new Path[paths.size()];
        for (int i = 0; i < this.paths.length; i++)
            this.paths[i] = new Path(used);
    }

    /**
     * @param row after those that were added before
     * @param document {@code null} for a row without a text
     */
    public void add(int row, @Nullable TextDocument document)
    {
        if (row < rows)
            throw new IllegalArgumentException("Row " + row + " is not after row " + (rows - 1));
        rows = row + 1;
        for (int i = 0; document != null && i < paths.length; i++)
        {
            TextDocument.Text text = document.text(i);
            if (text != null)
                paths[i].add(row, text);
        }
    }

    /**
     * @return about how much memory the texts take
     */
    public long usedBytes()
    {
        long bytes = used.get();
        for (Path path : paths)
            bytes += path.usedBytes();
        return bytes;
    }

    @Override
    public int rows()
    {
        return rows;
    }

    @Override
    public Lengths lengths(int path)
    {
        return paths[path].new PathLengths();
    }

    @Override
    public SourceWords words(int path)
    {
        paths[path].sort();
        return paths[path].new PathWords();
    }

    private static final class Path
    {
        private final BytesRefHash words;
        /** By entry, in the order of the rows: the number of the word, the row and the frequency. */
        private int[] wordOf = new int[64];
        private int[] rowOf = new int[64];
        private int[] frequencyOf = new int[64];
        /** By entry, {@code null} for a path without them. */
        private WordPositions[] positionsOf = new WordPositions[64];
        /** By entry the place of the word in its text. */
        private int[] placeOf = new int[64];
        private int entries;
        /** The rows with a text and its length. */
        private int[] textRows = new int[16];
        private byte[] lengths = new byte[16];
        private int texts;

        /** The numbers of the words in the order of the words, {@code null} before the first read. */
        @Nullable
        private int[] sortedWords;
        /** By number of a word: where its entries are in {@link #sortedEntries}, which has them by word and row. */
        private int[] starts;
        private int[] sortedEntries;

        private Path(Counter used)
        {
            words = new BytesRefHash(new ByteBlockPool(new ByteBlockPool.DirectTrackingAllocator(used)), BytesRefHash.DEFAULT_CAPACITY,
                                     new BytesRefHash.DirectBytesStartArray(BytesRefHash.DEFAULT_CAPACITY, used));
        }

        private void add(int row, TextDocument.Text text)
        {
            if (sortedWords != null)
                throw new IllegalStateException("The texts were read");
            if (texts == textRows.length)
            {
                textRows = Arrays.copyOf(textRows, 2 * texts);
                lengths = Arrays.copyOf(lengths, 2 * texts);
            }
            textRows[texts] = row;
            lengths[texts++] = text.encodedLength();

            if (entries + text.size() > wordOf.length)
            {
                int capacity = Math.max(2 * wordOf.length, entries + text.size());
                wordOf = Arrays.copyOf(wordOf, capacity);
                rowOf = Arrays.copyOf(rowOf, capacity);
                frequencyOf = Arrays.copyOf(frequencyOf, capacity);
                positionsOf = Arrays.copyOf(positionsOf, capacity);
                placeOf = Arrays.copyOf(placeOf, capacity);
            }
            for (int i = 0; i < text.size(); i++)
            {
                int word = words.add(new BytesRef(text.unsorted(i)));
                wordOf[entries] = word < 0 ? -1 - word : word;
                rowOf[entries] = row;
                positionsOf[entries] = text.positions();
                placeOf[entries] = i;
                frequencyOf[entries++] = text.frequencies()[i];
            }
        }

        private long usedBytes()
        {
            return 3L * Integer.BYTES * wordOf.length + (long) (Integer.BYTES + 1) * textRows.length;
        }

        private void sort()
        {
            if (sortedWords != null)
                return;
            int size = words.size();
            starts = new int[size + 1];
            for (int i = 0; i < entries; i++)
                starts[wordOf[i] + 1]++;
            for (int word = 0; word < size; word++)
                starts[word + 1] += starts[word];
            sortedEntries = new int[entries];
            int[] next = starts.clone();
            for (int i = 0; i < entries; i++)
                sortedEntries[next[wordOf[i]]++] = i;
            sortedWords = Arrays.copyOf(words.sort(), size);
        }

        private final class PathLengths implements Lengths
        {
            private int current = -1;

            @Override
            public int next()
            {
                current++;
                return current < texts ? textRows[current] : END;
            }

            @Override
            public int advance(int row)
            {
                current = firstFrom(row, current + 1, texts, null);
                return current < texts ? textRows[current] : END;
            }

            @Override
            public byte length()
            {
                return lengths[current];
            }
        }

        /**
         * @param order of the entries, or {@code null} to look in the rows with a text
         * @return the first place from the given one on that isn't before the row, or the end
         */
        private int firstFrom(int row, int from, int end, @Nullable int[] order)
        {
            int low = from;
            int high = end;
            while (low < high)
            {
                int middle = (low + high) >>> 1;
                if ((order == null ? textRows[middle] : rowOf[order[middle]]) < row)
                    low = middle + 1;
                else
                    high = middle;
            }
            return low;
        }

        private final class PathWords implements SourceWords
        {
            private final BytesRef word = new BytesRef();
            private int current = -1;

            @Override
            public BytesRef next()
            {
                current++;
                return current < sortedWords.length ? words.get(sortedWords[current], word) : null;
            }

            @Override
            public WordRows rows()
            {
                int end = starts[sortedWords[current] + 1];
                return new WordRows()
                {
                    private int entry = starts[sortedWords[current]] - 1;

                    @Override
                    public int next()
                    {
                        entry++;
                        return entry < end ? rowOf[sortedEntries[entry]] : END;
                    }

                    @Override
                    public int advance(int row)
                    {
                        entry = firstFrom(row, entry + 1, end, sortedEntries);
                        return entry < end ? rowOf[sortedEntries[entry]] : END;
                    }

                    @Override
                    public int frequency()
                    {
                        return frequencyOf[sortedEntries[entry]];
                    }

                    @Override
                    public void writePositions(DataOutputBuffer out) throws IOException
                    {
                        int number = sortedEntries[entry];
                        WordPositions positions = positionsOf[number];
                        int start = positions.offsets[placeOf[number]];
                        out.write(positions.bytes, start, positions.offsets[placeOf[number] + 1] - start);
                    }
                };
            }
        }
    }
}
