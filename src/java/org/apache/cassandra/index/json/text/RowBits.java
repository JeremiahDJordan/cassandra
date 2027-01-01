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

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;

import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The rows of very frequent words as a bit for each row of the segment, beside their lists. A filter marks and tests rows with these in a fraction of the time that it takes to
 * decode the blocks of a list.
 * <p>
 * A word has them if it is in one of eight rows or more, so that they take a byte for a row of its list at most, which is about what an entry of a list takes.
 */
final class RowBits implements Closeable
{
    private static final int ROWS_FOR_ONE = Byte.SIZE;
    private static final int LONGS_OF_PAGE = (1 << 12) / Long.BYTES;

    static final class Writer
    {
        private final IndexOutput output;
        private final int fewest;
        private final long[] bits;
        /** Of the current word, as long as they are too few. */
        private final int[] rows;
        private int count;
        private final List<FrequentWord> words = new ArrayList<>();

        /**
         * @param rows of the output
         */
        Writer(IndexOutput output, int rows)
        {
            this.output = output;
            this.fewest = fewest(rows);
            this.rows = new int[fewest];
            this.bits = new long[rows + Long.SIZE - 1 >> 6];
        }

        void startWord()
        {
            count = 0;
        }

        /**
         * Called for each row of the word.
         */
        void addRow(int row)
        {
            if (count >= fewest)
            {
                bits[row >> 6] |= 1L << row;
                count++;
                return;
            }
            rows[count++] = row;
            if (count < fewest)
                return;
            Arrays.fill(bits, 0);
            for (int i = 0; i < count; i++)
                bits[rows[i] >> 6] |= 1L << rows[i];
        }

        /**
         * @param list where the list of the word starts
         */
        void endWord(long list, int path, byte[] word, int offset, int length) throws IOException
        {
            if (count < fewest)
                return;
            words.add(new FrequentWord(list, count, path, Arrays.copyOfRange(word, offset, offset + length)));
            for (long marks : bits)
                output.writeLong(marks);
        }

        void finish() throws IOException
        {
            // so that the file isn't empty
            output.writeByte((byte) 0);
        }

        /**
         * What {@link RowBits} has in memory.
         */
        void writeWords(IndexOutput meta) throws IOException
        {
            meta.writeVInt(words.size());
            for (FrequentWord word : words)
            {
                meta.writeVLong(word.list);
                meta.writeVInt(word.rows);
                meta.writeVInt(word.path);
                meta.writeVInt(word.word.length);
                meta.writeBytes(word.word, word.word.length);
            }
        }
    }

    static final class FrequentWord
    {
        /** Where the list of its rows starts, and how many there are. */
        private final long list;
        private final int rows;
        private final int path;
        private final byte[] word;

        private FrequentWord(long list, int rows, int path, byte[] word)
        {
            this.list = list;
            this.rows = rows;
            this.path = path;
            this.word = word;
        }
    }

    /**
     * @return whether a word in so many of the rows of a segment has bits
     */
    static boolean isFrequent(long documents, int rows)
    {
        return documents >= fewest(rows);
    }

    private static int fewest(int rows)
    {
        // a shorter list is beside its word
        return Math.max(TextWordsWriter.MAX_INLINE_ROWS + 1, (rows + ROWS_FOR_ONE - 1) / ROWS_FOR_ONE);
    }

    private final IndexInput input;
    private final TextFiles.Ahead ahead;
    private final int rows;
    /** In the order of their lists. */
    private final FrequentWord[] words;

    /**
     * @param meta at what {@link Writer#writeWords} has written
     */
    static FrequentWord[] readWords(IndexInput meta) throws IOException
    {
        int size = meta.readVInt();
        if (size < 0 || size > meta.length())
            throw new CorruptIndexException("Invalid number of words with bits " + size, meta);
        FrequentWord[] words = new FrequentWord[size];
        for (int i = 0; i < size; i++)
        {
            long list = meta.readVLong();
            int rows = meta.readVInt();
            int path = meta.readVInt();
            int length = meta.readVInt();
            if (length < 0 || length > meta.length() - meta.getFilePointer() || i > 0 && list <= words[i - 1].list)
                throw new CorruptIndexException("Invalid word with bits", meta);
            byte[] word = new byte[length];
            meta.readBytes(word, 0, length);
            words[i] = new FrequentWord(list, rows, path, word);
        }
        return words;
    }

    /**
     * @param words of {@link #readWords}
     * @param rows of the segment
     */
    RowBits(TextFiles files, FrequentWord[] words, int rows) throws IOException
    {
        this.rows = rows;
        this.words = words;
        this.ahead = files.openAhead(TextFiles.BITS);
        this.input = files.open(TextFiles.BITS);
    }

    private int longsOfWord()
    {
        return rows + Long.SIZE - 1 >> 6;
    }

    /**
     * @return the number of the word with the list, or -1 if it has no bits
     */
    int find(V10SectionB.Entry entry)
    {
        if (!entry.isExternal() || !isFrequent(entry.docFreq, rows))
            return -1;
        int low = 0;
        int high = words.length - 1;
        while (low <= high)
        {
            int middle = low + high >>> 1;
            if (words[middle].list == entry.blocksStart)
                return middle;
            if (words[middle].list < entry.blocksStart)
                low = middle + 1;
            else
                high = middle - 1;
        }
        return -1;
    }

    /**
     * @return for one thread
     */
    Reader reader()
    {
        return new Reader(input.clone());
    }

    /**
     * Compares the bits of all words with their lists.
     *
     * @param ofWords reads the lists
     * @param whole the file with the bits, read from its start to its end
     */
    void validate(TextWordsReader ofWords, IndexInput whole, SearchLimit stop) throws IOException
    {
        long[] bits = new long[LONGS_OF_PAGE];
        long[] marks = new long[LONGS_OF_PAGE];
        for (FrequentWord word : words)
        {
            V10SectionB.Entry entry = ofWords.find(word.path, word.word);
            if (entry == null || !entry.isExternal() || entry.blocksStart != word.list || entry.docFreq != word.rows)
                throw new CorruptIndexException("Bits of a word that has another list", whole);
            V10PostingList list = ofWords.openList(entry, false);
            int row = list.nextPosting();
            for (int first = 0; first < longsOfWord(); first += LONGS_OF_PAGE)
            {
                int longs = Math.min(LONGS_OF_PAGE, longsOfWord() - first);
                whole.readLongs(bits, 0, longs);
                Arrays.fill(marks, 0);
                int end = (int) Math.min(rows, (long) first + longs << 6);
                if (row < end)
                    row = list.markInto(row, end, marks, first << 6, null);
                if (!Arrays.equals(bits, 0, longs, marks, 0, longs))
                    throw new CorruptIndexException("Other bits than the list of a word has", whole);
                stop.spend(longs);
            }
        }
    }

    @Override
    public void close() throws IOException
    {
        input.close();
    }

    /**
     * Reads one word, and can be moved to another one.
     */
    final class Reader
    {
        private static final int PAGES_ASKED = 16;

        private final IndexInput in;
        private long start;
        private final long[] page = new long[LONGS_OF_PAGE];
        /** The first long of the page, -1 if none was read. */
        private int loaded;
        /** How many pages were read since {@link #takePagesRead}. */
        private int pagesRead;
        /** Whether a read had to wait. From then on pages that follow each other are asked for before they are read, which helps with mapped files. */
        private boolean isSlow;
        private int endOfAsked;

        private Reader(IndexInput in)
        {
            this.in = in;
        }

        /**
         * @param word of {@link #find}
         */
        Reader moveTo(int word, V10SectionB.Entry entry) throws IOException
        {
            if (words[word].rows != entry.docFreq)
                throw new CorruptIndexException("Bits for " + words[word].rows + " rows of a word with " + entry.docFreq, input);
            start = (long) word * longsOfWord() * Long.BYTES;
            loaded = -1;
            endOfAsked = 0;
            return this;
        }

        int takePagesRead()
        {
            int pages = pagesRead;
            pagesRead = 0;
            return pages;
        }

        /**
         * @param first of the longs of a page
         */
        private void load(int first) throws IOException
        {
            if (first == loaded)
                return;
            if (isSlow && first == loaded + LONGS_OF_PAGE && first >= endOfAsked)
            {
                endOfAsked = Math.min(longsOfWord(), first + PAGES_ASKED * LONGS_OF_PAGE);
                ahead.ask(start + (long) first * Long.BYTES, start + (long) endOfAsked * Long.BYTES);
            }
            long started = isSlow ? 0 : nanoTime();
            loaded = -1;
            in.seek(start + (long) first * Long.BYTES);
            in.readLongs(page, 0, Math.min(LONGS_OF_PAGE, longsOfWord() - first));
            loaded = first;
            pagesRead++;
            isSlow = isSlow || TextAhead.isSlow(started);
        }

        /**
         * @return the first row of the word from this one on, or {@link RowIterator#END}
         */
        int firstFrom(int row) throws IOException
        {
            if (row < 0 || row >= rows)
                return RowIterator.END;
            int place = row >> 6;
            load(place & -LONGS_OF_PAGE);
            long bits = page[place - loaded] & -1L << row;
            while (bits == 0)
            {
                if (++place == longsOfWord())
                    return RowIterator.END;
                if (place - loaded == LONGS_OF_PAGE)
                    load(place);
                bits = page[place - loaded];
            }
            return (place << 6) + Long.numberOfTrailingZeros(bits);
        }

        /**
         * Marks the rows from one to before the end.
         *
         * @param marks a bit for each row from the first one on
         */
        void mark(long[] marks, int first, int from, int end) throws IOException
        {
            int last = Math.min(end, rows);
            for (int row = from; row < last; )
            {
                load(row >> 6 & -LONGS_OF_PAGE);
                int next = (int) Math.min(last, (long) loaded + LONGS_OF_PAGE << 6);
                RowSet.addBits(page, row - (loaded << 6), marks, row - first, next - row);
                row = next;
            }
        }
    }
}
