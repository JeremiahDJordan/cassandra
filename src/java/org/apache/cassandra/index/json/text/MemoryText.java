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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.function.IntBinaryOperator;
import java.util.function.IntConsumer;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.MSBRadixSorter;
import org.apache.lucene.util.StringHelper;

/**
 * The words of the analyzed paths of the documents in memory, each with its rows and how often they have it. Rows are numbered as they come, and
 * found when {@link #add} has returned. A reader takes no lock, and sees the rows of the moment when it began.
 */
public final class MemoryText implements TextSource, RowText
{
    private static final int END = RowIterator.END;

    // What is known of a word, a record of ints. All but the count and the end of the rows are written before a reader knows the word.
    private static final int WORD = 0;
    private static final int ROW_COUNT = 1;
    private static final int FIRST_ROW = 2;
    private static final int FIRST_FREQUENCY = 3;
    /** The address of the first slice, with the rows after the first one. */
    private static final int ROWS = 4;
    /** Where the next row goes, or 0 if there is only one. Written after what is before it. */
    private static final int END_OF_ROWS = 5;
    /** The end of the last slice. */
    private static final int LIMIT = 6;
    private static final int LAST_ROW = 7;
    private static final int RECORD_SHIFT = 3;

    /** With more parts a frequent word is in more of them, and a write takes more CPU, with hardly more writes per second. */
    private static final int CORES_FOR_A_PART = 4;
    /** Of all memtables on the heap, for each part. The addresses in a part end at 2 GiB. */
    private static final int MAX_MEBIBYTES_OF_PART = 1024;

    private static final int NOT_FOUND = -1;
    /** Of a place in the table. The bits above it are the first ones of the hash, so that most other words needn't be compared. */
    private static final int NUMBER_BITS = 28;
    private static final int NUMBER_MASK = (1 << NUMBER_BITS) - 1;
    private static final int MAX_PATHS = 256;
    private static final int PAGE_SHIFT = 12;
    private static final int PAGE_MASK = (1 << PAGE_SHIFT) - 1;
    private static final int BLOCK_SHIFT = 16;
    private static final int BLOCK_SIZE = 1 << BLOCK_SHIFT;
    private static final int BLOCK_MASK = BLOCK_SIZE - 1;
    /** Of the first page of each kind, which are replaced by one twice as long until it is a whole one, as most tables are small. */
    private static final int FIRST_PAGE = 256;
    /** The first blocks have less memory than addresses, each twice as much as the one before. */
    private static final int FIRST_BLOCK = 1024;
    private static final int SHORT_BLOCKS = BLOCK_SHIFT - Integer.numberOfTrailingZeros(FIRST_BLOCK);

    /** A slice has the address of the next one at its end, and is twice as long as the one before up to a limit. Its first row isn't a difference. */
    private static final int FIRST_SLICE = 16;
    private static final int LONGEST_SLICE = 2048;
    /** With positions, of a path whose entries have them. The longest entry has space there. */
    private static final int FIRST_SLICE_WITH_POSITIONS = 32;
    /** Longer ones are in a list of their own. A word that a text has many times would have few rows in a slice, and a search couldn't pass over them. */
    private static final int MAX_POSITION_BYTES = 16;
    /** Of the only position of a word that is in its entry. */
    private static final int MAX_BYTES_OF_ONE = 3;
    /** Of a word beside its bytes, the length and the path. */
    private static final int WORD_OVERHEAD = 3;
    /** Of a search that passes over a slice after a look at the first row of the next one. */
    private static final int STEPS_OF_SLICE = 10;
    /** Of a row and its frequency. */
    private static final int MAX_ENTRY_BYTES = 10;
    private static final byte[] EMPTY = new byte[0];

    private static final VarHandle INTS = MethodHandles.arrayElementVarHandle(int[].class);

    private final long maxBytes;
    private final int maxWordBytes;
    private final PathLengths[] lengths;
    /** By path, whether the rows of a word have its positions in their texts. Those of its first row are beside the word. */
    private final boolean[] havePositions;
    /** Of the words, 1 more than its number and some bits of its hash, by the hash of its path and bytes. At most half of the places are used. */
    private volatile int[][] table = { new int[FIRST_PAGE] };
    private volatile int[][] records = new int[4][];
    private volatile byte[][] blocks = new byte[4][];
    /** The address after the last byte that is used. The first ones aren't, so that no address is 0. */
    private int used = 1;
    private long blockBytes = FIRST_BLOCK;
    private int words;
    /** The words of all rows that are visible. */
    private volatile int visibleWords;
    /** Written last. */
    private volatile int rows;
    /** The number of the next row. Later than {@link #rows} only while a row is added, or after one that couldn't be. */
    private int nextRow;
    private volatile long usedBytes;
    /** The numbers of the first words in runs that are sorted by the bytes of the words. A run is at least twice as long as the next one. */
    private volatile int[][] sorted = new int[0][];

    public MemoryText(TextPaths paths)
    {
        this(paths, Integer.MAX_VALUE);
    }

    /**
     * @param maxBytes of the words and their rows, whose addresses are ints
     */
    @VisibleForTesting
    MemoryText(TextPaths paths, int maxBytes)
    {
        this(paths.size(), TextPaths.MAX_WORD_BYTES, true, maxBytes);
        for (int i = 0; i < havePositions.length; i++)
            havePositions[i] = paths.hasPositions(i);
    }

    /**
     * @param shards of the memtable
     * @return how many instances share the shards
     */
    public static int partCount(int shards)
    {
        int byCores = FBUtilities.getAvailableProcessors() / CORES_FOR_A_PART;
        long needed = (DatabaseDescriptor.getMemtableHeapSpaceInMiB() + MAX_MEBIBYTES_OF_PART - 1) / MAX_MEBIBYTES_OF_PART;
        return (int) Math.min(shards, Math.max(1, Math.max(needed, byCores)));
    }

    /**
     * Creates a single-path instance without quantized document lengths, for callers that track exact lengths externally.
     *
     * @param maxWordBytes maximum length in bytes of a single stored word
     */
    public static MemoryText forSinglePath(int maxWordBytes)
    {
        return new MemoryText(1, maxWordBytes, false, Integer.MAX_VALUE);
    }

    private MemoryText(int pathCount, int maxWordBytes, boolean trackLengths, int maxBytes)
    {
        this.maxBytes = maxBytes;
        this.maxWordBytes = maxWordBytes;
        if (pathCount > MAX_PATHS)
            throw new IllegalArgumentException("More than " + MAX_PATHS + " analyzed paths");
        if (maxWordBytes < 0 || maxWordBytes + WORD_OVERHEAD + LONGEST_SLICE > BLOCK_SIZE)
            throw new IllegalArgumentException("Unsupported maxWordBytes: " + maxWordBytes);
        blocks[0] = new byte[FIRST_BLOCK];
        havePositions = new boolean[pathCount];
        lengths = trackLengths ? new PathLengths[pathCount] : new PathLengths[0];
        for (int i = 0; i < lengths.length; i++)
            lengths[i] = new PathLengths();
        usedBytes = countBytes();
    }

    /**
     * The lengths of the texts at one path by row, 0 for a row without one.
     */
    private static final class PathLengths
    {
        private volatile byte[][] pages = new byte[4][];
        private int pageBytes;
        private volatile int rows;
        private volatile long sum;

        private void set(int row, TextDocument.Text text)
        {
            byte[][] current = pages;
            int index = row >>> PAGE_SHIFT;
            if (index >= current.length)
                current = Arrays.copyOf(current, Math.max(index + 1, 2 * current.length));
            byte[] page = current[index];
            int place = row & PAGE_MASK;
            if (page == null || place >= page.length)
            {
                int length = pageLength(index, place);
                pageBytes += length - (page == null ? 0 : page.length);
                // readers have to see the copy with all that is in it, so it doesn't go into the array that they have
                if (page != null)
                    current = current.clone();
                current[index] = page = page == null ? new byte[length] : Arrays.copyOf(page, length);
            }
            page[place] = text.encodedLength();
            pages = current;
            rows++;
            sum += text.length();
        }

        private byte get(int row)
        {
            byte[][] current = pages;
            int index = row >>> PAGE_SHIFT;
            byte[] page = index >= current.length ? null : current[index];
            return page == null || (row & PAGE_MASK) >= page.length ? 0 : page[row & PAGE_MASK];
        }
    }

    /**
     * @param last the last place that the page has to have
     */
    private static int pageLength(int index, int last)
    {
        return index > 0 ? 1 << PAGE_SHIFT : Math.max(FIRST_PAGE, 2 * Integer.highestOneBit(last));
    }

    /**
     * @return the number of places of a table
     */
    private static int size(int[][] places)
    {
        return places.length == 1 ? places[0].length : places.length << PAGE_SHIFT;
    }

    // Writes

    /**
     * @param document {@code null} for a row without a text
     * @return the number of the row, one more than that of the row before
     * @throws IllegalStateException if there may be no space for it. Nothing of it is added then. After any other failure some words can have the row, and the caller has to
     * leave it out
     */
    public int add(@Nullable TextDocument document)
    {
        return add(document, row -> {});
    }

    /**
     * @param beforeVisible gets the number of the row before anything of it is added. One row at a time, in their order
     */
    public int add(@Nullable TextDocument document, IntConsumer beforeVisible)
    {
        if (document == null)
            return addLocked(0, 0, beforeVisible, null);
        int[][] numbers = new int[lengths.length][];
        int wordCount = 0;
        long bytes = 0;
        // before the table, as in rowsOf
        int visible = visibleWords;
        int[][] places = table;
        for (int path = 0; path < lengths.length; path++)
        {
            TextDocument.Text text = document.text(path);
            if (text == null)
                continue;
            numbers[path] = new int[text.size()];
            lookUp(places, visible, path, text.bytes(), text.offsets(), text.hashes(), text.size(), numbers[path]);
            wordCount += text.size();
            bytes += text.bytes().length;
            if (havePositions[path])
                bytes += spaceOf(text.positions(), text.size());
        }
        return addLocked(wordCount, bytes, beforeVisible, row -> {
            for (int path = 0; path < lengths.length; path++)
            {
                TextDocument.Text text = document.text(path);
                if (text == null)
                    continue;
                addWords(numbers[path], text.size(), path, text.bytes(), text.offsets(), text.hashes(), text.frequencies(), text.positions(), row);
                lengths[path].set(row, text);
            }
        });
    }

    /**
     * @param ofRow collected for path 0, {@code null} for a row without a word
     * @param beforeVisible as in {@link #add(TextDocument, IntConsumer)}
     */
    public int addSinglePath(@Nullable WordCollector ofRow, IntConsumer beforeVisible)
    {
        int count = ofRow == null ? 0 : ofRow.size();
        if (count == 0)
            return addLocked(0, 0, beforeVisible, null);
        int visible = visibleWords;
        lookUp(table, visible, 0, ofRow.bytes, ofRow.offsets, ofRow.hashes, count, ofRow.numbers);
        return addLocked(count, ofRow.offsets[count], beforeVisible, row -> addWords(ofRow.numbers, count, 0, ofRow.bytes, ofRow.offsets, ofRow.hashes, ofRow.frequencies, null, row));
    }

    /**
     * @param numbers gets the number of each word, or {@link #NOT_FOUND}
     */
    private void lookUp(int[][] places, int known, int path, byte[] bytes, int[] offsets, int[] hashes, int count, int[] numbers)
    {
        int[] addresses = lookUp(places, known, hashes, count, numbers);
        byte[][] blocksOfKnown = blocks;
        for (int i = 0; i < count; i++)
        {
            int length = offsets[i + 1] - offsets[i];
            if (numbers[i] != NOT_FOUND && (addresses[i] == 0 || !isAt(blocksOfKnown, addresses[i], path, bytes, offsets[i], length)))
                numbers[i] = find(places, known, hashes[i], path, bytes, offsets[i], length);
        }
    }

    private void addWords(int[] numbers, int count, int path, byte[] bytes, int[] offsets, int[] hashes, int[] frequencies, @Nullable WordPositions positions, int row)
    {
        for (int i = 0; i < count; i++)
        {
            int number = numbers[i];
            int length = offsets[i + 1] - offsets[i];
            // another row can have added it since then
            if (number == NOT_FOUND)
                number = find(table, words, hashes[i], path, bytes, offsets[i], length);
            if (number != NOT_FOUND)
                addRow(number, row, frequencies[i], positions, i);
            else
                addWord(hashes[i], path, bytes, offsets[i], length, row, frequencies[i], positions, i);
        }
    }

    /**
     * @return at most how many bytes the positions of a text take, besides the free end of a slice. A list has twice its bytes at most, and others have up to two more
     */
    private static long spaceOf(WordPositions positions, int words)
    {
        return 2L * positions.bytes.length + (2L + FIRST_SLICE_WITH_POSITIONS - FIRST_SLICE) * words;
    }

    /**
     * @param bytes of the words, as if all of them were new
     */
    private synchronized int addLocked(long wordCount,
                                       long bytes,
                                       IntConsumer beforeVisible,
                                       @Nullable IntConsumer writeWords)
    {
        if (writeWords != null)
            checkSpace(wordCount, bytes);
        int row = nextRow;
        beforeVisible.accept(row);
        // some words can have it when the rest fails, so no other row gets it
        nextRow = row + 1;
        if (writeWords != null)
        {
            try
            {
                writeWords.accept(row);
            }
            finally
            {
                // also of a document that couldn't be added
                usedBytes = countBytes();
            }
            visibleWords = words;
        }
        rows = row + 1;
        return row;
    }

    /**
     * @param bytes of the words, as if all of them were new
     */
    private void checkSpace(long wordCount, long bytes)
    {
        // a word gets one slice at most, which is twice as long as its last one, or the first
        long slices = Math.min(LONGEST_SLICE * wordCount, FIRST_SLICE * wordCount + 2L * used);
        // the end of a block stays free when something doesn't fit into it
        int maxEntry = Math.max(LONGEST_SLICE, maxWordBytes + WORD_OVERHEAD);
        long newBlocks = (bytes + WORD_OVERHEAD * wordCount + slices) / (BLOCK_SIZE - maxEntry) + 2 + SHORT_BLOCKS;
        if (used + newBlocks * BLOCK_SIZE > maxBytes || words + wordCount >= NUMBER_MASK)
            throw new IllegalStateException("No space for " + wordCount + " more words in a memtable index, which has " + used + " bytes of them");
    }

    private void addWord(int hash, int path, byte[] bytes, int wordOffset, int wordLength, int row, int frequency, @Nullable WordPositions positions, int place)
    {
        int number = words;
        // before the word is there, so that the table never fills up if there is no memory
        if (2 * (number + 1) >= size(table))
            growTable();
        int[] record = recordForWrite(number);
        int offset = offset(number);
        record[offset + WORD] = store(path, bytes, wordOffset, wordLength, frequency, positions, place);
        record[offset + ROW_COUNT] = 1;
        record[offset + FIRST_ROW] = row;
        record[offset + FIRST_FREQUENCY] = frequency;
        record[offset + LAST_ROW] = row;
        words = number + 1;
        insert(table, hash, number);
    }

    private static void insert(int[][] places, int hash, int number)
    {
        int mask = size(places) - 1;
        int place = hash & mask;
        while (places[place >>> PAGE_SHIFT][place & PAGE_MASK] != 0)
            place = place + 1 & mask;
        places[place >>> PAGE_SHIFT][place & PAGE_MASK] = hash >>> NUMBER_BITS << NUMBER_BITS | number + 1;
    }

    /**
     * @param positions of the text of the row, {@code null} if the path has none
     * @param place of the word in the text
     */
    private void addRow(int number, int row, int frequency, @Nullable WordPositions positions, int place)
    {
        int[] record = records[number >>> PAGE_SHIFT - RECORD_SHIFT];
        int offset = offset(number);
        int end = record[offset + END_OF_ROWS];
        int limit = record[offset + LIMIT];
        int difference = row - record[offset + LAST_ROW];
        int ofPositions = positions == null ? 0 : positionSpace(positions, place, frequency);
        // an entry with positions has one more bit, and can have a frequency of 1
        int inEntry = positions == null ? difference : 2 * difference;
        if (end == 0 || limit - end < MAX_ENTRY_BYTES + ofPositions && limit - end < entryBytes(inEntry, frequency) + ofPositions)
        {
            // the address of the next slice is written over its length. Only read here, as it is rarely in the cache
            int length = end == 0 ? firstSlice(positions != null) : Math.min(LONGEST_SLICE, 2 * readInt(limit));
            int slice = allocate(length);
            int next = slice + length - Integer.BYTES;
            writeInt(next, length);
            record[offset + LIMIT] = next;
            int endOfRow = positions == null ? writeEntry(slice, row + 1, frequency) : writeEntry(slice, row + 1, frequency, positions, place);
            if (end == 0)
                record[offset + ROWS] = slice;
            else
                writeInt(limit, slice);
            end = endOfRow;
        }
        else
            end = positions == null ? writeEntry(end, difference, frequency) : writeEntry(end, difference, frequency, positions, place);
        record[offset + LAST_ROW] = row;
        record[offset + ROW_COUNT]++;
        INTS.setRelease(record, offset + END_OF_ROWS, end);
    }

    private static int firstSlice(boolean hasPositions)
    {
        return hasPositions ? FIRST_SLICE_WITH_POSITIONS : FIRST_SLICE;
    }

    /**
     * The lowest two bits are the number of the bytes of an only position, or 0 for a word that has several or a long one. The frequency is after that then.
     */
    private int writeEntry(int address, int difference, int frequency, WordPositions positions, int place)
    {
        int count = positions.offsets[place + 1] - positions.offsets[place];
        byte[] block = blocks[address >>> BLOCK_SHIFT];
        int start = address & BLOCK_MASK;
        if (frequency > 1 || count > MAX_BYTES_OF_ONE)
        {
            int to = writeVInt(block, writeVInt(block, start, difference << 2), frequency);
            return writePositions(address + to - start, positions, place, frequency);
        }
        int to = writeVInt(block, start, difference << 2 | count);
        for (int from = positions.offsets[place]; from < positions.offsets[place + 1]; from++)
            block[to++] = positions.bytes[from];
        return address + to - start;
    }

    /**
     * @return how many bytes the positions take beside the rest of an entry, at most
     */
    private static int positionSpace(WordPositions positions, int place, int frequency)
    {
        int count = positions.offsets[place + 1] - positions.offsets[place];
        return 1 + (count > MAX_POSITION_BYTES ? Integer.BYTES : frequency == 1 && count > MAX_BYTES_OF_ONE ? 1 + count : count);
    }

    /**
     * Writes the only position of a word, or the number of bytes of several and then these. If they are too many, writes 0 and the address of a list of them.
     *
     * @return the address after it
     */
    private int writePositions(int address, WordPositions positions, int place, int frequency)
    {
        int from = positions.offsets[place];
        int count = positions.offsets[place + 1] - from;
        if (count > MAX_POSITION_BYTES)
        {
            int list = writeList(positions.bytes, from, count);
            blocks[address >>> BLOCK_SHIFT][address & BLOCK_MASK] = 0;
            writeInt(address + 1, list);
            return address + 1 + Integer.BYTES;
        }
        byte[] block = blocks[address >>> BLOCK_SHIFT];
        int start = address & BLOCK_MASK;
        int to = start;
        if (frequency > 1)
            block[to++] = (byte) count;
        for (int i = 0; i < count; i++)
            block[to++] = positions.bytes[from + i];
        return address + to - start;
    }

    /**
     * @return the address of the number of the bytes, which are after it in pieces, each with the address of the next one at its end
     */
    private int writeList(byte[] bytes, int from, int count)
    {
        int first = allocate(2 * Integer.BYTES);
        writeInt(first, count);
        int link = first + Integer.BYTES;
        while (count > 0)
        {
            int length = Math.min(count, LONGEST_SLICE - Integer.BYTES);
            int piece = allocate(length + Integer.BYTES);
            System.arraycopy(bytes, from, blocks[piece >>> BLOCK_SHIFT], piece & BLOCK_MASK, length);
            writeInt(link, piece);
            link = piece + length;
            from += length;
            count -= length;
        }
        return first;
    }

    private static int offset(int number)
    {
        return number << RECORD_SHIFT & PAGE_MASK;
    }

    private int[] recordForWrite(int number)
    {
        int[][] current = records;
        int index = number >>> PAGE_SHIFT - RECORD_SHIFT;
        int last = offset(number) + (1 << RECORD_SHIFT) - 1;
        if (index == current.length)
            current = Arrays.copyOf(current, 2 * index);
        int[] page = current[index];
        if (page == null || last >= page.length)
        {
            int length = pageLength(index, last);
            // as in PathLengths; who still reads the page before has a view of rows that are all in it
            if (page != null)
                current = current.clone();
            current[index] = page = page == null ? new int[length] : Arrays.copyOf(page, length);
            records = current;
        }
        return page;
    }

    public static int hash(int path, byte[] bytes, int from, int length)
    {
        return StringHelper.murmurhash3_x86_32(bytes, from, length, path);
    }

    private void growTable()
    {
        int size = 2 * size(table);
        int[][] larger = size <= 1 << PAGE_SHIFT ? new int[1][size] : new int[size >>> PAGE_SHIFT][1 << PAGE_SHIFT];
        for (int number = 0; number < words; number++)
        {
            int address = record(number)[offset(number) + WORD];
            byte[] block = blocks[address >>> BLOCK_SHIFT];
            int start = address & BLOCK_MASK;
            insert(larger, hash(block[start + 2] & 0xFF, block, start + 3, length(block, start) - 1), number);
        }
        table = larger;
    }

    private int allocate(int length)
    {
        if ((used & BLOCK_MASK) == 0 || (used & BLOCK_MASK) + length > blocks[used >>> BLOCK_SHIFT].length)
        {
            int index = used + BLOCK_MASK >>> BLOCK_SHIFT;
            byte[][] current = blocks;
            if (index == current.length)
                current = Arrays.copyOf(current, 2 * index);
            current[index] = new byte[index < SHORT_BLOCKS ? Math.max(FIRST_BLOCK << index, length) : BLOCK_SIZE];
            blockBytes += current[index].length;
            blocks = current;
            used = index << BLOCK_SHIFT;
        }
        int address = used;
        used = Math.addExact(used, length);
        return address;
    }

    /**
     * @return the address of the length of the path and the word, which are after it
     */
    private int store(int path, byte[] bytes, int offset, int wordLength, int frequency, @Nullable WordPositions positions, int place)
    {
        int length = wordLength + 1;
        int space = positions == null ? 0 : positionSpace(positions, place, frequency);
        int address = allocate(length + 2 + space);
        byte[] block = blocks[address >>> BLOCK_SHIFT];
        int start = address & BLOCK_MASK;
        block[start] = (byte) (length >>> 8);
        block[start + 1] = (byte) length;
        block[start + 2] = (byte) path;
        System.arraycopy(bytes, offset, block, start + 3, wordLength);
        if (positions != null)
            writePositions(address + 2 + length, positions, place, frequency);
        return address;
    }

    private void writeInt(int address, int value)
    {
        byte[] block = blocks[address >>> BLOCK_SHIFT];
        int place = address & BLOCK_MASK;
        block[place] = (byte) (value >>> 24);
        block[place + 1] = (byte) (value >>> 16);
        block[place + 2] = (byte) (value >>> 8);
        block[place + 3] = (byte) value;
    }

    /**
     * @param difference to the row before, or 1 more than the row; never 0, as a byte of 0 ends a slice that isn't full
     */
    private int writeEntry(int address, int difference, int frequency)
    {
        byte[] block = blocks[address >>> BLOCK_SHIFT];
        int start = address & BLOCK_MASK;
        int place = writeVInt(block, start, difference << 1 | (frequency == 1 ? 1 : 0));
        if (frequency != 1)
            place = writeVInt(block, place, frequency);
        return address + place - start;
    }

    private static int writeVInt(byte[] block, int place, int value)
    {
        while ((value & ~0x7F) != 0)
        {
            block[place++] = (byte) (value | 0x80);
            value >>>= 7;
        }
        block[place++] = (byte) value;
        return place;
    }

    private static int entryBytes(int difference, int frequency)
    {
        return vIntBytes(difference << 1) + (frequency == 1 ? 0 : vIntBytes(frequency));
    }

    private static int vIntBytes(int value)
    {
        return (38 - Integer.numberOfLeadingZeros(value | 1)) / 7;
    }

    // Reads

    private int[] record(int number)
    {
        return records[number >>> PAGE_SHIFT - RECORD_SHIFT];
    }

    private static int length(byte[] block, int start)
    {
        return (block[start] & 0xFF) << 8 | block[start + 1] & 0xFF;
    }

    /**
     * Looks at the first place of the table where each word of a text can be, where nearly all of them are. The caller compares their bytes after that. One loop for each
     * kind of memory lets the processor wait for several words at the same time.
     *
     * @param numbers gets the number of the word that is there, or {@link #NOT_FOUND}, or {@link Integer#MAX_VALUE} for a word that has to be looked for with {@link #find}
     * @return the addresses of these words, 0 for a word that has to be looked for with {@link #find}
     */
    private int[] lookUp(int[][] places, int known, int[] hashes, int count, int[] numbers)
    {
        int mask = size(places) - 1;
        for (int i = 0; i < count; i++)
        {
            int place = hashes[i] & mask;
            int entry = places[place >>> PAGE_SHIFT][place & PAGE_MASK];
            // the number of another word is as good as one that isn't known yet
            numbers[i] = entry == 0 ? NOT_FOUND : entry >>> NUMBER_BITS == hashes[i] >>> NUMBER_BITS ? (entry & NUMBER_MASK) - 1 : Integer.MAX_VALUE;
        }
        // 0 for a word that has to be looked for at the next places
        int[] addresses = new int[count];
        int[][] recordsOfKnown = records;
        for (int i = 0; i < count; i++)
        {
            int number = numbers[i];
            if (number != NOT_FOUND && number < known)
                addresses[i] = recordsOfKnown[number >>> PAGE_SHIFT - RECORD_SHIFT][offset(number) + WORD];
        }
        return addresses;
    }

    private boolean isWord(int number, int path, byte[] bytes, int offset, int wordLength)
    {
        return isAt(blocks, record(number)[offset(number) + WORD], path, bytes, offset, wordLength);
    }

    private static boolean isAt(byte[][] blocks, int address, int path, byte[] bytes, int offset, int wordLength)
    {
        byte[] block = blocks[address >>> BLOCK_SHIFT];
        int start = address & BLOCK_MASK;
        int length = length(block, start);
        return length == wordLength + 1 && (block[start + 2] & 0xFF) == path && Arrays.equals(block, start + 3, start + 2 + length, bytes, offset, offset + wordLength);
    }

    /**
     * @param places the table, which can have the numbers of later words, too
     * @param known the number of words that are complete for the caller
     * @return the number of the word, or {@link #NOT_FOUND}
     */
    private int find(int[][] places, int known, int hash, int path, byte[] bytes, int offset, int wordLength)
    {
        int mask = size(places) - 1;
        int place = hash & mask;
        int entry;
        while ((entry = places[place >>> PAGE_SHIFT][place & PAGE_MASK]) != 0)
        {
            int found = entry & NUMBER_MASK;
            if (entry >>> NUMBER_BITS == hash >>> NUMBER_BITS && found <= known && isWord(found - 1, path, bytes, offset, wordLength))
                return found - 1;
            place = place + 1 & mask;
        }
        return NOT_FOUND;
    }

    private int readInt(int address)
    {
        byte[] block = blocks[address >>> BLOCK_SHIFT];
        int place = address & BLOCK_MASK;
        return (block[place] & 0xFF) << 24 | (block[place + 1] & 0xFF) << 16 | (block[place + 2] & 0xFF) << 8 | block[place + 3] & 0xFF;
    }

    @Override
    public int rows()
    {
        return rows;
    }

    /**
     * @return the memory that is in use, without a look at all of it
     */
    public long usedBytes()
    {
        return usedBytes;
    }

    /**
     * Doesn't wait for a document that is being added.
     *
     * @return whether there is so little space for more words that a new memtable should take them
     */
    public boolean isNearlyFull()
    {
        return used > maxBytes / 4 * 3 || words > NUMBER_MASK / 4 * 3;
    }

    private long countBytes()
    {
        int[][] pages = records;
        int recordPages = words + (1 << PAGE_SHIFT - RECORD_SHIFT) - 1 >>> PAGE_SHIFT - RECORD_SHIFT;
        long ints = size(table) + (recordPages == 1 ? pages[0].length : (long) recordPages << PAGE_SHIFT);
        long bytes = blockBytes + (ints + words) * Integer.BYTES;
        for (PathLengths ofPath : lengths)
            bytes += ofPath.pageBytes;
        return bytes;
    }

    /**
     * @return the length of the text of a row that has a word at the path
     */
    byte encodedLength(int path, int row)
    {
        return lengths[path].get(row);
    }

    /**
     * @param rows the number of rows that the reader sees
     * @return the rows with the word, or {@code null} if there are none
     */
    @Nullable
    public Rows rowsOf(int path, byte[] bytes, int rows)
    {
        if (bytes.length > maxWordBytes)
            return null;
        // before the table, which has the words of later rows, too
        int visible = visibleWords;
        int number = find(table, visible, hash(path, bytes, 0, bytes.length), path, bytes, 0, bytes.length);
        return number == NOT_FOUND ? null : new Rows(number, rows, havePositions[path]);
    }

    /**
     * @param order compares two rows by their keys, for those with the same score
     */
    public RankedSegment ranked(RankedText ranked, IntBinaryOperator order)
    {
        return new MemoryRanking(this, ranked, order);
    }

    /**
     * @return the rows that match, each once
     */
    public RowIterator rows(TextQuery query, SearchLimit work) throws IOException
    {
        return query.isAnyWord() ? new RowsWithText(query, this, rows, work) : new MemoryMatches(this, query, work);
    }

    @Override
    public long documents(int path)
    {
        return lengths[path].rows;
    }

    @Override
    public long length(int path)
    {
        return lengths[path].sum;
    }

    /**
     * @return about how many rows match, from the counts of the words
     */
    public long expectedRows(TextQuery query, SearchLimit work) throws IOException
    {
        return query.isAnyWord() ? rows : query.expectedRows(this, wordCounts(), rows, work);
    }

    @Override
    public long documents(int path, byte[] word)
    {
        Rows found = rowsOf(path, word, rows);
        return found == null ? 0 : found.expectedRows();
    }

    @Override
    public RowIterator rowsWith(int path, byte[] word)
    {
        Rows found = rowsOf(path, word, rows);
        return found == null ? TextSearch.NO_ROWS : found;
    }

    @Override
    public RowIterator rowsWithText(int path)
    {
        return lengths(path);
    }

    @Override
    public RowLengths lengthsOf(int path)
    {
        PathLengths ofPath = lengths[path];
        return row -> TextDocument.decodedLength(ofPath.get(row));
    }

    /**
     * Gives a word of a search those that begin with what was typed, with their rows.
     *
     * @param rows that the search sees
     */
    void addStartedWords(RankedText ranked, int rows, float needed, MemoryWord word, SearchLimit work) throws IOException
    {
        LimitedWords.Steps steps = LimitedWords.Steps.ofStartedWords(work);
        ranked.visitStarts((path, start, weights) -> {
            WordsOfPath words = new WordsOfPath(path, rows);
            words.seek(ByteBuffer.wrap(start));
            int typed = RankedText.characters(ByteBuffer.wrap(start));
            for (BytesRef current = words.next(); current != null; current = words.next())
            {
                int longer = RankedText.charactersAfter(start, current.bytes, current.offset, current.offset + current.length, TextPaths.MAX_WORD_BYTES);
                if (longer < 0)
                    break;
                steps.addMatch(SearchSteps.MATCH);
                float weight = (float) weights.applyAsDouble(longer == 0 ? 0 : typed + longer);
                if (weight + TextSearch.ROUNDING >= needed)
                    word.add(path, words.rows(), weight);
            }
        });
        steps.spend();
        steps.checkIsNotStopped();
    }

    @Override
    public RowWords wordList(int path)
    {
        return wordList(new WordsOfPath(path));
    }

    /**
     * @param rows that the search sees
     */
    RowWords wordList(int path, int rows)
    {
        return wordList(new WordsOfPath(path, rows));
    }

    private static RowWords wordList(WordsOfPath words)
    {
        return new RowWords()
        {
            @Override
            public RowIterator rows()
            {
                return words.rows();
            }

            @Override
            public boolean seek(ByteBuffer from)
            {
                words.seek(from);
                return next();
            }

            @Override
            public boolean next()
            {
                return words.next() != null;
            }

            @Override
            public ByteBuffer word()
            {
                return ByteBuffer.wrap(words.current.bytes, words.current.offset, words.current.length);
            }

            @Override
            public long documents()
            {
                return words.rows().expectedRows();
            }

            @Override
            public boolean areAllRowsRead()
            {
                return true;
            }
        };
    }

    @Override
    public Lengths lengths(int path)
    {
        PathLengths ofPath = lengths[path];
        int visible = rows;
        return new Lengths()
        {
            private int row = -1;

            @Override
            public int next()
            {
                return advance(row + 1);
            }

            @Override
            public int advance(int target)
            {
                for (row = target; row < visible; row++)
                {
                    if (ofPath.get(row) != 0)
                        return row;
                }
                return END;
            }

            @Override
            public byte length()
            {
                return ofPath.get(row);
            }
        };
    }

    @Override
    public SourceWords words(int path)
    {
        return new WordsOfPath(path);
    }

    /**
     * Sorted words at a path starting at or after {@code from}, bounded to {@code visibleRows}.
     */
    public SortedWords words(int path, byte[] from, int visibleRows)
    {
        return new WordsOfPath(path, visibleRows, from);
    }

    public interface SortedWords extends SourceWords
    {
        @Override
        @Nullable
        BytesRef next();

        @Override
        Rows rows();

        /**
         * Goes before the first word from this one on.
         */
        void seek(ByteBuffer from);
    }

    /**
     * The rows of a word in ascending order.
     */
    public final class Rows implements WordRows, TextPhrase.RowsOfWord
    {
        private final int number;
        private final int rows;
        /** Where the entries end that the reader sees, or 0 if there is only the first row. */
        private final int end;
        private final int expectedRows;
        private final boolean hasPositions;
        /** Of the row, in the block or in another one, and the address of a list of them or 0. */
        private byte[] blockOfPositions;
        private int positions;
        private int positionBytes;
        private int listOfPositions;
        private byte[] block;
        /** The place in the block, the end of the slice, and that of the entries if they end in the slice, else after it. */
        private int place;
        private int limit;
        private int endInSlice;
        private int length;
        private int row = -1;
        private int frequency;
        /** Of the entries and slices that were passed over, since they were last asked for. */
        private long steps;

        private Rows(int number, int rows, boolean hasPositions)
        {
            this.hasPositions = hasPositions;
            this.number = number;
            this.rows = rows;
            this.end = (int) INTS.getAcquire(record(number), offset(number) + END_OF_ROWS);
            this.expectedRows = record(number)[offset(number) + ROW_COUNT];
        }

        /**
         * @return about how many rows there are, at least those that the reader sees. Always the same, whatever is written
         */
        public int expectedRows()
        {
            return expectedRows;
        }

        @Override
        public int row()
        {
            return row;
        }

        long takeSteps()
        {
            long taken = steps;
            steps = 0;
            return taken;
        }

        @Override
        public int frequency()
        {
            return frequency;
        }

        @Override
        public int next()
        {
            if (row < 0)
            {
                int[] record = record(number);
                row = record[offset(number) + FIRST_ROW];
                frequency = record[offset(number) + FIRST_FREQUENCY];
                // they are beside the word, which a search doesn't read otherwise
                positionBytes = -1;
                return row < rows ? row : end();
            }
            if (end == 0 || row == END)
                return end();
            if (block == null)
            {
                length = firstSlice(hasPositions);
                open(record(number)[offset(number) + ROWS]);
                return readFirst();
            }
            if (place == endInSlice)
                return end();
            if (place == limit || block[place] == 0)
            {
                openNext();
                return readFirst();
            }
            return read(row);
        }

        @Override
        public int advance(int target)
        {
            if (row < 0 && next() >= target)
                return row;
            if (target >= rows)
                return end();
            while (row < target)
            {
                boolean isFirst = false;
                while (block != null && endInSlice > limit && firstOfNext() <= target)
                {
                    openNext();
                    isFirst = true;
                    steps += STEPS_OF_SLICE;
                }
                steps += SearchSteps.ENTRY;
                if (isFirst)
                    readFirst();
                else
                    next();
            }
            return row;
        }

        private void open(int slice)
        {
            block = blocks[slice >>> BLOCK_SHIFT];
            place = slice & BLOCK_MASK;
            limit = place + length - Integer.BYTES;
            endInSlice = end >= slice && end <= slice + length - Integer.BYTES ? end & BLOCK_MASK : Integer.MAX_VALUE;
        }

        private int addressOfNext()
        {
            return (block[limit] & 0xFF) << 24 | (block[limit + 1] & 0xFF) << 16 | (block[limit + 2] & 0xFF) << 8 | block[limit + 3] & 0xFF;
        }

        private void openNext()
        {
            int next = addressOfNext();
            length = Math.min(LONGEST_SLICE, 2 * length);
            open(next);
        }

        private int firstOfNext()
        {
            int next = addressOfNext();
            byte[] bytes = blocks[next >>> BLOCK_SHIFT];
            int from = next & BLOCK_MASK;
            int value = 0;
            int shift = 0;
            byte current;
            do
            {
                current = bytes[from++];
                value |= (current & 0x7F) << shift;
                shift += 7;
            }
            while (current < 0);
            return (value >>> (hasPositions ? 2 : 1)) - 1;
        }

        private int readFirst()
        {
            return read(-1);
        }

        private int read(int before)
        {
            if (hasPositions)
                return readWithPositions(before);
            int entry = readVInt();
            row = before + (entry >>> 1);
            // of a document that came later
            if (row >= rows)
                return end();
            frequency = (entry & 1) != 0 ? 1 : readVInt();
            return row;
        }

        private int readWithPositions(int before)
        {
            int entry = readVInt();
            row = before + (entry >>> 2);
            if (row >= rows)
                return end();
            int ofOne = entry & 3;
            if (ofOne == 0)
            {
                frequency = readVInt();
                place = passPositions(block, place);
                return row;
            }
            frequency = 1;
            blockOfPositions = block;
            listOfPositions = 0;
            positions = place;
            positionBytes = ofOne;
            place += ofOne;
            return row;
        }

        /**
         * @param from where those of the row begin
         * @return the place after them
         */
        private int passPositions(byte[] bytes, int from)
        {
            blockOfPositions = bytes;
            listOfPositions = 0;
            positions = from;
            if (frequency == 1)
            {
                while (bytes[from++] < 0);
                positionBytes = from - positions;
                return from;
            }
            positionBytes = bytes[from++];
            if (positionBytes > 0)
            {
                positions = from;
                return from + positionBytes;
            }
            listOfPositions = (bytes[from] & 0xFF) << 24 | (bytes[from + 1] & 0xFF) << 16 | (bytes[from + 2] & 0xFF) << 8 | bytes[from + 3] & 0xFF;
            return from + Integer.BYTES;
        }

        private int positionBytes()
        {
            if (positionBytes < 0)
            {
                int word = record(number)[offset(number) + WORD];
                byte[] ofWord = blocks[word >>> BLOCK_SHIFT];
                passPositions(ofWord, (word & BLOCK_MASK) + 2 + MemoryText.length(ofWord, word & BLOCK_MASK));
            }
            return listOfPositions == 0 ? positionBytes : readInt(listOfPositions);
        }

        @Override
        public void writePositions(DataOutputBuffer out) throws IOException
        {
            int bytes = positionBytes();
            if (listOfPositions == 0)
            {
                out.write(blockOfPositions, positions, bytes);
                return;
            }
            int link = readInt(listOfPositions + Integer.BYTES);
            for (int left = bytes; left > 0; )
            {
                int length = Math.min(left, LONGEST_SLICE - Integer.BYTES);
                out.write(blocks[link >>> BLOCK_SHIFT], link & BLOCK_MASK, length);
                left -= length;
                if (left > 0)
                    link = readInt(link + length);
            }
        }

        @Override
        public void readPositions(int[] to, int from)
        {
            int next = from;
            int left = positionBytes();
            byte[] bytes = blockOfPositions;
            int place = positions;
            int inPart = left;
            int link = 0;
            if (listOfPositions != 0)
            {
                link = readInt(listOfPositions + Integer.BYTES);
                bytes = blocks[link >>> BLOCK_SHIFT];
                place = link & BLOCK_MASK;
                inPart = Math.min(left, LONGEST_SLICE - Integer.BYTES);
            }
            int position = 0;
            int difference = 0;
            int shift = 0;
            for (; left > 0; left--)
            {
                if (inPart == 0)
                {
                    link = readInt(link + LONGEST_SLICE - Integer.BYTES);
                    bytes = blocks[link >>> BLOCK_SHIFT];
                    place = link & BLOCK_MASK;
                    inPart = Math.min(left, LONGEST_SLICE - Integer.BYTES);
                }
                inPart--;
                byte current = bytes[place++];
                difference |= (current & 0x7F) << shift;
                shift += 7;
                if (current >= 0)
                {
                    position += difference;
                    to[next++] = position;
                    difference = 0;
                    shift = 0;
                }
            }
        }

        private int readVInt()
        {
            byte current = block[place++];
            int value = current & 0x7F;
            for (int shift = 7; current < 0; shift += 7)
            {
                current = block[place++];
                value |= (current & 0x7F) << shift;
            }
            return value;
        }

        private int end()
        {
            return row = END;
        }
    }

    /**
     * The words at a path in the order of their bytes.
     */
    private final class WordsOfPath implements SortedWords
    {
        private final int path;
        private final int rows;
        private final int[][] runs;
        /** By run the place of its next word. */
        private final int[] places;
        /** The runs that have words left at the path, by their next words. */
        private final int[] order;
        private int runsLeft;
        private final BytesRef current = new BytesRef();
        private int number;

        private WordsOfPath(int path)
        {
            this(path, MemoryText.this.rows, EMPTY);
        }

        /**
         * @param rows that a search sees
         */
        private WordsOfPath(int path, int rows)
        {
            this(path, rows, EMPTY);
        }

        private WordsOfPath(int path, int rows, byte[] from)
        {
            this.path = path;
            this.rows = rows;
            this.runs = sortedWords();
            this.places = new int[runs.length];
            this.order = new int[runs.length];
            seek(from, 0, from.length);
        }

        @Override
        public void seek(ByteBuffer from)
        {
            if (from.hasArray())
            {
                int start = from.arrayOffset() + from.position();
                seek(from.array(), start, start + from.remaining());
                return;
            }
            byte[] bytes = ByteBufferUtil.getArray(from);
            seek(bytes, 0, bytes.length);
        }

        private void seek(byte[] bytes, int start, int end)
        {
            runsLeft = 0;
            for (int run = 0; run < runs.length; run++)
            {
                places[run] = firstFrom(runs[run], bytes, start, end);
                if (!hasWord(run))
                    continue;
                int i = runsLeft++;
                for (; i > 0 && compare(nextOf(run), nextOf(order[i - 1])) < 0; i--)
                    order[i] = order[i - 1];
                order[i] = run;
            }
        }

        private int firstFrom(int[] numbers, byte[] bytes, int start, int end)
        {
            int low = 0;
            int high = numbers.length;
            while (low < high)
            {
                int middle = low + high >>> 1;
                int address = record(numbers[middle])[offset(numbers[middle]) + WORD];
                byte[] block = blocks[address >>> BLOCK_SHIFT];
                int place = address & BLOCK_MASK;
                int order = Integer.compare(block[place + 2] & 0xFF, path);
                if (order == 0)
                    order = Arrays.compareUnsigned(block, place + 3, place + 2 + length(block, place), bytes, start, end);
                if (order < 0)
                    low = middle + 1;
                else
                    high = middle;
            }
            return low;
        }

        private int nextOf(int run)
        {
            return runs[run][places[run]];
        }

        private boolean hasWord(int run)
        {
            if (places[run] == runs[run].length)
                return false;
            int address = record(nextOf(run))[offset(nextOf(run)) + WORD];
            return (blocks[address >>> BLOCK_SHIFT][(address & BLOCK_MASK) + 2] & 0xFF) == path;
        }

        @Override
        @Nullable
        public BytesRef next()
        {
            while (runsLeft > 0)
            {
                int run = order[0];
                number = nextOf(run);

                places[run]++;
                boolean isLeft = hasWord(run);
                int i = 0;
                for (; i + 1 < runsLeft && (!isLeft || compare(nextOf(run), nextOf(order[i + 1])) > 0); i++)
                    order[i] = order[i + 1];
                order[i] = run;
                if (!isLeft)
                    runsLeft--;

                int[] rec = record(number);
                int off = offset(number);
                if (rec[off + FIRST_ROW] >= rows)
                    continue;
                int address = rec[off + WORD];
                current.bytes = blocks[address >>> BLOCK_SHIFT];
                current.offset = (address & BLOCK_MASK) + 3;
                current.length = length(current.bytes, address & BLOCK_MASK) - 1;
                return current;
            }
            return null;
        }

        @Override
        public Rows rows()
        {
            return new Rows(number, rows, havePositions[path]);
        }
    }

    /**
     * Only the words that have come since the last call are sorted, and runs of about the same length are merged, so that a search beside writes doesn't go through all words.
     *
     * @return the runs of the numbers of all words of visible rows
     */
    private int[][] sortedWords()
    {
        int visible = visibleWords;
        int[][] before = sorted;
        int count = 0;
        for (int[] run : before)
            count += run.length;
        if (count >= visible)
            return before;
        int[] last = new int[visible - count];
        for (int i = 0; i < last.length; i++)
            last[i] = count + i;
        new Sorter(last).sort(0, last.length);

        int kept = before.length;
        while (kept > 0 && before[kept - 1].length < 2 * last.length)
            last = merge(before[--kept], last);
        int[][] runs = Arrays.copyOf(before, kept + 1);
        runs[kept] = last;
        sorted = runs;
        return runs;
    }

    private int[] merge(int[] left, int[] right)
    {
        int[] all = new int[left.length + right.length];
        for (int i = 0, fromLeft = 0, fromRight = 0; i < all.length; i++)
        {
            boolean takesLeft = fromRight == right.length || fromLeft < left.length && compare(left[fromLeft], right[fromRight]) < 0;
            all[i] = takesLeft ? left[fromLeft++] : right[fromRight++];
        }
        return all;
    }

    private int compare(int left, int right)
    {
        int leftAddress = record(left)[offset(left) + WORD];
        int rightAddress = record(right)[offset(right) + WORD];
        byte[] leftBlock = blocks[leftAddress >>> BLOCK_SHIFT];
        byte[] rightBlock = blocks[rightAddress >>> BLOCK_SHIFT];
        int leftStart = leftAddress & BLOCK_MASK;
        int rightStart = rightAddress & BLOCK_MASK;
        return Arrays.compareUnsigned(leftBlock, leftStart + 2, leftStart + 2 + length(leftBlock, leftStart),
                                      rightBlock, rightStart + 2, rightStart + 2 + length(rightBlock, rightStart));
    }

    private final class Sorter extends MSBRadixSorter
    {
        private final int[] numbers;

        private Sorter(int[] numbers)
        {
            super(maxWordBytes + 1);
            this.numbers = numbers;
        }

        @Override
        protected int byteAt(int i, int k)
        {
            int address = record(numbers[i])[offset(numbers[i]) + WORD];
            byte[] block = blocks[address >>> BLOCK_SHIFT];
            int start = address & BLOCK_MASK;
            return k < length(block, start) ? block[start + 2 + k] & 0xFF : -1;
        }

        @Override
        protected void swap(int i, int j)
        {
            int number = numbers[i];
            numbers[i] = numbers[j];
            numbers[j] = number;
        }
    }
}
