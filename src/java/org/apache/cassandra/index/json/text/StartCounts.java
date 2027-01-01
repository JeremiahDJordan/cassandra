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
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.postings.Bp128;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.ByteArrayDataInput;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;

/**
 * For the first characters of many words, up to three, the most frequent of these words, so that a search for what somebody is typing needn't go through all of them to know
 * how frequent they can be.
 * <p>
 * A record is in one page, and the first key of each page is in memory. A key is the path, in two bytes, and the characters in UTF-8, after the name of
 * the member if the path is of members.
 */
final class StartCounts implements Closeable
{
    static final int MIN_CHARACTERS = 1;
    static final int MAX_CHARACTERS = 3;
    /** The words with fewer rows together are gone through. */
    static final int MIN_ENTRIES = 2048;
    static final int WORDS = 4;
    /** A search reads all rows of a word with so few, as nothing tells which of them could be good enough. */
    static final int MAX_ROWS_OF_RARE = Bp128.BLOCK_SIZE;
    /** A longer word isn't stored and counts as one of the others, so that a record fits in a page. */
    static final int MAX_WORD_BYTES = 255;
    /** The words of a member with a longer name are gone through. */
    private static final int MAX_NAME_BYTES = 200;
    private static final int PAGE = 1 << 12;
    /** After the last record of a page. */
    private static final int END = 0;
    private static final int NO_FLAGS = 0;

    /**
     * Of the words that begin with some characters.
     */
    static final class Counts
    {
        /** The most frequent ones, in UTF-8. */
        final List<byte[]> words;
        final int[] documents;
        /** No other word is in more rows. */
        final int next;
        /** So many words begin with the characters. */
        final int found;
        /** The rows of the rare ones together. */
        final long rowsOfRare;
        /** So many different rows have any of them, or -1 if that isn't known. */
        final int rows;

        /**
         * @return -1 if the word isn't among these
         */
        int documents(byte[] word)
        {
            for (int i = 0; i < documents.length; i++)
            {
                if (Arrays.equals(words.get(i), word))
                    return documents[i];
            }
            return -1;
        }

        private Counts(List<byte[]> words, int[] documents, int next, int found, long rowsOfRare, int rows)
        {
            this.rows = rows;
            this.found = found;
            this.rowsOfRare = rowsOfRare;
            this.words = words;
            this.documents = documents;
            this.next = next;
        }
    }

    /**
     * Finds the most frequent ones of some words.
     */
    static class Start
    {
        long entries;
        int found;
        long rowsOfRare;
        /** The most frequent words so far, and the count of the next one. */
        final byte[][] words = new byte[WORDS][];
        final int[] documents = new int[WORDS + 1];

        void clear()
        {
            entries = 0;
            found = 0;
            rowsOfRare = 0;
            Arrays.fill(words, null);
            Arrays.fill(documents, 0);
        }

        void add(byte[] word, int offset, int size, int count)
        {
            entries += count;
            found++;
            rowsOfRare += count <= MAX_ROWS_OF_RARE ? count : 0;
            if (count <= documents[WORDS])
                return;
            if (size > MAX_WORD_BYTES)
            {
                documents[WORDS] = count;
                return;
            }
            int place = WORDS;
            while (place > 0 && (words[place - 1] == null || documents[place - 1] < count))
                place--;
            if (place == WORDS)
            {
                documents[WORDS] = count;
                return;
            }
            documents[WORDS] = Math.max(documents[WORDS], documents[WORDS - 1]);
            for (int i = WORDS - 1; i > place; i--)
            {
                words[i] = words[i - 1];
                documents[i] = documents[i - 1];
            }
            words[place] = Arrays.copyOfRange(word, offset, offset + size);
            documents[place] = count;
        }

        private int size()
        {
            int size = 0;
            while (size < WORDS && words[size] != null)
                size++;
            return size;
        }

        Counts counts()
        {
            return new Counts(Arrays.asList(words).subList(0, size()), Arrays.copyOf(documents, size()), documents[WORDS], found, rowsOfRare, -1);
        }
    }

    /**
     * Gets the words of all paths in their order.
     */
    static final class Writer
    {
        private final IndexOutput output;
        private final StoredStart[] starts = new StoredStart[MAX_CHARACTERS + 1];
        /** Those of the current first character, by key. A start is before the longer ones that begin with it, whose words end sooner. */
        private final SortedMap<byte[], byte[]> records = new TreeMap<>(Arrays::compareUnsigned);
        private final List<byte[]> firstKeys = new ArrayList<>();
        private final DataOutputBuffer record = new DataOutputBuffer(256);
        private int path = -1;
        /** How many characters the longest start of the current word has, 0 if it has none. */
        private int characters;

        /**
         * @param rows of the output
         */
        Writer(IndexOutput output, int rows) throws IOException
        {
            this.output = output;
            for (int characters = MIN_CHARACTERS; characters <= MAX_CHARACTERS; characters++)
                starts[characters] = new StoredStart(rows);
        }

        /**
         * Called before the rows of the word.
         *
         * @param start of the characters, after the name of a member
         */
        void startWord(int path, byte[] word, int offset, int start, int length) throws IOException
        {
            this.characters = 0;
            if (path != this.path)
                endStarts(MIN_CHARACTERS);
            this.path = path;
            int end = offset + length;
            int place = start - offset <= MAX_NAME_BYTES ? start : end;
            for (int characters = MIN_CHARACTERS; characters <= MAX_CHARACTERS; characters++)
            {
                place = afterCharacter(word, place, end);
                if (place < 0)
                {
                    endStarts(characters);
                    return;
                }
                StoredStart stored = starts[characters];
                if (!stored.isOf(word, offset, place))
                {
                    endStarts(characters);
                    stored.begin(word, offset, place);
                }
                this.characters = characters;
            }
        }

        /**
         * Called for each row of the word.
         */
        void addRow(int row)
        {
            // a start that has the row has given it to the shorter ones before
            for (int i = characters; i >= MIN_CHARACTERS && starts[i].rows.add(row); i--)
                ;
        }

        /**
         * @param documents with the word
         */
        void endWord(byte[] word, int offset, int length, int documents)
        {
            for (int i = MIN_CHARACTERS; i <= characters; i++)
                starts[i].add(word, offset, length, documents);
        }

        /**
         * @return the place after a character, or -1 if there is none
         */
        private static int afterCharacter(byte[] word, int place, int end)
        {
            if (place == end)
                return -1;
            place++;
            while (place < end && (word[place] & 0xC0) == 0x80)
                place++;
            return place;
        }

        /**
         * @param from starts with so many characters or more
         */
        private void endStarts(int from) throws IOException
        {
            for (int characters = MAX_CHARACTERS; characters >= from; characters--)
            {
                StoredStart start = starts[characters];
                if (start.entries >= MIN_ENTRIES)
                {
                    byte[] key = key(path, start.bytes, start.length);
                    records.put(key, start.record(key));
                }
                start.clear();
            }
            if (from > MIN_CHARACTERS)
                return;
            for (Map.Entry<byte[], byte[]> record : records.entrySet())
                write(record.getKey(), record.getValue());
            records.clear();
        }

        private void write(byte[] key, byte[] bytes) throws IOException
        {
            int used = (int) (output.getFilePointer() % PAGE);
            boolean isFull = used > 0 && bytes.length > PAGE - used;
            for (int i = used; isFull && i < PAGE; i++)
                output.writeByte((byte) END);
            if (isFull || used == 0)
                firstKeys.add(key);
            output.writeBytes(bytes, 0, bytes.length);
        }

        void finish() throws IOException
        {
            endStarts(MIN_CHARACTERS);
            output.writeByte((byte) END);
        }

        /**
         * What {@link StartCounts} has in memory.
         */
        void writeFirstKeys(IndexOutput meta) throws IOException
        {
            meta.writeVInt(firstKeys.size());
            for (byte[] key : firstKeys)
            {
                meta.writeVInt(key.length);
                meta.writeBytes(key, key.length);
            }
        }

        private final class StoredStart extends Start
        {
            private final byte[] bytes = new byte[MAX_NAME_BYTES + MAX_CHARACTERS * 4];
            private int length = -1;
            private final DifferentRows rows;

            private StoredStart(int rowCount)
            {
                rows = new DifferentRows(rowCount);
            }

            private boolean isOf(byte[] word, int from, int to)
            {
                return length == to - from && Arrays.equals(bytes, 0, length, word, from, to);
            }

            private void begin(byte[] word, int from, int to)
            {
                length = to - from;
                System.arraycopy(word, from, bytes, 0, length);
            }

            @Override
            void clear()
            {
                length = -1;
                rows.clear();
                super.clear();
            }

            /**
             * Its length without the bytes of the length, the key with its length, flags, the number of all words, the rows of the rare ones, the number of different rows, the count of the next word, and the words with their counts.
             */
            private byte[] record(byte[] key) throws IOException
            {
                record.clear();
                record.writeByte(key.length);
                record.write(key);
                record.writeByte(NO_FLAGS);
                record.writeInt(found);
                record.writeLong(rowsOfRare);
                record.writeInt(rows.count);
                record.writeInt(documents[WORDS]);
                int count = super.size();
                record.writeByte(count);
                for (int i = 0; i < count; i++)
                {
                    record.writeByte(words[i].length);
                    record.write(words[i]);
                    record.writeInt(documents[i]);
                }
                int size = record.getLength();
                byte[] bytes = new byte[2 + size];
                bytes[0] = (byte) (size >>> 8 | 0x80);
                bytes[1] = (byte) size;
                System.arraycopy(record.getData(), 0, bytes, 2, size);
                return bytes;
            }
        }
    }

    /**
     * Counts each row once.
     */
    private static final class DifferentRows
    {
        private final long[] marks;
        /** The first ones, so that not all marks have to be taken back for a few. */
        private final int[] some;
        private int count;

        private DifferentRows(int rows)
        {
            marks = new long[rows + Long.SIZE - 1 >> 6];
            some = new int[marks.length / 8 + 1];
        }

        /**
         * @return whether the row wasn't there
         */
        private boolean add(int row)
        {
            long mark = 1L << row;
            if ((marks[row >> 6] & mark) != 0)
                return false;
            marks[row >> 6] |= mark;
            if (count < some.length)
                some[count] = row;
            count++;
            return true;
        }

        private void clear()
        {
            if (count > some.length)
                Arrays.fill(marks, 0);
            else
            {
                for (int i = 0; i < count; i++)
                    marks[some[i] >> 6] = 0;
            }
            count = 0;
        }
    }

    private static byte[] key(int path, byte[] start, int length)
    {
        byte[] key = new byte[2 + length];
        key[0] = (byte) (path >>> 8);
        key[1] = (byte) path;
        System.arraycopy(start, 0, key, 2, length);
        return key;
    }

    private final IndexInput input;
    private final byte[][] firstKeys;

    /**
     * @param meta at what {@link Writer#writeFirstKeys} has written
     */
    static byte[][] readFirstKeys(IndexInput meta) throws IOException
    {
        int count = meta.readVInt();
        if (count < 0 || count > meta.length())
            throw new CorruptIndexException("Invalid number of pages " + count, meta);
        byte[][] keys = new byte[count][];
        for (int i = 0; i < count; i++)
        {
            int length = meta.readVInt();
            if (length < 0 || length > meta.length() - meta.getFilePointer())
                throw new CorruptIndexException("Invalid length of a key " + length, meta);
            keys[i] = new byte[length];
            meta.readBytes(keys[i], 0, length);
        }
        return keys;
    }

    StartCounts(IndexInput input, byte[][] firstKeys)
    {
        this.input = input;
        this.firstKeys = firstKeys;
    }

    /**
     * @param start in UTF-8
     * @param nameBytes of it that are the name of a member
     * @return whether the words that begin so are stored if they have {@link #MIN_ENTRIES}
     */
    static boolean canHave(byte[] start, int nameBytes)
    {
        int characters = 0;
        for (int i = nameBytes; i < start.length; i++)
            characters += (start[i] & 0xC0) != 0x80 ? 1 : 0;
        return nameBytes <= MAX_NAME_BYTES && characters >= MIN_CHARACTERS && characters <= MAX_CHARACTERS;
    }

    /**
     * @param start one to three characters in UTF-8, after the name of a member if the path is of members
     * @return {@code null} if the words that begin so have too few rows
     */
    @Nullable
    Counts find(int path, byte[] start) throws IOException
    {
        byte[] key = key(path, start, start.length);
        int page = pageOf(key);
        if (page < 0)
            return null;

        IndexInput reader = input.clone();
        long from = (long) page * PAGE;
        long end = Math.min(from + PAGE, reader.length());
        byte[] bytes = new byte[(int) (end - from)];
        reader.seek(from);
        reader.readBytes(bytes, 0, bytes.length);
        int place = 0;
        while (place + 2 < bytes.length && bytes[place] != END)
        {
            int size = (bytes[place] & 0x7F) << 8 | bytes[place + 1] & 0xFF;
            place += 2;
            int lengthOfKey = bytes[place] & 0xFF;
            if (size > bytes.length - place || lengthOfKey >= size)
                throw new CorruptIndexException("Invalid record at " + (from + place), input);
            int order = Arrays.compareUnsigned(bytes, place + 1, place + 1 + lengthOfKey, key, 0, key.length);
            if (order == 0)
                return read(new ByteArrayDataInput(bytes, place + 1 + lengthOfKey, size - 1 - lengthOfKey));
            if (order > 0)
                return null;
            place += size;
        }
        return null;
    }

    private int pageOf(byte[] key)
    {
        int page = Arrays.binarySearch(firstKeys, key, Arrays::compareUnsigned);
        return page < 0 ? -page - 2 : page;
    }

    /**
     * @return where {@link #find} reads the file, or -1 if it doesn't
     */
    long placeOf(int path, byte[] start)
    {
        int page = pageOf(key(path, start, start.length));
        return page < 0 ? -1 : (long) page * PAGE;
    }

    private Counts read(ByteArrayDataInput record) throws IOException
    {
        int flags = record.readByte();
        int found = Integer.reverseBytes(record.readInt());
        long rowsOfRare = Long.reverseBytes(record.readLong());
        int rows = Integer.reverseBytes(record.readInt());
        int next = Integer.reverseBytes(record.readInt());
        int count = record.readByte();
        if (flags != NO_FLAGS || found < 0 || rowsOfRare < 0 || rows < 0 || next < 0 || count < 0 || count > WORDS)
            throw new CorruptIndexException("Invalid counts of words", input);
        List<byte[]> words = new ArrayList<>(count);
        int[] documents = new int[count];
        for (int i = 0; i < count; i++)
        {
            byte[] word = new byte[record.readByte() & 0xFF];
            record.readBytes(word, 0, word.length);
            words.add(word);
            documents[i] = Integer.reverseBytes(record.readInt());
        }
        return new Counts(words, documents, next, found, rowsOfRare, rows);
    }

    @Override
    public void close() throws IOException
    {
        input.close();
    }
}
