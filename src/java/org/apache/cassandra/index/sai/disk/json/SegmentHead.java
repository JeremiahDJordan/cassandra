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
package org.apache.cassandra.index.sai.disk.json;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.zip.CRC32;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;

/**
 * The start of the last file of a segment: what a reader has to know before it opens the others, and where the parts of this file are.
 */
final class SegmentHead
{
    /** The format of all files of the segment. */
    static final int VERSION = 5;
    /** "JSIX" */
    private static final int MAGIC = 0x5849534A;
    private static final int PLACE_OF_CHECKSUM = 3 * Integer.BYTES;
    private static final int FIXED_BYTES = 4 * Integer.BYTES + Long.BYTES;
    /** More than a head can have with the longest names of paths. */
    private static final int MAX_BYTES = 1 << 24;
    /** So many rows whose documents are over a limit are in the head, others are looked for. */
    static final int MAX_NOT_WHOLE = 64;

    /**
     * A file, or a part of the last one.
     */
    static final class Entry
    {
        /** Of the start of the part in the last file, or -1 for a file. */
        final long place;
        final long length;

        Entry(long place, long length)
        {
            this.place = place;
            this.length = length;
        }

        boolean isPart()
        {
            return place >= 0;
        }
    }

    /**
     * What the head says of the keys of the rows.
     */
    static final class RowKeys
    {
        final int rows;
        final int pages;
        /** Of the first and the last partition. */
        final long firstToken;
        final long lastToken;
        /** The least write time of anything in the rows. */
        final long oldest;
        /** Of all of the file and of the deletions of ranges, which only files with the same rows and deletions have in common. */
        final long checksum;
        final boolean hasClusterings;
        final boolean hasDeletions;
        /** Of the longest page. */
        final int maxPageBytes;
        /** Of the trie from its start, or -1 if no token spans more than two pages. */
        final long root;
        /** A {@link WholeKey} that isn't after the first row, or the first partition if rows of it are deleted. */
        final byte[] first;
        /** One after the last row, or after the last partition if rows of it are deleted. Of no bytes if there is no bound. */
        final byte[] end;

        RowKeys(int rows, int pages, long firstToken, long lastToken, long oldest, long checksum, boolean hasClusterings,
                boolean hasDeletions, int maxPageBytes, long root, byte[] first, byte[] end)
        {
            this.rows = rows;
            this.pages = pages;
            this.firstToken = firstToken;
            this.lastToken = lastToken;
            this.oldest = oldest;
            this.checksum = checksum;
            this.hasClusterings = hasClusterings;
            this.hasDeletions = hasDeletions;
            this.maxPageBytes = maxPageBytes;
            this.root = root;
            this.first = first;
            this.end = end;
        }

        /**
         * @return the same for a segment with these deletions, too
         */
        RowKeys with(Deletions deletions)
        {
            if (deletions.keys == null)
                return this;
            return new RowKeys(rows, pages, firstToken, lastToken, oldest, 31 * checksum + deletions.keys.checksum, hasClusterings, hasDeletions, maxPageBytes, root, first, end);
        }

        private void write(DataOutputBuffer out) throws IOException
        {
            out.writeUnsignedVInt32(rows);
            out.writeUnsignedVInt32(pages);
            out.writeLong(firstToken);
            out.writeLong(lastToken);
            out.writeLong(oldest);
            out.writeLong(checksum);
            out.writeBoolean(hasClusterings);
            out.writeBoolean(hasDeletions);
            out.writeUnsignedVInt32(maxPageBytes);
            out.writeVInt(root);
            writeBytes(out, first);
            writeBytes(out, end);
        }

        private static RowKeys read(DataInputBuffer in) throws IOException
        {
            return new RowKeys(in.readUnsignedVInt32(), in.readUnsignedVInt32(), in.readLong(), in.readLong(), in.readLong(), in.readLong(),
                               in.readBoolean(), in.readBoolean(), in.readUnsignedVInt32(), in.readVInt(), readBytes(in), readBytes(in));
        }
    }

    /**
     * What the head says of the deletions of ranges and partitions in a table with clustering columns. Without these a partition is one row, and its deletion a part of it.
     */
    static final class Deletions
    {
        static final Deletions NONE = new Deletions(0, 0, 0, null);

        /** Of the write times, 0 if there are no deletions. */
        final long oldest;
        final long newest;
        final int ranges;
        /** Of the bounds, {@code null} if there are no ranges. */
        @Nullable
        final RowKeys keys;

        Deletions(long oldest, long newest, int ranges, @Nullable RowKeys keys)
        {
            this.oldest = oldest;
            this.newest = newest;
            this.ranges = ranges;
            this.keys = keys;
        }

        private void write(DataOutputBuffer out) throws IOException
        {
            out.writeBoolean(this != NONE);
            if (this == NONE)
                return;
            out.writeLong(oldest);
            out.writeLong(newest);
            out.writeUnsignedVInt32(ranges);
            if (keys != null)
                keys.write(out);
        }

        private static Deletions read(DataInputBuffer in) throws IOException
        {
            if (!in.readBoolean())
                return NONE;
            long oldest = in.readLong();
            long newest = in.readLong();
            int ranges = in.readUnsignedVInt32();
            return new Deletions(oldest, newest, ranges, ranges == 0 ? null : RowKeys.read(in));
        }
    }

    /** For contents that a reader has to know of, which has none of them yet. Parts that it doesn't know are ignored. */
    int flags;
    /** By name. */
    final Map<String, Entry> entries = new LinkedHashMap<>();
    String column;
    Set<String> patternPaths;
    int rowCount;
    int documents;
    long documentsStart;
    int documentsBytes;
    int[] documentsMarks;
    long keyCount;
    long endOfKeys;
    long root;
    int blockBytes;
    /** Of the keys, {@code null} if they aren't compressed. */
    @Nullable
    Map<String, String> compression;
    int maxChunkLength;
    /** The rows whose documents are over a limit, {@code null} if these are too many for the head. */
    @Nullable
    int[] notWhole;
    /** {@code null} for a part of a build, whose rows have no keys. */
    @Nullable
    RowKeys rowKeys;
    Deletions deletions = Deletions.NONE;
    /** {@link TextPaths#hash} of the paths whose words the segment has, {@code null} if there are none. */
    @Nullable
    byte[] textPaths;

    Entry entry(String name)
    {
        return entries.get(name);
    }

    /**
     * @param lengthOfFile that has this head
     */
    ByteBuffer write(long lengthOfFile) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeUnsignedVInt32(flags);
            out.writeUnsignedVInt32(entries.size());
            for (Map.Entry<String, Entry> entry : entries.entrySet())
            {
                out.writeUTF(entry.getKey());
                out.writeLong(entry.getValue().place);
                out.writeLong(entry.getValue().length);
            }
            out.writeUTF(column);
            writeNames(out, patternPaths);
            out.writeUnsignedVInt32(rowCount);
            out.writeUnsignedVInt32(documents);
            out.writeUnsignedVInt(documentsStart);
            out.writeUnsignedVInt32(documentsBytes);
            writeNumbers(out, documentsMarks);
            out.writeUnsignedVInt(keyCount);
            out.writeUnsignedVInt(endOfKeys);
            out.writeUnsignedVInt(root);
            out.writeUnsignedVInt32(blockBytes);
            out.writeBoolean(compression != null);
            if (compression != null)
            {
                out.writeUnsignedVInt32(maxChunkLength);
                out.writeUnsignedVInt32(compression.size());
                for (Map.Entry<String, String> option : compression.entrySet())
                {
                    out.writeUTF(option.getKey());
                    out.writeUTF(option.getValue());
                }
            }
            out.writeBoolean(notWhole != null);
            if (notWhole != null)
                writeNumbers(out, notWhole);
            out.writeBoolean(rowKeys != null);
            if (rowKeys != null)
                rowKeys.write(out);
            deletions.write(out);
            out.writeBoolean(textPaths != null);
            if (textPaths != null)
                writeBytes(out, textPaths);

            ByteBuffer body = out.asNewBuffer();
            ByteBuffer head = ByteBuffer.allocate(FIXED_BYTES + body.remaining()).order(ByteOrder.LITTLE_ENDIAN);
            head.putInt(MAGIC).putInt(VERSION).putInt(head.capacity()).putInt(0).putLong(lengthOfFile).put(body);
            head.putInt(PLACE_OF_CHECKSUM, checksum(head.array()));
            head.flip();
            return head;
        }
    }

    /**
     * @param file which is as long as the head says
     * @throws CorruptSSTableException if the head is damaged or has an unknown version
     */
    static SegmentHead read(FileHandle file) throws IOException
    {
        try
        {
            return readOnce(file);
        }
        catch (CorruptSSTableException e)
        {
            // on a remote storage a damaged transfer is more likely than a damaged file
            StorageProvider.instance.invalidateFileSystemCache(file.file());
            return readOnce(file);
        }
    }

    private static SegmentHead readOnce(FileHandle file) throws IOException
    {
        try
        {
            // most heads are in the first page
            ByteBuffer fixed = read(file, (int) Math.min(PageAware.PAGE_SIZE, file.dataLength()));
            if (fixed.remaining() < FIXED_BYTES)
                throw new EOFException("Only " + fixed.remaining() + " bytes");
            if (fixed.getInt() != MAGIC)
                throw new IOException("Not the head of a JSON index");
            int version = fixed.getInt();
            int length = fixed.getInt();
            if (length < FIXED_BYTES || length > MAX_BYTES)
                throw new IOException("A head of " + length + " bytes");
            ByteBuffer head = length > fixed.capacity() ? read(file, length) : ByteBuffer.wrap(Arrays.copyOf(fixed.array(), length)).order(ByteOrder.LITTLE_ENDIAN);
            if (head.getInt(PLACE_OF_CHECKSUM) != checksum(head.array()))
                throw new IOException("Another checksum of the head");
            if (version != VERSION)
                throw new OtherVersionException("Unknown version " + version + " of a JSON index, this node reads version " + VERSION);
            head.position(PLACE_OF_CHECKSUM + Integer.BYTES);
            long lengthOfFile = head.getLong();
            if (lengthOfFile != file.dataLength())
                throw new IOException("The file had " + lengthOfFile + " bytes and has " + file.dataLength());
            return parse(head);
        }
        catch (IOException e)
        {
            throw new CorruptSSTableException(e, file.file());
        }
    }

    private static SegmentHead parse(ByteBuffer body) throws IOException
    {
        SegmentHead head = new SegmentHead();
        try (DataInputBuffer in = new DataInputBuffer(body.slice(), false))
        {
            head.flags = in.readUnsignedVInt32();
            if (head.flags != 0)
                throw new OtherVersionException("Unknown flags " + head.flags + " of a JSON index of version " + VERSION);
            for (int i = in.readUnsignedVInt32(); i > 0; i--)
                head.entries.put(in.readUTF(), new Entry(in.readLong(), in.readLong()));
            head.column = in.readUTF();
            head.patternPaths = new TreeSet<>();
            readNames(in, head.patternPaths);
            head.rowCount = in.readUnsignedVInt32();
            head.documents = in.readUnsignedVInt32();
            head.documentsStart = in.readUnsignedVInt();
            head.documentsBytes = in.readUnsignedVInt32();
            head.documentsMarks = readNumbers(in);
            head.keyCount = in.readUnsignedVInt();
            head.endOfKeys = in.readUnsignedVInt();
            head.root = in.readUnsignedVInt();
            head.blockBytes = in.readUnsignedVInt32();
            if (in.readBoolean())
            {
                head.maxChunkLength = in.readUnsignedVInt32();
                head.compression = new HashMap<>();
                for (int i = in.readUnsignedVInt32(); i > 0; i--)
                    head.compression.put(in.readUTF(), in.readUTF());
            }
            if (in.readBoolean())
                head.notWhole = readNumbers(in);
            if (in.readBoolean())
                head.rowKeys = RowKeys.read(in);
            head.deletions = Deletions.read(in);
            if (in.readBoolean())
                head.textPaths = readBytes(in);
        }
        return head;
    }

    /**
     * @return the first bytes of the file, past the chunk cache, as nothing has compared them yet
     */
    private static ByteBuffer read(FileHandle file, int bytes) throws IOException
    {
        ByteBuffer read = ByteBuffer.allocate(bytes).order(ByteOrder.LITTLE_ENDIAN);
        while (read.hasRemaining())
        {
            if (file.channel.read(read, read.position()) <= 0)
                throw new EOFException("Only " + read.position() + " bytes");
        }
        read.flip();
        return read;
    }

    private static int checksum(byte[] head)
    {
        CRC32 checksum = new CRC32();
        checksum.update(head, 0, PLACE_OF_CHECKSUM);
        checksum.update(head, PLACE_OF_CHECKSUM + Integer.BYTES, head.length - PLACE_OF_CHECKSUM - Integer.BYTES);
        return (int) checksum.getValue();
    }

    private static void writeBytes(DataOutputBuffer out, byte[] bytes) throws IOException
    {
        out.writeUnsignedVInt32(bytes.length);
        out.write(bytes);
    }

    private static byte[] readBytes(DataInputBuffer in) throws IOException
    {
        byte[] bytes = new byte[in.readUnsignedVInt32()];
        in.readFully(bytes);
        return bytes;
    }

    private static void writeNames(DataOutputBuffer out, Collection<String> names) throws IOException
    {
        out.writeUnsignedVInt32(names.size());
        for (String name : names)
            out.writeUTF(name);
    }

    private static void readNames(DataInputBuffer in, Collection<String> names) throws IOException
    {
        for (int i = in.readUnsignedVInt32(); i > 0; i--)
            names.add(in.readUTF());
    }

    private static void writeNumbers(DataOutputBuffer out, int[] numbers) throws IOException
    {
        out.writeUnsignedVInt32(numbers.length);
        for (int number : numbers)
            out.writeUnsignedVInt32(number);
    }

    private static int[] readNumbers(DataInputBuffer in) throws IOException
    {
        int[] numbers = new int[in.readUnsignedVInt32()];
        for (int i = 0; i < numbers.length; i++)
            numbers[i] = in.readUnsignedVInt32();
        return numbers;
    }

    /**
     * @return the names of the parts, in their order in the file
     */
    List<String> parts()
    {
        List<String> parts = new ArrayList<>();
        for (Map.Entry<String, Entry> entry : entries.entrySet())
        {
            if (entry.getValue().isPart())
                parts.add(entry.getKey());
        }
        return parts;
    }
}
