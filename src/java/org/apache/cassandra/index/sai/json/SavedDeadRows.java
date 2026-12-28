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

package org.apache.cassandra.index.sai.json;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.ChecksumType;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.SparseFixedBitSet;

/**
 * Keeps over a restart which rows of an sstable another one replaces, for all pairs of an index that were compared. Each pair is appended to one file. Nothing depends
 * on it, because sstables are compared again when a pair isn't there, so it is with the saved caches, and the sstables keep the files that they were written with.
 * The first search opens it, as a process that only builds segments has no use for it, and may have no such directory.
 */
final class SavedDeadRows implements Closeable
{
    private static final Logger logger = LoggerFactory.getLogger(SavedDeadRows.class);
    /** The file is written again when more of it than this and than what is needed is of sstables that are gone. */
    private static final long MAX_WASTE = 1 << 24;
    private static final int LENGTH_AND_CHECKSUM = 2 * Integer.BYTES;

    private static final class Place
    {
        private final long start;
        private final int length;

        private Place(long start, int length)
        {
            this.start = start;
            this.length = length;
        }
    }

    @Nullable
    private final File file;
    private final Supplier<Set<String>> live;
    @Nullable
    private FileChannel channel;
    /** Whether all of it was read, or it isn't wanted any more. Until then a search waits, or it would take the rows for unknown. */
    private volatile boolean isOpened;
    /** By the identifiers of the sstable with the rows and of the one that replaces them. Changed under the lock of this object, as the file. */
    private final Map<String, Map<String, Place>> places = new ConcurrentHashMap<>();
    private long end;
    private long needed;

    /**
     * @param file {@code null} if there is no place for it, so that nothing is saved
     * @param live gives the identifiers of the sstables of the table
     */
    SavedDeadRows(@Nullable File file, Supplier<Set<String>> live)
    {
        this.file = file;
        this.live = live;
        this.isOpened = file == null;
    }

    private synchronized void openOnce()
    {
        if (isOpened)
            return;
        try
        {
            open();
            readPlaces(live.get());
            if (end - needed > MAX_WASTE)
                writeAgain();
        }
        catch (IOException e)
        {
            fail(e);
        }
        finally
        {
            isOpened = true;
        }
    }

    private void open() throws IOException
    {
        channel = FileChannel.open(file.toPath(), StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    private void fail(IOException e)
    {
        logger.warn("Can't use {}, replaced documents will be searched for again after a restart", file, e);
        close();
    }

    private void readPlaces(Set<String> live) throws IOException
    {
        long size = channel.size();
        while (end + LENGTH_AND_CHECKSUM <= size)
        {
            int length = read(end, Integer.BYTES).getInt();
            if (length < LENGTH_AND_CHECKSUM || end + length > size)
                break;
            // the rows are checked when they are used
            try (DataInputBuffer input = new DataInputBuffer(read(end + Integer.BYTES, Math.min(length - LENGTH_AND_CHECKSUM, 512)), false))
            {
                String replaced = input.readUTF();
                String newer = input.readUTF();
                if (live.contains(replaced) && live.contains(newer))
                    put(replaced, newer, new Place(end, length));
            }
            end += length;
        }
        // what was cut off by a crash
        channel.truncate(end);
    }

    private void put(String replaced, String newer, Place place)
    {
        Place before = places.computeIfAbsent(replaced, k -> new ConcurrentHashMap<>()).put(newer, place);
        needed += place.length - (before == null ? 0 : before.length);
    }

    private ByteBuffer read(long position, int length) throws IOException
    {
        ByteBuffer buffer = ByteBuffer.allocate(length);
        while (buffer.hasRemaining())
        {
            if (channel.read(buffer, position + buffer.position()) < 0)
                throw new IOException("The file ends at " + channel.size());
        }
        buffer.flip();
        return buffer;
    }

    /**
     * @return whether the sstable was compared with any other
     */
    boolean hasRowsOf(SSTableSegment segment)
    {
        if (!isOpened && file != null && file.exists())
            openOnce();
        return places.containsKey(segment.id());
    }

    /**
     * @return the rows of the first one that the other one replaces, or {@code null} if that isn't there
     */
    @Nullable
    SparseFixedBitSet read(SSTableSegment segment, SSTableSegment newer)
    {
        if (!isOpened)
            openOnce();
        // a search asks this for all pairs that nobody has compared, and must not wait for the file
        Map<String, Place> ofSegment = places.get(segment.id());
        return ofSegment == null || !ofSegment.containsKey(newer.id()) ? null : readSaved(segment, newer);
    }

    @Nullable
    private synchronized SparseFixedBitSet readSaved(SSTableSegment segment, SSTableSegment newer)
    {
        Map<String, Place> ofSegment = places.get(segment.id());
        Place place = ofSegment == null ? null : ofSegment.get(newer.id());
        if (place == null || channel == null)
            return null;
        try
        {
            ByteBuffer entry = read(place.start, place.length);
            int content = place.length - Integer.BYTES;
            if (entry.getInt(content) != (int) ChecksumType.CRC32.of(entry.array(), 0, content))
            {
                logger.warn("Wrong checksum in {} at {}", file, place.start);
                return null;
            }
            entry.position(Integer.BYTES);
            try (DataInputBuffer input = new DataInputBuffer(entry, false))
            {
                input.readUTF();
                input.readUTF();
                // identifiers can be used again
                if (input.readLong() != segment.checksum() || input.readLong() != newer.checksum())
                    return null;
                int count = input.readInt();
                if (count == 0)
                    return SSTableSegment.NO_ROWS;
                SparseFixedBitSet rows = new SparseFixedBitSet(segment.keys.rowCount());
                int row = -1;
                for (int left = count; left > 0; left--)
                {
                    row += input.readUnsignedVInt32() + 1;
                    rows.set(row);
                }
                return rows;
            }
        }
        catch (IOException e)
        {
            fail(e);
            return null;
        }
    }

    synchronized void save(SSTableSegment segment, SSTableSegment newer, SparseFixedBitSet rows, int count)
    {
        if (!isOpened && file != null && file.exists())
            openOnce();
        if (channel == null)
            return;
        try (DataOutputBuffer output = new DataOutputBuffer())
        {
            output.writeInt(0);
            output.writeUTF(segment.id());
            output.writeUTF(newer.id());
            output.writeLong(segment.checksum());
            output.writeLong(newer.checksum());
            output.writeInt(count);
            BitSetIterator iterator = new BitSetIterator(rows, 0);
            int last = -1;
            for (int row = iterator.nextDoc(); row != DocIdSetIterator.NO_MORE_DOCS; row = iterator.nextDoc())
            {
                output.writeUnsignedVInt32(row - last - 1);
                last = row;
            }
            output.writeInt(0);
            ByteBuffer entry = output.buffer();
            int length = entry.remaining();
            int content = length - Integer.BYTES;
            entry.putInt(0, length);
            entry.putInt(content, (int) ChecksumType.CRC32.of(entry.array(), entry.arrayOffset(), content));
            FileUtils.writeFully(channel, entry, end);
            Place place = new Place(end, length);
            end += length;
            put(segment.id(), newer.id(), place);
            if (end - needed > MAX_WASTE && end > 2 * needed)
                writeAgain();
        }
        catch (IOException e)
        {
            fail(e);
        }
    }

    /**
     * Leaves out what isn't needed any more.
     */
    private void writeAgain() throws IOException
    {
        File temporary = new File(file.path() + ".tmp");
        long written = 0;
        try (FileChannel target = FileChannel.open(temporary.toPath(), StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE))
        {
            for (Map<String, Place> ofSegment : places.values())
            {
                for (Map.Entry<String, Place> pair : ofSegment.entrySet())
                {
                    Place place = pair.getValue();
                    FileUtils.writeFully(target, read(place.start, place.length), written);
                    pair.setValue(new Place(written, place.length));
                    written += place.length;
                }
            }
        }
        channel.close();
        temporary.move(file);
        end = written;
        open();
    }

    /**
     * Called when an sstable leaves the table.
     */
    synchronized void forget(SSTableSegment segment)
    {
        Map<String, Place> removed = places.remove(segment.id());
        if (removed != null)
        {
            for (Place place : removed.values())
                needed -= place.length;
        }
        for (Map<String, Place> others : places.values())
        {
            Place place = others.remove(segment.id());
            needed -= place == null ? 0 : place.length;
        }
    }

    synchronized void delete()
    {
        close();
        if (file != null)
            file.deleteIfExists();
    }

    @Override
    public synchronized void close()
    {
        isOpened = true;
        FileUtils.closeQuietly(channel);
        channel = null;
    }
}
