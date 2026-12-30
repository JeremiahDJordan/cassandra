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

package org.apache.cassandra.io.util;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayDeque;
import javax.annotation.Nullable;

import org.apache.cassandra.utils.Throwables;

/// The last few chunks a scan or the read of a partition has read from a file, shared by all the readers it opens, so that
/// it reads each chunk only once although it opens several. The chunk cache is bypassed.
///
/// All the readers must be used by one thread at a time. They keep working after [#close], but share nothing then.
public final class ChunkWindow implements RebuffererFactory, Rebufferer
{
    private static final int SIZE = 8;

    private final RebuffererFactory source;
    private final boolean checksContent;
    /// The most recently used first.
    private final Chunk[] chunks = new Chunk[SIZE];
    private final ArrayDeque<Rebufferer> idleReaders = new ArrayDeque<>(SIZE);
    /// Set if the source shares its data between readers itself.
    @Nullable
    private Rebufferer sharedReader;
    private boolean closed;

    public ChunkWindow(RebuffererFactory source)
    {
        this(source, false);
    }

    private ChunkWindow(RebuffererFactory source, boolean checksContent)
    {
        this.source = source;
        this.checksContent = checksContent;
    }

    /// A window that never says that its data was checked with its checksums, so that whoever reads it checks all of it.
    public static ChunkWindow checkingContent(RebuffererFactory source)
    {
        return new ChunkWindow(source, true);
    }

    public RandomAccessReader createReader()
    {
        return new RandomAccessReader(this, ByteOrder.BIG_ENDIAN, EMPTY);
    }

    private final class Chunk implements BufferHolder
    {
        private final Rebufferer reader;
        private final BufferHolder data;
        private final int length;
        private int references = 1;

        private Chunk(Rebufferer reader, BufferHolder data)
        {
            this.reader = reader;
            this.data = data;
            this.length = data.buffer().limit();
        }

        private boolean contains(long position)
        {
            return position >= data.offset() && position < data.offset() + length;
        }

        @Override
        public ByteBuffer buffer()
        {
            return data.buffer();
        }

        @Override
        public long offset()
        {
            return data.offset();
        }

        @Override
        public boolean isCrcVerified()
        {
            return !checksContent && data.isCrcVerified();
        }

        @Override
        public void release()
        {
            if (--references > 0)
                return;
            data.release();
            if (closed)
                reader.closeReader();
            else
                idleReaders.push(reader);
        }
    }

    @Override
    public BufferHolder rebuffer(long position)
    {
        if (sharedReader != null)
            return sharedReader.rebuffer(position);

        for (int i = 0; i < SIZE && chunks[i] != null; i++)
        {
            Chunk chunk = chunks[i];
            if (!chunk.contains(position))
                continue;
            System.arraycopy(chunks, 0, chunks, 1, i);
            chunks[0] = chunk;
            chunk.references++;
            return chunk;
        }

        Rebufferer reader = idleReaders.isEmpty() ? source.instantiateUncachedRebufferer() : idleReaders.pop();
        if (!checksContent && reader.supportsConcurrentHolders())
        {
            sharedReader = reader;
            return reader.rebuffer(position);
        }
        Chunk chunk;
        try
        {
            chunk = new Chunk(reader, reader.rebuffer(position));
        }
        catch (Throwable t)
        {
            Throwables.perform(t, reader::closeReader);
            throw t;
        }
        if (!closed)
        {
            Chunk evicted = chunks[SIZE - 1];
            System.arraycopy(chunks, 0, chunks, 1, SIZE - 1);
            chunks[0] = chunk;
            chunk.references++;
            if (evicted != null)
                evicted.release();
        }
        return chunk;
    }

    /// Writes the data from `start` to `end` to `out`, which is the only one that can throw the exception.
    public void copyTo(long start, long end, DataOutputPlus out) throws IOException
    {
        for (long position = start; position < end; )
        {
            BufferHolder chunk = rebuffer(position);
            try
            {
                ByteBuffer buffer = chunk.buffer();
                buffer.position((int) (position - chunk.offset()));
                buffer.limit((int) Math.min(buffer.limit(), end - chunk.offset()));
                position += buffer.remaining();
                out.write(buffer);
            }
            finally
            {
                chunk.release();
            }
        }
    }

    @Override
    public Rebufferer instantiateRebufferer(boolean isScan)
    {
        return this;
    }

    @Override
    public boolean supportsConcurrentHolders()
    {
        return true;
    }

    @Override
    public boolean retainsChunks()
    {
        return sharedReader == null;
    }

    @Override
    public boolean supportsConcurrentHolders(boolean isScan)
    {
        return true;
    }

    @Override
    public RebuffererFactory verifying()
    {
        return source.verifying();
    }

    @Override
    public RebuffererFactory verifyingSmallestChunks()
    {
        return source.verifyingSmallestChunks();
    }

    @Override
    public RebuffererFactory withoutChecksums()
    {
        return source.withoutChecksums();
    }

    /// Closing one of the readers does not affect the others.
    @Override
    public void closeReader()
    {
    }

    @Override
    public void close()
    {
        if (closed)
            return;
        closed = true;
        Throwable failure = null;
        for (int i = 0; i < SIZE; i++)
        {
            Chunk chunk = chunks[i];
            chunks[i] = null;
            if (chunk != null)
                failure = Throwables.perform(failure, chunk::release);
        }
        while (!idleReaders.isEmpty())
            failure = Throwables.perform(failure, idleReaders.pop()::closeReader);
        if (sharedReader != null)
            failure = Throwables.perform(failure, sharedReader::closeReader);
        Throwables.maybeFail(failure);
    }

    @Override
    public int chunkSize()
    {
        return source.chunkSize();
    }

    @Override
    public void invalidateIfCached(long position)
    {
        source.invalidateIfCached(position);
    }

    @Override
    public ChannelProxy channel()
    {
        return source.channel();
    }

    @Override
    public long fileLength()
    {
        return source.fileLength();
    }

    @Override
    public double getCrcCheckChance()
    {
        return source.getCrcCheckChance();
    }

    @Override
    public long adjustPosition(long position)
    {
        return source.adjustPosition(position);
    }

    @Override
    public long positionForSkip(long currentPosition, int bytesToSkip)
    {
        return source.positionForSkip(currentPosition, bytesToSkip);
    }

    @Override
    public long remainingBytes(long position)
    {
        return source.remainingBytes(position);
    }
}
