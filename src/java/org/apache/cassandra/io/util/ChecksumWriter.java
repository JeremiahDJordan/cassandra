/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.io.util;

import java.io.DataOutput;
import java.io.IOError;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.zip.CheckedInputStream;
import java.util.zip.Checksum;

import javax.annotation.Nonnull;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.utils.ChecksumType;

import static com.google.common.base.Preconditions.checkArgument;

public class ChecksumWriter
{
    private static final Logger logger = LoggerFactory.getLogger(ChecksumWriter.class);

    private final Checksum incrementalChecksum = ChecksumType.CRC32.newInstance();
    private final DataOutput incrementalOut;
    private final Checksum fullChecksum;
    // the bytes of the last, incomplete chunk of appendChunked that are in the incremental checksum
    private int incompleteChunkLength;

    public ChecksumWriter(DataOutput incrementalOut, ChecksumType fullChecksumType)
    {
        this.incrementalOut = incrementalOut;
        this.fullChecksum = fullChecksumType.newInstance();
    }

    public void writeChunkSize(int length)
    {
        checkArgument(length > 0, "Invalid chunk size: %s", length);
        try
        {
            incrementalOut.writeInt(length);
        }
        catch (IOException e)
        {
            throw new IOError(e);
        }
    }

    // checksumIncrementalResult indicates if the checksum we compute for this buffer should itself be
    // included in the full checksum, translating to if the partial checksum is serialized along with the
    // data it checksums (in which case the file checksum as calculated by external tools would mismatch if
    // we did not include it), or independently.

    // CompressedSequentialWriters serialize the partial checksums inline with the compressed data chunks they
    // corroborate, whereas ChecksummedSequentialWriters serialize them to a different file.
    public void appendDirect(ByteBuffer bb, boolean checksumIncrementalResult)
    {
        try
        {
            ByteBuffer toAppend = bb.duplicate();
            toAppend.mark();
            incrementalChecksum.update(toAppend);
            toAppend.reset();

            int incrementalChecksumValue = (int) incrementalChecksum.getValue();
            incrementalOut.writeInt(incrementalChecksumValue);

            fullChecksum.update(toAppend);
            if (checksumIncrementalResult)
            {
                ByteBuffer byteBuffer = ByteBuffer.allocate(4);
                byteBuffer.putInt(incrementalChecksumValue);
                assert byteBuffer.arrayOffset() == 0;
                fullChecksum.update(byteBuffer.array(), 0, byteBuffer.array().length);
            }
            incrementalChecksum.reset();

        }
        catch (IOException e)
        {
            throw new IOError(e);
        }
    }

    /**
     * Append data that has a checksum for every {@code chunkSize} bytes, wherever the buffers it comes in start and end.
     * The one of the last chunk is only written by {@link #finishChunks()}.
     */
    public void appendChunked(ByteBuffer bb, int chunkSize)
    {
        fullChecksum.update(bb.duplicate());

        ByteBuffer toAppend = bb.duplicate();
        while (toAppend.position() < bb.limit())
        {
            int length = Math.min(chunkSize - incompleteChunkLength, bb.limit() - toAppend.position());
            toAppend.limit(toAppend.position() + length);
            incrementalChecksum.update(toAppend);
            incompleteChunkLength += length;
            if (incompleteChunkLength == chunkSize)
                finishChunks();
        }
    }

    /**
     * Write the checksum of the last chunk of {@link #appendChunked} if it is incomplete.
     */
    public void finishChunks()
    {
        if (incompleteChunkLength == 0)
            return;
        try
        {
            incrementalOut.writeInt((int) incrementalChecksum.getValue());
        }
        catch (IOException e)
        {
            throw new IOError(e);
        }
        incrementalChecksum.reset();
        incompleteChunkLength = 0;
    }

    /**
     * Continue {@link #appendChunked} after a chunk that has only the given data so far. The full checksum is no longer
     * valid after this, see {@link #recomputeFullChecksum}.
     */
    public void restartChunk(ByteBuffer incompleteChunk)
    {
        incrementalChecksum.reset();
        incompleteChunkLength = incompleteChunk.remaining();
        incrementalChecksum.update(incompleteChunk);
    }

    /**
    * Checksum the given buffer and append the partial checksum after its end.
    * Full checksum is updated to reflect the checksum bytes.
    *
    * Assumes the buffer has enough capacity to fit the extra 4 bytes, and leaves the buffer ready
    * for writing (i.e. setting position to 0 and limit to the input limit + 4).
    */
    public void appendToBuf(ByteBuffer bb)
    {
        incrementalChecksum.update(bb);
        bb.limit(bb.capacity());
        int incrementalChecksumValue = (int) incrementalChecksum.getValue();
        bb.putInt(incrementalChecksumValue);
        bb.flip();
        fullChecksum.update(bb);
        incrementalChecksum.reset();
        bb.flip();
    }

    public void writeFullChecksum(@Nonnull File digestFile)
    {
        writeFullChecksum(digestFile, fullChecksum.getValue());
    }

    /**
     * Read the given file and write its checksum into the digest file. This is used when a writer is reset and truncated.
     */
    public static void recomputeFullChecksum(File file, ChecksumType checksumType, @Nonnull File digestFile)
    {
        logger.info("Rescanning data file to populate digest into {} because file writer has been reset and truncated", digestFile);
        try (FileChannel fileChannel = StorageProvider.instance.writeTimeReadFileChannelFor(file);
             InputStream stream = Channels.newInputStream(fileChannel);
             CheckedInputStream checkedInputStream = new CheckedInputStream(stream, checksumType.newInstance()))
        {
            byte[] chunk = new byte[64 * 1024];
            while (checkedInputStream.read(chunk) >= 0) {}

            writeFullChecksum(digestFile, checkedInputStream.getChecksum().getValue());
        }
        catch (IOException e)
        {
            throw new FSReadError(e, file);
        }
        logger.info("Successfully recomputed checksum for {}", digestFile);
    }

    private static void writeFullChecksum(@Nonnull File digestFile, long checksum)
    {
        try (FileOutputStreamPlus fos = new FileOutputStreamPlus(digestFile))
        {
            fos.write(String.valueOf(checksum).getBytes(StandardCharsets.UTF_8));
            fos.flush();
            fos.sync();
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, digestFile);
        }
    }
}

