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

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.Optional;
import javax.annotation.Nullable;

import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.utils.ChecksumType;

public class ChecksummedSequentialWriter extends SequentialWriter
{
    private static final SequentialWriterOption CRC_WRITER_OPTION = SequentialWriterOption.newBuilder()
                                                                                          .bufferSize(8 * 1024)
                                                                                          .build();

    private final SequentialWriter crcWriter;
    private final ChecksumWriter crcMetadata;
    private final int crcChunkSize;
    private final Optional<File> digestFile;
    private final ChecksumType checksumType;
    private boolean recomputeDigest;
    private boolean crcFileComplete;

    /**
     * @param crcChunkSize the size of the parts of the file that {@code crcPath} has a checksum for each
     */
    public ChecksummedSequentialWriter(File file, File crcPath, int crcChunkSize, File digestFile, ChecksumType checksumType, SequentialWriterOption option)
    {
        super(file, option);
        crcWriter = new SequentialWriter(crcPath, CRC_WRITER_OPTION);
        crcMetadata = new ChecksumWriter(crcWriter, checksumType);
        crcMetadata.writeChunkSize(crcChunkSize);
        this.crcChunkSize = crcChunkSize;
        this.digestFile = Optional.ofNullable(digestFile);
        this.checksumType = checksumType;
    }

    public ChecksummedSequentialWriter(File file, File crcPath, SequentialWriterOption option)
    {
        this(file, crcPath, option.bufferSize(), null, ChecksumType.CRC32, option);
    }

    @Override
    protected void flushData()
    {
        super.flushData();
        ByteBuffer toAppend = buffer.duplicate();
        toAppend.position(0);
        toAppend.limit(buffer.position());
        crcMetadata.appendChunked(toAppend, crcChunkSize);
    }

    @Override
    public void truncate(long toSize)
    {
        super.truncate(toSize);

        ByteBuffer incompleteChunk = ByteBuffer.allocate((int) (toSize % crcChunkSize));
        long chunkStart = toSize - incompleteChunk.capacity();
        if (incompleteChunk.hasRemaining())
        {
            try (FileChannel readChannel = StorageProvider.instance.writeTimeReadFileChannelFor(file))
            {
                while (incompleteChunk.hasRemaining() && readChannel.read(incompleteChunk, chunkStart + incompleteChunk.position()) >= 0) {}
                if (incompleteChunk.hasRemaining())
                    throw new EOFException("EOF at " + (chunkStart + incompleteChunk.position()) + " after truncation to " + toSize);
            }
            catch (IOException e)
            {
                throw new FSReadError(e, file);
            }
        }
        incompleteChunk.flip();
        crcWriter.resetAndTruncate(new BufferedFileWriterMark(Integer.BYTES + chunkStart / crcChunkSize * Integer.BYTES));
        crcMetadata.restartChunk(incompleteChunk);
        recomputeDigest = true;
    }

    /**
     * @return the file with the checksums once it is written, or null before that
     */
    @Nullable
    public File completeCrcFile()
    {
        return crcFileComplete ? crcWriter.getFile() : null;
    }

    protected class TransactionalProxy extends SequentialWriter.TransactionalProxy
    {
        @Override
        protected Throwable doCommit(Throwable accumulate)
        {
            return super.doCommit(crcWriter.commit(accumulate));
        }

        @Override
        protected Throwable doAbort(Throwable accumulate)
        {
            return super.doAbort(crcWriter.abort(accumulate));
        }

        @Override
        protected void doPrepare()
        {
            syncInternal();
            crcMetadata.finishChunks();
            if (recomputeDigest)
                digestFile.ifPresent(digest -> ChecksumWriter.recomputeFullChecksum(file, checksumType, digest));
            else
                digestFile.ifPresent(crcMetadata::writeFullChecksum);
            crcWriter.prepareToCommit();
            crcFileComplete = true;
        }
    }

    @Override
    protected SequentialWriter.TransactionalProxy txnProxy()
    {
        return new TransactionalProxy();
    }
}
