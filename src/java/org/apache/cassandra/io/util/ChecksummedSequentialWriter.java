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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.Optional;

import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.utils.ChecksumType;

public class ChecksummedSequentialWriter extends SequentialWriter
{
    private static final SequentialWriterOption CRC_WRITER_OPTION = SequentialWriterOption.newBuilder()
                                                                                          .bufferSize(8 * 1024)
                                                                                          .build();

    private final SequentialWriter crcWriter;
    private final DataPosition firstChecksum;
    private final ChecksumType checksumType;
    private ChecksumWriter crcMetadata;
    private final Optional<File> digestFile;

    // whether flushed data that has checksums was truncated
    private boolean recomputeChecksums = false;

    public ChecksummedSequentialWriter(File file, File crcPath, File digestFile, ChecksumType checksumType, SequentialWriterOption option)
    {
        super(file, option);
        crcWriter = new SequentialWriter(crcPath, CRC_WRITER_OPTION);
        crcMetadata = new ChecksumWriter(crcWriter, checksumType);
        crcMetadata.writeChunkSize(buffer.capacity());
        firstChecksum = crcWriter.mark();
        this.checksumType = checksumType;
        this.digestFile = Optional.ofNullable(digestFile);
    }

    public ChecksummedSequentialWriter(File file, File crcPath, SequentialWriterOption option)
    {
        this(file, crcPath, null, ChecksumType.CRC32, option);
    }

    @Override
    protected void flushData()
    {
        super.flushData();
        ByteBuffer toAppend = buffer.duplicate();
        toAppend.position(0);
        toAppend.limit(buffer.position());
        crcMetadata.appendDirect(toAppend, false);
    }

    @Override
    public void resetAndTruncate(DataPosition mark)
    {
        long flushed = getLastFlushOffset();
        super.resetAndTruncate(mark);
        if (current() < flushed)
            recomputeChecksums = true;
    }

    /**
     * Writes the checksums of all chunks again. After a truncation, the data isn't flushed at the chunk boundaries that
     * {@link DataIntegrityMetadata.ChecksumValidator} expects.
     */
    private void recomputeChecksums()
    {
        crcWriter.resetAndTruncate(firstChecksum);
        crcMetadata = new ChecksumWriter(crcWriter, checksumType);
        ByteBuffer chunk = ByteBuffer.allocate(buffer.capacity());
        try (FileChannel channel = StorageProvider.instance.writeTimeReadFileChannelFor(getFile()))
        {
            int read;
            do
            {
                read = channel.read(chunk);
                if (chunk.position() > 0 && (read < 0 || !chunk.hasRemaining()))
                {
                    chunk.flip();
                    crcMetadata.appendDirect(chunk, false);
                    chunk.clear();
                }
            }
            while (read >= 0);
        }
        catch (IOException e)
        {
            throw new FSReadError(e, getFile());
        }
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
            if (recomputeChecksums)
                recomputeChecksums();
            digestFile.ifPresent(crcMetadata::writeFullChecksum);
            crcWriter.prepareToCommit();
        }
    }

    @Override
    protected SequentialWriter.TransactionalProxy txnProxy()
    {
        return new TransactionalProxy();
    }
}
