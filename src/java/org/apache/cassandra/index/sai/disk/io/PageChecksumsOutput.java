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
package org.apache.cassandra.index.sai.disk.io;

import java.io.IOException;
import java.io.UncheckedIOException;

import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.SequentialWriter;

/**
 * Writes a file with {@link PageChecksums.Output}, which keeps the checksums of its pages until {@link #discardChecksums}.
 */
public final class PageChecksumsOutput extends IndexOutputWriter
{
    private final PageChecksums.Output output;
    private final byte[] page = new byte[PageChecksums.PAGE_BYTES];
    private int length;
    /** How much of the page the output has. */
    private int written;
    private boolean isClosed;

    public PageChecksumsOutput(IndexOutputWriter file, PageChecksums.SpillFileSupplier spill)
    {
        this(file, spill, PageChecksums.DEFAULT_MAX_IN_MEMORY_CHECKSUMS);
    }

    /**
     * @param spill gives a temporary file for more checksums than {@code maxInMemory}
     */
    public PageChecksumsOutput(IndexOutputWriter file, PageChecksums.SpillFileSupplier spill, int maxInMemory)
    {
        super(file.asSequentialWriter(), file.order(), file.version());
        this.output = new PageChecksums.Output(file.asSequentialWriter(), spill, maxInMemory);
    }

    @Override
    public void writeByte(byte b) throws IOException
    {
        page[length++] = b;
        if (length == page.length)
            writePage();
    }

    @Override
    public void writeBytes(byte[] bytes, int offset, int count) throws IOException
    {
        while (count > 0)
        {
            int copied = Math.min(count, page.length - length);
            System.arraycopy(bytes, offset, page, length, copied);
            length += copied;
            offset += copied;
            count -= copied;
            if (length == page.length)
                writePage();
        }
    }

    @Override
    public void skipBytes(long length)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Not supported, as what is written to it has no checksums.
     */
    @Override
    public SequentialWriter asSequentialWriter()
    {
        throw new UnsupportedOperationException();
    }

    private void writePage() throws IOException
    {
        output.write(page, written, length - written);
        written = length;
        if (length == page.length)
        {
            length = 0;
            written = 0;
        }
    }

    @Override
    public long getFilePointer()
    {
        return output.position() + length - written;
    }

    /**
     * @return that of the whole file up to here
     */
    @Override
    public long getChecksum()
    {
        try
        {
            writePage();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        return super.getChecksum();
    }

    @Override
    public void close() throws IOException
    {
        if (isClosed)
            return;
        isClosed = true;
        try
        {
            writePage();
            output.finishData();
        }
        catch (Throwable t)
        {
            output.abort();
            throw t;
        }
        finally
        {
            // only the close() of the writer releases it for the next writer of this file name
            IndexFileUtils.invalidateChecksum(getFile());
        }
    }

    /**
     * To be called after the file was closed.
     */
    public void copyChecksumsTo(PageChecksums.Writer writer) throws IOException
    {
        output.copyChecksumsTo(writer);
    }

    /**
     * Also deletes the temporary file, and gives up the file if it wasn't closed.
     */
    public void discardChecksums()
    {
        if (!isClosed)
        {
            isClosed = true;
            IndexFileUtils.invalidateChecksum(getFile());
        }
        output.abort();
    }
}
