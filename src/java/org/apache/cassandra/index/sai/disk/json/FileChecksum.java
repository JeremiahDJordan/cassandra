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

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.NoSuchFileException;
import java.util.zip.CRC32;

import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;

/**
 * Compares a file with the checksum at its end.
 */
final class FileChecksum implements Closeable
{
    private static final int BUFFER_BYTES = 1 << 18;

    private final FileHandle file;
    private final ByteBuffer buffer = ByteBuffer.allocateDirect(BUFFER_BYTES);
    private final CRC32 checksum = new CRC32();
    /** Of the checksum. */
    private final long end;
    private long position;

    /**
     * @param file open until the end, as another one can have its name by now
     */
    private FileChecksum(FileHandle file)
    {
        this.file = file;
        this.end = file.dataLength() - Long.BYTES;
    }

    /**
     * @throws CorruptSSTableException if the file isn't as it was written
     */
    static void compare(FileHandle file) throws IOException
    {
        try
        {
            compareOnce(file);
        }
        catch (CorruptSSTableException e)
        {
            // on a remote storage a damaged transfer is more likely than a damaged file
            StorageProvider.instance.invalidateFileSystemCache(file.file());
            compareOnce(file);
        }
    }

    private static void compareOnce(FileHandle file) throws IOException
    {
        try (FileChecksum checksum = new FileChecksum(file))
        {
            checksum.compare();
        }
    }

    private void compare() throws IOException
    {
        while (position < end)
            read((int) Math.min(BUFFER_BYTES, end - position));
        if (end >= 0)
        {
            fill(Long.BYTES);
            if (buffer.getLong() == checksum.getValue())
                return;
        }
        throw new CorruptSSTableException(new IOException("The checksum of the file is another one"), file.file());
    }

    private void read(int bytes) throws IOException
    {
        fill(bytes);
        checksum.update(buffer);
    }

    private void fill(int bytes) throws IOException
    {
        buffer.clear().limit(bytes);
        try
        {
            if (file.channel.read(buffer, position) < bytes)
                throw new CorruptSSTableException(new IOException("The file ends before " + (position + bytes)), file.file());
        }
        catch (FSReadError e)
        {
            if (e.getCause() instanceof NoSuchFileException)
                throw new CorruptSSTableException(e.getCause(), file.file());
            throw e;
        }
        buffer.flip();
        position += bytes;
    }

    @Override
    public void close()
    {
        FileUtils.clean(buffer);
    }
}
