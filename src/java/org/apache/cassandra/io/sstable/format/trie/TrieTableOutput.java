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

package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import org.apache.cassandra.io.util.DataOutputPlus;

/// The output the tries of a [TrieTableFormat] sstable are written through. It gives the positions the readers see, which
/// for `Partitions.db` leave out what [TrieTablePartitionIndex.PageLayout] does and for a part of it kept in memory start
/// at an offset, and for `Data.db` keeps the checksum of the partition frame being written.
final class TrieTableOutput implements DataOutputPlus
{
    private final DataOutputPlus out;
    private final TrieTablePartitionIndex.PageLayout layout;
    private final long positionOffset;
    @Nullable
    private final CRC32C checksum;
    private final byte[] scratch = new byte[8];

    TrieTableOutput(DataOutputPlus out, TrieTablePartitionIndex.PageLayout layout, long positionOffset, boolean checksummed)
    {
        this.out = out;
        this.layout = layout;
        this.positionOffset = positionOffset;
        this.checksum = checksummed ? new CRC32C() : null;
    }

    void resetChecksum()
    {
        if (checksum != null)
            checksum.reset();
    }

    int checksum()
    {
        return checksum != null ? (int) checksum.getValue() : 0;
    }

    @Override
    public void write(int b) throws IOException
    {
        if (checksum != null)
            checksum.update(b);
        out.write(b);
    }

    @Override
    public void write(byte[] b) throws IOException
    {
        write(b, 0, b.length);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException
    {
        if (checksum != null)
            checksum.update(b, off, len);
        out.write(b, off, len);
    }

    @Override
    public void write(ByteBuffer buffer) throws IOException
    {
        if (checksum != null)
            checksum.update(buffer.duplicate());
        out.write(buffer);
    }

    @Override
    public void writeMostSignificantBytes(long register, int bytes) throws IOException
    {
        if (checksum == null)
            out.writeMostSignificantBytes(register, bytes);
        else
            writeBigEndian(register >>> (8 - bytes) * 8, bytes);
    }

    @Override
    public void writeBoolean(boolean v) throws IOException
    {
        write(v ? 1 : 0);
    }

    @Override
    public void writeByte(int v) throws IOException
    {
        write(v);
    }

    @Override
    public void writeShort(int v) throws IOException
    {
        writeBigEndian(v, 2);
    }

    @Override
    public void writeChar(int v) throws IOException
    {
        writeBigEndian(v, 2);
    }

    @Override
    public void writeInt(int v) throws IOException
    {
        writeBigEndian(v, 4);
    }

    @Override
    public void writeLong(long v) throws IOException
    {
        writeBigEndian(v, 8);
    }

    @Override
    public void writeFloat(float v) throws IOException
    {
        writeInt(Float.floatToIntBits(v));
    }

    @Override
    public void writeDouble(double v) throws IOException
    {
        writeLong(Double.doubleToLongBits(v));
    }

    private void writeBigEndian(long v, int bytes) throws IOException
    {
        for (int i = 0; i < bytes; ++i)
            scratch[i] = (byte) (v >>> (8 * (bytes - 1 - i)));
        write(scratch, 0, bytes);
    }

    @Override
    public void writeBytes(String s)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public void writeChars(String s)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public void writeUTF(String s)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public long position()
    {
        return layout.contentPosition(out.position()) + positionOffset;
    }

    @Override
    public boolean hasPosition()
    {
        return true;
    }
}
