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

import org.apache.cassandra.io.util.DataOutputPlus;

/// The output the index of a [TrieTableFormat] sstable is written through where its positions are not those of the output. It
/// gives the positions the readers see, which leave out what [TrieTablePartitionIndex.PageLayout] does and for a part of the
/// index kept in memory start at an offset.
final class TrieTableOutput implements DataOutputPlus
{
    private final DataOutputPlus out;
    private final TrieTablePartitionIndex.PageLayout layout;
    private final long positionOffset;

    TrieTableOutput(DataOutputPlus out, TrieTablePartitionIndex.PageLayout layout, long positionOffset)
    {
        this.out = out;
        this.layout = layout;
        this.positionOffset = positionOffset;
    }

    @Override
    public void write(int b) throws IOException
    {
        out.write(b);
    }

    @Override
    public void write(byte[] b) throws IOException
    {
        out.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException
    {
        out.write(b, off, len);
    }

    @Override
    public void write(ByteBuffer buffer) throws IOException
    {
        out.write(buffer);
    }

    @Override
    public void writeMostSignificantBytes(long register, int bytes) throws IOException
    {
        out.writeMostSignificantBytes(register, bytes);
    }

    @Override
    public void writeBoolean(boolean v) throws IOException
    {
        out.writeBoolean(v);
    }

    @Override
    public void writeByte(int v) throws IOException
    {
        out.writeByte(v);
    }

    @Override
    public void writeShort(int v) throws IOException
    {
        out.writeShort(v);
    }

    @Override
    public void writeChar(int v) throws IOException
    {
        out.writeChar(v);
    }

    @Override
    public void writeInt(int v) throws IOException
    {
        out.writeInt(v);
    }

    @Override
    public void writeLong(long v) throws IOException
    {
        out.writeLong(v);
    }

    @Override
    public void writeFloat(float v) throws IOException
    {
        out.writeFloat(v);
    }

    @Override
    public void writeDouble(double v) throws IOException
    {
        out.writeDouble(v);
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
