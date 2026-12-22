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

package org.apache.cassandra.transport.messages;

import io.netty.buffer.ByteBuf;
import org.apache.cassandra.transport.ProtocolException;
import org.apache.cassandra.utils.vint.VIntCoding;

/// Netty [ByteBuf] VInt encoding and decoding helpers matching [VIntCoding] wire representation.
public final class TrieWireUtil
{
    private TrieWireUtil()
    {
    }

    public static void writeUnsignedVInt(long value, ByteBuf dest)
    {
        int size = VIntCoding.computeUnsignedVIntSize(value);
        if (size == 1)
        {
            dest.writeByte((int) value);
            return;
        }
        int extraBytes = size - 1;
        if (size == 9)
        {
            dest.writeByte(0xFF);
            dest.writeLong(value);
            return;
        }
        int firstByteMask = (~0) << (8 - extraBytes);
        dest.writeByte(firstByteMask | (int) (value >>> (extraBytes * 8)));
        for (int shift = (extraBytes - 1) * 8; shift >= 0; shift -= 8)
            dest.writeByte((int) (value >>> shift));
    }

    public static void writeUnsignedVInt32(int value, ByteBuf dest)
    {
        writeUnsignedVInt(Integer.toUnsignedLong(value), dest);
    }

    public static void writeSignedVInt(long value, ByteBuf dest)
    {
        writeUnsignedVInt(VIntCoding.encodeZigZag64(value), dest);
    }

    public static long readUnsignedVInt(ByteBuf body)
    {
        if (!body.isReadable())
            throw new ProtocolException("Unexpected end of frame while reading unsigned vint");
        int firstByte = body.readByte();
        if (firstByte >= 0)
            return firstByte;
        int extraBytes = Integer.numberOfLeadingZeros(~(firstByte << 24));
        if (body.readableBytes() < extraBytes)
            throw new ProtocolException("Truncated unsigned vint in frame");
        long retval = firstByte & (0xFF >>> extraBytes);
        for (int i = 0; i < extraBytes; i++)
            retval = (retval << 8) | (body.readByte() & 0xFFL);
        return retval;
    }

    public static int readUnsignedVInt32(ByteBuf body)
    {
        long v = readUnsignedVInt(body);
        if (v < 0 || v > Integer.MAX_VALUE)
            throw new ProtocolException("Unsigned vint32 out of range: " + v);
        return (int) v;
    }

    public static long readSignedVInt(ByteBuf body)
    {
        return VIntCoding.decodeZigZag64(readUnsignedVInt(body));
    }

    public static int sizeOfUnsignedVInt(long value)
    {
        return VIntCoding.computeUnsignedVIntSize(value);
    }

    public static int sizeOfSignedVInt(long value)
    {
        return VIntCoding.computeVIntSize(value);
    }
}
