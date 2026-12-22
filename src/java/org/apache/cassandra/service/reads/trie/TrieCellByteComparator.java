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

package org.apache.cassandra.service.reads.trie;

import java.nio.ByteBuffer;
import java.util.Arrays;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.utils.FastByteOperations;

/// Compares cell values held as slices of trie bytes in the order of `validator.compare`, without copying them.
/// Common SAI-sortable types are compared directly on the bytes; any other type wraps the slices in heap buffers
/// sharing the trie bytes and calls the validator.
public final class TrieCellByteComparator
{
    private enum Kind
    {
        UNSIGNED_BYTES, BOOLEAN, BYTE, SHORT, INT, LONG, FLOAT, DOUBLE, UUID, TIMEUUID, GENERIC
    }

    private final AbstractType<?> validator;
    private final AbstractType<?> baseType;
    private final boolean reversed;
    private final Kind kind;

    public TrieCellByteComparator(AbstractType<?> validator)
    {
        this.validator = validator;
        this.reversed = validator instanceof ReversedType;
        this.baseType = reversed ? ((ReversedType<?>) validator).baseType : validator;
        this.kind = kindOf(baseType);
    }

    private static Kind kindOf(AbstractType<?> type)
    {
        if (type instanceof UTF8Type || type instanceof AsciiType || type instanceof BytesType
            || type instanceof SimpleDateType || type instanceof TimeType)
            return Kind.UNSIGNED_BYTES;
        if (type instanceof BooleanType)
            return Kind.BOOLEAN;
        if (type instanceof ByteType)
            return Kind.BYTE;
        if (type instanceof ShortType)
            return Kind.SHORT;
        if (type instanceof Int32Type)
            return Kind.INT;
        if (type instanceof LongType || type instanceof TimestampType)
            return Kind.LONG;
        if (type instanceof FloatType)
            return Kind.FLOAT;
        if (type instanceof DoubleType)
            return Kind.DOUBLE;
        if (type instanceof TimeUUIDType)
            return Kind.TIMEUUID;
        if (type instanceof UUIDType)
            return Kind.UUID;
        return Kind.GENERIC;
    }

    public AbstractType<?> validator()
    {
        return validator;
    }

    public int compare(byte[] a, int aOff, int aLen, byte[] b, int bOff, int bLen)
    {
        return reversed ? compareBase(b, bOff, bLen, a, aOff, aLen) : compareBase(a, aOff, aLen, b, bOff, bLen);
    }

    public int compare(ByteBuffer a, ByteBuffer b)
    {
        return reversed ? compareBase(b, a) : compareBase(a, b);
    }

    private int compareBase(ByteBuffer a, ByteBuffer b)
    {
        if (a.hasArray() && b.hasArray())
        {
            return compareBase(a.array(), a.arrayOffset() + a.position(), a.remaining(),
                               b.array(), b.arrayOffset() + b.position(), b.remaining());
        }
        if (kind == Kind.GENERIC)
            return baseType.compare(a, b);
        int aLen = a.remaining();
        int bLen = b.remaining();
        if (aLen == 0 || bLen == 0)
            return Integer.compare(aLen, bLen);
        int aOff = a.position();
        int bOff = b.position();
        switch (kind)
        {
            case UNSIGNED_BYTES:
                return FastByteOperations.compareUnsigned(a, b);
            case BOOLEAN:
                return Integer.compare(a.get(aOff) == 0 ? 0 : 1, b.get(bOff) == 0 ? 0 : 1);
            case BYTE:
                return Byte.compare(a.get(aOff), b.get(bOff));
            case SHORT:
                if (aLen != 2 || bLen != 2)
                    break;
                return Short.compare(a.getShort(aOff), b.getShort(bOff));
            case INT:
                if (aLen != 4 || bLen != 4)
                    break;
                return Integer.compare(a.getInt(aOff), b.getInt(bOff));
            case LONG:
                if (aLen != 8 || bLen != 8)
                    break;
                return Long.compare(a.getLong(aOff), b.getLong(bOff));
            case FLOAT:
                if (aLen != 4 || bLen != 4)
                    break;
                return Float.compare(Float.intBitsToFloat(a.getInt(aOff)), Float.intBitsToFloat(b.getInt(bOff)));
            case DOUBLE:
                if (aLen != 8 || bLen != 8)
                    break;
                return Double.compare(Double.longBitsToDouble(a.getLong(aOff)), Double.longBitsToDouble(b.getLong(bOff)));
            case UUID:
                if (aLen != 16 || bLen != 16)
                    break;
                return compareUUID(a.getLong(aOff), a.getLong(aOff + 8), b.getLong(bOff), b.getLong(bOff + 8));
            case TIMEUUID:
                if (aLen != 16 || bLen != 16)
                    break;
                return compareTimeUUID(a, aOff, b, bOff);
            default:
                break;
        }
        return baseType.compare(a, b);
    }

    private int compareBase(byte[] a, int aOff, int aLen, byte[] b, int bOff, int bLen)
    {
        if (kind == Kind.GENERIC)
            return baseType.compare(ByteBuffer.wrap(a, aOff, aLen), ByteBuffer.wrap(b, bOff, bLen));
        if (aLen == 0 || bLen == 0)
            return Integer.compare(aLen, bLen);

        switch (kind)
        {
            case UNSIGNED_BYTES:
                return Arrays.compareUnsigned(a, aOff, aOff + aLen, b, bOff, bOff + bLen);
            case BOOLEAN:
                return Integer.compare(a[aOff] == 0 ? 0 : 1, b[bOff] == 0 ? 0 : 1);
            case BYTE:
                return Byte.compare(a[aOff], b[bOff]);
            case SHORT:
                if (aLen != 2 || bLen != 2)
                    break;
                return Short.compare((short) ((a[aOff] << 8) | (a[aOff + 1] & 0xFF)), (short) ((b[bOff] << 8) | (b[bOff + 1] & 0xFF)));
            case INT:
                if (aLen != 4 || bLen != 4)
                    break;
                return Integer.compare(getInt(a, aOff), getInt(b, bOff));
            case LONG:
                if (aLen != 8 || bLen != 8)
                    break;
                return Long.compare(getLong(a, aOff), getLong(b, bOff));
            case FLOAT:
                if (aLen != 4 || bLen != 4)
                    break;
                return Float.compare(Float.intBitsToFloat(getInt(a, aOff)), Float.intBitsToFloat(getInt(b, bOff)));
            case DOUBLE:
                if (aLen != 8 || bLen != 8)
                    break;
                return Double.compare(Double.longBitsToDouble(getLong(a, aOff)), Double.longBitsToDouble(getLong(b, bOff)));
            case UUID:
                if (aLen != 16 || bLen != 16)
                    break;
                return compareUUID(a, aOff, b, bOff);
            case TIMEUUID:
                if (aLen != 16 || bLen != 16)
                    break;
                return compareTimeUUID(a, aOff, b, bOff);
            default:
                break;
        }
        return baseType.compare(ByteBuffer.wrap(a, aOff, aLen), ByteBuffer.wrap(b, bOff, bLen));
    }

    /// Same order as `UUIDType.compareCustom`: version, then the timestamp for time UUIDs or the unsigned most
    /// significant bits otherwise, then the unsigned least significant bits.
    private static int compareUUID(byte[] a, int aOff, byte[] b, int bOff)
    {
        return compareUUID(getLong(a, aOff), getLong(a, aOff + 8), getLong(b, bOff), getLong(b, bOff + 8));
    }

    private static int compareUUID(long msb1, long lsb1, long msb2, long lsb2)
    {
        int version1 = (int) ((msb1 >>> 12) & 0xf);
        int version2 = (int) ((msb2 >>> 12) & 0xf);
        if (version1 != version2)
            return version1 - version2;
        int c = version1 == 1
                ? Long.compare(reorderTimestampBytes(msb1), reorderTimestampBytes(msb2))
                : Long.compareUnsigned(msb1, msb2);
        if (c != 0)
            return c;
        return Long.compareUnsigned(lsb1, lsb2);
    }

    private int compareTimeUUID(ByteBuffer a, int aOff, ByteBuffer b, int bOff)
    {
        long msb1 = a.getLong(aOff);
        long msb2 = b.getLong(bOff);
        if (((msb1 >>> 12) & 0xf) != 1 || ((msb2 >>> 12) & 0xf) != 1)
            return baseType.compare(a, b);
        int c = Long.compare(reorderTimestampBytes(msb1), reorderTimestampBytes(msb2));
        if (c != 0)
            return c;
        for (int i = 8; i < 16; i++)
        {
            c = Byte.compare(a.get(aOff + i), b.get(bOff + i));
            if (c != 0)
                return c;
        }
        return 0;
    }

    /// Same order as `AbstractTimeUUIDType.compareCustom` for version 1 UUIDs: the timestamp, then the least
    /// significant bytes compared as signed bytes.
    private int compareTimeUUID(byte[] a, int aOff, byte[] b, int bOff)
    {
        long msb1 = getLong(a, aOff);
        long msb2 = getLong(b, bOff);
        if (((msb1 >>> 12) & 0xf) != 1 || ((msb2 >>> 12) & 0xf) != 1)
            return baseType.compare(ByteBuffer.wrap(a, aOff, 16), ByteBuffer.wrap(b, bOff, 16));
        int c = Long.compare(reorderTimestampBytes(msb1), reorderTimestampBytes(msb2));
        if (c != 0)
            return c;
        for (int i = 8; i < 16; i++)
        {
            c = Byte.compare(a[aOff + i], b[bOff + i]);
            if (c != 0)
                return c;
        }
        return 0;
    }

    private static long reorderTimestampBytes(long input)
    {
        return (input << 48)
               | ((input << 16) & 0xFFFF00000000L)
               | (input >>> 32);
    }

    private static int getInt(byte[] b, int off)
    {
        return ((b[off] & 0xFF) << 24) | ((b[off + 1] & 0xFF) << 16) | ((b[off + 2] & 0xFF) << 8) | (b[off + 3] & 0xFF);
    }

    private static long getLong(byte[] b, int off)
    {
        return ((long) getInt(b, off) << 32) | (getInt(b, off + 4) & 0xFFFFFFFFL);
    }
}
