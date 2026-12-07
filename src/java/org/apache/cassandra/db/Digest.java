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

package org.apache.cassandra.db;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.NoSuchProviderException;

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;

import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.marshal.ValueAccessor;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.StorageCompatibilityMode;

public class Digest
{
    private static final ThreadLocal<byte[]> localBuffer = ThreadLocal.withInitial(() -> new byte[4096]);

    // The JDK's own MD5 is a HotSpot intrinsic from JDK 16; the preferred provider (Amazon Corretto) copies all input
    // to the heap and hashes it in native code at the end.
    private static final MessageDigest md5Prototype = jdkMD5();

    private final Hasher hasher;
    private final boolean digestsAsDse;
    private final MessageDigest messageDigest;
    private final boolean digestsAsDse6;
    private long inputBytes = 0;

    private static MessageDigest jdkMD5()
    {
        try
        {
            return MessageDigest.getInstance("MD5", "SUN");
        }
        catch (NoSuchAlgorithmException | NoSuchProviderException e)
        {
            return FBUtilities.newMessageDigest("MD5");
        }
    }

    private static Digest md5()
    {
        return md5(false, false);
    }

    private static Digest md5(boolean digestsAsDse, boolean digestsAsDse6)
    {
        try
        {
            return new Digest((MessageDigest) md5Prototype.clone(), digestsAsDse, digestsAsDse6);
        }
        catch (CloneNotSupportedException e)
        {
            return new Digest(FBUtilities.newMessageDigest("MD5"), digestsAsDse, digestsAsDse6);
        }
    }

    public static Digest forReadResponse()
    {
        StorageCompatibilityMode mode = StorageCompatibilityMode.current();
        return md5(mode.isDse(), mode.isDse6());
    }

    public static Digest forSchema()
    {
        return md5();
    }

    public static Digest forValidator()
    {
        // Uses a Hasher that concatenates the hash code from 2 hash functions
        // (murmur3_128) with different seeds to produce a 256 bit hashcode
        return new Digest(Hashing.concatenating(Hashing.murmur3_128(1000),
                                                Hashing.murmur3_128(2000))
                                 .newHasher());
    }

    public static Digest forRepairedDataTracking()
    {
        return new Digest(Hashing.crc32c().newHasher())
        {
            @Override
            public <V> Digest updateWithCounterContext(V context, ValueAccessor<V> accessor)
            {
                // for the purposes of repaired data tracking on the read path, exclude
                // contexts with legacy shards as these may be irrevocably different on
                // different replicas

                // see super.updateWithCounterContext + CountersTest.testEmptyContext - counter context can be empty
                if (accessor.isEmpty(context))
                    return this;

                if (CounterContext.instance().hasLegacyShards(context, accessor))
                    return this;

                return super.updateWithCounterContext(context, accessor);
            }
        };
    }

    Digest(Hasher hasher)
    {
        this.hasher = hasher;
        this.messageDigest = null;
        this.digestsAsDse = false;
        this.digestsAsDse6 = false;
    }

    private Digest(MessageDigest messageDigest, boolean digestsAsDse, boolean digestsAsDse6)
    {
        this.hasher = null;
        this.messageDigest = messageDigest;
        this.digestsAsDse = digestsAsDse;
        this.digestsAsDse6 = digestsAsDse6;
    }

    /**
     * Whether this digest follows DSE 5.1, 6.8 and 6.9: it digests the static column names only for a static row
     * that isn't empty.
     */
    public boolean digestsAsDse()
    {
        return digestsAsDse;
    }

    /**
     * Whether this digest follows DSE 6.8 and 6.9: on top of {@link #digestsAsDse()}, it leaves out partitions without
     * a deletion, static row or rows, and pads frozen UDT values with fewer fields than their type (see
     * UserType#padWithNullFields).
     */
    public boolean digestsAsDse6()
    {
        return digestsAsDse6;
    }

    private void putBytes(byte[] input, int offset, int len)
    {
        if (messageDigest != null)
            messageDigest.update(input, offset, len);
        else
            hasher.putBytes(input, offset, len);
    }

    public Digest update(byte[] input, int offset, int len)
    {
        putBytes(input, offset, len);
        inputBytes += len;
        return this;
    }

    public <V> Digest update(V input, ValueAccessor<V> accessor)
    {
        accessor.digest(input, this);
        return this;
    }

    /**
     * Update the digest with the bytes from the supplied buffer. This does
     * not modify the position of the supplied buffer, so callers are not
     * required to duplicate() the source buffer before calling
     */
    public Digest update(ByteBuffer input)
    {
        return update(input, input.position(), input.remaining());
    }

    /**
     * Update the digest with the bytes sliced from the supplied buffer. This does
     * not modify the position of the supplied buffer, so callers are not
     * required to duplicate() the source buffer before calling
     */
    public Digest update(ByteBuffer input, int pos, int len)
    {
        if (len <= 0)
            return this;

        if (input.hasArray())
        {
            byte[] b = input.array();
            int ofs = input.arrayOffset();
            putBytes(b, ofs + pos, len);
            inputBytes += len;
        }
        else
        {
            byte[] tempArray = localBuffer.get();
            while (len > 0)
            {
                int chunk = Math.min(len, tempArray.length);
                FastByteOperations.copy(input, pos, tempArray, 0, chunk);
                putBytes(tempArray, 0, chunk);
                len -= chunk;
                pos += chunk;
                inputBytes += chunk;
            }
        }
        return this;
    }

    /**
     * Update the digest with the content of a counter context.
     * Note that this skips the header entirely since the header information
     * has local meaning only, while digests are meant for comparison across
     * nodes. This means in particular that we always have:
     *  updateDigest(ctx) == updateDigest(clearAllLocal(ctx))
     */
    public <V> Digest updateWithCounterContext(V context, ValueAccessor<V> accessor)
    {
        // context can be empty due to the optimization from CASSANDRA-10657
        if (accessor.isEmpty(context))
            return this;

        int pos = CounterContext.headerLength(context, accessor);
        int len = accessor.size(context) - pos;
        accessor.digest(context, pos, len, this);
        return this;
    }

    public Digest updateWithByte(int val)
    {
        if (messageDigest != null)
        {
            byte[] buffer = localBuffer.get();
            buffer[0] = (byte) (val & 0xFF);
            return update(buffer, 0, 1);
        }

        hasher.putByte((byte) (val & 0xFF));
        inputBytes++;
        return this;
    }

    public Digest updateWithInt(int val)
    {
        if (messageDigest != null)
        {
            byte[] buffer = localBuffer.get();
            buffer[0] = (byte) ((val >>> 24) & 0xFF);
            buffer[1] = (byte) ((val >>> 16) & 0xFF);
            buffer[2] = (byte) ((val >>>  8) & 0xFF);
            buffer[3] = (byte) ((val >>> 0) & 0xFF);
            return update(buffer, 0, 4);
        }

        hasher.putByte((byte) ((val >>> 24) & 0xFF));
        hasher.putByte((byte) ((val >>> 16) & 0xFF));
        hasher.putByte((byte) ((val >>>  8) & 0xFF));
        hasher.putByte((byte) ((val >>> 0) & 0xFF));
        inputBytes += 4;
        return this;
    }

    public Digest updateWithLong(long val)
    {
        if (messageDigest != null)
        {
            byte[] buffer = localBuffer.get();
            buffer[0] = (byte) ((val >>> 56) & 0xFF);
            buffer[1] = (byte) ((val >>> 48) & 0xFF);
            buffer[2] = (byte) ((val >>> 40) & 0xFF);
            buffer[3] = (byte) ((val >>> 32) & 0xFF);
            buffer[4] = (byte) ((val >>> 24) & 0xFF);
            buffer[5] = (byte) ((val >>> 16) & 0xFF);
            buffer[6] = (byte) ((val >>>  8) & 0xFF);
            buffer[7] = (byte) ((val >>> 0) & 0xFF);
            return update(buffer, 0, 8);
        }

        hasher.putByte((byte) ((val >>> 56) & 0xFF));
        hasher.putByte((byte) ((val >>> 48) & 0xFF));
        hasher.putByte((byte) ((val >>> 40) & 0xFF));
        hasher.putByte((byte) ((val >>> 32) & 0xFF));
        hasher.putByte((byte) ((val >>> 24) & 0xFF));
        hasher.putByte((byte) ((val >>> 16) & 0xFF));
        hasher.putByte((byte) ((val >>>  8) & 0xFF));
        hasher.putByte((byte)  ((val >>> 0) & 0xFF));
        inputBytes += 8;
        return this;
    }

    public Digest updateWithBoolean(boolean val)
    {
        updateWithByte(val ? 0 : 1);
        return this;
    }

    public byte[] digest()
    {
        return messageDigest != null ? messageDigest.digest() : hasher.hash().asBytes();
    }

    public long inputBytes()
    {
        return inputBytes;
    }
}

