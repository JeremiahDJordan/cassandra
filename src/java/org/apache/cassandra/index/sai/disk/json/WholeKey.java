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

import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.apache.cassandra.utils.ByteArrayUtil;

/**
 * The place of a row in the order of its table as bytes that compare as unsigned ones: the token, the key of the partition and the clustering, one after the other.
 * The token and the key alone are the start of the partition, before all of its rows.
 * <p>
 * In the key a zero is followed by a one, and two zeros end it, so that a key comes before the longer ones that begin with it.
 */
final class WholeKey
{
    private static final byte ZERO = 0;
    private static final byte OF_KEY = 1;
    private static final byte END_OF_KEY = 0;

    private WholeKey()
    {
    }

    /**
     * @param key {@code null} for the place before all rows with the token
     * @param clustering in its byte-comparable form, {@code null} for the start of the partition
     */
    static void set(ByteCollector place, long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering)
    {
        place.length = 0;
        putToken(place, token);
        if (key == null)
            return;
        putKey(place, key);
        if (clustering != null)
            place.putCopy(clustering);
    }

    static void set(ByteCollector place, long token, byte[] key, int keyFrom, int keyEnd, @Nullable ByteBuffer clustering)
    {
        place.length = 0;
        putToken(place, token);
        putKey(place, key, keyFrom, keyEnd);
        if (clustering != null)
            place.putCopy(clustering);
    }

    static void set(ByteCollector place, long token, byte[] key, int keyFrom, int keyEnd, @Nullable byte[] clustering, int clFrom, int clEnd)
    {
        place.length = 0;
        putToken(place, token);
        putKey(place, key, keyFrom, keyEnd);
        if (clustering != null)
            place.put(clustering, clFrom, clEnd - clFrom);
    }

    /**
     * Sets the place after all rows of a partition, which is before every other partition that comes later.
     */
    static void setAfter(ByteCollector place, long token, ByteBuffer key)
    {
        set(place, token, key, null);
        place.bytes[place.length - 1] = OF_KEY;
    }

    static void setAfter(ByteCollector place, long token, byte[] key, int keyFrom, int keyEnd)
    {
        set(place, token, key, keyFrom, keyEnd, null);
        place.bytes[place.length - 1] = OF_KEY;
    }

    private static void putToken(ByteCollector place, long token)
    {
        place.reserve(Long.BYTES);
        ByteArrayUtil.putLong(place.bytes, place.length, token ^ Long.MIN_VALUE);
        place.length += Long.BYTES;
    }

    static void putKey(ByteCollector place, ByteBuffer key)
    {
        putKey(place, key, key.position(), key.limit());
    }

    static void putKey(ByteCollector place, ByteBuffer key, int from, int end)
    {
        place.reserve(2 * (end - from) + 2);
        for (int i = from; i < end; i++)
        {
            byte next = key.get(i);
            place.bytes[place.length++] = next;
            if (next == ZERO)
                place.bytes[place.length++] = OF_KEY;
        }
        place.bytes[place.length++] = ZERO;
        place.bytes[place.length++] = END_OF_KEY;
    }

    static void putKey(ByteCollector place, byte[] key, int from, int end)
    {
        place.reserve(2 * (end - from) + 2);
        for (int i = from; i < end; i++)
        {
            byte next = key[i];
            place.bytes[place.length++] = next;
            if (next == ZERO)
                place.bytes[place.length++] = OF_KEY;
        }
        place.bytes[place.length++] = ZERO;
        place.bytes[place.length++] = END_OF_KEY;
    }

    /**
     * @return the token of a place, which has at least that
     */
    static long token(byte[] place)
    {
        return ByteArrayUtil.getLong(place) ^ Long.MIN_VALUE;
    }
}
