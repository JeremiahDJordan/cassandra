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

package org.apache.cassandra.db.tries;

import java.nio.ByteBuffer;
import java.util.Arrays;

import org.agrona.DirectBuffer;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

public class TriePathReconstructor implements Cursor.ResettingTransitionsReceiver
{
    public byte[] keyBytes = new byte[32];
    public int keyPos = 0;

    public void addPathByte(int nextByte)
    {
        if (keyPos >= keyBytes.length)
            keyBytes = Arrays.copyOf(keyBytes, keyPos * 2);
        keyBytes[keyPos++] = (byte) nextByte;
    }

    public void addPathBytes(DirectBuffer buffer, int pos, int count)
    {
        int newPos = keyPos + count;
        if (newPos > keyBytes.length)
            keyBytes = Arrays.copyOf(keyBytes, Math.max(newPos + 16, keyBytes.length * 2));
        buffer.getBytes(pos, keyBytes, keyPos, count);
        keyPos = newPos;
    }

    @Override
    public void addPathBytes(ByteBuffer buffer, int pos, int count)
    {
        int newPos = keyPos + count;
        if (newPos > keyBytes.length)
            keyBytes = Arrays.copyOf(keyBytes, Math.max(newPos + 16, keyBytes.length * 2));
        byte[] bytes = keyBytes;
        for (int i = keyPos; i < newPos; ++i)
            bytes[i] = buffer.get(pos++);
        keyPos = newPos;
    }

    /// Makes this the path to the position `next` that a cursor moved to from `previous`, whose path this is with the transitions
    /// that [Cursor#advanceMultiple] has added to it.
    public void advanceTo(long previous, long next)
    {
        if (Cursor.ascended(next, previous))
            keyPos = Math.max(0, Cursor.depth(next) - 1);
        if (Cursor.depth(next) > 0)
            addPathByte(Cursor.incomingTransition(next));
    }

    public void resetPathLength(int newLength)
    {
        keyPos = newLength;
    }

    protected int getByteToReachDepth(int depth)
    {
        return keyBytes[depth - 1] & 0xFF;
    }

    public byte[] getTrimmedPathBytes()
    {
        return Arrays.copyOf(keyBytes, keyPos);
    }

    static ByteComparable.Preencoded toByteComparable(ByteComparable.Version byteComparableVersion, byte[] bytes, int byteLength)
    {
        // Taking a copy here to make sure it does not get modified when the cursor advances.
        return ByteComparable.preencoded(byteComparableVersion, Arrays.copyOf(bytes, byteLength));
    }
}
