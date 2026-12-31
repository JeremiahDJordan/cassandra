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

package org.apache.cassandra.service.reads.sorted;

import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.util.CheckedInput;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteArrayUtil;

/**
 * Where a row is in the order of a sorted query.
 */
public final class SortedPlace
{
    private static final Comparator<SortedPlace> ASCENDING = (left, right) -> {
        int order = Arrays.compareUnsigned(left.sortKey, right.sortKey);
        return order != 0 ? order : left.key.compareTo(right.key);
    };
    private static final Comparator<SortedPlace> DESCENDING = (left, right) -> {
        int order = Arrays.compareUnsigned(right.sortKey, left.sortKey);
        return order != 0 ? order : left.key.compareTo(right.key);
    };

    /** The {@link org.apache.cassandra.index.json.model.Encodings#sortKey} of the value, or that of the {@link #scoreKey score}. */
    public final byte[] sortKey;
    public final RowKey key;

    public SortedPlace(byte[] sortKey, RowKey key)
    {
        this.sortKey = sortKey;
        this.key = key;
    }

    /**
     * @return the sort key of a row with this score in an ascending order, which begins with the best score
     */
    public static byte[] scoreKey(float score)
    {
        int bits = Float.floatToIntBits(score);
        return ByteArrayUtil.bytes(bits < 0 ? bits : bits ^ Integer.MAX_VALUE);
    }

    /**
     * @return the score that a sort key was made from
     */
    public static float score(byte[] scoreKey)
    {
        int bits = ByteArrayUtil.getInt(scoreKey);
        return Float.intBitsToFloat(bits < 0 ? bits : bits ^ Integer.MAX_VALUE);
    }

    /**
     * Tokens and keys are ascending in both directions.
     */
    public static Comparator<SortedPlace> comparator(boolean isDescending)
    {
        return isDescending ? DESCENDING : ASCENDING;
    }

    public void serialize(DataOutputPlus out) throws IOException
    {
        ByteArrayUtil.writeWithVIntLength(sortKey, out);
        key.serialize(out);
    }

    public static SortedPlace deserialize(DataInputPlus in) throws IOException
    {
        return deserialize(in, DatabaseDescriptor.getPartitioner());
    }

    public static SortedPlace deserialize(DataInputPlus in, IPartitioner partitioner) throws IOException
    {
        byte[] sortKey = CheckedInput.readBytes(in, DatabaseDescriptor.getInternodeMaxMessageSizeInBytes());
        return new SortedPlace(sortKey, RowKey.deserialize(in, partitioner));
    }

    public long serializedSize()
    {
        return ByteArrayUtil.serializedSizeWithVIntLength(sortKey) + key.serializedSize();
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof SortedPlace
               && Arrays.equals(sortKey, ((SortedPlace) other).sortKey)
               && key.equals(((SortedPlace) other).key);
    }

    @Override
    public int hashCode()
    {
        return 31 * Arrays.hashCode(sortKey) + key.hashCode();
    }
}
