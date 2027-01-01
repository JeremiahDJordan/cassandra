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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.query.SortOrder;

/**
 * The keys with the values at the path of a sort that the ranges of its filter leave.
 */
final class SortedKeys
{
    static final byte[][] UNORDERED = { { SegmentKeys.NULL }, { SegmentKeys.OBJECT }, { SegmentKeys.ARRAY } };

    private final byte[] prefix;
    /** The first key that can be there, and the first one after them. */
    byte[] from;
    byte[] end;

    /**
     * @param prefix of the values at the path
     */
    SortedKeys(byte[] prefix)
    {
        this.prefix = prefix;
        this.from = prefix;
        this.end = SegmentMatches.withKind(prefix, (byte) (SegmentKeys.VALUE + 1));
    }

    static SortedKeys of(byte[] prefix, List<SegmentCondition> conditions)
    {
        SortedKeys keys = new SortedKeys(prefix);
        for (SegmentCondition condition : conditions)
            keys.narrow(condition);
        return keys;
    }

    /**
     * @param condition one that all rows have to match
     */
    void narrow(SegmentCondition condition)
    {
        if (condition.isRangeAt(prefix))
        {
            narrow(condition.from, condition.to);
        }
        else if (condition.kind == SegmentCondition.Kind.INTERSECTION)
        {
            for (SegmentCondition member : condition.members)
                narrow(member);
        }
    }

    void narrow(byte[] first, byte[] afterLast)
    {
        from = greater(from, first);
        end = lesser(end, afterLast);
    }

    /**
     * @return whether the condition is a range at the path, or that the path is there
     */
    boolean isAbout(SegmentCondition condition)
    {
        return condition.isRangeAt(prefix) || condition.isExistsAt(prefix);
    }

    boolean isAtPath(byte[] key)
    {
        return key.length > prefix.length && Arrays.equals(key, 0, prefix.length, prefix, 0, prefix.length);
    }

    boolean isNarrowed()
    {
        return from != prefix;
    }

    boolean isEmpty()
    {
        return Arrays.compareUnsigned(from, end) >= 0;
    }

    /**
     * @param value of a row at the path, without the prefix
     */
    boolean hasValue(byte[] value)
    {
        return !isNarrowed() || compareValue(value, from) >= 0 && compareValue(value, end) < 0;
    }

    private int compareValue(byte[] value, byte[] key)
    {
        return Arrays.compareUnsigned(value, 0, value.length, key, prefix.length, key.length);
    }

    /**
     * @param a {@code null} for a document that lacks the path, which comes first in ascending order
     */
    static int compareValues(@Nullable byte[] a, @Nullable byte[] b, boolean isDescending)
    {
        int order = a == null || b == null ? Boolean.compare(a != null, b != null) : Arrays.compareUnsigned(a, b);
        return isDescending ? -order : order;
    }

    static int compareValues(@Nullable byte[] a, @Nullable byte[] b, boolean isDescending, @Nullable SortOrder.Missing missing)
    {
        if (missing == null || a != null && b != null)
            return compareValues(a, b, isDescending);
        return missing == SortOrder.Missing.FIRST ? Boolean.compare(a != null, b != null) : Boolean.compare(b != null, a != null);
    }

    /** The keys of the missing group within the range. */
    List<byte[]> unordered()
    {
        List<byte[]> keys = new ArrayList<>(UNORDERED.length);
        for (byte[] value : UNORDERED)
            if (hasValue(value))
                keys.add(SegmentKeys.key(prefix, value));
        return keys;
    }

    static byte[] greater(byte[] a, byte[] b)
    {
        return Arrays.compareUnsigned(a, b) >= 0 ? a : b;
    }

    static byte[] lesser(byte[] a, byte[] b)
    {
        return Arrays.compareUnsigned(a, b) <= 0 ? a : b;
    }
}
