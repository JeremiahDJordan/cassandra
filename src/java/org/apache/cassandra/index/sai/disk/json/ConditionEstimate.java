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

import java.io.IOException;
import java.util.List;

/**
 * The part of the documents that match a condition. To estimate it costs far less than to look the condition up.
 */
public final class ConditionEstimate
{
    public enum Kind
    {
        /** Counted, or close to it. */
        EXACT,
        /** Fewer documents can match. */
        AT_MOST,
        UNKNOWN
    }

    public final double share;
    public final Kind kind;

    ConditionEstimate(double share, Kind kind)
    {
        this.share = Math.min(1, share);
        this.kind = kind;
    }

    private interface KeyCounts
    {
        /**
         * @param key greater than the one before it
         * @return the number of rows with the key
         */
        int count(byte[] key, boolean isFirst) throws IOException;
    }

    public static ConditionEstimate of(SegmentReader segment, SegmentCondition condition) throws IOException
    {
        try (SegmentCursor cursor = segment.cursor())
        {
            return of(condition, (key, isFirst) -> cursor.findNext(key, isFirst) ? cursor.count() : 0, segment.documents());
        }
    }

    public static ConditionEstimate of(MemorySearch.Shard shard, SegmentCondition condition) throws IOException
    {
        return of(condition, (key, isFirst) -> shard.count(key), shard.rowCount());
    }

    private static ConditionEstimate of(SegmentCondition condition, KeyCounts counts, int documents) throws IOException
    {
        if (documents == 0)
            return new ConditionEstimate(0, Kind.EXACT);
        switch (condition.kind)
        {
            case ANY_OF:
                return new ConditionEstimate(shareOfKeys(condition.keys, counts, documents), Kind.EXACT);
            case EXISTS:
                return new ConditionEstimate((double) counts.count(SegmentMatches.withKind(condition.prefix, SegmentKeys.PATH), true) / documents, Kind.EXACT);
            case NOT:
                ConditionEstimate member = of(condition.members.get(0), counts, documents);
                return new ConditionEstimate(member.kind == Kind.EXACT ? 1 - member.share : 1, member.kind == Kind.EXACT ? Kind.EXACT : Kind.UNKNOWN);
            case UNION:
                double others = 1;
                boolean isKnown = true;
                for (SegmentCondition any : condition.members)
                {
                    ConditionEstimate estimate = of(any, counts, documents);
                    isKnown &= estimate.kind != Kind.UNKNOWN;
                    others *= 1 - estimate.share;
                }
                return new ConditionEstimate(isKnown ? 1 - others : 1, isKnown ? Kind.AT_MOST : Kind.UNKNOWN);
            case INTERSECTION:
                double fewest = 1;
                boolean isAnyKnown = false;
                for (SegmentCondition any : condition.members)
                {
                    ConditionEstimate estimate = of(any, counts, documents);
                    isAnyKnown |= estimate.kind != Kind.UNKNOWN;
                    fewest = Math.min(fewest, estimate.share);
                }
                return new ConditionEstimate(fewest, isAnyKnown ? Kind.AT_MOST : Kind.UNKNOWN);
            default:
                return new ConditionEstimate(1, Kind.UNKNOWN);
        }
    }

    /**
     * A document can have several of the keys, so the part is the one of keys that are spread by chance.
     */
    private static double shareOfKeys(List<byte[]> keys, KeyCounts counts, int documents) throws IOException
    {
        double shareOfOthers = 1;
        for (int i = 0; i < keys.size(); i++)
        {
            // in memory the replaced documents are counted as well
            shareOfOthers *= Math.max(0, 1 - (double) counts.count(keys.get(i), i == 0) / documents);
        }
        return 1 - shareOfOthers;
    }
}
