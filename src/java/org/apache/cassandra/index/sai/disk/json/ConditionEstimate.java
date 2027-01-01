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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;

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

    public static final double UNKNOWN_ROWS = -1;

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
         * @param keys in ascending order, which are asked for one after the other
         * @return the number of rows with the key
         */
        int count(List<byte[]> keys, int index) throws IOException;
    }

    public static ConditionEstimate of(SegmentReader segment, SegmentCondition condition) throws IOException
    {
        try (SegmentCursor cursor = segment.cursor())
        {
            return of(condition, (keys, index) -> cursor.findNext(keys, index) ? cursor.count() : 0, segment.documents());
        }
    }

    public static ConditionEstimate of(MemorySearch.Shard shard, SegmentCondition condition) throws IOException
    {
        return of(condition, (keys, index) -> shard.count(keys.get(index)), shard.rowCount());
    }

    /**
     * @param condition not made of others
     * @return about how many rows match, or {@link #UNKNOWN_ROWS} if only a look-up tells
     */
    public static double rows(SegmentReader segment, TableRows tableRows, SegmentCondition condition, SearchLimit work) throws IOException
    {
        int kept = SegmentMatches.countKept(segment, condition);
        if (kept >= 0)
            return kept;
        switch (condition.kind)
        {
            case ANY_OF:
            case EXISTS:
                work.spend(SearchSteps.lookedUp(condition.lookups()));
                return of(segment, condition).share * segment.documents();
            case RANGE:
                return RowTests.estimate(segment, tableRows, List.of(condition), new int[]{ 0, segment.rowCount() }, work);
            case TEXT:
                return condition.text.hasPatterns() ? UNKNOWN_ROWS : segment.readText(text -> text.expectedRows(condition.text, work));
            default:
                return UNKNOWN_ROWS;
        }
    }

    /**
     * @param most of a range, as each of its values is counted. With more all rows count as matches
     */
    public static double rows(MemorySearch.Shard shard, SegmentCondition condition, long most, SearchLimit work) throws IOException
    {
        switch (condition.kind)
        {
            case ANY_OF:
            case EXISTS:
                work.spend(SearchSteps.LOOKUP_IN_MEMORY * condition.lookups());
                return of(shard, condition).share * shard.rowCount();
            case RANGE:
                long count = shard.countInRange(condition, most, work);
                return count > most ? shard.rowCount() : count;
            case TEXT:
                return condition.text.hasPatterns() ? UNKNOWN_ROWS : shard.expectedRows(condition.text, work);
            default:
                return UNKNOWN_ROWS;
        }
    }

    /**
     * @return about how many steps it takes to collect the rows of the ranges at paths through arrays, which is done before the first row is known. Too few if the rows have many
     * elements
     */
    public static long stepsOfRangesInArrays(SegmentReader segment, SegmentCondition condition, SearchLimit work) throws IOException
    {
        long steps = 0;
        for (SegmentCondition member : condition.members)
            steps += stepsOfRangesInArrays(segment, member, work);
        if (!condition.isRangeInArrays() || Arrays.compareUnsigned(condition.from, condition.to) >= 0)
            return steps;
        // where the range and the path begin and end, and the rows of the path
        work.spend(SearchSteps.lookedUp(5));
        long bytes = bytesOfBlocks(segment, condition.from, condition.to);
        byte[] elements = Arrays.copyOf(condition.from, SegmentKeys.endOfPath(condition.from, condition.from.length) + 2);
        long bytesOfPath = bytesOfBlocks(segment, elements, SegmentMatches.withKind(elements, SegmentKeys.LENGTH));
        double share = bytesOfPath == 0 ? 1 : (double) bytes / bytesOfPath;
        try (SegmentCursor cursor = segment.cursor())
        {
            List<byte[]> ofPath = new ArrayList<>();
            SegmentCondition.exists(SegmentKeys.path(condition.prefix)).addLookups(ofPath, List.of(segment));
            int rows = cursor.findNext(ofPath.get(0), true) ? cursor.count() : 0;
            // a key takes several bytes, and several times as many steps
            return steps + bytes + (long) (share * rows) * SearchSteps.ENTRY;
        }
    }

    private static long bytesOfBlocks(SegmentReader segment, byte[] from, byte[] to)
    {
        return segment.blockOf(to, to.length) - segment.blockOf(from, from.length);
    }

    /**
     * @param most the steps after which the exact number doesn't matter
     */
    public static long stepsOfRangesInArrays(MemorySearch.Shard shard, SegmentCondition condition, long most, SearchLimit work)
    {
        long steps = 0;
        for (SegmentCondition member : condition.members)
            steps += stepsOfRangesInArrays(shard, member, most, work);
        if (!condition.isRangeInArrays())
            return steps;
        long rows = shard.countInRange(condition, most / SearchSteps.VALUE_IN_MEMORY, work);
        return steps + (rows * SearchSteps.VALUE_IN_MEMORY < most ? rows : Math.max(rows, shard.rowCount())) * SearchSteps.VALUE_IN_MEMORY;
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
                return new ConditionEstimate((double) counts.count(List.of(SegmentMatches.withKind(condition.prefix, SegmentKeys.PATH)), 0) / documents, Kind.EXACT);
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
            shareOfOthers *= Math.max(0, 1 - (double) counts.count(keys, i) / documents);
        }
        return 1 - shareOfOthers;
    }
}
