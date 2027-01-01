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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.ConditionEstimate;
import org.apache.cassandra.index.sai.disk.json.KeyLookups;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;

/**
 * The conditions of a query that the index is asked for. One that is dear to look up, such as a list of many values, is left to the documents when the rows that a page needs
 * can be read and judged for less, as a search reads them anyway.
 * <p>
 * Whether it costs less is asked twice, as if all pages were in memory and as if none were, because nobody knows. How many rows have to be read is an estimate, and the ones that
 * the other conditions keep can be just those that don't match. So the index is asked after all when as many rows were read as that costs.
 * <p>
 * A page in no order leaves the strings of a pattern to the documents if the index has other keys for it, as nearly all rows with these match, and to look up a string can take
 * several reads after each other. The strings are looked up after all when the page has read more rows than that explains.
 * <p>
 * All rows of a range at a path through arrays are collected before the first one is known. If that costs more than to read the rows of a page, the documents decide until as
 * many more rows were read as it costs. Used by one thread.
 */
final class ConditionChoice
{
    /** To read a row that doesn't match costs as much as to look up the strings of so many rows. */
    private static final int STRINGS_FOR_A_READ = SearchSteps.ROW_READ / SearchSteps.LOOKUP;
    /** So many rows more can be read before the strings are looked up. */
    private static final int MIN_REFUSED = 8;
    /** Whether the documents have refused a row isn't known here, so a page that wants more rows than this isn't trusted for longer. */
    private static final int MAX_ROWS_WITHOUT_STRINGS = 100;

    /**
     * How many of the pages with a row that may not match may have to be read from the disk. To read and judge it takes the same steps in any order.
     */
    enum Read
    {
        /** The rows are neighbours in the table. The index gives them in this order too, so it goes through its lists only as far as the page needs. */
        IN_NO_ORDER(1),
        /** Other searches read the first rows of an order too. */
        IN_ORDER(1),
        /** A row that has its place by its words can be anywhere in the table, so nothing of the index of its SSTable and of its data may be in memory. */
        RANKED(3);

        final int steps = SearchSteps.ROW_READ;
        private final int pages;

        Read(int pages)
        {
            this.pages = pages;
        }
    }

    /** If it isn't negative, all conditions are left to the documents until so many rows were read. */
    @VisibleForTesting
    static volatile long readsWithoutIndex = -1;

    private List<SegmentCondition> all;
    private List<SegmentCondition> lookedUp;
    /** The part of the rows that the conditions keep which are left to the documents. */
    private double share = 1;
    private long readsLeft;
    private int changes;

    /**
     * @param wanted the number of rows that a page needs
     * @param read how the search reads each row
     */
    ConditionChoice(JsonIndexView view, List<SegmentCondition> conditions, long wanted, Read read, SearchLimit work) throws IOException
    {
        this.all = conditions;
        this.lookedUp = conditions;
        if (readsWithoutIndex >= 0)
        {
            lookedUp = new ArrayList<>();
            readsLeft = readsWithoutIndex;
            return;
        }

        List<SegmentCondition> dear = new ArrayList<>();
        for (SegmentCondition condition : conditions)
        {
            if (view.lookups(List.of(condition)) > KeyLookups.MAX_CHEAP_LOOKUPS)
                dear.add(condition);
        }
        if (!dear.isEmpty())
            choose(view, dear, wanted, read, work);
        if (lookedUp == all)
            leaveToDocuments(view, wanted, read, work);
    }

    private void leaveToDocuments(JsonIndexView view, long wanted, Read read, SearchLimit work) throws IOException
    {
        long matching = Math.min(wanted, MAX_ROWS_WITHOUT_STRINGS);
        long mostSteps = matching * SearchSteps.ROW_READ;
        long refused = 0;
        List<SegmentCondition> others = new ArrayList<>(all.size());
        boolean isAnyLeft = false;
        for (SegmentCondition condition : all)
        {
            SegmentCondition other = read == Read.IN_NO_ORDER ? condition.withoutStrings() : condition;
            if (other != condition)
                refused = Math.max(refused, matching / STRINGS_FOR_A_READ + MIN_REFUSED);
            long steps = stepsOfRangesInArrays(view, condition, mostSteps, work);
            if (steps > mostSteps)
            {
                other = other.withoutRangesInArrays();
                refused += steps / SearchSteps.ROW_READ;
            }
            others.add(other);
            isAnyLeft |= other != condition;
        }
        if (!isAnyLeft)
            return;
        lookedUp = others;
        readsLeft = matching + refused;
    }

    private static long stepsOfRangesInArrays(JsonIndexView view, SegmentCondition condition, long mostSteps, SearchLimit work) throws IOException
    {
        long steps = 0;
        for (JsonIndexView.Segment segment : view.segments())
            steps += ConditionEstimate.stepsOfRangesInArrays(segment.reader, condition, work);
        for (int i = 0; i < view.shards().size(); i++)
            steps += ConditionEstimate.stepsOfRangesInArrays(view.searchedShard(i), condition, mostSteps, work);
        return steps;
    }

    private void choose(JsonIndexView view, List<SegmentCondition> dear, long wanted, Read read, SearchLimit work) throws IOException
    {
        long rows = 0;
        // each segment and each shard looks up all keys
        long stepsOfALookup = 0;
        int segments = 0;
        SegmentReader largest = null;
        for (JsonIndexView.Segment segment : view.segments())
        {
            rows += segment.rowCount();
            segments += segment.rowCount() > 0 ? 1 : 0;
            if (largest == null || segment.rowCount() > largest.rowCount())
                largest = segment.reader;
        }
        MemorySearch.Shard largestShard = null;
        for (int i = 0; i < view.shards().size(); i++)
        {
            MemorySearch.Shard shard = view.searchedShard(i);
            rows += shard.rowCount();
            stepsOfALookup += shard.rowCount() > 0 ? SearchSteps.LOOKUP_IN_MEMORY : 0;
            if (largestShard == null || shard.rowCount() > largestShard.rowCount())
                largestShard = shard;
        }
        if (rows == 0)
            return;
        stepsOfALookup += (long) segments * SearchSteps.LOOKUP_IN_ORDER;
        boolean isMostOnDisk = largestShard == null || largest != null && largest.rowCount() >= largestShard.rowCount();

        List<SegmentCondition> others = new ArrayList<>(all);
        if (isMostOnDisk)
            askForLookups(view, largest, dear, work);
        double steps = 0;
        double pages = 0;
        double shareOfOthers = 1;
        for (SegmentCondition condition : all)
        {
            ConditionEstimate estimate = isMostOnDisk ? ConditionEstimate.of(largest, condition) : ConditionEstimate.of(largestShard, condition);
            work.spend(SearchSteps.lookedUp(condition.lookups()));
            if (!dear.contains(condition))
            {
                if (estimate.kind != ConditionEstimate.Kind.UNKNOWN)
                    shareOfOthers = Math.min(shareOfOthers, estimate.share);
            }
            else if (estimate.kind != ConditionEstimate.Kind.UNKNOWN)
            {
                others.remove(condition);
                share *= estimate.share;
                steps += (double) condition.lookups() * stepsOfALookup;
                if (read != Read.IN_NO_ORDER)
                    steps += estimate.share * rows * SearchSteps.ENTRY;
                pages += (double) condition.lookups() * segments;
            }
        }
        readsLeft = (long) (steps / SearchSteps.ROW_READ);
        // the largest one has nothing of it, so nothing is known about the others
        if (share == 0 || shareOfOthers == 0)
            return;
        double reads = Math.min(shareOfOthers * rows, wanted / share);
        boolean isCheaperInMemory = reads <= readsLeft;
        boolean isCheaperFromDisk = reads * (SearchSteps.ROW_READ + read.pages * SearchSteps.PAGE_READ) <= steps + pages * SearchSteps.PAGE_READ;
        if (others.size() < all.size() && isCheaperInMemory && isCheaperFromDisk)
            lookedUp = others;
    }

    /**
     * The other segments are only asked for the conditions that the search looks up in any case.
     */
    private void askForLookups(JsonIndexView view, SegmentReader largest, List<SegmentCondition> dear, SearchLimit work)
    {
        List<SegmentReader> segments = new ArrayList<>();
        for (JsonIndexView.Segment segment : view.segments())
        {
            if (segment.rowCount() > 0)
                segments.add(segment.reader);
        }
        List<SegmentCondition> cheap = new ArrayList<>(all);
        cheap.removeAll(dear);
        KeyLookups.askForConditions(segments, cheap, work);
        KeyLookups.askForConditions(List.of(largest), dear, work);
    }

    /**
     * @return those that the index is asked for
     */
    List<SegmentCondition> lookedUp()
    {
        return lookedUp;
    }

    boolean looksUpAll()
    {
        return lookedUp == all;
    }

    /**
     * @return about how many rows have to be read for so many that match
     */
    int reads(int wanted)
    {
        // no more than will be read with these conditions
        return lookedUp == all ? wanted : (int) Math.max(wanted, Math.min(Integer.MAX_VALUE, Math.min(readsLeft, wanted / share)));
    }

    /**
     * To be called before each row is read.
     *
     * @return whether {@link #lookedUp} has changed, so that the search has to go on from its place with the other conditions
     */
    boolean read()
    {
        return readsLeft-- <= 0 && lookUpAll();
    }

    /**
     * For a search that is about to read many rows at once.
     *
     * @return whether {@link #lookedUp} has changed
     */
    boolean lookUpAll()
    {
        boolean isChanged = lookedUp != all;
        lookedUp = all;
        if (isChanged)
            changed();
        return isChanged;
    }

    /**
     * Goes on with other conditions that the same rows match.
     */
    void replaceAll(List<SegmentCondition> conditions)
    {
        all = conditions;
        lookedUp = all;
        changed();
    }

    /**
     * To be called when the conditions themselves have changed.
     */
    void changed()
    {
        changes++;
    }

    /**
     * @return how many times what is looked up has changed, after which a walk goes on from its place with the other conditions
     */
    int changes()
    {
        return changes;
    }
}
