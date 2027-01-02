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

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.collect.Iterables;
import com.google.common.hash.HashCode;

import org.agrona.collections.IntArrayList;

import org.apache.cassandra.index.json.search.FilterTooLargeException;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.v1.postings.MergePostingList;
import org.apache.cassandra.index.json.text.FilterCache;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextMatches;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PageAware;
import org.apache.lucene.util.FixedBitSet;

/**
 * The rows of one segment on disk that match a condition: their number, a list of them, and a test of given rows. What a
 * query doesn't ask for isn't read.
 */
final class SegmentMatches implements Closeable
{
    /** So many rows of many lists are marked in a set of bits in the time of a look for one row in a list. */
    private static final int ROWS_MARKED_FOR_ONE_TESTED = 128;
    /** So many rows with words are read in the time in which the words are opened again. */
    private static final int ROWS_FOR_OPENING_WORDS = 256;
    /** So many are marked in the time that a search for words needs for one that it finds and that doesn't match. */
    private static final int ROWS_MARKED_FOR_ONE_DROPPED = 2;
    /** Of a range whose values are in one block. */
    private static final int MAX_ROWS_COLLECTED_AT_ONCE = 4096;
    /** The rows of a range are collected, which costs so many times more than to read those of a list. */
    private static final double COST_OF_RANGE = 1.7;
    /** Of a path with more values the rows of each aren't compared with those of another path. */
    private static final int MAX_VALUES_COMPARED = 64;
    /** So many are looked for in one segment, about. */
    static final int ROWS_FOR_A_PAGE = 64;
    /** So many blocks of words can be gone through for a pattern in the time that it takes to read a row and compare its document. */
    private static final int BLOCKS_FOR_ONE_ROW = 4;
    /** More rows are never left to be read, as the number of those that match tells how to search for words. */
    private static final int MAX_ROWS_LEFT = 1000;
    /** To read so many rows and compare their documents costs less than to go through the keys or words of a pattern or of a range of elements. */
    static final int MAX_ROWS_WITHOUT_WALK = 64;
    /** If more rows than one of so many are left out, they aren't taken off a count one by one. */
    private static final int ROWS_FOR_ONE_LEFT_OUT = 16;
    /** So many rows are tested at once by the members of an intersection. */
    private static final int MAX_BATCH = 1024;

    /** What it costs to go to a run in one list, in entries of a list that are read. */
    private static final int ENTRIES_FOR_A_JUMP = 64;

    private final SegmentReader segment;
    /** {@link SegmentCondition#kept} if its rows are. */
    private SegmentCondition condition;
    /** The one of the search, which can be another one. */
    private final SegmentCondition wanted;
    /** Where the rows are looked for, {@code null} for the whole segment. The other rows that match are found all the same. */
    @Nullable
    private final RowRuns runs;
    /** Of the search, for the lists. */
    @Nullable
    private final SearchLimit work;

    /** Of the keys that are there; the ranks of those that are values at the path. */
    private final List<KeyRows> lists = new ArrayList<>();
    private final List<KeyRows> elements = new ArrayList<>();
    /** The first and the last one that was found. */
    @Nullable
    private byte[] firstKey;
    @Nullable
    private byte[] key;
    /** The blocks with the first and the last value of a range, and their ranks. */
    private long firstBlock;
    private long lastBlock;
    private int firstRank;
    private int lastRank;

    /** Whether the rows are kept for other searches as soon as they are collected. */
    private boolean areRowsWanted;

    /** How many rows match at most, in a range about. */
    private long count;
    /** Of all lists; a row can be in several. */
    private long entries;
    @Nullable
    private SegmentReader.RankColumn column;
    private boolean hasNoColumn;
    /** The rows of a range, of elements or of words. */
    @Nullable
    private RowSet collected;
    /** For what the filter can hold. */
    private boolean areTooMany;
    /** Whether they are given up when another part of the filter needs the memory. */
    private boolean canDrop;
    /** How many rows were tested, for a condition with many lists in each of them. */
    private long tested;
    /** How many rows will be tested in no order, about, 0 if they come in ascending order. */
    private long testsInAnyOrder;
    /** How many rows a page tests until it is full, about and in ascending order, 0 if that isn't known. */
    private long testsForPage;
    /** How many rows are read, about. */
    private long rowsForPage = ROWS_FOR_A_PAGE;
    /** Of a condition with many lists: all rows, or those from the last one that was tested on. */
    @Nullable
    private RowsOfLists testedLists;
    /** Stand for the marks of the lists in what the filter holds, of those that are read and of {@link #testedLists}. */
    private final Object marksOfRead = new Object();
    private final Object marksOfTested = new Object();
    @Nullable
    private PatternMatches pattern;
    /** Of a condition on words. */
    @Nullable
    private TextMatches text;
    /** The last advance found no match from textTarget up to but excluding textRow. */
    @Nullable
    private RowIterator textRows;
    private int textTarget = -1;
    private int textRow = -1;
    /** For {@link #mark}, and the first of its rows that isn't marked. */
    @Nullable
    private PostingList marked;
    private int nextMarked = -1;
    private long[] ownMarks = new long[0];
    private long[] marksOfOthers = new long[0];
    /** Of an intersection. */
    @Nullable
    private MatchingRows matching;
    /** The open lists of rows that use {@link #collected} or count together with {@link #textRows}. */
    private final List<RowsInMemory> rowsInMemory = new ArrayList<>();
    private final int[] single = new int[1];
    /** Whether {@link #askForTests} was called for the rows that are tested next, and for how many of them the ranks were asked for. */
    private boolean isAsked;
    private int ranksAsked;
    private int[] scratch;
    private boolean[] isKept;
    /** Of a union or a negation. */
    private final List<SegmentMatches> members = new ArrayList<>();

    SegmentMatches(SegmentReader segment, SegmentCondition condition, SegmentCursor cursor) throws IOException
    {
        this(segment, condition, cursor, segment.documents(), null, condition.work);
    }

    private SegmentMatches(SegmentReader segment, SegmentCondition condition, SegmentCursor cursor, long rowsLeft, @Nullable RowRuns runs, @Nullable SearchLimit work) throws IOException
    {
        this(segment, condition, cursor, rowsLeft, runs, false, work);
    }

    /**
     * @param rowsLeft how many rows the other conditions leave at most
     * @param isNumberEnough whether the rows are only counted
     */
    private SegmentMatches(SegmentReader segment, SegmentCondition condition, SegmentCursor cursor, long rowsLeft, @Nullable RowRuns runs, boolean isNumberEnough,
                           @Nullable SearchLimit work) throws IOException
    {
        SegmentCondition wanted = condition.in(segment);
        this.segment = segment;
        this.wanted = wanted;
        this.runs = runs;
        this.work = work;
        boolean isRange = wanted.isStartOfString() && !PatternMatches.hasElements(wanted, cursor);
        this.condition = isRange ? wanted.rangeOfStrings() : wanted;
        try
        {
            findOrTake(cursor, rowsLeft, isNumberEnough);
        }
        catch (Throwable t)
        {
            close();
            throw t;
        }
    }

    private void findOrTake(SegmentCursor cursor, long rowsLeft, boolean isNumberEnough) throws IOException
    {
        HashCode id = condition.id();
        KeptRows kept = id == null ? null : (KeptRows) FilterCache.instance.get(segment.id(), id);
        if (kept == null)
        {
            areRowsWanted = condition.areRowsWanted(segment.rowCount());
            find(cursor, rowsLeft);
            // a page often needs few of the rows of a range, which are kept if they are collected
            if (!areRowsWanted || isRange())
                return;
            // the lists of many words would be read, other conditions have their rows already or are looked up again by each count
            if (isNumberEnough && condition.kind == SegmentCondition.Kind.TEXT && exactCount() >= 0)
                return;
            RowSet all;
            try
            {
                all = collectAll();
            }
            catch (Throwable t)
            {
                FilterCache.instance.onFailure(id);
                throw t;
            }
            if (all == null)
            {
                FilterCache.instance.onRefusal(id);
                return;
            }
            kept = elements.isEmpty() && condition.kind == SegmentCondition.Kind.ANY_OF ? new KeptRows(all, firstKey, key) : new KeptRows(all, null, null);
            FilterCache.instance.put(segment.id(), id, kept);
            // the cache counts them, unless it has refused them
            if (work != null && FilterCache.instance.has(segment.id(), id))
                work.release(segment, wanted);
        }
        collected = kept.rows;
        count = collected.size();
        firstKey = kept.firstKey;
        key = kept.lastKey;
        // The bounds of a range tell where a walk in order begins. Its ranks aren't known, and not needed as nothing drops these rows
        if (!isRange())
            condition = condition.kept();
    }

    /**
     * @return how many rows of a segment match, or -1 if the {@link FilterCache} doesn't have them
     */
    static int countKept(SegmentReader segment, SegmentCondition condition)
    {
        HashCode id = condition.id();
        KeptRows kept = id == null ? null : (KeptRows) FilterCache.instance.peek(segment.id(), id);
        return kept == null ? -1 : kept.rows.size();
    }

    /**
     * @return {@code null} if they are too many to be held, or to be gone through beside what the search itself needs
     */
    @Nullable
    private RowSet collectAll() throws IOException
    {
        if (collected != null)
            return collected.compact();
        int rowCount = segment.rowCount();
        boolean isShortList = condition.kind == SegmentCondition.Kind.ANY_OF && entries * Integer.SIZE < rowCount;
        long steps = (condition.kind == SegmentCondition.Kind.ANY_OF ? entries : text.mostEntries()) * SearchSteps.ENTRY;
        if (work != null && (!isShortList && !work.tryHold(segment, wanted, rowCount / Byte.SIZE) || !work.spendOnKeptRows(steps)))
        {
            work.release(segment, wanted);
            return null;
        }
        if (isShortList)
        {
            RowSet.Builder few = new RowSet.Builder(rowCount, bytes -> true, entries);
            for (KeyRows list : Iterables.concat(lists, elements))
            {
                try (PostingList postings = list.postings())
                {
                    few.add(postings);
                }
            }
            return few.build().compact();
        }
        FixedBitSet rows = new FixedBitSet(Math.max(1, rowCount));
        if (condition.kind == SegmentCondition.Kind.ANY_OF)
        {
            for (KeyRows list : Iterables.concat(lists, elements))
            {
                try (PostingList postings = list.postings())
                {
                    MarkedRows.mark(postings, postings.nextPosting(), rows.getBits(), 0, rowCount);
                }
                checkLimit();
            }
        }
        else if (!isEmpty())
        {
            try (PostingList postings = rows(true))
            {
                int row = postings.nextPosting();
                int end;
                for (int from = 0; from < rowCount; from = end)
                {
                    end = from + Math.min(rowCount - from, RowSearch.rowsOfWindow);
                    long[] marks = new long[MatchingRows.words(from, end)];
                    row = MarkedRows.mark(postings, row, marks, from, end);
                    RowSet.addBits(marks, 0, rows.getBits(), from, end - from);
                    checkLimit();
                }
            }
            text.forget();
        }
        return RowSet.of(rows, rowCount);
    }

    private void checkLimit()
    {
        if (work != null)
            work.spend(0);
    }

    private void find(SegmentCursor cursor, long rowsLeft) throws IOException
    {
        switch (condition.kind)
        {
            case ANY_OF:
                for (int i = 0; i < condition.keys.size(); i++)
                {
                    byte[] key = condition.keys.get(i);
                    if (!cursor.findNext(condition.keys, i))
                        continue;
                    if (firstKey == null)
                        firstKey = key;
                    this.key = key;
                    KeyRows rows = new KeyRows(cursor, segment.rowCount());
                    (SegmentKeys.kind(key) == SegmentKeys.VALUE ? lists : elements).add(rows);
                    entries += rows.count;
                }
                count = Math.min(entries, segment.documents());
                break;
            case EXISTS:
                byte[] path = withKind(condition.prefix, SegmentKeys.PATH);
                if (cursor.find(path, path.length))
                {
                    key = path;
                    lists.add(new KeyRows(cursor, segment.rowCount()));
                    count = cursor.count();
                }
                break;
            case RANGE:
                findRange(cursor);
                break;
            case ELEMENT_IN_RANGE:
                collectElements(cursor);
                count = collected.size();
                break;
            case PATTERN:
                pattern = new PatternMatches(segment, condition, cursor, rowsLeft);
                count = pattern.count();
                break;
            case UNION:
                for (SegmentCondition member : condition.members)
                {
                    SegmentMatches matches = new SegmentMatches(segment, member, cursor, rowsLeft, runs, work);
                    if (matches.isEmpty())
                    {
                        matches.close();
                        continue;
                    }
                    members.add(matches);
                    count += matches.count;
                }
                count = Math.min(count, segment.documents());
                break;
            case INTERSECTION:
                count = segment.documents();
                for (SegmentCondition member : condition.members)
                {
                    SegmentMatches matches = new SegmentMatches(segment, member, cursor, Math.min(rowsLeft, count), runs, work);
                    members.add(matches);
                    count = Math.min(count, matches.count);
                    if (count == 0)
                        break;
                }
                members.sort(Comparator.comparingLong(SegmentMatches::count));
                break;
            case NOT:
                SegmentMatches others = new SegmentMatches(segment, condition.members.get(0), cursor, segment.documents(), runs, work);
                members.add(others);
                // a document can be counted twice among the others, which is usual for the words of a text, the size of a range is an estimate, and that of listed rows a bound
                count = others.isEmpty() || others.condition.hasWords() || others.condition.kind == SegmentCondition.Kind.ROWS ? segment.documents() : segment.documents() == 0 ? 0 : Math.max(1, segment.documents() - others.count);
                break;
            case TEXT:
                text = segment.readText(segmentText -> segmentText.matches(condition.text, condition.work));
                long expected = segment.readText(segmentText -> text.expectedRows(rowsLeft));
                count = Math.min(expected, segment.documents());
                // not before, as a walk that ends early and leaves nothing held drops the close
                setCloseOfText();
                break;
            case ROWS:
                count = Math.min(condition.rows.count(), segment.documents());
                break;
            default:
                throw unknownKind();
        }
    }

    static List<SegmentCondition> cheapestFirst(List<SegmentCondition> conditions)
    {
        List<SegmentCondition> cheapestFirst = new ArrayList<>(conditions);
        cheapestFirst.sort(SegmentCondition.CHEAPEST_FIRST);
        return cheapestFirst;
    }

    /**
     * @param rowsLeft by the other conditions
     * @return whether to find the rows of the condition by its keys costs more than to read these rows
     */
    static boolean isLeftToRows(SegmentCondition condition, long rowsLeft)
    {
        return isLeftToRows(condition, condition.lookups(), rowsLeft);
    }

    private static boolean isLeftToRows(SegmentCondition condition, int lookups, long rowsLeft)
    {
        return rowsLeft <= MAX_ROWS_LEFT && (long) lookups * SearchSteps.LOOKUP_IN_ORDER > SearchSteps.ROW_READ * rowsLeft || rowsLeft <= MAX_ROWS_WITHOUT_WALK && condition.isLongWalk();
    }

    /**
     * As the other one, and also for a pattern that is looked for among many words of the segment.
     */
    private static boolean isLeftToRows(SegmentReader segment, SegmentCondition condition, long rowsLeft) throws IOException
    {
        return isLeftToRows(condition, condition.lookupsIn(segment.rowCount()), rowsLeft) || rowsLeft <= MAX_ROWS_LEFT && condition.blocksOfPatterns(segment) > BLOCKS_FOR_ONE_ROW * rowsLeft;
    }

    /**
     * A condition with many keys is left out if the others leave few rows, because to look up the keys would cost more than to read these rows.
     *
     * @param conditions those that a row has to match, all of them
     * @param runs the rows that are searched, {@code null} for all. The matches can have others
     * @param isExact whether none is left out, as nobody reads the rows
     * @return those of at least one condition if there are any, the ones that keep the fewest rows first. If it costs less to test all rows of the runs, these are the first
     */
    static List<SegmentMatches> of(SegmentReader segment, List<SegmentCondition> conditions, SegmentCursor cursor, @Nullable RowRuns runs, boolean isExact, SearchLimit work) throws IOException
    {
        return of(segment, conditions, cursor, runs, isExact, false, false, work);
    }

    /**
     * @param isEstimate whether the rows are only estimated
     * @param isNumberEnough whether the rows are only counted, and all of them
     */
    static List<SegmentMatches> of(SegmentReader segment, List<SegmentCondition> conditions, SegmentCursor cursor, @Nullable RowRuns runs,
                                   boolean isExact, boolean isEstimate, boolean isNumberEnough, SearchLimit work) throws IOException
    {
        List<SegmentMatches> matches = new ArrayList<>(conditions.size() + 1);
        long rowsLeft = runs == null ? segment.documents() : Math.min(runs.rows, segment.documents());
        try
        {
            if (runs != null && runs.rows == 0)
            {
                matches.add(new SegmentMatches(segment, new SegmentCondition(runs), cursor, 0, runs, work));
                return matches;
            }
            KeyLookups.askForConditions(List.of(segment), conditions, work);
            // with one of them the dearer ones are left to the rows, too
            boolean isLeft = false;
            for (SegmentCondition condition : cheapestFirst(conditions))
            {
                isLeft = isLeft || !isExact && (runs != null || !matches.isEmpty()) && isLeftToRows(segment, condition, rowsLeft);
                if (isLeft)
                {
                    // A count uses the same conditions again after the estimate, this time looking up every key.
                    if (!isEstimate)
                        condition.wasSkipped = true;
                    continue;
                }
                work.spend(SearchSteps.lookedUp(condition.lookupsIn(segment)));
                SegmentMatches match = new SegmentMatches(segment, condition, cursor, rowsLeft, runs, isNumberEnough, work).ofOneMember();
                matches.add(match);
                rowsLeft = Math.min(rowsLeft, match.count());
                if (match.isEmpty())
                    break;
            }
            matches.sort(Comparator.comparingLong(SegmentMatches::count));
            // other conditions have no rows without a document either
            for (int i = matches.size() - 1; i >= 0 && matches.size() > 1; i--)
            {
                if (matches.get(i).isAnyDocument())
                    matches.remove(i).close();
            }
            if (runs != null)
            {
                SegmentMatches all = new SegmentMatches(segment, new SegmentCondition(runs), cursor, rowsLeft, runs, work);
                if (matches.isEmpty() || !matches.get(0).isEmpty() && all.count * matches.get(0).costOfTest() < matches.get(0).costOfRowsInRuns())
                    matches.add(0, all);
            }
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(matches);
            throw t;
        }
        return matches;
    }

    /**
     * @return the only member of a union with rows in the segment, which has the same rows, such as a range of values where no array has an element in the range. Otherwise this,
     * also for listed rows, which would stand for the runs without the union
     */
    private SegmentMatches ofOneMember()
    {
        return condition.kind == SegmentCondition.Kind.UNION && members.size() == 1 && !members.get(0).isRuns() ? members.get(0).ofOneMember() : this;
    }

    /**
     * Leaves only the keys of values that the rows can have at the path.
     */
    void narrow(SortedKeys keys)
    {
        keys.narrow(condition);
        if (isValuesAt(keys))
            keys.narrow(firstKey, Arrays.copyOf(key, key.length + 1));
    }

    private boolean isValuesAt(SortedKeys keys)
    {
        boolean areValues = condition.kind == SegmentCondition.Kind.ANY_OF && !lists.isEmpty() && elements.isEmpty() || condition.kind == SegmentCondition.Kind.KEPT && firstKey != null;
        return areValues && keys.isAtPath(firstKey) && keys.isAtPath(key);
    }

    /**
     * @return whether the condition only says which keys of the path its rows have, as a range or one value
     */
    boolean isOnlyAbout(SortedKeys keys)
    {
        return keys.isAbout(condition) || firstKey == key && isValuesAt(keys);
    }

    /**
     * @return as {@link #costOfRows}, to test one row
     */
    private double costOfTest()
    {
        return isPattern() ? PatternMatches.COST_OF_TEST : SearchSteps.ENTRY_OF_SEVERAL;
    }

    private IllegalStateException unknownKind()
    {
        return new IllegalStateException("Unknown kind of condition: " + condition.kind);
    }

    static byte[] withKind(byte[] prefix, byte kind)
    {
        byte[] key = prefix.clone();
        key[key.length - 1] = kind;
        return key;
    }

    private void findRange(SegmentCursor cursor) throws IOException
    {
        firstBlock = segment.blockOf(condition.from, condition.from.length);
        lastBlock = segment.blockOf(condition.to, condition.to.length);
        StepCounter steps = steps();
        count = countRows(cursor, steps);
        steps.finish();
        if (column() == null || lastBlock <= segment.endOfBlock(firstBlock) && count <= MAX_ROWS_COLLECTED_AT_ONCE)
        {
            collect(cursor);
            if (collected != null)
                count = collected.size();
        }
    }

    /**
     * Finds the ranks of the first and the last value. A few values can have most rows of the segment, so their lists aren't read.
     */
    private long countRows(SegmentCursor cursor, StepCounter steps) throws IOException
    {
        firstRank = 1;
        lastRank = 0;
        // no value at or after the start, or an end before it
        if (Arrays.compareUnsigned(condition.from, condition.to) >= 0 || !cursor.seek(firstBlock, condition.from, condition.from.length) || !cursor.hasPrefix(condition.prefix))
            return 0;
        firstRank = cursor.rank();
        boolean isInOneBlock = firstBlock == lastBlock;
        long before = isInOneBlock ? 0 : cursor.rowsBefore(steps);
        long rows;
        if (cursor.seek(lastBlock, condition.to, condition.to.length) && cursor.hasPrefix(condition.prefix))
        {
            lastRank = cursor.rank() - 1;
            rows = isInOneBlock ? 0 : cursor.rowsBefore(steps) - before;
        }
        else
        {
            SegmentCursor.PathEntry path = pathEntry(cursor);
            lastRank = path.values;
            rows = path.rows - before;
        }
        if (firstRank > lastRank)
            return 0;
        if (isInOneBlock)
        {
            cursor.seek(firstBlock, condition.from, condition.from.length);
            rows = cursor.count();
            for (int rank = firstRank; rank < lastRank && cursor.advance(); rank++)
            {
                steps.add(SearchSteps.VALUE_COUNTED);
                rows += cursor.count();
            }
        }
        if (rows <= lastRank - firstRank || rows > (column() == null ? segment.documents() : column.rows))
            throw segment.damagedKeys("A range with " + (lastRank - firstRank + 1) + " values of a path has " + rows + " rows");
        return rows;
    }

    private SegmentCursor.PathEntry pathEntry(SegmentCursor cursor) throws IOException
    {
        if (column() != null)
            return column.entry;
        byte[] path = withKind(condition.prefix, SegmentKeys.PATH);
        cursor.find(path, path.length);
        return cursor.path();
    }

    /**
     * @return the number of rows
     */
    long count()
    {
        return count;
    }

    /**
     * @return how many rows match, or -1 if only a look at the rows tells
     */
    long exactCount()
    {
        switch (condition.kind)
        {
            case ANY_OF:
                // a row has one value at a path, but can have several of the elements
                return elements.isEmpty() || lists.size() + elements.size() == 1 ? entries : -1;
            case EXISTS:
            case RANGE:
            case ELEMENT_IN_RANGE:
            case KEPT:
                return count;
            case UNION:
            case INTERSECTION:
                return isEmpty() ? 0 : members.size() == 1 ? members.get(0).exactCount() : -1;
            case NOT:
                long others = members.get(0).exactCount();
                return others < 0 ? -1 : segment.documents() - others;
            case TEXT:
                return text.isCountExact() ? count : -1;
            default:
                return isEmpty() ? 0 : -1;
        }
    }

    private boolean isAnyDocument()
    {
        return condition.kind == SegmentCondition.Kind.NOT && members.get(0).isEmpty();
    }

    /**
     * @return whether the condition only leaves out some rows that are so few that they can be taken off a count one by one
     */
    boolean leavesOutFewRows()
    {
        if (condition.kind != SegmentCondition.Kind.NOT)
            return false;
        SegmentMatches others = members.get(0);
        return (others.isRuns() || others.exactCount() >= 0) && areFew(others.count, segment);
    }

    /**
     * @param others the only other ones that a row has to match
     * @return whether to test the listed rows that this leaves out costs less than to mark all rows of a range
     */
    boolean leavesOutFewerRowsThan(SegmentMatches others)
    {
        return condition.kind == SegmentCondition.Kind.NOT && members.get(0).isRuns() && others.isRange() && members.get(0).count <= segment.documents() / 2;
    }

    /**
     * @return whether the rows can be taken off a count one by one
     */
    static boolean areFew(long rows, SegmentReader segment)
    {
        return rows <= segment.documents() / ROWS_FOR_ONE_LEFT_OUT;
    }

    void addRowsLeftOut(RowSet.Builder rows) throws IOException
    {
        try (PostingList others = members.get(0).rows(true))
        {
            rows.add(others);
        }
    }

    SegmentCondition condition()
    {
        return condition;
    }

    /**
     * @return how many of the rows are in the runs that are searched, as if they were spread evenly
     */
    double countInRuns()
    {
        return runs == null || isRuns() ? count : (double) count * runs.rows / segment.rowCount();
    }

    /**
     * @return how many rows match, about, as if the conditions had nothing to do with each other
     */
    double matching()
    {
        if (condition.kind != SegmentCondition.Kind.UNION && condition.kind != SegmentCondition.Kind.INTERSECTION)
            return count;
        double documents = Math.max(1, segment.documents());
        boolean isUnion = condition.kind == SegmentCondition.Kind.UNION;
        double matching = isUnion ? 0 : documents;
        for (SegmentMatches member : members)
            matching = isUnion ? matching + member.matching() : matching * member.matching() / documents;
        return Math.min(matching, count);
    }

    /**
     * @return the same for the rows in the runs that are searched
     */
    double matchingInRuns()
    {
        return count == 0 ? 0 : countInRuns() * matching() / count;
    }

    /**
     * @return at most how many rows match all of the conditions, about
     */
    static double countInRuns(List<SegmentMatches> matches)
    {
        double least = Double.MAX_VALUE;
        for (SegmentMatches match : matches)
            least = Math.min(least, match.countInRuns());
        return least;
    }

    /**
     * @return whether these are all rows of the runs that are searched
     */
    boolean isRuns()
    {
        return condition.kind == SegmentCondition.Kind.ROWS;
    }

    /**
     * @return what it costs to go through {@link #rows}, in entries of a list that are read
     */
    double costOfRows()
    {
        switch (condition.kind)
        {
            case PATTERN:
                return pattern.costOfRows();
            case RANGE:
                return count * COST_OF_RANGE;
            case ANY_OF:
                return entries;
            case UNION:
                double cost = 0;
                for (SegmentMatches member : members)
                    cost += member.costOfRows();
                return cost;
            case INTERSECTION:
                return members.get(0).costOfRows();
            default:
                return count;
        }
    }

    /**
     * @return how many rows are looked at to find the ones that match, which are all that are searched for a negation
     */
    double rowsGoneThrough() throws IOException
    {
        switch (condition.kind)
        {
            case NOT:
                return runs == null ? segment.rowCount() : runs.rows;
            case UNION:
                double rows = 0;
                for (SegmentMatches member : members)
                    rows += member.rowsGoneThrough();
                return rows;
            case INTERSECTION:
                return members.get(0).rowsGoneThrough();
            default:
                return costOfRowsInRuns();
        }
    }

    /**
     * @return the same for the rows in the runs that are searched. A list is read from there, but those of a range or a pattern can have to be collected first
     */
    double costOfRowsInRuns() throws IOException
    {
        double cost = costOfRows();
        if (runs == null)
            return cost;
        double share = shareOfRuns();
        switch (condition.kind)
        {
            case ROWS:
                return cost;
            case PATTERN:
                return pattern.costOfRowsIn(share);
            case RANGE:
                return isCollected() ? cost : cost * share;
            case ANY_OF:
                return cost * share + (lists.size() + elements.size()) * ENTRIES_FOR_A_JUMP;
            case UNION:
                double all = 0;
                for (SegmentMatches member : members)
                    all += member.costOfRowsInRuns();
                return all;
            case INTERSECTION:
                return members.get(0).costOfRowsInRuns();
            case NOT:
                return cost * share + members.get(0).costOfRowsInRuns();
            default:
                return cost * share;
        }
    }

    boolean isEmpty()
    {
        return count == 0;
    }

    private SegmentReader.RankColumn column() throws IOException
    {
        if (column == null && !hasNoColumn)
        {
            column = segment.column(condition.prefix);
            hasNoColumn = column == null;
        }
        return column;
    }

    /**
     * @param isAll whether all rows will be read, or as many as a page needs
     * @return the rows in ascending order, each once
     */
    PostingList rows(boolean isAll) throws IOException
    {
        switch (condition.kind)
        {
            case UNION:
                List<PostingList> all = new ArrayList<>(members.size());
                try
                {
                    for (SegmentMatches member : members)
                        all.add(member.rows(isAll));
                    return MergePostingList.merge(all);
                }
                catch (Throwable t)
                {
                    FileUtils.closeQuietly(all);
                    throw t;
                }
            case INTERSECTION:
                if (isEmpty())
                    return PostingList.EMPTY;
                RowsInRange walk = !isAll && isWalkShorter() ? members.get(0).new RowsInRange(segment.column(members.get(0).condition.prefix)) : null;
                return new RowsOfAll(walk == null ? candidates(members, isAll) : walk, walk);
            case TEXT:
                return new TextRows((int) count);
            case NOT:
                if (members.get(0).isEmpty())
                    return segment.documentRows();
                if (members.get(0).isRuns())
                    return members.get(0).condition.rows.without(segment.documentRows(), (int) count);
                return SortedSearch.Difference.of(segment.documentRows(), () -> members.get(0).rows(isAll), (int) count);
            case PATTERN:
                return pattern.rows(isAll || isShorterThanWalk(), shareOfRuns());
            case RANGE:
                // a wide range has a row soon wherever one starts
                if ((collected != null || column() == null || !isScanCheaper(isAll)) && collected() != null)
                    return new RowsInRange(collected);
                return new RowsInRange(segment.column(condition.prefix));
            case ELEMENT_IN_RANGE:
            case KEPT:
                return new RowsInRange(collected);
            case ROWS:
                return condition.rows.of(segment.documentRows());
            case ANY_OF:
            case EXISTS:
                return listed();
            default:
                throw unknownKind();
        }
    }

    /**
     * To collect all ranges can take much longer than a walk to the first rows that are in each of them. How far that goes is an estimate, as if the ranges had nothing to do
     * with each other.
     */
    private boolean isWalkShorter() throws IOException
    {
        double share = 1;
        double costOfCollecting = 0;
        double costOfScan = 0;
        for (SegmentMatches member : members)
        {
            if (!member.isRange() || member.collected != null || member.column() == null)
                return false;
            // the walk goes through the rows with the path of the first range
            share *= (double) member.count / Math.max(member.column.candidates(), members.get(0).column.candidates());
        }
        for (SegmentMatches member : members)
        {
            costOfCollecting += member.costOfCollecting();
            costOfScan += member.costOfScan(rowsForPage / share);
        }
        return costOfScan < costOfCollecting;
    }

    /**
     * As {@link #rows}, but with rows that don't match if it costs less to test the other conditions first. Those that these keep have to be {@link #confirm confirmed}.
     */
    PostingList candidates(boolean isAll) throws IOException
    {
        return condition.kind == SegmentCondition.Kind.PATTERN ? pattern.candidates(isAll || isShorterThanWalk(), shareOfRuns()) : rows(isAll);
    }

    private double shareOfRuns()
    {
        return runs == null ? 1 : (double) runs.rows / segment.rowCount();
    }

    /**
     * To look at one row after the other could go on behind short runs until a row matches.
     */
    private boolean isShorterThanWalk()
    {
        return runs != null && runs.rows <= pattern.blocks();
    }

    /**
     * Asks for the lists of the conditions at once, if they are read to their ends because all rows are wanted or the conditions keep fewer than a page needs. That
     * is an estimate, as if they had nothing to do with each other.
     */
    private static void readListsAhead(List<SegmentMatches> matches, boolean isAll)
    {
        askForLists(matches, isAll);
        matches.get(0).segment.startAsked();
    }

    private static void askForLists(List<SegmentMatches> matches, boolean isAll)
    {
        double documents = Math.max(1, matches.get(0).segment.documents());
        double rowsLeft = documents;
        List<KeyRows> lists = new ArrayList<>();
        // how many rows are looked for in each of the lists
        List<Double> rowsOfList = new ArrayList<>();
        for (SegmentMatches match : matches)
        {
            if (match.isRuns())
                continue;
            if (match.condition.kind == SegmentCondition.Kind.PATTERN)
            {
                for (KeyRows list : match.pattern.lists())
                {
                    lists.add(list);
                    rowsOfList.add(rowsLeft);
                    // the strings with two keys of a pattern often have the others, too
                    if (list == match.pattern.lists().get(0))
                        rowsLeft *= match.count / documents;
                    else if (list == match.pattern.lists().get(1))
                        rowsLeft *= list.count / documents;
                }
                continue;
            }
            if (match.isList())
            {
                lists.add((match.lists.isEmpty() ? match.elements : match.lists).get(0));
                rowsOfList.add(rowsLeft);
            }
            rowsLeft *= match.count / documents;
        }
        RowRuns runs = matches.get(0).runs;
        if (!isAll && (runs == null ? rowsLeft : rowsLeft * runs.rows / documents) > ROWS_FOR_A_PAGE)
            return;
        for (int i = 0; i < lists.size(); i++)
        {
            if (runs != null)
                lists.get(i).readAhead(rowsOfList.get(i) * runs.rows / documents, runs);
            else
                lists.get(i).readAhead(rowsOfList.get(i));
        }
    }

    /**
     * @return the rows of the first condition, to be tested with {@link #filterCandidates}
     */
    static PostingList candidates(List<SegmentMatches> matches, boolean isAll) throws IOException
    {
        if (matches.size() > 1)
            readListsAhead(matches, isAll);
        // without another condition a page would need more batches, as some of the candidates don't match
        return matches.size() == 1 ? matches.get(0).rows(isAll) : matches.get(0).candidates(isAll);
    }

    /**
     * Keeps the rows that match all conditions. The strings of a pattern are looked up for those that the others keep.
     *
     * @param rows from {@link #candidates(List, boolean)}
     */
    static int filterCandidates(List<SegmentMatches> matches, int[] rows, int size) throws IOException
    {
        if (matches.size() == 1)
            return size;
        size = filter(matches, 1, rows, size, matches.get(0).count());
        return size == 0 ? 0 : matches.get(0).confirm(rows, size);
    }

    /**
     * @param first the first one of the conditions to test
     * @param candidates how many rows will be tested in all, about
     */
    static int filter(List<SegmentMatches> matches, int first, int[] rows, int size, long candidates) throws IOException
    {
        for (int i = first; i < matches.size() && size > 0; i++)
        {
            if (!matches.get(i).condition.isPattern())
                size = matches.get(i).filter(rows, size, candidates);
        }
        for (int i = first; i < matches.size() && size > 0; i++)
        {
            if (matches.get(i).condition.isPattern())
                size = matches.get(i).filter(rows, size, candidates);
        }
        return size;
    }

    /**
     * Keeps those of the {@link #candidates} that match, in their places from the first one on.
     *
     * @param rows ascending
     * @return how many are kept
     */
    int confirm(int[] rows, int size) throws IOException
    {
        return condition.kind == SegmentCondition.Kind.PATTERN ? pattern.confirm(rows, size) : size;
    }

    /**
     * @param other another condition whose rows are marked
     * @return whether to mark all rows takes less than what the search does for each of the others that this one drops
     */
    boolean isWorthMarkingWith(SegmentMatches other) throws IOException
    {
        double share = Math.min(1, (double) count / Math.max(1, segment.documents()));
        double dropped = other.count * (1 - share) * (runs == null ? 1 : (double) runs.rows / segment.rowCount());
        // from a slow disk that could take more reads than the tests of a few rows
        return (condition.kind == SegmentCondition.Kind.ANY_OF || condition.kind == SegmentCondition.Kind.EXISTS || condition.kind == SegmentCondition.Kind.KEPT || isRange())
               && !segment.isAsking() && costOfRowsInRuns() <= ROWS_MARKED_FOR_ONE_DROPPED * dropped;
    }

    /**
     * Marks the rows from one to before another. They can't go back.
     *
     * @param marks a bit for each row from the first one on
     */
    void mark(long[] marks, int from, int end) throws IOException
    {
        if (isEmpty())
            return;
        int words = MatchingRows.words(from, end);
        switch (condition.kind)
        {
            case UNION:
                for (SegmentMatches member : members)
                    member.mark(marks, from, end);
                return;
            case INTERSECTION:
                if (matching == null)
                    matching = new MatchingRows(members);
                ownMarks = MatchingRows.emptied(ownMarks, words);
                matching.mark(ownMarks, from, end);
                for (int i = 0; i < words; i++)
                    marks[i] |= ownMarks[i];
                return;
            case NOT:
                ownMarks = MatchingRows.emptied(ownMarks, words);
                markDocuments(ownMarks, from, end);
                marksOfOthers = MatchingRows.emptied(marksOfOthers, words);
                members.get(0).mark(marksOfOthers, from, end);
                for (int i = 0; i < words; i++)
                    marks[i] |= ownMarks[i] & ~marksOfOthers[i];
                return;
            case ROWS:
                ownMarks = MatchingRows.emptied(ownMarks, words);
                markDocuments(ownMarks, from, end);
                marksOfOthers = MatchingRows.emptied(marksOfOthers, words);
                condition.rows.mark(marksOfOthers, from, end);
                for (int i = 0; i < words; i++)
                    marks[i] |= ownMarks[i] & marksOfOthers[i];
                return;
            default:
                if (marked == null)
                    marked = rows(true);
                markRows(marks, from, end);
        }
    }

    /**
     * @return whether the {@link #candidates} can have rows that don't match
     */
    boolean needsConfirm()
    {
        return condition.kind == SegmentCondition.Kind.PATTERN;
    }

    /**
     * As {@link #mark}, with rows that have to be {@link #confirm confirmed}.
     */
    void markCandidates(long[] marks, int from, int end) throws IOException
    {
        if (marked == null && needsConfirm() && !isEmpty())
            marked = candidates(true);
        mark(marks, from, end);
    }

    void keepDoubtful() throws IOException
    {
        if (pattern != null)
            pattern.keepDoubtful();
        for (SegmentMatches member : members)
            member.keepDoubtful();
    }

    /**
     * Adds rows that were marked or kept although only their documents tell whether they match, because a string is longer than its key or the matching element is in some array. There can be others.
     */
    void addDoubtful(int from, int end, IntArrayList rows) throws IOException
    {
        if (pattern != null)
            pattern.addDoubtful(from, end, rows);
        for (SegmentMatches member : members)
            member.addDoubtful(from, end, rows);
    }

    private void markRows(long[] marks, int from, int end) throws IOException
    {
        if (nextMarked < from)
            nextMarked = marked.advance(from);
        nextMarked = MarkedRows.mark(marked, nextMarked, marks, from, end);
    }

    private void markDocuments(long[] marks, int from, int end) throws IOException
    {
        if (segment.documents() == segment.rowCount())
        {
            MatchingRows.markAll(marks, 0, end - from);
            return;
        }
        if (marked == null)
            marked = segment.documentRows();
        markRows(marks, from, end);
    }

    /**
     * @return a row that no row that isn't marked and not before the given one is before
     */
    int firstMarkedFrom(int row)
    {
        return Math.max(row, nextMarked);
    }

    /**
     * @return as {@link #costOfRows}, to mark them
     */
    double costOfMarks()
    {
        switch (condition.kind)
        {
            case PATTERN:
                return Double.POSITIVE_INFINITY;
            case ROWS:
                return 0;
            case NOT:
                return members.get(0).costOfMarks();
            case UNION:
                double cost = 0;
                for (SegmentMatches member : members)
                    cost += member.costOfMarks();
                return cost;
            case INTERSECTION:
                return isEmpty() ? 0 : members.get(0).costOfMarks();
            case TEXT:
                return text.costOfMarks(count);
            case KEPT:
                return Math.min(count, segment.rowCount() / Long.SIZE);
            default:
                return costOfRows();
        }
    }

    private PostingList listed() throws IOException
    {
        if (lists.size() + elements.size() == 1)
            return (lists.isEmpty() ? elements : lists).get(0).postings();
        return isEmpty() ? PostingList.EMPTY : rowsOfLists(marksOfRead);
    }

    private RowsOfLists rowsOfLists(Object marks) throws IOException
    {
        List<PostingList> postings = new ArrayList<>(lists.size() + elements.size());
        try
        {
            for (KeyRows list : Iterables.concat(lists, elements))
                postings.add(list.postings());
            return new RowsOfLists(postings, segment.rowCount(), work, bytes -> canHoldMarks(marks, bytes));
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(postings);
            throw t;
        }
    }

    /**
     * @return {@code null} if they are too many to be held, so that the column has to be asked
     */
    @Nullable
    private RowSet collected() throws IOException
    {
        if (collected == null && !areTooMany)
        {
            try (SegmentCursor cursor = segment.cursor())
            {
                collect(cursor);
            }
        }
        return collected;
    }

    private void collect(SegmentCursor cursor) throws IOException
    {
        int values = lastRank - firstRank + 1;
        // the lists of a few rows are read with one page
        boolean isLong = count * PackedNumbers.bits(segment.rowCount()) / Byte.SIZE > PageAware.PAGE_SIZE;
        long endOfLists = isLong ? cursor.endOfLists(lastBlock, condition.to, values) : 0;
        cursor.expectRunTo(lastBlock);
        if (firstRank > lastRank || !cursor.seek(firstBlock, condition.from, condition.from.length))
        {
            collected = RowSet.empty();
            return;
        }
        RowSet.Builder rows = new RowSet.Builder(segment.rowCount(), this::canHold, count + count / 8);
        StepCounter steps = steps();
        cursor.rowsOfValues(values, count, endOfLists, rows, steps);
        steps.finish();
        collected = rows.build();
        if (areRowsWanted && collected != null)
            FilterCache.instance.put(segment.id(), condition.id(), new KeptRows(collected.compact(), null, null));
    }

    /**
     * A row can have several of the elements, so there are no ranks and no column to test it in.
     */
    private void collectElements(SegmentCursor cursor) throws IOException
    {
        RowSet.Builder rows = new RowSet.Builder(segment.rowCount(), this::canHold, 0);
        StepCounter steps = steps();
        int[] ofElement = new int[0];
        cursor.expectRunTo(segment.blockOf(condition.to, condition.to.length));
        boolean isThere = Arrays.compareUnsigned(condition.from, condition.to) < 0 && cursor.seek(condition.from, condition.from.length);
        while (isThere && Arrays.compareUnsigned(cursor.key(), 0, cursor.length(), condition.to, 0, condition.to.length) < 0)
        {
            int count = cursor.count();
            steps.add(SearchSteps.VALUE_COUNTED + (long) count * SearchSteps.ENTRY);
            if (count <= SegmentWriter.MAX_ROWS_IN_BLOCK)
            {
                if (ofElement.length < count)
                    ofElement = new int[count];
                cursor.rows(ofElement, 0);
                rows.add(ofElement, 0, count);
            }
            else
            {
                try (PostingList list = cursor.postingList())
                {
                    for (int row = list.nextPosting(); row != PostingList.END_OF_STREAM; row = list.nextPosting())
                        rows.add(row);
                }
            }
            isThere = cursor.advance();
        }
        steps.finish();
        collected = rows.build();
    }

    private StepCounter steps()
    {
        return new StepCounter(work == null ? spent -> {} : work);
    }

    /**
     * The rows of a range are collected, or all rows with the path are tested one after the other. For a page this ends as soon as it has enough of them, and the wider the
     * range is the sooner it has. A search that asks for all can end early, too.
     */
    private boolean isScanCheaper(boolean isAll)
    {
        double candidates = column.candidates();
        return costOfScan(isAll ? candidates : rowsForPage * candidates / count) < costOfCollecting();
    }

    /**
     * @param rows that have the path, which are gone through one after the other
     */
    private double costOfScan(double rows)
    {
        double share = Math.min(1, rows / Math.max(1, column.candidates()));
        return share * column.candidates() * SearchSteps.RANK_READ + pages(share * segment.rowCount(), column.values) * SearchSteps.PAGE_READ;
    }

    private boolean fitsInMemory()
    {
        return count <= segment.rowCount() / 8;
    }

    /**
     * Keeps those of the rows that match, in their places from the first one on.
     *
     * @param rows ascending
     * @param candidates how many rows will be tested in all, about
     * @return how many are kept
     */
    int filter(int[] rows, int size, long candidates) throws IOException
    {
        if (isEmpty())
            return 0;
        switch (condition.kind)
        {
            case UNION:
                return filterByAny(rows, size, candidates);
            case INTERSECTION:
                return filter(members, 0, rows, size, candidates);
            case NOT:
                int[] others = copy(rows, size);
                return without(rows, size, others, members.get(0).filter(others, size, candidates));
            case PATTERN:
                return pattern.filter(rows, size);
            case TEXT:
                tested += size;
                return filterByText(rows, size);
            case ROWS:
                return condition.rows.filter(rows, size);
            case ELEMENT_IN_RANGE:
            case KEPT:
                return collected.filter(rows, size);
            case RANGE:
                tested += size;
                if ((column() == null || isCollectingCheaper(testsOf(candidates), candidates)) && collected() != null)
                    return collected.filter(rows, size);
                return filterByRanks(rows, size);
            case ANY_OF:
            case EXISTS:
                tested += (long) size * (lists.size() + elements.size());
                if (lists.size() + elements.size() == 1)
                {
                    KeyRows wanted = (lists.isEmpty() ? elements : lists).get(0);
                    if (testedLists != null || wanted.isListed() && !segment.isAsking() && isMarkingCheaper(wanted.count, testsInAnyOrder) && canMarkAll())
                        return filterByLists(rows, size);
                    if (!isAsked && segment.isAsking())
                    {
                        wanted.askForTests(rows, size);
                        segment.startAsked();
                    }
                    isAsked = false;
                    return filterByKey(wanted, rows, size);
                }
                return isTestedByLists(candidates) ? filterByLists(rows, size) : filterByRanks(rows, size);
            default:
                throw unknownKind();
        }
    }

    /**
     * Says that the rows tested next come in no order, so that a long list isn't gone through again and again.
     *
     * @param tests how many rows will be tested, about
     */
    void expectTestsInAnyOrder(long tests)
    {
        testsInAnyOrder = tests;
        for (SegmentMatches member : members)
            member.expectTestsInAnyOrder(tests);
    }

    static void expectTests(List<SegmentMatches> matches, long testsForPage)
    {
        for (SegmentMatches match : matches)
        {
            match.testsForPage = testsForPage;
            expectTests(match.members, testsForPage);
        }
    }

    static void expectRows(List<SegmentMatches> matches, long rowsForPage)
    {
        for (SegmentMatches match : matches)
        {
            match.rowsForPage = rowsForPage;
            expectRows(match.members, rowsForPage);
        }
    }

    private boolean isTestedByLists(long candidates) throws IOException
    {
        return !elements.isEmpty() || column() == null || costOfReading(entries, pages(entries, segment.rowCount())) < costOfTests(candidates, candidates);
    }

    /**
     * Asks for what {@link #filter} reads first, which has to be called for these rows next. Several segments can do so before the first of them starts to load it.
     */
    void askForTests(int[] rows, int size, long candidates) throws IOException
    {
        if (isEmpty() || size == 0)
            return;
        switch (condition.kind)
        {
            case UNION:
                for (SegmentMatches member : members)
                    member.askForTests(rows, size, candidates);
                break;
            case INTERSECTION:
                inOrderOfTests(members).get(0).askForTests(rows, size, candidates);
                break;
            case NOT:
                members.get(0).askForTests(rows, size, candidates);
                break;
            case RANGE:
                if (column() != null && !isCollectingCheaper(testsOf(candidates), candidates))
                    ranksAsked = column.askForRanks(rows, 0, size);
                break;
            case ANY_OF:
            case EXISTS:
                if (lists.size() + elements.size() == 1)
                {
                    (lists.isEmpty() ? elements : lists).get(0).askForTests(rows, size);
                    isAsked = true;
                }
                else if (!isTestedByLists(candidates))
                    ranksAsked = column.askForRanks(rows, 0, size);
                else if (testedLists == null)
                    askForLists();
                break;
            default:
                break;
        }
    }

    private void askForLists()
    {
        for (KeyRows list : Iterables.concat(lists, elements))
            list.readAhead(Double.MAX_VALUE);
    }

    /**
     * Asks for the rows that {@link #candidates(List, boolean)} reads first if all of them are wanted. Several segments can do so before the first of them starts to load it.
     */
    static void askForCandidates(List<SegmentMatches> matches)
    {
        askForLists(matches, true);
        matches.get(0).askForRows();
    }

    /**
     * As {@link #askForCandidates}, for {@link #mark}, which asks for many lists of one condition by itself.
     */
    static void askForMarks(List<SegmentMatches> matches)
    {
        askForLists(matches, true);
        for (SegmentMatches member : matches.get(0).members)
            member.askForRows();
        matches.get(0).segment.startAsked();
    }

    private void askForRows()
    {
        switch (condition.kind)
        {
            case UNION:
                for (SegmentMatches member : members)
                    member.askForRows();
                break;
            case INTERSECTION:
                if (!isEmpty())
                    askForCandidates(members);
                break;
            case ANY_OF:
            case EXISTS:
                askForLists();
                break;
            default:
                break;
        }
    }

    /**
     * @return those without a pattern first
     */
    static List<SegmentMatches> inOrderOfTests(List<SegmentMatches> matches)
    {
        List<SegmentMatches> inOrder = new ArrayList<>(matches);
        inOrder.sort(Comparator.comparing(match -> match.condition.isPattern()));
        return inOrder;
    }

    private int filterByText(int[] rows, int size) throws IOException
    {
        int kept = 0;
        for (int i = 0; i < size; i++)
        {
            if (hasText(rows[i]))
                rows[kept++] = rows[i];
        }
        return kept;
    }

    private int filterByRanks(int[] rows, int size) throws IOException
    {
        int kept = 0;
        int[] ranks = column.ranks(rows, size, ranksAsked);
        ranksAsked = 0;
        for (int i = 0; i < size; i++)
        {
            int rank = ranks[i];
            if (rank != 0 && isWanted(rank))
                rows[kept++] = rows[i];
        }
        return kept;
    }

    /**
     * Tests one row, of a document that isn't known to be replaced.
     */
    boolean matches(int row) throws IOException
    {
        if (isEmpty())
            return false;
        switch (condition.kind)
        {
            case UNION:
                for (SegmentMatches member : members)
                {
                    if (member.matches(row))
                        return true;
                }
                return false;
            case INTERSECTION:
                for (SegmentMatches member : members)
                {
                    if (!member.matches(row))
                        return false;
                }
                return true;
            case NOT:
                return !members.get(0).matches(row);
            case TEXT:
                tested++;
                return hasText(row);
            case ROWS:
                return condition.rows.contains(row);
            case ELEMENT_IN_RANGE:
            case KEPT:
                return collected.contains(row);
            case RANGE:
                tested++;
                // nobody says how many rows come
                long tests = Math.max(tested, segment.rowCount() / count);
                if ((column() == null || isCollectingCheaper(tests, tests)) && collected() != null)
                    return collected.contains(row);
                return isWanted(column.rank(row));
            case PATTERN:
                single[0] = row;
                return pattern.filter(single, 1) > 0;
            case ANY_OF:
            case EXISTS:
                int listCount = lists.size() + elements.size();
                tested += listCount;
                if (listCount > 1 && (testedLists != null || isMarkingCheaper(entries, tested)))
                    return testedLists(row).contains(row);
                return isInAny(lists, row) || isInAny(elements, row);
            default:
                throw unknownKind();
        }
    }

    /**
     * The rows with the words are gone through from the last one asked for, so rows in ascending order are found the fastest.
     */
    private boolean hasText(int row) throws IOException
    {
        // to open the rows again would be another walk through the words
        if (collected == null && !areTooMany && row < textTarget && (condition.isLongWalk() || fitsInMemory() && count / ROWS_FOR_OPENING_WORDS < tested))
            collectLists();
        if (collected != null)
            return collected.contains(row);
        if (textRows == null || row < textTarget)
        {
            boolean isOpen = textRows != null;
            closeTextRows();
            textRows = openTextRows();
            textRow = -1;
            if (!isOpen)
                setCloseOfText();
        }
        if (textRow < row)
        {
            textTarget = row;
            textRow = textRows.advance(row);
        }
        return textRow == row;
    }

    private RowIterator openTextRows() throws IOException
    {
        RowIterator rows = segment.readText(segmentText -> text.rows());
        return new RowIterator()
        {
            private boolean isOver;

            @Override
            public int next() throws IOException
            {
                return isOver ? END : moved(segment.readText(text -> rows.next()));
            }

            @Override
            public int advance(int row) throws IOException
            {
                return isOver ? END : moved(segment.readText(text -> rows.advance(row)));
            }

            @Override
            public int mark(long[] marks, int first, int end, int row) throws IOException
            {
                return isOver ? END : moved(segment.readText(text -> rows.mark(marks, first, end, row)));
            }

            private int moved(int row)
            {
                // must not be asked again
                isOver = row == END;
                return row;
            }

            @Override
            public void close()
            {
                rows.close();
            }
        };
    }

    private void closeTextRows()
    {
        if (textRows != null)
            textRows.close();
        textRows = null;
        textTarget = -1;
    }

    /**
     * Counts them towards what the filter can hold. If they are too many each row is tested.
     *
     * @throws FilterTooLargeException if they are, and there is no other way to find them
     */
    private boolean canHold(long bytes)
    {
        if (condition.work == null)
            return true;
        if (needsRows())
        {
            condition.work.hold(segment, wanted, bytes);
            return true;
        }
        areTooMany = !condition.work.tryHold(segment, wanted, bytes);
        // what it held for fewer rows
        if (areTooMany)
            condition.work.release(segment, wanted);
        if (!areTooMany && !canDrop)
        {
            canDrop = true;
            condition.work.setClose(segment, wanted, () -> {
                collected = null;
                areTooMany = true;
                forgetRows();
            });
        }
        return !areTooMany;
    }

    /**
     * @return whether there is no way to find the rows without all of them in memory
     */
    private boolean needsRows()
    {
        return condition.kind == SegmentCondition.Kind.ELEMENT_IN_RANGE || isRange() && column == null;
    }

    /**
     * A search can test rows in more segments than it can have open. The list is opened again when it is needed.
     */
    private void setCloseOfText() throws IOException
    {
        condition.work.setClose(segment.text(), condition.text, () -> {
            closeTextRows();
            text.forget();
            forgetRows();
        });
    }

    private void forgetRows()
    {
        // these are of the cache, and not found again
        if (condition.kind == SegmentCondition.Kind.KEPT)
            return;
        for (int i = 0; i < rowsInMemory.size(); i++)
            rowsInMemory.get(i).forget();
    }

    /**
     * Rows that a search goes through, which can go on without the memory that the filter needs for another part.
     */
    private interface RowsInMemory extends PostingList
    {
        void forget();
    }

    private void collectLists() throws IOException
    {
        RowSet.Builder rows = new RowSet.Builder(segment.rowCount(), this::canHold, count);
        if (rows.isRefused())
            return;
        try (PostingList all = rows(true))
        {
            for (int row = all.nextPosting(); row != PostingList.END_OF_STREAM && !rows.isRefused(); row = all.nextPosting())
                rows.add(row);
        }
        closeTextRows();
        // else a search still goes through the list
        if (condition.kind == SegmentCondition.Kind.TEXT && rowsInMemory.isEmpty())
            text.forget();
        if (!areTooMany)
            collected = rows.build();
    }

    private static boolean isInAny(List<KeyRows> lists, int row) throws IOException
    {
        for (int i = 0; i < lists.size(); i++)
        {
            if (lists.get(i).contains(row))
                return true;
        }
        return false;
    }

    private int[] copy(int[] rows, int size)
    {
        if (scratch == null || scratch.length < size)
            scratch = new int[size];
        System.arraycopy(rows, 0, scratch, 0, size);
        return scratch;
    }

    private int filterByAny(int[] rows, int size, long candidates) throws IOException
    {
        if (isKept == null || isKept.length < size)
            isKept = new boolean[size];
        else
            Arrays.fill(isKept, 0, size, false);
        for (SegmentMatches member : members)
        {
            int[] copy = copy(rows, size);
            int kept = member.filter(copy, size, candidates);
            for (int i = 0, from = 0; i < kept; i++)
            {
                while (rows[from] != copy[i])
                    from++;
                isKept[from] = true;
            }
        }
        int kept = 0;
        for (int i = 0; i < size; i++)
        {
            if (isKept[i])
                rows[kept++] = rows[i];
        }
        return kept;
    }

    /**
     * Keeps the rows that aren't among the others, which are some of them.
     */
    private static int without(int[] rows, int size, int[] others, int otherCount)
    {
        int kept = 0;
        for (int i = 0, next = 0; i < size; i++)
        {
            if (next < otherCount && others[next] == rows[i])
                next++;
            else
                rows[kept++] = rows[i];
        }
        return kept;
    }

    /**
     * @return how many rows of a range are collected on the way if so many candidates are tested
     */
    long rowsCollectedForTests(long candidates) throws IOException
    {
        return isRange() && collected == null && column() != null && isCollectingCheaper(candidates, candidates) ? count : 0;
    }

    /**
     * A page doesn't need all candidates, but at least as many as it takes to find one that is in the range, and it needs more if so many were tested already.
     */
    private long testsOf(long candidates)
    {
        return testsForPage > 0 ? testsForPage : Math.min(candidates, Math.max(tested, segment.rowCount() / count));
    }

    /**
     * @param tests how many of the candidates will be tested, about, which go on through the rows
     */
    private boolean isCollectingCheaper(long tests, long candidates) throws IOException
    {
        if (collected != null)
            return true;
        return costOfCollecting() < costOfTests(tests, candidates);
    }

    private double costOfCollecting()
    {
        // the keys of a range are beside each other, and so are the lists of the values with more than a few rows
        double pages = 1 + (lastBlock - firstBlock) / PageAware.PAGE_SIZE;
        if (count >= SegmentWriter.MAX_ROWS_IN_BLOCK && count > lastRank - firstRank + 1)
            pages += pages(count, segment.rowCount());
        return costOfReading(count, pages);
    }

    private static double costOfReading(long entries, double pages)
    {
        return (double) entries * SearchSteps.ENTRY + pages * SearchSteps.PAGE_READ;
    }

    /**
     * @return the steps of tests by the ranks of the rows, and those for the pages that have the ranks
     */
    private double costOfTests(long tests, long candidates)
    {
        double share = Math.min(1, (double) tests / Math.max(1, candidates));
        double pages = Math.min(tests, pages(share * (runs == null ? segment.rowCount() : runs.rows), column.values));
        return tests * SearchSteps.ROW_TESTED + pages * SearchSteps.PAGE_READ;
    }

    /**
     * @return the pages for so many numbers beside each other, each in as many bits as the largest one needs
     */
    private static double pages(double numbers, long largest)
    {
        return Math.ceil(numbers * PackedNumbers.bits(largest) / (PageAware.PAGE_SIZE * Byte.SIZE));
    }

    /**
     * Whether all rows that match have a path, as far as the sums of the rows say so without a look at each: the rows with the path are those of one key, or of some values of a path
     * with few values, such as the kinds of events that have it.
     *
     * @param path the rows with the path, which aren't all
     */
    boolean areWithin(KeyRows path, SegmentCursor cursor) throws IOException
    {
        if (condition.kind != SegmentCondition.Kind.ANY_OF && condition.kind != SegmentCondition.Kind.EXISTS)
            return false;
        boolean isSame = lists.size() + elements.size() == 1;
        for (KeyRows rows : Iterables.concat(lists, elements))
        {
            if (rows.count > path.count || !path.contains(rows.first()))
                return false;
            isSame &= rows.count == path.count && rows.sum() == path.sum();
        }
        if (isSame)
            return true;
        byte[] others = withKind(condition.prefix, SegmentKeys.PATH);
        if (condition.kind == SegmentCondition.Kind.EXISTS || !elements.isEmpty() || !cursor.find(others, others.length) || cursor.path().values > MAX_VALUES_COMPARED)
            return false;

        long count = 0;
        long sum = 0;
        for (boolean isThere = cursor.seek(condition.prefix, condition.prefix.length); isThere && cursor.hasPrefix(condition.prefix); isThere = cursor.advance())
        {
            try (KeyRows value = new KeyRows(cursor, segment.rowCount()))
            {
                if (value.count > path.count || !path.contains(value.first()))
                    continue;
                count += value.count;
                sum += value.sum();
            }
        }
        return count == path.count && sum == path.sum();
    }

    /**
     * @return the key whose rows are those that match, or {@code null} if it isn't only one
     */
    @Nullable
    byte[] key()
    {
        return lists.size() + elements.size() == 1 ? key : null;
    }

    boolean isPattern()
    {
        return condition.isPattern();
    }

    boolean isRange()
    {
        return condition.kind == SegmentCondition.Kind.RANGE;
    }

    /**
     * @return whether {@link #rows} reads all rows of a range before the first one, if all are asked for
     */
    boolean isCollected() throws IOException
    {
        return isRange() && (collected != null || column() == null || !areTooMany && !isScanCheaper(true));
    }

    /**
     * @return whether the rows are one list
     */
    boolean isList()
    {
        return condition.kind == SegmentCondition.Kind.EXISTS || condition.kind == SegmentCondition.Kind.ANY_OF && lists.size() + elements.size() == 1;
    }

    private boolean isWanted(int rank)
    {
        switch (condition.kind)
        {
            case RANGE:
                return rank >= firstRank && rank <= lastRank;
            case EXISTS:
                return true;
            case ANY_OF:
                // in the order of the keys, so in that of the ranks
                int low = 0;
                int high = lists.size() - 1;
                while (low < high)
                {
                    int middle = low + high >>> 1;
                    if (lists.get(middle).rank < rank)
                        low = middle + 1;
                    else
                        high = middle;
                }
                return low == high && lists.get(low).rank == rank;
            default:
                throw unknownKind();
        }
    }

    static int filterByKey(KeyRows wanted, int[] rows, int size) throws IOException
    {
        int kept = 0;
        for (int i = 0; i < size; i++)
        {
            if (wanted.contains(rows[i]))
                rows[kept++] = rows[i];
        }
        return kept;
    }

    /**
     * To mark all rows of the lists once takes less than to go through the lists again and again.
     */
    private boolean isMarkingCheaper(long entries, long tests)
    {
        return (entries + segment.rowCount() / Long.SIZE) / ROWS_MARKED_FOR_ONE_TESTED < tests;
    }

    private boolean canHoldMarks(Object marks, long bytes)
    {
        return work == null || work.tryHold(segment, marks, bytes);
    }

    /**
     * Counts a mark for each row of the segment towards what the filter can hold. If they are too many the lists are gone through again.
     */
    private boolean canMarkAll()
    {
        if (areTooMany || !canHoldMarks(marksOfTested, (segment.rowCount() + Long.SIZE - 1L) / Long.SIZE * Long.BYTES))
            return false;
        if (work != null && !canDrop)
        {
            canDrop = true;
            work.setClose(segment, marksOfTested, () -> {
                FileUtils.closeQuietly(testedLists);
                testedLists = null;
                areTooMany = true;
            });
        }
        return true;
    }

    /**
     * @return the rows of all lists, for tests from the row on
     */
    private RowsOfLists testedLists(int row) throws IOException
    {
        if (testedLists != null && testedLists.knows(row))
            return testedLists;
        // rows in ascending order need no more than those that are marked on the way, and a page ends soon
        RowsOfLists previous = testedLists;
        FileUtils.closeQuietly(previous);
        testedLists = rowsOfLists(marksOfTested);
        if (previous != null)
            testedLists.reuseBits(previous);
        if (lists.size() + elements.size() == 1 || previous != null && isMarkingCheaper(entries, tested) && canMarkAll())
            testedLists.markAll();
        return testedLists;
    }

    private int filterByLists(int[] rows, int size) throws IOException
    {
        if (size == 0)
            return 0;
        RowsOfLists wanted = testedLists(rows[0]);
        int kept = 0;
        for (int i = 0; i < size; i++)
        {
            if (wanted.contains(rows[i]))
                rows[kept++] = rows[i];
        }
        return kept;
    }

    @Override
    public void close()
    {
        closeTextRows();
        if (condition.rows != null)
            condition.rows.close();
        FileUtils.closeQuietly(column, pattern, testedLists, marked);
        FileUtils.closeQuietly(members);
        FileUtils.closeQuietly(lists);
        FileUtils.closeQuietly(elements);
    }

    /**
     * The rows that all members keep, of those that one gives.
     */
    private final class RowsOfAll implements PostingList
    {
        private final PostingList candidates;
        /** The candidates if they come from a walk that is expected to fill a page soon. The other ranges aren't collected before it ends. */
        @Nullable
        private final RowsInRange walk;
        /** The last one of them that was read. */
        private int candidate = -1;
        private int[] rows = new int[16];
        private int size;
        private int next;

        private RowsOfAll(PostingList candidates, @Nullable RowsInRange walk)
        {
            this.candidates = candidates;
            this.walk = walk;
        }

        @Override
        public int nextPosting() throws IOException
        {
            return next < size ? rows[next++] : nextBatch(0);
        }

        /**
         * @return the first one of the next candidates that matches and isn't before the target
         */
        private int nextBatch(int target) throws IOException
        {
            while (candidate != END_OF_STREAM)
            {
                size = 0;
                // these were read further than the last row that was given, and some lists can't go back
                candidate = target > candidate + 1 ? candidates.advance(target) : candidates.nextPosting();
                while (candidate != END_OF_STREAM)
                {
                    rows[size++] = candidate;
                    if (size == rows.length)
                        break;
                    candidate = candidates.nextPosting();
                }
                // there can be many batches of which nothing is left
                condition.work.spend(size * SearchSteps.ENTRY_OF_SEVERAL);
                // a page may need few
                int batch = size;
                if (walk != null && walk.others == null)
                    size = filterByRanksOfAll(size);
                else
                    size = filterCandidates(members, rows, size);
                next = 0;
                if (batch == rows.length && batch < MAX_BATCH)
                    rows = Arrays.copyOf(rows, 4 * batch);
                while (next < size)
                {
                    if (rows[next++] >= target)
                        return rows[next - 1];
                }
            }
            return END_OF_STREAM;
        }

        private int filterByRanksOfAll(int size) throws IOException
        {
            for (int i = 1; i < members.size() && size > 0; i++)
            {
                condition.work.spend(size * SearchSteps.ENTRY_OF_SEVERAL);
                size = members.get(i).filterByRanks(rows, size);
            }
            return size;
        }

        @Override
        public int advance(int target) throws IOException
        {
            while (next < size)
            {
                if (rows[next++] >= target)
                    return rows[next - 1];
            }
            return nextBatch(target);
        }

        @Override
        public int size()
        {
            return (int) count;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(candidates);
        }
    }

    /**
     * The rows whose values have ranks between two, found by a look at each row. When that has cost as much as to collect them, they are collected.
     */
    private final class RowsInRange implements RowsInMemory, RowsOnDisk, MarkedRows
    {
        private static final int RANKS_AT_ONCE = 1024;

        /** {@code null} until it is read. */
        @Nullable
        private SegmentReader.RankColumn column;
        private int next;
        /** For ranks that are read together. */
        @Nullable
        private int[] rows;
        private int[] ranks;
        private int firstRead;
        private int endRead;
        private int size = (int) count;
        private long left;
        /** All rows from the next one on, once they are collected. */
        @Nullable
        private RowIterator others;
        private final StepCounter steps = steps();

        private RowsInRange(SegmentReader.RankColumn column)
        {
            this.column = column;
            this.left = (long) (column.candidates() * costOfCollecting() / costOfScan(column.candidates()));
            rowsInMemory.add(this);
        }

        private RowsInRange(RowSet collected)
        {
            size = collected.size();
            others = collected.iterator();
            rowsInMemory.add(this);
        }

        @Override
        public void forget()
        {
            others = null;
        }

        @Override
        public void askForRows(int[] runs, int count)
        {
            if (others == null && column != null)
                column.askForRanks(RowRuns.starts(runs), 0, runs.length / 2);
        }

        private int ofOthers(int row)
        {
            next = row == END_OF_STREAM ? segment.rowCount() : row + 1;
            return row;
        }

        @Override
        public int nextPosting() throws IOException
        {
            if (others != null)
                return ofOthers(others.next());
            if (column == null)
                column = segment.column(condition.prefix);
            if (column.hasAllRows())
                return nextOfAllRows();
            while ((next = column.nextRow(next)) < segment.rowCount())
            {
                if (left <= 0 && collectOthers())
                    return ofOthers(others.advance(next));
                left--;
                steps.add(SearchSteps.ENTRY);
                int rank = column.rank(next++);
                if (rank >= firstRank && rank <= lastRank)
                    return next - 1;
            }
            steps.finish();
            return END_OF_STREAM;
        }

        /**
         * Reads more and more ranks together while no rows are skipped.
         */
        private int nextOfAllRows() throws IOException
        {
            while (true)
            {
                for (; next < endRead; next++)
                {
                    int rank = ranks[next - firstRead];
                    if (rank >= firstRank && rank <= lastRank)
                        return next++;
                }
                if (next >= segment.rowCount())
                {
                    steps.finish();
                    return END_OF_STREAM;
                }
                if (left <= 0 && collectOthers())
                    return ofOthers(others.advance(next));
                int size = next == endRead ? Math.max(1, 2 * (endRead - firstRead)) : 1;
                size = Math.min(size, Math.min(segment.rowCount() - next, RANKS_AT_ONCE));
                readRanks(size);
                steps.add(size * SearchSteps.ENTRY);
                left -= size;
            }
        }

        /**
         * @return false if that takes too much, so that each row is looked at up to the end
         */
        private boolean collectOthers() throws IOException
        {
            steps.finish();
            if (collected() == null)
            {
                left = Long.MAX_VALUE;
                return false;
            }
            others = collected.iterator();
            return true;
        }

        private void readRanks(int size) throws IOException
        {
            if (rows == null)
                rows = new int[RANKS_AT_ONCE];
            for (int i = 0; i < size; i++)
                rows[i] = next + i;
            ranks = column.ranks(rows, size, 0);
            firstRead = next;
            endRead = next + size;
        }

        @Override
        public int size()
        {
            return size;
        }

        @Override
        public int advance(int targetRowID) throws IOException
        {
            if (others != null)
                return ofOthers(others.advance(targetRowID));
            next = Math.max(next, targetRowID);
            return nextPosting();
        }

        @Override
        public int mark(long[] marked, int firstRow, int endRow) throws IOException
        {
            int row = next - 1;
            for (; row < endRow; row = nextPosting())
            {
                if (others != null)
                    return ofOthers(others.mark(marked, firstRow, endRow, row));
                marked[row - firstRow >> 6] |= 1L << row - firstRow;
                if (column.hasAllRows())
                    markRanks(marked, firstRow, endRow);
            }
            return row;
        }

        /**
         * Goes on up to the end, or until it takes longer than to collect the rows.
         */
        private void markRanks(long[] marked, int firstRow, int endRow) throws IOException
        {
            while (next < endRow && left > 0)
            {
                int size = (int) Math.min(Math.min(endRow - next, RANKS_AT_ONCE), left);
                readRanks(size);
                for (int i = 0; i < size; i++)
                {
                    int place = rows[i] - firstRow;
                    if (ranks[i] >= firstRank && ranks[i] <= lastRank)
                        marked[place >> 6] |= 1L << place;
                }
                steps.add(size * SearchSteps.ENTRY);
                next += size;
                left -= size;
            }
        }

        @Override
        public void close()
        {
            rowsInMemory.remove(this);
            FileUtils.closeQuietly(column);
        }
    }

    private final class TextRows implements RowsInMemory, MarkedRows
    {
        /** {@code null} when it has to be opened again. */
        @Nullable
        private RowIterator rows;
        private final int size;
        private int last = -1;

        private TextRows(int size) throws IOException
        {
            // these rows would be found again and again if they could be given up for others
            text.keep();
            try
            {
                this.rows = openTextRows();
            }
            catch (Throwable t)
            {
                setCloseOfText();
                throw t;
            }
            this.size = size;
            rowsInMemory.add(this);
        }

        @Override
        public void forget()
        {
            if (rows != null)
                rows.close();
            rows = null;
        }

        private int moved(int row)
        {
            last = row;
            return row == RowIterator.END ? END_OF_STREAM : row;
        }

        @Override
        public int nextPosting() throws IOException
        {
            return rows == null ? advance(last + 1) : moved(rows.next());
        }

        @Override
        public int mark(long[] marked, int firstRow, int endRow) throws IOException
        {
            if (last >= endRow)
                return last == RowIterator.END ? END_OF_STREAM : last;
            if (rows == null)
                advance(last);
            return moved(rows.mark(marked, firstRow, endRow, last));
        }

        @Override
        public int size()
        {
            return size;
        }

        @Override
        public int advance(int targetRowID) throws IOException
        {
            if (last == RowIterator.END)
                return END_OF_STREAM;
            if (rows == null)
            {
                rows = openTextRows();
                setCloseOfText();
            }
            return moved(rows.advance(targetRowID));
        }

        @Override
        public void close() throws IOException
        {
            rowsInMemory.remove(this);
            forget();
            setCloseOfText();
        }
    }

    /**
     * The rows of a condition for the {@link FilterCache}.
     */
    private static final class KeptRows implements FilterCache.Entry
    {
        private final RowSet rows;
        /** Of a condition whose rows have one of some values at the path, those that are there. */
        @Nullable
        private final byte[] firstKey;
        @Nullable
        private final byte[] lastKey;

        private KeptRows(RowSet rows, @Nullable byte[] firstKey, @Nullable byte[] lastKey)
        {
            this.rows = rows;
            this.firstKey = firstKey;
            this.lastKey = lastKey;
        }

        @Override
        public long bytes()
        {
            return rows.bytes() + (firstKey == null ? 0 : firstKey.length + lastKey.length);
        }
    }

    static final class AllRows implements PostingList
    {
        private final int size;
        private int next;

        AllRows(int size)
        {
            this.size = size;
        }

        @Override
        public int nextPosting()
        {
            return next == size ? END_OF_STREAM : next++;
        }

        @Override
        public int size()
        {
            return size;
        }

        @Override
        public int advance(int targetRowID)
        {
            next = Math.max(next, Math.min(size, targetRowID));
            return nextPosting();
        }
    }
}
