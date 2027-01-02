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
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.hash.HashCode;
import com.google.common.hash.Hashing;

import org.agrona.collections.IntArrayList;

import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.text.FilterCache;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.SharedWalk;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.lucene.util.FixedBitSet;

/**
 * The rows of one segment whose string at a path matches a pattern, or an element of the array there. The keys of the path are walked over, which costs the more the more
 * different strings it has, or the values of given rows are looked up one by one. As long as these are fewer than the blocks of the walk, the walk isn't made.
 * If the path has {@link SegmentKeys#GRAM} keys, only the rows with all of those of the pattern are looked up, unless the walk costs less than that.
 */
public final class PatternMatches implements Closeable
{
    /** Of fewer blocks nobody asks how many matches there are before they are read. */
    private static final int MIN_BLOCKS_FOR_SAMPLE = 16;
    private static final int SAMPLES = 4;
    private static final int KEYS_OF_SAMPLE = 32;
    private static final int ROWS_TESTED_AT_ONCE = 1024;
    /** To test one row, as {@link SegmentMatches#costOfRows}. Its string is in a block of its own. */
    static final int COST_OF_TEST = PageAware.PAGE_SIZE;
    @VisibleForTesting
    static volatile int minRowsKept = 1024;
    /** So many rows that have the rarest key of a pattern are read in the time of a block. */
    private static final int ROWS_OF_GRAM_FOR_A_BLOCK = 128;
    /** Of the blocks of the strings about one in so many is read if only some letters can be the first ones. */
    private static final int BLOCKS_FOR_ONE_READ = 8;

    private final SegmentReader segment;
    private final StringPattern pattern;
    private final StepCounter steps;
    /** {@code null} for a thread that helps a search, which is the one that pays. */
    @Nullable
    private final Set<Long> walked;
    private final SegmentCondition condition;
    /** The start of the keys of the values at the path. */
    private final byte[] prefix;
    private final byte[] elements;
    /** The rows of the keys of the pattern, the fewest first, or {@code null} if the path doesn't have them. */
    @Nullable
    private List<KeyRows> grams;
    private boolean hasStrings;
    private boolean hasElements;
    /** What the walk reads. */
    private final long blocks;
    /** Whether the rows come from the walk although there are {@link #grams}. */
    private boolean isWalkInstead;
    /** For the test of a row, {@code null} if the values of the rows aren't known. */
    @Nullable
    private final Lookup lookup;
    @Nullable
    private Found found;
    private long count;
    /** How many rows were looked up. */
    private long tested;
    /** Of the rows that were looked up, {@code null} if nobody asks for them. */
    @Nullable
    private IntArrayList doubtful;

    /**
     * What the walk has found.
     */
    static final class Found implements FilterCache.Entry
    {
        /** All rows, or {@code null} if there are too many for a page or each has one value at the path. */
        @Nullable
        private final RowSet rows;
        /** Otherwise the ranks of the values that match, and that of arrays if the walk ended at some of their elements. Any array can match then. */
        @Nullable
        private final FixedBitSet ranks;
        /** Of the rows, about if there are too many. */
        private final long count;
        /** Whether the walk has gone over all keys. */
        private final boolean isComplete;
        /** Of the walk, and about of one that ends when it has too many rows for a page. */
        private final long steps;
        private final long stepsForPage;
        /** Those about which only the documents decide. */
        private final RowSet doubtful;

        private Found(@Nullable RowSet rows, @Nullable FixedBitSet ranks, RowSet doubtful, long count, boolean isComplete, long steps, long stepsForPage)
        {
            this.rows = rows;
            this.ranks = ranks;
            this.doubtful = doubtful;
            this.count = count;
            this.isComplete = isComplete;
            this.steps = steps;
            this.stepsForPage = stepsForPage;
        }

        @Override
        public long bytes()
        {
            return doubtful.bytes() + (rows == null ? ranks.ramBytesUsed() : rows.bytes());
        }
    }

    /**
     * @param rowsLeft how many rows the other conditions leave at most
     */
    PatternMatches(SegmentReader segment, SegmentCondition condition, SegmentCursor cursor, long rowsLeft) throws IOException
    {
        this(segment, condition, cursor, rowsLeft, condition.work, condition.walked);
        if (grams == null || lookup == null)
            return;
        try
        {
            findOrTake(rowsLeft);
        }
        catch (Throwable t)
        {
            close();
            throw t;
        }
    }

    private PatternMatches(SegmentReader segment, SegmentCondition condition, SegmentCursor cursor, long rowsLeft, SearchLimit work, Set<Long> walked) throws IOException
    {
        this.segment = segment;
        this.condition = condition;
        this.pattern = condition.pattern;
        this.steps = new StepCounter(work);
        this.walked = walked;
        this.prefix = condition.prefix;
        this.elements = SegmentMatches.withKind(prefix, SegmentKeys.ELEMENT);

        byte[] start = KeyPattern.start(pattern, prefix);
        byte[] startOfElements = KeyPattern.start(pattern, elements);
        if (!condition.grams.isEmpty())
        {
            List<KeyRows> found = new ArrayList<>(condition.grams.size());
            try
            {
                grams(condition.grams, cursor, found);
                long blocksOfWalk = found.isEmpty() ? 0 : blocks(start) + blocks(startOfElements);
                if (found.isEmpty() || pattern.prefix().length == 0 || blocksOfWalk * ROWS_OF_GRAM_FOR_A_BLOCK >= found.get(0).count)
                {
                    grams = found;
                    hasStrings = true;
                    hasElements = true;
                    blocks = blocksOfWalk;
                    count = grams.isEmpty() ? 0 : grams.get(0).count;
                    SegmentReader.RankColumn column = count == 0 || condition.isLeftToDocuments() ? null : segment.column(prefix, cursor);
                    lookup = column == null ? null : new Lookup(column);
                    return;
                }
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(found);
                throw t;
            }
            // Few strings can begin like the pattern.
            FileUtils.closeQuietly(found);
        }
        grams = null;
        hasStrings = cursor.seek(start, start.length) && cursor.hasPrefix(start);
        int firstRank = hasStrings ? cursor.rank() : 0;
        hasElements = hasElements(condition, cursor);
        if (!hasStrings && !hasElements)
        {
            blocks = 0;
            lookup = null;
            found = new Found(RowSet.empty(), null, RowSet.empty(), 0, true, 0, 0);
            return;
        }

        blocks = (hasStrings ? blocks(start) : 0) + (hasElements ? blocks(startOfElements) : 0);
        SegmentReader.RankColumn column = segment.column(prefix, cursor);
        lookup = column == null ? null : new Lookup(column);
        try
        {
            if (lookup == null || blocks < Math.min(rowsLeft, MIN_BLOCKS_FOR_SAMPLE))
            {
                walk(false);
                return;
            }
            count = column.rows;
            if (rowsLeft <= blocks)
                return;
            double share = share(start, firstRank, cursor);
            if (SegmentMatches.ROWS_FOR_A_PAGE / share > blocks)
                walk(false);
            else
                count = Math.max(1, (long) (count * share));
        }
        catch (Throwable t)
        {
            close();
            throw t;
        }
    }

    /**
     * @param found left empty if no row has all of them
     */
    private void grams(List<byte[]> keys, SegmentCursor cursor, List<KeyRows> found) throws IOException
    {
        long[] blocks = new long[keys.size()];
        for (int i = 0; i < blocks.length; i++)
            blocks[i] = segment.blockOf(keys.get(i), keys.get(i).length);
        boolean isAsked = false;
        for (int i = 0; i < blocks.length; i++)
        {
            if (!isAsked && cursor.isSlow())
            {
                segment.readBlocksAhead(blocks, i);
                isAsked = true;
            }
            byte[] key = keys.get(i);
            if (!cursor.find(blocks[i], key))
            {
                FileUtils.closeQuietly(found);
                found.clear();
                return;
            }
            found.add(new KeyRows(cursor, segment.rowCount()));
        }
        found.sort(Comparator.comparingInt(rows -> rows.count));
    }

    /**
     * @return whether an element of an array at the path can match
     */
    static boolean hasElements(SegmentCondition condition, SegmentCursor cursor) throws IOException
    {
        byte[] start = KeyPattern.start(condition.pattern, SegmentMatches.withKind(condition.prefix, SegmentKeys.ELEMENT));
        return cursor.seek(start, start.length) && cursor.hasPrefix(start);
    }

    private long blocks(byte[] start)
    {
        byte[] end = KeyPattern.end(start);
        long first = segment.blockOf(start, start.length);
        return (segment.blockOf(end, end.length) - first) / PageAware.PAGE_SIZE + 1;
    }

    /**
     * @return which share of the rows with the path matches, as far as a few of its strings tell
     */
    private double share(byte[] start, int firstRank, SegmentCursor cursor) throws IOException
    {
        if (!hasStrings || hasElements)
            return Double.MIN_VALUE;
        byte[] end = KeyPattern.end(start);
        cursor.seek(end, end.length);
        SegmentReader.RankColumn column = lookup.column;
        long strings = (cursor.hasPrefix(prefix) ? cursor.rank() : column.values + 1L) - firstRank;
        int[] ranks = new int[SAMPLES];
        for (int i = 0; i < SAMPLES; i++)
            ranks[i] = (int) (firstRank + strings * (2 * i + 1) / (2 * SAMPLES));
        if (segment.isAsking())
            column.askForValues(ranks, SAMPLES);
        int tests = 0;
        int matches = 0;
        KeyPattern keys = new KeyPattern(pattern, prefix, steps, segment.isCompressed());
        for (int rank : ranks)
        {
            column.seek(cursor, rank);
            for (int j = 0; j < KEYS_OF_SAMPLE; j++)
            {
                tests++;
                if (keys.test(cursor.key(), 0, 0, cursor.length()))
                    matches++;
                if (!cursor.advance() || !cursor.hasPrefix(start))
                    break;
            }
        }
        return Math.max(0.5, matches) / tests * strings / column.values;
    }

    /**
     * @return the number of rows, about if the keys weren't walked over
     */
    long count()
    {
        return found == null ? count : found.count;
    }

    /**
     * @return how many of them the walk over the strings goes over, or 0 if the rows are found without it
     */
    long blocks()
    {
        return grams == null ? blocks : 0;
    }

    /**
     * @return as {@link SegmentMatches#costOfRows}
     */
    double costOfRows()
    {
        if (grams != null)
            return isWalkCheaper(1) ? costOfWalk() : costOfGrams();
        return found != null ? found.count : costOfWalk();
    }

    private double costOfGrams()
    {
        return (double) SearchSteps.LOOKUP * count;
    }

    private double costOfWalk()
    {
        return count + (double) blocks * PageAware.PAGE_SIZE;
    }

    /**
     * @param share of the segment in which all rows that match are wanted
     * @return whether it takes less to walk over all strings than to look up those of the rows there with the rarest of the {@link #grams}
     */
    private boolean isWalkCheaper(double share)
    {
        return lookup != null && costOfWalk() < costOfGrams() * share;
    }

    /**
     * @return the same if the rows are looked for in a part of the segment: all of the strings are walked over, but a list is read from there
     */
    double costOfRowsIn(double share)
    {
        if (grams != null)
            return Math.min(costOfGrams() * share, costOfRows());
        if (found != null)
            return found.count;
        boolean isAnyRead = pattern.partLength() > 0;
        return count * share + (double) blocks * PageAware.PAGE_SIZE / (isAnyRead ? 1 : BLOCKS_FOR_ONE_READ);
    }

    /**
     * Looks for the pattern of a count in all segments at once if free threads can help.
     *
     * @param runs of rows that are counted, for each of the segments
     */
    public static void findInAll(List<SegmentReader> segments, List<int[]> runs, List<SegmentCondition> conditions, SearchLimit limit) throws IOException
    {
        SegmentCondition only = onlyPattern(conditions, true);
        if (only == null)
            return;
        List<KeyWalk> walks = new ArrayList<>(segments.size());
        for (int i = 0; i < segments.size(); i++)
        {
            SegmentReader segment = segments.get(i);
            RowRuns counted = RowRuns.of(runs.get(i), segment.rowCount());
            if (counted == null || counted.rows > 0)
                addWalk(segment, only, true, counted == null ? 1 : (double) counted.rows / segment.rowCount(), walks, limit);
        }
        start(walks, limit);
    }

    /**
     * The same in the other segments of a search for a page, if the page likely needs the rows of all of them, as the keys of the first segment were walked over and have few.
     *
     * @param first that the search has opened
     */
    public static void findInOthers(SegmentReader first, List<SegmentReader> others, List<SegmentCondition> conditions, SearchLimit limit) throws IOException
    {
        SegmentCondition only = onlyPattern(conditions, false);
        Found found = only == null ? null : found(first, only);
        if (found == null || found.count * (others.size() + 1) > SegmentMatches.ROWS_FOR_A_PAGE)
            return;
        List<KeyWalk> walks = new ArrayList<>(others.size());
        for (SegmentReader segment : others)
            addWalk(segment, only, false, 1, walks, limit);
        start(walks, limit);
    }

    /**
     * @return the pattern if no other condition leaves only some of the rows, which would then be looked up. Otherwise {@code null}
     */
    @Nullable
    private static SegmentCondition onlyPattern(List<SegmentCondition> conditions, boolean isAll)
    {
        SegmentCondition only = null;
        for (SegmentCondition condition : conditions)
        {
            if (condition.kind == SegmentCondition.Kind.NOT)
                continue;
            if (only != null || condition.kind != SegmentCondition.Kind.PATTERN || !isAll && !condition.grams.isEmpty())
                return null;
            only = condition;
        }
        return only;
    }

    private static void addWalk(SegmentReader segment, SegmentCondition pattern, boolean isAll, double share, List<KeyWalk> walks, SearchLimit limit) throws IOException
    {
        if (!isRange(pattern, segment))
            walks.add(new KeyWalk(segment, pattern, isAll, share, limit));
    }

    private static void start(List<KeyWalk> walks, SearchLimit limit) throws IOException
    {
        walks.sort(Comparator.comparingInt(walk -> -walk.segment.rowCount()));
        SharedWalk.start(walks, limit);
    }

    /**
     * @return whether the search takes the rows from the keys of the strings with a start, which are in one place
     */
    private static boolean isRange(SegmentCondition pattern, SegmentReader segment) throws IOException
    {
        if (!pattern.isStartOfString())
            return false;
        try (SegmentCursor cursor = segment.cursor())
        {
            return !hasElements(pattern, cursor);
        }
    }

    private static final class KeyWalk implements SharedWalk.Part
    {
        private final SegmentReader segment;
        private final SegmentCondition condition;
        private final boolean isAll;
        private final double share;
        private final SearchLimit ofSearch;

        private KeyWalk(SegmentReader segment, SegmentCondition condition, boolean isAll, double share, SearchLimit ofSearch)
        {
            this.segment = segment;
            this.condition = condition;
            this.isAll = isAll;
            this.share = share;
            this.ofSearch = ofSearch;
        }

        @Override
        public boolean isKnown()
        {
            HashCode key = key(condition.pattern, condition.prefix);
            if (segment.found(key) == null && !FilterCache.instance.has(segment.id(), key))
                return false;
            Found found = isAll ? found(segment, condition) : null;
            return !isAll || found != null && found.isComplete;
        }

        @Override
        public void walk(SearchLimit limit) throws IOException
        {
            try (Prefetches prefetches = segment.isAsking() ? new Prefetches() : null)
            {
                SegmentReader own = segment.forHelper(prefetches);
                // the search pays for it when it uses what was found
                try (SegmentCursor cursor = own.cursor(); PatternMatches matches = new PatternMatches(own, condition, cursor, 0, limit, null))
                {
                    if (matches.grams != null && !matches.isWalkInstead(isAll, share))
                        return;
                    // the search looks up the strings of so few rows
                    if (share < 1 && share * segment.rowCount() * COST_OF_TEST < matches.costOfRowsIn(share))
                        return;
                    if (!matches.isFound(isAll))
                        matches.walkOverKeys(isAll);
                    if (matches.found != null)
                        keep(segment, condition.pattern, condition.prefix, matches.found, ofSearch);
                }
            }
        }
    }

    /**
     * Takes the rows that a search has found before. If the pattern comes again they are found for the next ones, unless fewer rows than that have to be looked up.
     */
    private void findOrTake(long rowsLeft) throws IOException
    {
        Found kept = found(segment, condition);
        if (kept == null || !kept.isComplete)
        {
            HashCode key = key(pattern, prefix);
            // the rows that match, and the doubtful ones
            long bytes = 2 * Math.min(Integer.BYTES * count, segment.rowCount() / Byte.SIZE);
            if (rowsLeft < count || isWalkCheaper(1) || !FilterCache.instance.isWanted(key, bytes))
                return;
            SearchLimit limit = steps.limit();
            long mostSteps = count * (SearchSteps.LOOKUP + SearchSteps.ENTRY + (long) SearchSteps.ROW_TESTED * (grams.size() - 1));
            if (!limit.tryHold(segment, this, bytes) || !limit.spendOnKeptRows(mostSteps))
            {
                limit.release(segment, this);
                FilterCache.instance.onRefusal(key);
                return;
            }
            try
            {
                // each step counts when it is taken
                limit.giveBack(mostSteps, 0, 0, 0);
                kept = findByGrams();
            }
            catch (Throwable t)
            {
                FilterCache.instance.onFailure(key);
                throw t;
            }
            limit.release(segment, this);
            walked.add(segment.id());
            walked.add(idOfAll());
            FilterCache.instance.put(segment.id(), key, kept);
            if (!FilterCache.instance.has(segment.id(), key))
                FilterCache.instance.onRefusal(key);
            keep(segment, pattern, prefix, kept, limit);
        }
        found = kept;
        FileUtils.closeQuietly(grams);
        grams = null;
    }

    private Found findByGrams() throws IOException
    {
        long stepsBefore = steps.total();
        RowSet.Builder rows = new RowSet.Builder(segment.rowCount(), bytes -> true, 0);
        RowSet.Builder undecided = new RowSet.Builder(segment.rowCount(), bytes -> true, 0);
        doubtful = new IntArrayList();
        try (PostingList all = new RowsWithGrams(true))
        {
            for (int row = all.nextPosting(); row != PostingList.END_OF_STREAM; row = all.nextPosting())
            {
                rows.add(row);
                if (doubtful.size() == ROWS_TESTED_AT_ONCE)
                    addDoubtfulTo(undecided);
            }
            addDoubtfulTo(undecided);
        }
        finally
        {
            doubtful = null;
        }
        long taken = steps.total() - stepsBefore;
        RowSet found = rows.build().compact();
        return new Found(found, null, undecided.build().compact(), found.size(), true, taken, taken);
    }

    private void addDoubtfulTo(RowSet.Builder rows)
    {
        rows.add(doubtful.toIntArray(), 0, doubtful.size());
        doubtful.clear();
    }

    static HashCode key(StringPattern pattern, byte[] prefix)
    {
        return Hashing.sha256().newHasher()
                      .putInt(SegmentCondition.Kind.PATTERN.ordinal())
                      .putInt(prefix.length)
                      .putBytes(prefix)
                      .putUnencodedChars(pattern.definition())
                      .hash();
    }

    @Nullable
    private static Found found(SegmentReader segment, SegmentCondition condition)
    {
        HashCode key = key(condition.pattern, condition.prefix);
        Found found = segment.found(key);
        return found != null ? found : (Found) FilterCache.instance.get(segment.id(), key);
    }

    /**
     * Keeps what a walk has found for the rest of the search, whether or not the cache takes it. A page and the count beside it have their own conditions, but the same segments.
     */
    private static void keep(SegmentReader segment, StringPattern pattern, byte[] prefix, Found found, SearchLimit limit)
    {
        if (limit.tryHold(found, segment, found.bytes()))
            segment.keep(key(pattern, prefix), found);
    }

    private boolean isFound(boolean isAll)
    {
        return found != null && (found.isComplete || !isAll);
    }

    /**
     * @param isAll whether all rows are needed, or as many as a page needs, so that the walk can end when it has more
     */
    private void walk(boolean isAll) throws IOException
    {
        if (!isFound(isAll) && walked != null)
            found = found(segment, condition);
        if (!isFound(isAll))
            walkOverKeys(isAll);
        // so that a search ends in the same way whatever was looked for before
        else if (walked != null && walked.add(isAll ? idOfAll() : segment.id()))
        {
            steps.addAgain(isAll ? found.steps : found.stepsForPage);
            walked.add(segment.id());
            if (found.stepsForPage == found.steps)
                walked.add(idOfAll());
        }
    }

    /**
     * @return what stands in {@link #walked} for a walk over all keys of the segment
     */
    private long idOfAll()
    {
        return ~segment.id();
    }

    private void walkOverAll() throws IOException
    {
        if (!isFound(true) || walked != null && !walked.contains(idOfAll()))
            walk(true);
    }

    private void walkOverKeys(boolean isAll) throws IOException
    {
        try (SegmentCursor cursor = segment.cursor())
        {
            found = new Walk(cursor, isAll).found();
            steps.finish();
        }
        if (walked != null)
        {
            walked.add(segment.id());
            if (found.isComplete)
                walked.add(idOfAll());
        }
        FilterCache.instance.put(segment.id(), key(pattern, prefix), found);
        keep(segment, pattern, prefix, found, steps.limit());
    }

    /**
     * @param isAll whether all rows will be read, or as many as a page needs
     * @param share of the segment in which they are
     */
    PostingList rows(boolean isAll, double share) throws IOException
    {
        if (grams != null && !isWalkInstead(isAll, share))
            return grams.isEmpty() ? PostingList.EMPTY : new RowsWithGrams(true);
        if (isAll)
            walkOverAll();
        if (found != null && found.rows != null)
            return new FoundRows(found.rows);
        return new RowsByLookup();
    }

    /**
     * @return the rows of the keys of the pattern, the fewest first, if the path has them
     */
    List<KeyRows> lists()
    {
        return grams == null ? Collections.emptyList() : grams;
    }

    /**
     * As {@link SegmentMatches#candidates}.
     */
    PostingList candidates(boolean isAll, double share) throws IOException
    {
        return grams == null || grams.isEmpty() || isWalkInstead(isAll, share) ? rows(isAll, share) : new RowsWithGrams(false);
    }

    private boolean isWalkInstead(boolean isAll, double share) throws IOException
    {
        if (!isWalkInstead && isAll && isWalkCheaper(share))
            walkInstead();
        return isWalkInstead;
    }

    private void walkInstead() throws IOException
    {
        try (SegmentCursor cursor = segment.cursor())
        {
            byte[] start = KeyPattern.start(pattern, prefix);
            hasStrings = cursor.seek(start, start.length) && cursor.hasPrefix(start);
            hasElements = hasElements(condition, cursor);
        }
        isWalkInstead = true;
    }

    /**
     * As {@link SegmentMatches#confirm}.
     */
    int confirm(int[] rows, int size) throws IOException
    {
        // without these keys the candidates match
        return grams == null || isWalkInstead ? size : lookup == null ? withDoubts(rows, size) : filterByStrings(rows, size);
    }

    /**
     * Must be called before {@link #addDoubtful}, and before any row is looked up.
     */
    void keepDoubtful() throws IOException
    {
        doubtful = new IntArrayList();
        if (found != null)
            walkOverAll();
    }

    /**
     * Adds those of the rows that were found so far whose strings are longer than the keys, so that they may not match, and maybe others.
     */
    void addDoubtful(int from, int end, IntArrayList rows) throws IOException
    {
        int left = 0;
        for (int i = 0; i < doubtful.size(); i++)
        {
            int row = doubtful.getInt(i);
            if (row >= end)
                doubtful.setInt(left++, row);
            else if (row >= from)
                rows.addInt(row);
        }
        while (doubtful.size() > left)
            doubtful.popInt();
        if (found == null || found.doubtful.isEmpty())
            return;
        RowIterator ofWalk = found.doubtful.iterator();
        for (int row = ofWalk.advance(from); row < end; row = ofWalk.next())
            rows.addInt(row);
    }

    private int withDoubts(int[] rows, int size)
    {
        for (int i = 0; i < size && doubtful != null; i++)
            doubtful.addInt(rows[i]);
        return size;
    }

    /**
     * As {@link SegmentMatches#filter}.
     */
    int filter(int[] rows, int size) throws IOException
    {
        if (grams != null && !isWalkInstead)
            return filterByGrams(rows, size);
        tested += size;
        if (found == null && tested > blocks)
            walk(doubtful != null);
        if (found == null || found.rows == null)
            return filterByStrings(rows, size);
        return found.rows.filter(rows, size);
    }

    private int filterByGrams(int[] rows, int size) throws IOException
    {
        for (KeyRows gram : grams)
        {
            steps.add((long) SearchSteps.ROW_TESTED * size);
            size = SegmentMatches.filterByKey(gram, rows, size);
        }
        return lookup == null ? withDoubts(rows, size) : filterByStrings(rows, size);
    }

    private int filterByStrings(int[] rows, int size) throws IOException
    {
        int[] ranks = lookup.askFor(rows, size);
        int kept = 0;
        for (int i = 0; i < size; i++)
        {
            if (lookup.matches(rows[i], ranks == null ? lookup.column.rank(rows[i]) : ranks[i]))
                rows[kept++] = rows[i];
        }
        return kept;
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(lookup);
        if (grams != null)
            FileUtils.closeQuietly(grams);
    }

    /**
     * Goes over the strings of the path.
     */
    private final class Walk
    {
        private final SegmentCursor cursor;
        private final boolean isAll;
        private final int maxRows = Math.max(minRowsKept, segment.rowCount() / Integer.SIZE);
        private final RowSet.Builder rows = new RowSet.Builder(segment.rowCount(), bytes -> true, 0);
        private long added;
        private int[] ranks = new int[64];
        private int rankCount;
        private FixedBitSet manyRanks;
        private long count;
        private final RowSet.Builder undecided = new RowSet.Builder(segment.rowCount(), bytes -> true, 0);
        private final long stepsBefore = steps.total();
        private boolean isComplete = true;
        private long stepsForPage = -1;

        private Walk(SegmentCursor cursor, boolean isAll)
        {
            this.cursor = cursor;
            this.isAll = isAll;
        }

        private Found found() throws IOException
        {
            if (hasStrings)
                addStrings();
            if (hasElements)
                addElements();
            long taken = steps.total() - stepsBefore;
            if (stepsForPage < 0)
                stepsForPage = taken;
            if (manyRanks != null)
                return new Found(null, manyRanks, undecided.build(), Math.min(count, segment.documents()), isComplete, taken, stepsForPage);
            RowSet all = rows.build();
            return new Found(all, null, undecided.build(), all.size(), true, taken, stepsForPage);
        }

        private void addStrings() throws IOException
        {
            KeyPattern keys = new KeyPattern(pattern, prefix, steps, segment.isCompressed());
            try (BlocksOfPattern blocks = keys.canBeginWithAny() ? null : new BlocksOfPattern(segment, keys))
            {
                for (boolean isAtMatch = cursor.firstMatch(keys, blocks); isAtMatch; isAtMatch = cursor.nextMatch(keys, blocks))
                {
                    if (keys.isDoubtful())
                    {
                        if (grams != null)
                        {
                            addRowsWithGrams();
                            continue;
                        }
                        addRows(undecided);
                    }
                    count += cursor.count();
                    if (manyRanks != null)
                    {
                        manyRanks.set(rank());
                        continue;
                    }
                    boolean areMany = areTooMany();
                    // the value of a row with an array doesn't tell which elements it has, and that of a long string not which pieces
                    if (lookup != null && grams == null && !(hasElements && isAll))
                    {
                        if (rankCount == ranks.length)
                            ranks = Arrays.copyOf(ranks, 2 * rankCount);
                        ranks[rankCount++] = rank();
                        if (areMany)
                        {
                            keepRanks();
                            continue;
                        }
                    }
                    addRows(rows);
                }
            }
        }

        private void addElements() throws IOException
        {
            KeyPattern keys = new KeyPattern(pattern, elements, steps, segment.isCompressed());
            try (BlocksOfPattern blocks = keys.canBeginWithAny() ? null : new BlocksOfPattern(segment, keys))
            {
                for (boolean isAtMatch = cursor.firstMatch(keys, blocks); isAtMatch; isAtMatch = cursor.nextMatch(keys, blocks))
                {
                    if (manyRanks != null || areTooMany())
                    {
                        if (!isAll)
                        {
                            endAtElements();
                            return;
                        }
                        if (stepsForPage < 0)
                            stepsForPage = steps.total() - stepsBefore;
                    }
                    if (keys.isDoubtful())
                    {
                        if (grams != null)
                        {
                            addRowsWithGrams();
                            continue;
                        }
                        addRows(undecided);
                    }
                    addRows(rows);
                }
            }
        }

        /**
         * Adds those of the current key that can match, as the {@link #grams} are those of the whole string, also if it is longer than its key.
         */
        private void addRowsWithGrams() throws IOException
        {
            int[] some = new int[Math.min(cursor.count(), ROWS_TESTED_AT_ONCE)];
            try (PostingList list = cursor.postingList())
            {
                int row = list.nextPosting();
                while (row != PostingList.END_OF_STREAM)
                {
                    int size = 0;
                    for (; size < some.length && row != PostingList.END_OF_STREAM; row = list.nextPosting())
                        some[size++] = row;
                    steps.add((long) SearchSteps.ENTRY * size);
                    for (KeyRows gram : grams)
                    {
                        steps.add((long) SearchSteps.ROW_TESTED * size);
                        size = SegmentMatches.filterByKey(gram, some, size);
                    }
                    undecided.add(some, 0, size);
                    rows.add(some, 0, size);
                }
            }
        }

        /**
         * Adds those of the current key.
         *
         * @return whether there are too many rows for a page, and the values of the rows are known
         */
        private boolean areTooMany()
        {
            added += cursor.count();
            return lookup != null && added > maxRows;
        }

        /**
         * Which arrays have the elements isn't kept, so the documents of all of them have to be looked at.
         */
        private void endAtElements() throws IOException
        {
            isComplete = false;
            if (manyRanks == null)
                keepRanks();
            // a path through arrays has one entry without a value for all
            byte[] array = SegmentKeys.isOfAny(prefix) ? prefix : SegmentKeys.key(prefix, SegmentKeys.ARRAY);
            if (cursor.find(array, array.length))
            {
                manyRanks.set(rank());
                count += cursor.count();
            }
        }

        private void addRows(RowSet.Builder rows) throws IOException
        {
            steps.add(SearchSteps.ENTRY * cursor.count());
            if (cursor.count() <= SegmentWriter.MAX_ROWS_IN_BLOCK)
            {
                int[] some = new int[cursor.count()];
                cursor.rows(some, 0);
                rows.add(some, 0, some.length);
                return;
            }
            try (PostingList list = cursor.postingList())
            {
                rows.add(list);
            }
        }

        private int rank()
        {
            int rank = cursor.rank();
            if (rank < 1 || rank > lookup.column.values)
                throw segment.damagedKeys("A string has the rank " + rank + " of " + lookup.column.values);
            return rank;
        }

        private void keepRanks()
        {
            manyRanks = new FixedBitSet(lookup.column.values + 1);
            for (int i = 0; i < rankCount; i++)
                manyRanks.set(ranks[i]);
            ranks = null;
        }
    }

    private static final class FoundRows implements MarkedRows
    {
        private final RowSet rows;
        private final RowIterator iterator;
        private int row = -1;

        private FoundRows(RowSet rows)
        {
            this.rows = rows;
            this.iterator = rows.iterator();
        }

        @Override
        public int nextPosting() throws IOException
        {
            return row = iterator.next();
        }

        @Override
        public int advance(int target) throws IOException
        {
            return row = iterator.advance(target);
        }

        @Override
        public int mark(long[] marked, int firstRow, int endRow) throws IOException
        {
            return row = iterator.mark(marked, firstRow, endRow, row);
        }

        @Override
        public int size()
        {
            return rows.size();
        }
    }

    /**
     * Tests single rows by their values.
     */
    private final class Lookup implements Closeable
    {
        private final SegmentReader.RankColumn column;
        /** Opened when it is needed. */
        @Nullable
        private SegmentCursor cursor;
        private KeyPattern keys;
        private int lastRank;

        private Lookup(SegmentReader.RankColumn column)
        {
            this.column = column;
        }

        /**
         * Asks for what {@link #matches} reads for the rows.
         */
        @Nullable
        private int[] askFor(int[] rows, int size) throws IOException
        {
            if (size == 0 || !segment.isAsking())
                return null;
            int asked = column.askForRanks(rows, 0, size);
            segment.startAsked();
            if (found != null)
                return null;
            int[] ranks = column.ranks(rows, size, asked);
            column.askForValues(ranks, size);
            return ranks;
        }

        private boolean matches(int row, int rank) throws IOException
        {
            if (rank == 0)
                return false;
            if (found != null)
                return found.ranks.get(rank);
            steps.add(SearchSteps.LOOKUP);
            if (cursor == null)
            {
                cursor = segment.cursor();
                keys = new KeyPattern(pattern, prefix, steps, segment.isCompressed());
            }
            if (rank != lastRank)
            {
                column.seek(cursor, rank);
                lastRank = rank;
            }
            // the only value of a path through arrays tells that some element has it
            boolean isArray = cursor.length() == prefix.length || cursor.key()[prefix.length] == SegmentKeys.ARRAY;
            if (isArray ? !hasElements : cursor.key()[prefix.length] != SegmentKeys.STRING || !keys.test(cursor.key(), 0, 0, cursor.length()))
                return false;
            if (doubtful != null && (isArray || keys.isDoubtful()))
                doubtful.addInt(row);
            return true;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(column, cursor);
        }
    }

    /**
     * The rows that match, found by a look at each row that has the path. When that has cost as much as the walk, the walk is made.
     */
    private final class RowsByLookup implements PostingList
    {
        private static final int MAX_ROWS_ASKED = 256;

        private final Lookup ownLookup;
        private int next;
        private long looks;
        private int[] rows;
        private int[] ranks;
        private int size;
        private int position;
        @Nullable
        private PostingList others;

        private RowsByLookup() throws IOException
        {
            ownLookup = new Lookup(segment.column(prefix));
        }

        @Override
        public int nextPosting() throws IOException
        {
            if (others != null)
                return others.nextPosting();
            while ((next = nextRow()) < segment.rowCount())
            {
                if (found == null && looks++ == blocks)
                    walk(doubtful != null);
                if (found != null && found.rows != null)
                {
                    others = new FoundRows(found.rows);
                    return others.advance(next);
                }
                if (position == size && segment.isAsking())
                    askForRows();
                int rank = ranks == null ? ownLookup.column.rank(next) : ranks[position];
                next++;
                if (ownLookup.matches(next - 1, rank))
                    return next - 1;
            }
            return END_OF_STREAM;
        }

        private int nextRow() throws IOException
        {
            while (position < size && rows[position] < next)
                position++;
            return position < size ? rows[position] : ownLookup.column.nextRow(next);
        }

        private void askForRows() throws IOException
        {
            if (rows == null)
                rows = new int[SegmentMatches.ROWS_FOR_A_PAGE / 2];
            else if (rows.length < MAX_ROWS_ASKED)
                rows = new int[Math.min(MAX_ROWS_ASKED, 2 * rows.length)];
            position = 0;
            rows[0] = next;
            size = 1;
            for (int row = next + 1; size < rows.length && (row = ownLookup.column.nextRow(row)) < segment.rowCount(); row++)
                rows[size++] = row;
            ranks = ownLookup.askFor(rows, size);
        }

        @Override
        public int size()
        {
            return (int) Math.min(count(), Integer.MAX_VALUE);
        }

        @Override
        public int advance(int targetRowID) throws IOException
        {
            if (others != null)
                return others.advance(targetRowID);
            next = Math.max(next, targetRowID);
            return nextPosting();
        }

        @Override
        public void close()
        {
            ownLookup.close();
        }
    }

    /**
     * The rows that have all keys of the pattern, and match it as far as the segment knows if they are confirmed.
     */
    private final class RowsWithGrams implements PostingList
    {
        private static final int MAX_ROWS_ASKED = 256;

        private final PostingList fewest;
        @Nullable
        private final Lookup ownLookup;
        /** The next rows of the first key, for which the other lists were asked. */
        private int[] rows = new int[SegmentMatches.ROWS_FOR_A_PAGE];
        private int size;
        private int next;

        private RowsWithGrams(boolean isConfirmed) throws IOException
        {
            ownLookup = lookup == null || !isConfirmed ? null : new Lookup(segment.column(prefix));
            fewest = grams.get(0).postings();
        }

        @Override
        public int nextPosting() throws IOException
        {
            return firstFrom(nextOfFewest());
        }

        private int firstFrom(int row) throws IOException
        {
            while (row != END_OF_STREAM && !isMatch(row))
                row = nextOfFewest();
            return row;
        }

        private int nextOfFewest() throws IOException
        {
            if (!segment.isAsking())
                return fewest.nextPosting();
            if (next == size)
                readRows(fewest.nextPosting());
            return next < size ? rows[next++] : END_OF_STREAM;
        }

        /**
         * Reads rows from this one on, and asks all lists for them.
         */
        private void readRows(int row) throws IOException
        {
            if (size == rows.length && size < MAX_ROWS_ASKED)
                rows = new int[Math.min(MAX_ROWS_ASKED, 2 * size)];
            size = 0;
            next = 0;
            while (row != END_OF_STREAM)
            {
                rows[size++] = row;
                if (size == rows.length)
                    break;
                row = fewest.nextPosting();
            }
            for (int i = 1; i < grams.size(); i++)
                grams.get(i).askForTests(rows, size);
            segment.startAsked();
        }

        private boolean isMatch(int row) throws IOException
        {
            steps.add(SearchSteps.ENTRY);
            for (int i = 1; i < grams.size(); i++)
            {
                steps.add(SearchSteps.ROW_TESTED);
                if (!grams.get(i).contains(row))
                    return false;
            }
            if (ownLookup != null)
                return ownLookup.matches(row, ownLookup.column.rank(row));
            if (lookup == null && doubtful != null)
                doubtful.addInt(row);
            return true;
        }

        @Override
        public int size()
        {
            return grams.get(0).count;
        }

        @Override
        public int advance(int targetRowID) throws IOException
        {
            if (!segment.isAsking())
                return firstFrom(fewest.advance(targetRowID));
            while (next < size && rows[next] < targetRowID)
                next++;
            if (next == size)
                readRows(fewest.advance(targetRowID));
            return nextPosting();
        }

        @Override
        public void close() throws IOException
        {
            FileUtils.close(fewest, ownLookup);
        }
    }
}
