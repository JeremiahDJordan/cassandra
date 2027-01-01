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
import org.apache.cassandra.index.sai.postings.IntArrayPostingList;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.LSBRadixSorter;

/**
 * The rows of one segment whose string at a path matches a pattern, or an element of the array there. The keys of the path are walked over, which costs the more the more
 * different strings it has, or the values of given rows are looked up one by one. As long as these are fewer than the blocks of the walk, the walk isn't made.
 * If the path has {@link SegmentKeys#GRAM} keys, only the rows with all of those of the pattern are looked up.
 */
public final class PatternMatches implements Closeable
{
    /** Of fewer blocks nobody asks how many matches there are before they are read. */
    private static final int MIN_BLOCKS_FOR_SAMPLE = 16;
    private static final int SAMPLES = 4;
    private static final int KEYS_OF_SAMPLE = 32;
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
    /** The start of the keys of the values at the path. */
    private final byte[] prefix;
    private final byte[] elements;
    /** The rows of the keys of the pattern, the fewest first, or {@code null} if the path doesn't have them. */
    @Nullable
    private final List<KeyRows> grams;
    private final boolean hasStrings;
    private final boolean hasElements;
    /** What the walk reads. */
    private final long blocks;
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
        /** All rows, ascending, or {@code null} if there are too many. */
        @Nullable
        private final int[] rows;
        /** Otherwise the ranks of the values at the path that match. */
        @Nullable
        private final FixedBitSet ranks;
        /** Of the rows, about if there are too many. */
        private final long count;
        /** Of the walk. */
        private final long steps;
        /** Those about which only the documents decide. */
        private final RowSet doubtful;

        private Found(@Nullable int[] rows, @Nullable FixedBitSet ranks, RowSet doubtful, long count, long steps)
        {
            this.rows = rows;
            this.ranks = ranks;
            this.doubtful = doubtful;
            this.count = count;
            this.steps = steps;
        }

        @Override
        public long bytes()
        {
            return doubtful.bytes() + (rows == null ? ranks.ramBytesUsed() : (long) rows.length * Integer.BYTES);
        }
    }

    /**
     * @param rowsLeft how many rows the other conditions leave at most
     */
    PatternMatches(SegmentReader segment, SegmentCondition condition, SegmentCursor cursor, long rowsLeft) throws IOException
    {
        this(segment, condition, cursor, rowsLeft, condition.work, condition.walked);
    }

    private PatternMatches(SegmentReader segment, SegmentCondition condition, SegmentCursor cursor, long rowsLeft, SearchLimit work, Set<Long> walked) throws IOException
    {
        this.segment = segment;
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
                if (found.isEmpty() || pattern.prefix().length == 0 || (blocks(start) + blocks(startOfElements)) * ROWS_OF_GRAM_FOR_A_BLOCK >= found.get(0).count)
                {
                    grams = found;
                    hasStrings = true;
                    hasElements = true;
                    blocks = Long.MAX_VALUE;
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
            found = new Found(new int[0], null, RowSet.empty(), 0, 0);
            return;
        }

        blocks = (hasStrings ? blocks(start) : 0) + (hasElements ? blocks(startOfElements) : 0);
        SegmentReader.RankColumn column = segment.column(prefix, cursor);
        lookup = column == null ? null : new Lookup(column);
        try
        {
            if (lookup == null || blocks < Math.min(rowsLeft, MIN_BLOCKS_FOR_SAMPLE))
            {
                walk();
                return;
            }
            count = column.rows;
            if (rowsLeft <= blocks)
                return;
            double share = share(start, firstRank, cursor);
            if (SegmentMatches.ROWS_FOR_A_PAGE / share > blocks)
                walk();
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
     * @return how many of them the walk over the strings goes over
     */
    long blocks()
    {
        return blocks;
    }

    /**
     * @return as {@link SegmentMatches#costOfRows}
     */
    double costOfRows()
    {
        if (grams != null)
            return (double) SearchSteps.LOOKUP * count;
        return found != null ? found.count : count + (double) blocks * PageAware.PAGE_SIZE;
    }

    /**
     * @return the same if the rows are looked for in a part of the segment: all of the strings are walked over, but a list is read from there
     */
    double costOfRowsIn(double share)
    {
        if (grams != null)
            return costOfRows() * share;
        if (found != null)
            return found.count;
        boolean isAnyRead = pattern.partLength() > 0;
        return count * share + (double) blocks * PageAware.PAGE_SIZE / (isAnyRead ? 1 : BLOCKS_FOR_ONE_READ);
    }

    /**
     * Looks for the pattern of a count in all segments at once if free threads can help.
     */
    public static void findInAll(List<SegmentReader> segments, List<SegmentCondition> conditions, SearchLimit limit) throws IOException
    {
        find(segments, onlyPattern(conditions), limit);
    }

    /**
     * The same in the other segments of a search for a page, if the page likely needs the rows of all of them, as the keys of the first segment were walked over and have few.
     *
     * @param first that the search has opened
     */
    public static void findInOthers(SegmentReader first, List<SegmentReader> others, List<SegmentCondition> conditions, SearchLimit limit) throws IOException
    {
        SegmentCondition only = onlyPattern(conditions);
        Found found = only == null ? null : found(first, only.pattern, only.prefix);
        if (found != null && found.count * (others.size() + 1) <= SegmentMatches.ROWS_FOR_A_PAGE)
            find(others, only, limit);
    }

    /**
     * @return the pattern if no other condition leaves only some of the rows, which would then be looked up. Otherwise {@code null}
     */
    @Nullable
    private static SegmentCondition onlyPattern(List<SegmentCondition> conditions)
    {
        SegmentCondition only = null;
        for (SegmentCondition condition : conditions)
        {
            if (condition.kind == SegmentCondition.Kind.NOT)
                continue;
            if (only != null || condition.kind != SegmentCondition.Kind.PATTERN || !condition.grams.isEmpty())
                return null;
            only = condition;
        }
        return only;
    }

    private static void find(List<SegmentReader> segments, @Nullable SegmentCondition pattern, SearchLimit limit) throws IOException
    {
        if (pattern == null)
            return;
        List<KeyWalk> walks = new ArrayList<>(segments.size());
        for (SegmentReader segment : segments)
        {
            // what a thread finds gets to the search through the cache, which are the rows or the ranks, and those in doubt
            if (FilterCache.instance.canHold(2L * segment.rowCount() / Byte.SIZE))
                walks.add(new KeyWalk(segment, pattern));
        }
        walks.sort(Comparator.comparingInt(walk -> -walk.segment.rowCount()));
        SharedWalk.start(walks, limit);
    }

    private static final class KeyWalk implements SharedWalk.Part
    {
        private final SegmentReader segment;
        private final SegmentCondition condition;

        private KeyWalk(SegmentReader segment, SegmentCondition condition)
        {
            this.segment = segment;
            this.condition = condition;
        }

        @Override
        public boolean isKnown()
        {
            return FilterCache.instance.has(segment.id(), key(condition.pattern, condition.prefix));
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
                    if (matches.grams == null && matches.found == null)
                        matches.walkOverKeys();
                }
            }
        }
    }

    private static HashCode key(StringPattern pattern, byte[] prefix)
    {
        return Hashing.sha256().newHasher()
                      .putInt(SegmentCondition.Kind.PATTERN.ordinal())
                      .putInt(prefix.length)
                      .putBytes(prefix)
                      .putUnencodedChars(pattern.definition())
                      .hash();
    }

    @Nullable
    private static Found found(SegmentReader segment, StringPattern pattern, byte[] prefix)
    {
        return (Found) FilterCache.instance.get(segment.id(), key(pattern, prefix));
    }

    private void walk() throws IOException
    {
        found = walked == null ? null : found(segment, pattern, prefix);
        if (found == null)
            walkOverKeys();
        // so that a search ends in the same way whatever was looked for before
        else if (walked.add(segment.id()))
            steps.addAgain(found.steps);
    }

    private void walkOverKeys() throws IOException
    {
        try (SegmentCursor cursor = segment.cursor())
        {
            found = new Walk(cursor).found();
            steps.finish();
        }
        if (walked != null)
            walked.add(segment.id());
        FilterCache.instance.put(segment.id(), key(pattern, prefix), found);
    }

    /**
     * @param isAll whether all rows will be read, or as many as a page needs
     */
    PostingList rows(boolean isAll) throws IOException
    {
        if (grams != null)
            return grams.isEmpty() ? PostingList.EMPTY : new RowsWithGrams(true);
        if (found == null && isAll)
            walk();
        if (found != null && found.rows != null)
            return new IntArrayPostingList(found.rows);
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
    PostingList candidates(boolean isAll) throws IOException
    {
        return grams == null || grams.isEmpty() ? rows(isAll) : new RowsWithGrams(false);
    }

    /**
     * As {@link SegmentMatches#confirm}.
     */
    int confirm(int[] rows, int size) throws IOException
    {
        // without these keys the candidates match
        return grams == null ? size : lookup == null ? withDoubts(rows, size) : filterByStrings(rows, size);
    }

    /**
     * Must be called before {@link #addDoubtful}, and before any row is looked up.
     */
    void keepDoubtful()
    {
        doubtful = new IntArrayList();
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
        if (grams != null)
            return filterByGrams(rows, size);
        tested += size;
        if (found == null && tested > blocks)
            walk();
        if (found == null || found.rows == null)
            return filterByStrings(rows, size);
        return RowSet.filter(rows, size, found.rows, found.rows.length, true);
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
        private final int maxRows = Math.max(minRowsKept, segment.rowCount() / Integer.SIZE);
        private int[] rows = new int[64];
        private int size;
        private int[] ranks = new int[64];
        private int rankCount;
        private FixedBitSet manyRanks;
        private long count;
        private final RowSet.Builder undecided = new RowSet.Builder(segment.rowCount(), bytes -> true, 0);
        private final long stepsBefore = steps.total();

        private Walk(SegmentCursor cursor)
        {
            this.cursor = cursor;
        }

        private Found found() throws IOException
        {
            if (hasStrings)
                addStrings();
            if (hasElements)
                addElements();
            if (manyRanks != null)
                return new Found(null, manyRanks, undecided.build(), Math.min(count, segment.documents()), steps.total() - stepsBefore);
            new LSBRadixSorter().sort(Integer.SIZE - Integer.numberOfLeadingZeros(segment.rowCount()), rows, size);
            int kept = 0;
            for (int i = 0; i < size; i++)
            {
                if (kept == 0 || rows[kept - 1] != rows[i])
                    rows[kept++] = rows[i];
            }
            return new Found(Arrays.copyOf(rows, kept), null, undecided.build(), kept, steps.total() - stepsBefore);
        }

        private void addStrings() throws IOException
        {
            KeyPattern keys = new KeyPattern(pattern, prefix, steps, segment.isCompressed());
            try (BlocksOfPattern blocks = keys.canBeginWithAny() ? null : new BlocksOfPattern(segment, keys))
            {
                for (boolean isAtMatch = cursor.firstMatch(keys, blocks); isAtMatch; isAtMatch = cursor.nextMatch(keys, blocks))
                {
                    count += cursor.count();
                    if (keys.isDoubtful())
                        addDoubtfulRows();
                    if (manyRanks != null)
                    {
                        manyRanks.set(rank());
                        continue;
                    }
                    if (lookup != null)
                    {
                        if (rankCount == ranks.length)
                            ranks = Arrays.copyOf(ranks, 2 * rankCount);
                        ranks[rankCount++] = rank();
                    }
                    if (!addRows())
                        keepRanks();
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
                    count += cursor.count();
                    if (keys.isDoubtful())
                        addDoubtfulRows();
                    if (manyRanks == null && addRows())
                        continue;
                    // which arrays have the elements isn't kept, so the documents of all of them have to be looked at. A path through arrays has one entry without a value for all
                    keepRanks();
                    byte[] array = SegmentKeys.isOfAny(prefix) ? prefix : SegmentKeys.key(prefix, SegmentKeys.ARRAY);
                    if (cursor.find(array, array.length))
                    {
                        manyRanks.set(rank());
                        count += cursor.count();
                        addDoubtfulRows();
                    }
                    return;
                }
            }
        }

        private void addDoubtfulRows() throws IOException
        {
            steps.add(SearchSteps.ENTRY * cursor.count());
            if (cursor.count() <= SegmentWriter.MAX_ROWS_IN_BLOCK)
            {
                int[] some = new int[cursor.count()];
                cursor.rows(some, 0);
                undecided.add(some, 0, some.length);
                return;
            }
            try (PostingList list = cursor.postingList())
            {
                for (int row = list.nextPosting(); row != PostingList.END_OF_STREAM; row = list.nextPosting())
                    undecided.add(row);
            }
        }

        private int rank()
        {
            int rank = cursor.rank();
            if (rank < 1 || rank > lookup.column.values)
                throw segment.damagedKeys("A string has the rank " + rank + " of " + lookup.column.values);
            return rank;
        }

        /**
         * @return false if there would be too many, and the values of the rows are known
         */
        private boolean addRows() throws IOException
        {
            int more = cursor.count();
            if (lookup != null && size + (long) more > maxRows)
                return false;
            if (size + more > rows.length)
                rows = Arrays.copyOf(rows, Math.max(size + more, 2 * rows.length));
            cursor.rows(rows, size);
            size += more;
            steps.add(SearchSteps.ENTRY * more);
            return true;
        }

        private void keepRanks()
        {
            if (manyRanks != null)
                return;
            manyRanks = new FixedBitSet(lookup.column.values + 1);
            for (int i = 0; i < rankCount; i++)
                manyRanks.set(ranks[i]);
            rows = null;
            ranks = null;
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
                    walk();
                if (found != null && found.rows != null)
                {
                    others = new IntArrayPostingList(found.rows);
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
