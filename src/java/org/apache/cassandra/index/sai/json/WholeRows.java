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

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;

import com.carrotsearch.hppc.IntArrayList;

import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.search.FilterTooLargeException;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.json.ConditionEstimate;
import org.apache.cassandra.index.sai.disk.json.ListedRows;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.RowMarks;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.RowTest;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentFilter;
import org.apache.cassandra.index.sai.json.ReplacedRows.Kind;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.tracing.Tracing;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.FixedBitSet;

/**
 * Decides conditions for the rows that have parts in several sources of a view. What the parts of a source say is a set of its rows. The rows of a source are decided in windows. What
 * the other sources say of them is added with the numbers that the rows have in this one, and then the conditions are put together for all rows of the window at once.
 * <p>
 * For one thread.
 */
final class WholeRows implements Closeable
{
    private static final int WORDS_OF_A_WINDOW = 1024;
    private static final int ROWS_OF_MARKS = WORDS_OF_A_WINDOW * Long.SIZE;
    /** Rows of a batch that are further apart are decided in windows of their own. */
    private static final int MAX_ROWS_BETWEEN = 512;
    /** A page that asks for fewer rows is over before all candidates would be found. */
    private static final int ROWS_ASKED_BEFORE = 2048;
    /** A search looks at so many rows, whether one of their parts matches a condition, in the time that it takes to decide one. */
    private static final int ROWS_LOOKED_AT_FOR_ONE = 32;
    private static final int WORDS_OF_FIRST_PIECE = 16;
    /** After so many rows without a value in the order a search finds out for all of a source which of them have it in another part. */
    private static final int ROWS_BEFORE_A_WALK = 1024;
    /** If there are fewer candidates than one in so many rows, the windows are smaller. */
    private static final int ROWS_FOR_A_CANDIDATE = 40;
    /** A search that asks for more rows one by one has all that match marked, as that takes less time. */
    private static final int ROWS_MARKED_FOR_ONE = 64;
    private static final int MAX_COUNTED_IN_MEMORY = 10_000;
    /** To decide a row takes about as long as to go through so many words of a set of rows. */
    private static final int WORDS_FOR_A_PAIR = 64;

    private static final int YES = 1;
    private static final int NO = -1;
    private static final int UNKNOWN = 0;

    interface RowConsumer
    {
        /**
         * @return false to stop
         */
        boolean accept(JsonIndexView.Source source, int row) throws IOException;
    }

    /**
     * The values that give a row its place in an order.
     */
    static final class Place
    {
        /** The paths of the values, of which one part has all unless there are {@link #columnsInParts}. */
        private final List<String> paths;
        /** If several parts can each have some of the values, their columns. Such a row has to be read for its place. */
        @Nullable
        private final List<String> columnsInParts;
        /** Whether these rows are read at the start, and not when a search by the first value gets to them. */
        private final boolean isReadAtStart;
        /** What one of the parts of a row with a place matches, {@code null} if each row has one. */
        @Nullable
        final SegmentCondition hasPlace;
        /** What the parts of such a row match together, {@code null} if nobody knows more than {@link #hasPlace}. */
        @Nullable
        final SegmentCondition needed;

        Place(List<String> paths, @Nullable List<String> columnsInParts, boolean isReadAtStart, @Nullable SegmentCondition hasPlace, @Nullable SegmentCondition needed)
        {
            this.paths = paths;
            this.columnsInParts = columnsInParts;
            this.isReadAtStart = isReadAtStart;
            this.hasPlace = hasPlace;
            this.needed = needed;
        }
    }

    /** Of the rows with parts in several sources. */
    enum Which
    {
        /** They match for sure or can do so. */
        CAN_MATCH,
        /** They can't match, or this part doesn't give them their place. */
        RULED_OUT,
        /** They can match, and have to be read for their place. */
        READ_AT_START,
        /** The same when the search by the first value gets to them. */
        READ_BY_FIRST,
        /** All others, which that search doesn't find. */
        NOT_READ_BY_FIRST
    }

    /**
     * A condition on a value, or whether a row is there.
     */
    private final class Value
    {
        private final Kind kind;
        private final List<String> columns;
        /** Where the value is. */
        private final List<String> paths;
        /** {@code null} for the rows themselves. */
        @Nullable
        private final SegmentCondition condition;
        /** Whether a row that matches is there. */
        private final boolean provesRow;
        private final Said[] said = new Said[sources.size()];
        /** Among all. */
        private int place;

        private Value(Kind kind, List<String> columns, @Nullable SegmentCondition condition)
        {
            this(kind, columns, columns, condition);
        }

        private Value(Kind kind, List<String> columns, List<String> paths, @Nullable SegmentCondition condition)
        {
            this.paths = paths;
            this.kind = kind;
            this.columns = columns;
            this.condition = condition;
            this.provesRow = condition != null && provesRow(condition);
        }

        private Said in(int source) throws IOException
        {
            if (said[source] == null)
                said[source] = new Said(this, source);
            return said[source];
        }

        /**
         * @return what other sources do to the value is the same for all with this one
         */
        private List<Object> key() throws IOException
        {
            return kind == Kind.ROW ? List.of(kind, columns, String.valueOf(columnWithoutDeletions())) : List.of(kind, columns, paths);
        }

        private List<String> pathsThatExpire()
        {
            if (kind != Kind.ROW)
                return columns;
            // what is left of a row after its marker can be in a column that isn't indexed, and then the index doesn't know whether another part deletes it
            List<String> paths = new ArrayList<>(columns);
            paths.add(view.documents().pathOfMarker());
            return paths;
        }

        private boolean isOfElements()
        {
            return kind == Kind.ELEMENTS || kind == Kind.ROW;
        }
    }

    /**
     * The rows of a source that match a condition by themselves. They are tested one by one, and marked in a piece of the source of which many are asked for, as that takes
     * less time.
     */
    private final class Matching implements RowTest, Closeable
    {
        private final int source;
        private final SegmentCondition condition;
        private boolean isKnown;
        private boolean hasAny;
        private boolean hasAll;
        /** Of the whole shard, or of the piece of a segment from the first row on. */
        @Nullable
        private long[] marks;
        private int first;
        private int end;
        /** How many of these rows a search has asked for. */
        private int asked;
        /** The piece with the last row that was tested, and how many were. */
        private int testedPiece = -1;
        private int tested;
        /** Of the row that was tested last, as several ask about it one after the other. */
        private int lastRow = -1;
        private boolean isLastMatching;
        @Nullable
        private SegmentFilter test;
        @Nullable
        private RowMarks reader;

        private Matching(int source, SegmentCondition condition)
        {
            this.source = source;
            this.condition = condition;
        }

        /**
         * @return false if no row matches. Only found out when it is asked for, as most sources share few rows or none
         */
        private boolean hasAny() throws IOException
        {
            if (isKnown)
                return hasAny;
            double rows = estimatedRows(source, condition);
            // the number of rows with some words is only a guess
            hasAny = condition.hasWords() || rows != 0;
            // the lists of a shard have later rows, too
            hasAll = hasAny && isSegment(source) && isAnyOfAll(condition);
            // the estimate can need more memory than there is, after which the search goes on in another way
            isKnown = true;
            return hasAny;
        }

        /**
         * @return whether all rows of the source are in one of the lists
         */
        private boolean isAnyOfAll(SegmentCondition condition) throws IOException
        {
            if (condition.isExists())
                return Math.round(estimatedRows(source, condition)) == rowCount(source);
            for (SegmentCondition member : condition.isUnion() ? condition.members() : List.<SegmentCondition>of())
            {
                if (isAnyOfAll(member))
                    return true;
            }
            return false;
        }

        @Override
        public boolean contains(int row) throws IOException
        {
            if (!hasAny() || hasAll)
                return hasAll;
            if (row < first || row >= end)
            {
                if (row == lastRow)
                    return isLastMatching;
                if (isSegment(source) && !isMarkedNext(row))
                {
                    isLastMatching = test(row);
                    lastRow = row;
                    return isLastMatching;
                }
                mark(row);
            }
            asked++;
            return (marks[row - first >> 6] & 1L << row) != 0;
        }

        /**
         * A search that has asked for many rows of a piece goes on with the next one.
         */
        private boolean isMarkedNext(int row)
        {
            int piece = row / ROWS_OF_MARKS;
            if (piece == end / ROWS_OF_MARKS && asked > ROWS_OF_MARKS / ROWS_MARKED_FOR_ONE)
                return true;
            if (piece != testedPiece)
                tested = 0;
            testedPiece = piece;
            return ++tested > ROWS_OF_MARKS / ROWS_MARKED_FOR_ONE;
        }

        private void mark(int row) throws IOException
        {
            if (!isSegment(source))
            {
                marks = rowsInMemory(source, condition).getBits();
                end = rowCount(source);
                return;
            }
            if (marks == null)
            {
                int words = Math.min(ROWS_OF_MARKS, rowCount(source) + Long.SIZE - 1) >> 6;
                hold((long) words * Long.BYTES);
                marks = new long[words];
            }
            if (reader == null)
            {
                reader = new RowMarks(segmentOf(source).reader, condition.copy(), work);
                opened.add(reader);
            }
            Arrays.fill(marks, 0);
            asked = 0;
            // the search can go on in another way if there isn't enough memory to read them
            first = end = 0;
            int firstOfPiece = row / ROWS_OF_MARKS * ROWS_OF_MARKS;
            int endOfPiece = Math.min(firstOfPiece + ROWS_OF_MARKS, rowCount(source));
            reader.mark(marks, firstOfPiece, endOfPiece);
            first = firstOfPiece;
            end = endOfPiece;
        }

        private boolean test(int row) throws IOException
        {
            if (test == null)
            {
                JsonIndexView.Segment segment = segmentOf(source);
                test = new SegmentFilter(segment.reader, segment, List.of(condition.copy()), new int[]{ 0, segment.rowCount() }, work);
                opened.add(test);
            }
            return test.matches(row);
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(test);
            FileUtils.closeQuietly(reader);
        }
    }

    /**
     * What one source says of a value.
     */
    private final class Said
    {
        private final Value value;
        private final int source;
        /** What the other segments did to the value, and behind it what each memtable did. */
        private final List<RowChanges> changes = new ArrayList<>();
        /** {@code null} for the rows themselves. */
        @Nullable
        private final Matching matching;
        /** For the rows themselves those without a marker or a value that is indexed. */
        @Nullable
        private final Matching withoutValue;
        /** The rows with something of the columns that has expired, or can have. */
        @Nullable
        private final Matching expired;
        /** The rows with a value in the columns. */
        @Nullable
        private Matching hasValue;

        private Said(Value value, int source) throws IOException
        {
            this.value = value;
            this.source = source;
            matching = value.condition == null ? null : matching(source, value.condition);
            // a part without a value that is indexed can have others, so only a read tells whether the row is there
            withoutValue = value.kind == Kind.ROW ? new Matching(source, SegmentCondition.hasNoValue()) : null;
            expired = canExpire && !value.columns.isEmpty() ? new Matching(source, SegmentCondition.canHaveExpired(value.pathsThatExpire(), nowInSec, work)) : null;
            if (!value.columns.isEmpty() || value.kind == Kind.DELETED)
                addChanges();
        }

        private void addChanges() throws IOException
        {
            List<Object> key = value.key();
            ReplacedRows ofSegments = isSegment(source) ? view.sharedRows().replaced(segment(source), keysOfSegments, key) : null;
            if (ofSegments == null && isSegment(source) && isForMany)
                ofSegments = replacedBySegments(value, source);
            if (ofSegments != null && !ofSegments.isEmpty())
                changes.add(ofSegments);
            for (int other = 0; other < sources.size(); other++)
            {
                PairedRows rows = other == source || ofSegments != null && isSegment(other) ? null : pairsOf(source, other);
                if (rows == null || !canChange(value, other))
                    continue;
                ReplacedRows[] known = isSegment(source) && isSegment(other) ? view.sharedRows().replaced(segment(source), segment(other), key) : null;
                if (known == null)
                    changes.add(new ReplacedRows.OneByOne(rows, parts(value, source), parts(value, other)));
                else if (!known[0].isEmpty())
                    changes.add(known[0]);
            }
        }

        private boolean isGone(int row) throws IOException
        {
            for (int i = 0; i < changes.size(); i++)
            {
                if (changes.get(i).isReplaced(row))
                    return true;
            }
            return false;
        }

        private boolean isInDoubt(int row) throws IOException
        {
            for (int i = 0; i < changes.size(); i++)
            {
                if (changes.get(i).isInDoubt(row))
                    return true;
            }
            return false;
        }

        /**
         * @return whether the value in the order is in this part, and no other one changes it
         */
        private boolean givesPlace(int row) throws IOException
        {
            return matching.contains(row) && !isGone(row) && !isInDoubt(row) && !canHaveExpired(row);
        }

        private boolean canHaveExpired(int row) throws IOException
        {
            return expired != null && expired.contains(row);
        }

        /**
         * @return whether the row is there whatever other sources say
         */
        private boolean provesRow(int row) throws IOException
        {
            return documents[source].contains(row) && !isGone(row) && !isInDoubt(row) && !withoutValue.contains(row) && !canHaveExpired(row);
        }

        /**
         * @return whether a row matches the condition if no other source can change that, otherwise {@link #UNKNOWN}
         */
        private int known(int row) throws IOException
        {
            // the value has to be in this part, or another one can have it
            if (value.kind == Kind.ROW || value.kind == Kind.DELETED || isGone(row) || isInDoubt(row) || canHaveExpired(row))
                return UNKNOWN;
            if (matching.contains(row))
                return value.condition.isExact() ? YES : UNKNOWN;
            return value.kind != Kind.ELEMENTS && hasValue().contains(row) ? NO : UNKNOWN;
        }

        private Matching hasValue() throws IOException
        {
            if (hasValue == null)
                hasValue = new Matching(source, DividedRows.hasValue(value.paths));
            return hasValue;
        }

        /**
         * Adds what is said of a row.
         *
         * @param bit its place in the window
         */
        private void addTo(InWindow window, int row, int bit) throws IOException
        {
            // an expired value still hides an older one of another part
            if (expired != null && expired.contains(row))
                window.expired[bit >> 6] |= 1L << bit;
            if (isGone(row))
                return;
            boolean isMatching = matching == null ? !isDeletion(source, row) : matching.contains(row);
            if (isMatching)
                window.matching[bit >> 6] |= 1L << bit;
            if (isOther(row, isMatching))
                window.others[bit >> 6] |= 1L << bit;
        }

        private boolean isOther(int row, boolean isMatching) throws IOException
        {
            switch (value.kind)
            {
                case WHOLE:
                    return !isMatching && isInDoubt(row);
                case ENTRY:
                case IN_PARTS:
                case DELETED:
                    return isInDoubt(row);
                case ELEMENTS:
                    return isMatching && !isInDoubt(row);
                case ROW:
                    return isMatching && !isInDoubt(row) && !withoutValue.contains(row);
                default:
                    throw new IllegalStateException("Unknown kind of a value: " + value.kind);
            }
        }
    }

    /**
     * The rows of a window that match for sure, and all that can match.
     */
    private static final class Known
    {
        private final long[] sure;
        private final long[] possible;

        private Known(long[] sure, long[] possible)
        {
            this.sure = sure;
            this.possible = possible;
        }
    }

    /**
     * What all sources say of a value in a window.
     */
    private static final class InWindow
    {
        /** Those that match in a part whose value isn't replaced. */
        private final long[] matching;
        /**
         * For a value that is replaced as a whole those that can have another one that doesn't match, for one in parts those with a value in several. For one of elements those that
         * match in a part that can't have lost it.
         */
        private final long[] others;
        private final long[] expired;

        private InWindow(int words)
        {
            matching = new long[words];
            others = new long[words];
            expired = new long[words];
        }
    }

    /**
     * Some rows of a source from one on, those with parts in others.
     */
    private final class Window
    {
        private final int source;
        private final int start;
        private final long[] asked;
        private final long[] sure;
        private final long[] possible;
        /** These are only known for a search in an order. */
        private final long[] readAtStart;
        private final long[] readByFirst;
        private final long[] misplaced;

        /**
         * @param start the first row, whose number has a multiple of 64
         * @param isHome whether rows are left out that a source before this one has, too
         * @param wanted the rows to decide, {@code null} for all with parts in several sources
         */
        private Window(int source, int start, int words, boolean isHome, @Nullable Wanted wanted) throws IOException
        {
            this.source = source;
            this.start = start;
            asked = new long[words];
            long[] elsewhere = new long[words];
            long[] toBeRead = new long[words];
            long[] left = new long[words];
            InWindow[] windows = new InWindow[all.size()];
            for (int i = 0; i < windows.length; i++)
                windows[i] = new InWindow(words);

            int steps = words;
            boolean isAfterSource = false;
            for (int other : partners(source))
            {
                // often an older source has all rows of one with updates
                if (isHome && other > source && !isAfterSource && areAllIn(elsewhere))
                    break;
                isAfterSource = other > source;
                PairedRows rows = pairsOf(source, other);
                Said[] said = said(other);
                for (int row = nextPair(rows, wanted, start, end()); row < end(); row = nextPair(rows, wanted, row + 1, end()))
                {
                    int bit = row - start;
                    steps++;
                    if (isHome && other < source)
                    {
                        elsewhere[bit >> 6] |= 1L << bit;
                        continue;
                    }
                    asked[bit >> 6] |= 1L << bit;
                    add(other, rows.second, bit, said, windows, toBeRead, left);
                }
            }
            Said[] said = said(source);
            InWindow placed = ofPlace == null ? null : windows[ofPlace.place];
            long[] placedByOthers = ofPlace == null ? null : placed.matching.clone();
            long[] inPlace = new long[words];
            misplaced = new long[words];
            for (int word = 0; word < words; word++)
            {
                asked[word] &= ~elsewhere[word];
                steps += Long.bitCount(asked[word]);
                for (long rows = asked[word]; rows != 0; rows &= rows - 1)
                {
                    int bit = word * Long.SIZE + Long.numberOfTrailingZeros(rows);
                    if (placed != null)
                        placed.matching[word] = 0;
                    add(source, start + bit, bit, said, windows, toBeRead, left);
                    if (placed == null)
                        continue;
                    inPlace[word] |= placed.matching[word];
                    if (ofPlace.in(source).isGone(start + bit))
                        misplaced[word] |= 1L << bit;
                }
                if (placed != null)
                    placed.matching[word] = placedByOthers[word] | inPlace[word];
            }
            work.spend(steps * SearchSteps.ENTRY);
            for (long rows : asked)
                WholeRows.this.asked += Long.bitCount(rows);

            Known known = known(windows, asked);
            sure = known.sure;
            possible = known.possible;
            for (int word = 0; word < words; word++)
            {
                possible[word] |= toBeRead[word] & asked[word];
                sure[word] &= ~toBeRead[word];
                if (canExpire)
                {
                    possible[word] &= left[word];
                    sure[word] &= left[word];
                }
            }
            readAtStart = new long[words];
            readByFirst = new long[words];
            if (ofPlace == null)
                return;
            // the value that gives the place can be in a part that is deleted in part, so that no part has the place
            if (deletedInPart != null)
                unite(readAtStart, windows[deletedInPart.place].others);
            if (inParts != null)
                unite(place.isReadAtStart ? readAtStart : readByFirst, windows[inParts.place].others);
            // a part without the value isn't at the place for missing ones if another part has it
            long[] hasPlace = known(ofPlace, placed).sure;
            long[] there = possible.clone();
            if (place.hasPlace != null)
                intersect(there, known(place.hasPlace, windows, asked).possible);
            for (int word = 0; word < words; word++)
            {
                // those that the index doesn't have all of are read in any case
                readAtStart[word] &= ~toBeRead[word];
                misplaced[word] |= hasPlace[word] & ~inPlace[word] | readAtStart[word];
                misplaced[word] &= asked[word] & ~toBeRead[word];
                readAtStart[word] &= there[word];
                readByFirst[word] &= there[word] & ~readAtStart[word];
            }
        }

        private boolean areAllIn(long[] rows)
        {
            int count = Math.min(rowCount(source) - start, rows.length * Long.SIZE);
            int found = 0;
            for (long word : rows)
                found += Long.bitCount(word);
            return found == count;
        }

        private void add(int ofSource, int row, int bit, Said[] said, InWindow[] windows, long[] toBeRead, long[] left) throws IOException
        {
            for (int i = 0; i < said.length; i++)
                said[i].addTo(windows[i], row, bit);
            if (isRead(ofSource, row))
                toBeRead[bit >> 6] |= 1L << bit;
            if (canExpire && !gone[ofSource].contains(row))
                left[bit >> 6] |= 1L << bit;
        }

        private long bits(Which which, int word)
        {
            switch (which)
            {
                case CAN_MATCH:
                    return possible[word];
                case RULED_OUT:
                    return asked[word] & ~possible[word] | misplaced[word];
                case READ_AT_START:
                    return readAtStart[word];
                case READ_BY_FIRST:
                    return readByFirst[word];
                case NOT_READ_BY_FIRST:
                    return asked[word] & ~readByFirst[word];
                default:
                    throw new IllegalStateException("Unknown rows: " + which);
            }
        }

        private int end()
        {
            return start + asked.length * Long.SIZE;
        }
    }

    /**
     * Some rows of a source, ascending.
     */
    private interface Wanted
    {
        /**
         * @return the first one from this row on, or {@link DocIdSetIterator#NO_MORE_DOCS}
         */
        int firstFrom(int row);
    }

    /**
     * A few rows that a search asks for together.
     */
    private static final class Batch implements Wanted
    {
        private final int[] rows;
        private final int size;
        private int place;

        private Batch(int[] rows, int size)
        {
            this.rows = rows;
            this.size = size;
        }

        @Override
        public int firstFrom(int row)
        {
            boolean isBack = place > 0 && rows[place - 1] >= row;
            if (isBack || place < size && rows[place] < row)
            {
                int found = Arrays.binarySearch(rows, isBack ? 0 : place, isBack ? place : size, row);
                place = found < 0 ? -found - 1 : found;
            }
            return place == size ? DocIdSetIterator.NO_MORE_DOCS : rows[place];
        }
    }

    /**
     * Rows of a source with parts in others. Each is only decided when a search gets to it, but for those that {@link Which#CAN_MATCH}, which are all.
     */
    private final class Listed implements ListedRows
    {
        /** That are taken from a list at once to leave out those among these. */
        private static final int FIRST_ROWS_LEFT_OUT = 8;
        private static final int MAX_ROWS_LEFT_OUT = 1024;

        private final int source;
        private final Which which;
        private final int count;
        /** The rows that other segments have, too, {@code null} if they aren't known. */
        @Nullable
        private BitSet marks;
        /** Those that the marks don't have. */
        private final List<PairedRows> withoutMarks = new ArrayList<>();
        private boolean isOpen;
        private int[] batch = new int[1];
        /** The rows that other parts surely give their place, once many were asked for. */
        @Nullable
        private FixedBitSet placedElsewhere;
        private int askedWithoutPlace;
        private int looked;
        /** Those of some rows that have a part that matches the rarest condition. */
        private long[] piece = new long[0];
        private int firstOfPiece;
        private int endOfPiece;
        /** The places of the batch among the rows that were asked for. */
        private int[] places = new int[1];

        private Listed(int source, Which which, int count)
        {
            this.source = source;
            this.which = which;
            this.count = count;
        }

        @Override
        public int count()
        {
            return count;
        }

        private void open() throws IOException
        {
            if (isOpen)
                return;
            isOpen = true;
            marks = isSegment(source) ? marksOfSegment(source) : null;
            for (int other = 0; other < sources.size(); other++)
            {
                PairedRows rows = other == source || marks != null && isSegment(other) ? null : pairsOf(source, other);
                if (rows != null)
                    withoutMarks.add(rows);
            }
        }

        private boolean isShared(int row) throws IOException
        {
            open();
            if (marks != null && marks.get(row))
                return true;
            for (int i = 0; i < withoutMarks.size(); i++)
            {
                withoutMarks.get(i).skipTo(row);
                if (withoutMarks.get(i).first == row)
                    return true;
            }
            return false;
        }

        private int firstSharedFrom(int row) throws IOException
        {
            open();
            int first = marks == null || row >= marks.length() ? DocIdSetIterator.NO_MORE_DOCS : marks.nextSetBit(row);
            for (int i = 0; i < withoutMarks.size(); i++)
            {
                withoutMarks.get(i).skipTo(row);
                first = Math.min(first, withoutMarks.get(i).first);
            }
            return first;
        }

        /**
         * @return the first row with a part that matches the rarest condition
         */
        private int firstCandidateFrom(int row) throws IOException
        {
            while (true)
            {
                if (row < firstOfPiece || row >= endOfPiece)
                {
                    int next = firstSharedFrom(row);
                    if (next == DocIdSetIterator.NO_MORE_DOCS)
                        return next;
                    findCandidates(next & -Long.SIZE, row == endOfPiece && row > 0 ? Math.min(WORDS_OF_A_WINDOW, 4 * piece.length) : WORDS_OF_FIRST_PIECE);
                    row = next;
                }
                for (int word = row - firstOfPiece >> 6; word < piece.length; word++, row = firstOfPiece + word * Long.SIZE)
                {
                    long found = piece[word] & -1L << row;
                    if (found != 0)
                        return firstOfPiece + word * Long.SIZE + Long.numberOfTrailingZeros(found);
                }
                row = endOfPiece;
            }
        }

        private void findCandidates(int first, int words) throws IOException
        {
            firstOfPiece = first;
            endOfPiece = first + words * Long.SIZE;
            piece = new long[words];
            Matching[] matching = matchingRarest();
            int looked = 0;
            for (int other : partners(source))
            {
                PairedRows rows = pairsOf(source, other);
                for (int row = nextPair(rows, null, first, endOfPiece); row < endOfPiece; row = nextPair(rows, null, row + 1, endOfPiece))
                {
                    looked++;
                    if (matching[source].contains(row) || matching[other].contains(rows.second) || isRead(source, row) || isRead(other, rows.second))
                        piece[row - first >> 6] |= 1L << row;
                }
            }
            asked += looked / ROWS_LOOKED_AT_FOR_ONE;
        }

        @Override
        public int firstFrom(int row) throws IOException
        {
            if (which == Which.CAN_MATCH)
            {
                FixedBitSet[] candidates = candidatesOfMany();
                if (candidates != null)
                    return nextOf(candidates[source], row);
                return rarest() == null ? firstSharedFrom(row) : firstCandidateFrom(row);
            }
            int next = firstSharedFrom(row);
            while (next != DocIdSetIterator.NO_MORE_DOCS && !contains(next))
                next = firstSharedFrom(next + 1);
            return next;
        }

        @Override
        public boolean contains(int row) throws IOException
        {
            FixedBitSet[] candidates = candidatesOfMany();
            if (which == Which.CAN_MATCH)
                return candidates != null ? candidates[source].get(row) : isShared(row);
            if (candidates != null && !candidates[source].get(row))
                return isShared(row);
            if (candidates == null && !isShared(row))
                return false;
            int known = knownFromPart(row);
            if (known == UNKNOWN && !isAnyPartMatching(row))
                return true;
            if (known != UNKNOWN)
                return known == YES;
            batch[0] = row;
            return isIn(new Window(source, row & -Long.SIZE, 1, false, new Batch(batch, 1)), row);
        }

        /**
         * Most rows that a search gets to have their place and the values that it asks for in the part that it has found, and no newer part has other ones.
         *
         * @return whether the row is one of these as far as this part can tell
         */
        private int knownFromPart(int row) throws IOException
        {
            if (which != Which.RULED_OUT)
                return UNKNOWN;
            Said[] said = said(source);
            if (isRead(source, row) || canExpire && gone[source].contains(row))
                return UNKNOWN;
            if (deletedInPart != null && said[deletedInPart.place].isInDoubt(row) || inParts != null && said[inParts.place].isInDoubt(row))
                return UNKNOWN;
            if (ofPlace != null)
            {
                Said placed = said[ofPlace.place];
                if (placed.isGone(row))
                    return YES;
                if (placed.isInDoubt(row) || placed.canHaveExpired(row))
                    return UNKNOWN;
                if (!placed.matching.contains(row))
                    return hasPlaceElsewhere(row) ? YES : UNKNOWN;
            }
            int matches = YES;
            boolean isThere = ofPlace != null && ofPlace.provesRow;
            for (SegmentCondition condition : conditions)
            {
                int ofCondition = knownFromPart(condition, said, row);
                if (ofCondition == NO)
                    return YES;
                if (ofCondition == UNKNOWN)
                    matches = UNKNOWN;
                isThere |= ofCondition == YES && values.containsKey(condition) && values.get(condition).provesRow;
            }
            if (matches == UNKNOWN)
                return UNKNOWN;
            if (!isThere && (ofRow == null || !said[ofRow.place].provesRow(row)))
                return UNKNOWN;
            return NO;
        }

        /**
         * @return false if the row can't match, as none of its parts matches the rarest condition
         */
        private boolean isAnyPartMatching(int row) throws IOException
        {
            if (rarest() == null)
                return true;
            if (++looked % ROWS_LOOKED_AT_FOR_ONE == 0)
                WholeRows.this.asked++;
            Matching[] matching = matchingRarest();
            if (matching[source].contains(row) || isRead(source, row))
                return true;
            for (int other : partners(source))
            {
                if (!matching[other].hasAny() && toRead[other].length == 0)
                    continue;
                PairedRows rows = pairsOf(source, other);
                rows.skipTo(row);
                if (rows.first == row && (matching[other].contains(rows.second) || isRead(other, rows.second)))
                    return true;
            }
            return false;
        }

        /**
         * In a sort by a column that updates leave alone all parts of these have no value, and come one after the other.
         *
         * @return whether another part surely gives the row its place
         */
        private boolean hasPlaceElsewhere(int row) throws IOException
        {
            if (placedElsewhere != null)
                return placedElsewhere.get(row);
            boolean isMade = ++askedWithoutPlace > ROWS_BEFORE_A_WALK && work.tryHold(WholeRows.this, WholeRows.this, bytes + bytesOfSet(source));
            FixedBitSet all = isMade ? newSet(source) : null;
            for (int other : partners(source))
            {
                PairedRows rows = pairsOf(source, other);
                Said placed = ofPlace.in(other);
                if (!placed.matching.hasAny())
                    continue;
                if (!isMade)
                {
                    rows.skipTo(row);
                    if (rows.first == row && placed.givesPlace(rows.second))
                        return true;
                    continue;
                }
                for (rows.skipTo(0); rows.first != DocIdSetIterator.NO_MORE_DOCS; rows.advance())
                {
                    if (!all.get(rows.first) && placed.givesPlace(rows.second))
                        all.set(rows.first);
                }
                work.spend((int) Math.min(rows.count(), Integer.MAX_VALUE));
            }
            placedElsewhere = all;
            return isMade && all.get(row);
        }

        private int knownFromPart(SegmentCondition condition, Said[] said, int row) throws IOException
        {
            if (byColumns.containsKey(condition))
                return knownFromPart(byColumns.get(condition), said, row);
            if (condition.members().isEmpty())
                return said[values.get(condition).place].known(row);
            // one of a union that matches is enough, and one of an intersection that doesn't
            int enough = condition.isUnion() ? YES : NO;
            int all = enough == YES ? NO : YES;
            for (SegmentCondition member : condition.members())
            {
                int ofMember = knownFromPart(member, said, row);
                if (condition.isNegation())
                    return -ofMember;
                if (ofMember == enough)
                    return enough;
                if (ofMember == UNKNOWN)
                    all = UNKNOWN;
            }
            return all;
        }

        private boolean isIn(Window window, int row)
        {
            return (window.bits(which, row - window.start >> 6) & 1L << row) != 0;
        }

        /**
         * Decides those together that are close to each other.
         */
        @Override
        public int filter(int[] rows, int size) throws IOException
        {
            if (which == Which.CAN_MATCH)
            {
                int listed = 0;
                for (int i = 0; i < size; i++)
                {
                    if (contains(rows[i]))
                        rows[listed++] = rows[i];
                }
                return listed;
            }
            if (batch.length < size)
            {
                batch = new int[size];
                places = new int[size];
            }
            FixedBitSet isIn = new FixedBitSet(size);
            FixedBitSet[] candidates = candidatesOfMany();
            int asked = 0;
            for (int i = 0; i < size; i++)
            {
                if (candidates != null && !candidates[source].get(rows[i]))
                {
                    if (isShared(rows[i]))
                        isIn.set(i);
                }
                else if (candidates != null || isShared(rows[i]))
                {
                    int known = knownFromPart(rows[i]);
                    boolean isMatching = known != UNKNOWN || isAnyPartMatching(rows[i]);
                    if (known == YES || !isMatching)
                        isIn.set(i);
                    if (known != UNKNOWN || !isMatching)
                        continue;
                    places[asked] = i;
                    batch[asked++] = rows[i];
                }
            }
            Batch wanted = new Batch(batch, asked);
            for (int i = 0; i < asked; )
            {
                int start = batch[i] & -Long.SIZE;
                int end = i + 1;
                while (end < asked && batch[end] - batch[end - 1] < MAX_ROWS_BETWEEN && batch[end] - start < ROWS_OF_MARKS)
                    end++;
                Window window = new Window(source, start, (batch[end - 1] - start >> 6) + 1, false, wanted);
                for (; i < end; i++)
                {
                    if (isIn(window, batch[i]))
                        isIn.set(places[i]);
                }
            }
            int kept = 0;
            for (int i = 0; i < size; i++)
            {
                if (isIn.get(i))
                    rows[kept++] = rows[i];
            }
            return kept;
        }

        /**
         * Only looks at the rows of the list, as the next one among these can be far. More and more of them are decided together.
         */
        @Override
        public PostingList without(PostingList list, int size)
        {
            return new PostingList()
            {
                private int[] others = new int[FIRST_ROWS_LEFT_OUT];
                private int[] left = new int[FIRST_ROWS_LEFT_OUT];
                private int count;
                private int next;

                @Override
                public int nextPosting() throws IOException
                {
                    while (next == count)
                    {
                        if (!readOthers(list.nextPosting()))
                            return END_OF_STREAM;
                    }
                    return others[next++];
                }

                @Override
                public int advance(int row) throws IOException
                {
                    while (next < count && others[next] < row)
                        next++;
                    if (next == count && !readOthers(list.advance(row)))
                        return END_OF_STREAM;
                    return nextPosting();
                }

                /**
                 * @return false at the end of the list
                 */
                private boolean readOthers(int first) throws IOException
                {
                    next = 0;
                    count = 0;
                    int read = 0;
                    for (int row = first; row != END_OF_STREAM; row = list.nextPosting())
                    {
                        others[read++] = row;
                        if (read == others.length)
                            break;
                    }
                    if (read == 0)
                        return false;
                    System.arraycopy(others, 0, left, 0, read);
                    int listed = filter(left, read);
                    for (int i = 0, leftOut = 0; i < read; i++)
                    {
                        if (leftOut < listed && left[leftOut] == others[i])
                            leftOut++;
                        else
                            others[count++] = others[i];
                    }
                    if (read == others.length && read < MAX_ROWS_LEFT_OUT)
                    {
                        others = Arrays.copyOf(others, 2 * read);
                        left = new int[2 * read];
                    }
                    return true;
                }

                @Override
                public int size()
                {
                    return size;
                }

                @Override
                public void close() throws IOException
                {
                    list.close();
                }
            };
        }

        @Override
        public void close()
        {
        }
    }

    private final JsonIndexView view;
    private final List<JsonIndexView.Source> sources;
    private final SearchLimit work;
    private final List<SegmentCondition> conditions;
    private final Collection<String> allColumns;
    private final Map<SegmentCondition, Value> values = new IdentityHashMap<>();
    /** In the place of words in several columns conditions on each word in each column. */
    private final Map<SegmentCondition, SegmentCondition> byColumns = new IdentityHashMap<>();
    @Nullable
    private final Place place;
    /** Whether a row has the value that gives the place, {@code null} if nothing but the key does. */
    @Nullable
    private final Value ofPlace;
    /** Whether several parts have something of the columns with the place, {@code null} if that doesn't matter. */
    @Nullable
    private final Value inParts;
    /** Whether a deletion of the row can have left only some of a part, {@code null} if there is none. */
    @Nullable
    private final Value deletedInPart;
    /** With those of {@link #values}. */
    private final List<Value> all = new ArrayList<>();
    /** {@code null} if a source was left out. Then only a value that matches tells that a row is there. */
    @Nullable
    private final Value ofRow;
    /** As {@link #parts}. */
    private final Map<List<Object>, Boolean[]> canChange = new HashMap<>();
    /** By the kind and the columns, for each source. */
    private final Map<List<Object>, ReplacedRows.Parts[]> parts = new HashMap<>();
    /** For each source the rows that only a read can decide, as the index doesn't have all of them, ascending. */
    private final int[][] toRead;
    private long bytes;
    private final boolean canExpire;
    private final long nowInSec;
    @Nullable
    private String columnWithoutDeletions;
    private boolean isColumnKnown;
    /** For each source the rows of which all has expired for sure. */
    private final Matching[] gone;
    /** And those with a document, which the deletions of whole rows don't have. */
    private final Matching[] documents;
    private final Said[][] said;
    private final PairedRows[][] pairs;
    /** See {@link #candidates()}. */
    @Nullable
    private FixedBitSet[] candidates;
    private boolean areCandidatesKnown;
    /** See {@link #rarest()}. */
    @Nullable
    private SegmentCondition rarest;
    private boolean isRarestKnown;
    /** For each condition that was estimated how many rows of each source match it, about, or -1. */
    private final Map<SegmentCondition, double[]> estimates = new IdentityHashMap<>();
    /** For each source the rows that match it. */
    @Nullable
    private Matching[] matchingRarest;
    private final Map<SegmentCondition, Matching[]> matchings = new IdentityHashMap<>();
    /** For each source that was asked about the others that it shares rows with. */
    private final int[][] partners;
    /** How many rows a search has asked for. */
    private long asked;
    /** Whether the search goes through all rows that can match, which pays off what is made for all of an SSTable and kept. */
    private boolean isForMany;
    /** For each source, with some candidates in a window but not many words for each of them. */
    private final int[] wordsOfWindows;
    private final List<Closeable> opened = new ArrayList<>();
    private final Set<String> keysOfSegments = new HashSet<>();

    /**
     * @param sources those with something of the columns of a search
     * @param conditions all of them have to match
     * @param columns the paths of all columns that can have values
     * @param place for a search in an order, without the columns of the key
     * @param nowInSec the time of the query if something can have expired, or {@link DividedRows#NOTHING_EXPIRES}
     */
    WholeRows(JsonIndexView view, Collection<JsonIndexView.Source> sources, List<SegmentCondition> conditions, Collection<String> columns, @Nullable Place place, long nowInSec, SearchLimit work) throws IOException
    {
        this.view = view;
        this.work = work;
        this.conditions = conditions;
        this.allColumns = columns;
        this.sources = new ArrayList<>(sources);
        // rows are counted in the first source that has them, which should be the one with the most
        this.sources.sort(Comparator.comparingInt(source -> source instanceof JsonIndexView.Segment ? -((JsonIndexView.Segment) source).rowCount() : 1));
        int count = this.sources.size();
        toRead = new int[count][];
        gone = new Matching[count];
        documents = new Matching[count];
        said = new Said[count][];
        pairs = new PairedRows[count][count];
        partners = new int[count][];
        wordsOfWindows = new int[count];
        Arrays.fill(wordsOfWindows, WORDS_OF_A_WINDOW);
        canExpire = nowInSec != DividedRows.NOTHING_EXPIRES;
        this.nowInSec = nowInSec;
        for (int source = 0; source < count; source++)
        {
            if (isSegment(source))
                keysOfSegments.add(segment(source).key());
            JsonIndexView.Source rows = this.sources.get(source);
            toRead[source] = isSegment(source) ? segment(source).notWhole : ((JsonIndexView.Shard) rows).notWhole;
            // nothing is left of a row if all its parts have expired as a whole
            documents[source] = new Matching(source, SegmentCondition.isDocument());
            if (canExpire)
                gone[source] = new Matching(source, SegmentCondition.isGone(nowInSec, true, work));
        }
        for (SegmentCondition condition : conditions)
            addValues(condition);
        ofRow = count == view.segments().size() + view.shards().size() ? new Value(Kind.ROW, new ArrayList<>(columns), null) : null;
        this.place = place;
        if (place != null)
        {
            SegmentCondition hasValue = DividedRows.hasValue(place.paths);
            List<String> ofPlace = new ArrayList<>(new TreeSet<>(columnsOf(place.paths)));
            this.ofPlace = place.columnsInParts == null || !place.isReadAtStart ? newValue(hasValue, ofPlace, place.paths) : new Value(Kind.IN_PARTS, ofPlace, hasValue);
            inParts = place.columnsInParts == null ? null : new Value(Kind.IN_PARTS, place.columnsInParts, DividedRows.hasValue(place.columnsInParts));
            deletedInPart = hasAnyDeletion() ? new Value(Kind.DELETED, List.of(), null) : null;
            if (place.hasPlace != null)
                addValues(place.hasPlace);
        }
        else
            this.ofPlace = inParts = deletedInPart = null;
        for (Value value : Arrays.asList(ofRow, ofPlace, inParts, deletedInPart))
        {
            if (value != null)
                all.add(value);
        }
        all.addAll(values.values());
        for (int i = 0; i < all.size(); i++)
            all.get(i).place = i;
    }

    /**
     * @param rest gets a part of each row that only a read can decide
     * @return how many others match, or -1 if the consumer has stopped it
     */
    long count(RowConsumer rest) throws IOException
    {
        long[] found = new long[1];
        isForMany = true;
        boolean isOver = !forEachWindow(wantedOfCandidates(), (source, window, word) -> {
            found[0] += Long.bitCount(window.sure[word]);
            return accept(source, window, word, window.possible[word] & ~window.sure[word], rest);
        });
        return isOver ? -1 : found[0];
    }

    private interface WordConsumer
    {
        /**
         * @return false to stop
         */
        boolean accept(int source, Window window, int word) throws IOException;
    }

    /**
     * Goes through rows with parts in several sources, each in the first one that has it.
     *
     * @param wanted for each source all parts of those rows, {@code null} for all rows
     * @return false if the consumer has stopped it
     */
    private boolean forEachWindow(@Nullable Wanted[] wanted, WordConsumer consumer) throws IOException
    {
        for (int source = 0; source < sources.size(); source++)
        {
            int words = wordsOfWindows[source];
            Wanted ofSource = wanted == null ? null : wanted[source];
            int[] runs = sources.get(source) instanceof JsonIndexView.Segment ? ((JsonIndexView.Segment) sources.get(source)).rowsIn(work) : new int[]{ 0, rowCount(source) };
            int run = 0;
            for (int next = firstWanted(source, 0, ofSource); next != DocIdSetIterator.NO_MORE_DOCS; )
            {
                while (run < runs.length && runs[run + 1] <= next)
                    run += 2;
                if (run == runs.length)
                    break;
                if (next < runs[run])
                {
                    next = firstWanted(source, runs[run], ofSource);
                    if (next >= runs[run + 1])
                        continue;
                }
                Window window = new Window(source, next & -Long.SIZE, words, true, ofSource);
                keepInRanges(source, runs, window);
                for (int word = 0; word < words; word++)
                {
                    if (!consumer.accept(source, window, word))
                        return false;
                }
                next = firstWanted(source, window.end(), ofSource);
            }
        }
        return true;
    }

    private int firstWanted(int source, int row, @Nullable Wanted wanted) throws IOException
    {
        return wanted == null ? firstShared(source, row) : wanted.firstFrom(row);
    }

    @Nullable
    private Wanted[] wantedOfCandidates() throws IOException
    {
        FixedBitSet[] candidates = candidates();
        if (candidates == null)
            return null;
        Wanted[] wanted = new Wanted[candidates.length];
        for (int source = 0; source < wanted.length; source++)
        {
            FixedBitSet rows = candidates[source];
            wanted[source] = row -> nextOf(rows, row);
        }
        return wanted;
    }

    /**
     * @param wanted {@code null} for all
     * @return the first wanted row from this one on that both sources have, where the pairs are then, or one that isn't before the end
     */
    private static int nextPair(PairedRows rows, @Nullable Wanted wanted, int from, int end) throws IOException
    {
        int row = wanted == null ? from : wanted.firstFrom(from);
        while (row < end)
        {
            rows.skipTo(row);
            if (rows.first == row || wanted == null)
                return rows.first;
            row = wanted.firstFrom(rows.first);
        }
        return row;
    }

    private static int nextOf(FixedBitSet rows, int row)
    {
        return row >= rows.length() ? DocIdSetIterator.NO_MORE_DOCS : rows.nextSetBit(row);
    }

    /**
     * @return the same for a search that can stop at any row, {@code null} also until it has gone through many
     */
    @Nullable
    private FixedBitSet[] candidatesOfMany() throws IOException
    {
        return areCandidatesKnown || asked >= ROWS_ASKED_BEFORE ? candidates() : null;
    }

    /**
     * @return the condition that the fewest rows match, of those that a part of each matching row matches, {@code null} if there is none
     */
    @Nullable
    SegmentCondition rarest() throws IOException
    {
        if (isRarestKnown)
            return rarest;
        isRarestKnown = true;
        List<SegmentCondition> needed = needed();
        rarest = needed.isEmpty() ? null : rarestOf(needed);
        return rarest;
    }

    private SegmentCondition rarestOf(List<SegmentCondition> conditions) throws IOException
    {
        if (conditions.size() == 1)
            return conditions.get(0);
        SegmentCondition rarest = null;
        double fewest = 0;
        for (SegmentCondition condition : conditions)
        {
            double matches = estimatedRows(condition);
            if (rarest != null && matches >= fewest)
                continue;
            fewest = matches;
            rarest = condition;
        }
        return rarest;
    }

    private Matching[] matchingRarest() throws IOException
    {
        if (matchingRarest == null)
        {
            Matching[] ofSources = new Matching[sources.size()];
            for (int source = 0; source < ofSources.length; source++)
                ofSources[source] = matching(source, rarest());
            matchingRarest = ofSources;
        }
        return matchingRarest;
    }

    /**
     * @return the same for all who ask about a condition
     */
    private Matching matching(int source, SegmentCondition condition)
    {
        Matching[] ofSources = matchings.computeIfAbsent(condition, any -> new Matching[sources.size()]);
        if (ofSources[source] == null)
            ofSources[source] = new Matching(source, condition);
        return ofSources[source];
    }

    private List<SegmentCondition> needed() throws IOException
    {
        List<SegmentCondition> needed = new ArrayList<>();
        for (SegmentCondition condition : conditions)
            addNeeded(condition, needed);
        return needed;
    }

    /**
     * If conditions match few rows, it is faster to find those in all sources than to decide all with parts in several.
     *
     * @return for each source the rows that have for each of these conditions a part anywhere that matches, {@code null} if they are too many
     */
    @Nullable
    private FixedBitSet[] candidates() throws IOException
    {
        if (areCandidatesKnown)
            return candidates;
        areCandidatesKnown = true;
        long allPairs = 0;
        long words = 0;
        // of each row of a source
        double[] parts = new double[sources.size()];
        for (int source = 0; source < sources.size(); source++)
        {
            for (int other = 0; other < sources.size(); other++)
            {
                PairedRows rows = other == source ? null : pairsOf(source, other);
                long count = rows == null ? 0 : rows.count();
                allPairs += count;
                parts[source] += (double) count / Math.max(1, rowCount(source));
            }
            words += rowCount(source) / Long.SIZE;
            setWordsOfWindows(source, parts[source] * rowCount(source));
        }
        // the sets alone would take longer
        if (allPairs / 2 < words / WORDS_FOR_A_PAIR)
            return null;
        List<SegmentCondition> needed = needed();
        Map<SegmentCondition, Double> matches = new IdentityHashMap<>();
        for (SegmentCondition condition : needed)
            matches.put(condition, estimatedRows(condition));
        needed.sort(Comparator.comparingDouble(matches::get));
        // how many rows are left to decide
        double left = (double) allPairs / 2;
        for (SegmentCondition condition : needed)
        {
            if (lookups(condition, parts) + words / WORDS_FOR_A_PAIR >= left)
                break;
            long before = bytes;
            try
            {
                FixedBitSet[] found = candidates(condition);
                bytes = before;
                if (candidates == null)
                    keep(found);
                else
                {
                    for (int source = 0; source < found.length; source++)
                        candidates[source].and(found[source]);
                }
                left = 0;
                for (FixedBitSet rows : candidates)
                    left += rows.cardinality();
            }
            catch (FilterTooLargeException e)
            {
                // all are decided then, or those that the conditions before have left
                bytes = before;
                break;
            }
        }
        for (int source = 0; source < sources.size() && candidates != null; source++)
        {
            int count = candidates[source].cardinality();
            Tracing.trace("{} rows of {} with parts in several SSTables or memtables can match", count, rowCount(source));
            setWordsOfWindows(source, count);
        }
        return candidates;
    }

    /**
     * @param rows that are decided
     */
    private void setWordsOfWindows(int source, double rows)
    {
        double words = WORDS_OF_A_WINDOW * ROWS_FOR_A_CANDIDATE * rows / Math.max(1, rowCount(source));
        wordsOfWindows[source] = (int) Math.max(1, Math.min(WORDS_OF_A_WINDOW, words));
    }

    /**
     * @param parts how many parts other sources have of each row of a source, on average
     * @return how often a row that matches is looked for in another source, about, which takes no longer than to go through all rows that both have
     */
    private double lookups(SegmentCondition condition, double[] parts) throws IOException
    {
        double lookups = 0;
        for (int source = 0; source < sources.size(); source++)
        {
            double matches = parts[source] == 0 ? 0 : estimatedRows(source, condition) * Math.min(1, parts[source]);
            for (int other = 0; other < sources.size() && matches > 0; other++)
            {
                PairedRows rows = other == source ? null : pairsOf(source, other);
                lookups += rows == null ? 0 : Math.min(matches, rows.count());
            }
        }
        return lookups;
    }

    private void keep(FixedBitSet[] found)
    {
        candidates = found;
        for (int source = 0; source < found.length; source++)
            hold(bytesOfSet(source));
    }

    private FixedBitSet[] candidates(SegmentCondition condition) throws IOException
    {
        FixedBitSet[] found = new FixedBitSet[sources.size()];
        for (int source = 0; source < found.length; source++)
            found[source] = newSet(source);
        for (int source = 0; source < found.length; source++)
        {
            FixedBitSet matching = rows(source, condition);
            boolean areOnlyShared = false;
            for (int row : toRead[source])
                matching.set(row);
            int end = rowCount(source);
            // those in memory come first, as the marks are only of segments
            for (int other = found.length - 1; other >= 0; other--)
            {
                PairedRows rows = other == source ? null : pairsOf(source, other);
                if (rows == null)
                    continue;
                if (!areOnlyShared && isSegment(source) && isSegment(other))
                {
                    matching = inBoth(matching, marksOfSegment(source));
                    areOnlyShared = true;
                }
                FixedBitSet ofOther = matching;
                Wanted wanted = row -> nextOf(ofOther, row);
                for (int row = nextPair(rows, wanted, 0, end); row < end; row = nextPair(rows, wanted, row + 1, end))
                {
                    found[source].set(row);
                    found[other].set(rows.second);
                }
            }
        }
        return found;
    }

    private static FixedBitSet inBoth(FixedBitSet rows, @Nullable BitSet shared)
    {
        if (shared instanceof FixedBitSet)
            rows.and((FixedBitSet) shared);
        if (shared == null || shared instanceof FixedBitSet)
            return rows;
        FixedBitSet inBoth = new FixedBitSet(rows.length());
        for (int row = shared.nextSetBit(0); row != DocIdSetIterator.NO_MORE_DOCS; row = row + 1 < shared.length() ? shared.nextSetBit(row + 1) : DocIdSetIterator.NO_MORE_DOCS)
        {
            if (rows.get(row))
                inBoth.set(row);
        }
        return inBoth;
    }

    /**
     * @return the rows that other segments have, too, {@code null} if they aren't known
     */
    @Nullable
    private BitSet marksOfSegment(int source) throws IOException
    {
        return view.sharedRows().marks(segment(source), keysOfSegments.size() == view.segments().size() && !view.canShareWithOthers() ? null : keysOfSegments, work);
    }

    /**
     * Adds conditions of which a part of each row that matches has to match each one.
     */
    private void addNeeded(SegmentCondition condition, List<SegmentCondition> needed) throws IOException
    {
        SegmentCondition parts = byColumns.getOrDefault(condition, condition);
        if (parts.isIntersection())
        {
            for (SegmentCondition member : parts.members())
                addNeeded(member, needed);
            return;
        }
        if (!parts.isUnion())
        {
            if (parts.isKnownFromParts())
                needed.add(parts);
            return;
        }
        // the members of an alternative can match in different parts, so one of them stands for it
        List<SegmentCondition> any = new ArrayList<>(parts.members().size());
        for (SegmentCondition member : parts.members())
        {
            List<SegmentCondition> ofMember = new ArrayList<>();
            addNeeded(member, ofMember);
            if (ofMember.isEmpty())
                return;
            any.add(rarestOf(ofMember));
        }
        needed.add(SegmentCondition.union(any));
    }

    private void keepInRanges(int source, int[] runs, Window window)
    {
        FixedBitSet inRanges = new FixedBitSet(window.asked.length * Long.SIZE);
        for (int i = 0; i < runs.length; i += 2)
        {
            if (runs[i + 1] > window.start && runs[i] < window.end())
                inRanges.set(Math.max(0, runs[i] - window.start), Math.min(inRanges.length(), runs[i + 1] - window.start));
        }
        if (!(sources.get(source) instanceof JsonIndexView.Segment))
        {
            MemtableDocuments.Shard documents = ((JsonIndexView.Shard) sources.get(source)).documents;
            for (int word = 0; word < window.asked.length; word++)
            {
                for (long rows = window.possible[word]; rows != 0; rows &= rows - 1)
                {
                    int place = word * Long.SIZE + Long.numberOfTrailingZeros(rows);
                    if (!view.isInRanges(documents.key(window.start + place)))
                        inRanges.clear(place);
                }
            }
        }
        for (int word = 0; word < window.asked.length; word++)
        {
            window.sure[word] &= inRanges.getBits()[word];
            window.possible[word] &= inRanges.getBits()[word];
            window.readAtStart[word] &= inRanges.getBits()[word];
            window.readByFirst[word] &= inRanges.getBits()[word];
        }
    }

    /**
     * @param count about how many there are
     */
    ListedRows listed(JsonIndexView.Source source, Which which, int count)
    {
        return new Listed(sources.indexOf(source), which, count);
    }

    /**
     * Gives one part of each of these rows in the ranges of the view.
     *
     * @return false if the consumer has stopped it
     */
    boolean forEach(Which which, RowConsumer consumer) throws IOException
    {
        return forEachWindow(wantedOfCandidates(), (source, window, word) -> accept(source, window, word, window.bits(which, word), consumer));
    }

    private boolean accept(int source, Window window, int word, long rows, RowConsumer consumer) throws IOException
    {
        for (long left = rows; left != 0; left &= left - 1)
        {
            int row = window.start + word * Long.SIZE + Long.numberOfTrailingZeros(left);
            if (!consumer.accept(sources.get(source), row))
                return false;
        }
        return true;
    }

    /**
     * @return what a source says of all values, in their order
     */
    private Said[] said(int source) throws IOException
    {
        if (said[source] == null)
        {
            Said[] ofAll = new Said[all.size()];
            for (int i = 0; i < ofAll.length; i++)
                ofAll[i] = all.get(i).in(source);
            said[source] = ofAll;
        }
        return said[source];
    }

    /**
     * @return false only if there are no {@link Which#READ_BY_FIRST}
     */
    boolean canHaveRowsReadByFirst() throws IOException
    {
        return inParts != null && !place.isReadAtStart && canHavePlaceInParts();
    }

    /**
     * @return false only if {@link #forEachReadAtStart} gives no rows
     */
    boolean canHaveRowsReadAtStart() throws IOException
    {
        return deletedInPart != null || inParts != null && place.isReadAtStart && canHavePlaceInParts();
    }

    private boolean canHavePlaceInParts() throws IOException
    {
        int sourcesWithSomething = 0;
        for (int source = 0; source < sources.size(); source++)
            sourcesWithSomething += canChange(inParts, source) ? 1 : 0;
        return sourcesWithSomething > 1;
    }

    /**
     * Gives one part of each row that has to be read before a search in an order.
     */
    void forEachReadAtStart(RowConsumer consumer) throws IOException
    {
        if (inParts != null && place.isReadAtStart)
        {
            isForMany = true;
            forEach(Which.READ_AT_START, consumer);
        }
        else if (deletedInPart != null)
            forEachWindow(partsOfDeletedRows(), (source, window, word) -> accept(source, window, word, window.bits(Which.READ_AT_START, word), consumer));
    }

    /**
     * @return for each source the rows that another one has a deletion of, and its own deletions
     */
    private Wanted[] partsOfDeletedRows() throws IOException
    {
        IntArrayList[] found = new IntArrayList[sources.size()];
        for (int source = 0; source < found.length; source++)
            found[source] = new IntArrayList();
        for (int source = 0; source < found.length; source++)
        {
            if (!canHaveDeletions(source))
                continue;
            Wanted deletions = deletions(source);
            int end = rowCount(source);
            for (int other = 0; other < found.length; other++)
            {
                PairedRows rows = other == source ? null : pairsOf(source, other);
                if (rows == null)
                    continue;
                for (int row = nextPair(rows, deletions, 0, end); row < end; row = nextPair(rows, deletions, row + 1, end))
                {
                    found[source].add(row);
                    found[other].add(rows.second);
                }
            }
        }
        Wanted[] wanted = new Wanted[found.length];
        for (int source = 0; source < wanted.length; source++)
        {
            int[] rows = found[source].toArray();
            Arrays.sort(rows);
            wanted[source] = new Batch(rows, rows.length);
        }
        return wanted;
    }

    /**
     * @return the rows of a source without a document
     */
    private Wanted deletions(int source) throws IOException
    {
        if (isSegment(source))
        {
            BitSet deletions = segment(source).deletions(segmentOf(source).reader, work);
            return row -> row >= deletions.length() ? DocIdSetIterator.NO_MORE_DOCS : deletions.nextSetBit(row);
        }
        IntArrayList deletions = new IntArrayList();
        for (int row = 0; row < rowCount(source); row++)
        {
            if (isDeletion(source, row))
                deletions.add(row);
        }
        return new Batch(deletions.toArray(), deletions.size());
    }

    /**
     * @return the first row from this one on that another source has, too
     */
    private int firstShared(int source, int row) throws IOException
    {
        int first = DocIdSetIterator.NO_MORE_DOCS;
        for (int other : partners(source))
        {
            PairedRows rows = pairsOf(source, other);
            rows.skipTo(row);
            first = Math.min(first, rows.first);
        }
        return first;
    }

    /**
     * @return the sources that have rows of this one, ascending. Often they are few of many
     */
    private int[] partners(int source) throws IOException
    {
        if (partners[source] == null)
        {
            IntArrayList found = new IntArrayList();
            for (int other = 0; other < sources.size(); other++)
            {
                if (other != source && pairsOf(source, other) != null)
                    found.add(other);
            }
            partners[source] = found.toArray();
        }
        return partners[source];
    }

    /**
     * @return the rows that both have at any place, {@code null} if there are none. Kept for the whole search
     */
    @Nullable
    private PairedRows pairsOf(int source, int other) throws IOException
    {
        if (pairs[source][other] == null)
        {
            PairedRows rows = open(source, other);
            pairs[source][other] = rows == null ? PairedRows.NONE : rows;
        }
        return pairs[source][other] == PairedRows.NONE ? null : pairs[source][other];
    }

    @Nullable
    private PairedRows open(int source, int second)
    {
        JsonIndexView.Source other = sources.get(second);
        if (other instanceof JsonIndexView.Segment && sources.get(source) instanceof JsonIndexView.Segment)
            return view.sharedRows().pairs(segment(source), segment(second));
        List<SharedInMemory.Rows> shared = view.dividedRows().sharedWithMemtables(sources.get(source), with -> with == other);
        return shared == null ? null : new SharedInMemory.Pairs(shared, sources.get(source), other, source < second);
    }

    @Override
    public void close()
    {
        for (PairedRows[] ofSource : pairs)
            FileUtils.closeQuietly(ofSource);
        FileUtils.closeQuietly(opened);
        work.release(this);
    }

    private int rowCount(int source)
    {
        JsonIndexView.Source rows = sources.get(source);
        return rows instanceof JsonIndexView.Segment ? ((JsonIndexView.Segment) rows).rowCount() : ((JsonIndexView.Shard) rows).end;
    }

    /**
     * @return a set for all rows of a source, which counts as memory of the search
     */
    private FixedBitSet newSet(int source)
    {
        hold(bytesOfSet(source));
        return new FixedBitSet(Math.max(1, rowCount(source)));
    }

    private long bytesOfSet(int source)
    {
        return rowCount(source) / Byte.SIZE;
    }

    private void hold(long more)
    {
        work.hold(this, this, bytes + more);
        // not if that was refused, as the search can go on without it
        bytes += more;
    }

    /**
     * The rows of a segment that other sources have, too, beside a walk through them.
     */
    private final class Shared implements ListedRows
    {
        private final List<PairedRows> all = new ArrayList<>();
        private final int count;

        private Shared(int source)
        {
            long atMost = 0;
            for (int other = 0; other < sources.size(); other++)
            {
                PairedRows rows = other == source ? null : open(source, other);
                if (rows == null)
                    continue;
                all.add(rows);
                atMost += rows.count();
            }
            count = (int) Math.min(atMost, rowCount(source));
        }

        @Override
        public int count()
        {
            return count;
        }

        @Override
        public int firstFrom(int row) throws IOException
        {
            int first = DocIdSetIterator.NO_MORE_DOCS;
            for (int i = 0; i < all.size(); i++)
            {
                all.get(i).skipTo(row);
                first = Math.min(first, all.get(i).first);
            }
            return first;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(all);
        }
    }

    /**
     * @return the rows of a source that match by themselves, of those that other sources have, too. Others can be among them
     */
    private FixedBitSet rows(int source, SegmentCondition condition) throws IOException
    {
        if (!isSegment(source))
            return rowsInMemory(source, condition);
        hold(bytesOfSet(source));
        try (ListedRows shared = new Shared(source))
        {
            return RowSearch.marks(segmentOf(source).reader, condition, shared, work);
        }
    }

    private FixedBitSet rowsInMemory(int source, SegmentCondition condition) throws IOException
    {
        FixedBitSet found = newSet(source);
        RowIterator matching = view.searchedShard(view.shards().indexOf(sources.get(source))).rows(List.of(condition), true, work).iterator();
        for (int row = matching.next(); row != RowIterator.END; row = matching.next())
            found.set(row);
        return found;
    }

    /**
     * @return whether the index doesn't have all of a part, so that only a read decides the row
     */
    private boolean isRead(int source, int row)
    {
        return toRead[source].length > 0 && Arrays.binarySearch(toRead[source], row) >= 0;
    }

    private boolean isSegment(int source)
    {
        return sources.get(source) instanceof JsonIndexView.Segment;
    }

    /**
     * @return whether the source can have deletions of whole rows
     */
    private boolean canHaveDeletions(int source)
    {
        JsonIndexView.Source rows = sources.get(source);
        return isSegment(source) ? ((JsonIndexView.Segment) rows).hasDeletions() : ((JsonIndexView.Shard) rows).documents.needsRows();
    }

    private boolean isDeletion(int source, int row) throws IOException
    {
        if (!canHaveDeletions(source))
            return false;
        return isSegment(source) ? !documents[source].contains(row) : ((JsonIndexView.Shard) sources.get(source)).documents.isDeletion(row);
    }

    private void addValues(SegmentCondition condition)
    {
        SegmentCondition parts = condition.byColumns(view.textPaths(), view::isWrittenWhole);
        if (parts != null)
        {
            byColumns.put(condition, parts);
            addValues(parts);
            return;
        }
        condition.members().forEach(this::addValues);
        if (!condition.members().isEmpty())
            return;
        Set<String> columns = condition.columns(view.textPaths());
        // each part has the key
        if (columns != null)
            columns.removeIf(view::isKeyColumn);
        List<String> ofCondition = new ArrayList<>(new TreeSet<>(columns == null ? allColumns : columns));
        values.put(condition, newValue(condition, ofCondition, condition.paths(view.textPaths())));
    }

    private Value newValue(SegmentCondition condition, List<String> columns, @Nullable List<String> paths)
    {
        Kind kind = kindOf(condition, columns);
        String entry = kind == Kind.IN_PARTS && paths != null && condition.isKnownFromParts() ? entryOf(paths) : null;
        return entry == null ? new Value(kind, columns, condition) : new Value(Kind.ENTRY, columns, List.of(entry), condition);
    }

    /**
     * @return the path of the entry of a map or the field of a type that all paths are in, {@code null} if there is none
     */
    @Nullable
    private String entryOf(List<String> paths)
    {
        String entry = null;
        for (String path : paths)
        {
            List<String> written = view.documents().writtenWhole(EscapedPaths.split(path));
            String ofPath = written == null || written.size() < 2 ? null : EscapedPaths.join(written);
            if (ofPath == null || entry != null && !entry.equals(ofPath))
                return null;
            entry = ofPath;
        }
        return entry;
    }

    private Kind kindOf(SegmentCondition condition, List<String> columns)
    {
        if (columns.size() != 1)
            return Kind.IN_PARTS;
        if (view.isWrittenWhole(columns.get(0)))
            return Kind.WHOLE;
        return view.isSet(columns.get(0)) && condition.isKnownFromParts() ? Kind.ELEMENTS : Kind.IN_PARTS;
    }

    private static List<String> columnsOf(List<String> paths)
    {
        List<String> columns = new ArrayList<>(paths.size());
        for (String path : paths)
            columns.add(EscapedPaths.join(EscapedPaths.split(path).subList(0, 1)));
        return columns;
    }

    private boolean hasAnyDeletion()
    {
        for (int source = 0; source < sources.size(); source++)
        {
            if (canHaveDeletions(source))
                return true;
        }
        return false;
    }

    /**
     * @return whether a row that matches a condition on a value is there
     */
    private boolean provesRow(SegmentCondition condition)
    {
        Set<String> columns = condition.columns(view.textPaths());
        if (columns == null || columns.isEmpty())
            return false;
        for (String column : columns)
        {
            if (view.isKeyColumn(column))
                return false;
        }
        return true;
    }

    /**
     * @return what the other segments do to a value of one, for all rows, {@code null} if that isn't kept and there is no room for it
     */
    @Nullable
    private ReplacedRows replacedBySegments(Value value, int source) throws IOException
    {
        List<Object> key = value.key();
        SharedRows<SSTableSegment>.View shared = view.sharedRows();
        long rows = 0;
        for (int other : partners(source))
            rows += isSegment(other) ? pairsOf(source, other).count() : 0;
        if (!shared.hasRoomForReplaced(segment(source), keysOfSegments, key, ReplacedRows.mostBytes(rows, rowCount(source))))
            return null;
        List<ReplacedRows> all = new ArrayList<>();
        for (int other : partners(source))
        {
            if (!isSegment(other))
                continue;
            ReplacedRows[] made = shared.replaced(segment(source), segment(other), key);
            if (made == null)
            {
                ReplacedRows.Parts first = parts(value, source);
                ReplacedRows.Parts second = parts(value, other);
                // closes what was opened
                made = ReplacedRows.of(open(source, other), first, rowCount(source), second, rowCount(other), work);
                shared.keepReplaced(segment(source), segment(other), key, made);
            }
            if (!made[0].isEmpty())
                all.add(made[0]);
        }
        ReplacedRows together = all.size() == 1 ? all.get(0) : ReplacedRows.union(all, rowCount(source));
        work.spend(rowCount(source) / Long.SIZE);
        shared.keepReplaced(segment(source), keysOfSegments, key, together);
        return together;
    }

    /**
     * @return whether a source has anything that can do something to the value in others
     */
    private boolean canChange(Value value, int source) throws IOException
    {
        Boolean[] known = canChange.computeIfAbsent(value.key(), any -> new Boolean[sources.size()]);
        if (known[source] == null)
            known[source] = hasAnyOf(value, source);
        return known[source];
    }

    private boolean hasAnyOf(Value value, int source) throws IOException
    {
        if (canHaveDeletions(source))
            return true;
        if (isSegment(source) && value.kind != Kind.DELETED)
        {
            if (segment(source).hasRowsWithDeletion(work))
                return true;
            boolean hasValue = false;
            for (String column : value.columns)
            {
                double rows = segment(source).rowsWithValue(column, work);
                if (rows < 0)
                    return true;
                hasValue |= rows > 0;
            }
            return hasValue && value.kind != Kind.ROW && (value.paths.equals(value.columns) || estimatedRows(source, DividedRows.hasValue(value.paths)) > 0);
        }
        if (value.kind != Kind.DELETED && estimatedRows(source, SegmentCondition.hasDeletion(value.columns)) > 0)
            return true;
        return value.kind != Kind.DELETED && value.kind != Kind.ROW && estimatedRows(source, DividedRows.hasValue(value.paths)) > 0;
    }

    private ReplacedRows.Parts parts(Value value, int source) throws IOException
    {
        ReplacedRows.Parts[] ofSources = parts.computeIfAbsent(value.key(), any -> new ReplacedRows.Parts[sources.size()]);
        if (ofSources[source] == null)
            ofSources[source] = newParts(value, source);
        return ofSources[source];
    }

    private ReplacedRows.Parts newParts(Value value, int source) throws IOException
    {
        Kind kind = value.kind;
        RowTest deletions = row -> isDeletion(source, row);
        if (kind == Kind.DELETED)
            return new ReplacedRows.Parts(documents[source], deletions, deletions, null);
        RowTest ofColumns = new Matching(source, SegmentCondition.hasDeletion(value.columns));
        RowTest deleting = row -> ofColumns.contains(row) || isDeletion(source, row);
        if (kind == Kind.ROW && columnWithoutDeletions() != null)
        {
            RowTest firm = new Matching(source, SegmentCondition.exists(columnWithoutDeletions()));
            RowTest ofWholeRows = new Matching(source, SegmentCondition.hasDeletion(List.of()));
            return new ReplacedRows.Parts(documents[source], deletions, deleting, null, firm, row -> ofWholeRows.contains(row) || isDeletion(source, row));
        }
        if (kind == Kind.ROW)
            return new ReplacedRows.Parts(documents[source], deletions, deleting, null);
        RowTest values = new Matching(source, DividedRows.hasValue(value.paths));
        RowTest any = row -> values.contains(row) || deleting.contains(row);
        if (kind == Kind.WHOLE)
            return new ReplacedRows.Parts(any, any, any, null);
        // of several columns a part can replace one and leave the others
        RowTest ofAll = value.columns.size() == 1 ? new Matching(source, SegmentCondition.hasDeletionOfAll(value.columns.get(0))) : null;
        RowTest replacing = ofAll == null ? deletions : row -> isDeletion(source, row) || ofAll.contains(row);
        if (kind == Kind.ELEMENTS)
            return new ReplacedRows.Parts(values, replacing, deleting, null);
        if (kind == Kind.ENTRY)
            return new ReplacedRows.Parts(values, row -> values.contains(row) || replacing.contains(row), any, null);
        return new ReplacedRows.Parts(values, replacing, any, values);
    }

    /**
     * A value there proves that the row is there, unless all of it is deleted.
     *
     * @return the column of those without a deletion in any source that the most rows have, {@code null} if there is none
     */
    @Nullable
    private String columnWithoutDeletions() throws IOException
    {
        if (isColumnKnown)
            return columnWithoutDeletions;
        double most = 0;
        for (String column : new TreeSet<>(allColumns))
        {
            double rows = rowsWithValue(0, column);
            for (int source = 1; source < sources.size() && rows > most; source++)
                rows = rowsWithValue(source, column) < 0 ? -1 : rows;
            if (rows > most)
            {
                most = rows;
                columnWithoutDeletions = column;
            }
        }
        isColumnKnown = true;
        return columnWithoutDeletions;
    }

    /**
     * @return how many rows of a source have a value in the column, about, or -1 if one has a deletion there
     */
    private double rowsWithValue(int source, String column) throws IOException
    {
        if (isSegment(source))
            return segment(source).rowsWithValue(column, work);
        MemorySearch.Shard shard = view.searchedShard(view.shards().indexOf(sources.get(source)));
        work.spend(2 * SearchSteps.LOOKUP_IN_MEMORY);
        if (ConditionEstimate.of(shard, SegmentCondition.hasDeletionOnlyIn(column)).share > 0)
            return -1;
        return ConditionEstimate.of(shard, SegmentCondition.exists(column)).share * rowCount(source);
    }

    /**
     * @return about how many rows of a source have parts in others and match in one of their parts, as if matches were spread evenly
     */
    double estimatedCandidates(JsonIndexView.Source of, SegmentCondition condition) throws IOException
    {
        int source = sources.indexOf(of);
        double found = 0;
        long parts = 0;
        for (int other : partners(source))
        {
            long shared = pairsOf(source, other).count();
            parts += shared;
            found += estimatedRows(other, condition) * shared / Math.max(1, rowCount(other));
        }
        return found + estimatedRows(source, condition) * Math.min(1, (double) parts / Math.max(1, rowCount(source)));
    }

    /**
     * @return about how many rows of all sources match
     */
    double estimatedRows(SegmentCondition condition) throws IOException
    {
        double rows = 0;
        for (int source = 0; source < sources.size(); source++)
            rows += estimatedRows(source, condition);
        return rows;
    }

    /**
     * @return 0 only if no row of the source matches
     */
    private double estimatedRows(int source, SegmentCondition condition) throws IOException
    {
        double[] ofSources = estimates.get(condition);
        if (ofSources == null)
        {
            ofSources = new double[sources.size()];
            Arrays.fill(ofSources, -1);
            estimates.put(condition, ofSources);
        }
        if (ofSources[source] < 0)
            ofSources[source] = estimate(source, condition);
        return ofSources[source];
    }

    private double estimate(int source, SegmentCondition condition) throws IOException
    {
        if (condition.isUnion())
        {
            double rows = 0;
            for (SegmentCondition member : condition.members())
                rows += estimatedRows(source, member);
            return Math.min(rows, rowCount(source));
        }
        JsonIndexView.Source rows = sources.get(source);
        double found = rows instanceof JsonIndexView.Segment
                       ? ConditionEstimate.rows(((JsonIndexView.Segment) rows).reader, (JsonIndexView.Segment) rows, condition, work)
                       : ConditionEstimate.rows(view.searchedShard(view.shards().indexOf(rows)), condition, MAX_COUNTED_IN_MEMORY, work);
        return found == ConditionEstimate.UNKNOWN_ROWS ? rowCount(source) : found;
    }

    private SSTableSegment segment(int source)
    {
        return segmentOf(source).segment;
    }

    private JsonIndexView.Segment segmentOf(int source)
    {
        return (JsonIndexView.Segment) sources.get(source);
    }

    private Known known(InWindow[] windows, long[] asked)
    {
        Known all = new Known(asked.clone(), asked.clone());
        for (SegmentCondition condition : conditions)
            intersect(all, known(condition, windows, asked));
        Known there = ofRow == null ? new Known(new long[asked.length], asked.clone()) : known(ofRow, windows[ofRow.place]);
        for (Value value : values.values())
        {
            if (value.provesRow)
                unite(there.sure, known(value, windows[value.place]).sure);
        }
        intersect(all, there);
        return all;
    }

    private Known known(SegmentCondition condition, InWindow[] windows, long[] asked)
    {
        if (byColumns.containsKey(condition))
            return known(byColumns.get(condition), windows, asked);
        if (condition.members().isEmpty())
            return known(values.get(condition), windows[values.get(condition).place]);
        Known all = null;
        for (SegmentCondition member : condition.members())
        {
            Known ofMember = known(member, windows, asked);
            if (all == null)
                all = ofMember;
            else if (condition.isUnion())
            {
                unite(all.sure, ofMember.sure);
                unite(all.possible, ofMember.possible);
            }
            else
                intersect(all, ofMember);
        }
        return condition.isNegation() ? new Known(without(asked, all.possible), without(asked, all.sure)) : all;
    }

    private static Known known(Value value, InWindow window)
    {
        long[] sure = value.isOfElements() ? window.others.clone() : without(window.matching, window.others);
        long[] possible = window.matching.clone();
        if (value.kind == Kind.IN_PARTS && !value.condition.isKnownFromParts())
            unite(possible, window.others);
        if (value.condition != null && !value.condition.isExact())
            Arrays.fill(sure, 0);
        sure = without(sure, window.expired);
        if (value.condition != null && !value.condition.isKnownFromParts())
            unite(possible, window.expired);
        return new Known(sure, possible);
    }

    private static void intersect(Known all, Known other)
    {
        intersect(all.sure, other.sure);
        intersect(all.possible, other.possible);
    }

    private static void intersect(long[] rows, long[] others)
    {
        for (int word = 0; word < rows.length; word++)
            rows[word] &= others[word];
    }

    private static void unite(long[] all, long[] added)
    {
        for (int word = 0; word < all.length; word++)
            all[word] |= added[word];
    }

    private static long[] without(long[] rows, long[] others)
    {
        long[] left = new long[rows.length];
        for (int word = 0; word < rows.length; word++)
            left[word] = rows[word] & ~others[word];
        return left;
    }
}
