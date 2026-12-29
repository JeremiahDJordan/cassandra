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

package org.apache.cassandra.index.json.search;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.CheckedInput;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.btree.BTreeSet;

/**
 * A ranked search for fuzzy words or the beginning of one that too many words of the index match, and whose filter lets
 * only a few rows through. All words that match count, so the many ones of other rows can't push out the few ones of these.
 * A replica looks for all of them in its lists, or reads the rows if that is cheaper.
 */
final class NarrowSearch
{
    /**
     * That a node expects at most. Each node reads its own.
     */
    static final int MAX_ROWS_OF_NODE = 1000;
    /** In place of the rows of a filter that lets more through. */
    static final int NOT_FEW = -1;
    /** That the nodes whose counts are taken expect together. */
    private static final int MAX_ROWS = 10_000;
    /**
     * That a node reads for a page. They can be more than were counted before the first page when another replica counted, rows
     * were written since, or the paging state carries another number.
     */
    private static final int MAX_READ_ROWS = MAX_ROWS;
    /** For each of the nearest vectors that are wanted, so many rows of named partitions are compared, if those are more than {@link #MAX_ROWS_OF_NODE}. */
    private static final int ROWS_FOR_ONE_NEAREST = 10;
    /** The vectors of so many rows of a partition are read at once. */
    private static final int VECTORS_OF_A_READ = 32;
    /** A slice that has as many rows has others between those that are wanted, which are read by their names then. */
    private static final int MAX_ROWS_OF_A_SLICE = 2 * VECTORS_OF_A_READ;
    /** How many words to look at before reading the rows. */
    @VisibleForTesting
    static volatile int maxWords = Integer.MAX_VALUE;

    private final AbstractJsonIndex index;
    private final PartitionRangeReadCommand command;
    private final JsonExpression expression;
    private final PageLimit work;

    NarrowSearch(AbstractJsonIndex index, PartitionRangeReadCommand command, JsonExpression expression, PageLimit work)
    {
        this.index = index;
        this.command = command;
        this.expression = expression;
        this.work = work;
    }

    /**
     * @param answer of the nodes together about the rows of the filter
     * @return the most rows that one of them has, or {@link #NOT_FEW}
     */
    static int fewRows(StatisticsAnswer answer)
    {
        return answer.mostFilteredRows <= MAX_ROWS_OF_NODE && answer.filteredRows <= MAX_ROWS ? (int) answer.mostFilteredRows : NOT_FEW;
    }

    /**
     * @param answer about named partitions. A node can have all of them, but counts only some, so the limit is for all together
     * @return the rows of the filter in all of them, or {@link #NOT_FEW}
     */
    static int fewRowsOfPartitions(StatisticsAnswer answer)
    {
        long rows = Math.max(answer.filteredRows, answer.mostFilteredRows);
        return rows <= MAX_ROWS_OF_NODE ? (int) rows : NOT_FEW;
    }

    static void writeFewRows(int rows, DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt32(rows - NOT_FEW);
    }

    static int readFewRows(DataInputPlus in) throws IOException
    {
        return CheckedInput.readNumber(in, MAX_ROWS_OF_NODE - NOT_FEW) + NOT_FEW;
    }

    static int sizeOfFewRows(int rows)
    {
        return TypeSizes.sizeofUnsignedVInt(rows - NOT_FEW);
    }

    /**
     * The coordinator adds the numbers of the nodes, so no estimate must be among them. That can be too high, as an index counts each version of a row in its
     * SSTables, and too low. If more are expected than {@link #MAX_ROWS}, the index has counted these, and few rows with so many versions stay too many, as to
     * go through them would cost more than a wide search.
     *
     * @param keys of the rows of a filter on this node
     * @return how many rows there are, or if they are too many, any number greater than {@link #MAX_ROWS_OF_NODE}
     */
    static long countRows(RowKey.Source keys) throws IOException
    {
        long expected = keys.expected();
        if (expected > MAX_ROWS)
            return expected;
        long rows = 0;
        while (rows <= MAX_ROWS_OF_NODE && keys.next() != null)
            rows++;
        return rows;
    }

    /**
     * @param namesPartitions whether the query has only the rows of some partitions, which can be few without any other filter
     */
    static boolean isPossible(JsonExpression expression, boolean namesPartitions)
    {
        TextQuery search = expression.query().sort().search();
        return search != null && search.hasPatterns() && (namesPartitions || expression.query().filter().kind() != Filter.Kind.EVERY_DOCUMENT);
    }

    /**
     * For a search whose words weren't chosen, so that each segment looks for those that match. The partitions that a query names can have few rows, which this node reads
     * then if the words are dearer. All words count either way, so other replicas can do it otherwise.
     *
     * @return the rows of the partitions whether the filter keeps them or not, as to find that out in the index can take longer than to read them, or
     * {@link #NOT_FEW} if they are more, or no partitions are named
     */
    int fewRowsOfPartitions(List<AbstractBounds<PartitionPosition>> ranges) throws IOException
    {
        if (!isPossible(expression, true) || !expression.rankedText().needsSegment() || !NamedPartitions.areNamed(ranges))
            return NOT_FEW;
        if (haveOneRow())
            return ranges.size() <= MAX_ROWS_OF_NODE ? ranges.size() : NOT_FEW;
        try (FilteredKeys keys = index.filteredKeys(expression.withoutFilter(), ranges, work))
        {
            long rows = countRows(keys);
            return rows <= MAX_ROWS_OF_NODE ? (int) rows : NOT_FEW;
        }
    }

    /**
     * @return whether each partition has at most one row
     */
    private boolean haveOneRow()
    {
        return command.metadata().clusteringColumns().isEmpty();
    }

    /**
     * @return about the steps to read the rows of the filter
     */
    private static long maxSteps(int rows, RankedText ranked)
    {
        return (long) (rows * (SearchSteps.ROW_READ + SearchSteps.WORD_READ * ranked.averageLength()));
    }

    /**
     * The work of a search in the lists of the index, which ends when the words that match cost more than the rows of the
     * filter would. The parts of a search can use it at the same time.
     */
    private final class ListedWords extends SearchLimit.Forwarding
    {
        private final long maxSteps;
        private final int maxWords = NarrowSearch.maxWords;
        private final AtomicLong steps = new AtomicLong();
        private final AtomicLong words = new AtomicLong();
        private volatile boolean areTooMany;

        private ListedWords(long maxSteps)
        {
            super(work);
            this.maxSteps = maxSteps;
        }

        @Override
        public void spend(int steps)
        {
            work.spend(steps);
        }

        @Override
        public boolean spendOnWords(int steps, int matching)
        {
            boolean isWithin = work.spendOnWords(steps, matching);
            long words = this.words.addAndGet(matching);
            isWithin &= words <= maxWords && this.steps.addAndGet(steps + (long) matching * SearchSteps.WORD_SEARCHED) <= maxSteps;
            if (!isWithin)
                areTooMany = true;
            return isWithin;
        }

        @Override
        public boolean spendOnStartedWords(int steps, int matching)
        {
            return spendOnWords(steps, matching);
        }

        @Override
        public boolean spendOnCounts(int steps)
        {
            boolean isWithin = work.spendOnCounts(steps);
            isWithin &= this.steps.addAndGet(steps) <= maxSteps;
            if (!isWithin)
                areTooMany = true;
            return isWithin;
        }

        @Override
        public void giveBack(long steps, long stepsOnWords, long stepsOnCounts, long matching)
        {
            work.giveBack(steps, stepsOnWords, stepsOnCounts, matching);
            words.addAndGet(-matching);
            this.steps.addAndGet(-stepsOnWords - stepsOnCounts - matching * SearchSteps.WORD_SEARCHED);
        }
    }

    /**
     * Every word that matches counts, so the lists of the index and the rows of the filter give the same entries. The search
     * goes on with the rows, after the last entry that the lists have given, when these turn out to be the dearer way.
     *
     * @param rows that a node has at most, as they were counted before the first page
     * @param after the place of the last row of the page before, {@code null} for the first page
     * @param limit the rows that are wanted
     * @param isFiltered whether these are the rows of the filter. Else they are all rows of the partitions
     */
    SortedEntries entries(int rows, List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after, int limit, boolean isFiltered)
    {
        ListedWords listed = new ListedWords(maxSteps(rows, expression.rankedText()));
        return new SortedEntries()
        {
            private SortedEntries entries;
            private boolean areOfRows;
            private SortedPlace last = after;

            @Override
            public Entry next() throws IOException
            {
                Entry next;
                try
                {
                    if (entries == null)
                        entries = index.sortedEntries(expression, ranges, after, limit, listed);
                    next = entries.next();
                }
                catch (SearchTooExpensiveException e)
                {
                    if (areOfRows || !listed.areTooMany)
                        throw e;
                    Tracing.trace("Too many words match, reading about {} rows of the filter", rows);
                    close();
                    areOfRows = true;
                    entries = entriesOfRows(ranges, last, isFiltered);
                    next = entries.next();
                }
                if (next != null)
                    last = next.place;
                return next;
            }

            @Override
            public void rejected(Entry entry, DeletionTime partitionDeletion, @Nullable Row row)
            {
                // there are none when the search has failed after this one
                if (entries != null)
                    entries.rejected(entry, partitionDeletion, row);
            }

            @Override
            public void close()
            {
                if (entries != null)
                    entries.close();
                entries = null;
            }
        };
    }

    /**
     * The nearest vectors in named partitions. If few rows are left there by the filter, all of them are read and compared, so that none of the nearest is missed. The index of
     * the vectors isn't asked then.
     *
     * @param limit the rows that are wanted
     * @return {@code null} if there are more rows, or no partitions are named
     */
    @Nullable
    SortedEntries nearestOfFewRows(List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after, int limit) throws IOException
    {
        if (!NamedPartitions.areNamed(ranges) || expression.query().filter().kind() == Filter.Kind.NOTHING)
            return null;
        int maxRows = Math.max(MAX_ROWS_OF_NODE, ROWS_FOR_ONE_NEAREST * limit);
        List<RowKey> few = new ArrayList<>();
        try (FilteredKeys keys = index.filteredKeys(expression, ranges, work))
        {
            if (keys.expected() > MAX_ROWS)
                return null;
            for (RowKey key = keys.next(); key != null; key = keys.next())
            {
                if (few.size() == maxRows)
                    return null;
                few.add(key);
            }
        }
        Tracing.trace("Comparing the vectors of {} rows", few.size());
        return SortedEntries.of(placesOfVectors(few, after).iterator());
    }

    /**
     * Reads the vectors only. The documents of the best rows are read before these are given to the client, and those that don't match are left out then.
     *
     * @param keys sorted
     */
    private List<SortedPlace> placesOfVectors(List<RowKey> keys, @Nullable SortedPlace after) throws IOException
    {
        ClusteringComparator clusterings = command.metadata().comparator;
        Comparator<SortedPlace> order = SortedPlace.comparator(false);
        // a slice is cheaper to read than the names of its rows
        boolean isSliced = clusterings.size() > 0 && expression.query().filter().kind() == Filter.Kind.EVERY_DOCUMENT;
        List<SortedPlace> places = new ArrayList<>(keys.size());
        Queue<List<RowKey>> asked = new ArrayDeque<>();
        int[] read = { 0 };
        RowReads.Source source = () -> {
            int from = read[0];
            if (from == keys.size())
                return null;
            int to = from + 1;
            while (to < keys.size() && to < from + VECTORS_OF_A_READ && keys.get(to).partitionKey.equals(keys.get(from).partitionKey))
                to++;
            read[0] = to;
            work.spend(SearchSteps.ROW_READ * (to - from));
            List<RowKey> next = keys.subList(from, to);
            asked.add(next);
            return isSliced ? readSlice(next, clusterings) : readNames(next, clusterings);
        };
        try (RowReads.Rows rows = RowReads.instance.rows(command.metadata().id, source, ReplicaSearch::read, work::isOver))
        {
            for (ImmutableBTreePartition partition = rows.next(MAX_READ_ROWS); partition != null; partition = rows.next(MAX_READ_ROWS))
            {
                List<RowKey> wanted = asked.remove();
                // a slice has other rows as well
                work.countRowsRead(isSliced ? partition.rowCount() : wanted.size());
                if (isSliced && partition.rowCount() >= MAX_ROWS_OF_A_SLICE)
                {
                    work.countRowsRead(wanted.size());
                    partition = ReplicaSearch.read(readNames(wanted, clusterings));
                }
                try (UnfilteredRowIterator all = partition.unfilteredIterator())
                {
                    while (all.hasNext())
                    {
                        Unfiltered next = all.next();
                        if (!next.isRow())
                            continue;
                        SortedPlace place = expression.placeOfVector(RowKey.of(partition.partitionKey(), ((Row) next).clustering(), clusterings), (Row) next, command.nowInSec());
                        if (place != null && (after == null || order.compare(place, after) > 0))
                            places.add(place);
                    }
                }
            }
        }
        places.sort(order);
        return places;
    }

    private SinglePartitionReadCommand readSlice(List<RowKey> keys, ClusteringComparator clusterings)
    {
        Slice slice = Slice.make(keys.get(0).clustering(clusterings), keys.get(keys.size() - 1).clustering(clusterings));
        return readVectors(keys, DataLimits.cqlLimits(MAX_ROWS_OF_A_SLICE), new ClusteringIndexSliceFilter(Slices.with(clusterings, slice), false));
    }

    private SinglePartitionReadCommand readNames(List<RowKey> keys, ClusteringComparator clusterings)
    {
        if (clusterings.size() == 0)
            return readVectors(keys, DataLimits.NONE, keys.get(0).filter(clusterings));
        BTreeSet.Builder<Clustering<?>> names = BTreeSet.builder(clusterings);
        for (RowKey key : keys)
            names.add(key.clustering(clusterings));
        return readVectors(keys, DataLimits.NONE, new ClusteringIndexNamesFilter(names.build(), false));
    }

    private SinglePartitionReadCommand readVectors(List<RowKey> keys, DataLimits limits, ClusteringIndexFilter filter)
    {
        ColumnFilter vectors = ColumnFilter.selection(RegularAndStaticColumns.of(expression.vectorColumn()));
        return SinglePartitionReadCommand.create(command.metadata(), command.nowInSec(), vectors, RowFilter.none(), limits, keys.get(0).partitionKey, filter);
    }

    /**
     * @param isFiltered whether the index leaves out what the filter doesn't keep. Else all rows of the partitions are read
     */
    private SortedEntries entriesOfRows(List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after, boolean isFiltered) throws IOException
    {
        Iterator<AbstractBounds<PartitionPosition>> partitions = ranges.iterator();
        try (RowKey.Source keys = isFiltered ? NamedKeys.filteredKeys(index, command, expression, ranges, work)
                                            : haveOneRow() ? null : index.filteredKeys(expression.withoutFilter(), ranges, work))
        {
            return entriesOfRows(() -> keys != null ? keys.next() : partitions.hasNext() ? RowKey.of((DecoratedKey) partitions.next().left) : null, after);
        }
    }

    private interface Keys
    {
        /**
         * @return {@code null} after the last one
         */
        @Nullable
        RowKey next() throws IOException;
    }

    private SortedEntries entriesOfRows(Keys keys, @Nullable SortedPlace after) throws IOException
    {
        Comparator<SortedPlace> order = SortedPlace.comparator(false);
        List<SortedPlace> places = new ArrayList<>();
        Queue<RowKey> asked = new ArrayDeque<>();
        int[] read = { 0 };
        RowReads.Source source = () -> {
            RowKey key = keys.next();
            if (key == null)
                return null;
            if (++read[0] > MAX_READ_ROWS)
                throw new SearchTooExpensiveException("A search has many more rows to read than were counted for it");
            work.readRows(1);
            asked.add(key);
            return ReplicaSearch.readByKey(command, key);
        };
        try (RowReads.Rows rows = RowReads.instance.rows(command.metadata().id, source, ReplicaSearch::read, work::isOver))
        {
            for (ImmutableBTreePartition partition = rows.next(MAX_READ_ROWS); partition != null; partition = rows.next(MAX_READ_ROWS))
            {
                RowKey key = asked.remove();
                Row row = partition.getRow(key.clustering(command.metadata().comparator));
                SortedPlace place = row == null ? null : expression.place(key, row, command.nowInSec(), work);
                if (place != null && (after == null || order.compare(place, after) > 0))
                    places.add(place);
            }
        }
        places.sort(order);
        return SortedEntries.of(places.iterator());
    }
}
