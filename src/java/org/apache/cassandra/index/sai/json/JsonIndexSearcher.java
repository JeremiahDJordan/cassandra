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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.function.Function;
import java.util.function.Predicate;

import javax.annotation.Nullable;

import org.agrona.collections.IntArrayList;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowDocument;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.search.NamedPartitions;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.search.SearchCounts;
import org.apache.cassandra.index.json.search.UnorderedRows;
import org.apache.cassandra.index.json.search.UnorderedRows.Entry;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.KeyLookups;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.PatternMatches;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.json.RowTest;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * Finds the rows of a query in the order of their tokens. The rows are read from the table as they are asked for, and tested by the
 * filter of the command, because the index can have older documents and more hits than match.
 */
final class JsonIndexSearcher implements Index.Searcher
{
    static final int MAX_ROWS_OF_FILTER = 1024;

    private final ColumnFamilyStore cfs;
    private final JsonIndexGroup group;
    private final ReadCommand command;
    private final JsonExpression expression;
    private final Filter filter;

    JsonIndexSearcher(ColumnFamilyStore cfs, JsonIndexGroup group, ReadCommand command, JsonExpression expression)
    {
        this.cfs = cfs;
        this.group = group;
        this.command = command;
        this.expression = expression;
        this.filter = expression.query().filter();
    }

    @Override
    public ReadCommand command()
    {
        return command;
    }

    @Override
    public UnfilteredPartitionIterator search(ReadExecutionController executionController)
    {
        long started = nanoTime();
        PageLimit limit = PageLimit.ofSteps(command);
        if (filter.kind() == Filter.Kind.NOTHING)
        {
            onSearchEnd(started, 0, 0, 0, limit);
            return EmptyIterators.unfilteredPartition(command.metadata());
        }

        JsonIndexView view = null;
        try
        {
            List<DataRange> dataRanges = QueryController.dataRanges(command);
            List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>(dataRanges.size());
            for (DataRange range : dataRanges)
                ranges.add(range.keyRange());
            ranges = NamedPartitions.ofFilter(expression, cfs.getPartitioner(), ranges);
            if (ranges.isEmpty())
            {
                onSearchEnd(started, 0, 0, 0, limit);
                return EmptyIterators.unfilteredPartition(command.metadata());
            }
            // most of the work can be done before the first row is found
            SearchLimit work = limit.withCheck(executionController::checkForCancellation);
            view = group.view(ranges, true, work);
            Rows rows = new Rows(view, ranges, null, filter -> filter.conditions, limit, work, executionController, started, false);
            return Transformation.apply(rows, new MatchCounter(rows));
        }
        catch (IOException e)
        {
            endFailed(started, view, limit);
            throw new UncheckedIOException(e);
        }
        catch (Throwable t)
        {
            endFailed(started, view, limit);
            throw t;
        }
    }

    /**
     * The rows for another search, which has opened the view and closes it.
     *
     * @param after the key that they come after, {@code null} for all in the ranges
     * @param lookedFor gives the conditions of a filter, or others that the same rows match
     */
    UnfilteredPartitionIterator searchIn(JsonIndexView view, List<AbstractBounds<PartitionPosition>> ranges, @Nullable RowKey after, PageLimit limit,
                                         ReadExecutionController executionController, Function<FilterConditions, List<SegmentCondition>> lookedFor) throws IOException
    {
        Rows rows = new Rows(view, ranges, after, lookedFor, limit, limit.withCheck(executionController::checkForCancellation), executionController, nanoTime(), true);
        return Transformation.apply(rows, new MatchCounter(rows));
    }

    private void endFailed(long started, @Nullable JsonIndexView view, PageLimit limit)
    {
        int sstables = view == null ? 0 : view.segments().size();
        FileUtils.closeQuietly(view);
        onSearchEnd(started, sstables, 0, 0, limit);
    }

    private void onSearchEnd(long started, int sstables, int rowsRead, int rowsFound, PageLimit limit)
    {
        boolean isTimedOut = command.creationTimeNanos() >= 0 && approxTime.isAfter(command.creationTimeNanos() + command.timeoutNanos());
        group.index.onSearchEnd(new SearchCounts(nanoTime() - started, sstables, rowsRead, rowsFound, limit.stepsOfSearch(), isTimedOut));
    }

    /**
     * The filter of the command tests each row right after this, and the expression remembers the answer.
     */
    private final class MatchCounter extends Transformation<UnfilteredRowIterator>
    {
        private final JsonExpression expression = (JsonExpression) command.indexQueryPlan().postIndexQueryFilter().customExpression;
        private final Rows rows;
        private DecoratedKey partition;

        private MatchCounter(Rows rows)
        {
            this.rows = rows;
        }

        @Override
        protected UnfilteredRowIterator applyToPartition(UnfilteredRowIterator partition)
        {
            this.partition = partition.partitionKey();
            return Transformation.apply(partition, this);
        }

        @Override
        protected Row applyToRow(Row row)
        {
            if (expression.isSatisfiedBy(partition, row, command.nowInSec(), rows.current().indexed, rows.work))
                rows.found++;
            return row;
        }
    }

    private final class Rows extends UnorderedRows
    {
        private final JsonIndexView view;
        private final FilterConditions filterConditions;
        private final ConditionChoice conditions;
        private final List<AbstractBounds<PartitionPosition>> ranges;
        private final PageLimit limit;
        /** The same with a check whether the read was cancelled. */
        private final SearchLimit work;
        private Hits hits;
        private final ReadExecutionController executionController;
        private final long started;
        /** Whether another search has the view, and counts for the metrics. */
        private final boolean isPart;
        /** Those that match. */
        private int found;
        /** Of the last hit. */
        @Nullable
        private RowKey last;
        private boolean isClosed;

        private Rows(JsonIndexView view, List<AbstractBounds<PartitionPosition>> ranges, @Nullable RowKey after,
                     Function<FilterConditions, List<SegmentCondition>> lookedFor, PageLimit limit, SearchLimit work,
                     ReadExecutionController executionController, long started, boolean isPart) throws IOException
        {
            super(cfs, command, executionController);
            this.view = view;
            filterConditions = group.index.conditions(filter, view, null, command.nowInSec(), work);
            conditions = new ConditionChoice(view, lookedFor.apply(filterConditions), command.limits().count(), ConditionChoice.Read.IN_NO_ORDER, work);
            this.ranges = ranges;
            this.limit = limit;
            this.work = work;
            this.hits = hitsAfter(after != null ? after : beforeFirst());
            this.executionController = executionController;
            this.started = started;
            this.isPart = isPart;
        }

        /**
         * A later page of a partition doesn't go through the rows of the earlier ones.
         *
         * @return a place before the rows of the partition that the command selects, or {@code null} for all in the ranges
         */
        @Nullable
        private RowKey beforeFirst()
        {
            PartitionPosition first = ranges.get(0).left;
            if (metadata().comparator.size() == 0 || !(first instanceof DecoratedKey) || !ranges.get(0).inclusiveLeft())
                return null;
            DecoratedKey key = (DecoratedKey) first;
            Slices slices = command.clusteringIndexFilter(key).getSlices(metadata());
            ClusteringBound<?> start = slices.isEmpty() ? ClusteringBound.BOTTOM : slices.get(0).start();
            return start.isBottom() ? null : RowKey.ofBytes(key, RowKey.bytesOf(start, metadata().comparator));
        }

        @Override
        @Nullable
        protected ImmutableBTreePartition readCounted(SinglePartitionReadCommand read)
        {
            return isPart ? limit.read(read) : null;
        }

        private Hits hitsAfter(@Nullable RowKey key) throws IOException
        {
            return new Hits(view, FilterConditions.orAnyDocument(conditions.lookedUp()), key, false, work, Map.of());
        }

        @Nullable
        @Override
        protected Entry nextEntry() throws IOException
        {
            executionController.checkForCancellation();
            FilterConditions checked = conditions.looksUpAll() ? filterConditions : null;
            Entry entry = hits.next(checked);
            // the index doesn't know the conditions on the key
            while (entry != null && !expression.mayMatch(entry.key.partitionKey))
                entry = hits.next(checked);
            if (entry == null)
                return null;
            last = entry.key;
            if (conditions.read())
            {
                // goes on with the other conditions behind the key
                hits.close();
                hits = hitsAfter(entry.key);
            }
            work.spend(SearchSteps.ROW_READ);
            return entry;
        }

        @Override
        public void close()
        {
            // an error can close it more than once, and the search counts once
            if (isClosed)
                return;
            isClosed = true;
            super.close();
            if (isPart)
            {
                FileUtils.closeQuietly(hits);
                return;
            }
            int sstables = view.segments().size();
            FileUtils.closeQuietly(hits, view);
            onSearchEnd(started, sstables, rowsRead(), found, limit);
        }
    }

    /**
     * The keys of the hits in all segments, each once.
     */
    final class Hits implements Closeable
    {
        private final JsonIndexView view;
        /** With more of them the segments are asked for the keys of the conditions only when it's their turn. */
        private static final int MAX_LOOKUPS_AT_ONCE = 64;

        /** Whether nobody reads the rows, who would find out for less which documents a memtable replaces. */
        private final boolean isCount;
        private final SearchLimit work;
        private final List<Hit> all = new ArrayList<>();
        private final PriorityQueue<Hit> queue = new PriorityQueue<>();
        /** The last token of the segments that had no hits. */
        private long endOfSearched = Long.MIN_VALUE;
        /** All others come after it. */
        @Nullable
        private RowKey last;

        /**
         * @param after the key that the hits come after, {@code null} for all in the ranges of the view
         */
        Hits(JsonIndexView view, List<SegmentCondition> conditions, @Nullable RowKey after, boolean isCount, SearchLimit work, Map<JsonIndexView.Segment, List<int[]>> countedRows) throws IOException
        {
            this.view = view;
            this.isCount = isCount;
            this.last = after;
            this.work = work;
            try
            {
                List<SegmentReader> segments = new ArrayList<>();
                for (JsonIndexView.Segment segment : view.segments())
                {
                    if (!segment.isInRanges() || after != null && segment.segment.lastToken() < after.partitionKey.getToken().getLongValue())
                        continue;
                    List<int[]> counted = countedRows.get(segment);
                    if (counted == null || !counted.isEmpty())
                        addBeforeFirst(new DiskHit(segment, conditions, counted));
                    if (counted == null)
                        segments.add(segment.reader);
                    int[] notWhole = segment.notWhole();
                    if (notWhole.length > 0)
                        add(new NotWholeHit(segment, notWhole));
                }
                List<SegmentCondition> tests = MemorySearch.tests(conditions);
                for (int i = 0; i < view.shards().size(); i++)
                {
                    JsonIndexView.Shard shard = view.shards().get(i);
                    if (!view.canHaveRowsIn(shard.documents.bounds) || after != null && shard.documents.bounds.right.compareTo(after.partitionKey) < 0)
                        continue;
                    MemorySearch.Shard searched = view.searchedShard(i);
                    addBeforeFirst(new MemoryHit(shard, true, () -> searched.rowsToTest(conditions, isCount, work).iterator(), tests.isEmpty() ? null : row -> searched.isLeftOut(tests, row)));
                    addBeforeFirst(new MemoryHit(shard, false, () -> RowSet.of(shard.notWhole()).iterator(), null));
                }
                // most segments don't have a rare value, and the page goes through all of them then
                if (KeyLookups.count(conditions) * segments.size() <= MAX_LOOKUPS_AT_ONCE)
                    KeyLookups.askForConditions(segments, conditions, work);
            }
            catch (Throwable t)
            {
                close();
                throw t;
            }
        }

        /**
         * @param hit of a segment that is searched when the others have got to its first row, which a page may not need
         */
        private void addBeforeFirst(Hit hit)
        {
            all.add(hit);
            queue.add(hit);
        }

        private void add(Hit hit) throws IOException
        {
            all.add(hit);
            if (hit.advance())
                queue.add(hit);
        }

        @Nullable
        Entry next(@Nullable FilterConditions filter)
        {
            try
            {
                while (!queue.isEmpty())
                {
                    Hit hit = queue.poll();
                    if (hit.isBeforeFirst())
                    {
                        if (view.isAsking())
                            findFirstHits(hit);
                        if (hit.advance())
                            queue.add(hit);
                        else
                            endOfSearched = Math.max(endOfSearched, hit.lastToken());
                        continue;
                    }
                    RowKey key = hit.rowKey();
                    // for the rows that are skipped, as only the others are read, which ends when the time is over
                    work.spend(SearchSteps.ROW_TESTED);
                    boolean isSkipped = last != null && key.compareTo(last) <= 0 || !view.isInRanges(key.partitionKey) || hit.isReplaced(key);
                    Predicate<RowDocument> indexed = !isSkipped && hit.hash != 0 && filter != null && filter.isExact(hit.source, hit.row) ? sameDocument(hit.timestamp, hit.hash) : null;
                    if (hit.advance())
                        queue.add(hit);
                    if (isSkipped)
                        continue;
                    last = key;
                    return new Entry(key, indexed);
                }
                return null;
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        /**
         * Searches all segments at once that can have a hit before those that were found so far.
         *
         * @param first the hit that is searched in any case, which was taken from the queue
         */
        private void findFirstHits(Hit first) throws IOException
        {
            if (!(first instanceof DiskHit) || ((DiskHit) first).isOpen())
                return;
            // of segments with other tokens the page may need nothing
            long end = Long.MAX_VALUE;
            boolean isAnyFound = false;
            for (Hit hit : queue)
            {
                if (!hit.isBeforeFirst())
                {
                    isAnyFound = true;
                    end = Math.min(end, hit.token);
                }
            }
            if (!isAnyFound)
                end = endOfSearched;
            List<DiskHit> together = new ArrayList<>();
            together.add((DiskHit) first);
            for (Hit hit : queue)
            {
                if (hit instanceof DiskHit && !((DiskHit) hit).isOpen() && hit.token <= end)
                    together.add((DiskHit) hit);
            }

            List<JsonIndexView.Segment> segments = new ArrayList<>(together.size());
            List<SegmentReader> readers = new ArrayList<>(together.size());
            for (DiskHit hit : together)
            {
                if (hit.counted != null)
                    continue;
                segments.add(hit.segment);
                readers.add(hit.segment.reader);
            }
            KeyLookups.askForConditions(readers, ((DiskHit) first).conditions, work);
            view.askForEdges(segments, work);
            if (last != null)
                view.askForFirstRowAfter(segments, last, work);
            for (int i = 0; i < together.size(); i++)
            {
                together.get(i).open();
                if (i > 0)
                    continue;
                List<SegmentReader> later = new ArrayList<>(queue.size());
                for (Hit hit : queue)
                {
                    if (hit instanceof DiskHit && !((DiskHit) hit).isOpen() && ((DiskHit) hit).counted == null)
                        later.add(((DiskHit) hit).segment.reader);
                }
                PatternMatches.findInOthers(((DiskHit) first).segment.reader, later, ((DiskHit) first).conditions, work);
            }
            view.start();
            segments.clear();
            List<int[]> rows = new ArrayList<>(together.size());
            for (DiskHit hit : together)
            {
                if (!hit.read())
                    continue;
                segments.add(hit.segment);
                rows.add(Arrays.copyOf(hit.rows, hit.size));
            }
            view.askForKeys(segments, rows, work);
        }

        private boolean isReplacedInView(JsonIndexView.Segment segment, int row, RowKey key, long timestamp) throws IOException
        {
            if (segment.isReplaced(row, key, timestamp, work))
                return true;
            if (!isCount)
                return false;
            work.spend(SearchSteps.LOOKUP);
            return view.isReplacedInMemtables(key, timestamp);
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(all);
        }

        /**
         * The current hit of one segment.
         */
        private abstract class Hit implements Comparable<Hit>, Closeable
        {
            final JsonIndexView.Source source;
            int row;
            long token;
            ByteBuffer key;
            long timestamp;
            /** Zero unless the index checked the whole document. */
            long hash;
            /** Of no bytes in a table without clustering columns. */
            ByteBuffer clustering = ByteBufferUtil.EMPTY_BYTE_BUFFER;

            private Hit(JsonIndexView.Source source)
            {
                this.source = source;
            }

            private RowKey rowKey()
            {
                if (!clustering.hasRemaining())
                    return RowKey.of(decoratedKey());
                boolean isSamePartition = last != null && last.partitionKey.getKey().equals(key);
                return RowKey.ofBytes(isSamePartition ? last.partitionKey : decoratedKey(), ByteBufferUtil.getArray(clustering));
            }

            DecoratedKey decoratedKey()
            {
                return cfs.decorateKey(key);
            }

            /**
             * @return whether it is at the place of its segment and wasn't advanced yet
             */
            boolean isBeforeFirst()
            {
                return false;
            }

            abstract boolean advance() throws IOException;

            /**
             * @return the token up to which there is no hit if it has none
             */
            long lastToken()
            {
                return Long.MIN_VALUE;
            }

            /**
             * @return whether another hit is in the place of this one, so that its row needn't be read
             */
            boolean isReplaced(RowKey current) throws IOException
            {
                return false;
            }

            @Override
            public int compareTo(Hit other)
            {
                if (token != other.token)
                    return Long.compare(token, other.token);
                int order = ByteBufferUtil.compareUnsigned(key, other.key);
                return order != 0 ? order : ByteBufferUtil.compareUnsigned(clustering, other.clustering);
            }

            @Override
            public void close()
            {
            }
        }

        private final class DiskHit extends Hit
        {
            private static final int FIRST_ROWS = 16;
            private static final int MAX_ROWS = 256;
            /** The keys of a filter are read to the end, unless there are too many. */
            private static final int FIRST_ROWS_OF_FILTER = 256;

            private final JsonIndexView.Segment segment;
            private final List<SegmentCondition> conditions;
            @Nullable
            private RowSearch search;
            @Nullable
            private final Iterator<int[]> counted;
            private int[] rows;
            private int size;
            private int next;
            private boolean isStarted;
            private boolean isOver;

            private DiskHit(JsonIndexView.Segment segment, List<SegmentCondition> conditions, @Nullable List<int[]> counted)
            {
                super(segment);
                this.segment = segment;
                this.conditions = conditions;
                this.counted = counted == null ? null : counted.iterator();
                rows = counted == null ? new int[isCount ? FIRST_ROWS_OF_FILTER : FIRST_ROWS] : null;
                token = segment.segment.firstToken();
                key = ByteBufferUtil.EMPTY_BYTE_BUFFER;
            }

            @Override
            boolean isBeforeFirst()
            {
                return !isStarted;
            }

            @Override
            long lastToken()
            {
                return segment.segment.lastToken();
            }

            private boolean isOpen()
            {
                return counted != null ? rows != null : search != null || isOver;
            }

            private void open() throws IOException
            {
                if (counted != null)
                    return;
                int[] runs = runs();
                isOver = runs.length == 0;
                if (isOver)
                    return;
                search = isCount ? RowSearch.open(segment.reader, segment, conditions, runs, true, work)
                                 : RowSearch.open(segment.reader, segment, conditions, runs, false, rowsForPage(), work);
                if (view.isAsking())
                    search.askForRows(rows.length);
            }

            /**
             * @return the part of the rows of the page that this segment has, as if they were spread evenly
             */
            private long rowsForPage()
            {
                long rows = 0;
                for (JsonIndexView.Segment other : view.segments())
                    rows += other.rowCount();
                return (long) ((double) command.limits().count() * segment.rowCount() / Math.max(1, rows));
            }

            /**
             * Finds the next rows.
             *
             * @return whether there are any
             */
            private boolean read() throws IOException
            {
                if (isOver)
                    return false;
                if (counted != null)
                {
                    view.spendOnKeyPages(work);
                    if (!counted.hasNext())
                        return false;
                    rows = counted.next();
                    size = rows.length;
                    next = 0;
                    return true;
                }
                // a page may need few
                if (size == rows.length && size < (isCount ? MAX_ROWS_OF_FILTER : MAX_ROWS))
                    rows = new int[2 * size];
                size = search.next(rows);
                next = 0;
                view.spendOnKeyPages(work);
                isOver = size == 0;
                return !isOver;
            }

            @Override
            boolean advance() throws IOException
            {
                isStarted = true;
                if (!isOpen())
                    open();
                if (next == size)
                {
                    if (!read())
                    {
                        close();
                        return false;
                    }
                    view.askForKeys(List.of(segment), List.of(Arrays.copyOf(rows, size)), work);
                }
                row = rows[next++];
                token = segment.token(row);
                key = segment.key(row);
                clustering = segment.clustering(row);
                timestamp = segment.timestamp(row);
                hash = !isCount && search.isTested() ? segment.hash(row) : 0;
                return true;
            }

            /**
             * @return the rows in the ranges that come after the last hit, as {@link RowSearch} takes them
             */
            private int[] runs() throws IOException
            {
                int[] runs = segment.rowsIn(cfs, work);
                int first = last == null ? 0 : segment.firstRowAfter(last);
                int from = 0;
                while (from < runs.length && Math.max(first, runs[from]) >= runs[from + 1])
                    from += 2;
                int[] left = Arrays.copyOfRange(runs, from, runs.length);
                if (left.length > 0)
                    left[0] = Math.max(first, left[0]);
                return left;
            }

            @Override
            boolean isReplaced(RowKey current) throws IOException
            {
                int row = rows[next - 1];
                return isReplacedInView(segment, row, current, timestamp);
            }

            @Override
            public void close()
            {
                FileUtils.closeQuietly(search);
                search = null;
            }
        }

        /**
         * A document of which the segment doesn't have all values, so whatever the filter is, its row has to be read.
         */
        private final class NotWholeHit extends Hit
        {
            private final JsonIndexView.Segment segment;
            private final int[] rows;
            private int next;

            private NotWholeHit(JsonIndexView.Segment segment, int[] rows)
            {
                super(segment);
                this.segment = segment;
                this.rows = rows;
            }

            @Override
            boolean advance() throws IOException
            {
                if (next == rows.length)
                    return false;
                row = rows[next++];
                token = segment.token(row);
                key = segment.key(row);
                clustering = segment.clustering(row);
                return true;
            }

            @Override
            boolean isReplaced(RowKey current) throws IOException
            {
                int row = rows[next - 1];
                return isReplacedInView(segment, row, current, segment.timestamp(row));
            }
        }

        /**
         * The rows of one shard of a memtable, which come from the search in the order of the writes.
         */
        private final class MemoryHit extends Hit
        {
            private static final int FIRST_IN_ORDER = 32;

            private final MemtableDocuments.Shard shard;
            private final RowsOfShard search;
            private final boolean isWhole;
            @Nullable
            private final RowTest leftOut;
            private DecoratedKey current;
            /**
             * {@code null} before the search. They don't count towards the budget of the filters, as a page without an order isn't refused for the rows that it has to put in
             * the order of their keys.
             */
            @Nullable
            private int[] rows;
            /** The place after those that are in order. */
            private int inOrder;
            private int next;

            /**
             * @param leftOut those of the rows that aren't hits, looked at when it's their turn, {@code null} for none
             */
            private MemoryHit(JsonIndexView.Shard source, boolean isWhole, RowsOfShard search, @Nullable RowTest leftOut)
            {
                super(source);
                this.leftOut = leftOut;
                this.shard = source.documents;
                this.isWhole = isWhole;
                this.search = search;
                token = shard.bounds.left.getToken().getLongValue();
                key = ByteBufferUtil.EMPTY_BYTE_BUFFER;
            }

            @Override
            boolean isBeforeFirst()
            {
                return rows == null;
            }

            @Override
            boolean advance() throws IOException
            {
                if (rows == null)
                    rows = inRange(search.rows());
                do
                {
                    if (next == rows.length)
                        return false;
                    // a page may need few
                    if (next == inOrder)
                        inOrder = shard.sortNext(rows, inOrder, Math.max(FIRST_IN_ORDER, 3 * inOrder));
                    row = rows[next++];
                }
                while (leftOut != null && leftOut.contains(row));
                current = shard.key(row);
                token = current.getToken().getLongValue();
                key = current.getKey();
                clustering = shard.clusteringBytes(rows[next - 1]);
                if (!isCount && isWhole)
                {
                    timestamp = shard.timestamp(rows[next - 1]);
                    hash = shard.hash(rows[next - 1]);
                }
                return true;
            }

            @Override
            DecoratedKey decoratedKey()
            {
                return current;
            }

            /**
             * By a deletion or by what a newer memtable has, as the shard knows its own rows.
             */
            @Override
            boolean isReplaced(RowKey current)
            {
                if (!isCount)
                    return false;
                work.spend(SearchSteps.LOOKUP);
                return view.isReplacedInMemtables(current, shard.timestamp(rows[next - 1]));
            }

            private int[] inRange(RowIterator found) throws IOException
            {
                IntArrayList rows = new IntArrayList();
                for (int row = found.next(); row != RowIterator.END; row = found.next())
                {
                    if (view.isInRanges(shard.key(row)) && (last == null || shard.compareTo(row, last) > 0))
                        rows.addInt(row);
                }
                return rows.toIntArray();
            }
        }
    }

    private static Predicate<RowDocument> sameDocument(long timestamp, long hash)
    {
        return document -> timestamp == document.timestamp() && hash == SegmentSource.hash(document);
    }

    private interface RowsOfShard
    {
        RowIterator rows() throws IOException;
    }
}
