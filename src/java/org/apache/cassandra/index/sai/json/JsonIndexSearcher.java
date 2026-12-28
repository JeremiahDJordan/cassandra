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
import java.util.List;
import java.util.PriorityQueue;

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
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.search.NamedPartitions;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.search.UnorderedRows;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.KeyLookups;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Finds the rows of a query in the order of their tokens. The rows are read from the table as they are asked for, and tested by the
 * filter of the command, because the index can have older documents and more hits than match.
 */
final class JsonIndexSearcher implements Index.Searcher
{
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
        if (filter.kind() == Filter.Kind.NOTHING)
            return EmptyIterators.unfilteredPartition(command.metadata());

        List<DataRange> dataRanges = QueryController.dataRanges(command);
        List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>(dataRanges.size());
        for (DataRange range : dataRanges)
            ranges.add(range.keyRange());
        // most of the work can be done before the first row is found
        SearchLimit work = PageLimit.ofSteps(command).withCheck(executionController::checkForCancellation);
        JsonIndexView view = group.view(ranges);
        try
        {
            ConditionChoice conditions = new ConditionChoice(view, FilterConditions.of(filter, group.index.patternPaths(), work), command.limits().count(),
                                                             ConditionChoice.Read.IN_NO_ORDER, work);
            return new Rows(view, conditions, ranges, work, executionController);
        }
        catch (IOException e)
        {
            view.close();
            throw new UncheckedIOException(e);
        }
        catch (Throwable t)
        {
            view.close();
            throw t;
        }
    }

    private final class Rows extends UnorderedRows
    {
        private final JsonIndexView view;
        private final ConditionChoice conditions;
        private final List<AbstractBounds<PartitionPosition>> ranges;
        private final SearchLimit work;
        private Hits hits;
        private final ReadExecutionController executionController;

        private Rows(JsonIndexView view, ConditionChoice conditions, List<AbstractBounds<PartitionPosition>> ranges, SearchLimit work, ReadExecutionController executionController)
        throws IOException
        {
            super(cfs, command, executionController);
            this.view = view;
            this.conditions = conditions;
            this.ranges = ranges;
            this.work = work;
            this.hits = hitsAfter(beforeFirst());
            this.executionController = executionController;
        }

        /**
         * A later page of a partition doesn't go through the rows of the earlier ones.
         *
         * @return a place before the rows of the partition that the command selects, or {@code null} for all in the ranges
         */
        @Nullable
        private RowKey beforeFirst()
        {
            DecoratedKey key = metadata().comparator.size() == 0 || ranges.size() > 1 ? null : NamedPartitions.key(ranges.get(0));
            if (key == null)
                return null;
            Slices slices = command.clusteringIndexFilter(key).getSlices(metadata());
            ClusteringBound<?> start = slices.isEmpty() ? ClusteringBound.BOTTOM : slices.get(0).start();
            return start.isBottom() ? null : RowKey.ofBytes(key, RowKey.bytesOf(start, metadata().comparator));
        }

        private Hits hitsAfter(@Nullable RowKey key) throws IOException
        {
            return new Hits(view, FilterConditions.orAnyDocument(conditions.lookedUp()), key, false, work);
        }

        @Nullable
        @Override
        protected RowKey nextKey() throws IOException
        {
            executionController.checkForCancellation();
            RowKey key = hits.next();
            // the index doesn't know the conditions on the key
            while (key != null && !expression.mayMatch(key.partitionKey))
            {
                work.spend(SearchSteps.ROW_TESTED);
                key = hits.next();
            }
            if (key == null)
                return null;
            if (conditions.read())
            {
                // goes on with the other conditions behind the key
                hits.close();
                hits = hitsAfter(key);
            }
            work.spend(SearchSteps.ROW_READ);
            return key;
        }

        @Override
        public void close()
        {
            super.close();
            FileUtils.closeQuietly(hits, view);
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
        Hits(JsonIndexView view, List<SegmentCondition> conditions, @Nullable RowKey after, boolean isCount, SearchLimit work) throws IOException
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
                    addBeforeFirst(new DiskHit(segment, conditions));
                    segments.add(segment.reader);
                    int[] notWhole = segment.notWhole();
                    if (notWhole.length > 0)
                        add(new NotWholeHit(segment, notWhole));
                }
                for (int i = 0; i < view.shards().size(); i++)
                {
                    JsonIndexView.Shard shard = view.shards().get(i);
                    if (!view.canHaveRowsIn(shard.documents.bounds) || after != null && shard.documents.bounds.right.compareTo(after.partitionKey) < 0)
                        continue;
                    MemorySearch.Shard searched = view.searchedShard(i);
                    addBeforeFirst(new MemoryHit(shard.documents, () -> searched.rows(conditions, isCount, work).iterator()));
                    addBeforeFirst(new MemoryHit(shard.documents, () -> RowSet.of(shard.notWhole()).iterator()));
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
        RowKey next()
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
                    if (hit.advance())
                        queue.add(hit);
                    if (isSkipped)
                        continue;
                    last = key;
                    return key;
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
                segments.add(hit.segment);
                readers.add(hit.segment.reader);
            }
            KeyLookups.askForConditions(readers, ((DiskHit) first).conditions, work);
            view.askForEdges(segments, work);
            if (last != null)
                view.askForFirstRowAfter(segments, last, work);
            for (DiskHit hit : together)
                hit.open();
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
            view.askForKeys(segments, rows);
        }

        private boolean isReplacedInView(JsonIndexView.Segment segment, int row, RowKey key) throws IOException
        {
            long timestamp = segment.timestamp(row);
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
            long token;
            ByteBuffer key;
            /** Of no bytes in a table without clustering columns. */
            ByteBuffer clustering = ByteBufferUtil.EMPTY_BYTE_BUFFER;

            private RowKey rowKey()
            {
                if (!clustering.hasRemaining())
                    return RowKey.of(cfs.decorateKey(key));
                boolean isSamePartition = last != null && last.partitionKey.getKey().equals(key);
                return RowKey.ofBytes(isSamePartition ? last.partitionKey : cfs.decorateKey(key), ByteBufferUtil.getArray(clustering));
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
            private static final int MAX_ROWS_OF_FILTER = 1024;

            private final JsonIndexView.Segment segment;
            private final List<SegmentCondition> conditions;
            @Nullable
            private RowSearch search;
            private int[] rows = new int[isCount ? FIRST_ROWS_OF_FILTER : FIRST_ROWS];
            private int size;
            private int next;
            private boolean isStarted;
            private boolean isOver;

            private DiskHit(JsonIndexView.Segment segment, List<SegmentCondition> conditions)
            {
                this.segment = segment;
                this.conditions = conditions;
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
                return search != null || isOver;
            }

            private void open() throws IOException
            {
                int[] runs = runs();
                isOver = runs.length == 0;
                if (isOver)
                    return;
                search = RowSearch.open(segment.reader, segment, conditions, runs, isCount, work);
                work.spend(SearchSteps.lookedUp(search.lookups()) + JsonIndexView.stepsOfRuns(runs));
                if (view.isAsking())
                    search.askForRows(rows.length);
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
                // a page may need few
                if (size == rows.length && size < (isCount ? MAX_ROWS_OF_FILTER : MAX_ROWS))
                    rows = new int[2 * size];
                size = search.next(rows);
                next = 0;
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
                    view.askForKeys(List.of(segment), List.of(Arrays.copyOf(rows, size)));
                }
                int row = rows[next++];
                token = segment.token(row);
                key = segment.key(row);
                clustering = segment.clustering(row);
                return true;
            }

            /**
             * @return the rows in the ranges that come after the last hit, as {@link RowSearch} takes them
             */
            private int[] runs() throws IOException
            {
                int[] runs = segment.rowsIn(cfs);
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
                return isReplacedInView(segment, row, current);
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
                this.segment = segment;
                this.rows = rows;
            }

            @Override
            boolean advance() throws IOException
            {
                if (next == rows.length)
                    return false;
                int row = rows[next++];
                token = segment.token(row);
                key = segment.key(row);
                clustering = segment.clustering(row);
                return true;
            }

            @Override
            boolean isReplaced(RowKey current) throws IOException
            {
                int row = rows[next - 1];
                return isReplacedInView(segment, row, current);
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
            /**
             * {@code null} before the search. They don't count towards the budget of the filters, as a page without an order isn't refused for the rows that it has to put in
             * the order of their keys.
             */
            @Nullable
            private int[] rows;
            /** The place after those that are in order. */
            private int inOrder;
            private int next;

            private MemoryHit(MemtableDocuments.Shard shard, RowsOfShard search)
            {
                this.shard = shard;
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
                if (next == rows.length)
                    return false;
                // a page may need few
                if (next == inOrder)
                    inOrder = shard.sortNext(rows, inOrder, Math.max(FIRST_IN_ORDER, 3 * inOrder));
                DecoratedKey current = shard.key(rows[next++]);
                token = current.getToken().getLongValue();
                key = current.getKey();
                clustering = shard.clusteringBytes(rows[next - 1]);
                return true;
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

    private interface RowsOfShard
    {
        RowIterator rows() throws IOException;
    }
}
