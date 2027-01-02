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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.base.Throwables;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.monitoring.Monitorable;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.UnorderedSearch;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.CountedRows;
import org.apache.cassandra.service.reads.RowReads;
import org.apache.cassandra.service.reads.sorted.PlacedRows;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.Closeable;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * A replica's part of a sorted query: walks the entries of its index and judges each by its own row.
 */
public final class JsonSortedSearcher implements Index.Searcher
{
    private final AbstractJsonIndex index;
    private final SortedReadCommand command;
    private final JsonOrder order;
    private final PageLimit work;

    public JsonSortedSearcher(AbstractJsonIndex index, SortedReadCommand command)
    {
        this.index = index;
        this.command = command;
        this.order = (JsonOrder) command.order();
        this.work = limit().stoppedBy(command::isStopped);
    }

    private PageLimit limit()
    {
        long expiresAtNanos = command.creationTimeNanos() < 0 ? Long.MAX_VALUE : command.creationTimeNanos() + command.timeoutNanos();
        RankedText ranked = order.expression.rankedText();
        if (ranked != null && ranked.best() != null)
            return PageLimit.ofOtherWords(expiresAtNanos, 0, order.slots() * JsonOrder.LISTS_OF_A_PLACE);
        if (ranked != null && (order.fewRows != NarrowSearch.NOT_FEW || ranked.isOfAllStartedWords()))
            return PageLimit.ofStartedWords(expiresAtNanos, 0, order.slots() * JsonOrder.LISTS_OF_A_PLACE);
        return new PageLimit(expiresAtNanos, 0);
    }

    @Override
    public ReadCommand command()
    {
        return command;
    }

    @Override
    public Supplier<Monitorable.ExecutionInfo> monitorableExecutionInfo()
    {
        return CassandraRelevantProperties.MONITORING_EXECUTION_INFO_ENABLED.getBoolean() ? () -> MonitoredSearch.executionInfo("hits", true, work)
                                                                                          : () -> Monitorable.ExecutionInfo.EMPTY;
    }

    @Override
    public UnfilteredPartitionIterator search(ReadExecutionController executionController)
    {
        return order.expression.query().sort() == null ? new RowsWithoutOrder(executionController) : new Rows(executionController);
    }

    /**
     * @return the limit for all rows of the answer and of its total, however many they are
     */
    private PageLimit ofAllRows()
    {
        return PageLimit.ofAllRows(work.expiresAtNanos).stoppedBy(command::isStopped);
    }

    private PageLimit ofLists()
    {
        return PageLimit.ofCount(work.expiresAtNanos, 0).stoppedBy(command::isStopped);
    }

    private List<AbstractBounds<PartitionPosition>> ranges()
    {
        List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>();
        for (DataRange range : command.ranges())
        {
            if (command.replicatedRanges() == null)
                ranges.add(range.keyRange());
            else
                ranges.addAll(command.replicatedRanges().within(range.keyRange()));
        }
        return ranges;
    }

    /**
     * @return those of the ranges that can have rows of the filter
     */
    private List<AbstractBounds<PartitionPosition>> searched(List<AbstractBounds<PartitionPosition>> ranges)
    {
        return NamedPartitions.ofFilter(order.expression, command.metadata().partitioner, ranges);
    }

    private RuntimeException failure(Throwable t)
    {
        if (t instanceof IOException)
            throw new FSReadError("Failed to read index " + index.getIndexMetadata().name, t);
        Throwables.throwIfUnchecked(t);
        return new RuntimeException(t);
    }

    /**
     * @return the command that reads the row of a key as the hits have it
     */
    static SinglePartitionReadCommand readByKey(ReadCommand command, RowKey key)
    {
        // the digest of the row doesn't depend on others
        SinglePartitionReadCommand read = SinglePartitionReadCommand.create(command.metadata(), command.nowInSec(), key.partitionKey, command.columnFilter(),
                                                                            key.filter(command.metadata().comparator));
        if (command.isTrackingWarnings())
            read.trackWarnings();
        return read;
    }

    private final class Rows extends AbstractUnfilteredPartitionIterator implements PlacedRows
    {
        private final long started = nanoTime();
        private final Set<RowKey> hitKeys = new HashSet<>();
        private final CountedRows counted = work.countIn(new CountedRows(command, () -> work.countRowsRead(1)));
        @Nullable
        private final SortedEntries entries;
        @Nullable
        private final EntryRows rows;
        private boolean hasNext;
        private boolean isEnd;
        private boolean isClosed;
        private SortedPlace place;
        private ImmutableBTreePartition partition;
        private Row row;
        private final MovedRows moved = new MovedRows(order.expression.order(), command.after());
        /** Whether the entry of {@link #rows} comes after a row that was given before it. */
        private boolean isWaiting;
        private final ReadExecutionController controller;
        /** The number of all matches, if that was counted before the first row. */
        private OptionalLong countedFirst = OptionalLong.empty();

        private Rows(ReadExecutionController controller)
        {
            this.controller = controller;
            SortedEntries opened = null;
            try
            {
                counted.begin();
                opened = entries();
                entries = opened;
                if (command.wantsTotal())
                    countedFirst = countFirst();
                rows = new EntryRows(command, order.expression, opened, hitKeys, work);
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(opened);
                end();
                throw failure(t);
            }
        }

        private OptionalLong countFirst()
        {
            // each partition that is named has a number of its own
            if (new FoundRows.Counter(command).counts.length > 1)
                return OptionalLong.empty();
            PageLimit ofLists = ofLists();
            ofLists.countIn(counted);
            return entries.countFirst(FoundRows.query(index, command), controller, ofLists);
        }

        private SortedEntries entries() throws IOException
        {
            List<AbstractBounds<PartitionPosition>> ranges = ranges();
            NarrowSearch narrow = new NarrowSearch(index, command, order.expression, work);
            List<AbstractBounds<PartitionPosition>> searched = searched(ranges);
            if (searched.isEmpty())
                return SortedEntries.of(Collections.emptyIterator());
            boolean isFiltered = order.fewRows != NarrowSearch.NOT_FEW;
            int fewRows = isFiltered ? order.fewRows : narrow.fewRowsOfPartitions(ranges);
            if (fewRows != NarrowSearch.NOT_FEW)
                return narrow.entries(fewRows, searched, command.after(), command.rowLimit(), isFiltered);
            return index.sortedEntries(order.expression, searched, command.after(), command.rowLimit(), command.nowInSec(), work);
        }

        @Override
        public TableMetadata metadata()
        {
            return command.metadata();
        }

        @Override
        public boolean hasNext()
        {
            if (!hasNext && !isEnd)
            {
                try
                {
                    hasNext = advance();
                }
                catch (IOException e)
                {
                    throw failure(e);
                }
                isEnd = !hasNext;
            }
            return hasNext;
        }

        private boolean advance() throws IOException
        {
            while (true)
            {
                int wanted = command.rowLimit() - hitKeys.size();
                boolean hasEntry = isWaiting || rows.next(wanted);
                isWaiting = false;
                MovedRows.Moved before = moved.takeUpTo(hasEntry ? rows.entry.place : null);
                if (before != null)
                {
                    isWaiting = hasEntry;
                    return give(before.place, before.partition, before.row);
                }
                if (!hasEntry)
                    return false;
                SortedEntries.Entry entry = rows.entry;
                // it can have been asked for before the hit was known
                if (hitKeys.contains(entry.place.key))
                    continue;
                // what was read last counts
                moved.remove(entry.place.key);
                // A narrow filter charges the words of each row even when the lists find it first.
                if (rows.matches(order.fewRows == NarrowSearch.NOT_FEW))
                    return give(entry.place, rows.partition, rows.row);
                entries.rejected(entry, rows.partition.partitionLevelDeletion(), rows.row);
                if (rows.row != null && rows.place != null)
                    moved.add(rows.place, rows.partition, rows.row, wanted);
            }
        }

        private boolean give(SortedPlace place, ImmutableBTreePartition partition, Row row)
        {
            this.place = place;
            this.partition = partition;
            this.row = row;
            hitKeys.add(place.key);
            return true;
        }

        @Override
        public UnfilteredRowIterator next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            hasNext = false;
            return command.withRow(partition.unfilteredIterator(), row);
        }

        @Override
        public SortedPlace place()
        {
            return place;
        }

        @Override
        public long rowsLeftOut()
        {
            return work.rowsRead() - hitKeys.size();
        }

        @Override
        public long[] totals()
        {
            if (countedFirst.isPresent())
                return new long[]{ countedFirst.getAsLong() };
            // the hits can lack rows that match, with other words than the best ones or where a value has expired
            List<AbstractBounds<PartitionPosition>> searched = searched(ranges());
            if (searched.isEmpty())
                return new FoundRows.Counter(command).counts;

            PageLimit all = ofAllRows();
            PageLimit ofLists = ofLists();
            all.countIn(counted);
            ofLists.countIn(counted);
            PartitionRangeReadCommand query = FoundRows.query(index, command);
            UnorderedSearch search = entries.matches(query, controller, all);
            if (search == null)
                search = index.unorderedSearch(query, searched, null, controller, all);
            try (FoundRows found = new FoundRows(command, query, search, all, ofLists))
            {
                return found.totals();
            }
            catch (IOException e)
            {
                throw failure(e);
            }
        }

        @Override
        public void close()
        {
            if (isClosed)
                return;
            isClosed = true;
            Tracing.trace("Found {} hits, rejected {} entries", hitKeys.size(), rowsLeftOut());
            try
            {
                FileUtils.close(rows, entries);
            }
            catch (IOException e)
            {
                throw failure(e);
            }
            finally
            {
                end();
            }
        }

        private void end()
        {
            try
            {
                counted.close();
            }
            finally
            {
                work.countRowsFound(hitKeys.size());
                // the limit ends the search, and this is for the log
                command.isAborted();
                index.onSearchEnd(work.counts(started));
            }
        }
    }

    /**
     * Rows that were read at another place than that of their entry. If they were written after the search began, the index doesn't find them there.
     */
    private static final class MovedRows
    {
        private static final class Moved
        {
            private final SortedPlace place;
            private final ImmutableBTreePartition partition;
            private final Row row;

            private Moved(SortedPlace place, ImmutableBTreePartition partition, Row row)
            {
                this.place = place;
                this.partition = partition;
                this.row = row;
            }
        }

        private final Comparator<SortedPlace> order;
        /** Of the last row of the page before. */
        @Nullable
        private final SortedPlace after;
        private final TreeMap<SortedPlace, Moved> byPlace;
        private final Map<RowKey, SortedPlace> places = new HashMap<>();

        private MovedRows(Comparator<SortedPlace> order, @Nullable SortedPlace after)
        {
            this.order = order;
            this.after = after;
            this.byPlace = new TreeMap<>(order);
        }

        /**
         * @param wanted how many rows are missing, so that later ones aren't needed
         */
        private void add(SortedPlace place, ImmutableBTreePartition partition, Row row, int wanted)
        {
            if (after != null && order.compare(place, after) <= 0)
                return;
            byPlace.put(place, new Moved(place, partition, row));
            places.put(place.key, place);
            while (byPlace.size() > wanted)
                places.remove(byPlace.pollLastEntry().getKey().key);
        }

        private void remove(RowKey key)
        {
            SortedPlace place = places.isEmpty() ? null : places.remove(key);
            if (place != null)
                byPlace.remove(place);
        }

        /**
         * @param next {@code null} for all
         * @return the first row that comes no later than the next entry
         */
        @Nullable
        private Moved takeUpTo(@Nullable SortedPlace next)
        {
            if (byPlace.isEmpty() || next != null && order.compare(byPlace.firstKey(), next) > 0)
                return null;
            Moved first = byPlace.pollFirstEntry().getValue();
            places.remove(first.place.key);
            return first;
        }
    }

    /**
     * The rows of a query without an order, whose place is their key.
     */
    private final class RowsWithoutOrder extends AbstractUnfilteredPartitionIterator implements PlacedRows
    {
        private final long started = nanoTime();
        private final PageLimit all = ofAllRows();
        private final CountedRows counted = all.countIn(new CountedRows(command, () -> all.countRowsRead(1)));
        /** {@code null} if the filter names no key in the ranges. */
        @Nullable
        private final FoundRows found;
        private SortedPlace place;
        private int given;
        private boolean hasNext;
        private boolean isEnd;
        private boolean isClosed;

        private RowsWithoutOrder(ReadExecutionController controller)
        {
            try
            {
                counted.begin();
                List<AbstractBounds<PartitionPosition>> searched = searched(ranges());
                if (searched.isEmpty())
                {
                    found = null;
                    return;
                }
                PartitionRangeReadCommand query = FoundRows.query(index, command);
                RowKey after = command.after() == null ? null : command.after().key;
                PageLimit ofLists = command.wantsTotal() ? ofLists() : null;
                if (ofLists != null)
                    ofLists.countIn(counted);
                found = new FoundRows(command, query, index.unorderedSearch(query, searched, after, controller, all), all, ofLists);
            }
            catch (Throwable t)
            {
                end();
                throw failure(t);
            }
        }

        @Override
        public TableMetadata metadata()
        {
            return command.metadata();
        }

        @Override
        public boolean hasNext()
        {
            if (!hasNext && !isEnd)
            {
                try
                {
                    hasNext = found != null && found.next();
                }
                catch (IOException e)
                {
                    throw failure(e);
                }
                isEnd = !hasNext;
            }
            return hasNext;
        }

        @Override
        public UnfilteredRowIterator next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            hasNext = false;
            given++;
            place = new SortedPlace(ByteArrayUtil.EMPTY_BYTE_ARRAY, RowKey.of(found.partition.partitionKey(), found.row.clustering(), metadata().comparator));
            return command.withRow(found.partition, found.row);
        }

        @Override
        public SortedPlace place()
        {
            return place;
        }

        @Override
        public long rowsLeftOut()
        {
            return all.rowsRead() - given;
        }

        @Override
        public long[] totals()
        {
            if (found == null)
                return new FoundRows.Counter(command).counts;
            try
            {
                return isEnd ? found.given() : found.totals();
            }
            catch (IOException e)
            {
                throw failure(e);
            }
        }

        @Override
        public void close()
        {
            if (isClosed)
                return;
            isClosed = true;
            try
            {
                if (found != null)
                    found.close();
            }
            finally
            {
                end();
            }
        }

        private void end()
        {
            try
            {
                counted.close();
            }
            finally
            {
                all.countRowsFound(given);
                command.isAborted();
                index.onSearchEnd(all.counts(started));
            }
        }
    }

    /**
     * The entries of a search with their rows, which are read together when that takes long. Entries of one row that follow
     * each other have one read.
     */
    private static final class EntryRows implements RowReads.Source, Closeable
    {
        private static final class Asked
        {
            private final SortedEntries.Entry entry;
            private final SinglePartitionReadCommand read;

            private Asked(SortedEntries.Entry entry, @Nullable SinglePartitionReadCommand read)
            {
                this.entry = entry;
                this.read = read;
            }
        }

        private final ReadCommand command;
        private final JsonExpression expression;
        private final SortedEntries entries;
        private final Set<RowKey> hitKeys;
        private final PageLimit work;
        private final RowReads.Rows rows;
        private final Queue<Asked> asked = new ArrayDeque<>();
        /** Of the last entry that was asked for. */
        @Nullable
        private RowKey lastKey;
        /** Of the next entry with a read, when there are others before it. */
        @Nullable
        private ImmutableBTreePartition nextPartition;
        private SortedEntries.Entry entry;
        private ImmutableBTreePartition partition;
        private SinglePartitionReadCommand read;
        private Row row;
        private boolean evaluated;
        private SortedPlace place;
        private int steps;

        private boolean matches(boolean usePlace)
        {
            if (row == null)
                return false;
            if (evaluated)
                work.spendOnRows(steps);
            else
            {
                if (usePlace && expression.matches(entry, row, command.nowInSec()))
                    return true;
                steps = 0;
                place = expression.place(entry.place.key, row, command.nowInSec(), count -> steps = count);
                evaluated = true;
                work.spendOnRows(steps);
            }
            return entry.place.equals(place);
        }

        /**
         * @param hitKeys of the rows that the search has already. Their entries are left out if that is known in time
         */
        private EntryRows(ReadCommand command, JsonExpression expression, SortedEntries entries, Set<RowKey> hitKeys, PageLimit work)
        {
            this.command = command;
            this.expression = expression;
            this.entries = entries;
            this.hitKeys = hitKeys;
            this.work = work;
            this.rows = RowReads.instance.rows(command.metadata().id, this, work::read, work::isOver);
        }

        @Override
        public SinglePartitionReadCommand next() throws IOException
        {
            SortedEntries.Entry next;
            while ((next = entries.next()) != null)
            {
                RowKey key = next.place.key;
                if (hitKeys.contains(key))
                    continue;
                // the index doesn't know the conditions on the key
                if (!expression.mayMatch(key.partitionKey))
                {
                    work.spendOnRows(SearchSteps.ROW_TESTED);
                    continue;
                }
                SinglePartitionReadCommand read = key.equals(lastKey) ? null : readByKey(command, key);
                work.spendOnRows(read == null ? SearchSteps.ROW_TESTED : SearchSteps.ROW_READ);
                lastKey = key;
                asked.add(new Asked(next, read));
                if (read != null)
                    return read;
            }
            return null;
        }

        /**
         * @param wanted how many hits are missing
         * @return whether there is another entry
         */
        private boolean next(int wanted) throws IOException
        {
            if (nextPartition == null && (asked.isEmpty() || asked.peek().read != null))
                nextPartition = rows.next(wanted);
            Asked next = asked.poll();
            if (next == null)
                return false;
            entry = next.entry;
            if (next.read != null)
            {
                partition = nextPartition;
                nextPartition = null;
                read = next.read;
                row = partition.getRow(entry.place.key.clustering(command.metadata().comparator));
                evaluated = false;
            }
            return true;
        }

        @Override
        public void close()
        {
            rows.close();
        }
    }
}
