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
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;

import javax.annotation.Nullable;

import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.DocumentSource;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowDocument;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.UnorderedSearch;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.utils.concurrent.OpOrder;

/**
 * The entries of a view of the index, which searches find in batches.
 */
abstract class BatchedEntries implements SortedEntries
{
    /** About what an entry of a row takes that was read for its place. */
    static final int BYTES_OF_A_READ_ENTRY = 256;

    final ColumnFamilyStore cfs;
    final DocumentSource documents;
    final JsonExpression expression;
    final List<AbstractBounds<PartitionPosition>> ranges;
    final Comparator<SortedPlace> order;
    final SearchLimit work;
    private final long nowInSec;
    /** The place that the next entries come after, that of the last one that was given or left out. */
    @Nullable
    SortedPlace after;

    /** The readers of the memory of the view. */
    private final OpOrder.Group reading;
    private final JsonIndexGroup group;
    final JsonIndexView view;
    final ConditionChoice conditions;
    final FilterConditions filter;

    Queue<Found> found = new ArrayDeque<>();
    /** Those of {@link #conditions} that {@link #found} knows. */
    private int changes;
    /** The rows that were read for their place, by that. Those that aren't indexed whole are among them. */
    @Nullable
    Queue<Found> notWhole;
    boolean isOver;
    /** The number of all that match, as {@link JsonMatches} takes it. */
    @Nullable
    private OptionalLong count;
    /** The rows that were read at the start because a value has expired, which can be that of their place. */
    private final Set<RowKey> expired = new HashSet<>();
    private long bytesOfExpired;

    /**
     * An entry with the document that it is of.
     */
    static final class Found extends Entry
    {
        final JsonIndexView.Source source;
        final int row;
        private final long timestamp;
        private long hash;

        @Override
        public boolean matches(RowDocument document)
        {
            return hash != 0 && timestamp == document.timestamp() && hash == SegmentSource.hash(document);
        }

        Found(SortedPlace place, JsonIndexView.Source source, int row, long timestamp)
        {
            super(place);
            this.source = source;
            this.row = row;
            this.timestamp = timestamp;
        }
    }

    /**
     * @param limit how many entries are wanted, about
     * @param read how the row of each entry is read
     */
    BatchedEntries(ColumnFamilyStore cfs, JsonIndexGroup group, JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges,
                   Comparator<SortedPlace> order, @Nullable SortedPlace after, int limit, ConditionChoice.Read read, long nowInSec, SearchLimit work)
    {
        this.cfs = cfs;
        this.group = group;
        this.documents = group.index.documents();
        this.expression = expression;
        this.ranges = ranges;
        this.order = order;
        this.after = after;
        this.nowInSec = nowInSec;
        this.work = work;
        this.isOver = expression.query().filter().kind() == Filter.Kind.NOTHING;

        reading = cfs.readOrdering.start();
        try
        {
            view = group.view(ranges, read != ConditionChoice.Read.RANKED || expression.query().filter().kind() != Filter.Kind.EVERY_DOCUMENT, work);
            work.countSSTables(view.segments().size());
        }
        catch (Throwable t)
        {
            reading.close();
            throw t;
        }
        try
        {
            filter = group.index.conditions(expression.query().filter(), view, group.index.pathOfPlace(expression.query().sort()), group.index.columnsOfPlace(expression.query().sort(), view), read, limit, nowInSec, work);
            conditions = new ConditionChoice(view, filter.conditions, limit, read, work);
        }
        catch (IOException e)
        {
            close();
            throw new UncheckedIOException(e);
        }
        catch (Throwable t)
        {
            close();
            throw t;
        }
    }

    /**
     * Entries of another order in the view of others, which close it.
     */
    BatchedEntries(BatchedEntries others, JsonExpression expression)
    {
        this.cfs = others.cfs;
        this.group = others.group;
        this.documents = others.documents;
        this.expression = expression;
        this.ranges = others.ranges;
        this.order = expression.order();
        this.nowInSec = others.nowInSec;
        this.work = others.work;
        this.isOver = others.isOver;
        this.reading = others.reading;
        this.view = others.view;
        this.filter = others.filter;
        this.conditions = others.conditions;
        this.changes = conditions.changes();
    }

    /**
     * Adds the next entries to {@link #found}, or sets {@link #isOver} if there are no more.
     */
    abstract void search() throws IOException;

    /**
     * Lets the next search begin behind {@link #after}, if there is that, with other conditions.
     */
    abstract void startAgain();

    /**
     * The searches leave out the documents that aren't indexed whole.
     *
     * @return the entries of those that match, in no order
     */
    abstract List<Found> readNotWhole() throws IOException;

    @Override
    @Nullable
    public Entry next() throws IOException
    {
        if (notWhole == null)
        {
            List<Found> all = isOver ? new ArrayList<>() : readNotWhole();
            if (!isOver)
                readExpired(all);
            if (!isOver && filter.divided() != null)
                readWithoutPlace(all);
            notWhole = new PriorityQueue<>(Math.max(1, all.size()), (left, right) -> order.compare(left.place, right.place));
            notWhole.addAll(all);
        }
        Found next;
        boolean isRead;
        while (true)
        {
            findNext();
            isRead = !notWhole.isEmpty() && (found.isEmpty() || order.compare(notWhole.peek().place, found.peek().place) < 0);
            // rows that have to be read for their place can come before
            if (readGroup(isRead ? notWhole.peek() : found.peek()))
                continue;
            // even if it has become known that this one is replaced: a newer one at the same place may not be found any more
            next = isRead ? notWhole.poll() : pass();
            if (isRead)
                after = next.place;
            if (next == null || isRead || !isPlacedByRead(next))
                break;
        }
        if (next != null && !isRead && conditions.looksUpAll() && filter.isExact() && hasExactPlace(next.place))
            next.hash = next.source.hash(next.row);
        if (next != null)
        {
            conditions.read();
            if (areTooManyInVain(0))
                lookUpAll();
        }
        return next;
    }

    /**
     * @return the next one of {@link #found}, which is given or left out
     */
    @Nullable
    final Found pass()
    {
        Found next = found.poll();
        if (next != null)
            after = next.place;
        return next;
    }

    /**
     * Those that were found with the conditions before are found again, if they still match.
     */
    private void beginAgainIfChanged()
    {
        if (changes == conditions.changes())
            return;
        changes = conditions.changes();
        found.clear();
        isOver = false;
        startAgain();
    }

    /**
     * @return whether the search has come so far that those that it finds next aren't wanted yet
     */
    boolean isPastLast()
    {
        return false;
    }

    /**
     * Searches until there is an entry in {@link #found}, or no more that is wanted.
     */
    final void findNext() throws IOException
    {
        beginAgainIfChanged();
        dropReplaced();
        while (found.isEmpty() && !isOver && !isPastLast())
        {
            // those of the entries before
            view.spendOnKeyPages(work);
            search();
            dropWithoutMatch();
            beginAgainIfChanged();
            dropReplaced();
        }
        if (found.isEmpty())
            view.spendOnKeyPages(work);
    }

    /**
     * Reads the next rows that have to be read for their place, and adds them to {@link #notWhole}, if they can come before an entry.
     *
     * @param next {@code null} if there is none
     * @return false if there are no such rows
     */
    boolean readGroup(@Nullable Found next) throws IOException
    {
        return false;
    }

    /**
     * @return whether the row of an entry was read for its place, so that the entry doesn't count
     */
    boolean isPlacedByRead(Found entry)
    {
        return expired.contains(entry.place.key);
    }

    /**
     * @return the columns whose rows are read at the start if several parts have something of them
     */
    @Nullable
    List<String> columnsReadAtStart()
    {
        return columnsOfPlace();
    }

    /**
     * @return the time at which a row has its place. A document that expires as a whole has one until the query leaves it out
     */
    final long timeOfPlace()
    {
        return documents.areMerged() ? nowInSec : 0;
    }

    /**
     * Reads the rows with an expired value of the order, whose entries are still at its place. Rows that are gone are left out.
     */
    private void readExpired(List<Found> all) throws IOException
    {
        if (!documents.areMerged() || !view.canHaveExpired(nowInSec))
            return;
        Set<String> columns = group.index.columnsOfPlace(expression.query().sort(), view);
        if (columns.isEmpty())
            return;
        // they were read for another reason
        for (Found entry : all)
            expired.add(entry.place.key);
        DividedRows divided = filter.divided();
        List<SegmentCondition> wanted = new ArrayList<>(conditions.lookedUp());
        wanted.add(SegmentCondition.hasExpired(columns, nowInSec, work));
        wanted.add(SegmentCondition.not(SegmentCondition.isGone(nowInSec, true, work)));
        if (divided != null)
        {
            wanted.add(divided.notCandidates());
            divided.forEachExpired(columns, nowInSec, (source, row) -> {
                if (filter.canMatch(source.rowKey(row)))
                    readExpired(source, row, all);
            });
        }
        int[] batch = new int[1024];
        for (JsonIndexView.Segment segment : view.segments())
        {
            int[] runs = segment.rowsIn(work);
            if (runs.length == 0)
                continue;
            try (RowSearch search = RowSearch.open(segment.reader, segment, wanted, runs, true, work))
            {
                for (int size = search.next(batch); size > 0; size = search.next(batch))
                {
                    for (int i = 0; i < size; i++)
                        readExpired(segment, batch[i], all);
                }
            }
        }
        for (int i = 0; i < view.shards().size(); i++)
        {
            JsonIndexView.Shard shard = view.shards().get(i);
            if (!view.canHaveRowsIn(shard.documents.bounds))
                continue;
            shard.documents.waitForMarks();
            RowIterator rows = view.searchedShard(i).rows(wanted, true, work).iterator();
            for (int row = rows.next(); row != RowIterator.END; row = rows.next())
            {
                if (shard.isLast(row))
                    readExpired(shard, row, all);
            }
        }
    }

    private void readExpired(JsonIndexView.Source source, int row, List<Found> all) throws IOException
    {
        RowKey key = source.rowKey(row);
        if (!expired.add(key))
            return;
        bytesOfExpired += JsonCount.BYTES_OF_A_KEY + key.partitionKey.getKey().remaining();
        work.hold(this, expired, bytesOfExpired);
        addByRead(source, row, all);
    }

    /**
     * Reads the rows whose place none of their parts has, as far as they can match.
     */
    private void readWithoutPlace(List<Found> all) throws IOException
    {
        // all with something of the columns in several parts are read
        if (columnsReadAtStart() != null && filter.isAnyLeftOut())
            lookUpAll();
        filter.divided().forEachWithoutPlace(columnsReadAtStart(), hasPlace(), (source, row) -> {
            if (filter.canMatch(source.rowKey(row)))
                addByRead(source, row, all);
        });
    }

    /**
     * @param more how many will be read in vain beside those that were
     */
    final boolean areTooManyInVain(int more)
    {
        return filter.isAnyLeftOut() && filter.keysInVain + (long) more * FilterConditions.KEYS_FOR_A_READ > filter.divided().vainBeforeLookUps();
    }

    /**
     * @return whether the conditions have changed
     */
    final boolean lookUpAll() throws IOException
    {
        int before = conditions.changes();
        if (filter.isAnyLeftOut() && filter.lookUpLeftOut())
            conditions.changed();
        // the others wait as well if more should be read first
        if (!filter.isAnyLeftOut())
            conditions.lookUpAll();
        return conditions.changes() != before;
    }

    abstract boolean hasExactPlace(SortedPlace place);

    /**
     * @return the columns with the values that give the place of a row, {@code null} if it is one value
     */
    @Nullable
    abstract List<String> columnsOfPlace();

    /**
     * @return a condition that one of the parts of each row with a place matches, or {@code null}
     */
    @Nullable
    SegmentCondition hasPlace()
    {
        return null;
    }

    /**
     * Adds a row at the place that it has as a whole, if it matches the filter.
     */
    private void addByRead(JsonIndexView.Source source, int row, List<Found> all) throws IOException
    {
        Found placed = readForPlace(source, row);
        if (placed == null)
            return;
        all.add(placed);
        work.hold(this, order, (long) BYTES_OF_A_READ_ENTRY * all.size());
    }

    /**
     * @return the entry of a row at the place that it has as a whole, {@code null} if it doesn't match the filter or comes before the search
     */
    @Nullable
    final Found readForPlace(JsonIndexView.Source source, int row) throws IOException
    {
        RowKey key = source.rowKey(row);
        if (!JsonIndexView.isIn(ranges, key.partitionKey))
            return null;
        Row current = row(read(key), key);
        // the caller tests whether it is still alive
        SortedPlace place = current == null ? null : expression.place(key, current, timeOfPlace(), work);
        if (place == null)
            filter.keysInVain += FilterConditions.KEYS_FOR_A_READ;
        return place == null || after != null && order.compare(place, after) <= 0 ? null : new Found(place, source, row, source.timestamp(row));
    }

    /**
     * Leaves out the entries of rows in parts that the conditions let through, but that no part matches.
     */
    private void dropWithoutMatch() throws IOException
    {
        if (found.isEmpty() || !filter.isAnyLeftOut())
            return;
        List<Found> all = new ArrayList<>(found.size());
        for (Found next = found.poll(); next != null; next = found.poll())
            all.add(next);
        BitSet without = filter.withoutMatch(all);
        filter.keysInVain += without.cardinality();
        found = new ArrayDeque<>();
        for (int i = without.nextClearBit(0); i < all.size(); i = without.nextClearBit(i + 1))
            found.add(all.get(i));
    }

    /**
     * Leaves out the next entries whose rows needn't be read. The last one of a batch stays, because the newer document can be at the same place, where the next search
     * doesn't look.
     */
    private void dropReplaced() throws IOException
    {
        while (found.size() > (isOver ? 0 : 1))
        {
            Found next = found.peek();
            if (!next.source.isReplaced(next.row, next.place.key, next.timestamp, work))
                return;
            found.poll();
        }
    }

    /**
     * @return the partition of the key with this row only
     */
    final ImmutableBTreePartition read(RowKey key)
    {
        ClusteringComparator comparator = cfs.metadata().comparator;
        SinglePartitionReadCommand command = comparator.size() == 0
                                             ? SinglePartitionReadCommand.fullPartitionRead(cfs.metadata(), nowInSec, key.partitionKey)
                                             : SinglePartitionReadCommand.create(cfs.metadata(), nowInSec, key.partitionKey, key.clustering(comparator));
        work.spend(SearchSteps.ROW_READ);
        return work.read(command);
    }

    @Nullable
    final Row row(ImmutableBTreePartition partition, RowKey key)
    {
        return partition.getRow(key.clustering(cfs.metadata().comparator));
    }

    @Override
    public void rejected(Entry entry, DeletionTime partitionDeletion, @Nullable Row row)
    {
        filter.keysInVain += FilterConditions.KEYS_FOR_A_READ;
        Found rejected = (Found) entry;
        RowDocument document = row == null ? null : documents.documentOf(entry.place.key.partitionKey, row);
        // otherwise it is the document of the entry, which has expired or doesn't match
        if (document != null && !document.isDeletion() && document.timestamp() == rejected.timestamp)
            return;
        try
        {
            rejected.source.rejected(rejected.row, entry.place.key, rejected.timestamp);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public UnorderedSearch matches(PartitionRangeReadCommand query, ReadExecutionController controller, PageLimit work)
    {
        return new JsonMatches(group, query, expressionOfAll(query), ranges, null, view, false, count, controller, work);
    }

    private JsonExpression expressionOfAll(PartitionRangeReadCommand query)
    {
        JsonExpression all = AbstractJsonIndex.expression(query);
        // the words of its patterns needn't be looked for again
        return expression.rankedText() == null ? all : all.withFoundWords(expression.rankedText());
    }

    @Override
    public OptionalLong countFirst(PartitionRangeReadCommand query, ReadExecutionController controller, PageLimit ofCount)
    {
        MarkedMatches marked = isOver ? null : MarkedMatches.countFirst(group, query, expressionOfAll(query), ranges, ofCount, view, filter, work);
        if (marked == null)
            return OptionalLong.empty();
        count = marked.count();
        if (marked.condition() != null)
        {
            List<SegmentCondition> ofPage = new ArrayList<>();
            ofPage.add(marked.condition());
            // a walk in order goes only over a range of the sort
            SortOrder sort = expression.query().sort();
            for (SegmentCondition condition : filter.conditions)
            {
                if (sort.isByPath() && condition.narrowsWalk(sort.path()))
                    ofPage.add(condition);
            }
            conditions.replaceAll(ofPage);
        }
        return count;
    }

    @Override
    public void close()
    {
        view.close();
        reading.close();
    }
}
