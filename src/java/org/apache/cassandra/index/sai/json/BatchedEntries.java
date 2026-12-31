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
import java.util.Comparator;
import java.util.List;
import java.util.Queue;

import javax.annotation.Nullable;

import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.DocumentSource;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowDocument;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.OpOrder;

/**
 * The entries of a view of the index, which searches find in batches.
 */
abstract class BatchedEntries implements SortedEntries
{
    /** About what an entry of a row takes that was read for its place. */
    private static final int BYTES_OF_A_READ_ENTRY = 256;

    final ColumnFamilyStore cfs;
    final DocumentSource documents;
    final JsonExpression expression;
    final List<AbstractBounds<PartitionPosition>> ranges;
    final Comparator<SortedPlace> order;
    final SearchLimit work;
    /** The place that the entries come after. */
    @Nullable
    SortedPlace after;

    /** The readers of the memory of the view. */
    private final OpOrder.Group reading;
    final JsonIndexView view;
    final ConditionChoice conditions;
    final FilterConditions filter;
    /** Of the divided rows, see {@link DividedRows#readsBeforeLookUps}. */
    private long readsBeforeLookUps;
    long readsInVain;

    Queue<Found> found = new ArrayDeque<>();
    /** The documents that aren't indexed whole, by the places that their rows have. */
    @Nullable
    private Queue<Found> notWhole;
    boolean isOver;

    /**
     * An entry with the document that it is of.
     */
    static final class Found extends Entry
    {
        private final JsonIndexView.Source source;
        private final int row;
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
                   Comparator<SortedPlace> order, @Nullable SortedPlace after, int limit, ConditionChoice.Read read, SearchLimit work)
    {
        this.cfs = cfs;
        this.documents = group.index.documents();
        this.expression = expression;
        this.ranges = ranges;
        this.order = order;
        this.after = after;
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
            filter = group.index.conditions(expression.query().filter(), view, group.index.pathOfPlace(expression.query().sort()), read, work);
            conditions = new ConditionChoice(view, filter.conditions, limit, read, work);
            readsBeforeLookUps = filter.isAnyLeftOut() ? filter.divided().readsBeforeLookUps() : 0;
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
     * Adds the next entries to {@link #found}, or sets {@link #isOver} if there are no more.
     */
    abstract void search() throws IOException;

    /**
     * Lets the next search begin behind {@link #after}, with other conditions.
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
            if (!isOver && filter.divided() != null)
                readWithoutPlace(all);
            all.sort((left, right) -> order.compare(left.place, right.place));
            notWhole = new ArrayDeque<>(all);
        }
        dropReplaced();
        while (found.isEmpty() && !isOver)
        {
            // those of the entries before
            view.spendOnKeyPages(work);
            search();
            dropReplaced();
        }
        if (found.isEmpty())
            view.spendOnKeyPages(work);
        if (!notWhole.isEmpty() && (found.isEmpty() || order.compare(notWhole.peek().place, found.peek().place) < 0))
            return notWhole.poll();
        // even if it has become known that this one is replaced: a newer one at the same place may not be found any more
        Found next = found.poll();
        if (next != null && conditions.looksUpAll() && filter.isExact() && hasExactPlace(next.place))
            next.hash = next.source.hash(next.row);
        if (next != null && (conditions.read() | (areTooManyInVain() && lookUpAll())))
        {
            found.clear();
            isOver = false;
            after = next.place;
            startAgain();
        }
        return next;
    }

    /**
     * If more rows would be read than it costs to find out which of them match, that is done before.
     */
    private void readWithoutPlace(List<Found> all) throws IOException
    {
        DividedRows.RowConsumer read = (source, row) -> addByRead(source, row, all);
        if (filter.isAnyLeftOut())
        {
            if (filter.divided().forEachWithoutPlace(columnsOfPlace(), hasPlace(), readsBeforeLookUps, read))
                return;
            lookUpAll();
        }
        filter.divided().forEachWithoutPlace(columnsOfPlace(), hasPlace(), DividedRows.NO_LIMIT, read);
    }

    final boolean areTooManyInVain()
    {
        return filter.isAnyLeftOut() && readsInVain > readsBeforeLookUps;
    }

    /**
     * @return whether the conditions have changed
     */
    final boolean lookUpAll() throws IOException
    {
        boolean isChanged = conditions.lookUpAll();
        return isChanged | (filter.isAnyLeftOut() && filter.lookUpLeftOut());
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
        RowKey key = source.rowKey(row);
        if (!JsonIndexView.isIn(ranges, key.partitionKey))
            return;
        work.readRows(1);
        Row current = row(read(key), key);
        // the caller tests whether it is still alive
        SortedPlace place = current == null ? null : expression.place(key, current, 0, work);
        if (place != null && (after == null || order.compare(place, after) > 0))
        {
            all.add(new Found(place, source, row, source.timestamp(row)));
            work.hold(this, order, (long) BYTES_OF_A_READ_ENTRY * all.size());
        }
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
                                             ? SinglePartitionReadCommand.fullPartitionRead(cfs.metadata(), FBUtilities.nowInSeconds(), key.partitionKey)
                                             : SinglePartitionReadCommand.create(cfs.metadata(), FBUtilities.nowInSeconds(), key.partitionKey, key.clustering(comparator));
        try (ReadExecutionController controller = command.executionController();
             UnfilteredRowIterator partition = command.queryMemtableAndDisk(cfs, controller))
        {
            return ImmutableBTreePartition.create(partition);
        }
    }

    @Nullable
    final Row row(ImmutableBTreePartition partition, RowKey key)
    {
        return partition.getRow(key.clustering(cfs.metadata().comparator));
    }

    @Override
    public void rejected(Entry entry, DeletionTime partitionDeletion, @Nullable Row row)
    {
        readsInVain++;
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
    public void close()
    {
        view.close();
        reading.close();
    }
}
