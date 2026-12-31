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
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.NoSuchElementException;
import java.util.Queue;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.json.RowDocument;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.btree.BTreeSet;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The rows that an index finds for a query without an order, which are read together when that takes long. The
 * expression of the command decides afterwards which of them match.
 * <p>
 * Each partition comes once, with its rows in the order of their clusterings. In a table with clustering columns each row
 * is read by its name, and has the newest deletion that covers it as its own. The first read gives the static row
 * and the partition deletion needed to reconcile it with other replicas.
 */
public abstract class UnorderedRows extends AbstractUnfilteredPartitionIterator
{
    public static final class Entry
    {
        public final RowKey key;
        @Nullable
        public final Predicate<RowDocument> indexed;

        public Entry(RowKey key, @Nullable Predicate<RowDocument> indexed)
        {
            this.key = key;
            this.indexed = indexed;
        }
    }

    private final ColumnFamilyStore cfs;
    private final ReadCommand command;
    /** Used by the thread of the query only. */
    private final ReadExecutionController controller;
    private final Thread thread = Thread.currentThread();
    private final RowReads.Rows rows;
    /** One per read, in the order in which RowReads returns them. */
    private final Queue<Entry> entries = new ArrayDeque<>();
    private Entry current;
    private final int limit;
    private int returned;
    /** By any thread. */
    private final AtomicInteger read = new AtomicInteger();
    /** Read and not returned. */
    @Nullable
    private ImmutableBTreePartition next;
    /** Of {@link #next} in a table with clustering columns. */
    private Row nextRow;
    @Nullable
    private DecoratedKey lastPartition;

    protected UnorderedRows(ColumnFamilyStore cfs, ReadCommand command, ReadExecutionController controller)
    {
        this.cfs = cfs;
        this.command = command;
        this.controller = controller;
        this.limit = command.limits().count();
        this.rows = RowReads.instance.rows(cfs.metadata.id, this::nextRead, this::readRow, isOver(command));
    }

    /**
     * Called by the thread of the query, which spends the steps for the row here.
     *
     * @return the next entry that may match, in the order of the keys and each once, or {@code null} after the last
     * one. It can be one that the command doesn't select by its clustering
     */
    @Nullable
    protected abstract Entry nextEntry() throws IOException;

    public Entry current()
    {
        return current;
    }

    /**
     * For the other threads, as the command can't be asked by them. The query itself ends as other reads do.
     */
    private static BooleanSupplier isOver(ReadCommand command)
    {
        long createdAtNanos = command.creationTimeNanos();
        if (createdAtNanos < 0)
            return () -> false;
        long expiresAtNanos = createdAtNanos + command.timeoutNanos();
        Thread thread = Thread.currentThread();
        return () -> Thread.currentThread() != thread && approxTime.isAfter(expiresAtNanos);
    }

    @Nullable
    private SinglePartitionReadCommand nextRead() throws IOException
    {
        ClusteringComparator comparator = command.metadata().comparator;
        for (Entry entry = nextEntry(); entry != null; entry = nextEntry())
        {
            RowKey key = entry.key;
            ClusteringIndexFilter filter = command.clusteringIndexFilter(key.partitionKey);
            if (comparator.size() > 0)
            {
                Clustering<?> clustering = key.clustering(comparator);
                if (!filter.selects(clustering))
                    continue;
                filter = new ClusteringIndexNamesFilter(BTreeSet.of(comparator, clustering), false);
            }
            entries.add(entry);
            return SinglePartitionReadCommand.create(command.metadata(), command.nowInSec(), command.columnFilter(), RowFilter.none(),
                                                     DataLimits.NONE, key.partitionKey, filter);
        }
        return null;
    }

    /**
     * @return how many rows were read, also those that are gone or that nobody has asked for in the end
     */
    public int rowsRead()
    {
        return read.get();
    }

    /**
     * @return how many rows were read and given to the query, also those that are gone. The query has tested them when it asks for the next one
     */
    protected int rowsReturned()
    {
        return returned;
    }

    private ImmutableBTreePartition readRow(SinglePartitionReadCommand read)
    {
        if (Thread.currentThread() == thread)
            return read(read, controller);
        try (ReadExecutionController ofRead = read.executionController())
        {
            return read(read, ofRead);
        }
    }

    private ImmutableBTreePartition read(SinglePartitionReadCommand read, ReadExecutionController ofRead)
    {
        ImmutableBTreePartition partition = read.readMerged(cfs, ofRead);
        this.read.incrementAndGet();
        return partition;
    }

    /**
     * @return about how many rows the query still needs. Whether one that was returned has matched isn't known here, but at
     * least so many haven't as were asked for beyond the limit
     */
    private int wanted()
    {
        // the repaired data is tracked by one thread
        if (controller.isTrackingRepairedStatus())
            return 1;
        return returned < limit ? limit - returned : returned - limit + 1;
    }

    @Override
    public TableMetadata metadata()
    {
        return command.metadata();
    }

    /**
     * @return whether there is a next row, or partition in a table without clustering columns
     */
    private boolean readNext()
    {
        while (next == null)
        {
            try
            {
                next = rows.next(wanted());
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            if (next == null)
                return false;
            current = entries.remove();
            returned++;
            if (hasClusterings())
            {
                nextRow = rowOf(next, current.key.clustering(command.metadata().comparator));
                if (nextRow == null)
                    next = null;
            }
        }
        return true;
    }

    private boolean hasClusterings()
    {
        return command.metadata().comparator.size() > 0;
    }

    @Override
    public boolean hasNext()
    {
        // the partition before may have been closed before its last row
        while (readNext())
        {
            if (!next.partitionKey().equals(lastPartition))
                return true;
            next = null;
        }
        return false;
    }

    @Override
    public UnfilteredRowIterator next()
    {
        if (!hasNext())
            throw new NoSuchElementException();
        lastPartition = next.partitionKey();
        if (hasClusterings())
            return new Partition(next);
        UnfilteredRowIterator partition = next.unfilteredIterator();
        next = null;
        return partition;
    }

    /**
     * @return a deletion for a row that is gone, which counts for the query. The filter leaves it out, and the coordinator asks for it by the name of the row if another replica
     * returns the row. {@code null} if the deletion is gone, too, which can be purged after the index has given the row
     */
    @Nullable
    static Row rowOf(ImmutableBTreePartition partition, Clustering<?> clustering)
    {
        Row row = partition.getRow(clustering);
        DeletionTime deletion = partition.partitionLevelDeletion();
        return row == null && !deletion.isLive() ? BTreeRow.emptyDeletedRow(clustering, Row.Deletion.regular(deletion)) : row;
    }

    private final class Partition extends AbstractUnfilteredRowIterator
    {
        private Partition(ImmutableBTreePartition first)
        {
            super(first.metadata(), first.partitionKey(), command.columnFilter().queriedColumns().statics.isEmpty() ? DeletionTime.LIVE : first.partitionLevelDeletion(),
                  command.columnFilter().fetchedColumns(), first.staticRow(), false, first.stats());
        }

        @Override
        protected Unfiltered computeNext()
        {
            if (!readNext() || !next.partitionKey().equals(partitionKey))
                return endOfData();
            next = null;
            return nextRow;
        }
    }

    @Override
    public void close()
    {
        rows.close();
    }
}
