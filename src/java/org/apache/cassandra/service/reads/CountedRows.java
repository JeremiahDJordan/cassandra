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

package org.apache.cassandra.service.reads;

import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.SingletonUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Closeable;

/**
 * Reads the rows of a request from the table, one by one and from any thread. Together they are one local read, with the steps that {@link ReadCommand#executeLocally} has in the
 * same order. Each row counts when its read ends, whether or not it is there, matches or is used at all, and one that is read twice counts twice.
 */
public final class CountedRows implements Closeable
{
    private final ReadCommand command;
    /** Called for each row that is read. */
    private final Runnable onRead;
    private final ColumnFamilyStore cfs;
    /** The partitions whose static row has been counted, as the read of each row has it again. */
    private final Set<DecoratedKey> partitionsWithStaticRow = new HashSet<>();
    @Nullable
    private UnfilteredPartitionIterator counted;
    /** For all other threads that read for the request, so that it is counted once. */
    @Nullable
    private RejectException failure;
    /** They tell the coordinator which limit it was, and a thread only has those of its own reads. */
    private Map<ParamType, Object> paramsOfFailure;
    private boolean isClosed;

    // of the read that is being counted
    private SinglePartitionReadCommand read;
    private ReadExecutionController controller;
    private ImmutableBTreePartition merged;
    private boolean isTaken = true;
    private boolean hasNewStaticRow;
    private ImmutableBTreePartition purged;

    /**
     * @param command for which the rows are read
     */
    public CountedRows(ReadCommand command, Runnable onRead)
    {
        this.command = command;
        this.onRead = onRead;
        this.cfs = Keyspace.openAndGetStore(command.metadata());
    }

    /**
     * To be called for a request that is a read of the table even if it reads no row. Others are one from their first row on.
     */
    public synchronized CountedRows begin()
    {
        if (counted == null)
            counted = command.countAsRead(new Merged(), Purged::new);
        return this;
    }

    /**
     * @param read of one row
     * @return its partition without purgeable tombstones
     */
    public ImmutableBTreePartition read(SinglePartitionReadCommand read)
    {
        try (ReadExecutionController controller = read.executionController())
        {
            return count(read, controller, read.readMerged(cfs, controller));
        }
    }

    private synchronized ImmutableBTreePartition count(SinglePartitionReadCommand read, ReadExecutionController controller, ImmutableBTreePartition merged)
    {
        this.read = read;
        this.controller = controller;
        this.merged = merged;
        this.hasNewStaticRow = !merged.staticRow().isEmpty() && partitionsWithStaticRow.add(merged.partitionKey());
        // the request has ended while another thread read a row for it
        if (isClosed)
        {
            purge();
            return purged;
        }
        if (failure != null)
        {
            MessageParams.addAll(paramsOfFailure);
            throw failure;
        }
        begin();
        isTaken = false;
        onRead.run();
        try (UnfilteredRowIterator rows = counted.next())
        {
            while (rows.hasNext())
                rows.next();
        }
        catch (RejectException e)
        {
            failure = e;
            paramsOfFailure = MessageParams.copy();
            throw e;
        }
        return purged;
    }

    /**
     * @return a deletion for a row that is gone, which counts for the query. The filter leaves it out, and the coordinator asks for it by the name of the row if another replica
     * returns the row. {@code null} if the deletion is gone, too, which can be purged after the index has given the row
     */
    @Nullable
    public static Row rowOf(ImmutableBTreePartition partition, Clustering<?> clustering)
    {
        Row row = partition.getRow(clustering);
        DeletionTime deletion = partition.partitionLevelDeletion();
        return row == null && !deletion.isLive() ? BTreeRow.emptyDeletedRow(clustering, Row.Deletion.regular(deletion)) : row;
    }

    /**
     * What expires after the time of the command is still there, whenever it is read.
     */
    private void purge()
    {
        UnfilteredPartitionIterator partitions = new SingletonUnfilteredPartitionIterator(merged.unfilteredIterator());
        try (UnfilteredRowIterator partition = UnfilteredPartitionIterators.getOnlyElement(command.withoutPurgeableTombstones(partitions, cfs, controller), read))
        {
            purged = ImmutableBTreePartition.create(partition);
        }
    }

    /**
     * @return the rows with the static row of the partition, if that hasn't been counted yet
     */
    private UnfilteredRowIterator counted(ImmutableBTreePartition partition, Iterator<? extends Unfiltered> rows)
    {
        return new AbstractUnfilteredRowIterator(partition.metadata(), partition.partitionKey(), partition.partitionLevelDeletion(), partition.columns(),
                                                 hasNewStaticRow ? partition.staticRow() : Rows.EMPTY_STATIC_ROW, false, partition.stats())
        {
            @Override
            protected Unfiltered computeNext()
            {
                return rows.hasNext() ? rows.next() : endOfData();
            }
        };
    }

    @Override
    public synchronized void close()
    {
        isClosed = true;
        if (counted != null)
            counted.close();
    }

    private final class Merged extends AbstractUnfilteredPartitionIterator
    {
        @Override
        public TableMetadata metadata()
        {
            return command.metadata();
        }

        @Override
        public boolean hasNext()
        {
            return !isTaken;
        }

        @Override
        public UnfilteredRowIterator next()
        {
            isTaken = true;
            return counted(merged, merged.unfilteredIterator());
        }
    }

    /**
     * Goes through each partition for the steps before, and gives its row without purgeable tombstones on to be counted. One that a deletion of a range or of the partition covers is
     * one tombstone, and the markers of a range around a row are none, as the read of each row in the range has them again.
     */
    private final class Purged extends AbstractUnfilteredPartitionIterator
    {
        private final UnfilteredPartitionIterator partitions;

        private Purged(UnfilteredPartitionIterator partitions)
        {
            this.partitions = partitions;
        }

        @Override
        public TableMetadata metadata()
        {
            return command.metadata();
        }

        @Override
        public boolean hasNext()
        {
            return partitions.hasNext();
        }

        @Override
        public UnfilteredRowIterator next()
        {
            try (UnfilteredRowIterator partition = partitions.next())
            {
                while (partition.hasNext())
                    partition.next();
            }
            purge();
            Clustering<?> clustering = metadata().comparator.size() == 0 ? Clustering.EMPTY
                                                                         : ((ClusteringIndexNamesFilter) read.clusteringIndexFilter()).requestedRows().first();
            Row row = rowOf(purged, clustering);
            return counted(purged, row == null ? Collections.emptyIterator() : Collections.singletonList(row).iterator());
        }

        @Override
        public void close()
        {
            partitions.close();
        }
    }
}
