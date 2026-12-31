/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.io.sstable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;

/**
 * Observer for events in the lifecycle of writing out an sstable -- for compaction as well as for flush!
 */
public interface SSTableFlushObserver
{
    /**
     * Called before writing any data to the sstable.
     */
    void begin();

    /**
     * Called when a new partition in being written to the sstable,
     * but before any cells are processed (see {@link #nextUnfilteredCluster(Unfiltered)}).
     *
     * @param key                the key being appended to SSTable.
     * @param keyPosition        the position of the key in the SSTable data file
     * @param keyPositionForSASI SSTable format specific key position for storage attached indexes, it can be
     *                           in data file or in some index file. It is the same position as returned by
     *                           {@link KeyReader#keyPositionForSecondaryIndex()} for the same format, and the same
     *                           position as expected by {@link IKeyFetcher#apply(long)} when created for SASI.
     */
    void startPartition(DecoratedKey key, long keyPosition, long keyPositionForSASI);

    /**
     * Called after {@link #startPartition(DecoratedKey, long, long)} and before any rows when the partition
     * has a non-live partition-level deletion.
     *
     * @param deletionTime the partition-level deletion time
     */
    default void partitionLevelDeletion(DeletionTime deletionTime) {}

    /**
     * Called when the partition has a range tombstone for writers that do not pass range tombstone markers to
     * {@link #nextUnfilteredCluster(Unfiltered)}.
     */
    default void rangeTombstone() {}

    /**
     * Called when a static row is being written to the sstable. If static columns are present in the table, it is called
     * after {@link #startPartition(DecoratedKey, long, long)} and before any calls to {@link #nextUnfilteredCluster(Unfiltered)}.
     *
     * @param staticRow static row appended to the sstable, can be empty, may not be {@code null}
     */
    void staticRow(Row staticRow);

    /**
     * Called after an unfiltered is written to the sstable.
     *
     * Will be preceded by a call to {@link #startPartition(DecoratedKey, long, long)},
     * and the unfiltered should be assumed to belong to that partition.
     *
     * @param unfiltered the unfiltered being written to the SSTable
     */
    void nextUnfilteredCluster(Unfiltered unfiltered);

    /**
     * Whether this observer requires the data file position of each partition passed to
     * {@link #startPartition(DecoratedKey, long, long)}.
     */
    default boolean requiresDataFilePosition()
    {
        return true;
    }

    /**
     * Whether this observer can be given only the primary keys of the rows written, through
     * {@link #addPrimaryKey(DecoratedKey, Clustering)}, instead of the rows themselves.
     */
    default boolean acceptsPrimaryKeyOnlyNotifications()
    {
        return false;
    }

    /**
     * Called instead of {@link #staticRow(Row)} and {@link #nextUnfilteredCluster(Unfiltered)} for each row written,
     * static row first, when {@link #acceptsPrimaryKeyOnlyNotifications()} is true.
     *
     * @param key        the key of the current partition, as given to {@link #startPartition(DecoratedKey, long, long)}
     * @param clustering the clustering of the row
     */
    default void addPrimaryKey(DecoratedKey key, Clustering<?> clustering)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Whether this observer can receive the pre-encoded OSS50 clustering byte path directly through
     * {@link #addPrimaryKey(DecoratedKey, byte[], int, int)} when {@link #acceptsPrimaryKeyOnlyNotifications()} is true.
     */
    default boolean acceptsEncodedClusteringPath()
    {
        return false;
    }

    /**
     * Called instead of {@link #addPrimaryKey(DecoratedKey, Clustering)} when both
     * {@link #acceptsPrimaryKeyOnlyNotifications()} and {@link #acceptsEncodedClusteringPath()} are true.
     * The byte array may be reused by the caller after this method returns.
     */
    default void addPrimaryKey(DecoratedKey key, byte[] clusteringPath, int offset, int length)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Called with the row and its pre-encoded OSS50 clustering byte path when available.
     * The byte array may be reused by the caller after this method returns.
     */
    default void nextRow(Row row, byte[] clusteringPath, int offset, int length)
    {
        if (row.isStatic() && !row.isEmpty())
            staticRow(row);
        else
            nextUnfilteredCluster(row);
    }

    /**
     * Called when all data is written to the file and it's ready to be finished up.
     */
    void complete(SSTable ssTable);

    /**
     * Called when current sstable writer is switched during sharded compaction to free any in-memory resources associated
     * with the sstable without waiting for full transaction to complete
     */
    default void onSSTableWriterSwitched() {}

    /**
     * Clean up resources on error. There should be no side effects if called multiple times.
     */
    @SuppressWarnings("unused")
    default void abort(Throwable accumulator) {}
}