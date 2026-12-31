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
package org.apache.cassandra.index.sai.disk;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.lifecycle.ILifecycleTransaction;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;

/**
 * Finds the rows that a compaction writes in the sstables it reads, by their primary keys. The indexes of a new sstable
 * share it.
 */
@NotThreadSafe
public final class CompactedRows implements Closeable
{
    public static final long NOT_FOUND = -1;

    /** How many rows are passed one by one before the next one is looked up. */
    private static final int MAX_STEPS = 64;

    // Scrub and upgradesstables build the indexes from the rows, as they are run to replace what is damaged or old
    private static final Set<OperationType> OPERATIONS = EnumSet.of(OperationType.COMPACTION,
                                                                    OperationType.MAJOR_COMPACTION,
                                                                    OperationType.TOMBSTONE_COMPACTION,
                                                                    OperationType.GARBAGE_COLLECT,
                                                                    OperationType.CLEANUP,
                                                                    OperationType.RELOCATE,
                                                                    OperationType.ANTICOMPACTION);

    private final List<SSTableReader> sstables;
    private final long[] keyCounts;
    private final Cursor[] cursors;
    @Nullable
    private TableOperation operation;

    private CompactedRows(Collection<SSTableReader> sstables)
    {
        this.sstables = new ArrayList<>(sstables);
        this.keyCounts = new long[this.sstables.size()];
        this.cursors = new Cursor[this.sstables.size()];
    }

    /**
     * @return {@code null} if the indexes have to be built from the rows
     */
    @Nullable
    public static CompactedRows create(LifecycleNewTracker tracker)
    {
        if (CassandraRelevantProperties.SAI_INDEX_READS_DISABLED.getBoolean()
            || !OPERATIONS.contains(tracker.opType())
            || !(tracker instanceof ILifecycleTransaction))
            return null;

        Set<SSTableReader> originals = ((ILifecycleTransaction) tracker).originals();
        return originals.isEmpty() ? null : new CompactedRows(originals);
    }

    /**
     * @return the sstables that the compaction reads
     */
    public List<SSTableReader> sstables()
    {
        return sstables;
    }

    /**
     * @return an estimate of the number of partitions of the sstable, as writers get for what they write
     */
    public long keyCount(int sstable)
    {
        if (keyCounts[sstable] == 0)
            keyCounts[sstable] = Math.max(1, SSTableReader.getApproximateKeyCount(Collections.singleton(sstables.get(sstable))));
        return keyCounts[sstable];
    }

    /**
     * To be called before {@link #find} for the same sstable.
     *
     * @return {@code false} if another index has been opened with other row ids, as the sstable's have been rebuilt since
     */
    public boolean open(int sstable, SSTableContext context)
    {
        if (cursors[sstable] == null)
            cursors[sstable] = new Cursor(context.sharedCopy());
        return cursors[sstable].context.primaryKeyMapFactory() == context.primaryKeyMapFactory();
    }

    /**
     * @param key of a regular row, not before that of an earlier call
     * @return the id of the row in the sstable, or {@link #NOT_FOUND}
     */
    public long find(int sstable, PrimaryKey key)
    {
        return cursors[sstable].find(key);
    }

    /**
     * Ends the compaction with an exception if it was asked to stop.
     */
    public void throwIfStopRequested()
    {
        // the operation is registered after the first writer is created, and that of a split compaction by one of its parts
        if (operation == null)
        {
            // the parts of a compaction, cleanups and anticompactions have other ids than their transactions
            for (TableOperation running : CompactionManager.instance.active.getTableOperations())
            {
                TableOperation.Progress progress = running.getProgress();
                if (OPERATIONS.contains(progress.operationType()) && !Collections.disjoint(progress.sstables(), sstables))
                    operation = running;
            }
        }
        if (operation != null)
            operation.throwIfStopRequested();
    }

    @Override
    public void close()
    {
        for (int i = 0; i < cursors.length; i++)
        {
            FileUtils.closeQuietly(cursors[i]);
            cursors[i] = null;
        }
    }

    private static final class Cursor implements Closeable
    {
        private final SSTableContext context;
        private final PrimaryKeyMap keys;
        private final long count;
        private long row = -1;
        /** The key of the row, or {@code null} after the last one. */
        @Nullable
        private PrimaryKey rowKey;
        @Nullable
        private PrimaryKey lastKey;
        private boolean isFound;

        private Cursor(SSTableContext context)
        {
            this.context = context;
            try
            {
                this.keys = context.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap();
                this.count = keys.count();
            }
            catch (Throwable t)
            {
                context.close();
                throw t;
            }
        }

        private long find(PrimaryKey key)
        {
            // each index asks for the same key
            if (key != lastKey)
            {
                isFound = advanceTo(key);
                lastKey = key;
            }
            return isFound ? row : NOT_FOUND;
        }

        private boolean advanceTo(PrimaryKey key)
        {
            if (row < 0)
                jumpTo(key);
            for (int steps = 1; rowKey != null; steps++)
            {
                int cmp = rowKey.compareTo(key);
                // a static row compares as equal to all rows of its partition
                if (cmp > 0 || (cmp == 0 && rowKey.hasClustering() == key.hasClustering()))
                    return cmp == 0;
                if (steps % MAX_STEPS == 0 && cmp < 0)
                    jumpTo(key);
                else
                    moveTo(row + 1);
            }
            return false;
        }

        private void jumpTo(PrimaryKey key)
        {
            long ceiling = keys.ceiling(key);
            moveTo(ceiling < 0 ? count : ceiling);
        }

        private void moveTo(long next)
        {
            PrimaryKey nextKey = next < count ? keys.primaryKeyFromRowId(next) : null;
            row = next;
            rowKey = nextKey;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(keys, context);
        }
    }
}
