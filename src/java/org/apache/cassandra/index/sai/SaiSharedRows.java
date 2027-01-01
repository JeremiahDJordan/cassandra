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

package org.apache.cassandra.index.sai;

import java.io.Closeable;
import java.io.IOException;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterators;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.json.SharedInMemory;
import org.apache.cassandra.index.sai.json.SharedRows;
import org.apache.cassandra.index.sai.memory.CompactTextMemtableIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.KeyIterator;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Table-scoped row-overlap tracker for multi-column SAI queries sharing {@link SharedRows} and
 * {@link SharedInMemory} with the JSON index.
 * <p>
 * Tracks which {@code sstableRowId}s in each SAI-indexed SSTable also appear in another SSTable or
 * live memtable, persisted under saved caches and updated asynchronously on flush and compaction.
 */
public final class SaiSharedRows implements Closeable
{
    private static final Logger logger = LoggerFactory.getLogger(SaiSharedRows.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1L, TimeUnit.MINUTES);
    private static final int ROWS_BETWEEN_CHECKS = 1024;
    private static final long MILLIS_BETWEEN_CHECKS = 50L;
    private static final int SYNC_CHUNK_ROWS = 2048;
    private static final int LOOKUPS_BETWEEN_CHECKS = 64;
    /** After this many chunks a background memtable sync goes to the end of the queue of the comparer. */
    private static final int BACKGROUND_SYNC_CHUNKS = 4;
    private static final long BACKGROUND_SYNC_RETRY_NANOS = TimeUnit.SECONDS.toNanos(5L);
    private static final long BYTES_PER_MEMTABLE_SHARED_KEY = 256L;
    private static final long MEMTABLE_SHARED_HEAP_DIVISOR = 64L;

    /**
     * One SAI-indexed SSTable participating in {@link SharedRows}.
     * Reference-counted so {@link #context} stays open while background comparisons or memtable
     * syncs read it after the SSTable leaves the table.
     */
    public static final class SstableSegment implements SharedRows.Source<SstableSegment>
    {
        private final Descriptor descriptor;
        private final SSTableContext context;
        private final SSTableReader sstable;
        private final String buildId;
        private final String id;
        private final String key;
        private final long rawRowCount;
        private final int rowCount;
        private final long firstToken;
        private final long lastToken;
        private final boolean mayHaveCoveringDeletions;
        private final AtomicInteger refCount = new AtomicInteger(1);
        private volatile boolean removed;

        private SstableSegment(SSTableContext retainedContext)
        {
            this.context = retainedContext;
            this.sstable = retainedContext.sstable();
            this.descriptor = sstable.descriptor;
            this.buildId = retainedContext.usedPerSSTableComponents().buildId().toString();
            this.id = descriptor.id.toString();
            long count = retainedContext.primaryKeyMapFactory().count();
            this.rawRowCount = count;
            this.rowCount = count >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) count;
            this.firstToken = sstable.getFirst().getToken().getLongValue();
            this.lastToken = sstable.getLast().getToken().getLongValue();
            boolean noCovering = retainedContext.primaryKeyMapFactory().hasNoCoveringDeletions()
                                 || (!sstable.metadata().hasClustering()
                                     && !retainedContext.usedPerSSTableComponents().version().isApache()
                                     && !sstable.getSSTableMetadata().hasPartitionLevelDeletions);
            this.mayHaveCoveringDeletions = sstable.mayHaveTombstones() && !noCovering;
            long checksum = 1125899906842597L;
            checksum = 31L * checksum + sstable.getTotalRows();
            checksum = 31L * checksum + sstable.onDiskLength();
            checksum = 31L * checksum + firstToken;
            checksum = 31L * checksum + lastToken;
            checksum = 31L * checksum + (mayHaveCoveringDeletions ? 1L : 0L);
            this.key = id + ' ' + Long.toHexString(checksum) + ' ' + buildId;
        }

        @Nullable
        static SstableSegment tryCreate(SSTableContext ctx)
        {
            if (!isRowAware(ctx))
                return null;
            SSTableReader reader = ctx.sstable();
            if (!(reader.getFirst().getToken() instanceof Murmur3Partitioner.LongToken))
                return null;
            SSTableContext retained = ctx.trySharedCopy();
            if (retained == null)
                return null;
            try
            {
                return new SstableSegment(retained);
            }
            catch (Throwable t)
            {
                retained.close();
                throw t;
            }
        }

        private static boolean isRowAware(SSTableContext ctx)
        {
            return ctx.usedPerSSTableComponents().version().onDiskFormat().indexFeatureSet().isRowAware();
        }

        boolean tryRetain()
        {
            while (true)
            {
                int current = refCount.get();
                if (current <= 0)
                    return false;
                if (refCount.compareAndSet(current, current + 1))
                    return true;
            }
        }

        void release()
        {
            if (refCount.decrementAndGet() == 0)
                context.close();
        }

        void markRemovedAndRelease()
        {
            removed = true;
            release();
        }

        boolean matches(SSTableContext other)
        {
            return sstable == other.sstable() && buildId.equals(other.usedPerSSTableComponents().buildId().toString());
        }

        public SSTableReader sstable()
        {
            return sstable;
        }

        @Override
        public String key()
        {
            return key;
        }

        @Override
        public String id()
        {
            return id;
        }

        @Override
        public boolean isRemoved()
        {
            return removed;
        }

        @Override
        public int rowCount()
        {
            return rowCount;
        }

        @Override
        public long firstToken()
        {
            return firstToken;
        }

        @Override
        public long lastToken()
        {
            return lastToken;
        }

        @Override
        public boolean overlaps(SstableSegment other)
        {
            if (rowCount == 0 && other.rowCount == 0)
                return false;
            if (rowCount == 0 && !mayHaveCoveringDeletions)
                return false;
            if (other.rowCount == 0 && !other.mayHaveCoveringDeletions)
                return false;
            return firstToken <= other.lastToken
                   && other.firstToken <= lastToken
                   && sstable.getFirst().compareTo(other.sstable.getLast()) <= 0
                   && other.sstable.getFirst().compareTo(sstable.getLast()) <= 0;
        }

        @Override
        public int[] overlapRowRange(SstableSegment other) throws IOException
        {
            if (rowCount == 0 || other.rowCount == 0)
                return new int[]{ 0, 0 };
            if (!tryRetain())
                return new int[]{ 0, 0 };
            try
            {
                Ref<SSTableReader> selfRef = sstable.tryRef();
                if (selfRef == null)
                    return new int[]{ 0, 0 };
                try (PrimaryKeyMap pkm = context.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap())
                {
                    long start = pkm.ceiling(context.primaryKeyFactory().createTokenOnly(other.sstable.getFirst().getToken()));
                    if (start < 0 || start >= rowCount)
                        return new int[]{ 0, 0 };
                    long floor = pkm.floor(context.primaryKeyFactory().createTokenOnly(other.sstable.getLast().getToken()));
                    if (floor < start)
                        return new int[]{ 0, 0 };
                    long end = Math.min(rowCount, floor + 1L);
                    return new int[]{ (int) start, (int) end };
                }
                finally
                {
                    selfRef.release();
                }
            }
            finally
            {
                release();
            }
        }

        @Override
        public void compareRange(SstableSegment other,
                                 int first,
                                 int last,
                                 @Nullable SSTableReader otherSstable,
                                 SharedRows.MatchSink sink,
                                 SearchLimit work,
                                 BooleanSupplier isOver) throws IOException
        {
            if (first >= last || other.rowCount == 0)
                return;
            if (!tryRetain())
                return;
            try
            {
                if (!other.tryRetain())
                    return;
                try
                {
                    Ref<SSTableReader> selfRef = sstable.tryRef();
                    if (selfRef == null)
                        return;
                    try (PrimaryKeyMap fewPkm = context.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap();
                         PrimaryKeyMap manyPkm = other.context.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap())
                    {
                        boolean otherMayHaveCoveringDeletions = otherSstable != null && other.mayHaveCoveringDeletions;
                        for (int row = first; row < last; row++)
                        {
                            if ((row - first & ROWS_BETWEEN_CHECKS - 1) == 0)
                            {
                                work.spend(ROWS_BETWEEN_CHECKS * SearchSteps.ROW_TESTED);
                                if (isOver.getAsBoolean())
                                    return;
                            }
                            PrimaryKey pk = fewPkm.primaryKeyFromRowId(row);
                            DecoratedKey dk = pk.partitionKey();
                            if (otherSstable != null && !otherSstable.mayContainAssumingKeyIsInRange(dk))
                                continue;
                            long found = manyPkm.exactRowIdOrInvertedCeiling(pk);
                            if (found >= 0)
                            {
                                sink.add(row, (int) found);
                            }
                            else if (otherMayHaveCoveringDeletions && otherSstable.getPosition(dk, SSTableReader.Operator.EQ) >= 0L)
                            {
                                sink.addFewOnly(row);
                            }
                        }
                    }
                    finally
                    {
                        selfRef.release();
                    }
                }
                finally
                {
                    other.release();
                }
            }
            finally
            {
                release();
            }
        }

        @Override
        public boolean hasExtraComparisons(SstableSegment other)
        {
            return mayHaveCoveringDeletions && other.rowCount > 0;
        }

        @Override
        public void compareExtras(SstableSegment other,
                                  @Nullable SSTableReader otherSstable,
                                  SharedRows.MatchSink sink,
                                  SearchLimit work,
                                  BooleanSupplier isOver) throws IOException
        {
            if (!mayHaveCoveringDeletions || other.rowCount == 0)
                return;
            if (!tryRetain())
                return;
            try
            {
                if (!other.tryRetain())
                    return;
                try
                {
                    Ref<SSTableReader> selfRef = sstable.tryRef();
                    if (selfRef == null)
                        return;
                    try (KeyIterator keys = sstable.keyIterator();
                         PrimaryKeyMap manyPkm = other.context.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap())
                    {
                        long lastMarked = -1L;
                        int checked = 0;
                        while (keys.hasNext())
                        {
                            if ((checked++ & ROWS_BETWEEN_CHECKS - 1) == 0)
                            {
                                work.spend(ROWS_BETWEEN_CHECKS * SearchSteps.ROW_TESTED);
                                if (isOver.getAsBoolean())
                                    return;
                            }
                            DecoratedKey dk = keys.next();
                            if (dk.compareTo(other.sstable.getFirst()) < 0)
                                continue;
                            if (dk.compareTo(other.sstable.getLast()) > 0)
                                break;
                            if (otherSstable != null && !otherSstable.mayContainAssumingKeyIsInRange(dk))
                                continue;
                            long r = manyPkm.ceiling(other.context.primaryKeyFactory().createPartitionKeyOnly(dk));
                            while (r >= 0 && r < other.rowCount)
                            {
                                PrimaryKey manyPk = manyPkm.primaryKeyFromRowId(r);
                                if (!manyPk.partitionKey().equals(dk))
                                    break;
                                if (r > lastMarked)
                                {
                                    sink.addManyOnly((int) r);
                                    lastMarked = r;
                                }
                                r++;
                            }
                        }
                    }
                    finally
                    {
                        selfRef.release();
                    }
                }
                finally
                {
                    other.release();
                }
            }
            finally
            {
                release();
            }
        }

        @Override
        public void checkDamage()
        {
        }
    }

    /**
     * Snapshot of SSTable and memtable shared-row exclusions for one multi-column BM25 query.
     */
    public static final class QuerySnapshot implements Closeable
    {
        @Nullable
        private final SharedRows<SstableSegment>.View sstableView;
        private final Map<Descriptor, SstableSegment> segmentsByDescriptor;
        private final Map<Descriptor, List<SharedInMemory.Rows>> memtableRowExclusions;
        private final Set<PrimaryKey> memtableSharedKeys;
        private final Map<CompactTextMemtableIndex, int[]> visibleRowsByIndex;

        private QuerySnapshot(@Nullable SharedRows<SstableSegment>.View sstableView,
                              Map<Descriptor, SstableSegment> segmentsByDescriptor,
                              Map<Descriptor, List<SharedInMemory.Rows>> memtableRowExclusions,
                              Set<PrimaryKey> memtableSharedKeys,
                              Map<CompactTextMemtableIndex, int[]> visibleRowsByIndex)
        {
            this.sstableView = sstableView;
            this.segmentsByDescriptor = segmentsByDescriptor;
            this.memtableRowExclusions = memtableRowExclusions;
            this.memtableSharedKeys = memtableSharedKeys;
            this.visibleRowsByIndex = visibleRowsByIndex;
        }

        public boolean hasExclusions(SSTableReader sstable)
        {
            SstableSegment seg = segmentsByDescriptor.get(sstable.descriptor);
            if (seg != null && sstableView != null && !sstableView.isEmpty(seg))
                return true;
            List<SharedInMemory.Rows> memRows = memtableRowExclusions.get(sstable.descriptor);
            if (memRows != null)
            {
                for (int i = 0; i < memRows.size(); i++)
                {
                    if (!memRows.get(i).isEmpty())
                        return true;
                }
            }
            return false;
        }

        @Nullable
        public SharedRows.RowList openExclusions(SSTableReader sstable)
        {
            List<SharedRows.RowList> lists = null;
            SstableSegment seg = segmentsByDescriptor.get(sstable.descriptor);
            if (seg != null && sstableView != null && !sstableView.isEmpty(seg))
            {
                lists = new ArrayList<>(2);
                lists.add(sstableView.open(seg));
            }
            List<SharedInMemory.Rows> memRows = memtableRowExclusions.get(sstable.descriptor);
            if (memRows != null && !memRows.isEmpty())
            {
                boolean any = false;
                for (int i = 0; i < memRows.size(); i++)
                {
                    if (!memRows.get(i).isEmpty())
                    {
                        any = true;
                        break;
                    }
                }
                if (any)
                {
                    if (lists == null)
                        lists = new ArrayList<>(1);
                    SharedInMemory.Walk walk = new SharedInMemory.Walk(memRows);
                    lists.add(new SharedRows.RowList()
                    {
                        @Override
                        public int firstFrom(int row)
                        {
                            return walk.firstFrom(row);
                        }

                        @Override
                        public void close()
                        {
                        }
                    });
                }
            }
            if (lists == null || lists.isEmpty())
                return null;
            return lists.size() == 1 ? lists.get(0) : new SharedRows.Reader(lists);
        }

        public Set<PrimaryKey> memtableSharedKeys()
        {
            return memtableSharedKeys;
        }

        @Nullable
        public int[] visibleRows(CompactTextMemtableIndex index)
        {
            return visibleRowsByIndex.get(index);
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(sstableView);
        }
    }

    /**
     * The first {@code size} keys that were added to a map that only grows.
     */
    private static final class BoundedKeySet extends AbstractSet<PrimaryKey>
    {
        private final Map<PrimaryKey, Integer> ordinals;
        private final int size;

        private BoundedKeySet(Map<PrimaryKey, Integer> ordinals, int size)
        {
            this.ordinals = ordinals;
            this.size = size;
        }

        @Override
        public boolean contains(Object key)
        {
            Integer ordinal = ordinals.get(key);
            return ordinal != null && ordinal < size;
        }

        @Override
        public Iterator<PrimaryKey> iterator()
        {
            return Iterators.transform(Iterators.filter(ordinals.entrySet().iterator(), e -> e.getValue() < size), Map.Entry::getKey);
        }

        @Override
        public int size()
        {
            return size;
        }
    }

    /**
     * How far the rows of a memtable were looked up in one SSTable, and the rows of the SSTable that were found.
     */
    private static final class SstableProgress
    {
        /** The number of rows looked up by index and part. Replaced and never changed, so SSTables can share it. */
        private int[][] synced = new int[0][];
        private final SharedInMemory shared = new SharedInMemory();
    }

    /**
     * Incremental per-memtable overlap tracker backed by {@link SharedInMemory}.
     */
    private final class MemtableState
    {
        private final ReentrantLock lock = new ReentrantLock();
        /** Every index of the memtable that a query used, so that the background sync covers all of them. */
        private final CopyOnWriteArrayList<CompactTextMemtableIndex> indexes = new CopyOnWriteArrayList<>();
        private final Map<String, SstableProgress> progressBySstable = new HashMap<>();
        /** Null once there were too many. Snapshots keep the map they were made with. */
        @Nullable
        private Map<PrimaryKey, Integer> sharedKeys = new ConcurrentHashMap<>();
        private int sharedKeyCount;
        private int seq;
        private volatile boolean backgroundRunning;
        private volatile boolean discarded;

        private void track(List<MemtableIndex> fieldIndexes)
        {
            for (int f = 0; f < fieldIndexes.size(); f++)
            {
                MemtableIndex index = fieldIndexes.get(f);
                if (index instanceof CompactTextMemtableIndex)
                    indexes.addIfAbsent((CompactTextMemtableIndex) index);
            }
        }

        /**
         * @return the shared keys, or null if there are too many or if the sync isn't done when {@code isOver}
         */
        @Nullable
        private Set<PrimaryKey> sync(List<SstableSegment> sstables,
                                     BooleanSupplier isOver,
                                     Map<Descriptor, List<SharedInMemory.Rows>> outExclusions,
                                     Map<CompactTextMemtableIndex, int[]> outVisibleRows) throws IOException
        {
            if (!lockUnlessOver(isOver))
            {
                // A running background sync doesn't take the rows written since it began.
                triggerMemtableSync();
                return null;
            }
            try
            {
                // One visible-row watermark per index part, for both overlap detection and query scoring.
                int[][] visible = visibleRows();
                while (true)
                {
                    if (sharedKeys == null)
                        return null;
                    List<SstableSegment> pending = nextPending(sstables, visible);
                    if (pending.isEmpty())
                        break;
                    if (isOver.getAsBoolean())
                    {
                        triggerMemtableSync();
                        return null;
                    }
                    syncNextChunk(pending, visible, isOver);
                }

                for (int i = 0; i < visible.length; i++)
                    outVisibleRows.put(indexes.get(i), visible[i]);
                for (int s = 0; s < sstables.size(); s++)
                {
                    SstableSegment segment = sstables.get(s);
                    SstableProgress progress = progressBySstable.get(segment.key());
                    if (progress != null)
                        progress.shared.addTo(outExclusions.computeIfAbsent(segment.descriptor, k -> new ArrayList<>()), seq);
                }
                return new BoundedKeySet(sharedKeys, sharedKeyCount);
            }
            finally
            {
                lock.unlock();
            }
        }

        private boolean lockUnlessOver(BooleanSupplier isOver)
        {
            try
            {
                while (!lock.tryLock(backgroundRunning ? 0L : 1L, TimeUnit.MILLISECONDS))
                {
                    if (backgroundRunning || isOver.getAsBoolean())
                        return false;
                }
                return true;
            }
            catch (InterruptedException e)
            {
                throw new UncheckedInterruptedException(e);
            }
        }

        /**
         * Syncs the rows that are visible at the start, so that it ends while there are writes.
         *
         * @return the number of chunks, less than {@code maxChunks} if nothing is left
         */
        private int syncInBackground(List<SstableSegment> sstables, int maxChunks) throws IOException
        {
            int[][] visible = null;
            for (int chunks = 0; chunks < maxChunks; chunks++)
            {
                // The keys can be in native memory, which is freed after the discard once earlier reads have ended.
                try (OpOrder.Group reading = cfs.readOrdering.start())
                {
                    lock.lock();
                    try
                    {
                        if (closed || discarded || sharedKeys == null)
                            return chunks;
                        if (visible == null)
                            visible = visibleRows();
                        List<SstableSegment> pending = nextPending(sstables, visible);
                        if (pending.isEmpty())
                            return chunks;
                        backgroundRunning = true;
                        syncNextChunk(pending, visible, () -> closed || discarded);
                    }
                    finally
                    {
                        backgroundRunning = false;
                        lock.unlock();
                    }
                }
            }
            return maxChunks;
        }

        private int[][] visibleRows()
        {
            int[][] visible = new int[indexes.size()][];
            for (int i = 0; i < visible.length; i++)
            {
                CompactTextMemtableIndex index = indexes.get(i);
                visible[i] = new int[index.partCount()];
                for (int p = 0; p < visible[i].length; p++)
                    visible[i][p] = index.partVisibleRows(p);
            }
            return visible;
        }

        /**
         * @return the first SSTable that lacks visible rows, with the others that were synced equally far
         */
        private List<SstableSegment> nextPending(List<SstableSegment> sstables, int[][] visible)
        {
            List<SstableSegment> pending = new ArrayList<>();
            int[][] first = null;
            for (int s = 0; s < sstables.size(); s++)
            {
                SstableSegment segment = sstables.get(s);
                if (segment.rowCount == 0 && !segment.mayHaveCoveringDeletions)
                    continue;
                int[][] synced = synced(segment, visible);
                if (first == null && isPending(synced, visible))
                    first = synced;
                if (first != null && Arrays.deepEquals(first, synced))
                    pending.add(segment);
            }
            return pending;
        }

        private int[][] synced(SstableSegment segment, int[][] visible)
        {
            SstableProgress progress = progressBySstable.computeIfAbsent(segment.key(), k -> new SstableProgress());
            int known = progress.synced.length;
            if (known < visible.length)
            {
                int[][] synced = Arrays.copyOf(progress.synced, visible.length);
                for (int i = known; i < visible.length; i++)
                    synced[i] = new int[visible[i].length];
                progress.synced = synced;
            }
            return progress.synced;
        }

        private boolean isPending(int[][] synced, int[][] visible)
        {
            for (int i = 0; i < visible.length; i++)
            {
                for (int p = 0; p < visible[i].length; p++)
                {
                    if (synced[i][p] < visible[i][p])
                        return true;
                }
            }
            return false;
        }

        /**
         * Looks up the next rows of all indexes in SSTables that were synced equally far.
         */
        private void syncNextChunk(List<SstableSegment> pending, int[][] visible, BooleanSupplier isOver) throws IOException
        {
            int[][] synced = synced(pending.get(0), visible).clone();
            List<PrimaryKey> keys = new ArrayList<>();
            // Indexes have the rows of a write at about the same place, so an equal share of each has the most duplicates.
            int rowsPerIndex = Math.max(1, SYNC_CHUNK_ROWS / visible.length);
            for (int i = 0; i < visible.length; i++)
            {
                CompactTextMemtableIndex index = indexes.get(i);
                synced[i] = synced[i].clone();
                int left = rowsPerIndex;
                for (int p = 0; p < visible[i].length && left > 0; p++)
                {
                    int end = Math.min(visible[i][p], synced[i][p] + left);
                    for (int row = synced[i][p]; row < end; row++)
                    {
                        PrimaryKey pk = index.partIsLive(p, row, visible[i][p]) ? index.partPrimaryKeyOrNull(p, row) : null;
                        if (pk != null)
                            keys.add(pk);
                    }
                    if (end > synced[i][p])
                    {
                        left -= end - synced[i][p];
                        synced[i][p] = end;
                    }
                }
            }

            // Equal keys can have different bytes, by which the set of shared keys tells them apart.
            keys.sort(PrimaryKey.STATIC_BEFORE_ROWS);
            List<List<PrimaryKey>> distinct = new ArrayList<>();
            for (int from = 0, to; from < keys.size(); from = to)
            {
                to = from + 1;
                while (to < keys.size() && PrimaryKey.STATIC_BEFORE_ROWS.compare(keys.get(from), keys.get(to)) == 0)
                    to++;
                distinct.add(keys.subList(from, to));
            }

            for (int s = 0; s < pending.size(); s++)
            {
                SstableSegment segment = pending.get(s);
                SstableProgress progress = progressBySstable.get(segment.key());
                if (!findShared(segment, progress.shared, distinct, isOver))
                    return;
                progress.synced = synced;
            }
        }

        /**
         * @return false if it was over before the last key, or if there are too many shared keys
         */
        private boolean findShared(SstableSegment segment,
                                   SharedInMemory shared,
                                   List<List<PrimaryKey>> distinct,
                                   BooleanSupplier isOver) throws IOException
        {
            SSTableReader sstable = segment.sstable;
            PrimaryKeyMap pkm = null;
            try
            {
                for (int i = 0; i < distinct.size(); i++)
                {
                    if ((i & LOOKUPS_BETWEEN_CHECKS - 1) == 0 && isOver.getAsBoolean())
                        return false;
                    List<PrimaryKey> equalKeys = distinct.get(i);
                    PrimaryKey pk = equalKeys.get(0);
                    DecoratedKey dk = pk.partitionKey();
                    if (dk.compareTo(sstable.getFirst()) < 0)
                        continue;
                    if (dk.compareTo(sstable.getLast()) > 0)
                        break;
                    if (!sstable.mayContainAssumingKeyIsInRange(dk))
                        continue;
                    if (pkm == null && segment.rowCount > 0)
                        pkm = segment.context.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap();
                    long row = pkm == null ? -1L : pkm.exactRowIdOrInvertedCeiling(pk);
                    if (row >= 0)
                        shared.add((int) row, seq++);
                    else if (!segment.mayHaveCoveringDeletions || sstable.getPosition(dk, SSTableReader.Operator.EQ) < 0L)
                        continue;
                    for (int k = 0; k < equalKeys.size(); k++)
                    {
                        if (sharedKeys.putIfAbsent(equalKeys.get(k), sharedKeyCount) == null && ++sharedKeyCount > maxSharedMemtableKeys)
                        {
                            sharedKeys = null;
                            progressBySstable.clear();
                            return false;
                        }
                    }
                }
                return true;
            }
            finally
            {
                FileUtils.closeQuietly(pkm);
            }
        }
    }

    private final ColumnFamilyStore cfs;
    private final SSTableContextManager contextManager;
    private final SharedRows<SstableSegment> sharedRows;
    private volatile int maxSharedMemtableKeys;
    private volatile long foregroundSyncNanosForTesting = -1L;
    private final Map<Descriptor, SstableSegment> segments = new HashMap<>();
    private final Object memtableLock = new Object();
    private final Map<Memtable, MemtableState> memtableStates = new IdentityHashMap<>();
    private final Set<Memtable> discardedMemtables = Collections.newSetFromMap(new WeakHashMap<>());
    private final AtomicBoolean backgroundComparing = new AtomicBoolean(false);
    private final Object backgroundLock = new Object();
    private final AtomicLong sstableGeneration = new AtomicLong();
    private volatile long failedGeneration = -1L;
    private volatile boolean needsRecheck;
    // The next three are guarded by backgroundLock.
    private boolean memtableSyncScheduled;
    private boolean memtableSyncRequested;
    private long memtableSyncFailedUntil = nanoTime();
    /** Since when searches wait for the comparison, {@code null} if none does. Guarded by backgroundLock. */
    @Nullable
    private Long comparedSince;
    private volatile boolean closed;

    public SaiSharedRows(ColumnFamilyStore cfs, SSTableContextManager contextManager)
    {
        this.cfs = cfs;
        this.contextManager = contextManager;
        this.maxSharedMemtableKeys = deriveMaxSharedMemtableKeys(Runtime.getRuntime().maxMemory());
        File savedDir = DatabaseDescriptor.getSavedCachesLocation();
        this.sharedRows = new SharedRows<>(savedDir, cfs.metadata().id, SharedRows.SAI_GROUP_INDEX, new SaiSegments());
        try
        {
            for (SSTableContext ctx : contextManager.allContexts())
            {
                SSTableReader reader = ctx.sstable();
                if (reader.isMarkedCompacted())
                    continue;
                SstableSegment seg = SstableSegment.tryCreate(ctx);
                if (seg != null)
                    segments.put(reader.descriptor, seg);
            }
        }
        catch (Throwable t)
        {
            for (SstableSegment seg : segments.values())
                seg.markRemovedAndRelease();
            segments.clear();
            sharedRows.close();
            throw t;
        }
    }

    static int deriveMaxSharedMemtableKeys(long maxHeapBytes)
    {
        long budgetBytes = Math.max(1L << 18, maxHeapBytes / MEMTABLE_SHARED_HEAP_DIVISOR);
        long keys = budgetBytes / BYTES_PER_MEMTABLE_SHARED_KEY;
        return (int) Math.min(Integer.MAX_VALUE, Math.max(1024L, keys));
    }

    private final class SaiSegments implements SharedRows.Segments<SstableSegment>
    {
        @Override
        public Set<String> identifiers()
        {
            Set<String> live = new HashSet<>();
            for (SSTableReader sstable : cfs.getLiveSSTables())
                live.add(sstable.descriptor.id.toString());
            return live;
        }

        @Override
        public Collection<SstableSegment> open()
        {
            synchronized (SaiSharedRows.this)
            {
                return new ArrayList<>(segments.values());
            }
        }

        @Override
        @Nullable
        public Ref<SSTableReader> sstable(SstableSegment segment)
        {
            return segment.sstable.tryRef();
        }
    }

    public boolean isUsable()
    {
        return !closed
               && sharedRows.isUsable()
               && cfs.getPartitioner() instanceof Murmur3Partitioner;
    }

    public void triggerBackgroundCompareIfNeeded()
    {
        if (!isUsable())
            return;
        boolean hasMultiple;
        synchronized (this)
        {
            hasMultiple = !closed && segments.size() >= 2;
        }
        if (hasMultiple)
            triggerBackgroundCompare();
    }

    /**
     * Synchronizes tracked SSTables on flush, compaction, rebuild, or streaming and kicks off background comparison.
     */
    public void onSSTableChanged(Collection<SSTableReader> removed, Iterable<SSTableReader> added)
    {
        if (closed)
            return;
        List<SstableSegment> toRelease = new ArrayList<>();
        List<SstableSegment> toForget = new ArrayList<>();
        boolean anyAddedNewKey = false;
        boolean anyStructuralChange = false;
        synchronized (this)
        {
            if (closed)
                return;
            Map<Descriptor, SstableSegment> oldByDescriptor = new HashMap<>();
            for (SSTableReader r : removed)
            {
                SstableSegment seg = segments.remove(r.descriptor);
                if (seg != null)
                    oldByDescriptor.put(r.descriptor, seg);
            }
            for (SSTableReader a : added)
            {
                if (a.isMarkedCompacted())
                    continue;
                SSTableContext ctx = contextManager.getContext(a);
                if (ctx == null)
                    continue;
                SstableSegment existing = segments.get(a.descriptor);
                if (existing != null && existing.matches(ctx))
                    continue;
                if (existing != null)
                {
                    segments.remove(a.descriptor);
                    oldByDescriptor.put(a.descriptor, existing);
                }
                SstableSegment created = SstableSegment.tryCreate(ctx);
                if (created == null)
                    continue;
                segments.put(a.descriptor, created);
                SstableSegment old = oldByDescriptor.get(a.descriptor);
                if (old == null || !old.key().equals(created.key()))
                    anyAddedNewKey = true;
            }
            for (Map.Entry<Descriptor, SstableSegment> entry : oldByDescriptor.entrySet())
            {
                SstableSegment oldSeg = entry.getValue();
                toRelease.add(oldSeg);
                SstableSegment replacement = segments.get(entry.getKey());
                // Preserve cached SharedRows runs when a reader clone replaces the same Descriptor and key.
                if (replacement == null || !oldSeg.key().equals(replacement.key()))
                {
                    toForget.add(oldSeg);
                    anyStructuralChange = true;
                }
            }
            if (anyAddedNewKey || anyStructuralChange)
                sstableGeneration.incrementAndGet();
        }
        for (int i = 0; i < toForget.size(); i++)
            sharedRows.forget(toForget.get(i));
        for (int i = 0; i < toRelease.size(); i++)
            toRelease.get(i).markRemovedAndRelease();
        if (anyAddedNewKey && isUsable())
        {
            triggerBackgroundCompare();
            triggerMemtableSync();
        }
    }

    public void onMemtableDiscarded(Memtable memtable)
    {
        synchronized (memtableLock)
        {
            discardedMemtables.add(memtable);
            MemtableState state = memtableStates.remove(memtable);
            if (state != null)
                state.discarded = true;
        }
    }

    private List<SstableSegment> retainLiveSegments()
    {
        List<SstableSegment> retained = new ArrayList<>();
        synchronized (this)
        {
            if (closed)
                return retained;
            for (SstableSegment seg : segments.values())
            {
                if (seg.tryRetain())
                    retained.add(seg);
            }
        }
        return retained;
    }

    private static void releaseAll(List<SstableSegment> retained)
    {
        for (int i = 0; i < retained.size(); i++)
            retained.get(i).release();
    }

    private void triggerBackgroundCompare()
    {
        if (failedGeneration == sstableGeneration.get())
            return;
        synchronized (backgroundLock)
        {
            needsRecheck = true;
            if (!backgroundComparing.compareAndSet(false, true))
                return;
            comparedSince = null;
        }
        SharedRows.comparer.execute(this::runBackgroundCompare);
    }

    private void runBackgroundCompare()
    {
        try
        {
            while (!closed && needsRecheck)
            {
                needsRecheck = false;
                long gen = sstableGeneration.get();
                List<SstableSegment> active = retainLiveSegments();
                try
                {
                    if (!closed && active.size() >= 2)
                        sharedRows.compareAll(active, steps -> {});
                }
                catch (Throwable t)
                {
                    failedGeneration = gen;
                    noSpamLogger.warn("Background SAI shared-rows comparison for {}.{} failed",
                                      cfs.keyspace.getName(), cfs.name, t);
                    break;
                }
                finally
                {
                    releaseAll(active);
                }
                synchronized (backgroundLock)
                {
                    comparedSince = null;
                    backgroundLock.notifyAll();
                }
            }
        }
        finally
        {
            boolean runsAgain;
            synchronized (backgroundLock)
            {
                runsAgain = !closed && needsRecheck && failedGeneration != sstableGeneration.get();
                backgroundComparing.set(runsAgain);
                comparedSince = null;
                backgroundLock.notifyAll();
            }
            if (runsAgain)
                SharedRows.comparer.execute(this::runBackgroundCompare);
        }
    }

    /**
     * Waits for a comparison that is queued or running, see {@link SharedRows#maxWaitForComparisonNanos()}.
     *
     * @return {@code null} if the segments aren't compared after that
     */
    @Nullable
    private SharedRows<SstableSegment>.View viewWhenCompared(List<SstableSegment> active, QueryContext queryContext)
    {
        try
        {
            synchronized (backgroundLock)
            {
                while (!closed)
                {
                    queryContext.checkpoint();
                    boolean isComparing = backgroundComparing.get();
                    SharedRows<SstableSegment>.View view = sharedRows.view(active);
                    if (view != null || !isComparing || isAnyRemoved(active))
                        return view;
                    if (comparedSince == null)
                        comparedSince = nanoTime();
                    if (nanoTime() - comparedSince > SharedRows.maxWaitForComparisonNanos())
                        return null;
                    backgroundLock.wait(MILLIS_BETWEEN_CHECKS);
                }
                return null;
            }
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
    }

    private static boolean isAnyRemoved(List<SstableSegment> segments)
    {
        for (int i = 0; i < segments.size(); i++)
        {
            if (segments.get(i).isRemoved())
                return true;
        }
        return false;
    }

    /**
     * Waits until any in-flight background comparison completes.
     */
    @VisibleForTesting
    public void awaitBackgroundCompare() throws InterruptedException
    {
        triggerBackgroundCompareIfNeeded();
        synchronized (backgroundLock)
        {
            while (backgroundComparing.get() && !closed)
                backgroundLock.wait(50L);
        }
    }

    /**
     * Has the comparer look up the rows of the live memtables that queries used in the SSTables.
     */
    private void triggerMemtableSync()
    {
        synchronized (memtableLock)
        {
            if (memtableStates.isEmpty())
                return;
        }
        synchronized (backgroundLock)
        {
            memtableSyncRequested = true;
            if (closed || memtableSyncScheduled || nanoTime() - memtableSyncFailedUntil < 0L)
                return;
            memtableSyncScheduled = true;
        }
        SharedRows.comparer.execute(this::runMemtableSync);
    }

    private void runMemtableSync()
    {
        synchronized (backgroundLock)
        {
            memtableSyncRequested = false;
        }
        boolean isDone = false;
        boolean hasFailed = false;
        List<SstableSegment> active = retainLiveSegments();
        try
        {
            isDone = syncMemtables(active);
        }
        catch (Throwable t)
        {
            hasFailed = true;
            noSpamLogger.warn("Background SAI shared-rows memtable sync for {}.{} failed",
                              cfs.keyspace.getName(), cfs.name, t);
        }
        finally
        {
            releaseAll(active);
        }
        synchronized (backgroundLock)
        {
            if (hasFailed)
                memtableSyncFailedUntil = nanoTime() + BACKGROUND_SYNC_RETRY_NANOS;
            if (closed || hasFailed || isDone && !memtableSyncRequested)
            {
                memtableSyncScheduled = false;
                backgroundLock.notifyAll();
                return;
            }
        }
        SharedRows.comparer.execute(this::runMemtableSync);
    }

    /**
     * @return whether nothing is left to sync
     */
    private boolean syncMemtables(List<SstableSegment> active) throws IOException
    {
        List<MemtableState> states;
        synchronized (memtableLock)
        {
            states = new ArrayList<>(memtableStates.values());
        }
        int chunks = 0;
        for (int i = 0; i < states.size() && chunks < BACKGROUND_SYNC_CHUNKS; i++)
            chunks += states.get(i).syncInBackground(active, BACKGROUND_SYNC_CHUNKS - chunks);
        return chunks < BACKGROUND_SYNC_CHUNKS;
    }

    /**
     * Waits until any background memtable sync completes, also after {@link #close()}.
     */
    @VisibleForTesting
    void awaitBackgroundMemtableSync() throws InterruptedException
    {
        synchronized (backgroundLock)
        {
            while (memtableSyncScheduled)
                backgroundLock.wait(50L);
        }
    }

    @VisibleForTesting
    void setForegroundSyncNanosForTesting(long nanos)
    {
        foregroundSyncNanosForTesting = nanos;
    }

    @VisibleForTesting
    void setMaxSharedMemtableKeysForTesting(int maxKeys)
    {
        maxSharedMemtableKeys = maxKeys;
    }

    /**
     * How long a query syncs memtables before it leaves the rest to the background, 20 ms with the default timeout.
     */
    private long foregroundSyncNanos()
    {
        long forTesting = foregroundSyncNanosForTesting;
        if (forTesting >= 0L)
            return forTesting;
        long budget = DatabaseDescriptor.getReadRpcTimeout(TimeUnit.NANOSECONDS) / 250L;
        return Math.max(TimeUnit.MILLISECONDS.toNanos(5L), Math.min(TimeUnit.MILLISECONDS.toNanos(25L), budget));
    }

    /**
     * Acquires a consistent {@link QuerySnapshot} for the given SSTables and live memtables.
     * Waits for the comparison of SSTables that aren't compared yet. Returns {@code null} if that isn't possible, if the
     * rows of the memtables aren't looked up in time (kicking off background work), or if this can't cover the view, so
     * the caller falls back to live reconciliation.
     */
    @Nullable
    public QuerySnapshot acquireSnapshot(Collection<SSTableReader> sstables,
                                         Map<Memtable, List<MemtableIndex>> memtableIndexesByMemtable,
                                         QueryContext queryContext) throws IOException
    {
        if (!isUsable())
            return null;

        List<SstableSegment> activeSegments = new ArrayList<>(sstables.size());
        Map<Descriptor, SstableSegment> byDescriptor = new HashMap<>(sstables.size() * 2);
        boolean addedAny = false;
        try
        {
            synchronized (this)
            {
                if (closed)
                    return null;
                try
                {
                    for (SSTableReader reader : sstables)
                    {
                        SstableSegment seg = segments.get(reader.descriptor);
                        if (seg == null)
                        {
                            SSTableContext ctx = contextManager.getContext(reader);
                            if (ctx == null)
                                return null;
                            seg = SstableSegment.tryCreate(ctx);
                            if (seg == null)
                                return null;
                            segments.put(reader.descriptor, seg);
                            addedAny = true;
                        }
                        if (seg.rawRowCount >= Integer.MAX_VALUE || !seg.tryRetain())
                            return null;
                        activeSegments.add(seg);
                        byDescriptor.put(reader.descriptor, seg);
                    }
                }
                finally
                {
                    if (addedAny)
                        sstableGeneration.incrementAndGet();
                }
            }
            if (addedAny)
                triggerBackgroundCompare();

            SharedRows<SstableSegment>.View view = null;
            if (activeSegments.size() >= 2)
            {
                view = sharedRows.view(activeSegments);
                // Load saved lists from disk without comparing; if pairs are missing, compare in the background.
                if (view == null && sharedRows.areCompared(activeSegments))
                    view = sharedRows.view(activeSegments);
                if (view == null)
                {
                    triggerBackgroundCompare();
                    view = viewWhenCompared(activeSegments, queryContext);
                }
                if (view == null)
                    return null;
            }

            Map<Descriptor, List<SharedInMemory.Rows>> memExclusions = new HashMap<>();
            Map<CompactTextMemtableIndex, int[]> visibleRowsByIndex = new IdentityHashMap<>();
            Set<PrimaryKey> singleSharedKeys = null;
            Set<PrimaryKey> mergedSharedKeys = null;
            try
            {
                // All are known before the first sync, so that the background sync covers them if it runs out of time.
                List<MemtableState> states = new ArrayList<>(memtableIndexesByMemtable.size());
                for (Map.Entry<Memtable, List<MemtableIndex>> entry : memtableIndexesByMemtable.entrySet())
                {
                    Memtable memtable = entry.getKey();
                    if (memtable.isClean())
                        continue;
                    MemtableState state;
                    synchronized (memtableLock)
                    {
                        if (closed || discardedMemtables.contains(memtable))
                        {
                            FileUtils.closeQuietly(view);
                            return null;
                        }
                        state = memtableStates.computeIfAbsent(memtable, k -> new MemtableState());
                    }
                    state.track(entry.getValue());
                    states.add(state);
                }

                long syncStart = nanoTime();
                long syncBudget = foregroundSyncNanos();
                BooleanSupplier isOver = () -> {
                    queryContext.checkpoint();
                    return nanoTime() - syncStart >= syncBudget;
                };
                for (int i = 0; i < states.size(); i++)
                {
                    Set<PrimaryKey> keys = states.get(i).sync(activeSegments, isOver, memExclusions, visibleRowsByIndex);
                    if (keys == null)
                    {
                        FileUtils.closeQuietly(view);
                        return null;
                    }
                    if (!keys.isEmpty())
                    {
                        if (mergedSharedKeys != null)
                        {
                            mergedSharedKeys.addAll(keys);
                        }
                        else if (singleSharedKeys == null)
                        {
                            singleSharedKeys = keys;
                        }
                        else
                        {
                            mergedSharedKeys = new HashSet<>(singleSharedKeys.size() + keys.size());
                            mergedSharedKeys.addAll(singleSharedKeys);
                            mergedSharedKeys.addAll(keys);
                        }
                    }
                }
                Set<PrimaryKey> sharedKeysResult = mergedSharedKeys != null
                                                   ? mergedSharedKeys
                                                   : (singleSharedKeys != null ? singleSharedKeys : Collections.emptySet());
                return new QuerySnapshot(view, byDescriptor, memExclusions, sharedKeysResult, visibleRowsByIndex);
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(view);
                throw t;
            }
        }
        finally
        {
            if (!activeSegments.isEmpty())
                releaseAll(activeSegments);
        }
    }

    public void deleteFiles()
    {
        close();
        sharedRows.delete();
    }

    @Override
    public void close()
    {
        List<SstableSegment> toRelease;
        synchronized (this)
        {
            if (closed)
                return;
            closed = true;
            toRelease = new ArrayList<>(segments.values());
            segments.clear();
        }
        synchronized (memtableLock)
        {
            memtableStates.clear();
        }
        synchronized (backgroundLock)
        {
            backgroundLock.notifyAll();
        }
        sharedRows.close();
        for (int i = 0; i < toRelease.size(); i++)
            toRelease.get(i).markRemovedAndRelease();
    }
}
