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
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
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
import org.apache.cassandra.utils.concurrent.Ref;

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
    private static final int SYNC_CHUNK_ROWS = 2048;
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
            long checksum = 1125899906842597L;
            checksum = 31L * checksum + sstable.getTotalRows();
            checksum = 31L * checksum + sstable.onDiskLength();
            checksum = 31L * checksum + firstToken;
            checksum = 31L * checksum + lastToken;
            checksum = 31L * checksum + (sstable.mayHaveTombstones() ? 1L : 0L);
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
            if (rowCount == 0 && !sstable.mayHaveTombstones())
                return false;
            if (other.rowCount == 0 && !other.sstable.mayHaveTombstones())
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
                        boolean otherHasTombstones = otherSstable != null && otherSstable.mayHaveTombstones();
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
                            else if (otherHasTombstones && otherSstable.getPosition(dk, SSTableReader.Operator.EQ) >= 0L)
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
            return sstable.mayHaveTombstones() && other.rowCount > 0;
        }

        @Override
        public void compareExtras(SstableSegment other,
                                  @Nullable SSTableReader otherSstable,
                                  SharedRows.MatchSink sink,
                                  SearchLimit work,
                                  BooleanSupplier isOver) throws IOException
        {
            if (!sstable.mayHaveTombstones() || other.rowCount == 0)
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
     * Incremental per-memtable overlap tracker backed by {@link SharedInMemory}.
     */
    private static final class MemtableState
    {
        private final Map<CompactTextMemtableIndex, Map<String, int[]>> comparedRowByIndexAndSstable = new IdentityHashMap<>();
        private final Map<String, SharedInMemory> sstableShared = new HashMap<>();
        private final Set<PrimaryKey> sharedKeys = new HashSet<>();
        private Set<PrimaryKey> sharedKeysSnapshot = Collections.emptySet();
        private boolean snapshotDirty;
        private int seq;
        private boolean overflowed;

        @Nullable
        synchronized Set<PrimaryKey> sync(List<MemtableIndex> fieldIndexes,
                                          List<SstableSegment> sstables,
                                          int maxSharedKeys,
                                          QueryContext queryContext,
                                          Map<Descriptor, List<SharedInMemory.Rows>> outExclusions,
                                          Map<CompactTextMemtableIndex, int[]> outVisibleRows) throws IOException
        {
            if (overflowed)
                return null;

            // Capture one visible-row watermark per index part for both overlap detection and query scoring.
            for (int f = 0; f < fieldIndexes.size(); f++)
            {
                MemtableIndex idx = fieldIndexes.get(f);
                if (!(idx instanceof CompactTextMemtableIndex))
                    continue;
                CompactTextMemtableIndex compact = (CompactTextMemtableIndex) idx;
                if (outVisibleRows.containsKey(compact))
                    continue;
                int partCount = compact.partCount();
                int[] visible = new int[partCount];
                for (int p = 0; p < partCount; p++)
                    visible[p] = compact.partVisibleRows(p);
                outVisibleRows.put(compact, visible);
            }

            if (sstables.isEmpty())
                return sharedKeysSnapshot;

            for (int f = 0; f < fieldIndexes.size(); f++)
            {
                MemtableIndex idx = fieldIndexes.get(f);
                if (!(idx instanceof CompactTextMemtableIndex))
                    continue;
                CompactTextMemtableIndex compact = (CompactTextMemtableIndex) idx;
                int[] visible = outVisibleRows.get(compact);
                int partCount = visible.length;
                Map<String, int[]> bySstable = comparedRowByIndexAndSstable.computeIfAbsent(compact, k -> new HashMap<>());

                for (int s = 0; s < sstables.size(); s++)
                {
                    SstableSegment seg = sstables.get(s);
                    if (seg.rowCount == 0 && !seg.sstable.mayHaveTombstones())
                        continue;
                    int[] compared = bySstable.computeIfAbsent(seg.key(), k -> new int[partCount]);
                    boolean segHasTombstones = seg.sstable.mayHaveTombstones();
                    for (int p = 0; p < partCount; p++)
                    {
                        int vis = visible[p];
                        int pos = compared[p];
                        while (pos < vis)
                        {
                            int chunkEnd = Math.min(vis, pos + SYNC_CHUNK_ROWS);
                            List<PrimaryKey> candidates = null;
                            for (int r = pos; r < chunkEnd; r++)
                            {
                                queryContext.checkpointPeriodically(r);
                                if (!compact.partIsLive(p, r, vis))
                                    continue;
                                PrimaryKey pk = compact.partPrimaryKeyOrNull(p, r);
                                if (pk == null)
                                    continue;
                                DecoratedKey dk = pk.partitionKey();
                                if (dk.compareTo(seg.sstable.getFirst()) >= 0
                                    && dk.compareTo(seg.sstable.getLast()) <= 0
                                    && seg.sstable.mayContainAssumingKeyIsInRange(dk))
                                {
                                    if (candidates == null)
                                        candidates = new ArrayList<>();
                                    candidates.add(pk);
                                }
                            }

                            if (candidates != null && !candidates.isEmpty())
                            {
                                // PrimaryKeyMap is forward-only, so sort and open one per chunk.
                                Collections.sort(candidates);
                                SharedInMemory inMem = sstableShared.computeIfAbsent(seg.key(), k -> new SharedInMemory());
                                PrimaryKeyMap pkm = seg.rowCount > 0
                                                    ? seg.context.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap()
                                                    : null;
                                try
                                {
                                    PrimaryKey prev = null;
                                    for (int i = 0; i < candidates.size(); i++)
                                    {
                                        PrimaryKey pk = candidates.get(i);
                                        if (prev != null && prev.equals(pk))
                                            continue;
                                        prev = pk;
                                        queryContext.checkpointPeriodically(i);
                                        long rowInSeg = pkm != null ? pkm.exactRowIdOrInvertedCeiling(pk) : -1L;
                                        if (rowInSeg >= 0)
                                        {
                                            inMem.add((int) rowInSeg, seq++);
                                            if (sharedKeys.add(pk))
                                                snapshotDirty = true;
                                        }
                                        else if (segHasTombstones && seg.sstable.getPosition(pk.partitionKey(), SSTableReader.Operator.EQ) >= 0L)
                                        {
                                            if (sharedKeys.add(pk))
                                                snapshotDirty = true;
                                        }
                                        if (sharedKeys.size() > maxSharedKeys)
                                        {
                                            overflowed = true;
                                            sharedKeys.clear();
                                            sharedKeysSnapshot = Collections.emptySet();
                                            snapshotDirty = false;
                                            sstableShared.clear();
                                            comparedRowByIndexAndSstable.clear();
                                            return null;
                                        }
                                    }
                                }
                                finally
                                {
                                    FileUtils.closeQuietly(pkm);
                                }
                            }
                            // Commit progress per chunk so an aborted query does not re-scan prior chunks.
                            compared[p] = chunkEnd;
                            pos = chunkEnd;
                        }
                    }
                }
            }

            if (snapshotDirty)
            {
                sharedKeysSnapshot = Collections.unmodifiableSet(new HashSet<>(sharedKeys));
                snapshotDirty = false;
            }

            int endSeq = seq;
            for (int s = 0; s < sstables.size(); s++)
            {
                SstableSegment seg = sstables.get(s);
                SharedInMemory inMem = sstableShared.get(seg.key());
                if (inMem != null)
                {
                    List<SharedInMemory.Rows> list = outExclusions.computeIfAbsent(seg.descriptor, k -> new ArrayList<>());
                    inMem.addTo(list, endSeq);
                }
            }
            return sharedKeysSnapshot;
        }
    }

    private final ColumnFamilyStore cfs;
    private final SSTableContextManager contextManager;
    private final SharedRows<SstableSegment> sharedRows;
    private final int maxSharedMemtableKeys;
    private final Map<Descriptor, SstableSegment> segments = new HashMap<>();
    private final Object memtableLock = new Object();
    private final Map<Memtable, MemtableState> memtableStates = new IdentityHashMap<>();
    private final Set<Memtable> discardedMemtables = Collections.newSetFromMap(new WeakHashMap<>());
    private final AtomicBoolean backgroundComparing = new AtomicBoolean(false);
    private final Object backgroundLock = new Object();
    private final AtomicLong sstableGeneration = new AtomicLong();
    private volatile long failedGeneration = -1L;
    private volatile boolean needsRecheck;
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
            triggerBackgroundCompare();
    }

    public void onMemtableDiscarded(Memtable memtable)
    {
        synchronized (memtableLock)
        {
            discardedMemtables.add(memtable);
            memtableStates.remove(memtable);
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
        needsRecheck = true;
        if (!backgroundComparing.compareAndSet(false, true))
            return;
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
            }
        }
        finally
        {
            synchronized (backgroundLock)
            {
                backgroundComparing.set(false);
                backgroundLock.notifyAll();
            }
            if (!closed && needsRecheck && failedGeneration != sstableGeneration.get()
                && backgroundComparing.compareAndSet(false, true))
            {
                SharedRows.comparer.execute(this::runBackgroundCompare);
            }
        }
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
     * Acquires a consistent {@link QuerySnapshot} for the given SSTables and live memtables.
     * Returns {@code null} if shared-row tracking is not ready yet (kicking off background comparison)
     * or cannot cover this view so the caller falls back to live reconciliation without blocking.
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
                if (view == null)
                {
                    // Load saved lists from disk without comparing; if pairs are missing, compare in the background.
                    if (!sharedRows.areCompared(activeSegments))
                    {
                        triggerBackgroundCompare();
                        return null;
                    }
                    view = sharedRows.view(activeSegments);
                    if (view == null)
                    {
                        triggerBackgroundCompare();
                        return null;
                    }
                }
            }

            Map<Descriptor, List<SharedInMemory.Rows>> memExclusions = new HashMap<>();
            Map<CompactTextMemtableIndex, int[]> visibleRowsByIndex = new IdentityHashMap<>();
            Set<PrimaryKey> singleSharedKeys = null;
            Set<PrimaryKey> mergedSharedKeys = null;
            try
            {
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
                    Set<PrimaryKey> keys = state.sync(entry.getValue(),
                                                      activeSegments,
                                                      maxSharedMemtableKeys,
                                                      queryContext,
                                                      memExclusions,
                                                      visibleRowsByIndex);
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
