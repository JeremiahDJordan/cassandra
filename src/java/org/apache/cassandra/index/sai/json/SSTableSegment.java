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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextSegment;
import org.apache.cassandra.index.json.text.TextSource;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.json.ConditionEstimate;
import org.apache.cassandra.index.sai.disk.json.KeySource;
import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.cassandra.index.sai.disk.json.RowKeysReader;
import org.apache.cassandra.index.sai.disk.json.RowNumbers;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentFiles;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.SparseFixedBitSet;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The open segment of an sstable, with a count of its users, and what is known of the rows whose documents were replaced.
 */
final class SSTableSegment implements SharedRows.Source<SSTableSegment>, UpdatedRowsCache.Kept
{
    private static final Logger logger = LoggerFactory.getLogger(SSTableSegment.class);

    /** How many rows are compared in the time of a look for a key that a filter of the sstable refuses. */
    static final int COMPARED_PER_REFUSED_KEY = 4;
    /** And of one that reads a page of keys. */
    static final int COMPARED_PER_FOUND_KEY = 64;
    /** A replaced row is worth comparing more, since all later searches at the same place would meet it again. */
    static final int COMPARED_PER_REPLACED_ROW = 1 << 15;
    /** To find out what a comparison costs takes about as long. */
    private static final int COMPARED_FOR_COST = 4 * COMPARED_PER_FOUND_KEY;
    /** How much a row costs more to compare when it is searched for and not the next one. */
    private static final int SEARCH_COST = 16;
    static final int ROWS_BETWEEN_CHECKS = 1 << 12;
    static final SparseFixedBitSet NO_ROWS = new SparseFixedBitSet(1);
    private static final int MAX_KNOWN_PARTITIONS = 1024;

    final Descriptor descriptor;
    final SegmentFiles files;
    final SegmentReader segment;
    final RowKeysReader keys;
    /** For the columns that searches have asked about, see {@link #rowsWithValue}. */
    private final Map<String, Double> rowsWithValue = new ConcurrentHashMap<>();
    /** {@code null} until a search has asked, see {@link #hasRowsWithDeletion}. */
    @Nullable
    private volatile Boolean hasRowsWithDeletion;
    /** As {@link SegmentReader#notWhole}. */
    final int[] notWhole;
    /** Of these rows. */
    final SortKeys sortKeys = new SortKeys();
    final SavedDeadRows saved;
    private final BiConsumer<SSTableSegment, CorruptSSTableException> onDamage;
    private final long firstToken;
    private final long lastToken;
    private final AtomicInteger references = new AtomicInteger(1);
    /** -1 as long as it isn't known. */
    private volatile long diskSize = -1;
    /** The sstables that were being compacted when the documents of this one came, or {@code null} as long as that isn't known. */
    @Nullable
    private volatile Set<Descriptor> compactedAtArrival;

    /** Made when it is asked for. */
    @Nullable
    private String key;

    volatile boolean isRemoved;
    /** Called when the last user has released it. */
    private final AtomicReference<Runnable> onClosed = new AtomicReference<>();
    private final AtomicBoolean isDamageKnown = new AtomicBoolean();
    /** By the sstable that has the newer document or deletion. */
    private final Map<Descriptor, SparseFixedBitSet> replacedBySSTable = new ConcurrentHashMap<>();
    /** Incremented when a comparison result is stored in {@link #replacedBySSTable}. */
    private final AtomicInteger comparisons = new AtomicInteger();
    /** What several others replace, all in one, for the last ones that a search has asked for. */
    private volatile CombinedRows combined;
    /** See {@link #deletions}. */
    @Nullable
    private volatile BitSet deletions;
    private volatile long deletionsUsedAt;
    final Map<Memtable, DeadRows> replacedByMemtable = new ConcurrentHashMap<>();
    /** The first row and the one after the last of partitions that were deleted later, both 0 for one that has few or none. */
    private final Map<DecoratedKey, int[]> deletedPartitions = new ConcurrentHashMap<>();
    /** By sstables that may have newer documents, until they are compared. */
    private final Map<Descriptor, Pair> pairs = new ConcurrentHashMap<>();
    private final Map<Descriptor, VersionPairs> versions = new ConcurrentHashMap<>();

    /**
     * @param column as a path
     * @return how many rows have a value there, about, or -1 if one has a deletion there
     */
    double rowsWithValue(String column, SearchLimit work) throws IOException
    {
        Double known = rowsWithValue.get(column);
        if (known != null)
            return known;
        work.spend(SearchSteps.lookedUp(2));
        boolean hasDeletion = ConditionEstimate.of(segment, SegmentCondition.hasDeletionOnlyIn(column)).share > 0;
        double rows = hasDeletion ? -1 : ConditionEstimate.of(segment, SegmentCondition.exists(column)).share * segment.documents();
        rowsWithValue.put(column, rows);
        return rows;
    }

    /**
     * @return whether a row has a document and the deletion of all that older parts have
     */
    boolean hasRowsWithDeletion(SearchLimit work) throws IOException
    {
        Boolean known = hasRowsWithDeletion;
        if (known == null)
        {
            work.spend(SearchSteps.lookedUp(1));
            hasRowsWithDeletion = known = ConditionEstimate.of(segment, SegmentCondition.hasDeletionOnlyIn("")).share > 0;
        }
        return known;
    }

    @Nullable
    int[] rowsOfDeleted(DecoratedKey key)
    {
        return deletedPartitions.get(key);
    }

    void setRowsOfDeleted(DecoratedKey key, int first, int end)
    {
        // those of memtables that are gone
        if (deletedPartitions.size() >= MAX_KNOWN_PARTITIONS)
            deletedPartitions.clear();
        deletedPartitions.put(key, new int[]{ first, end });
    }

    /**
     * What searches know of two segments that weren't compared.
     */
    static final class Pair
    {
        /** About how many rows are read for a comparison, or -1 as long as nobody asked. */
        private volatile long cost = -1;
        private long rowsWithin;
        private long othersWithin;
        /** How many rows could have been compared in the time of the look-ups. */
        private final AtomicLong spent = new AtomicLong();
        private final AtomicBoolean isCompared = new AtomicBoolean();

        long cost()
        {
            return cost;
        }

        /**
         * @return whether no other thread compares them just now
         */
        boolean startComparison()
        {
            return isCompared.compareAndSet(false, true);
        }

        /**
         * If it was stopped, the next one starts after as many look-ups as this one.
         */
        void endComparison()
        {
            spent.set(0);
            isCompared.set(false);
        }
    }

    /**
     * @param onDamage called once, when a user of the segment has found out that it isn't as it was written
     * @throws CorruptSSTableException if the segment can't be used and has to be built again
     */
    SSTableSegment(Descriptor descriptor, SegmentFiles files, SavedDeadRows saved, BiConsumer<SSTableSegment, CorruptSSTableException> onDamage) throws IOException
    {
        this.descriptor = descriptor;
        this.files = files;
        this.saved = saved;
        this.onDamage = onDamage;
        segment = new SegmentReader(files);
        try
        {
            notWhole = segment.notWhole();
            keys = new RowKeysReader(segment);
        }
        catch (Throwable t)
        {
            segment.close();
            throw t;
        }
        firstToken = keys.isEmpty() ? Long.MAX_VALUE : keys.firstToken();
        lastToken = keys.isEmpty() ? Long.MIN_VALUE : keys.lastToken();
    }

    /**
     * @return the size of the files. None of them changes, so their lengths are asked for once
     */
    long diskSize()
    {
        long size = diskSize;
        if (size >= 0)
            return size;
        size = 0;
        boolean isKnown = true;
        for (IndexComponent.ForRead component : files.indexComponents().all())
        {
            // no file is empty, so this is an error, and the next one asks again
            long length = component.file().length();
            isKnown &= length > 0;
            size += length;
        }
        if (isKnown)
            diskSize = size;
        return size;
    }

    boolean isInBounds(long token)
    {
        return firstToken <= token && token <= lastToken;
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

    boolean overlaps(AbstractBounds<PartitionPosition> range)
    {
        assert !AbstractBounds.strictlyWrapsAround(range.left, range.right) : range;
        return firstToken <= lastToken
               && (range.right.isMinimum() || firstToken <= range.right.getToken().getLongValue()) && (range.left.isMinimum() || lastToken >= range.left.getToken().getLongValue());
    }

    /**
     * @param ranges in the order of the ring and without overlaps
     */
    boolean overlapsAny(List<AbstractBounds<PartitionPosition>> ranges)
    {
        // the first one that doesn't end before the segment
        int first = 0;
        int end = ranges.size();
        while (first < end)
        {
            int middle = (first + end) >>> 1;
            PartitionPosition right = ranges.get(middle).right;
            if (!right.isMinimum() && right.getToken().getLongValue() < firstToken)
                first = middle + 1;
            else
                end = middle;
        }
        return first < ranges.size() && overlaps(ranges.get(first));
    }

    @Override
    public boolean overlaps(SSTableSegment other)
    {
        return keys.overlaps(other.keys);
    }

    @Override
    public boolean isRemoved()
    {
        return isRemoved;
    }

    @Override
    public int rowCount()
    {
        return keys.rowCount();
    }

    @Override
    public int[] overlapRowRange(SSTableSegment other) throws IOException
    {
        try (RowKeysReader.Cursor rows = keys.cursor())
        {
            return new int[]{ rows.firstRowWithin(other.keys), rows.endRowWithin(other.keys) };
        }
    }

    @Override
    public void compareRange(SSTableSegment other,
                             int first,
                             int last,
                             @Nullable SSTableReader otherSstable,
                             SharedRows.MatchSink sink,
                             SearchLimit work,
                             BooleanSupplier isOver) throws IOException
    {
        try (RowKeysReader scan = keys.copyForMerge();
             RowKeysReader.Cursor rows = scan.cursor();
             RowKeysReader.Cursor found = other.keys.cursor())
        {
            for (int row = first; row < last; row++)
            {
                if ((row - first & SharedRows.ROWS_BETWEEN_CHECKS - 1) == 0)
                {
                    work.spend(SharedRows.ROWS_BETWEEN_CHECKS * SearchSteps.ROW_TESTED);
                    if (isOver.getAsBoolean())
                        return;
                }
                rows.seekRow(row);
                // most rows aren't in the other one, for which a page of keys would be read each time
                if (otherSstable != null && !otherSstable.mayContainAssumingKeyIsInRange(new BufferDecoratedKey(new Murmur3Partitioner.LongToken(rows.token()), rows.key())))
                    continue;
                int rowInMany = found.find(rows);
                if (rowInMany < 0)
                    continue;
                sink.add(row, rowInMany, isOlder(rows, row, found, rowInMany), isOlder(found, rowInMany, rows, row));
            }
        }
    }

    /**
     * @return whether all that one segment has of a row was written before all that the other one has, is deleted by it, or is the same
     */
    private static boolean isOlder(RowKeysReader.Cursor rows, int row, RowKeysReader.Cursor others, int rowInOther) throws IOException
    {
        return KeyedRows.isCovered(rows.timestamp(row), rows.oldestTimestamp(row), rows.hash(row), others.timestamp(rowInOther), others.oldestTimestamp(rowInOther), others.hash(rowInOther));
    }

    /**
     * A compaction can drop a deletion, and an older write that comes after that is in the table as soon as the result is opened early. Until the compaction ends, only the
     * segment with the deletion knows of it.
     *
     * @return whether the rows that the other one replaces aren't in the table any more
     */
    boolean canBeReplacedBy(SSTableSegment other)
    {
        return overlaps(other) && !compactedAtArrival.contains(other.descriptor);
    }

    @Nullable
    Set<Descriptor> compactedAtArrival()
    {
        return compactedAtArrival;
    }

    void setCompactedAtArrival(@Nullable Set<Descriptor> compacted)
    {
        compactedAtArrival = compacted;
    }

    /**
     * @return whether searches have found replaced documents in this segment
     */
    boolean hasReplacedRows()
    {
        return !replacedBySSTable.isEmpty() || !replacedByMemtable.isEmpty() || saved.hasRowsOf(this);
    }

    /**
     * @param reader of this segment
     * @return the rows without a document
     */
    BitSet deletions(SegmentReader reader, SearchLimit work) throws IOException
    {
        BitSet known = deletions;
        deletionsUsedAt = nanoTime();
        if (known != null)
            return known;
        FixedBitSet found = new FixedBitSet(Math.max(1, reader.rowCount()));
        found.set(0, reader.rowCount());
        found.andNot(RowSearch.marks(reader, SegmentCondition.isDocument(), work));
        known = ReplacedRows.compact(found);
        if (UpdatedRowsCache.makesRoomFor(known.ramBytesUsed()))
        {
            deletions = known;
            UpdatedRowsCache.register(this);
        }
        return known;
    }

    @Override
    public long bytesKept()
    {
        BitSet known = deletions;
        return known == null ? 0 : known.ramBytesUsed();
    }

    @Override
    public void forgetKept()
    {
        deletions = null;
    }

    @Override
    public long lastUsedAt()
    {
        return deletionsUsedAt;
    }

    /**
     * @return the rows that the other one replaces, {@link #NO_ROWS} if there are none, or {@code null} if they weren't compared
     */
    @Nullable
    SparseFixedBitSet replacedBy(SSTableSegment other)
    {
        SparseFixedBitSet replaced = replacedBySSTable.get(other.descriptor);
        if (replaced != null)
            return replaced;
        replaced = saved.read(this, other);
        if (replaced != null)
            remember(other, replaced);
        return replaced;
    }

    /**
     * As {@link #replacedBy}, but without a look into the file of those that were found before the start.
     */
    @Nullable
    SparseFixedBitSet foundReplacedBy(SSTableSegment other)
    {
        return replacedBySSTable.get(other.descriptor);
    }

    /**
     * @param replaced for each of the other segments that a search sees, {@link #replacedBy} it
     * @return all of these rows, or {@code null} if nobody has combined them
     */
    @Nullable
    SparseFixedBitSet combined(List<SparseFixedBitSet> replaced)
    {
        CombinedRows current = combined;
        return current != null && current.isOf(replaced) ? current.all : null;
    }

    SparseFixedBitSet combine(List<SparseFixedBitSet> replaced)
    {
        SparseFixedBitSet all = combined(replaced);
        if (all == null)
        {
            CombinedRows made = new CombinedRows(keys.rowCount(), replaced);
            combined = made;
            all = made.all;
        }
        return all;
    }

    private static final class CombinedRows
    {
        private final List<SparseFixedBitSet> parts;
        private final SparseFixedBitSet all;

        private CombinedRows(int rowCount, List<SparseFixedBitSet> parts)
        {
            this.parts = new ArrayList<>(parts);
            this.all = new SparseFixedBitSet(rowCount);
            try
            {
                for (SparseFixedBitSet part : parts)
                    all.or(new BitSetIterator(part, 0));
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private boolean isOf(List<SparseFixedBitSet> replaced)
        {
            if (replaced.size() != parts.size())
                return false;
            for (int i = 0; i < parts.size(); i++)
            {
                if (parts.get(i) != replaced.get(i))
                    return false;
            }
            return true;
        }
    }

    int comparisons()
    {
        return comparisons.get();
    }

    void remember(SSTableSegment other, SparseFixedBitSet replaced)
    {
        if (other.isRemoved)
            return;
        replacedBySSTable.put(other.descriptor, replaced);
        comparisons.incrementAndGet();
        pairs.remove(other.descriptor);
        // nobody else would forget it
        if (other.isRemoved)
            replacedBySSTable.remove(other.descriptor, replaced);
    }

    @Override
    public String id()
    {
        return descriptor.id.toString();
    }

    /** An identifier of an sstable can be used again, and a segment can be built again. */
    @Override
    public String key()
    {
        String current = key;
        if (current == null)
            key = current = id() + ' ' + Long.toHexString(checksum()) + ' ' + files.indexComponents().buildId();
        return current;
    }

    long checksum()
    {
        return keys.checksum();
    }

    VersionPairs versionsWith(SSTableSegment other)
    {
        if (other.isRemoved)
            return new VersionPairs();
        VersionPairs pair = versions.computeIfAbsent(other.descriptor, descriptor -> new VersionPairs());
        if (other.isRemoved)
            versions.remove(other.descriptor, pair);
        return pair;
    }

    Pair pairWith(SSTableSegment other)
    {
        Pair pair = pairs.computeIfAbsent(other.descriptor, descriptor -> new Pair());
        // nobody else would forget it
        if (other.isRemoved)
            pairs.remove(other.descriptor);
        return pair;
    }

    /**
     * Counts a look for a newer document in the other segment.
     *
     * @param rows how many could have been compared instead
     * @return whether the look-ups have cost as much as a comparison and nobody else has started one, so that the caller has to
     */
    boolean startComparison(SSTableSegment other, Pair pair, int rows) throws IOException
    {
        long spent = pair.spent.addAndGet(rows);
        if (spent < COMPARED_FOR_COST)
            return false;
        if (pair.cost < 0)
        {
            long within = rowsWithin(other);
            long others = other.rowsWithin(this);
            pair.rowsWithin = within;
            pair.othersWithin = others;
            // the rows of a partition that the other one deletes are read in any case
            long ofPartitions = other.keys.hasDeletions() ? within : 0;
            pair.cost = Math.min(within + others, SEARCH_COST * Math.min(within, others)) + ofPartitions;
        }
        return spent >= pair.cost && pair.startComparison();
    }

    /**
     * @return how many rows are between the first and the last one of the other segment
     */
    private long rowsWithin(SSTableSegment other) throws IOException
    {
        if (!overlaps(other))
            return 0;
        try (RowKeysReader.Cursor cursor = keys.cursor())
        {
            return cursor.endRowWithin(other.keys) - cursor.firstRowWithin(other.keys);
        }
    }

    /**
     * Finds the rows whose documents a row of the other segment replaces, from the keys and write times of both.
     */
    SparseFixedBitSet compareWith(SSTableSegment other) throws IOException
    {
        return compareWith(other, null, () -> {});
    }

    /**
     * @param pair if already computed by {@link #startComparison}, reuses its row-span estimates
     * @param checkStopped called now and then, and throws an exception to stop the comparison
     */
    SparseFixedBitSet compareWith(SSTableSegment other, @Nullable Pair pair, Runnable checkStopped) throws IOException
    {
        SparseFixedBitSet replaced = replacedBy(other);
        if (replaced != null)
            return replaced;
        replaced = new SparseFixedBitSet(Math.max(1, keys.rowCount()));
        long rowsWithin = pair != null && pair.cost >= 0 ? pair.rowsWithin : rowsWithin(other);
        long othersWithin = pair != null && pair.cost >= 0 ? pair.othersWithin : other.rowsWithin(this);
        boolean isSmaller = rowsWithin <= othersWithin;
        SSTableSegment less = isSmaller ? this : other;
        SSTableSegment more = isSmaller ? other : this;
        boolean isSearched = Math.max(rowsWithin, othersWithin) > SEARCH_COST * Math.min(rowsWithin, othersWithin);
        try (RowKeysReader scanned = less.keys.copyForMerge();
             RowKeysReader read = isSearched ? null : more.keys.copyForMerge();
             RowKeysReader.Cursor rows = scanned.cursor();
             RowKeysReader.Cursor found = isSearched ? more.keys.cursor() : read.cursor())
        {
            int end = rows.endRowWithin(more.keys);
            for (boolean hasRow = rows.seekRow(rows.firstRowWithin(more.keys)); hasRow && rows.row() < end; hasRow = rows.advance())
            {
                if ((rows.row() & ROWS_BETWEEN_CHECKS - 1) == 0)
                    checkStopped.run();
                int row = found.find(rows);
                if (row < 0)
                    continue;
                if (isSmaller && KeyedRows.hides(found.timestamp(row), found.hash(row), rows.timestamp()))
                    replaced.set(rows.row());
                else if (!isSmaller && KeyedRows.hides(rows.timestamp(), rows.hash(), found.timestamp(row)))
                    replaced.set(row);
            }
        }
        if (other.keys.hasDeletions())
            addDeletedPartitions(other, replaced, checkStopped);
        int count = replaced.cardinality();
        saved.save(this, other, replaced, count);
        if (count == 0)
            replaced = NO_ROWS;
        remember(other, replaced);
        return replaced;
    }

    /**
     * Adds the rows whose documents the other segment deletes together with their partitions.
     */
    private void addDeletedPartitions(SSTableSegment other, SparseFixedBitSet replaced, Runnable checkStopped) throws IOException
    {
        try (RowKeysReader.Partitions partitions = other.keys.partitions(); RowKeysReader read = keys.copyForMerge(); RowKeysReader.Cursor rows = read.cursor())
        {
            for (int count = 0; partitions.advance() && partitions.token() <= lastToken; count++)
            {
                if ((count & ROWS_BETWEEN_CHECKS - 1) == 0)
                    checkStopped.run();
                if (partitions.deletion() == RowKeysReader.NO_DELETION)
                    continue;
                int end = rows.firstRowAfter(partitions.token(), partitions.key(), null);
                for (int row = rows.firstRowFrom(partitions.token(), partitions.key(), null); row < end; row++)
                {
                    if ((row & ROWS_BETWEEN_CHECKS - 1) == 0)
                        checkStopped.run();
                    if (rows.timestamp(row) <= partitions.deletion())
                        replaced.set(row);
                }
            }
        }
    }

    /**
     * Marks the sstable as having left the table, before the others forget it.
     */
    void markRemoved()
    {
        isRemoved = true;
    }

    /**
     * Called when the sstable leaves the table, before the others forget it.
     */
    void remove()
    {
        markRemoved();
        release();
    }

    /**
     * @param same another segment that has the same files open, with what is known of its rows
     */
    void takeOver(SSTableSegment same)
    {
        setCompactedAtArrival(same.compactedAtArrival());
        replacedBySSTable.putAll(same.replacedBySSTable);
        pairs.putAll(same.pairs);
    }

    void forget(Descriptor other)
    {
        pairs.remove(other);
        versions.remove(other);
        if (replacedBySSTable.remove(other) != null)
            combined = null;
    }

    /**
     * @return whether the segment was open; then it is until {@link #release}
     */
    boolean tryReference()
    {
        int count = references.get();
        while (count > 0 && !references.compareAndSet(count, count + 1))
            count = references.get();
        return count > 0;
    }

    @Override
    public void checkDamage()
    {
        CorruptSSTableException damage = segment.damage() != null ? segment.damage() : keys.damage();
        if (damage != null && isDamageKnown.compareAndSet(false, true))
            onDamage.accept(this, damage);
    }

    void release()
    {
        checkDamage();
        if (references.decrementAndGet() > 0)
            return;
        FileUtils.closeQuietly(segment, keys);
        forgetKept();
        Runnable action = onClosed.getAndSet(null);
        if (action != null)
            action.run();
    }

    /**
     * Called by the one that it belongs to, after its release.
     *
     * @param action when nobody uses it any more, which can be now
     */
    void whenClosed(Runnable action)
    {
        if (tryReference())
        {
            onClosed.updateAndGet(previous -> previous == null ? action : () -> {
                try
                {
                    previous.run();
                }
                finally
                {
                    action.run();
                }
            });
            release();
        }
        else
            action.run();
    }

    /**
     * Reads all of the segment.
     *
     * @throws CorruptSSTableException if it isn't as it was written
     */
    void compareChecksums() throws IOException
    {
        segment.compareChecksums();
        segment.compareMeta(files);
        keys.compareChecksum();
    }

    /**
     * Lets a merge read all of the segment, not through the pages that searches use. It can go on when the segment is closed and its files are others.
     *
     * @throws CorruptSSTableException if the words can't be opened
     */
    SegmentSource source() throws IOException
    {
        TextSegment text = this.segment.text();
        SegmentReader segment = this.segment.copyForMerge();
        RowKeysReader keys;
        try
        {
            keys = this.keys.copyForMerge();
        }
        catch (Throwable t)
        {
            segment.close();
            throw t;
        }
        if (text != null)
            tryReference();
        return new SegmentSource()
        {
            @Override
            public KeyedRows rows()
            {
                return keys.cursor();
            }

            @Override
            public KeySource keys() throws IOException
            {
                return segment.source();
            }

            @Override
            public TextSource text()
            {
                return text;
            }

            @Override
            public RowNumbers numbers()
            {
                return new RowNumbers();
            }

            @Override
            public boolean isDamaged()
            {
                try
                {
                    segment.compareChecksums();
                    keys.compareChecksum();
                    if (text != null)
                        text.validate(steps -> {});
                    return false;
                }
                catch (IOException | CorruptSSTableException e)
                {
                    logger.error("The JSON segment of {} is damaged", descriptor, e);
                    return true;
                }
            }

            @Override
            public void close()
            {
                FileUtils.closeQuietly(segment, keys);
                if (text != null)
                    release();
            }
        };
    }
}
