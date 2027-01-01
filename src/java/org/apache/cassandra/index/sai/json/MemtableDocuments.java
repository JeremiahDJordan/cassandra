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
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntPredicate;

import javax.annotation.Nullable;

import com.carrotsearch.hppc.sorting.IndirectSort;
import com.dynatrace.hash4j.hashing.Hasher64;
import com.dynatrace.hash4j.hashing.Hashing;
import com.google.common.annotations.VisibleForTesting;
import org.apache.cassandra.index.json.search.NamedPartitions;
import org.apache.lucene.util.IntroSelector;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.memtable.AbstractShardedMemtable;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.ShardBoundaries;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.DocumentSource;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextSource;
import org.apache.cassandra.index.sai.disk.json.KeySource;
import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.MemorySegment;
import org.apache.cassandra.index.sai.disk.json.RowNumbers;
import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.json.TableRows;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.OpOrder;

/**
 * The index of the documents written to a memtable, all versions of them, in shards by token as those of the memtable itself.
 */
final class MemtableDocuments
{
    private static final Hasher64 hasher = Hashing.xxh3_64(ThreadLocalRandom.current().nextLong());

    /** The {@link Shard#textRow} of a row without a text. */
    static final int NO_TEXT = -1;

    /** The rows of others are read to find out that they were deleted. */
    @VisibleForTesting
    static final int MAX_DELETED_PARTITIONS = 100;
    /** Of those, as their memory isn't counted as that of the memtable. */
    private static final int MAX_BYTES_OF_KEY = 256;

    private final ShardBoundaries boundaries;
    final Shard[] shards;
    /** The words of the analyzed paths, none if there are none. */
    final MemtableTexts[] texts;
    /** The time of the newest deletion of each of the first partitions that were deleted. */
    private final Map<DecoratedKey, Long> deletedPartitions = new ConcurrentHashMap<>();
    private final AtomicBoolean isFlushRequested = new AtomicBoolean();
    /** Whether the memtable has no document from before the index. */
    private final boolean isFromStart;

    /**
     * @param clock numbers the marks in {@link DeadRows}
     * @param patternPaths those that have the keys for patterns
     * @param textPaths the analyzed paths, {@code null} if there are none
     * @param isFromStart whether every document of the memtable comes here
     * @param areMerged as {@link DocumentSource#areMerged}
     */
    MemtableDocuments(ColumnFamilyStore cfs, AtomicLong clock, Set<String> patternPaths, @Nullable TextPaths textPaths, boolean isFromStart, boolean areMerged)
    {
        this.isFromStart = isFromStart;
        boolean hasClusterings = cfs.metadata().comparator.size() > 0;
        boundaries = cfs.localRangeSplits(AbstractShardedMemtable.getDefaultShardCount());
        shards = new Shard[boundaries.shardCount()];
        AtomicInteger rowCount = new AtomicInteger();
        texts = textPaths == null ? new MemtableTexts[0] : MemtableTexts.of(textPaths, shards.length);
        for (int i = 0; i < shards.length; i++)
        {
            MemtableTexts part = textPaths == null ? null : texts[MemtableTexts.part(i, shards.length, texts.length)];
            shards[i] = new Shard(i, boundaries.getBounds(i), hasClusterings, cfs.readOrdering, clock, patternPaths, textPaths, part, areMerged, rowCount);
        }
    }

    /**
     * @param newer an sstable or a memtable that is gone
     */
    void forget(Object newer)
    {
        for (Shard shard : shards)
        {
            shard.replaced.remove(newer);
            VersionPairs.InMemory pair = shard.comparisons.remove(newer);
            if (pair != null)
                pair.forget();
        }
    }

    /**
     * For an index that has little space left, or none. Not each time, as not every memtable leaves out the calls after the first one.
     */
    void requestFlush(Memtable memtable)
    {
        if (isFlushRequested.compareAndSet(false, true))
            memtable.signalFlushRequired(ColumnFamilyStore.FlushReason.INDEX_MEMTABLE_LIMIT, true);
    }

    /**
     * Called when the index has all of the update with the deletion.
     */
    void addDeletedPartition(DecoratedKey key, long timestamp)
    {
        if (key.getKey().remaining() > MAX_BYTES_OF_KEY || !canKeepDeletion(key))
            return;
        synchronized (deletedPartitions)
        {
            if (canKeepDeletion(key))
                deletedPartitions.merge(new BufferDecoratedKey(key.getToken(), ByteBufferUtil.clone(key.getKey())), timestamp, Math::max);
        }
    }

    private boolean canKeepDeletion(DecoratedKey key)
    {
        return deletedPartitions.size() < MAX_DELETED_PARTITIONS || deletedPartitions.containsKey(key);
    }

    Map<DecoratedKey, Long> deletedPartitions()
    {
        return deletedPartitions;
    }

    Shard shard(DecoratedKey key)
    {
        return shards[boundaries.getShardForKey(key)];
    }

    /**
     * To be asked when no more writes come.
     *
     * @return whether the last document of each key is the one that the memtable has for its row
     */
    boolean hasDocumentOfEachRow()
    {
        if (!isFromStart)
            return false;
        for (Shard shard : shards)
        {
            if (shard.needsRows || !shard.isComplete())
                return false;
        }
        return true;
    }

    void discard()
    {
        for (Shard shard : shards)
        {
            for (VersionPairs.InMemory pair : shard.comparisons.values())
                pair.forget();
            shard.comparisons.clear();
        }
    }

    long bytesOnHeap()
    {
        long bytes = 0;
        for (Shard shard : shards)
        {
            bytes += shard.markedOnHeap;
            for (VersionPairs.InMemory pair : shard.comparisons.values())
                bytes += pair.bytes;
        }
        return bytes;
    }

    long bytesOffHeap()
    {
        long bytes = 0;
        for (Shard shard : shards)
            bytes += shard.markedOffHeap;
        return bytes;
    }

    static final class Shard implements SegmentSource
    {
        private static final int CHUNK_SHIFT = 9;
        /** Of all shards together. */
        private static final int ROWS_BETWEEN_COMPARISONS = 4096;
        private static final int CHUNK_ROWS = 1 << CHUNK_SHIFT;
        /** Of a row on the heap, with the objects of its key but without the bytes of that. */
        private static final int ROW_BYTES = 144;
        /** The same with clustering columns, without the bytes of the clustering, and what each partition adds. */
        private static final int ROW_OF_PARTITION_BYTES = 80;
        private static final int PARTITION_BYTES = 116;
        /** So many rows show whether a search wants few of the shard, which are those that it wants at most one in so many of. */
        private static final int ROWS_LOOKED_AT = 64;
        private static final int ROWS_FOR_ONE_WANTED = 8;

        final int position;
        /** Those of all keys that can be here. */
        final AbstractBounds<PartitionPosition> bounds;
        private final AtomicLong clock;
        private final MemorySegment segment;
        /** Other shards have their words there, too. {@code null} if no path is analyzed. */
        @Nullable
        private final MemtableTexts texts;
        /** Of the rows of {@link #notWhole}. */
        final SortKeys sortKeys = new SortKeys();
        private volatile Chunk[] chunks = new Chunk[4];
        /** By the memtable or the descriptor of the sstable that has the newer document or deletion. */
        final Map<Object, DeadRows> replaced = new ConcurrentHashMap<>();
        final Map<Object, VersionPairs.InMemory> comparisons = new ConcurrentHashMap<>();
        /** A write reached the table but might not have an index row. Only a flush can repair that. */
        volatile boolean hasFailed;
        /** The updates of the memtable that aren't completely in the index yet. */
        private final AtomicInteger unfinished = new AtomicInteger();
        /** The rows of each partition, {@code null} without clustering columns. */
        @Nullable
        private final PartitionRows partitions;
        /** By the hash of the whole key, 1 more than the last row of it, or 0. At most half of the places are used. */
        private int[] lastRows = new int[2 * CHUNK_ROWS];
        private int keyCount;
        /** Whether two documents of a key had the same write time, so that the read of the row has to decide between them. */
        private boolean hasEqualTimes;
        /** Whether the last document of a key may not be that of its row, as after a deletion. */
        private volatile boolean needsRows;
        /** Whether each document has all that the memtable has of its row, so that the last one is the newest. */
        private final boolean areMerged;
        /** Whether so many rows were added that the next search shouldn't have to compare them with the segments. */
        private volatile boolean isComparisonDue;
        /** How many rows all shards of the memtable have. */
        private final AtomicInteger rowsOfAll;
        private long rowBytes;
        private volatile long markedOnHeap;
        private volatile long markedOffHeap;

        private Shard(int position, AbstractBounds<PartitionPosition> bounds, boolean hasClusterings, OpOrder readOrder, AtomicLong clock, Set<String> patternPaths,
                      @Nullable TextPaths textPaths, @Nullable MemtableTexts texts, boolean areMerged, AtomicInteger rowsOfAll)
        {
            this.rowsOfAll = rowsOfAll;
            this.areMerged = areMerged;
            this.partitions = hasClusterings ? new PartitionRows() : null;
            this.position = position;
            this.texts = texts;
            this.bounds = bounds;
            this.clock = clock;
            segment = new MemorySegment(readOrder, DatabaseDescriptor.getMemtableAllocationType().toBufferType(), patternPaths, textPaths, this::addText);
        }

        void startUpdate()
        {
            unfinished.incrementAndGet();
        }

        void finishUpdate()
        {
            unfinished.decrementAndGet();
        }

        /**
         * Waits for a document that can be seen while the one before it isn't marked yet.
         */
        synchronized void waitForMarks()
        {
        }

        /**
         * @return whether the memtable has a later document of the row, at any time
         */
        boolean isMarked(int row, Memtable memtable)
        {
            DeadRows rows = replaced.get(memtable);
            return rows != null && rows.contains(row, Long.MAX_VALUE);
        }

        /**
         * @return whether all documents that a read has found in the memtable are in the index
         */
        boolean isComplete()
        {
            return unfinished.get() == 0 && !hasFailed;
        }

        /**
         * To be called for a deletion that some of a row is newer than. A flush reads the row then, to have the deletion in the segment.
         */
        void onDeletionOfPart()
        {
            needsRows = true;
        }

        /**
         * @return whether the last document of a key may not be that of its row
         */
        boolean needsRows()
        {
            return needsRows;
        }

        /**
         * @return whether a new memtable should take later documents
         */
        boolean isNearlyFull()
        {
            return segment.isNearlyFull() || texts != null && texts.text.isNearlyFull();
        }

        /**
         * @return as {@link MemorySegment#isFailed}
         */
        boolean isFailed(int row)
        {
            return segment.isFailed(row);
        }

        /**
         * @param clustering as {@link RowKey#bytesOf} gives it, {@code null} without clustering columns
         * @param prepared what the document has
         * @throws IllegalStateException if there is no space for the document. The table has it, and a flush reads it there, so that a search finds it afterwards
         */
        synchronized void add(DecoratedKey key, @Nullable byte[] clustering, long timestamp, long oldestTimestamp, JsonIndex.PreparedRow prepared, Memtable memtable, OpOrder.Group group)
        {
            int row = segment.nextRow();
            if (areMerged && (rowsOfAll.incrementAndGet() & ROWS_BETWEEN_COMPARISONS - 1) == 0)
                isComparisonDue = true;
            Chunk chunk = chunkForWrite(row >>> CHUNK_SHIFT);
            int place = row & CHUNK_ROWS - 1;
            int partition = 0;
            int lastOfPartition = -1;
            if (partitions != null)
            {
                partition = partitions.placeOf(key);
                lastOfPartition = partitions.last(partition);
                chunk.clusterings[place] = clustering;
                chunk.previous[place] = lastOfPartition;
            }
            chunk.keys[place] = lastOfPartition < 0 ? key.retainable() : key(lastOfPartition);
            chunk.tokens[place] = key.getToken().getLongValue();
            chunk.timestamps[place] = timestamp;
            chunk.oldestTimestamps[place] = oldestTimestamp;
            chunk.hashes[place] = prepared.hash;
            if (partitions == null)
                rowBytes += ROW_BYTES + key.getKey().remaining();
            else
            {
                partitions.add(partition, row);
                rowBytes += ROW_OF_PARTITION_BYTES + clustering.length + (lastOfPartition < 0 ? PARTITION_BYTES + key.getKey().remaining() : 0);
            }
            // for the key of the row
            if (2 * (keyCount + 1) > lastRows.length)
                growLastRows();
            int keyPlace = placeOf(key, clustering);
            if (partitions == null && lastRows[keyPlace] != 0)
            {
                if (chunk.previous == null)
                {
                    chunk.previous = new int[CHUNK_ROWS];
                    rowBytes += CHUNK_ROWS * Integer.BYTES;
                }
                chunk.previous[place] = lastRows[keyPlace];
            }
            try
            {
                // makes the row visible, as its last step
                segment.add(prepared.document);
                // until here the document before is the valid one
                markReplaced(keyPlace, row, memtable);
            }
            finally
            {
                // also what a document has taken that couldn't be added
                markMemory(memtable, group);
            }
        }

        boolean takeComparisonDue()
        {
            if (!isComparisonDue)
                return false;
            isComparisonDue = false;
            return true;
        }

        boolean areMerged()
        {
            return areMerged;
        }

        private void markMemory(Memtable memtable, OpOrder.Group group)
        {
            if (texts != null)
                rowBytes += texts.newBytes();
            long onHeap = segment.usedBytesOnHeap() + rowBytes;
            long offHeap = segment.usedBytesOffHeap();
            memtable.markExtraOnHeapUsed(onHeap - markedOnHeap, group);
            memtable.markExtraOffHeapUsed(offHeap - markedOffHeap, group);
            markedOnHeap = onHeap;
            markedOffHeap = offHeap;
        }

        private void addText(@Nullable TextDocument document, int row)
        {
            Chunk chunk = chunks[row >>> CHUNK_SHIFT];
            if (chunk.textRows == null)
            {
                int[] textRows = new int[CHUNK_ROWS];
                Arrays.fill(textRows, NO_TEXT);
                chunk.textRows = textRows;
                rowBytes += CHUNK_ROWS * Integer.BYTES;
            }
            if (document != null)
                chunk.textRows[row & CHUNK_ROWS - 1] = texts.add(position, row, document);
        }

        /**
         * @return the row in the words, or {@link #NO_TEXT}
         */
        int textRow(int row)
        {
            return chunks[row >>> CHUNK_SHIFT].textRows[row & CHUNK_ROWS - 1];
        }

        /**
         * Marks the older one of the document and the one that the memtable had before.
         */
        private void markReplaced(int place, int row, Memtable memtable)
        {
            int last = lastRows[place] - 1;
            if (last < 0)
            {
                keyCount++;
                lastRows[place] = row + 1;
                return;
            }
            // the read of the row decides between two with the same write time
            if (!areMerged && KeyedRows.hides(timestamp(last), hash(last), timestamp(row)))
            {
                mark(row, memtable);
                return;
            }
            if (areMerged || KeyedRows.hides(timestamp(row), hash(row), timestamp(last)))
                mark(last, memtable);
            else
            {
                hasEqualTimes = true;
                needsRows = true;
            }
            lastRows[place] = row + 1;
        }

        /**
         * @return whether there is a document with the key, also one that is replaced or deleted
         */
        boolean hasDocument(RowKey key)
        {
            int row = lastRow(key);
            while (row >= 0 && isDeletion(row))
                row = previousVersion(row);
            return row >= 0;
        }

        /**
         * @return the row of the newest document with the key, or -1
         */
        synchronized int lastRow(RowKey key)
        {
            return lastRows[placeOf(key.partitionKey, partitions == null ? null : key.clusteringBytes().array())] - 1;
        }

        /**
         * @param clustering {@code null} without clustering columns
         */
        synchronized void delete(DecoratedKey key, @Nullable byte[] clustering, long timestamp, Memtable memtable, OpOrder.Group group)
        {
            needsRows = true;
            int last = lastRows[placeOf(key, clustering)] - 1;
            if (partitions == null)
            {
                // Also when the only document it deletes is in an sstable or comes later.
                if (last < 0 || timestamp(last) < timestamp || timestamp(last) == timestamp && !isDeletion(last))
                    add(key, null, timestamp, timestamp, JsonIndex.PreparedRow.DELETION, memtable, group);
            }
            else if (last >= 0 && timestamp(last) <= timestamp)
                mark(last, memtable);
        }

        /**
         * Goes through the rows of the partition that weren't deleted with it before.
         */
        synchronized void deletePartition(DecoratedKey key, long timestamp, Memtable memtable, OpOrder.Group group)
        {
            needsRows = true;
            if (partitions == null)
            {
                delete(key, null, timestamp, memtable, group);
                return;
            }
            int partition = partitions.placeOf(key);
            int last = partitions.last(partition);
            int lastDeleted = partitions.lastDeleted(partition);
            boolean areAllDeleted = true;
            for (int row = last; row > lastDeleted; row = previous(row))
            {
                if (timestamp(row) <= timestamp)
                    mark(row, memtable);
                else
                    areAllDeleted = false;
            }
            if (areAllDeleted)
                partitions.setLastDeleted(partition, last);
        }

        private void mark(int row, Memtable memtable)
        {
            replaced.computeIfAbsent(memtable, m -> new DeadRows(clock)).mark(row);
        }

        /**
         * @return where the last row of the key is, or a free place
         */
        private int placeOf(DecoratedKey key, @Nullable byte[] clustering)
        {
            int hash = Long.hashCode(key.getToken().getLongValue());
            // the rows of a partition have one token
            if (clustering != null)
                hash ^= (int) hasher.hashBytesToLong(clustering);
            int place = hash & lastRows.length - 1;
            while (lastRows[place] != 0 && !hasKey(lastRows[place] - 1, key, clustering))
                place = place + 1 & lastRows.length - 1;
            return place;
        }

        private boolean hasKey(int row, DecoratedKey key, @Nullable byte[] clustering)
        {
            return (clustering == null || Arrays.equals(clustering(row), clustering)) && key(row).equals(key);
        }

        private void growLastRows()
        {
            int[] before = lastRows;
            lastRows = new int[2 * before.length];
            for (int last : before)
            {
                if (last != 0)
                    lastRows[placeOf(key(last - 1), partitions == null ? null : clustering(last - 1))] = last;
            }
        }

        private Chunk chunkForWrite(int index)
        {
            Chunk[] current = chunks;
            if (index == current.length)
                current = Arrays.copyOf(current, 2 * index);
            if (current[index] == null)
            {
                current[index] = new Chunk(partitions != null);
                chunks = current;
            }
            return current[index];
        }

        /** Without clustering columns, as it was just before this row was written. */
        int previousVersion(int row)
        {
            int[] previous = chunks[row >>> CHUNK_SHIFT].previous;
            return previous == null ? -1 : previous[row & CHUNK_ROWS - 1] - 1;
        }

        int rowCount()
        {
            return segment.rows();
        }

        /**
         * @return the key of its partition
         */
        DecoratedKey key(int row)
        {
            return chunks[row >>> CHUNK_SHIFT].keys[row & CHUNK_ROWS - 1];
        }

        RowKey rowKey(int row)
        {
            return partitions == null ? RowKey.of(key(row)) : RowKey.ofBytes(key(row), clustering(row));
        }

        /**
         * @return the clustering as {@link RowKey#clusteringBytes} has it
         */
        ByteBuffer clusteringBytes(int row)
        {
            return partitions == null ? ByteBufferUtil.EMPTY_BYTE_BUFFER : ByteBuffer.wrap(clustering(row));
        }

        private byte[] clustering(int row)
        {
            return chunks[row >>> CHUNK_SHIFT].clusterings[row & CHUNK_ROWS - 1];
        }

        /**
         * @return the row of the same partition that was written before this one, or -1
         */
        private int previous(int row)
        {
            return chunks[row >>> CHUNK_SHIFT].previous[row & CHUNK_ROWS - 1];
        }

        /**
         * @return the order of a row and a place in the table
         */
        int compareTo(int row, RowKey other)
        {
            int order = key(row).compareTo(other.partitionKey);
            return order != 0 || partitions == null ? order : Arrays.compareUnsigned(clustering(row), other.clusteringBytes().array());
        }

        private int compareKeys(int row, int other)
        {
            int order = key(row).compareTo(key(other));
            return order != 0 || partitions == null ? order : Arrays.compareUnsigned(clustering(row), clustering(other));
        }

        private long token(int row)
        {
            return chunks[row >>> CHUNK_SHIFT].tokens[row & CHUNK_ROWS - 1];
        }

        long timestamp(int row)
        {
            return chunks[row >>> CHUNK_SHIFT].timestamps[row & CHUNK_ROWS - 1];
        }

        /**
         * @return the least write time of anything in the document
         */
        long oldestTimestamp(int row)
        {
            return chunks[row >>> CHUNK_SHIFT].oldestTimestamps[row & CHUNK_ROWS - 1];
        }

        boolean isDeletion(int row)
        {
            return hash(row) == KeyedRows.DELETION;
        }

        long hash(int row)
        {
            return chunks[row >>> CHUNK_SHIFT].hashes[row & CHUNK_ROWS - 1];
        }

        /**
         * @return as {@link MemorySegment#notWhole}
         */
        int[] notWhole()
        {
            return segment.notWhole();
        }

        /**
         * @param ranges those of the search
         * @param isReplaced tells which rows are left out
         * @param searchedTexts those with the words of the shard, {@code null} if no path is analyzed
         */
        MemorySearch.Shard forSearch(List<AbstractBounds<PartitionPosition>> ranges, IntPredicate isReplaced, @Nullable SearchedTexts searchedTexts)
        {
            TokenRanges tokens = new TokenRanges(ranges, bounds);
            boolean namesPartitions = NamedPartitions.areNamed(ranges);
            return new MemorySearch.Shard(segment, new TableRows()
            {
                @Override
                public long token(int row)
                {
                    return Shard.this.token(row);
                }

                @Override
                public ByteBuffer key(int row)
                {
                    return Shard.this.key(row).getKey();
                }

                @Override
                public int fewWanted(int rowCount)
                {
                    return namesPartitions ? fewInPartitions(ranges, rowCount) : fewInRanges(tokens, rowCount);
                }

                @Override
                public int[] wanted(int rowCount)
                {
                    if (namesPartitions && partitions != null)
                        return inPartitions(ranges, rowCount);
                    int[] rows = namesPartitions ? ofKeys(ranges, rowCount) : null;
                    return rows != null ? rows : inRanges(ranges, tokens, rowCount);
                }

                @Override
                public ByteBuffer clustering(int row)
                {
                    return clusteringBytes(row);
                }

                @Override
                public int firstRowAfter(long token, @Nullable ByteBuffer key)
                {
                    throw new UnsupportedOperationException("Rows in memory have the order of the writes");
                }

                @Override
                public int withoutDead(int[] rows, int size)
                {
                    int kept = 0;
                    for (int i = 0; i < size; i++)
                    {
                        if (!isReplaced.test(rows[i]))
                            rows[kept++] = rows[i];
                    }
                    return kept;
                }
            }, searchedTexts == null ? null : new MemorySearch.Texts()
            {
                @Override
                public RowSet rows(TextQuery query, SearchLimit work) throws IOException
                {
                    return searchedTexts.rows(position, query, work);
                }

                @Override
                public double expectedRows(TextQuery query, SearchLimit work) throws IOException
                {
                    return searchedTexts.expectedRows(position, query, work);
                }
            });
        }

        /**
         * @return as {@link TableRows#fewWanted}, from a look at some rows
         */
        private int fewInRanges(TokenRanges tokens, int rowCount)
        {
            if (tokens.isEmpty())
                return 0;
            if (tokens.isAll() || rowCount < ROWS_LOOKED_AT)
                return -1;
            int found = 0;
            for (int i = 0; i < ROWS_LOOKED_AT; i++)
            {
                if (tokens.contains(token((int) ((long) i * rowCount / ROWS_LOOKED_AT))))
                    found++;
            }
            return found * ROWS_FOR_ONE_WANTED > ROWS_LOOKED_AT ? -1 : (int) (Math.max(1, found) * (long) rowCount / ROWS_LOOKED_AT);
        }

        /**
         * @return the same for partitions that are named, whose rows are counted
         */
        private synchronized int fewInPartitions(List<AbstractBounds<PartitionPosition>> keys, int rowCount)
        {
            long rows = 0;
            for (AbstractBounds<PartitionPosition> range : keys)
            {
                DecoratedKey key = NamedPartitions.key(range);
                // the keys of all shards are named
                if (!bounds.contains(key))
                    continue;
                rows += partitions != null ? partitions.count(partitions.placeOf(key)) : lastRows[placeOf(key, null)] == 0 ? 0 : 1;
            }
            return rows * ROWS_FOR_ONE_WANTED > rowCount ? -1 : (int) rows;
        }

        /**
         * @return {@code null} if a document came after the search has begun or has the same write time as another one of its key, as only the last one of a key is known
         */
        @Nullable
        private synchronized int[] ofKeys(List<AbstractBounds<PartitionPosition>> keys, int rowCount)
        {
            if (hasEqualTimes)
                return null;
            int[] rows = new int[keys.size()];
            int size = 0;
            for (AbstractBounds<PartitionPosition> range : keys)
            {
                DecoratedKey key = NamedPartitions.key(range);
                if (!bounds.contains(key))
                    continue;
                int row = lastRows[placeOf(key, null)] - 1;
                if (row >= rowCount)
                    return null;
                if (row >= 0)
                    rows[size++] = row;
            }
            rows = Arrays.copyOf(rows, size);
            Arrays.sort(rows);
            return rows;
        }

        private int[] inPartitions(List<AbstractBounds<PartitionPosition>> keys, int rowCount)
        {
            int[] rows = new int[64];
            int size = 0;
            for (AbstractBounds<PartitionPosition> key : keys)
            {
                for (int row = lastOf(NamedPartitions.key(key)); row >= 0; row = previous(row))
                {
                    // written after the search has begun
                    if (row >= rowCount)
                        continue;
                    if (size == rows.length)
                        rows = Arrays.copyOf(rows, 2 * size);
                    rows[size++] = row;
                }
            }
            rows = Arrays.copyOf(rows, size);
            Arrays.sort(rows);
            return rows;
        }

        private synchronized int lastOf(DecoratedKey key)
        {
            return partitions.last(partitions.placeOf(key));
        }

        private int[] inRanges(List<AbstractBounds<PartitionPosition>> ranges, TokenRanges tokens, int rowCount)
        {
            int[] rows = new int[64];
            int size = 0;
            Chunk[] current = chunks;
            for (int first = 0; first < rowCount; first += CHUNK_ROWS)
            {
                long[] ofChunk = current[first >>> CHUNK_SHIFT].tokens;
                int end = Math.min(CHUNK_ROWS, rowCount - first);
                for (int i = 0; i < end; i++)
                {
                    if (!tokens.contains(ofChunk[i]) || !JsonIndexView.isIn(ranges, key(first + i)))
                        continue;
                    if (size == rows.length)
                        rows = Arrays.copyOf(rows, 2 * size);
                    rows[size++] = first + i;
                }
            }
            return Arrays.copyOf(rows, size);
        }

        /**
         * Puts the next rows by token, key and clustering in order, so that a search that needs a few doesn't sort all of them.
         *
         * @param from the place after those that are in order already
         * @return the place after the next ones
         */
        int sortNext(int[] rows, int from, int count)
        {
            int end = Math.min(rows.length, from + count);
            if (end < rows.length)
                new KeySelector(rows).select(from, rows.length, end);
            int[] sorted = inOrder(Arrays.copyOfRange(rows, from, end));
            System.arraycopy(sorted, 0, rows, from, sorted.length);
            return end;
        }

        private final class KeySelector extends IntroSelector
        {
            private final int[] rows;
            private int pivot;

            private KeySelector(int[] rows)
            {
                this.rows = rows;
            }

            @Override
            protected void swap(int i, int j)
            {
                int row = rows[i];
                rows[i] = rows[j];
                rows[j] = row;
            }

            @Override
            protected void setPivot(int i)
            {
                pivot = rows[i];
            }

            @Override
            protected int comparePivot(int j)
            {
                return compareKeys(pivot, rows[j]);
            }
        }

        /**
         * @return the rows by token, key and clustering
         */
        int[] inOrder(int[] rows)
        {
            int[] places = IndirectSort.mergesort(0, rows.length, (a, b) -> compareKeys(rows[a], rows[b]));
            int[] sorted = new int[rows.length];
            for (int i = 0; i < places.length; i++)
                sorted[i] = rows[places[i]];
            return sorted;
        }

        /** The row of a frozen shard that matches the cell being flushed, or -1 to parse it. */
        int find(DecoratedKey key, ByteBuffer clustering, long timestamp, long hash)
        {
            int row = lastRows[placeOf(key, partitions == null ? null : clustering.array())] - 1;
            return row >= 0 && timestamp(row) == timestamp && hash(row) == hash ? row : -1;
        }

        @Override
        public KeySource keys()
        {
            return segment.source();
        }

        /**
         * @return {@code null}, as {@link MemtableDocuments#texts} has the words
         */
        @Override
        @Nullable
        public TextSource text()
        {
            return null;
        }

        @Override
        public RowNumbers numbers()
        {
            return new RowNumbers(segment.rows());
        }

        @Override
        public void close()
        {
        }

        /**
         * The partitions by the hash of their token, each with its last row, from which {@link #previous} leads to the others.
         */
        private final class PartitionRows
        {
            /** 1 more than the row, or 0. At most half of the places are used. */
            private int[] lastRows = new int[64];
            private int[] counts = new int[64];
            /** 1 more than the row up to which all rows of the partition are deleted, or 0. */
            private int[] lastDeleted = new int[64];
            private int size;

            /**
             * @return where the partition is, or a free place
             */
            private int placeOf(DecoratedKey key)
            {
                int place = Long.hashCode(key.getToken().getLongValue()) & lastRows.length - 1;
                while (lastRows[place] != 0 && !key(lastRows[place] - 1).equals(key))
                    place = place + 1 & lastRows.length - 1;
                return place;
            }

            /**
             * @return -1 if there is none
             */
            private int last(int place)
            {
                return lastRows[place] - 1;
            }

            private int count(int place)
            {
                return counts[place];
            }

            /**
             * @return the row up to which all rows of the partition are deleted, or -1
             */
            private int lastDeleted(int place)
            {
                return lastDeleted[place] - 1;
            }

            private void setLastDeleted(int place, int row)
            {
                lastDeleted[place] = row + 1;
            }

            /**
             * @param place that of the partition of the row
             */
            private void add(int place, int row)
            {
                if (lastRows[place] == 0)
                {
                    // before the row is there, so that nothing has it if there is no memory
                    if (2 * (size + 1) > lastRows.length)
                    {
                        grow();
                        place = placeOf(key(row));
                    }
                    size++;
                }
                lastRows[place] = row + 1;
                counts[place]++;
            }

            private void grow()
            {
                int[] rowsBefore = lastRows;
                int[] countsBefore = counts;
                int[] deletedBefore = lastDeleted;
                int[] largerCounts = new int[2 * rowsBefore.length];
                int[] largerDeleted = new int[2 * rowsBefore.length];
                lastRows = new int[2 * rowsBefore.length];
                counts = largerCounts;
                lastDeleted = largerDeleted;
                for (int i = 0; i < rowsBefore.length; i++)
                {
                    if (rowsBefore[i] == 0)
                        continue;
                    int place = placeOf(key(rowsBefore[i] - 1));
                    lastRows[place] = rowsBefore[i];
                    counts[place] = countsBefore[i];
                    lastDeleted[place] = deletedBefore[i];
                }
            }
        }
    }

    /**
     * Those of a search that a shard can have keys in, by their tokens.
     */
    private static final class TokenRanges
    {
        /** The first and the last token of each range, ascending. */
        private final long[] tokens;
        private final boolean isAll;

        private TokenRanges(List<AbstractBounds<PartitionPosition>> ranges, AbstractBounds<PartitionPosition> shard)
        {
            long first = first(shard);
            long last = last(shard);
            long[] all = new long[2 * ranges.size()];
            int size = 0;
            boolean isAnyAll = false;
            for (AbstractBounds<PartitionPosition> range : ranges)
            {
                long from = first(range);
                long to = last(range);
                if (from > last || to < first)
                    continue;
                // the keys at the first and the last token can be outside
                isAnyAll |= (from < first || range.left.isMinimum()) && (to > last || range.right.isMinimum());
                all[size++] = from;
                all[size++] = to;
            }
            this.tokens = Arrays.copyOf(all, size);
            this.isAll = isAnyAll;
        }

        private static long first(AbstractBounds<PartitionPosition> range)
        {
            return range.left.isMinimum() ? Long.MIN_VALUE : range.left.getToken().getLongValue();
        }

        private static long last(AbstractBounds<PartitionPosition> range)
        {
            return range.right.isMinimum() ? Long.MAX_VALUE : range.right.getToken().getLongValue();
        }

        private boolean isEmpty()
        {
            return tokens.length == 0;
        }

        private boolean isAll()
        {
            return isAll;
        }

        private boolean contains(long token)
        {
            // most tokens are outside of all, whatever their order is
            if (token - tokens[0] + Long.MIN_VALUE > tokens[tokens.length - 1] - tokens[0] + Long.MIN_VALUE)
                return false;
            if (tokens.length == 2)
                return true;
            // the first range that doesn't end before the token
            int from = 0;
            int to = tokens.length / 2;
            while (from < to)
            {
                int middle = (from + to) >>> 1;
                if (tokens[2 * middle + 1] < token)
                    from = middle + 1;
                else
                    to = middle;
            }
            return from < tokens.length / 2 && tokens[2 * from] <= token;
        }
    }

    private static final class Chunk
    {
        private final DecoratedKey[] keys = new DecoratedKey[Shard.CHUNK_ROWS];
        private final long[] tokens = new long[Shard.CHUNK_ROWS];
        private final long[] timestamps = new long[Shard.CHUNK_ROWS];
        private final long[] oldestTimestamps = new long[Shard.CHUNK_ROWS];
        private final long[] hashes = new long[Shard.CHUNK_ROWS];
        /** Byte-comparable, {@code null} without clustering columns, as the next ones. */
        private final byte[][] clusterings;
        /** With clusterings, the previous row of the partition or -1. Otherwise, 1 plus the previous newest version, or 0. */
        private int[] previous;
        /** {@code null} if no path is analyzed. Written before the row is visible. */
        private int[] textRows;

        private Chunk(boolean hasClusterings)
        {
            clusterings = hasClusterings ? new byte[Shard.CHUNK_ROWS][] : null;
            previous = hasClusterings ? new int[Shard.CHUNK_ROWS] : null;
        }
    }
}
